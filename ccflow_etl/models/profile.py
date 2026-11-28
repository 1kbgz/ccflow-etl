import logging
import resource
import sys
import tracemalloc
from collections import Counter
from typing import Any

from ccflow import EvaluatorBase, ModelEvaluationContext, ResultType
from pydantic import Field, PrivateAttr

__all__ = ("MemoryProfileEvaluator",)

_MB = 2**20


def _rss_mb() -> float | None:
    """Current resident memory where the platform reports it (Linux), else None."""
    try:
        with open("/proc/self/statm") as handle:
            return int(handle.read().split()[1]) * resource.getpagesize() / _MB
    except OSError:
        return None


def _model_name(context: ModelEvaluationContext) -> str:
    """The evaluated model's class name, beneath any evaluators layered over it."""
    while isinstance(context.model, EvaluatorBase) and isinstance(context.context, ModelEvaluationContext):
        context = context.context
    return type(context.model).__name__


def _max_rss_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Bytes on macOS, kilobytes on Linux.
    return peak / _MB if sys.platform == "darwin" else peak / 1024


class MemoryProfileEvaluator(EvaluatorBase):
    """Log process memory and the source lines whose allocations grew most, every ``every`` model calls.

    Each report lists the models called since the previous report, resident and traced memory, and the ``top``
    allocation sites by growth since the previous report, so a line that keeps growing from report to report is
    holding memory. A last report is logged when the outermost call returns. Memory allocated outside Python, such
    as by native extensions, shows in resident memory but not in the allocation sites.

    ``tracemalloc`` starts on first use and slows every allocation, so enable this only for diagnostic runs.
    """

    every: int = Field(default=100, ge=1, description="Model calls between reports.")
    top: int = Field(default=10, ge=1, description="Allocation sites listed in each report.")
    frames: int = Field(default=1, ge=1, description="Stack frames recorded per allocation; more frames cost more memory.")
    logger_name: str = __name__

    _calls: int = PrivateAttr(default=0)
    _depth: int = PrivateAttr(default=0)
    _models: Counter = PrivateAttr(default_factory=Counter)
    _snapshot: Any = PrivateAttr(default=None)

    def is_transparent(self, context: ModelEvaluationContext) -> bool:
        return True

    def __call__(self, context: ModelEvaluationContext) -> ResultType:
        if not tracemalloc.is_tracing():
            tracemalloc.start(self.frames)
        self._depth += 1
        try:
            return context()
        finally:
            self._depth -= 1
            self._calls += 1
            self._models[_model_name(context)] += 1
            if self._calls % self.every == 0 or self._depth == 0:
                self.report()

    def report(self) -> dict[str, Any]:
        """Log and return a report, and make it the baseline for the next one."""
        snapshot = tracemalloc.take_snapshot().filter_traces(
            (tracemalloc.Filter(False, tracemalloc.__file__), tracemalloc.Filter(False, "<frozen importlib._bootstrap*>"))
        )
        stats = snapshot.compare_to(self._snapshot, "lineno") if self._snapshot is not None else snapshot.statistics("lineno")
        traced, traced_peak = tracemalloc.get_traced_memory()
        rss = _rss_mb()
        report = {
            "calls": self._calls,
            "models": dict(self._models.most_common()),
            "rss_mb": None if rss is None else round(rss, 1),
            "max_rss_mb": round(_max_rss_mb(), 1),
            "traced_mb": round(traced / _MB, 1),
            "traced_peak_mb": round(traced_peak / _MB, 1),
            "top": [
                {
                    "site": f"{stat.traceback[0].filename}:{stat.traceback[0].lineno}",
                    "size_mb": round(stat.size / _MB, 2),
                    "diff_mb": round(getattr(stat, "size_diff", stat.size) / _MB, 2),
                    "count": stat.count,
                }
                for stat in stats[: self.top]
            ],
        }
        logging.getLogger(self.logger_name).info("memory profile: %s", report, extra={"report": report})
        self._snapshot = snapshot
        self._models.clear()
        return report

    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> "MemoryProfileEvaluator":
        # Evaluation deep-copies evaluators; share one instance so counts and the baseline snapshot carry across calls.
        return self
