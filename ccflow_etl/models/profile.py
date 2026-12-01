import heapq
import logging
import os
import posixpath
import resource
import sys
import tempfile
import tracemalloc
from collections import Counter
from datetime import UTC, datetime
from operator import itemgetter
from typing import Any, Literal

from ccflow import EvaluatorBase, ModelEvaluationContext, ResultType
from ccflow_fsspec import FileSystemPath
from pydantic import Field, PrivateAttr

__all__ = ("CPUProfileEvaluator", "MemoryProfileEvaluator", "MemrayProfileEvaluator")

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


class _OutermostCallProfiler(EvaluatorBase):
    """Profiles the outermost model call, which covers every model it calls, and logs a report when it returns.

    Concurrent outermost calls from other threads are not profiled separately.
    """

    output: FileSystemPath | None = Field(default=None, description="Directory to save each profile in; when not set, only the report is logged.")
    top: int = Field(default=10, ge=1, description="Entries listed in each report.")
    logger_name: str = __name__

    _depth: int = PrivateAttr(default=0)

    def is_transparent(self, context: ModelEvaluationContext) -> bool:
        return True

    def __call__(self, context: ModelEvaluationContext) -> ResultType:
        if self._depth:
            return context()
        self._depth += 1
        try:
            with tempfile.TemporaryDirectory() as directory:
                return self._profile(context, directory)
        finally:
            self._depth -= 1

    def _profile(self, context: ModelEvaluationContext, directory: str) -> ResultType:
        raise NotImplementedError

    def _save(self, local_path: str, prefix: str, model: str, suffix: str) -> str | None:
        """Copy a profile file to ``output`` and return its URL."""
        if self.output is None:
            return None
        target = self.output / f"{prefix}-{model}-{datetime.now(UTC):%Y%m%dT%H%M%S%f}-{os.getpid()}{suffix}"
        target.fs.makedirs(posixpath.dirname(target.fs_path), exist_ok=True)
        target.fs.put_file(local_path, target.fs_path)
        return target.url

    def _log(self, name: str, report: dict[str, Any]) -> None:
        logging.getLogger(self.logger_name).info("%s profile: %s", name, report, extra={"report": report})

    def __deepcopy__(self, memo: dict[int, Any] | None = None) -> "_OutermostCallProfiler":
        # Evaluation deep-copies evaluators; share one instance so nested calls see the outer call's depth.
        return self


class MemrayProfileEvaluator(_OutermostCallProfiler):
    """Track every allocation in the outermost model call with Memray, then log peak memory and the largest sites.

    The report lists the ``top`` source lines by memory held at the peak, including allocations made by native
    extensions. The capture is saved to ``output`` for ``memray flamegraph`` or ``memray stats``. Needs the
    ``profile`` extra; Memray runs on Linux and macOS only. Tracking slows evaluation and captures can be large.
    """

    native_traces: bool = Field(default=False, description="Record native stack frames too; slower, and larger captures.")

    def _profile(self, context: ModelEvaluationContext, directory: str) -> ResultType:  # ty: ignore[invalid-implicit-return]  # Tracker.__exit__ never suppresses exceptions.
        import memray

        capture = os.path.join(directory, "capture.bin")
        try:
            with memray.Tracker(capture, native_traces=self.native_traces):
                return context()
        finally:
            reader = memray.FileReader(capture)
            sites: Counter[str] = Counter()
            for record in reader.get_high_watermark_allocation_records(merge_threads=True):
                frames = record.stack_trace(max_stacks=1)
                sites[f"{frames[0][1]}:{frames[0][2]}" if frames else "<unknown>"] += record.size
            model = _model_name(context)
            self._log(
                "memray",
                {
                    "model": model,
                    "peak_mb": round(reader.metadata.peak_memory / _MB, 1),
                    "allocations": reader.metadata.total_allocations,
                    "top": [{"site": site, "size_mb": round(size / _MB, 2)} for site, size in sites.most_common(self.top)],
                    "output": self._save(capture, "memray", model, ".bin"),
                },
            )


class CPUProfileEvaluator(_OutermostCallProfiler):
    """Profile CPU time in the outermost model call, then log the functions that spent the most time themselves.

    ``pyinstrument`` samples the stack, adds little overhead, and saves an HTML report; it needs the ``profile`` extra.
    ``cprofile`` uses the standard library's deterministic profiler, which slows calls more, and saves a ``.prof``
    file for ``pstats`` or snakeviz. Only the thread that makes the outermost call is profiled.
    """

    backend: Literal["pyinstrument", "cprofile"] = Field(default="pyinstrument", description="Profiler to run.")

    def _profile(self, context: ModelEvaluationContext, directory: str) -> ResultType:
        profile = os.path.join(directory, "profile")
        if self.backend == "pyinstrument":
            from pyinstrument import Profiler

            profiler = Profiler()
            profiler.start()
            try:
                return context()
            finally:
                profiler.stop()
                session = profiler.last_session
                assert session is not None  # Set by stop().
                times: dict[str, float] = {}
                root = session.root_frame()
                frames = [root] if root is not None else []
                while frames:
                    frame = frames.pop()
                    frames.extend(frame.children)
                    if not frame.is_synthetic:
                        function = f"{frame.function} ({frame.file_path}:{frame.line_no})"
                        times[function] = times.get(function, 0.0) + frame.total_self_time
                with open(profile, "w") as handle:
                    handle.write(profiler.output_html())
                self._report(context, session.duration, times, profile, ".html")
        else:
            import cProfile
            import pstats

            start = datetime.now(UTC)
            profiler = cProfile.Profile()
            profiler.enable()
            try:
                return context()
            finally:
                profiler.disable()
                stats = pstats.Stats(profiler)
                stats.dump_stats(profile)
                # Keyed by (file, line, function) so same-named functions stay separate; typeshed omits this attribute.
                entries = stats.stats.items()  # ty: ignore[missing-attribute]
                times = {f"{function} ({file}:{line})": entry[2] for (file, line, function), entry in entries}
                self._report(context, (datetime.now(UTC) - start).total_seconds(), times, profile, ".prof")

    def _report(self, context: ModelEvaluationContext, duration: float, times: dict[str, float], profile: str, suffix: str) -> None:
        model = _model_name(context)
        self._log(
            "cpu",
            {
                "model": model,
                "backend": self.backend,
                "duration_s": round(duration, 3),
                "top": [
                    {"function": function, "self_s": round(seconds, 3)}
                    for function, seconds in heapq.nlargest(self.top, times.items(), key=itemgetter(1))
                ],
                "output": self._save(profile, self.backend, model, suffix),
            },
        )
