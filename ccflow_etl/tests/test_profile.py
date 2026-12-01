import logging
import pstats
import sys
import tracemalloc

import fsspec
import pytest
from ccflow import CallableModel, Flow, FlowOptions, FlowOptionsOverride, GenericContext, GenericResult
from ccflow.evaluators import GraphEvaluator, LoggingEvaluator, MemoryCacheEvaluator, MultiEvaluator

from ccflow_etl import CPUProfileEvaluator, MemoryProfileEvaluator, MemrayProfileEvaluator, load_config

_retained: list[bytes] = []


@pytest.fixture(autouse=True)
def _stop_tracing():
    # The evaluator starts tracemalloc and leaves it running; stop it so later tests run at full speed.
    yield
    tracemalloc.stop()
    _retained.clear()


class RetainingModel(CallableModel):
    """Keeps a megabyte from every call, like a cache that is never cleared."""

    @Flow.call
    def __call__(self, context: GenericContext) -> GenericResult:
        _retained.append(bytes(2**20))
        return GenericResult(value=len(_retained))


class LoopModel(CallableModel):
    child: CallableModel
    times: int

    @Flow.call
    def __call__(self, context: GenericContext) -> GenericResult:
        for value in range(self.times):
            self.child(GenericContext(value=value))
        return GenericResult(value=self.times)


def test_memory_profile_reports_every_n_calls_and_finds_the_growing_line(caplog):
    evaluator = MemoryProfileEvaluator(every=4, top=3)

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name), FlowOptionsOverride(options={"evaluator": evaluator}):
        LoopModel(child=RetainingModel(), times=8)(GenericContext(value=0))

    reports = [record.report for record in caplog.records if hasattr(record, "report")]
    # Every four calls, then once more when the outer call returns.
    assert [report["calls"] for report in reports] == [4, 8, 9]
    assert reports[1]["models"] == {"RetainingModel": 4} and reports[2]["models"] == {"LoopModel": 1}
    assert reports[1]["traced_mb"] >= 8
    # The second report compares against the first: four more megabytes from the append line.
    growth = reports[1]["top"][0]
    assert "test_profile.py:" in growth["site"]
    assert growth["diff_mb"] >= 4


def test_memory_profile_reports_when_the_outermost_call_returns(caplog):
    evaluator = MemoryProfileEvaluator(every=1000)

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name):
        RetainingModel()(GenericContext(value=0), _options={"evaluator": evaluator})

    assert [record.report["calls"] for record in caplog.records if hasattr(record, "report")] == [1]


def test_memory_profile_config_adds_the_evaluator_to_the_cli_stack():
    options = load_config(["+evaluator=memory-profile"], overwrite=True)["/cli/model"]

    assert isinstance(options, FlowOptions) and isinstance(options.evaluator, MultiEvaluator)
    assert [type(evaluator) for evaluator in options.evaluator.evaluators] == [
        GraphEvaluator,
        MemoryCacheEvaluator,
        LoggingEvaluator,
        MemoryProfileEvaluator,
    ]


def test_memory_profile_names_the_model_behind_other_evaluators(caplog):
    evaluator = MemoryProfileEvaluator(every=1000)
    stack = MultiEvaluator(evaluators=[MemoryCacheEvaluator(), LoggingEvaluator(), evaluator])

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name):
        RetainingModel()(GenericContext(value=0), _options={"evaluator": stack, "cacheable": True})

    assert [record.report["models"] for record in caplog.records if hasattr(record, "report")] == [{"RetainingModel": 1}]


def _busy_loop(n: int) -> int:
    total = 0
    for i in range(n):
        total += i * i
    return total


class BusyModel(CallableModel):
    @Flow.call
    def __call__(self, context: GenericContext) -> GenericResult:
        return GenericResult(value=_busy_loop(2_000_000))


def _reports(caplog):
    return [record.report for record in caplog.records if hasattr(record, "report")]


@pytest.mark.skipif(sys.platform == "win32", reason="memray does not support Windows")
def test_memray_profile_reports_peak_and_top_sites_and_saves_the_capture(caplog):
    pytest.importorskip("memray")
    evaluator = MemrayProfileEvaluator(output="memory://profiles/memray", top=3)

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name), FlowOptionsOverride(options={"evaluator": evaluator}):
        LoopModel(child=RetainingModel(), times=8)(GenericContext(value=0))

    # One capture covers the outermost call and everything it calls.
    [report] = _reports(caplog)
    assert report["model"] == "LoopModel"
    assert report["peak_mb"] >= 8
    assert "test_profile.py:" in report["top"][0]["site"] and report["top"][0]["size_mb"] >= 8
    assert report["output"].startswith("memory:///profiles/memray/memray-LoopModel-") and report["output"].endswith(".bin")
    assert fsspec.filesystem("memory").cat_file(report["output"])


@pytest.mark.parametrize(("backend", "suffix"), [("pyinstrument", ".html"), ("cprofile", ".prof")])
def test_cpu_profile_reports_the_slowest_functions_and_saves_the_profile(backend, suffix, caplog, tmp_path):
    if backend == "pyinstrument":
        pytest.importorskip("pyinstrument")
    evaluator = CPUProfileEvaluator(backend=backend, output=f"file://{tmp_path}/cpu", top=5)

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name), FlowOptionsOverride(options={"evaluator": evaluator}):
        LoopModel(child=BusyModel(), times=2)(GenericContext(value=0))

    [report] = _reports(caplog)
    assert report["model"] == "LoopModel" and report["backend"] == backend
    assert report["duration_s"] > 0
    assert "_busy_loop" in report["top"][0]["function"]
    [saved] = list((tmp_path / "cpu").iterdir())
    assert saved.name.startswith(f"{backend}-LoopModel-") and saved.suffix == suffix
    assert report["output"] == f"file://{saved}"
    if backend == "cprofile":
        assert "_busy_loop" in pstats.Stats(str(saved)).get_stats_profile().func_profiles


def test_cpu_profile_without_output_only_logs(caplog):
    evaluator = CPUProfileEvaluator(backend="cprofile")

    with caplog.at_level(logging.INFO, logger=evaluator.logger_name):
        BusyModel()(GenericContext(value=0), _options={"evaluator": evaluator})

    [report] = _reports(caplog)
    assert report["output"] is None and "_busy_loop" in report["top"][0]["function"]


@pytest.mark.parametrize(("group", "evaluator_type"), [("cpu-profile", CPUProfileEvaluator), ("memray-profile", MemrayProfileEvaluator)])
def test_profile_configs_add_the_evaluator_to_the_cli_stack(group, evaluator_type):
    options = load_config([f"+evaluator={group}"], overwrite=True)["/cli/model"]

    evaluators = options.evaluator.evaluators
    assert [type(evaluator) for evaluator in evaluators[:3]] == [GraphEvaluator, MemoryCacheEvaluator, LoggingEvaluator]
    assert isinstance(evaluators[3], evaluator_type) and evaluators[3].output.url == "file:///tmp/ccflow-profiles"
