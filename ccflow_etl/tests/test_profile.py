import logging
import tracemalloc

import pytest
from ccflow import CallableModel, Flow, FlowOptions, FlowOptionsOverride, GenericContext, GenericResult
from ccflow.evaluators import GraphEvaluator, LoggingEvaluator, MemoryCacheEvaluator, MultiEvaluator

from ccflow_etl import MemoryProfileEvaluator, load_config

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
    child: RetainingModel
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
