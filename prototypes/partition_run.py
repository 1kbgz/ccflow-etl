"""Throwaway runner. Run `python prototypes/partition_run.py explain root=/path/to/data`."""

import argparse
import json
import os
from collections import Counter
from contextlib import ExitStack, contextmanager
from itertools import chain, islice
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from ccflow import DateContext, FlowOptions, FlowOptionsOverride, ModelEvaluationContext, ResultType
from ccflow.evaluators import GraphEvaluator, MemoryCacheEvaluator, MultiEvaluator
from hydra import compose, initialize_config_dir
from omegaconf import ListConfig, OmegaConf
from pydantic import PrivateAttr

from ccflow_etl import BackfillContext, RunSummary
from ccflow_etl.cli import load_registry, run


class ObservedCache(MemoryCacheEvaluator):
    _events: list = PrivateAttr(default_factory=list)

    def __call__(self, context: ModelEvaluationContext) -> ResultType:
        from partitions import Partition, StageContext

        if context.fn != "__call__" or not isinstance(context.context, Partition):
            return super().__call__(context)
        started = perf_counter()
        cacheable = context.options.get("cacheable") and not context.options.get("volatile")
        event = {
            "node": type(context.model).__name__,
            "date": context.context.date.isoformat(),
            "shard": context.context.shard,
            "cache": ("hit" if self.key(context) in self.cache else "miss") if cacheable else "bypass",
        }
        try:
            result = super().__call__(context)
            value = getattr(result, "value", {})
            event.update(status=value.get("status", "succeeded"), artifact=value.get("key"), retries=value.get("retry_summary", {}).get("retried", 0))
            if isinstance(context.context, StageContext) and hasattr(result, "resumed_bytes"):
                event.update(resumed_bytes=result.resumed_bytes, artifact=context.context.key)
            return result
        except BaseException as error:
            event.update(status="failed" if isinstance(error, Exception) else "cancelled", error=type(error).__name__)
            raise
        finally:
            event["seconds"] = perf_counter() - started
            self._events.append(event)


class MissingInput(FileNotFoundError):
    def __init__(self, day):
        super().__init__(f"No input shards for {day}")
        self.day = day


def discover(task, context, shards):
    """Keep the original calendar anchor. Chunk partition work only after date selection."""
    from partitions import Partition

    if context.start_datetime > context.end_datetime:
        raise ValueError("start_datetime must not be later than end_datetime")
    if context.interval.offset not in {"D", "B"} or context.interval.n != 1:
        raise ValueError("This experiment supports daily and weekday calendars")
    if shards is not None:
        if not isinstance(shards, (list, ListConfig)) or not shards or not all(isinstance(s, str) for s in shards):
            raise ValueError("shards must be a nonempty list of strings")
        shards = list(dict.fromkeys(shards))
    for instant in context.steps():
        day = instant.date()
        names = task.source.shards(day) if shards is None else shards
        found = False
        for name in names:
            found = True
            yield Partition(date=day, shard=name)
        if not found:
            raise MissingInput(day)


@contextmanager
def writer_lock(task):
    """Serialize local CLI processes that share either staging or publication."""
    from fcntl import LOCK_EX, flock

    locks = {}
    with ExitStack() as stack:
        for path in (task.source.producer.workspace, task.output.resolved_store().path):
            root = path.resolve()
            root.mkdir(parents=True, exist_ok=True)
            fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
            stack.callback(os.close, fd)
            info = os.fstat(fd)
            locks[info.st_dev, info.st_ino] = fd
        # Aliases must agree on both lock identity and acquisition order.
        for identity in sorted(locks):
            flock(locks[identity], LOCK_EX)
        yield


def execute(cfg, explain=False):
    if cfg.chunk_size < 1:
        raise ValueError("chunk_size must be positive")
    task = load_registry(cfg)[cfg.callable]
    context = BackfillContext[DateContext].model_validate(OmegaConf.to_container(cfg.context, resolve=True))
    steps = discover(task, context, cfg.get("shards"))
    if explain:
        for step in steps:
            print(json.dumps(task.plan(step)))
        return

    report = Path(cfg.report) / f"{uuid4().hex}.jsonl"
    report.parent.mkdir(parents=True, exist_ok=True)
    statuses = Counter()
    peak_entries = 0
    with writer_lock(task), report.open("x", encoding="utf-8") as stream:
        try:
            task.source.producer.clean_orphans()
            for first in steps:
                # Discover lazily so a later gap cannot discard earlier work in this chunk.
                batch = chain((first,), islice(steps, cfg.chunk_size - 1))
                cache = ObservedCache()
                evaluator = MultiEvaluator(evaluators=[cache, GraphEvaluator()])
                try:
                    with FlowOptionsOverride(options=FlowOptions(cacheable=True, evaluator=evaluator)):
                        for step in batch:
                            result = task(step)
                            statuses[result.value["status"]] += 1
                finally:
                    peak_entries = max(peak_entries, len(cache.cache))
                    for event in cache._events:
                        stream.write(json.dumps(event) + "\n")
                    stream.flush()
                task.source.producer.evict()
        except BaseException as error:
            status = "failed" if isinstance(error, Exception) else "cancelled"
            statuses[status] += 1
            if isinstance(error, MissingInput):
                stream.write(json.dumps({"date": error.day.isoformat(), "status": status, "error": "MissingInput"}) + "\n")
            raise
        finally:
            summary = RunSummary.from_statuses(statuses.elements()).model_dump(exclude={"type_"})
            summary.update(report=str(report), peak_cache_entries=peak_entries, completed=not (summary["failed"] or summary["cancelled"]))
            stream.write(json.dumps(summary) + "\n")
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["run", "explain"])
    parser.add_argument("--config-path", type=Path, default=Path(__file__).with_name("config"))
    parser.add_argument("--config-name", default="sample")
    args, overrides = parser.parse_known_args()
    with initialize_config_dir(config_dir=str(args.config_path.resolve()), version_base=None):
        cfg = compose(config_name=args.config_name, overrides=overrides)
        if "chunk_size" in cfg:
            result = execute(cfg, explain=args.mode == "explain")
            if result:
                print(json.dumps(result))
        elif args.mode == "explain":
            task = load_registry(cfg)[cfg.callable]
            config = OmegaConf.to_container(cfg, resolve=True)
            assert isinstance(config, dict)
            task.context_type.model_validate(config["context"])
            print(json.dumps({"callable": cfg.callable, "model": type(task).__name__, "context_type": task.context_type.__name__}))
        else:
            run(cfg)


if __name__ == "__main__":
    main()
