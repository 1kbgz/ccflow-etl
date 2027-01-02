"""Throwaway local CSV to Parquet workflow for the partition runner."""

import json
from datetime import UTC, date, datetime
from hashlib import file_digest, sha256
from pathlib import Path
from shutil import copyfileobj
from typing import Literal

import patito as pt
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from ccflow import BaseModel, CallableModel, DateContext, Flow, GenericResult, GraphDepList, ResultBase
from pyarrow import csv
from pydantic import Field

from ccflow_etl import DatasetDefinition, LocalFileOutput
from ccflow_etl.models.backfill.calendar import IntervalCalendar


def checksum(path):
    with path.open("rb") as data:
        return file_digest(data, "sha256").hexdigest()


class HolidayCalendar(IntervalCalendar):
    holidays: frozenset[date]

    def steps(self, start, end):
        return [step for step in super().steps(start, end) if step.date() not in self.holidays]


class Partition(DateContext):
    shard: str = Field(pattern=r"^[A-Za-z0-9_-]+$")


class ShardedDataset(DatasetDefinition):
    def bind(self, context: Partition) -> DatasetDefinition:
        if "{shard}" not in self.key_template:
            raise ValueError("A secondary key needs a {shard} placeholder")
        return self.model_copy(update={"key_template": self.key_template.replace("{shard}", context.shard)})


class StageContext(Partition):
    key: str


class Staged(ResultBase):
    path: Path
    uri: str
    sha256: str
    resumed_bytes: int


class Stage(CallableModel):
    store: LocalFileOutput
    workspace: Path
    keep: int = Field(default=0, ge=0)

    @Flow.call
    def __call__(self, context: StageContext) -> Staged:
        source = self.store.file_path(context.key)
        digest = checksum(source)
        self.workspace.mkdir(parents=True, exist_ok=True)
        path = self.workspace / f"{digest}.staged"
        # A changed input must supersede its old partial, even when its digest changes.
        resolved = source.resolve()
        uri = resolved.as_uri()
        partial = self.workspace / f"{sha256(uri.encode()).hexdigest()}.partial"
        origin = partial.with_suffix(".source")
        resumed = 0
        if not path.exists() or checksum(path) != digest:
            if not origin.is_symlink():
                origin.symlink_to(resolved)
            with source.open("rb") as reader, partial.open("a+b") as writer:
                writer.seek(0)
                while prefix := writer.read(65536):
                    if reader.read(len(prefix)) != prefix:
                        reader.seek(0)
                        writer.truncate(0)
                        break
                resumed = reader.tell()
                writer.seek(0, 2)
                copyfileobj(reader, writer, length=65536)
            if checksum(partial) != digest:
                partial.unlink()
                raise ValueError("Staged checksum mismatch")
            partial.replace(path)
        else:
            partial.unlink(missing_ok=True)
        origin.unlink(missing_ok=True)
        path.touch()
        return Staged(path=path, uri=uri, sha256=digest, resumed_bytes=resumed)

    def clean_orphans(self):
        # A narrower retry must preserve partials for sources outside its selection.
        for origin in self.workspace.glob("*.source"):
            if not origin.is_symlink():
                continue
            target = origin.readlink()
            if not target.is_absolute() or sha256(target.as_uri().encode()).hexdigest() != origin.stem:
                continue
            partial = origin.with_suffix(".partial")
            try:
                origin.stat()
                partial.stat()
            except (FileNotFoundError, NotADirectoryError):
                partial.unlink(missing_ok=True)
                origin.unlink()
            except OSError:
                # An inaccessible source may still be resumable.
                continue

    def evict(self):
        # Run after the graph finishes: several nodes may share a staged file.
        files = sorted(self.workspace.glob("*.staged"), key=lambda p: p.stat().st_mtime_ns, reverse=True)
        for path in files[self.keep :]:
            path.with_suffix(".parquet.partial").unlink(missing_ok=True)
            path.unlink()


class InputDataset(ShardedDataset):
    producer: Stage

    def shards(self, day):
        if Path(self.key_template).name != "{shard}.csv" or self.key_template.count("{shard}") != 1:
            raise ValueError("Discovery requires a {shard}.csv filename")
        pattern = self.model_copy(update={"key_template": self.key_template.replace("{shard}", "*")}).key(day)
        folder = self.resolved_store().file_path(str(Path(pattern).parent))
        for path in folder.glob(Path(pattern).name):
            if path.is_file() and not path.name.startswith("._"):
                yield path.stem

    def dependency(self, context):
        return self.producer, StageContext(date=context.date, shard=context.shard, key=self.bind(context).key(context.date))


class Sample(pt.Model):
    id: int
    value: float = pt.Field(ge=0, constraints=pl.col("value").is_finite())


class Quality(BaseModel):
    rows: int = 0
    batches: int = 0
    checks: list[str]


Check = Literal["sample", "nonempty"]


def default_checks() -> list[Check]:
    return ["sample", "nonempty"]


class Curate(CallableModel):
    source: InputDataset
    output: ShardedDataset
    block_bytes: int = Field(default=65536, gt=0)
    checks: list[Check] = Field(default_factory=default_checks)
    version: str = "1"

    @Flow.deps
    def __deps__(self, context: Partition) -> GraphDepList:
        producer, step = self.source.dependency(context)
        return [(producer, [step])]

    def plan(self, context):
        producer, step = self.source.dependency(context)
        return {
            **self.output.bind(context).plan(context.date),
            "producer": type(producer).__name__,
            "source": step.key,
            "checks": self.checks,
            "transform_version": self.version,
        }

    @Flow.call
    def __call__(self, context: Partition) -> GenericResult:
        producer, step = self.source.dependency(context)
        staged = producer(step)
        dataset = self.output.bind(context)
        store = dataset.resolved_store()
        key = dataset.key(context.date)
        sidecar = dataset.sidecar_key(context.date)
        plan = self.plan(context)
        fingerprint = sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
        source = {"uri": staged.uri, "sha256": staged.sha256}
        if store.exists(key) and store.exists(sidecar):
            previous = json.loads(store.read(sidecar))
            if (
                previous["source"] == source
                and previous["fingerprint"] == fingerprint
                and previous["output"]["sha256"] == checksum(store.file_path(key))
            ):
                return GenericResult(value={"status": "exists", "key": key})

        quality = Quality(checks=self.checks)
        temp = staged.path.with_suffix(".parquet.partial")
        types = {"id": pa.int64(), "value": pa.float64()}
        with (
            csv.open_csv(
                staged.path, read_options=csv.ReadOptions(block_size=self.block_bytes), convert_options=csv.ConvertOptions(column_types=types)
            ) as batches,
            pq.ParquetWriter(temp, batches.schema) as writer,
        ):
            for batch in batches:
                if "sample" in self.checks:
                    Sample.validate(pl.from_arrow(batch))
                quality.rows += batch.num_rows
                quality.batches += 1
                writer.write_batch(batch)
        if "nonempty" in self.checks and not quality.rows:
            raise ValueError("Empty partition")
        metadata = {
            "produced_at": datetime.now(UTC).isoformat(),
            "dataset": dataset.name,
            "date": context.date.isoformat(),
            "shard": context.shard,
            "schema_version": dataset.schema_version,
            "transform_version": self.version,
            "fingerprint": fingerprint,
            "source": source,
            "quality": quality.model_dump(exclude={"type_"}),
            "output": {"key": key, "sha256": checksum(temp), "size": temp.stat().st_size, "row_count": quality.rows},
        }
        dataset.write_file(context.date, temp, overwrite=True)
        store.write(sidecar, json.dumps(metadata, sort_keys=True).encode(), media_type="application/json")
        temp.unlink()
        return GenericResult(value={"status": "written", "key": key, "rows": quality.rows})
