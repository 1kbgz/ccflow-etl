"""Run the local experiment, optionally with a 2 GiB CSV (`--large`)."""

import json
import sys
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import pyarrow.parquet as pq
from omegaconf import OmegaConf
from partition_run import execute
from partitions import checksum
from patito.exceptions import DataFrameValidationError


def records(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines()]


def check(root, large):
    cfg = OmegaConf.load(Path(__file__).parent / "config/sample.yaml")
    cfg.root = str(root)
    cfg.chunk_size = 2
    cfg.context.end_datetime = "2026-01-05"
    cfg.context.calendar = "1B"
    cfg.context.direction = "backward"
    cfg.task.block_bytes = 2**22 if large else 4096
    day = root / "raw/2026-01-05"
    day.mkdir(parents=True)
    source = day / "east.csv"
    rows = 2**27 if large else 1024
    with source.open("wb") as stream:
        stream.write(b"id,value\n")
        block = b"".join(f"{100000000 + i},{10000 + i}\n".encode() for i in range(min(rows, 65536)))
        for _ in range(max(1, rows // 65536)):
            stream.write(block)
    for day_number in range(1, 5):
        folder = root / f"raw/2026-01-0{day_number}"
        folder.mkdir()
        for i in range(10):
            (folder / f"{i}.csv").write_text(f"id,value\n{i},{day_number}\n")

    def interrupt(reader, writer, length):
        writer.write(reader.read(1024))
        raise KeyboardInterrupt

    staging = root / "staging"
    with patch("partitions.copyfileobj", interrupt):
        try:
            execute(cfg)
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("Expected interruption while staging")
    interrupted = records(next((root / "runs").glob("*.jsonl")))
    assert interrupted[-1]["cancelled"] == 1 and not interrupted[-1]["completed"]
    assert interrupted[0]["status"] == "cancelled"
    assert next(staging.glob("*.partial")).stat().st_size == 1024
    summary = execute(cfg)
    assert summary["completed"] and summary["succeeded"] == 21 and summary["peak_cache_entries"] <= 4 * cfg.chunk_size
    events = records(summary["report"])
    assert events[0]["resumed_bytes"] == 1024 and events[0]["node"] == "Stage"
    assert len([e for e in events if e.get("node") == "Curate"]) == 21
    assert not list(staging.iterdir())
    output = root / "curated/2026-01-05/east.parquet"
    sidecar = output.with_suffix(".metadata.json")
    metadata = json.loads(sidecar.read_text())
    assert pq.read_metadata(output).num_rows == metadata["quality"]["rows"] == rows
    assert metadata["quality"]["batches"] > 1 and metadata["output"]["sha256"] == checksum(output)
    print(f"{source.stat().st_size:,} bytes, {rows:,} rows, {metadata['quality']['batches']} batches; {summary}")

    cfg.context.start_datetime = "2026-01-05"
    assert execute(cfg)["skipped"] == 1
    source.write_text("id,value\n2,-1.0\n")
    before = set((root / "runs").iterdir())
    try:
        execute(cfg)
    except DataFrameValidationError:
        pass
    else:
        raise AssertionError("Expected negative value rejection")
    failed = (set((root / "runs").iterdir()) - before).pop()
    assert any(e.get("status") == "failed" and e["shard"] == "east" for e in records(failed))
    assert records(failed)[-1]["failed"] == 1
    assert list(staging.glob("*.staged")) and checksum(output) == metadata["output"]["sha256"]
    source.write_text("id,value\n3,4.0\n")
    assert execute(cfg)["succeeded"] == 1
    assert pq.read_table(output).to_pydict() == {"id": [3], "value": [4.0]}
    assert not list(staging.iterdir())
    print("Verified resume, bounded cache, weekday selection, skip, failed validation and corrected source")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        check(Path(directory), "--large" in sys.argv)
    print({name: version(name) for name in ("ccflow", "ccflow-etl", "patito", "polars", "pyarrow")})
    if sys.platform in {"darwin", "linux"}:
        import resource

        scale = 2**20 if sys.platform == "darwin" else 1024
        print(f"Peak process RSS: {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / scale:.1f} MiB")
