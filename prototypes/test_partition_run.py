"""Offline regression checks for the experimental partition runner."""

import json
import subprocess
import sys
from pathlib import Path

import pytest
from check_partitions import records
from omegaconf import OmegaConf
from partition_run import execute
from patito.exceptions import DataFrameValidationError

HERE = Path(__file__).parent


@pytest.fixture
def cfg(tmp_path):
    config = OmegaConf.load(HERE / "config/sample.yaml")
    config.root = str(tmp_path)
    config.context.end_datetime = "2026-01-01"
    return config


@pytest.fixture
def source(tmp_path):
    path = tmp_path / "raw/2026-01-01/east.csv"
    path.parent.mkdir(parents=True)
    path.write_text("id,value\n1,2.0\n")
    return path


@pytest.mark.parametrize("chunk_size", [1, 2, 4])
def test_missing_day_preserves_preceding_partitions(cfg, source, tmp_path, chunk_size):
    cfg.chunk_size = chunk_size
    cfg.context.end_datetime = "2026-01-03"
    later = tmp_path / "raw/2026-01-03/east.csv"
    later.parent.mkdir()
    later.write_bytes(source.read_bytes())
    with pytest.raises(FileNotFoundError, match="2026-01-02"):
        execute(cfg)
    report = records(next((tmp_path / "runs").glob("*.jsonl")))
    assert report[-1]["by_status"] == {"written": 1, "failed": 1}
    assert not report[-1]["completed"]
    assert (tmp_path / "curated/2026-01-01/east.parquet").is_file()
    assert not (tmp_path / "curated/2026-01-03/east.parquet").exists()
    assert any(e.get("date") == "2026-01-01" and e.get("status") == "written" for e in report)
    assert any(e.get("date") == "2026-01-02" for e in report)


@pytest.mark.parametrize("explain", [False, True])
def test_reversed_bounds_are_invalid_even_for_backward_runs(cfg, explain):
    cfg.context.start_datetime = "2026-01-02"
    cfg.context.direction = "backward"
    with pytest.raises(ValueError, match="start_datetime"):
        execute(cfg, explain=explain)


def test_weekend_without_weekdays_is_a_successful_noop(cfg):
    cfg.context.calendar = "1B"
    cfg.context.start_datetime = "2026-01-03"
    cfg.context.end_datetime = "2026-01-04"
    result = execute(cfg)
    assert result["completed"] and result["total"] == 0


@pytest.mark.parametrize("direction", ["forward", "backward"])
def test_holiday_calendar_excludes_only_declared_weekdays(cfg, source, tmp_path, capsys, direction):
    cfg.business.holidays = ["2026-01-02"]
    cfg.context.calendar = "/business"
    cfg.context.direction = direction
    cfg.context.end_datetime = "2026-01-05"
    monday = tmp_path / "raw/2026-01-05/east.csv"
    monday.parent.mkdir()
    monday.write_bytes(source.read_bytes())
    execute(cfg, explain=True)
    expected = ["2026-01-01", "2026-01-05"]
    assert [json.loads(line)["date"] for line in capsys.readouterr().out.splitlines()] == (expected if direction == "forward" else expected[::-1])
    assert not (tmp_path / "staging").exists()
    assert execute(cfg)["by_status"] == {"written": 2}
    cfg.context.end_datetime = "2026-01-06"
    with pytest.raises(FileNotFoundError, match="2026-01-06"):
        execute(cfg)


@pytest.mark.parametrize("template", ["raw/{shard}/{date}.csv", "raw/{date}/part-{shard}.csv"])
def test_unsupported_discovery_layout(cfg, template):
    cfg.task.source.key_template = template
    with pytest.raises(ValueError, match="shard"):
        execute(cfg, explain=True)


@pytest.mark.parametrize("calendar", ["1D", "1B"])
def test_backward_nonmidnight_dates_are_independent_of_chunk_size(cfg, calendar, capsys):
    cfg.context.start_datetime = "2026-01-01T12:00"
    cfg.context.end_datetime = "2026-01-03T00:00"
    cfg.context.direction = "backward"
    cfg.context.calendar = calendar
    cfg.shards = ["east"]
    for size in (1, 2, 4):
        cfg.chunk_size = size
        execute(cfg, explain=True)
        assert [json.loads(line)["date"] for line in capsys.readouterr().out.splitlines()] == ["2026-01-02", "2026-01-01"]


def test_invalid_shard_override(cfg):
    cfg.shards = "east"
    with pytest.raises(ValueError, match="shards"):
        execute(cfg, explain=True)


def test_duplicates_are_one_partition(cfg, source):
    cfg.shards = ["east", "east"]
    assert execute(cfg)["by_status"] == {"written": 1}


def test_skip_apple_metadata(cfg, source):
    source.with_name("._east.csv").write_bytes(b"metadata")
    assert execute(cfg)["by_status"] == {"written": 1}


@pytest.mark.parametrize("value", ["inf", "1e400"])
def test_reject_nonfinite_values(cfg, source, tmp_path, value):
    source.write_text(f"id,value\n1,{value}\n")
    with pytest.raises(DataFrameValidationError):
        execute(cfg)
    assert not (tmp_path / "curated").exists()


@pytest.mark.parametrize("change_source", [False, True])
def test_recover_unusable_partial(cfg, source, tmp_path, monkeypatch, change_source):
    def interrupt(reader, writer, length):
        writer.write(reader.read(6))
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("partitions.copyfileobj", interrupt)
        with pytest.raises(KeyboardInterrupt):
            execute(cfg)
    staging = tmp_path / "staging"
    partial = next(staging.glob("*.partial"))
    if change_source:
        source.write_text("id,value\n2,3.0\n")
    else:
        partial.write_bytes(b"bad prefix")
    assert execute(cfg)["succeeded"] == 1
    assert not list(staging.iterdir())


def test_cleanup_preserves_resumable_inputs_outside_run(cfg, source, tmp_path, monkeypatch):
    def interrupt(reader, writer, length):
        writer.write(reader.read(6))
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("partitions.copyfileobj", interrupt)
        for shard in ("east", "west"):
            cfg.shards = [shard]
            source.with_name(f"{shard}.csv").write_text("id,value\n1,2.0\n")
            with pytest.raises(KeyboardInterrupt):
                execute(cfg)
    source.rename(source.with_name("north.csv"))
    cfg.shards = ["north"]
    assert execute(cfg)["succeeded"] == 1
    staging = tmp_path / "staging"
    assert len(list(staging.glob("*.partial"))) == 1
    cfg.shards = ["west"]
    assert records(execute(cfg)["report"])[0]["resumed_bytes"] == 6
    assert not list(staging.iterdir())


@pytest.mark.parametrize("change", ["parent_is_file", "symlink_loop"])
def test_unreachable_old_source_does_not_block_new_day(cfg, source, tmp_path, monkeypatch, change):
    def interrupt(reader, writer, length):
        writer.write(reader.read(6))
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr("partitions.copyfileobj", interrupt)
        with pytest.raises(KeyboardInterrupt):
            execute(cfg)
    staging = tmp_path / "staging"
    partial = next(staging.glob("*.partial"))
    second = tmp_path / "raw/2026-01-02/west.csv"
    second.parent.mkdir()
    second.write_bytes(source.read_bytes())
    source.unlink()
    if change == "parent_is_file":
        source.parent.rmdir()
        source.parent.touch()
    else:
        source.symlink_to(source)

    cfg.context.start_datetime = cfg.context.end_datetime = "2026-01-02"
    assert execute(cfg)["by_status"] == {"written": 1}
    if change == "symlink_loop":
        assert partial.read_bytes() == b"id,val"
        source.unlink()
        source.write_bytes(second.read_bytes())
        cfg.context.start_datetime = cfg.context.end_datetime = "2026-01-01"
        assert records(execute(cfg)["report"])[0]["resumed_bytes"] == 6
    assert not list(staging.iterdir())


@pytest.mark.parametrize("directory", ["task.source.producer.workspace", "task.output.store.path"])
def test_recreate_missing_directory_behind_symlink(cfg, source, tmp_path, directory):
    link = tmp_path / "scratch"
    target = tmp_path / "cleared"
    link.symlink_to(target, target_is_directory=True)
    OmegaConf.update(cfg, directory, str(link))
    assert execute(cfg)["by_status"] == {"written": 1}
    assert link.is_symlink() and target.is_dir()


def test_directory_aliases_do_not_self_deadlock(tmp_path, source):
    staging = tmp_path / "Shared"
    output = tmp_path / "shared"
    staging.mkdir()
    if not output.exists():
        output.symlink_to(staging, target_is_directory=True)
    command = [
        sys.executable,
        "-B",
        str(HERE / "partition_run.py"),
        "run",
        f"root={tmp_path}",
        "context.end_datetime=2026-01-01",
        f"task.source.producer.workspace={staging}",
        f"task.output.store.path={output}",
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=True, timeout=10)
    assert json.loads(result.stdout)["by_status"] == {"written": 1}
    assert (output / "curated/2026-01-01/east.parquet").is_file()


def test_runner_excludes_other_processes_while_staging(cfg, source, tmp_path, monkeypatch):
    from shutil import copyfileobj

    def check_lock(reader, writer, length):
        probe = """
import fcntl, os, sys
for directory in sys.argv[1:]:
    fd = os.open(directory, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        continue
    raise SystemExit(f"Unlocked directory: {directory}")
"""
        subprocess.run([sys.executable, "-B", "-c", probe, tmp_path, tmp_path / "staging"], check=True)
        copyfileobj(reader, writer, length)

    monkeypatch.setattr("partitions.copyfileobj", check_lock)
    assert execute(cfg)["succeeded"] == 1


def test_competing_cli_writers_publish_once(tmp_path, source):
    command = [sys.executable, "-B", str(HERE / "partition_run.py"), "run", f"root={tmp_path}", "context.end_datetime=2026-01-01"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as first:
        second = subprocess.run(command, check=True, capture_output=True, text=True, timeout=30)
        output, _ = first.communicate(timeout=30)
    assert first.returncode == 0
    assert sorted(json.loads(result)["by_status"].popitem() for result in (output, second.stdout)) == [("exists", 1), ("written", 1)]
    assert len(list((tmp_path / "runs").glob("*.jsonl"))) == 2
    assert not list((tmp_path / "staging").iterdir())


def test_cli_explain_run_and_missing_root(tmp_path, source):
    def invoke(mode, root):
        return subprocess.run(
            [sys.executable, "-B", str(HERE / "partition_run.py"), mode, f"root={root}", "context.end_datetime=2026-01-01"],
            check=False,
            capture_output=True,
            text=True,
        )

    plan = invoke("explain", tmp_path)
    assert plan.returncode == 0, plan.stderr
    assert json.loads(plan.stdout)["key"] == "curated/2026-01-01/east.parquet"
    assert not (tmp_path / "curated").exists() and not (tmp_path / "runs").exists()
    run = invoke("run", tmp_path)
    assert run.returncode == 0, run.stderr
    assert json.loads(run.stdout)["succeeded"] == 1
    assert (tmp_path / "curated/2026-01-01/east.parquet").is_file()
    assert invoke("run", tmp_path / "absent").returncode != 0


def test_cli_ordinary_config(tmp_path):
    destination = tmp_path / "sample.json"
    options = [
        "--config-path",
        str(HERE.parent / "ccflow_etl/config"),
        "--config-name",
        "base",
        f"+context.path={destination}",
        "+context.payload=123",
    ]
    for mode in ("explain", "run"):
        result = subprocess.run([sys.executable, "-B", str(HERE / "partition_run.py"), mode, *options], check=True, capture_output=True, text=True)
        if mode == "explain":
            assert json.loads(result.stdout)["model"] == "LocalWriteModel"
            assert not destination.exists()
    assert json.loads(destination.read_text()) == 123
