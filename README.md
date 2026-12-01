# ccflow-etl

Domain-neutral ETL building blocks for `ccflow` callable models.

[![Build Status](https://github.com/1kbgz/ccflow-etl/actions/workflows/build.yaml/badge.svg?branch=main&event=push)](https://github.com/1kbgz/ccflow-etl/actions/workflows/build.yaml)
[![codecov](https://codecov.io/gh/1kbgz/ccflow-etl/branch/main/graph/badge.svg)](https://codecov.io/gh/1kbgz/ccflow-etl)
[![License](https://img.shields.io/github/license/1kbgz/ccflow-etl)](https://github.com/1kbgz/ccflow-etl)
[![PyPI](https://img.shields.io/pypi/v/ccflow-etl.svg)](https://pypi.python.org/pypi/ccflow-etl)

`ccflow-etl` provides reusable support primitives for ETL-style workflows built as concrete `ccflow` `CallableModel` graphs. It keeps generic execution concerns here and leaves workflow-specific behavior to the package or application that owns the workflow.

## Install

```bash
pip install ccflow-etl
```

Connector-backed cache and artifact stores are provided by connector packages that own their I/O. Generic checkpointing belongs in `ccflow` proper.

| Package         | Type               | Integration                                   |
| --------------- | ------------------ | --------------------------------------------- |
| `ccflow-s3`     | generic, storage   | S3-backed artifact IO and cache               |
| `ccflow-db`     | generic, cache     | database-backed cache store                   |
| `ccflow-email`  | generic, publisher | email publishers for ETL notifications        |
| `ccflow-celery` | generic, evaluator | Celery-based evaluator for ETL task execution |

## Quick Start

`ccflow-etl` installs shared Hydra entry points for running and explaining configured callables:

```bash
cc-etl +context.path=./example-output.json +context.payload.message='hello from ccflow-etl' +context.overwrite=true
cc-etl-explain +context.path=./example-output.json
```

Most projects provide their own config directory and still use the shared entry point:

```bash
cc-etl --config-path ./config --config-name text_stats +context.input_path=./notes.txt +context.output_path=./stats.json
```

## What It Provides

- Shared CLI entry points: `cc-etl` and `cc-etl-explain`.
- Date expansion: `Interval`, `BaseCalendar`, built-in calendars, `BackfillContext`, and `BackfillModel`.
- Generic credential models and a `/credentials` Hydra registry for package extension.
- Generic extract task composition through `/tasks`, `/datasets`, and `/outputs` config selections.
- Handoff metadata: `ETLArtifact` for typed stage artifacts.
- Artifact IO contracts: `ArtifactExistsModel`, `ArtifactWriteModel`, `ArtifactPublishModel`, and `NoOpArtifactStore` for backend-neutral existence checks, writes, publication, and artifact URIs.
- File artifacts: `ArtifactMaterializeModel` and `ArtifactWriteFileModel` stream artifacts to and from local files. When the store exposes `head()`, materialization saves the source identity next to the downloaded file and reuses a cached file only when that saved identity still matches the source's version ID (or ETag) and size; otherwise it downloads again.
- Task and output composition: `ExtractTaskModel`, `LocalFileOutput`, `FsspecArtifactStore`, `NoOpArtifactStore`, and `/tasks` / `/outputs` config selections.
- Format-aware writes and cache handoffs: `LocalWriteModel`, `CachePutModel`, `CacheGetModel`, `PayloadCodec`, `LocalCacheStore`, and no-op cache defaults.
- Retry integration: compatibility exports for `ccflow` `RetryPolicy` and `RetryModel`; use `ccflow.evaluators.RetryEvaluator` for runtime evaluator retries.
- Execution policy: `ExecutionPolicy` for shared max-concurrency hints and rate spacing that evaluators and connector models can consume through the `/execution` Hydra group.
- Datasets: `DatasetDefinition` declares a date-partitioned dataset (key template, store, optional local copy, format, schema, and calendar of expected partitions) and provides keys, existence and missing-partition checks, explain records, writes of bytes or local files (streamed where the store supports it) with lineage sidecars, local-first reads, and Polars lazy scans over a date range (`pip install ccflow-etl[polars]`). Scans read Parquet partitions from each store's fsspec URL, local or object storage, after one listing per store. An optional expected Arrow schema, given as an fsspec-data reference or inline, is enforced on writes and lets a range be read as one scan (`pip install ccflow-etl[fsspec]`). `DatasetReadModel` exposes a range as a graph node. `key_prefix`, `resolved_store()` and `resolved_local_store()` give a dataset's listing prefix and its stores resolved from the registry; `resolve_model` and `artifact_uri` do the same for any registry path and store key.
- Partition planning: `DatasetInventory` lists a dataset's store once and reports missing partitions and stale ones, whose lineage sidecar records a source object (`uri` and `etag`) that has since changed in one of the declared source datasets; `latest_only` checks just the last partition, for datasets whose partitions are superseding snapshots, and `require_sidecars` plans present partitions that lack their lineage sidecar. Each inventory is a callable model on a `DateRangeContext` that returns a `DatasetInventoryResult`. `DatasetPlanModel` declares its inventories as dependencies over the same range and returns a `DatasetPlanResult` whose `rebuild` ranges are contexts for producing tasks; it builds nothing, and explain mode reads nothing. Current ETags come from a store's `list_objects` listing (`ccflow-s3` `S3ArtifactStore`).
- Run reporting: `RunSummary` for structured counts by status and artifact stage.
- Memory profiling: `MemoryProfileEvaluator` logs resident and traced memory, the models called, and the source lines whose allocations grew most, every `every` calls and when the outermost call returns. Add it to the CLI evaluators with `+evaluator=memory-profile` to find what holds memory in a long run; it uses `tracemalloc`, which slows evaluation. It is staged here until it moves to `ccflow` with the other evaluators.
- Memray and CPU profiling: `MemrayProfileEvaluator` tracks every allocation in the outermost model call, including those made by native extensions, then logs peak memory and the source lines holding the most memory at the peak. `CPUProfileEvaluator` profiles the same call with `pyinstrument` (sampling, low overhead, HTML report) or `cprofile` (deterministic, `.prof` file for `pstats`) and logs the functions with the most self time. Both save their capture to `output`, a `ccflow-fsspec` `FileSystemPath` such as `s3://bucket/profiles` or a registered filesystem with a path, and only log when `output` is not set. Add them with `+evaluator=memray-profile` or `+evaluator=cpu-profile`, which save under `file:///tmp/ccflow-profiles`. They need `pip install ccflow-etl[profile]`; Memray runs on Linux and macOS only.

## Documentation

- [CLI And Config](docs/src/cli.md)
- [Building Pipelines](docs/src/pipelines.md)
- [Backfills And Calendars](docs/src/backfills.md)
- [Handoffs, Formats, And Reliability](docs/src/handoffs.md)
- [API Reference](docs/src/api.md)
- [Development](docs/src/development.md)

## Package Boundaries

`ccflow-etl` owns domain-neutral ETL contracts, generic credential shapes, and helpers. It does not own application workflows, provider clients, connector clients, provider-specific credential semantics, catalogs of which datasets exist, dataset-specific schemas, run reporting evaluators, checkpointing, or domain-specific rules. Durable store implementations should live in connector packages and integrate through generic cache and artifact IO contracts.
