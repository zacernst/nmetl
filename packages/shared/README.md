# shared

Shared utilities, logging, metrics, and observability for the PyCypher ecosystem.

## What is this?

The `shared` package provides cross-cutting infrastructure used by `pycypher` and `nmetl`. It has minimal dependencies (only `rich`) and covers logging, metrics collection, telemetry, and common helpers.

## Installation

Installed automatically as a workspace dependency when you run ``uv sync``
from the monorepo root. See the [root README](../../README.md) for setup instructions.

## Modules

### `shared.logger`

Centralized logging with Rich console formatting or JSON-lines output.

```python
from shared.logger import LOGGER

LOGGER.info("Processing query", extra={"query_id": "abc-123"})
```

Configure via environment variables:

- `PYCYPHER_LOG_LEVEL` -- logging level (default: `WARNING`)
- `PYCYPHER_LOG_FORMAT` -- `rich` (default) or `json`

### `shared.metrics`

Lightweight, thread-safe query metrics collector.

```python
from shared.metrics import QUERY_METRICS

snapshot = QUERY_METRICS.snapshot()
print(snapshot.summary())
```

Tracks query counts, timing percentiles (p50/p90/p99), throughput, cache hit rates, memory usage, and error breakdowns.

### `shared.exporters`

Pluggable metrics export to Prometheus, StatsD, or JSON files.

```bash
export PYCYPHER_METRICS_EXPORT=prometheus,statsd
```

### `shared.otel`

Optional OpenTelemetry distributed tracing (graceful no-op if not installed).

```bash
export PYCYPHER_OTEL_ENABLED=1
```

### `shared.helpers`

Common utilities: null checks, string matching, URI handling, base64 encoding.

### `shared.deprecation`

Standardized deprecation warnings with a `@deprecated()` decorator.

### `shared.compat`

API surface snapshot and diff tools for detecting breaking changes.

## Tests

```bash
uv run pytest tests
```

There is no package-local `tests/` directory; `shared` is exercised by the
repository-root suite (23+ files under `tests/` import `shared`).

## Subdirectories & System Boundaries

- [`src/shared/`](src/shared/README.md) — the package implementation (a
  flat module set: `metrics.py`, `exporters.py`, `otel.py`, `telemetry.py`,
  `file_intent.py`, `audit_chain.py`, `helpers.py`, `logger.py`,
  `deprecation.py`, `compat.py`); grounded Interface/Invariants/Side
  Effects live in that contract file.
- Downstream dependents: both [`pycypher`](../pycypher/README.md) and
  [`nmetl`](../nmetl/README.md) depend on `shared`; `shared` depends on
  neither.

## Global Invariants

- All mutating state here (metrics collector, file-intent registry,
  audit-chain log) is protected by explicit locks for thread safety; the
  audit-chain's HMAC verification chain and the metrics collector's
  sample-buffer capping are the two most load-bearing invariants — see
  [`src/shared/README.md`](src/shared/README.md) Invariants for the full,
  file-grounded list.

## Global Side Effects

- Reads numerous `PYCYPHER_*`/`OTEL_*`/`PYROSCOPE_*` environment variables
  at import time; may open a UDP socket (StatsD export), write JSON-lines
  metrics files to disk, or start a background profiler
  (`telemetry.py`/Pyroscope); configures the shared `LOGGER` at import
  time. Full, per-module detail is in
  [`src/shared/README.md`](src/shared/README.md).

## Documentation

Full docs: [https://zacernst.github.io/pycypher/](https://zacernst.github.io/pycypher/)

## License

MIT
