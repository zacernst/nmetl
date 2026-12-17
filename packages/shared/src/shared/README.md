# shared

## Overview
`shared` supplies cross-cutting infrastructure consumed by both `pycypher`
and `nmetl`: an in-process thread-safe query-metrics collector with
diagnostics (`metrics.py`), pluggable Prometheus/StatsD/JSON metrics
export adapters (`exporters.py`), zero-config OpenTelemetry tracing
(`otel.py`), optional Pyroscope profiling bootstrap (`telemetry.py`), a
multi-agent file-intent conflict registry (`file_intent.py`), an
HMAC-chained append-only audit log (`audit_chain.py`), generic helper
utilities (`helpers.py`), centralized Rich/JSON logging with query-ID
correlation (`logger.py`), a deprecation-warning decorator
(`deprecation.py`), and API-surface snapshot/diff tooling plus Neo4j
Cypher-dialect compatibility notes (`compat.py`). This is a flat package
with no subdirectories; `__init__.py` only declares submodule names in
`__all__` and performs no imports/re-exports of its own.

## Interface
- `QUERY_METRICS`: module-level `QueryMetrics` singleton with
  `record_query`/`record_error`/`update_cache_stats`/`snapshot`/`reset`
  [metrics.py:QUERY_METRICS]; `MetricsSnapshot`: frozen dataclass with
  `summary`/`health_status`/`diagnostic_report`/`to_dict`
  [metrics.py:MetricsSnapshot]; `get_rss_mb`/`SLOW_QUERY_THRESHOLD_S`
  [metrics.py:get_rss_mb]
- `MetricsExporter` Protocol; `PrometheusExporter.render`/`export`;
  `StatsDExporter.export` (UDP); `JSONFileExporter.export` (JSON-lines);
  `get_exporters()` env-driven factory; `export_once(snapshot)`
  [exporters.py:get_exporters]
- `NEO4J_COMPAT_NOTES`; `SymbolInfo`/`APISurface` dataclasses;
  `snapshot_api_surface(module_name)`; `save_snapshot`/`load_snapshot`;
  `SurfaceDiff` (`has_breaking_changes`, `summary`); `diff_surfaces(old,
  new)`; `check_neo4j_compat(feature)` [compat.py:snapshot_api_surface]
- `OTEL_ENABLED`; `get_tracer()`; `trace_query`/`trace_phase` context
  managers; `record_metrics_to_span` [otel.py:get_tracer]
- `telemetry.py`: import-time conditional Pyroscope profiler bootstrap
  (no stable public call surface beyond import side effects) [telemetry.py]
- `RiskLevel` enum; `Intent`/`RegistrationResult` frozen dataclasses;
  `IntentRegistry` (`assess_risk`, `register`, `get_intents`,
  `get_agent_intents`, `get_conflicts`, `release`, `release_all`, `clear`,
  `summary`) [file_intent.py:IntentRegistry]
- `RotationRecord`/`AuditRecord` dataclasses; `ChainedAuditLog` (`append`,
  `rotate`, `verify`, `tail`, `length`/`total_appended`/`max_records`/
  `rotation_count`/`rotations`) [audit_chain.py:ChainedAuditLog]
- `is_null_value`/`is_null_raw_list`; `suggest_close_match`; `ensure_uri`;
  `decode`/`encode` (base64<->JSON only); `ensure_bytes` [helpers.py]
- `LOGGING_LEVEL`; `LOGGER` (centralized configured `logging.Logger`);
  `set_query_id`/`get_query_id`/`reset_query_id` (contextvar-based query
  correlation) [logger.py:LOGGER]
- `deprecated` decorator; `emit_deprecation` standalone helper
  [deprecation.py:deprecated]
- `__all__` in `__init__.py` lists the submodule names only
  [__init__.py:__all__]

## Invariants
- All `QueryMetrics` mutating methods acquire `self._lock` first,
  enforcing thread safety; they are no-ops whenever module-level
  `_ENABLED` is `False` [metrics.py:QueryMetrics]
- Rolling sample buffers in `QueryMetrics` are capped at `_MAX_SAMPLES =
  1000`, trimmed to the newest half once exceeded; `MetricsSnapshot` is an
  immutable frozen dataclass producible only via `QueryMetrics.snapshot()`
  [metrics.py:QueryMetrics.record_query]
- `diff_surfaces` only reports a symbol as "changed" when the old
  signature is not `None`, avoiding false positives for constants
  [compat.py:diff_surfaces]
- `get_tracer()` always returns a usable tracer (`_NullTracer` fallback),
  never `None`; `trace_query` truncates `db.statement` to 500 chars and
  logs only parameter keys, never values; tracing activates only if
  `PYCYPHER_OTEL_ENABLED` is truthy AND the `opentelemetry` import/config
  succeeds, else it silently falls back to no-op [otel.py]
- `IntentRegistry.assess_risk` precedence is fixed: pattern match -> HIGH;
  else nonexistent file -> LOW; else MEDIUM; all registry mutations/reads
  are guarded by `self._lock` [file_intent.py:IntentRegistry.assess_risk]
- `ChainedAuditLog.append` auto-rotates (moving records into a
  `RotationRecord`) once `max_records` is reached; `verify` requires each
  record's `previous_hmac` to equal the prior record's `hmac_signature`
  (or the last rotation's `last_hmac` at a boundary) and its own HMAC to
  match a freshly recomputed signature [audit_chain.py:ChainedAuditLog]
- `helpers.decode` only accepts valid base64-encoded JSON (raises
  `ValueError` otherwise — no pickle deserialization is ever performed);
  `helpers.encode` only accepts JSON-serializable objects
  [helpers.py:decode]
- `_ThreadSafeRichHandler.emit` serializes all `emit()` calls under a lock
  and swallows `OSError`, so logging from daemon threads cannot crash the
  process [logger.py:_ThreadSafeRichHandler.emit]
- `deprecated` always emits the warning before delegating to the original
  callable/constructor, for both class and function targets
  [deprecation.py:deprecated]

## Side Effects
- `metrics.py` reads `PYCYPHER_SLOW_QUERY_MS`/`PYCYPHER_METRICS_ENABLED`
  env vars and calls `os.uname()` at import time; `get_rss_mb()` invokes
  `resource.getrusage()` (syscall); `record_query` logs a warning on
  slow-query threshold breach [metrics.py]
- `exporters.py` reads `PYCYPHER_METRICS_EXPORT`/`PYCYPHER_METRICS_PREFIX`/
  `PYCYPHER_STATSD_HOST`/`PYCYPHER_STATSD_PORT`/
  `PYCYPHER_METRICS_JSON_PATH`; `StatsDExporter` opens/reuses a UDP socket
  and sends over the network (swallowing `OSError`); `JSONFileExporter`
  appends JSON lines to disk; `export_once` catches and logs any
  individual exporter's exception rather than propagating it [exporters.py]
- `compat.py:snapshot_api_surface` dynamically imports an arbitrary module
  via `importlib.import_module`; `save_snapshot`/`load_snapshot` perform
  disk file I/O [compat.py]
- `otel.py` reads `PYCYPHER_OTEL_ENABLED`/`OTEL_SERVICE_NAME`, conditionally
  imports `opentelemetry` and creates a module-level tracer singleton at
  import time; actual span export over the network happens externally via
  standard `OTEL_*` configuration [otel.py]
- `telemetry.py` reads `PYROSCOPE_ENABLED`/`PYROSCOPE_APP_NAME`/
  `PYROSCOPE_SERVER`/`PYROSCOPE_SAMPLE_RATE` and, at import time,
  conditionally calls `pyroscope.configure(...)`, starting a background
  profiler that exports samples over the network and can spawn/track
  subprocesses (`detect_subprocesses=True`) [telemetry.py]
- `file_intent.py:IntentRegistry` mutates an in-memory dict as
  shared/global registry state under a `threading.Lock` [file_intent.py]
- `audit_chain.py:_resolve_hmac_key` reads
  `PYCYPHER_AUDIT_HMAC_KEY`/`PYCYPHER_AUDIT_MAX_RECORDS`, logging a warning
  and generating an ephemeral random key via `secrets.token_bytes` when no
  key is configured; `ChainedAuditLog` otherwise only mutates in-memory
  state (no disk persistence) [audit_chain.py]
- `helpers.py:ensure_uri` logs the credential-redacted parsed URI;
  `helpers.py:encode` logs via `LOGGER.error` on failure [helpers.py]
- `logger.py:LOGGER` reads `PYCYPHER_LOG_LEVEL`/`PYCYPHER_LOG_FORMAT` and,
  at import time, attaches a handler (Rich-to-stderr or JSON
  `StreamHandler`) plus a query-id filter to a module-level global logger,
  writing to stderr on every call [logger.py:LOGGER]
- `deprecation.py:emit_deprecation` emits via `warnings.warn` (visibility
  depends on the active warning filters) [deprecation.py:emit_deprecation]

## Verification
- There is no dedicated test directory for this package; it is exercised
  by the repository-root test suite (23+ files under `tests/` import
  `shared`). Run: `uv run pytest tests`
