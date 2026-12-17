# nmetl (package core)

## Overview
`nmetl` is the ETL/pipeline layer built on top of `pycypher`: it defines a
Pydantic-validated YAML pipeline configuration schema (`config.py`), an
undoable in-memory pipeline-config editor with YAML round-tripping
(`pipeline_builder.py`), configuration validation with legacy-format
migration hints (`validation.py`), data-source introspection/sampling for
interactive previews (`introspector.py`, `data_preview.py`), a stdlib-only
HTTP health/readiness/metrics server (`health_server.py`), the ad-hoc
`nmetl query` CLI subcommand implementation (`_cli_query.py`), the
top-level `nmetl` Click CLI assembly (`nmetl_cli.py`), and an interactive
readline-based Cypher REPL (`repl.py`). The optional Neo4j write sink and
the full modular CLI subcommand tree each live in their own subpackage.

## Interface
- `PipelineConfig`: root Pydantic model (`version`, `project`, `sources`,
  `functions`, `queries`, `output`, `backend_engine`, `relation_engine`,
  `state_fips`); `load_with_sources` loads config and eagerly reads all
  data sources into Arrow tables [config.py:PipelineConfig]
- `load_pipeline_config`: loads+validates a YAML pipeline config file
  [config.py:load_pipeline_config]
- `EntitySourceConfig`/`RelationshipSourceConfig`/`SourcesConfig`/
  `QueryConfig`/`OutputConfig`/`FunctionConfig`/`ProjectConfig`/
  `ErrorHandlingPolicy`: pydantic sub-models and the fail/warn/skip policy
  enum [config.py]
- `PipelineBuilder`: `add_entity_source`/`remove_entity_source`/
  `update_entity_source`, `add_relationship_source`/`add_query`/
  `add_output`, `undo`/`redo`, `snapshot`/`diff`/`restore`, `validate`,
  `history`, `to_yaml`, `save` — an editable, undoable wrapper around a
  `PipelineConfig` [pipeline_builder.py:PipelineBuilder]
- `validate_config_dict`/`validate_config`: Pydantic + semantic
  cross-reference validation returning a `ValidationResult`;
  `validate_field` for single-field real-time editor feedback;
  `detect_legacy_format`/`suggest_migration` for pre-v1.0 config migration
  guidance [validation.py]
- `DataSourceIntrospector`: `get_schema`/`sample`/`get_column_stats` over a
  URI, Arrow table, or DataFrame [introspector.py:DataSourceIntrospector]
- `DataSampler`: `sample`/`schema`/`column_stats`/`all_column_stats` for
  CSV/Parquet/JSON files or in-memory tables via DuckDB
  [data_preview.py:DataSampler]; `QueryTester` builds a sampled
  `ContextBuilder` context and runs a Cypher query, returning a
  `QueryResult` [data_preview.py:QueryTester]; `PreviewCache`: LRU cache of
  Arrow table previews [data_preview.py:PreviewCache]
- `register()` (in `_cli_query.py`) attaches the `query` Click subcommand
  (`--entity`/`--rel`/`--output`/`--format`/`--timeout`/`--profile`/
  `--explain`) [_cli_query.py:register]
- `run_health_server`: blocking stdlib `HTTPServer` exposing `/health`,
  `/ready`, `/metrics` [health_server.py:run_health_server]
- `cli`/`main`: top-level Click group and console-script entry point,
  assembling `run`/`validate`/`list-queries`/`functions`/`parse`/`schema`/
  `metrics`/`config`/`health`/`health-server`/`format-query`/`repl`/
  `compat-check` [nmetl_cli.py:cli] — this thin module largely re-dispatches
  to the fuller implementation in [`cli/`](./cli/README.md)
- `CypherRepl`: `cmd.Cmd`-based interactive Cypher shell with
  `do_help`/`do_schema`/`do_tables`/`do_functions`/`do_metrics`/
  `do_history`/`do_search`/`do_format`/`do_template`/`do_batch`/
  `do_examples`/`do_load`/`do_clear`/`do_quit`/`do_exit`/`do_EOF`
  [repl.py:CypherRepl]
- Package root (`__init__.py`) re-exports `load_pipeline_config`,
  `validate_config`, `validate_config_dict` [__init__.py:load_pipeline_config]
- Subpackages: [`cli/`](./cli/README.md) (the full modular Click subcommand
  tree) and [`sinks/`](./sinks/README.md) (the optional Neo4j write sink)
- Links: parent package [`../../README.md`](../../README.md); depends on
  [`pycypher`](../../../pycypher/src/pycypher/README.md) for query parsing
  and execution and [`shared`](../../../shared/src/shared/README.md) for
  logging/metrics/tracing.

## Invariants
- `PipelineConfig.load_with_sources` always re-raises `SecurityError`
  regardless of the configured `on_error` policy — security failures are
  never swallowed [config.py:PipelineConfig.load_with_sources]
- `_validate_import_path` rejects any import path whose top-level module is
  in `_BLOCKED_IMPORT_MODULES`, or that is not a dotted identifier
  [config.py:_validate_import_path]
- `SourcesConfig.check_unique_source_ids` raises `ValueError` if any source
  id is duplicated across entity and relationship sources
  [config.py:SourcesConfig.check_unique_source_ids]
- `PipelineConfig.check_version` raises for malformed or unsupported newer
  major version strings, but only warns (`FutureWarning`) for unknown minor
  versions within a supported major [config.py:PipelineConfig.check_version]
- Every mutating `PipelineBuilder` operation deep-copies pre-state onto the
  undo stack and clears the redo stack first, so undo/redo stay consistent;
  `undo`/`redo` raise `IndexError` (never silently no-op) on an empty stack
  [pipeline_builder.py:PipelineBuilder._record_operation]
- `PipelineBuilder.add_entity_source`/`add_relationship_source` reject
  duplicate `source_id` values before mutating config
  [pipeline_builder.py:_source_id_exists]
- `validate_config_dict` only runs semantic validation if Pydantic
  (syntactic) validation already succeeded; `ValidationResult.is_valid` is
  true iff there are zero blocking errors — warnings never affect validity
  [validation.py:validate_config_dict]
- `DataSampler._duckdb_read_fn` restricts file sampling to
  `.csv`/`.parquet`/`.json`, raising `ValueError` otherwise; `sample`
  returns the table unsampled whenever the requested `n` meets/exceeds the
  total row count [data_preview.py:DataSampler]
- `_handle_health`/`_handle_ready` return HTTP 503 only when health status
  is exactly `"unhealthy"`; `"degraded"` is treated as healthy for these
  probes [health_server.py:_handle_health]
- `_eager_validate_uri` raises `SecurityError` (via `validate_uri_scheme`)
  for dangerous/private-network URI schemes before any network call is
  made, for both CLI and REPL entity/relationship sources
  [nmetl_cli.py:_eager_validate_uri]
- `CypherRepl._execute_query` refuses to run a query (prints a message,
  does not raise) when no data context has been built yet
  [repl.py:CypherRepl._execute_query]

## Side Effects
- `load_pipeline_config`/`PipelineConfig.load_with_sources` read a YAML
  file and external data sources (disk/network/SQL) from URIs, and log
  warnings for blocked env-var substitutions or skipped sources
  [config.py:load_pipeline_config]
- `PipelineBuilder.save` writes the serialized YAML config to a filesystem
  path and marks the builder clean [pipeline_builder.py:save]
- `DataSampler`/`DataSourceIntrospector` open DuckDB connections and
  execute SQL against files or registered in-memory tables
  [data_preview.py:DataSampler], [introspector.py:DataSourceIntrospector._load]
- `_cli_query.py:query`/`_emit_results`/`_print_markdown_table`/
  `_print_dot_graph` echo progress to stdout and write CSV/Parquet/JSON/
  markdown/dot output to disk via `write_dataframe_to_uri` or stdout
  [_cli_query.py]
- `run_health_server` binds/listens on a TCP host:port via
  `HTTPServer.serve_forever` (blocking) and logs via `LOGGER.info`; the
  `/metrics` handler reads global `QUERY_METRICS` state and renders it via
  `PrometheusExporter` [health_server.py:run_health_server]
- `repl.py:CypherRepl` reads/writes a readline history file at
  `~/.pycypher/repl_history`, mutates global `readline` module state,
  reads `PYCYPHER_REPL_MAX_ROWS`, reads query files from disk, and prints
  extensively to stdout via `click.echo` [repl.py:CypherRepl]
- `nmetl_cli.py:cli` mutates global logging level of `shared.logger.LOGGER`
  based on `--verbose`/`--debug`; `health_server` starts a blocking HTTP
  listener; `run`/`validate`/`list_queries`/`schema`/`query` read
  config/data files and write output files via delegated impl modules
  [nmetl_cli.py]

## Verification
- Run: `uv run pytest packages/nmetl/tests` for the full `nmetl` package
  suite (see [`cli/README.md`](./cli/README.md) and
  [`sinks/README.md`](./sinks/README.md) for narrower, feature-specific
  subsets of this same test directory)
