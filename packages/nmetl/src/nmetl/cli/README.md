# cli

## Overview
Implements the full `nmetl` Click CLI as a set of modular subcommand
groups: `main.py` assembles the top-level `click.group` and wires logging;
`pipeline.py` provides pipeline `run`/`validate`/`list-queries`;
`security.py` provides `security-check` for static YAML config scanning;
`system.py` provides `metrics`/`config`/`show-config`/`health`/
`health-server`; `query.py` provides ad-hoc `parse`/`query`/`format-query`;
`schema.py` provides `functions`/`schema`; `interactive.py` provides `repl`;
and `common.py` centralizes CLI error translation/exit-code helpers shared
across all of the above subcommands.

## Interface
- `cli`: top-level `click.group` entry point registering all subcommands
  and configuring logging via `--verbose`/`--debug` [main.py:cli]
- `SuggestingGroup`: custom `click.Group` subclass overriding
  `resolve_command` to suggest close-match command names
  [main.py:SuggestingGroup]
- `run` (`run_impl`): executes a pipeline from a YAML `CONFIG`, with
  `--dry-run`, `--query-id` (repeatable), `--output-dir`, `--on-error`,
  `--verbose` [pipeline.py:run]
- `validate`: validates a pipeline `CONFIG` against the schema, with
  `--verbose` [pipeline.py:validate]
- `list-queries`: lists queries in `CONFIG`, with `--deps` for
  dependency-order analysis [pipeline.py:list_queries]
- `security-check`: scans `CONFIG` for insecure URLs/credentials/globs,
  with `--severity`, `--fail-on`, `--json` [security.py:security_check]
- `metrics`, `config`, `show-config`, `health`, `health-server`: report or
  serve runtime metrics, configuration, and health status
  [system.py:metrics]
- `parse`: parses a Cypher query and prints its AST (optionally JSON), with
  optional `--validate` semantic validation [query.py:parse]
- `query`: executes a Cypher query against ad-hoc `--entity`/
  `--relationship` sources, with `--profile`/`--explain` modes, delegating
  default execution to `nmetl.nmetl_cli.query` [query.py:query]
- `format-query`: formats/lints a Cypher query string, with `--check`/
  `--lint` [query.py:format_query]
- `functions`: lists scalar and aggregation Cypher functions, with
  `--verbose`/`--json` [schema.py:functions]
- `schema`: inspects graph schema from `--entity`/`--rel` data sources and
  renders it as table, dot (Graphviz), or JSON, optionally to `--output`
  [schema.py:schema]
- `compat-check`: snapshots/diffs the PyCypher public API surface or
  reports Neo4j Cypher feature compatibility [utility.py:compat_check]
- `repl`: starts an interactive Cypher REPL (`nmetl.repl.CypherRepl`) over
  `--entity`/`--rel` sources [interactive.py:repl]
- `cli_error`, `load_data_source`, `load_config`, `ErrorPolicyTracker`,
  `format_validation_errors`, `translate_duckdb_error`,
  `match_error_label`/`get_pipeline_error_label`/`get_adhoc_error_label`:
  shared error-translation and loading helpers [common.py]
- Links: parent package [`../README.md`](../README.md); depends on
  [`pycypher`](../../../../pycypher/src/pycypher/README.md) for query
  execution and [`shared`](../../../../shared/src/shared/README.md) for
  logging/metrics.

## Invariants
- `_load_query_text` requires local query source paths to resolve within
  `config_dir` (path-traversal guard); raises `ValueError` if the resolved
  path escapes it [pipeline.py:_load_query_text]
- `_try_streaming_run` only engages when `pipeline_config.backend_engine ==
  'duckdb'`; once the relation engine is enabled there is no in-memory
  fallback — an unsupported query becomes a per-query error under the
  `--on-error` policy [pipeline.py:_try_streaming_run]
- `run_impl` returns before any data is loaded or query executed when
  `dry_run` is set [pipeline.py:run_impl]
- `_reorder_queries_by_dependency` falls back to original YAML query order
  on any dependency-analysis exception (parse error, cycle, etc.), never
  raises [pipeline.py:_reorder_queries_by_dependency]
- `security_check` severity/fail-on comparisons use a fixed
  `severity_order` list (`INFO<LOW<MEDIUM<HIGH`); exits via
  `SystemExit(1)` only if a finding's severity index is `>= fail_on` index
  [security.py:security_check]
- `health_impl` exits with `sys.exit(status_order[overall])` so the process
  exit code reflects aggregate health across metrics/memory/uptime/cache
  checks [system.py:health_impl]
- `schema_impl` requires at least one `--entity` source (or `--rel`), else
  calls `cli_error` and exits before building any `ContextBuilder`
  [schema.py:schema_impl]
- `ErrorPolicyTracker.handle` under `policy == 'fail'` always calls
  `sys.exit(1)` and never returns `False`; under `'warn'`/`'skip'` it always
  sets `self.failed = True` and returns `True` [common.py:ErrorPolicyTracker.handle]
- `match_error_label` iterates `PYCYPHER_ERROR_LABELS` before
  `builtin_labels`, so PyCypher-specific exception types always take
  precedence over generic built-in exception labels [common.py:match_error_label]
- When `--explain` is set on `query`, the query is parsed/validated only
  and never executed [query.py:query]

## Side Effects
- `_load_query_text` performs disk I/O (`Path.read_text`) for local query
  files, or a network fetch via `fsspec.open` for remote URI schemes
  [pipeline.py:_load_query_text]
- `_register_user_functions` dynamically imports a module via
  `importlib.import_module` and mutates the global user-function registry
  via `register_user_function` [pipeline.py:_register_user_functions]
- `_try_streaming_run` creates/removes a scratch DuckDB file on disk and
  streams query output to sink URIs (disk or network I/O)
  [pipeline.py:_try_streaming_run]
- `run_impl` writes result dataframes to output URIs via
  `write_dataframe_to_uri` (disk/network I/O) and logs via
  `shared.logger.LOGGER` [pipeline.py:run_impl]
- `config_impl`/`show_config` read process environment variables via
  `os.environ.get` for every entry in `CONFIG_REGISTRY`/settings list
  [system.py:config_impl]
- `health_impl` reads OS resource usage via `resource.getrusage` (syscall)
  and the global `QUERY_METRICS` singleton snapshot, then calls
  `sys.exit` with a status code [system.py:health_impl]
- `health_server_impl` starts a blocking HTTP server bound to a host:port,
  opening a network listening socket [system.py:health_server_impl]
- `schema_impl` writes schema output to disk via `output_path.write_text`
  when `--output` is given, otherwise writes to stdout via `click.echo`
  [schema.py:schema_impl]
- `cli_error`/`ErrorPolicyTracker.handle` call `sys.exit`, terminating the
  process [common.py:cli_error]
- `repl_impl` starts a blocking interactive `cmdloop()` session reading
  from stdin/readline [interactive.py:repl_impl]
- `main.py:cli` mutates global logging configuration via
  `logging.basicConfig(level=...)` when `--verbose`/`--debug` is passed
  [main.py:cli]
- `compat_check_impl` writes an API snapshot JSON file to disk via
  `save_snapshot` when `--snapshot` is given, and reads a snapshot file
  from disk when `--diff` is given [utility.py:compat_check_impl]

## Verification
- Run: `uv run pytest packages/nmetl/tests/test_cli_error_translation.py
  packages/nmetl/tests/test_cli_power_features.py
  packages/nmetl/tests/test_cli_suggestions.py
  packages/nmetl/tests/test_error_handling_cli.py
  packages/nmetl/tests/test_nmetl_cli_coverage.py
  packages/nmetl/tests/test_nmetl_cli_query.py
  packages/nmetl/tests/test_nmetl_cli_run.py
  packages/nmetl/tests/test_security_check_cli.py
  packages/nmetl/tests/test_show_config_cli.py
  packages/nmetl/tests/test_user_scalar_functions_cli.py`
  (subset of `packages/nmetl/tests`; see `../../../README.md` for the full
  suite command)
