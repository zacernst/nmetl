# ingestion

## Overview
Implements `pycypher`'s data-ingestion layer: a fluent `ContextBuilder` that
assembles a relational `Context` from entity and relationship sources (with
optional memory-bounded streaming and multi-source merging); a `DataSource`
abstraction (`data_sources.py`) that dispatches file/SQL/DataFrame/Arrow
inputs by URI/scheme/extension and reads them via DuckDB into Arrow tables; a
companion `security.py` module that validates and sanitizes URIs, SQL
queries, SQL identifiers, and file paths to block SQL injection, path
traversal, and SSRF; a DuckDB-backed file/SQL reader (`duckdb_reader.py`);
Arrow normalization utilities (`arrow_utils.py`); a lazy streaming-entity
proxy (`streaming_entity.py`); and output writers for query results
(`output_writer.py`).

## Interface
- `ContextBuilder`: `add_entity`, `add_relationship`, `from_dict` classmethod,
  `build` [context_builder.py:ContextBuilder]
- `DuckDBReader`: static-method class — `from_csv`, `from_parquet`,
  `from_json`, `from_sql`, `from_dataframe`, `from_arrow`
  [duckdb_reader.py:DuckDBReader]
- `LazyEntitySource`: proxy class (`columns`, `column_names`, `__len__`,
  `to_pandas`) [streaming_entity.py:LazyEntitySource]
- `is_streaming_source`, `context_has_streaming_source`,
  `register_streaming_entity` [streaming_entity.py:register_streaming_entity]
- `normalize_entity_table`, `normalize_relationship_table`,
  `infer_attribute_map` [arrow_utils.py:normalize_entity_table]
- `OutputFormat` (`CSV`/`PARQUET`/`JSON` StrEnum), `write_dataframe_to_uri`,
  `write_relation_to_uri` [output_writer.py:OutputFormat]
- `Format` (abstract, with `CsvFormat`/`ParquetFormat`/`JsonFormat`),
  `DataSource` (abstract, with `FileDataSource`/`SqlDataSource`/
  `DataFrameDataSource`/`ArrowDataSource`), `data_source_from_uri` factory,
  `SQL_SCHEMES`, `SUPPORTED_EXTENSIONS` [data_sources.py]
- `SecurityError` (re-exported from `pycypher.exceptions`),
  `sanitize_file_path`, `validate_sql_query`, `sanitize_sql_identifier`,
  `validate_uri_scheme`, `escape_sql_string_literal`,
  `parameterize_duckdb_query`, `mask_uri_credentials`,
  `enable_security_log`, `security_event_log`, `is_security_log_enabled`,
  `SECURITY_LOGGER` [security.py]
- Package `__init__.py` re-exports `ContextBuilder`, `DuckDBReader`,
  `OutputFormat`, `write_dataframe_to_uri`, `data_source_from_uri`,
  `Format`/`DataSource` classes, and a `__getattr__` that redirects
  moved `nmetl` names [__init__.py:__all__]

## Invariants
- `ContextBuilder.add_entity`'s `streaming=True` path requires a file/URI
  source and `backend="duckdb"`; both are re-checked at build time and fall
  back to an eager read instead of raising
  [context_builder.py:_attach_streaming_entities]
- Merging entity tables sharing a label requires every source to have
  declared an explicit `id_col`; if any lacks one, only the last-registered
  source's data is kept instead of joining
  [context_builder.py:_merge_entity_tables]
- `normalize_entity_table` raises `ValueError` if `id_col` is given but
  absent from the table's columns [arrow_utils.py:normalize_entity_table]
- `normalize_relationship_table` raises `ValueError` if `source_col` or
  `target_col` is missing from the table
  [arrow_utils.py:normalize_relationship_table]
- `register_streaming_entity` raises `ValueError` if `id_col` is not among
  the source's columns [streaming_entity.py:register_streaming_entity]
- `write_relation_to_uri` raises `TypeError` unless `relation` is a
  `DuckDBLazyFrame` [output_writer.py:write_relation_to_uri]
- `data_source_from_uri` raises `ValueError` if a SQL-scheme URI is given
  without `query`; raises `WrongCypherTypeError` if `uri` is not
  str/DataFrame/Table; raises `ValueError` for an unrecognized file
  extension [data_sources.py:data_source_from_uri]
- `DuckDBReader.from_csv`/`from_parquet`/`from_json`/`from_sql` raise
  `SecurityError` if path/query/connection-string validation fails
  [duckdb_reader.py:from_csv]
- `sanitize_file_path` rejects an empty path, `..` traversal (pre- and
  post-resolve), and access to sensitive prefixes (`/etc/`, `/root/`,
  `/proc/`, etc.), re-checked after symlink resolution
  [security.py:sanitize_file_path]
- `validate_sql_query` only permits queries starting with `select`/`with`,
  rejects empty/comment-only queries, and rejects multiple unquoted
  semicolons or a mid-query semicolon [security.py:validate_sql_query]
- `_reject_dangerous_table_functions` raises `SecurityError` if a query
  calls file/metadata table functions (`read_csv`, `glob`, `parquet_scan`,
  `duckdb_*`, `pg_*`, `pragma_*`, `information_schema`, etc.)
  [security.py:_reject_dangerous_table_functions]
- `sanitize_sql_identifier` raises `SecurityError` on an empty identifier,
  NUL byte, pattern mismatch (`^[a-zA-Z_][a-zA-Z0-9_]*$`), or SQL reserved
  word / `sp_`/`xp_` prefix [security.py:sanitize_sql_identifier]
- `_check_ssrf_hostname` raises `SecurityError` for internal hostnames,
  private/loopback/link-local/reserved IPs, or unresolvable DNS (fail-closed)
  [security.py:_check_ssrf_hostname]

## Side Effects
- Opens a fresh in-process DuckDB connection per call (via context manager)
  for every `DuckDBReader` read method [duckdb_reader.py:DuckDBReader]
- `register_streaming_entity` issues `DROP`/`CREATE`/`ALTER TABLE`
  statements against the backend's DuckDB connection, mutating on-disk/
  registry state [streaming_entity.py:register_streaming_entity]
- `write_dataframe_to_uri` writes CSV/Parquet/JSON files to disk and creates
  parent directories [output_writer.py:write_dataframe_to_uri]
- `write_relation_to_uri` streams a DuckDB relation to disk via
  `COPY ... TO`, creating/dropping a temporary view on the connection
  [output_writer.py:write_relation_to_uri]
- `FileDataSource.read` imports `duckdb`, opens a connection, runs
  `SET arrow_large_buffer_size`, creates views, and executes SQL against the
  filesystem/network path [data_sources.py:FileDataSource.read]
- `SqlDataSource.read` opens a `duckdb.connect(uri)` to an external database
  (postgresql/mysql/sqlite/duckdb) and executes the query
  [data_sources.py:SqlDataSource.read]
- `security_event_log` writes structured JSON warning log lines to the
  `pycypher.security` logger (gated by `is_security_log_enabled`)
  [security.py:security_event_log]
- `enable_security_log` mutates module-level logger state by adding a
  `StreamHandler` (writes to stderr) and setting level/propagate
  [security.py:enable_security_log]
- Reads the `PYCYPHER_SECURITY_LOG` environment variable at import time and
  may auto-enable logging as a side effect
  [security.py:PYCYPHER_SECURITY_LOG]
- `_check_ssrf_hostname` performs DNS resolution via
  `socket.getaddrinfo` (network/system call)
  [security.py:_check_ssrf_hostname]
- `ContextBuilder.build` dynamically imports and may read env-derived
  memory-limit configuration when selecting a scratch (file-backed) DuckDB
  database [context_builder.py:build]
- Various `LOGGER.warning`/`debug` calls for plaintext-password SQL
  connection strings, duplicate `__ID__` drops, backend fallback, and
  column-name collisions [duckdb_reader.py:from_sql]

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
