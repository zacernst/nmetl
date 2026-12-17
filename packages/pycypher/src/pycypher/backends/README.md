# backends

## Overview
Provides pluggable dataframe-backend adapters that implement a common
`BackendEngine`-style method surface (scan, filter, join, aggregate, sort,
etc.) over pandas, Polars, PySpark, and DuckDB, so the rest of `pycypher` can
execute the relational algebra produced by query planning against whichever
backend a pipeline is configured to use. `table_registry.py` additionally owns
materialising a `Context`'s entity/relationship sources into physical DuckDB
tables, and `_helpers.py` centralizes small cross-backend utilities including
SQL-identifier validation.

## Interface
- `PandasBackend`, `DuckDBBackend`, `PolarsBackend`, `SparkBackend`
  re-exported from the package [__init__.py]
- `PandasBackend`: default pandas-based backend (`scan_entity`, `filter`,
  `join`, `rename`, `concat`, `distinct`, `assign_column`, `drop_columns`,
  `aggregate`, `sort`, `limit`, `skip`, `to_pandas`, `row_count`, `is_empty`,
  `memory_estimate_bytes`, `name`) [pandas_backend.py:PandasBackend]
- `PolarsBackend`: Polars-based backend with the same method surface,
  converting between pandas and polars at its boundaries
  [polars_backend.py:PolarsBackend]
- `SparkBackend`: PySpark-based backend with the same method surface and
  context-manager/`close()` semantics [spark_backend.py:SparkBackend]
- `DuckDBBackend`: DuckDB-based backend whose `sort()` returns a lazy
  `DuckDBLazyFrame` (for `ORDER BY` + `LIMIT` fusion); `join`/`rename`/
  `concat`/`distinct` stay lazy when possible [duckdb_backend.py:DuckDBBackend]
- `DuckDBLazyFrame`: lazy wrapper over a DuckDB relation that
  auto-materialises to pandas on attribute/item access and caches the result
  [duckdb_backend.py:DuckDBLazyFrame]
- `create_duckdb_connection`, `create_scratch_database_path`,
  `sweep_orphaned_scratch_databases`, `memory_limit_configured`,
  `count_materialisations`, `MaterialisationLog`, `MaterialisationEvent`
  [duckdb_backend.py]
- `TableRegistry`, `RegisteredTable`, `register_context_tables`,
  `physical_table_name`, `ENTITY_KIND`, `RELATIONSHIP_KIND`
  [table_registry.py]
- `validate_identifier`, `IDENTIFIER_RE`, `_to_pandas`,
  `_pandas_agg_to_sql`/`_spark_agg_func`/`_polars_agg_func` [_helpers.py]

## Invariants
- `validate_identifier` raises `ValueError` if a name does not match
  `^[A-Za-z_][A-Za-z0-9_]*$`, used as defence-in-depth against SQL injection
  before string interpolation into SQL [_helpers.py:validate_identifier]
- `_to_pandas` raises `WrongCypherTypeError` if the object cannot be
  converted to a pandas `DataFrame` (not a `DataFrame`/Arrow `Table`/has no
  `to_pandas`) [_helpers.py:_to_pandas]
- `_pandas_agg_to_sql`/`_spark_agg_func`/`_polars_agg_func` raise
  `ValueError` for an aggregation function with no mapping in the respective
  backend [_helpers.py:_pandas_agg_to_sql]
- `DuckDBBackend.limit`/`skip` raise `ValueError` if `n` is not a
  non-negative int [duckdb_backend.py:DuckDBBackend]
- `_parse_bool` raises `ValueError` for an unrecognised boolean spelling in
  the `PYCYPHER_DUCKDB_PRESERVE_INSERTION_ORDER` env var
  [duckdb_backend.py:_parse_bool]
- `DuckDBBackend.close` is idempotent and uses `getattr` so a partial
  `__init__` failure cannot raise `AttributeError` in `__del__`
  [duckdb_backend.py:DuckDBBackend.close]
- `SparkBackend.close` only stops the `SparkSession` if this backend created
  it (`self._owned`); idempotent via `self._closed`
  [spark_backend.py:SparkBackend.close]
- `TableRegistry.register_relation` merging requires `id_col` on both the
  existing and new registration for `ENTITY_KIND`, otherwise it falls back to
  replace (with a logged warning) instead of merging
  [table_registry.py:TableRegistry.register_relation]
- `TableRegistry._dedup_entity_table` keeps only the first row per `id_col`
  and warns when duplicates are dropped
  [table_registry.py:TableRegistry._dedup_entity_table]
- `TableRegistry.refresh` raises `KeyError` if the label/kind is not already
  registered [table_registry.py:TableRegistry.refresh]
- `physical_table_name` raises `ValueError` for a kind not present in
  `_TABLE_PREFIX` [table_registry.py:physical_table_name]
- `DuckDBBackend._concat_lazy` only takes the lazy `UNION ALL` path when all
  frames are lazy with identical column names, order, and types, otherwise it
  falls back to `pd.concat` to avoid DuckDB's silent type coercion/positional
  mismatch [duckdb_backend.py:DuckDBBackend._concat_lazy]

## Side Effects
- `DuckDBBackend.__init__` opens a DuckDB connection (in-memory or
  file-backed) and reads `PYCYPHER_DUCKDB_*` env vars via `_spill_config`
  [duckdb_backend.py:DuckDBBackend]
- `create_duckdb_connection` opens a DuckDB connection and executes
  `SET arrow_large_buffer_size=true` [duckdb_backend.py:create_duckdb_connection]
- `_scratch_directory` reads the `PYCYPHER_DUCKDB_SCRATCH_DIRECTORY` env var
  and creates the directory via `os.makedirs`
  [duckdb_backend.py:_scratch_directory]
- `sweep_orphaned_scratch_databases` lists and deletes files on disk matching
  the scratch naming pattern via `glob`/`os.remove`
  [duckdb_backend.py:sweep_orphaned_scratch_databases]
- `DuckDBBackend._remove_owned_database_file` deletes the owned DuckDB
  database file and its `.wal` sibling from disk on close
  [duckdb_backend.py:DuckDBBackend._remove_owned_database_file]
- `DuckDBBackend._execute_sql` registers/unregisters temporary views on the
  shared DuckDB connection and logs the SQL via `LOGGER.debug`
  [duckdb_backend.py:DuckDBBackend._execute_sql]
- `_record_materialisation` mutates a module-level `contextvars.ContextVar`
  (`_MATERIALISATION_LOG`) to record materialisation events
  [duckdb_backend.py:_record_materialisation]
- `TableRegistry.register_relation`/`_merge_entity_table`/
  `_merge_relationship_table`/`_dedup_entity_table`/`drop`/`clear` execute
  DDL/DML (`CREATE TABLE AS`, `DROP TABLE`, `ALTER TABLE RENAME`) against the
  DuckDB connection, mutating on-disk/in-memory database state, and log via
  `LOGGER.warning`/`debug` [table_registry.py:TableRegistry]
- `SparkBackend.__init__` creates or attaches to a `SparkSession`
  (`getActiveSession`/`getOrCreate`), which is global Spark driver state
  [spark_backend.py:SparkBackend]
- `SparkBackend.close` stops the `SparkSession` (if owned) and logs via
  `LOGGER.warning` on failure [spark_backend.py:SparkBackend.close]
- `PolarsBackend.__init__` imports the `polars` module at backend
  construction time [polars_backend.py:PolarsBackend]
- `register_context_tables` logs via `LOGGER.warning`/`debug` when a label
  cannot be materialised [table_registry.py:register_context_tables]

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
