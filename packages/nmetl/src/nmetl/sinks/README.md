# sinks

## Overview
Implements an optional Neo4j write sink (`Neo4jSink`) that batches
pycypher/pandas query-result `DataFrame`s into idempotent `MERGE` Cypher
statements for nodes and relationships, using Pydantic mapping models
(`NodeMapping`, `RelationshipMapping`) and Cypher-injection-safe identifier
validation. The `neo4j` driver is an optional dependency (see the `neo4j`
extra in `packages/nmetl/pyproject.toml`); importing this module without it
installed raises `ImportError`.

## Interface
- `NodeMapping`: Pydantic model (`label`, `id_column`, `id_property`,
  `property_columns`) [neo4j.py:NodeMapping]
- `RelationshipMapping`: Pydantic model (`rel_type`, source/target label,
  id columns, id properties, `property_columns`) [neo4j.py:RelationshipMapping]
- `Neo4jSink(uri, user, password, *, database=None, batch_size=500,
  encrypted=None)`: context manager [neo4j.py:Neo4jSink]
- `Neo4jSink.write_nodes(df, mapping) -> int` [neo4j.py:Neo4jSink.write_nodes]
- `Neo4jSink.write_relationships(df, mapping) -> int` [neo4j.py:Neo4jSink.write_relationships]
- `Neo4jSink.close()` [neo4j.py:Neo4jSink.close]
- `__all__ = ['Neo4jSink', 'NodeMapping', 'RelationshipMapping']` [neo4j.py:__all__]
- `__init__.py` defines/re-exports no symbols; it is docstring-only,
  describing `nmetl.sinks.neo4j` as an optional extra [__init__.py]

## Invariants
- All node and relationship writes use `MERGE`, making `write_nodes`/
  `write_relationships` idempotent/safe to re-run
  [neo4j.py:_node_merge_cypher]
- Relationship endpoints are located with `MATCH` (not `MERGE`), so
  source/target nodes must already exist before `write_relationships` is
  called [neo4j.py:_rel_merge_cypher]
- Label/rel_type/id_property identifiers are validated to reject backtick,
  NUL, `{}`, `[]`, backslash (and NFKC-equivalent confusables) before being
  interpolated into Cypher, preventing injection
  [neo4j.py:_validate_cypher_identifier]
- `write_nodes`/`write_relationships` raise `ValueError` if any required
  DataFrame column (id/source/target/property columns) is missing
  [neo4j.py:_validate_columns]
- Rows with a null `id_column` (nodes) or null source/target id
  (relationships) are skipped and logged, not written or counted
  [neo4j.py:_build_node_rows]
- Property entries that coerce to `None` are dropped from the properties
  map before sending to Neo4j [neo4j.py:_drop_nulls]
- NumPy scalars and `pandas.Timestamp` values are coerced to plain Python
  types before being sent to the driver, since the driver rejects them
  [neo4j.py:_coerce_value]
- `_write_batches` returns `0` immediately for an empty DataFrame without
  opening a session [neo4j.py:Neo4jSink._write_batches]

## Side Effects
- Opens a live Neo4j driver connection (network) on construction via
  `GraphDatabase.driver` [neo4j.py:Neo4jSink.__init__]
- Executes write Cypher (`MERGE`) against the Neo4j database over the
  network via `session.run` inside `_write_batches`
  [neo4j.py:Neo4jSink._write_batches]
- Closes the driver/releases connections via `close()`, including via the
  `__exit__` context-manager protocol [neo4j.py:Neo4jSink.close]
- Logs warnings for skipped null rows, info on completed writes, debug on
  batch planning, and exception details (batch index, row count, first
  row's keys only — values deliberately omitted to avoid leaking PII) on
  failure, via `shared.logger.LOGGER` [neo4j.py:LOGGER]
- Raises `ImportError` at module import time if the optional `neo4j`
  package is not installed [neo4j.py: try/except ImportError block]

`neo4j.py:197` uses the unparenthesized multi-exception form
`except TypeError, ValueError:` inside `_coerce_value`. Under Python 3.14
(PEP 758, the version this workspace requires via `pyproject.toml`'s
`==3.14.*` pin), this is valid syntax, equivalent to
`except (TypeError, ValueError):`.

## Verification
- Run: `uv run pytest packages/nmetl/tests/test_neo4j_sink.py
  packages/nmetl/tests/test_neo4j_sink_integration.py
  packages/nmetl/tests/test_neo4j_sink_security.py
  packages/nmetl/tests/test_neo4j_sink_vectorized.py`
