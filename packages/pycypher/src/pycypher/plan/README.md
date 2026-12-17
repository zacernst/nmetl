# plan

## Overview
Logical-plan translation of Cypher for the out-of-core relation engine. A
fold-based translator (`translate.py`) turns a parsed Cypher `Query` into an
immutable relational-algebra IR (`nodes.py`) whose every node carries the
Cypher variables bound after it (in the `BindingFrame` sense); a `Catalog`
(`catalog.py`) resolves entity labels/relationship types to SQL references;
a `ScopeCompiler` (`expressions.py`) binds expression ASTs to a scope and SQL
layout; and a DuckDB emitter (`emit_duckdb.py`) performs a post-order walk
that turns a plan into one DuckDB `SELECT` per read stage, running
`Mutate`/`Delete`/`Create` nodes as native DML against the registry's
tables. `report.py` provides coverage classification over a set of queries.
This package replaces the shape-by-shape analysers that used to live
directly in `relation_engine.py`.

## Interface
- `Unsupported` exception, re-exported package-wide [errors.py:Unsupported]
- `translate(query, context) -> Plan`, re-exported from `pycypher.plan`
  [translate.py:translate]
- `RULES: dict[type, Rule]` mapping Cypher clause types to translation
  rules; `rule_match`/`rule_with`/`rule_return`/`rule_unwind`/`rule_set`/
  `rule_delete`/`rule_create` [translate.py]
- `classify(query, context) -> (status, construct)` and
  `summarize(queries, context)` coverage reporting, plus `READ`/`MUTATION`/
  `UNSUPPORTED` constants [report.py:classify]
- `Catalog`: resolves entity labels/relationship types to SQL refs via
  `entity()`/`relationship()`; `EntityRef`/`RelRef` dataclasses describing
  how a label/rel-type is addressed in emitted SQL [catalog.py:Catalog]
- `ScopeCompiler`: binds an expression AST to a `Scope` and SQL layout, with
  `expr()`/`aggregate()`/`predicate()`/`resolve()`/`id_sql()`/
  `join_clauses()`; `quote()`/`idref()` SQL-identifier helpers
  [expressions.py:ScopeCompiler]
- IR node types: `Plan`, `Unit`, `Scan`, `Expand`, `Filter`, `Project`,
  `Unnest`, `Join`, `Mutate`, `Delete`, `Create`, plus `Binding`/`Scope`/
  `PropEq`/`ProjectItem`; `NODE`/`REL`/`SCALAR` binding-kind constants;
  `has_side_effects(plan)`/`describe(plan)` IR utilities [nodes.py:Plan]
- `Emitter`: `emit(plan)`/`run(plan)`/`dml_statements(plan)` turning a
  `Plan` into DuckDB SQL or executed DML [emit_duckdb.py:Emitter]
- `__init__.py` re-exports `Unsupported` and `translate` as the package's
  public surface [__init__.py:translate]

## Invariants
- `translate()` only proceeds when `context.backend_name == 'duckdb'` and
  `context.backend` has a connection, else raises `Unsupported('backend', ...)`
  [translate.py:translate]
- A `RETURN` clause must be the final clause in a query, else `Unsupported`
  [translate.py:translate]
- Every node in a path pattern needs exactly one label, or must already be
  bound to a node of a known kind/label in scope; a variable cannot be bound
  twice in one path [translate.py:_translate_path]
- `OPTIONAL MATCH` must follow an already-bound plan (not `Unit`), supports
  exactly one hop from a bound node, and rejects its own `WHERE`
  [translate.py:_optional_match]
- `SET`'s items must all target exactly one already-bound node variable
  backed by a writable registry table [translate.py:rule_set]
- `CREATE` is only accepted as the sole, last clause over a `Unit` plan, for
  a single-labeled node with a writable, integer-id-keyed table
  [translate.py:rule_create]
- `DELETE` requires exactly one bound node variable with a writable backing
  table; `DETACH DELETE` is unsupported [translate.py:rule_delete]
- All `Plan`/`Scope`/`Binding`/`ProjectItem` IR nodes are frozen (immutable)
  dataclasses [nodes.py:Plan]
- `Emitter.emit()` refuses (raises `Unsupported`) any plan containing a side
  effect; such plans must go through `run()` [emit_duckdb.py:Emitter.emit]
- A property resolves only via the catalog's live attr map or an in-query
  `SET`-created column (`scope.new_props`); otherwise `resolve()` returns
  `None` and callers raise `Unsupported`
  [expressions.py:ScopeCompiler.resolve]
- `EntityRef.writable` is `True` only when a real DuckDB registry table
  backs the label, not an in-memory `source_obj` view
  [catalog.py:Catalog._load_entity]

## Side Effects
- Executes native DDL/DML against the DuckDB connection: `CREATE TEMP
  TABLE`/`VIEW`, `UPDATE ... FROM`, `DELETE FROM`, `INSERT INTO`,
  `CREATE SEQUENCE` [emit_duckdb.py:Emitter._materialise]
- `LOGGER.debug` logs every generated SQL statement before execution
  [emit_duckdb.py:Emitter.run]
- Reads `MAX(id)` and creates/advances a DuckDB sequence for `CREATE`'s
  auto-increment ids [emit_duckdb.py:Emitter._insert_sql]
- `Catalog` materializes in-memory fallback sources into DuckDB views
  (`rel.create_view`) as a side effect of first use
  [catalog.py:Catalog._load_entity]
- `Catalog._registry_entry` lazily mutates the context's table registry by
  calling `register_context_tables` on first miss
  [catalog.py:Catalog._registry_entry]
- `Emitter._run_mutate` probes new-column types via a `LIMIT 0 SELECT` and
  calls `_ensure_column`, which mutates the registry's schema metadata
  [emit_duckdb.py:Emitter._run_mutate]

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
