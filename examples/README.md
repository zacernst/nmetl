# PyCypher Examples

## Overview
Runnable, standalone scripts demonstrating the PyCypher Cypher-query engine
against in-memory `pandas` DataFrames: core query execution (`Star`,
`ContextBuilder`), grammar/AST introspection, scalar-function usage, backend
selection, and multi-query composition. Two subdirectories extend these
scripts into full end-to-end tutorials (`retail_analytics/`, a multi-stage
ETL pipeline; `social_network/`, a feature-showcase demo) backed by CSV
fixture data and external `.cypher` query files.

## Interface
- `hello_world.py` — five-level walkthrough building `Context` via
  `ContextBuilder.from_dict(...)` / `ContextBuilder().add_entity(...).add_relationship(...).build()`,
  then `Star(context=...).execute_query(...)` [hello_world.py]
- `quickstart.py` — same core workflow plus error handling via
  `VariableNotFoundError` (`.variable_name`, `.available_variables`) [quickstart.py]
- `ast_conversion_example.py` — `main()` using `pycypher.grammar_parser.GrammarParser.parse_to_ast`
  and `pycypher.ast_models.convert_ast` to inspect typed AST nodes (`.pretty()`, `.traverse()`) [ast_conversion_example.py]
- `backend_selection.py` — `main()` demonstrating `ContextBuilder.from_dict(...).build(backend=...)`
  with `backend="auto"` / `"duckdb"`, and `context.backend_name` [backend_selection.py]
- `multi_query_composition.py` — `main()` using
  `pycypher.multi_query_rewriter.MultiQueryRewriter.analyze_dependencies(queries)`
  and the resulting dependency graph's `.nodes`, `.topological_sort()` [multi_query_composition.py]
- `functions_in_where.py` — `main()` building `Context`/`EntityTable`/`EntityMapping`/`RelationshipMapping`
  directly and registering a custom function via
  `pycypher.scalar_functions.ScalarFunctionRegistry.get_instance().register_function(...)` [functions_in_where.py]
- `scalar_functions_in_with.py` — `show_ast(label, cypher)` helper using
  `pycypher.ast_models.ASTConverter.from_cypher`, plus `EntityTable`/`RelationshipTable`/`Context` construction
  and direct `ScalarFunctionRegistry.execute(name, [series])` calls [scalar_functions_in_with.py]
- `advanced_grammar_examples.py` — `print_section(title)`, `test_query(parser, description, query)`, `main()`
  exercising `pycypher.grammar_parser.GrammarParser.parse` / `.parse_to_ast` against openCypher syntax
  (label expressions, comprehensions, `EXISTS {}`, quantifiers, `CASE`, `CREATE`/`MERGE`/`SET`/`REMOVE`/`DELETE`) [advanced_grammar_examples.py]
- [`retail_analytics/`](./retail_analytics/README.md) — multi-stage ETL pipeline tutorial (programmatic and declarative-YAML execution)
- [`social_network/`](./social_network/README.md) — end-to-end feature-showcase demo over a social-graph dataset

## Invariants
- Every script imports from the installed `pycypher` package (e.g. `from pycypher import ContextBuilder, Star`), so the workspace must be installed first via `uv sync` from the monorepo root [hello_world.py, quickstart.py]
- `hello_world.py` and `scalar_functions_in_with.py` call `logging.disable(...)` at import time (module top level), while `social_network/run_demo.py` defers the equivalent call to its `__main__` guard specifically so importing the module does not silence logging process-wide [hello_world.py, scalar_functions_in_with.py]
- `functions_in_where.py` and `scalar_functions_in_with.py` construct `Context` directly from `EntityMapping`/`RelationshipMapping`/`EntityTable`/`RelationshipTable` rather than via `ContextBuilder`, requiring `column_names`, `source_obj_attribute_map`, and `attribute_map` to stay consistent with the underlying DataFrame's columns [functions_in_where.py, scalar_functions_in_with.py]
- `backend_selection.py`'s `"duckdb"` backend branch is expected to be skippable: it catches `Exception` and prints a fallback message if `duckdb` is not installed [backend_selection.py]

## Side Effects
- All scripts print query results and demo narration to stdout; none write files directly at this directory level (output file side effects are confined to `retail_analytics/`) [hello_world.py, quickstart.py, backend_selection.py]
- `functions_in_where.py` registers a new scalar function (`is_long_name`) into the process-wide `ScalarFunctionRegistry` singleton, mutating shared registry state for the life of the process [functions_in_where.py]

## Verification
- Run any script directly, e.g. `uv run python examples/hello_world.py`, `uv run python examples/quickstart.py`
- Workspace test suite: `uv run pytest`
