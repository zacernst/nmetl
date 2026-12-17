# pycypher (core engine)

## Overview
`pycypher` is an openCypher query engine that parses Cypher text with a Lark
grammar, converts it to a typed Pydantic AST, and executes it against
pandas/DuckDB/Polars/Spark-backed relational data via a `BindingFrame`
intermediate representation (with an optional out-of-core DuckDB
"relation engine" fast path for `RETURN`/mutation-only queries that lowers
straight to SQL/DML through `pycypher.plan`). This directory holds the
~60 flat core modules — grammar parsing, AST conversion, query planning and
optimization, the binding-frame execution loop, joins, aggregation,
arithmetic/comparison/string/collection expression evaluators, graph
indexing, cardinality estimation, multi-query composition, a cluster
coordination scaffold, audit/security logging, and the `Star` top-level
entry point — plus seven subpackages that factor out the AST node
hierarchy, grammar-rule mixins, exceptions, backend adapters, data
ingestion, logical-plan translation, and scalar functions.

## Interface
- **Entry point & pipeline**: `Star` (parses/executes Cypher via
  `GrammarParser`/`BindingFrame`; `execute_query`, `execute_query_async`,
  `explain_query`, `stream_query_to_uri`, `available_functions`),
  `get_cache_stats` [star.py:Star]; `Pipeline`/`PipelineContext`/
  `PipelineResult`/`Stage` (`ParseStage`/`ValidateStage`/`PlanStage`/
  `ExecuteStage`) [pipeline.py:Pipeline]
- **Grammar & AST conversion**: `GrammarParser` (`parse`, `parse_to_ast`,
  `parse_file`, `validate`), `get_default_parser`, `CYPHER_GRAMMAR`
  [grammar_parser.py:GrammarParser]; `ASTConverter.from_cypher`/`convert`
  [ast_converter.py:ASTConverter]; `ASTRewriter` (`create_with_star`,
  `strip_return`, `merge_queries`, `to_cypher`) [ast_rewriter.py:ASTRewriter]
- **Execution core**: `BindingFrame` (bindings/relation IR with
  `get_property`, `filter`, `join`, `left_join`, `cross_join`, `mutate`,
  `mutate_batch`, `project`), `concat_binding_frames`
  [binding_frame.py:BindingFrame]; `ClauseExecutor` (`dispatch_clause`,
  `execute_query_inner`, `execute_query_binding_frame`,
  `execute_union_query`) [clause_executor.py:ClauseExecutor]; `Context`,
  `EntityTable`/`RelationshipTable`, `ProcedureRegistry`
  [relational_models.py:Context]; `ExecutionScope`/`scoped_execution`
  [execution_scope.py:ExecutionScope]
- **Planning & optimization**: `QueryPlanner`/`QueryPlanAnalyzer`
  [query_planner.py:QueryPlanner]; `QueryOptimizer` and its rules
  (`FilterPushdownRule`, `LimitPushdownRule`, `JoinReorderingRule`, etc.)
  [query_optimizer.py:QueryOptimizer]; lazy computation-graph helpers
  (`build_computation_graph`, `fuse_filters`, `push_filters_down`)
  [lazy_eval.py:module]; `AggregationPlanner`
  [aggregation_planner.py:AggregationPlanner]; cardinality estimation
  (`TableStatistics`, `ColumnStatistics`, `CardinalityFeedbackStore`)
  [cardinality_estimator.py:TableStatistics]
- **Pattern matching & joins**: `PatternMatcher`
  [pattern_matcher.py:PatternMatcher]; `PathExpander` (BFS variable-length
  / shortest-path) [path_expander.py:PathExpander]; `FrameJoiner`
  [frame_joiner.py:FrameJoiner]; worst-case-optimal
  `leapfrog_triejoin`/`LeapfrogIterator` [leapfrog_triejoin.py:leapfrog_triejoin]
- **Expression evaluation**: `ComparisonEvaluator`
  [comparison_evaluator.py:ComparisonEvaluator]; `BooleanExpressionEvaluator`
  (Kleene three-valued logic) [boolean_evaluator.py:BooleanExpressionEvaluator];
  `ArithmeticExpressionEvaluator` [arithmetic_evaluator.py:ArithmeticExpressionEvaluator];
  `AggregationExpressionEvaluator` [aggregation_evaluator.py:AggregationExpressionEvaluator];
  `BindingExpressionEvaluator` [binding_evaluator.py:BindingExpressionEvaluator];
  `ScalarFunctionEvaluator` [scalar_function_evaluator.py:ScalarFunctionEvaluator];
  `CollectionExpressionEvaluator` [collection_evaluator.py:CollectionExpressionEvaluator];
  `StringPredicateEvaluator` [string_predicate_evaluator.py:StringPredicateEvaluator];
  `ExistsEvaluator` [exists_evaluator.py:ExistsEvaluator];
  `ExpressionRenderer.render` [expression_renderer.py:ExpressionRenderer]
- **Projection/scan/mutation**: `ProjectionPlanner` [projection_planner.py:ProjectionPlanner];
  `EntityScan`/`RelationshipScan`/`BindingFilter` [scan_operators.py:EntityScan];
  `MutationEngine` (CREATE/SET/DELETE/MERGE/FOREACH/REMOVE/CALL)
  [mutation_engine.py:MutationEngine]
- **Multi-query composition**: `MultiQueryExecutor`
  [multi_query_executor.py:MultiQueryExecutor]; `QueryDependencyAnalyzer`/
  `DependencyGraph` [multi_query_analyzer.py:QueryDependencyAnalyzer];
  `MultiQueryRewriter` [multi_query_rewriter.py:MultiQueryRewriter];
  `QueryCombiner` [query_combiner.py:QueryCombiner]; `VariableManager`
  [variable_manager.py:VariableManager]; `CombinedQueryValidator`
  [query_validator.py:CombinedQueryValidator]; `InputValidator`
  [input_validator.py:InputValidator]
- **Infra & tooling**: `BackendEngine` protocol / `select_backend` /
  `CircuitBreaker` [backend_engine.py:BackendEngine]; `relation_engine`
  out-of-core SQL fast path (`is_relation_eligible`, `execute_relation_query`,
  `is_relation_mutation_eligible`, `execute_relation_mutation`)
  [relation_engine.py:is_relation_eligible]; `ResultCache`/`ReadWriteLock`
  [result_cache.py:ResultCache]; `QueryRateLimiter`
  [rate_limiter.py:QueryRateLimiter]; `QueryProfiler`/`ProfileReport`/
  `analyze_workload` [query_profiler.py:QueryProfiler]; `SemanticValidator`/
  `validate_query` [semantic_validator.py:SemanticValidator]; `score_query`/
  `ComplexityScore` [query_complexity.py:score_query]; `format_query`/
  `lint_query` [query_formatter.py:format_query]; `QueryExplainer`
  [query_explainer.py:QueryExplainer]; graph indexing (`AdjacencyIndex`,
  `PropertyValueIndex`, `EntityLabelIndex`, `VectorizedPropertyStore`,
  `GraphIndexManager`) [graph_index.py:GraphIndexManager]; cluster
  scaffolding (`ClusterCoordinator`, `Worker`, `RoundRobinRouter`,
  `LeastLoadedRouter`) [cluster.py:ClusterCoordinator]; `cypher_lsp.main`
  (stdlib LSP server) [cypher_lsp.py:main]; audit logging
  (`audit_query_success`, `audit_query_error`, `audit_mutation`,
  `enable_audit_log`) [audit.py:AUDIT_LOGGER]; env-driven runtime config
  (`apply_preset`, `show_config`, `QUERY_TIMEOUT_S`, `MAX_CROSS_JOIN_ROWS`,
  `MAX_COLLECTION_SIZE`, ...) [config.py:apply_preset]; `TimeoutHandler`
  [timeout_handler.py:TimeoutHandler]; `ID_COLUMN`/
  `RELATIONSHIP_SOURCE_COLUMN`/`RELATIONSHIP_TARGET_COLUMN` and other
  shared constants [constants.py:ID_COLUMN]; backend-agnostic type aliases
  [cypher_types.py:FrameSeries]; `SubqueryExecutor` Protocol
  [subquery_protocol.py:SubqueryExecutor]; `source_to_pandas`
  [dataframe_utils.py:source_to_pandas]; `CompositeTransformer` and friends
  [grammar_transformers.py:CompositeTransformer]
- **Package root**: `__init__.py` lazily re-exports the public surface
  (`Star`, `ContextBuilder`, `Context`, `Pipeline`, `ResultCache`, the
  exception hierarchy, `validate_query`, `apply_preset`, `show_config`,
  etc.) via `__getattr__`, deferring submodule imports until first access
  [__init__.py:__getattr__]
- **Subpackages** (each documented independently):
  - [`ast_models/`](./ast_models/README.md) — the Pydantic AST node
    hierarchy consumed by `ast_converter.py` and produced from
    `grammar_rule_mixins/` dict output
  - [`grammar_rule_mixins/`](./grammar_rule_mixins/README.md) — the Lark
    `Transformer` mixins invoked by `grammar_parser.py` during parsing
  - [`exceptions/`](./exceptions/README.md) — the exception hierarchy
    re-exported by `__init__.py` and raised throughout this package
  - [`backends/`](./backends/README.md) — the pandas/DuckDB/Polars/Spark
    adapters selected by `backend_engine.py:select_backend`
  - [`ingestion/`](./ingestion/README.md) — `ContextBuilder`, `DataSource`,
    and the security validators consumed when building a `Context`
  - [`plan/`](./plan/README.md) — the logical-plan translator used by
    `relation_engine.py`'s out-of-core SQL fast path
  - [`scalar_functions/`](./scalar_functions/README.md) — the
    `ScalarFunctionRegistry` consulted by `scalar_function_evaluator.py`

## Invariants
- `Star.execute_query` always rolls back shadow mutation state
  (`context.rollback_query()`) in a `finally` block if
  `context._shadow`/`_shadow_rels` is non-empty, guaranteeing per-query
  mutation atomicity [star.py:Star.execute_query]
- `MutationEngine` writes only to the `Context` shadow layer
  (`_shadow`/`_shadow_rels`), never live tables, until query-level commit
  (documented two-phase stage/commit design) [mutation_engine.py:MutationEngine]
- `Context.commit_query` always clears shadow/shadow_rels in a `finally`
  block even if promotion fails, preventing stale shadow leakage, and
  increments `_data_epoch` on commit [relational_models.py:Context.commit_query]
- `GraphIndexManager._check_epoch` invalidates all cached indexes whenever
  `context._data_epoch` changes, enforcing that indexes rebuild after
  mutation commits [graph_index.py:GraphIndexManager._check_epoch]
- `BindingFrame`'s lazy/materialised state transition is one-way: once a
  lazy relation is materialised, `_relation` is permanently set to `None`
  [binding_frame.py:BindingFrame.bindings]
- `ExecuteStage.execute` raises `ValueError` if `ctx.star`/`ctx.ast` is
  `None`, enforcing `ParseStage` must run before `ExecuteStage`
  [pipeline.py:ExecuteStage.execute]
- `QueryOptimizer.optimize` catches only
  `RuntimeError`/`TypeError`/`ValueError`/`KeyError`/`AttributeError` from a
  rule and records a non-applied result rather than propagating
  [query_optimizer.py:QueryOptimizer.optimize]
- `expand_variable_length_path` raises `SecurityError` when the BFS
  frontier exceeds `_MAX_FRONTIER_ROWS` or accumulated rows exceed
  `_MAX_BFS_TOTAL_ROWS`, and caps unbounded traversal at
  `_MAX_UNBOUNDED_PATH_HOPS` [path_expander.py:PathExpander.expand_variable_length_path]
  — one of several hard collection/row-count limits enforced throughout
  this package (`unwind_binding_frame` vs `MAX_COLLECTION_SIZE`,
  `BindingFrame.cross_join` vs `MAX_CROSS_JOIN_ROWS`,
  `QueryDependencyAnalyzer.analyze` vs `_MAX_QUERIES`) as defence against
  resource-exhaustion.
- `translate()` in `pycypher.plan` only proceeds when
  `context.backend_name == 'duckdb'`; `relation_engine.is_relation_eligible`/
  `is_relation_mutation_eligible` gate whether a query takes the SQL fast
  path versus the pandas `BindingFrame` path — see
  [`plan/README.md`](./plan/README.md) for the planner's own invariants.
- `VariableManager.rename_variables` guarantees the original AST is never
  mutated (returns a new tree or the same object via structural sharing)
  [variable_manager.py:VariableManager.rename_variables]
- `_validate_regex_pattern` (used for Cypher `=~`) raises `ValueError` for
  patterns over 1000 characters, invalid regex, or known ReDoS constructs
  — a recurring security invariant also enforced in
  [`scalar_functions/`](./scalar_functions/README.md) and
  [`ingestion/`](./ingestion/README.md)
  [binding_evaluator.py:_validate_regex_pattern]

## Side Effects
- `Star.execute_query` mutates module-level `QUERY_METRICS` (via
  `shared.metrics`), acquires the global rate limiter, writes audit records
  via `audit_query_success`/`audit_query_error`, opens an OpenTelemetry span
  via `trace_query`, and logs at DEBUG/INFO/WARNING/ERROR
  [star.py:Star.execute_query]
- `Star.__init__` starts a background daemon thread (`_warmup_ast_cache`)
  that parses template queries to warm a global AST cache
  [star.py:Star.__init__]
- `Star.stream_query_to_uri` writes query results directly to a file/URI on
  disk via `write_relation_to_uri` [star.py:Star.stream_query_to_uri]
- `relation_engine._ensure_column` executes `ALTER TABLE ... ADD COLUMN` on
  the live DuckDB connection and mutates the registry's attr_map in place
  [relation_engine.py:_ensure_column]
- `cypher_lsp.main` performs blocking JSON-RPC reads/writes on
  `sys.stdin.buffer`/`sys.stdout.buffer` and maintains an in-memory
  document store [cypher_lsp.py:main]
- `grammar_parser` spawns a daemon background thread at import time to
  pre-compile the Lark grammar, and `GrammarParser.parse_file`/`main` read
  files from disk / stdin [grammar_parser.py:_eager_compile_thread]
- `TimeoutHandler.__enter__`/`__exit__` installs/restores a process-wide
  `signal.signal(SIGALRM)` handler and calls `signal.alarm()`
  [timeout_handler.py:TimeoutHandler]
- `audit.py` reads the `PYCYPHER_AUDIT_LOG` env var and auto-enables
  logging at import time; `enable_audit_log` attaches a `StreamHandler`
  writing to stderr; `AUDIT_LOGGER.info` writes JSON audit records
  [audit.py]
- `config.py` reads numerous `PYCYPHER_*` environment variables at import
  time and `apply_preset` mutates module-level global configuration
  constants [config.py:apply_preset]
- `rate_limiter.get_global_limiter` mutates a module-level global singleton
  and reads `PYCYPHER_RATE_LIMIT_QPS`/`PYCYPHER_RATE_LIMIT_BURST`
  [rate_limiter.py:get_global_limiter]
- `cardinality_estimator.TableStatistics` issues SQL queries against a
  DuckDB relation to compute column statistics
  [cardinality_estimator.py:TableStatistics]
- `backend_engine.select_backend`/`check_backend_health` may construct
  backend instances that open DB/engine connections (DuckDB, Polars, Spark)
  and mutate a module-level `_circuit_breaker` dict
  [backend_engine.py:select_backend]
- `__init__.py:__getattr__` performs a deferred `importlib.import_module`
  on first access to any lazily-exported name (`Star`, `Pipeline`,
  `SemanticValidator`, `ResultCache`, etc.) [__init__.py:__getattr__]
- Extensive `LOGGER.debug`/`info`/`warning`/`error` logging is present
  throughout essentially every module listed above (optimization passes,
  joins, scans, mutation, rate limiting, dependency analysis); see each
  module's own file for exact call sites.

## Verification
- Run: `uv run pytest tests` (repository-root test suite; 436+ files under
  `tests/` import `pycypher` — there is no separate per-module test
  directory inside this package)
