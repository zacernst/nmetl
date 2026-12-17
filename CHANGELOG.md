# Changelog

All notable changes to PyCypher will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).
This project is in **Alpha** and does not yet follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) strictly. Breaking
changes may occur in any 0.0.x release.

## [Unreleased]

### Changed

- The two Architecture Decision Record trees are merged into one.
  `docs/developer_guide/adr/` (twelve ADRs, numbered 001-012) duplicated four
  decisions already recorded in `docs/adr/` (eight ADRs, numbered 001-008) and
  collided with its numbering, and both were wired into the rendered docs. The
  four duplicates were folded into their canonical counterparts, keeping the
  "Alternatives Considered" sections the `developer_guide` copies had and the
  canonical ones lacked; the remaining eight were renumbered ADR-009 to
  ADR-016 and moved across. `docs/adr/` now holds all sixteen and is the only
  ADR tree. **Published URLs under `developer_guide/adr/` will not resolve** —
  inbound links to them break.
- The `nmetl` console script now points at the modular click group
  (`nmetl.cli.main:cli`) instead of the legacy monolith. **`nmetl
  security-check` and `nmetl show-config` are reachable for the first time** —
  both were implemented and documented but unregistered on the group the entry
  point used. No existing command changed: `query` is still the
  `nmetl._cli_query` implementation, with `--id-col`, `--no-header`, `--rel`,
  `--timeout` and all seven `--format` choices (csv, parquet, json, jsonl,
  markdown, table, dot) intact, and `--version` and the full group help text
  were carried over. `nmetl.nmetl_cli` is retained: it still defines the
  helpers the ad-hoc `query` command imports at call time.
- Importing `pycypher` no longer imports pandas. `constants`,
  `execution_scope`, `ingestion.context_builder` and `ingestion.data_sources`
  now guard their pandas imports with `TYPE_CHECKING` or import inside the
  function that needs them, and `pycypher.__getattr__` defers `Star`,
  `ResultCache`, `get_cache_stats`, `Pipeline`, `PipelineContext`,
  `PipelineResult`, `Stage`, `SemanticValidator` and `validate_query` to their
  defining modules. Every one of those names still resolves identically; the
  only change is *when* the pandas-bound subtree is imported. A caller that
  needs only `ContextBuilder`/`Context` no longer pays for pandas
  transitively. Held in place by `tests/test_pandas_free_import.py`.
- Repository split (2026-09-07): this repository now contains only the open-source engine (`pycypher`, `nmetl`, `shared`). The FastOpenData pipeline, API, site, and client moved to a private repository and consume these packages as dependencies.

### Removed

- The `pycypher-tui` package (VIM-style terminal UI for editing pipeline configs), its tests and docs, the `nmetl tui` sub-command, and the `fastopendata.tui` screens. The editor-facing helpers it consumed (`nmetl.pipeline_builder`, `nmetl.validation`, `nmetl.introspector`, `nmetl.data_preview`) remain as library APIs.

### Changed

#### Package split: pycypher / nmetl
- The ETL layer now lives in its own workspace package, `nmetl`, which depends on `pycypher`; `pycypher` no longer ships the `nmetl` console script or depends on `click`/`pyyaml`.
- Moved to `nmetl`: `nmetl_cli`, `cli/*`, `_cli_query`, `repl`, `health_server`, `sinks.neo4j`, and the pipeline-config half of `pycypher.ingestion` (`config` → `nmetl.config`, `validation`, `pipeline_builder`, `introspector`, `data_preview`).
- `OutputFormat` now lives in `pycypher.ingestion.output_writer` (re-exported by `nmetl.config`) because `Star.stream_query_to_uri` needs it.
- Stale imports such as `from pycypher.ingestion import PipelineConfig` raise an `AttributeError` naming the new module.
- `fastopendata` now depends on `nmetl`.
- Tests for the moved modules live in `packages/nmetl/tests`.

### Added

#### Performance & Indexing
- Graph-native index system (`GraphIndexManager`, `AdjacencyIndex`, `PropertyValueIndex`, `EntityLabelIndex`) — transforms pattern matching from O(E) full table scans to O(degree) neighbor lookups
- LeapfrogTriejoin algorithm for worst-case-optimal multi-way joins — O(N^{w/2}) vs O(N^{w-1}) for iterated binary joins (Veldhuizen 2014)
- Vectorized property store with O(k log N) bulk resolution — eliminates O(N log N) build cost per type on first property access
- DataFrame copy elimination via RangeIndex guards — removes 5 redundant copies per query in hot paths
- Cardinality estimator for query optimization
- JOIN algorithm selection optimizer (hash join vs. sort-merge vs. leapfrog)
- Learned join selectivity feedback loops with geometric mean correction factors for self-improving query plans

#### Caching & Resource Management
- Intelligent query result cache with SLRU hybrid eviction and per-type invalidation
- Query rate limiting framework (`QueryRateLimiter`) — thread-safe token bucket with per-session and per-caller limiting via `PYCYPHER_RATE_LIMIT_QPS` and `PYCYPHER_RATE_LIMIT_BURST`

#### Security & Observability
- Enterprise audit logging (`pycypher.audit`) — opt-in JSON-structured query audit log activated via `PYCYPHER_AUDIT_LOG`, records query_id, timing, status, and row counts (never logs parameter values)
- Unified backend integration protocol (`backend_engine`) for pluggable DataFrame engines with DuckDB, Polars, and Pandas backends

#### Developer Experience
- Keyword typo detection in `CypherSyntaxError` (50+ Cypher keywords)
- Improved error messages with contextual guidance and "Did you mean?" suggestions
- Sphinx documentation builds with zero warnings
- Diagnostic logging for silent query optimizer fallbacks
- Per-marker test timeouts for CI reliability
- `nmetl config --show-effective` CLI command for runtime configuration inspection

### Fixed
- SecurityError bypass in error policy configuration
- Shortest path algorithm result filtering
- Multi-match clause variable binding bug
- README typo corrections

### Changed
- Intersphinx configuration handles SSL certificate issues gracefully

## [0.0.19] - 2026-03-20

### Added
- PySpark backend integration via PR #11
- Property graph mutation support (CREATE, SET, DELETE)
- Multi-query composition for ETL pipelines with cross-query optimization
- DuckDB-based data ingestion from CSV, Parquet, JSON, and SQL sources
- YAML pipeline configuration with environment variable interpolation
- `nmetl` CLI tool with `run`, `validate`, and `list-queries` subcommands
- Interactive REPL with readline history and multi-line query support
- Query profiler for execution time analysis
- Query complexity analyzer
- Input validator with query size and nesting depth limits
- Comprehensive security module for URI and path validation
- Cloud storage support (S3, GCS, Azure Blob) via optional dependencies
- Delta Lake storage backend
- Dask integration for large-dataset processing
- Polars backend (optional)
- Neo4j sink for writing results to graph databases
- 7,600+ tests

### Changed
- Upgraded to Python 3.14+ requirement
- Migrated to `uv` for dependency management
- Adopted strict type checking with `ty check`

## [0.0.18] - 2026-02-21

### Added
- RETURN clause support
- WITH clause functionality
- Relationship attribute access in queries
- Relational algebra conversion for query execution
- Filter and Projection operations
- Disambiguated variable mapping in relationship patterns

### Fixed
- Relationship join correctness
- Variable mapping in multi-hop relationship patterns
- Long pattern path disambiguation

## [0.0.17] - 2026-01-20

### Added
- Algebra-based query execution engine (v2 rewrite)
- Sphinx documentation infrastructure with autodoc, napoleon, viewcode
- Google-style docstring coverage across core modules
- Auto-generated Cypher grammar from BNF specification
- AST parsing pipeline
- Filter operations on relational algebra

### Removed
- Redundant MultiJoin class

## [0.0.16] - 2025-12-07

### Added
- SAT solver integration (pycosat) for constraint-based pattern matching
- Algebra experiment for relational query representation

### Fixed
- Interface between Cypher parser and SAT solver
- Unit test stabilization

## [0.0.15] - 2025-11-09

### Added
- Docker Compose development environment
- FoundationDB container integration
- Neo4j and FastAPI container support
- Thread manager for concurrent operations

### Fixed
- Container compatibility with FoundationDB builds
- Dockerfile simplification for development

## [0.0.14] - 2025-04-06

### Added
- GitHub Pages documentation deployment
- DVC pipeline for data processing
- DataSource URI configuration with options extraction
- Trigger support for relationships

### Fixed
- Linting problems across codebase
- CLI path resolution

## [0.0.1] - 2025-03-09

### Added
- Initial monorepo structure with `pycypher` and `shared` packages
- Cypher query parser using Lark grammar
- Pattern matching engine for graph queries
- Pandas-based query execution backend
- MATCH clause with node and relationship patterns
- WHERE clause with property filters
- Basic variable binding and scope management

[Unreleased]: https://github.com/zacernst/pycypher/compare/main...HEAD
