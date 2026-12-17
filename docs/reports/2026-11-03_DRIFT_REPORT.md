# EGM Drift Report — 2026-11-03

Scope: all README.md contract files created or modified by the `egm-bootstrap`
run earlier in this session (root + 24 package/subpackage contracts).

## README.md (root)

No drift detected. `make check`/`make docs`/`make test`/`make test-fast`,
`nmetl run|validate|repl --entity|health|health-server|metrics|security-check`,
`scripts/check_import_cycles.py --ratchet`, `scripts/check_api_surface.py`,
`StatsDExporter` (UDP socket), `shared.telemetry` (Pyroscope), and
`nmetl/sinks/neo4j.py` network side effect all verified present in source.

## packages/README.md, packages/*/src/README.md

No drift detected. Child links resolve; "pycypher ships no console scripts"
confirmed (no `[project.scripts]` in `packages/pycypher/pyproject.toml`);
`nmetl`'s single `nmetl` console script confirmed in
`packages/nmetl/pyproject.toml:54`; `shared`'s flat-module claim holds (its
only subdirectory, `config/`, contains only `.tex`/`.pdf`/`.aux` LaTeX build
artifacts, no source).

## packages/pycypher/README.md

- **Stale Python version requirement**: Installation section (line 11) states
  "PyCypher requires **Python 3.12+**", but `packages/pycypher/pyproject.toml:10`
  and the root `pyproject.toml:32` both pin `requires-python = "==3.14.*"`.
  This line predates the bootstrap run (preserved human-authored content under
  the Correction Policy) but is drift against the current manifest.
- `testpaths = ["tests", "packages/nmetl/tests"]` claim: confirmed verbatim in
  root `pyproject.toml:328-331`.
- `Star`, `Star.available_functions()`, `ContextBuilder`, `validate_query()`,
  `SemanticValidator`, `Pipeline`, `Stage`, `ResultCache`, `get_cache_stats()`:
  all confirmed present at the stated module paths. No drift on the
  bootstrap-added Subdirectories/Global Invariants/Global Side Effects
  sections.

## packages/nmetl/README.md

- **Non-existent CLI flag**: "Other commands" lists `nmetl config --show-effective`.
  No such flag exists. `nmetl config` only accepts `--json`
  (`src/nmetl/cli/system.py:245-253`); the "effective/resolved configuration"
  behavior actually lives on a separate command, `nmetl show-config
  [--format table|json]` (`src/nmetl/cli/system.py:258-270`).
- **Deployment guide claim unverifiable**: "Deployment guide (Docker image
  runs `nmetl health-server`)" — `docs/deployment/index.rst` (the linked doc)
  describes Docker Compose/Spark deployment modes and never mentions
  `health-server` or any Docker image command.
- All other claims confirmed: `load_pipeline_config`, `validate_config`,
  `validate_config_dict`, `PipelineBuilder`, `nmetl.introspector`,
  `nmetl.data_preview`, `nmetl.health_server`, `nmetl.sinks.neo4j`, and
  `pycypher.ingestion.output_writer.OutputFormat` (re-exported at
  `nmetl/config.py:47`) all exist at the stated paths. The Neo4j sink
  `except TypeError, ValueError:` syntax-error invariant is confirmed (see
  `packages/nmetl/src/nmetl/sinks/README.md` finding below).

## packages/shared/README.md

- **Non-existent function**: Quick-start snippet for `shared.logger` shows
  `from shared.logger import get_logger; logger = get_logger("my_module")`.
  No `get_logger` function exists in `shared/logger.py`; the module instead
  exposes a module-level `LOGGER` singleton (`logger.py:194`) configured at
  import time from `PYCYPHER_LOG_LEVEL`/`PYCYPHER_LOG_FORMAT`. Correct usage
  is `from shared.logger import LOGGER`.
- All other claims confirmed: `QUERY_METRICS` singleton (`metrics.py:797`),
  `PYCYPHER_METRICS_EXPORT`/`PYCYPHER_METRICS_EXPORT_INTERVAL_S`
  (`exporters.py`), `PYCYPHER_OTEL_ENABLED` (`otel.py`), `deprecated()`
  decorator (`deprecation.py:106`), and the 10-module flat layout all match.

## packages/nmetl/src/nmetl/README.md (package core)

No drift detected. Spot-checked `PipelineConfig`/`load_with_sources`/
`load_pipeline_config`, `_validate_import_path`/`_BLOCKED_IMPORT_MODULES`,
`SourcesConfig.check_unique_source_ids`, `PipelineConfig.check_version`,
`PipelineBuilder`'s full method set (`add_entity_source`,
`remove_entity_source`, `update_entity_source`, `add_relationship_source`,
`add_query`, `add_output`, `undo`, `redo`, `snapshot`, `diff`, `restore`,
`validate`, `history`, `to_yaml`, `save`, `_record_operation`,
`_source_id_exists`), `validate_config_dict`/`validate_config`/
`validate_field`/`detect_legacy_format`/`suggest_migration`,
`DataSourceIntrospector` (`_load`/`get_schema`/`sample`/`get_column_stats`),
`DataSampler`/`QueryTester`/`PreviewCache`/`_duckdb_read_fn`,
`run_health_server`/`_handle_health`/`_handle_ready`,
`nmetl_cli.py:cli`/`main`/`_eager_validate_uri`, `repl.py:CypherRepl`'s full
`do_*` command set and `_execute_query`, and `__init__.py`'s
`load_pipeline_config`/`validate_config`/`validate_config_dict` re-exports —
all confirmed present at the stated locations with matching signatures.

## packages/nmetl/src/nmetl/cli/README.md

No drift detected. Spot-checked `main.py:cli`/`SuggestingGroup.resolve_command`,
`pipeline.py:_load_query_text`/`_reorder_queries_by_dependency`/
`_try_streaming_run`/`run_impl`/`run`/`validate`/`list_queries`,
`security.py:security_check`'s `severity_order` list, `system.py:metrics`/
`config`/`show_config`/`health`/`health_server` and their `_impl` backers,
`query.py:parse`/`query`/`format_query`, `schema.py:functions`/`schema`/
`schema_impl`, `utility.py:compat_check`/`compat_check_impl`,
`interactive.py:repl`/`repl_impl`, and `common.py`'s full helper set
(`cli_error`, `load_data_source`, `load_config`, `ErrorPolicyTracker`,
`format_validation_errors`, `translate_duckdb_error`, `match_error_label`,
`get_pipeline_error_label`, `get_adhoc_error_label`) — all confirmed.

## packages/nmetl/src/nmetl/sinks/README.md

Beyond the false "Python 2 syntax" claim already covered in the
CROSS-CUTTING finding above (the dedicated "Correctness note" and the
Verification section's "tests cannot currently collect" claim are both
**incorrect** — the 121 tests across the four listed test files collect and
import successfully), no further drift was found: `NodeMapping`/
`RelationshipMapping`, `Neo4jSink.__init__(uri, user, password, *,
database=None, batch_size=500, encrypted=None)`, `write_nodes`/
`write_relationships`/`close`, `_node_merge_cypher`/`_rel_merge_cypher`
(MERGE vs. MATCH-for-endpoints), `_validate_cypher_identifier`,
`_validate_columns`, `_build_node_rows`, `_drop_nulls`, `_coerce_value`, the
batch-math in `_write_batches`, and `__all__ = ["Neo4jSink", "NodeMapping",
"RelationshipMapping"]` all confirmed present and matching.

## packages/shared/src/shared/README.md

No drift detected. This file correctly documents the module-level `LOGGER`
singleton (not `get_logger`) — consistent with source, and in fact the
correct reference contradicting the parent `packages/shared/README.md` drift
noted above. Spot-checked: `_MAX_SAMPLES = 1000` (`metrics.py:86`),
`detect_subprocesses=True` (`telemetry.py:36`), `_ThreadSafeRichHandler.emit`
(`logger.py:155,179`), `IntentRegistry.assess_risk` HIGH/LOW/MEDIUM
precedence (`file_intent.py:111`), `PYCYPHER_AUDIT_HMAC_KEY`/
`PYCYPHER_AUDIT_MAX_RECORDS`/`secrets.token_bytes` (`audit_chain.py`) — all
confirmed.

## CROSS-CUTTING: false "Python 2 syntax bug" claim (critical correction)

The bootstrap pass documented `except TypeError, ValueError:` /
`except OSError, SyntaxError:` as invalid Python-2-style syntax causing a
`SyntaxError` under Python 3.14, in three places:
`packages/nmetl/src/nmetl/sinks/README.md` (Invariants/Side
Effects/Verification + the dedicated "Correctness note"),
`packages/nmetl/README.md` (Global Invariants), and
`scripts/README.md` (Invariants, for `check_import_cycles.py:69` and
`check_orphan_modules.py:81`).

**This claim is false.** Python 3.14 ships PEP 758 (unparenthesized
multi-exception `except`/`except*`), under which `except TypeError,
ValueError:` is syntactically valid and semantically identical to
`except (TypeError, ValueError):` — confirmed empirically:
`ast.parse()` succeeds on all three files under the project's `uv run
python` (3.14.7), a raised `ValueError` is caught by `except TypeError,
ValueError:`, an uncaught type (`KeyError`) still propagates, and
`uv run pytest packages/nmetl/tests/test_neo4j_sink.py --collect-only`
collects all 121 tests with zero errors. `nmetl.sinks.neo4j` imports
successfully; `Neo4jSink` is not broken.

This is drift introduced by the bootstrap run itself and should be
corrected in the four affected README sections (see recommendation below).

## packages/pycypher/src/pycypher/README.md (core engine)

No drift detected. Spot-checked `Star.execute_query`/`rollback_query`,
`_warmup_ast_cache`, `Context.commit_query`/`_data_epoch`,
`GraphIndexManager._check_epoch`, `BindingFrame._relation`,
`ExecuteStage`, `path_expander` frontier/BFS caps
(`_MAX_FRONTIER_ROWS=1_000_000`, `_MAX_BFS_TOTAL_ROWS=5_000_000`,
`_MAX_UNBOUNDED_PATH_HOPS=20`), `relation_engine.is_relation_eligible`,
`grammar_parser._eager_compile_thread`, `TimeoutHandler` SIGALRM,
`audit.py`/`PYCYPHER_AUDIT_LOG`, `rate_limiter.get_global_limiter`,
`cypher_lsp.main` stdin/stdout — all confirmed at the stated locations.

## packages/pycypher/src/pycypher/{ast_models,grammar_rule_mixins,exceptions,backends,ingestion,plan,scalar_functions}/README.md

No drift detected in any of the seven subpackage contracts. Each was
spot-checked against source for its most specific/falsifiable claims
(e.g. `MAX_QUERY_NESTING_DEPTH` traversal guard, `RelationshipPattern.direction`
required field, grammar-mixin sentinel dict keys `_lc_filter`/`_lc_projection`,
the stdlib-subclassing exception hierarchy, `validate_identifier` regex,
`DuckDBBackend`/`SparkBackend` close idempotency, ingestion `security.py`
SSRF/SQLi/path-traversal guards, the `plan/` IR's frozen dataclasses and
`Unsupported`-raising rules, and `scalar_functions`' `isInteger`-checks-bool-first
ordering, `MAX_COLLECTION_SIZE` guards on `lpad`/`rpad`/`range`). All matched.

## examples/README.md

No drift detected. Verified all 8 script filenames, `logging.disable` call
sites, the `is_long_name` custom function registration, and the
`backend_selection.py` `try/except Exception` DuckDB-optional pattern.

## examples/retail_analytics/README.md

No drift detected. `business_report_simple.cypher` wiring in `pipeline.yaml`,
all `run_pipeline.py`/`validate_tutorial.py` function names, and the
`shutil.rmtree`/`subprocess.run` side effects all confirmed.

## examples/social_network/README.md

- **Non-existent methods in a pre-existing code sample**: the "Data Loading"
  section (predates this bootstrap run) shows
  `ContextBuilder().add_entity_csv("Person", "data/people.csv")...add_relationship_csv(...)`.
  Neither `add_entity_csv` nor `add_relationship_csv` exists on
  `ContextBuilder` (`pycypher/src/pycypher/ingestion/context_builder.py`
  only defines `add_entity`, `add_relationship`, and `from_dict`). The
  actual `run_demo.py:load_graph` (correctly documented in the
  bootstrap-added Invariants section) uses `pd.read_csv` +
  `ContextBuilder.from_dict(...)`, not the fluent CSV-loader API shown in
  the prose example.
- All bootstrap-added Interface/Invariants/Side Effects claims (`DATA_DIR`,
  demo function list and ordering, `demo_observability`'s defensive
  `shared.metrics.QUERY_METRICS` import, `logging.disable` at `__main__`
  only) are confirmed correct.

## scripts/README.md

- **False "Python 2 syntax" invariant** (Invariants section): the claim that
  `check_import_cycles.py:69` and `check_orphan_modules.py:81`'s
  `except OSError, SyntaxError:` is "Python 2 syntax and raises `SyntaxError`
  under the Python 3 interpreter" is the same false claim documented in the
  CROSS-CUTTING finding above — it is valid PEP 758 syntax under this
  project's required Python 3.14 and the exception-suppression branches in
  `extract_imports`/`collect_all_imports` are reachable as written. While
  verifying this file, a **fourth, previously unnoted instance** of the same
  (valid) pattern was found at `code_quality.py:131`
  (`except ValueError, IndexError:` inside `lint_summary`), which the README
  does not mention at all — further evidence this is an intentional,
  repo-wide, functioning idiom rather than a bug.
- All other claims confirmed correct: `check_api_surface.py`
  (`main`/`get_current_surface`/`load_baseline`/`save_baseline`,
  `--update-baseline`, breaking-change exit-1 logic at lines 67-83);
  `check_feature_completeness.py` (the five indicator categories, always
  exits 0); `check_file_deps.py` (`SHARED_INFRASTRUCTURE` set, `--force`,
  exit code 2); `check_import_cycles.py` (Tarjan SCC, `--ratchet`/
  `--write-baseline`, the new/growing/merging-cycle invariant at lines
  186-201); `check_orphan_modules.py` (`ALLOWLIST` = `__init__`, `__main__`,
  `conftest`, `health_server`, `cypher_lsp`, `nmetl_cli`, `_cli_query`;
  `main`/`collect_module_names`/`collect_all_imports`); `check_security_
  patterns.py` (`PATTERNS`, `scan_file`, `main`, inline `# nosec`/`# noqa`
  handling, and the per-rule `ALLOWLIST` dict keyed by `sql_format`/
  `bare_except`); `code_quality.py` (`COMPLEXITY_WARN=10`,
  `COMPLEXITY_ERROR=20`, `subprocess.run` shell-outs to `ruff check` and
  `git diff` against `HEAD` then falling back to `origin/main`, `--changed`
  flag, `print_report`/`analyze_complexity`/`lint_summary`/
  `type_annotation_coverage`); `lint_changed.sh` (`git diff --diff-filter=AMR`
  against `origin/main` default, `ruff format --check` then `ruff check`,
  non-zero exit on violations); and the already-confirmed genuine bug at
  `verify_test_files.py:49` (hardcoded `repo_root =
  Path("/home/zac/git/pycypher-nmetl")`) plus its fixed `test_files` list
  (lines 38-47) — both real, unrelated to the PEP 758 issue.

## docs/README.md

- **Stale repository path**: the "Building Documentation" and "Viewing
  Documentation" shell snippets both use `cd /pycypher-nmetl/docs`. The
  repository's actual directory/remote name is `nmetl`
  (`origin` → `github.com/zacernst/nmetl.git`), not `pycypher-nmetl` — this
  is a leftover from before the "Split out the open-source engine" rename
  (same stale old-repo-name pattern as the unrelated
  `verify_test_files.py:49` bug noted in the `scripts/README.md` section
  above, which hardcodes the identical obsolete path
  `/home/zac/git/pycypher-nmetl`).
- All other claims confirmed: `conf.py`'s three `sys.path.insert` calls
  (`../packages/{pycypher,nmetl,shared}/src` + repo root), the full
  `extensions` list (autodoc/autosummary/napoleon/viewcode/intersphinx/todo/
  coverage/mathjax/githubpages/myst_parser), `autodoc_mock_imports`
  (`pycypher.node_classes`, `pycypher.cypher_parser`, `pycypher.query`,
  `pycypher.tree_mixin`, `pycypher.lineage`, `pyroscope`),
  `autosummary_generate = False`, and `index.rst`'s `maxdepth: 2` toctree
  (`hello_world`, `getting_started`, `tutorials/index`, `api/index`,
  `user_guide/index`, `deployment/index`, `developer_guide/index`,
  `adr/index`) all match source exactly.
