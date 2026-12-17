# Remediation Plan — 2026-12-16

Scope: land the uncommitted working tree, then close the five "rough edges"
identified in the 2026-12-16 repository review. Written to be executed in
order; each numbered workstream is one branch and one PR.

**Nothing in this plan has been executed.** Every fact below was verified
against the working tree on 2026-12-16 (command output cited inline).

---

## 0. Baseline — verified state at time of writing

| Check | Command | Result |
|---|---|---|
| Fast test suite | `pytest -n auto -m "not slow" --ignore=tests/load_testing --ignore=tests/large_dataset .` | **10323 passed, 35 skipped, 6 xfailed, 0 failed** in 78s |
| Collected tests | `pytest --collect-only -q` | 10914 |
| API surface | `scripts/check_api_surface.py` | `API surface unchanged.` |
| Import cycles | `scripts/check_import_cycles.py --ratchet` | `OK: 5 cycle(s), all within baseline (3 baseline cycle(s))` |
| Lint | `ruff check .` | **1015 errors** (config is `select = ["ALL"]`) |
| Types (source) | `ty check packages/{pycypher,nmetl,shared}` | **169 diagnostics, 24 of them `error[...]`** |

The working tree is green. All four gates pass *with* the uncommitted
changes applied, so the uncommitted work is safe to land first and
everything after it builds on a known-good base.

### Working tree contents (`git status --porcelain`)

Two unrelated threads are tangled together in one dirty tree. They must be
split into separate commits.

**Thread A — pandas-free import path (5 source files, modified):**
- `packages/pycypher/src/pycypher/__init__.py`
- `packages/pycypher/src/pycypher/constants.py`
- `packages/pycypher/src/pycypher/execution_scope.py`
- `packages/pycypher/src/pycypher/ingestion/context_builder.py`
- `packages/pycypher/src/pycypher/ingestion/data_sources.py`

**Thread B — documentation contract pass (7 modified + 19 untracked):**
- Modified: `README.md`, `docs/README.md`, `examples/retail_analytics/README.md`,
  `examples/social_network/README.md`, `packages/{nmetl,pycypher,shared}/README.md`
- Untracked: 18 new per-directory `README.md` contract files, plus
  `docs/reports/2026-11-03_DRIFT_REPORT.md` (moved there from the repo root on
  2026-12-16 — see §2b)

---

## 1. Land Thread A — the pandas-free import path

**Branch:** `pandas-free-import-path`

### What the change does

`import pycypher` no longer imports pandas. Mechanism:
- `TYPE_CHECKING`-guarded `import pandas as pd` in `constants.py`,
  `execution_scope.py`, `context_builder.py`, `data_sources.py`, with
  function-local imports where a pandas object is actually constructed.
- A `_LAZY_SUBMODULE_ATTRS` table in `__init__.py` so `__getattr__` defers
  `Pipeline`, `PipelineContext`, `PipelineResult`, `Stage`,
  `SemanticValidator`, `validate_query`, `ResultCache`, `Star` and
  `get_cache_stats` to their defining modules — none of which have a
  pandas-free path.
- `_is_pandas_dataframe()` in `data_sources.py` probes `sys.modules` instead
  of importing pandas, so a caller that never imported pandas never forces
  it.

Verified behaviour today: `import pycypher` completes in 0.55s with
`"pandas" in sys.modules == False`, and `pycypher.__version__` still
resolves to `0.0.19`.

### 1a. Close the test gap (blocking — do before committing)

**There is no test asserting the pandas-free property.** Nothing under
`tests/` or `packages/nmetl/tests/` asserts that pandas stays out of
`sys.modules` after importing `pycypher`. Without one, the next
module-scope `import pandas as pd` silently regresses this change and the
suite stays green.

Add `tests/test_pandas_free_import.py`:
- Must run in a **subprocess** (`sys.executable -c ...`), because the
  pytest session itself imports pandas long before the test runs — an
  in-process `sys.modules` assertion is vacuous.
- Assert `import pycypher` leaves `"pandas"` out of `sys.modules`.
- Assert the same for each submodule a pandas-free consumer touches:
  `pycypher.constants`, `pycypher.execution_scope`,
  `pycypher.ingestion.context_builder`, `pycypher.ingestion.data_sources`
  (Python runs a package's `__init__.py` before any submodule, so these are
  the real regression surface).
- Assert the lazy names still resolve: `pycypher.Star`, `pycypher.Pipeline`,
  `pycypher.validate_query` etc. each return the right object, and that
  touching `pycypher.Star` *does* then pull pandas in (proving the laziness
  is real, not an accidental deletion of the attribute).
- Assert a typo still raises `AttributeError` with a suggestion — the
  pre-existing `__getattr__` contract must survive the new early-return
  branch for `_LAZY_SUBMODULE_ATTRS`.

### 1b. Fix the dangling doc reference (blocking)

`__init__.py` cites `docs/fastopendata_pandas_free_design.md` as the
rationale. **That file does not exist in this repository** (`ls docs/*pandas*`
→ no match); it presumably lives in the private FastOpenData repo. Either:
- (preferred) write a short `docs/pandas_free_import_design.md` in this repo
  stating the constraint, which subtree is out of scope and why, and point
  the comment at it; or
- reword the comment so it explains the rationale inline and cites no file.

Do not commit a comment that points at a path a reader cannot open.

### 1c. Verify, commit, push, merge

```bash
make check                       # lock-check, format, lint, typecheck, cycles, fast tests
uv run python scripts/check_api_surface.py
uv run pytest tests/test_pandas_free_import.py -v
```

Commit following the established convention (one squashed commit per PR,
sentence-case title, prose body explaining *why*, ClickUp task id in the
title if one exists, `Co-authored-by:` trailer). Push, open the PR, let CI
pass, squash-merge to `main`.

> Note on `CHANGELOG.md`: this is a behavioural change to import side
> effects. Add an `### Changed` entry under `[Unreleased]`.

---

## 2. Land Thread B — the documentation contract pass

**Branch:** `readme-contracts-and-drift-fixes`

19 untracked files and 7 modified READMEs from an `egm-bootstrap` run, plus
the audit that followed it. These have been sitting uncommitted for ~6
weeks. The drift report's own findings appear to have **already been
applied** to the working tree — spot-verified:
- The false "Python 2 `except` syntax bug" claim is corrected; all three
  affected READMEs now cite PEP 758 (`grep -rln "PEP 758" --include=README.md .`).
- `packages/pycypher/README.md:11` now reads "Python 3.14", not "3.12+".
- `nmetl config --show-effective` no longer appears in `packages/nmetl/README.md`.
- `cd /pycypher-nmetl/docs` no longer appears in `docs/README.md`.

### 2a. Fix one claim the drift pass missed (blocking — see §4)

`README.md:105` and `packages/nmetl/README.md:76` both advertise
`nmetl security-check`, **which does not exist in the shipped CLI**:

```
$ nmetl security-check --help
Error: No such command 'security-check'. Did you mean 'compat-check'?
```

This is the same class of error the drift report caught for
`nmetl config --show-effective`, and `README.md:105` is *inside the
uncommitted diff*. Resolution is coupled to workstream 4 — see there. Do
not land Thread B with this claim unqualified. Sequence the two so the
command exists (workstream 4) before, or in the same merge as, the README
that promises it.

### 2b. The drift report — decided and already applied

It is a dated session artifact, not a living document, and its findings are
already applied to the READMEs. **Decision (2026-12-16): keep the audit trail,
off the repo root.** Already done in the working tree — `docs/reports/`
created and the file moved:

```
2026-11-03_DRIFT_REPORT.md  ->  docs/reports/2026-11-03_DRIFT_REPORT.md
```

The filename was preserved as-is rather than lowercased, so `git log --follow`
and any external reference to the name still resolve. The file was untracked,
so this is a plain `mv`, not a `git mv` — it lands in this PR as a single new
file under `docs/reports/`, with nothing deleted.

Two follow-ons:
- `docs/` is a Sphinx tree. A bare `.md` dropped into it is not in any
  toctree, which raises a Sphinx warning unless it is either added to a
  toctree or excluded. Confirm `make docs` stays clean (§2c); if it warns,
  prefer adding `docs/reports/index.rst` with a toctree over suppressing the
  warning, so the report is reachable rather than merely present.
- Apply the same placement to this plan file when it is committed, so
  `docs/reports/` is the one home for dated reports.

### 2c. Verify docs still build, then commit, push, merge

```bash
make docs                        # Sphinx HTML; must not add warnings
make check
```

Commit, push, PR, squash-merge.

---

## 3. Rough edge #1 — lint and type gates are softer than they look

**Branch:** `ratchet-lint-and-type-gates`

### The problem

`.github/workflows/ci.yml`:
- L116–118: `Lint (ruff, advisory — ~1.4k remaining violations)` →
  `ruff check .` with `continue-on-error: true`. The count is also stale:
  **actual is 1015**, not ~1.4k.
- L135: the step labelled `Type check — source (ty, blocking)` ends in
  `|| true`. **It blocks nothing.** The label is false.
- L138–139: `Type check — tests (ty, advisory)` — correctly labelled.

Only `scripts/lint_changed.sh` (changed files on a PR) actually blocks.

### The fix — ratchet, do not mass-fix

Fixing 1015 ruff violations and 24 `ty` errors in one PR is not reviewable
and would touch most of the codebase. **Reuse the ratchet idiom the repo
already uses for import cycles** (`scripts/check_import_cycles.py --ratchet`
against `scripts/import_cycles_baseline.txt`) — a pattern this project has
already accepted.

1. Add `scripts/check_lint_ratchet.py` + `scripts/ruff_baseline.txt`
   (per-rule counts, so a new `F841` cannot hide behind a fixed `E501`).
2. Add `scripts/check_type_ratchet.py` + `scripts/ty_baseline.txt`, counting
   `error[...]` separately from `warning[...]` — errors are the real gate.
3. Rewrite the two CI steps to invoke the ratchets and **drop
   `continue-on-error` / `|| true`**, so the labels become true.
4. Relabel: `Lint (ruff, ratcheted — 1015 known violations)`. Better still,
   have the script print the current count so the YAML never goes stale
   again.
5. Record the policy in `DEVELOPMENT.md` and `docs/developer_guide/contributing.rst`:
   the count may only go down.

Burning the backlog down is **out of scope for this PR** and should be
separate, rule-at-a-time PRs afterwards. Good first candidates (mechanical,
`--fix`-able, low review cost): `F401` unused-import (23), `RUF015` (18),
`SIM105` (19).

### Verify

```bash
uv run python scripts/check_lint_ratchet.py     # passes at baseline
uv run python scripts/check_type_ratchet.py     # passes at baseline
# then prove the gate bites: introduce a deliberate violation, confirm non-zero exit, revert
```

---

## 4. Rough edge #2 — the half-finished CLI refactor (now a real bug)

**Branch:** `switch-cli-entry-point-to-modular-group`

### The problem

Two CLI layers coexist:
- `packages/nmetl/src/nmetl/nmetl_cli.py` — 38KB legacy monolith, **and the
  actual console script** (`packages/nmetl/pyproject.toml:54`:
  `nmetl = "nmetl.nmetl_cli:main"`). Defines 14 commands and delegates most
  bodies into `nmetl.cli.*`.
- `packages/nmetl/src/nmetl/cli/main.py` — modular group, registers **16**
  commands.

The two commands the live CLI is missing are `security-check` and
`show-config`. Both are implemented (`nmetl/cli/security.py`,
`nmetl/cli/system.py`) and both are registered by `cli/main.py` — they are
simply unreachable because the entry point points at the monolith. And
`security-check` is advertised in two READMEs (§2a). Verified:

```bash
$ python -c "from click.testing import CliRunner; from nmetl.cli.main import cli; \
             print(CliRunner().invoke(cli,['--help']).output)"   # 16 commands, incl. both
$ nmetl security-check --help                                    # No such command
```

So this is not merely cosmetic debt: a documented command is missing from
the shipped tool.

### The fix

Repoint `[project.scripts]` at `nmetl.cli.main:cli` and reduce
`nmetl_cli.py` to a thin backward-compatible shim (it has public helpers
that `_cli_query.py` imports from it — `_cli_error` and friends — so it
cannot simply be deleted).

**Two regressions to port before flipping the switch** — `cli/main.py` is
not yet a superset of the monolith's *interface*:
1. **`--version` is missing** from the modular group. The legacy group has
   it; the modular one offers only `--verbose` / `--debug`. Add
   `@click.version_option`.
2. **The help text regresses.** The legacy group docstring
   (`nmetl_cli.py:553`) is the rich one users see today — "Nmetl —
   Node-to-node Managed ETL pipeline runner", typical-workflow numbered
   steps, ad-hoc query example, function-exploration examples. The modular
   docstring is three lines. Port the legacy docstring verbatim.

Keep `SuggestingGroup` (the did-you-mean behaviour) — it already exists in
`cli/main.py`.

### Verify

```bash
uv sync                                   # re-link the console script
nmetl --help                              # 16 commands; rich help text intact
nmetl --version
nmetl security-check --help               # must now resolve
nmetl show-config --help                  # must now resolve
uv run pytest packages/nmetl/tests -q     # CLI tests, incl. CliRunner suites
make check
```

Add a test asserting the console-script group exposes exactly the expected
command set, so an entry-point drift like this fails CI next time rather
than shipping.

---

## 5. Rough edge #3 — stale `pycypher-nmetl` repository name

**Branch:** `fix-stale-repo-name`

Nine occurrences of the pre-split repository name. The remote is
`github.com/zacernst/nmetl.git`.

| File:line | Current | Should be |
|---|---|---|
| `CONTRIBUTING.md:12` | `git clone .../zacernst/pycypher-nmetl.git` | `.../zacernst/nmetl.git` |
| `CONTRIBUTING.md:13` | `cd pycypher-nmetl` | `cd nmetl` |
| `packages/nmetl/pyproject.toml:51` | `Homepage = ".../zacernst/pycypher-nmetl"` | `.../zacernst/nmetl` |
| `docs/deployment/monitoring.rst:278` | `docker volume rm pycypher-nmetl_spark-events` | `nmetl_spark-events` |
| `docs/deployment/troubleshooting.rst:32` | `docker volume rm pycypher-nmetl_uv-cache` | `nmetl_uv-cache` |
| `docs/developer_guide/architecture.rst:13` | `pycypher-nmetl/` (tree root) | `nmetl/` |
| `docs/developer_guide/contributing.rst:28` | `cd pycypher-nmetl` | `cd nmetl` |
| `docs/developer_guide/index.rst:22` | `github.com/**pycypher**/pycypher-nmetl/...` | `github.com/zacernst/nmetl/...` |
| `scripts/verify_test_files.py:49` | `Path("/home/zac/git/pycypher-nmetl")` | see below |

Notes:
- `docs/developer_guide/index.rst:22` has **two** errors — wrong org
  (`pycypher`, not `zacernst`) as well as wrong repo name.
- The two `docker volume rm` lines: Compose derives volume names from the
  project directory, and `docker-compose.yml:110,116` declare bare
  `uv-cache` / `spark-events`. With the directory now `nmetl`, the real
  names are `nmetl_uv-cache` / `nmetl_spark-events`.
- `scripts/verify_test_files.py:49` hardcodes an **absolute developer-machine
  path**. Do not merely rename it — replace with a path derived from the
  script location (`Path(__file__).resolve().parents[1]`), matching how the
  other `scripts/*.py` gates locate the repo root. (Aside: this same stale
  absolute path is why the `headroom` MCP server fails to start in this
  environment — it is configured against
  `/home/zac/git/pycypher-nmetl/.venv/bin/headroom`. That config lives
  outside this repo and is **out of scope**, but worth fixing at the same
  time.)

### Verify

```bash
grep -rn "pycypher-nmetl" --include='*.py' --include='*.md' --include='*.rst' \
     --include='*.toml' . | grep -v '.venv\|.git/'     # expect: no hits
make docs                                              # links still resolve
uv run python scripts/verify_test_files.py             # runs from any cwd
```

---

## 6. Rough edge #4 — duplicated ADR trees

**Branch:** `consolidate-adrs`

### The problem

Two ADR directories, **both wired into the rendered docs**
(`docs/index.rst:19` → `adr/index`; `docs/developer_guide/index.rst:12` →
`adr/index`, relative). Numbering collides — both use 001–008 — and five
subjects are documented twice.

**Duplicate pairs (fold into the canonical `docs/adr/` number):**

| `docs/developer_guide/adr/` | `docs/adr/` | Subject |
|---|---|---|
| `002-lark-earley-parser` | `adr-001` | Lark / Earley parser |
| `001-binding-frame-ir` | `adr-002` | BindingFrame IR |
| `004-shadow-write-atomicity` | `adr-004` | Shadow-write mutations |
| `006-pluggable-backends` | `adr-005` | Backend engine protocol |
| `009-star-coordinator` | `adr-006` | Star decomposition / coordinator role — **partial overlap only; read both before folding** |

**Unique to `docs/adr/` (keep):** `003-id-only-column-preservation`,
`007-cardinality-estimator-extraction`, `008-logical-plan-ir`.

**Unique to `docs/developer_guide/adr/` (migrate, renumbered):**

| Source | New |
|---|---|
| `003-pydantic-ast-models` | `adr-009` |
| `005-composable-evaluators` | `adr-010` |
| `007-graph-native-indexes` | `adr-011` |
| `008-monorepo-workspace` | `adr-012` |
| `010-vectorized-evaluation` | `adr-013` |
| `011-grammar-mixin-package` | `adr-014` |
| `012-auto-test-markers` | `adr-015` |

### The fix

Make `docs/adr/` canonical — it carries `adr-008-logical-plan-ir`, which
documents the active DuckDB out-of-core work. Then:
1. Fold the five duplicate pairs, preserving any content unique to the
   `developer_guide` copy rather than discarding it wholesale.
2. Migrate the seven unique ADRs with the renumbering above.
3. Update `docs/adr/index.rst` to list all 15.
4. Delete `docs/developer_guide/adr/` and drop the toctree entry at
   `docs/developer_guide/index.rst:12`; add a one-line pointer to
   `../adr/index` in its place so existing links do not dead-end.
5. `grep -rn "developer_guide/adr"` and fix every inbound reference
   (READMEs, `DEVELOPMENT.md`, other `.rst`).

Renumbering rewrites published URLs on the `gh-pages` site. Accept it
(project is Alpha `0.0.x`) but note it in `CHANGELOG.md`.

### Verify

```bash
make docs                                  # zero new Sphinx warnings; no duplicate labels
grep -rn "developer_guide/adr" . | grep -v '.git/'    # expect: no hits
```

---

## 7. Rough edge #5 — stale branches and a leftover worktree

**Branch:** none — housekeeping, no PR.

Five local and eight remote branches survive the ten merged PRs. Because
the PRs were **squash-merged**, none of these is an ancestor of `main`:

```
$ git branch --merged main        # (empty)
$ git branch --no-merged main
  fix-instrumented-backend-cycle-connection
  fix/dedupe-raw-file-scans
+ fix/scope-cached-raw-scan
  log-cycle-memory-diagnostic
  pr-4
```

Consequences:
- `git branch -d` will **refuse**; `-D` is required. That is expected here,
  not a warning sign — but confirm each branch's work is present in `main`
  (by PR number) before forcing.
- `fix/scope-cached-raw-scan` carries a `+`: it is **checked out in a second
  worktree** at `~/git/nmetl-scope-raw-scan` (commit `b5add07`, which is
  *not* on `main`). `git worktree remove` it first — and inspect `b5add07`
  before discarding, since it is ahead of what PR #7 squashed.

### Sequence

```bash
git worktree list
git -C ~/git/nmetl-scope-raw-scan status       # confirm clean / nothing unlanded
git log --oneline main..fix/scope-cached-raw-scan   # inspect before discarding
git worktree remove ~/git/nmetl-scope-raw-scan
for b in fix-instrumented-backend-cycle-connection fix/dedupe-raw-file-scans \
         fix/scope-cached-raw-scan log-cycle-memory-diagnostic pr-4; do
  git branch -D "$b"
done
git push origin --delete bounded-rss-streaming-acceptance-test \
  cycle-duckdb-connection cycle-duckdb-connection-pipeline-wiring \
  fix-instrumented-backend-cycle-connection fix/dedupe-raw-file-scans \
  fix/scope-cached-raw-scan log-cycle-memory-diagnostic
git remote prune origin
```

**Do not delete `origin/gh-pages`** — it is the published documentation
site (`Documentation = "https://zacernst.github.io/nmetl/"`,
`pyproject.toml:64`).

Optionally enable GitHub's "automatically delete head branches" so this
does not recur.

---

## 8. Execution order and coupling

```
1. pandas-free-import-path          ── independent; land first (smallest, highest risk if it rots)
2. switch-cli-entry-point ──┐
3. readme-contracts ────────┘       ── §2a couples these: the README promises `security-check`
4. fix-stale-repo-name              ── independent
5. consolidate-adrs                 ── after 4 (both touch docs/developer_guide/*.rst)
6. ratchet-lint-and-type-gates      ── LAST: baselines must be captured after
                                       all source churn above, or they are stale on arrival
7. branch + worktree cleanup        ── anytime; no PR
```

Two hard constraints:
- **Workstream 3 (lint/type ratchet) must come last.** Capturing baselines
  before workstreams 1, 2 and 4 land means the recorded counts are wrong the
  moment they merge.
- **Workstreams 2 and 4 must not be merged in the wrong order.** Merging the
  README pass alone ships a documented command that does not exist. Either
  merge 4 first, or combine them.

## 9. Per-PR definition of done

1. `make check` green locally.
2. `uv run python scripts/check_api_surface.py` → `API surface unchanged.`
   (or an intentional, reviewed baseline update).
3. `uv run python scripts/check_import_cycles.py --ratchet` green.
4. `make docs` adds no new Sphinx warnings (for any PR touching docs).
5. New behaviour has a test that fails without the change.
6. `CHANGELOG.md` `[Unreleased]` updated for anything user-visible
   (workstreams 1, 4, 5, 6).
7. Commit message follows repo convention: sentence-case title, ClickUp task
   id in parentheses where one exists, prose body explaining *why* (not
   what), `Co-authored-by:` trailer.
8. Pushed, PR opened, CI green, **squash-merged** to `main` (preserving the
   repo's linear history), head branch deleted.

## 10. Known risks

- **Workstream 4 is the only one that changes shipped behaviour.** Flipping
  the console script swaps the user-facing CLI group wholesale. The
  `--version` and help-text regressions above are the two found by
  inspection; there may be more divergence between the two groups in option
  names, defaults, and exit codes. Diff the two groups command-by-command
  before merging, not just the command *list*.
- **Workstream 6 renumbers published ADR URLs**, breaking inbound links to
  the `gh-pages` site.
- **Workstream 7 force-deletes branches** that are not ancestors of `main`.
  The `fix/scope-cached-raw-scan` worktree is at a commit ahead of `main`;
  inspect it before discarding.
- The lint/type ratchet **locks in** 1015 violations and 24 type errors as
  acceptable. It stops the bleeding; it is not a fix. Schedule the burndown
  PRs or the baseline becomes permanent.
