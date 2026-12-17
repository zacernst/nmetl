# NMETL Documentation

## Overview
This directory contains the Sphinx documentation for the PyCypher /
NMETL project: an openCypher query engine that executes against pandas
DataFrames (BindingFrame / DuckDB execution engine), plus the `nmetl` ETL
layer and `shared` utilities (`docs/index.rst`).

## Local Interface & Invariants
- `conf.py` — Sphinx configuration. Adds the three package source trees to
  `sys.path` (`../packages/pycypher/src`, `../packages/nmetl/src`,
  `../packages/shared/src`) and the repo root. Enables extensions
  `sphinx.ext.autodoc`, `sphinx.ext.autosummary`, `sphinx.ext.napoleon`,
  `sphinx.ext.viewcode`, `sphinx.ext.intersphinx`, `sphinx.ext.todo`,
  `sphinx.ext.coverage`, `sphinx.ext.mathjax`, `sphinx.ext.githubpages`,
  and `myst_parser`. Sets `autodoc_mock_imports` for legacy/optional modules
  (`pycypher.node_classes`, `pycypher.cypher_parser`, `pycypher.query`,
  `pycypher.tree_mixin`, `pycypher.lineage`, `pyroscope`) and
  `autosummary_generate = False`.
- `index.rst` — Main entry point; `toctree` (maxdepth 2) over `hello_world`,
  `getting_started`, `tutorials/index`, `api/index`, `user_guide/index`,
  `deployment/index`, `developer_guide/index`, `adr/index`.
- `hello_world.rst` — "Zero to Hello World": a working Cypher query in
  under 5 minutes, no external files or databases.
- `getting_started.rst` — Installation (Python 3.14+, `uv`) and full
  walkthrough including relationships, aggregation, mutation, and the
  `ContextBuilder` API.
- `cypher_relational_algebra_generalization_plan.md` — Cypher → relational
  algebra translation design/progress record; references
  `docs/adr/adr-008-logical-plan-ir.rst` and
  `docs/developer_guide/relation_plan.md`.
- `duckdb_full_parity_design.md` — DuckDB full-parity design (historical);
  sibling of `duckdb_eager_path_design.md`.
- `duckdb_eager_path_design.md` — DuckDB eager-path design (all eight
  phases implemented); implementation report in
  `duckdb_eager_path_report.md`.
- `duckdb_eager_path_report.md` — Implementation report for
  `duckdb_eager_path_design.md`: what landed, what changed, what is open.
- `Makefile` — Local Sphinx build wrapper (`make html`, `make latexpdf`),
  invoked by the root `Makefile`'s `docs` target.

## Subdirectories & System Boundaries
- `adr/` — Architecture Decision Records (`.rst` only, no contract file):
  engine-level ADRs (parser, BindingFrame IR, mutation shadow-writes,
  backend protocol, etc.).
- `api/` — API Reference (`.rst` only, no contract file): Sphinx
  `automodule` pages for `pycypher`, `nmetl`, and `shared`.
- `deployment/` — Deployment & Scaling (`.rst` only, no contract file):
  Docker Compose, Spark cluster, monitoring, security, troubleshooting.
- `developer_guide/` — Developer Guide (`.rst`/`.md` only, no contract
  file): architecture, contributing, testing, release, security, and its
  own `adr/` subset.
- `tutorials/` — Tutorials (`.rst` only, no contract file): beginner
  through production-deployment tutorial series.
- `user_guide/` — User Guide (`.rst` only, no contract file): data model,
  variables, AST nodes, query processing, error handling, configuration,
  performance tuning, constants reference.
- `_static/` — static assets for the Sphinx HTML theme (currently empty
  except for `.gitkeep`); no contract file.

## Building Documentation

To build the HTML documentation:

```bash
cd docs
LC_ALL=C.UTF-8 uv run sphinx-build -b html . _build/html
```

Or using the Makefile:

```bash
cd docs
LC_ALL=C.UTF-8 make html
```

## Viewing Documentation

After building, open `_build/html/index.html` in your web browser:

```bash
$BROWSER _build/html/index.html
```

## Adding Content

### Creating a New Tutorial

1. Create a new `.rst` file in `tutorials/`.
2. Add it to the `toctree` in `tutorials/index.rst`.

### Documenting a New Module

1. Add an `automodule` directive in the appropriate `api/*.rst` file.
2. Ensure the module is importable from `sys.path` (see `conf.py`).

### Updating API Documentation

The API documentation is automatically generated from docstrings. To
update it:

1. Update docstrings in source code.
2. Rebuild the documentation.

## Global Invariants
- `docs/_build/` is build output (ignored via root `.gitignore`); never
  edit generated HTML/doctree files directly.
- Every `.rst`/`.md` page reachable from `index.rst` must be reachable
  through some `toctree`, directly or transitively, or the Sphinx build
  reports an "document isn't included in any toctree" warning.

## Dependencies
Sphinx documentation requires:
- sphinx
- sphinx_rtd_theme
- myst-parser (for Markdown support)
- autodoc/napoleon extensions (for Google-style docstrings)

All dependencies are installed with the project via `uv sync`.

## Known Issues
- Some placeholder modules (e.g. `pycypher.validation`, `pycypher.solver`)
  generate warnings.
- These warnings are expected until those modules are implemented.
- The build still succeeds and generates complete documentation.

## System Verification
- Run: `cd docs && LC_ALL=C.UTF-8 uv run make html` (or `make docs` from the
  repository root, per the root `Makefile`'s `docs` target).
