# src

## Overview
Standard `src/`-layout wrapper directory for the `pycypher` package; it
exists only so that `pycypher` is importable from an installed wheel
without leaking build artifacts into the import path. It contains a
single package directory.

## Subdirectories & Boundaries
- [`pycypher/`](pycypher/README.md) — the package implementation. See
  that contract for the full Interface/Invariants/Side Effects, and for
  links to the seven subpackages (`ast_models/`, `grammar_rule_mixins/`,
  `exceptions/`, `backends/`, `ingestion/`, `plan/`, `scalar_functions/`).
