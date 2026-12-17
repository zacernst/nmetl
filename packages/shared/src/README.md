# src

## Overview
Standard `src/`-layout wrapper directory for the `shared` package; it
exists only so that `shared` is importable from an installed wheel
without leaking build artifacts into the import path. It contains a
single package directory.

## Subdirectories & Boundaries
- [`shared/`](shared/README.md) — the package implementation (a flat
  module set, no further subpackages). See that contract for the full
  Interface/Invariants/Side Effects.
