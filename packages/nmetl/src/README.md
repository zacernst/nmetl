# src

## Overview
Standard `src/`-layout wrapper directory for the `nmetl` package; it exists
only so that `nmetl` is importable from an installed wheel without leaking
build artifacts into the import path. It contains a single package
directory.

## Subdirectories & Boundaries
- [`nmetl/`](nmetl/README.md) — the package implementation. See that
  contract for the full Interface/Invariants/Side Effects, and for links
  to the `nmetl/cli/` and `nmetl/sinks/` subpackages.
