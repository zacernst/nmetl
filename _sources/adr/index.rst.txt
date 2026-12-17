Architecture Decision Records
=============================

This directory documents significant architectural decisions made in PyCypher.
Each ADR captures the context, decision, alternatives considered, and
consequences of a design choice so that future contributors understand *why*
things are the way they are.

**Format:** ADRs follow the `Michael Nygard template
<https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions>`_
— Context, Decision, Alternatives Considered, Consequences.  They are numbered
sequentially and never deleted; superseded decisions are marked as such.

**Status values:** ``Accepted`` (active), ``Superseded`` (replaced by another
ADR), ``Deprecated`` (no longer relevant).

.. note::

   ADRs 009-016 previously lived under ``docs/developer_guide/adr/`` with
   their own 001-012 numbering, which collided with the numbering here.  That
   second tree was merged into this one on 2026-12-16 and removed, so these
   are now the only ADRs.  Links to the old paths will not resolve.

.. toctree::
   :maxdepth: 1

   adr-001-lark-earley-parser
   adr-002-binding-frame-ir
   adr-003-id-only-column-preservation
   adr-004-shadow-write-mutations
   adr-005-backend-engine-protocol
   adr-006-star-class-decomposition
   adr-007-cardinality-estimator-extraction
   adr-008-logical-plan-ir
   adr-009-pydantic-ast-models
   adr-010-composable-evaluators
   adr-011-graph-native-indexes
   adr-012-monorepo-workspace
   adr-013-star-coordinator
   adr-014-vectorized-evaluation
   adr-015-grammar-mixin-package
   adr-016-auto-test-markers
