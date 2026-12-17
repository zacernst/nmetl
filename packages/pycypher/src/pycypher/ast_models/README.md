# ast_models

## Overview
Defines the Pydantic-based AST node hierarchy that `pycypher` uses to represent a
parsed Cypher query: base node/algebra infrastructure (`core.py`), clause-level
nodes such as `MATCH`/`CREATE`/`MERGE`/`SET`/`RETURN` (`clauses.py`), expression
nodes such as comparisons, literals, function calls, and list/map comprehensions
(`expressions.py`), and a validation pass that walks a built AST looking for
semantic problems such as undefined or unused variables (`validation.py`). The
package `__init__.py` re-exports the full node set and lazily re-exports
`ASTConverter` from `pycypher.ast_converter` on first attribute access.

## Interface
- `ASTNode`, `Algebraizable`, `JoinType`, `RelationshipDirection`,
  `ValidationIssue`, `ValidationResult`, `ValidationSeverity`, `random_hash`
  [core.py]
- `Query`, `UnionQuery`, `PatternIntersection`, `Clause`, `Match`, `Unwind`,
  `Call`, `YieldItem`, `Return`, `With`, `ReturnItem`, `OrderByItem`,
  `ReturnAll`, `Create`, `Merge`, `Delete`, `Set`, `SetItem` /
  `SetPropertyItem` / `SetLabelsItem` / `SetAllPropertiesItem` /
  `AddAllPropertiesItem`, `Remove`, `RemoveItem`, `Foreach`, `Pattern`,
  `PatternPath`, `NodePattern`, `RelationshipPattern`, `PathLength`
  [clauses.py]
- `Expression`, `BinaryExpression`, `Or`/`Xor`/`And`, `Not`, `Comparison`,
  `StringPredicate`, `NullCheck`, `LabelPredicate`, `Arithmetic`, `Unary`,
  `PropertyLookup`, `IndexLookup`, `Slicing`, `Literal` and subclasses
  (`IntegerLiteral`, `FloatLiteral`, `StringLiteral`, `BooleanLiteral`,
  `NullLiteral`, `ListLiteral`, `MapLiteral`), `Variable`, `Parameter`,
  `FunctionInvocation`, `CountStar`, `Exists`, `ListComprehension`,
  `PatternComprehension`, `MapProjection`, `MapElement`, `CaseExpression`,
  `WhenClause`, `Reduce`, `Quantifier`, `ShortestPath`, `AllShortestPaths`
  [expressions.py]
- `validate_ast`, `extract_referenced_variables`, `find_nodes`, `print_ast`,
  `traverse_ast`, `convert_ast` [validation.py]
- `__init__.py` re-exports every symbol above, plus lazily re-exports
  `ASTConverter` / `_friendly_parse_error` / `_parse_cypher_cached` from
  `pycypher.ast_converter` via module `__getattr__` [__init__.py:__getattr__]
- Sibling package: [`pycypher.ast_converter`](../README.md) builds these
  node instances from the grammar parse tree.

## Invariants
- `ASTNode.traverse` raises `SecurityError` once recursion depth exceeds
  `MAX_QUERY_NESTING_DEPTH` (configurable via `PYCYPHER_MAX_QUERY_NESTING_DEPTH`)
  [core.py:ASTNode.traverse]
- `validate_ast` only runs undefined/unused-variable checks when the node is a
  `Query` instance [validation.py:_validate_undefined_variables]
- `RelationshipPattern.direction` is a required (non-optional)
  `RelationshipDirection` field [clauses.py:RelationshipPattern]
- `SetPropertyItem`/`SetLabelsItem`/`SetAllPropertiesItem`/`AddAllPropertiesItem`
  require their respective `variable` (and `property`/`labels`/`value`) fields
  to be non-`None`, overriding the optional defaults declared on base
  `SetItem` [clauses.py:SetPropertyItem]
- `_check_contradictory_comparisons` swallows `TypeError`/`ValueError` when
  comparing mismatched literal types rather than raising
  [validation.py:_check_contradictory_comparisons]
- Pydantic forward references between `clauses.py` and `expressions.py` must
  be resolved by `model_rebuild()` in `__init__._rebuild_models` before the
  models are usable; rebuild failures are silently swallowed per-class
  [__init__.py:_rebuild_models]
- `__getattr__` in `__init__.py` raises `AttributeError` for any name not in
  `_CONVERTER_REEXPORTS`, preserving normal module attribute-error semantics
  [__init__.py:__getattr__]

## Side Effects
- `random_hash` reads cryptographically secure random bytes via
  `secrets.token_bytes` and hashes with `hashlib.sha256` [core.py:random_hash]
- `PropertyLookup.model_post_init` emits a deprecation warning (via
  `shared.deprecation.emit_deprecation`) when the legacy `variable` field is
  used [expressions.py:PropertyLookup.model_post_init]
- `ASTNode.traverse` reads the `MAX_QUERY_NESTING_DEPTH` config value from
  `pycypher.config` at call time [core.py:ASTNode.traverse]
- Importing `__init__.py` mutates all `ASTNode` subclasses in
  `clauses`/`expressions` in place via `model_rebuild`
  [__init__.py:_rebuild_models]
- `__getattr__` lazily imports `pycypher.ast_converter` on first access of a
  re-exported converter symbol, triggering that module's own import-time side
  effects [__init__.py:__getattr__]

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
