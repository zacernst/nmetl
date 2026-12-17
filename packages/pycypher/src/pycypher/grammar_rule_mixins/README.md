# grammar_rule_mixins

## Overview
Implements the Lark `Transformer` mixin classes whose methods are the grammar
callbacks invoked while parsing a Cypher query. Each mixin owns one slice of
the grammar — clauses/statements (`clauses.py`), functions and
CASE/comprehension/quantifier expressions (`functions.py`), operator and
predicate expressions (`expressions.py`), graph patterns (`patterns.py`), and
literals/identifiers (`literals.py`) — and together they are composed into
the full `CypherASTTransformer` used elsewhere in `pycypher` to turn a parse
tree into the dict-based AST that `pycypher.ast_converter` later converts
into typed `pycypher.ast_models` nodes.

## Interface
- `ClauseRulesMixin`: grammar callbacks for query structure, `UNION`,
  `MATCH`, `CREATE`, `MERGE`, `DELETE`, `SET`, `REMOVE`, `FOREACH`, `UNWIND`,
  `CALL`/`YIELD`, `RETURN`/`WITH`, `WHERE`, `ORDER BY`, `SKIP`, `LIMIT`
  [clauses.py:ClauseRulesMixin]
- `FunctionRulesMixin`: grammar callbacks for function invocation, `CASE`,
  list/pattern comprehension, `REDUCE`, quantifiers (`ALL`/`ANY`/`SINGLE`/
  `NONE`), and map projection [functions.py:FunctionRulesMixin]
- `ExpressionRulesMixin`: grammar callbacks for boolean/comparison/
  arithmetic/string/null/label-predicate and postfix expressions
  [expressions.py:ExpressionRulesMixin]
- `PatternRulesMixin`: grammar callbacks for patterns/paths, node/
  relationship patterns, label expressions, property maps, and path-length
  rules [patterns.py:PatternRulesMixin]
- `LiteralRulesMixin`: grammar callbacks for number/string/boolean/null/
  list/map literals, parameters, and variable-name normalization
  [literals.py:LiteralRulesMixin]
- `__all__` in `__init__.py` re-exports `ClauseRulesMixin`,
  `ExpressionRulesMixin`, `FunctionRulesMixin`, `LiteralRulesMixin`,
  `PatternRulesMixin` [__init__.py:__all__]

## Invariants
- `ClauseRulesMixin.update_statement` uses frozenset `_UPDATE_TYPES`
  membership to classify dict args as `update_clauses` vs `prefix_clauses`,
  and always places the return clause last in `ordered_clauses` regardless
  of its position in args [clauses.py:ClauseRulesMixin.update_statement]
- `ClauseRulesMixin._ambig` enforces a fixed priority order when resolving
  Lark ambiguity nodes: dict nodes with `type == 'Not'` first, then any
  other dict, then the first raw arg [clauses.py:ClauseRulesMixin._ambig]
- `FunctionRulesMixin.function_name` treats a namespace as present only when
  `len(args) > 1`, otherwise returns a bare simple-name string
  [functions.py:FunctionRulesMixin.function_name]
- `FunctionRulesMixin.list_comprehension`/`list_filter`/`list_projection`
  use sentinel dict keys (`_lc_filter`/`_lc_projection`) to disambiguate the
  optional `WHERE` filter from the optional projection when only one of the
  two dict-valued args is present
  [functions.py:FunctionRulesMixin.list_comprehension]
- `not_expression` counts `NOT_KEYWORD` tokens and negates only on odd
  count (double negation cancels) [expressions.py:not_expression]
- `string_predicate_op` always normalizes operator text to uppercase and
  joins multi-word operators with a single space
  [expressions.py:string_predicate_op]
- `exists_content` only wraps args in an `ExistsSubquery` dict when the
  first arg's type is one of `MatchClause`/`ReturnStatement`/`With`/
  `Unwind`, otherwise it returns the first arg unchanged
  [expressions.py:exists_content]
- `path_length` defaults the lower bound to 1 when the range is unbounded
  and no explicit min was given, matching Cypher variable-length-path
  semantics [patterns.py:path_length]
- `node_pattern_filler`/`rel_filler` assign only the first encountered
  string argument to `variable` (guarded by `'variable' not in filler`)
  [patterns.py:node_pattern_filler]
- `label_name`/`rel_type`/`property_name`/`variable_name`/`parameter_name`
  all strip surrounding backticks from escaped identifiers
  [literals.py:variable_name]
- `unsigned_number` checks for `0x`/`0o` hex/octal prefixes before applying
  float-detection heuristics, since hex digits overlap with float suffix
  characters (`f`/`d`/`e`) [literals.py:unsigned_number]

## Side Effects
- None detected in these modules (no file, network, subprocess, or env-var
  access).

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
