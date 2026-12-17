# exceptions

## Overview
Defines `pycypher`'s custom exception hierarchy: shared infrastructure for
rich, docs-linked error messages (`base.py`), parse-time errors raised while
converting the grammar parse tree into an AST (`parse.py`), and runtime
errors raised during query execution (`runtime.py`). Most exceptions
deliberately subclass a matching stdlib exception type (`ValueError`,
`TypeError`, `TimeoutError`, `MemoryError`, `RuntimeError`) so existing
`except ValueError`-style call sites keep working.

## Interface
- `DocsLink`: frozen dataclass with `as_terminal`/`as_plain`/`as_html`
  formatters for documentation links [base.py:DocsLink]
- `sanitize_error_message`: returns a user-safe sanitized string for an
  exception [base.py:sanitize_error_message]
- `_docs_hint`, `_DOCS_BASE_URL`, `_DOCS_ANCHORS` [base.py]
- `ASTConversionError` (`ValueError`), `GrammarTransformerSyncError`
  (`ASTConversionError`), `CypherSyntaxError` (`SyntaxError`) [parse.py]
- `GraphTypeNotFoundError`, `WrongCypherTypeError`, `InvalidCastError`,
  `VariableNotFoundError`, `VariableTypeMismatchError`,
  `IncompatibleOperatorError`, `TemporalArithmeticError`,
  `UnsupportedFunctionError`, `FunctionArgumentError`, `QueryTimeoutError`,
  `QueryMemoryBudgetError`, `MissingParameterError`,
  `UnsupportedOperatorError`, `PatternComprehensionError`,
  `QueryComplexityError`, `CyclicDependencyError`, `WorkerExecutionError`,
  `SecurityError`, `RateLimitError`, `CacheLockTimeoutError` [runtime.py]
- `__all__` in `__init__.py` re-exports every exception above plus
  `DocsLink` and `sanitize_error_message` as the package's public surface
  [__init__.py]

## Invariants
- `_detect_environment` caches its result in the module global
  `_CACHED_ENVIRONMENT` so IPython detection only runs once per process
  [base.py:_detect_environment]
- `_detect_environment` only imports `IPython` if it is already present in
  `sys.modules`, otherwise it defaults away from Jupyter
  [base.py:_detect_environment]
- `sanitize_error_message` always prefixes output with
  `type(exc).__name__`, preserving the exception category even after
  stripping message content [base.py:sanitize_error_message]
- `CypherSyntaxError.__init__` normalizes Lark's `-1` sentinel for
  unknown line/column to `None` (only values `> 0` are kept)
  [parse.py:CypherSyntaxError]
- `CypherSyntaxError._detect_keyword_typo` does not suggest a keyword fix if
  the token already matches a known Cypher keyword
  [parse.py:CypherSyntaxError._detect_keyword_typo]
- `ASTConversionError.__init__` truncates `query_fragment` to 50 characters
  (plus ellipsis) when embedding it in the message
  [parse.py:ASTConversionError]
- `QueryTimeoutError.__init__` truncates `query_fragment` to 80 characters
  (plus ellipsis) when embedding it in the message [runtime.py:QueryTimeoutError]
- `UnsupportedFunctionError.__init__` inlines the full supported-function
  list only when it has 20 or fewer entries, otherwise shows a truncated
  preview [runtime.py:UnsupportedFunctionError]
- `WrongCypherTypeError.__str__`/`InvalidCastError.__str__` deliberately
  return only the original message (without the docs-hint suffix), for
  backward compatibility with code/tests comparing `str(exc)`
  [runtime.py:WrongCypherTypeError]
- `GraphTypeNotFoundError`/`UnsupportedOperatorError`/
  `PatternComprehensionError`/`CyclicDependencyError` deliberately subclass
  `ValueError` so existing `except ValueError` call sites keep working
  [runtime.py]
- `QueryTimeoutError`/`QueryMemoryBudgetError`/`CacheLockTimeoutError`/
  `WorkerExecutionError` subclass stdlib `TimeoutError`/`MemoryError`/
  `RuntimeError` respectively to align with built-in exception semantics
  [runtime.py]

## Side Effects
- `_detect_environment` reads environment variables `TERM_PROGRAM`,
  `WT_SESSION`, `COLORTERM` via `os.environ.get` [base.py:_detect_environment]
- `_detect_environment` mutates module-level global state
  (`_CACHED_ENVIRONMENT`) [base.py:_detect_environment]
- `_detect_environment` conditionally imports the `IPython` module and calls
  `get_ipython()` [base.py:_detect_environment]
- `DocsLink.as_terminal` embeds OSC 8 terminal escape sequences in returned
  strings (not I/O itself, but produces raw escape codes intended for a
  terminal) [base.py:DocsLink.as_terminal]
- No network calls, disk/file I/O, subprocess calls, or logging were found
  anywhere else in this subpackage.

## Verification
- There is no dedicated test directory for this subpackage; it is exercised
  by the shared `pycypher` test suite at the repository root. Run:
  `uv run pytest tests`
