"""Common utilities and error handling for CLI commands."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

import click
import yaml
from lark.exceptions import LarkError, ParseError, UnexpectedInput
from pydantic import ValidationError

from pycypher.exceptions import (
    CypherSyntaxError,
    FunctionArgumentError,
    GraphTypeNotFoundError,
    IncompatibleOperatorError,
    InvalidCastError,
    MissingParameterError,
    QueryMemoryBudgetError,
    QueryTimeoutError,
    UnsupportedFunctionError,
    VariableNotFoundError,
    VariableTypeMismatchError,
    WrongCypherTypeError,
)

# Import DuckDB exceptions for proper error handling
try:
    import duckdb  # noqa: F401  # required for _duckdb internal module
    from _duckdb import IOException as DuckDBIOException
except ImportError:
    # Handle case where DuckDB is not available
    DuckDBIOException = None  # ty: ignore[invalid-assignment]  # fallback when duckdb unavailable

if TYPE_CHECKING:
    pass


def cli_error(message: str, *, exit_code: int = 1) -> NoReturn:
    """Print an error message to stderr and exit."""
    click.echo(f"Error: {message}", err=True)
    sys.exit(exit_code)


def format_validation_errors(
    exc: ValidationError, *, verbose: bool = False
) -> str:
    """Format a Pydantic ValidationError into concise, actionable lines.

    Instead of dumping the full Pydantic error repr (often 50+ lines),
    extracts field-level errors and formats each as a one-liner with
    the field path and a human-readable message.

    Args:
        exc: The Pydantic validation error.
        verbose: If True, show all errors instead of truncating to 5.

    Returns:
        A compact multi-line error summary suitable for CLI output.

    """
    errors = exc.errors()
    max_shown = len(errors) if verbose else 5
    lines: list[str] = ["invalid config structure:"]
    for err in errors[:max_shown]:
        # Build dotted field path from Pydantic's loc tuple
        loc_parts = [str(p) for p in err.get("loc", ())]
        field = ".".join(loc_parts) if loc_parts else "(root)"
        msg = err.get("msg", "validation error")
        lines.append(f"  - {field}: {msg}")
    remaining = len(errors) - max_shown
    if remaining > 0:
        lines.append(f"  ... and {remaining} more error(s)")
        lines.append(
            "  Run 'nmetl validate <config> --verbose' for full details."
        )
    return "\n".join(lines)


def translate_duckdb_error(exc: BaseException, kind: str, path: str) -> str:
    """Translate a DuckDB or generic data-loading exception into a user message.

    Args:
        exc: The caught exception.
        kind: Source kind (e.g. ``"entity source"``).
        path: File path string (credentials are masked before display).

    Returns:
        A user-friendly error message string with credentials masked.

    """
    from pycypher.ingestion.security import mask_uri_credentials

    safe_path = mask_uri_credentials(path)
    exc_str = str(exc)
    lower = exc_str.lower()
    if "No files found that match the pattern" in exc_str:
        return f"{kind} file not found: {safe_path!r}"
    if "permission" in lower or "denied" in lower:
        return f"permission denied accessing {kind}: {safe_path!r}"
    if "encoding" in lower or "codec" in lower or "decode" in lower:
        return (
            f"encoding error reading {kind} {safe_path!r}: {exc_str}\n"
            "  Try saving the file as UTF-8."
        )
    if "out of memory" in lower or "memory" in lower:
        return (
            f"insufficient memory loading {kind} {safe_path!r}\n"
            "  Try reducing file size or increasing available memory."
        )
    if "empty" in lower and "file" in lower:
        return f"{kind} file is empty: {safe_path!r}"
    from pycypher.exceptions import sanitize_error_message

    safe_msg = sanitize_error_message(exc)
    return (
        f"could not load {kind} {safe_path!r}: {safe_msg}\n"
        "  Check that the file exists, is readable, and is valid CSV or Parquet."
    )


# The implementation below came from ``nmetl_cli._load_data_source``, which is
# the one every command actually called. The version that used to sit here was
# never imported, and had drifted: it collapsed everything except
# ValidationError and DuckDBIOException into "unexpected <ExcName> loading
# ...", losing the per-error guidance (which columns an entity or relationship
# source needs, what to check in a malformed CSV) and swallowing exceptions
# this one deliberately re-raises.

ADHOC_QUERY_ERRORS: tuple[type[BaseException], ...] = (
    CypherSyntaxError,
    SyntaxError,
    ValueError,
    TypeError,
    KeyError,
    RuntimeError,
    LarkError,
    UnexpectedInput,
    ParseError,
    AttributeError,
    ImportError,
    MemoryError,
)


def load_data_source(
    action: Any,
    kind: str,
    path: str,
) -> None:
    """Call *action* and translate any data-loading exception into a CLI error.

    This centralises the exception handling for ``builder.add_entity`` /
    ``builder.add_relationship`` in the ``query`` sub-command.

    Args:
        action: A zero-argument callable that performs the data load.
        kind: Source kind for error messages (``"entity source"`` or
            ``"relationship source"``).
        path: File path string shown in error messages.

    """
    from pycypher.ingestion.security import mask_uri_credentials

    safe_path = mask_uri_credentials(path)
    desc = f"{kind} {safe_path!r}"
    try:
        action()
    except FileNotFoundError:
        cli_error(f"{kind} file not found: {safe_path!r}")
    except PermissionError:
        cli_error(f"permission denied accessing {kind}: {safe_path!r}")
    except KeyError as exc:
        hint = (
            "  Entity sources require an '__ID__' column.\n"
            "  Relationship sources require '__ID__', '__SOURCE__', "
            "and '__TARGET__' columns.\n"
            "  Specify the ID column with: Label=file.csv:my_id_col"
            if "relationship" not in kind
            else "  Relationship format: REL=file.csv:source_col:target_col"
        )
        cli_error(
            f"missing required column in {desc}: {exc}\n{hint}",
        )
    except ValueError as exc:
        cli_error(
            f"invalid data format in {desc}: {exc}\n"
            "  Check that the file is valid CSV/Parquet and column "
            "types match expected values.",
        )
    except OSError as exc:
        cli_error(f"could not read {desc}: {exc}")
    except (RuntimeError, ImportError, TypeError, MemoryError) as exc:
        cli_error(translate_duckdb_error(exc, kind, safe_path))
    except Exception as exc:  # noqa: BLE001 — DuckDB type-dispatch; unknown exceptions re-raised
        if DuckDBIOException and isinstance(exc, DuckDBIOException):
            cli_error(translate_duckdb_error(exc, kind, safe_path))
        if "No files found that match the pattern" in str(exc):
            cli_error(f"{kind} file not found: {safe_path!r}")
        # Re-raise unexpected exceptions for debugging
        raise


def eager_validate_uri(path: str) -> None:
    """Validate a CLI-supplied URI at parse time to block SSRF early.

    Bare filesystem paths (no scheme, or a single-letter scheme like ``C:``
    on Windows) are allowed through without scheme validation since they
    cannot trigger network requests.

    Args:
        path: The path or URI string extracted from a CLI argument.

    Raises:
        SecurityError: If the URI has a dangerous scheme or targets a
            private/internal network.

    """
    from urllib.parse import urlparse

    from pycypher.ingestion.security import validate_uri_scheme

    parsed = urlparse(path)
    # Skip scheme validation for bare filesystem paths:
    # - Empty scheme (relative or absolute POSIX paths)
    # - Single-letter scheme (Windows drive letters like C:/)
    if parsed.scheme and len(parsed.scheme) > 1:
        validate_uri_scheme(path)


def parse_entity_arg(spec: str) -> tuple[str, str, str | None]:
    """Parse an ``--entity`` spec of the form ``Label=path[[:id_col]]``.

    Returns:
        (label, path, id_col) where *id_col* is ``None`` when not specified.

    Raises:
        ValueError: If the spec is malformed.

    """
    if "=" not in spec:
        msg = (
            f"Expected 'Label=path[:id_col]', got {spec!r}.  "
            "Separate the entity label from the file path with '='."
        )
        raise ValueError(
            msg,
        )
    label_raw, rest = spec.split("=", 1)
    label = label_raw.strip()
    if not label:
        msg = (
            f"label must not be empty in spec {spec!r}.  "
            "Use 'Label=path/to/file.csv'."
        )
        raise ValueError(
            msg,
        )

    # The rest may be  "path/to/file.csv"  or  "path/to/file.csv:id_col".
    # URIs with schemes (http://, s3://) are treated as whole paths —
    # the "://" disambiguates them from "path:id_col" syntax.
    rest = rest.strip()

    # Detect URI schemes: if rest matches "scheme://..." with a multi-char
    # scheme, treat the entire rest as a path (no id_col extraction).
    _has_uri_scheme = "://" in rest and rest.index("://") > 1

    if _has_uri_scheme:
        # URI — do not split on colons; the entire string is the path.
        path = rest
        id_col: str | None = None
    elif (last_colon := rest.rfind(":")) == -1:
        path = rest
        id_col = None
    else:
        candidate_path = rest[:last_colon].strip()
        candidate_id = rest[last_colon + 1 :].strip()
        # Heuristic: if the candidate_path is empty, treat the whole thing as path
        if not candidate_path:
            path = rest
            id_col = None
        else:
            path = candidate_path
            id_col = candidate_id or None

    path = path.strip()
    if not path:
        msg = (
            f"path must not be empty in spec {spec!r}.  "
            "Use 'Label=path/to/file.csv'."
        )
        raise ValueError(
            msg,
        )

    # Eagerly validate the URI scheme to block SSRF attempts (e.g.
    # http://169.254.169.254/) *before* any network request is made.
    # Skip validation for bare filesystem paths (no scheme, or
    # single-letter scheme which is a Windows drive letter like C:/).
    eager_validate_uri(path)

    return label, path, id_col


def parse_rel_arg(spec: str) -> tuple[str, str, str, str]:
    """Parse a ``--rel`` spec of the form ``REL=path:source_col:target_col``.

    Returns:
        (rel_type, path, source_col, target_col)

    Raises:
        ValueError: If the spec is malformed.

    """
    if "=" not in spec:
        msg = (
            f"Expected 'REL=path:source_col:target_col', got {spec!r}.  "
            "Separate the relationship type from the file path with '='."
        )
        raise ValueError(
            msg,
        )
    rel_raw, rest = spec.split("=", 1)
    rel_type = rel_raw.strip()
    if not rel_type:
        msg = (
            f"rel_type must not be empty in spec {spec!r}.  "
            "Use 'REL=path/to/file.csv:src_col:tgt_col'."
        )
        raise ValueError(
            msg,
        )

    # Split on the last two colons to get path, source_col, target_col.
    # We need exactly 2 colons after the path portion.
    rest = rest.strip()
    parts = rest.rsplit(":", 2)
    if len(parts) < 3:
        msg = (
            f"source_col and target_col are required in spec {spec!r}.  "
            "Use 'REL=path/to/file.csv:source_col:target_col'."
        )
        raise ValueError(
            msg,
        )
    path, src_col, tgt_col = (
        parts[0].strip(),
        parts[1].strip(),
        parts[2].strip(),
    )
    if not src_col or not tgt_col:
        msg = f"source_col and target_col must not be empty in spec {spec!r}."
        raise ValueError(
            msg,
        )

    # Eagerly validate the URI scheme to block SSRF attempts *before*
    # any network request is made.
    eager_validate_uri(path)

    return rel_type, path, src_col, tgt_col


def load_config(config: Path, *, verbose: bool = False) -> Any:
    """Load and validate a pipeline configuration file.

    Args:
        config: Path to the YAML config file.
        verbose: If True, show all validation errors instead of truncating.

    Returns:
        The parsed ``PipelineConfig`` object.

    """
    from nmetl.config import load_pipeline_config

    try:
        return load_pipeline_config(config)
    except FileNotFoundError:
        cli_error(f"config file not found: {config}", exit_code=1)
    except yaml.YAMLError as exc:
        cli_error(f"invalid YAML syntax in config: {exc}", exit_code=2)
    except ValidationError as exc:
        cli_error(format_validation_errors(exc, verbose=verbose), exit_code=2)
    except (PermissionError, OSError) as exc:
        cli_error(f"could not read config file: {exc}", exit_code=1)


class ErrorPolicyTracker:
    """Tracks whether any query has failed under warn/skip policy.

    Used by the ``run`` command to apply the ``--on-error`` policy
    consistently across query loading, execution, and output phases.

    Args:
        policy: One of ``"fail"``, ``"warn"``, or ``"skip"``.

    """

    def __init__(self, policy: str) -> None:
        self.policy = policy
        self.failed = False

    def handle(self, message: str) -> bool:
        """Apply the error policy and return True if the caller should skip.

        Under ``fail`` policy this calls :func:`sys.exit`.  Under ``warn``
        it prints a warning and sets ``self.failed``.  Under ``skip`` it
        silently sets ``self.failed``.

        Args:
            message: The error message to display.

        Returns:
            ``True`` if the caller should ``continue`` to the next item.

        """
        if self.policy == "fail":
            click.echo(f"Error: {message}", err=True)
            sys.exit(1)
        if self.policy == "warn":
            click.echo(f"Warning: {message}", err=True)
        self.failed = True
        return True


# Exception types caught during query execution
QUERY_EXEC_ERRORS: tuple[type[BaseException], ...] = (
    ValueError,
    KeyError,
    RuntimeError,
    TypeError,
    AttributeError,
    ImportError,
    MemoryError,
    RecursionError,
    OSError,
)

# Shared PyCypher-specific exception labels.
# Order matters: more specific (subclass) entries must come before their
# base classes so that _match_error_label() finds the best match first.
PYCYPHER_ERROR_LABELS: list[tuple[type[BaseException], str]] = [
    (VariableNotFoundError, "variable error"),
    (VariableTypeMismatchError, "type mismatch"),
    (UnsupportedFunctionError, "unknown function"),
    (FunctionArgumentError, "argument error"),
    (GraphTypeNotFoundError, "unknown graph type"),
    (MissingParameterError, "missing parameter"),
    (InvalidCastError, "cast error"),
    (IncompatibleOperatorError, "operator error"),
    (WrongCypherTypeError, "type error"),
    (QueryTimeoutError, "timeout"),
    (QueryMemoryBudgetError, "memory budget exceeded"),
    # Parse/syntax exceptions (Lark + PyCypher wrapper)
    (CypherSyntaxError, "Cypher syntax error"),
    (UnexpectedInput, "Cypher syntax error"),
    (ParseError, "Cypher syntax error"),
    (LarkError, "Cypher syntax error"),
]

# Built-in exception fallback labels for pipeline query execution.
#: Order is load-bearing: ``match_error_label`` returns the first entry whose
#: type matches, and ``RecursionError`` subclasses ``RuntimeError``. It used to
#: sit five entries below ``RuntimeError`` here, where it could never match and
#: a recursion failure was labelled "execution error" instead.
PIPELINE_BUILTIN_LABELS: list[tuple[type[BaseException], str]] = [
    (SyntaxError, "invalid Cypher syntax"),
    (ValueError, "validation error"),
    (KeyError, "reference error"),
    (RecursionError, "system error"),
    (RuntimeError, "execution error"),
    (TypeError, "type error"),
    (AttributeError, "system error"),
    (ImportError, "system error"),
    (MemoryError, "system error"),
    (OSError, "file system error"),
]

# Built-in exception fallback labels for ad-hoc query execution.
#
# These are the labels ``nmetl query`` actually prints. Until this module
# became their single home there were two tables, and nine of the ten entries
# disagreed -- the copy here was the one nothing imported, so none of its
# wording had ever reached a user. The shipped wording is therefore what
# survives; the two entries only the unused copy had (OSError, RecursionError)
# are kept, because without them those exceptions fall through to the
# "query execution failed" default.
#
# Order is load-bearing, as for PIPELINE_BUILTIN_LABELS above.
ADHOC_BUILTIN_LABELS: list[tuple[type[BaseException], str]] = [
    (SyntaxError, "invalid Cypher syntax"),
    (ValueError, "semantic error in query"),
    (TypeError, "type error in query execution"),
    (KeyError, "undefined variable or property"),
    (RecursionError, "query too complex"),
    (RuntimeError, "query execution failed"),
    (AttributeError, "query execution failed"),
    (ImportError, "query execution failed"),
    (MemoryError, "query execution failed"),
    (OSError, "data source error"),
]


def match_error_label(
    exc: BaseException,
    builtin_labels: list[tuple[type[BaseException], str]],
    *,
    default: str = "system error",
) -> str:
    """Find a user-friendly error label for an exception.

    PyCypher's own exceptions are matched first because they subclass
    ``ValueError``/``TypeError``, so a built-in entry would otherwise shadow
    their specific label.

    Args:
        exc: The exception to classify.
        builtin_labels: Fallback labels for built-in exception types.
        default: Label to return when nothing matches. Callers need
            different ones -- the pipeline commands want "system error",
            ad-hoc queries want "query execution failed" -- and hard-coding
            one was the only difference between this and the copy of it that
            used to live in ``nmetl_cli``.

    Returns:
        A short error category string.

    """
    for exc_type, label in (*PYCYPHER_ERROR_LABELS, *builtin_labels):
        if isinstance(exc, exc_type):
            return label
    return default


def get_pipeline_error_label(exc: BaseException) -> str:
    """Get error label for pipeline query execution."""
    return match_error_label(exc, PIPELINE_BUILTIN_LABELS)


def get_adhoc_error_label(exc: BaseException) -> str:
    """Get error label for ad-hoc query execution."""
    return match_error_label(
        exc, ADHOC_BUILTIN_LABELS, default="query execution failed"
    )
