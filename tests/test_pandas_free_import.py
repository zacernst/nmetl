"""Importing ``pycypher`` must not import pandas.

A consumer that only needs ``ContextBuilder``/``Context`` to build a query
context should not pay for pandas transitively. Python runs a package's
``__init__.py`` before any of its submodules, so a single module-scope
``import pandas`` anywhere on that path re-breaks the property for every
caller — which is why each submodule a pandas-free consumer touches is
asserted separately below, not just the package root.

Every assertion runs in a **subprocess**. The pytest session itself imports
pandas long before these tests execute (conftest, fixtures, and most of the
rest of the suite), so an in-process ``"pandas" in sys.modules`` check is
vacuously true and would pass no matter what the source did.
"""

from __future__ import annotations

import subprocess
import sys

import pytest

#: Submodules a pandas-free caller reaches. Importing any of them also runs
#: ``pycypher/__init__.py``, so each is an independent regression surface.
PANDAS_FREE_MODULES = [
    "pycypher",
    "pycypher.constants",
    "pycypher.execution_scope",
    "pycypher.ingestion",
    "pycypher.ingestion.context_builder",
    "pycypher.ingestion.data_sources",
]

#: Names ``pycypher.__getattr__`` defers, paired with the module the lazy
#: table routes each one to.
LAZY_ATTRS = [
    ("Pipeline", "pycypher.pipeline"),
    ("PipelineContext", "pycypher.pipeline"),
    ("PipelineResult", "pycypher.pipeline"),
    ("Stage", "pycypher.pipeline"),
    ("SemanticValidator", "pycypher.semantic_validator"),
    ("validate_query", "pycypher.semantic_validator"),
    ("ResultCache", "pycypher.star"),
    ("Star", "pycypher.star"),
    ("get_cache_stats", "pycypher.star"),
]


def run_python(code: str) -> str:
    """Run *code* in a clean interpreter and return its stdout."""
    # S603: the only input is this module's own literals, and the executable is
    # sys.executable; there is no untrusted input to sanitise.
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, (
        f"subprocess failed (rc={result.returncode})\n"
        f"--- stdout ---\n{result.stdout}\n--- stderr ---\n{result.stderr}"
    )
    return result.stdout.strip()


@pytest.mark.parametrize("module", PANDAS_FREE_MODULES)
def test_importing_module_does_not_import_pandas(module: str) -> None:
    """Each pandas-free module imports without dragging pandas in."""
    out = run_python(
        f"import sys; import {module}; print('pandas' in sys.modules)"
    )
    assert out == "False", (
        f"importing {module} pulled pandas into sys.modules. A module-scope "
        f"`import pandas` was most likely added on that import path; move it "
        f"under `if TYPE_CHECKING:` or into the function that needs it."
    )


def test_numpy_is_still_imported_eagerly() -> None:
    """Guards the test above against passing for the wrong reason.

    ``constants.py`` imports numpy at module scope and is expected to keep
    doing so. If this ever reports False, ``pycypher`` is failing to import
    its own dependencies rather than successfully avoiding pandas, and the
    pandas assertions above would pass vacuously.
    """
    out = run_python(
        "import sys; import pycypher; print('numpy' in sys.modules)"
    )
    assert out == "True"


@pytest.mark.parametrize(("name", "module"), LAZY_ATTRS)
def test_lazy_attribute_is_the_object_its_module_exposes(
    name: str, module: str
) -> None:
    """Deferring a name must not change which object the name resolves to.

    Identity against the mapped module, not ``__module__``: several of these
    are re-exports (``ResultCache`` is defined in ``pycypher.result_cache``
    and re-exported from ``pycypher.star``), so comparing ``__module__``
    against the table would assert where a class happens to be written rather
    than that the lazy lookup returns the right object.
    """
    out = run_python(
        "import importlib, pycypher;"
        f" mod = importlib.import_module({module!r});"
        f" print(getattr(pycypher, {name!r}) is getattr(mod, {name!r}))"
    )
    assert out == "True"


def test_touching_star_does_pull_pandas_in() -> None:
    """The laziness is real, not an accidental deletion of the attribute.

    If ``Star`` were simply gone, every assertion above would still pass. This
    pins the other direction: reaching for it imports the pandas-bound subtree
    on purpose.
    """
    out = run_python(
        "import sys, pycypher;"
        " before = 'pandas' in sys.modules;"
        " pycypher.Star;"
        " print(before, 'pandas' in sys.modules)"
    )
    assert out == "False True"


def test_unknown_attribute_still_raises_with_a_suggestion() -> None:
    """The new early return for lazy names must not shadow the typo path."""
    out = run_python(
        "import pycypher\n"
        "try:\n"
        "    pycypher.ContextBuildr\n"
        "except AttributeError as exc:\n"
        "    print('AttributeError', 'ContextBuilder' in str(exc))\n"
        "else:\n"
        "    print('no error')\n"
    )
    assert out == "AttributeError True"
