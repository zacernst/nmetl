"""The release documentation must describe what exists.

``docs/developer_guide/release.rst`` used to document a release process in
detail: ``make bump BUMP=micro`` against a target that has never existed,
``uv publish`` against credentials that were never configured, and "three
``pyproject.toml`` files" to keep in sync when there are four. ``git tag`` is
empty and nothing is published, so a reader following it failed at the first
command.

The decision recorded on ``1k5hqkfghce`` is that the project is
source-install-only for now. These tests hold the two properties that keeps
true: the page does not instruct anyone to run something that is not there,
and a package's version is declared in exactly one place.
"""

from __future__ import annotations

import pathlib
import re
import tomllib
from importlib.metadata import version

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
RELEASE_DOC = REPO_ROOT / "docs" / "developer_guide" / "release.rst"
MAKEFILE = REPO_ROOT / "Makefile"

#: Distributions whose ``__version__`` should come from their metadata.
VERSIONED_PACKAGES = ["pycypher", "nmetl"]

#: Every manifest that declares a version.
MANIFESTS = [
    "pyproject.toml",
    "packages/pycypher/pyproject.toml",
    "packages/nmetl/pyproject.toml",
    "packages/shared/pyproject.toml",
]

#: ``make <target>`` as it appears in a reStructuredText code block.
_MAKE_INVOCATION = re.compile(r"^\s*make\s+([a-z][a-z0-9-]*)", re.MULTILINE)


def _code_block_lines(text: str) -> str:
    """Just the indented bodies of ``.. code-block::`` directives.

    Prose that *names* a command in order to say it does not exist is not an
    instruction, and this page deliberately contains such a paragraph.
    """
    out: list[str] = []
    in_block = False
    for line in text.splitlines():
        if line.strip().startswith(".. code-block::"):
            in_block = True
            continue
        if in_block:
            if line.strip() and not line.startswith((" ", "\t")):
                in_block = False
                continue
            out.append(line)
    return "\n".join(out)


@pytest.fixture(scope="module")
def release_doc() -> str:
    return RELEASE_DOC.read_text()


@pytest.fixture(scope="module")
def make_targets() -> set[str]:
    """Every target the Makefile defines."""
    return set(
        re.findall(r"^([a-z][a-z0-9-]*):", MAKEFILE.read_text(), re.MULTILINE)
    )


# ---------------------------------------------------------------------------
# The page describes what exists
# ---------------------------------------------------------------------------


def test_every_make_command_it_tells_you_to_run_exists(
    release_doc: str, make_targets: set[str]
) -> None:
    """The general form of the ``make bump`` defect.

    Checked over code blocks only. The page names ``make bump`` in prose, to
    say that it does not exist, which is the opposite of instructing someone
    to run it.
    """
    invoked = set(_MAKE_INVOCATION.findall(_code_block_lines(release_doc)))
    missing = sorted(invoked - make_targets)
    assert not missing, (
        f"release.rst tells a reader to run {missing}, which the Makefile "
        f"does not define. This is how `make bump BUMP=micro` survived in "
        f"the docs for as long as it did."
    )


def test_it_does_not_document_publishing(release_doc: str) -> None:
    """Nothing is published, so no code block may describe doing it."""
    blocks = _code_block_lines(release_doc)
    for command in ("uv publish", "twine upload", "pip install nmetl"):
        assert command not in blocks, (
            f"release.rst has {command!r} in a code block. Nothing is "
            f"published and no credentials are configured, so this would "
            f"fail for whoever ran it."
        )


def test_it_says_the_project_is_source_install_only(release_doc: str) -> None:
    """The recorded decision, stated where a reader will find it.

    Asserted near the top: a caveat below the fold is one a reader meets
    after following the instructions above it.
    """
    opening = release_doc[:1200].lower()
    assert "source-install-only" in opening
    assert "no published release" in opening


def test_it_is_honest_about_the_taken_names(release_doc: str) -> None:
    """A reader has to be told that ``pip install pycypher`` is a stranger's
    package, not merely that it is wrong."""
    assert "libcypher-parser" in release_doc
    assert "unclaimed" in release_doc


# ---------------------------------------------------------------------------
# One place per version
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("package", VERSIONED_PACKAGES)
def test_dunder_version_matches_the_distribution(package: str) -> None:
    """``__version__`` is read from metadata, not written beside it."""
    module = __import__(package)
    assert module.__version__ == version(package)


@pytest.mark.parametrize("package", VERSIONED_PACKAGES)
def test_no_hardcoded_version_literal_remains(package: str) -> None:
    """The duplication must not come back.

    A literal here is a second copy of the manifest's version, free to drift
    from it silently -- and with no release process to force the two to be
    updated together, nothing would catch it.
    """
    init = REPO_ROOT / "packages" / package / "src" / package / "__init__.py"
    source = init.read_text()
    literal = re.search(r"^__version__\s*=\s*[\"']", source, re.MULTILINE)
    assert literal is None, (
        f"{init.relative_to(REPO_ROOT)} assigns __version__ a literal. Read "
        f"it from importlib.metadata so packages/{package}/pyproject.toml "
        f"stays the only place the version is declared."
    )


def test_every_manifest_declares_a_version() -> None:
    """Including the workspace root, which is an aggregator but still has
    one."""
    for relative in MANIFESTS:
        manifest = tomllib.loads((REPO_ROOT / relative).read_text())
        assert manifest["project"]["version"], f"{relative} has no version"


def test_release_doc_lists_every_manifest(release_doc: str) -> None:
    """It claimed three when there are four.

    The page no longer asks for them to be kept in sync -- members of a uv
    workspace version independently -- but it does have to name them all, or
    the next person reconciling versions will miss one again.
    """
    for relative in MANIFESTS:
        assert relative in release_doc, (
            f"release.rst does not mention {relative}. It previously listed "
            f"three of the four manifests."
        )
