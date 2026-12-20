Releases
========

**This project is source-install-only. There is no published release, and no
release process.** This page says what that means, how to identify a build of
it, and what would have to be built to change the situation.

.. contents:: In this guide
   :local:
   :depth: 2

There Is No Release
-------------------

As of 2026-12-19:

- ``git tag`` is empty. No release has ever been cut.
- Nothing is published to PyPI. ``pip install nmetl`` is a 404 — the name is
  unclaimed.
- Two of the three distribution names are owned by unrelated projects:
  ``pycypher`` is `Chris Leishman's Python bindings for libcypher-parser
  <https://github.com/cleishm/libcypher-parser/tree/master/pycypher>`_
  (v0.5.9), and ``shared`` is Pyrustic Architect (v0.0.32). ``pip install
  pycypher`` installs a stranger's library, which is worse than failing.
- There is no publish target in the ``Makefile`` — ``make build`` builds
  wheels and nothing uploads them — and ``.github/workflows/`` contains only
  ``ci.yml``.

The only supported install is from a clone, which is what both READMEs now
document:

.. code-block:: bash

   git clone https://github.com/zacernst/nmetl.git
   cd nmetl
   make setup
   make test-fast

This page used to describe a release process in detail: a ``make bump
BUMP=micro`` target that does not exist, ``uv publish`` against credentials
that were never configured, and "three ``pyproject.toml`` files" that must be
updated in sync when there are four. Someone following it would have failed at
the first command. Documenting a process that does not exist is worse than
documenting none, because it is read as a statement that releasing is
supported.

What "Production" Means Here
----------------------------

Only the documentation site. A change to ``docs/`` reaches users when CI
deploys to GitHub Pages from ``main``; a change to ``packages/`` reaches
nobody outside this repository, because nothing installs this code from
anywhere but a clone.

This matters for the board-loop contract's "the change is running in
production" check: for a code task in this repository, that condition is
**not satisfiable and should not be claimed**. The honest completion evidence
for a code change here is a green CI run on ``main`` plus the merge commit —
see §3 of ``docs/board_loop_contract.md`` in the FastOpenData repository,
which covers this repository as a work surface.

Versions
--------

Each package carries its own version in its own manifest:

- ``packages/pycypher/pyproject.toml``
- ``packages/nmetl/pyproject.toml``
- ``packages/shared/pyproject.toml``

and the workspace root, ``pyproject.toml``, carries one too. The root is an
aggregator that depends on the three members and is not independently
distributable, so its version is a formality.

**The member versions are deliberately not kept in sync.** This page
previously said they "must be updated in sync for a release", which is both
untrue of a uv workspace — members version independently, that being much of
the point — and moot while there is no release. They currently differ
(``pycypher`` has been iterated on more than the others) and that is fine.

What is *not* fine is the same version written twice. ``__version__`` in
``pycypher/__init__.py`` and ``nmetl/__init__.py`` used to be literals
duplicating the manifest; they are now read from the installed distribution
metadata, so each package has exactly one place its version is declared.
``tests/test_release_story.py`` holds that property.

Identifying a build
~~~~~~~~~~~~~~~~~~~

For a source install, the version string is not the identifier that matters —
four of the five possible values are ``0.0.1``. **The git commit is the
version.** When reporting a problem or recording what was deployed, quote
``git rev-parse --short HEAD``, not ``nmetl --version``.

If This Changes
---------------

Publishing would need, at minimum:

1. **A decision about names.** ``pycypher`` and ``shared`` are taken. Either
   publish under different distribution names — note that a distribution name
   is independent of the import name, so ``nmetl-pycypher`` on PyPI could
   still provide ``import pycypher`` — or publish only ``nmetl`` and vendor
   the rest, or pursue the ``pycypher`` name through PyPI's abandoned-project
   process, which is slow and uncertain against a maintained incumbent.
2. **A publish workflow and credentials.** Neither exists.
3. **Reconciled versions**, if and only if a release is to be cut from more
   than one member at a time.

Until one of those is chosen and built, this page should keep saying there is
no release. Tracked as ``1k5hqkfghce`` on the FastOpenData board, where
option 3 — source-install-only for now — is the recorded decision.

Pre-Merge Checks
----------------

What does exist, and is enforced on every pull request by
``.github/workflows/ci.yml``:

.. code-block:: bash

   make test-fast    # the suite, in parallel
   make lint         # ruff, ratcheted against scripts/ruff_baseline.txt
   make typecheck    # ty, ratcheted against scripts/ty_baseline.txt
   make docs         # the Sphinx build the Pages deploy uses
   make security     # pip-audit, and bandit at high (blocking) and medium

``main`` is protected: nine required status checks, linear history, no force
pushes. A change reaches the docs site only by passing them.
