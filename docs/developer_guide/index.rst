Developer Guide
===============

Information for developers contributing to PyCypher.

.. toctree::
   :maxdepth: 2
   :caption: Developer Topics:

   architecture
   relation_plan
   contributing
   testing
   release
   security
   threat_model

New Contributors
-----------------

Start with the `CONTRIBUTING.md <https://github.com/zacernst/nmetl/blob/main/CONTRIBUTING.md>`_
file at the repository root — it covers quick start setup, what to work on,
debugging tips, and the submission process.  The pages below go deeper into
each topic.

Overview
--------

This guide is for developers who want to contribute to PyCypher:

Architecture decisions are recorded in :doc:`../adr/index`.

* :doc:`architecture` — Monorepo layout, package dependencies, the
  Lark-to-Pydantic parsing pipeline, and the BindingFrame execution model.
* :doc:`contributing` — Development environment setup (``uv``, Python 3.14t),
  code style (ruff, ty, Google docstrings), branch naming, and PR process.
* :doc:`testing` — Running tests with pytest, writing new tests, parallel
  execution, and coverage reporting.
* :doc:`release` — Why there is no published release, what "production" means
  for this repository, how to identify a source build, and what publishing
  would require.
* :doc:`security` — Threat model, input validation, resource limits,
  audit logging, and deployment checklist.
