Architecture Decision Records
=============================

An Architecture Decision Record (ADR) captures one significant design decision: the context it was
taken in, what was decided, what that costs, and — most importantly — which alternatives were
considered and why they were rejected. They are written once and then left alone. A decision that
is later reversed gets a *new* ADR that supersedes the old one, rather than an edit, so the history
of the design stays readable.

ADRs live as Markdown files in ``docs/adr/`` and are the design of record for the decisions they
describe. They are deliberately not rendered into this HTML documentation: Sphinx here is configured
for reStructuredText only, and adding a Markdown parser would mean a new documentation dependency
for a set of documents whose audience is contributors reading the repository. Follow the links below
to read them.

.. list-table::
   :widths: 10 55 15 20
   :header-rows: 1

   * - ADR
     - Title
     - Status
     - Date
   * - `0001 <https://github.com/nornir-automation/nornir/blob/develop/docs/adr/0001-async-support.md>`_
     - Async support in the Nornir core
     - Accepted
     - 2026-07-26

**0001 — Async support in the Nornir core.** Why async arrived as an additive runner plugin
(``AsyncRunner``) plus ``Nornir.arun``, ``Task.astart``/``Task.arun`` and a sibling
``AsyncConnectionPlugin`` protocol, rather than as a parallel ``AsyncNornir`` class, an async-first
facade with a synchronous wrapper, or ``unasync``-style code generation. Also records why async
processor hooks are deferred. See :doc:`../howto/async` for the user-facing guide.
