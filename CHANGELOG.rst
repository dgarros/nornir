Changelog
==========

Unreleased
----------

Async support in the core. The whole of it is **additive and MINOR-eligible**: no existing signature
changes, no existing behaviour changes, and every current task, processor, inventory plugin and
connection plugin keeps working untouched — with the single exception noted below. Async is built on
the standard library, so nornir still has exactly one runtime dependency. The design of record,
including the rejected alternatives, is ``docs/adr/0001-async-support.md``; the user-facing guide is
``docs/howto/async.ipynb``.

**Async runner and coroutine-aware tasks**

- Added ``AsyncRunner``, registered in the existing runner entry-point group as ``async``. It runs
  ``async def`` tasks over the hosts on an asyncio event loop, bounded by an ``asyncio.Semaphore``,
  and creates no OS thread per host. ``num_workers`` defaults to ``20``, matching ``ThreadedRunner``,
  so a ported configuration keeps its fan-out; higher concurrency is supported and has to be asked
  for explicitly. The effective worker count is logged at debug level.
- Added ``Task.astart`` and ``Task.arun``, the async counterparts of ``Task.start`` and ``Task.run``,
  sharing the sync path's failure, severity and processor-dispatch semantics rather than copying them.
- Added the ``NornirAsyncError`` exception family: ``RunnerInEventLoopError``,
  ``SyncTaskOnAsyncRunnerError``, ``AsyncTaskOnSyncRunnerError`` and ``RunnerNotAsyncError``. Calling
  the loop-owning ``nr.run()`` from inside a running event loop is refused with an error naming
  ``arun()`` — never nested, patched or run on a hidden thread.
- **Behaviour change on the synchronous path.** An ``async def`` task run by a synchronous runner now
  raises ``AsyncTaskOnSyncRunnerError``. Previously it produced ``Result(result=<coroutine object>)``
  — a run that reported success with a meaningless result — followed by a stray
  ``RuntimeWarning: coroutine ... was never awaited`` at some unrelated later point. The only input
  affected is one that was already broken, so nothing that previously worked changes.
- ``pytest-asyncio`` added as a development dependency (``asyncio_mode = "strict"``). No new runtime
  dependency.

**Awaiting a run from your own event loop**

- Added ``Nornir.arun``, the async counterpart of ``Nornir.run``. Same arguments, same
  ``AggregatedResult``; the difference is that the caller owns the loop, so nornir can be awaited
  from inside a FastAPI or aiohttp service, a bot, or an async test. A synchronous runner raises
  ``RunnerNotAsyncError`` rather than an ``AttributeError``.
- Added ``Nornir.aclose_connections``, the async counterpart of ``Nornir.close_connections``.
- ``Nornir.close_connections`` is now runner-aware and dispatches an ``async def`` inner task when
  the configured runner is async. Without this, ``with InitNornir(...) as nr:`` would have raised
  ``SyncTaskOnAsyncRunnerError`` on exit for every user of the async runner.
- Added ``AsyncRunnerPlugin``, the protocol an async runner satisfies — a structural superset of
  ``RunnerPlugin``, so nothing existing is affected.

**Async connections**

- Added the ``AsyncConnectionPlugin`` protocol, a **sibling** of ``ConnectionPlugin`` carrying
  ``aopen``/``aclose``/``connection``. ``ConnectionPlugin`` is unchanged: adding the async members to
  it would have made them required for structural conformance and broken every existing synchronous
  third-party plugin under mypy. A plugin may implement either protocol or both, and both register
  through the existing ``nornir.plugins.connections`` entry-point group.
- Added ``Host.aopen_connection``, ``Host.aget_connection``, ``Host.aclose_connection`` and
  ``Host.aclose_connections``, reusing the existing inventory-resolution code unchanged.
- Added ``AsyncEcho``, the reference async connection plugin, registered as ``async_echo``. It is a
  protocol reference built on ``asyncio.open_connection`` with no authentication and no encryption,
  and must not be used against real devices.
- Async connections opened under the loop-owning ``nr.run()`` are closed before that loop is torn
  down, so no cross-loop transport is left cached on the host. Reuse across calls is supported under
  ``await nr.arun(...)``, where the caller owns the loop. Reaching a cached async connection from a
  different loop raises ``ConnectionLoopMismatchError`` instead of hanging or failing opaquely.
  Synchronous connections are untouched and keep caching across runs exactly as before.
- Added ``ConnectionNotAsync``, raised when a connection is requested asynchronously but the
  registered plugin is synchronous only — on the open path and on a cache hit alike, so a
  connection opened earlier by ``get_connection`` is never handed to an async task.
- Added ``ConnectionNotSync``, its mirror image: ``open_connection`` and ``close_connection`` raise
  it for an async-only plugin instead of a bare ``AttributeError``.

The task library. Also **additive and MINOR-eligible**: no existing signature changes, no existing
behaviour changes, ``nr.run()`` is untouched, and core takes no new runtime dependency — the contract
asks of a model only what a standard-library ``@dataclass`` already provides, so a task author may use
Pydantic and core need not know. A named task contract is declared once, implementations register
themselves for one ``(platform, connection)`` pair each, and nornir dispatches per host — which is
what removes the ``if host.platform == ...`` ladder from a user's task. The user-facing guide is
``docs/howto/task-library.ipynb``; implementation authors want the "Task implementations" section of
``docs/plugins/index.rst``.

**Contracts and implementations**

- Added ``nornir.core.tasks``: ``TaskDefinition`` (a name, an ``input_model`` and an ``output_model``,
  generic on both — passing the definition rather than the task name is what makes mypy check the
  ``params`` argument at the call site, while the *output* side is a runtime guarantee: the payload is
  ``isinstance``-checked against ``output_model``, and ``Result.result`` remains ``Any`` to a type
  checker), the sibling protocols ``TaskImplementation``
  and ``AsyncTaskImplementation``, and the ``@implements(task, platform=..., connection=...)``
  decorator. Two protocols rather than one carrying both members, for the same reason
  ``ConnectionPlugin``/``AsyncConnectionPlugin`` are siblings: ``typing.Protocol`` has no optional
  member, and shipping a single colour is the common case during the migration to async.
- ``@implements`` takes **no colour argument**. Colour is derived from the callable at registration
  time, so a decorator typo cannot mis-file an implementation and a declaration cannot disagree with
  the function. The decorator returns the function unchanged, with three identifying attributes
  attached, so it stays directly callable and directly testable. Those attributes hold one value
  each, so **stacking** ``@implements`` on a single callable raises ``ValueError`` naming both
  colliding pairs instead of silently keeping only the outermost one: write one function per
  ``(platform, connection)`` pair, delegating to a shared helper if they share a body.
- Core requires exactly two capabilities of a model: constructing it rejects invalid data, and
  ``isinstance`` against it is meaningful. ``TypedDict`` satisfies neither and is unsupported.

**Registry**

- Added ``nornir.core.plugins.tasks`` with ``TaskRegister`` and the ``TaskPluginRegister`` singleton,
  and the new ``nornir.tasks`` entry-point group. An entry point's target may be one implementation or
  a list/tuple of them, so a package publishes its whole set through a single entry point.
  ``InitNornir`` calls ``auto_register()``, so installing an implementation package needs no
  calling-code change.
- ``TaskRegister`` owns its own storage rather than inheriting ``PluginRegister``'s, whose
  ``available`` is a *class* attribute shared by every register in the process. Task names therefore
  get their own namespace, and a task called ``threaded`` does not collide with the ``threaded``
  runner. Registration is setup-time; reads during a run are safe, mutating the registry mid-run is
  unsupported, exactly as for every existing register.

**Entry points**

- Added ``Nornir.run_task`` and ``Nornir.arun_task``, with identical signatures. Both take ``params``
  as a **single already-constructed model instance** rather than ``**kwargs``, because these methods
  have keyword parameters of their own and ``**kwargs`` would make an input field called ``name`` or
  ``connection`` permanently unreachable. Both return an ordinary ``AggregatedResult``, so ``failed``,
  ``failed_hosts`` and ``raise_on_error()`` behave as they always have, and each ``Result.result`` is
  an instance of the contract's ``output_model``.
- Colour is decided by the entry point and never sniffed: ``run_task`` resolves a synchronous
  implementation, ``arun_task`` an asynchronous one. Each rejects the runner it cannot use *before*
  anything is dispatched — ``arun_task`` with ``RunnerNotAsyncError`` on a runner that has no
  ``arun``, ``run_task`` with ``SyncTaskOnAsyncRunnerError`` on one that has, whose message names
  ``arun_task`` rather than nornir's private wrapper. Nothing runs, and no ``task_started`` hook
  fires without its ``task_completed``. ``nr.run()``'s own message and behaviour are unchanged.
- The INFO line that announces a run reports the *type* of the ``params`` model for these two entry
  points, never its repr: a task's input is exactly where a credential or a config payload lives.
  ``nr.run()`` still logs its kwargs as it always has.
- ``on_missing`` selects what an uncovered host does: ``"skip"`` (the default) lets it fail
  individually — the host is *not* omitted from the run — and ``"fail_run"`` aborts before any device
  is contacted. It is validated against those two values and raises ``ValueError`` on anything else
  rather than falling back to the permissive default.
- Added ``preferred_connection`` to ``Host``, ``Group`` and ``Defaults``, inherited through the same
  machinery as ``platform`` and ``hostname``. Connection precedence for a library task is: the
  run-level ``connection=`` argument, then the host's resolved ``preferred_connection``, then a
  graceful per-host failure.

**Exceptions**

- Added the ``TaskLibraryError`` family: ``NoImplementationRegistered``,
  ``ImplementationColourMismatch``, ``NoConnectionForHost``, ``TaskOutputValidationError`` and
  ``TaskCoverageError``, plus the ``CoverageGap`` dataclass. The first two are distinguishable **by
  class**, not by message text. ``NoImplementationRegistered`` lists the
  ``(platform, connection, colour)`` triples that *are* registered for the task name;
  ``ImplementationColourMismatch`` names the colour that is available and both corrective actions, and
  also inherits from ``NornirAsyncError`` so ``except NornirAsyncError`` catches every colour problem
  in one place. ``TaskOutputValidationError`` reports the received *type*, never the received value,
  which would put device configuration into a log.
- ``TaskCoverageError.uncovered`` is a ``{host: CoverageGap}`` map, with ``kind`` one of
  ``"not_registered"``, ``"wrong_colour"`` or ``"no_connection"``. The preflight walks the hosts
  through the same resolution helpers dispatch uses, so a coverage report cannot disagree with what the
  run would have done.

**Known ceiling.** Output-model construction and validation run on the caller's event-loop thread on
the async path, so an expensive deep model delays other coroutines while it is built. Keep output
models cheap, or keep large payloads as plain string fields.

3.5.0 - January 8 2025
----------------------

- Added Python 3.13 support and removed Python 3.8 support
- Enhanced type hints throughout the codebase
- Replaced pkg_resources with importlib.metadata
- Fixed license name reference to correct METADATA issue
- Moved to Ruff for code formatting (replacing Black & isort)
- Documentation updates:
- Upgraded various dependencies:

3.4.1 - September 22, 2023
--------------------------

- Fix missing typing_extensions and mypy_extensions dependencies (#867) @ktbyers and @nemith

3.4.0 - October 31 2023
-----------------------

- Added plugins architecture image to plugins docs (#802) @dmulyalin
- Bump mistune from 0.8.4 to 2.0.3 (#813) @dependabot
- Fix wrongly return True when a comparison returns NotImplemented (#814) @ubaumann
- Bump nbconvert from 5.5.0 to 6.3.0 (#815) @dependabot
- Bump nbconvert from 6.3.0 to 6.5.1 (#817) @dependabot
- DockerFile Poetry Install Update (#820) @h4ndzdatm0ld
- Fix broken "Configuration" link (#828) @dgjustice
- Bump certifi from 2021.10.8 to 2022.12.7 (#831) @dependabot
- Bump jupyter-core from 4.9.2 to 4.11.2 (#832) @dependabot
- log number of hosts to run on correctly (#823) @txSangyj
- Upgrade poetry and readthedocs to use dependency groups (#835) @ktbyers
- Fix pylama breakage (pep8 reference no longer works) (#836) @ktbyers
- Bump requests from 2.28.2 to 2.31.0 (#844) @dependabot
- Bump cryptography from 39.0.1 to 41.0.3 (#853) @dependabot
- Make filter objects F, NOT_F, AND and OR comparable (#854) @ubaumann
- Update dependencies (#855) @ubaumann
- Update tasks.ipynb (#856) @lucasmarcel
- Bump version to 3.4.0 (#858) @ogenstad

3.3.0 - April 9, 2022
----------------------

- Create codeql-analysis.yml (#742) @dbarrosop
- fixed a typo (#767) @giorgiga
- Removing jinja2 leftover from configuration (#768) @ubaumann
- Deprecate py3.6 (#780) @ubaumann
- Bump paramiko from 2.9.2 to 2.10.1 (#792) @dependabot
- Bump notebook from 6.4.8 to 6.4.10 (#794) @dependabot
- bump version to 3.3.0 (#796) @dbarrosop

3.2.0 - November 16 2021
------------------------

- update gha snok/install-poetry (#736) @dbarrosop
- Update pygments because of vulnerabilities (#732) @ubaumann
- Replace pkg_resources with importlib (#731) @ubaumann
- Fix GitHub actions MacOS arch failure (#729) @ktbyers
- Minor doc error on NORNIR_RUNNER_OPTIONS environment variable (#725) @ktbyers
- Correct configuration order preference error (#728) @ktbyers
- Update task_results.ipynb (#715) @MajesticFalcon
- fixing domain name typo (#704) @marco-minervino
- update ruamel dependency (#694) @itdependsnetworks
- fixed stubs for mypy 0.900 (#696) @dbarrosop

3.1.1 - April 26 2021
---------------------

- address UTF-8 error on windows (#654) @dbarrosop
- remove state property from Nornir class (#669) @brandomando
- Evaluate a host's group outside groups evaluation (#677) @bytinbit
- Nornir Filtering Deep Dive How To (#674) @writememe

3.1.0 - February 27 2021
------------------------

- F filter now supports `any` for non-list values #608 @dbarrosop
- Corrected spelling in processors.ipynb (#635) @jmcguir
- phase out discourse in favour of discussions (#622) @dbarrosop
- Create py.typed (#636) @Kircheneer
- improvements to data resolution (#623) @dbarrosop
- added method to ParentsGroup to add a group easily (#624) @kpeterson-sf
- For the Result object doc string there is a typo in the host description. (#618) @LongBeachHXC
- fixed window build hangs if using cached dependencies (#614) @dbarrosop
- Severity_level was override when task is flag as failed (#612) @FloLaco
- fix "GitHub Actions: Deprecating set-env and add-path commands" (#613) @dbarrosop
- Fix InitNornir example in docs/configuration/index.rst (#598) @ubaumann
- Docs logging fix and Pin Poetry (#600) @ktbyers
- Fix nornir_nos filter in inventory tutorial (#596) @ubaumann
- Fix linking problems in tutorial Inventory.ipynb (#589) @kimdoanh89
- added information about plugins to the README (#587) @dbarrosop

3.0.0 - September 4 2020
------------------------

First nornir 3 release, see `upgrading notes <https://nornir.readthedocs.io/en/3.0.0/upgrading/2_to_3.html>`_ for details
