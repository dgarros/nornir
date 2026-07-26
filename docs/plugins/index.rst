Plugins
=======

Nornir is a pluggable system and only very basic ones are included with nornir 3, for a list of third party plugins visit :ref:`community plugins`

.. image:: ../_images/Nornir3_Plugins_v0.jpg
   
Registering plugins
-------------------

Starting with nornir3 some plugins need to be registered in order to be used. In particular:

* inventory plugins
* transform functions
* connection plugins
* runners
* task implementations

To do so you can use `entry points <https://setuptools.readthedocs.io/en/latest/setuptools.html#dynamic-discovery-of-services-and-plugins>`_ or programmatically.

Using entrypoints in your ``setup.py``::

    setup(
        # ...
        entry_points={
          "PATH": "NAME = path.to:Plugin",
        }
    )

In your pyproject.toml, if using a standards-based build tool like ``uv`` (recommended)::

    [project.entry-points."PATH"]
    NAME = "path.to:Plugin"

Or, if using ``poetry``::

    [tool.poetry.plugins."PATH"]
    "NAME" = "path.to:Plugin"

Where PATH is:

* ``nornir.plugins.inventory`` - for inventory plugins
* ``nornir.plugins.transform_function`` - for transform functions
* ``nornir.plugins.runners`` - for runners
* ``nornir.plugins.connections`` - for connection plugins
* ``nornir.tasks`` - for task implementations (see `Task implementations`_ below; the name has no ``plugins.`` in it because task names occupy their own namespace)

Where NAME is the way you want to refer to it later on and ``path.to:Plugin`` the import path. For instance::

    [project.entry-points."nornir.plugins.inventory"]
    inventory-name = "path.to:InventoryPlugin"


To do it programmatically import the correct plugin register and use the ``register`` method. For instance::

    from nornir.core.plugins.inventory import InventoryPluginRegister

    from path.to import InventoryPlugin


    InventoryPluginRegister.register("inventory-name", InventoryPlugin)

Connections
-----------

A connection plugin is a nornir plugin that allows nornir to manage connections with devices

Connection plugins come in two flavours, synchronous and asynchronous. If you are writing an async one, read `Async plugins`_ below.

Inventory
---------

An inventory plugin is a nornir plugin that allows nornir to create an Inventory object from an external source

Included
________

.. automodule:: nornir.plugins.inventory.__init__
  :members:
  :undoc-members:

Transform functions
-------------------

A transform function is a plugin that manipulates the inventory independently from the inventory plugin used. Useful to extend data using the environment, a secret store or similar.

During inventory initialization, the transform function will be called in a for loop for each host. The transform function takes a host object as the first parameter and additional keyword arguments as specified in the `config.inventory.transform_function_options` dictionary.

Runners
-------

A runner is a plugin that dictates how to execute the tasks over the hosts

Included
________

.. automodule:: nornir.plugins.runners.__init__
  :members:
  :undoc-members:

For more details about ``ThreadedRunner`` read the :doc:`execution_model`.

Async plugins
-------------

Nornir can run ``async def`` tasks on an asyncio event loop instead of a thread pool — see :doc:`../howto/async` for the user-facing guide. This section is for plugin *authors*: what an async connection plugin has to implement, and how the pieces fit together.

The ``AsyncConnectionPlugin`` protocol
______________________________________

An asynchronous connection plugin satisfies :obj:`nornir.core.plugins.connections.AsyncConnectionPlugin`, a **sibling** of the existing :obj:`nornir.core.plugins.connections.ConnectionPlugin`. It is the same three members, with the two I/O ones awaitable::

    class AsyncConnectionPlugin(Protocol):
        async def aopen(
            self,
            hostname: Optional[str],
            username: Optional[str],
            password: Optional[str],
            port: Optional[int],
            platform: Optional[str],
            extras: Optional[Dict[str, Any]] = None,
            configuration: Optional[Config] = None,
        ) -> None:
            ...

        async def aclose(self) -> None:
            ...

        @property
        def connection(self) -> Any:
            ...

The parameter list of ``aopen`` is identical to ``ConnectionPlugin.open``, in the same order, so :obj:`nornir.core.inventory.Host.aopen_connection` reuses the inventory-resolution code path verbatim. ``aopen`` and ``aclose`` **must not block the event loop**: no ``time.sleep``, no synchronous socket or HTTP library. If you must call one, push it off the loop with ``asyncio.to_thread``.

A plugin may implement one protocol or both. Implementing both — ``open``/``close`` *and* ``aopen``/``aclose`` — is how you ship a single plugin usable from either runner.

Why a sibling protocol and not optional members
_______________________________________________

The obvious design is to add ``aopen``/``aclose`` to ``ConnectionPlugin`` as optional members. ``typing.Protocol`` has no such thing. Adding them makes them **required** for structural conformance, so every existing synchronous plugin — netmiko, napalm, scrapli — would stop satisfying ``ConnectionPlugin`` under mypy overnight. Giving them a default body that raises ``NotImplementedError`` does not help either: mypy still requires the member to be present on the implementor.

That matters more here than it would elsewhere, because these contracts are satisfied *structurally*. Nothing subclasses them, so there is no inheritance error to catch the breakage — it surfaces at a user's type check or, worse, at their runtime. A sibling protocol keeps the async members genuinely opt-in, which is what "optional" has to mean for a ``Protocol``. ``ConnectionPlugin`` is unchanged.

Registration
____________

There is no separate registry and no new entry-point group. Async connection plugins register through the **existing** ``nornir.plugins.connections`` group, exactly like synchronous ones::

    [project.entry-points."nornir.plugins.connections"]
    my-async-plugin = "path.to:MyAsyncPlugin"

or programmatically::

    from nornir.core.plugins.connections import ConnectionPluginRegister

    ConnectionPluginRegister.register("my-async-plugin", MyAsyncPlugin)

One registry, one configuration surface. Users select a connection by name and nothing about that changes. :obj:`nornir.core.inventory.Host.aopen_connection` checks at runtime that the named plugin actually provides ``aopen``, and raises :obj:`nornir.core.exceptions.ConnectionNotAsync` with a message naming the sync entry point if it does not. :obj:`nornir.core.inventory.Host.aget_connection` raises the same error when the connection it finds in the cache turns out to be a synchronous one — opened earlier by ``get_connection`` under the same name. The sync path is guarded symmetrically: ``open_connection`` and ``close_connection`` raise :obj:`nornir.core.exceptions.ConnectionNotSync` when the plugin is async-only.

The ``AsyncEcho`` reference
___________________________

Nornir ships one worked example, registered as ``async_echo``: :doc:`../api/nornir/plugins/connections/echo`. It opens a plain TCP socket with ``asyncio.open_connection``, writes a line and reads the echo back, so the whole path — connect, send, receive, close — is real non-blocking socket I/O rather than a mock. Copy its *shape*.

.. danger::

   ``AsyncEcho`` is a protocol reference, not a transport. It performs **no authentication** and **no encryption**: the ``username`` and ``password`` it is handed are ignored, the peer is not verified, and every byte travels in clear text. It must not be used against real devices. The ``SECURITY:`` comments in the source mark what a real plugin has to add.

It uses the standard library rather than ``asyncssh`` or ``httpx`` because either would be a new runtime dependency on the core, which nornir does not take for a single plugin's use case. Real transports belong in external plugin packages — that is what the plugin seam is for.

Three different ``arun`` methods
________________________________

There are three methods called ``arun`` and they are not interchangeable. If you are implementing an async **runner**, you are implementing the third one, and it is the one most easily confused with the other two — ``Nornir.arun`` and ``Task.arun`` take a task *function*, while the runner's takes a fully built :obj:`nornir.core.task.Task` *object*.

.. list-table::
   :widths: 24 30 23 23
   :header-rows: 1

   * - Method
     - Signature
     - Who calls it
     - Returns
   * - :obj:`nornir.core.Nornir.arun`
     - ``arun(task, raise_on_error=None, on_good=True, on_failed=False, name=None, **kwargs)``
     - Your application, from inside its own event loop
     - ``AggregatedResult`` (all hosts)
   * - :obj:`nornir.core.task.Task.arun`
     - ``arun(task, **kwargs)``
     - An ``async def`` task, to call an async subtask for its own host
     - ``MultiResult`` (one host)
   * - :obj:`nornir.core.plugins.runners.AsyncRunnerPlugin.arun`
     - ``arun(task: Task, hosts: List[Host])``
     - ``Nornir.arun`` — you implement it, you do not call it
     - ``AggregatedResult`` (all hosts)

The ``task`` argument is the difference to hold on to: in the first two rows it is the callable the user wrote, and in the third it is the ``Task`` object nornir has already built around that callable.

Writing an async runner
_______________________

An async runner satisfies :obj:`nornir.core.plugins.runners.AsyncRunnerPlugin`, a structural superset of ``RunnerPlugin``: ``__init__``, ``run`` and ``arun``. ``run`` is the synchronous entry point and owns an event loop, so it must raise :obj:`nornir.core.exceptions.RunnerInEventLoopError` when one is already running rather than nesting or patching. ``arun`` assumes a running loop owned by its caller.

Two things that are easy to get wrong, both of which ``AsyncRunner`` gets right and is worth reading for:

* Build loop-bound objects such as ``asyncio.Semaphore`` **inside** ``arun``, never in ``__init__``. They bind to the loop that is running when they are created, so one built in ``__init__`` is tied to a dead loop on the second run.
* If ``run`` owns the loop, close the async connections opened under it before it is torn down. ``arun`` must **not** do this: its caller owns the loop, and holding connections across calls is the supported pattern there.

Task implementations
--------------------

A task implementation is a plugin that implements one *task contract* for one ``(platform, connection)`` pair, so that a user can call ``nr.run_task(get_config, ...)`` over a mixed fleet without writing an ``if host.platform == ...`` ladder. See :doc:`../howto/task-library` for the user-facing guide; this section is for the *authors* of implementation packages.

Authoring an implementation
___________________________

An implementation is an ordinary callable taking ``(task, params)`` and returning an instance of the contract's ``output_model``, decorated with :obj:`nornir.core.tasks.implements`. There are two colours, and they satisfy two **sibling** protocols: :obj:`nornir.core.tasks.TaskImplementation` and :obj:`nornir.core.tasks.AsyncTaskImplementation`.

Synchronous — get the transport through ``task.host.get_connection(...)``::

    from nornir.core.task import Task
    from nornir.core.tasks import implements

    @implements(get_config, platform="ios", connection="napalm")
    def get_config_ios(task: Task, params: GetConfigInput) -> GetConfigOutput:
        conn = task.host.get_connection("napalm", task.nornir.config)
        return GetConfigOutput(config=conn.get_config()[params.source], source=params.source)

Asynchronous — ``await task.host.aget_connection(...)``, and never block the event loop::

    @implements(get_config, platform="eos", connection="napalm")
    async def aget_config_eos(task: Task, params: GetConfigInput) -> GetConfigOutput:
        conn = await task.host.aget_connection("napalm", task.nornir.config)
        raw = await conn.get_config()
        return GetConfigOutput(config=raw[params.source], source=params.source)

The parameter lists are identical, in the same order, so porting between colours is ``def`` → ``async def`` plus ``await`` and nothing else. The two protocols are siblings for the same reason ``ConnectionPlugin`` and ``AsyncConnectionPlugin`` are — see `Why a sibling protocol and not optional members`_ above — and for one more: during the migration to async, shipping a single colour is the common case, so a single protocol carrying both members would make almost every real implementation non-conforming under mypy.

**Colour is never declared.** ``@implements`` has no ``colour`` argument: it is derived from the callable itself at registration time by :obj:`nornir.core.task.is_async_task`. A declared colour would be a second source of truth that can disagree with the function, and the disagreement would only surface at device-contact time. Registering the same ``(platform, connection)`` pair in both colours is not a conflict — it is how a package ships both.

The decorator returns the function **unchanged**, with ``nornir_task_name`` / ``nornir_platform`` / ``nornir_connection`` attached, so it stays directly callable and directly unit-testable without going anywhere near the registry. Raising fails that host only: the exception becomes a failed :obj:`nornir.core.task.Result` through the ordinary path.

What a model must provide
_________________________

A contract is a :obj:`nornir.core.tasks.TaskDefinition` — a name, an ``input_model`` and an ``output_model``. Core imports no model library and asks exactly **two** capabilities of those models:

1. **Constructing the model raises when given invalid data.** Core never constructs one — the *caller* constructs the input, the *implementation* constructs the output — so field-level validation is the model's job and happens in the code that owns the field names.
2. **``isinstance(value, Model)`` is meaningful.** That is the check core actually performs, on both ends: ``params`` against ``input_model``, and the returned value against ``output_model``.

A standard-library ``@dataclass`` satisfies both, and so does a Pydantic ``BaseModel``. Nornir does not depend on Pydantic; that choice belongs to the task author.

.. warning::

   ``TypedDict`` is **not supported**. It satisfies neither capability: it is not a runtime class, so there is nothing to construct that could reject bad data, and it fails ``isinstance`` outright (``TypeError: TypedDict does not support instance and class checks``).

Keep output models cheap to construct and cheap to validate. On the async path both happen on the caller's event-loop thread, inside the host's coroutine, so an expensive deep model over a full running configuration delays every other coroutine while it is built. Prefer a plain string field for a large blob and parse it after the run.

Publishing through the ``nornir.tasks`` entry point
___________________________________________________

Implementations register through a new entry-point group, ``nornir.tasks``, in the usual way::

    [project.entry-points."nornir.tasks"]
    my-vendor = "nornir_myvendor.tasks:IMPLEMENTATIONS"

An entry point's target is either one implementation or a **list or tuple** of them, so a package can publish its whole set through a single entry point. The entry-point *name* is a label used in error messages only — identity comes from the attributes the decorator attached, never from that string.

:obj:`nornir.init_nornir.InitNornir` calls ``auto_register()`` on the group, so installing the package is the only step a user takes; no calling code changes. Programmatic registration is also available, and is what tests and notebooks use::

    from nornir.core.plugins.tasks import TaskPluginRegister

    TaskPluginRegister.register_task(get_config)      # the contract, once
    TaskPluginRegister.register(get_config_ios)       # each implementation

Contracts and implementations live in :obj:`nornir.core.plugins.tasks.TaskPluginRegister`, which owns its own storage rather than inheriting :obj:`nornir.core.plugins.register.PluginRegister`'s. ``PluginRegister`` declares ``available`` as a *class* attribute, so every register in the process shares one namespace — a task called ``threaded`` would collide with the ``threaded`` runner. Task names get a namespace of their own instead.

Registration is setup-time only
_______________________________

Registration is a **setup-time** activity: at import, or during initialisation, before a run starts. Reads during a run are plain dict lookups and are safe under the threaded and the async runner alike. **Mutating the registry while a run is in flight is unsupported** — exactly as it is for every existing nornir register (inventory plugins, transform functions, connection plugins, runners). Nothing stops you at runtime; there is simply no guarantee about what a run half-way through dispatch will see.

Trust model
___________

.. danger::

   Installing an implementation package carries the **same trust model as installing a connection plugin**. It puts third-party code in your import path, that code executes during initialisation, and an implementation receives the host's resolved credentials through the connection it opens.

That is not a new exposure — it is precisely the existing connection-plugin arrangement — but the ``nornir.tasks`` group is a new route into that position, so it is worth stating plainly. Vet an implementation package exactly as carefully as you vet the transport it drives.

Processors
----------

A processor is a plugin that taps into certain events and allows the user to execute arbitrary code on those events.
