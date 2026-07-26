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

Processors
----------

A processor is a plugin that taps into certain events and allows the user to execute arbitrary code on those events.
