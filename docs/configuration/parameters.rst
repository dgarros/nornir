core
----

``raise_on_error``
__________________

.. list-table::
   :widths: 15 85

   * - **Description**
     - If set to ``True``, (:obj:`nornir.core.Nornir.run`) method of will raise exception :obj:`nornir.core.exceptions.NornirExecutionError` if at least a host failed
   * - **Type**
     - ``boolean``
   * - **Default**
     - ``False``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_CORE_RAISE_ON_ERROR``

runner
---------

``plugin``
__________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Plugin to use as Runner. Must be registered. The ones included with nornir are ``serial``, ``threaded`` and ``async``
   * - **Type**
     - ``string``
   * - **Default**
     - ``Threaded``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_RUNNER_PLUGIN``

``options``
___________

.. list-table::
   :widths: 15 85

   * - **Description**
     - kwargs to pass to the plugin
   * - **Type**
     - ``object``
   * - **Default**
     - ``{}``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_RUNNER_OPTIONS``

Included runners
________________

Three runners ship with nornir. ``plugin`` picks one by name, and ``options`` is handed to its
constructor as keyword arguments.

``serial``
   Runs the task over each host one after the other, with no parallelism at all. Takes no options.

``threaded``
   The default. Runs the task over the hosts using a pool of threads.

   * ``num_workers`` (``integer``, default ``20``) — size of the thread pool, and therefore the
     maximum number of hosts executing at the same time.

``async``
   Runs ``async def`` tasks over the hosts on an asyncio event loop. No OS thread is created per
   host. Only ``async def`` tasks can be run with it; see :doc:`../howto/async`.

   * ``num_workers`` (``integer``, default ``20``) — maximum number of hosts *in flight* at the
     same time, enforced with an ``asyncio.Semaphore``. This is not a thread count. The default
     matches ``threaded`` so that a configuration ported from it keeps the same fan-out, but the
     cap is there to protect the devices rather than the client — fanning out to hundreds or
     thousands of hosts is supported and simply has to be asked for explicitly.

For instance::

    ---
    runner:
        plugin: async
        options:
            num_workers: 100

inventory
---------

``plugin``
__________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Plugin to use. Must be registered
   * - **Type**
     - ``string``
   * - **Default**
     - ``SimpleInventory``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_INVENTORY_PLUGIN``

``options``
___________

.. list-table::
   :widths: 15 85

   * - **Description**
     - kwargs to pass to the plugin
   * - **Type**
     - ``object``
   * - **Default**
     - ``{}``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_INVENTORY_OPTIONS``

``transform_function``
______________________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Plugin to use. Must be registered
   * - **Type**
     - ``string``
   * - **Default**
     - 
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_INVENTORY_TRANSFORM_FUNCTION``

``transform_function_options``
______________________________

.. list-table::
   :widths: 15 85

   * - **Description**
     - kwargs to pass to the transform_function
   * - **Type**
     - ``object``
   * - **Default**
     - ``{}``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_INVENTORY_TRANSFORM_FUNCTION_OPTIONS``





ssh
---

``config_file``
_______________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Path to ssh configuration file
   * - **Type**
     - ``string``
   * - **Default**
     - ``~/.ssh/config``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_SSH_CONFIG_FILE``





logging
-------

``enabled``
___________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Whether to configure logging or not
   * - **Type**
     - ``boolean``
   * - **Default**
     - ``None``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_ENABLED``

``level``
_________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Logging level
   * - **Type**
     - ``string``
   * - **Default**
     - ``INFO``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_LEVEL``

``log_file``
____________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Logging file
   * - **Type**
     - ``string``
   * - **Default**
     - ``nornir.log``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_LOG_FILE``

``format``
__________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Logging format
   * - **Type**
     - ``string``
   * - **Default**
     - ``%(asctime)s - %(name)12s - %(levelname)8s - %(funcName)10s() - %(message)s``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_FORMAT``

``to_console``
______________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Whether to log to console or not
   * - **Type**
     - ``boolean``
   * - **Default**
     - ``False``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_TO_CONSOLE``

``loggers``
___________

.. list-table::
   :widths: 15 85

   * - **Description**
     - Loggers to configure
   * - **Type**
     - ``array``
   * - **Default**
     - ``['nornir']``
   * - **Required**
     - ``False``
   * - **Environment Variable**
     - ``NORNIR_LOGGING_LOGGERS``
