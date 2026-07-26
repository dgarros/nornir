from nornir_napalm.plugins.connections import Napalm
from nornir_utils.plugins.inventory import YAMLInventory

from nornir.core.plugins.connections import ConnectionPluginRegister
from nornir.core.plugins.inventory import InventoryPluginRegister
from nornir.core.plugins.runners import RunnersPluginRegister
from nornir.plugins.connections.echo import AsyncEcho
from nornir.plugins.inventory import SimpleInventory
from nornir.plugins.runners import AsyncRunner, SerialRunner, ThreadedRunner


class Test:
    def test_registered_runners(self) -> None:
        RunnersPluginRegister.deregister_all()
        RunnersPluginRegister.auto_register()
        assert RunnersPluginRegister.available == {
            "threaded": ThreadedRunner,
            "serial": SerialRunner,
            "async": AsyncRunner,
        }

    def test_registered_inventory(self) -> None:
        InventoryPluginRegister.deregister_all()
        InventoryPluginRegister.auto_register()
        assert InventoryPluginRegister.available == {
            "SimpleInventory": SimpleInventory,
            "YAMLInventory": YAMLInventory,
        }

    def test_registered_connections(self) -> None:
        # Core populated this entry-point group for the first time with the async_echo
        # reference plugin (FR-006) — before that, auto_register() over
        # `nornir.plugins.connections` found nothing in-tree.
        ConnectionPluginRegister.deregister_all()
        ConnectionPluginRegister.auto_register()
        # `napalm` comes from the nornir-napalm dev dependency, exactly as `YAMLInventory`
        # above comes from nornir-utils — proof that in-tree and third-party plugins share the
        # one group rather than core having claimed it.
        assert ConnectionPluginRegister.available == {
            "async_echo": AsyncEcho,
            "napalm": Napalm,
        }
