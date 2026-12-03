import inspect
from typing import Any, Callable, Literal
from unittest import mock

import pytest
from typeguard import TypeCheckError

from bec_lib import messages
from bec_lib.bec_errors import DeviceConfigError
from bec_lib.client import BECClient
from bec_lib.config_helper import ConfigHelper
from bec_lib.device import (
    AdjustableMixin,
    ComputedSignal,
    Device,
    DeviceBase,
    DeviceBaseWithConfig,
    NotImplementedOnSubdeviceError,
    OnFailure,
    Positioner,
    ReadoutPriority,
    RPCError,
    Signal,
    Status,
    set_device_config,
)
from bec_lib.devicemanager import DeviceContainer, DeviceManagerBase
from bec_lib.endpoints import MessageEndpoints
from bec_lib.scan_manager import ScanManager
from bec_lib.signature_serializer import signature_to_dict
from bec_lib.tests.fixtures import device_manager_class
from bec_lib.tests.utils import ClientMock, ConnectorMock, get_device_info_mock

# pylint: disable=missing-function-docstring
# pylint: disable=protected-access


@pytest.fixture
def dm_with_override():
    dm = mock.MagicMock(spec=DeviceManagerBase)
    dm._allow_override = True
    yield dm


@pytest.fixture(name="dev")
def fixture_dev(bec_client_mock: ClientMock | BECClient):
    bec_client_mock.device_manager._allow_override = True
    yield bec_client_mock.device_manager.devices


@pytest.mark.parametrize("device_cls", [DeviceBase, Device, Signal, ComputedSignal, Positioner])
def test_device_does_not_expose_internal_run(device_cls):
    device = device_cls(name="test")
    assert "run" not in dir(device)
    with pytest.raises(AttributeError):
        getattr(device, "run")


@pytest.mark.parametrize("nested", [False, True])
def test_custom_rpc_methods_preserve_metadata_and_dispatch(nested, dm_with_override):
    def run(value: int, *, wait: bool = True) -> str:
        """Run the hardware operation."""

    def other() -> int:
        """Another hardware operation."""

    methods = {
        method.__name__: {
            "type": "func",
            "doc": method.__doc__,
            "signature": signature_to_dict(method),
        }
        for method in (run, other)
    }
    access = {"controller": {"device_class": "Controller", "info": methods}} if nested else methods
    device = Device(name="test", info={"custom_user_access": access}, parent=dm_with_override)
    target = device.controller if nested else device
    prefix = "controller." if nested else ""

    for method in (run, other):
        proxy_method = getattr(target, method.__name__)
        assert proxy_method.__doc__ == method.__doc__
        assert inspect.signature(proxy_method) == inspect.signature(method).replace(
            return_annotation=inspect.Signature.empty
        )
        method_device = target._custom_rpc_methods[method.__name__]
        assert not hasattr(method_device, "run")
        with mock.patch.object(method_device, "_run_rpc_call", return_value="result") as rpc_call:
            args, kwargs = ((3,), {"wait": False}) if method is run else ((), {})
            assert proxy_method(*args, **kwargs) == "result"
            rpc_call.assert_called_once_with("test", f"{prefix}{method.__name__}", *args, **kwargs)


def test_nested_device_root(dev: Any):
    assert dev.dyn_signals.name == "dyn_signals"
    assert dev.dyn_signals.messages.name == "messages"
    assert dev.dyn_signals.root == dev.dyn_signals
    assert dev.dyn_signals.messages.root == dev.dyn_signals


@pytest.mark.parametrize("device_class", [DeviceBase, Positioner, Signal])
@pytest.mark.parametrize("managed", [True, False])
@pytest.mark.parametrize(
    "paths, equal",
    [
        (("stage1", "stage1"), True),
        (("stage1", "stage2"), False),
        (("stage1.x", "stage1.x"), True),
        (("stage1.x", "stage2.x"), False),
        (("stage.left.x", "stage.right.x"), False),
        (("x", "stage.x"), False),
        (("stage_x", "stage.x"), False),
    ],
)
def test_device_equality_uses_full_path(device_class, managed, paths, equal):
    devices = []
    for path in paths:
        parent = mock.MagicMock(spec=DeviceManagerBase) if managed else None
        for name in path.split("."):
            parent = device_class(name=name, parent=parent)
        devices.append(parent)

    first, second = devices[0], devices[1]
    assert (first == second) is equal
    assert (second == first) is equal
    assert (first != second) is not equal
    assert len(set(devices)) == (1 if equal else 2)
    if equal:
        assert hash(first) == hash(second)
        assert {first: "target"}[second] == "target"
    assert first != paths[0]


@pytest.mark.parametrize("path", ["stage", "stage.x", "stage.left.x"])
def test_device_identity_without_manager(path):
    managed = mock.MagicMock(spec=DeviceManagerBase)
    standalone = None
    for name in path.split("."):
        managed = DeviceBase(name=name, parent=managed)
        standalone = DeviceBase(name=name, parent=standalone)

    assert managed._compile_function_path() == path
    assert standalone._compile_function_path() == path
    assert managed == standalone
    assert hash(managed) == hash(standalone)


def test_read(dev: Any):
    with mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get:
        mock_get.return_value = messages.DeviceMessage(
            signals={
                "samx": {"value": 0, "timestamp": 1701105880.1711318},
                "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
                "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
            },
            metadata={"scan_id": "scan_id", "scan_type": "scan_type"},
        )
        res = dev.samx.read(cached=True)
        mock_get.assert_called_once_with(MessageEndpoints.device_readback("samx"))
        assert res == {
            "samx": {"value": 0, "timestamp": 1701105880.1711318},
            "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
            "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
        }


def test_read_filtered_hints(dev: Any):
    with mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get:
        mock_get.return_value = messages.DeviceMessage(
            signals={
                "samx": {"value": 0, "timestamp": 1701105880.1711318},
                "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
                "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
            },
            metadata={"scan_id": "scan_id", "scan_type": "scan_type"},
        )
        res = dev.samx.read(cached=True, filter_to_hints=True)
        mock_get.assert_called_once_with(MessageEndpoints.device_readback("samx"))
        assert res == {"samx": {"value": 0, "timestamp": 1701105880.1711318}}


def test_read_use_read(dev: Any):
    with mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get:
        data = {
            "samx": {"value": 0, "timestamp": 1701105880.1711318},
            "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
            "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
        }
        mock_get.return_value = messages.DeviceMessage(
            signals=data, metadata={"scan_id": "scan_id", "scan_type": "scan_type"}
        )
        res = dev.samx.read(cached=True, use_readback=False)
        mock_get.assert_called_once_with(MessageEndpoints.device_read("samx"))
        assert res == data


def test_read_nested_device(dev: Any):
    with mock.patch.object(dev.dyn_signals.root.parent.connector, "get") as mock_get:
        data = {
            "dyn_signals_messages_message1": {"value": 0, "timestamp": 1701105880.0716832},
            "dyn_signals_messages_message2": {"value": 0, "timestamp": 1701105880.071722},
            "dyn_signals_messages_message3": {"value": 0, "timestamp": 1701105880.071739},
            "dyn_signals_messages_message4": {"value": 0, "timestamp": 1701105880.071753},
            "dyn_signals_messages_message5": {"value": 0, "timestamp": 1701105880.071766},
        }
        mock_get.return_value = messages.DeviceMessage(
            signals=data, metadata={"scan_id": "scan_id", "scan_type": "scan_type"}
        )
        res = dev.dyn_signals.messages.read(cached=True)
        mock_get.assert_called_once_with(MessageEndpoints.device_readback("dyn_signals"))
        assert res == data


@pytest.mark.parametrize("method", ["read", "read_configuration", "get"])
@pytest.mark.parametrize("kind", ["normal", "hinted", "config", "omitted"])
@pytest.mark.parametrize("auto_publish", [None, False, True])
@pytest.mark.parametrize("cached", [None, False, True])
def test_signal_cache_default(dev, method, kind, auto_publish, cached):
    signal = dev.samx.readback
    cached_data = {"samx": {"value": 12, "timestamp": 1}}
    rpc_data = {"samx": {"value": 42, "timestamp": 2}}
    signal_info = {"obj_name": "samx", "kind_str": kind}
    if auto_publish is not None:
        signal_info["auto_publish"] = auto_publish
    with (
        mock.patch.object(signal, "_signal_info", signal_info),
        mock.patch.object(signal, "_run", return_value=42 if method == "get" else rpc_data) as rpc,
        mock.patch.object(
            signal.root.parent.connector,
            "get",
            return_value=messages.DeviceMessage(signals=cached_data),
        ) as redis_get,
    ):
        kwargs = {} if cached is None else {"cached": cached}
        result = getattr(signal, method)(**kwargs)

        if kind != "omitted" and (cached is True or (cached is None and auto_publish is True)):
            endpoint = (
                MessageEndpoints.device_read_configuration
                if kind == "config"
                else MessageEndpoints.device_readback
            )
            redis_get.assert_called_once_with(endpoint("samx"))
            rpc.assert_not_called()
            assert result == (12 if method == "get" else cached_data)
        else:
            rpc_method = "read" if method == "read_configuration" and kind != "config" else method
            rpc.assert_called_once_with(cached=False, fcn=getattr(signal, rpc_method))
            redis_get.assert_not_called()
            assert result == (42 if method == "get" else rpc_data)


@pytest.mark.parametrize("cached", [None, True])
def test_auto_published_signal_read_acquisition_cache_requires_explicit_cached(dev, cached):
    signal = dev.samx.readback
    data = {"samx": {"value": 12, "timestamp": 1}}
    with (
        mock.patch.dict(signal._signal_info, {"auto_publish": True}),
        mock.patch.object(signal, "_run", return_value=data) as rpc,
        mock.patch.object(
            signal.root.parent.connector, "get", return_value=messages.DeviceMessage(signals=data)
        ) as redis_get,
    ):
        assert signal.read(cached=cached, use_readback=False) == data
        if cached is True:
            redis_get.assert_called_once_with(MessageEndpoints.device_read("samx"))
            rpc.assert_not_called()
        else:
            rpc.assert_called_once_with(cached=False, fcn=signal.read)
            redis_get.assert_not_called()


@pytest.mark.parametrize("method", ["read", "read_configuration", "get"])
def test_auto_published_signal_missing_cache(dev, method):
    signal = dev.samx.readback
    with (
        mock.patch.dict(signal._signal_info, {"auto_publish": True}),
        mock.patch.object(signal, "_run") as rpc,
        mock.patch.object(signal.root.parent.connector, "get", return_value=None),
    ):
        assert getattr(signal, method)() is None
        rpc.assert_not_called()


@pytest.mark.parametrize("method", ["read", "read_configuration", "get"])
@pytest.mark.parametrize("cached", [None, False, True])
def test_root_signal_requires_explicit_cache(dev, method, cached):
    signal = Signal(name="root_signal", info={"auto_publish": True}, parent=dev.samx.root.parent)
    data = {"root_signal": {"value": 12, "timestamp": 1}}
    with (
        mock.patch.object(signal, "_run", return_value=42 if method == "get" else data) as rpc,
        mock.patch.object(
            signal.root.parent.connector, "get", return_value=messages.DeviceMessage(signals=data)
        ) as redis_get,
    ):
        kwargs = {} if cached is None else {"cached": cached}
        result = getattr(signal, method)(**kwargs)
        if cached is not True:
            rpc_method = "read" if method == "read_configuration" else method
            rpc.assert_called_once_with(cached=False, fcn=getattr(signal, rpc_method))
            redis_get.assert_not_called()
            assert result == (42 if method == "get" else data)
        else:
            redis_get.assert_called_once_with(MessageEndpoints.device_readback("root_signal"))
            rpc.assert_not_called()
            assert result == (12 if method == "get" else data)


@pytest.mark.parametrize("method", ["read", "read_configuration", "get"])
@pytest.mark.parametrize("kind", ["normal", "config"])
@pytest.mark.parametrize("cached", [None, False, True])
def test_disabled_auto_monitored_signal_requires_explicit_cache(dev, method, kind, cached):
    signal = dev.samx.readback
    data = {"samx": {"value": 12, "timestamp": 1}}
    with (
        mock.patch.dict(signal.root._config, {"enabled": False}),
        mock.patch.dict(signal._signal_info, {"auto_publish": True, "kind_str": kind}),
        mock.patch.object(signal, "_run", return_value=42 if method == "get" else data) as rpc,
        mock.patch.object(
            signal.root.parent.connector, "get", return_value=messages.DeviceMessage(signals=data)
        ) as redis_get,
    ):
        kwargs = {} if cached is None else {"cached": cached}
        result = getattr(signal, method)(**kwargs)
        if cached is True:
            endpoint = (
                MessageEndpoints.device_read_configuration
                if kind == "config"
                else MessageEndpoints.device_readback
            )
            redis_get.assert_called_once_with(endpoint("samx"))
            rpc.assert_not_called()
            assert result == (12 if method == "get" else data)
        else:
            rpc_method = "read" if method == "read_configuration" and kind != "config" else method
            rpc.assert_called_once_with(cached=False, fcn=getattr(signal, rpc_method))
            redis_get.assert_not_called()
            assert result == (42 if method == "get" else data)


@pytest.mark.parametrize(
    "kind,cached", [("normal", True), ("hinted", True), ("config", False), ("omitted", False)]
)
def test_read_kind_hinted(
    dev: Any,
    kind: Literal["normal"] | Literal["hinted"] | Literal["config"] | Literal["omitted"],
    cached: bool,
):
    with (
        mock.patch.object(dev.samx.readback, "_run") as mock_run,
        mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get,
    ):
        data = {
            "samx": {"value": 0, "timestamp": 1701105880.1711318},
            "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
            "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
        }
        mock_get.return_value = messages.DeviceMessage(
            signals=data, metadata={"scan_id": "scan_id", "scan_type": "scan_type"}
        )
        dev.samx.readback._signal_info["kind_str"] = f"Kind.{kind}"
        res = dev.samx.readback.read(cached=cached)
        if cached:
            mock_get.assert_called_once_with(MessageEndpoints.device_readback("samx"))
            mock_run.assert_not_called()
            assert res == {"samx": {"value": 0, "timestamp": 1701105880.1711318}}
        else:
            mock_run.assert_called_once_with(cached=False, fcn=dev.samx.readback.read)
            mock_get.assert_not_called()


@pytest.mark.parametrize(
    "is_signal,is_config_signal,method",
    [
        (True, False, "read"),
        (False, True, "read_configuration"),
        (False, False, "read_configuration"),
    ],
)
def test_read_configuration_not_cached(
    dev: Any,
    is_signal: bool,
    is_config_signal: bool,
    method: Literal["read"] | Literal["read_configuration"],
):
    with (
        mock.patch.object(
            dev.samx.readback,
            "_get_rpc_signal_info",
            return_value=(is_signal, is_config_signal, False),
        ),
        mock.patch.object(dev.samx.readback, "_run") as mock_run,
    ):
        dev.samx.readback.read_configuration(cached=False)
        mock_run.assert_called_once_with(cached=False, fcn=getattr(dev.samx.readback, method))


@pytest.mark.parametrize(
    "is_signal,is_config_signal,method",
    [(True, False, "read"), (False, True, "redis"), (False, False, "redis")],
)
def test_read_configuration_cached(
    dev: Any, is_signal: bool, is_config_signal: bool, method: Literal["read"] | Literal["redis"]
):
    with (
        mock.patch.object(
            dev.samx.readback,
            "_get_rpc_signal_info",
            return_value=(is_signal, is_config_signal, True),
        ),
        mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get,
        mock.patch.object(dev.samx.readback, "read") as mock_read,
    ):
        mock_get.return_value = messages.DeviceMessage(
            signals={
                "samx": {"value": 0, "timestamp": 1701105880.1711318},
                "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
                "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
            },
            metadata={"scan_id": "scan_id", "scan_type": "scan_type"},
        )
        dev.samx.readback.read_configuration(cached=True)
        if method == "redis":
            mock_get.assert_called_once_with(MessageEndpoints.device_read_configuration("samx"))
            mock_read.assert_not_called()
        else:
            mock_read.assert_called_once_with(cached=True)
            mock_get.assert_not_called()


@pytest.mark.parametrize(
    ["mock_rpc", "method", "args", "kwargs", "expected_call"],
    [
        ("_get_rpc_response", "set", (1,), {}, (mock.ANY, mock.ANY)),
        ("_run_rpc_call", "set", (1,), {}, ("samx", "setpoint.set", 1)),
        ("_run_rpc_call", "put", (1,), {"wait": True}, ("samx", "setpoint.set", 1)),
        ("_run_rpc_call", "put", (1,), {}, ("samx", "setpoint.put", 1)),
    ],
)
def test_run_rpc_call(dev: Any, mock_rpc, method, args, kwargs, expected_call):
    dev.samx.root.parent.parent.queue.get_default_scan_queue.return_value = "primary"
    with mock.patch.object(dev.samx.setpoint, "_validate_rpc_client"):
        with mock.patch.object(dev.samx.setpoint, mock_rpc) as mock_rpc:
            getattr(dev.samx.setpoint, method)(*args, **kwargs)
            mock_rpc.assert_called_once_with(*expected_call)


def test_get_rpc_func_name_read(dev: Any):
    with mock.patch.object(dev.samx, "_run_rpc_call") as mock_rpc:
        dev.samx.read(cached=False)
        mock_rpc.assert_called_once_with("samx", "read")


@pytest.mark.parametrize(
    "kind,cached", [("normal", True), ("hinted", True), ("config", False), ("omitted", False)]
)
def test_get_rpc_func_name_readback_get(
    dev: Any,
    kind: Literal["normal"] | Literal["hinted"] | Literal["config"] | Literal["omitted"],
    cached: bool,
):
    with (
        mock.patch.object(dev.samx.readback, "_run") as mock_rpc,
        mock.patch.object(dev.samx.root.parent.connector, "get") as mock_get,
    ):
        mock_get.return_value = messages.DeviceMessage(
            signals={
                "samx": {"value": 0, "timestamp": 1701105880.1711318},
                "samx_setpoint": {"value": 0, "timestamp": 1701105880.1693492},
                "samx_motor_is_moving": {"value": 0, "timestamp": 1701105880.16935},
            },
            metadata={"scan_id": "scan_id", "scan_type": "scan_type"},
        )
        dev.samx.readback._signal_info["kind_str"] = f"Kind.{kind}"
        dev.samx.readback.get(cached=cached)
        if cached:
            mock_get.assert_called_once_with(MessageEndpoints.device_readback("samx"))
            mock_rpc.assert_not_called()
        else:
            mock_rpc.assert_called_once_with(cached=False, fcn=dev.samx.readback.get)
            mock_get.assert_not_called()


def test_get_rpc_func_name_nested(dev: Any):
    with mock.patch.object(
        dev.rt_controller._custom_rpc_methods["dummy_controller"]._custom_rpc_methods[
            "_func_with_args"
        ],
        "_run_rpc_call",
    ) as mock_rpc:
        dev.rt_controller.dummy_controller._func_with_args(1, 2)
        mock_rpc.assert_called_once_with("rt_controller", "dummy_controller._func_with_args", 1, 2)


def test_handle_rpc_response(dev: Any):
    msg = messages.DeviceRPCMessage(device="samx", return_val=1, out="done", success=True)
    assert dev.samx._handle_rpc_response(msg) == 1


def test_handle_rpc_response_returns_status(dev: Any, bec_client_mock: ClientMock | BECClient):
    msg = messages.DeviceRPCMessage(
        device="samx", return_val={"type": "status", "RID": "request_id"}, out="done", success=True
    )
    assert dev.samx._handle_rpc_response(msg) == Status(
        bec_client_mock.device_manager.connector, "request_id"
    )


def test_rpc_status_raises_error(dev: Any):
    msg = messages.DeviceReqStatusMessage(device="samx", success=False, request_id="request_id")
    connector = mock.MagicMock()
    status = Status(connector, "request_id")
    status._on_status_update({"data": msg})
    with pytest.raises(RPCError):
        status.wait(raise_on_failure=True)

    status.wait(raise_on_failure=False)


def test_handle_rpc_response_raises(dev: Any):
    msg = messages.DeviceRPCMessage(
        device="samx",
        return_val={"type": "status", "RID": "request_id"},
        out=messages.ErrorInfo(
            exception_type="RPCError", error_message="An error occurred", compact_error_message=None
        ),
        success=False,
    )
    with pytest.raises(RPCError):
        dev.samx._handle_rpc_response(msg)


def test_handle_rpc_response_returns_dict(dev: Any):
    msg = messages.DeviceRPCMessage(device="samx", return_val={"a": "b"}, out="done", success=True)
    assert dev.samx._handle_rpc_response(msg) == {"a": "b"}


@pytest.mark.parametrize("print_messages", [True, False])
@pytest.mark.parametrize("response_ready", [True, False])
@pytest.mark.parametrize("queued", [True, False])
@pytest.mark.parametrize("previous_scan", [True, False])
def test_rpc_client_messages_do_not_replay_scan_messages(
    dev, connected_connector, capsys, print_messages, response_ready, queued, previous_scan
):
    client = dev.samx.root.parent.parent
    # No stream callback runs in this manager: delivery can lag until after the RPC returns.
    manager = ScanManager(ConnectorMock())
    client.live_updates_config.print_client_messages = print_messages
    rpc_messages = []
    pending = {}
    real_get = connected_connector.get

    def emit_message():
        info = messages.ClientInfoMessage(message=f"RPC diagnostic {len(rpc_messages)}")
        rpc_messages.append(info)
        connected_connector.xadd(MessageEndpoints.client_info(), {"data": info})

    def finish_rpc():
        emit_message()
        connected_connector.set(
            MessageEndpoints.device_rpc(pending["rpc_id"]),
            messages.DeviceRPCMessage(device="samx", success=True, return_val=42, out=""),
        )

    def send_rpc(_endpoint, msg):
        request_id = msg.metadata["RID"]
        pending["rpc_id"] = msg.parameter["kwargs"]["rpc_id"]
        pending["reads"] = 0
        manager.request_storage.update_with_response(
            messages.RequestResponseMessage(accepted=True, message={}, metadata={"RID": request_id})
        )
        if queued:
            block = messages.RequestBlock(
                msg=msg,
                RID=request_id,
                readout_priority={},
                is_scan=False,
                scan_number=None,
                scan_id=None,
            )
            manager.update_with_queue_status(
                messages.ScanQueueStatusMessage(
                    queue={
                        "primary": messages.ScanQueueStatus(
                            info=[
                                messages.QueueInfoEntry(
                                    queue_id=request_id,
                                    scan_id=[None],
                                    is_scan=[False],
                                    request_blocks=[block],
                                    scan_number=[None],
                                    status="RUNNING",
                                    active_request_block=block,
                                )
                            ],
                            status="RUNNING",
                        )
                    }
                )
            )
        assert (manager.request_storage.find_request_by_ID(request_id).queue is not None) == queued
        emit_message()
        if response_ready:
            finish_rpc()

    def get_response(endpoint):
        pending["reads"] += 1
        if not response_ready and pending["reads"] == 1:
            return None
        if not response_ready and pending["reads"] == 2:
            finish_rpc()
        return real_get(endpoint)

    def scan_message():
        info = messages.ClientInfoMessage(
            message="Already displayed scan statistics", show_asap=True
        )
        connected_connector.xadd(MessageEndpoints.client_info(), {"data": info})

    # Establish an earlier read cursor, then leave a scan message unread by the RPC consumer.
    connected_connector.xread(MessageEndpoints.client_info(), from_start=True)
    if previous_scan:
        scan_message()
    with (
        mock.patch.object(dev.samx.root.parent, "connector", connected_connector),
        mock.patch.object(client, "queue", manager),
        mock.patch.object(client.connector, "send", side_effect=send_rpc),
        mock.patch.object(connected_connector, "get", side_effect=get_response),
        mock.patch.object(dev.samx, "_validate_rpc_client"),
    ):
        func = "set" if queued else "read"
        assert dev.samx._run_rpc_call("samx", func) == 42
        # Messages from the next scan must also be skipped before the next RPC.
        scan_message()
        assert dev.samx._run_rpc_call("samx", func) == 42
        dev.samx._handle_client_info_msg()
    output = capsys.readouterr().out
    assert "Already displayed scan statistics" not in output
    assert len(rpc_messages) == 4
    for info in rpc_messages:
        assert output.count(info.message) == int(print_messages)
    # There was no dependency on delivery into a queue's callback buffer.
    assert all(item.client_messages == [] for item in manager.queue_storage.storage)


def test_prepare_rpc_msg_uses_device_rpc_signature(dev: Any):
    dev.samx.root.parent.parent.queue.get_default_scan_queue.return_value = "primary"

    msg = dev.samx._prepare_rpc_msg("rpc-id", "request-id", "samx", "set", 1, "fast", armed=True)

    assert msg.scan_type == "device_rpc"
    assert msg.parameter["args"] == []
    assert msg.parameter["kwargs"]["device"] == "samx"
    assert msg.parameter["kwargs"]["func"] == "set"
    assert msg.parameter["kwargs"]["func_args"] == (1, "fast")
    assert msg.parameter["kwargs"]["func_kwargs"] == {"armed": True}
    assert msg.parameter["kwargs"]["rpc_id"] == "rpc-id"


def test_run_rpc_call_calls_stop_on_keyboardinterrupt(dev: Any):
    with mock.patch.object(dev.samx.setpoint, "_prepare_rpc_msg") as mock_rpc:
        with mock.patch.object(dev.samx.setpoint, "_validate_rpc_client"):
            mock_rpc.side_effect = [KeyboardInterrupt]
            with pytest.raises(RPCError, match="User interruption during RPC call."):
                with mock.patch.object(dev.samx, "stop") as mock_stop:
                    dev.samx.setpoint.set(1)
            mock_rpc.assert_called_once()
            mock_stop.assert_called_once()


def test_run_rpc_call_keyboardinterrupt_on_top_level_signal_skips_stop(dm_with_override: Any):
    dm_with_override.parent = mock.MagicMock()
    signal = Signal(name="top_level_signal", config=BASIC_CONFIG, parent=dm_with_override)

    with mock.patch.object(signal, "_prepare_rpc_msg") as mock_rpc:
        with mock.patch.object(signal, "_validate_rpc_client"):
            mock_rpc.side_effect = [KeyboardInterrupt]
            with pytest.raises(RPCError, match="User interruption during RPC call."):
                signal.read()
            mock_rpc.assert_called_once()


@pytest.fixture
def device_config():
    return {
        "id": "1c6518b2-b779-4b28-b8b1-31295f8fbf26",
        "accessGroups": "customer",
        "name": "eiger",
        "sessionId": "569ea788-09d7-44fc-a140-b0b34a2b7f6f",
        "enabled": True,
        "readOnly": False,
        "readoutPriority": "monitored",
        "deviceClass": "SimCamera",
        "deviceConfig": {"device_access": True, "labels": "eiger", "name": "eiger"},
        "deviceTags": {"detector"},
    }


BASIC_CONFIG = {
    "enabled": True,
    "deviceClass": "TestDevice",
    "readoutPriority": ReadoutPriority.MONITORED.value,
}


@pytest.fixture
def dev_w_config():
    def _func(config: dict = {}):
        dm_base = DeviceManagerBase(mock.MagicMock())
        dm_base.config_helper = mock.MagicMock(spec=ConfigHelper)
        return DeviceBaseWithConfig(name="test", config=BASIC_CONFIG | config, parent=dm_base)

    return _func


@pytest.fixture
def device_obj(device_config: dict[str, Any]):
    service_mock = mock.MagicMock()
    service_mock.connector = ConnectorMock("")
    dm = DeviceManagerBase(service_mock)
    info = get_device_info_mock(device_config["name"], device_config["deviceClass"])
    dm._add_device(device_config, info)
    yield dm.devices[device_config["name"]]


@pytest.fixture
def apply_config_update(device_obj: DeviceBaseWithConfig):
    """Deliver config updates through the device manager as a successful request would."""
    device_manager = device_obj.parent
    info = messages.DeviceInfoMessage(device=device_obj.name, info=device_obj._info)

    def apply_update(action, config):
        device_manager.parse_config_message(
            messages.DeviceConfigMessage(action=action, config=config)
        )

    with mock.patch.object(device_manager, "_get_device_info", return_value=info):
        yield apply_update


def test_create_device_saves_config(
    device_obj: DeviceBaseWithConfig, device_config: dict[str, Any]
):
    assert {k: v for k, v in device_obj._config.items() if k in device_config} == device_config


def test_device_enabled(device_obj: DeviceBaseWithConfig, device_config: dict[str, Any]):
    assert device_obj.enabled == device_config["enabled"]
    device_config["enabled"] = False
    set_device_config(device_obj, device_config)
    assert device_obj.enabled == device_config["enabled"]


@pytest.mark.parametrize(
    "attribute,config_key",
    [("enabled", "enabled"), ("read_only", "readOnly"), ("software_trigger", "softwareTrigger")],
)
@pytest.mark.parametrize("current_value", [True, False])
@pytest.mark.parametrize("value", [True, False])
def test_device_boolean_config(
    device_obj: DeviceBaseWithConfig,
    apply_config_update,
    attribute: str,
    config_key: str,
    current_value: bool,
    value: bool,
):
    device_obj._config[config_key] = current_value
    with mock.patch.object(
        device_obj.parent.config_helper, "send_config_request", side_effect=apply_config_update
    ) as config_req:
        setattr(device_obj, attribute, value)
        assert getattr(device_obj, attribute) is value
        if current_value == value:
            config_req.assert_not_called()
        else:
            config_req.assert_called_once_with(
                action="update", config={device_obj.name: {config_key: value}}
            )

        config_req.reset_mock()
        setattr(device_obj, attribute, value)
        config_req.assert_not_called()


@pytest.mark.parametrize(
    "attribute,config_key",
    [("enabled", "enabled"), ("read_only", "readOnly"), ("software_trigger", "softwareTrigger")],
)
@pytest.mark.parametrize("current_value", [True, False])
@pytest.mark.parametrize("value", [0, 1, "True", "False", None])
def test_device_boolean_config_rejects_invalid_value(
    device_obj: DeviceBaseWithConfig,
    attribute: str,
    config_key: str,
    current_value: bool,
    value: Any,
):
    device_obj._config[config_key] = current_value
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        with pytest.raises(TypeError, match=f"{attribute} must be True or False") as exc:
            setattr(device_obj, attribute, value)
        assert f"got {value!r}" in str(exc.value)
        config_req.assert_not_called()
    assert getattr(device_obj, attribute) is current_value


@pytest.mark.parametrize(
    "attribute,config_key,current_value,value",
    [
        (
            "readout_priority",
            "readoutPriority",
            ReadoutPriority.MONITORED,
            ReadoutPriority.BASELINE,
        ),
        ("on_failure", "onFailure", OnFailure.RETRY, OnFailure.RAISE),
    ],
)
@pytest.mark.parametrize("as_string", [True, False])
@pytest.mark.parametrize("changed", [True, False])
def test_device_enum_config(
    device_obj: DeviceBaseWithConfig,
    apply_config_update,
    attribute,
    config_key,
    current_value,
    value,
    as_string,
    changed,
):
    device_obj._config[config_key] = current_value.value
    value = value if changed else current_value
    with mock.patch.object(
        device_obj.parent.config_helper, "send_config_request", side_effect=apply_config_update
    ) as config_req:
        setattr(device_obj, attribute, value.value if as_string else value)
        assert getattr(device_obj, attribute) is value
        if changed:
            config_req.assert_called_once_with(
                action="update", config={device_obj.name: {config_key: value}}
            )
        else:
            config_req.assert_not_called()

        config_req.reset_mock()
        setattr(device_obj, attribute, value)
        setattr(device_obj, attribute, value.value)
        config_req.assert_not_called()


@pytest.mark.parametrize(
    "attribute,enum_type", [("readout_priority", ReadoutPriority), ("on_failure", OnFailure)]
)
@pytest.mark.parametrize("value", ["invalid", 0, True, None, [], {}])
def test_device_enum_config_rejects_invalid_value(
    device_obj: DeviceBaseWithConfig, attribute, enum_type, value
):
    current_value = getattr(device_obj, attribute)
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        with pytest.raises(ValueError, match=f"{attribute} must be one of") as exc:
            setattr(device_obj, attribute, value)
        assert f"got {value!r}" in str(exc.value)
        for choice in enum_type:
            assert repr(choice.value) in str(exc.value)
        config_req.assert_not_called()
    assert getattr(device_obj, attribute) is current_value


@pytest.mark.parametrize(
    "attribute,config_key,current_value,value",
    [
        ("enabled", "enabled", False, True),
        ("read_only", "readOnly", False, True),
        ("software_trigger", "softwareTrigger", False, True),
        (
            "readout_priority",
            "readoutPriority",
            ReadoutPriority.MONITORED,
            ReadoutPriority.BASELINE,
        ),
        ("on_failure", "onFailure", OnFailure.RETRY, OnFailure.RAISE),
    ],
)
def test_device_config_failed_update_can_be_retried(
    device_obj: DeviceBaseWithConfig,
    apply_config_update,
    attribute,
    config_key,
    current_value,
    value,
):
    device_obj._config[config_key] = current_value
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        config_req.side_effect = DeviceConfigError("Update failed")
        with pytest.raises(DeviceConfigError, match="Update failed"):
            setattr(device_obj, attribute, value)
        assert getattr(device_obj, attribute) is current_value

        config_req.reset_mock()
        config_req.side_effect = apply_config_update
        setattr(device_obj, attribute, value)
        config_req.assert_called_once_with(
            action="update", config={device_obj.name: {config_key: value}}
        )
        assert getattr(device_obj, attribute) is value


@pytest.mark.parametrize(
    "attribute,config_key,current_value,value,newer_value",
    [
        ("enabled", "enabled", False, True, False),
        ("read_only", "readOnly", False, True, False),
        ("software_trigger", "softwareTrigger", False, True, False),
        (
            "readout_priority",
            "readoutPriority",
            ReadoutPriority.MONITORED,
            ReadoutPriority.BASELINE,
            ReadoutPriority.ASYNC,
        ),
        ("on_failure", "onFailure", OnFailure.RETRY, OnFailure.RAISE, OnFailure.BUFFER),
    ],
)
def test_device_config_preserves_newer_update(
    device_obj: DeviceBaseWithConfig,
    apply_config_update,
    attribute,
    config_key,
    current_value,
    value,
    newer_value,
):
    device_obj._config[config_key] = current_value

    def send_with_newer_update(action, config):
        apply_config_update(action, config)
        # Another client's update arrives before this request finishes waiting for acknowledgements.
        apply_config_update("update", {device_obj.name: {config_key: newer_value}})

    with mock.patch.object(
        device_obj.parent.config_helper, "send_config_request", side_effect=send_with_newer_update
    ) as config_req:
        setattr(device_obj, attribute, value)
        assert getattr(device_obj, attribute) is newer_value

        config_req.reset_mock()
        config_req.side_effect = apply_config_update
        setattr(device_obj, attribute, value)
        config_req.assert_called_once_with(
            action="update", config={device_obj.name: {config_key: value}}
        )
        assert getattr(device_obj, attribute) is value


@pytest.mark.parametrize(
    "attribute,config_key,value",
    [
        ("read_only", "readOnly", False),
        ("software_trigger", "softwareTrigger", False),
        ("on_failure", "onFailure", "retry"),
    ],
)
def test_device_config_default_needs_no_update(
    device_obj: DeviceBaseWithConfig, attribute, config_key, value
):
    device_obj._config.pop(config_key, None)
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        setattr(device_obj, attribute, value)
        config_req.assert_not_called()
    assert getattr(device_obj, attribute) == value
    assert config_key not in device_obj._config


@pytest.mark.parametrize(
    "val,raised_error",
    [({"in": 5}, None), ({"in": 5, "out": 10}, None), ({"5", "4"}, TypeCheckError)],
)
def test_device_set_user_parameter(
    device_obj: DeviceBaseWithConfig,
    val: dict[str, int] | set[str],
    raised_error: None | TypeCheckError,
):
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        if raised_error is None:
            device_obj.set_user_parameter(val)
            config_req.assert_called_once_with(
                action="update", config={device_obj.name: {"userParameter": val}}
            )
        else:
            with pytest.raises(raised_error):
                device_obj.set_user_parameter(val)


@pytest.mark.parametrize(
    "user_param,val,out,raised_error",
    [
        ({"in": 2, "out": 5}, {"in": 5}, {"in": 5, "out": 5}, None),
        ({"in": 2, "out": 5}, {"in": 5, "out": 10}, {"in": 5, "out": 10}, None),
        ({"in": 2, "out": 5}, {"5", "4"}, None, TypeCheckError),
        (None, {"in": 5}, {"in": 5}, None),
    ],
)
def test_device_update_user_parameter(
    device_obj: DeviceBaseWithConfig,
    user_param: dict[str, int] | None,
    val: dict[str, int] | set[str],
    out: dict[str, int] | None,
    raised_error: None | TypeCheckError,
):
    device_obj._config["userParameter"] = user_param
    with mock.patch.object(device_obj.parent.config_helper, "send_config_request") as config_req:
        if raised_error is None:
            device_obj.update_user_parameter(val)
            config_req.assert_called_once_with(
                action="update", config={device_obj.name: {"userParameter": out}}
            )
        else:
            with pytest.raises(raised_error):
                device_obj.update_user_parameter(val)


def test_status_wait():
    connector = mock.MagicMock()

    status = Status(connector, "test_rid")

    with pytest.raises(TimeoutError):
        status.wait(0.1)
    assert status.done is False
    status._on_status_update(
        {
            "data": messages.DeviceReqStatusMessage(
                device="test_device", success=True, request_id="test_rid"
            )
        }
    )
    status.wait()


def test_status_done_flag():
    connector = mock.MagicMock()
    status = Status(connector, "test_rid")

    assert status.done is False

    status._on_status_update(
        {
            "data": messages.DeviceReqStatusMessage(
                device="test_device", success=True, request_id="test_rid"
            )
        }
    )

    assert status.done is True


@pytest.fixture
def device_w_tags(dev_w_config: Callable[..., DeviceBaseWithConfig]):
    yield dev_w_config({"deviceTags": {"tag1", "tag2"}})


@pytest.mark.parametrize(
    ["method", "args", "result"],
    [
        ("set_device_tags", {"tag3", "tag4"}, {"tag3", "tag4"}),
        ("set_device_tags", ["tag3", "tag3", "tag3", "tag4"], {"tag3", "tag4"}),
        ("add_device_tag", "tag3", {"tag1", "tag2", "tag3"}),
        ("add_device_tag", "tag1", {"tag1", "tag2"}),
        ("remove_device_tag", "tag1", {"tag2"}),
    ],
)
def test_set_device_tags(device_w_tags, method, args, result):
    getattr(device_w_tags, method)(args)
    assert device_w_tags.get_device_tags() == result


def test_device_wm(device_w_tags):
    with mock.patch.object(DeviceContainer, "wm") as mock_wm:
        _ = device_w_tags.wm
        mock_wm.assert_called_once_with(device_w_tags.name)


@pytest.mark.parametrize(
    ["config", "attr", "value"],
    [
        ({"description": "test description"}, "description", "test description"),
        ({}, "description", ""),
        ({"onFailure": "buffer"}, "on_failure", "buffer"),
        ({"readoutPriority": "baseline"}, "readout_priority", "baseline"),
        ({"read_only": False}, "read_only", False),
    ],
)
def test_properties(dev_w_config: Callable[..., DeviceBaseWithConfig], config, attr, value):
    assert getattr(dev_w_config(config), attr) == value


@pytest.mark.parametrize(
    ["config", "method", "value"],
    [({"deviceTags": {"tag1", "tag2"}}, "get_device_tags", {"tag1", "tag2"})],
)
def test_methods(dev_w_config: Callable[..., DeviceBaseWithConfig], config, method, value):
    assert getattr(dev_w_config(config), method)() == value


def test_existing_signal_attributes_cannot_be_overwritten(dev: Any):
    with mock.patch.object(dev.samx.root.parent, "_allow_override", False):
        with pytest.raises(
            AttributeError,
            match=r"Use 'readback\.set\(\.\.\.\)' or 'readback\.put\(\.\.\.\)' instead",
        ):
            dev.samx.readback = 5


def test_existing_subdevice_attributes_cannot_be_overwritten(dev: Any):
    with mock.patch.object(dev.dyn_signals.root.parent, "_allow_override", False):
        with pytest.raises(AttributeError, match="Cannot overwrite 'messages'"):
            dev.dyn_signals.messages = "shadowed"


def test_existing_methods_cannot_be_overwritten(dev: Any):
    with mock.patch.object(dev.samx.root.parent, "_allow_override", False):
        with pytest.raises(AttributeError, match="Cannot overwrite 'read'"):
            dev.samx.read = "shadowed"


def test_new_public_attributes_can_still_be_assigned(dev: Any):
    dev.samx.user_label = "sample motor"
    assert dev.samx.user_label == "sample motor"


@pytest.mark.parametrize(
    ["config", "attr", "value", "result"],
    [
        ({"readoutPriority": "baseline"}, "readout_priority", "monitored", "monitored"),
        ({"onFailure": "buffer"}, "on_failure", "retry", "retry"),
        ({"read_only": False}, "read_only", True, True),
    ],
)
def test_properties_assign(
    device_obj: DeviceBaseWithConfig, apply_config_update, config, attr, value, result
):
    set_device_config(device_obj, device_obj._config | config)
    with mock.patch.object(
        device_obj.parent.config_helper, "send_config_request", side_effect=apply_config_update
    ) as config_req:
        setattr(device_obj, attr, value)
        assert getattr(device_obj, attr) == result
        config_req.assert_called_once()


@pytest.fixture
def dev_container(dm_with_override):
    (devs := DeviceContainer())["test"] = Device(
        name="test", config=BASIC_CONFIG, parent=dm_with_override
    )
    return devs


def test_device_container_wm(dev_container, capsys):
    with mock.patch.object(dev_container.test, "read", return_value={"test": {"value": 1}}) as read:
        dev_container.wm("test")
        dev_container.wm("tes*")
        captured = capsys.readouterr()
        assert "test" in captured.out
        assert "1.0000" in captured.out


def test_device_container_wm_raises_for_missing_device(dev_container):
    with pytest.raises(DeviceConfigError, match="Device missing does not exist\\."):
        dev_container.wm("missing")


def test_device_container_getattr_raises_for_missing_single_underscore_device(dev_container):
    with pytest.raises(DeviceConfigError, match="Device _something does not exist\\."):
        dev_container._something


def test_device_container_wm_raises_for_unmatched_glob(dev_container):
    with pytest.raises(DeviceConfigError, match="No devices match pattern miss\\*\\."):
        dev_container.wm("miss*")


def test_device_container_wm_supports_all_wildcard(dev_container, dm_with_override, capsys):
    dev_container["other"] = Device(name="other", config=BASIC_CONFIG, parent=dm_with_override)
    with (
        mock.patch.object(dev_container.test, "read", return_value={"test": {"value": 1}}),
        mock.patch.object(dev_container.other, "read", return_value={"other": {"value": 2}}),
    ):
        dev_container.wm("*")
        captured = capsys.readouterr()
        assert "test" in captured.out
        assert "other" in captured.out
        assert "1.0000" in captured.out
        assert "2.0000" in captured.out


def test_device_container_wm_uses_glob_matching(dev_container, dm_with_override, capsys):
    dev_container["samy"] = Device(name="samy", config=BASIC_CONFIG, parent=dm_with_override)
    dev_container["samytb"] = Device(name="samytb", config=BASIC_CONFIG, parent=dm_with_override)
    with (
        mock.patch.object(dev_container.samy, "read", return_value={"samy": {"value": 1}}),
        mock.patch.object(dev_container.samytb, "read", return_value={"samytb": {"value": 2}}),
    ):
        dev_container.wm("s*?y")
        captured = capsys.readouterr()
        assert "samy" in captured.out
        assert "samytb" not in captured.out


def test_device_container_wm_read_contains_None(dev_container, capsys):
    with mock.patch.object(
        dev_container.test, "read", return_value={"test": {"value": None}}
    ) as read:
        dev_container.wm("test")
        captured = capsys.readouterr()
        assert "test" in captured.out
        assert "N/A" in captured.out


def test_device_container_position_rows(dev_container):
    with (
        mock.patch.object(
            dev_container.test,
            "read",
            return_value={"test": {"value": 1}, "test_setpoint": {"value": 2}},
        ),
        mock.patch.object(AdjustableMixin, "limits", new_callable=mock.PropertyMock) as limits,
    ):
        limits.return_value = []
        assert dev_container._position_rows("test") == [
            {"name": "test", "readback": "1.0000", "setpoint": "2.0000", "limits": "[]"}
        ]


@pytest.mark.parametrize(
    "reading",
    [
        {"test": {"value": 1}, "test_setpoint": {"value": 1}},
        {"test": {"value": 1}, "test_user_setpoint": {"value": 1}},
    ],
)
def test_device_container_wm_with_setpoint_names(dev_container, reading):
    with mock.patch.object(dev_container.test, "read", return_value=reading) as read:
        dev_container.wm("test")


@pytest.mark.parametrize("device_cls", [Device, Signal, Positioner])
def test_device_has_describe_method(
    device_cls: Device | Signal | Positioner, dev_container, dm_with_override
):
    dev_container["test"] = device_cls(name="test", config=BASIC_CONFIG, parent=dm_with_override)
    assert hasattr(dev_container.test, "describe")
    with mock.patch.object(dev_container.test, "_run_rpc_call") as mock_rpc:
        dev_container.test.describe()
        mock_rpc.assert_not_called()


@pytest.mark.parametrize("device_cls", [Device, Signal, Positioner])
def test_device_has_describe_configuration_method(
    device_cls: Device | Signal | Positioner, dm_with_override
):
    devs = DeviceContainer()
    devs["test"] = device_cls(name="test", config=BASIC_CONFIG, parent=dm_with_override)
    assert hasattr(devs.test, "describe_configuration")
    with mock.patch.object(devs.test, "_run_rpc_call") as mock_rpc:
        devs.test.describe_configuration()
        mock_rpc.assert_not_called()


def test_show_all(dm_with_override):
    # Create a mock Console object
    console = mock.MagicMock()
    parent = mock.MagicMock()
    parent.parent = dm_with_override

    # Create a DeviceContainer with some mock Devices
    devs = DeviceContainer()
    devs["dev1"] = DeviceBaseWithConfig(
        name="dev1",
        config={
            "description": "Device 1",
            "enabled": True,
            "readOnly": False,
            "deviceClass": "Class1",
            "readoutPriority": "monitored",
            "deviceTags": {"tag1", "tag2"},
        },
        parent=parent,
    )
    devs["dev2"] = DeviceBaseWithConfig(
        name="dev2",
        config={
            "description": "Device 2",
            "enabled": False,
            "readOnly": True,
            "deviceClass": "Class2",
            "readoutPriority": "baseline",
            "deviceTags": {"tag3", "tag4"},
        },
        parent=parent,
    )

    # Call show_all with the mock Console
    devs.show_all(console)

    # check that the device names were printed
    table = console.print.call_args[0][0]
    assert len(table.rows) == 2
    assert list(table.columns[0].cells) == ["dev1", "dev2"]
    # Check that Console.print was called with a Table containing the correct data
    console.print.assert_called_once()


@pytest.fixture()
def positioner_as_subdevice(dm_with_override):
    dm_with_override.connector = ConnectorMock("")
    dev = Device(name="test_device", config=BASIC_CONFIG, parent=dm_with_override)
    positioner = Positioner(name="positioner1", config=BASIC_CONFIG, parent=dev)
    return positioner


def test_limits_on_sub_device(positioner_as_subdevice):
    with mock.patch.object(positioner_as_subdevice.root.parent.connector, "get") as mock_get:
        mock_get.return_value = None
        assert positioner_as_subdevice.limits == [0, 0]
    with pytest.raises(NotImplementedOnSubdeviceError):
        positioner_as_subdevice.limits = [-10, 10]

    with pytest.raises(NotImplementedOnSubdeviceError):
        positioner_as_subdevice.low_limit = -10

    with pytest.raises(NotImplementedOnSubdeviceError):
        positioner_as_subdevice.high_limit = 10


def test_attribute_access_on_sub_device(positioner_as_subdevice):
    dev = positioner_as_subdevice

    # Read-only
    assert dev.read_only == False
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.read_only = True
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.read_only = False

    # Enabled
    assert dev.enabled == True
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.enabled = False
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.enabled = True

    # Readout priority
    assert dev.readout_priority == ReadoutPriority.MONITORED
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.readout_priority = ReadoutPriority.BASELINE
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.readout_priority = "monitored"

    # On failure
    assert dev.on_failure == OnFailure.RETRY
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.on_failure = OnFailure.RAISE
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.on_failure = "retry"

    # Software trigger
    assert dev.software_trigger is False
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.software_trigger = True
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.software_trigger = False

    # Device tags
    assert dev.get_device_tags() == set()
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.set_device_tags({"tag1", "tag2"})
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.add_device_tag("tag1")
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.remove_device_tag("tag1")

    # User parameter
    assert dev.user_parameter == {}
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.set_user_parameter({"param1": 1})
    with pytest.raises(NotImplementedOnSubdeviceError):
        dev.update_user_parameter({"param1": 1})


@pytest.fixture()
def adj():
    adj = AdjustableMixin()
    adj.root = adj
    adj.parent = mock.MagicMock()
    adj._update_config = mock.MagicMock()
    adj.name = "test_mixin"
    return adj


def test_adjustable_mixin_limits(adj):
    adj.root.parent.connector.get.return_value = messages.DeviceMessage(
        signals={"low": {"value": -12}, "high": {"value": 12}}, metadata={}
    )
    assert adj.limits == [-12, 12]


def test_adjustable_mixin_limits_missing(adj):
    adj.root.parent.connector.get.return_value = None
    assert adj.limits == [0, 0]


def test_adjustable_mixin_set_limits(adj):
    adj.limits = [-12, 12]
    adj._update_config.assert_called_once_with({"deviceConfig": {"limits": [-12, 12]}})


def test_adjustable_mixin_set_low_limit(adj):
    adj.root.parent.connector.get.return_value = messages.DeviceMessage(
        signals={"low": {"value": -12}, "high": {"value": 12}}, metadata={}
    )
    adj.low_limit = -20
    adj._update_config.assert_called_once_with({"deviceConfig": {"limits": [-20, 12]}})


def test_adjustable_mixin_set_high_limit(adj):
    adj.root.parent.connector.get.return_value = messages.DeviceMessage(
        signals={"low": {"value": -12}, "high": {"value": 12}}, metadata={}
    )
    adj.high_limit = 20
    adj._update_config.assert_called_once_with({"deviceConfig": {"limits": [-12, 20]}})


def test_computed_signal_set_compute_method(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)

    def my_compute_method():
        return "a + b"

    with mock.patch.object(comp_signal, "_update_config") as _update_config:
        comp_signal.set_compute_method(my_compute_method)
        _update_config.assert_called_once_with(
            {
                "deviceConfig": {
                    "compute_method": comp_signal._header
                    + '    def my_compute_method():\n        return "a + b"\n'
                }
            }
        )


def test_computed_signal_set_bound_method_raises_error(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)

    class MyClass:
        def my_method(self):
            return "a + b"

    my_instance = MyClass()

    with pytest.raises(ValueError) as excinfo:
        comp_signal.set_compute_method(my_instance.my_method)
    assert "bound method" in str(excinfo.value)


def test_computed_signal_set_lambda_raises_error(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)

    with pytest.raises(ValueError) as excinfo:
        comp_signal.set_compute_method(lambda: "a + b")
    assert "lambda function" in str(excinfo.value)


def test_computed_signal_show_all(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)
    comp_signal._config = {
        "deviceConfig": {
            "input_signals": ["a", "b"],
            "compute_method": "def compute():\n    return a + b\n",
        }
    }
    with mock.patch("rich.console.Console.print") as mock_print:
        comp_signal.show_all()
        table = mock_print.call_args[0][0]
        assert table.title == "comp_signal - ComputedSignal Information"
        assert [col.header for col in table.columns] == ["Property", "Value"]

        cells = []
        for column in table.columns:
            for cell in column.cells:
                cells.append(cell)

        assert cells == [
            "Compute Method",
            "Input Signals",
            "def compute():\n    return a + b",
            "a, b",
        ]


def test_computed_signal_set_signals(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)
    with mock.patch.object(comp_signal, "_update_config") as _update_config:
        comp_signal.set_input_signals(
            Signal(name="a", parent=dm_with_override), Signal(name="b", parent=dm_with_override)
        )
        _update_config.assert_called_once_with({"deviceConfig": {"input_signals": ["a", "b"]}})


def test_computed_signal_set_signals_raises_error(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)
    with pytest.raises(ValueError):
        comp_signal.set_input_signals("a", "b")


def test_computed_signal_set_signals_empty(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)
    with mock.patch.object(comp_signal, "_update_config") as _update_config:
        comp_signal.set_input_signals()
        _update_config.assert_called_once_with({"deviceConfig": {"input_signals": []}})


def test_computed_signal_raises_error_on_set_compute_method(dm_with_override):
    comp_signal = ComputedSignal(name="comp_signal", parent=dm_with_override)
    with pytest.raises(ValueError):
        comp_signal.set_compute_method("a + b")


def test_device_summary(dev: Any):
    """Test that the device summary method creates a table with the correct structure."""
    with mock.patch("rich.console.Console.print") as mock_print:
        dev.samx.summary()
        # verify that print was called with a Table object
        table = mock_print.call_args[0][0]
        assert table.title == "samx - Summary of Available Signals"
        assert [col.header for col in table.columns] == [
            "Name",
            "Data Name",
            "Kind",
            "Source",
            "Type",
            "Labels",
            "Description",
        ]


def test_device_summary_signal_grouping(dev: Any):
    """Test that signals are correctly grouped by kind in the summary table."""

    with mock.patch("rich.console.Console.print"):
        with mock.patch("rich.table.Table.add_row") as mock_add_row:
            dev.samx.summary()

            num_rows = mock_add_row.call_count
            assert num_rows == len(dev.samx._info["signals"]) + 3  # 3 extra rows for headers

            assert mock_add_row.call_args_list[0][0] == (
                "readback",
                "samx",
                "hinted",
                "SIM:samx",
                "integer",
                "",
                "readback doc string",
            )
            assert mock_add_row.call_args_list[1][0] == tuple()
            assert mock_add_row.call_args_list[2][0] == (
                "setpoint",
                "samx_setpoint",
                "normal",
                "SIM:samx_setpoint",
                "integer",
                "",
                "setpoint doc string",
            )
            devs = [row_call[0][0] for row_call in mock_add_row.call_args_list if row_call[0]]
            assert devs == [
                "readback",
                "setpoint",
                "motor_is_moving",
                "velocity",
                "acceleration",
                "high_limit_travel",
                "low_limit_travel",
                "unused",
            ]


def test_device_summary_empty_signals(dev: Any):
    """Test that summary handles devices with no signals."""
    # Create a device with no signals
    device = Device(name="empty_device", info={"signals": {}})

    with mock.patch("rich.console.Console.print") as mock_print:
        device.summary()
        table = mock_print.call_args[0][0]

        # Verify table is created but empty
        assert table.title == "empty_device - Summary of Available Signals"
        assert len([row for row in table.rows if row]) == 0


def test_device_summary_bec_signals(dm_with_devices):
    """Test that BEC signals are correctly included in the summary."""
    dev = dm_with_devices.devices
    with mock.patch("rich.console.Console.print") as mock_print:
        with mock.patch("rich.table.Table.add_row") as mock_add_row:
            dev.eiger.summary()
            mock_add_row.assert_has_calls(
                [
                    mock.call(
                        "preview",
                        "eiger_preview",
                        "hinted",
                        "BECMessageSignal:eiger_preview",
                        "DevicePreviewMessage",
                        "",
                        "",
                    )
                ]
            )
            assert mock_print.call_count == 1


def test_device_str(dm_with_devices):
    """Test that the device string representation includes the name and class."""
    dev = dm_with_devices.devices.eiger
    out = str(dev)
    assert "SimCamera(name=eiger, enabled=True)" == out


def test_device_repr_pretty_cycle(dm_with_devices):
    """Test that _repr_pretty_ uses simple representation when cycling."""
    dev = dm_with_devices.devices.eiger

    # Mock the pretty printer object
    class MockPrinter:
        def __init__(self):
            self.text_output = None

        def text(self, value):
            self.text_output = value

    p = MockPrinter()
    dev._repr_pretty_(p, cycle=True)

    assert p.text_output == "SimCamera(...)"


def test_device_repr_pretty_in_container(dm_with_devices):
    """Test that _repr_pretty_ uses simple representation when indented (in container)."""
    dev = dm_with_devices.devices.eiger

    # Mock the pretty printer object with indentation
    class MockPrinter:
        def __init__(self):
            self.text_output = None
            self.indentation = 1  # Simulate being in a container

        def text(self, value):
            self.text_output = value

    p = MockPrinter()
    dev._repr_pretty_(p, cycle=False)

    assert p.text_output == str(dev)


def test_device_repr_pretty_rich_format(dm_with_devices):
    """Test that _repr_pretty_ uses rich formatting when not cycling and not in container."""
    dev = dm_with_devices.devices.eiger

    # Mock the pretty printer object
    class MockPrinter:
        def __init__(self):
            self.text_output = None
            self.indentation = 0  # Not in a container

        def text(self, value):
            self.text_output = value

    with mock.patch.object(
        dev, "read", return_value={"eiger": {"value": 1, "timestamp": 1701105880.1711318}}
    ):
        p = MockPrinter()
        dev._repr_pretty_(p, cycle=False)

        # Check that we got rich formatted output (contains ANSI codes or table structure)
        assert p.text_output is not None
        assert (
            "SimCamera: eiger" in p.text_output or "[3m" in p.text_output
        )  # Rich formatting present


def test_device_compile_rich_str_with_values(dm_with_devices):
    """Test that _compile_rich_str creates output with current values."""
    import numpy as np

    dev = dm_with_devices.devices.eiger

    with mock.patch.object(
        dev,
        "read",
        return_value={
            "eiger": {"value": 5.0, "timestamp": 1701105880.1711318},
            "eiger_array": {"value": np.array([1, 2, 3, 4, 5]), "timestamp": 1701105880.1711318},
        },
    ):
        result = dev._compile_rich_str(dev)

        assert result is not None
        assert "Current Values" in result
        assert "eiger" in result
        assert "5.0" in result or "5" in result
        # Check numpy array formatting
        assert "shape=" in result


def test_device_compile_rich_str_with_config_signals(dev):
    """Test that _compile_rich_str includes config signals section."""
    # Mock device with config signals
    # Note: Only signals defined in _info with kind_str == "config" will be shown
    with mock.patch.object(dev.samx.parent, "get_device_config_cached") as mock_config:
        mock_config.return_value = {
            "samx": {"deviceConfig": {"velocity": 10.5, "acceleration": 5.0}}
        }

        with mock.patch.object(
            dev.samx, "read", return_value={"samx": {"value": 5.0, "timestamp": 1701105880.1711318}}
        ):
            result = dev.samx._compile_rich_str(dev.samx)

            assert result is not None
            assert "Config Signals" in result
            # velocity and acceleration are config signals in the samx device info
            assert "velocity" in result
            assert "10.5" in result


def test_rpc_call_without_client_raises(dm_with_devices):
    """Test that calling an RPC method without a client raises an error."""
    dev = dm_with_devices.devices.eiger
    dev.parent.parent = None  # Remove reference to DeviceManagerBase

    with pytest.raises(RPCError, match="RPC calls can only be made from a BECClient instance"):
        dev.read(cached=False)


def test_rpc_call_without_alarm_handler_raises(dev):
    """Test that calling an RPC method without an alarm handler raises an error."""
    import builtins

    original_isinstance = builtins.isinstance

    def isinstance_side_effect(obj, classinfo):
        """Side effect function to mock isinstance checks and identify BECClient instances."""
        if classinfo is BECClient:
            return True
        return original_isinstance(obj, classinfo)

    with mock.patch.object(dev.samx.root.parent.parent, "alarm_handler", None):
        with mock.patch("bec_lib.device.isinstance", side_effect=isinstance_side_effect):
            with pytest.raises(
                RPCError, match="RPC calls require an alarm handler to be set in the BECClient"
            ):
                dev.samx.read(cached=False)
