import threading
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest

from bec_lib import messages
from bec_lib.connector import MessageObject
from bec_lib.endpoints import MessageEndpoints
from bec_lib.service_config import ServiceConfig
from bec_lib.tests.utils import ConnectorMock
from bec_server.scan_bundler import ScanBundler

# pylint: disable=missing-function-docstring
# pylint: disable=protected-access


@pytest.fixture()
def dummy_signal_data():
    return {
        "samx": {"value": 0.51, "timestamp": 1234.56},
        "samx_setpoint": {"value": 0.51, "timestamp": 1234.56},
    }


@pytest.fixture()
def dummy_device_data_message(dummy_signal_data):
    return messages.DeviceMessage(
        signals=dummy_signal_data, metadata={"scan_id": "scan_id", "readout_priority": "monitored"}
    )


@pytest.mark.parametrize("subscription", ["device_read", "scan_status"])
def test_init_handles_immediate_subscription_callbacks(dm_with_devices, subscription):
    scan_id = "already-running-scan"
    status = messages.ScanStatusMessage(
        scan_id=scan_id,
        status="open",
        info={
            "scan_type": "software_triggered",
            "readout_priority": {"monitored": ["samx"]},
            "monitor_sync": "bec",
        },
    )
    reading = messages.DeviceMessage(
        signals={"samx": {"value": 1}},
        metadata={"scan_id": scan_id, "point_id": 0, "readout_priority": "monitored"},
    )
    delivered = []

    def register(connector, topics=None, patterns=None, cb=None, **_kwargs):
        if subscription == "device_read" and patterns == MessageEndpoints.device_read("*"):
            connector._get_buffer[MessageEndpoints.public_scan_info(scan_id).endpoint] = status
            cb(MessageObject(MessageEndpoints.device_read("samx").endpoint, reading))
            # The worker must be able to finish before registration returns.
            for future in cb.__self__.executor_tasks:
                future.result(timeout=5)
            delivered.append(subscription)
        elif subscription == "scan_status" and topics == MessageEndpoints.scan_status():
            cb(MessageObject(topics.endpoint, status))
            delivered.append(subscription)

    bundler = ScanBundler.__new__(ScanBundler)
    with (
        mock.patch.object(ConnectorMock, "register", new=register),
        mock.patch.object(
            ScanBundler,
            "_start_device_manager",
            new=lambda self: setattr(self, "device_manager", dm_with_devices),
        ),
        mock.patch.object(ScanBundler, "_start_update_service_info"),
        mock.patch.object(ScanBundler, "_start_metrics_emitter"),
    ):
        try:
            bundler.__init__(ServiceConfig(redis={"host": "dummy", "port": 6379}), ConnectorMock)
            assert delivered == [subscription]
            assert bundler.sync_storage[scan_id]["info"] == status.info
            assert scan_id in bundler.storage_initialized
            if subscription == "device_read":
                assert bundler.device_storage["samx"] == reading.signals
        finally:
            if hasattr(bundler, "executor"):
                bundler.shutdown()
            else:
                bundler.connector.shutdown()


def test_device_read_callback(scan_bundler_mock, dummy_signal_data):
    dev_msg = messages.DeviceMessage(
        signals=dummy_signal_data, metadata={"scan_id": "laksjd", "readout_priority": "monitored"}
    )
    msg = MessageObject(MessageEndpoints.device_read("samx").endpoint, dev_msg)

    with mock.patch.object(scan_bundler_mock, "_add_device_to_storage") as add_dev:
        scan_bundler_mock._device_read_callback(msg)
        add_dev.assert_called_once_with([dev_msg], "samx")


@pytest.mark.parametrize(
    "scan_id,storageID,scan_msg",
    [
        ("adlk-jalskdj", None, None),
        (
            "adlk-jalskdjs",
            "adlk-jalskdjs",
            messages.ScanStatusMessage(
                scan_id="adlk-jalskdjs",
                status="open",
                info={
                    "readout_priority": {"monitored": ["samx"], "baseline": [], "on_request": []},
                    "queue_id": "my-queue-ID",
                    "scan_number": 5,
                    "scan_type": "step",
                },
            ),
        ),
        (
            "adlk-jalskdjs",
            "",
            messages.ScanStatusMessage(
                scan_id="adlk-jalskdjs",
                status="open",
                info={
                    "readout_priority": {"monitored": ["samx"], "baseline": [], "on_request": []},
                    "queue_id": "my-queue-ID",
                    "scan_number": 5,
                    "scan_type": "step",
                },
            ),
        ),
    ],
)
def test_wait_for_scan_id(scan_bundler_mock, scan_id, storageID, scan_msg):
    sb = scan_bundler_mock
    sb.storage_initialized.add(storageID)
    with mock.patch.object(sb.connector, "get", return_value=scan_msg) as get_scan_msgs:
        if not storageID and not scan_msg:
            with pytest.raises(TimeoutError):
                sb._wait_for_scan_id(scan_id, 1)
            return
        sb._wait_for_scan_id(scan_id)


def test_add_device_to_storage_returns_without_scan_id(scan_bundler_mock, dummy_signal_data):
    msg = messages.DeviceMessage(
        signals=dummy_signal_data, metadata={"readout_priority": "monitored"}
    )
    sb = scan_bundler_mock
    sb._add_device_to_storage([msg], "samx", timeout_time=1)
    assert "samx" not in sb.device_storage


def test_add_device_to_storage_returns_without_signal(scan_bundler_mock):
    msg = messages.DeviceMessage(
        signals={}, metadata={"scan_id": "scan_id", "readout_priority": "monitored"}
    )
    sb = scan_bundler_mock
    sb._add_device_to_storage([msg], "samx", timeout_time=1)
    assert "samx" not in sb.device_storage


def test_add_device_to_storage_returns_on_timeout(scan_bundler_mock, dummy_signal_data):
    msg = messages.DeviceMessage(
        signals=dummy_signal_data, metadata={"scan_id": "scan_id", "readout_priority": "monitored"}
    )
    sb = scan_bundler_mock
    sb._add_device_to_storage([msg], "samx", timeout_time=1)
    assert "samx" not in sb.device_storage


@pytest.mark.parametrize("scan_status", ["aborted", "closed"])
def test_add_device_to_storage_returns_without_scan_info(
    scan_bundler_mock, scan_status, dummy_signal_data
):
    msg = messages.DeviceMessage(
        signals=dummy_signal_data, metadata={"scan_id": "scan_id", "readout_priority": "monitored"}
    )
    sb = scan_bundler_mock
    sb.sync_storage["scan_id"] = {"info": {}}
    sb.sync_storage["scan_id"]["status"] = scan_status
    sb._add_device_to_storage([msg], "samx", timeout_time=1)
    assert "samx" not in sb.device_storage


@pytest.mark.parametrize(
    "msg,scan_type",
    [
        ("dummy_device_data_message", "step"),
        ("dummy_device_data_message", "fly"),
        ("dummy_device_data_message", "wrong"),
    ],
)
def test_add_device_to_storage_primary(scan_bundler_mock, msg, scan_type, request):
    msg = request.getfixturevalue(msg)
    sb = scan_bundler_mock
    sb.sync_storage["scan_id"] = {"info": {"scan_type": scan_type, "monitor_sync": "bec"}}
    sb.sync_storage["scan_id"]["status"] = "open"
    sb.monitored_devices["scan_id"] = {"devices": [sb.device_manager.devices.samx]}
    sb.storage_initialized.add("scan_id")
    if scan_type == "step":
        with mock.patch.object(sb, "_step_scan_update") as step_update:
            sb._add_device_to_storage([msg], "samx", timeout_time=1)
            step_update.assert_called_once_with(
                "scan_id", "samx", msg.content["signals"], msg.metadata
            )
        return
    if scan_type == "fly":
        with mock.patch.object(sb, "_fly_scan_update") as fly_update:
            sb._add_device_to_storage([msg], "samx", timeout_time=1)
            fly_update.assert_called_once_with(
                "scan_id", "samx", msg.content["signals"], msg.metadata
            )
        return
    with pytest.raises(RuntimeError):
        sb._add_device_to_storage([msg], "samx", timeout_time=1)


@pytest.mark.parametrize(
    "msg,scan_type",
    [
        (
            messages.DeviceMessage(
                signals={
                    "samx": {"value": 0.51},
                    "setpoint": {"value": 0.5},
                    "motor_is_moving": {"value": 0},
                },
                metadata={"scan_id": "scan_id"},
            ),
            "fly",
        ),
        (
            messages.DeviceMessage(
                signals={
                    "flyer": {"value": 0.51},
                    "flyer_setpoint": {"value": 0.5},
                    "flyer_motor_is_moving": {"value": 0},
                },
                metadata={"scan_id": "scan_id"},
            ),
            "fly",
        ),
    ],
)
def test_add_device_to_storage_primary_flyer(scan_bundler_mock, msg, scan_type):
    sb = scan_bundler_mock
    sb.sync_storage["scan_id"] = {"info": {"scan_type": scan_type, "monitor_sync": "flyer"}}
    sb.sync_storage["scan_id"]["status"] = "open"
    sb.storage_initialized.add("scan_id")
    sb.monitored_devices["scan_id"] = {"devices": [sb.device_manager.devices.samx], "point_id": {}}
    sb.readout_priority["scan_id"] = {
        "monitored": [],
        "baseline": [],
        "on_request": [],
        "triggering_master": "flyer",
    }
    with mock.patch.object(sb, "_fly_scan_update") as fly_update:
        sb._add_device_to_storage([msg], "samx", timeout_time=1)
        fly_update.assert_called_once_with("scan_id", "samx", msg.content["signals"], msg.metadata)
    return


@pytest.mark.parametrize(
    "msg,scan_type",
    [
        (
            messages.DeviceMessage(
                signals={
                    "samx": {"value": 0.51},
                    "setpoint": {"value": 0.5},
                    "motor_is_moving": {"value": 0},
                },
                metadata={"scan_id": "scan_id", "readout_priority": "baseline"},
            ),
            "step",
        )
    ],
)
def test_add_device_to_storage_baseline(scan_bundler_mock, msg, scan_type):
    sb = scan_bundler_mock
    sb.sync_storage["scan_id"] = {"info": {"scan_type": scan_type, "monitor_sync": "bec"}}
    sb.sync_storage["scan_id"]["status"] = "open"
    sb.monitored_devices["scan_id"] = {"devices": []}
    sb.storage_initialized.add("scan_id")
    with mock.patch.object(sb, "_baseline_update") as step_update:
        sb._add_device_to_storage([msg], "samx", timeout_time=1)
        step_update.assert_called_once_with("scan_id", "samx", msg.content["signals"])


@pytest.mark.parametrize(
    "scan_msg",
    [
        messages.ScanStatusMessage(
            scan_id="6ff7a89a-79e5-43ad-828b-c1e1aeed5803",
            status="closed",
            info={
                "readout_priority": "monitored",
                "DIID": 4,
                "RID": "a53538b4-79f3-4132-91b5-d044e438f460",
                "scan_id": "3ea07f69-b0ee-44fa-8451-b85824a37397",
                "queue_id": "84e5bc19-e2fc-4b03-b706-004420322813",
                "primary": ["samx", "samy"],
                "num_points": 143,
            },
        )
    ],
)
def test_scan_status_callback(scan_bundler_mock, scan_msg):
    sb = scan_bundler_mock
    msg = MessageObject("", scan_msg)

    with mock.patch.object(sb, "handle_scan_status_message") as handle_scan_status_message_mock:
        sb._scan_status_callback(msg)
        handle_scan_status_message_mock.assert_called_once_with(scan_msg)


@pytest.mark.parametrize(
    "scan_msg, sync_storage",
    [
        [
            messages.ScanStatusMessage(
                scan_id="6ff7a89a-79e5-43ad-828b-c1e1aeed5803",
                status="closed",
                info={
                    "readout_priority": "monitored",
                    "DIID": 4,
                    "RID": "a53538b4-79f3-4132-91b5-d044e438f460",
                    "scan_id": "3ea07f69-b0ee-44fa-8451-b85824a37397",
                    "queue_id": "84e5bc19-e2fc-4b03-b706-004420322813",
                    "primary": ["samx", "samy"],
                    "num_points": 143,
                },
            ),
            {},
        ],
        [
            messages.ScanStatusMessage(
                scan_id="6ff7a89a-79e5-43ad-828b-c1e1aeed5803",
                status="open",
                info={
                    "readout_priority": "monitored",
                    "DIID": 4,
                    "RID": "a53538b4-79f3-4132-91b5-d044e438f460",
                    "scan_id": "3ea07f69-b0ee-44fa-8451-b85824a37397",
                    "queue_id": "84e5bc19-e2fc-4b03-b706-004420322813",
                    "primary": ["samx", "samy"],
                    "num_points": 143,
                },
            ),
            {"6ff7a89a-79e5-43ad-828b-c1e1aeed5803": {"status": "open"}},
        ],
    ],
)
def test_handle_scan_status_message(scan_bundler_mock, scan_msg, sync_storage):
    sb = scan_bundler_mock
    scan_id = scan_msg.content["scan_id"]
    sb.sync_storage = sync_storage

    with mock.patch.object(sb, "cleanup_storage") as cleanup_storage_mock:
        with mock.patch.object(sb, "_initialize_scan_container") as init_mock:
            with mock.patch.object(sb, "_scan_status_modification") as status_mock:
                sb.handle_scan_status_message(scan_msg)
                if scan_id not in sb.sync_storage:
                    init_mock.assert_called_once_with(scan_msg)
                    assert scan_id in sb.scan_id_history
                else:
                    init_mock.assert_not_called()

                if scan_msg.content.get("status") != "open":
                    status_mock.assert_called_once_with(scan_msg)
                else:
                    status_mock.assert_not_called()


def test_status_modification(scan_bundler_mock):
    scan_id = "test_scan_id"
    scan_bundler_mock.sync_storage[scan_id] = {"status": "open"}
    msg = messages.ScanStatusMessage(
        scan_id=scan_id,
        status="closed",
        info={
            "primary": ["samx"],
            "queue_id": "my-queue-ID",
            "scan_number": 5,
            "scan_type": "step",
        },
    )
    scan_bundler_mock._scan_status_modification(msg)
    assert scan_bundler_mock.sync_storage[scan_id]["status"] == "closed"

    scan_id = "scan_id_not_available"
    msg = messages.ScanStatusMessage(
        scan_id=scan_id,
        status="closed",
        info={
            "primary": ["samx"],
            "queue_id": "my-queue-ID",
            "scan_number": 5,
            "scan_type": "step",
        },
    )
    scan_bundler_mock._scan_status_modification(msg)
    assert scan_bundler_mock.sync_storage[scan_id]["info"] == {}


def test_scan_status_initialization_is_atomic(scan_bundler_mock):
    sb = scan_bundler_mock
    scan_id = "fast-scan"
    msg = messages.ScanStatusMessage(
        scan_id=scan_id, status="closed", info={"readout_priority": {}}
    )
    initialized = threading.Event()
    release_initializer = threading.Event()
    callback_started = threading.Event()
    cleanup_during_initialization = threading.Event()
    initialize = sb._initialize_scan_container
    cleanup = sb.cleanup_storage

    def initialize_and_pause(status):
        initialize(status)
        initialized.set()
        assert release_initializer.wait(timeout=5)

    def observe_cleanup():
        if initialized.is_set() and not release_initializer.is_set():
            cleanup_during_initialization.set()
        cleanup()

    def deliver_open_callback():
        callback_started.set()
        sb._scan_status_callback(MessageObject("", msg.model_copy(update={"status": "open"})))

    with (
        mock.patch.object(sb, "_initialize_scan_container", side_effect=initialize_and_pause),
        mock.patch.object(sb, "cleanup_storage", side_effect=observe_cleanup),
        mock.patch.object(sb, "run_emitter"),
        ThreadPoolExecutor(max_workers=2) as executor,
    ):
        snapshot = executor.submit(sb.handle_scan_status_message, msg)
        callback = None
        try:
            assert initialized.wait(timeout=5)
            callback = executor.submit(deliver_open_callback)
            assert callback_started.wait(timeout=5)
            raced = cleanup_during_initialization.wait(timeout=0.2)
        finally:
            release_initializer.set()
            snapshot.result(timeout=5)
            if callback is not None:
                callback.result(timeout=5)

    assert not raced, "cleanup ran before initialization registered the scan in history"
    assert scan_id in sb.scan_id_history
    assert scan_id in sb.storage_initialized
    assert sb.sync_storage[scan_id]["status"] == "closed"


@pytest.mark.parametrize("status", ["closed", "aborted", "halted", "user_completed"])
def test_late_open_does_not_reopen_finished_scan(scan_bundler_mock, status):
    sb = scan_bundler_mock
    scan_id = "fast-scan"
    msg = messages.ScanStatusMessage(
        scan_id=scan_id,
        status=status,
        info={"readout_priority": {}, "scan_type": "software_triggered", "monitor_sync": "bec"},
    )
    devices = sb.device_manager.devices
    with (
        mock.patch.object(type(devices), "monitored_devices", return_value=[devices.samx]),
        mock.patch.object(type(devices), "baseline_devices", return_value=[devices.samy]),
        mock.patch.object(sb, "run_emitter") as emit,
    ):
        sb.handle_scan_status_message(msg)
        sb._scan_status_callback(MessageObject("", msg.model_copy(update={"status": "open"})))
        assert sb.sync_storage[scan_id]["status"] == status
        assert [
            call for call in emit.call_args_list if call.args[0] == "on_scan_status_update"
        ] == [mock.call("on_scan_status_update", msg)]

        # Reads can still arrive after the terminal snapshot and delayed open event.
        for device, priority in [("samx", "monitored"), ("samy", "baseline")]:
            reading = messages.DeviceMessage(
                signals={device: {"value": 1}},
                metadata={"scan_id": scan_id, "point_id": 0, "readout_priority": priority},
            )
            sb._add_device_to_storage([reading], device)

        emit.assert_any_call("on_scan_point_emit", scan_id, 0)
        emit.assert_any_call("on_baseline_emit", scan_id)
        assert sb.sync_storage[scan_id][0] == {"samx": {"samx": {"value": 1}}}
        assert sb.sync_storage[scan_id]["baseline"] == {"samy": {"samy": {"value": 1}}}


@pytest.mark.parametrize(
    "scan_msg",
    [
        messages.ScanStatusMessage(
            scan_id="6ff7a89a-79e5-43ad-828b-c1e1aeed5803",
            status="closed",
            info={
                "DIID": 4,
                "RID": "a53538b4-79f3-4132-91b5-d044e438f460",
                "scan_id": "3ea07f69-b0ee-44fa-8451-b85824a37397",
                "queue_id": "84e5bc19-e2fc-4b03-b706-004420322813",
                "scan_number": 5,
                "readout_priority": {
                    "monitored": ["samx", "samy"],
                    "baseline": [],
                    "on_request": [],
                },
                "num_points": 143,
            },
        ),
        messages.ScanStatusMessage(
            scan_id="6ff7a89a-79e5-43ad-828b-c1e1aeed5803",
            status="open",
            info={
                "DIID": 4,
                "RID": "a53538b4-79f3-4132-91b5-d044e438f460",
                "scan_id": "3ea07f69-b0ee-44fa-8451-b85824a37397",
                "queue_id": "84e5bc19-e2fc-4b03-b706-004420322813",
                "scan_number": 5,
                "readout_priority": {
                    "monitored": ["samx", "samy", "eyex", "bpm3a"],
                    "baseline": [],
                    "on_request": [],
                },
                "num_points": 143,
            },
        ),
    ],
)
def test_initialize_scan_container(scan_bundler_mock, scan_msg):
    sb = scan_bundler_mock
    scan_id = scan_msg.content["scan_id"]
    scan_info = scan_msg.content["info"]
    readout_priority = scan_info["readout_priority"]
    bl_devs = sb.device_manager.devices.baseline_devices(readout_priority=readout_priority)

    with mock.patch.object(sb, "run_emitter") as emitter_mock:
        sb._initialize_scan_container(scan_msg)

        if scan_msg.content.get("status") != "open":
            return
        assert sb.sync_storage[scan_id] == {"info": scan_info, "status": "open", "sent": set()}
        assert sb.monitored_devices[scan_id] == {
            "devices": sb.device_manager.devices.monitored_devices(
                readout_priority=readout_priority
            ),
            "point_id": {},
        }
        assert "eyex" not in [dev.name for dev in bl_devs]
        assert sb.baseline_devices[scan_id] == {
            "devices": bl_devs,
            "done": {dev.name: False for dev in bl_devs},
        }

        assert scan_id in sb.storage_initialized
        emitter_mock.assert_called_once_with("on_init", scan_id)


@pytest.mark.parametrize(
    "scan_msg, point_id, primary",
    [
        [
            messages.DeviceMessage(
                signals={"samx": {"value": 0.51, "timestamp": 1234.56}},
                metadata={
                    "scan_id": "adlk-jalskdja",
                    "readout_priority": "monitored",
                    "point_id": 23,
                },
            ),
            23,
            True,
        ],
        [
            messages.DeviceMessage(
                signals={"samx": {"value": 0.51, "timestamp": 1234.56}},
                metadata={
                    "scan_id": "adlk-jalskdjb",
                    "readout_priority": "monitored",
                    "point_id": 23,
                },
            ),
            23,
            False,
        ],
        [
            messages.DeviceMessage(
                signals={"samx": {"value": 0.51, "timestamp": 1234.56}},
                metadata={"scan_id": "adlk-jalskdjc", "readout_priority": "monitored"},
            ),
            23,
            False,
        ],
    ],
)
def test_step_scan_update(scan_bundler_mock, scan_msg, point_id, primary):
    sb = scan_bundler_mock

    metadata = scan_msg.metadata
    scan_id = metadata.get("scan_id")
    device = "samx"
    signal = scan_msg.content.get("signals")
    sb.sync_storage[scan_id] = {"info": {}, "status": "open", "sent": set()}
    scan_motors = list(set(sb.device_manager.devices[m] for m in ["samx", "samy"]))

    monitored_devices = sb.monitored_devices[scan_id] = {
        "devices": sb.device_manager.devices.monitored_devices(scan_motors),
        "point_id": {},
    }

    dev = {device: signal}
    if primary:
        monitored_devices["point_id"][point_id] = {
            dev.name: True for dev in monitored_devices["devices"]
        }

    with mock.patch.object(sb, "_update_monitor_signals") as update_mock:
        with mock.patch.object(sb, "_send_scan_point") as send_mock:
            sb._step_scan_update(scan_id, device, signal, metadata)

            if "point_id" not in metadata:
                assert sb.sync_storage[scan_id] == {"info": {}, "status": "open", "sent": set()}
                return

            assert sb.sync_storage[scan_id][point_id] == {
                **sb.sync_storage[scan_id].get(point_id, {}),
                **dev,
            }

            assert monitored_devices["point_id"][point_id][device] == True

            if primary:
                update_mock.assert_called_once()
                send_mock.assert_called_once()

            else:
                pd_test = {dev.name: False for dev in monitored_devices["devices"]}
                pd_test["samx"] = True
                assert monitored_devices["point_id"][point_id] == pd_test


@pytest.mark.parametrize(
    "scan_id,storage,remove",
    [
        ("lkasjd", {"status": "open"}, False),
        ("alskjd", {"status": "closed"}, True),
        ("poiflkj", {"status": "aborted"}, True),
    ],
)
def test_cleanup_storage(scan_bundler_mock, scan_id, storage, remove):
    sb = scan_bundler_mock
    sb.sync_storage[scan_id] = storage
    sb.storage_initialized.add(scan_id)
    with mock.patch.object(sb, "run_emitter") as emitter:
        sb.cleanup_storage()
        if remove:
            emitter.assert_called_once_with("on_cleanup", scan_id)
            assert scan_id not in sb.storage_initialized
        else:
            emitter.assert_not_called()
            assert scan_id in sb.storage_initialized


@pytest.mark.parametrize("scan_id,point_id,sent", [("lkasjd", 1, True), ("alskjd", 2, False)])
def test_send_scan_point(scan_bundler_mock, scan_id, point_id, sent):
    sb = scan_bundler_mock
    sb.sync_storage[scan_id] = {"sent": set([1])}
    sb.sync_storage[scan_id][point_id] = {}
    with mock.patch.object(sb, "run_emitter") as emitter:
        with mock.patch("bec_server.scan_bundler.scan_bundler.logger") as logger:
            sb._send_scan_point(scan_id, point_id)
            emitter.assert_called_once_with("on_scan_point_emit", scan_id, point_id)
            if sent:
                logger.debug.assert_called_once()


def test_run_emitter(scan_bundler_mock):
    sb = scan_bundler_mock
    with mock.patch("bec_server.scan_bundler.scan_bundler.logger") as logger:
        sb.run_emitter("on_init", "jlaksjd", "jlkasjd")
        logger.error.assert_called()

    with mock.patch.object(sb._emitter[0], "on_init") as init:
        sb.run_emitter("on_init", "jlaksjd")
        init.assert_called_once_with("jlaksjd")


@pytest.mark.parametrize(
    "scan_id,device,signal,metadata",
    [
        ("scan_id-lkjd", "bpm4r", {"value": 5}, {"point_id": 2}),
        ("scan_id-lkjd", "bpm4r", {"value": 5}, {}),
    ],
)
def test_fly_scan_update(scan_bundler_mock, scan_id, device, signal, metadata):
    sb = scan_bundler_mock
    sb.sync_storage[scan_id] = {}
    with mock.patch.object(sb, "_update_monitor_signals") as update_signals:
        with mock.patch.object(sb, "_send_scan_point") as send_point:
            sb.sync_storage[scan_id]["info"] = {"monitor_sync": "flyer"}
            sb._fly_scan_update(scan_id, device, signal, metadata)
            point_id = metadata.get("point_id")
            if point_id:
                update_signals.assert_called_once_with(scan_id, point_id)
                send_point.assert_called_once_with(scan_id, point_id)


@pytest.mark.parametrize("scan_id,device,signal", [("scan_id-lkjd", "bpm4r", {"value": 5})])
def test_baseline_update(scan_bundler_mock, scan_id, device, signal):
    sb = scan_bundler_mock
    sb.baseline_devices[scan_id] = {"done": {device: False}}
    sb.sync_storage[scan_id] = {}
    sb.readout_priority[scan_id] = {}
    with mock.patch.object(sb, "run_emitter") as emitter:
        sb._baseline_update(scan_id, device, signal)
        emitter.assert_called_once_with("on_baseline_emit", scan_id)


def test_update_monitor_signals(scan_bundler_mock):
    scan_id = "ljlaskdj"
    point_id = 2
    sb = scan_bundler_mock
    sb.sync_storage[scan_id] = {"info": {"scan_type": "fly"}, point_id: {}}
    sb.monitored_devices[scan_id] = {
        "devices": sb.device_manager.devices.monitored_devices([]),
        "point_id": {},
    }
    num_devices = len(sb.device_manager.devices.monitored_devices([]))
    with mock.patch.object(
        sb, "_get_last_device_readback", return_value=[{"value": 400} for _ in range(num_devices)]
    ):
        sb._update_monitor_signals(scan_id, point_id)
        assert sb.sync_storage[scan_id][point_id]["bpm3a"] == {"value": 400}


def test_get_last_device_readback(scan_bundler_mock):
    sb = scan_bundler_mock
    dev_msg = messages.DeviceMessage(
        signals={
            "samx": {"value": 0.51},
            "setpoint": {"value": 0.5},
            "motor_is_moving": {"value": 0},
        },
        metadata={"scan_id": "laksjd", "readout_priority": "monitored"},
    )
    with mock.patch.object(sb, "connector") as connector_mock:
        connector_mock.execute_pipeline.return_value = [dev_msg]
        ret = sb._get_last_device_readback([sb.device_manager.devices.samx])
        assert connector_mock.get.mock_calls == [
            mock.call(MessageEndpoints.device_readback("samx"), connector_mock.pipeline())
        ]
        assert ret == [dev_msg.content["signals"]]
