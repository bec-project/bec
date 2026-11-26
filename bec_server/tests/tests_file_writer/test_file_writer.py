import datetime
from unittest import mock

import h5py
import numpy as np
import pytest
from test_file_writer_manager import file_writer_manager_mock

from bec_lib import messages, plugin_helper
from bec_lib.endpoints import MessageEndpoints
from bec_server.file_writer import HDF5FileWriter
from bec_server.file_writer.async_writer import AsyncWriter, WrittenAsyncSignal
from bec_server.file_writer.default_writer import DefaultFormat
from bec_server.file_writer.file_writer import (
    AdditionalScanMetadata,
    HDF5Storage,
    HDF5StorageWriter,
)
from bec_server.file_writer.file_writer_manager import ScanStorage


class PluginFormatForTest(DefaultFormat):
    def format(self) -> None:
        entry = self.storage.create_group("entry")
        entry.attrs["definition"] = "NXtest"


class CapturingFormatForTest(DefaultFormat):
    last_written_async_signals = None

    def __init__(self, *args, written_async_signals=None, **kwargs):
        self.__class__.last_written_async_signals = written_async_signals
        super().__init__(*args, written_async_signals=written_async_signals, **kwargs)

    def format(self) -> None:
        entry = self.storage.create_group("entry")
        entry.attrs["definition"] = "NXcapture"


def _make_additional_scan_metadata(
    *,
    start_time: str = "2026-08-17T10:00:00+02:00",
    end_time: str = "2026-08-17T10:05:00+02:00",
    entry_identifier_uuid: str = "a9fb36e4-3f38-486c-8434-c8eca19472ba",
    deployment_info: messages.DeploymentInfoMessage | None = None,
    versions: messages.ServiceVersions | None = None,
) -> AdditionalScanMetadata:
    return AdditionalScanMetadata(
        start_time=start_time,
        end_time=end_time,
        entry_identifier_uuid=entry_identifier_uuid,
        deployment_info=deployment_info,
        versions=versions or messages.ServiceVersions._get_version_numbers(),
    )


@pytest.fixture
def file_writer_manager_mock_with_dm(file_writer_manager_mock, dm_with_devices):
    file_writer = file_writer_manager_mock
    file_writer.device_manager = dm_with_devices
    yield file_writer


@pytest.fixture
def hdf5_file_writer(file_writer_manager_mock_with_dm):
    file_manager = file_writer_manager_mock_with_dm
    file_writer = HDF5FileWriter(file_manager)
    yield file_writer


@pytest.fixture(autouse=True)
def no_file_writer_plugins(monkeypatch):
    monkeypatch.setattr(plugin_helper, "get_file_writer_plugins", lambda: {})


@pytest.fixture
def scan_storage_mock(tmp_path):
    storage = ScanStorage("2", "scan_id-string")
    storage.metadata = {
        "readout_priority": {
            "baseline": ["eyefoc", "field"],
            "monitored": ["samx", "samy"],
            "async": ["mokev"],
        }
    }
    eiger_h5_path = f"{tmp_path}/eiger.h5"
    with h5py.File(eiger_h5_path, "w") as f:
        entry = f.create_group("entry")
        data = entry.create_group("data")
        data.create_dataset("detector_data", data=np.random.rand(10, 10))
    storage.file_references = {
        "master": messages.FileMessage(
            file_path="master.h5", is_master_file=True, done=False, successful=False
        ),
        "eiger": messages.FileMessage(
            file_path=eiger_h5_path,
            is_master_file=False,
            done=True,
            successful=True,
            hinted_h5_entries={"entry": "/entry"},
        ),
    }

    yield storage


@pytest.fixture
def default_format(file_writer_manager_mock_with_dm):
    yield DefaultFormat(
        storage=HDF5Storage(),
        data={},
        file_references={},
        info_storage={"bec": {"readout_priority": {}, "scan_report_devices": []}},
        configuration={},
        device_manager=file_writer_manager_mock_with_dm.device_manager,
        beamline_states={},
        additional_scan_metadata=_make_additional_scan_metadata(),
        written_async_signals=None,
    )


def test_get_entry_returns_values_for_scalar_and_list_data(default_format):
    default_format.data = {
        "samx": [{"samx": {"value": 1}}, {"samx": {"value": 2}}],
        "temperature": {"readback": {"value": 273.15}},
    }

    assert default_format.get_entry("samx") == [1, 2]
    assert default_format.get_entry("temperature", signal="readback") == 273.15


@pytest.mark.parametrize("monitored", [False, True])
def test_device_datasets_include_units(default_format, tmp_path, monitored):
    device = mock.Mock()
    device._info = {}
    device._info["describe"] = {
        "motor": {"units": "mm"},
        "setpoint": {"units": "mm"},
        "empty": {"units": ""},
    }
    device._info["describe_configuration"] = {"config": {"units": "s"}}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    readings = {
        signal: {"value": 1.0, "timestamp": 123.0}
        for signal in ["motor", "setpoint", "empty", "unknown", "config"]
    }
    default_format.data = {
        "motor": [readings, readings] if monitored else readings,
        "missing": {"readback": {"value": 1.0}},
    }
    storage = default_format.get_storage_format()
    # Plugin formats can override attributes before the datasets are written.
    devices = storage["entry"]._storage["collection"]._storage["devices"]
    assert devices._storage["motor"]._storage["motor"]._storage["value"].attrs == {"units": "mm"}
    devices._storage["motor"]._storage["setpoint"]._storage["value"].attrs["units"] = "um"
    with h5py.File(tmp_path / "units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        motor = scan_file["entry/collection/devices/motor"]
        assert motor["motor/value"].attrs["units"] == "mm"
        assert motor["motor/value"].shape == ((2,) if monitored else ())
        assert motor["motor/timestamp"].shape == ((2,) if monitored else ())
        assert motor["setpoint/value"].attrs["units"] == "um"
        assert motor["config/value"].attrs["units"] == "s"
        assert "units" not in motor["empty/value"].attrs
        assert "units" not in motor["unknown/value"].attrs
        assert "units" not in motor["motor/timestamp"].attrs
        assert "units" not in scan_file["entry/collection/devices/missing/readback/value"].attrs


@pytest.mark.parametrize("units", ["deg", None, "", "   "])
def test_device_dataset_units_egu_fallback(default_format, tmp_path, units):
    device = mock.Mock()
    device._info = {}
    device._info["describe"] = {}
    device._info["describe_configuration"] = {"egu": units}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    default_format.data = {"motor": {"motor": {"value": 1.0}, "status": {"value": 1}}}
    storage = default_format.get_storage_format()
    with h5py.File(tmp_path / "units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        motor = scan_file["entry/collection/devices/motor"]
        assert motor["motor/value"].attrs.get("units") == (
            units if units and units.strip() else None
        )
        assert "units" not in motor["status/value"].attrs


@pytest.mark.parametrize("monitored", [False, True])
def test_nested_device_units(default_format, tmp_path, monitored):
    def positioner(name, units, setpoint_component):
        return {
            "device_base_class": "positioner",
            "hints": {"fields": [name, f"{name}_status"]},
            "describe_configuration": {"egu": units},
            "signals": {
                "readback": {"obj_name": name},
                setpoint_component: {"obj_name": f"{name}_target"},
                "status": {"obj_name": f"{name}_status"},
                "acceleration": {"obj_name": f"{name}_acceleration", "describe": {"units": "s"}},
            },
        }

    device = mock.Mock()
    device._info = {
        "device_base_class": "positioner",
        "hints": {"fields": ["stage_x", "stage_rotation", "stage_unknown"]},
        "describe": {"stage_x": {"units": "mm"}, "stage_rotation": {"units": "deg"}},
        "sub_devices": [
            positioner("stage_x", "mm", "setpoint"),
            {"sub_devices": [positioner("stage_rotation", "deg", "user_setpoint")]},
            positioner("stage_unknown", None, "setpoint"),
        ],
    }
    default_format.device_manager = mock.Mock(devices={"stage": device})
    readings = {
        f"{name}{suffix}": {"value": 1.0, "timestamp": 123.0}
        for name in ("stage_x", "stage_rotation", "stage_unknown")
        for suffix in ("", "_target", "_status", "_acceleration")
    }
    default_format.data = {"stage": [readings, readings] if monitored else readings}
    default_format.configuration = {"stage": readings}
    storage = default_format.get_storage_format()
    copied = default_format.storage.create_group("copied")
    default_format.safe_dataset(
        copied,
        name="rotation_target",
        device="stage",
        signal="stage_rotation_target",
        softlink=False,
    )
    with h5py.File(tmp_path / "nested_units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        for group in ("devices", "configuration"):
            stage = scan_file[f"entry/collection/{group}/stage"]
            for name, units in (
                ("stage_x", "mm"),
                ("stage_rotation", "deg"),
                ("stage_unknown", None),
            ):
                assert stage[f"{name}/value"].attrs.get("units") == units
                assert stage[f"{name}_target/value"].attrs.get("units") == units
                assert "units" not in stage[f"{name}_status/value"].attrs
                assert stage[f"{name}_acceleration/value"].attrs["units"] == "s"
        assert scan_file["copied/rotation_target"].attrs["units"] == "deg"


@pytest.mark.parametrize("source", ["describe", "metadata"])
def test_all_signal_units_from_info(default_format, tmp_path, source):
    device = mock.Mock()
    device._info = {
        "signals": {
            component: {"obj_name": signal_name, source: {"units": units}}
            for component, signal_name, units in [
                ("user_readback", "motor", "degrees"),
                ("user_setpoint", "motor_user_setpoint", "degrees"),
                ("acceleration", "motor_acceleration", "sec"),
                ("high_limit_travel", "motor_high_limit_travel", "degrees"),
                ("user_offset_dir", "motor_user_offset_dir", None),
                ("nested.sensor", "motor_nested_sensor", "K"),
            ]
        }
    }
    # Per-signal info must take precedence over aggregate descriptions and egu.
    device._info["describe"] = {"motor": {"units": "wrong"}}
    device._info["describe_configuration"] = {"egu": "wrong"}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    readings = {
        info["obj_name"]: {"value": 1.0, "timestamp": 123.0}
        for info in device._info["signals"].values()
    }
    default_format.data = {"motor": readings}
    default_format.configuration = {"motor": readings}
    storage = default_format.get_storage_format()
    copied = default_format.storage.create_group("copied")
    default_format.safe_dataset(
        copied, name="acceleration", device="motor", signal="motor_acceleration", softlink=False
    )
    with h5py.File(tmp_path / "signal_info_units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        for group in ("devices", "configuration"):
            motor = scan_file[f"entry/collection/{group}/motor"]
            for info in device._info["signals"].values():
                signal = motor[info["obj_name"]]
                assert signal["value"].attrs.get("units") == info[source]["units"]
                assert "units" not in signal["timestamp"].attrs
        assert scan_file["copied/acceleration"].attrs["units"] == "sec"


def test_get_entry_returns_default_for_missing_signal(default_format):
    default_format.data = {"samx": {"samx": {"value": 1}}}

    assert default_format.get_entry("samx", signal="missing", default="fallback") == "fallback"
    assert default_format.get_entry("missing", default="fallback") == "fallback"


def test_has_async_signal_returns_false_without_written_async_signals(default_format):
    with mock.patch.object(
        default_format.device_manager, "get_bec_signals"
    ) as mock_get_bec_signals:
        assert default_format.has_async_signal("samx", "samx") is False
        assert default_format.has_async_signal("waveform", "waveform") is False
        assert default_format.has_async_signal("samx", "other") is False

    mock_get_bec_signals.assert_not_called()


def test_has_async_signal_uses_written_async_signals_when_provided(default_format):
    default_format.written_async_signals = {"waveform": [WrittenAsyncSignal("waveform_data", (8,))]}

    with mock.patch.object(
        default_format.device_manager, "get_bec_signals"
    ) as mock_get_bec_signals:
        assert default_format.has_async_signal("waveform", "waveform_data") is True
        assert default_format.has_async_signal("waveform", "other") is False
        assert default_format.has_async_signal("samx", "samx") is False

    mock_get_bec_signals.assert_not_called()


def test_safe_dataset_skips_missing_device(default_format):
    group = default_format.storage.create_group("group")

    default_format.safe_dataset(group, name="samx", device="samx")

    assert "samx" not in group._storage


def test_safe_dataset_writes_dataset_attrs_and_softlink(default_format):
    default_format.data = {"samx": {"samx": {"value": [0, 1, 2]}}}
    group = default_format.storage.create_group("group")

    default_format.safe_dataset(
        group,
        name="x_translation",
        device="samx",
        units="mm",
        description="sample x position",
        attributes={"long_name": "sample_x"},
        softlink=False,
    )
    default_format.safe_dataset(group, name="samx_link", device="samx", softlink=True)

    dataset = group._storage["x_translation"]
    assert dataset._data == [0, 1, 2]
    assert dataset.attrs["units"] == "mm"
    assert dataset.attrs["description"] == "sample x position"
    assert dataset.attrs["long_name"] == "sample_x"
    assert group._storage["samx_link"]._storage_type == "softlink"
    assert group._storage["samx_link"]._data == "/entry/collection/devices/samx/samx/value"


def test_safe_dataset_forces_softlink_for_async_signal(default_format):
    default_format.data = {"samx": {"samx": {"value": [0, 1, 2]}}}
    group = default_format.storage.create_group("group")

    with mock.patch.object(default_format, "has_async_signal", return_value=True):
        default_format.safe_dataset(group, name="samx", device="samx", softlink=False)

    assert group._storage["samx"]._storage_type == "softlink"
    assert group._storage["samx"]._data == "/entry/collection/devices/samx/samx/value"


@pytest.mark.parametrize(
    "signal,metadata_units,egu,units,attributes,expected",
    [
        ("readback", "mm", None, None, None, "mm"),
        ("motor", None, "deg", None, None, "deg"),
        ("status", None, "deg", None, None, None),
        ("readback", "mm", None, "um", {"units": "m"}, "um"),
        ("readback", "mm", None, None, {"units": "m"}, "m"),
        ("readback", "", None, None, None, None),
        ("readback", "   ", None, None, None, None),
    ],
)
def test_safe_dataset_infers_units(
    default_format, tmp_path, signal, metadata_units, egu, units, attributes, expected
):
    device = mock.Mock()
    device._info = {}
    device._info["describe"] = {signal: {"units": metadata_units}}
    device._info["describe_configuration"] = {"egu": egu}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    default_format.data = {"motor": {signal: {"value": 1.0}}}
    group = default_format.storage.create_group("group")
    default_format.safe_dataset(
        group,
        name="position",
        device="motor",
        signal=signal,
        units=units,
        attributes=attributes,
        softlink=False,
    )
    with h5py.File(tmp_path / "safe_units.h5", "w") as scan_file:
        HDF5StorageWriter.write(default_format.storage._storage, scan_file)
        assert scan_file["group/position"].attrs.get("units") == expected


def test_safe_dataset_softlink_inherits_units(default_format, tmp_path):
    device = mock.Mock()
    device._info = {}
    device._info["describe"] = {"motor": {"units": "mm"}}
    device._info["describe_configuration"] = {}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    default_format.data = {"motor": {"motor": {"value": 1.0}}}
    storage = default_format.get_storage_format()
    group = default_format.storage.create_group("linked")
    default_format.safe_dataset(group, name="position", device="motor")
    with h5py.File(tmp_path / "linked_units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        assert isinstance(scan_file["linked"].get("position", getlink=True), h5py.SoftLink)
        assert scan_file["linked/position"].attrs["units"] == "mm"


@pytest.mark.parametrize("component", ["setpoint", "user_setpoint"])
@pytest.mark.parametrize("source", ["egu", "readback", "describe", "metadata"])
def test_setpoint_inherits_position_units(default_format, tmp_path, component, source):
    device = mock.Mock()
    device._info = {"signals": {component: {"obj_name": "target_position"}}}
    if source in ("describe", "metadata"):
        readback = "user_readback" if component == "user_setpoint" else "readback"
        other_readback = "readback" if component == "user_setpoint" else "user_readback"
        device._info["signals"].update(
            {
                readback: {"obj_name": "motor", source: {"units": "mm"}},
                other_readback: {"obj_name": "other_position", source: {"units": "deg"}},
            }
        )
    device._info["describe"] = {
        "motor": {"units": "mm"} if source == "readback" else {},
        "target_position": {},
        "motor_other_setpoint": {},
        "motor_status": {},
    }
    device._info["describe_configuration"] = {"egu": "mm"} if source == "egu" else {}
    default_format.device_manager = mock.Mock(devices={"motor": device})
    default_format.data = {
        "motor": {name: {"value": 1.0, "timestamp": 123.0} for name in device._info["describe"]}
    }
    storage = default_format.get_storage_format()
    copied = default_format.storage.create_group("copied")
    default_format.safe_dataset(
        copied, name="target", device="motor", signal="target_position", softlink=False
    )
    with h5py.File(tmp_path / "setpoint_units.h5", "w") as scan_file:
        HDF5StorageWriter.write(storage, scan_file)
        motor = scan_file["entry/collection/devices/motor"]
        assert motor["motor/value"].attrs["units"] == "mm"
        assert motor["target_position/value"].attrs["units"] == "mm"
        assert scan_file["copied/target"].attrs["units"] == "mm"
        assert "units" not in motor["target_position/timestamp"].attrs
        assert "units" not in motor["motor_other_setpoint/value"].attrs
        assert "units" not in motor["motor_status/value"].attrs


def test_device_shape_matches_returns_false_for_missing_or_unshapeable_values(default_format):
    default_format.data = {
        "samx": {"samx": {"value": [0, 1, 2]}},
        "broken": {"broken": {"value": mock.Mock(side_effect=TypeError("boom"))}},
    }

    assert default_format._device_shape_matches("samx", "missing") is False

    with mock.patch(
        "bec_server.file_writer.default_writer.np.asarray", side_effect=TypeError("boom")
    ):
        assert default_format._device_shape_matches("samx", "broken") is False


def test_scan_report_data_only_includes_shape_compatible_auxiliary_signals(default_format):
    default_format.data = {
        "samx": {"samx": {"value": [0, 1, 2]}},
        "samy": {"samy": {"value": [3, 4, 5]}},
        "mokev": {"mokev": {"value": 12.456}},
    }
    default_format.info_storage["bec"]["scan_report_devices"] = ["samx", "samy", "mokev"]

    writer_storage = default_format.get_storage_format()
    data_group = writer_storage["entry"]._storage["data"]

    assert data_group.attrs["signal"] == "samx"
    assert data_group.attrs["auxiliary_signals"] == ["samy"]
    assert set(data_group._storage) == {"samx", "samy"}


def test_write_scan_report_data_skips_attrs_when_no_devices(default_format):
    entry = default_format.storage.create_group("entry")

    default_format._write_scan_report_data(entry)

    data_group = entry._storage["data"]
    assert data_group.attrs["NX_class"] == "NXdata"
    assert "signal" not in data_group.attrs
    assert "auxiliary_signals" not in data_group.attrs
    assert data_group._storage == {}


def test_default_format_writes_entry_datasets_from_info_storage(
    default_format, deployment_info_factory
):
    versions = messages.ServiceVersions._get_version_numbers()
    default_format.info_storage.update({"title": "Explicit Scan Title"})
    default_format.additional_scan_metadata = _make_additional_scan_metadata(
        deployment_info=deployment_info_factory(), versions=versions
    )

    writer_storage = default_format.get_storage_format()
    entry = writer_storage["entry"]

    assert entry._storage["start_time"]._data == "2026-08-17T10:00:00+02:00"
    assert entry._storage["end_time"]._data == "2026-08-17T10:05:00+02:00"
    assert entry._storage["title"]._data == "Explicit Scan Title"
    assert entry._storage["entry_identifier_uuid"]._data == "a9fb36e4-3f38-486c-8434-c8eca19472ba"
    assert (
        entry._storage["entry_identifier_uuid"].attrs["description"]
        == "Scan identifier (scan_id) used by BEC"
    )
    assert entry._storage["experiment_identifier"]._data == "p12345"
    assert (
        entry._storage["experiment_identifier"].attrs["description"]
        == "Proposal group (pgroup) of the experiment"
    )
    assert entry._storage["experiment_description"]._data == "Experiment Title"
    assert (
        entry._storage["experiment_description"].attrs["description"]
        == "Title of the experiment according to the proposal"
    )
    assert entry._storage["program_name"]._data == "BEC"
    assert entry._storage["program_name"].attrs["version"] == versions.bec_server
    assert entry._storage["user"].attrs["NX_class"] == "NXuser"
    assert entry._storage["user"]._storage["name"]._data == "John Doe"
    assert entry._storage["user"]._storage["role"]._data == "proposer"


def test_default_format_falls_back_to_experiment_title(default_format, deployment_info_factory):
    default_format.additional_scan_metadata = _make_additional_scan_metadata(
        deployment_info=deployment_info_factory()
    )

    writer_storage = default_format.get_storage_format()
    entry = writer_storage["entry"]

    assert "title" not in entry._storage
    assert entry._storage["experiment_identifier"]._data == "p12345"
    assert (
        entry._storage["experiment_identifier"].attrs["description"]
        == "Proposal group (pgroup) of the experiment"
    )
    assert entry._storage["experiment_description"]._data == "Experiment Title"
    assert (
        entry._storage["experiment_description"].attrs["description"]
        == "Title of the experiment according to the proposal"
    )
    assert entry._storage["user"]._storage["name"]._data == "John Doe"
    assert entry._storage["user"]._storage["role"]._data == "proposer"


def test_nexus_file_writer(hdf5_file_writer, scan_storage_mock, tmp_path):
    file_writer = hdf5_file_writer
    with mock.patch.object(
        file_writer,
        "_create_device_data_storage",
        return_value={
            "samx": [
                {"samx": {"value": 0}},
                {"samx": {"value": 1}},
                {"samx": {"value": 2}},
                {"samx": {"value": 3}},
                {"samx": {"value": 4}},
            ]
        },
    ):
        file_writer.write(f"{tmp_path}/test.h5", scan_storage_mock, configuration_data={})
        with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
            assert list(test_file) == ["entry"]
            assert list(test_file["entry"]) == [
                "collection",
                "control",
                "data",
                "entry_identifier_uuid",
                "instrument",
                "program_name",
                "sample",
            ]
            assert np.allclose(
                test_file["entry/collection/devices/samx/samx/value"][...], [0, 1, 2, 3, 4]
            )
            assert test_file["entry/collection/file_references/eiger"] is not None
            assert test_file["entry/data"].attrs["NX_class"] == "NXdata"
            # assert list(test_file["entry"]["sample"]) == ["x_translation"]
            # assert test_file["entry"]["sample"].attrs["NX_class"] == "NXsample"
            # assert test_file["entry"]["sample"]["x_translation"].attrs["units"] == "mm"
            # assert all(np.asarray(test_file["entry"]["sample"]["x_translation"]) == [0, 1, 2])


def test_create_device_data_storage(hdf5_file_writer, scan_storage_mock):
    file_writer = hdf5_file_writer
    storage = scan_storage_mock
    storage.num_points = 2
    storage.scan_segments = {
        0: {"samx": {"samx": {"value": 0.1}}, "samy": {"samy": {"value": 1.1}}},
        1: {"samx": {"samx": {"value": 0.2}}, "samy": {"samy": {"value": 1.2}}},
    }
    storage.baseline = {}
    device_storage = file_writer._create_device_data_storage(storage)
    assert len(device_storage.keys()) == 2
    assert len(device_storage["samx"]) == 2
    assert device_storage["samx"][0]["samx"]["value"] == 0.1
    assert device_storage["samx"][1]["samx"]["value"] == 0.2


@pytest.mark.parametrize(
    "segments,baseline,metadata",
    [
        (
            {
                0: {
                    "samx": {"samx": {"value": 0.11}, "samx_setpoint": {"value": 0.1}},
                    "samy": {"samy": {"value": 1.1}},
                },
                1: {
                    "samx": {"samx": {"value": 0.21}, "samx_setpoint": {"value": 0.2}},
                    "samy": {"samy": {"value": 1.2}},
                },
            },
            {
                "eyefoc": {
                    "eyefoc": {"value": 0, "timestamp": 1679226971.564248},
                    "eyefoc_setpoint": {"value": 0, "timestamp": 1679226971.564235},
                    "eyefoc_motor_is_moving": {"value": 0, "timestamp": 1679226971.564249},
                },
                "field": {
                    "field_x": {"value": 0, "timestamp": 1679226971.579148},
                    "field_x_setpoint": {"value": 0, "timestamp": 1679226971.579145},
                    "field_x_motor_is_moving": {"value": 0, "timestamp": 1679226971.579148},
                    "field_y": {"value": 0, "timestamp": 1679226971.5799649},
                    "field_y_setpoint": {"value": 0, "timestamp": 1679226971.579962},
                    "field_y_motor_is_moving": {"value": 0, "timestamp": 1679226971.579966},
                    "field_z_zsub": {"value": 0, "timestamp": 1679226971.58087},
                    "field_z_zsub_setpoint": {"value": 0, "timestamp": 1679226971.580867},
                    "field_z_zsub_motor_is_moving": {"value": 0, "timestamp": 1679226971.58087},
                },
            },
            {
                "RID": "5ee455b8-d0ef-452d-b54a-e7cea5cea19e",
                "scan_id": "a9fb36e4-3f38-486c-8434-c8eca19472ba",
                "queue_id": "14463a5b-1c65-4888-8f87-4808c90a241f",
                "primary": ["samx"],
                "num_points": 2,
                "positions": [[-100], [100]],
                "scan_name": "monitor_scan",
                "scan_type": "fly",
                "scan_number": 88,
                "dataset_number": 88,
                "exp_time": 0.1,
                "scan_report_devices": ["samx", "samy"],
                "scan_msgs": [
                    "ScanQueueMessage(({'scan_type': 'monitor_scan', 'parameter': {'args': {'samx':"
                    " [-100, 100]}, 'kwargs': {'relative': False}}, 'queue': 'primary'}, {'RID':"
                    " '5ee455b8-d0ef-452d-b54a-e7cea5cea19e'})))"
                ],
                "readout_priority": {
                    "baseline": ["eyefoc", "field"],
                    "monitored": ["samx", "samy"],
                    "async": ["mokev"],
                },
                "request_inputs": {
                    "arg_bundle": ["samx", -100, 100],
                    "inputs": {},
                    "kwargs": {"relative": False},
                },
            },
        )
    ],
)
def test_write_data_storage(segments, baseline, metadata, hdf5_file_writer, tmp_path):
    file_writer = hdf5_file_writer
    storage = ScanStorage("2", "scan_id-string")
    storage.num_points = 2
    storage.scan_segments = segments
    storage.baseline = baseline
    storage.metadata = metadata
    storage.start_time = 1679226971.564235
    storage.end_time = 1679226971.580867
    storage.file_references = {
        "non_existing_file": messages.FileMessage(
            file_path="", done=True, successful=True, is_master_file=False, file_type="h5"
        )
    }

    file_writer.write(f"{tmp_path}/test.h5", storage, configuration_data={})

    data_info = file_writer.stored_data_info.get("samx")
    assert data_info.get("samx").get("shape") == (2,)
    assert data_info.get("samx_setpoint").get("shape") == (2,)
    assert data_info.get("samx").get("dtype") == "float64"
    # The catalog of the next file lists what that file holds, not the devices of this one.
    assert "samy" in file_writer.stored_data_info
    storage.scan_segments = {
        point: {name: data for name, data in segment.items() if name != "samy"}
        for point, segment in segments.items()
    }
    file_writer.write(f"{tmp_path}/next.h5", storage, configuration_data={})
    assert "samx" in file_writer.stored_data_info and "samy" not in file_writer.stored_data_info
    # open file and check that time stamps are correct
    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        assert (
            test_file["entry"].attrs["start_time"]
            == datetime.datetime.fromtimestamp(1679226971.564235).isoformat()
        )

        assert (
            test_file["entry"].attrs["end_time"]
            == datetime.datetime.fromtimestamp(1679226971.580867).isoformat()
        )
        assert (
            test_file["entry/start_time"].asstr()[()]
            == datetime.datetime.fromtimestamp(1679226971.564235).isoformat()
        )
        assert (
            test_file["entry/end_time"].asstr()[()]
            == datetime.datetime.fromtimestamp(1679226971.580867).isoformat()
        )
        assert (
            test_file["entry/collection/metadata/start_time"].asstr()[()]
            == datetime.datetime.fromtimestamp(1679226971.564235).isoformat()
        )
        assert (
            test_file["entry/collection/metadata/end_time"].asstr()[()]
            == datetime.datetime.fromtimestamp(1679226971.580867).isoformat()
        )
        assert (
            test_file["entry/entry_identifier_uuid"].asstr()[()]
            == "a9fb36e4-3f38-486c-8434-c8eca19472ba"
        )
        assert (
            test_file["entry/entry_identifier_uuid"].attrs["description"]
            == "Scan identifier (scan_id) used by BEC"
        )
        assert "non_existing_file" not in test_file["entry/collection/file_references"].keys()
        assert test_file["entry/data"].attrs["NX_class"] == "NXdata"
        assert test_file["entry/data"].attrs["signal"] == "samx"
        assert list(test_file["entry/data"].attrs["auxiliary_signals"]) == ["samy"]
        assert np.allclose(test_file["entry/data/samx"][...], [0.11, 0.21])
        assert np.allclose(test_file["entry/data/samy"][...], [1.1, 1.2])
        assert (
            test_file["entry/collection/metadata/bec/scan_cli_input"][()].decode("utf-8")
            == "scans.monitor_scan('samx', -100, 100, relative=False)"
        )


def test_write_data_storage_injects_deployment_experiment_info(
    hdf5_file_writer, scan_storage_mock, tmp_path, deployment_info_factory
):
    deployment_info = deployment_info_factory(title="Test Experiment Title")

    with mock.patch.object(
        hdf5_file_writer.file_writer_manager.connector, "get_last", return_value=deployment_info
    ) as mock_get_last:
        hdf5_file_writer.write(f"{tmp_path}/test.h5", scan_storage_mock, configuration_data={})

    mock_get_last.assert_called_once_with(MessageEndpoints.deployment_info(), "data")

    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        assert test_file["entry/entry_identifier_uuid"].asstr()[()] == "scan_id-string"
        assert (
            test_file["entry/entry_identifier_uuid"].attrs["description"]
            == "Scan identifier (scan_id) used by BEC"
        )
        assert test_file["entry/experiment_identifier"].asstr()[()] == "p12345"
        assert (
            test_file["entry/experiment_identifier"].attrs["description"]
            == "Proposal group (pgroup) of the experiment"
        )
        assert test_file["entry/experiment_description"].asstr()[()] == "Test Experiment Title"
        assert (
            test_file["entry/experiment_description"].attrs["description"]
            == "Title of the experiment according to the proposal"
        )
        assert test_file["entry/program_name"].asstr()[()] == "BEC"
        assert test_file["entry/user"].attrs["NX_class"] == "NXuser"
        assert test_file["entry/user/name"].asstr()[()] == "John Doe"
        assert test_file["entry/user/role"].asstr()[()] == "proposer"
        assert (
            test_file["entry/program_name"].attrs["version"]
            == messages.ServiceVersions._get_version_numbers().bec_server
        )
        assert "deployment" not in test_file["entry/collection/metadata"]
        assert "session" not in test_file["entry/collection/metadata"]
        assert "experiment" not in test_file["entry/collection/metadata"]


def test_load_format_from_plugin(tmp_path, hdf5_file_writer):
    file_writer = hdf5_file_writer
    file_writer.file_writer_manager.file_writer_config["plugin"] = "test_plugin"

    with mock.patch(
        "bec_lib.plugin_helper.get_file_writer_plugins"
    ) as mock_get_file_writer_plugins:
        mock_get_file_writer_plugins.return_value = {"test_plugin": PluginFormatForTest}
        data = ScanStorage(2, "scan_id-string")
        data.metadata = {
            "readout_priority": {
                "baseline": ["eyefoc", "field"],
                "monitored": ["samx", "samy"],
                "async": ["mokev"],
            }
        }
        file_writer.write(f"{tmp_path}/test.h5", data, configuration_data={})
    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        assert test_file["entry"].attrs["definition"] == "NXtest"


def test_load_format_from_plugin_uses_default(tmp_path, hdf5_file_writer, scan_storage_mock):
    """
    Test that the default plugin is used if multiple plugins are available but the specified plugin
    is not found.
    """
    file_writer = hdf5_file_writer
    file_writer.file_writer_manager.file_writer_config["plugin"] = "wrong_plugin"

    with mock.patch(
        "bec_lib.plugin_helper.get_file_writer_plugins"
    ) as mock_get_file_writer_plugins:
        mock_get_file_writer_plugins.return_value = {
            "test_plugin": PluginFormatForTest,
            "anotherPlugin": PluginFormatForTest,
        }
        file_writer.write(f"{tmp_path}/test.h5", scan_storage_mock, configuration_data={})
    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        assert "definition" not in test_file["entry"].attrs


def test_load_format_from_plugin_uses_plugin(tmp_path, hdf5_file_writer, scan_storage_mock):
    """
    Test that the plugin is used if only one plugin is available, ignoring the config file.
    """
    file_writer = hdf5_file_writer

    with mock.patch(
        "bec_lib.plugin_helper.get_file_writer_plugins"
    ) as mock_get_file_writer_plugins:
        mock_get_file_writer_plugins.return_value = {"test_plugin": PluginFormatForTest}
        file_writer.write(f"{tmp_path}/test.h5", scan_storage_mock, configuration_data={})
    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        assert test_file["entry"].attrs["definition"] == "NXtest"


def test_states_are_converted_to_compound_types(tmp_path, hdf5_file_writer, scan_storage_mock):
    """
    Test that the beamline states are correctly converted to numpy compound types and stored in the file.
    """
    file_writer = hdf5_file_writer
    storage = scan_storage_mock
    storage.beamline_states = {
        "State1": [
            messages.BeamlineStateMessage(
                name="State1", status="valid", label="Shutter open", timestamp=1.23
            ),
            messages.BeamlineStateMessage(
                name="State1", status="warning", label="Shutter moving", timestamp=2.34
            ),
        ]
    }

    file_writer.write(f"{tmp_path}/test.h5", storage, configuration_data={})

    with h5py.File(f"{tmp_path}/test.tmp", "r") as test_file:
        states_group = test_file["entry/collection/states"]
        assert "State1" in states_group

        state_dataset = states_group["State1"]
        assert state_dataset.dtype.names == ("label", "status", "timestamp")

        values = state_dataset[...]
        assert len(values) == 2

        label_0 = values[0]["label"]
        status_0 = values[0]["status"]
        label_1 = values[1]["label"]
        status_1 = values[1]["status"]
        if isinstance(label_0, bytes):
            label_0 = label_0.decode()
        if isinstance(status_0, bytes):
            status_0 = status_0.decode()
        if isinstance(label_1, bytes):
            label_1 = label_1.decode()
        if isinstance(status_1, bytes):
            status_1 = status_1.decode()

        assert label_0 == "Shutter open"
        assert status_0 == "valid"
        assert values[0]["timestamp"] == 1.23

        assert label_1 == "Shutter moving"
        assert status_1 == "warning"
        assert values[1]["timestamp"] == 2.34


def test_hdf5_writer_forwards_written_async_signals(tmp_path, hdf5_file_writer, scan_storage_mock):
    with mock.patch(
        "bec_lib.plugin_helper.get_file_writer_plugins"
    ) as mock_get_file_writer_plugins:
        mock_get_file_writer_plugins.return_value = {"capture": CapturingFormatForTest}
        hdf5_file_writer.write(
            f"{tmp_path}/test.h5",
            scan_storage_mock,
            configuration_data={},
            written_async_signals={"waveform": [WrittenAsyncSignal("waveform_data", (8,))]},
        )

    assert CapturingFormatForTest.last_written_async_signals == {
        "waveform": [WrittenAsyncSignal("waveform_data", (8,))]
    }


def test_async_aliases_replace_the_target_readings(tmp_path, hdf5_file_writer, scan_storage_mock):
    source_to_target = {
        "cam_analysis_buffered": "cam_analysis_reading",
        "cam_analysis_stats_mean": "cam_analysis_mean",
        "cam_analysis_stats_std": "cam_analysis_deviation",
    }
    stats_aliases = {"mean": "cam_analysis_mean", "std": "cam_analysis_deviation"}
    aliases = [
        (
            "analysis.buffered",
            "analysis.buffered",
            "cam_analysis_buffered",
            {"cam_analysis_buffered": "cam_analysis_reading"},
        ),
        ("analysis.stats.mean", "analysis.stats", "cam_analysis_stats_mean", stats_aliases),
        ("analysis.stats.std", "analysis.stats", "cam_analysis_stats_std", stats_aliases),
    ]
    writer = AsyncWriter(
        tmp_path / "scan.h5",
        "scan_id",
        1,
        hdf5_file_writer.file_writer_manager.connector,
        devices=[],
        async_signals=[
            (
                "cam",
                component,
                {
                    "component_name": parent,
                    "storage_name": f"cam_{parent.replace('.', '_')}",
                    "obj_name": source,
                    "describe": {
                        "signal_info": {"saved": True, "use_alias": True, "aliases": mapping}
                    },
                },
            )
            for component, parent, source, mapping in aliases
        ],
    )

    scan_storage_mock.scan_segments = {
        0: {
            "cam": {
                "cam_analysis_reading": {"value": 100, "timestamp": 10},
                "cam_other": {"value": 5, "timestamp": 10},
            }
        }
    }
    writer.initialize_stream_keys()
    message = messages.DeviceMessage(
        signals={
            source: {"value": [index, index + 1], "timestamp": index}
            for index, source in enumerate(source_to_target)
        },
        metadata={"async_update": {"type": "add", "max_shape": [None]}},
    )
    writer.write_data({"cam": [message]}, write_replace=True)
    assert writer.written_signals == {
        "cam": [WrittenAsyncSignal(target, (2,)) for target in sorted(source_to_target.values())]
    }
    with mock.patch("bec_server.file_writer.file_writer.logger.error") as error:
        hdf5_file_writer.write(
            writer.file_path,
            scan_storage_mock,
            configuration_data={},
            file_handle=writer.file_handle,
            written_async_signals=writer.written_signals,
        )
    error.assert_not_called()

    with h5py.File(writer.tmp_file_path) as file:
        group = file[f"{writer.BASE_PATH}/cam"]
        assert set(group) == {*source_to_target.values(), "cam_other"}
        for index, target in enumerate(source_to_target.values()):
            np.testing.assert_array_equal(group[f"{target}/value"][:], [index, index + 1])
            np.testing.assert_array_equal(group[f"{target}/timestamp"][:], [index])
        np.testing.assert_array_equal(group["cam_other/value"][:], [5])


@pytest.mark.parametrize(
    "async_reading",
    [
        None,
        {"timestamp": 11},
        {"value": [10, 20]},
        {"value": [10, 20], "timestamp": 11},
        {"value": [10, 20, 30], "timestamp": 11},
    ],
)
def test_async_alias_preserves_units_and_scan_report(
    tmp_path, hdf5_file_writer, scan_storage_mock, async_reading
):
    manager = hdf5_file_writer.file_writer_manager
    manager.device_manager = mock.Mock(
        devices={"samx": mock.Mock(_info={"describe": {"samx": {"units": "mm"}}})}
    )
    scan_storage_mock.metadata["scan_report_devices"] = ["samx", "samy"]
    scan_storage_mock.scan_segments = {
        i: {name: {name: {"value": i, "timestamp": i + 1}} for name in ("samx", "samy")}
        for i in range(2)
    }
    writer = AsyncWriter(
        tmp_path / "scan.h5", "scan_id", 1, manager.connector, devices=[], async_signals=[]
    )
    writer.aliased_signals["samx", "samx_buffered"] = "samx"
    signals = {"samx_other": {"value": [5], "timestamp": 10}}
    if async_reading is not None:
        signals["samx_buffered"] = async_reading
    writer.write_data(
        {
            "samx": [
                messages.DeviceMessage(
                    signals=signals, metadata={"async_update": {"type": "replace"}}
                )
            ]
        },
        write_replace=True,
    )
    with mock.patch("bec_server.file_writer.file_writer.logger.error") as error:
        hdf5_file_writer.write(
            writer.file_path,
            scan_storage_mock,
            configuration_data={"samx": {"samx": {"value": 42, "timestamp": 12}}},
            file_handle=writer.file_handle,
            written_async_signals=writer.written_signals,
        )
    error.assert_not_called()
    with h5py.File(writer.tmp_file_path) as file:
        readback = file["entry/collection/devices/samx/samx"]
        async_values = (async_reading or {}).get("value")
        expected = [0, 1] if async_values is None else async_values
        np.testing.assert_array_equal(readback["value"][:], expected)
        if async_values is None:
            np.testing.assert_array_equal(readback["timestamp"][:], [1, 2])
        elif "timestamp" in async_reading:
            np.testing.assert_array_equal(readback["timestamp"][:], [11])
        else:
            assert "timestamp" not in readback
        assert readback["value"].attrs["units"] == "mm"
        assert file["entry/data/samx"] == readback["value"]
        assert ("samy" in file["entry/data"]) == (len(expected) == 2)
        assert file["entry/collection/configuration/samx/samx/value"][()] == 42


def test_independent_plugin_receives_async_shapes(tmp_path, hdf5_file_writer):
    captured = {}

    class IndependentFormat:
        def __init__(
            self,
            storage,
            data,
            info_storage,
            configuration,
            file_references,
            beamline_states,
            device_manager,
            additional_scan_metadata,
            written_async_signals=None,
        ):
            captured["readings"] = data
            captured["shape"] = written_async_signals["samx"][0].shape
            self.storage = storage
            storage.create_group("entry").create_group("collection").create_group("devices")

        def get_storage_format(self):
            return self.storage._storage

    scan = ScanStorage(1, "scan")
    scan.metadata = {"readout_priority": {}}
    scan.baseline = {"samx": {"samx": {"value": 1, "timestamp": 2}}}
    with h5py.File(tmp_path / "scan.tmp", "w") as file:
        file.create_dataset("entry/collection/devices/samx/samx/value", data=[10, 20])
        with mock.patch(
            "bec_lib.plugin_helper.get_file_writer_plugins",
            return_value={"test": IndependentFormat},
        ):
            hdf5_file_writer.write(
                str(tmp_path / "scan.h5"),
                scan,
                configuration_data={},
                file_handle=file,
                written_async_signals={"samx": [WrittenAsyncSignal("samx", (2,))]},
            )
    assert captured["shape"] == (2,)
    assert captured["readings"] == scan.baseline


def test_async_metadata_with_slash_qualified_group(tmp_path):
    storage = HDF5Storage()
    signal = storage.create_group("entry/collection/devices/cam/cam")
    signal.create_dataset("value", [0, 1]).attrs["units"] = "mm"
    signal.create_dataset("timestamp", [1, 2])
    with h5py.File(tmp_path / "scan.h5", "w") as file:
        file.create_dataset("entry/collection/devices/cam/cam/value", data=[10, 20])
        file.create_dataset("entry/collection/devices/cam/cam/timestamp", data=[11])
        with mock.patch("bec_server.file_writer.file_writer.logger.error") as error:
            HDF5StorageWriter.write(storage._storage, file)
        error.assert_not_called()
        np.testing.assert_array_equal(file["entry/collection/devices/cam/cam/value"][:], [10, 20])
        np.testing.assert_array_equal(file["entry/collection/devices/cam/cam/timestamp"][:], [11])
        assert file["entry/collection/devices/cam/cam/value"].attrs["units"] == "mm"


@pytest.mark.parametrize(
    "data",
    [
        np.array(["cam.acquire_time", "roi1.selected_operations"]),
        np.array([["µm", "曝光"], ["ROI", ""]]),
        np.array([], dtype="U33"),
        np.array("roi1.selected_operations"),
    ],
)
def test_storage_writer_numpy_unicode(tmp_path, data):
    """Configuration string arrays retain their shape and Unicode text in HDF5."""
    storage = HDF5Storage()
    dataset = storage.create_dataset("value", data=data)
    dataset.attrs["description"] = "Configuration names"
    path = tmp_path / "strings.h5"
    with h5py.File(path, "w") as handle:
        HDF5StorageWriter.write(storage._storage, handle)
    with h5py.File(path, "r") as handle:
        assert "value" in handle
        assert handle["value"].shape == data.shape
        np.testing.assert_array_equal(handle["value"].asstr()[()], data)
        assert handle["value"].attrs["description"] == "Configuration names"
