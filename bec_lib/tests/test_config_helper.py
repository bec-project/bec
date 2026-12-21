import errno
import os
import pathlib
import shutil
from collections.abc import Iterator
from unittest import mock

import pytest
import yaml

import bec_lib
from bec_lib import messages
from bec_lib.bec_errors import DeviceConfigError, ServiceConfigError
from bec_lib.config_helper import ConfigHelper
from bec_lib.service_config import ServiceConfigModel

dir_path = os.path.dirname(bec_lib.__file__)

# pylint: disable=protected-access


@pytest.fixture
def config_helper_plain(dm_with_devices) -> ConfigHelper:
    connector = mock.MagicMock()
    config_helper_inst = ConfigHelper(connector, device_manager=dm_with_devices)
    return config_helper_inst


@pytest.fixture
def config_helper(config_helper_plain):
    config_helper_inst = config_helper_plain
    with mock.patch.object(config_helper_inst, "wait_for_config_reply"):
        with mock.patch.object(config_helper_inst, "wait_for_service_response"):
            yield config_helper_inst


@pytest.fixture
def config_helper_for_invalid_file(config_helper):
    with (
        mock.patch.object(
            config_helper, "_get_config_conflicts", return_value={}
        ) as mock_conflicts,
        mock.patch.object(config_helper, "_update_base_path_recovery") as mock_prepare_recovery,
        mock.patch.object(config_helper, "_save_config_to_file") as mock_save_recovery,
        mock.patch.object(config_helper, "send_config_request") as mock_send_config,
    ):
        yield config_helper

    mock_conflicts.assert_not_called()
    mock_prepare_recovery.assert_not_called()
    mock_save_recovery.assert_not_called()
    mock_send_config.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.fixture
def config_path_mock(tmp_path) -> Iterator[mock.MagicMock]:
    """Provide a configurable path mock used only by ConfigHelper."""
    file_path = tmp_path / "config.yaml"
    config_path = mock.MagicMock(spec=pathlib.Path, wraps=file_path)
    config_path.__str__.return_value = str(file_path)
    config_path.parent = mock.Mock(spec=pathlib.Path, wraps=file_path.parent)
    config_path.expanduser.return_value = config_path
    with mock.patch("bec_lib.config_helper.pathlib", wraps=pathlib) as mock_pathlib:
        mock_pathlib.Path.return_value = config_path
        yield config_path


def test_load_demo_config(config_helper):
    with mock.patch.object(config_helper, "update_session_with_file") as mock_update:
        config_helper.load_demo_config()
        dirpath = os.path.dirname(bec_lib.__file__)
        fpath = os.path.join(dirpath, "configs/demo_config.yaml")
        mock_update.assert_called_once_with(fpath, force=False)


def test_config_helper_update_session_with_file(config_helper):
    with mock.patch.object(config_helper, "send_config_request") as mock_send_config_request:
        with mock.patch.object(
            config_helper, "_load_config_from_file"
        ) as mock_load_config_from_file:
            mock_load_config_from_file.return_value = {"test": "test"}
            config_helper._base_path_recovery = "."
            config_helper._writer_mixin = mock.MagicMock()
            config_helper.update_session_with_file("test.yaml")
            mock_send_config_request.assert_called_once_with(action="set", config={"test": "test"})


@pytest.mark.parametrize("config_file", ["test.yaml", "test.yml"])
def test_config_helper_load_config_from_file(
    config_helper, tmp_path, test_config_yaml_file_path, config_file
):
    orig_cfg_file = test_config_yaml_file_path
    test_cfg_file = tmp_path / config_file
    shutil.copyfile(orig_cfg_file, test_cfg_file)
    config_helper._load_config_from_file(test_cfg_file)


def test_config_helper_load_config_from_file_expands_user(
    config_helper, tmp_path, monkeypatch, test_config_yaml_file_path
):
    monkeypatch.setenv("HOME", str(tmp_path))
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    shutil.copyfile(test_config_yaml_file_path, config_dir / "test.yaml")

    config = config_helper._load_config_from_file("~/config/test.yaml")

    assert config


@pytest.mark.parametrize("method", ["update_session_with_file", "add_to_session"])
@pytest.mark.parametrize("filename", ["config.yaml", "config.yml"])
def test_config_helper_rejects_config_directory(
    config_helper_for_invalid_file, tmp_path, method, filename
):
    file_path = tmp_path / filename
    file_path.mkdir()

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            getattr(config_helper_for_invalid_file, method)(str(file_path))

    assert str(exc_info.value) == f"Config path '{file_path}' is not a regular file."
    mock_open.assert_not_called()


def test_config_helper_rejects_config_fifo_without_opening(
    config_helper_for_invalid_file, tmp_path
):
    file_path = tmp_path / "config.yaml"
    os.mkfifo(file_path)

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value) == f"Config path '{file_path}' is not a regular file."
    mock_open.assert_not_called()


def test_config_helper_loads_symlink_to_regular_config_file(
    config_helper, tmp_path, test_config_yaml_file_path
):
    file_path = tmp_path / "config.yaml"
    file_path.symlink_to(test_config_yaml_file_path)

    config = config_helper._load_config_from_file(str(file_path))

    assert "samx" in config
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("error_code", [errno.EACCES, errno.ENAMETOOLONG])
def test_config_helper_reports_config_stat_errors(
    config_helper_for_invalid_file, config_path_mock, tmp_path, error_code
):
    file_path = tmp_path / "config.yaml"
    error = OSError(error_code, os.strerror(error_code), str(file_path))

    config_path_mock.stat.side_effect = error

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value) == f"Cannot access config file '{file_path}': {error}"
    assert exc_info.value.__cause__ is error
    mock_open.assert_not_called()


@pytest.mark.parametrize("error_code", [errno.EACCES, errno.ENOENT])
def test_config_helper_reports_config_open_errors_after_validation(
    config_helper_for_invalid_file, tmp_path, error_code
):
    file_path = tmp_path / "config.yaml"
    file_path.write_text("motor: {}", encoding="utf-8")
    error = OSError(error_code, os.strerror(error_code), str(file_path))

    with mock.patch("bec_lib.config_helper.open", side_effect=error) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value) == f"Failed to load config file '{file_path}': {error}"
    assert exc_info.value.__cause__ is error
    mock_open.assert_called_once_with(file_path, "r", encoding="utf-8")


def test_config_helper_reports_invalid_config_encoding(config_helper_for_invalid_file, tmp_path):
    file_path = tmp_path / "config.yaml"
    file_path.write_bytes(b"motor: \xff\n")

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value).startswith(f"Failed to load config file '{file_path}': ")
    assert isinstance(exc_info.value.__cause__, UnicodeError)


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("motor: [\n", id="malformed-yaml"),
        pytest.param("- motor\n", id="list-root"),
        pytest.param("motor\n", id="string-root"),
        pytest.param("42\n", id="integer-root"),
        pytest.param("false\n", id="boolean-root"),
    ],
)
def test_config_helper_reports_invalid_yaml_document(
    config_helper_for_invalid_file, tmp_path, content
):
    file_path = tmp_path / "config.yaml"
    file_path.write_text(content, encoding="utf-8")

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value).startswith(f"Failed to load config file '{file_path}': ")
    assert isinstance(exc_info.value.__cause__, yaml.YAMLError)


@pytest.mark.parametrize(
    "content",
    [
        pytest.param("", id="empty"),
        pytest.param("# comment-only config\n", id="comment-only"),
        pytest.param("null\n", id="null-root"),
        pytest.param("{}\n", id="empty-mapping"),
    ],
)
def test_config_helper_rejects_empty_config_before_recovery(
    config_helper_for_invalid_file, tmp_path, content
):
    file_path = tmp_path / "config.yaml"
    file_path.write_text(content, encoding="utf-8")

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value) == f"Config file '{file_path}' is empty."


@pytest.mark.parametrize(
    "content, invalid_entries",
    [
        pytest.param("123: {}\n", "123", id="non-string-device-name"),
        pytest.param("on: {}\n", "True", id="boolean-on-device-name"),
        pytest.param("yes: {}\n", "True", id="boolean-yes-device-name"),
        pytest.param("motor:\n", "'motor'", id="null-device-config"),
        pytest.param("motor: text\n", "'motor'", id="scalar-device-config"),
        pytest.param("motor: []\n", "'motor'", id="list-device-config"),
        pytest.param(
            "valid: {}\nmotor: text\n123: {}\ndetector:\n",
            "'motor', 123, 'detector'",
            id="multiple-invalid-entries",
        ),
    ],
)
def test_config_helper_rejects_invalid_device_mapping(
    config_helper_for_invalid_file, tmp_path, content, invalid_entries
):
    file_path = tmp_path / "config.yaml"
    file_path.write_text(content, encoding="utf-8")

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value) == (
        f"Config file '{file_path}' must map device names to configuration mappings. "
        f"Invalid entries: {invalid_entries}."
    )


def test_config_helper_reports_missing_include_filename(config_helper_for_invalid_file, tmp_path):
    file_path = tmp_path / "config.yaml"
    included_file = tmp_path / "missing_devices.yaml"
    file_path.write_text("devices: !include ./missing_devices.yaml\n", encoding="utf-8")

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper_for_invalid_file.update_session_with_file(str(file_path))

    assert str(exc_info.value).startswith(f"Failed to load config file '{file_path}': ")
    assert str(included_file) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)
    assert exc_info.value.__cause__.filename == str(included_file)


@pytest.mark.parametrize("method", ["update_session_with_file", "add_to_session"])
@pytest.mark.parametrize("filename", ["config.txt", "config.YAML", "config"])
def test_config_helper_unsupported_config_file_extension(config_helper, tmp_path, method, filename):
    file_path = tmp_path / filename
    file_path.write_text("{}", encoding="utf-8")

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            getattr(config_helper, method)(str(file_path))

    assert str(exc_info.value) == (
        f"File extension '{file_path.suffix}' is not supported for config file '{file_path}'. "
        "Supported extensions: .yaml, .yml."
    )
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("method", ["update_session_with_file", "add_to_session"])
@pytest.mark.parametrize(
    "filename",
    ["missing.yaml", "missing.yml", "missing", "missing.", "missing.txt", "missing.YAML"],
)
def test_config_helper_missing_config_file(config_helper, tmp_path, method, filename):
    file_path = tmp_path / filename

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            getattr(config_helper, method)(str(file_path))

    assert str(exc_info.value) == f"Config file '{file_path}' does not exist."
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("method", ["update_session_with_file", "add_to_session"])
@pytest.mark.parametrize(
    "filename, alternatives",
    [
        ("config", ["config.yaml"]),
        ("config", ["config.yml"]),
        ("config", ["config.yaml", "config.yml"]),
        ("config.", ["config.yaml"]),
        ("config.", ["config.yml"]),
        ("config.", ["config.yaml", "config.yml"]),
        ("config.yml", ["config.yaml"]),
        ("config.yaml", ["config.yml"]),
        ("config.txt", ["config.yaml"]),
        ("config.v1", ["config.v1.yml"]),
        ("config.v1", ["config.v1.yaml", "config.yaml"]),
        ("config.v1.", ["config.v1.yaml"]),
        ("a", ["a.yaml"]),
        ("ab", ["ab.yml"]),
    ],
)
def test_config_helper_missing_config_file_suggests_existing_yaml(
    config_helper, tmp_path, method, filename, alternatives
):
    file_path = tmp_path / filename
    for alternative in alternatives:
        (tmp_path / alternative).write_text("{}", encoding="utf-8")

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            getattr(config_helper, method)(str(file_path))

    suggestions = " or ".join(f"'{tmp_path / alternative}'" for alternative in alternatives)
    assert str(exc_info.value) == (
        f"Config file '{file_path}' does not exist. Did you mean {suggestions}?"
    )
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize(
    "filename, available_files, alternatives",
    [
        pytest.param(
            "test_confgi.yaml",
            ["test_config.yaml", "other_config.yaml"],
            ["test_config.yaml"],
            id="basename-typo",
        ),
        pytest.param(
            "device_config.txt",
            [
                "device_config.txts.yml",
                "device_config.txts.yaml",
                "device_config.yml",
                "device_config.yaml",
            ],
            ["device_config.yaml", "device_config.yml", "device_config.txts.yml"],
            id="exact-alternatives-before-fuzzy-limit-three",
        ),
    ],
)
def test_config_helper_missing_config_file_suggests_similar_files(
    config_helper, tmp_path, filename, available_files, alternatives
):
    file_path = tmp_path / filename
    for available_file in available_files:
        (tmp_path / available_file).write_text("{}", encoding="utf-8")

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper.update_session_with_file(str(file_path))

    suggestions = " or ".join(f"'{tmp_path / alternative}'" for alternative in alternatives)
    assert str(exc_info.value) == (
        f"Config file '{file_path}' does not exist. Did you mean {suggestions}?"
    )
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


def test_config_helper_limits_fuzzy_suggestions(config_helper, tmp_path):
    candidates = [tmp_path / f"test_config{index}.yaml" for index in range(1, 5)]
    for candidate in candidates:
        candidate.write_text("{}", encoding="utf-8")

    suggestions = config_helper._suggest_config_file_alternatives(
        tmp_path / "test_config.yaml", (".yaml", ".yml")
    )

    assert len(suggestions) == 3
    assert len(set(suggestions)) == 3
    assert set(suggestions) <= set(candidates)


def test_config_helper_missing_config_file_suggestions_exclude_unsupported_files_and_directories(
    config_helper, tmp_path
):
    file_path = tmp_path / "test_confgi.yaml"
    alternative = tmp_path / "test_config.yaml"
    for filename in [
        "test_config.yaml",
        "test_confgi.yml.bak",
        "test_config.txt",
        "test_config.YAML",
    ]:
        (tmp_path / filename).write_text("{}", encoding="utf-8")
    (tmp_path / "test_confgi1.yaml").mkdir()

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper.add_to_session(str(file_path))

    assert str(exc_info.value) == (
        f"Config file '{file_path}' does not exist. Did you mean '{alternative}'?"
    )
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("error_code", [errno.EACCES, errno.ENOTDIR])
def test_config_helper_missing_config_file_ignores_directory_listing_errors(
    config_helper, config_path_mock, tmp_path, error_code
):
    file_path = tmp_path / "config.yaml"
    error = OSError(error_code, os.strerror(error_code), str(tmp_path))

    config_path_mock.parent.iterdir.side_effect = error

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper.update_session_with_file(str(file_path))

    assert str(exc_info.value) == f"Config file '{file_path}' does not exist."
    config_path_mock.parent.iterdir.assert_called_once()
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


def test_config_helper_missing_config_file_with_missing_parent_directory(config_helper, tmp_path):
    file_path = tmp_path / "missing" / "config.yaml"

    with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
        with pytest.raises(DeviceConfigError) as exc_info:
            config_helper.add_to_session(str(file_path))

    assert str(exc_info.value) == f"Config file '{file_path}' does not exist."
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("method", ["update_session_with_file", "add_to_session"])
@pytest.mark.parametrize("error_code", [errno.ENAMETOOLONG, errno.EACCES])
@pytest.mark.parametrize("has_alternative", [False, True])
def test_config_helper_missing_config_file_ignores_suggestion_stat_errors(
    config_helper, tmp_path, method, error_code, has_alternative
):
    file_path = tmp_path / "config.yml"
    failing_candidate = tmp_path / "config.yml.yaml"
    alternative = tmp_path / "config.yaml"
    failing_candidate.write_text("{}", encoding="utf-8")
    if has_alternative:
        alternative.write_text("{}", encoding="utf-8")

    original_is_file = pathlib.Path.is_file

    def is_file(candidate):
        if candidate == failing_candidate:
            raise OSError(error_code, os.strerror(error_code), str(candidate))
        return original_is_file(candidate)

    with mock.patch(
        "bec_lib.config_helper.pathlib.Path.is_file", autospec=True, side_effect=is_file
    ) as mock_is_file:
        with mock.patch("bec_lib.config_helper.open", side_effect=AssertionError) as mock_open:
            with pytest.raises(DeviceConfigError) as exc_info:
                getattr(config_helper, method)(str(file_path))

    expected_message = f"Config file '{file_path}' does not exist."
    if has_alternative:
        expected_message += f" Did you mean '{alternative}'?"
    assert str(exc_info.value) == expected_message
    mock_is_file.assert_any_call(failing_candidate)
    mock_open.assert_not_called()
    config_helper._connector.send.assert_not_called()
    assert config_helper._base_path_recovery is None


@pytest.mark.parametrize("filename", ["config", "config."])
def test_config_helper_missing_config_file_does_not_suggest_directory(
    config_helper, tmp_path, filename
):
    file_path = tmp_path / filename
    (tmp_path / "config.yaml").mkdir()
    (tmp_path / "config.yml").mkdir()

    with pytest.raises(DeviceConfigError) as exc_info:
        config_helper._load_config_from_file(str(file_path))

    assert str(exc_info.value) == f"Config file '{file_path}' does not exist."


def test_config_helper_add_to_session(config_helper):
    with mock.patch.object(config_helper, "send_config_request") as mock_send_config_request:
        with mock.patch.object(
            config_helper, "_load_config_from_file"
        ) as mock_load_config_from_file:
            mock_load_config_from_file.return_value = {
                "samx": {
                    "deviceClass": "ophyd_devices.SimPositioner",
                    "enabled": True,
                    "readOnly": False,
                    "readoutPriority": "baseline",
                }
            }
            config_helper.add_to_session("test.yaml")
            mock_send_config_request.assert_called_once()
            assert mock_send_config_request.call_args.kwargs["action"] == "add"


def test_config_helper_save_current_session(config_helper):
    config = [
        {
            "id": "648c817f67d3c7cd6a354e8e",
            "createdAt": "2023-06-16T15:36:31.215Z",
            "createdBy": "unknown user",
            "name": "pinz",
            "sessionId": "648c817d67d3c7cd6a354df2",
            "enabled": True,
            "readOnly": False,
            "deviceClass": "SimPositioner",
            "deviceTags": {"user motors"},
            "deviceConfig": {
                "delay": 1,
                "labels": "pinz",
                "limits": [-50, 50],
                "name": "pinz",
                "tolerance": 0.01,
                "update_frequency": 400,
            },
            "readoutPriority": "baseline",
            "onFailure": "retry",
        },
        {
            "id": "648c817f67d3c7cd6a354ec5",
            "createdAt": "2023-06-16T15:36:31.764Z",
            "createdBy": "unknown user",
            "name": "transd",
            "sessionId": "648c817d67d3c7cd6a354df2",
            "enabled": True,
            "readOnly": False,
            "deviceClass": "SimMonitor",
            "deviceTags": {"beamline"},
            "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
            "readoutPriority": "monitored",
            "onFailure": "retry",
        },
    ]
    msg = messages.AvailableResourceMessage(resource=config)
    with mock.patch("builtins.open", mock.mock_open()) as mock_open:
        with mock.patch.object(config_helper._device_manager.connector, "get") as mock_get:
            mock_get.return_value = msg
            config_helper.save_current_session("test.yaml")
            out_data = {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": ["user motors"],
                    "enabled": True,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": ["beamline"],
                    "enabled": True,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                },
            }
            call = mock_open().write.call_args[0][0]
            assert yaml.safe_load(call) == out_data


def test_config_helper_save_current_session_does_not_report_tag_conflicts_without_split(
    config_helper, tmp_path, capsys
):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "alpha": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"tag one"},
                "enabled": True,
                "readoutPriority": "baseline",
            },
            "beta": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"tag/one"},
                "enabled": True,
                "readoutPriority": "baseline",
            },
        }

        config_helper.save_current_session(str(tmp_path / "config.yaml"))

    output = capsys.readouterr().out

    assert "Multiple tags map to the same export filename" not in output
    assert f"Config was written to {tmp_path / 'config.yaml'}." in output


def test_config_helper_save_current_session_split_by_tag(config_helper, tmp_path):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "pinz": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"user motors"},
                "enabled": True,
                "deviceConfig": {"limits": [-50, 50]},
                "readoutPriority": "baseline",
            },
            "eiger": {
                "deviceClass": "SimCamera",
                "deviceTags": {"detector", "beamline"},
                "enabled": True,
                "deviceConfig": {"device_access": True},
                "readoutPriority": "async",
            },
            "meta": {
                "deviceClass": "SimSignal",
                "enabled": True,
                "deviceConfig": {},
                "readoutPriority": "baseline",
            },
        }

        output_target = tmp_path / "main.yaml"
        config_helper.save_current_session(str(output_target), split_by_tag=True)

    split_dir = tmp_path / "main"
    output_file = split_dir / "main.yaml"
    user_motors_file = split_dir / "user_motors.yaml"
    beamline_file = split_dir / "beamline.yaml"
    misc_file = split_dir / "misc.yaml"

    assert output_file.exists()
    assert split_dir.exists()
    assert user_motors_file.exists()
    assert not (split_dir / "detector.yaml").exists()
    assert beamline_file.exists()
    assert misc_file.exists()

    assert output_file.read_text() == (
        "beamline:\n"
        "  - !include ./beamline.yaml\n"
        "\n"
        "misc:\n"
        "  - !include ./misc.yaml\n"
        "\n"
        "user motors:\n"
        "  - !include ./user_motors.yaml\n"
    )

    assert set(yaml.safe_load(user_motors_file.read_text()).keys()) == {"pinz"}
    assert set(yaml.safe_load(beamline_file.read_text()).keys()) == {"eiger"}
    assert set(yaml.safe_load(misc_file.read_text()).keys()) == {"meta"}


def test_config_helper_save_current_session_split_by_tag_included_tags(config_helper, tmp_path):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "pinz": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"user motors"},
                "enabled": True,
                "deviceConfig": {"limits": [-50, 50]},
                "readoutPriority": "baseline",
            },
            "eiger": {
                "deviceClass": "SimCamera",
                "deviceTags": {"detector", "beamline"},
                "enabled": True,
                "deviceConfig": {"device_access": True},
                "readoutPriority": "async",
            },
            "meta": {
                "deviceClass": "SimSignal",
                "enabled": True,
                "deviceConfig": {},
                "readoutPriority": "baseline",
            },
        }

        output_target = tmp_path / "filtered.yaml"
        config_helper.save_current_session(
            str(output_target), split_by_tag=True, included_tags=["beamline", "untagged"]
        )

    split_dir = tmp_path / "filtered"
    output_file = split_dir / "main.yaml"
    beamline_file = split_dir / "beamline.yaml"
    misc_file = split_dir / "misc.yaml"

    assert output_file.exists()
    assert beamline_file.exists()
    assert misc_file.exists()
    assert not (split_dir / "detector.yaml").exists()
    assert not (split_dir / "untagged.yaml").exists()
    assert not (split_dir / "user_motors.yaml").exists()

    assert output_file.read_text() == (
        "beamline:\n" "  - !include ./beamline.yaml\n" "\n" "misc:\n" "  - !include ./misc.yaml\n"
    )

    assert set(yaml.safe_load(beamline_file.read_text()).keys()) == {"eiger"}
    assert set(yaml.safe_load(misc_file.read_text()).keys()) == {"meta", "pinz"}


def test_config_helper_split_config_by_tag_uses_included_tags_order(config_helper):
    split_config = config_helper._split_config_by_tag(
        {
            "eiger": {
                "deviceClass": "SimCamera",
                "deviceTags": ["beamline", "detector"],
                "enabled": True,
                "readoutPriority": "async",
            }
        },
        included_tags=["detector", "beamline"],
    )

    assert set(split_config) == {"detector"}
    assert set(split_config["detector"]) == {"eiger"}


def test_config_helper_save_current_session_split_by_tag_custom_remaining_devices_tag(
    config_helper, tmp_path
):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "pinz": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"user motors"},
                "enabled": True,
                "deviceConfig": {"limits": [-50, 50]},
                "readoutPriority": "baseline",
            },
            "eiger": {
                "deviceClass": "SimCamera",
                "deviceTags": {"beamline"},
                "enabled": True,
                "deviceConfig": {"device_access": True},
                "readoutPriority": "async",
            },
            "meta": {
                "deviceClass": "SimSignal",
                "enabled": True,
                "deviceConfig": {},
                "readoutPriority": "baseline",
            },
        }

        output_target = tmp_path / "filtered.yaml"
        config_helper.save_current_session(
            str(output_target),
            split_by_tag=True,
            included_tags=["beamline"],
            remaining_devices_tag="other",
        )

    split_dir = tmp_path / "filtered"
    output_file = split_dir / "main.yaml"
    other_file = split_dir / "other.yaml"

    assert output_file.read_text() == (
        "beamline:\n" "  - !include ./beamline.yaml\n" "\n" "other:\n" "  - !include ./other.yaml\n"
    )
    assert other_file.exists()
    assert not (split_dir / "misc.yaml").exists()
    assert set(yaml.safe_load(other_file.read_text()).keys()) == {"meta", "pinz"}


def test_config_helper_split_config_by_tag_sorts_devices(config_helper):
    split_config = config_helper._split_config_by_tag(
        {
            "zebra": {
                "deviceClass": "SimPositioner",
                "deviceTags": ["beamline"],
                "enabled": True,
                "readoutPriority": "baseline",
            },
            "alpha": {
                "deviceClass": "SimPositioner",
                "deviceTags": ["beamline"],
                "enabled": True,
                "readoutPriority": "baseline",
            },
            "middle": {
                "deviceClass": "SimPositioner",
                "deviceTags": ["beamline"],
                "enabled": True,
                "readoutPriority": "baseline",
            },
        }
    )

    assert list(split_config["beamline"]) == ["alpha", "middle", "zebra"]


def test_config_helper_save_current_session_split_by_tag_directory_target(config_helper, tmp_path):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "pinz": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"user motors"},
                "enabled": True,
                "deviceConfig": {"limits": [-50, 50]},
                "readoutPriority": "baseline",
            }
        }

        output_dir = tmp_path / "tsts"
        config_helper.save_current_session(str(output_dir), split_by_tag=True)

    manifest_file = output_dir / "main.yaml"
    tag_file = output_dir / "user_motors.yaml"

    assert output_dir.exists()
    assert manifest_file.exists()
    assert tag_file.exists()
    assert manifest_file.read_text() == ("user motors:\n" "  - !include ./user_motors.yaml\n")
    assert set(yaml.safe_load(tag_file.read_text()).keys()) == {"pinz"}


def test_config_helper_save_current_session_split_by_tag_prints_conflicting_tags(
    config_helper, tmp_path, capsys
):
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "alpha": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"tag one"},
                "enabled": True,
                "readoutPriority": "baseline",
            },
            "beta": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"tag/one"},
                "enabled": True,
                "readoutPriority": "baseline",
            },
        }

        config_helper.save_current_session(str(tmp_path / "conflicts.yaml"), split_by_tag=True)

    split_dir = tmp_path / "conflicts"
    output = capsys.readouterr().out

    assert (
        "Multiple tags map to the same export filename 'tag_one.yaml': tag one, tag/one" in output
    )
    assert (split_dir / "tag_one.yaml").exists()
    assert (split_dir / "tag_one_2.yaml").exists()
    assert (split_dir / "main.yaml").read_text() == (
        "tag one:\n"
        "  - !include ./tag_one.yaml\n"
        "\n"
        "tag/one:\n"
        "  - !include ./tag_one_2.yaml\n"
    )


def test_config_helper_save_current_session_split_by_tag_expands_user(
    config_helper, tmp_path, monkeypatch
):
    monkeypatch.setenv("HOME", str(tmp_path))
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached"
    ) as mock_get_config:
        mock_get_config.return_value = {
            "pinz": {
                "deviceClass": "SimPositioner",
                "deviceTags": {"user motors"},
                "enabled": True,
                "deviceConfig": {"limits": [-50, 50]},
                "readoutPriority": "baseline",
            }
        }

        config_helper.save_current_session("~/tagged.yaml", split_by_tag=True)

    split_dir = tmp_path / "tagged"
    assert (split_dir / "main.yaml").exists()
    assert (split_dir / "user_motors.yaml").exists()


def test_send_config_request_raises_with_empty_config(config_helper):
    with pytest.raises(DeviceConfigError):
        config_helper.send_config_request(action="update")
        config_helper.wait_for_config_reply.assert_called_once_with(mock.ANY)


def test_send_config_request(config_helper):
    config_helper.send_config_request(action="update", config={"test": "test"})
    config_helper.wait_for_config_reply.return_value = messages.RequestResponseMessage(
        accepted=True, message={"msg": "test"}
    )
    config_helper.wait_for_config_reply.assert_called_once_with(
        mock.ANY, timeout=32, send_cancel_on_interrupt=True
    )
    config_helper.wait_for_service_response.assert_called_once_with(mock.ANY, 32)


def test_send_config_request_raises_for_rejected_update(config_helper):
    config_helper.wait_for_config_reply.return_value = messages.RequestResponseMessage(
        accepted=False, message={"msg": "test"}
    )
    with pytest.raises(DeviceConfigError):
        config_helper.send_config_request(action="update", config={"test": "test"})
        config_helper.wait_for_config_reply.assert_called_once_with(mock.ANY)


def test_wait_for_config_reply(config_helper_plain):
    config_helper_plain._connector.get.return_value = messages.RequestResponseMessage(
        accepted=True, message={"msg": "test"}
    )

    res = config_helper_plain.wait_for_config_reply("test")
    assert res == messages.RequestResponseMessage(accepted=True, message={"msg": "test"})


def test_wait_for_config_raises_timeout(config_helper_plain):
    config_helper_plain._connector.get.return_value = None

    with pytest.raises(DeviceConfigError):
        config_helper_plain.wait_for_config_reply("test", timeout=0.3)


def test_wait_for_service_response(config_helper):
    config_helper._connector.lrange.side_effect = [
        [],
        [
            messages.ServiceResponseMessage(
                response={"service": "DeviceServer"}, metadata={"RID": "test"}
            ),
            messages.ServiceResponseMessage(
                response={"service": "ScanServer"}, metadata={"RID": "test"}
            ),
        ],
    ]

    config_helper.wait_for_service_response("test", timeout=0.3)


def test_wait_for_service_response_raises_timeout(config_helper_plain):
    config_helper = config_helper_plain
    config_helper._connector.lrange.return_value = []

    with pytest.raises(DeviceConfigError):
        config_helper.wait_for_service_response("test", timeout=0.3)


def test_wait_for_service_response_handles_one_by_one(config_helper_plain):
    mock_msg_1, mock_msg_2, mock_msg_3 = (mock.MagicMock(), mock.MagicMock(), mock.MagicMock())
    mock_msg_1.content = {"response": {"service": "DeviceServer"}}
    mock_msg_2.content = {"response": {"service": "ScanServer"}}
    mock_msg_3.content = {"response": {"service": "ServiceName123"}}

    config_helper = config_helper_plain
    connector = config_helper._connector
    config_helper._service_name = "ServiceName123"
    connector.lrange = mock.MagicMock(
        side_effect=[(mock_msg_1,), (mock_msg_1, mock_msg_2), (mock_msg_1, mock_msg_2, mock_msg_3)]
    )

    config_helper.wait_for_service_response("test", timeout=0.3)


def test_update_base_path_recovery(config_helper_plain):
    with mock.patch("bec_lib.bec_service.SERVICE_CONFIG") as mock_service_config:
        with mock.patch("bec_lib.config_helper.DeviceConfigWriter") as mock_device_config_writer:
            config = ServiceConfigModel(**{"log_writer": {"base_path": "./"}}).model_dump()
            mock_service_config.config = config
            config_helper = config_helper_plain
            dir_path = os.path.join(
                config["log_writer"]["base_path"], "device_configs/recovery_configs"
            )
            instance = mock_device_config_writer.get_recovery_directory
            instance.return_value = dir_path
            config_helper._update_base_path_recovery()
            assert mock_device_config_writer.call_args == mock.call(config["log_writer"])
            mock_service_config.config = {}
            with pytest.raises(ServiceConfigError):
                config_helper._update_base_path_recovery()


@pytest.mark.parametrize(
    "new_config, current_config, expected_conflicts",
    [
        (
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                },
            },
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": True,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                },
            },
            {"pinz": {"readOnly": {"new": False, "current": True}}},
        ),
        (
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                },
            },
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-20, 20],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                },
            },
            {"pinz": {"deviceConfig": {"limits": {"new": [-50, 50], "current": [-20, 20]}}}},
        ),
        (
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                },
            },
            {
                "pinz": {
                    "deviceClass": "SimPositioner",
                    "deviceTags": {"user motors"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {
                        "delay": 1,
                        "labels": "pinz",
                        "limits": [-50, 50],
                        "name": "pinz",
                        "tolerance": 0.01,
                        "update_frequency": 400,
                    },
                    "readoutPriority": "baseline",
                    "onFailure": "retry",
                },
                "transd": {
                    "deviceClass": "SimMonitor",
                    "deviceTags": {"beamline"},
                    "enabled": True,
                    "readOnly": False,
                    "deviceConfig": {"labels": "transd", "name": "transd", "tolerance": 0.5},
                    "readoutPriority": "monitored",
                    "onFailure": "retry",
                    "userParameter": {"in": 123},
                },
            },
            {"transd": {"userParameter": {"in": {"new": None, "current": 123}}}},
        ),
    ],
)
def test_config_helper_get_config_conflicts(
    config_helper: ConfigHelper, new_config: dict, current_config: dict, expected_conflicts: dict
):

    config_in_redis = []
    for dev_name, dev_cfg in current_config.items():
        config = {}
        config["name"] = dev_cfg.pop("name", dev_name)
        config.update(dev_cfg)
        config_in_redis.append(config)
    with mock.patch.object(config_helper._device_manager.connector, "get") as mock_get:
        mock_get.return_value = messages.AvailableResourceMessage(resource=config_in_redis)
        conflicts = config_helper._get_config_conflicts(new_config)
        assert conflicts == expected_conflicts


def test_format_value_for_display(config_helper):
    """Test value formatting for display in conflict resolution."""
    # Test None
    assert config_helper._format_value_for_display(None) == "None"

    # Test list (should be single line)
    result = config_helper._format_value_for_display([1, 2, 3])
    assert "\n" not in result
    assert "1" in result and "2" in result and "3" in result

    # Test dict (can be multi-line)
    result = config_helper._format_value_for_display({"key": "value"})
    assert "key" in result and "value" in result

    # Test set
    result = config_helper._format_value_for_display({"a", "b"})
    assert "\n" not in result

    # Test string
    assert config_helper._format_value_for_display("test") == "test"


def test_apply_config_value_simple(config_helper):
    """Test applying a simple config value."""
    config = {}
    config_helper._apply_config_value(config, "device1", "enabled", None, True)
    assert config == {"device1": {"enabled": True}}


def test_apply_config_value_nested(config_helper):
    """Test applying a nested config value."""
    config = {}
    config_helper._apply_config_value(config, "device1", "deviceConfig", "timeout", 30)
    assert config == {"device1": {"deviceConfig": {"timeout": 30}}}

    # Add another nested value to same device
    config_helper._apply_config_value(config, "device1", "deviceConfig", "delay", 5)
    assert config == {"device1": {"deviceConfig": {"timeout": 30, "delay": 5}}}


def test_apply_all_current_values(config_helper):
    """Test applying all current values for conflicts."""
    config = {
        "device1": {"enabled": True, "deviceConfig": {"timeout": 30}},
        "device2": {"readOnly": False},
    }

    conflicts = {
        "device1": {
            "enabled": {"new": True, "current": False},
            "deviceConfig": {
                "timeout": {"new": 30, "current": 60},
                "delay": {"new": 5, "current": 10},
            },
        },
        "device2": {"readOnly": {"new": False, "current": True}},
    }

    config_helper._apply_all_current_values(config, conflicts)

    # All values should now be the "current" values
    assert config["device1"]["enabled"] is False
    assert config["device1"]["deviceConfig"]["timeout"] == 60
    assert config["device1"]["deviceConfig"]["delay"] == 10
    assert config["device2"]["readOnly"] is True


def test_merge_conflicts_accept_all(config_helper):
    """Test accepting all new values in conflict resolution."""
    config = {"device1": {"enabled": True}}
    conflicts = {"device1": {"enabled": {"new": True, "current": False}}}

    with mock.patch("bec_lib.config_helper.Prompt.ask", return_value="a"):
        config_helper._merge_conflicts_with_user_input(config, conflicts)

    # Config should still have new value (no changes needed)
    assert config["device1"]["enabled"] is True


def test_merge_conflicts_keep_all(config_helper):
    """Test keeping all current values in conflict resolution."""
    config = {"device1": {"enabled": True}}
    conflicts = {"device1": {"enabled": {"new": True, "current": False}}}

    with mock.patch("bec_lib.config_helper.Prompt.ask", return_value="k"):
        config_helper._merge_conflicts_with_user_input(config, conflicts)

    # Config should now have current value
    assert config["device1"]["enabled"] is False


def test_merge_conflicts_individual_resolution(config_helper):
    """Test individual conflict resolution."""
    config = {"device1": {"enabled": True}}
    conflicts = {"device1": {"enabled": {"new": True, "current": False}}}

    # Mock: first prompt returns "r" for individual, second returns "k" to keep current
    with mock.patch("bec_lib.config_helper.Prompt.ask", side_effect=["r", "k"]):
        config_helper._merge_conflicts_with_user_input(config, conflicts)

    # Config should have current value after individual resolution
    assert config["device1"]["enabled"] is False


def test_config_source_tracks_winning_definition(config_helper, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    main = tmp_path / "main.yaml"
    group = tmp_path / "group.yaml"
    motors = tmp_path / "motors.yaml"
    main.write_text("samx: {}\nsamy: {source: stale}\ngroups: [!include group.yaml]\n")
    group.write_text("samz: {}\nmotors: !include motors.yaml\n")
    motors.write_text("samx: {enabled: true}\n")

    config = config_helper._load_config_from_file("main.yaml")

    assert config == {
        "samx": {"enabled": True, "source": str(motors.resolve())},
        "samy": {"source": str(main.resolve())},
        "samz": {"source": str(group.resolve())},
    }


def test_config_source_is_runtime_metadata(config_helper, tmp_path):
    path = tmp_path / "motor.yaml"
    path.write_text("samx: {enabled: true, deviceClass: Motor, readoutPriority: monitored}\n")
    with mock.patch.object(config_helper, "send_config_request") as send:
        config_helper.add_to_session(str(path))
    config = send.call_args.kwargs["config"]
    assert config["samx"]["source"] == str(path.resolve())

    other = {"samx": {**config["samx"], "source": "/other.yaml", "deviceConfig": {}}}
    with mock.patch.object(
        config_helper._device_manager, "get_device_config_cached", return_value=other
    ):
        assert config_helper._get_config_conflicts(config) == {}
        config_helper.save_current_session(str(path))
    assert "source" not in yaml.safe_load(path.read_text())["samx"]
    assert other["samx"]["source"] == "/other.yaml"
