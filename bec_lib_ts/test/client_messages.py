"""Real Python fixtures for the IPython client and BEC Widgets message contracts."""

from __future__ import annotations

import base64
import json
import sys

import numpy as np

from bec_lib import messages as m
from bec_lib.serialization import MsgpackSerialization


def _fixtures() -> list[m.BECMessage]:
    """Build representative payloads covering the client message definitions."""
    request = m.ScanQueueMessage(scan_type="line_scan", parameter={"args": {"samx": [0, 1]}})
    entry = m.QueueInfoEntry(
        queue_id="q",
        scan_id=["s"],
        scan_number=[1],
        is_scan=[True],
        status="RUNNING",
        request_blocks=[
            {
                "msg": request,
                "RID": "r",
                "readout_priority": {},
                "is_scan": True,
                "scan_number": 1,
                "scan_id": "s",
            }
        ],
    )
    instruction = m.DeviceInstructionMessage(device="samx", action="read", parameter={})
    point = m.ScanMessage(point_id=1, scan_id="s", data={"samx": {"value": np.float32(1.25)}})
    dap = m.DAPRequestMessage(dap_cls="fit", dap_type="on_demand", config={})
    experiment = m.ExperimentInfoMessage(
        realm_id="r",
        proposal="p",
        title="demo",
        firstname="A",
        lastname="B",
        email="",
        account="a",
        pi_firstname="A",
        pi_lastname="B",
        pi_email="",
        pi_account="a",
        eaccount="e",
        pgroup="p",
        abstract="",
    )
    session = m.SessionInfoMessage(name="demo", experiment=experiment)
    scalars = [
        np.bool_(False),
        np.int8(-5),
        np.uint8(250),
        np.int16(-32000),
        np.uint16(64000),
        np.int32(-2000000),
        np.uint32(2**32 - 1),
        np.int64(42),
        np.int64(-(2**63)),
        np.uint64(2**64 - 1),
        np.float16(0.5),
        np.float32(1.25),
        np.float64(2.5),
        np.complex64(1 + 2j),
        np.complex128(3 - 4j),
    ]
    return [
        m.ScanStatusMessage(scan_id="s", status="open", info={}, scan_type="fly"),
        m.ScanQueueStatusMessage(queue={"primary": {"status": "RUNNING", "info": [entry]}}),
        m.ProgressMessage(value=1, max_value=2, done=False),
        m.VariableMessage(value=scalars),
        m.ClientRestartMessage(reason="test"),
        m.BundleMessage(messages=[point]),
        point,
        m.DeviceMessage(
            signals={"samx": {"value": np.int64(2**60 + 1), "timestamp": 0.5}},
            metadata={
                "async_update": m.DeviceAsyncUpdate(
                    type="add_slice", max_shape=[None, 1024], index=0
                ).model_dump()
            },
        ),
        m.DeviceReqStatusMessage(device="samx", request_id="r", success=True),
        m.ScanHistoryMessage(
            scan_id="s",
            scan_number=1,
            dataset_number=1,
            file_path="scan.h5",
            exit_status="closed",
            start_time=0,
            end_time=1,
            scan_name="line_scan",
            stored_data_info={"samx": {"x": {"shape": [10], "dtype": "<f8"}}},
        ),
        m.ScanQueueHistoryMessage(status="closed", queue_id="q", info=entry),
        request,
        m.ScanHookMessage(scan_id="s", hook="read", instructions=[instruction]),
        instruction,
        m.RequestResponseMessage(accepted=True, message={"result": "ok"}),
        m.ClientInfoMessage(message="Hello"),
        m.AlarmMessage(
            severity=1,
            info={
                "error_message": "stop",
                "compact_error_message": None,
                "exception_type": "RuntimeError",
            },
        ),
        m.LogMessage(log_type="warning", log_msg={"message": "warning"}),
        m.StatusMessage(
            name="scan_server",
            status=m.BECStatus.BUSY,
            info=m.ServiceInfo(user="test", hostname="localhost"),
        ),
        m.FileMessage(file_path="scan.h5", done=True, successful=True),
        m.ScanRestartMessage(original_scan_id="s", scan_msg=request),
        m.AvailableBeamlineStatesMessage(
            states=[{"name": "beam", "state_type": "test", "parameters": {}}]
        ),
        m.AvailableResourceMessage(resource={"names": ["samx"]}),
        m.BeamlineStateMessage(name="beam", status="valid", label="OK"),
        m.BuiltinActorStateUpdatedNotification(actor_name="test"),
        dap,
        m.DAPResponseMessage(success=True, data=({"x": 1},), dap_request=dap),
        m.DeploymentInfoMessage(
            deployment_id="d",
            name="demo",
            active_session=session,
            messaging_config={name: {"enabled": False} for name in ["signal", "teams", "scilog"]},
        ),
        m.DeviceInfoMessage(device="samx", info={}),
        m.DeviceInitializationProgressMessage(
            device="samx", finished=True, success=True, index=1, total=1
        ),
        m.DevicePreviewMessage(
            device="det", signal="image", data=np.arange(6, dtype="<u2").reshape(2, 3)
        ),
        m.FeedbackMessage(feedback="ok", rating=4, username="test"),
        m.GUIInstructionMessage(action="show", parameter={}),
        m.GUIRegistryStateMessage(state={"widget": {"name": "test"}}),
        m.ROIAvailableAnalysisMessage(
            device="det",
            signal="image",
            config={
                "available_operations": ["sum"],
                "waveform_results": [],
                "scalar_results": ["sum"],
            },
        ),
        m.ROIConfigurationMessage(
            device="det",
            signal="image",
            name="roi",
            active=True,
            roi_config={"x": 1, "y": 2, "width": 3, "height": 4},
            selected_operations=["sum"],
        ),
        m.ScanQueueModificationMessage(action="pause", parameter={}, request_id="r"),
        m.ScriptExecutionInfoMessage(script_id="script", status="running", current_lines=[1]),
        m.ServiceRequestMessage(action="reload_scans"),
        experiment,
        session,
        m.ServiceMetricMessage(name="worker", metrics={"cpu": 0.1}),
        m.ScanQueueOrderMessage(scan_id="s", action="move_up"),
    ]


if "--verify" in sys.argv:
    fixtures, output = json.load(sys.stdin)
    for name, payload in fixtures.items():
        original = MsgpackSerialization.loads(base64.b64decode(payload))
        actual = MsgpackSerialization.loads(base64.b64decode(output[name]))
        assert type(actual) is type(original), name
        if isinstance(actual, m.StatusMessage):
            assert actual.status is m.BECStatus.BUSY
        if isinstance(actual, m.ScanQueueStatusMessage):
            assert isinstance(actual.queue["primary"], m.ScanQueueStatus)

        if isinstance(original, list):
            assert actual == original
        else:
            np.testing.assert_equal(actual.model_dump(), original.model_dump(), err_msg=name)

    scalar = MsgpackSerialization.loads(base64.b64decode(output["explicit"]))
    assert type(scalar.value) is np.float32 and scalar.value == 1.25
    model = MsgpackSerialization.loads(base64.b64decode(output["custom"]))
    assert model == m.VariableMessage(value={"a": 2})
else:
    print(
        json.dumps(
            {
                type(msg).__name__: base64.b64encode(MsgpackSerialization.dumps(msg)).decode()
                for msg in _fixtures()
            }
        )
    )
