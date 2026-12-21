"""Python reference payloads for edge cases in the TypeScript wire format."""

from __future__ import annotations

import base64
import json
import sys

from bec_lib import messages as m
from bec_lib.serialization import MsgpackSerialization

plain = {"msg_type": "var_message", "metadata": {}, "value": 1}
fixtures = {
    "single_status": m.VariableMessage(value=m.BECStatus.RUNNING),
    "status_set": m.VariableMessage(value={m.BECStatus.IDLE, m.BECStatus.BUSY, 1}),
    "status": m.VariableMessage(value=[m.BECStatus.RUNNING, 2, {"status": m.BECStatus.IDLE}]),
    "scan": m.ScanMessage(point_id=0, scan_id="s", data={b"key": 3, "key": 4}),
    "metadata": m.VariableMessage(value=1, metadata={b"key": 1, "key": 2}),
    "aborted": m.ScanStatusMessage(scan_id="", status="aborted", info={}, timestamp=1.5),
    "binary": m.VariableMessage(
        value={
            b"key": 3,
            "key": 4,
            b"\xff": 5,
            "\0b0": "text",
            "child": m.ClientRestartMessage(reason="nested"),
        }
    ),
    "mixed": m.VariableMessage(
        value=[plain, m.VariableMessage(value=1), {"msg_type": "scan_status", "metadata": {}}]
    ),
    "integers": m.VariableMessage(value=[2**35 + 1, -(2**35 + 1), 2**53 - 1, 2**63, 2.5]),
}

if "--verify" in sys.argv:
    result = {
        key: MsgpackSerialization.loads(base64.b64decode(value))
        for key, value in json.load(sys.stdin).items()
    }
    assert result["integers"].value == fixtures["integers"].value
    assert result["binary"].value == {b"key": 3, "key": 4}
    assert isinstance(result["fresh"].value, dict)
    assert isinstance(result["reused"].value, dict)
    assert isinstance(result["marked"].value, m.ScanQueueMessage)
    assert result["request"].queue == "primary"
    assert result["request"].parameter == {"args": [None, None], "nullable": None}
    assert result["restart"].scan_msg == result["request"]
else:
    print(
        json.dumps(
            {
                key: base64.b64encode(MsgpackSerialization.dumps(msg)).decode()
                for key, msg in fixtures.items()
            }
        )
    )
