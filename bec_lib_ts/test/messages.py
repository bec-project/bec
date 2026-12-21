"""Emit native fixtures from the BEC version under test."""

import base64
import json
import sys

import numpy as np

from bec_lib.messages import (
    BundleMessage,
    ClientRestartMessage,
    ProgressMessage,
    ScanQueueStatusMessage,
    ScanStatusMessage,
    VariableMessage,
)
from bec_lib.serialization import MsgpackSerialization

messages = [
    ScanStatusMessage(
        scan_id="s1",
        scan_name="energy_scan",
        scan_number=42,
        status="open",
        num_points=121,
        info={"positions": np.array([1.0, 2.0]), "raw": b"\x00\xff"},
    ),
    ScanQueueStatusMessage(
        queue={
            "primary": {
                "status": "RUNNING",
                "info": [
                    {
                        "queue_id": "q1",
                        "scan_id": ["s1"],
                        "scan_number": [42],
                        "request_blocks": [],
                        "is_scan": [True],
                        "status": "RUNNING",
                    }
                ],
            },
            "secondary": {"status": "PAUSED", "info": []},
        }
    ),
    VariableMessage(value=1),
]

messages += [
    BundleMessage(messages=[messages[-1], ClientRestartMessage(reason="update")]),
    VariableMessage(value={"items": [ClientRestartMessage(reason="nested"), {1, 2}]}),
    ProgressMessage(
        value=12.5,
        max_value=100,
        done=False,
        metadata={"scan_id": "s1", "RID": "r1", "queue_id": "q1", "status": "open"},
    ),
]

if "--verify" in sys.argv:
    # Decode the TypeScript output using the actual Python transport and models.
    payloads = json.load(sys.stdin)
    scan, queue, bundle, nested, created = [
        MsgpackSerialization.loads(base64.b64decode(payload)) for payload in payloads
    ]
    assert isinstance(scan, ScanStatusMessage)
    assert scan.scan_id == "s1" and scan.info["raw"] == b"\x00\xff"
    assert isinstance(scan.info["positions"], np.ndarray)
    np.testing.assert_array_equal(scan.info["positions"], np.array([1.0, 2.0]))
    assert isinstance(queue, ScanQueueStatusMessage)
    assert queue.queue["primary"].status == "RUNNING"
    assert bundle == messages[3].messages
    assert nested == messages[4]
    assert created == VariableMessage(value="from TypeScript", metadata={"source": "test"})
else:
    print(json.dumps([base64.b64encode(MsgpackSerialization.dumps(m)).decode() for m in messages]))
