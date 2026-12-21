"""Evaluate every Python endpoint with distinct sample arguments for Vitest."""

from __future__ import annotations

import inspect
import json

from bec_lib.endpoints import MessageEndpoints

fixtures = {}
for name, method in inspect.getmembers(MessageEndpoints, inspect.isfunction):
    method = inspect.unwrap(method)
    args = [
        42 if param.annotation in ("int", int) else f"sample-{param.name}"
        for param in inspect.signature(method).parameters.values()
    ]
    info = method(*args)
    fixtures[name] = {
        "args": args,
        "expected": {"endpoint": info.endpoint, "message_type": info.message_type.__name__},
    }

print(json.dumps(fixtures))
