# @bec-project/bec-lib

Read and write [Beamline Experiment Control (BEC)](https://bec.readthedocs.io)
messages in TypeScript. Use the library to display scan progress, inspect the
queue, or monitor beamline states in a web app or Node.js service.

```sh
npm install @bec-project/bec-lib
```

## Read a scan update

Pass the MessagePack bytes from your connection to
`MsgpackSerialization.loads()`. It accepts a `Uint8Array`, including a Node.js
`Buffer`, and returns one message or an array for a bundle.

```ts
import { MsgpackSerialization } from "@bec-project/bec-lib";

function onUpdate(payload: Uint8Array) {
  const result = MsgpackSerialization.loads(payload);
  for (const message of Array.isArray(result) ? result : [result]) {
    switch (message.msg_type) {
      case "progress_message":
        const { metadata, value, max_value } = message;
        const scanId = metadata instanceof Map ? metadata.get("scan_id") : metadata.scan_id;
        console.log(scanId, value, "/", max_value);
        break;
      case "scan_status":
        console.log(message.scan_id, message.status);
        break;
      case "scan_queue_status":
        const queue = message.queue.primary;
        console.log(queue.status, queue.info.length, "queue entries");
        break;
      case "beamline_state_message":
        console.log(message.label, message.status);
        break;
    }
  }
}
```

Use `scan_status` to determine how a scan ended. A device can report
`done` before the scan closes. If your connection also carries unsupported
message types, catch decoding errors around `loads()` so you can continue
processing later updates.

## Find endpoints

Use `MessageEndpoints` to look up the topics to subscribe to with your own
transport. Each helper returns the topic in `endpoint` and the Python message
class name in `message_type`.

```ts
import { MessageEndpoints } from "@bec-project/bec-lib";

const topics = [
  MessageEndpoints.scan_progress(),
  MessageEndpoints.scan_status(),
  MessageEndpoints.scan_queue_status(),
  MessageEndpoints.beamline_state("shutter"),
].map(topic => topic.endpoint);
```

Replace `"shutter"` with a state name from your beamline. The endpoint
catalog includes all Python endpoints. Decoding supports a subset of BEC
messages used by the IPython client and BEC Widgets.

## Write a message

`dumps()` returns a `Uint8Array` ready to send. Pass an array of messages
to send them as a bundle.

Decoding converts NumPy scalars and enums to JavaScript values. Writing
those values can change their original Python types. If you need to forward
a message unchanged, send the original bytes.

For a nested message in an untyped field such as `VariableMessage.value`,
use `asMessage(message)` when writing it. Otherwise an ordinary object in
that field is sent as a dictionary.

```ts
import { MsgpackSerialization, VariableMessage } from "@bec-project/bec-lib";

const bytes = MsgpackSerialization.dumps({
  msg_type: "var_message",
  metadata: {},
  value: 42,
});

const result = MsgpackSerialization.loads(bytes);
if (VariableMessage.validate(result)) {
  console.log(result.value); // 42
}
```

## Working with detector data

Dictionaries with only text keys arrive as plain objects. If a dictionary
contains binary keys, it arrives as a `Map` with strings and `Uint8Array`
keys. Check `instanceof Map` before reading fields such as `metadata`.

Numeric NumPy arrays arrive as `NDArray` objects. Use `shape` for the
dimensions, `dtype` for the element type and byte order, and `data` for the
raw bytes. Structured and object arrays are unsupported. Large integers
outside JavaScript’s safe integer range arrive as `bigint`.
