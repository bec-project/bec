import { decode, Encoder } from "@msgpack/msgpack";

import { createRegistry } from "./codecs";
import { isRecord } from "./validation";
import { validateMessage } from "./messages";
import type { BECMessage } from "./messages";
import type { SerializationRegistry } from "./serialization_registry";

const registry = createRegistry();

// The decoder stores maps as objects. Escape NUL-prefixed text keys so a
// temporary binary key can never overwrite a real key in the same packet.
function restoreKeys(value: unknown, keys: Uint8Array[], depth = 0): unknown {
  if (depth > 100) throw new RangeError("BEC nesting limit exceeded");
  const restore = (item: unknown) => restoreKeys(item, keys, depth + 1);
  if (Array.isArray(value)) return value.map(restore);
  if (!isRecord(value)) return value;
  const entries = Object.entries(value).map(([key, item]) => {
    const original = key.startsWith("\0b")
      ? keys[Number(key.slice(2))]
      : key.startsWith("\0")
        ? key.slice(1)
        : key;
    return [original, restore(item)] as const;
  });
  return entries.some(([key]) => typeof key !== "string")
    ? new Map(entries)
    : Object.fromEntries(entries);
}

/** Serialize BEC messages with the same top-level bundle semantics as Python. */
export const MsgpackSerialization = {
  loads(payload: Uint8Array, codecs: SerializationRegistry = registry): BECMessage | BECMessage[] {
    const keys: Uint8Array[] = [];
    let escaped = false;
    const raw = decode(payload, {
      useBigInt64: true,
      mapKeyConverter(key) {
        if (key instanceof Uint8Array) return "\0b" + (keys.push(Uint8Array.from(key)) - 1);
        if (typeof key === "string" && key.startsWith("\0")) {
          escaped = true;
          return "\0" + key;
        }
        if (typeof key === "string" || typeof key === "number") return key;
        throw new TypeError("Unsupported MessagePack key");
      },
      // Like Python's unpackb, allow at least one byte per item and two per map entry.
      maxArrayLength: payload.byteLength,
      maxMapLength: Math.floor(payload.byteLength / 2),
    });
    if (
      !isRecord(raw) ||
      !isRecord(raw.__bec_codec__) ||
      raw.__bec_codec__.encoder_name !== "BECMessage"
    ) {
      throw new TypeError("Expected a BEC message");
    }
    const message = codecs.decode(escaped || keys.length ? restoreKeys(raw, keys) : raw);
    validateMessage(message);
    return message.msg_type === "bundle_message" ? message.messages : message;
  },

  dumps(message: BECMessage | BECMessage[], codecs: SerializationRegistry = registry): Uint8Array {
    const root = Array.isArray(message)
      ? { msg_type: "bundle_message", metadata: {}, messages: message }
      : message;
    validateMessage(root);
    return pack(codecs.encode(root));
  },
};

// @msgpack/msgpack writes object keys as text. Only Maps and their ancestors
// need custom encoding so a sibling waveform can be written in a single call.
function markMapBranches(value: unknown, branches: WeakSet<object>): boolean {
  if (!(value instanceof Map) && !Array.isArray(value) && !isRecord(value)) return false;
  const children =
    value instanceof Map ? value.values() : Array.isArray(value) ? value : Object.values(value);
  let needsCustomEncoding = value instanceof Map;
  for (const child of children) {
    if (markMapBranches(child, branches)) needsCustomEncoding = true;
  }
  if (needsCustomEncoding) branches.add(value);
  return needsCustomEncoding;
}

function pack(value: unknown): Uint8Array {
  const encoder = new Encoder({ useBigInt64: true });
  const branches = new WeakSet<object>();
  if (!markMapBranches(value, branches)) return encoder.encode(value);
  const chunks: Uint8Array[] = [];

  function header(code: number, size: number) {
    const bytes = new Uint8Array(5);
    bytes[0] = code;
    new DataView(bytes.buffer).setUint32(1, size);
    chunks.push(bytes);
  }

  function write(item: unknown) {
    if (typeof item !== "object" || item === null || !branches.has(item)) {
      chunks.push(encoder.encode(item));
    } else if (Array.isArray(item)) {
      header(0xdd, item.length); // array32
      for (const entry of item) write(entry);
    } else {
      const entries = item instanceof Map ? item : Object.entries(item);
      header(0xdf, entries instanceof Map ? entries.size : entries.length); // map32
      for (const [key, field] of entries) {
        chunks.push(encoder.encode(key));
        write(field);
      }
    }
  }

  write(value);
  const result = new Uint8Array(chunks.reduce((size, chunk) => size + chunk.length, 0));
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.length;
  }
  return result;
}
