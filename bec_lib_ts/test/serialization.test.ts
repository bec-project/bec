import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { encode, Encoder } from "@msgpack/msgpack";
import { expect, test, vi } from "vitest";

import {
  asMessage,
  createRegistry,
  MsgpackSerialization,
  NDArray,
  PixelMapROIConfig,
  ScanQueueStatusMessage,
} from "../src";

const { loads, dumps } = MsgpackSerialization;
const python = process.env.PYTHON || "python";
const script = join(__dirname, "messages.py");
const fixtures: string[] = JSON.parse(execFileSync(python, [script], { encoding: "utf8" }));
const payloads = fixtures.map(value => Buffer.from(value, "base64"));
const [scan, queue, variable, bundle, nested, progress] = payloads;

function wire(type_name: string, data: unknown, encoder_name = "BECMessage") {
  return { __bec_codec__: { encoder_name, type_name, data } };
}

test("reads scan progress with the scan bundler metadata", () => {
  expect(loads(progress)).toEqual({
    msg_type: "progress_message",
    value: 12.5,
    max_value: 100,
    done: false,
    metadata: { scan_id: "s1", RID: "r1", queue_id: "q1", status: "open" },
  });
});

test("progress can finish without scan metadata or a known total", () => {
  const message = {
    msg_type: "progress_message",
    value: 0,
    max_value: 0,
    done: true,
    metadata: {},
  } as const;
  expect(loads(dumps(message))).toEqual(message);
});

test.each([
  { value: "1", max_value: 10, done: false },
  { value: 1, done: false },
  { value: 1, max_value: 10, done: 0 },
])("rejects malformed progress %#", data => {
  expect(() => loads(encode(wire("ProgressMessage", data)))).toThrow(TypeError);
});

test("reads scan fields, binary data and a NumPy array without changing the input", () => {
  const bytes = Uint8Array.from(scan);
  const message = loads(bytes);
  if (Array.isArray(message) || message.msg_type !== "scan_status")
    throw new Error("Expected scan");
  expect(message.scan_id).toBe("s1");
  expect(message.scan_number).toBe(42);
  expect(message.status).toBe("open");
  expect(message.num_points).toBe(121);
  if (message.info instanceof Map) throw new Error("Expected text-only scan info");
  expect(message.info.raw).toEqual(Uint8Array.of(0, 255));
  expect(message.info.positions).toBeInstanceOf(NDArray);
  expect(message.info.positions).toMatchObject({ dtype: "<f8", shape: [2] });
  expect(bytes).toEqual(Uint8Array.from(scan));
});

test("unwraps every BaseModel inside the Python queue", () => {
  const message = loads(queue);
  if (Array.isArray(message) || message.msg_type !== "scan_queue_status") {
    throw new Error("Expected queue");
  }
  const { primary, secondary } = message.queue;
  expect(primary.info[0]).toMatchObject({ queue_id: "q1", scan_id: ["s1"] });
  expect(secondary.status).toBe("PAUSED");
});

test("unwraps only top-level bundles", () => {
  const messages = loads(bundle);
  expect(messages).toEqual([
    loads(variable),
    { msg_type: "client_restart", metadata: {}, reason: "update" },
  ]);
  expect(loads(dumps([{ msg_type: "bundle_message", metadata: {}, messages: [] }]))).toEqual([
    { msg_type: "bundle_message", metadata: {}, messages: [] },
  ]);
});

test("decodes nested codecs in arbitrary lists and maps", () => {
  expect(loads(nested)).toEqual({
    msg_type: "var_message",
    metadata: {},
    value: {
      items: [{ msg_type: "client_restart", metadata: {}, reason: "nested" }, new Set([1, 2])],
    },
  });
  const status = wire("BECStatus", 2, "Enum");
  expect(loads(encode(wire("VariableMessage", { value: status })))).toMatchObject({ value: 2 });
});

test("Python reads new scans, queues, bundles and nested messages", () => {
  const restart = asMessage({ msg_type: "client_restart", metadata: {}, reason: "nested" });
  const output = [
    dumps({
      msg_type: "scan_status",
      metadata: {},
      scan_id: "s1",
      status: "open",
      info: {
        raw: Uint8Array.of(0, 255),
        positions: new NDArray("<f8", [2], new Uint8Array(new Float64Array([1, 2]).buffer)),
      },
    }),
    dumps({
      msg_type: "scan_queue_status",
      metadata: {},
      queue: { primary: { status: "RUNNING", info: [] } },
    }),
    dumps([
      { msg_type: "var_message", metadata: {}, value: 1 },
      { msg_type: "client_restart", metadata: {}, reason: "update" },
    ]),
    dumps({ msg_type: "var_message", metadata: {}, value: { items: [restart, new Set([1, 2])] } }),
    dumps({ msg_type: "var_message", metadata: { source: "test" }, value: "from TypeScript" }),
  ];
  execFileSync(python, [script, "--verify"], {
    input: JSON.stringify(output.map(bytes => Buffer.from(bytes).toString("base64"))),
  });
});

test("supports isolated custom codecs and rejects duplicate registration", () => {
  class Point {
    constructor(readonly x: number) {}
  }
  const registry = createRegistry();
  registry.register("Point", {
    encode(value) {
      if (value instanceof Point) return { type_name: "Point", data: value.x };
    },
    decode(_typeName, data) {
      if (typeof data !== "number") throw new TypeError("Expected number");
      return new Point(data);
    },
  });
  const bytes = dumps({ msg_type: "var_message", metadata: {}, value: new Point(3) }, registry);
  expect(loads(bytes, registry)).toMatchObject({ value: new Point(3) });
  expect(loads(bytes)).toMatchObject({ value: wire("Point", 3, "Point") });
  expect(() => registry.register("Point", { decode: () => 0 })).toThrow("Duplicate");
});

const fields = { scan_id: null, status: "open", info: {}, scan_name: null, num_points: null };
test("preserves extra fields and defaults missing metadata", () => {
  expect(loads(encode(wire("ScanStatusMessage", { ...fields, extra: 123 })))).toEqual({
    ...fields,
    extra: 123,
    metadata: {},
    msg_type: "scan_status",
  });
});

test.each([
  ["scan_id", 42],
  ["status", "unknown"],
  ["scan_number", 1.5],
  ["num_points", 2 ** 53],
  ["scan_name", 123],
  ["info", new Uint8Array()],
] as const)("rejects invalid %s", (key, value) => {
  expect(() => loads(encode(wire("ScanStatusMessage", { ...fields, [key]: value })))).toThrow(
    TypeError
  );
});

test("validates all queues and entries", () => {
  const primary = wire("ScanQueueStatus", { status: "RUNNING", info: [] }, "BaseModel");
  for (const queue of [
    { secondary: primary },
    { primary, secondary: wire("ScanQueueStatus", { status: "INVALID", info: [] }, "BaseModel") },
    { primary, secondary: { status: "PAUSED", info: [{ queue_id: 123, status: "RUNNING" }] } },
  ]) {
    expect(() => loads(encode(wire("ScanQueueStatusMessage", { queue })))).toThrow(TypeError);
  }
});

test.each([
  wire("Unknown", {}),
  wire("__proto__", {}),
  wire("constructor", {}),
  wire("VariableMessage", {}),
  wire("VariableMessage", []),
  wire("VariableMessage", {}, "BaseModel"),
  wire("ClientRestartMessage", { reason: 1 }),
  wire("BundleMessage", { messages: [{}] }),
  wire("BundleMessage", { messages: null }),
  wire("", {}),
  { __bec_codec__: null },
  wire("VariableMessage", {
    value: wire("ndarray", { nd: true, kind: Uint8Array.of(79) }, "ndarray"),
  }),
])("rejects malformed or unsupported payload %#", raw => {
  expect(() => loads(encode(raw))).toThrow(TypeError);
});

test("rejects truncated bytes and invalid array dimensions", () => {
  expect(() => loads(scan.subarray(0, -1))).toThrow();
  expect(() => new NDArray("<f8", [2], new Uint8Array(1))).toThrow();
});

test("rejects cyclic data before exhausting the stack", () => {
  const value: unknown[] = [];
  value.push(value);
  expect(() => dumps({ msg_type: "var_message", metadata: {}, value })).toThrow("nesting limit");
});

test("round-trips a waveform above 100,000 samples", () => {
  const waveform = Array.from({ length: 100_001 }, (_, i) => i);
  const message = {
    msg_type: "device_message" as const,
    metadata: {},
    signals: { waveform: { value: waveform } },
  };
  expect(loads(dumps(message))).toEqual(message);
});

test("round-trips a map above 100,000 entries", () => {
  const value = Object.fromEntries(Array.from({ length: 100_001 }, (_, i) => [`key${i}`, i]));
  const message = { msg_type: "var_message" as const, metadata: {}, value };
  expect(loads(dumps(message))).toEqual(message);
});

test.each([
  ["array32", 0xdd, 6],
  ["map32", 0xdf, 3],
] as const)("rejects an impossible %s count before reading entries", (_, tag, count) => {
  // Five bytes allow at most five array elements or two key-value pairs.
  const header = Uint8Array.of(tag, 0, 0, 0, count);
  expect(() => loads(header)).toThrow(/Max length exceeded/);
});

test("mixed detector data uses a bounded number of encoder calls as the waveform grows", () => {
  const image = new NDArray("<f4", [1], new Uint8Array(4));
  const spy = vi.spyOn(Encoder.prototype, "encode");
  function encodeWaveform(length: number) {
    const waveform = Array.from({ length }, (_, i) => i);
    const message = {
      msg_type: "device_message" as const,
      metadata: {},
      signals: { motor: { value: waveform }, camera: { value: image } },
    };
    spy.mockClear();
    const bytes = dumps(message);
    const calls = spy.mock.calls.length;
    expect(loads(bytes)).toEqual(message);
    return calls;
  }
  try {
    const small = encodeWaveform(4);
    expect(small).toBeGreaterThan(0);
    expect(encodeWaveform(4096)).toBe(small);
  } finally {
    spy.mockRestore();
  }
});

test("rejects holes in queue entries and message bundles", () => {
  const queue: ScanQueueStatusMessage = {
    msg_type: "scan_queue_status",
    metadata: {},
    queue: { primary: { status: "RUNNING", info: new Array(1) } },
  };
  expect(ScanQueueStatusMessage.validate(queue)).toBe(false);
  expect(() => dumps(queue)).toThrow(TypeError);
  expect(() => dumps(new Array(1))).toThrow(TypeError);
});

test("rejects sparse array dimensions and pixel masks", () => {
  expect(() => new NDArray("|u1", new Array(1), Uint8Array.of(1))).toThrow(TypeError);
  expect(PixelMapROIConfig.validate({ type: "pixelmap", mask: [new Array(2)] })).toBe(false);
  expect(PixelMapROIConfig.validate({ type: "pixelmap", mask: [[true], , [false]] })).toBe(false);
});

test("distinguishes sparse data from explicit null and undefined entries", () => {
  const message = { msg_type: "var_message" as const, metadata: {}, value: new Array(2) };
  expect(() => dumps(message)).toThrow(TypeError);
  expect(loads(dumps({ ...message, value: [null, undefined] }))).toMatchObject({
    value: [null, null],
  });
});
