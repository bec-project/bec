import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { expect, test } from "vitest";
import {
  asMessage,
  BECStatus,
  ScanMessage,
  ScanStatusMessage,
  DeviceMessage,
  GUIRegistryStateMessage,
  ScanQueueModificationMessage,
  RequestBlock,
  MsgpackSerialization,
  VariableMessage,
  NDArray,
  ScanQueueMessage,
  QueueInfoEntry,
  ROIConfigurationMessage,
  SessionInfoMessage,
} from "../src";

const { loads, dumps } = MsgpackSerialization;
const python = process.env.PYTHON || "python";
const script = join(__dirname, "wire.py");
const fixtures: Record<string, string> = JSON.parse(
  execFileSync(python, [script], { encoding: "utf8" })
);

function read(name: string) {
  return loads(Buffer.from(fixtures[name], "base64"));
}

test("accepts the Python aborted scan with an empty ID", () => {
  expect(read("aborted")).toMatchObject({ scan_id: "", status: "aborted" });
});

test("keeps binary keys distinct from text, including arbitrary bytes", () => {
  const message = read("binary");
  if (!VariableMessage.validate(message) || !(message.value instanceof Map)) {
    throw new Error("Expected a map with mixed keys");
  }
  expect(message.value.get("key")).toBe(4);
  expect(message.value.get("\0b0")).toBe("text");
  expect([...message.value.keys()].filter(key => key instanceof Uint8Array)).toEqual([
    new TextEncoder().encode("key"),
    Uint8Array.of(255),
  ]);
  expect(message.value.get("child")).toMatchObject({ msg_type: "client_restart" });
});

test("reads plain dictionaries alongside nested messages", () => {
  expect(read("mixed")).toMatchObject({
    value: [
      { msg_type: "var_message", metadata: {}, value: 1 },
      { msg_type: "var_message", metadata: {}, value: 1 },
      { msg_type: "scan_status", metadata: {} },
    ],
  });
});

test("reads Python integers without losing precision", () => {
  expect(read("integers")).toMatchObject({
    value: [2 ** 35 + 1, -(2 ** 35 + 1), 2 ** 53 - 1, 2n ** 63n, 2.5],
  });
});

test("Python reads new requests, nested messages and ordinary dictionaries", () => {
  const output: Record<string, string> = {};
  output.integers = Buffer.from(
    dumps({
      msg_type: "var_message",
      metadata: {},
      value: [2 ** 35 + 1, -(2 ** 35 + 1), 2 ** 53 - 1, 2n ** 63n, 2.5],
    })
  ).toString("base64");
  output.binary = Buffer.from(
    dumps({
      msg_type: "var_message",
      metadata: {},
      value: new Map<string | Uint8Array, number>([
        [new TextEncoder().encode("key"), 3],
        ["key", 4],
      ]),
    })
  ).toString("base64");
  const request: ScanQueueMessage = {
    msg_type: "scan_queue_message",
    metadata: {},
    scan_type: "line_scan",
    queue: undefined,
    parameter: { args: [null, undefined], unused: undefined, nullable: null },
  };
  output.request = Buffer.from(dumps(request)).toString("base64");
  output.restart = Buffer.from(
    dumps({ msg_type: "scan_restart", metadata: {}, original_scan_id: "s", scan_msg: request })
  ).toString("base64");
  output.fresh = Buffer.from(
    dumps({
      msg_type: "var_message",
      metadata: {},
      value: { msg_type: "var_message", metadata: {}, value: 1 },
    })
  ).toString("base64");
  output.reused = Buffer.from(
    dumps({ msg_type: "var_message", metadata: {}, value: request })
  ).toString("base64");
  output.marked = Buffer.from(
    dumps({ msg_type: "var_message", metadata: {}, value: asMessage(request) })
  ).toString("base64");
  execFileSync(python, [script, "--verify"], { input: JSON.stringify(output) });
});

test("omits undefined properties on both encoding paths", () => {
  for (const payload of [42, new NDArray("<i2", [1], Uint8Array.of(0, 0))]) {
    const message = loads(
      dumps({
        msg_type: "var_message",
        metadata: {},
        value: { payload, absent: undefined, present: null },
      })
    );
    if (!VariableMessage.validate(message)) throw new Error("Expected variable");
    expect(message.value).not.toHaveProperty("absent");
    expect(message.value).toHaveProperty("present", null);
  }
});

test.each(["scan_id", "is_scan", "request_blocks", "scan_number"])(
  "requires queue entry %s",
  key => {
    const entry: Record<string, unknown> = {
      queue_id: "q",
      status: "RUNNING",
      scan_id: [],
      is_scan: [],
      request_blocks: [],
      scan_number: [],
    };
    expect(QueueInfoEntry.validate(entry)).toBe(true);
    delete entry[key];
    expect(QueueInfoEntry.validate(entry)).toBe(false);
  }
);

const validROI = (roi_config: unknown) =>
  ROIConfigurationMessage.validate({
    msg_type: "roi_configuration_message",
    metadata: {},
    device: "det",
    signal: "image",
    name: "roi",
    active: true,
    selected_operations: [],
    roi_config,
  });

test("only legacy rectangles can omit their ROI discriminator", () => {
  expect(validROI({ x: 0, y: 1, width: 2, height: 3 })).toBe(true);
  expect(validROI({ type: "circle", x: 0, y: 1, radius: 2 })).toBe(true);
  expect(validROI({ x: 0, y: 1, radius: 2 })).toBe(false);
  expect(validROI({ x: 0, y: 1, width: 2, height: 3, angle: 90 })).toBe(false);
});

test("requires service_type in a messaging service union", () => {
  const service = { id: "a", scope: "test", enabled: true };
  const valid = (item: unknown) =>
    SessionInfoMessage.validate({
      msg_type: "session_info_message",
      metadata: {},
      name: "s",
      messaging_services: [item],
    });
  expect(valid(service)).toBe(false);
  expect(valid({ ...service, service_type: "signal" })).toBe(true);
});

test("rejects undefined as the required variable value", () => {
  expect(() => dumps({ msg_type: "var_message", metadata: {}, value: undefined })).toThrow();
});

test("reads binary-key scan data and metadata without collapsing text keys", () => {
  const scan = read("scan");
  const variable = read("metadata");
  if (!ScanMessage.validate(scan) || !VariableMessage.validate(variable))
    throw new Error("Expected Python messages");
  expect(scan.data).toEqual(
    new Map<string | Uint8Array, number>([
      [new TextEncoder().encode("key"), 3],
      ["key", 4],
    ])
  );
  expect(variable.metadata).toEqual(
    new Map<string | Uint8Array, number>([
      [new TextEncoder().encode("key"), 1],
      ["key", 2],
    ])
  );
  expect(ScanMessage.validate({ ...scan, data: new Map([[123, 1]]) })).toBe(false);
});

test("exposes nested BECStatus values as numbers", () => {
  expect(read("single_status")).toMatchObject({ value: BECStatus.RUNNING });
  expect(read("status_set")).toMatchObject({ value: new Set([BECStatus.IDLE, BECStatus.BUSY]) });
  expect(read("status")).toMatchObject({
    value: [BECStatus.RUNNING, 2, { status: BECStatus.IDLE }],
  });
});

test.each(["<i3", "<u0", "|b2", ">f1", "<c4", "<i16"])(
  "rejects unsupported ndarray dtype %s even with matching byte count",
  dtype => {
    expect(() => new NDArray(dtype, [1], new Uint8Array(Number(dtype.slice(2))))).toThrow(
      TypeError
    );
  }
);

const box = { x: 1, y: 2, width: 3, height: 4, angle: 0 };
test.each([
  { type: "circle", x: 0, y: 0, radius: 0 },
  { type: "circle", x: NaN, y: 0, radius: 1 },
  { type: "circle", x: 1, y: 1, radius: 2, width: 4 },
  { type: "rotated_rect", ...box, height: 0 },
  { type: "ellipse", ...box, width: -1 },
  { type: "ellipse", ...box, angle: Infinity },
  { type: "pixelmap", mask: [] },
  { type: "pixelmap", mask: [[]] },
  { type: "pixelmap", mask: [[true], [false, true]] },
  { type: "custom_anchor", vertices: [] },
  {
    type: "custom_anchor",
    vertices: [
      [0, 0],
      [1, 1],
      [0, 0],
    ],
  },
  {
    type: "custom_anchor",
    vertices: [
      [0, 0],
      [1, 1],
      [Infinity, 0],
    ],
  },
])("rejects invalid ROI geometry %#", roi => expect(validROI(roi)).toBe(false));

test.each([
  { type: "rotated_rect", ...box },
  { type: "ellipse", ...box },
  { type: "pixelmap", mask: [[true], [false]] },
  {
    type: "custom_anchor",
    vertices: [
      [0, 0],
      [1, 1],
      [1, 0],
      [0, 0],
    ],
  },
])("accepts valid ROI geometry %#", roi => expect(validROI(roi)).toBe(true));

test("checks scan input and readout priority keys", () => {
  const scan = {
    ...read("aborted"),
    request_inputs: { arg_bundle: [], inputs: {}, kwargs: {} },
    readout_priority: { monitored: ["det"] },
  };
  expect(ScanStatusMessage.validate(scan)).toBe(true);
  expect(ScanStatusMessage.validate({ ...scan, request_inputs: { args: [] } })).toBe(false);
  expect(ScanStatusMessage.validate({ ...scan, readout_priority: { other: [] } })).toBe(false);
  const block = {
    msg: { scan_type: "test", parameter: {} },
    RID: "q",
    is_scan: true,
    scan_number: 1,
    scan_id: "s",
    readout_priority: { on_request: [] },
  };
  expect(RequestBlock.validate(block)).toBe(true);
  expect(RequestBlock.validate({ ...block, readout_priority: { other: [] } })).toBe(false);
});

test("checks signal and GUI registry keys", () => {
  const signal = (det: unknown) =>
    DeviceMessage.validate({ msg_type: "device_message", metadata: {}, signals: { det } });
  expect(signal({ value: 3, timestamp: 1 })).toBe(true);
  expect(signal({ value: 3, units: "mm" })).toBe(false);
  const gui = (widget: unknown) =>
    GUIRegistryStateMessage.validate({
      msg_type: "gui_registry_state_message",
      metadata: {},
      state: { widget },
    });
  expect(gui({ object_name: "a", config: {}, skip_rpc_namespace: true })).toBe(true);
  expect(gui({ bad: "v" })).toBe(false);
});

test("queue modifications require homogeneous scan ID lists", () => {
  const valid = (scan_id: unknown) =>
    ScanQueueModificationMessage.validate({
      msg_type: "scan_queue_modification",
      metadata: {},
      action: "abort",
      parameter: {},
      scan_id,
    });
  for (const ids of [undefined, null, "s", [], ["a", "b"], [null, null]])
    expect(valid(ids)).toBe(true);
  expect(valid(["s", null])).toBe(false);
});
