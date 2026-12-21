import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { expect, expectTypeOf, test } from "vitest";
import * as bec from "../src";

const { loads, dumps } = bec.MsgpackSerialization;
const script = join(__dirname, "client_messages.py");
const python = process.env.PYTHON || "python";
const fixtures: Record<string, string> = JSON.parse(
  execFileSync(python, [script], { encoding: "utf8" })
);

function read(name: string) {
  return loads(Buffer.from(fixtures[name], "base64"));
}

test.each(Object.keys(fixtures))("%s matches its exported validator", name => {
  const value = read(name);
  if (name === "BundleMessage") {
    expect(value).toEqual([read("ScanMessage")]);
    return;
  }
  const definition = bec[name as keyof typeof bec];
  if (typeof definition !== "object" || !("validate" in definition)) throw new Error(name);
  expect(definition.validate(value)).toBe(true);
  expect(definition.validate({ ...value, msg_type: "wrong" })).toBe(false);
});

test("msg_type narrows the registered message union, including nested messages", () => {
  const message = read("DAPResponseMessage");
  if (Array.isArray(message) || message.msg_type !== "dap_response_message")
    throw new Error("Expected DAP response");
  expectTypeOf(message).toEqualTypeOf<bec.DAPResponseMessage>();
  expectTypeOf(message.dap_request).toEqualTypeOf<bec.BECMessage | null | undefined>();
});

test("public validators narrow unknown values and check nested fields", () => {
  const input: unknown = read("ScanHookMessage");
  if (!bec.ScanHookMessage.validate(input)) throw new Error("Expected hook");
  expectTypeOf(input).toEqualTypeOf<bec.ScanHookMessage>();
  expect(input.instructions?.[0].action).toBe("read");
  expect(bec.ScanHookMessage.validate({ ...input, instructions: [{}] })).toBe(false);
  expect(
    bec.DeviceMessage.validate({ msg_type: "device_message", metadata: {}, signals: { x: 1 } })
  ).toBe(false);
  expect(bec.StatusMessage.validate({ ...read("StatusMessage"), status: 99 })).toBe(false);
  expect(bec.ScanMessage.validate({ ...read("ScanMessage"), point_id: 2.5 })).toBe(false);
});

test("queue history has plain requests while restarts contain messages", () => {
  const history = read("ScanQueueHistoryMessage");
  if (!bec.ScanQueueHistoryMessage.validate(history)) throw new Error("Expected history");
  const request = history.info.request_blocks?.[0].msg;
  expect(request).toMatchObject({ scan_type: "line_scan" });
  expect(request).not.toHaveProperty("msg_type");
  expect(read("ScanRestartMessage")).toMatchObject({ scan_msg: read("ScanQueueMessage") });
});

test("decodes scalar values without losing integer precision", () => {
  expect(read("VariableMessage")).toMatchObject({
    value: [
      false,
      -5,
      250,
      -32000,
      64000,
      -2000000,
      2 ** 32 - 1,
      42,
      -(2n ** 63n),
      2n ** 64n - 1n,
      0.5,
      1.25,
      2.5,
      new bec.Complex(1, 2, 64),
      new bec.Complex(3, -4),
    ],
  });
  expect(read("DeviceMessage")).toMatchObject({ signals: { samx: { value: 2n ** 60n + 1n } } });
  expect(read("ScanMessage")).toMatchObject({ data: { samx: { value: 1.25 } } });
});

test("checks scalar byte order, length and bigint range", () => {
  const scalar = new bec.NumpyScalar(">i2", Uint8Array.of(1, 2));
  expect(scalar.value).toBe(258);
  expect(new bec.NumpyScalar("<f2", Uint8Array.of(1, 0)).value).toBe(2 ** -24);
  expect(() => new bec.NumpyScalar("<i8", new Uint8Array(4))).toThrow(TypeError);
  expect(() => new bec.NumpyScalar("|O", new Uint8Array(8))).toThrow(TypeError);
  expect(() => dumps({ msg_type: "var_message", metadata: {}, value: 2n ** 64n })).toThrow(
    RangeError
  );
});

test("decodes Pydantic data as plain fields and writes explicitly marked models", () => {
  const registry = bec.createRegistry();
  const model = {
    __bec_codec__: { encoder_name: "BaseModel", type_name: "CustomInfo", data: { a: 1 } },
  };
  const data = registry.decode(model);
  expect(data).toEqual({ a: 1 });
  expect(registry.encode(data)).toEqual({ a: 1 });
  expect(registry.encode(bec.pydanticModel("CustomInfo", { a: 1 }))).toEqual(model);
});

test("Python accepts the client messages written from JavaScript values", () => {
  const encoded = Object.fromEntries(
    Object.keys(fixtures).map(name => [name, Buffer.from(dumps(read(name))).toString("base64")])
  );
  function variable(value: unknown) {
    return Buffer.from(dumps({ msg_type: "var_message", metadata: {}, value })).toString("base64");
  }
  encoded.explicit = variable(new bec.NumpyScalar("<f4", Uint8Array.of(0, 0, 160, 63)));
  encoded.custom = variable(bec.pydanticModel("CustomInfo", { a: 2 }));
  execFileSync(python, [script, "--verify"], { input: JSON.stringify([fixtures, encoded]) });
});

test("decoded scalar values behave like ordinary JavaScript values", () => {
  const device = read("DeviceMessage");
  if (!bec.DeviceMessage.validate(device)) throw new Error("Expected device");
  const motor = device.signals.samx;
  expect(bec.createRegistry().encode(motor)).toEqual({ value: 2n ** 60n + 1n, timestamp: 0.5 });
  motor.value = 4.5;
  expect(loads(dumps(device))).toEqual(device);
});

test("retaining a scalar reading does not retain the detector frame", () => {
  const packet = Buffer.from(
    dumps({
      msg_type: "scan_message",
      metadata: {},
      point_id: 0,
      scan_id: "s",
      data: {
        motor: { value: new bec.NumpyScalar("<f4", Uint8Array.of(0, 0, 160, 63)) },
        image: new bec.NDArray("|u1", [256, 256], new Uint8Array(256 * 256)),
      },
    })
  );
  const scan = loads(packet);
  if (!bec.ScanMessage.validate(scan) || scan.data instanceof Map)
    throw new Error("Expected scan data");
  const { motor, image } = scan.data;
  if (!(image instanceof bec.NDArray)) throw new Error("Expected image");
  expect(image.data.buffer).toBe(packet.buffer);
  expect(motor).toEqual({ value: 1.25 });
  // Scalar values remain usable after the transport reuses the packet.
  packet.fill(0);
  expect(motor).toEqual({ value: 1.25 });
});

test.each([
  { type: "add", max_shape: [null] },
  { type: "add", max_shape: [null, null, 3], index: -1 },
  { type: "add_slice", max_shape: [null, 1024], index: 0 },
  { type: "add_slice", max_shape: [2, 8], index: 1 },
  { type: "add_slice", max_shape: [null, null], index: 42 },
  { type: "replace" },
  { type: "replace", max_shape: null, index: null },
])("accepts async update %# in object and Map metadata", update => {
  expect(bec.DeviceAsyncUpdate.validate(update)).toBe(true);
  for (const metadata of updateMetadata(update)) {
    const message: bec.DeviceMessage = {
      msg_type: "device_message",
      metadata,
      signals: { det: { value: [5] } },
    };
    expect(loads(dumps(message))).toEqual(message);
  }
});

function updateMetadata(update: unknown): bec.Dictionary[] {
  return [
    { async_update: update },
    new Map<string | Uint8Array, unknown>([
      [Uint8Array.of(255), 1],
      ["async_update", update],
    ]),
  ];
}

test.each([
  null,
  { type: "invalid" },
  { type: "add" },
  { type: "add", max_shape: [] },
  { type: "add", max_shape: [null, null, null] },
  { type: "add", max_shape: [1, null] },
  { type: "add", max_shape: [null, 0] },
  { type: "add", max_shape: [1.5] },
  { type: "replace", max_shape: [-1] },
  { type: "replace", index: 1.5 },
  { type: "add_slice", max_shape: [null, 1024] },
  { type: "add_slice", max_shape: [null], index: 0 },
  { type: "add_slice", max_shape: [null, 1024], index: -1 },
  { type: "add_slice", max_shape: [2, 1024], index: 2 },
])("rejects invalid async update %# before serialization", update => {
  for (const metadata of updateMetadata(update)) {
    const message: bec.DeviceMessage = {
      msg_type: "device_message",
      metadata,
      signals: { det: { value: [5] } },
    };
    expect(bec.DeviceMessage.validate(message)).toBe(false);
    expect(() => dumps(message)).toThrow(TypeError);
  }
  expect(bec.DeviceAsyncUpdate.validate(update)).toBe(false);
});

test.each([-1, 0, 5, 6, 2.5])("checks feedback rating %s", rating => {
  const feedback: bec.FeedbackMessage = {
    msg_type: "feedback_message",
    metadata: {},
    feedback: "test",
    rating,
  };
  if (rating === 0 || rating === 5) expect(loads(dumps(feedback))).toEqual(feedback);
  else expect(() => dumps(feedback)).toThrow(TypeError);
});
