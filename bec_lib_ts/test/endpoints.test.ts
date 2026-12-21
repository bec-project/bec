import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { expect, expectTypeOf, test } from "vitest";

import { MessageEndpoints, type EndpointInfo } from "../src";

const fixtures: Record<string, { args: (string | number)[]; expected: EndpointInfo }> = JSON.parse(
  execFileSync(process.env.PYTHON || "python", [join(__dirname, "endpoints.py")], {
    encoding: "utf8",
  })
);

test("exposes the complete Python endpoint catalog", () => {
  expect(Object.keys(MessageEndpoints).sort()).toEqual(Object.keys(fixtures).sort());
});

test.each(Object.entries(MessageEndpoints))("%s matches Python", (name, helper) => {
  const { args, expected } = fixtures[name];
  expect(Reflect.apply(helper, undefined, args)).toEqual(expected);
});

test("preserves literal message types for callers", () => {
  expectTypeOf(MessageEndpoints.scan_progress().message_type).toEqualTypeOf<"ProgressMessage">();
  expectTypeOf(
    MessageEndpoints.public_scan_info("s1").message_type
  ).toEqualTypeOf<"ScanStatusMessage">();
});

test("allows a wildcard for restoring stored points of a running scan", () => {
  const wildcard = MessageEndpoints.public_scan_segment("s1", "*");
  const point = MessageEndpoints.public_scan_segment("s1", 42);
  expect(wildcard.endpoint).toBe(point.endpoint.replace(/42$/, "*"));
  expectTypeOf(wildcard.message_type).toEqualTypeOf<"ScanMessage">();
});
