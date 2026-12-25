// What a value typed for an entry must be, by the class, range and length
// the hub's table gives the entry. What the edit bar offers for its rows is
// Properties.test.ts's.
import { expect, it } from "vitest";
import { entry } from "../../tests/fixtures/hub.js";
import { checkValue, typeProblem } from "./editbar.ts";
import { mergeRows } from "./properties.ts";
import type { RpcInfo } from "./protocol.ts";

const string3 = entry("string", { type: "string<3>", length: 3 }),
  bytes = entry("bytes<12>", { type: "bytes", length: null });
const I64 = entry("u32", {
  type: "i64",
  min: "-9223372036854775808",
  max: "9223372036854775807",
});
const VOLTS = entry("u32", { min: "0", max: "10", ranged: true, unit: "V" });

// A whole number is in its type's range, to the last digit, or in the one the device states; an unsigned one has no minus sign, not even
// -0. A text's length is counted in bytes, as é is two. What the table gives no form of, as a capture, takes any text.
it.for<[rpc: RpcInfo, takes: string[], refuses: Record<string, string>]>([
  [
    entry("u8"),
    ["0", "255", "+7"],
    {
      256: "256 is out of range: u8 takes 0 to 255",
      "-1": "out of range",
      "-0": "out of range",
    },
  ],
  [
    entry("u8"),
    [],
    {
      1.5: "Not a whole number",
      "7x": "Not a whole number",
      "": "Not a whole number",
    },
  ],
  [
    I64,
    ["-9223372036854775808", "9223372036854775807", "-0"],
    {
      "-9223372036854775809": "out of range",
      "9223372036854775808": "out of range",
    },
  ],
  [
    VOLTS,
    ["10"],
    {
      11: "11 is out of range: its range is 0 … 10 V",
      1.5: "Not a whole number: its range is 0 … 10 V",
    },
  ],
  [
    entry("f32"),
    ["1.5", "-2e-3", "+3.", "NaN"],
    { "1,5": "Not a number: f32 takes a number", "": "Not a number" },
  ],
  [
    entry("f64"),
    [".5", "inf", "-Infinity"],
    { "0x10": "Not a number", "1e": "Not a number" },
  ],
  [
    entry("bool"),
    ["true", "false"],
    { True: "Not true or false", 1: "Not true or false" },
  ],
  [entry("string"), ["", "anything at all"], {}],
  [
    string3,
    ["abc", "é"],
    { abcd: "Too long: string<3> takes at most 3 bytes, not 4", éé: "not 4" },
  ],
  [
    bytes,
    ["", "0aFF"],
    { "0a1": "Not hex: bytes takes hex digits in pairs", zz: "Not hex" },
  ],
  [
    entry("bytes<12>"),
    ["0a".repeat(12)],
    { "0a": "bytes<12> takes 12 bytes, as 24 hex digits" },
  ],
  [entry("capture"), ["whatever"], {}],
])(
  "an entry takes $1, and says why it takes nothing else",
  ([rpc, takes, refuses]) => {
    for (const text of takes) expect(typeProblem(rpc, text), text).toBe(null);
    for (const [text, why] of Object.entries(refuses))
      expect(typeProblem(rpc, text) ?? "it takes it", text).toContain(why);
  },
);

it("a value is checked against the entry of each device a write reaches", () => {
  const settable = (type: string) =>
    entry(type, {
      name: "gain",
      access: ["read", "write"],
      channel: "setting",
    });
  const devices = ["u16", "u8"].map((type, i) => ({
      route: `/${i}`,
      table: { rpcs: [settable(type)] },
    })),
    rows = mergeRows(devices);
  const problems = ["200", "300"].map((text) => [
    checkValue(rows, devices, text),
    checkValue(rows, [devices[0]], text),
  ]);
  expect(problems).toEqual([
    [null, null],
    ["300 is out of range: u8 takes 0 to 255", null],
  ]);
});
