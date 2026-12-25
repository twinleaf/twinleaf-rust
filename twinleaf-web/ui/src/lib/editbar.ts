// What the edit bar under the Properties panels offers for the rows it
// edits: the rows picked, each property once, in the order they were
// picked, or the row the arrows are on when none is.
//
// One row edits as its control says (properties.ts `controlOf`). Several
// rows edit together only when they are all of one kind: switches, values
// of one type, or actions. Rows of several kinds edit nothing, and say
// so. Rows that only show a value have no bar. What the bar says is
// words.ts's.
//
// A value typed is checked against each device's entry before anything is
// written (`checkValue`), by the class, range and length the hub's table
// gives it: a whole number in its range, a number, true or false, text
// within its length, or hex digits in pairs.

import { controlOf, sameShown, switchOf, writersOf } from "./properties.ts";
import * as words from "./words.ts";
import type { Row, TableDevice, ValueOf } from "./properties.ts";
import type { RpcInfo } from "./protocol.ts";

/** What the edit bar offers for its rows, one or several. */
export type EditBar<D> = {
  label: string;
  rows: readonly Row[];
  /** The devices a write of any of the rows reaches. */
  reach: D[];
} &
  /** Rows of several kinds, which edits nothing: `hint` says so, and `detail` names the kinds. */
  (
    | { kind: "kinds"; detail: string; hint: string }
    /** `enter` is the value Enter writes: false when every switch is on, else true. */
    | { kind: "switches"; enter: "true" | "false" }
    /** `shared` is the value every device of every row shows, or undefined when they differ. */
    | { kind: "values"; shared: unknown }
    | { kind: "actions" }
  );

/** The kind a row is edited as: action, toggle, display (nothing to edit), or `value:${type}`. */
export function kindOf(row: Row) {
  const control = controlOf(row.rpc);
  if (control === "value") return `value:${row.rpc.type ?? ""}`;
  return control === "none" ? "display" : control;
}

/**
 * The edit bar for `rows`, merged rows each once, of `devices`, whose
 * values `valueOf(d, name)` gives, or null for none. One row is labelled
 * by its name, several by what they are: switches read On or Off when every
 * one is, else Mixed, as when any is unknown. Actions run in the order of
 * `rows`.
 */
export function editBar<D extends TableDevice>(
  rows: readonly Row[],
  devices: readonly D[],
  valueOf: ValueOf<D>,
): EditBar<D> | null {
  const kinds = rows.map(kindOf),
    distinct = [...new Set(kinds)];
  if (kinds.every((k) => k === "display")) return null;
  const bar = {
    rows,
    reach: devices.filter((d) => rows.some((r) => writersOf(r, [d]).length)),
  };
  if (distinct.length > 1) {
    const counts = distinct.map((kind) => ({
      kind,
      n: kinds.filter((k) => k === kind).length,
      type: rows[kinds.indexOf(kind)].rpc.type,
    }));
    return {
      ...bar,
      kind: "kinds",
      label: words.severalKinds(rows.length, distinct.length),
      detail: words.kinds(counts),
      hint: words.ONE_KIND,
    };
  }
  const name = rows.length === 1 ? rows[0].name : null;
  if (distinct[0] === "action")
    return {
      ...bar,
      kind: "actions",
      label: name ?? words.actions(rows.length),
    };
  const values = rows.flatMap((r) =>
    devices
      .filter((d) => r.entries.has(d.route))
      .map((d) => valueOf(d, r.name)),
  );
  if (distinct[0] === "toggle") {
    const every = (state: "on" | "off") =>
      values.every((v) => switchOf(v) === state);
    const state = every("on") ? "On" : every("off") ? "Off" : "Mixed";
    return {
      ...bar,
      kind: "switches",
      label: name ?? words.switches(rows.length, state),
      enter: state === "On" ? "false" : "true",
    };
  }
  return {
    ...bar,
    kind: "values",
    label: name ?? words.values(rows.length, rows[0].rpc.type),
    shared: values.every((v) => sameShown(v, values[0]))
      ? values[0]
      : undefined,
  };
}

const FLOAT_TEXT = /^[+-]?(inf|infinity|nan|(\d+\.?\d*|\.\d+)(e[+-]?\d+)?)$/i;

/** Why `text` is no value of table entry `rpc`, as words.ts says it of its type or its stated range, or null when it is one. */
export function typeProblem(rpc: RpcInfo, text: string): string | null {
  const { class: kind, type, min, max, length } = rpc;
  if (kind === "int") {
    if (!/^[+-]?\d+$/.test(text)) return words.notWhole(rpc);
    const v = BigInt(text.replace(/^\+/, "")),
      unsigned = BigInt(min!) >= 0n;
    // An unsigned type takes no minus sign, as -0.
    return v < BigInt(min!) ||
      v > BigInt(max!) ||
      (unsigned && text.startsWith("-"))
      ? words.outOfRange(text, rpc)
      : null;
  }
  if (kind === "float")
    return FLOAT_TEXT.test(text) ? null : words.notNumber(type);
  if (kind === "bool")
    return text === "true" || text === "false" ? null : words.NOT_BOOL;
  if (kind === "string") {
    const len = new TextEncoder().encode(text).length;
    return length !== null && len > length
      ? words.tooLong(type, length, len)
      : null;
  }
  if (kind !== "bytes") return null;
  if (!/^([0-9a-f]{2})*$/i.test(text)) return words.notHex(type);
  return length !== null && text.length !== 2 * length
    ? words.wrongLength(type, length)
    : null;
}

/**
 * Why `text` cannot be written to `rows` on `devices`, or null when it
 * can: the first problem of its type on a device a write of a row reaches,
 * each device's entry checked by its own type.
 */
export function checkValue(
  rows: readonly Row[],
  devices: readonly TableDevice[],
  text: string,
) {
  for (const r of rows) {
    for (const d of writersOf(r, devices)) {
      const problem = typeProblem(r.entries.get(d.route)!, text);
      if (problem) return problem;
    }
  }
  return null;
}
