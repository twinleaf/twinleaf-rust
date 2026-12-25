// The Properties table's rows: every checked device's RPCs merged by name.
//
// A row is every device's entry of one name, grouped by what the entry is
// for (its channel), each group in the first device's order. It `differs`
// when the devices state anything of the entry differently, and then a
// control or a note that rests on what they state is not offered. What a row
// lets a person do, its control, follows from the entry's class, access and
// whether it is an action, as the table gives them. A row's `path` is the
// device groups the hub's table puts its entry in, which head its rows, and
// what else a row shows of what the device states looks up values the page
// holds: the owner's that locks it, the floors' and caps' that stop a slider.

import type { End, GroupInfo, RpcInfo } from "./protocol.ts";
import type { DeviceTable } from "./session.svelte.ts";

/** A channel a panel shows, `favorite` the starred of every channel. */
export type Channel = RpcInfo["channel"] | "favorite";
export type Control = "action" | "toggle" | "value" | "display" | "none";

/** What the rows read of a device. */
export interface TableDevice {
  route: string;
  name?: string | null;
  table?: Partial<DeviceTable> | null;
}

/** A device's value of `name`. */
export type ValueOf<D> = (d: D, name: string) => unknown;

/** A group on a row's path. */
export interface PathGroup extends GroupInfo {
  /** The names of its path. */
  key: string;
}

/** Every device's entry of one name. */
export interface Row {
  name: string;
  /** The first device's entry. */
  rpc: RpcInfo;
  path: PathGroup[];
  /** Each device's entry, by route. */
  entries: Map<string, RpcInfo>;
  differs: boolean;
  /** The sentence of the first device that has one of the entry. */
  about?: string;
  /** The title of its group. */
  group: string;
}

/** What a slider offers. */
export interface Slider {
  lo: number;
  hi: number;
  step: number;
}

/** The groups, by channel, in the order the table shows them. */
export const GROUPS: readonly (readonly [RpcInfo["channel"], string])[] = [
  ["setting", "Settings"],
  ["report", "Reports"],
  ["action", "Actions"],
  ["diagnostic", "Diagnostics"],
  [null, "Other"],
];

/**
 * The control of an entry: `action` runs it, `toggle` turns a readable
 * bool on or off, `value` writes typed text, `display` only shows its value,
 * and `none` is an entry with no type to show.
 */
export function controlOf(rpc: RpcInfo): Control {
  const read = rpc.access.includes("read"),
    write = rpc.access.includes("write");
  if (rpc.action) return "action";
  if (!rpc.type) return "none";
  if (rpc.class === "bool" && write) return read ? "toggle" : "value";
  if (write) return "value";
  return "display";
}

/** What a device states of entry `rpc`, as text two devices share when they state the same: all but the position of its group, which is each table's own, and its sentence, which the hub looks up. */
const stated = (rpc: RpcInfo) =>
  JSON.stringify({ ...rpc, group: undefined, about: undefined });

/**
 * The rows of `devices`, in group order, of the groups whose channel is in
 * `channels`.
 */
export function mergeRows(
  devices: readonly TableDevice[],
  channels: readonly Channel[] = GROUPS.map(([channel]) => channel),
): Row[] {
  const byName = new Map<string, Omit<Row, "group">>();
  for (const d of devices) {
    for (const rpc of d.table?.rpcs ?? []) {
      let row = byName.get(rpc.name);
      if (!row)
        byName.set(
          rpc.name,
          (row = {
            name: rpc.name,
            rpc,
            path: groupPath(d.table!, rpc.group),
            entries: new Map(),
            differs: false,
          }),
        );
      row.entries.set(d.route, rpc);
      row.about ??= rpc.about;
      if (stated(rpc) !== stated(row.rpc)) row.differs = true;
    }
  }
  const rows = [...byName.values()];
  return GROUPS.filter(([channel]) => channels.includes(channel)).flatMap(
    ([channel, title]) =>
      rows
        .filter((r) => (r.rpc.channel ?? null) === channel)
        .map((r) => ({ ...r, group: title })),
  );
}

/**
 * The device groups of `table` that group `index` lies in, from the
 * outermost to it; none for no group.
 */
function groupPath(
  table: Partial<DeviceTable>,
  index: number | undefined,
): PathGroup[] {
  const path: GroupInfo[] = [];
  for (
    let at: number | null | undefined = index;
    at !== undefined && at !== null;
    at = table.groups![at].parent
  )
    path.unshift(table.groups![at]);
  return path.map((g, k) => ({
    ...g,
    key: path
      .slice(0, k + 1)
      .map((p) => p.name)
      .join("/"),
  }));
}

/** The groups of `row` whose heading goes above it, under `before`, the row above it, or none: those it does not share with that row. */
export const newGroups = (row: Row, before: Row | null | undefined) =>
  row.path.filter((g, k) => before?.path[k]?.key !== g.key);

/** Value `v` of entry `rpc` as a cell shows it: a choice by its name, bits by the names of those set, with the entry's unit. */
export const valueText = (rpc: RpcInfo, v: unknown) =>
  v === undefined
    ? ""
    : v === null
      ? "·"
      : `${rpc.bits ? bitsText(rpc.bits, v) : (rpc.choices?.[v as number] ?? v)}${rpc.unit ? ` ${rpc.unit}` : ""}`;

/** The names of the bits set in `v`, from bit zero, a set bit with no name by its number, or none. */
function bitsText(names: string[], v: unknown) {
  const set = [...Number(v).toString(2)]
    .reverse()
    .flatMap((bit, k) => (bit === "1" ? [names[k] ?? `bit ${k}`] : []));
  return set.join(", ") || "none";
}

/** Whether `row` is locked on device `d`, whose values `valueOf(d, name)` gives: its owner's value there is true. */
export const lockedOn = <D extends TableDevice>(
  row: Row,
  d: D,
  valueOf: ValueOf<D>,
) => {
  const owner = row.entries.get(d.route)?.owned_by;
  return (
    typeof owner === "object" &&
    "entry" in owner &&
    switchOf(valueOf(d, owner.entry)) === "on"
  );
};

/** The most positions a slider offers: a finer stated step is taken a whole number of times per position. */
export const SLIDER_POSITIONS = 1000;

/**
 * The slider of `row` on `devices`, whose values `valueOf(d, name)` gives,
 * or null where none fits. A ranged request of numbers
 * every device states alike has one: its stated range, stopped at the
 * lowest value its caps show and the highest its floors show on each
 * device that has it. A range that is not finite or holds one value or
 * none, as where a floor is above a cap, which then holds, or a step that
 * is not positive, has none.
 */
export function sliderOf<D extends TableDevice>(
  row: Row,
  devices: readonly D[],
  valueOf: ValueOf<D>,
): Slider | null {
  const rpc = row.rpc;
  if (
    row.differs ||
    rpc.role !== "request" ||
    !rpc.ranged ||
    (rpc.class !== "int" && rpc.class !== "float")
  )
    return null;
  const on = devices.filter((d) => row.entries.has(d.route));
  const at = (ends: End[] = []) =>
    ends
      .flatMap((end) =>
        typeof end === "object" && "entry" in end
          ? on.map((d) => valueOf(d, end.entry))
          : [],
      )
      .filter(
        (v) =>
          typeof v === "number" || (typeof v === "string" && v.trim() !== ""),
      )
      .map(Number)
      .filter(Number.isFinite);
  const hi = Math.min(Number(rpc.max), ...at(rpc.capped_by));
  const lo = Math.max(Number(rpc.min), ...at(rpc.floored_by));
  const step =
    rpc.step !== undefined
      ? Number(rpc.step)
      : rpc.class === "int"
        ? 1
        : (hi - lo) / 100;
  if (![lo, hi, step].every(Number.isFinite) || !(lo < hi) || !(step > 0))
    return null;
  return {
    lo,
    hi,
    step: step * Math.max(1, Math.ceil((hi - lo) / step / SLIDER_POSITIONS)),
  };
}

/** The number one stated `step` of a slider's entry above the number `from`, or below it for a `way` of -1, within the slider's ends. */
export function stepped(
  slider: Slider,
  step: string,
  from: number,
  way: 1 | -1,
) {
  // Rounded to the decimals of the two, as a binary sum of them is not their decimal one.
  const places = Math.max(
    ...[step, String(from)].map((text) => text.split(".")[1]?.length ?? 0),
  );
  return Math.max(
    slider.lo,
    Math.min(slider.hi, Number((from + way * Number(step)).toFixed(places))),
  );
}

/** Whether a write of `text` to entry `rpc`, or a run of it for none, asks a person first, as its confirm mark says. */
export const asks = (rpc: RpcInfo, text?: string) =>
  rpc.confirm === "always" || (text !== undefined && rpc.confirm === text);

/** Whether value `a`, as a cell shows it, is value `b`: the same, or the same text, as a value written is text until its device announces it. */
export const sameShown = (a: unknown, b: unknown) =>
  a === b ||
  JSON.stringify(a) === JSON.stringify(b) ||
  (a !== undefined && b !== undefined && String(a) === String(b));
/** A switch's value as a cell shows it: on for true, off for false, either as written text, else undefined, as nobody knows. */
export const switchOf = (v: unknown) =>
  v === true || v === "true"
    ? "on"
    : v === false || v === "false"
      ? "off"
      : undefined;

/** Whether a panel of `channels` is the Favorites panel, of every starred property. */
export const isFavorites = (channels: readonly Channel[] | undefined) =>
  channels?.length === 1 && channels[0] === "favorite";
/** Whether a panel of `channels` shows actions alone, as a row of buttons. */
export const isButtons = (channels: readonly Channel[] | undefined) =>
  channels?.length === 1 && channels[0] === "action";

/**
 * The rows a panel of `channels` shows of `devices`, as `mergeRows` gives
 * them: the Favorites panel's are every row whose name `starred` (a
 * Favorites) holds, and no `channels` is every channel. Of those, the rows
 * whose name holds every word of `filter`, whatever the case; with no word,
 * all of them.
 */
export function panelRows(
  devices: readonly TableDevice[],
  channels: readonly Channel[] | undefined,
  starred: { has(name: string): boolean },
  filter = "",
) {
  const rows = isFavorites(channels)
    ? mergeRows(devices).filter((r) => starred.has(r.name))
    : mergeRows(devices, channels);
  const words = filter.toLowerCase().split(/\s+/).filter(Boolean);
  return words.length
    ? rows.filter((r) => words.every((w) => r.name.toLowerCase().includes(w)))
    : rows;
}

/** The devices of `devices` a write of `row` reaches: those whose entry is writable, or an action. */
export function writersOf<D extends TableDevice>(
  row: Row,
  devices: readonly D[],
): D[] {
  return devices.filter((d) => {
    const rpc = row.entries.get(d.route);
    return rpc && (rpc.access.includes("write") || controlOf(rpc) === "action");
  });
}

/** The order devices are listed in: by route, /2 before /10. */
export const byRoute = (
  a: Pick<TableDevice, "route">,
  b: Pick<TableDevice, "route">,
) => a.route.localeCompare(b.route, undefined, { numeric: true });

/** A device as the table and the list name it: its name at the root, else its route and name. */
export const deviceLabel = (d: TableDevice) =>
  d.route === "/" ? (d.name ?? "device") : `${d.route} ${d.name ?? ""}`.trim();
