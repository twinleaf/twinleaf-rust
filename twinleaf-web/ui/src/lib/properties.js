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

/** The groups, by channel, in the order the table shows them. */
export const GROUPS = [
  ['setting', 'Settings'],
  ['report', 'Reports'],
  ['action', 'Actions'],
  ['diagnostic', 'Diagnostics'],
  [null, 'Other'],
];

/**
 * The control of an entry: `action` runs it, `toggle` turns a readable
 * bool on or off, `value` writes typed text, `display` only shows its value,
 * and `none` is an entry with no type to show.
 */
export function controlOf(rpc) {
  const read = rpc.access.includes('read'), write = rpc.access.includes('write');
  if (rpc.action) return 'action';
  if (!rpc.type) return 'none';
  if (rpc.class === 'bool' && write) return read ? 'toggle' : 'value';
  if (write) return 'value';
  return 'display';
}

/** What a device states of entry `rpc`, as text two devices share when they state the same: all but the position of its group, which is each table's own. */
const stated = (rpc) => JSON.stringify({ ...rpc, group: undefined });

/**
 * The rows of `devices`, each {route, table}, in group order, of the groups
 * whose channel is in `channels`: each row is {name, rpc, entries, differs,
 * group}, `rpc` the first device's entry, `entries` each device's by
 * route, and `group` the title of its group.
 */
export function mergeRows(devices, channels = GROUPS.map(([channel]) => channel)) {
  const byName = new Map();
  for (const d of devices) {
    for (const rpc of d.table?.rpcs ?? []) {
      let row = byName.get(rpc.name);
      if (!row) byName.set(rpc.name, (row = { name: rpc.name, rpc, path: groupPath(d.table, rpc.group), entries: new Map(), differs: false }));
      row.entries.set(d.route, rpc);
      if (stated(rpc) !== stated(row.rpc)) row.differs = true;
    }
  }
  const rows = [...byName.values()];
  return GROUPS.filter(([channel]) => channels.includes(channel)).flatMap(([channel, title]) => rows.filter((r) => (r.rpc.channel ?? null) === channel).map((r) => ({ ...r, group: title })));
}

/**
 * The device groups of `table` that group `index` lies in, from the
 * outermost to it, each the hub's {name, parent, depth, conflict} and `key`,
 * the names of its path; none for no group.
 */
function groupPath(table, index) {
  const path = [];
  for (let at = index; at !== undefined && at !== null; at = table.groups[at].parent) path.unshift(table.groups[at]);
  return path.map((g, k) => ({ ...g, key: path.slice(0, k + 1).map((p) => p.name).join('/') }));
}

/** The groups of `row` whose heading goes above it, under `before`, the row above it, or none: those it does not share with that row. */
export const newGroups = (row, before) => row.path.filter((g, k) => before?.path[k]?.key !== g.key);

/** Value `v` of entry `rpc` as a cell shows it: a choice by its name, with the entry's unit. */
export const valueText = (rpc, v) => (v === undefined ? '' : v === null ? '·' : `${rpc.choices?.[v] ?? v}${rpc.unit ? ` ${rpc.unit}` : ''}`);

/** Whether `row` is locked on device `d`, whose values `valueOf(d, name)` gives: its owner's value there is true. */
export const lockedOn = (row, d, valueOf) => {
  const owner = row.entries.get(d.route)?.owned_by?.entry;
  return !!owner && switchOf(valueOf(d, owner)) === 'on';
};

/** The most positions a slider offers: a finer stated step is taken a whole number of times per position. */
export const SLIDER_POSITIONS = 1000;

/**
 * The slider of `row` on `devices`, whose values `valueOf(d, name)` gives,
 * {lo, hi, step}, or null where none fits. A ranged request of numbers
 * every device states alike has one: its stated range, stopped at the
 * lowest value its caps show and the highest its floors show on each
 * device that has it. A range that is not finite or holds one value or
 * none, as where a floor is above a cap, which then holds, or a step that
 * is not positive, has none.
 */
export function sliderOf(row, devices, valueOf) {
  const rpc = row.rpc;
  if (row.differs || rpc.role !== 'request' || !rpc.ranged || (rpc.class !== 'int' && rpc.class !== 'float')) return null;
  const on = devices.filter((d) => row.entries.has(d.route));
  const at = (ends = []) => ends.flatMap((end) => (end.entry ? on.map((d) => valueOf(d, end.entry)) : [])).filter((v) => typeof v === 'number' || (typeof v === 'string' && v.trim() !== '')).map(Number).filter(Number.isFinite);
  const hi = Math.min(Number(rpc.max), ...at(rpc.capped_by));
  const lo = Math.max(Number(rpc.min), ...at(rpc.floored_by));
  const step = rpc.step !== undefined ? Number(rpc.step) : rpc.class === 'int' ? 1 : (hi - lo) / 100;
  if (![lo, hi, step].every(Number.isFinite) || !(lo < hi) || !(step > 0)) return null;
  return { lo, hi, step: step * Math.max(1, Math.ceil((hi - lo) / step / SLIDER_POSITIONS)) };
}

/** Whether a write of `text` to entry `rpc`, or a run of it for none, asks a person first, as its confirm mark says. */
export const asks = (rpc, text) => rpc.confirm === 'always' || (text !== undefined && rpc.confirm === text);

/** Whether value `a`, as a cell shows it, is value `b`: the same, or the same text, as a value written is text until its device announces it. */
export const sameShown = (a, b) => a === b || JSON.stringify(a) === JSON.stringify(b) || (a !== undefined && b !== undefined && String(a) === String(b));
/** A switch's value as a cell shows it: on for true, off for false, either as written text, else undefined, as nobody knows. */
export const switchOf = (v) => (v === true || v === 'true' ? 'on' : v === false || v === 'false' ? 'off' : undefined);

/** Whether a panel of `channels` is the Favorites panel, of every starred property. */
export const isFavorites = (channels) => channels?.length === 1 && channels[0] === 'favorite';
/** Whether a panel of `channels` shows actions alone, as a row of buttons. */
export const isButtons = (channels) => channels?.length === 1 && channels[0] === 'action';

/**
 * The rows a panel of `channels` shows of `devices`, as `mergeRows` gives
 * them: the Favorites panel's are every row whose name `starred` (a
 * Favorites) holds, and no `channels` is every channel. Of those, the rows
 * whose name holds every word of `filter`, whatever the case; with no word,
 * all of them.
 */
export function panelRows(devices, channels, starred, filter = '') {
  const rows = isFavorites(channels) ? mergeRows(devices).filter((r) => starred.has(r.name)) : mergeRows(devices, channels);
  const words = filter.toLowerCase().split(/\s+/).filter(Boolean);
  return words.length ? rows.filter((r) => words.every((w) => r.name.toLowerCase().includes(w))) : rows;
}

/** The devices of `devices` a write of `row` reaches: those whose entry is writable, or an action. */
export function writersOf(row, devices) {
  return devices.filter((d) => {
    const rpc = row.entries.get(d.route);
    return rpc && (rpc.access.includes('write') || controlOf(rpc) === 'action');
  });
}

/** The order devices are listed in: by route, /2 before /10. */
export const byRoute = (a, b) => a.route.localeCompare(b.route, undefined, { numeric: true });

/** A device as the table and the list name it: its name at the root, else its route and name. */
export const deviceLabel = (d) => (d.route === '/' ? (d.name ?? 'device') : `${d.route} ${d.name ?? ''}`.trim());
