// The plot commands, each once: what it acts on, the key that runs it, how
// its menu row reads and what it does. A menu row (CommandItem.svelte), a
// key (keymap.ts lists the keys from here), the command palette and a
// plot's own buttons all run a command through `run`, so each origin does
// the same thing to the same plots.
//
// An entry is {id, scope, kinds, needs, place, show, keys, ctrl, shift,
// keyless, what, gesture, label, icon, iconOf, active, activeIcon, when,
// value, disabled, destructive, choices, chosen, palette, empty, check,
// run}, as `Spec` says them.
//
// Each of its functions takes the context `ctx` (`Context`), what the
// command acts on, and `how`, what the origin adds: the axis a y axis
// command is made on, or the count a menu holds.
//
// The command palette lists every command that has a label and needs
// nothing of where it is made (ORIGIN): no axis, no signal, no line. A
// command on plots is listed while it has plots to act on, the selected
// ones; one of choices once for each.
import { common, counted } from "./menus.ts";
import { axisSlots, cursorText } from "./plot.ts";
import { placedIn, withX } from "./cursors.ts";
import { nearestPeak, peaks, stepPeak } from "./snap.ts";
import { APART, joined, yScaleField } from "./tabs.ts";
import {
  ARRANGEMENTS,
  CAPTURE_DELAY,
  CAPTURE_DELAYS,
  KINDS,
  MODES,
  drawnKind,
  isSlice,
  kindLabel,
  kindsFor,
} from "./constants.ts";
import {
  CAPTURE_VIEWS,
  SHOT_COUNTS,
  SHOT_MODES,
  captureView,
  secondsPer,
  shotCount,
  shotMode,
} from "./shots.ts";
import { writeTables } from "./copy.ts";
import { plotIds } from "./layout.ts";
import { DIGITS, axisFormat, unitChoices } from "./units.ts";
import * as clock from "./clock.ts";
import RiAdd from "@lucide/svelte/icons/plus";
import RiTrash from "@lucide/svelte/icons/trash-2";
import RiNewPlot from "@lucide/svelte/icons/square-plus";
import RiSplitH from "@lucide/svelte/icons/columns-2";
import RiSplitV from "@lucide/svelte/icons/rows-2";
import RiFullscreen from "@lucide/svelte/icons/maximize-2";
import RiFullscreenExit from "@lucide/svelte/icons/minimize-2";
import RiClose from "@lucide/svelte/icons/x";
import RiLegend from "@lucide/svelte/icons/list";
import RiCopy from "@lucide/svelte/icons/clipboard-copy";
import RiExport from "@lucide/svelte/icons/file-down";
import RiImage from "@lucide/svelte/icons/image";
import RiReadout from "@lucide/svelte/icons/table-2";
import RiXCursors from "@lucide/svelte/icons/separator-vertical";
import RiYCursors from "@lucide/svelte/icons/separator-horizontal";
import RiEraser from "@lucide/svelte/icons/eraser";
import RiSpan from "@lucide/svelte/icons/ruler-dimension-line";
import RiPlay from "@lucide/svelte/icons/play";
import RiFit from "@lucide/svelte/icons/unfold-vertical";
import RiFitX from "@lucide/svelte/icons/unfold-horizontal";
import RiToLeft from "@lucide/svelte/icons/arrow-left";
import RiToRight from "@lucide/svelte/icons/arrow-right";
import RiPeak from "@lucide/svelte/icons/mountain";
import RiPeakRight from "@lucide/svelte/icons/chevron-right";
import RiPeakLeft from "@lucide/svelte/icons/chevron-left";
import RiLabel from "@lucide/svelte/icons/type";
import RiDigits from "@lucide/svelte/icons/hash";
import RiNotation from "@lucide/svelte/icons/superscript";
import RiUnit from "@lucide/svelte/icons/ruler";
import RiZoomTo from "@lucide/svelte/icons/zoom-in";
import RiAxis from "@lucide/svelte/icons/arrow-right-left";
import RiKind from "@lucide/svelte/icons/chart-line";
import RiLayout from "@lucide/svelte/icons/layers";
import RiTab from "@lucide/svelte/icons/app-window";
import RiRename from "@lucide/svelte/icons/pencil";
import RiDuplicate from "@lucide/svelte/icons/copy";
import RiDock from "@lucide/svelte/icons/panel-left";
import RiLog from "@lucide/svelte/icons/panel-bottom";
import RiLogHide from "@lucide/svelte/icons/panel-bottom-close";
import RiArrange from "@lucide/svelte/icons/layout-grid";
import RiRows from "@lucide/svelte/icons/rows-3";
import RiColumns from "@lucide/svelte/icons/columns-3";
import RiQuadrants from "@lucide/svelte/icons/grid-2x2";
import RiFocus from "@lucide/svelte/icons/layout-panel-left";
import RiCheck from "@lucide/svelte/icons/check";
import RiReset from "@lucide/svelte/icons/rotate-ccw";
import RiDownload from "@lucide/svelte/icons/download";
import RiUpload from "@lucide/svelte/icons/upload";
import RiTrigger from "@lucide/svelte/icons/zap";
import RiAuto from "@lucide/svelte/icons/repeat";
import RiDelay from "@lucide/svelte/icons/timer";
import RiShots from "@lucide/svelte/icons/copy-plus";
import RiCheckUpdates from "@lucide/svelte/icons/refresh-cw";
import RiFirmware from "@lucide/svelte/icons/hard-drive-upload";
import RiUpgradeAll from "@lucide/svelte/icons/circle-arrow-up";
import { deviceText, hasUpdate } from "./firmware.ts";
import RiCount from "@lucide/svelte/icons/list-ordered";
import RiView from "@lucide/svelte/icons/audio-lines";
import type { Arrangement, Kind, Mode } from "./constants.ts";
import type { CursorEdits, CursorName, Cursors } from "./cursors.ts";
import type { Side } from "./docks.svelte.ts";
import type { Dir } from "./layout.ts";
import type { PlotSignal, PlotView, TimePlan, View } from "./plot.ts";
import type { Selection } from "./selection.svelte.ts";
import type { Device } from "./session.svelte.ts";
import type { CaptureView, ShotMode } from "./shots.ts";
import type { AxisSettings, AxisSide, Plot, Scale, Tab } from "./tabs.ts";
import type { toast } from "./toast.svelte.ts";
import type { AxisFormat } from "./units.ts";
import type { History } from "./history.svelte.ts";
import type { Workspace } from "./workspace.svelte.ts";

/**
 * Made from the page or the keys with no plot selected, a 'view' command acts
 * on every plot shown and a 'plot' command on none (selection.svelte.ts
 * `pageTargets`). Made on a plot, from its menu or its buttons, a command acts
 * on the selection the plot is in, or else on the plot alone (`targets`). A
 * 'tab' command acts on no plot but on a tab of the page: the one it is made
 * on, from its menu, its buttons or its keys, or else the open one. A 'page'
 * command acts on the page itself.
 */
export type Scope = "view" | "plot" | "tab" | "page";

/**
 * What a command needs beyond plots. Of where its plots are, which not every
 * PlotHost has (plothost.ts; `svc.has`): 'workspace', a plot placed in a tab's
 * layout on the page, with the page's clipboard and dialogs; 'live', a plot
 * that can follow the newest samples. Where a host has not what a command
 * needs, the command does not run and has no row. Of its origin: 'axis', an
 * axis it is made on, a y axis by the key its `how` names; 'line', a line of
 * the log it is made on, by the moment its `how` names; 'signals', the signals
 * of the Signals list it puts on the plots or takes off them. Made on a
 * signal's row, from its menu, its keys or a double-click, a command acts on
 * the signals picked when the row is one of them, or else on that signal
 * alone (selection.svelte.ts `signalTargets`); the palette names the one
 * signal. With no signal it does not run.
 */
export type Need = "workspace" | "live" | "axis" | "signals" | "line";

/** Where a command is made from; 'row' is a double-click on a signal. */
export type Origin = "menu" | "button" | "key" | "palette" | "toolbar" | "row";

/** A plot as a command reaches it, which is all it reaches of one. */
export interface Target {
  id: string;
  plot: Plot;
  view: View;
  /** Its PlotView while it is on the surface. */
  pv: PlotView | undefined;
}

/** What a command acts on. */
export interface Context {
  /** The plots it acts on, those of its kinds. */
  plots: Target[];
  /** Those of any kind. */
  all: Target[];
  /** The plot it was made on. */
  on: Target | null;
  /** That plot, or else the one clicked last among `plots`, or the first. */
  lead: Target | null;
  /** The keys of the signals it acts on, none for a command that needs none. */
  signals: string[];
  /** The tab a 'tab' command acts on, null for any other. */
  tab: Tab | null;
  from: Origin;
  svc: Services;
}

/** The context of a command that runs only on plots, which then has a lead. */
type Led = Context & { lead: Target };
/** The context of a 'tab' command. */
type Tabbed = Context & { tab: Tab };

/** What Copy data would copy, from the hub's count of the rows. */
export interface CopyCheck {
  state: "ok" | "too-many" | "partial" | "counting";
  rows: number | null;
  reason?: string;
}

/** What a host gives its commands to work through. */
export interface Services {
  /** Whether its plots have `need`. */
  has(need: Need): boolean;
  /** The plots a command made on plot `id` acts on. */
  targets(id: string): string[];
  /** Those one made from the page does. */
  pageTargets(scope: Scope): string[];
  plotOf(id: string): Target;
  /** The signals a command made on signal `key`'s row, or from the page with null, acts on. */
  signalTargets(key: string | null): string[];
  /** The plot clicked last. */
  last(): string | null;
  ws: Workspace;
  selection: Selection;
  history: History;
  cursors: CursorEdits;
  toast: typeof toast;
  edit(
    ids: string[],
    what: string,
    fn: (plot: Plot) => Partial<Plot> | null,
  ): void;
  /** Runs `fn` as one edit named `what`. */
  group(what: string, fn: () => void): void;
  split(ids: string[], dir: Dir, fromKeys: boolean): unknown;
  close(ids: string[], fromKeys: boolean): unknown;
  newPlot(keys: string[]): unknown;
  /** Asks the hub for one capture of each capture of `keys`. */
  trigger(keys: string[]): unknown;
  /** What the page names the signal of `key`. */
  titleOf?(key: string): string;
  copy(plots: Target[]): Promise<unknown>;
  copyCheck(plots: Target[]): Promise<CopyCheck>;
  copyImage(id: string): Promise<unknown>;
  openExport(plots: Target[]): unknown;
  /** Opens the picker of plot action `action` on plot `id`, and says whether it had one. */
  picker(id: string, action: string): boolean;
  renameTab(id: string): unknown;
  closeTab(tab: Tab): unknown;
  dockShown(side: Side): boolean;
  toggleDock(side: Side): unknown;
  logShown(): boolean;
  toggleLog(): unknown;
  exportTabs(): unknown;
  importTabs(): unknown;
  /** The hub's devices in the order of their routes. */
  devices(): Device[];
  checkFirmware(): unknown;
  /** Opens the upgrade dialog of the device at `route`, or with null of every device that has an update. */
  openUpgrade(route: string | null): unknown;
}

/** The value of a choice. */
export type Choice = string | number | null;
type Choices = readonly (readonly [Choice, string])[];
type Icon = typeof RiAdd;

/** What a row shows after its label: text, or more, `label` what an icon alone says. */
export type Value =
  | string
  | {
      text: string;
      icon?: Icon;
      warn?: boolean;
      title?: string;
      label?: string;
    };

/** What an axisSide command is made with: the signal, and the side. */
type AxisSideHow = { key: string; to: AxisSide };

/** A function of an entry, which may take a narrower context and its own `how`. */
type Of<Result> = { of(ctx: Context, how?: unknown): Result }["of"];

/** A command as the table writes it. */
interface Spec {
  id: Uncapitalize<string>;
  scope: Scope;
  /** The kinds of plot it acts on, every kind without; the plots of other kinds are dropped from what it acts on. */
  kinds?: readonly Kind[];
  needs?: readonly Need[];
  /** Puts its keys among the page's, the Signals list's or a layout tab's, not a plot's (keymap.ts). */
  place?: "page" | "list" | "tabs";
  // Its keys, as keymap.ts takes them.
  show?: readonly string[];
  keys?: readonly string[];
  ctrl?: boolean;
  shift?: boolean;
  what?: string;
  /** Its row does not show its keys. */
  keyless?: boolean;
  /** What a pointer does that runs it too, which its buttons' tips show in place of keys. */
  gesture?: readonly string[];
  // How it reads wherever it shows: a menu's row, a button, whose tip and name are its label, and the command palette. Neither label nor icon reads where the command is made from.
  /** A command with no label shows nowhere. */
  label?: string | Of<string | undefined>;
  icon?: Icon;
  /** The icon, in place of `icon` and `activeIcon`. */
  iconOf?: Of<Icon | undefined>;
  active?: Of<boolean>;
  /** The icon while `active` holds. */
  activeIcon?: Icon;
  /** Whether a menu has the row at all; its key and its buttons run the command either way. */
  when?: Of<boolean>;
  value?: Of<Value | null | undefined>;
  /** Greys its row and its buttons, and keeps it out of the palette. */
  disabled?: Of<boolean | undefined>;
  destructive?: boolean;
  /** The values it sets: its row opens a submenu of them, and picking one runs it with that value as `how.to`. A row made with a value is that choice's own: a label of text reads the choice's name after it (`labelOf`). */
  choices?: Of<Choices>;
  /** The value the plot it is made on has, which the submenu marks; without it the submenu marks none. */
  chosen?: Of<Choice | undefined>;
  /** The palette's heading, which every listed command has and no other. */
  palette?: Heading;
  /** Runs it with no plots to act on too. */
  empty?: boolean;
  /** Asks, as a menu opens, what its row then reads as `how`. */
  check?(ctx: Context): Promise<CopyCheck>;
  /** Returns false where it did nothing that a key should be taken for. */
  run(ctx: Context, how?: unknown): unknown;
}

/** How far an arrow pans, as a share of the span, and zooms, as a factor. */
const PAN = 0.1,
  ZOOM = 1.25;

const ids = (ctx: Context) => ctx.plots.map((t) => t.id);
const pvs = (ctx: Context) =>
  ctx.plots.map((t) => t.pv).filter(Boolean) as PlotView[];
/** How many plots `ctx` acts on, as a row's value, when more than one. */
const plotsValue = (ctx: Context) =>
  ctx.plots.length > 1 ? counted(ctx.plots.length, "plot") : null;

/**
 * The PlotViews of `targets` and the key of each one's y axis in the units
 * of y axis `key` of PlotView `on`, as [pv, axis] (PlotView `axisIn`): the
 * axis of the same signal where it is one of them, else the first, as an
 * overlay plot's shared axis is. A plot with no axis in those units is left
 * out, and with no key, or no such axis on `on`, every plot is.
 */
export function axesLike(
  on: PlotView | undefined,
  targets: readonly PlotView[],
  key: string | undefined,
): [PlotView, string][] {
  const units = key === undefined ? null : on?.axisUnits(key);
  if (units === null || units === undefined) return [];
  return targets
    .map((p) => [p, p.axisIn(units, key!)])
    .filter(([, axis]) => axis !== null) as [PlotView, string][];
}

/**
 * What a cursor dragged on PlotView `on` moves, of the PlotViews `targets`
 * a gesture on it acts on, as [pv, axis]: an X cursor's, with no `key`, on
 * those of `on`'s kind; a Y cursor's, on its y axis `key`, on the axis in
 * its units of each of those that has one (`axesLike`). A plot of another
 * kind is left as it was.
 */
export function cursorPeers(
  on: PlotView,
  targets: readonly PlotView[],
  key?: string,
): [PlotView, string | undefined][] {
  const same = targets.filter((p) => p.config().kind === on.config().kind);
  return key === undefined
    ? same.map((p) => [p, undefined])
    : axesLike(on, same, key);
}

/**
 * What an axis's settings hold (units.ts `axisFormat`), by field: the name
 * of the edit that sets each, and how it names each value. A unit's values
 * are those the axis's units offer (units.ts `unitChoices`), so `names` of
 * a unit takes the units and names Auto alone for a unit the page does not
 * know.
 */
export const AXIS_SETTINGS = {
  label: {
    what: "Label",
    names: new Map<AxisFormat["label"], string>([
      ["off", "Off"],
      ["units", "Units"],
      ["name", "Name and units"],
    ]),
  },
  digits: {
    what: "Digits",
    names: new Map<AxisFormat["digits"], string>([
      [null, "Auto"],
      ...DIGITS.map((d): [number, string] => [d, String(d)]),
    ]),
  },
  notation: {
    what: "Notation",
    names: new Map<AxisFormat["notation"], string>([
      ["auto", "Auto"],
      ["plain", "Plain"],
      ["exp", "Exponent"],
    ]),
  },
  unit: {
    what: "Unit",
    names: (units: string) =>
      new Map<AxisFormat["unit"], string>([
        [null, "Auto"],
        ...unitChoices(units).map((c): [number, string] => [c.e, c.text]),
      ]),
  },
};
type Field = keyof AxisFormat;
/** How setting `field` names its values on an axis in `units`. */
const namesOf = (
  field: Field,
  units?: string | null,
): ReadonlyMap<unknown, string> =>
  typeof AXIS_SETTINGS[field].names === "function"
    ? AXIS_SETTINGS[field].names(units ?? "")
    : AXIS_SETTINGS[field].names;

/** An axis's settings at Auto. */
const AUTO = axisFormat(undefined);
/** Settings `s` of one axis with `field` set to `to`: those at Auto left out, and undefined when all are. */
function withSetting(s: AxisSettings | undefined, field: Field, to: unknown) {
  const out: Partial<Record<string, unknown>> = { ...s, [field]: to };
  for (const [f, v] of Object.entries(out))
    if (v === undefined || v === AUTO[f as Field]) delete out[f];
  return Object.keys(out).length ? (out as AxisSettings) : undefined;
}

/** What a y axis setting takes: the y axis it is made on, and the value it sets. */
type YSet<F extends Field> = { key?: string; to?: AxisFormat[F] };
/** What an x axis setting takes. */
type XSet<F extends Field> = { to?: AxisFormat[F] };

/**
 * Sets `field` of the settings of the y axis of each plot of `ctx` in the
 * units of y axis `key` of the plot it is made on (`axesLike`) to `to`, as
 * one edit.
 */
function setYAxis(ctx: Context, field: Field, { key, to }: YSet<Field>) {
  const axes = new Map(
    axesLike(ctx.on?.pv, pvs(ctx), key).map(([p, axis]) => [p.plotId, axis]),
  );
  const { what } = AXIS_SETTINGS[field],
    names = namesOf(field, ctx.on?.pv?.axisUnits(key!));
  if (!axes.size || !names.has(to)) return false;
  ctx.svc.edit([...axes.keys()], `${what} ${names.get(to)}`, (plot) => {
    const all: Record<string, AxisSettings | undefined> = {
      ...plot.yFormat,
      [axes.get(plot.id)!]: withSetting(
        plot.yFormat?.[axes.get(plot.id)!],
        field,
        to,
      ),
    };
    for (const [k, v] of Object.entries(all)) if (!v) delete all[k];
    return {
      yFormat: Object.keys(all).length
        ? (all as Record<string, AxisSettings>)
        : undefined,
    };
  });
}

/** Sets `field` of the x axis settings of each plot of `ctx`, of the lead plot's kind, to `to`, as one edit: a spectrum's frequencies, or a capture plot's x. */
function setXAxis(
  ctx: Context,
  field: "digits" | "notation",
  { to }: XSet<"digits" | "notation">,
) {
  const { what, names }: { what: string; names: ReadonlyMap<unknown, string> } =
      AXIS_SETTINGS[field],
    kind = ctx.lead && drawnKind(ctx.lead.plot);
  if (!names.has(to)) return false;
  ctx.svc.edit(
    ids(ctx),
    `${kind === "capture" ? "X" : "Frequency"} ${what.toLowerCase()} ${names.get(to)}`,
    (plot) =>
      drawnKind(plot) === kind
        ? { xFormat: withSetting(plot.xFormat, field, to) }
        : null,
  );
}

/** How `field` is set on the axes a y axis command of `ctx` made on y axis `key` acts on, as a row's value: the name of the value they share, or Mixed. */
const yAxisValue = (ctx: Context, field: Field, key: string | undefined) => {
  const names = namesOf(field, ctx.on?.pv?.axisUnits(key!));
  return common(
    axesLike(ctx.on?.pv, pvs(ctx), key).map(
      ([p, axis]) =>
        names.get(
          axisFormat(ctx.plots.find((t) => t.pv === p)?.plot.yFormat?.[axis])[
            field
          ],
        ) ?? names.get(null),
    ),
  );
};
/** How `field` is set on the x axes of the spectra of `ctx`, as a row's value. */
const xAxisValue = (ctx: Context, field: "digits" | "notation") =>
  common(
    ctx.plots.map((t) => namesOf(field).get(axisFormat(t.plot.xFormat)[field])),
  );

/** The distance between X1 and X2 on the PlotViews `targets` that have the pair, or null while none has. */
export function xSpan(targets: readonly PlotView[]) {
  return common(
    targets.flatMap((p) => {
      const { a, b } = p.markers();
      return a !== null && b !== null
        ? [cursorText(p.xKind()).span(b - a)]
        : [];
    }),
  );
}

/** The distance between X1 and X2 on the plots of `ctx` that have the pair, after a ruler, as a row's value. */
function spanValue(ctx: Context) {
  const d = xSpan(pvs(ctx));
  return d ? { text: d, icon: RiSpan } : null;
}

/** The first X cursor placed on the PlotViews `targets` that have one, named to tell it from its pair, or from the view's width. */
function xFirst(targets: readonly PlotView[]) {
  return common(
    targets.flatMap((p) => {
      const { a, b } = p.markers(),
        at = a ?? b;
      if (at === null) return [];
      const between =
        a !== null && b !== null
          ? Math.abs(b - a)
          : p.xd
            ? p.xd[1] - p.xd[0]
            : 0;
      return [
        `${a !== null ? "X1" : "X2"} ${cursorText(p.xKind()).at(at, between)}`,
      ];
    }),
  );
}

/** Gives each PlotView of `targets` the cursors `fn(pv, axis)` returns, as one edit named `what`. */
function editCursors(
  ctx: Context,
  what: string,
  targets: readonly [PlotView, string?][],
  fn: (pv: PlotView, axis: string | undefined) => Cursors | undefined,
) {
  ctx.svc.cursors.set(
    what,
    new Map(targets.map(([p, axis]) => [p.plotId, fn(p, axis)])),
  );
}

/** The cursors' readout of the lead plot of `ctx`, the one it is made on or else the one clicked last (PlotView `legend`), or null where it shows none. */
const readout = (ctx: Context) => ctx.lead?.pv?.legend?.cursors ?? null;
/** Whether the lead plot of `ctx` has X1 and X2 placed, as its readout shows them. */
function xPair(ctx: Context) {
  const x = readout(ctx)?.x;
  return !!x && x.a !== "—" && x.b !== "—";
}

/** Puts the cursors' readout of the lead plot of `ctx` on the clipboard, as its table shows it; with none, does nothing. */
function copyReadout(ctx: Led) {
  const c = readout(ctx);
  if (!c) return false;
  const { plot, pv } = ctx.lead,
    rows: unknown[][] = [];
  if (c.x) {
    rows.push([
      `X ${c.x.v}`,
      c.x.a,
      c.x.b,
      c.x.d,
      c.x.rate ? `1/Δt ${c.x.rate}` : "",
    ]);
    for (const item of plot.items) {
      const r = pv!.legend!.rows[item.key];
      rows.push([item.key, r?.a ?? "—", r?.b ?? "—", r?.d ?? "—", ""]);
    }
  }
  for (const y of c.ys) rows.push([`Y ${y.name}`, y.a, y.b, y.d, y.ratio]);
  const blocks = [
    {
      title: `Cursors · ${plot.items.map((i) => i.key).join(", ")}`,
      header: ["", "1", "2", "Δ = 2 − 1", ""],
      rows,
    },
  ];
  writeTables(blocks).then(
    () => ctx.svc.toast.success("Copied the cursor readout"),
    (error) => ctx.svc.toast.error(`Could not copy: ${error.message}`),
  );
}

/** The page's tabs, as [id, name]. */
const tabNames = (ctx: Context) =>
  ctx.svc.ws.tabs.map((t): [string, string] => [t.id, t.name]);
/** The page's docks, and their names. */
const DOCKS: [Side, string][] = [
  ["left", "Left"],
  ["right", "Right"],
];
/** Each arrangement's picture. */
const ARRANGE_ICONS: Record<Arrangement, Icon> = {
  rows: RiRows,
  columns: RiColumns,
  grid: RiArrange,
  quadrants: RiQuadrants,
  focus: RiFocus,
};

/** How many plots tab `t` holds, as a row's value. */
const plotsIn = (t: Tab) => counted(plotIds(t.layout).length, "plot");

/** The tabs of the page but the open one. */
const otherTabs = (ctx: Context) =>
  ctx.svc.ws.tabs.filter((t) => t.id !== ctx.svc.ws.activeId);

/** The name list `list` (KINDS, MODES, SIDES) gives value `v`. */
const nameIn = <V>(list: readonly (readonly [unknown, string])[], v: V) =>
  list.find((x) => x[0] === v)?.[1] ?? v;

/** Where an independent plot draws a signal's axis, and their names. */
const SIDES: [AxisSide, string][] = [
  ["left", "Left"],
  ["right", "Right"],
  ["none", "None"],
];
/** What moving an axis to each side of SIDES reads as, and its picture. */
const SIDE_LABELS: Record<AxisSide, string> = {
  left: "Move this axis to the left",
  right: "Move this axis to the right",
  none: "Remove this axis",
};
const SIDE_ICONS: Record<AxisSide, Icon> = {
  left: RiToLeft,
  right: RiToRight,
  none: RiTrash,
};
/** Which side `plot`'s axis of signal `key` is on, of SIDES. */
function sideOf(plot: Plot, key?: string) {
  const s = axisSlots(
    plot.items.filter((i) => !i.hidden).map((i) => i.key),
    plot.axisSides,
  );
  return s.left.some((k) => k === key)
    ? "left"
    : s.right.some((k) => k === key)
      ? "right"
      : "none";
}
/** Whether `plot` is an independent plot that shows signal `key`, which then has an axis to place. */
const sided = (plot: Plot, key?: string) =>
  plot.mode === "independent" && plot.items.some((i) => i.key === key);

// The peak commands move an X cursor to a peak of the signals a plot shows,
// all of them merged, as the cursor reads every one (snap.ts `peaks`): on a
// spectrum a peak stands 6 dB over the bins about it, on a time plot a share
// of the y range shown. They read the points the plot drew last.

/** How far inside the view's edge a peak past it comes to rest when the view moves to show it, as a share of the span. */
const PEAK_ROOM = 0.05;

/**
 * The signals PlotView `p` drew last, as snap.ts reads them, each with what
 * its peaks stand out by: of a time plot with `whole`, every point the
 * source it drew from holds. None before it has drawn an x axis.
 */
function drawnSignals(p: PlotView, whole: boolean) {
  const plans = p.drawn?.plans;
  if (!Array.isArray(plans) || !Array.isArray(p.xd)) return [];
  return p
    .snapSignals(
      whole && !p.slice
        ? (plans as TimePlan[]).map((q) => ({
            ...q,
            a0: q.src.absStart,
            a1: q.src.absEnd,
          }))
        : plans,
    )
    .filter((s) => s.n > 0);
}

/** The peaks of all PlotView `p` holds, in order: a spectrum's among all its bins, a time plot's among all its sources hold. */
function peaksHeld(p: PlotView) {
  const signals = drawnSignals(p, true);
  if (!signals.length) return [];
  return peaks(signals, [
    Math.min(...signals.map((s) => s.x(0))),
    Math.max(...signals.map((s) => s.x(s.n - 1))),
  ]);
}

/**
 * Where X cursor `name` of PlotView `p` goes by a peak command: with `dir`
 * 0, to the peak of the view nearest it, or nearest the view's middle where
 * it is not placed; with 1 or -1, to the next peak right or left of it,
 * or from the view's far edge where it is not placed (snap.ts `stepPeak`),
 * past the view's edge where the plot holds one. As {x, show}, `show` the
 * range the view moves to, as wide as it is, to show a peak past its edge,
 * else null; or null for no peak.
 */
export function peakMove(
  p: PlotView,
  name: CursorName,
  dir: -1 | 0 | 1,
): { x: number; show: [number, number] | null } | null {
  const view = p.xd!,
    signals = drawnSignals(p, false);
  if (!signals.length) return null;
  const [to, from] = p.logX
    ? [Math.log10, (v: number) => 10 ** v]
    : [(v: number) => v, (v: number) => v];
  const at = p.markers()[name],
    inView = peaks(signals, view);
  if (!dir) {
    const x = nearestPeak(
      inView,
      at ?? from((to(view[0]) + to(view[1])) / 2),
      to,
    );
    return x === null ? null : { x, show: null };
  }
  const x = stepPeak(inView, at ?? view[dir > 0 ? 0 : 1], dir, () =>
    peaksHeld(p),
  );
  if (x === null) return null;
  if (x >= view[0] && x <= view[1]) return { x, show: null };
  // Along the axis's own scale, just far enough to have the peak PEAK_ROOM inside the edge; a spectrum's within its bins.
  const span = to(view[1]) - to(view[0]),
    v = to(x);
  let lo = v > to(view[1]) ? v + PEAK_ROOM * span - span : v - PEAK_ROOM * span;
  if (p.slice && p.fExtent)
    lo = Math.max(to(p.fExtent[0]), Math.min(lo, to(p.fExtent[1]) - span));
  return { x, show: [from(lo), from(lo + span)] };
}

/** The X cursor a next-peak command moves on the plots of `ctx`: the one its lead plot placed or moved last (CursorEdits `lastX`). */
const lastX = (ctx: Context): CursorName =>
  ctx.lead ? ctx.svc.cursors.lastX(ctx.lead.id) : "a";

/** Where X cursor `name` goes by peak command `dir` on each plot of `ctx` of its lead plot's kind that has a peak to go to (`peakMove`), as [t, pv, move]. */
function peakMoves(ctx: Context, name: CursorName, dir: -1 | 0 | 1) {
  const lead = ctx.lead?.pv;
  if (!lead) return [];
  return cursorPeers(lead, pvs(ctx)).flatMap(([p]) => {
    const move = peakMove(p, name, dir);
    return move ? [[ctx.plots.find((t) => t.pv === p)!, p, move] as const] : [];
  });
}

/** Where X cursor `name` would go on the plots of `ctx` by peak command `dir`, as a row's value, or else why it goes nowhere. */
function peakValue(ctx: Context, name: CursorName, dir: -1 | 0 | 1) {
  const moves = peakMoves(ctx, name, dir);
  if (!moves.length)
    return dir
      ? `No peak to the ${dir > 0 ? "right" : "left"}`
      : "No peak in view";
  const at = common(
    moves.map(([, p, m]) => cursorText(p.xKind()).at(m.x, p.xd![1] - p.xd![0])),
  );
  return dir ? `${name === "a" ? "X1" : "X2"} ${at}` : at;
}

/**
 * Moves X cursor `name` by peak command `dir` on each plot of `ctx` of its
 * lead plot's kind (`cursorPeers`), each to a peak of its own signals
 * (`peakMove`), where a drag would set them all to one value: one edit
 * named `what`, the time plots paused, as they hold the moment it marks, in
 * one view step that moves each view that shows a peak past its edge.
 */
function toPeak(ctx: Context, name: CursorName, dir: -1 | 0 | 1, what: string) {
  const moves = peakMoves(ctx, name, dir);
  if (!moves.length) return false;
  ctx.svc.history.step(() => {
    const perf = clock.now();
    for (const [t, p, m] of moves) {
      if (p.config().kind === "time")
        m.show ? t.view.show(...m.show, perf) : t.view.pause(perf);
      else if (m.show) ctx.svc.ws.setView(t.id, { fRange: m.show });
    }
    ctx.svc.cursors.set(
      what,
      new Map(
        moves.map(([, p, m]) => [
          p.plotId,
          withX(p.placed, p.config().kind, name, m.x),
        ]),
      ),
    );
  });
}

/** Has the plots of `ctx` follow the newest samples again, back at their windows with `restore` (History `follow`). */
const follow = (ctx: Context, restore: boolean) =>
  ctx.svc.history.follow(ids(ctx), restore);

/** Opens the picker of keymap.ts plot action `id` on the lead plot, and says whether it has one. */
const picker = (id: string) => (ctx: Led) => ctx.svc.picker(ctx.lead.id, id);

/** The rows a copy holds, as Copy data says. */
const rowsText = (n: number | null) =>
  n === null ? "Counting…" : `${n.toLocaleString()} row${n === 1 ? "" : "s"}`;

/** Moves the time views of `ctx` as one burst of view steps of `kind`, `fn(view, perf)` each. */
function burst(
  ctx: Context,
  kind: string,
  fn: (view: View, perf: number) => void,
) {
  const perf = clock.now(),
    views = ctx.plots.map((t) => t.view);
  ctx.svc.history.burst(kind, views, () => views.forEach((v) => fn(v, perf)));
}

const shows = (plot: Plot, key: string) =>
  plot.items.some((i) => i.key === key);
/** The plots of `ctx` that lack any of its signals. */
const lacking = (ctx: Context) =>
  ctx.plots.filter((t) => ctx.signals.some((key) => !shows(t.plot, key)));
/** How many signals `ctx` acts on and how many of `plots`, as a row's value, each when more than one, `word` between them: "4 signals to 2 plots". */
const signalsValue = (ctx: Context, plots: readonly Target[], word: string) =>
  [
    ctx.signals.length > 1 && counted(ctx.signals.length, "signal"),
    plots.length > 1 && counted(plots.length, "plot"),
  ]
    .filter(Boolean)
    .join(` ${word} `) || null;
/** The signals of `ctx` as an edit names them: the one signal, or how many. */
const signalsNamed = (ctx: Context) =>
  ctx.signals.length > 1
    ? counted(ctx.signals.length, "signal")
    : (ctx.svc.titleOf?.(ctx.signals[0]) ?? ctx.signals[0]);

/** Whether a command of a capture plot's is made on one, where a menu has its row. */
const onCapture = (ctx: Context) => ctx.on?.plot.kind === "capture";
/**
 * Why the captures the lead plot of `ctx` shows have no spectrum, or null:
 * their metadata names x units that are no time (shots.ts `secondsPer`).
 * A capture whose metadata has not come yet may have one.
 */
function noSpectrum(ctx: Context) {
  const units = (ctx.lead?.pv?.traces() ?? [])
    .filter((t: PlotSignal & { label?: unknown }) => t.label)
    .map((t) => t.meta.xUnits);
  return units.length && units.every((u) => secondsPer(u!) === null)
    ? `Its x is ${units[0] ? `in ${units[0]}` : "of no units"}, not time`
    : null;
}
/** Whether the lead plot of `ctx` shows its captures along their x and has no spectrum of them to show, so its view stays. */
const viewFixed = (ctx: Context) =>
  !!noSpectrum(ctx) && captureView(ctx.lead?.plot.captureView) === "time";
/** A delay between two captures as a row names it: "0.5 s". */
const delayName = (s: number) => `${s} s`;

/** Every plot command, the plot keys first in the order the keys sheet lists them. */
export const COMMANDS = [
  {
    id: "addSignals",
    scope: "plot",
    needs: ["workspace"],
    show: ["A"],
    keys: ["a", "A", "+"],
    what: "Add signals",
    run: picker("addSignals"),
  },
  {
    id: "enterSignals",
    scope: "plot",
    needs: ["workspace"],
    show: ["Enter"],
    keys: ["Enter"],
    what: "Into its signals",
    run: picker("enterSignals"),
  },
  {
    id: "splitRight",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    show: ["|"],
    keys: ["|", "\\"],
    what: "Split right",
    icon: RiSplitH,
    label: "Split right",
    run: (ctx) => ctx.svc.split(ids(ctx), "row", ctx.from === "key"),
  },
  {
    id: "splitDown",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    show: ["_"],
    keys: ["-", "_"],
    what: "Split down",
    icon: RiSplitV,
    label: "Split down",
    run: (ctx) => ctx.svc.split(ids(ctx), "col", ctx.from === "key"),
  },
  {
    // It restores a maximized view whatever it acts on, as Escape does.
    id: "maximize",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    show: ["F"],
    keys: ["f", "F"],
    what: "Maximize, restore",
    empty: true,
    icon: RiFullscreen,
    activeIcon: RiFullscreenExit,
    active: (ctx) => !!ctx.svc.ws.maximized,
    label: (ctx) => (ctx.svc.ws.maximized ? "Restore" : "Maximize"),
    run: (ctx) => {
      if (ctx.svc.ws.maximized) ctx.svc.ws.restoreLayout();
      else if (ctx.plots.length) ctx.svc.ws.maximize(ids(ctx));
      else return false;
    },
  },
  {
    id: "kind",
    scope: "plot",
    needs: ["workspace"],
    show: ["K"],
    keys: ["k", "K"],
    what: "Kind and layout",
    run: picker("kind"),
  },
  {
    id: "pan",
    scope: "view",
    kinds: ["time"],
    show: ["←", "→"],
    keys: ["ArrowLeft", "ArrowRight"],
    what: "Pan; with Shift, a window",
    run: (ctx: Context, how: { shift?: boolean; back?: boolean }) =>
      burst(ctx, "pan", (v, perf) =>
        v.pan((how.shift ? 1 : PAN) * (how.back ? -1 : 1), perf),
      ),
  },
  {
    id: "zoom",
    scope: "view",
    kinds: ["time"],
    show: ["↑", "↓"],
    keys: ["ArrowUp", "ArrowDown"],
    what: "Zoom time",
    run: (ctx: Context, how: { back?: boolean }) =>
      burst(ctx, "zoom", (v, perf) =>
        v.zoom(how.back ? ZOOM : 1 / ZOOM, v.live ? 1 : 0.5, perf),
      ),
  },
  {
    id: "follow",
    scope: "view",
    palette: "Plots",
    needs: ["live"],
    show: ["End"],
    keys: ["End"],
    what: "Follow live",
    icon: RiPlay,
    label: "Follow live",
    run: (ctx) => follow(ctx, true),
  },
  {
    id: "fitY",
    scope: "view",
    palette: "Plots",
    show: ["Y"],
    keys: ["y", "Y"],
    what: "Fit y",
    icon: RiFit,
    label: "Fit y",
    run: (ctx) =>
      ctx.svc.history.step(() => pvs(ctx).forEach((p) => p.autoscale())),
  },
  {
    // Shown or hidden on every plot it acts on, as the lead plot's turns.
    id: "legend",
    scope: "plot",
    palette: "Plots",
    show: ["L"],
    keys: ["l", "L"],
    what: "Legend",
    icon: RiLegend,
    label: (ctx) =>
      ctx.lead?.plot.legend ? "Hide the legend" : "Show the legend",
    run: (ctx: Led) => {
      const on = !ctx.lead.plot.legend;
      ctx.svc.edit(
        ids(ctx),
        on ? "Show the legend" : "Hide the legend",
        () => ({ legend: on }),
      );
    },
  },
  {
    id: "close",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    show: ["Delete"],
    keys: ["Delete", "Backspace"],
    what: "Close",
    icon: RiClose,
    label: "Close plot",
    destructive: true,
    value: (ctx) =>
      plotsValue(ctx) ??
      (ctx.lead ? counted(ctx.lead.plot.items.length, "signal") : null),
    run: (ctx) => ctx.svc.close(ids(ctx), ctx.from === "key"),
  },
  {
    // Made on a plot it pauses while that plot follows live; from the page, while any it acts on does. Else they follow live. A capture plot shows a capture until the next it asks for, with its own commands.
    id: "pause",
    scope: "view",
    kinds: ["time", "spectrum"],
    needs: ["live"],
    place: "page",
    show: ["Space"],
    keys: [" "],
    what: "Pause, or follow live",
    empty: true,
    run: (ctx) => {
      const live = ctx.on
        ? ctx.on.view.live
        : ctx.plots.some((t) => t.view.live);
      if (!live) return void follow(ctx, false);
      const perf = clock.now();
      ctx.svc.history.step(() => ctx.plots.forEach((t) => t.view.pause(perf)));
    },
  },
  {
    // One capture now of every capture the capture plots it acts on show.
    id: "captureNow",
    scope: "view",
    kinds: ["capture"],
    palette: "Plots",
    show: ["T"],
    keys: ["t", "T"],
    what: "Trigger a capture",
    icon: RiTrigger,
    label: "Trigger",
    when: onCapture,
    run: (ctx) =>
      ctx.svc.trigger(ctx.plots.flatMap((t) => t.plot.items.map((i) => i.key))),
  },
  {
    // Captures again and again, or no more, on every capture plot it acts on, as the lead plot's turns: the page asks the hub for what its plots show (page.svelte.ts).
    id: "captureAuto",
    scope: "view",
    kinds: ["capture"],
    palette: "Plots",
    show: ["R"],
    keys: ["r", "R"],
    what: "Auto: capture again and again",
    icon: RiAuto,
    label: (ctx) => (ctx.lead?.plot.auto ? "Stop Auto" : "Auto"),
    when: onCapture,
    value: (ctx) =>
      ctx.lead ? delayName(ctx.lead.plot.autoDelay ?? CAPTURE_DELAY) : null,
    run: (ctx: Led) => {
      const on = !ctx.lead.plot.auto;
      ctx.svc.edit(ids(ctx), on ? "Auto capture" : "Stop Auto capture", () => ({
        auto: on,
      }));
    },
  },
  {
    // Its row says first when a copy would hold too much or come back short, from the hub's count of the rows (`how`), and cannot be chosen while the count is 'counting'. Its key leaves text that is selected to the browser, to copy.
    id: "copyData",
    scope: "view",
    palette: "Plots",
    needs: ["workspace"],
    place: "page",
    show: ["Ctrl", "C"],
    keys: ["c"],
    ctrl: true,
    shift: false,
    what: "Copy data",
    empty: true,
    icon: RiCopy,
    label: "Copy data",
    check: (ctx) => ctx.svc.copyCheck(ctx.plots),
    value: (ctx: Context, check?: CopyCheck) =>
      check
        ? {
            text: rowsText(check.rows),
            warn: check.state === "too-many" || check.state === "partial",
            title: check.reason,
          }
        : null,
    disabled: (ctx: Context, check?: CopyCheck) =>
      check?.state === "too-many" || check?.state === "counting",
    run: (ctx) =>
      ctx.from === "key" && String(globalThis.getSelection?.() ?? "")
        ? false
        : void ctx.svc
            .copy(ctx.plots)
            .catch((error) =>
              ctx.svc.toast.error(`Could not copy: ${error.message}`),
            ),
  },
  {
    // The picture of the plot it is made on, as the page shows it, with its legend: a PNG on the clipboard.
    id: "copyImage",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    icon: RiImage,
    label: "Copy image",
    run: (ctx: Led) =>
      void ctx.svc
        .copyImage(ctx.lead.id)
        .catch((error) =>
          ctx.svc.toast.error(`Could not copy the image: ${error.message}`),
        ),
  },
  {
    // Its data or its images, in the export dialog.
    id: "exportData",
    scope: "view",
    palette: "Plots",
    needs: ["workspace"],
    empty: true,
    icon: RiExport,
    label: "Export…",
    value: (ctx) =>
      ctx.on
        ? plotsValue(ctx)
        : ctx.svc.selection.plots.size
          ? `${ctx.plots.length} selected`
          : counted(ctx.plots.length, "plot"),
    run: (ctx) => ctx.svc.openExport(ctx.plots),
  },
  {
    // A pair in view on each plot, the time plots paused, as they hold the moment it marks: one view step that holds the cursors it placed.
    id: "addXCursors",
    scope: "plot",
    palette: "Plots",
    icon: RiXCursors,
    label: "Add X cursors",
    value: spanValue,
    run: (ctx) =>
      ctx.svc.history.step(() => {
        pvs(ctx).forEach(
          (p) => p.config().kind === "time" && p.view.pause(clock.now()),
        );
        editCursors(
          ctx,
          "Add X cursors",
          pvs(ctx).map((p) => [p]),
          (p) => p.xCursorsAdded(),
        );
      }),
  },
  {
    // The nearest peak in view to X1, or to the view's middle, placing it (`toPeak`).
    id: "x1ToPeak",
    scope: "plot",
    palette: "Plots",
    show: ["P"],
    keys: ["p", "P"],
    shift: false,
    what: "X1 to peak",
    icon: RiPeak,
    label: "X1 to peak",
    value: (ctx) => peakValue(ctx, "a", 0),
    disabled: (ctx) => !peakMoves(ctx, "a", 0).length,
    run: (ctx) => toPeak(ctx, "a", 0, "X1 to peak"),
  },
  {
    id: "x2ToPeak",
    scope: "plot",
    palette: "Plots",
    show: ["Shift", "P"],
    keys: ["p", "P"],
    shift: true,
    what: "X2 to peak",
    icon: RiPeak,
    label: "X2 to peak",
    value: (ctx) => peakValue(ctx, "b", 0),
    disabled: (ctx) => !peakMoves(ctx, "b", 0).length,
    run: (ctx) => toPeak(ctx, "b", 0, "X2 to peak"),
  },
  {
    // The X cursor placed or moved last to the next peak right, past the view's edge where the plot holds one (`toPeak`).
    id: "peakRight",
    scope: "plot",
    palette: "Plots",
    show: ["."],
    keys: ["."],
    what: "Next peak right",
    icon: RiPeakRight,
    label: "Next peak right",
    value: (ctx) => peakValue(ctx, lastX(ctx), 1),
    disabled: (ctx) => !peakMoves(ctx, lastX(ctx), 1).length,
    run: (ctx) => toPeak(ctx, lastX(ctx), 1, "Next peak right"),
  },
  {
    id: "peakLeft",
    scope: "plot",
    palette: "Plots",
    show: [","],
    keys: [","],
    what: "Next peak left",
    icon: RiPeakLeft,
    label: "Next peak left",
    value: (ctx) => peakValue(ctx, lastX(ctx), -1),
    disabled: (ctx) => !peakMoves(ctx, lastX(ctx), -1).length,
    run: (ctx) => toPeak(ctx, lastX(ctx), -1, "Next peak left"),
  },
  {
    // On the axis of each plot in the units of y axis `how` of the plot it is made on.
    id: "addYCursors",
    scope: "plot",
    needs: ["axis"],
    icon: RiYCursors,
    label: "Add Y cursors",
    value: (ctx: Context, key: string) => {
      const names = axesLike(ctx.on?.pv, pvs(ctx), key).map(([p, axis]) =>
        p.yAxes.length > 1 ? p.axisName(axis) : null,
      );
      return names.some(Boolean) ? common(names) : null;
    },
    run: (ctx: Context, key: string) =>
      editCursors(
        ctx,
        "Add Y cursors",
        axesLike(ctx.on?.pv, pvs(ctx), key),
        (p, axis) => p.yCursorsAdded(axis),
      ),
  },
  // An axis's label, digits, notation and unit (units.ts `axisFormat`): made on y
  // axis `how.key`, on the axis of each plot in its units (`axesLike`); made
  // on a spectrum's x axis, on each spectrum. `how.to` is the value each sets.
  {
    id: "yLabel",
    scope: "plot",
    needs: ["axis"],
    icon: RiLabel,
    label: "Label",
    value: (ctx: Context, how?: YSet<"label">) =>
      yAxisValue(ctx, "label", how?.key),
    run: (ctx: Context, how: YSet<"label">) =>
      setYAxis(ctx, "label", how ?? {}),
  },
  {
    id: "yDigits",
    scope: "plot",
    needs: ["axis"],
    icon: RiDigits,
    label: "Digits",
    value: (ctx: Context, how?: YSet<"digits">) =>
      yAxisValue(ctx, "digits", how?.key),
    run: (ctx: Context, how: YSet<"digits">) =>
      setYAxis(ctx, "digits", how ?? {}),
  },
  {
    id: "yNotation",
    scope: "plot",
    needs: ["axis"],
    icon: RiNotation,
    label: "Notation",
    value: (ctx: Context, how?: YSet<"notation">) =>
      yAxisValue(ctx, "notation", how?.key),
    run: (ctx: Context, how: YSet<"notation">) =>
      setYAxis(ctx, "notation", how ?? {}),
  },
  {
    // `how.to` the power of ten of the prefix, or null for Auto; on an axis in a unit the page does not know it sets nothing.
    id: "yUnit",
    scope: "plot",
    needs: ["axis"],
    icon: RiUnit,
    label: "Unit",
    value: (ctx: Context, how?: YSet<"unit">) =>
      yAxisValue(ctx, "unit", how?.key),
    run: (ctx: Context, how: YSet<"unit">) => setYAxis(ctx, "unit", how ?? {}),
  },
  {
    id: "xDigits",
    scope: "plot",
    kinds: ["spectrum", "capture"],
    needs: ["axis"],
    icon: RiDigits,
    label: "Digits",
    value: (ctx) => xAxisValue(ctx, "digits"),
    run: (ctx: Context, how: XSet<"digits">) =>
      setXAxis(ctx, "digits", how ?? {}),
  },
  {
    id: "xNotation",
    scope: "plot",
    kinds: ["spectrum", "capture"],
    needs: ["axis"],
    icon: RiNotation,
    label: "Notation",
    value: (ctx) => xAxisValue(ctx, "notation"),
    run: (ctx: Context, how: XSet<"notation">) =>
      setXAxis(ctx, "notation", how ?? {}),
  },
  {
    id: "clearCursors",
    scope: "view",
    palette: "Plots",
    icon: RiEraser,
    label: "Clear cursors",
    value: (ctx) => {
      const n = pvs(ctx).reduce((n, p) => n + p.cursorsPlaced(), 0);
      return n ? `${n} placed` : null;
    },
    run: (ctx) => void ctx.svc.cursors.clear(ids(ctx)),
  },
  {
    // The cursors' readout shown or hidden on every plot it acts on, as the lead plot's turns; a menu has its row while the lead plot has cursors placed.
    id: "readout",
    scope: "plot",
    palette: "Plots",
    icon: RiReadout,
    label: (ctx) =>
      ctx.lead?.plot.readout === false
        ? "Show the readout"
        : "Hide the readout",
    when: (ctx) =>
      !!ctx.lead &&
      placedIn(ctx.lead.plot.cursors, drawnKind(ctx.lead.plot)) > 0,
    run: (ctx: Led) => {
      const on = ctx.lead.plot.readout === false;
      ctx.svc.edit(
        ids(ctx),
        on ? "Show the readout" : "Hide the readout",
        () => ({ readout: on ? undefined : false }),
      );
    },
  },
  {
    // A menu has its row on a plot with an X cursor placed.
    id: "clearXCursors",
    scope: "plot",
    palette: "Plots",
    icon: RiEraser,
    label: "Clear X cursors",
    when: (ctx) => !!readout(ctx)?.x,
    value: (ctx) => xFirst(pvs(ctx)),
    run: (ctx) =>
      editCursors(
        ctx,
        "Clear X cursors",
        pvs(ctx).map((p) => [p]),
        (p) => p.xCursorsCleared(),
      ),
  },
  {
    // Made on y axis `how.key` of a plot, on the axis of each plot in its units (`axesLike`); with no `how`, on every y axis of each plot. A menu has its row on a plot with a Y cursor placed.
    id: "clearYCursors",
    scope: "plot",
    palette: "Plots",
    icon: RiEraser,
    label: "Clear Y cursors",
    when: (ctx) => !!readout(ctx)?.ys.length,
    value: (ctx) =>
      counted(
        pvs(ctx).reduce((n, p) => n + p.yCursorAxes(), 0),
        "axis",
        "axes",
      ),
    run: (ctx: Context, how?: { key?: string }) =>
      editCursors(
        ctx,
        "Clear Y cursors",
        how
          ? axesLike(ctx.on?.pv, pvs(ctx), how.key)
          : pvs(ctx).map((p) => [p]),
        (p, axis) => p.yCursorsCleared(axis),
      ),
  },
  {
    // The cursors' readout of its lead plot, the one it is made on, and of no other. It cannot be chosen where that plot shows none.
    id: "copyReadout",
    scope: "plot",
    palette: "Plots",
    icon: RiCopy,
    label: "Copy table",
    value: (ctx) => {
      const c = readout(ctx);
      return c
        ? counted(
            (c.x ? 1 + ctx.lead!.plot.items.length : 0) + c.ys.length,
            "row",
          )
        : null;
    },
    disabled: (ctx) => !readout(ctx),
    run: copyReadout,
  },
  {
    // To the time or the frequencies between X1 and X2 of its lead plot, the one it is made on, on the plots a gesture on that plot moves, as one view step (PlotView `zoomToCursors`). It cannot be chosen until that plot has both.
    id: "zoomToCursors",
    scope: "plot",
    palette: "Plots",
    gesture: ["Ctrl", "drag"],
    icon: RiZoomTo,
    label: "Zoom to X1–X2",
    value: spanValue,
    disabled: (ctx) => !xPair(ctx),
    run: (ctx) =>
      ctx.lead?.pv && xPair(ctx) ? void ctx.lead.pv.zoomToCursors() : false,
  },
  // What an axis's popover sets beside its settings. Made on y axis
  // `how.key`, or `how` itself, each acts on the axis of each plot in its
  // units (`axesLike`).
  {
    id: "fitYAxis",
    scope: "plot",
    needs: ["axis"],
    gesture: ["double-click"],
    icon: RiFit,
    label: "Fit to the data",
    run: (ctx: Context, key: string) =>
      ctx.svc.history.step(() =>
        axesLike(ctx.on?.pv, pvs(ctx), key).forEach(([p, axis]) =>
          p.fit([axis]),
        ),
      ),
  },
  {
    // From `how.lo` to `how.hi`. A log axis takes no bound at or below zero, and is left as it is.
    id: "yRange",
    scope: "plot",
    needs: ["axis"],
    run: (ctx: Context, how: { key: string; lo: number; hi: number }) => {
      const { key, lo, hi } = how ?? {};
      ctx.svc.history.step(() =>
        axesLike(ctx.on?.pv, pvs(ctx), key).forEach(
          ([p, axis]) => !(p.logY && lo <= 0) && p.setYBounds([axis], lo, hi),
        ),
      );
    },
  },
  {
    // The y scale of a slice, a spectrum's density or a capture's values, `how.to` 'log' or 'linear', on the plots with an axis in the units of y axis `how.key`, each in the field that holds its own (tabs.ts `yScaleField`).
    id: "yScale",
    scope: "plot",
    needs: ["axis"],
    run: (ctx: Context, how: { key: string; to: Scale }) => {
      const { key, to } = how ?? {},
        has = new Set(
          axesLike(ctx.on?.pv, pvs(ctx), key).map(([p]) => p.plotId),
        );
      if (to !== "log" && to !== "linear") return false;
      const what =
        ctx.on && drawnKind(ctx.on.plot) === "capture" ? "y" : "density";
      ctx.svc.edit(
        ids(ctx),
        `${to === "log" ? "Log" : "Linear"} ${what} scale`,
        (plot) =>
          has.has(plot.id) && isSlice(plot.kind)
            ? { [yScaleField(plot)]: to }
            : null,
      );
    },
  },
  {
    // The frequency scale of the plots drawn as spectra (constants.ts `drawnKind`), `how.to` 'log' or 'linear'.
    id: "xScale",
    scope: "plot",
    needs: ["axis"],
    run: (ctx: Context, how: { to: Scale }) =>
      ctx.svc.edit(
        ids(ctx),
        how?.to === "log" ? "Log frequency scale" : "Linear frequency scale",
        (plot) => (drawnKind(plot) === "spectrum" ? { xScale: how?.to } : null),
      ),
  },
  {
    // The stretch of x the slices drawn as the lead plot is (constants.ts `drawnKind`) show, a spectrum's frequencies or a capture plot's x, `how.range` as [low, high], or null for all of it, as one view step. Its button shows all of it.
    id: "fRange",
    scope: "plot",
    kinds: ["spectrum", "capture"],
    needs: ["axis"],
    icon: RiFitX,
    label: (ctx) =>
      ctx.lead && drawnKind(ctx.lead.plot) === "capture"
        ? "Show the whole capture"
        : "Show every frequency",
    run: (ctx: Led, how?: { range: [number, number] | null }) =>
      ctx.svc.history.step(() =>
        ctx.plots.forEach(
          (t) =>
            drawnKind(t.plot) === drawnKind(ctx.lead.plot) &&
            ctx.svc.ws.setView(t.id, { fRange: how?.range ?? null }),
        ),
      ),
  },
  {
    // Signal `how.key`'s axis on side `how.to` of SIDES, hidden with 'none', on each independent plot that shows the signal. A menu has its row on an independent plot. A row or a button made with a side moves the axis there.
    id: "axisSide",
    scope: "plot",
    needs: ["axis"],
    icon: RiAxis,
    iconOf: (ctx: Context, how?: AxisSideHow) => how && SIDE_ICONS[how.to],
    label: (ctx: Context, how?: AxisSideHow) =>
      (how && SIDE_LABELS[how.to]) ?? "Axis",
    when: (ctx) => ctx.on?.plot.mode === "independent",
    value: (ctx: Context, how?: AxisSideHow) =>
      common(
        ctx.plots
          .filter((t) => sided(t.plot, how?.key))
          .map((t) => nameIn(SIDES, sideOf(t.plot, how?.key))),
      ),
    choices: () => SIDES,
    chosen: (ctx: Context, how?: AxisSideHow) =>
      ctx.on ? sideOf(ctx.on.plot, how?.key) : undefined,
    run: (ctx: Context, how: AxisSideHow) => {
      const { key, to } = how ?? {};
      if (!SIDES.some(([side]) => side === to)) return false;
      const named = ctx.svc.titleOf?.(key) ?? key;
      ctx.svc.edit(
        ids(ctx),
        to === "none" ? `Hide ${named}'s axis` : `${named}'s axis on the ${to}`,
        (plot) =>
          sided(plot, key)
            ? { axisSides: { ...plot.axisSides, [key]: to } }
            : null,
      );
    },
  },
  {
    // A window of `how.s` seconds: one typed, with `how.typed`, is a step of its own, the field's arrows and wheel one burst. It sets the view of each plot it acts on of the kind of the plot it is made on, from the page of the time plots.
    id: "window",
    scope: "view",
    run: (ctx: Context, how: { s: number; typed?: boolean }) => {
      const kind = ctx.on?.plot.kind ?? "time",
        views = ctx.plots
          .filter((t) => t.plot.kind === kind)
          .map((t) => t.view);
      const set = () => views.forEach((v) => v.setSpan(how?.s));
      if (how?.typed) ctx.svc.history.step(set);
      else ctx.svc.history.burst("window", views, set);
    },
  },
  {
    id: "setKind",
    scope: "plot",
    palette: "Plots",
    icon: RiKind,
    label: "Kind",
    value: (ctx) => common(ctx.plots.map((t) => nameIn(KINDS, t.plot.kind))),
    // The kinds the lead plot may be, which each plot it acts on becomes where it may (constants.ts `kindsFor`).
    choices: (ctx) => kindsFor(ctx.lead?.plot.kind ?? "time"),
    chosen: (ctx) => ctx.lead?.plot.kind,
    run: (ctx: Context, how: { to: Kind }) =>
      KINDS.some(([kind]) => kind === how?.to)
        ? ctx.svc.edit(ids(ctx), `Kind ${nameIn(KINDS, how.to)}`, (plot) =>
            kindsFor(plot.kind).some(([kind]) => kind === how.to)
              ? { kind: how.to }
              : null,
          )
        : false,
  },
  {
    id: "setLayout",
    scope: "plot",
    palette: "Plots",
    icon: RiLayout,
    label: "Layout",
    value: (ctx) => common(ctx.plots.map((t) => nameIn(MODES, t.plot.mode))),
    choices: () => MODES,
    chosen: (ctx) => ctx.lead?.plot.mode,
    run: (ctx: Context, how: { to: Mode }) =>
      MODES.some(([mode]) => mode === how?.to)
        ? ctx.svc.edit(ids(ctx), `Layout ${nameIn(MODES, how.to)}`, () => ({
            mode: how.to,
          }))
        : false,
  },
  // A capture plot's settings: how long Auto waits after each capture, and
  // what it shows of the shots it has (shots.ts), `how.to` the value each sets.
  {
    id: "captureDelay",
    scope: "plot",
    kinds: ["capture"],
    palette: "Plots",
    icon: RiDelay,
    label: "Auto delay",
    when: onCapture,
    value: (ctx) =>
      common(
        ctx.plots.map((t) => delayName(t.plot.autoDelay ?? CAPTURE_DELAY)),
      ),
    choices: () => CAPTURE_DELAYS.map((s) => [s, delayName(s)]),
    chosen: (ctx) => ctx.lead?.plot.autoDelay ?? CAPTURE_DELAY,
    run: (ctx: Context, how: { to: number }) =>
      CAPTURE_DELAYS.includes(how?.to)
        ? ctx.svc.edit(ids(ctx), `Auto delay ${delayName(how.to)}`, () => ({
            autoDelay: how.to,
          }))
        : false,
  },
  {
    // Along their x or as their spectra, `how.to` of CAPTURE_VIEWS, as one edit; each plot then shows all of its x, as a range of one is none of the other's. Spectrum cannot be chosen where the lead plot's capture says its x is no time, as its spectrum has no frequencies.
    id: "captureView",
    scope: "plot",
    kinds: ["capture"],
    palette: "Plots",
    icon: RiView,
    label: "View",
    when: onCapture,
    value: (ctx) =>
      viewFixed(ctx)
        ? noSpectrum(ctx)
        : common(
            ctx.plots.map((t) =>
              nameIn(CAPTURE_VIEWS, captureView(t.plot.captureView)),
            ),
          ),
    disabled: viewFixed,
    choices: () => CAPTURE_VIEWS,
    chosen: (ctx) => captureView(ctx.lead?.plot.captureView),
    run: (ctx: Context, how: { to: CaptureView }) => {
      if (!CAPTURE_VIEWS.some(([view]) => view === how?.to)) return false;
      if (how.to === "spectrum" && noSpectrum(ctx))
        return void ctx.svc.toast.warning(noSpectrum(ctx)!);
      ctx.svc.edit(ids(ctx), `View ${nameIn(CAPTURE_VIEWS, how.to)}`, () => ({
        captureView: how.to,
      }));
      ctx.svc.history.step(() =>
        ids(ctx).forEach((id) => ctx.svc.ws.setView(id, { fRange: null })),
      );
    },
  },
  {
    id: "captureShots",
    scope: "plot",
    kinds: ["capture"],
    palette: "Plots",
    icon: RiShots,
    label: "Shots",
    when: onCapture,
    value: (ctx) =>
      common(ctx.plots.map((t) => nameIn(SHOT_MODES, shotMode(t.plot.shots)))),
    choices: () => SHOT_MODES,
    chosen: (ctx) => shotMode(ctx.lead?.plot.shots),
    run: (ctx: Context, how: { to: ShotMode }) =>
      SHOT_MODES.some(([mode]) => mode === how?.to)
        ? ctx.svc.edit(ids(ctx), `Shots ${nameIn(SHOT_MODES, how.to)}`, () => ({
            shots: how.to,
          }))
        : false,
  },
  {
    // How many shots an overlay or an average takes. A menu has its row while the lead plot shows either.
    id: "captureCount",
    scope: "plot",
    kinds: ["capture"],
    palette: "Plots",
    icon: RiCount,
    label: "Shot count",
    when: (ctx) => onCapture(ctx) && shotMode(ctx.on!.plot.shots) !== "latest",
    value: (ctx) =>
      common(ctx.plots.map((t) => String(shotCount(t.plot.shotCount)))),
    choices: () => SHOT_COUNTS.map((n) => [n, String(n)]),
    chosen: (ctx) => shotCount(ctx.lead?.plot.shotCount),
    run: (ctx: Context, how: { to: number }) =>
      SHOT_COUNTS.includes(how?.to)
        ? ctx.svc.edit(ids(ctx), `Shot count ${how.to}`, () => ({
            shotCount: how.to,
          }))
        : false,
  },
  {
    // To the end of tab `how.to`, as one edit. Its row names the open tab, and cannot be chosen while that is the only one.
    id: "moveToTab",
    scope: "plot",
    palette: "Plots",
    needs: ["workspace"],
    icon: RiTab,
    label: "Move to tab",
    value: (ctx) => ctx.svc.ws.tab.name || null,
    disabled: (ctx) => !otherTabs(ctx).length,
    choices: (ctx) => otherTabs(ctx).map((t) => [t.id, t.name]),
    run: (ctx: Context, how: { to: string }) => {
      const to = otherTabs(ctx).find((t) => t.id === how?.to);
      if (!to) return false;
      ctx.svc.group(
        `Move ${counted(ctx.plots.length, "plot")} to ${to.name}`,
        () => ctx.plots.forEach((t) => ctx.svc.ws.movePlotToTab(t.id, to.id)),
      );
    },
  },
  {
    id: "clearSignals",
    scope: "plot",
    palette: "Plots",
    icon: RiTrash,
    label: "Remove every signal",
    destructive: true,
    value: (ctx) =>
      counted(
        ctx.plots.reduce((n, t) => n + t.plot.items.length, 0),
        "signal",
      ),
    run: (ctx) =>
      ctx.svc.edit(ids(ctx), "Remove every signal", () => ({ items: [] })),
  },
  {
    // Each selected plot gets those of the signals it lacks and can show (tabs.ts `joined`), and where none can show any, a notice says why. A menu has its row unless every selected plot shows them all.
    id: "addToPlots",
    scope: "plot",
    needs: ["signals"],
    place: "list",
    show: ["Enter"],
    keys: ["Enter"],
    shift: false,
    what: "Add to the selected plots",
    icon: RiAdd,
    label: "Add to plot",
    when: (ctx) => !ctx.plots.length || lacking(ctx).length > 0,
    value: (ctx) =>
      ctx.plots.length
        ? signalsValue(ctx, lacking(ctx), "to")
        : "No plot selected",
    disabled: (ctx) => !ctx.plots.length,
    run: (ctx) => {
      if (
        lacking(ctx).length &&
        !ctx.plots.some((t) => joined(t.plot, ctx.signals))
      )
        return void ctx.svc.toast.warning(APART);
      ctx.svc.edit(ids(ctx), `Add ${signalsNamed(ctx)}`, (plot) =>
        joined(plot, ctx.signals),
      );
    },
  },
  {
    // Each selected plot loses those of the signals it shows. A menu has its row, in place of Add to plot, where every selected plot shows them all.
    id: "removeFromPlots",
    scope: "plot",
    needs: ["signals"],
    place: "list",
    show: ["Delete"],
    keys: ["Delete", "Backspace"],
    what: "Remove from the selected plots",
    icon: RiTrash,
    label: "Remove from plot",
    destructive: true,
    when: (ctx) => ctx.plots.length > 0 && !lacking(ctx).length,
    value: (ctx) => signalsValue(ctx, ctx.plots, "from"),
    run: (ctx) => {
      const having = ctx.plots.filter((t) =>
        ctx.signals.some((key) => shows(t.plot, key)),
      );
      ctx.svc.edit(
        having.map((t) => t.id),
        `Remove ${signalsNamed(ctx)}`,
        (plot) => ({
          items: plot.items.filter((i) => !ctx.signals.includes(i.key)),
        }),
      );
    },
  },
  {
    // A time plot of the signals, whatever is selected.
    id: "newPlot",
    scope: "plot",
    needs: ["workspace", "signals"],
    place: "list",
    show: ["Shift", "Enter"],
    keys: ["Enter"],
    shift: true,
    what: "New plot with them",
    empty: true,
    icon: RiNewPlot,
    label: "New plot",
    value: (ctx) =>
      ctx.signals.length > 1
        ? counted(ctx.signals.length, "signal")
        : kindLabel("time", "overlay"),
    run: (ctx) => ctx.svc.newPlot(ctx.signals),
  },
  // A layout tab's commands.
  {
    // Opens the tab's name for editing.
    id: "renameTab",
    scope: "tab",
    needs: ["workspace"],
    palette: "Tabs",
    place: "tabs",
    show: ["F2"],
    keys: ["F2"],
    what: "Rename tab",
    empty: true,
    icon: RiRename,
    label: "Rename",
    run: (ctx: Tabbed) => void ctx.svc.renameTab(ctx.tab.id),
  },
  {
    // Opens tab `how.to`: the palette's row for each tab.
    id: "openTab",
    scope: "page",
    needs: ["workspace"],
    palette: "Tabs",
    empty: true,
    icon: RiTab,
    label: (ctx: Context, how?: { to: string }) =>
      `Go to ${nameIn(tabNames(ctx), how?.to)}`,
    choices: tabNames,
    run: (ctx: Context, how: { to: string }) =>
      void ctx.svc.ws.selectTab(how?.to),
  },
  {
    // An empty tab after the others, which it opens.
    id: "newTab",
    scope: "tab",
    needs: ["workspace"],
    palette: "Tabs",
    empty: true,
    icon: RiAdd,
    label: "New layout",
    run: (ctx) => ctx.svc.group("New tab", () => ctx.svc.ws.addTab()),
  },
  {
    id: "duplicateTab",
    scope: "tab",
    needs: ["workspace"],
    palette: "Tabs",
    empty: true,
    icon: RiDuplicate,
    label: "Duplicate",
    value: (ctx: Tabbed) => plotsIn(ctx.tab),
    run: (ctx: Tabbed) =>
      ctx.svc.group("Duplicate tab", () => ctx.svc.ws.duplicateTab(ctx.tab)),
  },
  {
    // The page asks first when the tab has plots.
    id: "closeTab",
    scope: "tab",
    needs: ["workspace"],
    palette: "Tabs",
    place: "tabs",
    show: ["Delete"],
    keys: ["Delete"],
    keyless: true,
    what: "close tab",
    empty: true,
    icon: RiClose,
    label: "Close",
    destructive: true,
    value: (ctx: Tabbed) => plotsIn(ctx.tab),
    run: (ctx: Tabbed) => void ctx.svc.closeTab(ctx.tab),
  },
  // The page's own commands.
  {
    // The log drawer under the plots, opened on every line, or closed while it is open.
    id: "showLog",
    scope: "page",
    needs: ["workspace"],
    palette: "Docks",
    place: "page",
    show: ["`"],
    keys: ["`"],
    what: "Log",
    empty: true,
    icon: RiLog,
    active: (ctx) => ctx.svc.logShown(),
    activeIcon: RiLogHide,
    label: (ctx) => (ctx.svc.logShown() ? "Hide the log" : "Show the log"),
    run: (ctx) => void ctx.svc.toggleLog(),
  },
  {
    // X1 at time `how.t`, on its samples' clock, on every time plot of the open tab, as a line of the log places it:
    // one view step, each plot paused, as it holds the moment the cursor marks, and moved, as wide as it is, to centre a moment it does not show.
    id: "x1At",
    scope: "page",
    needs: ["workspace", "line"],
    empty: true,
    icon: RiXCursors,
    label: "Show on plots",
    run: (ctx: Context, how: { t: number }) => {
      const plots = ctx.svc.ws
        .timeIds()
        .map(ctx.svc.plotOf)
        .filter((t) => t.pv?.xd);
      if (!plots.length || !Number.isFinite(how?.t)) return false;
      ctx.svc.history.step(() => {
        const perf = clock.now();
        for (const { view, pv } of plots) {
          const [lo, hi] = pv!.xd!;
          if (how.t >= lo && how.t <= hi) view.pause(perf);
          else view.show(how.t - (hi - lo) / 2, how.t + (hi - lo) / 2, perf);
        }
        ctx.svc.cursors.set(
          "X1 at a log line",
          new Map(
            plots.map(({ id, pv }) => [
              id,
              withX(pv!.placed, "time", "a", how.t),
            ]),
          ),
        );
      });
    },
  },
  {
    // Hides dock `how.to`, 'left' or 'right', or shows it while it is hidden: the palette's row for each.
    id: "dock",
    scope: "page",
    needs: ["workspace"],
    palette: "Docks",
    empty: true,
    icon: RiDock,
    label: (ctx: Context, how: { to: Side }) =>
      `${ctx.svc.dockShown(how?.to) ? "Hide" : "Show"} the ${how?.to} dock`,
    choices: () => DOCKS,
    run: (ctx: Context, how: { to: Side }) => void ctx.svc.toggleDock(how?.to),
  },
  {
    // Lays the open tab's plots out as `how.to` of ARRANGEMENTS, as one edit. Its row has that arrangement's picture, and a check while the tab is laid out so.
    id: "arrange",
    scope: "page",
    needs: ["workspace"],
    palette: "Arrange",
    empty: true,
    icon: RiArrange,
    iconOf: (ctx: Context, how: { to: Arrangement }) => ARRANGE_ICONS[how?.to],
    label: (ctx: Context, how: { to: Arrangement }) =>
      nameIn(ARRANGEMENTS, how?.to),
    value: (ctx: Context, how?: { to: Arrangement }) =>
      how?.to === ctx.svc.ws.arrangement()
        ? { text: "", icon: RiCheck, label: "The layout now" }
        : null,
    choices: () => ARRANGEMENTS,
    run: (ctx: Context, how: { to: Arrangement }) =>
      ARRANGEMENTS.some(([name]) => name === how?.to)
        ? ctx.svc.group(`Arrange as ${nameIn(ARRANGEMENTS, how.to)}`, () =>
            ctx.svc.ws.arrange(how.to),
          )
        : false,
  },
  {
    id: "resetLayout",
    scope: "page",
    needs: ["workspace"],
    palette: "Arrange",
    empty: true,
    icon: RiReset,
    label: "Reset to default",
    run: (ctx) => ctx.svc.group("Reset", () => ctx.svc.ws.reset()),
  },
  {
    // The tabs as a file of layouts, to share.
    id: "exportTabs",
    scope: "page",
    needs: ["workspace"],
    palette: "View",
    empty: true,
    icon: RiDownload,
    label: "Export every tab…",
    value: (ctx) => counted(ctx.svc.ws.tabs.length, "tab"),
    run: (ctx) => void ctx.svc.exportTabs(),
  },
  {
    id: "importTabs",
    scope: "page",
    needs: ["workspace"],
    palette: "View",
    empty: true,
    icon: RiUpload,
    label: "Import tabs…",
    run: (ctx) => void ctx.svc.importTabs(),
  },
  // The devices' firmware.
  {
    // Has the hub look every device up in the catalog of published firmware, which it does only when asked.
    id: "checkFirmware",
    scope: "page",
    needs: ["workspace"],
    palette: "Devices",
    empty: true,
    icon: RiCheckUpdates,
    label: "Check for firmware updates",
    disabled: (ctx) => !ctx.svc.devices().some((d) => d.fw?.installed),
    run: (ctx) => void ctx.svc.checkFirmware(),
  },
  {
    // Opens the upgrade dialog of the device at route `how.to`: a row for each device.
    id: "upgradeFirmware",
    scope: "page",
    needs: ["workspace"],
    palette: "Devices",
    empty: true,
    icon: RiFirmware,
    label: "Upgrade firmware…",
    choices: (ctx) =>
      ctx.svc
        .devices()
        .map((d) => [
          d.route,
          d.name ? `${d.route} ${deviceText(d)}` : d.route,
        ]),
    disabled: (ctx) => !ctx.svc.devices().length,
    run: (ctx: Context, how: { to: string }) =>
      void ctx.svc.openUpgrade(how?.to),
  },
  {
    // Offers to upgrade every device a newer release is published for, one after another.
    id: "upgradeAll",
    scope: "page",
    needs: ["workspace"],
    palette: "Devices",
    empty: true,
    icon: RiUpgradeAll,
    label: (ctx) =>
      `Upgrade all (${ctx.svc.devices().filter(hasUpdate).length})`,
    disabled: (ctx) => !ctx.svc.devices().some(hasUpdate),
    run: (ctx) => void ctx.svc.openUpgrade(null),
  },
] satisfies readonly Spec[];

type Entry = (typeof COMMANDS)[number];
export type CommandId = Entry["id"];

/** A command of the table. */
export interface Command extends Spec {
  id: CommandId;
}

/** The second parameter of function `F`, never for one that takes none. */
type Second<F> = F extends (...args: infer A) => unknown
  ? "1" extends keyof A
    ? NonNullable<A[1]>
    : never
  : never;
type Takes<E, Name> = Name extends keyof E
  ? Second<NonNullable<E[Name]>>
  : never;
/** What a command of `Id` is made with: what its entry's functions take as `how`. */
export type How<Id extends CommandId = CommandId> = Id extends CommandId
  ? Takes<
      Extract<Entry, { id: Id }>,
      "run" | "label" | "iconOf" | "value" | "disabled" | "chosen" | "when"
    >
  : never;

/** Where a command is made. */
export interface Where {
  /** The plot it is made on, null for the page. */
  on?: string | null;
  /** The signal whose row it is made on. */
  signal?: string | null;
  /** The very signals it acts on, in place of `signal`. */
  signals?: string[];
  /** The tab it is made on, by id. */
  tab?: string | null;
  from?: Origin;
}

/** Where a command of `Id` is made, and what with. */
export type Made<Id extends CommandId> = Where & { how?: How<Id> };

/** How a command's row reads. */
export interface CommandRow {
  label: string | undefined;
  icon: Icon | undefined;
  value: Value | null;
  disabled: boolean;
  destructive: boolean;
  show: readonly string[] | null;
  gesture: readonly string[] | null;
  /** Null for a row with no submenu. */
  choices: Choices | null;
  chosen: Choice | undefined;
  /** Whether a menu has the row. */
  offered: boolean;
}

/** The row of a command that has its button: it has a label and an icon. */
export type ButtonRow = CommandRow & {
  label: string;
  icon: NonNullable<CommandRow["icon"]>;
};

/** The peak commands, as the readout's menu, the plot's menu and the x axis's settings offer them. */
export const PEAKS: readonly CommandId[] = [
  "x1ToPeak",
  "x2ToPeak",
  "peakLeft",
  "peakRight",
];
/** The command `id`. */
export const commandOf = (id: CommandId): Command =>
  COMMANDS.find((c) => c.id === id)!;
/** What `label` field `f` of a command reads in `ctx`. */
const read = (f: Command["label"], ctx: Context, how: unknown) =>
  typeof f === "function" ? f(ctx, how) : f;
/**
 * What command `c` reads as in `ctx` made with `how`, wherever it shows: its
 * label, and for a row of one of its choices, `how.to`, of a label of text,
 * the choice's name after it.
 */
function labelOf(c: Command, ctx: Context, how: unknown) {
  const label = read(c.label, ctx, how);
  if (
    typeof c.label === "function" ||
    (how as { to?: Choice } | undefined)?.to === undefined ||
    !c.choices
  )
    return label;
  return `${label} › ${nameIn(c.choices(ctx, how), (how as { to: Choice }).to)}`;
}
/** The headings the command palette lists commands under (`palette`), in its order. */
export const PALETTE = [
  "Tabs",
  "Docks",
  "Arrange",
  "Plots",
  "View",
  "Devices",
] as const;
export type Heading = (typeof PALETTE)[number];
/** The scopes of the commands that act on no plot. */
export const PLOTLESS: readonly Scope[] = ["tab", "page"];
/** What a command may need of where its plots are (`needs`). */
export const HOSTED: readonly Need[] = ["workspace", "live"];
/** What a command may need of where it is made (`needs`): a command that needs one is not in the palette. */
export const ORIGIN: readonly Need[] = ["axis", "signals", "line"];
/** Whether the command palette lists command `c`: it shows somewhere, by its label, and needs nothing of where it is made. */
export const listed = (c: Pick<Command, "label" | "needs">) =>
  !!c.label && !c.needs?.some((n) => ORIGIN.includes(n));

/**
 * The commands of a PlotHost (plothost.ts) over `svc`, its services.
 */
export function commands(svc: Services) {
  /** What command `id`, made at `where`, acts on: its context. */
  function context(
    id: CommandId,
    {
      on = null,
      signal = null,
      signals,
      tab = null,
      from = "menu",
    }: Where = {},
  ): Context {
    const c = commandOf(id);
    if (PLOTLESS.includes(c.scope))
      return {
        plots: [],
        all: [],
        on: null,
        lead: null,
        signals: [],
        tab:
          c.scope === "tab"
            ? (svc.ws.tabs.find((t) => t.id === tab) ?? svc.ws.tab)
            : null,
        from,
        svc,
      };
    const all = (on !== null ? svc.targets(on) : svc.pageTargets(c.scope))
      .map(svc.plotOf)
      .filter((t) => t.plot);
    const plots = c.kinds
      ? all.filter((t) => c.kinds!.includes(t.plot.kind))
      : all;
    const made = on !== null ? svc.plotOf(on) : null;
    const lead =
      made ?? plots.find((t) => t.id === svc.last()) ?? plots[0] ?? null;
    return {
      plots,
      all,
      on: made,
      lead,
      signals: c.needs?.includes("signals")
        ? (signals ?? svc.signalTargets(signal))
        : [],
      tab: null,
      from,
      svc,
    };
  }
  /** Whether the host has what command `c` needs of it. */
  const hosted = (c: Command) =>
    !c.needs?.some((n) => HOSTED.includes(n) && !svc.has(n));
  return {
    context,
    /**
     * Runs command `id`, made at `where`, with `how`. Says whether it was
     * taken: the host has what it needs, it had plots to act on, of any
     * kind, or runs with none, had the signals it needs, and did not
     * decline. It runs on the plots of its kinds.
     */
    run<Id extends CommandId>(id: Id, { how, ...where }: Made<Id> = {}) {
      const c = commandOf(id);
      if (!hosted(c)) return false;
      const ctx = context(id, where);
      if (c.needs?.includes("signals") && !ctx.signals.length) return false;
      if (!ctx.all.length && !c.empty) return false;
      if (!ctx.plots.length && !c.empty) return true;
      return c.run(ctx, how) !== false;
    },
    /** How command `id`'s row reads, made at `where` with `how`. */
    row<Id extends CommandId>(
      id: Id,
      { how, ...where }: Made<Id> = {},
    ): CommandRow {
      const c = commandOf(id),
        ctx = context(id, where);
      return {
        label: labelOf(c, ctx, how),
        icon:
          c.iconOf?.(ctx, how) ??
          (c.active?.(ctx, how) ? c.activeIcon : c.icon),
        value: c.value?.(ctx, how) ?? null,
        disabled: !!c.disabled?.(ctx, how),
        destructive: !!c.destructive,
        show: c.keyless ? null : (c.show ?? null),
        gesture: c.gesture ?? null,
        choices:
          (how as { to?: Choice } | undefined)?.to === undefined
            ? (c.choices?.(ctx, how) ?? null)
            : null,
        chosen: c.chosen?.(ctx, how),
        offered: hosted(c) && (!c.when || !!c.when(ctx, how)),
      };
    },
    /** What command `id`'s `check` answers, made on plot `on`, or null for a command with none, or one the host has not what it needs. */
    check(id: CommandId, { on = null }: Where = {}): Promise<CopyCheck | null> {
      const c = commandOf(id);
      return c.check && hosted(c)
        ? c.check(context(id, { on }))
        : Promise.resolve(null);
    },
    /**
     * The palette's rows now, in the table's order: `how` what the row runs
     * its command with, `label` what
     * the command reads as (`labelOf`), `group` its heading, and `find`
     * the words the palette matches what is typed against: the heading, the
     * label and the id. A command it lists (`listed`) has a row for each of
     * its choices, or one, while it can be chosen: a command on plots while
     * it has plots to act on now, or runs with none and is on, as Restore is
     * while plots are maximized; a command of the page or a tab always.
     */
    offered() {
      return (COMMANDS as readonly Command[])
        .filter((c) => listed(c) && hosted(c))
        .flatMap((c) => {
          const ctx = context(c.id, { from: "palette" });
          if (
            !PLOTLESS.includes(c.scope) &&
            !(ctx.plots.length || (c.empty && c.active?.(ctx)))
          )
            return [];
          if (c.disabled?.(ctx)) return [];
          return (c.choices?.(ctx) ?? [[undefined]]).map(([to]) => {
            const how = to === undefined ? undefined : { to },
              label = labelOf(c, ctx, how);
            return {
              id: c.id,
              how,
              label,
              find: `${c.palette!.toLowerCase()} ${label} ${c.id}`,
              group: c.palette!,
            };
          });
        });
    },
  };
}
