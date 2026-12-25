// Layout tabs as data: what a tab holds, the tab a new page starts with, and
// how tabs are kept in this browser and moved between people as a file.
//
// The tabs are kept in localStorage under SAVE_KEY as {tabs, activeId}.
// Outside tools read that key and shape, so `tabFromJson` is the one place
// that reads it, and a change to it changes the key. A paused time plot is
// kept with its `view` there too, as View `state` gives it without spectra,
// so the page loads it paused where it was (History `settle`); the
// tabs the page edits hold no view.

import { cursorsFromJson, withoutX } from "./cursors.ts";
import { fromJson, plotIds, presets } from "./layout.ts";
import { isCaptureKey } from "./protocol.ts";
import { drawnKind } from "./constants.ts";
import type { Kind, Mode } from "./constants.ts";
import type { Cursors } from "./cursors.ts";
import type { SavedNode, Tree } from "./layout.ts";
import type { CaptureView, ShotMode } from "./shots.ts";
import type { AxisFormat } from "./units.ts";

export type Scale = "log" | "linear";
/** The side of an independent plot a signal's axis shows on, if any (plot.ts `axisSlots`). */
export type AxisSide = "left" | "right" | "none";

/** One axis's settings, as units.ts `axisFormat` reads them, each absent at Auto. */
export type AxisSettings = Readonly<Partial<AxisFormat>>;

/** Where a legend or a readout was dragged, each a share of the room around it, 0 to 1. */
export interface At {
  readonly x: number;
  readonly y: number;
}

/** A plot's signal. */
export interface Item {
  readonly id: string;
  /** A trace's `name` as the hub sends it, or on a capture plot a capture's (`captureKey`). */
  readonly key: string;
  readonly hidden?: boolean;
  /** Whether a spectrum hides the signal's noise floor. */
  readonly floorHidden?: boolean;
  /** The name the legend gives it in place of the signal's. */
  readonly label?: string;
}

export interface Plot {
  readonly id: string;
  readonly kind: Kind;
  readonly mode: Mode;
  /** Captures or signals that stream, never both (`kindWith`). */
  readonly items: readonly Item[];
  /** A spectrum's frequency scale. */
  readonly xScale: Scale;
  /** A spectrum's density scale. */
  readonly yScale: Scale;
  /** A capture plot's y scale (`yScaleField`). */
  readonly captureYScale?: Scale;
  /** Whether the legend shows in the plot. */
  readonly legend: boolean;
  /** Top right when absent. */
  readonly legendAt?: At;
  /** Absent while none is placed. */
  readonly cursors?: Cursors;
  /** False while the cursors' readout is hidden. */
  readonly readout?: boolean;
  /** Top left when absent. */
  readonly readoutAt?: At;
  /** An independent plot's axes, by signal key. */
  readonly axisSides?: Readonly<Record<string, AxisSide>>;
  /** Each y axis's settings, by its range key: 'shared', or the signal key of an axis of its own. */
  readonly yFormat?: Readonly<Record<string, AxisSettings>>;
  /** A spectrum's or a capture's x axis: its digits and notation. */
  readonly xFormat?: AxisSettings;
  /** The stretch of that x axis shown, absent or null for all of it. */
  readonly fRange?: readonly [number, number] | null;
  /** Whether a capture plot asks for captures again and again. */
  readonly auto?: boolean;
  /** Seconds after each capture it asks for the next, constants.ts CAPTURE_DELAY when absent. */
  readonly autoDelay?: number;
  /** How a capture plot shows its shots (shots.ts), the newest alone when absent. */
  readonly shots?: ShotMode;
  readonly shotCount?: number;
  /** Whether a capture plot shows its shots along their x or as their spectra (constants.ts `drawnKind`), along their x when absent. */
  readonly captureView?: CaptureView;
  /** The grid is drawn unless false. */
  readonly grid?: boolean;
  /** A time axis reads as seconds from its left edge when 'seconds'. */
  readonly xTime?: "seconds" | null;
}

export interface Tab {
  readonly id: string;
  readonly name: string;
  /** By plot id. */
  readonly plots: Readonly<Record<string, Plot>>;
  /** The split tree over the plot ids, or null for an empty tab. */
  readonly layout: Tree | null;
}

export type TabContent = Pick<Tab, "plots" | "layout">;

/** A paused view as it is kept: View `state` (plot.ts) without spectra. */
export interface PausedView {
  live: false;
  window: number;
  span: number;
  right: number;
  pausedAt: number;
  pausedHistory: number | null;
  /** The y ranges held, by the kind drawn and range key. */
  yRanges: Record<string, Record<string, number[]>>;
}

/** A tab as a file or the browser's storage holds it, before `tabFromJson` checks it. */
export interface SavedTab {
  id?: unknown;
  name?: unknown;
  plots?: Record<string, SavedPlot | null> | null;
  layout?: SavedNode | null;
}
interface SavedPlot {
  items?: ({ key?: unknown } | null)[];
  kind?: Kind;
  mode?: Mode;
  view?: unknown;
  cursors?: unknown;
}

export const SAVE_KEY = "tl-plot-tabs-v2";
/** The `format` of an exported file of tabs. */
export const FILE_FORMAT = "twinleaf-plot-layouts";

let n = 0;
/** An id no other tab, plot or signal item on the page has, starting with `prefix`. */
export const uid = (prefix: string) =>
  `${prefix}-${++n}-${Math.random().toString(36).slice(2, 6)}`;
/** A plot's item showing signal `key`. */
export const chip = (key: string): Item => ({ id: uid("c"), key });
/**
 * What a plot is until it is set otherwise: log scales and no legend. Every
 * plot holds each, so setting a field to what it already shows changes
 * nothing.
 */
export const PLOT_DEFAULTS = Object.freeze<
  Pick<Plot, "xScale" | "yScale" | "legend">
>({ xScale: "log", yScale: "log", legend: false });
/** Plot fields that are what its view shows, not what was edited: no undo step holds them. */
export const VIEW_FIELDS = new Set<keyof Plot>(["fRange"]);
export const newPlot = (
  kind: Kind,
  mode: Mode,
  keys: readonly string[],
): Plot => ({
  id: uid("p"),
  kind,
  mode,
  ...PLOT_DEFAULTS,
  items: keys.map(chip),
});

/**
 * The field of `plot` that holds the scale of the y axis it draws, 'log' or
 * 'linear': a capture plot's `captureYScale` along its x, linear until
 * set, as a capture's values are of either sign; any other plot's, and a
 * capture plot's in its Spectrum view, `yScale`, a spectrum's density
 * scale, log until set (PLOT_DEFAULTS).
 */
export const yScaleField = (plot: Pick<Plot, "kind" | "captureView">) =>
  drawnKind(plot) === "capture" ? "captureYScale" : "yScale";
/** Whether the y axis `plot` draws is log (`yScaleField`): a time plot's never is. */
export const yLogOf = (
  plot: Pick<Plot, "kind" | "captureView" | "yScale" | "captureYScale">,
) =>
  drawnKind(plot) === "time"
    ? false
    : yScaleField(plot) === "yScale"
      ? plot.yScale !== "linear"
      : plot[yScaleField(plot)] === "log";

/** What the page says where a plot takes none of the signals given it, by `kindWith`. */
export const APART = "A capture and a signal do not share a plot";

/**
 * The kind `plot` is once it shows the signal of `key` too, or null where
 * it cannot: a plot shows captures or the signals that stream, never both,
 * as they share no x axis. A plot with no signal takes either, and becomes
 * a capture plot with a capture, and a time plot again with a signal.
 */
export function kindWith(
  plot: Pick<Plot, "kind" | "items">,
  key: string,
): Kind | null {
  const capture = isCaptureKey(key);
  if (!plot.items.length)
    return capture ? "capture" : plot.kind === "capture" ? "time" : plot.kind;
  return capture === (plot.kind === "capture") ? plot.kind : null;
}

/**
 * `plot` with those of the signals `keys` it lacks and can show
 * (`kindWith`), after the ones it has, or null where it takes none.
 */
export function joined(
  plot: Pick<Plot, "kind" | "items">,
  keys: Iterable<string>,
): Pick<Plot, "kind" | "items"> | null {
  let { kind, items } = plot;
  for (const key of keys) {
    const next: Kind | null = items.some((i) => i.key === key)
      ? null
      : kindWith({ kind, items }, key);
    if (next) [kind, items] = [next, [...items, chip(key)]];
  }
  return items === plot.items ? null : { kind, items };
}
/** The plots and layout a new page starts with, of the simulator's signals. */
export function defaultContent(): TabContent {
  const ps = [
    newPlot("time", "overlay", ["sine.sine", "aux.triangle"]),
    newPlot("time", "stacked", [
      "sine.sine",
      "sine.cosine",
      "aux.triangle",
      "aux.sawtooth",
    ]),
    newPlot("time", "independent", ["sine.cosine", "aux.sawtooth"]),
    newPlot("spectrum", "overlay", [
      "sine.sine",
      "sine.cosine",
      "aux.triangle",
    ]),
  ];
  return {
    plots: Object.fromEntries(ps.map((p) => [p.id, p])),
    layout: presets.grid(ps.map((p) => p.id)),
  };
}

export const makeTab = (
  name: string,
  content: TabContent = defaultContent(),
): Tab => ({ id: uid("t"), name, ...content });
export const emptyTab = (name: string) =>
  makeTab(name, { plots: {}, layout: null });

/** A copy of tab `t` whose tab, plots and items all have fresh ids, so it shares none with its source. */
export function remapIds(t: Tab): Tab {
  const map: Record<string, string> = {};
  const plots: Record<string, Plot> = {};
  for (const [id, p] of Object.entries(t.plots)) {
    map[id] = uid("p");
    plots[map[id]] = {
      ...p,
      id: map[id],
      items: p.items.map((i) => chip(i.key)),
    };
  }
  const walk = (node: Tree | null): Tree | null =>
    !node
      ? null
      : node.type === "leaf"
        ? { ...node, plotId: map[node.plotId] }
        : { ...node, a: walk(node.a)!, b: walk(node.b)! };
  return { id: uid("t"), name: t.name, plots, layout: walk(t.layout) };
}

/** The paused view JSON `v` describes, as View `state` gives one without spectra, or null when it is none or does not hold together. */
function pausedFromJson(v: unknown): PausedView | null {
  const number = (n: unknown): n is number =>
    typeof n === "number" && isFinite(n);
  const object = (o: unknown): o is Record<string, unknown> =>
    !!o && typeof o === "object" && !Array.isArray(o);
  if (
    !object(v) ||
    v.live !== false ||
    !["window", "span", "right", "pausedAt"].every((k) => number(v[k]))
  )
    return null;
  if (
    !(v.pausedHistory === null || number(v.pausedHistory)) ||
    !object(v.yRanges)
  )
    return null;
  const yRanges: PausedView["yRanges"] = {};
  for (const [kind, byKey] of Object.entries(v.yRanges))
    for (const [key, r] of Object.entries(object(byKey) ? byKey : {}))
      if (Array.isArray(r) && r.length === 2 && r.every(number))
        (yRanges[kind] ??= {})[key] = [...r];
  const { window, span, right, pausedAt, pausedHistory } = v;
  return {
    live: false,
    window,
    span,
    right,
    pausedAt,
    pausedHistory,
    yRanges,
  } as PausedView;
}

/**
 * The tab saved or imported JSON describes, or null if it does not hold
 * together: a name, plots with items, and a layout over those plots. A
 * plot's cursors are read as far as they hold together, but for its time X
 * cursors, which only a time plot kept paused keeps: any other view starts
 * live, which has none (cursors.ts). Such a plot's view goes into `paused`,
 * a Map by plot id, when given; without it none is kept. Its items get
 * fresh ids, as one shared with another plot or the signal list
 * confuses the drag library.
 */
export function tabFromJson(
  t: SavedTab | null | undefined,
  paused: Map<string, PausedView> | null = null,
): Tab | null {
  if (
    !t ||
    typeof t.name !== "string" ||
    typeof t.plots !== "object" ||
    !t.plots
  )
    return null;
  const plots: Record<string, Plot> = {},
    views = new Map<string, PausedView>();
  for (const [id, p] of Object.entries(t.plots)) {
    if (!p || !Array.isArray(p.items)) return null;
    const view = paused && p.kind === "time" ? pausedFromJson(p.view) : null;
    if (view) views.set(id, view);
    const { cursors: _, view: __, ...rest } = p,
      read = cursorsFromJson(p.cursors),
      cursors = view ? read : withoutX(read, "time");
    // A signal its plot's kind does not show is left out (`kindWith`).
    const keys = p.items
      .filter((i) => i && typeof i.key === "string")
      .map((i) => i!.key as string)
      .filter((key) => isCaptureKey(key) === (p.kind === "capture"));
    plots[id] = {
      ...PLOT_DEFAULTS,
      ...rest,
      id,
      items: keys.map(chip),
      ...(cursors && { cursors }),
    } as Plot;
  }
  const layout = t.layout ? fromJson(t.layout) : null;
  const ids = plotIds(layout);
  if (
    (t.layout && !layout) ||
    !ids.every((id) => plots[id]) ||
    new Set(ids).size !== ids.length
  )
    return null;
  for (const [id, view] of views) paused!.set(id, view);
  return {
    id: typeof t.id === "string" ? t.id : uid("t"),
    name: t.name,
    plots,
    layout,
  };
}

/** The tabs kept in `storage`, or one default tab, and in `views` the paused views kept, by plot id. */
export function loadTabs(storage: Pick<Storage, "getItem">): {
  tabs: Tab[];
  activeId: string;
  views: Map<string, PausedView>;
} {
  try {
    const saved: { tabs?: SavedTab[]; activeId?: string } | null = JSON.parse(
        storage.getItem(SAVE_KEY)!,
      ),
      views = new Map<string, PausedView>();
    const tabs = (saved?.tabs ?? [])
      .map((t) => tabFromJson(t, views))
      .filter(Boolean) as Tab[];
    if (tabs.length)
      return {
        tabs,
        activeId: tabs.some((t) => t.id === saved!.activeId)
          ? saved!.activeId!
          : tabs[0].id,
        views,
      };
  } catch {
    // What is saved cannot be read: the defaults stand.
  }
  const t = makeTab("Main");
  return { tabs: [t], activeId: t.id, views: new Map<string, PausedView>() };
}

/**
 * Keeps `tabs` and the open one in `storage`, each time plot whose View
 * `viewOf(id)` gives is paused with that view. A storage that refuses
 * keeps nothing.
 */
export function saveTabs(
  storage: Pick<Storage, "setItem">,
  tabs: readonly Tab[],
  activeId: string,
  viewOf: (
    id: string,
  ) => { state(): { live: boolean; spectra?: unknown } } | undefined = () =>
    undefined,
) {
  const kept = tabs.map((t) => {
    const plots = Object.entries(t.plots).map(([id, p]) => {
      const s = p.kind === "time" ? viewOf(id)?.state() : null;
      if (!s || s.live) return [id, p];
      const { spectra: _, ...view } = s;
      return [id, { ...p, view }];
    });
    return { ...t, plots: Object.fromEntries(plots) };
  });
  try {
    storage.setItem(SAVE_KEY, JSON.stringify({ tabs: kept, activeId }));
  } catch {
    // The storage refuses it: it is not kept.
  }
}

/** The text of a file of `tabs`, to share them. */
export function exportText(tabs: readonly Tab[]) {
  const data = {
    format: FILE_FORMAT,
    version: 1,
    tabs: tabs.map(({ name, plots, layout }) => ({ name, plots, layout })),
  };
  return JSON.stringify(data, null, 2);
}

/** The tabs of an exported file's `text`, each with fresh ids. Throws an Error saying why there are none. */
export function importText(text: string) {
  const data: { format?: unknown; tabs?: SavedTab[] } | null = JSON.parse(text);
  if (data?.format !== FILE_FORMAT)
    throw new Error("not a Twinleaf layout file");
  const tabs = (data.tabs ?? [])
    .map((t) => tabFromJson(t))
    .filter((t) => t !== null)
    .map(remapIds);
  if (!tabs.length) throw new Error("no layouts in the file");
  return tabs;
}
