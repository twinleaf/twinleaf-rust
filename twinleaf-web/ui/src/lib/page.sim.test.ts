// Random runs of commands on a page: a real Page, its PlotHost and a PlotView
// for each plot of its open tab, over a hub with no socket and a canvas that
// draws nothing. `SAYS` says of each command of the table (commands.ts) what
// it leaves on a plot; the laws hold for them all:
// - A command made on a plot acts on every selected plot when the plot is
//   one of them, or else on it alone (round 1 Selection #1 to #5, #7); one of
//   the page acts on the selected plots, and with none selected a view
//   command on every plot shown (round 2 Selection #3). What it changes on
//   one it changes on each that can take it, and on no other. Maximize shows
//   those plots alone, and Split puts an empty plot beside each and selects
//   the new plots (round 2 Selection #5 and #6).
// - A command made on a y axis acts, on each plot, on its axis in the same
//   units, and leaves a plot with none alone.
// - An edit is one undo step (round 1 #24 to #26), named for how many plots
//   it changed, not how many it was aimed at. Undo puts back the tabs and
//   the selection as they were just before it, redo as just after. Whatever
//   plots a command moves, it is one view step, which one Back takes back
//   (round 2, View history #6). One that changes nothing makes no step.
// That each control runs its command, on the plots these laws count on, is
// controls.sim.test.ts's.
import { flushSync } from "svelte";
import { beforeAll, expect, it, vi } from "vitest";
import fc from "fast-check";
import { fid, keyOf, showCaptures } from "../../tests/harness/captures.js";
import { feed, stubHub } from "../../tests/harness/hub.js";
import * as clock from "./clock.ts";
import { Colors } from "./colors.svelte.ts";
import { COMMANDS, PLOTLESS, commandOf } from "./commands.ts";
import { CAPTURE_DELAY, drawnKind, isSlice } from "./constants.ts";
import { hasTimeX, xOf, yOf } from "./cursors.ts";
import { Favorites } from "./favorites.svelte.ts";
import { History, IDLE_MS } from "./history.svelte.ts";
import { equal, plotIds, presets, splitBeside } from "./layout.ts";
import { allMet } from "./machine.ts";
import { Page } from "./page.svelte.ts";
import { PlotView, View } from "./plot.ts";
import { PlotHost } from "./plothost.ts";
import { isCaptureKey } from "./protocol.ts";
import { DOUBLE_CLICK_MS, SIGNAL } from "./selection.svelte.ts";
import { VIEW_FIELDS, makeTab, newPlot, yLogOf, yScaleField } from "./tabs.ts";
import { axisFormat } from "./units.ts";
import { Views } from "./views.ts";
import { Workspace } from "./workspace.svelte.ts";
import type { CommandId, How, Need } from "./commands.ts";
import type { Arrangement } from "./constants.ts";
import type { Dir, Tree } from "./layout.ts";
import type { ViewState } from "./plot.ts";
import type { Plot, Tab } from "./tabs.ts";
import type { AxisFormat } from "./units.ts";

// The page's notices go nowhere: with no page to show them, they would only pile up.
vi.mock("svelte-sonner");
/** A canvas's context, 2D or WebGL, that draws nothing: text has a width, a constant is its own name, and any other member does nothing. */
const context = new Proxy(
  {
    measureText: (text: string) => ({ width: 6 * text.length }),
    getImageData: () => ({ data: [0, 0, 0, 255] }),
    createLinearGradient: () => ({ addColorStop() {} }),
    getShaderParameter: () => true,
    getProgramParameter: () => true,
  } as Record<string | symbol, unknown>,
  {
    get: (own, k) =>
      (own[k] ??= /^[A-Z][A-Z_]+$/.test(String(k)) ? k : () => null),
  },
);
beforeAll(() => {
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(
    context as never,
  );
  // Every token of the theme has a value, so plots read them once.
  vi.spyOn(window, "getComputedStyle").mockReturnValue({
    getPropertyValue: () => "black",
  } as never);
});

/** The signals a new page's plots show, two and two in unlike units. */
const UNITS: Record<string, string> = {
    "sine.sine": "V",
    "sine.cosine": "V",
    "aux.triangle": "nT",
    "aux.sawtooth": "nT",
  },
  SIGNALS = Object.keys(UNITS);
const CAPTURES = [
  { rpc: "a.fid", units: "V" },
  { rpc: "b.fid", units: "V" },
  { rpc: "c.fid", units: "nT" },
];
const pick = <T>(of: readonly T[], n: number): T => of[n % of.length];

/** What a plot may draw, a capture plot in its Spectrum view among them: its kind, and its X1 and X2. */
const DRAWS = {
  time: { kind: "time", x: { x: { a: 14, b: 18 } } },
  spectrum: { kind: "spectrum", x: { f: { a: 5, b: 20 } } },
  capture: { kind: "capture", x: { c: { a: 2e-5, b: 8e-5 } } },
  density: { kind: "capture", x: { f: { a: 5000, b: 20000 } } },
} as const;
const spec = fc.record({
  draws: fc.constantFrom("time", "spectrum", "capture", "density"),
  mode: fc.constantFrom("overlay", "independent", "stacked"),
  signals: fc.subarray([0, 1, 2, 3]),
  /** Whether it has X1 and X2, a time plot paused with them, on every axis Y1 and Y2 and a range set by hand, and on each axis a setting. */
  set: fc.boolean(),
});
type Spec = typeof spec extends fc.Arbitrary<infer T> ? T : never;

/** The page over plots `specs` of its open tab, an empty tab and one with a plot after it, on a hub that has 20 s of each signal and a shot of each capture. */
function open(specs: readonly Spec[]) {
  const time = clock.virtual();
  const hub = stubHub(
    SIGNALS,
    [
      { name: "gain", channel: "setting" },
      { name: "rate", channel: "setting" },
    ],
    ["/"],
    UNITS,
  );
  showCaptures(
    hub,
    CAPTURES.map(({ rpc, units }) => ({
      rpc,
      label: { name: rpc, units, x_name: "Time", x_units: "s" },
      shot: fid(200),
    })),
  );
  /** `v` on every y axis of plot `p`. */
  const onAxes = (p: Plot, v: unknown) =>
    Object.fromEntries(
      (p.mode === "overlay" ? ["shared"] : p.items.map((i) => i.key)).map(
        (axis) => [axis, v],
      ),
    );
  const plots = specs.map(({ draws, mode, signals, set }): Plot => {
    const { kind, x } = DRAWS[draws],
      keys =
        kind === "capture"
          ? signals
              .filter((i) => i < CAPTURES.length)
              .map((i) => keyOf(CAPTURES[i].rpc) as string)
          : signals.map((i) => SIGNALS[i]);
    const plot: Plot = {
      ...newPlot(kind, mode, keys),
      ...(draws === "density" && { captureView: "spectrum" }),
    };
    return set
      ? ({
          ...plot,
          cursors: {
            ...x,
            y: { [drawnKind(plot)]: onAxes(plot, { a: 1, b: 2 }) },
          },
          xFormat: { digits: 3 },
          yFormat: onAxes(plot, { digits: 3 }),
        } as Plot)
      : plot;
  });
  const tab = (name: string, of: Plot[]) =>
    makeTab(name, {
      plots: Object.fromEntries(of.map((p) => [p.id, p])),
      layout: of.length ? presets.grid(of.map((p) => p.id)) : null,
    });
  const tabs = [
    tab("A", plots),
    tab("B", []),
    tab("C", [newPlot("time", "overlay", [SIGNALS[0]])]),
  ];
  const ws = new Workspace({ tabs, activeId: tabs[0].id }),
    history = new History(ws, new Favorites(null)),
    views = new Views(hub);
  const colors = new Colors(null),
    registry = new Set<PlotView>(),
    host = new PlotHost({ hub, ws, history, views, registry, colors });
  const page = new Page({
    hub,
    ws,
    history,
    views,
    plots: host,
    storage: { getItem: () => null, setItem() {} },
  });
  const dispose = [
    host.surface(document.createElement("canvas")),
    page.start(),
    () => registry.forEach((pv) => pv.letGo()),
    () => time.end(),
  ];
  /** Shows plot `id` of the open tab, as its card does (PlotCard.svelte), its body 600 by 400 px. */
  const show = (id: string) => {
    const body = document.createElement("div"),
      overlay = body.appendChild(document.createElement("canvas")),
      view = host.view(id);
    body.getBoundingClientRect = () =>
      ({ left: 0, top: 0, width: 600, height: 400 }) as DOMRect;
    body.checkVisibility = () => ws.shows(id);
    registry.add(
      new PlotView({
        body,
        overlay,
        hub,
        view,
        colors,
        plotId: id,
        renderer: host.renderer!,
        hoverTime: host.hover,
        steps: host.history,
        cursors: host.cursors,
        onFollow() {},
        targets: () => host.targets(id).map((p) => host.view(p)),
        onFrequencies: (lo, hi) => host.setView(id, { fRange: [lo, hi] }),
        config: () => {
          const plot = ws.plots[id],
            items = plot.items.filter((i) => !i.hidden);
          return {
            kind: drawnKind(plot),
            captures: plot.kind === "capture",
            mode: plot.mode,
            sides: plot.axisSides,
            keys: items.map((i) => i.key),
            floorsHidden: [],
            xLog: plot.xScale !== "linear",
            yLog: yLogOf(plot),
            fRange: plot.fRange ?? null,
            shots: plot.shots,
            shotCount: plot.shotCount,
            yFormat: plot.yFormat ?? null,
            xFormat: plot.xFormat ?? null,
            grid: true,
            xTime: null,
            readoutAt: null,
          };
        },
      }),
    );
  };
  /** Draws the plots of the open tab, each as it is now. */
  const draw = () => {
    flushSync();
    for (const pv of registry)
      if (!ws.plots[pv.plotId]) {
        pv.letGo();
        registry.delete(pv);
      }
    for (const id of Object.keys(ws.plots)) if (!host.pv(id)) show(id);
    host.draw(clock.now());
    // A fault the walk steps around: a plot emptied keeps the axes it drew last, which commands still reach.
    for (const pv of registry)
      if (!ws.plots[pv.plotId].items.length)
        Object.assign(pv, { yAxes: [], xd: null });
  };
  feed(hub);
  specs.forEach(({ draws, set }, i) => {
    const view = host.view(plots[i].id);
    if (set)
      view.restore(
        {
          ...view.state(),
          yRanges: { [scaleOf(plots[i])]: onAxes(plots[i], [0, 3]) },
        } as ViewState,
        clock.now(),
      );
    if (set && draws === "time") view.pause(clock.now());
  });
  return {
    hub,
    page,
    ws,
    host,
    history,
    time,
    draw,
    dispose: () => dispose.forEach((end) => end()),
  };
}
type World = ReturnType<typeof open>;

/** What a plot is and shows, in the tab it is in, with each y axis it draws and the units of its signals. */
interface Shot {
  plot: Plot;
  view: ViewState;
  tab: string;
  axes: { key: string; units: string }[];
}
function look({ ws, host }: World) {
  return new Map(
    ws.tabs.flatMap((t) =>
      Object.values(t.plots).map((plot): [string, Shot] => {
        const axes = (host.pv(plot.id)?.yAxes ?? []).map((a) => ({
          key: a.key,
          units:
            [...new Set(a.plans.map((p) => p.t.meta.units))].sort().join() +
            (drawnKind(plot) === "spectrum" ? " density" : ""),
        }));
        return [
          plot.id,
          { plot, view: host.view(plot.id).state(), tab: t.id, axes },
        ];
      }),
    ),
  );
}
/** Tabs or a plot as text, less what a view shows. */
const text = (v: unknown) =>
  JSON.stringify(v, (k, x: unknown) =>
    VIEW_FIELDS.has(k as keyof Plot) ? undefined : x,
  );
/** The values `v` holds, each with its path. */
const leaves = (v: unknown, path = ""): [path: string, value: unknown][] =>
  v && typeof v === "object"
    ? Object.entries(v).flatMap(([k, x]) => leaves(x, `${path}/${k}`))
    : v === undefined
      ? []
      : [[`${path}/`, v]];
/** What a view shows: the moment a live one is at is the clock's, and one paused before the hub's oldest time, 0, is shown from it. */
const showing = ({ live, window, span, right, yRanges }: ViewState) => [
  live,
  window,
  span,
  live || Math.max(right!, span),
  yRanges,
];
const viewed = (s: Shot) =>
  JSON.stringify([showing(s.view), s.plot.fRange ?? null, s.plot.kind]);

/** A command as it is run: on plot `on` or from the page, on y axis `key` of it, with `how`, on plots `ids`, `lead` the one a toggle reads; and the page as it was before. */
interface Made {
  w: World;
  n: number;
  on: Shot | null;
  lead: Shot;
  ids: string[];
  key?: string;
  how: unknown;
  signals: string[];
  tab: Tab;
  before: ReadonlyMap<string, Shot>;
  tabs: readonly Tab[];
  layout: Tree | null;
  maximized: readonly string[] | null;
}
/** What a command may be made with. */
interface Taken {
  key: string;
  to: unknown;
  lo: number;
  hi: number;
  s: number;
  t: number;
  range: [number, number] | null;
  back: boolean;
  shift: boolean;
}
const how = (m: Made) => m.how as Taken;
/** The y axis of plot `s` in the units of the one `m` is made on: of the same signal, or else the first. */
function axisOf(m: Made, s: Shot) {
  const units = m.on?.axes.find((a) => a.key === m.key)?.units,
    like = m.before.get(s.plot.id)!.axes.filter((a) => a.units === units);
  return (like.find((a) => a.key === m.key) ?? like[0])?.key;
}

/**
 * What a command leaves on every plot it is run on that `can` take it: what `reads` reads is `want`, the value it sets unless given. `ids` is the plots a command of
 * the page acts on, `how` what it is made with, unless that is a choice of its row, and `then` checks what it does to the page beside, `made` the plots it made.
 */
interface Says {
  ids?(m: Made): string[];
  how?(m: Made): unknown;
  can?(s: Shot, m: Made): unknown;
  reads?(s: Shot, m: Made): unknown;
  want?(m: Made, s: Shot): unknown;
  then?(m: Made, made: string[]): void;
}
const onAxis = (s: Shot, m: Made) => axisOf(m, s);
/** Whether the axis `m` is made on is of signals in unlike units. */
const mixed = (m: Made) =>
  !!m.on?.axes.find((a) => a.key === m.key)?.units.includes(",");
const alike = (s: Shot, m: Made) =>
  drawnKind(s.plot) === drawnKind(m.lead.plot);
/** One field of how an axis is written, `format` of a plot, the others left as they are. */
const setting = (
  field: keyof AxisFormat,
  to: readonly unknown[],
  can: Says["can"] = onAxis,
  format = (s: Shot, m: Made) => axisFormat(s.plot.yFormat?.[axisOf(m, s)!]),
): Says => ({
  how: (m) => ({ key: m.key, to: pick(to, m.n) }),
  can,
  reads: format,
  want: (m, s) => ({ ...format(s, m), [field]: how(m).to }),
});
const xSetting = (field: "digits" | "notation", to: readonly unknown[]) => ({
  ...setting(field, to, alike, (s) => axisFormat(s.plot.xFormat)),
  how: (m: Made) => ({ to: pick(to, m.n) }),
});
/** How many of a pair of cursors are placed. */
const placed = ({ a, b }: { a: number | null; b: number | null }) =>
  +(a !== null) + +(b !== null);
const xs = (s: Shot) => xOf(s.plot.cursors, drawnKind(s.plot));
const ys = (s: Shot, m: Made) =>
  yOf(s.plot.cursors, drawnKind(s.plot), axisOf(m, s)!);
const shows = (s: Shot, key?: string) =>
  s.plot.items.some((i) => i.key === key);
/** Those of the signals `m` acts on that a plot of `items` can show: captures, or signals that stream, as the first it has. */
const shared = (items: Plot["items"], m: Made) =>
  m.signals.filter(
    (k) => isCaptureKey(k) === isCaptureKey(items[0]?.key ?? m.signals[0]),
  );
/** What the view of plot `p` holds the y ranges of what it draws by, and those `s` holds, by axis. */
const scaleOf = (p: Plot) =>
  isSlice(drawnKind(p))
    ? `${drawnKind(p)}:${yLogOf(p) ? "log" : "linear"}`
    : "time";
const held = (s: Shot) => s.view.yRanges[scaleOf(s.plot)] ?? {};
/** What the view of plot `s` shows once moved as `fn` moves a View of its own that shows the same. */
function movedBy(fn: (v: View, m: Made) => void, m: Made, s: Shot) {
  const { live, window, span, right, pausedAt, pausedHistory, yRanges } =
      s.view,
    { held } = m.w.host.view(s.plot.id);
  const v = Object.assign(new View(m.w.hub), {
    live,
    window,
    span,
    right,
    pausedAt,
    pausedHistory,
    held,
  });
  fn(v, m);
  return showing({ ...v.state(), yRanges });
}
const moves = (fn: (v: View, m: Made) => void, more: Says = {}): Says => ({
  ...more,
  reads: (s) => showing(s.view),
  want: (m, s) => movedBy(fn, m, s),
});
/** Pauses `v`, which shows from `lo` to `hi`, where it shows moment `t`: as it is, or with a moment it does not show in its middle, or as near as the hub holds. */
const holding = (v: View, t: number, [lo, hi]: [number, number]) =>
  t < lo || t > hi
    ? v.show(t - (hi - lo) / 2, t + (hi - lo) / 2, clock.now())
    : v.pause(clock.now());
/** X1 and X2 of the lead plot, the lower first, or null without the pair. */
function between({ lead }: Made): [number, number] | null {
  const { a, b } = xs(lead);
  return !lead.plot.items.length || a === null || b === null || a === b
    ? null
    : a < b
      ? [a, b]
      : [b, a];
}
/** Puts an empty plot beside each, along `dir`, and selects them, to fill next. */
const splits = (dir: Dir): Says => ({
  then({ w: { ws }, ids, layout }, made) {
    const beside = ids.reduce(
      (l, id, i) => splitBeside(l, id, made[i], dir),
      layout,
    );
    expect([
      made.map((id) => ws.plots[id].items),
      [...ws.selected],
      equal(ws.layout, beside),
    ]).toEqual([ids.map(() => []), made, true]);
  },
});
/** The signals of each plot of the open tab. */
const contents = ({ ws }: World) =>
  plotIds(ws.layout).map((id) => ws.plots[id].items.map((i) => i.key));

const SAYS: Partial<Record<CommandId, Says>> = {
  legend: { reads: (s) => s.plot.legend, want: (m) => !m.lead.plot.legend },
  readout: {
    reads: (s) => s.plot.readout ?? true,
    want: (m) => m.lead.plot.readout === false,
  },
  captureAuto: { reads: (s) => !!s.plot.auto, want: (m) => !m.lead.plot.auto },
  setKind: {
    can: (s, m) => (s.plot.kind === "capture") === (how(m).to === "capture"),
    reads: (s) => s.plot.kind,
  },
  setLayout: { reads: (s) => s.plot.mode },
  captureDelay: { reads: (s) => s.plot.autoDelay },
  captureShots: { reads: (s) => s.plot.shots },
  captureCount: { reads: (s) => s.plot.shotCount },
  captureView: {
    reads: (s) => [s.plot.captureView, s.plot.fRange ?? null],
    want: (m) => [how(m).to, null],
  },
  moveToTab: { can: (_, m) => how(m).to, reads: (s) => s.tab },
  close: { reads: (s) => !s, want: () => true },
  clearSignals: { reads: (s) => s.plot.items, want: () => [] },
  addToPlots: {
    reads: (s, m) => m.signals.every((k) => shows(s, k)),
    want: () => true,
  },
  removeFromPlots: {
    reads: (s, m) => m.signals.some((k) => shows(s, k)),
    want: () => false,
  },
  yLabel: setting("label", ["off", "units", "name"]),
  yDigits: setting("digits", [null, 2, 3]),
  yNotation: setting("notation", ["auto", "plain", "exp"]),
  yUnit: setting("unit", [null, -6, -3], (s, m) => onAxis(s, m) && !mixed(m)),
  xDigits: xSetting("digits", [null, 2, 3]),
  xNotation: xSetting("notation", ["auto", "plain", "exp"]),
  xScale: {
    how: (m) => ({ to: pick(["log", "linear"], m.n) }),
    can: (s) => drawnKind(s.plot) === "spectrum",
    reads: (s) => s.plot.xScale,
  },
  yScale: {
    how: (m) => ({ key: m.key, to: pick(["log", "linear"], m.n) }),
    can: (s, m) => onAxis(s, m) && isSlice(s.plot.kind),
    reads: (s) => s.plot[yScaleField(s.plot)],
  },
  axisSide: {
    how: (m) => ({ key: m.key, to: pick(["left", "right", "none"], m.n) }),
    can: (s, m) => s.plot.mode === "independent" && shows(s, m.key),
    reads: (s, m) => s.plot.axisSides?.[m.key!],
  },
  yRange: {
    how: (m) => ({ key: m.key, lo: pick([-1, 0.01], m.n), hi: 10 }),
    can: (s, m) => onAxis(s, m) && !(yLogOf(s.plot) && how(m).lo <= 0),
    reads: (s, m) => held(s)[axisOf(m, s)!],
    want: (m, s) =>
      [how(m).lo, how(m).hi].map((v) => (yLogOf(s.plot) ? Math.log10(v) : v)),
  },
  fitYAxis: {
    how: (m) => m.key,
    can: onAxis,
    reads: (s, m) => held(s)[axisOf(m, s)!],
    want: () => undefined,
  },
  fitY: { reads: held, want: () => ({}) },
  fRange: {
    how: (m) => ({ range: pick([null, [1, 3], [2, 8]], m.n) }),
    can: alike,
    reads: (s) => s.plot.fRange ?? null,
    want: (m) => how(m).range,
  },
  addXCursors: { reads: (s) => placed(xs(s)), want: () => 2 },
  addYCursors: {
    how: (m) => m.key,
    can: onAxis,
    reads: (s, m) => placed(ys(s, m)),
    want: () => 2,
  },
  clearCursors: { reads: (s) => s.plot.cursors, want: () => undefined },
  clearXCursors: {
    reads: (s) => [placed(xs(s)), leaves(s.plot.cursors?.y)],
    want: (_, s) => [0, leaves(s.plot.cursors?.y)],
  },
  clearYCursors: {
    how: (m) => (m.key && m.n % 2 ? { key: m.key } : undefined),
    can: (s, m) => !m.key || onAxis(s, m),
    reads: (s, m) =>
      m.key
        ? placed(ys(s, m))
        : Object.keys(s.plot.cursors?.y?.[drawnKind(s.plot)] ?? {}).length,
    want: () => 0,
  },
  x1ToPeak: {},
  x2ToPeak: {},
  peakRight: {},
  peakLeft: {},
  x1At: {
    ids: (m) => m.w.ws.timeIds(),
    how: (m) => ({
      t:
        pick([-5, 2], m.n) +
        (m.ids.map((p) => m.w.host.pv(p)!.xd).find((x) => x)?.[0] ?? 10),
    }),
    can: (s, m) => m.w.host.pv(s.plot.id)!.xd,
    reads: (s) => [xs(s), showing(s.view), leaves(s.plot.cursors?.y)],
    want: (m, s) => [
      { ...xs(s), a: how(m).t },
      movedBy((v) => holding(v, how(m).t, m.w.host.pv(s.plot.id)!.xd!), m, s),
      leaves(s.plot.cursors?.y),
    ],
  },
  pan: moves(
    (v, m) =>
      v.pan((how(m).shift ? 1 : 0.1) * (how(m).back ? -1 : 1), clock.now()),
    { how: (m) => ({ back: m.n % 3 > 0, shift: m.n % 2 > 0 }) },
  ),
  zoom: moves(
    (v, m) => v.zoom(how(m).back ? 1.25 : 0.8, v.live ? 1 : 0.5, clock.now()),
    { how: (m) => ({ back: m.n % 2 > 0 }) },
  ),
  window: moves((v, m) => v.setSpan(how(m).s), {
    how: (m) => ({ s: pick([1, 2, 5], m.n), typed: m.n % 2 > 0 }),
    can: (s, m) => s.plot.kind === (m.on?.plot.kind ?? "time"),
  }),
  follow: moves((v) => v.follow(true)),
  pause: moves((v, m) =>
    (m.on ? m.on.view.live : m.ids.some((id) => m.before.get(id)!.view.live))
      ? v.pause(clock.now())
      : v.follow(),
  ),
  zoomToCursors: {
    can: (s, m) => between(m) && (m.lead.plot.kind === "time" || alike(s, m)),
    reads: (s, m) =>
      m.lead.plot.kind === "time" ? showing(s.view) : s.plot.fRange,
    want: (m, s) =>
      m.lead.plot.kind === "time"
        ? movedBy((v) => v.show(...between(m)!, clock.now()), m, s)
        : between(m),
  },
  // Those that make plots, or change what shows.
  splitRight: splits("row"),
  splitDown: splits("col"),
  maximize: {
    then: ({ w: { ws }, ids, maximized }) =>
      expect(ws.maximized).toEqual(maximized || !ids.length ? null : ids),
  },
  newPlot: {
    then: (m, made) =>
      expect(
        made.map((id) => [
          m.w.ws.focusedId,
          m.w.ws.plots[id].items.map((i) => i.key),
        ]),
      ).toEqual(m.signals.length ? [[made[0], shared([], m)]] : []),
  },
  openTab: { then: (m) => expect(m.w.ws.activeId).toBe(how(m).to) },
  newTab: {
    then: ({ w: { ws }, tabs }) =>
      expect([ws.tabs.length, ws.activeId, plotIds(ws.layout)]).toEqual([
        tabs.length + 1,
        ws.tabs.at(-1)!.id,
        [],
      ]),
  },
  duplicateTab: {
    then: ({ w, tab, tabs }) =>
      expect([w.ws.tabs.indexOf(w.ws.tab), contents(w)]).toEqual([
        tabs.indexOf(tab) + 1,
        plotIds(tab.layout).map((id) => tab.plots[id].items.map((i) => i.key)),
      ]),
  },
  closeTab: {
    ids: ({ tab }) => Object.keys(tab.plots),
    reads: (s) => !s,
    want: () => true,
    then: ({ w: { ws }, tab, tabs }) =>
      expect(ws.tabs.slice(0, tabs.length - 1).map((t) => t.id)).toEqual(
        tabs.filter((t) => t !== tab).map((t) => t.id),
      ),
  },
  arrange: {
    then: (m) => {
      const { layout, maximized } = m.w.ws,
        ids = plotIds(layout),
        to = how(m).to as Arrangement,
        laid =
          !ids.length ||
          equal(layout, presets[to === "quadrants" ? "grid" : to](ids));
      expect([maximized, laid, to !== "quadrants" || ids.length > 3]).toEqual([
        null,
        true,
        true,
      ]);
    },
  },
  resetLayout: {
    ids: ({ w: { ws } }) => Object.keys(ws.plots),
    reads: (s) => !s,
    want: () => true,
    then: ({ w }) => expect(contents(w)).toHaveLength(4),
  },
};
/** Where the page breaks a law, so the walk does not run the command there. */
const STRAYS: Partial<Record<CommandId, (m: Made) => boolean>> = {
  // It pauses a time plot that draws nothing, and places no cursor on it.
  addXCursors: (m) => m.ids.some((id) => !m.before.get(id)!.plot.items.length),
  // The copy of a paused plot with X cursors follows live, which takes them as a second undo step.
  duplicateTab: (m) =>
    Object.values(m.tab.plots).some((p) => hasTimeX(p.cursors)),
  // Its row counts a plot that lacks only what it cannot show, as a capture plot a signal that streams.
  addToPlots: (m) =>
    m.ids.some(
      (id) => shared(m.before.get(id)!.plot.items, m).length < m.signals.length,
    ),
  // An overlaid spectrum of signals in unlike units takes a unit of the first, for them all.
  yUnit: (m) => mixed(m) && drawnKind(m.on!.plot) === "spectrum",
  // The range of a capture plot in its Spectrum view goes to the capture plots drawn along their x, and not to the spectra.
  zoomToCursors: (m) =>
    m.ids.some(
      (id) =>
        (m.before.get(id)!.plot.kind === m.lead.plot.kind) !==
        alike(m.before.get(id)!, m),
    ),
};
/** What these do is outside the page's plots and tabs: files and the clipboard. */
const OUTSIDE: CommandId[] = [
  "exportTabs",
  "copyData",
  "copyImage",
  "copyReadout",
];
const IDS = COMMANDS.map((c) => c.id).filter((id) => !OUTSIDE.includes(id));

/**
 * A step: the last edit undone, or the one undone last redone, or neither; plots clicked, all but the first with Shift, which takes one selected out again, or a row, or
 * neither; then command `id`, mostly one that changes plots, on the `on`th plot, signal or tab of those there are and none, with its `n`th axis and value; then it is
 * taken back, by Undo or, for `back`, Back, and done again.
 */
const act = fc.record({
  redo: fc.constantFrom(null, null, null, false, true),
  click: fc.oneof(
    fc.record({ plots: fc.array(fc.nat(3), { minLength: 1, maxLength: 4 }) }),
    fc.record({ row: fc.nat(8), shiftKey: fc.boolean() }),
    fc.constant(null),
  ),
  id: fc.oneof(
    {
      weight: 5,
      arbitrary: fc.constantFrom(
        ...IDS.filter(
          (id) => SAYS[id] && !PLOTLESS.includes(commandOf(id).scope),
        ),
      ),
    },
    fc.constantFrom(...IDS),
  ),
  on: fc.nat(99),
  n: fc.nat(99),
  back: fc.boolean(),
});
type Act = typeof act extends fc.Arbitrary<infer T> ? T : never;
/**
 * Each command on four plots of its kinds, two and two alike, all set: with two maximized, on the one not selected, and undone; then on each pair, on all four once they
 * have no cursors, on one not selected once all follow live, then with the one it is unlike; and undone once what it left selected is maximized.
 */
const EXAMPLES = (Object.keys(SAYS) as CommandId[]).map(
  (id): [Spec[], Act[]] => {
    const kinds = commandOf(id).kinds ?? ["time", "spectrum"],
      draws = (["time", "spectrum", "capture", "density"] as const).filter(
        (d) => kinds.includes(DRAWS[d].kind),
      );
    const specs = [0, 1, 2, 3].map((i): Spec => ({
      draws: draws[(i * draws.length) >> 2],
      mode: "independent",
      signals: i % 2 ? [0, 1, 3] : [0, 2],
      set: true,
    }));
    const run = (
      plots: number[] | null,
      what: CommandId,
      on: number,
      n: number,
      back = false,
      redo: boolean | null = null,
    ): Act => ({ redo, click: plots && { plots }, id: what, on, n, back });
    const first = [
        run([0, 1], "maximize", 0, 0),
        run([0], id, 2, 5),
        run([0, 1], "maximize", 0, 0, false, false),
      ],
      last = [run(null, "maximize", 0, 0), run(null, id, 0, 5, false, false)];
    return [
      specs,
      [
        ...first,
        run([0, 1], id, 1, 5, true),
        run([2, 3], id, 3, 5, true),
        run([0, 1, 2, 3], "clearCursors", 0, 0),
        run(null, id, 1, 6),
        run([0, 1, 2, 3], "follow", 0, 0),
        run([0], id, 2, 5),
        run([0, 1], id, 0, 5),
        ...last,
      ],
    ];
  },
);

/** The laws that have held of something, and the commands that have changed something. */
const met = new Set<string>();

/** The open tab, the plots it has and those maximized. */
const view = ({ ws }: World) => ({
  tab: ws.activeId,
  plots: Object.keys(ws.plots),
  maximized: ws.maximized ?? [],
});
/**
 * The page's state is sound: plots selected or clicked last are shown, property rows are never picked with plots or signals (round 2, late notes), and a live time plot has no time X cursors.
 * The plots maximized are those that were, `was` the view before, less those the tab has no more; and none once it has none of them, a plot is new to it or another tab is open.
 */
function sound(w: World, was = view(w)) {
  const {
      ws,
      host,
      page: { selection },
    } = w,
    { tab, plots } = view(w),
    kept = was.maximized.filter((id) => plots.includes(id));
  expect(ws.maximized, "maximized").toEqual(
    kept.length &&
      tab === was.tab &&
      plots.every((id) => was.plots.includes(id))
      ? kept
      : null,
  );
  expect(
    [...ws.selected, ws.focusedId ?? []].flat().filter((id) => !ws.shows(id)),
    "selected or clicked last but not shown",
  ).toEqual([]);
  expect(
    ws.tabs
      .flatMap((t) => Object.values(t.plots))
      .filter(
        (p) => p.kind === "time" && hasTimeX(p.cursors) && host.view(p.id).live,
      ),
    "live with time X cursors",
  ).toEqual([]);
  expect(
    [
      ws.selected.size > 0 || selection.signals.size > 0,
      selection.rows.size > 0,
    ],
    "picked together",
  ).not.toEqual([true, true]);
  asksForCaptures(w);
}

/**
 * The hub is asked for the captures the open tab's plots show and no other,
 * those of plots on Auto again and again, at the shortest of their delays.
 */
function asksForCaptures({ hub, ws }: World) {
  flushSync();
  const plots = Object.values(ws.plots).filter((p) => p.kind === "capture");
  const shown = new Set(plots.flatMap((p) => p.items.map((i) => i.key)));
  expect([...hub.captureWants.keys()].sort(), "the captures asked for").toEqual(
    [...shown].sort(),
  );
  for (const [key, delay] of hub.captureWants) {
    const auto = plots.filter(
      (p) => p.auto && p.items.some((i) => i.key === key),
    );
    const shortest = Math.min(...auto.map((p) => p.autoDelay ?? CAPTURE_DELAY));
    expect(delay ?? Infinity, `the delay ${key} is asked for at`).toBe(
      shortest,
    );
    if (delay) met.add("a capture on Auto");
  }
}

function play(w: World, { redo, click, id, on: o, n, back }: Act) {
  const {
      ws,
      host,
      history,
      page,
      page: { selection },
    } = w,
    first = view(w);
  if (redo !== null) {
    page.undo(redo);
    sound(w, first);
  }
  w.time.advance(IDLE_MS + 1);
  if (click && "plots" in click) {
    const shown = ws.shownIds(),
      at = click.plots.filter((i) => i < shown.length).map((i) => shown[i]);
    at.forEach((p, i) => {
      selection.click(p, i > 0, 1);
      return w.time.advance(DOUBLE_CLICK_MS);
    });
    if (at.length)
      expect([...ws.selected].sort()).toEqual(
        shown.filter((p) => at.filter((q) => q === p).length % 2).sort(),
      );
  } else if (click && selection.rowOrder!().length) {
    const row = pick(selection.rowOrder!(), click.row);
    selection.pickRow(row, { shiftKey: click.shiftKey });
    expect([
      ...selection.rows,
      ...[...selection.signals].map((k) => SIGNAL + k),
    ]).toContain(row);
  }
  w.draw();
  sound(w);

  const c = commandOf(id),
    says = SAYS[id] ?? {},
    needs = (need: Need) => c.needs?.includes(need),
    plotless = PLOTLESS.includes(c.scope);
  const before = look(w),
    tabs = ws.tabs,
    shown = ws.shownIds(),
    picked = [...ws.selected],
    key = needs("signals") ? pick([null, ...SIGNALS], o) : null;
  // Mostly on a plot of its kinds with an axis, where it needs one.
  const fit = shown.filter(
      (p) =>
        (!c.kinds || c.kinds.includes(ws.plots[p].kind)) &&
        (!needs("axis") || before.get(p)!.axes.length),
    ),
    of = o % 8 && fit.length ? fit : shown;
  const on =
      plotless || needs("signals") || !shown.length
        ? null
        : pick(needs("axis") ? of : [null, ...of], o),
    tab = pick([null, ...tabs], o)?.id ?? null;
  const chosen = [...selection.signals],
    signals = key === null || chosen.includes(key) ? chosen : [key];
  const all = on
      ? picked.includes(on)
        ? picked
        : [on]
      : picked.length
        ? picked
        : c.scope === "view"
          ? shown
          : [],
    where = { on, signal: key, tab };
  const ids = plotless
    ? []
    : all.filter((p) => !c.kinds || c.kinds.includes(before.get(p)!.plot.kind));
  const lead = before.get(
      on ?? (ids.includes(selection.last!) ? selection.last! : ids[0]),
    ),
    axes = on ? before.get(on)!.axes : [];
  const m = {
    w,
    n,
    on: on ? before.get(on)! : null,
    lead: lead!,
    ids,
    before,
    key: axes.length ? pick(axes, n >> 2).key : undefined,
    how: undefined,
    signals,
    tab: tabs.find((t) => t.id === (tab ?? ws.activeId))!,
    tabs,
    layout: ws.layout,
    maximized: ws.maximized,
  } as Made;
  if (says.ids) m.ids = says.ids(m);
  const choices = c.choices?.(host.commands.context(id, where));
  m.how = says.how
    ? says.how(m)
    : choices
      ? { to: pick(choices, n)?.[0] }
      : undefined;
  m.key = typeof m.how === "string" ? m.how : (m.how as Taken | undefined)?.key;
  if (STRAYS[id]?.(m)) return;

  const chose = () => [
      ws.activeId,
      [...ws.selected].sort(),
      [...selection.rows].sort(),
    ],
    had = chose();
  const was = view(w),
    row = host.commands.row(id, { ...where, how: m.how as How }),
    one = (["addToPlots", "removeFromPlots"] as const).filter(
      (to) => host.commands.row(to, where).offered,
    ),
    undos = history.undos.length,
    could = history.canBack;
  host.commands.run(id, { ...where, how: m.how as How });
  if (page.closing) page.confirmClose();
  flushSync();
  sound(w, id === "maximize" || id === "arrange" ? undefined : was);
  const after = look(w),
    now = ws.tabs,
    made = [...after.keys()].filter((p) => !before.has(p));
  const edited = [...before]
    .filter(
      ([p, s]) =>
        text([s.plot, s.tab]) !== text([after.get(p)?.plot, after.get(p)?.tab]),
    )
    .map(([p]) => p);
  const moved = [...before]
    .filter(([p, s]) => after.has(p) && viewed(s) !== viewed(after.get(p)!))
    .map(([p]) => p);
  const did = text(tabs) !== text(now),
    at = `${id} ${JSON.stringify(m.how)}`;
  if (
    did ||
    moved.length ||
    ws.activeId !== had[0] ||
    text(ws.maximized) !== text(m.maximized)
  ) {
    expect(
      SAYS[id],
      `${id} changes the page: SAYS holds what it leaves`,
    ).toBeTruthy();
    met.add(id);
  }

  // Only its plots.
  for (const p of [...edited, ...moved])
    expect(m.ids, `${at} changed a plot it is not run on`).toContain(p);
  if (m.ids.length < before.size && edited.length + moved.length)
    met.add("only its plots");
  if (m.key && id !== "yScale")
    for (const p of edited.concat(moved).filter((p) => after.has(p))) {
      const axis = id === "axisSide" ? m.key : axisOf(m, before.get(p)!)!,
        rest = (s: Shot) =>
          leaves([s.plot, s.view.yRanges])
            .filter(([path]) => !path.includes(`/${axis}/`))
            .join();
      expect(rest(after.get(p)!), `${at} changed more than axis ${axis}`).toBe(
        rest(before.get(p)!),
      );
      if (before.get(p)!.axes.length > 1) met.add("only the axis in its units");
    }
  if (row.disabled) {
    expect([did, moved], `${at} is greyed`).toEqual([false, []]);
    met.add("a greyed row does nothing");
  }

  // All of its plots, to the same value.
  for (const p of m.ids) {
    const s = before.get(p)!,
      to = after.get(p)!;
    if (says.can && !says.can(s, m))
      expect(
        [edited, moved].flat(),
        `${at} on a plot that cannot take it`,
      ).not.toContain(p);
    else if (says.reads) {
      expect(says.reads(to, m), `${at} on every plot it is run on`).toEqual(
        says.want ? says.want(m, s) : how(m).to,
      );
      if (m.ids.length > 1 && (edited.includes(p) || moved.includes(p)))
        met.add("all of its plots");
    }
  }
  (says.then ?? (() => expect(made, `${at} made plots`).toEqual([])))(m, made);

  // One step.
  expect(history.undos.length - undos, `${at} undo steps`).toBe(did ? 1 : 0);
  // A fault the walk steps around: following live, it takes the X cursors of several plots as a step whose name counts none.
  if (
    did &&
    (!plotless || id === "x1At") &&
    !["follow", "pause"].includes(id)
  ) {
    const { label } = history.undos.at(-1)!;
    expect(
      +(label.match(/(\d+) plots?\b/)?.[1] ?? 1),
      `the plots "${label}" counts`,
    ).toBe(edited.length + made.length || 1);
    if (edited.length < m.ids.length)
      met.add("a label counts the plots changed");
  }
  // A row that counts plots counts those its command changes; and of a signal's Add and Remove, one is offered.
  const counted =
    row.offered && did && String(row.value).match(/(\d+) plots?$/);
  if (counted)
    expect(edited.length || made.length, `${at} reads ${row.value}`).toBe(
      +counted[1],
    );
  if (needs("signals") && id !== "newPlot" && signals.length && ids.length)
    expect(one, `of ${signals}`).toHaveLength(1);
  // The first signal of an empty capture plot makes it a time plot, which has no way back.
  const sees = moved.some(
    (p) =>
      ws.shows(p) &&
      (before.get(p)!.plot.kind === "capture") ===
        (after.get(p)!.plot.kind === "capture"),
  );
  if (did && !(back && sees)) {
    const chosen = chose(),
      done = view(w);
    page.undo(false);
    expect([text(ws.tabs), chose()], `${at} undone`).toEqual([text(tabs), had]);
    sound(w, done);
    const undone = view(w);
    page.undo(true);
    expect([text(ws.tabs), chose()], `${at} done again`).toEqual([
      text(now),
      chosen,
    ]);
    sound(w, undone);
    met.add("undo and redo");
  } else if (sees) {
    const showed = (of: ReadonlyMap<string, Shot>) =>
      [...of]
        .filter(([p]) => before.has(p) && after.has(p))
        .map(([p, s]) => [p, viewed(s)]);
    expect(history.back(), `${at} is a view step`).toBe(true);
    expect(showed(look(w)), `${at} gone back`).toEqual(showed(before));
    history.forward();
    expect(showed(look(w)), `${at} gone forward`).toEqual(showed(after));
    met.add("Back and Forward");
  }
  if (!moved.length && text(ws.shownIds()) === text(shown))
    expect(history.canBack, `${at} moved no view`).toBe(could);
}

it("a command on a page changes only its plots, all of them alike, as one step, and leaves the page sound", () => {
  fc.assert(
    fc.property(
      fc.array(spec, { minLength: 1, maxLength: 4, size: "max" }),
      fc.array(act, { minLength: 1, maxLength: 30, size: "max" }),
      (specs, acts) => {
        const w = open(specs);
        try {
          for (const a of acts) play(w, a);
        } finally {
          w.dispose();
        }
      },
    ),
    { examples: EXAMPLES },
  );
  const laws = [
    "only its plots",
    "only the axis in its units",
    "a greyed row does nothing",
    "all of its plots",
    "a label counts the plots changed",
    "undo and redo",
    "Back and Forward",
    "a capture on Auto",
  ];
  allMet([...Object.keys(SAYS), ...laws], met);
});
