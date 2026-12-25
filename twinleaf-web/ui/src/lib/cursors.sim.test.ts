// A plot's X and Y cursors, in random runs of what a person does with them: a
// real PlotView over the page's own workspace, history and commands, its body
// a box the run sizes and its text of one width a letter. The steps:
// | step    | what it does                                                        |
// |---------|---------------------------------------------------------------------|
// | shape   | the plot resized, moved, or given another kind, layout, y range,    |
// |         | settings of its axes or place of its readout                        |
// | place   | cursors placed by an edit, in view, at its ends, out of it, or none |
// | drag    | a press on a cursor's line, tag or tab, or with Shift beside them,  |
// |         | the pointer moved by a pixel or many, Shift down and up on the way, |
// |         | and let go                                                          |
// | hover   | the pointer moved with nothing pressed, onto a cursor or about it   |
// | sweep   | a cursor moved a pixel at a time past what is near it               |
// | peak    | a peak command                                                      |
// | zoom    | the view set to the stretch between X1 and X2                       |
// | command | a command that places or clears cursors                             |
// | stretch | a spectrum or a capture dragged or zoomed along x, or shown whole   |
// | bounds  | y fitted, or given a range                                          |
// | scale   | the wheel turned over a y axis, or with Shift over the plot         |
// | undo    | the last edit undone                                                |
// LAWS says what holds in every frame drawn, and each step what holds from
// before it to after it. CASES are what the laws are about, and a run that
// never meets one of them fails. What the page adds, its readout's place and
// text and the real mouse and keys, is tests/cursors.test.js's.
import { flushSync } from "svelte";
import { beforeAll, it, vi } from "vitest";
import fc from "fast-check";
import {
  encodeCapture,
  keyOf,
  serveCaptures,
} from "../../tests/harness/captures.js";
import { oracleSnap } from "../../tests/harness/snaporacle.js";
import { change, message, trace } from "../../tests/fixtures/hub.js";
import * as clock from "./clock.ts";
import { Colors } from "./colors.svelte.ts";
import { cursorPeers } from "./commands.ts";
import { DRAG_START, drawnKind } from "./constants.ts";
import { withX, withY } from "./cursors.ts";
import { Favorites } from "./favorites.svelte.ts";
import { History, IDLE_MS } from "./history.svelte.ts";
import { Hub } from "./hub.svelte.ts";
import { shiftHeard } from "./keys.ts";
import { presets } from "./layout.ts";
import { allMet } from "./machine.ts";
import { PlotView } from "./plot.ts";
import { PlotHost } from "./plothost.ts";
import { STAND, features } from "./snap.ts";
import { chip, makeTab, newPlot, yLogOf } from "./tabs.ts";
import { Views } from "./views.ts";
import { Workspace } from "./workspace.svelte.ts";
import type { Cursors } from "./cursors.ts";
import type { Rect } from "./gl.ts";
import type { Axis, Legend } from "./plot.ts";
import type { SnapSignal } from "./snap.ts";

const CASES = [
  "x in view",
  "x before the view",
  "x past the view",
  "y in view",
  "y above the lane",
  "y below the lane",
  "both x apart",
  "both x parted",
  "both x in rows",
  "value on the left",
  "two tabs",
  "one tab",
  "no room for a tab",
  "tab under the pointer",
  "tab on its axis",
  "tab unseen",
  "numbers",
  "no numbers",
  "strided numbers",
  "numbers at the ends",
  "header over a lane",
  "label",
  "no room for a label",
  "right axis",
  "readout at home",
  "readout moved",
  "readout hidden",
  "pointer’s value",
  "pointer’s value under a tag",
  "tip",
  "tip about a tag",
  "mark on a point",
  "mark on a number",
  "mark on a name",
  "mark on a line",
  "tab dragged",
  "edge tag dragged",
  "line dragged",
  "tag dragged",
  "moved freely",
  "snapped to a tick",
  "snapped to a cursor",
  "snapped to data",
  "snapped by Shift alone",
  "freed by Shift alone",
  "target held",
  "let go outside",
  "placed",
  "moved",
  "removed",
  "click",
  "drag back to its press",
  "press off the cursors",
  "peers moved",
  "peers of a y axis moved",
  "sides changed",
  "readout moved by a sweep",
  "peak in view",
  "peak past the view",
  "peak of a peer",
  "no peak further",
  "undone",
  "log x",
  "signals on one axis",
  "a pair shaded",
  "columns",
  "columns of several",
  "history told",
  "zoomed",
  "zoomed to X2 before X1",
  "not zoomed",
  "one lane of several scaled",
  "cursors added",
  "cursors cleared",
  "every frequency",
  "nowhere to go",
  "zoomed by the wheel",
  "dragged along x",
  "y fitted",
  "y given",
] as const;
type See = (what: (typeof CASES)[number]) => void;

const NAMES = ["a", "b"] as const,
  NAMED = { x: { a: "X1", b: "X2" }, y: { a: "Y1", b: "Y2" } };
const SIGNALS = [
  "sine.a",
  "sine.b",
  "big.c",
  "small.d",
  "more.e",
  "more.f",
  "more.g",
  "more.h",
];
/** Each signal's units, size and middle, by its place mod 4, so the numbers of their axes are short, long and signed. */
const UNITS = ["V", "V", "nT", "V"],
  SIZE = [1, 1, 250, 3e-4],
  MIDDLE = [0.07, 0, 1234, 0];
/** What the hub holds of each signal, by kind, as [x, y]: 20 s of a sine, each pair of them 80 ms apart, a slope with three bins standing out of it, and three turns of a sine, its x in 32 bits as the page keeps it. */
const HELD = {
  time: SIGNALS.map((_, i) =>
    Array.from({ length: 400 }, (_, k) => [
      k / 20,
      Math.fround(
        SIZE[i % 4] *
          Math.sin(k / 20 + Math.floor(i / 2) + (i % 2) * 0.08 - 0.226) +
          MIDDLE[i % 4],
      ),
    ]),
  ),
  spectrum: SIGNALS.map((_, i) =>
    Array.from({ length: 50 }, (_, k) => [
      k + 1,
      Math.fround([6 + i, 23, 44 - i].includes(k + 1) ? 0.6 : 1 / (k + 5)),
    ]),
  ),
  capture: SIGNALS.map((_, i) =>
    Array.from({ length: 400 }, (_, k) => [
      Math.fround(k * Math.fround(1e-3)),
      Math.fround(Math.sin((k / 400) * 6 * Math.PI + i)),
    ]),
  ),
};

type Box = Pick<Rect, "x" | "y" | "w" | "h">;
/** Whether `a` and `b` overlap, or come within `by` px of it. */
const overlap = (a: Box, b: Box, by = 0) =>
  a.x < b.x + b.w + by &&
  b.x < a.x + a.w + by &&
  a.y < b.y + b.h + by &&
  b.y < a.y + a.h + by;
/** Whether `a` lies in `b`, to half a px. */
const within = (a: Box, b: Box) =>
  a.x >= b.x - 0.5 &&
  a.y >= b.y - 0.5 &&
  a.x + a.w <= b.x + b.w + 0.5 &&
  a.y + a.h <= b.y + b.h + 0.5;
/** Gives `el` the box `box()`, as the page would lay it out. */
const laidOut = (el: Element, box: () => Box) =>
  Object.defineProperty(el, "getBoundingClientRect", {
    value: () =>
      (({ x, y, w, h }) => ({
        left: x,
        top: y,
        right: x + w,
        bottom: y + h,
        width: w,
        height: h,
      }))(box()),
  });
/** Throws, saying `what`, unless `ok`. */
function must(ok: boolean, ...what: unknown[]) {
  if (!ok)
    throw new Error(
      what
        .map((w) =>
          typeof w === "string"
            ? w
            : JSON.stringify(w, (k, v) =>
                k === "axis" || k === "fill"
                  ? undefined
                  : typeof v === "number"
                    ? +v.toFixed(3)
                    : v,
              ),
        )
        .join(" "),
    );
}

let hub: Hub;
/** What was painted on the 2D canvas since it was last cleared: each box, and each text where it is. */
let painted: (Box & { fill: unknown; text?: string })[] = [];
beforeAll(() => {
  vi.stubGlobal("fetch", () => new Promise(() => {}));
  // A canvas's context, 2D or WebGL, that notes what is painted and draws nothing: a letter is 6.3 px wide.
  const own: Record<string | symbol, unknown> = {
    clearRect: () => (painted = []),
    fillRect: (x: number, y: number, w: number, h: number) =>
      painted.push({ x, y, w, h, fill: own.fillStyle }),
    fillText: (text: string, x: number, y: number) =>
      painted.push({
        x:
          x -
          6.3 *
            text.length *
            (own.textAlign === "right"
              ? 1
              : own.textAlign === "center"
                ? 0.5
                : 0),
        y: y - 9,
        w: 6.3 * text.length,
        h: 11,
        fill: own.fillStyle,
        text,
      }),
    measureText: (text: string) => ({ width: 6.3 * text.length }),
    getImageData: () => ({ data: [0, 0, 0, 255] }),
    createLinearGradient: () => ({ addColorStop() {} }),
    getShaderParameter: () => true,
    getProgramParameter: () => true,
  };
  const context = new Proxy(own, {
    get: (o, k) =>
      k in o
        ? o[k]
        : (o[k] = /^[A-Z][A-Z_]+$/.test(String(k)) ? k : () => null),
  });
  Reflect.set(HTMLCanvasElement.prototype, "getContext", () => context);
  // Every token of the theme has a value, its own name, so plots read them once.
  Reflect.set(window, "getComputedStyle", () => ({
    getPropertyValue: (name: string) => name,
  }));
  const time = clock.virtual();
  hub = new Hub();
  hub.close();
  hub.text(message("hub", { id: "test", seq: 0 }));
  SIGNALS.forEach((key, id) =>
    hub.text(
      change(
        "trace",
        hub.seq + 1,
        trace({
          id,
          name: key,
          route: "/",
          stream: key.split(".")[0],
          column: key.split(".")[1],
          units: UNITS[id % 4],
          rate: 20,
          epoch: "zero",
        }),
      ),
    ),
  );
  hub.session.apply(
    {
      kind: "points",
      seq: 0,
      chunks: HELD.time.map((of, id) => ({
        id,
        level: 0,
        brk: false,
        xs: Float64Array.from(of, (p) => p[0]),
        ys: Float32Array.from(of, (p) => p[1]),
      })),
    },
    clock.now(),
  );
  hub.session.apply(
    {
      kind: "spectra",
      seq: 0,
      spectra: HELD.spectrum.map((of, id) => ({
        id,
        f: Float32Array.from(of, (p) => p[0]),
        a: Float32Array.from(of, (p) => p[1]),
        floor: 0.02,
      })),
    },
    clock.now(),
  );
  hub.session.tick(clock.now());
  const shot = (id: number) => ({
    type: 0x42,
    calibration: 1,
    x0: 0,
    dx: 1e-3,
    elements: Float32Array.from(HELD.capture[id], (p) => p[1]),
  });
  serveCaptures(
    hub,
    SIGNALS.map((rpc, id) => ({
      rpc,
      label: { name: rpc, units: UNITS[id % 4], x_name: "Time", x_units: "s" },
      shot: () => shot(id),
    })),
  );
  SIGNALS.forEach((rpc, id) =>
    hub.binary(
      encodeCapture({
        route: "/",
        rpc,
        number: 1,
        name: rpc,
        units: UNITS[id % 4],
        xName: "Time",
        xUnits: "s",
        ...shot(id),
      }),
    ),
  );
  time.end();
  return () => vi.unstubAllGlobals();
});

const share = fc.double({ min: 0.001, max: 0.999, noNaN: true });
const FIELDS = {
  kind: fc.constantFrom("time", "spectrum", "capture"),
  mode: fc.constantFrom("overlay", "independent", "stacked"),
  signals: fc.constantFrom(1, 2, 3, 4, 8),
  /** The signals whose axes are on the right of an independent plot. */
  right: fc.subarray([0, 1, 2]),
  /** Its place in 64ths of a px, as a browser lays out. */
  box: fc.record({
    x: fc.integer({ min: 0, max: 3840 }).map((n) => n / 64),
    y: fc.integer({ min: 0, max: 3840 }).map((n) => n / 64),
    w: fc.integer({ min: 700, max: 1000 }),
    h: fc.oneof(
      fc.integer({ min: 100, max: 300 }),
      fc.integer({ min: 100, max: 900 }),
    ),
  }),
  /** Whether its header floats over its top, as a small plot's does. */
  floating: fc.boolean(),
  readoutAt: fc.record({ x: fc.constantFrom(0, 1), y: fc.constantFrom(0, 1) }),
  digits: fc.constantFrom(null, 2, 5),
  label: fc.constantFrom("off", "units", "name"),
  notation: fc.constantFrom("auto", "plain", "exp"),
  linear: fc.boolean(),
  /** The y range set by hand, from m·10^e for n·10^e, or null for one that fits. */
  range: fc.option(
    fc.record({
      m: fc.integer({ min: -20, max: 20 }),
      n: fc.integer({ min: 1, max: 20 }),
      e: fc.integer({ min: -3, max: 3 }),
    }),
  ),
  /** The stretch of its x shown, in hundredths of it all. */
  shown: fc.record({
    from: fc.integer({ min: 0, max: 40 }),
    w: fc.integer({ min: 20, max: 60 }),
  }),
};
type Shape = {
  [K in keyof typeof FIELDS]: (typeof FIELDS)[K] extends fc.Arbitrary<infer S>
    ? S
    : never;
};

/** Three plots on the page, every one selected: the one played on, another of a time series, and one of a spectrum. */
function open() {
  const time = clock.virtual();
  const plots = [
    newPlot("time", "overlay", SIGNALS.slice(0, 1)),
    newPlot("time", "overlay", SIGNALS.slice(0, 1)),
    newPlot("spectrum", "overlay", SIGNALS.slice(0, 1)),
  ];
  const ids = plots.map((p) => p.id),
    tab = makeTab("A", {
      plots: Object.fromEntries(plots.map((p) => [p.id, p])),
      layout: presets.grid(ids),
    });
  const ws = new Workspace({ tabs: [tab], activeId: tab.id }),
    history = new History(ws, new Favorites(null)),
    registry = new Set<PlotView>();
  const colors = new Colors(null),
    host = new PlotHost({
      hub,
      ws,
      history,
      views: new Views(hub),
      registry,
      colors,
    });
  host.surface(document.createElement("canvas"), () => ({
    x: 0,
    y: 0,
    w: 1200,
    h: 1000,
    dpr: 1,
  }));
  const shape: Shape = {
    kind: "time",
    mode: "overlay",
    signals: 1,
    right: [],
    box: { x: 0, y: 0, w: 900, h: 500 },
    floating: false,
    readoutAt: { x: 0, y: 0 },
    digits: null,
    label: "off",
    notation: "auto",
    linear: false,
    range: null,
    shown: { from: 20, w: 60 },
  };
  let legend: Legend = { rows: {}, cursors: null },
    clicks = 0;
  /** The readout's size: a line of text for X1 and X2, one for each signal and one for each y axis with a cursor. */
  const readoutSize = () => ({
    w: 230,
    h:
      24 +
      14 *
        ((legend.cursors?.x ? 1 + Object.keys(legend.rows).length : 0) +
          (legend.cursors?.ys.length ?? 0)),
  });
  const pvs = ids.map((id, n) => {
    const card = document.createElement("div"),
      head = card.appendChild(document.createElement("div")),
      body = card.appendChild(document.createElement("div")),
      overlay = body.appendChild(document.createElement("canvas")),
      readout = document.createElement("div");
    [card.className, head.className, readout.className] = [
      "plot-card",
      "plot-head",
      "cursor-readout",
    ];
    laidOut(body, () => shape.box);
    laidOut(head, () => ({ ...shape.box, h: 24 }));
    laidOut(readout, () => ({ x: 0, y: 0, ...readoutSize() }));
    Reflect.set(overlay, "setPointerCapture", () => {});
    body.addEventListener("click", () => clicks++);
    const view = host.view(id);
    view.pause(clock.now());
    view.show(3.34, 12.74, clock.now());
    const pv: PlotView = new PlotView({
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
      cursorTargets: (key) =>
        cursorPeers(
          pv,
          host.targets(id).map((p) => host.pv(p)!),
          key,
        ),
      onFrequencies: (lo, hi) => host.setView(id, { fRange: [lo, hi] }),
      onReadout(drawn) {
        if (n) return;
        legend = drawn;
        if (drawn.cursors) body.append(readout);
        else readout.remove();
      },
      config() {
        const p = ws.plots[id];
        return {
          kind: drawnKind(p),
          captures: p.kind === "capture",
          mode: p.mode,
          sides: p.axisSides,
          keys: p.items.map((i) => i.key),
          floorsHidden: [],
          xLog: p.xScale !== "linear",
          yLog: yLogOf(p),
          fRange: p.fRange ?? null,
          yFormat: p.yFormat ?? null,
          xFormat: null,
          grid: true,
          xTime: null,
          readoutAt: p.readoutAt ?? { x: 0, y: 0 },
        };
      },
    });
    registry.add(pv);
    return pv;
  });
  ws.selection.only(ids);
  const [pv, ...others] = pvs,
    [id] = ids;
  /** Its pointer, the cursor a drag under way moves and what that has snapped to, undefined where a hair decides, what the plots were before each edit undo has, and `byHand` by `scaleOf`. */
  const now: {
    x: number;
    y: number;
    shift: boolean;
    dragged: Cursor | null;
    mark: Target | null | undefined;
    past: string[];
    byHand: Record<string, string>;
  } = {
    x: 0,
    y: 0,
    shift: false,
    dragged: null,
    mark: null,
    past: [],
    byHand: {},
  };
  return {
    time,
    ws,
    history,
    host,
    id,
    shape,
    pv,
    others,
    now,
    readoutSize,
    legend: () => legend,
    clicks: () => clicks,
  };
}
type World = ReturnType<typeof open>;

/** A cursor as a plot draws it: its value and its px along its axis, NaN while it is not placed, and the ends of what the axis shows. */
interface Cursor {
  kind: "x" | "y";
  name: "a" | "b";
  key?: string;
  axis?: Axis;
  v: number | null;
  px: number;
  lo: number;
  hi: number;
}
function cursorsOf(pv: PlotView): Cursor[] {
  const P = pv.geo!.plot,
    marks = pv.markers();
  // A log axis has no place for one at 0 or less: it lies before the view.
  const pxOf = (v: number | null) =>
    v === null ? NaN : Number.isNaN(pv.pxOf(v)) ? -Infinity : pv.pxOf(v)!;
  return [
    ...NAMES.map((name) => ({
      kind: "x" as const,
      name,
      v: marks[name],
      px: pxOf(marks[name]),
      lo: P.x,
      hi: P.x + P.w,
    })),
    ...pv.yAxes.flatMap((axis) =>
      NAMES.map((name) => ({
        kind: "y" as const,
        name,
        key: axis.key,
        axis,
        v: pv.yPair(axis.key)[name],
        px:
          pv.yPair(axis.key)[name] === null
            ? NaN
            : pv.axisScale(axis)(pv.yPair(axis.key)[name]!),
        lo: axis.lane.y,
        hi: axis.lane.y + axis.lane.h,
      })),
    ),
  ];
}
/** What says which cursor something is, or is of. */
type Which = { kind?: "x" | "y"; name?: "a" | "b"; key?: string };
const is = (a: Which, b: Which) =>
  a.kind === b.kind && a.name === b.name && a.key === b.key;
const inView = (c: Cursor) => c.px >= c.lo && c.px <= c.hi;
/** What `pv` drew of `parts` that a person sees. */
const shown = (pv: PlotView, ...parts: string[]) =>
  pv.pressable.filter((p) => parts.includes(p.part) && (p.alpha ?? 1) > 0);
/** The X cursors in view, left to right, each with its line's px and the tags of its name and its value. */
const xPair = (pv: PlotView) =>
  cursorsOf(pv)
    .slice(0, 2)
    .map((c) => ({
      ...c,
      tags: shown(pv, "tag").filter((t) => is(t, c) && !t.edge),
    }))
    .flatMap((c) => (c.tags.length ? [{ ...c, at: c.tags[0].at! }] : []))
    .sort((a, b) => a.at - b.at);
/** Which side of its line a tag is on, -1 or 1, or 0 about it. */
const side = (tag: Box, at: number) =>
  tag.x + tag.w <= at + 1 ? -1 : tag.x >= at - 1 ? 1 : 0;
/** Where the readout of `w` is given a place, `home`, and where it is, null while it is hidden; or null while there is none. */
function readoutOf({
  pv: { body },
  shape: {
    box: { x, y, w, h },
  },
  ...of
}: World) {
  const size = of.readoutSize(),
    at = of.ws.plots[of.id].readoutAt ?? { x: 0, y: 0 };
  if (!of.legend().cursors) return null;
  const home = {
    x: x + 4 + at.x * Math.max(0, w - 8 - size.w),
    y: y + 4 + at.y * Math.max(0, h - 8 - size.h),
    ...size,
  };
  if (body.dataset.readout !== "moved")
    return { home, box: body.dataset.readout === "hidden" ? null : home };
  const [dx, dy] = ["--readout-x", "--readout-y"].map((k) =>
      parseFloat(body.style.getPropertyValue(k)),
    ),
    from = body.dataset.readoutFrom!;
  return {
    home,
    box: {
      x: from.includes("right") ? x + w - dx - size.w : x + dx,
      y: from.includes("bottom") ? y + h - dy - size.h : y + dy,
      ...size,
    },
  };
}

/** What the hub holds of the signal `key` of a plot of `pv`'s kind. */
const heldOf = (pv: PlotView, key: string) =>
  HELD[pv.config().kind][
    SIGNALS.findIndex((s) => key === s || key === keyOf(s))
  ];
/** What a cursor dragged with Shift can snap to, as the plot shows it: `along` and `across` the cursor's way, in px; of a signal's features, those `near`, from one px to another. */
interface Target {
  id: string;
  from: "tick" | "cursor" | "data";
  v: number;
  along: number;
  across: number | null;
  line: boolean;
}
function targets(pv: PlotView, c: Cursor, near = [c.lo, c.hi]): Target[] {
  const out: Target[] = [],
    P = pv.geo!.plot,
    [x0, x1] = pv.xd!,
    px = c.axis ? pv.axisScale(c.axis) : (v: number) => pv.pxOf(v)!;
  const add = (
    from: Target["from"],
    id: string,
    v: number,
    across: number | null,
    line: boolean,
  ) =>
    px(v) >= c.lo - 1e-6 &&
    px(v) <= c.hi + 1e-6 &&
    out.push({ id, from, v, along: px(v), across, line });
  for (const v of c.axis?.ticks ?? pv.xTicks!)
    add(
      "tick",
      `tick ${v}`,
      v,
      !c.axis ? P.y + P.h : c.axis.side === "left" ? c.axis.x1 : c.axis.x0,
      true,
    );
  const other = cursorsOf(pv).find((o) =>
    is(o, { ...c, name: c.name === "a" ? "b" : "a" }),
  )!;
  if (other.v !== null) add("cursor", "cursor", other.v, null, true);
  for (const axis of c.axis ? [c.axis] : pv.yAxes)
    for (const {
      t: { key },
    } of axis.plans) {
      const of = heldOf(pv, key),
        seen = of.filter(([x]) => x >= x0 && x <= x1),
        best = (better: (a: number[], b: number[]) => boolean, among = seen) =>
          among.reduce((a, b) => (better(b, a) ? b : a));
      if (!seen.length) continue;
      if (c.axis) {
        const at = cursorsOf(pv)
          .slice(0, 2)
          .filter((x) => inView(x))
          .map(({ v }) =>
            best((a, b) => Math.abs(a[0] - v!) <= Math.abs(b[0] - v!), of),
          );
        for (const [x, y] of [
          ...at,
          best((a, b) => a[1] < b[1]),
          best((a, b) => a[1] > b[1]),
        ])
          add("data", `${key} ${x}`, y, pv.pxOf(x), false);
      } else {
        const rule =
          pv.config().kind === "spectrum"
            ? {
                stand: STAND.spectrumDb / 20,
                troughs: false,
                level: Math.log10,
              }
            : { stand: STAND.timeShare * (axis.range[1] - axis.range[0]) };
        const signal: SnapSignal = {
          key,
          n: of.length,
          x: (i) => of[i][0],
          y: (i) => of[i][1],
          ...rule,
        };
        for (const i of features(
          signal,
          [x0, x1],
          [pv.dataAt(near[0])!, pv.dataAt(near[1])!],
          signal,
        ))
          add(
            "data",
            `${key} ${of[i][0]}`,
            of[i][0],
            pv.axisScale(axis)(of[i][1]),
            false,
          );
      }
    }
  if (c.axis) add("data", "zero", 0, null, true);
  return out;
}

/** What holds in each frame `w` draws, however it came to be so. */
const LAWS: Record<string, (w: World, see: See) => void> = {
  // A cursor in view has a line where it is, which runs on past the plot's edge, short of the numbers, and is taken hold of 5 px either side, and its name and value beside it; one out of view has one tag, at the edge it lies beyond, that points there; one not placed has none.
  "each cursor shows where it is"({ pv, legend }, see) {
    const P = pv.geo!.plot,
      { cursors } = legend();
    for (const c of cursorsOf(pv)) {
      const mine = shown(pv, "line", "tag").filter((p) => is(p, c)),
        name = NAMED[c.kind][c.name],
        lines = mine.flatMap((p) => (p.part === "line" ? [p] : [])),
        tags = mine.filter((p) => p.part === "tag");
      // Exactly on an edge the last digit decides which it is.
      if (Math.min(Math.abs(c.px - c.lo), Math.abs(c.px - c.hi)) < 1e-6)
        continue;
      must(
        lines.length === +inView(c) &&
          tags.length === (inView(c) ? 2 : +!isNaN(c.px)),
        name,
        "at",
        c.px,
        "of",
        c.lo,
        "to",
        c.hi,
        "draws",
        mine,
      );
      if (isNaN(c.px)) continue;
      if (!inView(c)) {
        const low = c.px < c.lo,
          [tag] = tags,
          y = c.kind === "y";
        see(
          y
            ? low
              ? "y above the lane"
              : "y below the lane"
            : low
              ? "x before the view"
              : "x past the view",
        );
        must(
          tag.text ===
            (y ? `${name}${low ? "˄" : "˅"}` : low ? `‹${name}` : `${name}›`),
          "the edge tag of",
          name,
          tag,
        );
        must(
          (low
            ? (y ? tag.y : tag.x) - c.lo
            : c.hi - (y ? tag.y + tag.h : tag.x + tag.w)) <= 60,
          name,
          "named at the edge it lies beyond",
          tag,
          c.lo,
          c.hi,
        );
        continue;
      }
      see(`${c.kind} in view`);
      const [line] = lines,
        [from, size] = c.kind === "x" ? [line.x, line.w] : [line.y, line.h],
        end = line.runs.at(-1)!,
        beside = {
          x: end[0] - 0.5,
          y: end[1] - 0.5,
          w: end[2] - end[0] + 1,
          h: end[3] - end[1] + 1,
        };
      must(
        Math.abs(line.at! - c.px) <= 1.01 &&
          from <= line.at! - 5 &&
          from + size >= line.at! + 5,
        name,
        "is at",
        c.px,
        "its line",
        line,
      );
      must(
        c.kind === "x"
          ? end[3] >= P.y + P.h + 3
          : c.axis!.side === "left"
            ? end[0] <= P.x - 3
            : end[2] >= P.x + P.w + 3,
        name,
        "runs past the plot’s edge",
        line,
        P,
      );
      for (const l of pv.tickLabels)
        must(!overlap(beside, l), name, "runs through a number", line, l);
      const read =
        c.kind === "x"
          ? cursors!.x!
          : cursors!.ys.find((r) => r.key === c.key)!;
      must(
        tags[0].text === name && tags[1].text === read[c.name],
        name,
        "reads as in the readout",
        tags,
        read,
      );
    }
  },
  // The tags lie in the plot, over the cursors' lines, so a press on one takes it, and cover no number, no axis label and none of one another, but in a lane too short for two of them one over the other, and where those at one height would fill half the plot's width.
  "the tags are clear of the rest"({ pv }) {
    must(
      pv.pressAt(-1e4, 0) === null,
      "a press beside the plot lands on",
      pv.pressAt(-1e4, 0),
    );
    const all = shown(pv, "tag"),
      full = (t: Box) =>
        all.reduce(
          (w, b) => w + (b.y < t.y + t.h && t.y < b.y + b.h ? b.w : 0),
          0,
        ) >
        pv.geo!.plot.w / 2,
      tags = all.filter((t) => !t.axis || (t.axis.lane.h >= 34 && !full(t)));
    for (const [i, t] of tags.entries()) {
      must(within(t, pv.geo!.plot), "a tag out of the plot", t, pv.geo!.plot);
      const top = pv.pressAt(t.x + t.w / 2, t.y + t.h / 2);
      must(
        top === t || (top?.part === "tag" && !tags.some((o) => o === top)),
        "a press on",
        t,
        "lands on",
        top,
      );
      for (const b of [
        ...tags.slice(i + 1),
        ...pv.tickLabels,
        ...pv.labelBoxes,
      ])
        must(!overlap(t, b), "a tag", t, "covers", b);
    }
  },
  // Each X cursor's name and value are against its own line, the two values in one row and the two names in one; where those would come near each other each is on the outer side of its line, and else they are apart by 4 px.
  "two X cursors keep their tags apart"({ pv }, see) {
    const P = pv.geo!.plot,
      [l, r] = xPair(pv);
    for (const c of [l, r])
      for (const t of c?.tags ?? []) {
        must(
          t.x <= c.at + 3 && t.x + t.w >= c.at - 3,
          "a tag away from its line",
          t,
          c.at,
        );
        if (side(t, c.at) < 0) see("value on the left");
      }
    if (!r) return;
    for (const i of [0, 1]) {
      const [a, b] = [l.tags[i], r.tags[i]],
        gap = b.x - a.x - a.w,
        outer = side(a, l.at) < 0 && side(b, r.at) > 0;
      see(
        a.y !== b.y
          ? "both x in rows"
          : outer
            ? "both x parted"
            : "both x apart",
      );
      // Parted, they come back beside each other once there is room for it and 10 px to spare. At the plot's edge, with no room for one on its outer side, they may come nearer, and lie in two rows.
      if (l.at - a.w - 3 >= P.x && r.at + b.w + 11 <= P.x + P.w)
        must(
          a.y === b.y && (outer ? r.at - l.at < a.w + 16 : gap >= 4),
          "tags of",
          l.at,
          "and",
          r.at,
          a,
          b,
        );
    }
  },
  // A cursor not placed rests as a tab at the foot of its axis, X1 and X2 at the x axis's left end, Y1 with Y2 above it on each y axis with room for them below a floating header, or the first alone. It shows while the pointer is on its axis, and plainly under it.
  "the tabs rest on their axes"({ pv }, see) {
    const { head, plot: P } = pv.geo!,
      h = pv.hover,
      tabs = pv.pressable.filter((p) => p.part === "tab"),
      rest = cursorsOf(pv).filter((c) => c.v === null);
    must(
      `${tabs.filter((t) => t.kind === "x").map((t) => t.name)}` ===
        `${rest.filter((c) => c.kind === "x").map((c) => c.name)}`,
      "the tabs of X cursors",
      tabs,
    );
    for (const axis of pv.yAxes) {
      const { lane } = axis,
        room = lane.y + lane.h - Math.max(lane.y, head),
        mine = tabs.filter((t) => t.key === axis.key),
        names = rest.filter((c) => c.key === axis.key).map((c) => c.name);
      see(
        room >= 34 ? "two tabs" : room >= 18 ? "one tab" : "no room for a tab",
      );
      must(
        `${mine.map((t) => t.name)}` ===
          `${room >= 34 ? names : room >= 18 ? names.slice(0, 1) : []}`,
        "room of",
        room,
        "px for the tabs of",
        names,
        mine,
      );
      for (const t of mine) {
        must(
          t.x + t.w <= axis.x1 + 0.01 &&
            Math.abs(
              (axis.side === "left" ? t.x - axis.x0 : axis.x1 - t.x - t.w) - 2,
            ) < 0.01,
          "a tab off its axis",
          t,
          axis.x0,
          axis.x1,
        );
        must(
          t.y >= Math.max(lane.y, head) + 1.99 &&
            Math.abs(
              lane.y +
                lane.h -
                t.y -
                t.h -
                (t.name === "b" && room >= 34 ? 18 : 2),
            ) < 0.01,
          "a tab off the foot of its lane",
          t,
          lane,
          head,
        );
      }
    }
    for (const [i, t] of tabs.entries()) {
      for (const b of [
        ...tabs.slice(i + 1),
        ...pv.labelBoxes,
        ...pv.tickLabels.filter(
          (l) => l.axis === undefined && (t.axis || t.x >= P.x),
        ),
      ])
        must(!overlap(t, b), "a tab", t, "covers", b);
      const under =
          !!h && h.x >= t.x && h.x < t.x + t.w && h.y >= t.y && h.y < t.y + t.h,
        a = t.axis;
      const on =
        !!h &&
        (a
          ? h.x >= a.x0 &&
            h.x < a.x1 &&
            h.y >= a.lane.y &&
            h.y < a.lane.y + a.lane.h
          : h.y > P.y + P.h &&
            h.x >= pv.drawnOn!.x &&
            h.x <= pv.drawnOn!.x + pv.drawnOn!.w);
      see(
        under ? "tab under the pointer" : on ? "tab on its axis" : "tab unseen",
      );
      if (h && a && Math.abs(h.y - a.lane.y - a.lane.h) < 1e-6) continue;
      must(
        under
          ? t.alpha === 1
          : t.alpha! < 1 &&
              (t.alpha! > 0.3 || !on) &&
              (on ||
                t.alpha === 0 ||
                (!!a && pv.pressAt(h!.x, h!.y)?.axis === a)),
        "a tab shown at",
        t.alpha!,
        "with the pointer at",
        h,
        t,
      );
    }
  },
  // The pointer's value is at its height against the side of its lane, that of each axis there, and gives way only to a cursor's tag in its place; the tip is in the lane, clear of those and of the pointer. A press goes through both.
  "the pointer’s value and tip give way to the tags"({ pv }, see) {
    const h = pv.hover,
      lane = h && pv.geo!.lanes.find((l) => h.y >= l.y && h.y <= l.y + l.h),
      values = shown(pv, "pointer"),
      [tip] = shown(pv, "tip"),
      tags = shown(pv, "tag", "tab");
    const through = (b: Box) =>
      must(
        !["pointer", "tip"].includes(
          pv.pressAt(b.x + b.w / 2, b.y + b.h / 2)?.part ?? "",
        ),
        "a press lands on",
        b,
      );
    for (const v of values) {
      through(v);
      must(
        !!h && Math.abs(v.y + v.h / 2 - h.y) <= 1.01,
        "the pointer’s value off its height",
        v,
        h,
      );
      for (const t of tags)
        must(!overlap(v, t), "the pointer’s value", v, "covers", t);
    }
    for (const a of pv.yAxes) {
      const v = values.find((v) => v.key === a.key),
        edge = (b: Box) =>
          a.side === "left" ? b.x - a.lane.x : a.lane.x + a.lane.w - b.x - b.w;
      must(lane === a.lane || !v, "a value in another lane", v);
      if (lane !== a.lane) continue;
      see(v ? "pointer’s value" : "pointer’s value under a tag");
      if (v && !a.slot)
        must(
          edge(v) >= 0 && edge(v) <= 2,
          "the pointer’s value off its side",
          v,
        );
      if (!v)
        must(
          tags.some(
            (t) =>
              Math.abs(t.y + t.h / 2 - h!.y) <= 16 &&
              edge(t) < 100 * (a.slot + 1),
          ),
          "no value of",
          a.key,
          "with the pointer at",
          h,
          tags,
        );
    }
    if (!tip) return;
    see("tip");
    if (tags.some((t) => overlap(t, tip, 4))) see("tip about a tag");
    through(tip);
    must(
      (lane!.h < tip.h || within(tip, lane!)) &&
        !overlap(tip, { ...h!, w: 0, h: 0 }),
      "the tip",
      tip,
      "in",
      lane,
      "with the pointer at",
      h,
    );
    for (const t of [...tags, ...values])
      must(!overlap(tip, t), "the tip", tip, "covers", t);
  },
  // While a cursor dragged with Shift is snapped, and only then, a mark shows what to: a ring on the signal's point, an outline about the tick's number or the other cursor's name, else a ring on its line.
  "a mark is on what it snapped to"({ pv, now: { mark, dragged: c } }, see) {
    const marks = pv.pressable.flatMap((p) => (p.part === "snap" ? [p] : []));
    if (mark === undefined) return;
    must(marks.length === (mark ? 1 : 0), "marks", marks, "on", mark);
    if (!mark || !c) return;
    const [m] = marks,
      mid = (b: Box) => (c.kind === "x" ? b.x + b.w / 2 : b.y + b.h / 2),
      point = mark.from === "data" && mark.across !== null;
    const about =
      mark.from === "tick"
        ? pv.tickLabels.find(
            (l) =>
              l.axis === c.key &&
              Math.abs(mid(l) - mark.along) <
                (c.kind === "y" ? 2 : m.cx === undefined ? 1.001 : 0.999),
          )
        : mark.from === "cursor" &&
          shown(pv, "tag").find(
            (t) => is(t, { ...c, name: c.name === "a" ? "b" : "a" }) && !t.edge,
          );
    see(
      point
        ? "mark on a point"
        : !about
          ? "mark on a line"
          : mark.from === "tick"
            ? "mark on a number"
            : "mark on a name",
    );
    if (about)
      must(
        within(about, m) && m.cx === undefined,
        "the mark",
        m,
        "is not about",
        about,
      );
    else
      must(
        m.cx !== undefined &&
          Math.abs(mid(m) - mark.along) < 0.6 &&
          (!point ||
            Math.abs((c.kind === "x" ? m.cy! : m.cx) - mark.across!) < 0.6),
        "the mark",
        m,
        "is not on",
        mark,
      );
  },
  // The cursors' readout is where it is given while that covers no cursor's tag or tab, and moves off them where it would, within the plot; it hides only where nowhere in the plot is clear of them.
  "the readout covers no tag"(w, see) {
    const at = readoutOf(w),
      { box } = w.shape,
      parts = w.pv.pressable.filter(
        (p) => p.part === "tag" || p.part === "tab",
      );
    if (!at) return;
    see(
      at.box === null
        ? "readout hidden"
        : at.box === at.home
          ? "readout at home"
          : "readout moved",
    );
    if (at.box !== at.home)
      must(
        parts.some((p) => overlap(p, at.home, 6)),
        "the readout is away from a clear home",
        at,
      );
    const { home } = at;
    if (!at.box) {
      for (let x = box.x + 4; x + home.w <= box.x + box.w - 4; x += 8)
        for (let y = box.y + 4; y + home.h <= box.y + box.h - 4; y += 8)
          must(
            parts.some((p) => overlap(p, { ...home, x, y }, 2.01)),
            "the readout",
            home,
            "is hidden with room for it at",
            x,
            y,
          );
      return;
    }
    must(
      at.box === home || within(at.box, box),
      "the readout out of the plot",
      at.box,
    );
    for (const p of parts)
      must(!overlap(at.box, p), "the readout", at.box, "covers", p);
  },
  // Halfway across a log axis is halfway in decades, and every other axis is even. A y axis that fits itself has room for all that each of its signals shows, and the readout names them all.
  "the axes hold what they say"({ pv, legend }, see) {
    const { kind, xLog, keys } = pv.config(),
      P = pv.geo!.plot,
      [x0, x1] = pv.xd!,
      log = kind === "spectrum" && xLog;
    if (log) see("log x");
    must(
      Math.abs(
        pv.pxOf(log ? Math.sqrt(x0 * x1) : (x0 + x1) / 2)! - P.x - P.w / 2,
      ) < 0.01,
      "halfway from",
      x0,
      "to",
      x1,
      "is",
      pv.dataAt(P.x + P.w / 2)!,
    );
    for (const a of pv.yAxes) {
      const on = keys.filter((k) => a.key === "shared" || a.key === k),
        read = legend().cursors?.ys.find((r) => r.key === a.key);
      if (on.length > 1) see("signals on one axis");
      if (read)
        must(
          read.name ===
            SIGNALS.filter((s) => on.includes(s) || on.includes(keyOf(s))).join(
              ", ",
            ),
          "the readout names",
          on,
          read.name,
        );
      if (!pv.y.get(a.key)!.auto) continue;
      for (const k of on)
        for (const [x, y] of heldOf(pv, k))
          if (x >= x0 && x <= x1)
            must(
              !(
                Math.abs(pv.axisScale(a)(y) - a.lane.y - a.lane.h / 2) >
                a.lane.h / 2
              ),
              k,
              "at",
              y,
              "is off its axis, of",
              a.range,
            );
    }
  },
  // The stretch between the cursors of a pair is shaded as far as it shows, X1 to X2 through every lane and Y1 to Y2 across theirs.
  "a pair is shaded"({ pv }, see) {
    const want = cursorsOf(pv).flatMap((a, i, all) => {
        const [from, to] = [a.px, all[i + 1]?.px]
          .map((px) => Math.min(a.hi, Math.max(a.lo, px)))
          .sort((p, q) => p - q);
        return i % 2 || !(from < to)
          ? []
          : a.axis
            ? [{ ...a.axis.lane, y: from, h: to - from }]
            : pv.geo!.lanes.map((lane) => ({ ...lane, x: from, w: to - from }));
      }),
      got = painted.filter((p) => p.fill === "--plot-span");
    if (want.length) see("a pair shaded");
    must(
      got.length === want.length &&
        want.every((a) => got.some((b) => within(a, b) && within(b, a))),
      "shaded",
      got,
      "not",
      want,
    );
  },
  // A time plot's y axis under the pointer shows how often each of its signals is at each height in view, a column each, from its least to its greatest; no other does.
  "a y axis shows where its signals are"({ pv }, see) {
    const h = pv.hover,
      [x0, x1] = pv.xd!,
      a =
        pv.config().kind === "time" &&
        h &&
        pv.yAxes.find(
          (a) =>
            h.x >= a.x0 &&
            h.x < a.x1 &&
            h.y >= a.lane.y &&
            h.y <= a.lane.y + a.lane.h &&
            h.y < pv.geo!.plot.y + pv.geo!.plot.h,
        ),
      columns = painted.filter((p) => p.w === 8 && p.h === 1),
      sides = new Set(columns.map((p) => p.x));
    if (!a)
      return must(!sides.size, "columns with the pointer at", h, [...sides]);
    const ends = a.plans
      .map(({ t: { key } }) =>
        heldOf(pv, key).flatMap(([x, y]) =>
          x >= x0 && x <= x1 ? [pv.axisScale(a)(y)] : [],
        ),
      )
      .map((px) =>
        px.filter((y) => y > a.lane.y + 1 && y < a.lane.y + a.lane.h - 1),
      )
      .filter((px) => px.length > 1)
      .map((px) => [Math.min(...px), Math.max(...px)]);
    if (ends.length) see(ends.length > 1 ? "columns of several" : "columns");
    must(
      sides.size >= ends.length &&
        ends.every((of) =>
          [...sides].some((x) =>
            of.every((y) =>
              columns.some((p) => p.x === x && Math.abs(p.y - y) < 2),
            ),
          ),
        ),
      "the columns at",
      [...sides],
      "of signals between",
      ends,
    );
  },
  // With the pointer on the time axis, a paused plot says there how much it holds, clear of the tabs that rest there.
  "the history is told clear of the tabs"({ pv }, see) {
    const { y, h } = pv.geo!.plot,
      words = painted.filter(
        (p) => p.text && p.fill === "--popover-foreground" && p.y > y + h,
      );
    if (words.length) see("history told");
    for (const t of pv.pressable)
      if (t.part === "tab" && t.kind === "x")
        for (const word of words) must(!overlap(word, t), word, "covers", t);
  },
};

/** What holds once a plot has drawn twice as it is: its axes are as wide as the numbers drawn on them need. */
const SETTLED: typeof LAWS = {
  // An axis numbers every tick, or each second, fifth or so, as many as read apart, none alone; each is on its axis, 2 px clear of the others, of a floating header and of the time labels.
  "the numbers read apart"({ pv, shape }, see) {
    const { head, lanes } = pv.geo!;
    for (const [i, axis] of pv.yAxes.entries()) {
      const mine = pv.tickLabels.filter((l) => l.axis === axis.key),
        { lane } = axis;
      must(
        mine.length !== 1 &&
          new Set(mine.map((l) => l.text)).size === mine.length,
        "the numbers",
        mine,
      );
      if (axis.side === "right") see("right axis");
      if (head > lane.y) see("header over a lane");
      see(mine.length ? "numbers" : "no numbers");
      for (const l of mine) {
        must(
          within(l, pv.drawnOn!) &&
            l.y >= head + 1.99 &&
            l.x >= axis.x0 &&
            l.x + l.w <= axis.x1,
          "a number off its axis",
          l,
          axis.x0,
          axis.x1,
          head,
        );
        for (const b of pv.tickLabels)
          must(
            b === l || !overlap(l, b, b.axis === undefined ? 0 : 1.99),
            "a number",
            l,
            "too near",
            b,
          );
      }
      // On a linear axis the numbers are of every kth tick of its grid, but where one would run past the room it has: 6 px over the plot, 7 px under it, and 2 px between lanes.
      if (pv.logY || (i && pv.config().mode !== "stacked") || mine.length < 2)
        continue;
      const sy = pv.axisScale(axis),
        { ticks } = axis,
        step = ticks[1] - ticks[0],
        numbered = ticks.filter((v) =>
          mine.some((l) => Math.abs(l.y - sy(v) + 4.5) < 0.51),
        );
      const k = Math.round((numbered[1] - numbered[0]) / step),
        above = Math.min(lane === lanes[0] ? 6 : 2, lane.y - head - 2),
        below = lane === lanes.at(-1) ? 7 : 2;
      must(
        numbered.length === mine.length,
        "numbers off the ticks",
        ticks,
        mine,
      );
      for (const v of ticks) {
        // How far within that room its number lies: at its very edge the last digit decides.
        const room =
          Math.round(v / step) % k
            ? -Infinity
            : Math.min(
                sy(v) - 5 - lane.y + above,
                lane.y + lane.h + below - sy(v) - 7,
              );
        must(
          Math.abs(room) < 1e-6 || numbered.includes(v) === room > 0,
          "the numbers",
          numbered,
          "of",
          ticks,
          "and",
          v,
          "has",
          room,
          "px to spare",
        );
      }
      if (k > 1) see("strided numbers");
      if (
        shape.range &&
        [lane.y, lane.y + lane.h].every((e) =>
          numbered.some((v) => Math.abs(sy(v) - e) < 0.1),
        )
      )
        see("numbers at the ends");
    }
  },
  // An axis is as wide as its numbers with 6 px either side, or as a tab where one can rest, and 15 px more for its label; it keeps up to 10 px more than that, so that it does not change with each number.
  "an axis is as wide as it needs"({ pv }) {
    const { widths, tabs } = pv.geo!;
    for (const a of pv.yAxes) {
      const wide = widths[a.side][a.slot],
        keys = pv.yAxes
          .filter((b) => b.side === a.side && b.slot === a.slot)
          .map((b) => b.key),
        numbers = pv.tickLabels.filter(
          (l) => l.axis !== undefined && keys.includes(l.axis),
        );
      const need =
        Math.max(
          tabs.some((n) => n > 0) || numbers.length ? 24 : 12,
          ...numbers.map((l) => Math.ceil(l.w + 12)),
        ) + (pv.labelBoxes.some((l) => keys.includes(l.axis)) ? 15 : 0);
      must(
        wide >= need && wide <= need + 10,
        "the axis is",
        wide,
        "px wide and needs",
        need,
        numbers,
      );
    }
  },
  // An axis's label runs up its outer edge, in its lane below a floating header, clear of its numbers and of its tabs; one asked for that is not there has no room.
  "the labels are clear of the numbers"({ pv }, see) {
    for (const a of pv.yAxes) {
      const asked = pv.config().yFormat?.[a.key]?.label ?? "off",
        l = pv.labelBoxes.find((l) => l.axis === a.key),
        y = Math.max(a.lane.y, pv.geo!.head),
        lane = { x: a.x0, y, w: a.x1 - a.x0, h: a.lane.y + a.lane.h - y };
      must(!l || asked !== "off", "a label not asked for", l);
      if (asked === "off") continue;
      see(l ? "label" : "no room for a label");
      if (!l) must(lane.h < 130, "no label with room for one", a.key, lane);
      else {
        must(within(l, lane), "the label", l, "off its axis", lane);
        for (const b of [
          ...pv.tickLabels,
          ...pv.labelBoxes.filter((b) => b !== l),
        ])
          must(!overlap(l, b), "the label", l, "covers", b);
      }
    }
  },
};

/** The y ranges of `pv` set by hand, which it keeps for each kind and scale it is given. */
const byHand = (pv: PlotView) =>
    JSON.stringify(
      [...pv.y]
        .flatMap(([key, y]) => (y.auto ? [] : [`${key} ${y.range}`]))
        .sort(),
    ),
  scaleOf = (pv: PlotView) => `${pv.config().kind} ${pv.config().yLog}`;

/** Draws a frame of the plot played on and holds it to `laws`. */
function frame(w: World, see: See, laws = LAWS) {
  w.time.nextFrame();
  flushSync();
  w.pv.draw(clock.now());
  w.now.byHand[scaleOf(w.pv)] = byHand(w.pv);
  for (const [law, holds] of Object.entries(laws))
    try {
      holds(w, see);
    } catch (e) {
      throw new Error(`${law}: ${e instanceof Error ? e.message : e}`, {
        cause: e,
      });
    }
}
function settle(w: World, see: See) {
  frame(w, see);
  frame(w, see, { ...LAWS, ...SETTLED });
}
/** Sends the plot played on the pointer event `type` at its pointer, moved there with `x` and `y`. */
function send({ pv, now }: World, type: string, x = now.x, y = now.y) {
  Object.assign(now, { x, y });
  pv.overlay.dispatchEvent(
    Object.assign(new Event(type, { bubbles: true, cancelable: true }), {
      clientX: x,
      clientY: y,
      button: 0,
      pointerId: 1,
      shiftKey: now.shift,
    }),
  );
}
/** The plots' settings, their cursors among them, as text; and what their views show. */
const plotsOf = (w: World) =>
  JSON.stringify(w.ws.plots, (k, v) => (k === "fRange" ? undefined : v));
const viewsOf = (w: World) =>
  JSON.stringify(
    [w.pv, ...w.others].map((pv) => [
      pv.view.right,
      pv.view.span,
      pv.config().fRange,
      [...pv.y].map(([k, y]) => [k, y.range]),
    ]),
  );
/** `cursors` with cursor `c` of `pv` at client px `px` along its axis, or taken off with null. */
function put(
  pv: PlotView,
  cursors: Cursors | undefined,
  c: Cursor,
  px: number | null,
) {
  const { kind } = pv.config();
  return c.axis
    ? withY(
        cursors,
        kind,
        c.axis.key,
        c.name,
        px === null ? null : pv.axisScale(c.axis).invert(px),
      )
    : withX(cursors, kind, c.name, px === null ? null : pv.dataAt(px));
}

/** A step of a run, `play` given what `args` draws, taken `weight` times as often as one of weight 1. */
function step<S>(
  weight: number,
  name: string,
  args: fc.Arbitrary<S>,
  play: (w: World, s: S, see: See) => void,
) {
  const of = (s: S) =>
    Object.assign((w: World, see: See) => play(w, s, see), {
      [fc.toStringMethod]: () => `${name}.of(${fc.stringify(s)})`,
    });
  return { weight, arbitrary: args.map(of), of };
}

/** How far off what it aims at the pointer goes, in px: about a snap's reach, or a few. */
const off = fc.oneof(
  fc.double({ min: -9, max: 9, noNaN: true }),
  fc.constantFrom(0, 1, -1, 3, -3, 30, -30),
);
/** What the pointer does in a drag: goes by a few px, near what the cursor could snap to, onto one such and on toward the next, to a share of the body or past it, or stays as Shift goes down or up, which the page hears of at once, or, outside its window, by the pointer’s next move. */
const path = fc.array(
  fc.oneof(
    {
      weight: 2,
      arbitrary: fc.record({ t: fc.constant("by"), dx: off, dy: off }),
    },
    {
      weight: 4,
      arbitrary: fc.record({
        t: fc.constant("near"),
        from: fc.constantFrom("tick", "cursor", "data"),
        pick: fc.nat(),
        dx: off,
        dy: fc.oneof(
          off,
          fc.double({ min: -140, max: 140, noNaN: true }),
          fc.constantFrom(-101, -99, 99, 101),
        ),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({
        t: fc.constant("between"),
        from: fc.constantFrom("tick", "data"),
        pick: fc.nat(),
        f: fc.double({ min: 0.4, max: 0.65, noNaN: true }),
      }),
    },
    {
      weight: 1,
      arbitrary: fc.record({
        t: fc.constant("at"),
        dx: fc.double({ min: -0.1, max: 1.1, noNaN: true }),
        dy: fc.double({ min: -0.1, max: 1.1, noNaN: true }),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({ t: fc.constant("shift"), heard: fc.boolean() }),
    },
  ),
  { maxLength: 6 },
);
/** Where along its axis a cursor is, as a share of what the axis shows: in it, at an end, past it, or not placed. */
const along = fc.option(
  fc.oneof(
    { weight: 2, arbitrary: share },
    fc.constantFrom(0.001, 0.5, 0.999, -0.3, 1.3),
  ),
);
const pair = fc.record({ a: along, b: along });

const shape = step(
  3,
  "shape",
  fc.record({
    of: fc.record(FIELDS, { requiredKeys: [] }),
    by: fc.constantFrom(0, 1, -1),
  }),
  (w, { of, by }) => {
    const { pv, shape } = w;
    Object.assign(shape, of);
    // One px more or less, as a drag of its edge has it each frame.
    shape.box = { ...shape.box, h: shape.box.h + by };
    pv.body.parentElement!.classList.toggle("monitor", shape.floating);
    // A press or a menu before the next frame is on what is there now: the x axis in the 28 px at its foot, and the plot above it.
    const on = [10, 40].map(
      (up) =>
        pv.regionAt(
          shape.box.x + shape.box.w / 2,
          shape.box.y + shape.box.h - up,
        ).kind,
    );
    must(
      `${on}` === "x,plot",
      "at the foot of a plot at",
      shape.box,
      "are",
      on,
    );
    const {
        kind,
        mode,
        right,
        readoutAt,
        digits,
        label,
        notation,
        linear,
        range,
        shown,
      } = shape,
      keys = SIGNALS.slice(0, shape.signals).map((s) =>
        kind === "capture" ? keyOf(s) : s,
      ),
      scale = linear ? "linear" : "log";
    const [lo, hi] =
        kind === "spectrum" ? [1, 50] : kind === "capture" ? [0, 0.4] : [0, 18],
      [from, to] = [shown.from, shown.from + shown.w].map(
        (f) => lo + (f / 100) * (hi - lo),
      );
    w.history.group("Shape", () =>
      w.ws.setPlot(w.id, {
        kind,
        mode,
        items: keys.map(chip),
        readoutAt,
        xScale: scale,
        yScale: scale,
        fRange: kind === "time" ? null : [from, to],
        axisSides: Object.fromEntries(
          keys.map((k, i) => [k, right.includes(i) ? "right" : "left"]),
        ),
        yFormat: Object.fromEntries(
          ["shared", ...keys].map((k) => [k, { digits, label, notation }]),
        ),
      }),
    );
    if (kind === "time") pv.view.show(from, to, clock.now());
    must(
      byHand(pv) === (w.now.byHand[scaleOf(pv)] ?? "[]"),
      "its y as set by hand on",
      scaleOf(pv),
      "was",
      w.now.byHand,
      "and is",
      byHand(pv),
    );
    pv.y.clear();
    if (range)
      for (const k of ["shared", ...keys])
        pv.y.set(k, {
          auto: false,
          range:
            kind === "spectrum" && !linear
              ? [range.m / 10, (range.m + range.n) / 10]
              : [range.m * 10 ** range.e, (range.m + range.n) * 10 ** range.e],
        });
  },
);

const place = step(
  3,
  "place",
  fc.record({ x: pair, y: pair }),
  ({ pv, host, id }, at) => {
    const cursors = cursorsOf(pv).reduce((all, c) => {
      const f = at[c.kind][c.name];
      return put(
        pv,
        all,
        c,
        f === null
          ? null
          : c.kind === "x"
            ? c.lo + f * (c.hi - c.lo)
            : c.hi - f * (c.hi - c.lo),
      );
    }, host.cursors.saved(id));
    host.cursors.set("Place", new Map([[id, cursors]]));
  },
);

const hover = step(
  3,
  "hover",
  fc.record({
    on: fc.option(fc.nat(), { freq: 9 }),
    dx: fc.constantFrom(-150, -14, 0, 14),
    dy: fc.oneof(
      fc.constantFrom(-14, -4, 0, 4, 14),
      fc.integer({ min: -20, max: 20 }),
    ),
  }),
  (w, { on, dx, dy }) => {
    const parts = w.pv.pressable.filter((p) => p.kind);
    if (on === null) return send(w, "pointerleave");
    const p = parts[on % parts.length];
    send(w, "pointermove", p.x + p.w / 2 + dx, p.y + p.h / 2 + dy);
  },
);

const drag = step(
  6,
  "drag",
  fc.record({
    on: fc.option(fc.nat(), { freq: 9 }),
    u: share,
    v: share,
    shift: fc.boolean(),
    path,
    back: fc.boolean(),
  }),
  (w, s, see) => {
    const { pv, others, now, history } = w,
      P = pv.geo!.plot,
      holds = pv.pressable.filter((p) => p.kind && p.part !== "snap"),
      on = s.on === null ? P : holds[s.on % holds.length];
    const [plots, views, clicks, steps] = [
      plotsOf(w),
      viewsOf(w),
      w.clicks(),
      history.undos.length,
    ];
    now.shift = s.shift || s.on === null;
    send(
      w,
      "pointermove",
      on.x + s.u * (on.w - 0.01),
      on.y + s.v * (on.h - 0.01),
    );
    frame(w, see);
    // The one drawn last there lies over the rest.
    const top = pv.pressable.findLast(
        (p) =>
          !p.through &&
          now.x >= p.x &&
          now.x < p.x + p.w &&
          now.y >= p.y &&
          now.y < p.y + p.h,
      )!,
      from = { ...now };
    if (s.on === null && top.kind) return void (now.shift = false);
    const start = cursorsOf(pv).find((c) => is(c, top)) ?? null,
      [way, beside] =
        top.kind === "y" ? (["y", "x"] as const) : (["x", "y"] as const),
      loose = top.part === "tab" || !!top.edge,
      grab = loose || !start ? 0 : from[way] - start.px;
    see(
      !start
        ? "press off the cursors"
        : top.part === "tab"
          ? "tab dragged"
          : top.edge
            ? "edge tag dragged"
            : top.part === "line"
              ? "line dragged"
              : "tag dragged",
    );
    /** Whether the cursor's drag moves `c` of the selected plot `o` too: the same X cursor of a plot of its kind, or the same Y cursor there of an axis in its units. */
    const units =
        start?.axis &&
        `${[...new Set(start.axis.plans.map((p) => p.t.meta.units))]}`,
      follows = (o: PlotView, c: Cursor) =>
        !!start &&
        o.config().kind === pv.config().kind &&
        c.kind === start.kind &&
        c.name === start.name &&
        (!units || units === "V");
    const cursor = () => cursorsOf(pv).find((c) => is(c, top))!,
      rest = () =>
        JSON.stringify([
          cursorsOf(pv)
            .filter((c) => !is(c, top))
            .map((c) => c.v),
          ...others.map((o) =>
            cursorsOf(o)
              .filter((c) => !follows(o, c))
              .map((c) => c.v),
          ),
        ]);
    const values = () =>
        JSON.stringify(
          [pv, ...others].map((o) => cursorsOf(o).map((c) => c.v)),
        ),
      still = rest(),
      was = values();
    /** Whether every selected plot the drag moves it on too has the cursor at `v`. */
    const together = (v: number | null) => {
      const twins = others.flatMap((o) =>
        cursorsOf(o)
          .filter((c) => follows(o, c))
          .map((c) => c.v),
      );
      if (twins.length) see(units ? "peers of a y axis moved" : "peers moved");
      must(
        twins.every((t) => t === v),
        "the selected plots have it at",
        twins,
        "and this one at",
        v,
      );
    };
    now.dragged = start;
    send(w, "pointerdown");
    let moved = false,
      sure = true,
      far = 0,
      held: string | null = null,
      left = start?.v ?? null;
    // Where the cursor is to be: under the pointer, for a tab or a tag at the plot's edge, or else as far from its place at the press as the pointer from its own; and with Shift, on what the rule picks near there.
    const check = (how: string) => {
      must(rest() === still, how, "moved others with", start, still, rest());
      if (!start || !moved)
        return must(
          !start || cursor().v === start.v,
          how,
          "moved a cursor before the pointer moved",
        );
      const c = cursor(),
        at = { along: now[way] - grab, across: now[beside] },
        all = now.shift ? targets(pv, start, [at.along - 9, at.along + 9]) : [],
        { target, close } = oracleSnap(all, at, held),
        same = (t: Target) =>
          Math.abs(t.v - c.v!) <= 1e-6 * Math.max(Math.abs(t.v), 1e-3);
      // So near a tie, a threshold or the end of the axis that the last digit decides, either will do, until Shift is let up.
      sure =
        !now.shift ||
        (sure &&
          close >= 0.02 &&
          !all.some(
            (t) =>
              Math.abs(t.along - at.along) < 7 &&
              Math.min(
                Math.abs(t.along - start.lo),
                Math.abs(t.along - start.hi),
              ) < 1e-6,
          ));
      left = c.v;
      together(c.v);
      if (!sure) return void (now.mark = undefined);
      must(
        target ? same(target) : Math.abs(c.px - at.along) < 1e-3,
        how,
        "has",
        NAMED[start.kind][start.name],
        "at",
        c.px,
        c.v,
        "and the pointer holds it at",
        at,
        "by",
        target,
        "having held",
        held,
      );
      see(
        !target
          ? "moved freely"
          : target.from === "tick"
            ? "snapped to a tick"
            : target.from === "cursor"
              ? "snapped to a cursor"
              : "snapped to data",
      );
      if (how === "Shift")
        see(target ? "snapped by Shift alone" : "freed by Shift alone");
      if (
        target &&
        target.id === held &&
        oracleSnap(all, at).target?.id !== held
      )
        see("target held");
      [now.mark, held] = [target, target?.id ?? null];
    };
    const go = (x: number, y: number) => {
      moved ||= x !== now.x || y !== now.y;
      send(w, "pointermove", x, y);
      far = Math.max(far, Math.hypot(now.x - from.x, now.y - from.y));
      check("a move");
      frame(w, see);
    };
    for (const p of s.path) {
      if (p.t === "shift") {
        now.shift = !now.shift;
        if (!p.heard) continue;
        shiftHeard(now.shift);
        check("Shift");
        frame(w, see);
      } else if (p.t === "by") go(now.x + p.dx, now.y + p.dy);
      else if (p.t === "at")
        go(
          w.shape.box.x + p.dx * w.shape.box.w,
          w.shape.box.y + p.dy * w.shape.box.h,
        );
      else if (start) {
        const all = targets(pv, start),
          of = all.filter((t) => t.from === p.from),
          t = of[p.pick % of.length],
          to = (along: number, across: number) =>
            way === "x" ? go(along + grab, across) : go(across, along + grab);
        if (!t) continue;
        const across = t.across ?? now[beside],
          next = all
            .filter((o) => o.v !== t.v)
            .sort(
              (a, b) =>
                Math.abs(a.along - t.along) - Math.abs(b.along - t.along),
            )[0];
        if (p.t === "near") to(t.along + p.dx, across + p.dy);
        else if (next) {
          to(t.along, across);
          to(
            t.along + p.f * (next.along - t.along),
            across + p.f * ((next.across ?? across) - across),
          );
        }
      }
    }
    if (s.back) go(from.x, from.y);
    // Let go beside the plot, or above or below its lane, the cursor is taken off.
    const out =
      !!start && moved && (now[way] < start.lo || now[way] > start.hi);
    [now.mark, now.dragged] = [null, null];
    send(w, "pointerup");
    send(w, "click");
    now.shift = false;
    settle(w, see);
    must(viewsOf(w) === views, "a drag moved a view", views, viewsOf(w));
    must(
      w.clicks() - clicks === +(far < DRAG_START),
      "heard",
      w.clicks() - clicks,
      "clicks of a press that went",
      far,
      "px",
    );
    if (far < DRAG_START) see("click");
    else if (s.back) see("drag back to its press");
    if (out) see("let go outside");
    const v = out ? null : left,
      changed = values() !== was;
    must(
      (plotsOf(w) !== plots) === changed &&
        (changed || history.undos.length === steps),
      "the plots changed with no cursor moved",
    );
    if (!start)
      return must(!changed, "Shift and a press off the cursors moved one");
    if (moved) together(v);
    must(cursor().v === v, "the drag left", start, "at", cursor().v, "not", v);
    if (!changed) return;
    const what = start.v === null ? "Place" : v === null ? "Remove" : "Move";
    see(what === "Place" ? "placed" : what === "Move" ? "moved" : "removed");
    must(
      history.undos.length === steps + 1 &&
        history.undoLabel!.replace(/ \(\d plots\)$/, "") ===
          `${what} ${NAMED[start.kind][start.name]}`,
      "the step is named",
      history.undoLabel,
      "for",
      what,
    );
  },
);

// A cursor moved a pixel at a time, as a slow drag does. Where a step changes the side of a tag or takes the readout from its place or back, a pixel back does not change it again, and away from its place the readout moves only off a tag.
const sweep = step(
  1,
  "sweep",
  fc.record({
    kind: fc.constantFrom("x", "y"),
    name: fc.constantFrom(...NAMES),
    dir: fc.constantFrom(1, -1),
    past: fc.constantFrom("other", "readout"),
    from: fc.integer({ min: -75, max: 35 }),
  }),
  (w, { kind, name, dir, past, from }, see) => {
    const { pv, host, id } = w,
      P = pv.geo!.plot,
      saved = host.cursors.get(id),
      c = cursorsOf(pv).find((c) => c.kind === kind && c.name === name)!,
      other = cursorsOf(pv).find((o) =>
        is(o, { ...c, name: name === "a" ? "b" : "a" }),
      )!;
    const home = past === "readout" && readoutOf(w)?.home,
      near = home
        ? kind === "x"
          ? home.x + (dir > 0 ? 0 : home.w)
          : home.y + (dir > 0 ? 0 : home.h)
        : inView(other)
          ? other.px
          : (c.lo + c.hi) / 2;
    const at = (i: number) => {
      host.cursors.draft(id, put(pv, saved, c, near + dir * (from + i)));
      pv.draw(clock.now());
      const r = readoutOf(w),
        xs = xPair(pv),
        parts = pv.pressable.filter(
          (p) => p.part === "tag" || p.part === "tab",
        );
      // The value of one near the plot's right edge is on the left alone too.
      const sides =
        xs.length === 2 && xs[0].at > P.x + 100 && xs[1].at < P.x + P.w - 200
          ? `${xs.map((x) => x.tags.map((t) => side(t, x.at)))}`
          : null;
      return {
        tags: `${shown(pv, "tag").length} ${xs.map((x) => x.name)}`,
        sides,
        readout: r?.box && (r.box === r.home ? "home" : "moved"),
        box: r?.box,
        covered: (b: Box) => parts.some((p) => overlap(p, b)),
      };
    };
    for (let i = 0, was = at(0); i < 40; i++) {
      const now = at(i + 1);
      if (
        now.tags === was.tags &&
        now.sides &&
        was.sides &&
        now.sides !== was.sides
      ) {
        see("sides changed");
        must(
          at(i).sides === now.sides,
          "the sides",
          was.sides,
          "became",
          now.sides,
          "for a pixel",
        );
      }
      if (
        now.tags === was.tags &&
        now.readout &&
        was.readout &&
        now.readout !== was.readout
      ) {
        see("readout moved by a sweep");
        must(
          at(i).readout === now.readout,
          "the readout",
          was.readout,
          "became",
          now.readout,
          "for a pixel",
        );
      }
      if (
        now.box &&
        was.box &&
        now.readout === "moved" &&
        was.readout === "moved" &&
        Math.hypot(now.box.x - was.box.x, now.box.y - was.box.y) > 0.01
      )
        must(
          now.covered(was.box),
          "the readout went from",
          was.box,
          "to",
          now.box,
          "with no need",
        );
      was = now;
    }
    host.cursors.cancel();
  },
);

// A peak command puts its X cursor on a peak of what the plot draws, the nearest or the next its way, in a view that moved only to show it, as wide as it was; and that of each selected plot of its kind on a peak of its own, in one step.
const peak = step(
  1,
  "peak",
  fc.constantFrom("x1ToPeak", "x2ToPeak", "peakRight", "peakLeft"),
  (w, id, see) => {
    const { pv, host } = w,
      scale = (v: number) => (pv.logX ? Math.log10(v) : v),
      before = pv.xd!.map(scale);
    const name =
        id === "x1ToPeak"
          ? "a"
          : id === "x2ToPeak"
            ? "b"
            : host.cursors.lastX(w.id),
      dir = id === "peakRight" ? 1 : id === "peakLeft" ? -1 : 0,
      was = pv.markers()[name];
    const crestsOf = (o: PlotView) =>
      o
        .config()
        .keys.flatMap((key) =>
          heldOf(o, key).flatMap(([x, y], i, of) =>
            y > (of[i - 1]?.[1] ?? Infinity) &&
            y >= (of[i + 1]?.[1] ?? Infinity)
              ? [x]
              : [],
          ),
        );
    const at = (o: PlotView) => o.markers()[name],
      others = w.others.map(at),
      steps = w.history.undos.length,
      atCrest = (o: PlotView) =>
        crestsOf(o).some((c) => Math.abs(c - at(o)!) < 1e-6 * c);
    host.commands.run(id, { on: w.id, from: "key" });
    frame(w, see);
    const x = pv.markers()[name],
      after = pv.xd!.map(scale),
      went = after.some((v, i) => Math.abs(v - before[i]) > 1e-9);
    w.others.forEach((o, i) =>
      must(
        at(o) === others[i] ||
          (o.config().kind === pv.config().kind && atCrest(o)),
        id,
        "moved another plot from",
        others[i],
        "to",
        at(o),
      ),
    );
    const moved =
      +(x !== was) + w.others.filter((o, i) => at(o) !== others[i]).length;
    must(
      w.history.undos.length === steps + +(moved > 0) &&
        (!moved ||
          w.history.undoLabel!.endsWith(" (2 plots)") === (moved === 2)),
      id,
      "moved",
      moved,
      "plots as",
      w.history.undoLabel,
    );
    if (moved === 2) see("peak of a peer");
    if (x === was && !went) return see("no peak further");
    must(
      x !== null &&
        atCrest(pv) &&
        (!dir || was === null || dir * (x - was) > 0),
      id,
      "went from",
      was,
      "to",
      x,
      "of",
      crestsOf(pv),
    );
    must(
      Math.abs(after[1] - after[0] - before[1] + before[0]) <
        1e-6 * (before[1] - before[0]) &&
        scale(x!) > after[0] &&
        scale(x!) < after[1],
      "the view went from",
      before,
      "to",
      after,
      "for",
      x,
    );
    if (!went) return see("peak in view");
    see("peak past the view");
    must(dir !== 0, id, "moved the view");
    // Back shows the view it left, the cursor staying.
    host.history.back();
    frame(w, see);
    must(
      pv.xd!.every(
        (v, i) =>
          Math.abs(scale(v) - before[i]) < 1e-6 * (before[1] - before[0]),
      ) && pv.markers()[name] === x,
      "Back from",
      after,
      "to",
      before,
      "gave",
      pv.xd!,
      x,
      pv.markers(),
    );
    host.history.forward();
  },
);

// Zoomed to its cursors, a plot shows what lies between X1 and X2, whichever is first, as one step Back takes back; with both at one place, or one alone, it stays.
const zoom = step(1, "zoom", fc.constant(null), (w, _, see) => {
  const { pv, host } = w,
    { a, b } = pv.markers(),
    was = viewsOf(w),
    xs = heldOf(pv, pv.config().keys[0]).map(([x]) => x),
    [from, to] = [a, b].sort((p, q) => p! - q!);
  const none = a === null || b === null || a === b;
  if (!none && (from! < xs[0] || to! > xs.at(-1)! || to! - from! < 2e-3))
    return;
  pv.zoomToCursors();
  see(none ? "not zoomed" : a < b ? "zoomed" : "zoomed to X2 before X1");
  if (none)
    return must(
      viewsOf(w) === was,
      "moved from",
      was,
      "to",
      viewsOf(w),
      "for",
      a,
      b,
    );
  frame(w, see);
  // Within the px its times are drawn on.
  must(
    [from!, to!].every(
      (v, i) =>
        Math.abs(pv.xd![i] - v) <= (1.01 * (to! - from!)) / pv.geo!.plot.w,
    ),
    "zoomed to",
    from!,
    to!,
    "it shows",
    pv.xd!,
  );
  host.history.back();
});

// The wheel over a y axis, or with Shift over the plot, scales the axis of each signal of the lane there about the value under the pointer, and no other lane's.
const scale = step(
  1,
  "scale",
  fc.record({
    over: fc.constantFrom("axis", "plot"),
    f: share,
    dy: fc.constantFrom(-100, 100),
  }),
  (w, { over, f, dy }, see) => {
    const { pv } = w,
      P = pv.geo!.plot,
      clientY = P.y + f * P.h,
      on = pv.yAxes.filter(
        (a) =>
          clientY > a.lane.y &&
          clientY < a.lane.y + a.lane.h &&
          (over === "plot" || (a.side === "left" && !a.slot)),
      ),
      was = pv.yAxes.map((a) => ({ a, v: pv.axisScale(a).invert(clientY) }));
    if (!on.length) return;
    pv.overlay.dispatchEvent(
      new WheelEvent("wheel", {
        clientX: over === "plot" ? P.x + P.w / 2 : on[0].x0 + 4,
        clientY,
        deltaY: dy,
        shiftKey: over === "plot",
        cancelable: true,
      }),
    );
    frame(w, see);
    if (on.length < was.length && pv.config().mode === "stacked")
      see("one lane of several scaled");
    for (const { a, v } of was) {
      const now = pv.yAxes.find((b) => b.key === a.key)!,
        [size, had] = [now, a].map(({ range: [lo, hi] }) => hi - lo);
      must(
        on.includes(a)
          ? Math.abs(pv.axisScale(now)(v) - clientY) < 1e-3 &&
              (size - had) * dy > 0
          : `${now.range}` === `${a.range}`,
        "turned",
        dy,
        "at",
        clientY,
        "about",
        v,
        a.key,
        "went from",
        a.range,
        "to",
        now.range,
      );
    }
  },
);

// The commands place X1 and X2, or Y1 and Y2 of an axis, a third in from its ends, and clear X1 and X2, or Y1 and Y2 of one axis or of every one, and no other; the menu counts what is placed.
const command = step(
  2,
  "command",
  fc.record({
    does: fc.constantFrom(
      "addXCursors",
      "addYCursors",
      "clearXCursors",
      "clearYCursors",
    ),
    nth: fc.nat(),
    every: fc.boolean(),
  }),
  ({ pv, host, ws, id }, { does, nth, every }, see) => {
    const { key } = pv.yAxes[nth % pv.yAxes.length],
      was = cursorsOf(pv),
      adds = does.startsWith("add");
    host.commands.run(does, {
      on: id,
      from: "menu",
      how: adds ? key : every ? undefined : { key },
    });
    see(adds ? "cursors added" : "cursors cleared");
    for (const [i, c] of cursorsOf(pv).entries()) {
      const acts =
          does.includes(c.kind.toUpperCase()) &&
          (c.kind === "x" || c.key === key || (!adds && every)),
        in3 =
          ((c.kind === "x" ? c.px - c.lo : c.hi - c.px) / (c.hi - c.lo)) * 3;
      must(
        !acts
          ? c.v === was[i].v
          : adds
            ? Math.abs(in3 - (c.name === "a" ? 1 : 2)) < 1e-6
            : c.v === null,
        does,
        key,
        "left",
        c,
        "which was",
        was[i],
      );
    }
    const placed =
      JSON.stringify([ws.plots[id].cursors?.y, pv.markers()]).match(
        /"[ab]":-?\d/g,
      ) ?? [];
    must(
      pv.cursorsPlaced() === placed.length &&
        pv.yCursorAxes() ===
          pv.yAxes.filter((a) =>
            cursorsOf(pv).some((c) => c.key === a.key && c.v !== null),
          ).length,
      "counts",
      pv.cursorsPlaced(),
      pv.yCursorAxes(),
      "of",
      ws.plots[id].cursors,
    );
  },
);

// The plot dragged, the wheel turned twice over it, or every frequency asked for, moves a spectrum's frequencies, or a capture's x, with or about what is under the pointer, as far as there are any and no narrower than a hundredth of them, as one step Back takes back; else nothing.
const stretch = step(
  2,
  "stretch",
  fc.record({
    how: fc.constantFrom("drag", "wheel", "all"),
    at: share,
    by: fc.constantFrom(-2000, -60, 60, 2000),
  }),
  (w, { how, at, by }, see) => {
    const { pv, host } = w,
      { kind, keys, fRange } = pv.config(),
      P = pv.geo!.plot,
      x = P.x + at * P.w,
      y = P.y + 1,
      was = [...pv.xd!],
      xs = heldOf(pv, keys[0]).map(([x]) => x),
      [first, last] = [xs[0], xs.at(-1)!],
      v = pv.dataAt(x)!;
    if (kind === "time" || pv.pressAt(x, y)?.part !== "plot") return;
    const wide = ([a, b]: number[]) =>
      pv.logX
        ? Math.log(b / a) / Math.log(last / first)
        : (b - a) / (last - first);
    // Turns of the wheel are a step of their own once the last has long rested.
    w.time.advance(IDLE_MS);
    if (how === "all")
      host.commands.run("fRange", {
        on: w.id,
        from: "menu",
        how: { range: null },
      });
    else if (how === "wheel")
      for (const deltaY of [by / 2, by / 2]) {
        pv.overlay.dispatchEvent(
          new WheelEvent("wheel", {
            clientX: x,
            clientY: y,
            deltaY,
            cancelable: true,
          }),
        );
        frame(w, see);
      }
    else
      for (const [type, to] of [
        ["pointerdown", x],
        ["pointermove", x + by],
        ["pointerup", x + by],
        ["pointerleave", x],
      ] as const)
        send(w, type, to, y);
    const moved = `${pv.config().fRange}` !== `${fRange}`;
    frame(w, see);
    const [a, b] = pv.xd!,
      now = wide([a, b]),
      had = wide(was),
      low = a <= first + 1e-6 * first,
      high = b >= last - 1e-6 * last,
      says = [
        how,
        by,
        "of",
        v,
        "at",
        at,
        "took",
        was,
        "to",
        [a, b],
        "of",
        first,
        last,
      ];
    if (how !== "all") must(moved === (`${[a, b]}` !== `${was}`), ...says);
    must(a > first - 1e-6 * last && b < last + 1e-6 * last, ...says);
    see(
      how === "all"
        ? "every frequency"
        : !moved
          ? "nowhere to go"
          : how === "wheel"
            ? "zoomed by the wheel"
            : "dragged along x",
    );
    if (how === "drag")
      must(
        Math.abs(pv.pxOf(v)! - x - by) < 0.01 || (by > 0 ? low : high),
        ...says,
      );
    else {
      // Zoomed out to its first or its last, it is at that one, to the bit.
      must(
        (!low || a === first) &&
          (!high || b === last) &&
          (how === "wheel" || (low && high)),
        ...says,
      );
      if (how === "wheel")
        must(
          (Math.abs(pv.pxOf(v)! - x) < 0.01 || low || high) &&
            (moved
              ? (now - had) * by > 0 && now > 0.0099
              : by > 0
                ? had > 1 - 1e-6
                : had < (by < -60 ? 0.045 : 0.011)),
          ...says,
        );
    }
    if (!moved) return;
    host.history.back();
    must(
      `${pv.config().fRange}` === `${fRange}`,
      "Back from",
      ...says,
      "gave",
      pv.config().fRange,
      "not",
      fRange,
    );
    host.history.forward();
  },
);

// Y fitted, or given a range, has it at once and at the next frame: fitted, each axis has room for all it showed and goes on fitting itself; given one, it reads so. Back takes it back.
const bounds = step(
  1,
  "bounds",
  fc.record({
    does: fc.constantFrom("fitY", "fitYAxis", "yRange"),
    nth: fc.nat(),
  }),
  (w, { does, nth }, see) => {
    const { pv, host } = w,
      { key } = pv.yAxes[nth % pv.yAxes.length],
      was = byHand(pv),
      reads = () =>
        pv.yAxes.map((a) => pv.yBounds(a.key)?.map((v) => +v.toPrecision(9)));
    host.commands.run(does, {
      on: w.id,
      from: "menu",
      how: does === "yRange" ? { key, lo: 0.5, hi: 5 } : key,
    });
    const now = reads();
    frame(w, see);
    see(does === "yRange" ? "y given" : "y fitted");
    must(
      now.every((r) => r) && `${reads()}` === `${now}`,
      does,
      key,
      "gave",
      now,
      "and then",
      reads(),
    );
    for (const [i, a] of pv.yAxes.entries())
      if (does === "fitY" || a.key === key)
        must(
          does === "yRange" ? `${now[i]}` === "0.5,5" : pv.y.get(a.key)!.auto,
          does,
          "left",
          a.key,
          "at",
          now[i],
        );
    if (byHand(pv) === was) return;
    host.history.back();
    must(byHand(pv) === was, "Back from", does, "left", byHand(pv), "not", was);
    host.history.forward();
  },
);

const undo = step(1, "undo", fc.constant(null), (w, _, see) => {
  const was = w.now.past.pop();
  if (was === undefined) return;
  w.history.undo();
  see("undone");
  must(plotsOf(w) === was, "undo gives", plotsOf(w), "not", was);
  // Undo keeps the stretch shown, which is of the kind it was: all of it is shown.
  w.ws.setView(w.id, { fRange: null });
});

/** Runs to what a random one seldom comes to: numbers with ticks between them, one 1 px too near a header, lanes too short for any, a target held against a nearer one, a readout as tall as its plot, a tag at the plot's edge dragged onto the other cursor, a line at the edge pressed beside the plot, room for one tab below a header, a tick 3 px off by a cursor 1 px off, the foot of a spectrum's peak, which is no peak, ticks with no number, Shift let go outside the window, Y1 taken to where X1 reads and X1 to a crest 1 px further than a tick, two tags 2 px apart, a readout with room only below and aside of tags, peaks past the view's edge, a zoom to X1 and X2 either way round, at one place and with one alone, each lane of three scaled and then fitted, tags and a readout that change places, one axis's Y cursors cleared of three axes', a cursor let go beside the plot, the pointer on an axis of three signals, no room for a label, and every way a spectrum's frequencies move and stop. */
const EXAMPLES = [
  [
    shape.of({
      of: {
        mode: "stacked",
        signals: 2,
        box: { x: 0, y: 0, w: 900, h: 120 },
        range: { m: -1, n: 4, e: 0 },
      },
      by: 0,
    }),
  ],
  [
    shape.of({ of: { signals: 2 }, by: 0 }),
    ...[0, 1, 2].map((pick) =>
      drag.of({
        on: 0,
        u: 0.5,
        v: 0.5,
        shift: true,
        path: [{ t: "between", from: "data", pick, f: 0.55 }],
        back: false,
      }),
    ),
  ],
  [
    shape.of({
      of: {
        floating: true,
        box: { x: 0, y: 0, w: 900, h: 154 },
        range: { m: 0, n: 5, e: 0 },
      },
      by: 0,
    }),
    place.of({ x: { a: 0.505, b: 0.5 }, y: { a: null, b: null } }),
  ],
  [
    shape.of({
      of: { mode: "stacked", signals: 8, box: { x: 0, y: 0, w: 900, h: 100 } },
      by: 0,
    }),
    place.of({ x: { a: 0.1, b: null }, y: { a: null, b: null } }),
  ],
  [
    place.of({ x: { a: -0.3, b: 0.5 }, y: { a: null, b: null } }),
    drag.of({
      on: 1,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [{ t: "near", from: "cursor", pick: 0, dx: 2, dy: 0 }],
      back: false,
    }),
  ],
  [
    place.of({ x: { a: 0.001, b: null }, y: { a: null, b: null } }),
    drag.of({ on: 0, u: 0.1, v: 0.5, shift: false, path: [], back: false }),
  ],
  [
    shape.of({
      of: {
        mode: "stacked",
        signals: 2,
        floating: true,
        box: { x: 0, y: 0, w: 900, h: 130 },
      },
      by: 0,
    }),
  ],
  [
    shape.of({ of: { range: { m: 0, n: 5, e: 0 } }, by: 0 }),
    place.of({ x: { a: null, b: null }, y: { a: 0.5, b: 0.2086 } }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [1, 2, 3, 4].map((pick) => ({
        t: "near",
        from: "tick",
        pick,
        dx: -3,
        dy: 90,
      })),
      back: false,
    }),
  ],
  [
    shape.of({ of: { kind: "spectrum", shown: { from: 5, w: 60 } }, by: 0 }),
    place.of({ x: { a: 0.5, b: null }, y: { a: null, b: null } }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [
        { t: "near", from: "data", pick: 1, dx: 0, dy: 360 },
        ...Array.from({ length: 6 }, () => ({
          t: "by" as const,
          dx: -4,
          dy: 0,
        })),
      ],
      back: false,
    }),
  ],
  [
    shape.of({
      of: {
        mode: "stacked",
        signals: 2,
        box: { x: 0, y: 0, w: 900, h: 120 },
        range: { m: -1, n: 4, e: 0 },
      },
      by: 0,
    }),
    place.of({ x: { a: null, b: null }, y: { a: 0.5, b: null } }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [1, 2, 3].map((pick) => ({
        t: "near",
        from: "tick",
        pick,
        dx: 1,
        dy: 30,
      })),
      back: false,
    }),
  ],
  [
    place.of({ x: { a: 0.3, b: 0.57 }, y: { a: null, b: null } }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: false,
      path: [
        { t: "near", from: "cursor", pick: 0, dx: 2, dy: 0 },
        { t: "shift", heard: true },
        { t: "shift", heard: false },
        { t: "by", dx: 0, dy: 1 },
        { t: "shift", heard: true },
        { t: "shift", heard: true },
      ],
      back: false,
    }),
  ],
  [
    place.of({ x: { a: 0.401, b: null }, y: { a: 0.5, b: null } }),
    drag.of({
      on: 1,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [{ t: "near", from: "data", pick: 0, dx: 1, dy: 20 }],
      back: false,
    }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: true,
      path: [{ t: "near", from: "data", pick: 1, dx: -5, dy: 0 }],
      back: false,
    }),
  ],
  [place.of({ x: { a: 0.5, b: 0.5282 }, y: { a: null, b: null } })],
  [
    shape.of({
      of: {
        mode: "independent",
        signals: 8,
        right: [2, 3],
        box: { x: 0, y: 0, w: 700, h: 600 },
      },
      by: 0,
    }),
    place.of({ x: { a: 0.3, b: 0.7 }, y: { a: 0.8, b: null } }),
  ],
  Array.from({ length: 5 }, () => peak.of("peakRight")),
  ...[
    [0.2, 0.7],
    [0.7, 0.2],
    [0.5, 0.5],
    [0.5, null],
  ].map(([a, b]) => [
    place.of({ x: { a, b }, y: { a: null, b: null } }),
    zoom.of(null),
  ]),
  [
    shape.of({ of: { mode: "stacked", signals: 3 }, by: 0 }),
    ...[0.1, 0.5, 0.9].map((f) => scale.of({ over: "plot", f, dy: 100 })),
    scale.of({ over: "axis", f: 0.98, dy: -100 }),
    bounds.of({ does: "fitY", nth: 0 }),
  ],
  [shape.of({ of: { signals: 3 }, by: 0 }), hover.of({ on: 2, dx: 0, dy: 0 })],
  [
    shape.of({ of: { mode: "independent", signals: 3 }, by: 0 }),
    place.of({ x: { a: 0.2, b: 0.8 }, y: { a: 0.2, b: null } }),
    command.of({ does: "clearYCursors", nth: 1, every: false }),
  ],
  [
    place.of({ x: { a: 0.5, b: null }, y: { a: null, b: null } }),
    drag.of({
      on: 0,
      u: 0.5,
      v: 0.5,
      shift: false,
      path: [{ t: "by", dx: 2000, dy: 0 }],
      back: false,
    }),
  ],
  [
    shape.of({
      of: {
        mode: "stacked",
        signals: 4,
        label: "name",
        box: { x: 0, y: 0, w: 900, h: 200 },
      },
      by: 0,
    }),
  ],
  ...[true, false].map((linear) => [
    shape.of({ of: { kind: "spectrum", linear }, by: 0 }),
    ...(["addXCursors", "clearXCursors"] as const).map((does) =>
      command.of({ does, nth: 0, every: false }),
    ),
    ...(
      [
        ["all", 60],
        ["drag", 60],
        ["wheel", 60],
        ["wheel", -60],
        ["drag", -2000],
        ["drag", 2000],
        ["wheel", -2000],
        ["drag", 60],
        ["wheel", -2000],
        ["wheel", -60],
        ["wheel", 2000],
        ["wheel", 2000],
      ] as const
    ).map(([how, by]) => stretch.of({ how, at: 0.6, by })),
    bounds.of({ does: "yRange", nth: 0 }),
    ...[!linear, linear].map((to) => shape.of({ of: { linear: to }, by: 0 })),
  ]),
  [
    shape.of({ of: { kind: "spectrum", shown: { from: 20, w: 20 } }, by: 0 }),
    peak.of("peakRight"),
    peak.of("peakRight"),
  ],
  [
    place.of({ x: { a: 0.5, b: 0.5 }, y: { a: 0.5, b: null } }),
    ...[-75, -35, 0].map((from) =>
      sweep.of({ kind: "x", name: "a", dir: 1, past: "other", from }),
    ),
    sweep.of({ kind: "x", name: "b", dir: -1, past: "readout", from: -20 }),
    sweep.of({ kind: "y", name: "a", dir: -1, past: "readout", from: -20 }),
  ],
];

it("the cursors of a plot, whatever is done with them, show where they are, go where they are dragged and cover nothing", () => {
  const met = new Set<string>(),
    see: See = (what) => met.add(what);
  fc.assert(
    fc.property(
      fc.array(
        fc.oneof(
          shape,
          place,
          hover,
          drag,
          sweep,
          peak,
          zoom,
          scale,
          command,
          stretch,
          bounds,
          undo,
        ),
        { minLength: 3, maxLength: 10 },
      ),
      (steps) => {
        const w = open();
        try {
          for (const pv of [...w.others, w.pv]) pv.draw(clock.now());
          settle(w, see);
          for (const play of steps) {
            const before = plotsOf(w),
              n = w.history.undos.length;
            play(w, see);
            if (w.history.undos.length > n) w.now.past.push(before);
            settle(w, see);
          }
        } finally {
          w.pv.letGo();
          w.time.end();
        }
      },
    ),
    { examples: EXAMPLES.map((run) => [run]) },
  );
  allMet(CASES, met);
});
