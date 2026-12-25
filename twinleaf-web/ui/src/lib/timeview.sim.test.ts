// What stretch of time each plot shows, and how it gets there (round 2, View
// history #1 to #3 and #5 to #7, round 1 #29): random runs of what a person,
// the hub and time do to a page of plots, with laws that hold of what shows.
// The page is a real Page with its PlotHost and a PlotView for each plot of
// its open tab, on the virtual clock, over a canvas that draws nothing. The
// hub is a stand-in that holds its History setting and a little more of each
// signal, and everything since the first pause while a plot is paused.
// `World.look` holds the laws of every frame drawn; `gesture`, `again` and
// the steps those of before and after. The test fails when a step or a law
// never came up. The page's own controls are tests/timeview.test.js's.
import { flushSync } from "svelte";
import { beforeAll, it, vi } from "vitest";
import fc from "fast-check";
import { message, reply, trace } from "../../tests/fixtures/hub.js";
import * as clock from "./clock.ts";
import { Colors } from "./colors.svelte.ts";
import { cursorPeers } from "./commands.ts";
import { DRAG_START } from "./constants.ts";
import { xOf, yOf } from "./cursors.ts";
import { Favorites } from "./favorites.svelte.ts";
import { GONE, History, IDLE_MS } from "./history.svelte.ts";
import { Hub } from "./hub.svelte.ts";
import { presets } from "./layout.ts";
import { machine } from "./machine.ts";
import { Page } from "./page.svelte.ts";
import { PlotView } from "./plot.ts";
import { PlotHost } from "./plothost.ts";
import { api } from "./protocol.ts";
import { chip, loadTabs, makeTab, newPlot, saveTabs, yLogOf } from "./tabs.ts";
import { toast } from "./toast.svelte.ts";
import { Views } from "./views.ts";
import { LADDERS, NOTCH_PX } from "./wheelzoom.ts";
import { WINDOW_LIMITS } from "./window.ts";
import { Workspace } from "./workspace.svelte.ts";
import type { Pair } from "./cursors.ts";
import type { Step as Steps } from "./machine.ts";
import type { ViewState } from "./plot.ts";

/** A canvas's context, 2D or WebGL, that draws nothing: text has a width, a constant is its own name, and any other member does nothing. */
const inert: Record<string | symbol, unknown> = {
  measureText: (text: string) => ({ width: 6 * text.length }),
  getImageData: () => ({ data: [0, 0, 0, 255] }),
  createLinearGradient: () => ({ addColorStop() {} }),
  getShaderParameter: () => true,
  getProgramParameter: () => true,
};
const context = new Proxy(inert, {
  get: (own, k) =>
    (own[k] ??= /^[A-Z][A-Z_]+$/.test(String(k)) ? k : () => null),
});
let notices: string[] = [];
beforeAll(() => {
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(
    context as never,
  );
  // Every token of the theme has a value, so plots read them once.
  vi.spyOn(window, "getComputedStyle").mockReturnValue({
    getPropertyValue: (name: string) => name,
  } as never);
  vi.stubGlobal("devicePixelRatio", 1.5);
  vi.spyOn(toast, "warning").mockImplementation((text) => notices.push(text));
});

/** The signals, the second of which the hub began to hold a little later than the first. */
const SIGNALS = ["wave.a", "wave.b"],
  LATER = 4;
/** The samples a second of each signal, and the seconds each level of the page's own points keeps, each a quarter as fine as the one before it. */
const RATE = 16,
  LEVELS = [60, 240, Infinity];
/** What the hub holds past its History setting, in seconds, and how far past it the page's coarsest points reach, as a share of it. */
const HEADROOM = 2,
  COARSE_REACH = 0.25;
/** How far a live view trails the newest sample, in seconds, and how often the hub says what it holds, in ms. */
const DELAY = 0.15,
  SAID_MS = 1000;
/** The frequencies of every spectrum's first and last bins, in Hz. */
const FREQUENCIES = [1, 50];

/** What a plot shows: its kind, its view, less where a live one's edge was, with a spectrum's frequencies, and its X and Y cursors over time. */
interface Shot {
  kind: string;
  view: Partial<ViewState>;
  x: Pair;
  y: Pair;
}
const text = (v: unknown) => JSON.stringify(v);
/** What holds of the page, as a person sees it. */
const LAWS = {
  held: "The hub holds its history just while a time plot of any tab is paused",
  toolbarLive:
    "The toolbar says Live just while every time plot of the tab follows live",
  toolbarSpan:
    "The toolbar reads the window as the first plot it acts on shows it",
  ends: "A live plot ends at the newest samples, less the delay",
  spans: "A live plot shows its window, or all that is held while that is less",
  steady:
    "A plot starts on a whole device px of its time, so a live one scrolls by whole ones and does not flicker",
  liveX: "A plot that follows live has no time X cursors",
  blank: "No plot is blank where there are samples",
  fine: "A paused plot at rest is drawn from every sample the hub holds, or a point every other px",
  yHolds: "A y range that fits itself holds all that shows",
  yComesIn:
    "A y range that fits itself comes in once what shows has long been smaller",
  reads:
    "A paused plot reads, at two points a px, all that the hub holds, and else what it shows and as much either side",
  once: "All that the hub holds is read as a plot pauses, and no more as it moves",
  freed: "A plot that follows live keeps nothing of what it read",
  still:
    "Time, the hub and the other plots move no paused plot, and change no window",
  within: "A plot moved paused stays within what is held and what had come",
  step: "Back and Forward can be pressed just when they change what shows",
  noStep: "What moves no plot is no step for Back",
  again: "What is shown again is just as it was",
  gone: "What is shown again after the hub dropped its start begins at the oldest held, with a notice; past a History lowered since, where it did or as far back as that",
  quiet: "No notice says that a moment is gone while none is",
  others:
    "Back, Forward, an undo and a redo of a gesture leave every other plot",
  hover:
    "Every time plot marks the time under the pointer on one that shows it, and a spectrum only its own frequency",

  undo: "Undo puts back the kind and the cursors of every plot",
  placed:
    "Add X cursors and Add Y cursors each place their own pair, on a plot paused for X and as it shows for Y, and Clear takes both",
  streams:
    "A plot that follows live goes on as the wheel turns out, or turns over its x axis",
  oneWay:
    "The wheel only widens a plot as it turns out, and only narrows it as it turns in",
  notch:
    "The wheel goes a span on for a notch alone, and at least as many as its notches in quick succession, keeping what it turned short of one until it turns the other way",
  rests: "The ease of the wheel is over within a second",
  ladder: "The wheel rests on a span that reads well, or as wide as there is",
  about:
    "The wheel zooms a paused plot about the time under the pointer, as far as there is history, and a spectrum about the frequency",
  stops:
    "A press and Back each end the ease where it is, Back at what showed before it",
  y: "The wheel over a y axis, or with Shift, scales y at once about the value under the pointer, and leaves the times",
  drag: "A drag carries the times of every plot selected with it, or the frequencies, with the pointer, from where it was pressed, as far as there are any, and a slip carries nothing",
  cursor:
    "A drag from an X cursor’s line carries the cursor, to one time on every plot selected with it, and no paused plot; held still, it does nothing",
  arrows:
    "The arrows show a paused plot earlier and later, narrower and wider, as far as there is history",
  follows:
    "End, a double-click and the toolbar follow live back at the window each plot had",
  space:
    "Space pauses the plots as they show, or plays them all on at the span they show",
  fitY: "Y fits every y axis to what shows",
  loadsLive: "A plot that followed live loads live",
  loadsPaused:
    "A time plot kept paused loads paused as it was, and stays so while the hub holds what it shows",
  loadsGone:
    "It follows live at its window, its X cursors gone, once the hub says it does not",
  loadNoStep: "Loading is no step",
};
const { law, step, any, take, allMet } = machine<
  World,
  keyof typeof LAWS,
  [then: "back" | "undo"]
>(LAWS);
type Step = Steps<World, ["back" | "undo"]>;

/** Tab A, a time plot of each signal, one of both and a spectrum, and tab B, a time plot, on a hub that has held samples for `age` seconds and keeps `history` of each signal. */
class World {
  time = clock.virtual();
  /** Device time less page time, in seconds. */
  zero = 5000;
  /** The times of the samples, of every signal alike; of each, the index of the first there was and of the oldest the hub holds. */
  samples: number[] = [];
  began: number[] = [];
  held: number[] = [];
  /** When the hub was first told to hold what the paused plots show, or null. */
  since: number | null = null;
  /** The oldest times it last said it holds, by signal, and when, in page time. */
  said: number[] = [];
  saidAt = -Infinity;
  /** The size of the signals from each time on, the newest last. */
  sizes: [from: number, size: number][] = [[-Infinity, 1]];
  /** The hub's History setting, in seconds, and how long it takes to answer a read, in ms. */
  history: number;
  delay: number;
  /** The reads asked for since the page opened, each of signal `id`, and whether it is longer than any plot's of what it shows. */
  asked: { id: number; t0: number; t1: number; long: boolean }[] = [];
  /** The plots that waited for a read as they were drawn last. */
  waiting = new Set<string>();
  /** The History setting under which each plot paused, by plot id and the time it paused at, and whether the setting has been lowered. */
  pausedUnder = new Map<string, number>();
  lowered = false;
  /** The px the wheel has turned one way over each plot short of a step. */
  owed = new WeakMap<PlotView, number>();
  /** The plot the pointer is over, at what clientX, and where each plot drew a line up and down under a pointer. */
  pointed: { id: string; x: number } | null = null;
  marked = new WeakMap<PlotView, number[]>();
  declare hub: Hub;
  declare ws: Workspace;
  declare edits: History;
  declare host: PlotHost;
  declare page: Page;
  declare leave: () => void;

  constructor({ history, age, delay }: Start) {
    notices = [];
    this.history = history;
    this.delay = delay;
    this.sample(
      this.now() - Math.min(age, history * (1 + COARSE_REACH) + HEADROOM),
    );
    this.held = [
      ...(this.began = SIGNALS.map(
        (_, i) => i * Math.floor(Math.min(LATER, age / 2) * RATE),
      )),
    ];
    this.drop();
    const plots = [
        newPlot("time", "overlay", [SIGNALS[1]]),
        newPlot("time", "overlay", SIGNALS),
        newPlot("spectrum", "overlay", [SIGNALS[0]]),
      ],
      other = newPlot("time", "overlay", SIGNALS);
    const tabs = [plots, [other]].map((of, i) =>
      makeTab("AB"[i], {
        plots: Object.fromEntries(of.map((p) => [p.id, p])),
        layout: presets.grid(of.map((p) => p.id)),
      }),
    );
    saveTabs(localStorage, tabs, tabs[0].id);
    vi.spyOn(api, "window").mockImplementation(
      ({ id, t0, t1, width, signal }) =>
        this.answer(id, t0, t1, width, signal!),
    );
    this.open();
    this.say();
  }

  /** Device time now. */
  now() {
    return clock.now() / 1000 + this.zero;
  }

  /** Opens the page on what its storage keeps, on a hub that sends it the points it draws live, and says what it holds only later. */
  open() {
    const hub = (this.hub = new Hub());
    this.asked = [];
    this.pointed = null;
    hub.text(message("hub", { id: "test", seq: 0 }));
    SIGNALS.forEach((key, id) =>
      hub.text(
        trace({
          id,
          name: key,
          stream: key.split(".")[0],
          column: key.split(".")[1],
          rate: RATE,
          epoch: "zero",
        }),
      ),
    );
    this.configure();
    this.send(0);
    const f = Float32Array.from({ length: FREQUENCIES[1] }, (_, i) => i + 1);
    hub.session.apply({
      kind: "spectra",
      seq: 0,
      spectra: SIGNALS.map((_, id) => ({
        id,
        f,
        a: f.map((v) => 1 / v),
        floor: 0.02,
      })),
    });
    hub.session.tick(clock.now());
    const ws = (this.ws = new Workspace(loadTabs(localStorage))),
      edits = (this.edits = new History(ws, new Favorites(null))),
      views = new Views(hub);
    const host = (this.host = new PlotHost({
      hub,
      ws,
      history: edits,
      views,
      colors: new Colors(null),
    }));
    this.page = new Page({
      hub,
      ws,
      history: edits,
      views,
      plots: host,
      storage: localStorage,
    });
    const end = [
      host.surface(document.createElement("canvas")),
      this.page.start(),
      () => host.registry.forEach((pv) => pv.letGo()),
      () => hub.close(),
    ];
    this.leave = () => end.forEach((fn) => fn());
    this.draw();
  }

  /** Mounts plot `id` of the open tab, as its card does (PlotCard.svelte). */
  mount(id: string) {
    const { host, ws, hub } = this,
      body = document.createElement("div"),
      overlay = body.appendChild(document.createElement("canvas"));
    body.getBoundingClientRect = () =>
      ({ left: 0, top: 0, width: 600, height: 400 }) as DOMRect;
    body.checkVisibility = () => ws.shows(id);
    overlay.setPointerCapture = () => {};
    let stroke: unknown,
      from = 0;
    const lines: number[] = [],
      recorder = new Proxy(context, {
        get: (own, k) =>
          k === "clearRect"
            ? () => (lines.length = 0)
            : k === "moveTo"
              ? (x: number) => (from = x)
              : k === "lineTo"
                ? (x: number) =>
                    stroke === "--plot-crosshair" && x === from && lines.push(x)
                : own[k as string],
        set: (own, k, v) => {
          k === "strokeStyle" && (stroke = v);
          own[k as string] = v;
          return true;
        },
      });
    overlay.getContext = (() => recorder) as never;
    const pv = new PlotView({
      body,
      overlay,
      hub,
      view: host.view(id),
      colors: host.colors,
      plotId: id,
      renderer: host.renderer!,
      hoverTime: host.hover,
      steps: host.history,
      cursors: host.cursors,
      onFollow: () => host.commands.run("follow", { on: id, from: "button" }),
      targets: () => host.targets(id).map((p) => host.view(p)),
      cursorTargets: (key) =>
        cursorPeers(
          host.pv(id)!,
          host.targets(id).map((p) => host.pv(p)!),
          key,
        ),
      onFrequencies: (lo, hi) => host.setView(id, { fRange: [lo, hi] }),
      config: () => {
        const plot = ws.plots[id];
        return {
          kind: plot.kind,
          captures: false,
          mode: plot.mode,
          sides: plot.axisSides,
          keys: plot.items.map((i) => i.key),
          floorsHidden: [],
          xLog: true,
          yLog: yLogOf(plot),
          fRange: plot.fRange ?? null,
          shots: plot.shots,
          shotCount: plot.shotCount,
          yFormat: null,
          xFormat: null,
          grid: true,
          xTime: null,
          readoutAt: null,
        };
      },
    });
    host.registry.add(pv);
    this.marked.set(pv, lines);
  }

  /** Draws the plots of the open tab, as App's loop does, those gone let go of and those new mounted. */
  draw() {
    flushSync();
    const { host, ws } = this;
    for (const pv of host.registry)
      if (!ws.plots[pv.plotId]) {
        pv.remove();
        host.registry.delete(pv);
      }
    for (const id of Object.keys(ws.plots)) if (!host.pv(id)) this.mount(id);
    // The browser says the pointer left a plot that is hidden.
    if (this.pointed && !ws.shows(this.pointed.id)) this.leaveAll();
    this.waiting = new Set(
      Object.keys(ws.plots).filter((id) => this.hub.session.reading(id)),
    );
    host.draw(clock.now());
  }

  /** Lets go of what the hub holds no longer. */
  drop() {
    const from = (this.since ?? this.now()) - this.history - HEADROOM;
    for (const id of this.held.keys())
      while (this.samples[this.held[id]] < from) this.held[id]++;
  }
  /** The oldest time the hub holds of each signal. */
  get oldest() {
    return this.held.map((i) => this.samples[i]);
  }
  configure() {
    this.hub.text(
      message("config", {
        pps: RATE,
        levels: LEVELS.map((s) =>
          Math.min(s, this.history * (1 + COARSE_REACH)),
        ),
      }),
    );
  }
  /** Says what the hub holds. */
  say() {
    this.saidAt = clock.now();
    this.said = this.oldest;
    this.hub.text(
      message("memory", {
        max_age: this.history,
        oldest: { ...this.said },
        held: null,
        paused: null,
      }),
    );
  }

  /** Samples the signals from device time `from` on, up to now; returns how many it had before. */
  sample(from = this.samples.at(-1)!) {
    const now = this.now(),
      had = this.samples.length;
    for (let left = Math.floor((now - from) * RATE); left > 0; left--)
      this.samples.push(now - (left - 1) / RATE);
    return had;
  }
  /** Signal `id` at the times `xs`. */
  points(id: number, xs: number[]) {
    return {
      x: Float64Array.from(xs),
      y: Float32Array.from(
        xs,
        (x) =>
          this.sizes.findLast(([from]) => from <= x)![1] * Math.sin(x / 3 + id),
      ),
    };
  }
  /** The times of the samples of signal `id` held in [t0, t1]. */
  rows(id: number, t0: number, t1: number) {
    return this.samples.slice(this.held[id]).filter((t) => t >= t0 && t <= t1);
  }
  /** Sends the samples from the `first` on, at each level. */
  send(first: number) {
    const chunks = SIGNALS.flatMap((_, id) =>
      LEVELS.map((_, level) => {
        const from = this.now() - this.hub.session.levels[level];
        const { x, y } = this.points(
          id,
          this.samples
            .slice(Math.max(first, this.began[id]))
            .filter((t, i) => t >= from && i % 4 ** level === 0),
        );
        return { id, level, brk: false, xs: x, ys: y };
      }),
    );
    this.hub.session.apply({ kind: "points", seq: 0, chunks });
  }
  /** Answers a read of the hub's history (twinleaf-web/src/history.rs). */
  async answer(
    id: number,
    t0: number,
    t1: number,
    width: number,
    signal: AbortSignal,
  ) {
    const paused = this.ws
        .allPlotIds()
        .map((p) => this.host.view(p))
        .filter((v) => !v.live),
      long = !paused.some((v) => t1 - t0 <= 3 * v.span + 1e-6);
    this.asked.push({ id, t0, t1, long });
    law(
      "reads",
      width <= 2 * innerWidth &&
        (!long || paused.some((v) => v.pausedAt === t1)),
      { width, t0, t1 },
    );
    if (this.delay)
      await new Promise<void>((done) => {
        clock.after(this.delay, done);
        return signal.addEventListener("abort", () => done());
      });
    if (signal.aborted) throw signal.reason;
    const rows = this.rows(id, t0, t1),
      ratio = Math.max(1, Math.ceil(rows.length / width));
    return reply("window", {
      t0,
      t1,
      ratio,
      chunks: rows.length
        ? [
            this.points(
              id,
              rows.filter((_, i) => i % ratio === 0),
            ),
          ]
        : [],
    });
  }

  /** A frame `ms` after the last: what the page's clock runs, the samples since, what the hub drops and says, and the plots drawn. */
  async frame(ms = clock.FRAME_MS) {
    this.since = this.hub.holding ? (this.since ?? this.now()) : null;
    this.time.advance(ms - clock.FRAME_MS);
    this.time.nextFrame();
    this.send(this.sample());
    this.drop();
    if (clock.now() - this.saidAt >= SAID_MS) this.say();
    this.hub.session.tick(clock.now());
    this.draw();
    for (let i = 0; i < 20; i++) await Promise.resolve();
    this.look();
    this.page.readWindow();
    const drawn = this.drawn(),
      pv = this.page.selection
        .pageTargets("view")
        .map((id) => drawn.find((pv) => pv.plotId === id))
        .find((pv) => pv);
    if (pv?.view.live && pv.view.span === pv.view.window)
      law(
        "toolbarSpan",
        Math.abs(this.page.span - pv.drawn!.x1 + pv.drawn!.x0) < 1e-6,
        this.page.span,
      );
  }
  /** Lets `ms` pass, in frames far apart when it is long, running `each` after each. */
  async pass(ms: number, each = () => {}) {
    const n = Math.min(8, Math.ceil(ms / clock.FRAME_MS));
    for (let i = 0; i < n; i++) {
      await this.frame(ms / n);
      each();
    }
  }
  /** Lets every plot's wheel ease to rest, running `each` after each frame. */
  async eased(each = () => {}) {
    const easing = () =>
      [...this.host.registry].some((pv) => pv.timeZoom?.eases.size);
    for (let i = 0; easing() && i < 20; i++) {
      await this.frame(50);
      each();
    }
    law("rests", !easing());
  }
  /** Lets the wheel's ease rest and every reply land, and holds each paused plot to be drawn as finely as it can be. */
  async rest() {
    await this.eased();
    // A read goes in the frame after the one before it lands, at once or by the next frame, and what it brings is drawn in the frame after that.
    for (let i = this.delay ? 0 : 2; i < 5; i++)
      await this.frame(clock.FRAME_MS + this.delay);
    for (const pv of this.drawn()) {
      if (this.host.view(pv.plotId).live) continue;
      // Where a view starts at the oldest sample held, the page's own coarser points, which reach past it, may span a px more and be drawn in its place.
      law(
        "fine",
        pv.drawn!.x0 < Math.max(...this.oldest)
          ? null
          : this.lines(pv).every(
              ({ points, rows }) =>
                points >= Math.min(rows(), pv.geo!.plot.w / 2),
            ),
        pv.drawn,
      );
    }
  }

  /** What time plot `pv` drew of each of its signals: how many points, and how many samples the hub holds there. */
  lines({ drawn }: PlotView) {
    return drawn!.plans.flatMap((p) =>
      p.s
        ? []
        : [
            {
              points: p.a1 - p.a0,
              rows: () => this.rows(p.t.meta.id, drawn!.x0, drawn!.x1).length,
            },
          ],
    );
  }
  /** The time plots drawn. */
  drawn() {
    return [...this.host.registry].filter(
      (pv) =>
        this.ws.shows(pv.plotId) && this.ws.plots[pv.plotId].kind === "time",
    );
  }
  /** The oldest time the hub says it holds of plot `id`'s signals. */
  oldestSaid(id: string) {
    const plot = this.ws.tabs
      .flatMap((t) => Object.values(t.plots))
      .find((p) => p.id === id)!;
    return Math.min(
      ...plot.items.map((i) => this.said[SIGNALS.indexOf(i.key)]),
    );
  }
  /** [oldest, newest] of what plot `id` can show: what the hub says it holds, no longer than History, up to now, less the delay, or up to its pause, at `pausedAt`. */
  limits(id: string, pausedAt = this.host.view(id).pausedAt): [number, number] {
    const newest = pausedAt ?? this.hub.now(clock.now()) - DELAY;
    return [
      Math.max(
        this.oldestSaid(id),
        newest -
          Math.min(
            this.history,
            this.pausedUnder.get(`${id} ${pausedAt}`) ?? Infinity,
          ),
      ),
      newest,
    ];
  }
  /** What plot `id` shows across it, and the least and the most it can: times, or the logs of frequencies. */
  across(id: string): [number, number][] {
    const { kind, fRange } = this.ws.plots[id],
      log = ([a, b]: readonly number[]): [number, number] => [
        Math.log(a),
        Math.log(b),
      ];
    return kind === "time"
      ? [this.host.view(id).range(this.hub.now(clock.now())), this.limits(id)]
      : [log(fRange ?? FREQUENCIES), log(FREQUENCIES)];
  }
  /** What each plot of the open tab shows. */
  shots() {
    return new Map(
      Object.values(this.ws.plots).map((p): [string, Shot] => {
        const { live, window, span, right, pausedAt, yRanges } = this.host
          .view(p.id)
          .state();
        return [
          p.id,
          {
            kind: p.kind,
            view: {
              live,
              window,
              span,
              yRanges,
              ...(!live && { right, pausedAt }),
              ...(p.fRange && { fRange: p.fRange }),
            },
            x: { ...xOf(p.cursors, "time") },
            y: { ...yOf(p.cursors, "time", "shared") },
          },
        ];
      }),
    );
  }

  /** Holds the laws of what shows now. */
  look() {
    const time = this.ws.timeIds().map((id) => this.host.view(id)),
      said = !!this.hub.session.memory;
    law(
      "held",
      this.hub.holding ===
        this.ws.tabs.some((t) =>
          Object.values(t.plots).some(
            (p) => p.kind === "time" && !this.host.view(p.id).live,
          ),
        ),
    );
    law("toolbarLive", this.page.live === time.every((v) => v.live));
    for (const pv of this.drawn()) {
      const id = pv.plotId,
        v = this.host.view(id),
        { x0, x1 } = pv.drawn!,
        px = (x1 - x0) / 400,
        [oldest, newest] = this.limits(id),
        y = pv.y.get("shared")!,
        of = { id, x0, x1, px, oldest, newest, live: v.live, span: v.span };
      law(
        "ends",
        v.live
          ? Math.abs(x1 - newest) <= px &&
              Math.abs(newest + DELAY - this.now()) < 1.01 / RATE
          : null,
        of,
      );
      law(
        "spans",
        v.live && said
          ? Math.abs(
              x1 -
                x0 -
                Math.max(WINDOW_LIMITS[0], Math.min(v.span, newest - oldest)),
            ) <= px
          : null,
        of,
      );
      const at =
        (x0 / (x1 - x0)) * Math.round(pv.geo!.plot.w * devicePixelRatio);
      law("steady", x1 - x0 < 1 ? null : Math.abs(at - Math.round(at)) < 1e-4, {
        ...of,
        at,
      });
      law(
        "blank",
        this.waiting.has(id)
          ? null
          : this.lines(pv).every(
              ({ points, rows }) => points >= 2 || points >= rows(),
            ),
        of,
      );
      law(
        "yHolds",
        y.auto
          ? pv
              .extents!.get("shared")!
              .every(
                (e, i) =>
                  !isFinite(e) || (i ? e <= y.range![1] : e >= y.range![0]),
              )
          : null,
        y.range,
      );
      law("freed", v.live ? !this.hub.session.windows.has(id) : null, id);
      law(
        "liveX",
        v.live
          ? text(xOf(this.ws.plots[id].cursors, "time")) ===
              text({ a: null, b: null })
          : null,
      );
    }
  }

  /**
   * Holds plot `id` to show again what `was` it showed, to the bit, or what is
   * still held of it, and says whether some is gone. A fault the runs step
   * around: a view wider than a lowered History ends at the newest samples
   * each time it is shown again, a little wider, with the notice.
   */
  again(id: string, was: Shot) {
    const now = this.shots().get(id)!,
      [oldest, newest] = this.limits(id, was.view.pausedAt),
      { live, span = 0, right = 0 } = was.view,
      from = now.view.right! - now.view.span!;
    const gone =
        now.kind === "time" &&
        !live &&
        (right - span < oldest - 1e-9 || right > newest + 1e-9),
      kept = right - span >= this.oldestSaid(id) - 1e-9;
    if (!gone)
      law("again", text(now) === text(was), { now, was, oldest, newest });
    else
      law(
        "gone",
        (kept && Math.abs(from - right + span) < 1e-6) ||
          ((kept || notices.includes(GONE)) &&
            Math.abs(from - oldest) < 1e-6 &&
            now.view.span! <= span + 1e-9),
        { now, was, oldest, newest },
      );
    return gone;
  }

  /**
   * Makes the gesture `fn`, and holds it to be one step of what it changed,
   * by Back and Forward, or by an undo and a redo of the edit it made, which
   * brings back the paused view a plot left as it went live.
   */
  async gesture(then: "back" | "undo", fn: () => unknown) {
    const was = this.shots(),
      edit = this.edits.undos.at(-1),
      could = this.host.history.canBack,
      showed = text(this.ws.shownIds());
    await fn();
    const now = this.shots(),
      { ws, page, host } = this;
    for (const [id, { view }] of now)
      if (!view.live && !this.pausedUnder.has(`${id} ${view.pausedAt}`))
        this.pausedUnder.set(`${id} ${view.pausedAt}`, this.history);
    const moved = new Set(
      [...now.keys()].filter(
        (id) =>
          was.has(id) &&
          text([was.get(id)!.view, was.get(id)!.kind]) !==
            text([now.get(id)!.view, now.get(id)!.kind]),
      ),
    );
    if (!moved.size)
      law(
        "noStep",
        could || text(ws.shownIds()) !== showed ? null : !host.history.canBack,
      );
    for (const id of moved) {
      const { live, span, right } = now.get(id)!.view,
        [oldest, newest] = this.limits(id),
        before = was.get(id)!.view;
      law(
        "within",
        live ||
          now.get(id)!.kind !== "time" ||
          oldest >= newest ||
          (before.span === span && before.right === right)
          ? null
          : right! <= newest + 1e-9 &&
              (!this.hub.session.memory || right! - span! >= oldest - 1e-9),
        { now: now.get(id), oldest, newest },
      );
      const { pausedAt } = this.host.view(id),
        signals = ws.plots[id].items.map((i) => SIGNALS.indexOf(i.key)),
        from = this.oldestSaid(id);
      law(
        "once",
        pausedAt === null ||
          now.get(id)!.kind !== "time" ||
          !was.get(id)!.view.live ||
          !this.hub.session.memory
          ? null
          : signals.every((s) =>
              this.asked.some(
                (r) => r.id === s && r.t1 === pausedAt && r.t0 <= from,
              ),
            ),
        { id, pausedAt, from, asked: this.asked.slice(-6) },
      );
    }
    // Shows again what the plots moved showed, `side` of the gesture, and every other plot as it is.
    const show = (side: Map<string, Shot>) => {
      const gone = [...moved].filter((id) => this.again(id, side.get(id)!));
      law(
        "quiet",
        gone.length || this.lowered ? null : !notices.includes(GONE),
      );
      for (const [id, s] of now)
        if (!moved.has(id))
          law("others", text(this.shots().get(id)) === text(s), {
            s,
            now: this.shots().get(id),
          });
      notices = [];
    };
    notices = [];
    if (then === "back" && [...moved].some((id) => ws.shows(id))) {
      law(
        "step",
        host.history.canBack && host.history.back() && host.history.canForward,
      );
      show(was);
      host.history.forward();
      show(now);
    }
    if (then === "undo" && this.edits.undos.at(-1) !== edit) {
      const left = [...was].filter(
        ([id, s]) =>
          now.has(id) &&
          (s.x.a !== null || s.x.b !== null) &&
          now.get(id)!.view.live,
      );
      page.undo(false);
      for (const [id, s] of was)
        law(
          "undo",
          text({ ...this.shots().get(id), view: null }) ===
            text({ ...s, view: null }),
          { was: s, now: this.shots().get(id) },
        );
      for (const [id, s] of left) this.again(id, s);
      page.undo(true);
      show(now);
    }
  }

  /** Point `fx` across and `fy` down plot `id`'s area, in client px: past 1 down, on its x axis, and before 0 across, on its y axis. */
  at(id: string, fx: number, fy = 0.5) {
    const P = this.host.pv(id)!.geo!.plot;
    return {
      clientX: fx < 0 ? P.x - 8 : P.x + fx * P.w,
      clientY: fy > 1 ? P.y + P.h + 8 : P.y + fy * P.h,
    };
  }
  /** Sends plot `id` a mouse event. */
  fire(id: string, type: string, init: MouseEventInit & { deltaY?: number }) {
    const all = { bubbles: true, cancelable: true, button: 0, ...init };
    if (type === "pointermove") {
      if (this.pointed?.id !== id) this.leaveAll();
      this.pointed = { id, x: init.clientX! };
    }
    this.host
      .pv(id)!
      .overlay.dispatchEvent(
        type === "wheel"
          ? new WheelEvent(type, all)
          : new MouseEvent(type, all),
      );
  }
  /** Takes the pointer off the plots. */
  leaveAll() {
    if (this.pointed)
      this.host
        .pv(this.pointed.id)
        ?.overlay.dispatchEvent(new MouseEvent("pointerleave"));
    this.pointed = null;
  }
  /** Holds each plot that shows to mark the time or the frequency under the pointer, and nothing else. */
  async marks() {
    // A plot drawn before the one pointed at reads it as it was drawn a frame ago, so two frames.
    await this.frame();
    await this.frame();
    const at = this.pointed && this.host.pv(this.pointed.id),
      x = this.pointed?.x ?? 0,
      time = (pv: PlotView) => this.ws.plots[pv.plotId].kind === "time";
    const on =
      at && x >= at.geo!.plot.x && x <= at.geo!.plot.x + at.geo!.plot.w
        ? at
        : null;
    const t =
      on && time(on)
        ? on.drawn!.x0 +
          ((x - on.geo!.plot.x) / on.geo!.plot.w) *
            (on.drawn!.x1 - on.drawn!.x0)
        : null;
    for (const pv of this.host.registry) {
      if (!this.ws.shows(pv.plotId)) continue;
      const lines = this.marked.get(pv)!,
        P = pv.geo!.plot;
      if (!time(pv)) {
        law("hover", lines.length === +(pv === on), { lines, spectrum: true });
        continue;
      }
      // A plot drawn before the one pointed at reads where that one was a frame ago. Either may be live, which moves it by a frame, to a whole px of its own.
      const { x0, x1 } = pv.drawn!,
        px = t === null ? 0 : P.x + ((t - x0) / (x1 - x0)) * P.w;
      const moved = (of: PlotView | null | undefined) =>
        of && this.host.view(of.plotId).live
          ? clock.FRAME_MS / 1000 +
            (of.drawn!.x1 - of.drawn!.x0) / of.geo!.plot.w
          : 0;
      const near = 1.01 + (Math.max(moved(pv), moved(on)) / (x1 - x0)) * P.w;
      if (
        t !== null &&
        (Math.abs(px - P.x) < near || Math.abs(px - P.x - P.w) < near)
      )
        continue;
      const shows = t !== null && px > P.x && px < P.x + P.w;
      law(
        "hover",
        lines.length === +shows && (!shows || Math.abs(lines[0] - px) <= near),
        { lines, px, t, x0, x1 },
      );
    }
    // A picture is drawn as with no pointer on any plot.
    this.host.draw(clock.now(), { still: true });
    for (const pv of this.host.registry)
      law(
        "hover",
        !this.ws.shows(pv.plotId) || !this.marked.get(pv)!.length,
        pv.plotId,
      );
  }
  /** Plot `id`, with those selected with it while it is a time plot, that show time. */
  together(id: string) {
    return this.ws.plots[id].kind === "time"
      ? this.host.targets(id).filter((p) => this.ws.plots[p].kind === "time")
      : [id];
  }
  /** The `n`th of the plots that show. */
  nth(n: number) {
    const ids = this.ws.shownIds();
    return ids[n % ids.length];
  }
}

const HISTORIES = [60, 300],
  plot = fc.nat({ max: 3 }),
  ALONG = [0.02, 0.25, 0.5, 0.98];

const point = step(
  "point",
  4,
  fc.record({ plot, at: fc.constantFrom(...ALONG, null) }),
  (w, { plot, at }) =>
    still(w, async () => {
      const id = w.nth(plot);
      if (at === null) w.leaveAll();
      else w.fire(id, "pointermove", w.at(id, at, 0.5));
      await w.marks();
    }),
);

const wheel = step(
  "wheel",
  6,
  fc.record({
    plot,
    dy: fc.constantFrom(NOTCH_PX, -NOTCH_PX, 60, -60, 500, -500),
    n: fc.integer({ min: 1, max: 5 }),
    gap: fc.constantFrom(16, 100, 300, IDLE_MS - 20),
    over: fc.constantFrom("plot", "plot", "x axis", "y axis", "Shift"),
    at: fc.constantFrom(...ALONG),
    stop: fc.constantFrom(null, null, null, "press", "back"),
  }),
  async (w, { plot, dy, n, gap, over, at, stop }, then) => {
    const id = w.nth(plot),
      v = w.host.view(id),
      pv = w.host.pv(id)!,
      is = w.ws.plots[id].kind === "time",
      x = over === "plot" || over === "x axis",
      time = is && x;
    const where = () =>
        w.at(id, over === "y axis" ? -1 : at, over === "x axis" ? 2 : 0.4),
      before = w.shots().get(id)!,
      [[from, to], [first, last]] = w.across(id),
      spans = [last > first ? Math.min(v.span, last - first) : v.span],
      shows = () => w.shots().get(id)!.view;
    /** What y value the pointer is on, and how far y reaches. */
    const y = () =>
        (([lo, hi]) => [lo + 0.6 * (hi - lo), hi - lo])(
          pv.y.get("shared")!.range!,
        ),
      [value, reach] = y();
    // A fault the runs step around: over a live plot that shows all its hub holds, less than its window, a turn that asks for no less pauses it as the hub fills, and over its x axis drops its window.
    if (
      time &&
      dy > -NOTCH_PX &&
      w.host
        .targets(id)
        .some(
          (p) =>
            w.host.view(p).live &&
            w.host.view(p).shown(clock.now()) < w.host.view(p).span,
        )
    )
      return;
    const wheeled = async () => {
      const on = w.host.targets(id),
        paused = on.every((p) => !w.host.view(p).live),
        long = () => w.asked.filter((r) => r.long).length,
        read = long();
      for (let i = 0; i < n; i++) {
        if (i) await w.pass(gap, () => spans.push(v.span));
        w.fire(id, "wheel", {
          ...where(),
          deltaY: dy,
          shiftKey: over === "Shift",
        });
      }
      if (!x)
        return law(
          "y",
          text({ ...shows(), yRanges: null }) ===
            text({ ...before.view, yRanges: null }) &&
            Math.abs(y()[0] - value) < 1e-6 * y()[1] &&
            (y()[1] - reach) * dy > 0 &&
            !pv.y.get("shared")!.auto,
          { before, now: shows(), dy, over, value, reach, y: y() },
        );
      if (!time) return;
      await w.frame();
      spans.push(v.span);
      if (!stop) await w.eased(() => spans.push(v.span));
      // A plot loaded paused is read as it first moves.
      law(
        "once",
        paused
          ? long() - read <= on.flatMap((p) => w.ws.plots[p].items).length
          : null,
        { read, asked: w.asked.slice(-6) },
      );
    };
    await w.gesture(stop ? "undo" : then, wheeled);
    const [[a, b], [oldest, newest]] = w.across(id);
    // Where the plot would start about the pointer, which its limits may hold it from.
    const start = from + at * (to - from - b + a);
    if (x && !stop)
      law(
        "about",
        (before.view.live && is) || from < first - 1e-6
          ? null
          : Math.abs(a - start) < 1e-6 ||
              (start < oldest + 1e-6 && a <= oldest + 1e-6) ||
              (start + b - a > newest - 1e-6 && b >= newest - 1e-6),
        { a, b, from, to, at, start, oldest, newest },
      );
    // Few bins across, a spectrum may be as narrow as it goes.
    if (!time)
      return void (
        x &&
        !stop &&
        law(
          "oneWay",
          (b - a - to + from) * dy > (dy > 0 || to - from < 1 ? -1e-6 : 0),
          { from, to, a, b, dy },
        )
      );
    law(
      "streams",
      before.view.live && (dy > 0 || over === "x axis") ? v.live : null,
    );
    const short = newest - oldest - v.shown(clock.now()),
      ends =
        Math.abs(short) <= (v.live ? 0.5 : 1e-6) || v.span === WINDOW_LIMITS[0];
    law(
      "oneWay",
      spans.every((s, i) => !i || (s - spans[i - 1]) * dy >= -1e-9),
      spans,
    );
    const was = w.owed.get(pv) ?? 0,
      turned = (was * dy > 0 ? was : 0) + dy * n;
    w.owed.set(pv, turned % NOTCH_PX);
    if (stop) {
      if (stop === "back" && text(shows()) === text(before.view)) return;
      if (stop === "back") w.host.history.back();
      else w.fire(id, "pointerdown", where());
      const held = text(shows());
      await w.pass(200);
      law("stops", text(shows()) === held, { held, now: shows() });
      return stop === "press"
        ? w.fire(id, "pointerup", where())
        : w.again(id, before);
    }
    // A paused view wider than a History lowered since is zoomed from the span it has.
    const base = before.view.live ? spans[0] : before.view.span!,
      passed = LADDERS.fine.filter((s) =>
        dy > 0
          ? s > base * 1.001 && s <= v.span
          : s < base * 0.999 && s >= v.span,
      ).length,
      notches = Math.floor(Math.abs(turned) / NOTCH_PX);
    law(
      "notch",
      notches
        ? ends || (n === 1 && notches === 1 ? passed === 1 : passed >= notches)
        : v.span === spans[0],
      { turned, passed, before, now: shows() },
    );
    law(
      "ladder",
      Object.values(LADDERS).some((l) => l.includes(v.span)) ||
        ends ||
        v.span === before.view.span,
      { span: v.span, oldest, newest },
    );
  },
);

const drag = step(
  "drag",
  6,
  fc.record({
    plot,
    from: fc.constantFrom("plot", "plot", "x axis", "y axis", "Ctrl", "Shift"),
    at: fc.constantFrom(...ALONG),
    by: fc.array(fc.constantFrom(-300, -50, -DRAG_START + 1, 50, 300), {
      minLength: 1,
      maxLength: 3,
    }),
    held: fc.constantFrom(0, 16, 2 * IDLE_MS),
  }),
  async (w, { plot, from, at, by, held }, then) => {
    // A fault the runs step around: a drag along the time axis keeps every selected plot within what the plot it is made on can show, not what each can.
    if (from === "x axis") w.ws.selected.clear();
    const id = w.nth(plot),
      is = w.ws.plots[id].kind === "time",
      pointer = {
        ...w.at(id, from === "y axis" ? -1 : at, from === "x axis" ? 2 : 0.5),
        shiftKey: from === "Shift",
        ctrlKey: from === "Ctrl",
      };
    // A press on a cursor is a step of its own.
    if (w.host.pv(id)!.pressAt(pointer.clientX, pointer.clientY)?.kind) return;
    await w.gesture(then, async () => {
      w.fire(id, "pointerdown", pointer);
      let travel = 0,
        slip = true;
      for (const d of by) {
        const was = w.together(id).map((p) => ({ p, range: w.across(p)[0] }));
        pointer[from === "y axis" ? "clientY" : "clientX"] += d;
        w.fire(id, "pointermove", pointer);
        travel += d;
        slip &&= Math.abs(travel) < DRAG_START;
        for (const {
          p,
          range: [x0, x1],
        } of was) {
          const [[a, b], [oldest, newest]] = w.across(p),
            back = slip ? 0 : (travel / w.host.pv(id)!.geo!.plot.w) * (x1 - x0);
          // A spectrum moves from what it last drew, and a view from before a History lowered since comes in as it moves.
          if (from === "plot" && (is || held))
            law(
              "drag",
              Math.abs(a - x0 + back) < 1e-6 ||
                (!slip &&
                  (travel > 0 || x0 < oldest
                    ? a <= oldest + 1e-6
                    : b >= newest - 1e-6)),
              { p, d, x0, x1, a, b, oldest, newest },
            );
        }
        if (!slip) travel = 0;
        await w.pass(held);
      }
      w.fire(id, "pointerup", pointer);
    });
  },
);

step(
  "X cursor dragged",
  3,
  fc.record({ plot, by: fc.constantFrom(-40, 0, 40) }),
  async (w, { plot, by }, then) => {
    const id = w.nth(plot),
      { ws, host } = w,
      on = w.together(id),
      a = (p: string) => xOf(ws.plots[p].cursors, "time").a;
    if (ws.plots[id].kind !== "time") return;
    if (a(id) === null)
      host.commands.run("addXCursors", { on: id, from: "menu" });
    await w.rest();
    const line = host
        .pv(id)!
        .pressable.find(
          (q) => q.part === "line" && q.kind === "x" && q.name === "a",
        )?.at,
      { x, w: width } = host.pv(id)!.geo!.plot,
      [[x0, x1]] = w.across(id),
      was = w.shots();
    // Let go past the plot's edge, a cursor is gone; and a Y cursor may lie over the line.
    if (
      line === undefined ||
      Math.abs(line + by - x - width / 2) > width / 2 - 1 ||
      host.pv(id)!.pressAt(line, w.at(id, 0).clientY)?.kind !== "x"
    )
      return;
    await w.gesture(then, () =>
      ["pointerdown", "pointermove", "pointerup"].forEach((type, i) =>
        w.fire(id, type, { ...w.at(id, 0), clientX: line + (i && by) }),
      ),
    );
    const to = was.get(id)!.x.a! + (by * (x1 - x0)) / width;
    law(
      "cursor",
      by
        ? on.every(
            (p) =>
              Math.abs(a(p)! - to) < 1e-6 &&
              (was.get(p)!.view.live
                ? !w.host.view(p).live
                : text(w.shots().get(p)!.view) === text(was.get(p)!.view)),
          )
        : text([...w.shots()]) === text([...was]),
      { by, to, on: on.map(a) },
    );
  },
);

const ARROWS: Record<string, number> = {
  ArrowLeft: -1,
  ArrowRight: 1,
  ArrowUp: -1,
  ArrowDown: 1,
};
const key = step(
  "key",
  7,
  fc.record({
    key: fc.constantFrom(
      "ArrowLeft",
      "ArrowRight",
      "ArrowUp",
      "ArrowDown",
      "End",
      " ",
      "y",
    ),
    n: fc.integer({ min: 1, max: 3 }),
    shift: fc.boolean(),
  }),
  async (w, { key, n, shift }, then) => {
    const on = w.page.selection.pageTargets("view").map((id) => w.host.pv(id)!),
      views = on.map((pv) => pv.view),
      was = views.map((v) => ({
        span: v.span,
        window: v.window,
        shows: v.shown(clock.now()),
      })),
      playing = views.some((v) => v.live),
      paused = on
        .filter((pv) => !pv.view.live && w.ws.plots[pv.plotId].kind === "time")
        .map((pv) => ({ id: pv.plotId, range: w.across(pv.plotId)[0] }));
    await w.gesture(then, async () => {
      for (let i = 0; i < (key.startsWith("Arrow") ? n : 1); i++) {
        i && (await w.pass(100));
        press(key, { shiftKey: shift });
      }
    });
    if (ARROWS[key])
      for (const {
        id,
        range: [from, to],
      } of paused) {
        const [[a, b], [oldest, newest]] = w.across(id),
          more =
            key === "ArrowLeft" || key === "ArrowRight"
              ? a - from
              : b - a - to + from,
          first = a <= oldest + 1e-6,
          last = b >= newest - 1e-6;
        law(
          "arrows",
          more * ARROWS[key] > 0 ||
            (key === "ArrowLeft"
              ? first
              : key === "ArrowRight"
                ? last
                : key === "ArrowUp"
                  ? to - from <= WINDOW_LIMITS[0] + 1e-9
                  : first && last),
          { key, from, to, a, b, oldest, newest },
        );
      }
    if (key === "End")
      law(
        "follows",
        views.every((v, i) => v.live && v.span === was[i].window),
      );
    if (key === " ")
      law(
        "space",
        views.every(
          (v, i) =>
            v.live !== playing &&
            v.span === (playing ? was[i].shows : was[i].span),
        ),
        { was, playing, now: views.map((v) => v.state()) },
      );
    if (key === "y")
      law(
        "fitY",
        on.every((pv) => [...pv.y.values()].every((st) => st.auto)),
      );
  },
);
const press = (key: string, more: KeyboardEventInit = {}) =>
  document.body.dispatchEvent(
    new KeyboardEvent("keydown", {
      key,
      bubbles: true,
      cancelable: true,
      ...more,
    }),
  );

const follow = step(
  "Follow live",
  4,
  fc.record({ plot, by: fc.constantFrom("double-click", "toolbar") }),
  async (w, { plot, by }, then) => {
    const id = w.nth(plot),
      acted = by === "toolbar" ? w.ws.timeIds() : w.host.targets(id),
      pausing = by === "toolbar" && w.page.live,
      windows = acted.map((p) => w.host.view(p).window);
    await w.gesture(then, () =>
      by === "toolbar"
        ? w.page.toggleLive()
        : w.fire(id, "dblclick", w.at(id, 0.5)),
    );
    law(
      "follows",
      pausing
        ? null
        : acted.every(
            (p, i) => w.host.view(p).live && w.host.view(p).span === windows[i],
          ),
    );
  },
);

step(
  "window",
  3,
  fc.record({
    s: fc.constantFrom(0.001, 2, 30, 120, 86400),
    typed: fc.boolean(),
    then: fc.constantFrom(5, 45),
  }),
  async (w, { s, typed, then: next }, then) => {
    const set = (s: number) =>
      w.host.commands.run("window", { from: "toolbar", how: { s, typed } });
    if (typed) set(next);
    await w.gesture(then, () => {
      typed || set(next);
      return set(s);
    });
  },
);

const cursors = step(
  "cursors",
  3,
  fc.record({
    plot,
    what: fc.constantFrom("addXCursors", "addYCursors", "clearCursors"),
  }),
  async (w, { plot, what }, then) => {
    const id = w.nth(plot),
      was = w.shots().get(id)!,
      has = ({ x, y }: Shot) => [x.a !== null, y.a !== null];
    await w.gesture(then, () =>
      w.host.commands.run(what, { on: id, from: "menu", how: "shared" }),
    );
    const now = w.shots().get(id)!,
      [x, y] = has(was);
    law(
      "placed",
      was.kind === "time"
        ? text(has(now)) ===
            text(
              {
                addXCursors: [true, y],
                addYCursors: [x, true],
                clearCursors: [false, false],
              }[what],
            ) &&
            (what === "addXCursors"
              ? !now.view.live
              : text(now.view) === text(was.view))
        : null,
      { was, now, what },
    );
  },
);
const kind = step(
  "kind",
  2,
  fc.record({ plot, to: fc.constantFrom("time", "spectrum") }),
  async (w, { plot, to }, then) => {
    const id = w.nth(plot);
    await w.gesture(then, () =>
      w.host.commands.run("setKind", { on: id, from: "menu", how: { to } }),
    );
  },
);

const given = step("signal given", 1, plot, async (w, n, then) => {
  const id = w.nth(n),
    { items } = w.ws.plots[id],
    more = SIGNALS.filter((key) => !items.some((i) => i.key === key));
  if (more.length)
    await w.gesture(then, () =>
      w.host.edit(id, "Add signal", { items: [...items, chip(more[0])] }),
    );
});
const retrace = step(
  "Back and Forward",
  5,
  fc.record({ n: fc.integer({ min: 1, max: 4 }), stay: fc.boolean() }),
  async (w, { n, stay }) => {
    const { history } = w.host,
      shots = [w.shots()];
    for (let i = 0; i < n && history.back(); i++) shots.push(w.shots());
    if (!stay) {
      shots.pop();
      for (const was of shots.reverse()) {
        const before = w.shots();
        history.forward();
        was.forEach(
          (s, id) =>
            w.ws.shows(id) &&
            text(s) !== text(before.get(id)) &&
            w.again(id, s),
        );
      }
    }
  },
);
step("undo", 3, fc.record({ redo: fc.boolean() }), async (w, { redo }) => {
  press(redo ? "y" : "z", { ctrlKey: true });
  // An empty tab has nothing to move, so what closed its last plot is taken back.
  if (!w.ws.shownIds().length) press("z", { ctrlKey: true });
});

/** Lets `fn` happen, which moves no plot that is paused. */
async function still(w: World, fn: () => unknown) {
  const was = w.shots();
  await fn();
  for (const [id, s] of w.shots())
    law(
      "still",
      was.has(id) && s.kind === was.get(id)!.kind
        ? text(s) === text(was.get(id))
        : null,
      { was: was.get(id), now: s },
    );
}
const idle = step(
  "time passes",
  5,
  fc.constantFrom(300, IDLE_MS, 3000, 30_000, 400_000),
  (w, ms) =>
    still(w, async () => {
      const began = w.now();
      await w.pass(ms);
      for (const pv of w.drawn()) {
        const { auto, range } = pv.y.get("shared")!,
          [lo, hi] = pv.extents!.get("shared")!,
          { span } = pv.view;
        law(
          "yComesIn",
          auto &&
            ms >= 30_000 &&
            span >= 10 &&
            w.sizes.at(-1)![0] < began - span
            ? range![1] - range![0] < 3 * (hi - lo)
            : null,
          { range, lo, hi },
        );
      }
    }),
);
const setting = step("History", 3, fc.constantFrom(20, ...HISTORIES), (w, s) =>
  still(w, async () => {
    w.lowered ||= s < w.history;
    w.history = s;
    w.configure();
    w.drop();
    w.say();
    await w.rest();
  }),
);
const size = step(
  "the signals change size",
  2,
  fc.constantFrom(0.1, 1, 8),
  (w, size) =>
    still(w, async () => {
      w.sizes.push([w.now(), size]);
      await w.pass(1000);
    }),
);
step("tab", 2, fc.constant(null), async (w) => {
  w.ws.selectTab(w.ws.tabs.find((t) => t.id !== w.ws.activeId)!.id);
  await w.pass(100);
});
const maximize = step("maximize", 1, plot, (w, n) =>
  still(w, async () => {
    w.host.commands.run("maximize", { on: w.nth(n), from: "button" });
    await w.pass(100);
  }),
);
const select = step(
  "select",
  2,
  fc.constantFrom("all", "none", "one"),
  (w, which) =>
    still(w, async () => {
      press(which === "all" ? "a" : "Escape", { ctrlKey: which === "all" });
      if (which === "one") w.host.select(w.nth(0), false, 1);
      await w.frame();
    }),
);
const close = step(
  "close and undo",
  3,
  fc.record({ plot, away: fc.constantFrom(0, 1000, 30_000, 1_000_000) }),
  async (w, { plot, away }) => {
    const id = w.nth(plot),
      was = w.shots().get(id)!;
    w.host.commands.run("close", { on: id, from: "button" });
    w.draw();
    await w.pass(away);
    notices = [];
    press("z", { ctrlKey: true });
    w.draw();
    w.again(id, was);
  },
);
const reload = step(
  "page loaded again",
  2,
  fc.record({ early: fc.boolean() }),
  async (w, { early }) => {
    const was = w.shots();
    w.leave();
    w.since = null;
    w.drop();
    w.said = w.oldest;
    w.open();
    const paused = [...was].filter(
        ([, s]) => s.kind === "time" && !s.view.live,
      ),
      holds = ({ view: { right = 0, span = 0, pausedAt } }: Shot, id: string) =>
        right - span >= w.limits(id, pausedAt)[0] - 1e-9 &&
        pausedAt! - 1e-9 <= w.now() - DELAY;
    for (const [id] of was)
      if (!paused.some(([p]) => p === id))
        law("loadsLive", w.host.view(id).live);
    for (const [id, s] of paused)
      law(
        "loadsPaused",
        holds(s, id) ? text(w.shots().get(id)) === text(s) : null,
        { was: s, now: w.shots().get(id) },
      );
    if (early) w.host.commands.run("legend", { on: w.nth(0), from: "menu" });
    w.say();
    w.draw();
    notices = [];
    law(
      "loadNoStep",
      !w.host.history.canBack && w.edits.undos.length === +early,
    );
    // An edit made before the hub said keeps no cursors either, undone or made again.
    for (const redo of early ? [null, false, true] : [null]) {
      if (redo !== null) w.page.undo(redo);
      for (const [id, s] of paused) {
        const now = w.shots().get(id)!;
        law("loadsPaused", holds(s, id) ? text(now) === text(s) : null, {
          was: s,
          now,
        });
        law(
          "loadsGone",
          holds(s, id)
            ? null
            : !!now.view.live &&
                now.view.span === s.view.window &&
                now.x.a === null &&
                text(now.y) === text(s.y),
          { was: s, now },
        );
      }
    }
  },
);

/** Runs `steps` on a page over a hub that `starts` so, and last starts the device's time over when `restart`. */
async function run([start, steps, restart]: Run) {
  const w = new World(start);
  try {
    for (const { step, then } of steps) {
      await take(step, w, then);
      w.draw();
      await w.rest();
      await w.marks();
      // The next gesture is a step of its own.
      await w.frame(IDLE_MS);
    }
    if (!restart) return;
    if (!w.page.live) w.page.toggleLive();
    w.zero = -clock.now() / 1000;
    w.hub.text({ type: "clear" });
    w.samples = [0];
    w.since = null;
    w.held = [...(w.began = SIGNALS.map(() => 0))];
    w.sizes = [[-Infinity, 1]];
    w.say();
    await w.pass(5000);
  } finally {
    w.leave();
    w.time.end();
  }
}

interface Start {
  history: number;
  age: number;
  delay: number;
}
type Run = [
  start: Start,
  steps: { step: Step; then: "back" | "undo" }[],
  restart: boolean,
];
const starts = fc.record({
  history: fc.constantFrom(...HISTORIES),
  age: fc.constantFrom(5, 40, 60, 61, 62, 300, 2000),
  delay: fc.constantFrom(0, 5, 150),
});
const steps = fc.array(
  fc.record({
    step: any(),
    then: fc.constantFrom<"back" | "undo">("back", "undo"),
  }),
  { minLength: 1, maxLength: 12, size: "max" },
);

/** The run of `steps`, on a hub that has held samples for 5 minutes, but for what `start` says. */
const story = (
  { then = "back", ...start }: Partial<Start & { then: "back" | "undo" }>,
  ...steps: Step[]
): [Run] => [
  [
    { history: 60, age: 300, delay: 0, ...start },
    steps.map((step) => ({ step, then })),
    false,
  ],
];
const back = key({ key: "ArrowLeft", n: 3, shift: true }),
  tap = (name: "ArrowRight" | "ArrowUp" | "ArrowDown" | "End" | " " | "y") =>
    key({ key: name, n: 1, shift: false }),
  end = tap("End"),
  space = tap(" "),
  turn = {
    plot: 1,
    dy: -NOTCH_PX,
    n: 1,
    gap: 16,
    over: "plot",
    at: 0.25,
    stop: null,
  } as const,
  out = wheel({ ...turn, dy: 500, n: 5 });
/** Runs too rare to wait for. */
const STORIES = [
  // A plot paused in the middle of its history, zoomed about the pointer, by a turn alone and by three in quick succession.
  story(
    { history: 300 },
    back,
    wheel(turn),
    wheel({ ...turn, n: 3 }),
    tap("ArrowUp"),
    tap("ArrowDown"),
    tap("ArrowRight"),
  ),
  // Plots paused, zoomed, and played on, or live again at the window they had.
  story(
    {},
    space,
    wheel(turn),
    space,
    space,
    wheel(turn),
    follow({ plot: 0, by: "toolbar" }),
  ),
  // A slip that becomes a drag, of every plot, and the y ranges of two set by hand and fitted.
  story(
    {},
    select("all"),
    drag({
      plot: 0,
      from: "plot",
      at: 0.5,
      by: [-DRAG_START + 1, 50],
      held: 0,
    }),
    wheel({ ...turn, plot: 0, over: "Shift" }),
    wheel({ ...turn, over: "y axis" }),
    tap("y"),
  ),
  // Zoomed all the way out, on a hub that holds its History, less, or more or less since the pause.
  story({}, back, out),
  story({ age: 40 }, back, out),
  story({}, back, setting(300), out),
  story({}, back, setting(20), out),
  story(
    {},
    back,
    end,
    setting(300),
    retrace({ n: 1, stay: true }),
    out,
    end,
    idle(400_000),
    out,
  ),
  story({}, setting(20), setting(300), back, out),
  // A paused plot closed for longer than the hub holds what it shows.
  story(
    {},
    drag({ plot: 0, from: "plot", at: 0.25, by: [300], held: 0 }),
    close({ plot: 0, away: 1_000_000 }),
  ),
  story({}, back, close({ plot: 0, away: 1_000_000 })),
  // A page loaded again while the hub holds what paused plots show, once it has dropped where that starts, and once it has dropped it all.
  story(
    {},
    back,
    cursors({ plot: 0, what: "addXCursors" }),
    retrace({ n: 1, stay: false }),
    reload({ early: false }),
    idle(30_000),
    reload({ early: false }),
  ),
  story(
    {},
    back,
    wheel(turn),
    cursors({ plot: 0, what: "addXCursors" }),
    cursors({ plot: 0, what: "addYCursors" }),
    idle(400_000),
    reload({ early: true }),
  ),
  // Gestures that no Back follows, so no view moves after them: a y range set by hand on a paused plot, kept over a load, and a spectrum paused with the time plots, made one of them once the page's own points are gone.
  story(
    { then: "undo" },
    back,
    wheel({ ...turn, over: "Shift" }),
    reload({ early: false }),
  ),
  story(
    { then: "undo" },
    space,
    idle(400_000),
    kind({ plot: 2, to: "time" }),
    given(0),
  ),
  story({}, size(8), size(0.1), idle(30_000), idle(30_000)),
  // The px turned short of a notch, over a still wheel and a press, and dropped by a turn the other way.
  story(
    {},
    ...[60, 60, 60, 60, -60, -60].map((dy, i) =>
      wheel({ ...turn, dy, stop: i === 2 ? "press" : null }),
    ),
  ),
  // The pointer over a plot as it pauses, is hidden, and closes under it.
  story(
    {},
    point({ plot: 0, at: 0.5 }),
    space,
    point({ plot: 1, at: 0.25 }),
    point({ plot: 2, at: 0.5 }),
    point({ plot: 0, at: 0.98 }),
    close({ plot: 0, away: 0 }),
    point({ plot: 0, at: 0.5 }),
    maximize(1),
    point({ plot: 0, at: null }),
  ),
  story(
    {},
    wheel({ ...turn, dy: NOTCH_PX, n: 5 }),
    wheel({ ...turn, stop: "back" }),
    wheel({ ...turn, stop: "press" }),
    maximize(0),
    space,
    tap("y"),
  ),
];

it("shows a stretch of time the hub holds, moved one step a gesture, that Back, Forward, undo and a reload show again", async () => {
  await fc.assert(
    fc.asyncProperty(fc.tuple(starts, steps, fc.boolean()), run),
    { examples: STORIES, numRuns: STORIES.length + 60 },
  );
  allMet();
}, 60_000);
