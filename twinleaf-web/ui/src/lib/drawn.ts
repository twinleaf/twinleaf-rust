// Plots drawn in a unit test: on `alone`'s page, each by its own component,
// over what jsdom has none of. A 2D canvas here measures text by its length
// and keeps what it was told, a WebGL2 one takes every call, and an element
// has the size its style gives it. What a drawing looks like, and where the
// browser lays things out, is the browser tests' (tests/).
import { flushSync } from "svelte";
import { vi } from "vitest";
import { change, message, reply, trace } from "../../tests/fixtures/hub.js";
import { alone, settle } from "./alone.ts";
import * as clock from "./clock.ts";
import { plotIds } from "./layout.ts";
import PlotCard from "./PlotCard.svelte";
import { api } from "./protocol.ts";
import type { Component } from "svelte";
import type { Plot } from "./tabs.ts";

/** How wide a letter is, in px, in any font. */
const LETTER = 6;
/** The size of an element whose style gives it none, in CSS px. */
export const ROOM = { width: 640, height: 320 };
/** The longest side, in px, of a canvas drawn whole. */
export const LARGEST = 8192;

/** What each 2D canvas was told since it was last cleared, in order: each call by its name with what it was given, and each field set. */
const told = new WeakMap<HTMLCanvasElement, unknown[][]>();
/** What is on `canvas`, as text: its size and what it was told, a canvas drawn on it as what is on that, or, of a WebGL2 one, that its lines are. */
export const pictured = (canvas: HTMLCanvasElement): string =>
  told.has(canvas)
    ? JSON.stringify(
        [canvas.width, canvas.height, ...told.get(canvas)!],
        (_, v) => (v instanceof HTMLCanvasElement ? pictured(v) : v),
      )
    : "lines";

/** What a 2D canvas says when asked. */
const SAID: Partial<
  Record<string | symbol, (...args: (string | number)[]) => unknown>
> = {
  measureText: (text) => ({
    width: LETTER * String(text).length,
    fontBoundingBoxAscent: 9,
    fontBoundingBoxDescent: 3,
  }),
  getImageData: (x, y) => ({
    data: [0, 0, 0, Math.max(+x, +y) < LARGEST ? 255 : 0],
  }),
  createLinearGradient: () => ({ addColorStop() {} }),
};
function flat(canvas: HTMLCanvasElement) {
  const calls: unknown[][] = [],
    ctx = new Proxy(Object.create(null), {
      get: (fields, name) =>
        fields[name] ??
        ((...args: (string | number)[]) => {
          if (name === "clearRect") calls.length = 0;
          else if (name !== "measureText") calls.push([name, ...args]);
          return SAID[name]?.(...args);
        }),
      set: (fields, name, value) => {
        calls.push([name, value]);
        fields[name] = value;
        return true;
      },
    });
  told.set(canvas, calls);
  return ctx;
}
function deep(canvas: HTMLCanvasElement) {
  let lost = false;
  const says: Partial<Record<string | symbol, unknown>> = {
    getParameter: (name: string) =>
      name === "MAX_VIEWPORT_DIMS" ? [LARGEST, LARGEST] : LARGEST,
    getExtension: (name: string) =>
      name === "WEBGL_lose_context"
        ? { loseContext: () => (lost = true) }
        : null,
    isContextLost: () => lost,
  };
  return new Proxy(Object.create(null), {
    get: (_, name) =>
      name === "drawingBufferWidth"
        ? canvas.width
        : name === "drawingBufferHeight"
          ? canvas.height
          : (says[name] ?? (/^[A-Z]/.test(String(name)) ? name : () => ({}))),
  });
}

/**
 * Gives every canvas its stand-in, a file of one being what is on it
 * (`pictured`), and each element its size, which a ResizeObserver tells
 * once: its style's own, a plot's card and body that of the sized element
 * they are in or ROOM, and none for the rest. Until `gone()`,
 * `vi.restoreAllMocks()` and `vi.unstubAllGlobals()`.
 */
export function drawing() {
  const kept = new WeakMap<HTMLCanvasElement, unknown>();
  vi.stubGlobal("PointerEvent", MouseEvent);
  vi.stubGlobal(
    "ResizeObserver",
    class {
      seen: (entries: { target: Element; contentRect: DOMRect }[]) => void;
      constructor(seen: typeof this.seen) {
        this.seen = seen;
      }
      observe(target: Element) {
        queueMicrotask(() =>
          this.seen([{ target, contentRect: target.getBoundingClientRect() }]),
        );
      }
      unobserve() {}
      disconnect() {}
    },
  );
  Range.prototype.getBoundingClientRect ??= () => new DOMRect();
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockImplementation(
    function (this: HTMLCanvasElement, kind: string) {
      if (!kept.has(this))
        kept.set(this, kind === "2d" ? flat(this) : deep(this));
      return Object(kept.get(this));
    },
  );
  vi.spyOn(HTMLCanvasElement.prototype, "toDataURL").mockImplementation(
    function (this: HTMLCanvasElement) {
      return `data:,${this.width}x${this.height}`;
    },
  );
  vi.spyOn(HTMLCanvasElement.prototype, "toBlob").mockImplementation(function (
    this: HTMLCanvasElement,
    done,
    type,
  ) {
    done(new Blob([pictured(this)], { type }));
  });
  vi.spyOn(Element.prototype, "clientWidth", "get").mockReturnValue(ROOM.width);
  vi.spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(
    function (this: Element) {
      const of = this.closest<HTMLElement>(
          '[style*="width:"][style*="height:"]',
        ),
        { width, height } = of?.style ?? {};
      if (!this.matches(".plot-card, .plot-body") && of !== this)
        return new DOMRect();
      return new DOMRect(
        0,
        0,
        parseFloat(width!) || ROOM.width,
        parseFloat(height!) || ROOM.height,
      );
    },
  );
}

/** What the hub holds of each signal, in seconds, 100 samples in each. */
export const HELD = 60;
/** How the signal of id `id` runs, at a size of 1. */
export const wave = (id: number) => (x: number) => Math.sin(x + id);

/**
 * `alone`'s page with a plot of each list of `plots`, each with its fields of
 * `fields`, paused as its hub holds HELD seconds of every signal, a `wave`
 * of size `amplitude` in volts or its unit of `units`. The hub counts and
 * reads back what it holds. `draw()` lets the page's time run and draws
 * every plot; `frames(n)` runs `n` frames of the page. `whole` is what
 * shows the plots, in place of a card for each.
 */
export async function drawnPlots(
  plots: string[][],
  {
    fields = [],
    units = {},
    amplitude = 1,
    whole,
  }: {
    fields?: Partial<Plot>[];
    units?: Record<string, string>;
    amplitude?: number;
    whole?: Component;
  } = {},
) {
  drawing();
  const made = alone(),
    { hub, page, time } = made,
    { ws, history } = page,
    signals = [...new Set(plots.flat())],
    session = hub.session;
  signals.forEach((key, id) =>
    hub.text(
      change(
        "trace",
        id + 1,
        trace({
          id,
          name: key,
          route: "/",
          stream: key.split(".")[0],
          column: key.split(".")[1],
          units: units[key] ?? "V",
          rate: 100,
          epoch: "zero",
        }),
      ),
    ),
  );
  const xs = Float64Array.from({ length: HELD * 100 }, (_, i) => i / 100),
    f = Float32Array.from({ length: 50 }, (_, i) => i + 1);
  signals.forEach((_, id) =>
    session.apply(
      {
        kind: "points",
        seq: 0,
        chunks: [
          {
            id,
            level: 0,
            brk: false,
            xs,
            ys: Float32Array.from(xs, (x) => amplitude * wave(id)(x)),
          },
        ],
      },
      clock.now(),
    ),
  );
  session.apply(
    {
      kind: "spectra",
      seq: 0,
      spectra: signals.map((_, id) => ({
        id,
        f,
        a: f.map((v) => amplitude / v),
        floor: 0.02 * amplitude,
      })),
    },
    clock.now(),
  );
  hub.text(
    message("memory", {
      bytes: 0,
      budget: 0,
      seconds: HELD,
      max_age: 600,
      rate: 0,
      held: null,
      oldest: Object.fromEntries(signals.map((_, id) => [id, 0])),
      paused: null,
    }),
  );
  session.tick(clock.now());
  const within = (t0: number, t1: number) =>
    xs.filter((x) => x >= t0 && x <= t1);
  const rows = vi
    .spyOn(api, "rows")
    .mockImplementation(async ({ t0, t1 }) =>
      reply("rows-past-limit", { count: within(t0, t1).length, oldest: 0 }),
    );
  const windows = vi
    .spyOn(api, "window")
    .mockImplementation(async ({ id, t0, t1 }) =>
      reply("window", {
        t0,
        t1,
        ratio: 1,
        chunks: [
          {
            x: within(t0, t1),
            y: Float32Array.from(
              within(t0, t1),
              (x) => amplitude * wave(id)(x),
            ),
          },
        ],
      }),
    );
  page.closePlots(plotIds(ws.layout));
  for (const keys of plots) page.newPlotWith(keys);
  const ids = plotIds(ws.layout),
    host = page.plots;
  host.surface(document.createElement("canvas"));
  if (whole) {
    hub.close();
    made.show(whole, {});
  } else
    for (const id of ids)
      made.show(PlotCard, {
        host,
        get plot() {
          return ws.plots[id];
        },
      });
  flushSync();
  for (const id of ids) page.views.of(id).pause(clock.now());
  history.group("Prepare", () =>
    ids.forEach((id, i) => ws.setPlot(id, fields[i] ?? {})),
  );
  const frames = async (n = 1) => {
    for (let i = 0; i < n; i++) {
      time.nextFrame();
      await settle();
    }
  };
  /** Draws every plot twice, a readout's period apart, as the second frame lays out by what the first wrote. */
  const draw = async () => {
    for (let i = 0; i < 2; i++) {
      await frames(1);
      host.draw(clock.now());
      flushSync();
      time.advance(300);
      flushSync();
    }
  };
  /** What the page holds and shows of its plots, to compare before and after. */
  const state = () =>
    JSON.stringify([
      ws.tabs,
      history.undos.length,
      history.redos.length,
      host.history.canBack,
      host.colors.given,
      host.colors.picked,
      ids.map((id) => host.view(id).state()),
    ]);
  await draw();
  return Object.assign(made, {
    ids,
    host,
    rows,
    windows,
    frames,
    draw,
    state,
    pv: (id: string) => host.pv(id)!,
  });
}
