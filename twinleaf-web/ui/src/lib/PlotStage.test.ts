// A plot away from the workspace: a paused copy of one of the page's plots
// (PlotHost `copy`) on a stage of its own, over `drawn.ts`'s canvases. Its
// pixels are tests/export.test.js's, and how fine a screen shows them.
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { SvelteMap } from "svelte/reactivity";
import { gone, settle, text } from "./alone.ts";
import { COMMANDS, HOSTED } from "./commands.ts";
import * as clock from "./clock.ts";
import { LARGEST, drawnPlots, pictured } from "./drawn.ts";
import { BANDS } from "./figure.ts";
import { monitorOf } from "./plot.ts";
import PlotStage from "./PlotStage.svelte";
import type { Figure } from "./figure.ts";
import type { PlotHost } from "./plothost.ts";
import type { Plot } from "./tabs.ts";

afterEach(() => {
  gone();
  vi.unstubAllGlobals();
  return vi.restoreAllMocks();
});

const KEYS = ["sine.sine", "aux.saw"];
type Size = {
  width: number;
  height: number;
  pixelRatio?: number;
  scale?: number | null;
  figure?: Figure | null;
};

/** The page of `drawnPlots(...args)` with its first plot copied, and the copy on a stage of `size`, whose props `resize` changes, those it names alone. */
async function staged(size: Size, ...args: Parameters<typeof drawnPlots>) {
  const made = await drawnPlots(...args),
    [id] = made.ids,
    copy = made.host.copy(id),
    cid = copy.id!,
    props = new SvelteMap(
      ["width", "height", "pixelRatio", "scale", "figure"].map((name) => [
        name,
        size,
      ]),
    ),
    given = (name: string) => props.get(name)!;
  made.show(PlotStage, {
    host: copy,
    id: cid,
    get width() {
      return given("width").width;
    },
    get height() {
      return given("height").height;
    },
    get pixelRatio() {
      return given("pixelRatio").pixelRatio ?? 1;
    },
    get scale() {
      return given("scale").scale ?? null;
    },
    get figure() {
      return given("figure").figure ?? null;
    },
  });
  const resize = async (to: Partial<Size>) => {
    size = { ...size, ...to };
    for (const name of Object.keys(to)) props.set(name, size);
    await settle();
    await made.frames(3);
  };
  await made.frames(3);
  return Object.assign(made, { id, copy, cid, resize });
}
const one = (selector: string) =>
  document.querySelector<HTMLElement>(`.plot-stage ${selector}`)!;

/** A plot's settings as a page may have them. */
const settings: fc.Arbitrary<Partial<Plot>> = fc.record({
  mode: fc.constantFrom("overlay", "independent", "stacked"),
  kind: fc.constantFrom("time", "spectrum"),
  grid: fc.boolean(),
  cursors: fc.constantFrom(undefined, {
    x: { a: 54, b: 56 },
    f: { a: 3, b: 8 },
  }),
  yFormat: fc.constantFrom(undefined, { shared: { label: "name", digits: 3 } }),
});
/** What a person does to plot `id` of `host` from its menus. */
const EDITS: ((host: PlotHost, id: string) => unknown)[] = [
  (h, on) => h.commands.run("setLayout", { on, how: { to: "stacked" } }),
  (h, on) => h.commands.run("setLayout", { on, how: { to: "overlay" } }),
  (h, on) => h.commands.run("setKind", { on, how: { to: "spectrum" } }),
  (h, on) => h.commands.run("legend", { on }),
  (h, on) => h.commands.run("addXCursors", { on }),
  (h, on) =>
    h.commands.run("yDigits", {
      on,
      how: { key: h.pv(on)!.yAxes[0].key, to: 4 },
    }),
  (h) => h.colors.pick(KEYS[0], 6),
  (h, on) => h.view(on).show(40, 45, clock.now()),
];

describe(
  "a paused copy of a plot, on a stage of its own",
  { timeout: 60_000 },
  () => {
    it("draws the plot’s own picture, no hover on it, holds its stretch as the plot goes on live, and takes what is done to it alone", async () => {
      await fc.assert(
        fc.asyncProperty(
          settings,
          fc.uniqueArray(fc.constantFrom(...EDITS), {
            minLength: 1,
            maxLength: 5,
          }),
          async (fields, edits) => {
            const w = await staged({ width: 640, height: 320 }, [KEYS], {
                fields: [fields],
              }),
              { host, hub, copy, id, cid } = w,
              view = copy.view(cid),
              pv = w.pv(id),
              now = hub.now(clock.now());
            const stretch = view.range(now);
            expect([view.live, stretch]).toEqual([
              false,
              host.view(id).range(now),
            ]);
            pv.overlay.dispatchEvent(
              new PointerEvent("pointermove", {
                bubbles: true,
                clientX: 300,
                clientY: 100,
              }),
            );
            await w.draw();
            const hover = pv.hover;
            expect([hover?.x, pictured(copy.picture(cid))]).toEqual([
              300,
              pictured(host.picture(id)),
            ]);
            expect(pv.hover, "the hover kept for the next frame").toBe(hover);
            // The plot goes on; the copy stays, and takes no command to follow.
            host.commands.run("follow", { on: id });
            const late = host.copy(id),
              lately = late.view(late.id!),
              shows = host.view(id).range(hub.now(clock.now()));
            expect(
              [lately.live, lately.range(now + 9)],
              "a copy of a plot that follows live, paused where it was",
            ).toEqual([false, shows]);
            late.dispose();
            expect([
              copy.commands.run("follow", { on: cid }),
              copy.commands.run("pause", { on: cid }),
              view.live,
              host.view(id).live,
              view.range(now + 9),
            ]).toEqual([false, false, false, true, stretch]);
            await w.draw();
            const was = w.state();
            for (const edit of edits) {
              const before = JSON.stringify([
                copy.ws.tabs,
                copy.colors.picked,
                view.state(),
              ]);
              edit(copy, cid);
              await w.frames(2);
              if (edit === EDITS[3] || edit === EDITS[6] || edit === EDITS[7])
                expect(
                  JSON.stringify([
                    copy.ws.tabs,
                    copy.colors.picked,
                    view.state(),
                  ]),
                  "the copy changed",
                ).not.toBe(before);
            }
            expect(w.state(), "the page as it was").toBe(was);
          },
        ),
        { numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 10) },
      );
    });

    it("has a menu of what it can do alone, and is never a monitor, however small", async () => {
      const w = await staged({ width: 300, height: 140 }, [KEYS]),
        { copy, cid } = w,
        P = copy.pv(cid)!.geo!.plot;
      expect([
        monitorOf({ width: 300, height: 140 }, "overlay", 2),
        one(".plot-card").matches(".monitor"),
        copy.pv(cid)!.geo!.head,
      ]).toEqual([true, false, -Infinity]);
      copy.pv(cid)!.overlay.dispatchEvent(
        new MouseEvent("contextmenu", {
          bubbles: true,
          cancelable: true,
          clientX: P.x + P.w * 0.6,
          clientY: P.y + P.h * 0.6,
          button: 2,
        }),
      );
      await settle();
      const rows = [
          ...document.querySelectorAll<HTMLElement>(
            "[role^=menuitem][data-command]",
          ),
        ].map((m) => m.dataset.command),
        unhosted = COMMANDS.filter((c) =>
          c.needs?.some((n) => HOSTED.includes(n)),
        ).map((c) => c.id);
      expect([
        rows.length > 2,
        rows.filter((c) => unhosted.some((u) => u === c)),
      ]).toEqual([true, []]);
      expect(
        [...document.querySelectorAll("[data-slot=context-menu-label]")].map(
          text,
        ),
      ).toEqual(["Cursors", "Show"]);
    });

    it("reads its own windows of the hub’s history as finely as its picture shows them, at each size it takes, and has the hub hold it once the plot goes on", async () => {
      const w = await staged({ width: 500, height: 320, pixelRatio: 3 }, [
          KEYS,
        ]),
        { copy, cid, host, id, hub } = w;
      const size = fc.record({
        width: fc.integer({ min: 200, max: 900 }),
        height: fc.constant(320),
        pixelRatio: fc.constantFrom(1, 2, 3, 4),
        scale: fc.constantFrom(null, 0.25, 1),
      });
      await fc.assert(
        fc.asyncProperty(size, async (to) => {
          w.windows.mockClear();
          await w.resize(to);
          // Two points a CSS px, and one a device pixel, at the least.
          const [x0, x1] = copy.view(cid).range(0),
            reads = w.windows.mock.calls.filter(
              ([r]) => r.t0 <= x0 && r.t1 >= x1,
            );
          if (reads.length)
            expect(new Set(reads.map(([r]) => r.width))).toEqual(
              new Set([to.width * Math.max(2, to.pixelRatio)]),
            );
          const picture = copy.picture(cid);
          expect([picture.width, picture.height]).toEqual([
            to.width * to.pixelRatio,
            320 * to.pixelRatio,
          ]);
          expect(copy.pv(cid)!.drawn!.plans.map((p) => p.fromWindow)).toEqual([
            true,
            true,
          ]);
        }),
        { numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 10) },
      );
      // At a new ratio alone, too, once no read waits its turn.
      await w.resize({ width: 640, pixelRatio: 1 });
      w.time.advance(1000);
      await settle();
      w.windows.mockClear();
      await w.resize({ pixelRatio: 4 });
      expect(w.windows.mock.calls.at(-1)?.[0].width).toBe(640 * 4);
      host.commands.run("follow", { on: id });
      expect([
        hub.holding,
        hub.session.windows.has(id),
        hub.session.windows.has(cid),
      ]).toEqual([true, false, true]);
    });

    it("is laid out at its size with room for its figure’s bands, each text of the figure in its own, however small a scale shows it", async () => {
      const words = fc.constantFrom<string[]>(
          "",
          "one",
          "some words",
          "a line of words as long as half a figure is",
        ),
        w = await staged({ width: 480, height: 320 }, [KEYS], {
          fields: [{ legend: true }],
        }),
        { copy, cid } = w;
      const figures = fc.record({
        title: words,
        xLabel: words,
        caption: fc.option(fc.record({ left: words, right: words })),
      });
      await fc.assert(
        fc.asyncProperty(
          figures,
          fc.integer({ min: 240, max: 700 }),
          fc.constantFrom(1, 2),
          fc.constantFrom(null, 0.25, 0.5),
          fc.boolean(),
          async (figure, width, pixelRatio, scale, dark) => {
            copy.colors.dark = dark;
            await w.resize({ width, pixelRatio, figure, scale: null });
            const whole = pictured(copy.picture(cid, { figure }));
            await w.resize({ scale });
            expect(
              pictured(copy.picture(cid, { figure })),
              "the picture, whatever the scale",
            ).toBe(whole);
            const [across, down, ...calls]: [number, number, ...unknown[][]] =
              JSON.parse(whole);
            expect(
              one(".pinned-legend .val"),
              "a bare legend has no values",
            ).toBe(null);
            expect([across, down]).toEqual([
              width * pixelRatio,
              320 * pixelRatio,
            ]);
            const shown =
              document.querySelector<HTMLCanvasElement>(".stage-shown");
            if (scale)
              expect([
                shown!.width,
                shown!.height,
                shown!.style.width,
                shown!.style.height,
              ]).toEqual([
                Math.round(width * scale),
                Math.round(320 * scale),
                `${width * scale}px`,
                `${320 * scale}px`,
              ]);
            else expect(shown).toBe(null);
            expect([...one(".stage-box").classList].slice(1, 2)).toEqual([
              dark ? "dark" : "light",
            ]);
            // The bands: the title's above the plot; its x label's and the caption's below, the caption's sides on a line each where one holds not both.
            const { left = "", right = "" } = figure.caption ?? {},
              both =
                left &&
                right &&
                6 * (left.length + right.length) + BANDS.caption.gap >
                  width - 2 * BANDS.caption.side
                  ? 2
                  : left || right
                    ? 1
                    : 0;
            const top = figure.title ? 26 : 0,
              bottom = (figure.xLabel ? 16 : 0) + (both ? 6 + 15 * both : 0),
              P = copy.pv(cid)!.geo!.plot;
            expect(one(".stage-box").style.height).toBe(
              `${320 - top - bottom}px`,
            );
            const texts = calls
                .filter(
                  ([name, s]) =>
                    name === "fillText" &&
                    [figure.title, figure.xLabel, left, right].includes(
                      String(s),
                    ),
                )
                .map(([, ...at]) => at),
              foot = 320 - bottom;
            const under = foot + (figure.xLabel ? 16 : 0) + 3 + 11;
            expect(texts).toEqual(
              [
                [figure.title, width / 2, 18],
                [figure.xLabel, P.x + P.w / 2, foot + 11],
                [left, 8, under],
                [right, width - 8, under + (both === 2 ? 15 : 0)],
              ].filter(([s]) => s),
            );
          },
        ),
        { numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 5) },
      );
    });

    it("is refused a picture past the browser’s largest canvas, or with no room for the plot", async () => {
      const { copy, cid } = await staged({ width: 300, height: 140 }, [KEYS]),
        ask = (width: number, height: number, ratio = 1) =>
          copy.pictureRefused(cid, {
            width,
            height,
            ratio,
            figure: { title: "A title", xLabel: "", caption: null },
          });
      expect([
        ask(300, 140),
        ask(LARGEST, 140),
        ask(LARGEST + 1, 140),
        ask(300, LARGEST + 1),
        ask(LARGEST / 2 + 1, 140, 2),
        ask(300, 26),
      ]).toEqual([
        null,
        null,
        "Too large for this browser",
        "Too large for this browser",
        "Too large for this browser",
        "Too small",
      ]);
    });
  },
);
