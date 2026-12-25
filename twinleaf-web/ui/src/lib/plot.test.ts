// What plot.ts works out of numbers alone, each by one property over random
// input: an axis's ticks and their texts, its columns, where a plot's points
// come from, the grid of device px it moves on and a y range that fits
// itself; where a tag lies in its lane; what a plot draws of a spectrum and
// of a capture; and the stretch of time a view shows, whatever is done to it.
// What a page of plots does with them is timeview.sim.test.ts's, and what one
// plot draws cursors.sim.test.ts's.
import { scaleLinear, scaleLog } from "d3-scale";
import { expect, it } from "vitest";
import fc from "fast-check";
import {
  keyOf,
  serveCaptures,
  showCaptures,
} from "../../tests/harness/captures.js";
import { message, trace } from "../../tests/fixtures/hub.js";
import { HISTORY_SPANS } from "./constants.ts";
import { tagSlot } from "./cursorlayer.ts";
import { Hub } from "./hub.svelte.ts";
import { allMet } from "./machine.ts";
import {
  F_AUTO,
  PlotView,
  View,
  Y_AUTO,
  Y_FOLLOW,
  axisSlots,
  blurred,
  followY,
  laneTicks,
  onPixelGrid,
  pickLevel,
  pickSource,
  rowCounts,
  tickTexts,
  timeAxis,
} from "./plot.ts";
import { Points } from "./session.svelte.ts";
import { axisFormat, numberText, spanText, tickText } from "./units.ts";
import { WINDOW_LIMITS } from "./window.ts";
import type { LaidTag } from "./cursorlayer.ts";
import type { Following, Slice, Span, ViewState } from "./plot.ts";
import type { AxisFormat } from "./units.ts";

/** A number from `min` to `max`, any part of it as likely as another. */
const real = (min: number, max: number) =>
  fc.integer({ min: 0, max: 1e9 }).map((n) => min + ((max - min) * n) / 1e9);
/** A span of time, from 2 ms to a day, or of any size, spread evenly over its decades. */
const spread = (min: number, max: number) =>
  real(Math.log10(min), Math.log10(max)).map((e) => 10 ** e);
/** A signal's points at times `xs`. */
function points(xs: number[], ys = xs.map(() => 0)) {
  const p = new Points();
  p.push(xs, ys);
  return p;
}

it("counts the samples in view by the row each is in, those past the rows left out, once two are in view", () =>
  fc.assert(
    fc.property(
      fc.array(fc.constantFrom(-0.5, 0.05, 0.15, 0.95, 1.5, NaN), {
        maxLength: 12,
      }),
      fc.nat(6),
      fc.nat(13),
      (ys, from, to) => {
        const rowOf = (y: number) => Math.floor(y * 10),
          seen = ys.slice(from, to),
          counts = Array.from(
            { length: 10 },
            (_, r) => seen.filter((y) => rowOf(y) === r).length,
          ),
          max = Math.max(...counts);
        const got = rowCounts(
          points(
            ys.map((_, i) => i / 1000),
            ys,
          ),
          from / 1000,
          to / 1000,
          rowOf,
          10,
        );
        expect(got && [[...got.counts], got.max]).toEqual(
          seen.length > 1 && max ? [counts, max] : null,
        );
      },
    ),
  ));

it("blurs a row into a bell about it, full where it is, and an empty column into none", () =>
  fc.assert(
    fc.property(
      fc.integer({ min: 1, max: 30 }),
      fc.nat(29),
      fc.integer({ min: 1, max: 4 }),
      fc.nat(5),
      (n, at, sigma, count) => {
        const column = Array.from({ length: n }, (_, i) =>
          i === at % n ? count : 0,
        );
        blurred(column, sigma).forEach((v, i) =>
          expect(v).toBeCloseTo(
            count && Math.abs(i - (at % n)) <= 3 * sigma
              ? Math.exp(-(((i - (at % n)) / sigma) ** 2) / 2)
              : 0,
            6,
          ),
        );
      },
    ),
  ));

it("puts axes left and right in turn, or where each was put, two a side and no more", () =>
  fc.assert(
    fc.property(
      fc.array(fc.constantFrom("left", "right", "none", undefined), {
        maxLength: 7,
      }),
      (put) => {
        const on = (side: string) =>
          put
            .flatMap((is, i) =>
              (is ?? ["left", "right", "left", "right"][i]) === side
                ? [`s${i}`]
                : [],
            )
            .slice(0, 2);
        expect(
          axisSlots(
            put.map((_, i) => `s${i}`),
            Object.fromEntries(
              put.flatMap((side, i) => (side ? [[`s${i}`, side]] : [])),
            ),
          ),
        ).toEqual({ left: on("left"), right: on("right") });
      },
    ),
  ));

/** A lane of an axis, as often as not too short for numbers, and how far they may reach past its top and foot, in px: 2 toward the next lane, 6 and 7 at the plot's, 8 short of it under a floating header. */
const lane = fc.record({
    y: real(0, 800),
    h: fc.oneof(
      fc.integer({ min: 1, max: 60 }),
      fc.integer({ min: 1, max: 400 }),
    ),
  }),
  reach = fc.record({
    above: fc.constantFrom(2, 6, -8),
    below: fc.constantFrom(2, 7),
  });

it("numbers each tick of an axis, or each second, fifth or so from zero, as many as read apart between two lanes, and never one alone", () =>
  fc.assert(
    fc.property(
      fc.oneof(real(-1e6, 1e6), real(-9, 9)),
      spread(1e-6, 1e6),
      lane,
      reach,
      (lo, span, lane, reach) => {
        const sy = scaleLinear()
            .domain([lo, lo + span])
            .range([lane.y + lane.h, lane.y]),
          { grid, labels } = laneTicks(sy, lane, undefined, reach),
          step = Number((grid[1] - grid[0]).toPrecision(1));
        expect(grid).toEqual(sy.ticks(Math.max(3, lane.h / 40)));
        // A number is written from 5 px over its tick to 7 under it, the px it may be drawn lower with it, 2 px clear of the next.
        const every = (k: number, above: number, below: number) =>
          grid.filter(
            (v) =>
              Math.round(v / step) % k === 0 &&
              sy(v) - 5 >= lane.y - above &&
              sy(v) + 7 <= lane.y + lane.h + below,
          );
        const k = [1, 2, 5, 10, 20, 50, 100].find(
          (k) =>
            every(k, Math.min(2, reach.above), 2)
              .map(sy)
              .every(
                (y, i, all) => all.length > 1 && (!i || all[i - 1] - y >= 14),
              ) && every(k, Math.min(2, reach.above), 2).length,
        );
        expect(labels, `every ${k}th`).toEqual(
          k ? every(k, reach.above, reach.below) : [],
        );
      },
    ),
    // Ticks far from zero, whose difference is a hundredth of a step off or more, room for one number and not two, and a range from one tick to another at a plot's top and foot.
    {
      examples: [
        [
          -133677.19401357145,
          3.0714247259311385e-5,
          { y: 0, h: 43 },
          { above: 2, below: 2 },
        ],
        [
          8163.309400000001,
          3.3913043307620683e-4,
          { y: 0, h: 26 },
          { above: 2, below: 2 },
        ],
        [0, 3.2, { y: 0, h: 30 }, { above: 2, below: 2 }],
        [0, 1, { y: 0, h: 200 }, { above: 6, below: 7 }],
      ],
      numRuns: 1000,
    },
  ));

it("writes the ticks of an axis on Auto as its scale does, or in the notation set, each as its value, no two alike, a log axis at its decades alone", () => {
  fc.assert(
    fc.property(
      fc.oneof(real(-1e6, 1e6), real(-9, 9)),
      spread(1e-6, 1e6),
      fc.integer({ min: 40, max: 800 }),
      fc.boolean(),
      fc.constantFrom(null, 2, 3, 5),
      fc.constantFrom("auto", "plain", "exp"),
      (at, span, h, log, digits, notation) => {
        const lo = log ? 10 ** ((Math.abs(at) % 6) - 3) : at,
          sy = (log ? scaleLog() : scaleLinear())
            .domain([lo, log ? lo * (1 + span) : lo + span])
            .range([h, 0]),
          decade = (v: number) => Number.isInteger(+Math.log10(v).toFixed(6));
        const { labels } = laneTicks(sy, { y: 0, h }, log ? decade : undefined),
          texts = tickTexts(labels, axisFormat({ digits, notation }), String, {
            log,
          });
        expect(
          !log || (labels.length !== 1 && labels.every(decade)),
          `${labels}`,
        ).toBe(true);
        if (digits === null && notation === "auto")
          expect(texts).toEqual(labels.map(String));
        // Rounded to its digits, or to as few as tell the ticks apart, which three or more do to within their step.
        else
          texts.forEach((t, i) =>
            expect(
              Math.abs(parseFloat(t) - labels[i]) <=
                (log
                  ? labels[i]
                  : Math.max(
                      1.001 * (labels[1] - labels[0]),
                      digits || labels.length < 3
                        ? (5 * Math.max(...labels.map(Math.abs))) /
                            10 ** (digits ?? 1)
                        : 0,
                    )) &&
                t.includes("e") ===
                  (notation === "exp" || (log && notation === "auto")),
              `${t} of ${labels}`,
            ).toBe(true),
          );
        expect(new Set(texts).size, `${texts}`).toBe(labels.length);
      },
    ),
  );
  const plain: [number[], Partial<AxisFormat>, string | null, string][] = [
    // Ticks two figures would write alike take as many as tell them apart, and all take the decimals of the largest.
    [
      [100, 100.01, 100.02],
      { digits: 2, notation: "plain" },
      null,
      "100.00 100.01 100.02",
    ],
    [[0, 0.5, 1], { digits: 3 }, null, "0.00 0.50 1.00"],
    // Along x, in units, with the prefix their size gives them.
    [[500, 1000, 1500], { digits: 2 }, "Hz", "500 Hz 1.0 kHz 1.5 kHz"],
    [[500, 1000, 1500], { notation: "plain" }, "Hz", "500 Hz 1000 Hz 1500 Hz"],
    [[2e-4, 4e-4], { notation: "exp" }, "s", "2e-4 s 4e-4 s"],
    [[250e-6, 500e-6], { digits: 3 }, "s", "250 µs 500 µs"],
  ];
  for (const [ticks, f, x, reads] of plain)
    expect(tickTexts(ticks, axisFormat(f), String, { x }).join(" ")).toBe(
      reads,
    );
  expect([
    ...[0, 250e-6, 1e-3, 1.5e-3].map((v) => tickText(v, "s")),
    tickText(400, "samples"),
    tickText(0.5, ""),
  ]).toEqual(["0 s", "250 µs", "1 ms", "1.5 ms", "400 samples", "0.5"]);
});

it("writes a value at each place of a plot, on Auto, to the digits of the place", () => {
  const reads = Object.entries({
    ...Y_AUTO,
    x: { time: F_AUTO.span, spectrum: F_AUTO.at },
  }).map(
    ([place, { time, spectrum }]) =>
      `${place}: ${time ? `${numberText(1234.5678, time, "V")}, ` : ""}${numberText(1234.5678, spectrum, "V")}`,
  );
  expect(reads).toEqual([
    "tag: 1235 V, 1.23e+3 V",
    "value: 1.235 kV, 1.235e+3 V",
    "legend: 1234.6 V, 1.235e+3 V",
    "floor: 1.23e+3 V",
    "x: 1.235 kV, 1235 V",
  ]);
});

it("marks a time axis in order across its view, each tick named by what changed at it on the clock, or in its device’s own seconds", () => {
  fc.assert(
    fc.property(
      fc.boolean(),
      real(0, 1e6),
      spread(0.002, 86400),
      real(2, 32),
      (unix, at, span, n) => {
        const x0 = unix ? 1.7e9 + at / 7 : at,
          axis = timeAxis(unix ? "unix" : "zero"),
          ticks = axis.ticks(x0, x0 + span, n),
          step = Math.max(...ticks.map((t, i) => t - (ticks[i - 1] ?? x0)));
        // To the millisecond a clock reads to.
        expect(
          ticks.every(
            (t, i) =>
              t >= x0 - 5e-4 &&
              t <= x0 + span + 5e-4 &&
              (!i || t > ticks[i - 1]),
          ) && ticks.length <= 2.3 * n + 2,
          `${ticks} from ${x0}`,
        ).toBe(true);
        if (n >= 4 && span >= 0.01)
          expect(
            ticks.length > 1 && x0 + span - ticks.at(-1)! <= 1.01 * step,
            `${ticks} to ${x0 + span}`,
          ).toBe(true);
        const labels = ticks.map(axis.label);
        if (!unix)
          return void expect([
            labels.map((l) => `${parseFloat(l)} s`),
            labels.every(
              (l, i) => Math.abs(parseFloat(l) - ticks[i]) < step / 100,
            ),
          ]).toEqual([labels, true]);
        const clock = (t: number) =>
          ((d) =>
            `${d.toTimeString().slice(0, 8)}${d.toISOString().slice(19, 23)}`)(
            new Date(Math.round(t * 1000)),
          );
        expect(labels).toEqual(
          ticks
            .map(clock)
            .map((c) =>
              !c.endsWith(".000")
                ? c.slice(8)
                : c.slice(6, 8) !== "00"
                  ? c.slice(5, 8)
                  : c.slice(0, 5),
            ),
        );
        expect(axis.readout(x0)).toBe(clock(x0));
      },
    ),
  );
  expect(
    [119, 120, 9000, 2 * 86400, Infinity, ...HISTORY_SPANS]
      .map(spanText)
      .join(),
  ).toBe(
    "119 s,2 min,2.5 h,2 days,forever,60 s,5 min,10 min,30 min,60 min,4 h,24 h",
  );
});

it("draws the coarsest level with four points a px and a quarter to spare, or the one it drew while that has four, or, where that does not reach back, the next that does", () =>
  fc.assert(
    fc.property(
      fc.nat(90_000),
      fc.tuple(real(0, 1), real(0, 1)),
      fc.constantFrom(0, 0, 0, 1, 2),
      fc.integer({ min: 1000, max: 100_000 }),
      fc.nat(2),
      (start, lead, dropped, wide, was) => {
        // Three levels to 100 s, each a quarter as fine as the last, begun within a point of its own of the finest; of the finest, one or two have dropped all but the last 5 s and 20 s.
        const from = start / 1000,
          x0 = 100 - wide / 1000,
          levels = [0, lead[0] * 0.04, lead[1] * 0.16].map((by, k) =>
            points(
              Array.from(
                { length: 10_001 >> (2 * k) },
                (_, i) => 100 - 0.01 * 4 ** k * i,
              )
                .reverse()
                .filter((x) => x >= (k < dropped ? 95 - 15 * k : from - by)),
            ),
          );
        const k = pickLevel(levels, x0, 100, 100, was),
          n = (k: number) =>
            levels[k].x
              .subarray(levels[k].start, levels[k].end)
              .filter((x) => x >= x0 && x < 100).length / 100,
          good = (k: number) =>
            (k === 0 || n(k) >= 4) && (k === 2 || n(k + 1) < 5);
        const first = (k: number) => levels[k].xAt(levels[k].absStart);
        if (dropped)
          expect(
            first(k) < Math.max(x0, from + 0.12 * 4 ** k) + 1e-9 &&
              (k === 0 || n(k) >= 4 || first(k - 1) > x0),
            `level ${k}`,
          ).toBe(true);
        else
          expect(
            good(was) ? k === was : good(k),
            `level ${k} after ${was}, of ${[0, 1, 2].map(n)} a px`,
          ).toBe(true);
      },
    ),
    { numRuns: 500 },
  ));

it("draws from what spans the most columns of the view, of those from the raw rows or the most points in it, and of those from the first", () =>
  fc.assert(
    fc.property(
      fc.array(
        fc.record({
          from: fc.oneof(
            fc.integer({ min: -5, max: 5 }),
            fc.integer({ min: -900, max: 900 }),
          ),
          to: fc.oneof(
            fc.integer({ min: 995, max: 1005 }),
            fc.integer({ min: 100, max: 1900 }),
          ),
          n: fc.oneof(fc.constantFrom(0, 1, 1000), fc.nat(3000)),
          ratio: fc.constantFrom(1, 8, undefined),
        }),
        { minLength: 1, maxLength: 4 },
      ),
      (made) => {
        // 0 to 100 s over 200 columns, each starting and ending on a tenth of a second.
        const held = made.map(({ from, to, n, ratio }) =>
          Object.assign(
            points(
              Array.from(
                { length: n },
                (_, i) =>
                  (from + (Math.max(0, to - from) * i) / Math.max(1, n - 1)) /
                  10,
              ),
            ),
            { ratio },
          ),
        );
        const columns = (s: Points) =>
            s.length
              ? Math.max(
                  0,
                  Math.round(
                    2 *
                      (Math.min(s.xAt(s.absEnd - 1), 100) -
                        Math.max(s.xAt(s.absStart), 0)),
                  ),
                )
              : 0,
          across = (s: (typeof held)[number]) =>
            s.ratio === 1 && s.length
              ? Infinity
              : s.x.subarray(s.start, s.end).filter((x) => x >= 0 && x < 100)
                  .length;
        expect(held.indexOf(pickSource(held, 0, 100, 200))).toBe(
          held
            .map((s, i) => ({ s, i }))
            .sort(
              (a, b) =>
                columns(b.s) - columns(a.s) ||
                across(b.s) - across(a.s) ||
                a.i - b.i,
            )[0].i,
        );
      },
    ),
    { numRuns: 300 },
  ));

it("moves a live view by whole device px, less than one behind it and as wide, so a column whose points did not change draws the same", () => {
  fc.assert(
    fc.property(
      real(1.7e9, 1.8e9),
      spread(0.002, 3600),
      fc.integer({ min: 100, max: 4000 }),
      fc.array(real(0, 3), { maxLength: 60 }),
      (x0, span, width, moves) => {
        // Times so far from zero resolve to a quarter of a microsecond, and a column of a narrow view is hardly wider.
        const px = span / width,
          hair = 4 * Number.EPSILON * 1.8e9;
        let was = onPixelGrid(x0, x0 + span, width)[0];
        for (const by of [0, ...moves]) {
          const [a, b] = onPixelGrid((x0 += by * px), x0 + span, width),
            went = (a - was) / px;
          expect(
            Math.abs(b - a - span) <= hair &&
              x0 - a >= -hair &&
              x0 - a < px + hair &&
              a >= was &&
              Math.abs(went - Math.round(went)) * px <= hair,
            `${a} to ${b} of ${x0}, after ${was}`,
          ).toBe(true);
          was = a;
        }
      },
    ),
  );
  expect(
    [onPixelGrid(5, 5, 100), onPixelGrid(0, 10, 0)],
    "with no width",
  ).toEqual([
    [5, 5],
    [0, 10],
  ]);
});

it("fits y to all that shows: a bound moves out at once, past what passed it, comes in once the data have left it loose for the settling time, and else is still", () =>
  fc.assert(
    fc.property(
      fc.array(
        fc.tuple(
          fc.integer({ min: -30, max: 30 }),
          fc.integer({ min: 1, max: 40 }),
          fc.constantFrom(1, 5, 60, 124, 126, 250),
        ),
        { minLength: 1, maxLength: 12 },
      ),
      (shows) => {
        /** The bounds of a fit to [lo, hi], or `past` it by a tenth more. */
        const fit = ([lo, hi]: number[], past = 0): [number, number] => [
            lo - (0.08 + past) * (hi - lo),
            hi + (0.08 + past) * (hi - lo),
          ],
          since = [Infinity, Infinity];
        const st: Following = {
          auto: true,
          range: fit([-1, 1]),
          goal: fit([-1, 1]),
          loose: [null, null],
        };
        [
          [-1, 1],
          ...shows.flatMap(([lo, by, frames]) =>
            Array.from({ length: frames }, () => [lo / 10, (lo + by) / 10]),
          ),
        ].forEach((now, f) => {
          const was = [...st.goal],
            from = [...st.range];
          followY(st, now[0], now[1], f * 16);
          for (const [i, out] of [-1, 1].entries()) {
            const says = `frame ${f}: ${from} to ${st.range}, for ${st.goal}, by ${now}`,
              passed = (now[i] - was[i]) * out > 0;
            since[i] =
              !passed &&
              (was[i] - fit(now)[i]) * out > Y_FOLLOW.slack * (was[1] - was[0])
                ? Math.min(since[i], f)
                : Infinity;
            const comes = (f - since[i]) * 16 >= Y_FOLLOW.settleMs;
            if (comes) since[i] = Infinity;
            expect(st.goal[i], says).toBeCloseTo(
              passed ? fit(now, 0.116)[i] : comes ? fit(now)[i] : was[i],
              9,
            );
            // It holds what shows all the way in, and never turns back.
            expect(
              (st.range[i] - now[i]) * out >= 0 &&
                (passed
                  ? st.range[i] === st.goal[i]
                  : (st.range[i] - st.goal[i]) * out >= 0 &&
                    (from[i] - st.range[i]) * out >= 0),
              says,
            ).toBe(true);
          }
        });
      },
    ),
  ));

/** What a view shows: whether it follows live, and from when to when. */
interface Look {
  live: boolean;
  a: number;
  b: number;
}
const width = ({ a, b }: Look) => b - a,
  near = (p: number, q: number) =>
    Math.abs(p - q) < 1e-9 * Math.max(1, Math.abs(q));
/** The narrowest a view goes, and the widest while the hub says nothing; the widest live, as the page's levels keep; and how far a live one trails the clock. In seconds. */
const [NARROWEST, UNTOLD] = WINDOW_LIMITS,
  LIVE = 90,
  DELAY = 0.15;

/** What a view was: to be shown again, and to be told from. */
type Was = Pick<Watched, "window" | "asked" | "paused"> & {
  state: ViewState;
  look: Look;
};

/** A view on a hub that says nothing yet, and what is to be so of it. */
class Watched {
  clock = 2000;
  hub: ReturnType<View["held"]> = {
    oldest: null,
    dropped: false,
    history: null,
  };
  view = Object.assign(
    new View({ now: () => this.clock, liveSeconds: () => LIVE }),
    { held: () => this.hub },
  );
  /** The window it is to go live at, and the seconds asked of it live. */
  window = 10;
  asked = 10;
  /** When it paused, and the hub's History setting then. */
  paused: { at: number; history: number | null } = { at: 0, history: null };
  /** What it was before each step, and the one of them shown again. */
  past: Was[] = [];
  again: Was | null = null;
  /** Whether it was moved as it was shown again, for the hub had dropped its start. */
  moved = false;
  get newest() {
    return this.clock - DELAY;
  }
  look(): Look {
    const [a, b] = this.view.range(this.clock);
    return { live: this.view.live, a, b };
  }
  /** The oldest and the newest it can show: what is held, and no longer than History is, nor was as it paused. */
  limits(): Span {
    const {
        hub: { oldest, history },
        paused,
        view: { live },
      } = this,
      hi = live ? this.newest : paused.at,
      lo =
        oldest === null
          ? -Infinity
          : Math.max(
              oldest,
              hi -
                Math.min(
                  history ?? Infinity,
                  live ? Infinity : (paused.history ?? Infinity),
                ),
            );
    return [lo < hi ? lo : -Infinity, hi];
  }
}

/** One thing done to a view: by how much, and at which shares of its width. */
interface How {
  by: number;
  at: number;
  to: number;
}
/** What is done to a view, and by how much. */
const STEPS: Record<
  string,
  [by: number[], (w: Watched, how: How, was: Look) => void]
> = {
  zoom: [[1e-9, 0.5, 2, 1e9], ({ view }, { by, at }) => view.zoom(by, at, 0)],
  pan: [[-50, -0.5, 0.5, 50], ({ view }, { by }) => view.pan(by, 0)],
  window: [[1e-4, 5, 70, 1e5], ({ view }, { by }) => view.setSpan(by)],
  range: [[0], ({ view }, how, was) => view.show(...rangeOf(was, how), 0)],
  pause: [[0], ({ view }) => view.pause(0)],
  play: [[0], ({ view }) => view.follow()],
  "follow live": [[0], ({ view }) => view.follow(true)],
  // Time passes, or, as a device starts over, goes back.
  time: [[1, 100, 1000, -500], (w, { by }) => (w.clock += by)],
  // The hub says how many seconds it holds, or nothing, whether it has dropped any, and its History setting.
  hub: [
    [0.001, 40, 500, Infinity],
    (w, { by, at, to }) =>
      (w.hub = {
        oldest: by === Infinity ? null : w.newest - by * (1 + to),
        dropped: to < 0.5,
        history: [null, 20, 300][Math.ceil(2 * at)],
      }),
  ],
  "show again": [
    [0],
    (w, { at }) => {
      const { state, window, asked, paused } = (w.again =
        w.past[Math.round(at * (w.past.length - 1))]);
      w.view.restore(state, 0);
      w.moved = w.view.startHeld(0);
      Object.assign(w, {
        window,
        asked,
        paused: {
          ...paused,
          at: Math.max(Math.min(paused.at, w.newest), w.look().b),
        },
      });
    },
  ],
};
/** The range asked for of a view that shows `was`, within the 100 s before its end and the 30 s after. */
const rangeOf = ({ b }: Look, { at, to }: How): Span => [
  b - 100 + 130 * Math.min(at, to),
  b - 100 + 130 * Math.max(at, to),
];

/** What `step` made of what the view showed, the oldest and the newest it can show now, and the widest that lets it be. */
interface Done extends How {
  step: string;
  w: Watched;
  was: Look;
  now: Look;
  lo: number;
  hi: number;
  room: number;
}
/** Whether a view has come to an end of what it can show. */
const ended = ({ w, now, lo, hi }: Done) =>
  near(now.a, lo) || near(now.b, hi) || near(now.b, w.newest);
/** What holds of a view after each step, or null where it says nothing. */
const LAWS: Record<string, (d: Done) => boolean | null> = {
  "a live view ends at the newest samples, and a paused one no later than it paused, nor than the newest as it is shown again":
    ({ step, w, now, hi }) =>
      now.live
        ? now.b === hi
        : now.b <= (step === "show again" ? w.newest : hi) + 1e-9,
  "a live view shows the seconds asked of it, or all that is held while that is less":
    ({ w, now, room }) =>
      now.live ? near(width(now), Math.min(w.asked, room)) : null,
  "a view goes live at the window it last showed live, or was set to": ({
    w,
  }) => near(w.view.window, w.window),
  "a view moved starts no earlier than is held": ({ step, w, now, lo }) =>
    ["time", "hub", "pause"].includes(step) || w.moved
      ? null
      : now.a >= lo - 1e-9 || near(width(now), NARROWEST),
  "time and the hub move no paused view": ({ step, was, now }) =>
    (step === "time" || step === "hub") && !was.live
      ? now.a === was.a && now.b === was.b
      : null,
  "a zoom in on a moment, short of the newest 15 % of the plot, and a pan back pause a view, and no other zoom or pan does":
    ({ step, by, at, was, now }) =>
      step === "zoom" || step === "pan"
        ? now.live ===
          (was.live && (step === "zoom" ? by > 1 || at >= 0.85 : by > 0))
        : null,
  "a zoom is as much wider or narrower as asked, from the narrowest to all there is, and live to what the levels keep":
    ({ step, by, was, now, room }) =>
      step === "zoom"
        ? near(
            width(now),
            Math.max(
              NARROWEST,
              Math.min(
                width(was) * by,
                now.live ? LIVE : Infinity,
                room < Infinity ? room : UNTOLD,
              ),
            ),
          )
        : null,
  "what is under the pointer stays there as one zooms a paused view, as far as there is history":
    (d) =>
      d.step === "zoom" && !d.now.live
        ? near(d.now.a + d.at * width(d.now), d.was.a + d.at * width(d.was)) ||
          ended(d)
        : null,
  "a pan goes as many spans as asked, as far as there is history": (d) =>
    d.step === "pan" && !d.now.live
      ? near(width(d.now), Math.min(width(d.was), d.room)) &&
        (near(d.now.a, d.was.a + d.by * width(d.was)) || ended(d))
      : null,
  "a window set on a paused view shows, ending where the view did": (d) =>
    d.step === "window" && !d.was.live
      ? !d.now.live &&
        near(width(d.now), Math.min(Math.max(NARROWEST, d.by), d.room)) &&
        (near(d.now.b, d.was.b) || ended(d))
      : null,
  "a range that is held is shown, paused, just as asked": (d) => {
    const [from, to] = rangeOf(d.was, d);
    return d.step !== "range" ||
      from < d.lo ||
      Math.max(to, from + NARROWEST) > d.hi
      ? null
      : !d.now.live &&
          near(d.now.a, from) &&
          near(width(d.now), Math.max(NARROWEST, to - from));
  },
  "a pause holds what shows, and a view played or followed is live, with no time it paused at":
    ({ step, w, was, now }) =>
      step === "pause"
        ? !now.live && near(now.a, was.a) && near(now.b, was.b)
        : step === "play" || step === "follow live"
          ? now.live && w.view.pausedAt === null
          : null,
  "a view shown again is as it was, to the bit, while the hub holds that": ({
    step,
    w: { again, moved, newest, hub },
    now,
    lo,
  }) =>
    step !== "show again" ||
    again!.look.live ||
    again!.look.a < Math.max(lo, hub.oldest ?? lo) - 1e-9 ||
    again!.look.b > newest
      ? null
      : !moved && now.a === again!.look.a && now.b === again!.look.b,
};

/** Runs a random one seldom comes to: a view shown again whose start is gone, and paused ones as History is raised, which leaves them as wide as they were, and lowered, which brings them in. */
const STORIES: [step: string, by?: number, at?: number][][] = [
  [["pause"], ["time", 100], ["hub", 40], ["show again", 0, 0.3]],
  [
    ["hub", 500, 0.3],
    ["pause"],
    ["hub", 500, 1],
    ["zoom", 1e9],
    ["follow live"],
    ["window", 70],
    ["show again", 0, 0.3],
    ["zoom", 1e9],
    ["show again"],
    ["window", 70],
    ["pause"],
    ["hub", 500, 0.3],
    ["pan", -50],
  ],
];

it("a view shows what is asked of it of what is held, live or paused, and keeps its window through a pause", () => {
  const met = new Set<string>(),
    of = Object.entries(STEPS).map(([step, [by]]) =>
      fc.record({
        step: fc.constant(step),
        by: fc.constantFrom(...by),
        at: fc.constantFrom(0, 0.3, 0.8, 0.9, 1),
        to: real(0, 1),
      }),
    );
  fc.assert(
    fc.property(
      fc.array(fc.oneof(...of, of[0]), { minLength: 1, maxLength: 16 }),
      (steps) => {
        const w = new Watched();
        for (const { step, ...how } of steps) {
          const was = w.look(),
            [from, to] = w.limits();
          // A fault the runs step around: on a hub that holds less than the narrowest span, a zoom shows less than that.
          if (step === "zoom" && to - from < NARROWEST) continue;
          w.past.push({
            state: w.view.state(),
            look: was,
            paused: w.paused,
            window: w.window,
            asked: w.asked,
          });
          w.moved = false;
          STEPS[step][1](w, how, was);
          const now = w.look();
          if (was.live && !now.live && step !== "show again")
            w.paused = { at: w.newest, history: w.hub.history };
          // The window is what is set, or what a zoom leaves a live view showing.
          if (step === "window")
            w.window = w.asked = Math.min(LIVE, Math.max(NARROWEST, how.by));
          else if (step === "zoom" && now.live && !near(width(now), width(was)))
            w.window = w.asked = width(now);
          else if (step === "follow live") w.asked = w.window;
          else if (step === "play" && !was.live)
            w.asked = Math.min(LIVE, width(was));
          const [lo, hi] = w.limits(),
            room = Math.max(NARROWEST, hi - lo);
          for (const [law, holds] of Object.entries(LAWS)) {
            const ok = holds({ step, ...how, w, was, now, lo, hi, room });
            if (ok !== null) met.add(law);
            if (ok === false)
              expect.fail(
                `${law}: ${step} ${how.by} at ${how.at} took ${JSON.stringify([was, now])} of ${lo} to ${hi}, asked ${w.asked}, window ${w.window}`,
              );
          }
          met.add(w.moved ? "moved" : step);
        }
      },
    ),
    {
      numRuns: 1000,
      examples: STORIES.map((story) => [
        story.map(([step, by = 0, at = 0]) => ({ step, by, at, to: 0 })),
      ]),
    },
  );
  allMet([...Object.keys(STEPS), ...Object.keys(LAWS), "moved"], met);
});

it("lays a tag against its side of the lane, or in past the tags laid there at its height and those across the plot, no further than it must", () =>
  fc.assert(
    fc.property(
      fc.array(
        fc.record({
          side: fc.constantFrom("left", "right", null),
          below: fc.boolean(),
          cy: fc.nat(60),
          w: fc.integer({ min: 5, max: 60 }),
          h: fc.integer({ min: 10, max: 18 }),
          x: fc.nat(300),
        }),
        { maxLength: 12 },
      ),
      (tags) => {
        const lanes = [0, 110].map((y) => ({ x: 20, y, w: 300, h: 100 })),
          laid: LaidTag[] = [];
        for (const { side, below, cy, w, h, x } of tags) {
          const lane = lanes[+below],
            near = laid.filter(
              (t) =>
                t.lane === lane &&
                t.side !== (side === "left" ? "right" : "left") &&
                t.y < cy + h / 2 &&
                cy - h / 2 < t.y + t.h,
            ),
            tag = { lane, side, cy, x, y: cy - h / 2, w, h };
          if (!side) laid.push(tag);
          else {
            for (
              tag.x = side === "left" ? 21 : 319 - w;
              near.some((t) => tag.x < t.x + t.w + 2 && t.x < tag.x + w + 2);
            )
              tag.x += side === "left" ? 1 : -1;
            expect([tagSlot(laid, lane, side, cy, w, h), laid.at(-1)]).toEqual([
              tag.x,
              tag,
            ]);
          }
        }
      },
    ),
    { numRuns: 1000 },
  ));

it("draws of its signals those of its kind: a spectrum as it comes and a capture’s shots as its settings say, the same until one changes, and while paused what it showed", () => {
  const RPC = "fid.capture",
    step = fc.record(
      {
        comes: fc.boolean(),
        live: fc.boolean(),
        kind: fc.constantFrom("capture", "spectrum"),
        shots: fc.constantFrom("latest", "overlay", "average"),
        shotCount: fc.constantFrom(4, 16),
      },
      { requiredKeys: [] },
    );
  fc.assert(
    fc.property(fc.array(step, { maxLength: 12 }), (steps) => {
      const hub = new Hub(),
        view = new View(hub),
        cfg = {
          kind: "capture",
          captures: false,
          shots: "latest",
          shotCount: 4,
          keys: ["gone.b", "sine.a", keyOf(RPC)],
        };
      let n = 0,
        was: (Slice | null | undefined)[] = [],
        drew = "";
      // Shot n is of n, and so is its spectrum.
      const capture = {
        rpc: RPC,
        label: { name: RPC, units: "V", x_name: "Time", x_units: "s" },
        shot: () => ({
          number: n,
          type: 0x42,
          calibration: 1,
          x0: 1,
          dx: 1,
          elements: Float32Array.of(n, n),
          spectrum: { f: [5, 6], a: [n, n] },
        }),
      };
      hub.close();
      hub.text(message("hub", { id: "test", seq: 0 }));
      hub.text(trace({ id: 0, name: "sine.a", stream: "sine", column: "a" }));
      serveCaptures(hub, [capture]);
      const plot = (): PlotView =>
          Object.assign(Object.create(PlotView.prototype), {
            hub,
            view,
            config: () => cfg,
          }),
        pv = plot();
      for (const { comes, live = view.live, ...set } of [{}, ...steps]) {
        Object.assign(cfg, set);
        live ? view.follow() : view.pause(0);
        if (comes) {
          n++;
          showCaptures(hub, [capture]);
          hub.session.apply({
            kind: "spectra",
            seq: 0,
            spectra: [
              { id: 0, f: Float32Array.of(5), a: Float32Array.of(n), floor: 0 },
            ],
          });
        }
        // A paused view shows it on another plot too, as a copy is.
        const { kind, shots, shotCount } = cfg,
          on = live ? pv : plot(),
          signals = [false, true].flatMap((captures) => {
            Object.assign(cfg, { captures });
            return on.traces();
          }),
          now = signals.map((t) => on.sliceOf(t)),
          [line, shot] = now,
          draws = [n, kind, shots, shotCount].join();
        expect(signals.map((t) => t.key)).toEqual(cfg.keys.slice(1));
        if (!live || draws === drew)
          expect(
            now.every((s, i) => s === was[i]),
            `${draws}, after ${drew}`,
          ).toBe(true);
        else {
          const k = Math.min(n, shots === "latest" ? 1 : shotCount),
            of = Array.from({ length: k }, (_, i) => n - k + 1 + i),
            [x, power] = kind === "capture" ? [1, 1] : [5, 2],
            mean =
              (of.reduce((sum, i) => sum + i ** power, 0) / k) ** (1 / power);
          expect(line?.a[0]).toBe(n || undefined);
          expect(
            shot && [
              shot.f[0],
              shot.a[1],
              shot.number,
              shot.note,
              shot.under!.map((u) => [u.f[0], u.a[1]]),
            ],
          ).toEqual(
            n
              ? [
                  x,
                  Math.fround(shots === "average" ? mean : n),
                  n,
                  {
                    latest: "",
                    overlay: `last ${k} of ${shotCount}`,
                    average: `avg ${k} of ${shotCount}`,
                  }[shots],
                  shots === "overlay" ? of.slice(0, -1).map((i) => [x, i]) : [],
                ]
              : null,
          );
          drew = draws;
        }
        was = now;
      }
    }),
    { numRuns: 300 },
  );
});
