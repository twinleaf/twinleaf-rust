// What a plot's cursors need a browser for: the real mouse and Shift key on
// the page, the page's own readout of them, and what lies over what. Runs of
// a few steps on one page of three plots, with `looks` held to after each; what
// the cursors do by themselves is src/lib/cursors.sim.test.ts's. The steps:
// | step    | what it does                                                        |
// |---------|---------------------------------------------------------------------|
// | arrange | the first plot given a kind, a layout, a corner for its readout,    |
// |         | cursors, and a corner of the tab, a quarter of it or all            |
// | press   | a press on a cursor's line, tag or tab, with Shift held from before |
// |         | it, from its last move on or not at all, moved, and let go          |
// | menu    | a right-click on a cursor's tag or tab, and, on a tag, P or Shift+P |
// |         | in the plot menu's peaks submenu                                    |
import { expect, it } from "vitest";
import { commands } from "vitest/browser";
import fc from "fast-check";
import { openMenu, row } from "./harness/menus.js";
import {
  OPEN,
  centre,
  click,
  closeAll,
  editCursors,
  feed,
  frames,
  mountPage,
  pressKey,
  rested,
  rightClick,
  settle,
  until,
  wait,
  withExamples,
} from "./harness/page.js";
import * as clock from "../src/lib/clock.ts";
import { DRAG_START } from "../src/lib/constants.ts";
import { withX, withY, xOf } from "../src/lib/cursors.ts";
import { plotIds } from "../src/lib/layout.ts";

const SIGNALS = ["sine.sine", "aux.triangle"];
const CASES = [
  "readout at home",
  "readout moved",
  "readout hidden",
  "snapped",
  "moved freely",
  "click",
  "Shift+click",
  "dragged",
  "dragged with Shift",
  "axis popover",
  "peak from the submenu",
];

const place = fc.option(
  fc.oneof(
    fc.double({ min: 0, max: 1, noNaN: true }),
    fc.constantFrom(0, 0.5, 1, -0.3, 1.3),
  ),
);
const pair = fc.record({ a: place, b: place }),
  px = fc.integer({ min: -60, max: 60 });
const step = fc.oneof(
  fc.record({
    t: fc.constant("arrange"),
    kind: fc.constantFrom("time", "spectrum"),
    mode: fc.constantFrom("overlay", "independent", "stacked"),
    readoutAt: fc.record({
      x: fc.constantFrom(0, 1),
      y: fc.constantFrom(0, 1),
    }),
    share: fc.constantFrom(0.2, 0.5, 1),
    x: pair,
    y: pair,
  }),
  {
    weight: 3,
    arbitrary: fc.record({
      t: fc.constant("press"),
      on: fc.nat(),
      shift: fc.constantFrom("none", "before", "after"),
      path: fc.array(fc.tuple(px, px), { maxLength: 3 }),
      tick: fc.boolean(),
    }),
  },
  fc.record({
    t: fc.constant("menu"),
    on: fc.nat(),
    key: fc.constantFrom("p", "Shift+P"),
  }),
);
const start = {
  t: "arrange",
  kind: "time",
  mode: "overlay",
  readoutAt: { x: 0, y: 0 },
  share: 1,
  x: { a: 0.3, b: 0.6 },
  y: { a: 0.4, b: null },
};

it("the cursors of a plot on the page go where the mouse has them, are read out as they are tagged, and nothing lies over their tags", async () => {
  const page = await mountPage([SIGNALS, SIGNALS, SIGNALS], "grid", 0, SIGNALS),
    met = new Set(),
    see = (what) => met.add(what);
  const [id, other] = plotIds(page.ws.layout),
    heard = [],
    hear = (e) => heard.push({ x: e.clientX, y: e.clientY });
  for (const type of ["pointerdown", "pointermove"])
    window.addEventListener(type, hear, true);
  let pv;
  const marked = () => pv.pressable.some((p) => p.part === "snap"),
    middle = (p) => [p.x + p.w / 2, p.y + p.h / 2];
  /** What a press can land on of the cursors' parts `parts`: a small plot's header, which shows with the pointer on the plot, takes those under it, and a plot too narrow for the tags at one height has the last of them run out of it. */
  const reached = (...parts) => {
    const { left, right } = pv.body.getBoundingClientRect();
    return pv.pressable.filter(
      (p) =>
        parts.includes(p.part) &&
        middle(p)[1] > pv.geo.head &&
        p.x >= left &&
        p.x + p.w <= right,
    );
  };
  /** The plot at rest: its header slides over it or out of it as it is resized, and its axes are as wide as the numbers the frames before drew. */
  const still = async () =>
    expect(
      await rested(() =>
        JSON.stringify([pv.body.getBoundingClientRect(), pv.geo]),
      ),
      "the plot at rest",
    ).toBe(true);
  const axisOf = (key) => pv.yAxes.find((a) => a.key === key),
    valueOf = ({ kind, name, key }) =>
      (kind === "x" ? pv.markers() : pv.yPair(key))[name];

  /** The readout reads each cursor as its tag does. */
  const reads = () => {
    const rows = [
      ...pv.body.querySelectorAll(".cursor-readout tr.position"),
    ].map((tr) =>
      [...tr.querySelectorAll("td")].slice(0, 2).map((td) => td.textContent),
    );
    const pairs = [
      { kind: "x" },
      ...pv.yAxes.map((a) => ({ kind: "y", key: a.key })),
    ]
      .map((of) => ["a", "b"].map((name) => ({ ...of, name })))
      .filter((of) => of.some((c) => valueOf(c) !== null));
    expect(
      rows.length,
      "a row of the readout for each axis with a cursor",
    ).toBe(pairs.length);
    pairs.flat().forEach((c, i) => {
      const tag = pv.pressable.findLast(
          (p) =>
            p.part === "tag" &&
            !p.edge &&
            p.kind === c.kind &&
            p.name === c.name &&
            p.key === c.key,
        ),
        text = rows[Math.floor(i / 2)][i % 2];
      if (tag || valueOf(c) === null)
        expect(text, `the readout of ${JSON.stringify(c)}`).toBe(
          tag?.text ?? "—",
        );
    });
  };
  /** The centre of each cursor's tag and tab takes a press; and the readout is in the corner it is given, or in the plot off the tags. */
  const looks = () => {
    for (const p of reached("tag", "tab"))
      expect(
        document.elementFromPoint(...middle(p)),
        `what is on ${p.part} ${p.text}`,
      ).toBe(pv.overlay);
    const readout = pv.body.querySelector(".cursor-readout"),
      how = pv.body.dataset.readout,
      { x, y } = page.ws.plots[id].readoutAt;
    expect(!!readout, "a readout").toBe(pv.cursorsPlaced() > 0);
    if (!readout) return;
    expect(getComputedStyle(readout).visibility, `the readout ${how}`).toBe(
      how === "hidden" ? "hidden" : "visible",
    );
    if (how === "hidden") return see("readout hidden");
    const b = pv.body.getBoundingClientRect(),
      r = readout.getBoundingClientRect(),
      [l, t, right, foot] = [
        r.left - b.left,
        r.top - b.top,
        b.right - r.right,
        b.bottom - r.bottom,
      ];
    see(how ? "readout moved" : "readout at home");
    expect(
      Math.min(l, t, right, foot),
      "the readout in the plot",
    ).toBeGreaterThan(3);
    if (!how)
      expect(
        [x ? right : l, y ? foot : t].map(Math.round),
        "the readout in its corner",
      ).toEqual([4, 4]);
    reads();
  };

  const STEPS = {
    async arrange({ kind, mode, readoutAt, share, x, y }) {
      page.history.group("Prepare", () => {
        page.ws.setPlot(id, {
          kind,
          mode,
          readoutAt,
          axisSides: { [SIGNALS[1]]: "right" },
          fRange: null,
          cursors: undefined,
        });
        page.ws.setRatio("", share);
        page.ws.setRatio("a", share < 0.5 ? 0.35 : 0.5);
      });
      page.ws.maximize(share === 1 ? [id] : null);
      await commands.mouse([["move", 4, 4]]);
      pv = page.pv(id);
      await still();
      const P = pv.geo.plot;
      editCursors(page, id, () =>
        ["a", "b"].reduce((all, name) => {
          const withXs = withX(
            all,
            kind,
            name,
            x[name] === null ? null : pv.dataAt(P.x + x[name] * P.w),
          );
          return pv.yAxes.reduce(
            (c, a) =>
              withY(
                c,
                kind,
                a.key,
                name,
                y[name] === null
                  ? null
                  : pv.axisScale(a).invert(a.lane.y + (1 - y[name]) * a.lane.h),
              ),
            withXs,
          );
        }, undefined),
      );
    },

    // A cursor held by its line or tag moves as far as the pointer the page hears of, and one brought in by its tab, or its tag at the plot's edge, is under it; near a tick it snaps while Shift is held, and only then. A press that moved less than a drag is a click on the plot, a Shift+click by Shift as it went down, and a drag selects nothing.
    async press({ on, shift, path, tick }) {
      const holds = reached("line", "tag", "tab"),
        from = middle(holds[on % holds.length] ?? pv.pressable[0]);
      if (!holds.length || document.elementFromPoint(...from) !== pv.overlay)
        return;
      const top = pv.pressAt(...from),
        way = top.kind,
        axis = axisOf(top.key),
        px = (v) => (axis ? pv.axisScale(axis)(v) : pv.pxOf(v)),
        was = valueOf(top),
        selected = new Set(page.ws.selection.plots);
      await commands.mouse([
        ["move", ...from],
        ...(shift === "before" ? [["hold", "Shift"]] : []),
        ["down"],
      ]);
      const down = heard.at(-1),
        held = top.part === "tab" || top.edge ? 0 : down[way] - px(was);
      let moved = false,
        far = 0,
        onTick = false;
      const check = async (snaps, near = false) => {
        const at = heard.at(-1),
          free = at[way] - held;
        await frames(1);
        if (!moved)
          return expect(valueOf(top), "a cursor pressed and held still").toBe(
            was,
          );
        if (near) expect(marked(), "snapped by a tick").toBe(snaps);
        see(marked() ? "snapped" : "moved freely");
        expect(
          Math.abs(px(valueOf(top)) - free),
          `${top.kind} ${top.name} of the pointer at ${JSON.stringify(at)}`,
        ).toBeLessThan(marked() ? 6.01 : 0.01);
        reads();
      };
      const go = async (x, y, near) => {
        await commands.mouse([["move", x, y]]);
        const at = heard.at(-1),
          off = Math.hypot(at.x - down.x, at.y - down.y);
        [moved, far] = [moved || off > 0, Math.max(far, off)];
        await check(shift === "before", near);
      };
      await check();
      for (const [dx, dy] of path) await go(from[0] + dx, from[1] + dy);
      if (tick) {
        const ticks = (axis ? axis.ticks : pv.xTicks).map(px),
          [lo, hi] = axis
            ? [axis.lane.y, axis.lane.y + axis.lane.h]
            : [pv.geo.plot.x, pv.geo.plot.x + pv.geo.plot.w];
        const by = ticks
          .filter((t) => t > lo + 9 && t < hi - 9)
          .sort(
            (a, b) =>
              Math.abs(a - from[way === "x" ? 0 : 1]) -
              Math.abs(b - from[way === "x" ? 0 : 1]),
          )[0];
        onTick = by !== undefined;
        if (onTick)
          await go(
            ...(way === "x"
              ? [by + 3 + held, from[1]]
              : [from[0], by + 3 + held]),
            true,
          );
      }
      if (shift === "after") {
        await commands.mouse([["hold", "Shift"]]);
        await check(true, onTick);
      }
      await commands.mouse([
        ["up"],
        ...(shift === "none" ? [] : [["let go", "Shift"]]),
      ]);
      await settle();
      const now = new Set(page.ws.selection.plots);
      if (far >= DRAG_START) {
        see(shift === "before" ? "dragged with Shift" : "dragged");
        expect(now, "the selection after a drag").toEqual(selected);
      } else {
        see(shift === "before" ? "Shift+click" : "click");
        expect(
          [now.has(id), now.has(other)],
          "the plots selected by a click",
        ).toEqual(
          shift === "before"
            ? [!selected.has(id), selected.has(other)]
            : [true, selected.has(id) && selected.has(other)],
        );
      }
    },

    // A right-click on a tag opens the plot's menu, and on a tab the popover of the axis it rests on. Its peaks submenu, with the pointer on it, hears the keys its rows show: P puts X1 on a crest of a signal, Shift+P X2.
    async menu({ on, key }) {
      const parts = reached("tag", "tab"),
        p = parts[on % parts.length];
      if (!p) return;
      await rightClick(middle(p));
      expect(
        await until(() => document.querySelector(OPEN)),
        "a menu opened",
      ).toBe(true);
      expect(
        !!document.querySelector("[data-slot=popover-content]"),
        `the axis's popover from ${p.part} ${p.text}`,
      ).toBe(p.part === "tab");
      if (p.part === "tab") see("axis popover");
      else if (page.ws.plots[id].kind === "time") {
        const name = key === "p" ? "a" : "b",
          were = pv.markers();
        await click(centre(row("X cursors to peaks")));
        await until(() => openMenu(true));
        await commands.mouse([
          ["move", ...centre(openMenu(true).querySelector("[role^=menuitem]"))],
        ]);
        await settle();
        await pressKey(key);
        await settle();
        const { [name]: x, ...rest } = xOf(page.ws.plots[id].cursors, "time"),
          ids = [...page.hub.session.traces.values()].map((t) => t.meta.id);
        expect(
          Math.max(...ids.map((n) => Math.sin(x + n))),
          `${key} to ${x}`,
        ).toBeGreaterThan(0.99);
        expect(rest, "the other X cursor").toEqual({
          [name === "a" ? "b" : "a"]: were[name === "a" ? "b" : "a"],
        });
        see("peak from the submenu");
      }
      await closeAll();
    },
  };

  try {
    feed(page.hub);
    for (const p of [id, other]) page.views.get(p).pause(clock.now());
    await wait(300);
    await fc.assert(
      fc.asyncProperty(
        fc.array(step, { minLength: 2, maxLength: 5 }),
        async (steps) => {
          page.ws.selection.only([other]);
          try {
            for (const s of [start, ...steps]) {
              await STEPS[s.t](s);
              await still();
              looks();
            }
          } finally {
            await commands.mouse([["release"]]);
          }
        },
      ),
      withExamples([
        [
          [
            { t: "press", on: 0, shift: "none", path: [[1, 0]], tick: false },
            { t: "press", on: 0, shift: "after", path: [], tick: false },
            { t: "press", on: 0, shift: "before", path: [], tick: false },
            { t: "press", on: 1, shift: "before", path: [[30, 0]], tick: true },
            { t: "press", on: 0, shift: "after", path: [], tick: true },
          ],
        ],
        [
          [
            {
              ...start,
              share: 0.2,
              x: { a: 0.3, b: 0.65 },
              y: { a: 0.5, b: null },
            },
            { ...start, readoutAt: { x: 1, y: 1 }, x: { a: null, b: null } },
            {
              ...start,
              readoutAt: { x: 1, y: 0 },
              x: { a: 0.8, b: 0.7 },
              y: { a: 0.92, b: 0.88 },
            },
          ],
        ],
        [
          [
            { ...start, x: { a: 0.02, b: null }, y: { a: null, b: 0.98 } },
            { t: "menu", on: 0, key: "Shift+P" },
            { t: "menu", on: 5, key: "p" },
          ],
        ],
      ]),
    );
    expect(
      CASES.filter((c) => !met.has(c)),
      "cases never met",
    ).toEqual([]);
  } finally {
    for (const type of ["pointerdown", "pointermove"])
      window.removeEventListener(type, hear, true);
    page.dispose();
  }
}, 300_000);
