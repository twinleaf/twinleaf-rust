// The whole page with the real mouse and keys, on one page: what a drag puts
// where, and that whatever a person does leaves the page sound. A run plays
// every card of `DECK` once, in any order, and after each checks `LAWS`,
// which compare what the page shows and keeps with what it did before; then
// what the card did is undone, and the next begins on the same plots. Which
// command a menu's row or a key is, and what it does, is
// src/lib/controls.sim.test.ts's, keys.sim.test.ts's and
// page.sim.test.ts's; a dock's panels, tests/docks.test.js's; a box's
// selection, tests/gestures.test.js's; where on a cursor a press takes it,
// tests/cursors.test.js's; two layers open at once, tests/menus.test.ts's.
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { commands } from "vitest/browser";
import { flushSync } from "svelte";
import fc from "fast-check";
import {
  centre,
  clearNotices,
  clickOn,
  closeAll,
  drag,
  dropped,
  feed,
  focusPage,
  frames,
  glide,
  headerSpot,
  leafOf,
  mountPage,
  pressKey,
  quietApi,
  rested,
  rightClick,
  settle,
  showing,
  until,
} from "./harness/page.js";
import { GUTTER, plotIds, rects, restrict } from "../src/lib/layout.ts";
import { AS_DEALT, dealt, judge } from "../src/lib/machine.ts";
import { STEP } from "../src/lib/moves.ts";
import type { Laws } from "../src/lib/machine.ts";

const KEYS = [
    ["sine.sine", "sine.cosine"],
    ["aux.triangle"],
    ["sine.cosine"],
    ["aux.sawtooth"],
  ],
  UNSHOWN = ["vector.x", "vector.y"];
const RPCS = [
  { name: "gain", channel: "setting" },
  { name: "offset", channel: "setting" },
  { name: "temp", channel: "report" },
];
let page: Awaited<ReturnType<typeof mountPage>>;
/** What the browser and Svelte said was wrong. */
const errors: string[] = [],
  wrong = (e: ErrorEvent | PromiseRejectionEvent) =>
    void errors.push(
      String(
        "reason" in e
          ? (e.reason?.stack ?? e.reason)
          : (e.error?.stack ?? e.message),
      ),
    );
beforeAll(async () => {
  quietApi();
  // A row that saves a file or opens a chooser does neither.
  const click = HTMLElement.prototype.click;
  vi.spyOn(HTMLElement.prototype, "click").mockImplementation(function (
    this: HTMLElement,
  ) {
    if (!this.matches("a[download], input[type=file]")) click.call(this);
  });
  for (const how of ["warn", "error"] as const)
    vi.spyOn(console, how).mockImplementation(
      (...said) => void errors.push(said.join(" ")),
    );
  window.addEventListener("error", wrong);
  window.addEventListener("unhandledrejection", wrong);
  page = await mountPage(
    KEYS,
    "grid",
    2,
    [...new Set(KEYS.flat()), ...UNSHOWN],
    RPCS,
  );
  feed(page.hub);
  page.history.group("Legends", () =>
    plotIds(page.ws.layout).forEach((id) =>
      page.ws.setPlot(id, { legend: true }),
    ),
  );
  await settle();
});
afterAll(() => {
  window.removeEventListener("error", wrong);
  window.removeEventListener("unhandledrejection", wrong);
  page.dispose();
  vi.restoreAllMocks();
});

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const pick = <T>(of: readonly T[], n: number) => of[n % of.length];
const tabs = () => all("[role=tablist] [data-tab]");

/** What the page shows and keeps. */
const look = () => ({
  tabs: page.ws.tabs,
  tab: page.ws.activeId,
  plots: [...page.ws.selected],
  signals: [...page.ws.selection.signals],
  strip: tabs().map((t) => t.dataset.tab),
  undos: page.history.undos.length,
  stars: [...page.history.favorites.names].sort(),
  docks: all(".dock-frame").map((f) =>
    Math.round(f.getBoundingClientRect().width),
  ),
});
interface Card {
  t: string;
  how?: string;
}
interface Step {
  t: string;
  how: string;
  a: number;
  b: number;
  m: number;
}
/** A step as it went: the page before it and after it, the plots it carried, the box it showed they would land in, and how far a gap ended from where it was let go. */
interface Went {
  s: Step;
  b: ReturnType<typeof look>;
  a: ReturnType<typeof look>;
  moved: string[];
  preview?: number[];
  off?: number;
}
const times = (n: number, card: Card): Card[] => Array(n).fill(card);
const DECK: readonly Card[] = [
  ...["center", "left", "right", "top", "bottom", "Escape"].map((how) => ({
    t: "plot",
    how,
  })),
  { t: "plot to a tab" },
  { t: "plot to a tab", how: "several" },
  ...["0", "1", "2"].map((how) => ({ t: "gap", how })),
  ...["chips", "body", "side"].map((how) => ({ t: "chip", how })),
  { t: "signal" },
  { t: "signal", how: "several" },
  ...times(2, { t: "tab" }),
  { t: "legend" },
  { t: "cursor" },
  ...times(5, { t: "menu" }),
  ...times(8, { t: "key" }),
];
const STEPS: Record<string, [number, number]> = {
  center: [0, 0],
  left: [-STEP, 0],
  right: [STEP, 0],
  top: [0, -STEP],
  bottom: [0, STEP],
};
/** The box around plots `ids`, as [left, top, right, bottom]. */
function around(ids: string[]) {
  const boxes = ids.map((id) => leafOf(id).getBoundingClientRect());
  return [
    Math.min(...boxes.map((r) => r.left)),
    Math.min(...boxes.map((r) => r.top)),
    Math.max(...boxes.map((r) => r.right)),
    Math.max(...boxes.map((r) => r.bottom)),
  ];
}
/** Picks plot `id` up, by its grip or its header, and holds it over `to`, until what it would do there shows. */
async function lift(id: string, to: number[], by: number) {
  await commands.mouse([["move", ...centre(leafOf(id))]]);
  const from =
    (by % 2 && headerSpot(leafOf(id))) ||
    centre(leafOf(id).querySelector(".grip"));
  await commands.mouse([["move", ...from], ["down"], ...glide(from, to, 5)]);
  await until(
    () => document.querySelector(".drop-preview, [data-tab].target"),
    300,
  );
}
const PLAY: Record<string, (s: Step) => Promise<Partial<Went> | void>> = {
  async plot({ how, a, b, m }) {
    const ids = plotIds(page.ws.layout),
      id = pick(ids, a),
      onto = pick(
        ids.filter((i) => i !== id),
        b,
      ),
      [x, y] = centre(leafOf(onto)),
      [dx, dy] = STEPS[how] ?? STEPS.left;
    await lift(id, [x + dx, y + dy], m);
    // Where the preview is set, not where its slide there has got to; there is none where the plot is as it was, or its place would be too small.
    const set = document.querySelector<HTMLElement>(".drop-preview")?.style,
      [left, top, width, height] = set
        ? [set.left, set.top, set.width, set.height].map(parseFloat)
        : [];
    if (how === "Escape") await pressKey("Escape");
    await commands.mouse([["up"]]);
    return {
      moved: [id],
      preview: set && [left, top, left + width, top + height],
    };
  },
  async "plot to a tab"({ how, a, m }) {
    const ids = plotIds(page.ws.layout),
      moved = how ? [pick(ids, a), pick(ids, a + 1)] : [pick(ids, a)];
    page.ws.selection.only(how ? moved : []);
    flushSync();
    await lift(moved[0], centre(tabs()[1 + (m % 2)]), 0);
    await commands.mouse([["up"]]);
    return { moved };
  },
  async gap({ how, b }) {
    const gap = () => all(".tiles .separator")[+how],
      [x, y] = centre(gap()),
      by = pick([-90, -40, 40, 90], b),
      { width, height } = gap().getBoundingClientRect(),
      to = height > width ? [x + by, y] : [x, y + by];
    await drag([x, y], to);
    await settle();
    const at = centre(gap());
    return { off: Math.hypot(at[0] - to[0], at[1] - to[1]) };
  },
  async chip({ how, a, b }) {
    const ids = plotIds(page.ws.layout),
      id = pick(ids, a),
      leaf = leafOf(
        pick(
          ids.filter((i) => i !== id),
          b,
        ),
      ),
      [x, y] = centre(leaf),
      zone = centre(leaf.querySelector(".trace-zone"));
    // By its left end: in a narrow plot the Add button lies over the rest of a long chip.
    const from = leafOf(id)
      .querySelector('[id^="chip-"]')
      .getBoundingClientRect();
    await drag(
      [from.left + 10, from.top + from.height / 2],
      how === "chips"
        ? zone
        : how === "body"
          ? centre(leaf.querySelector(".plot-body"))
          : [x - STEP, y],
      [zone],
      200,
    );
    await dropped();
  },
  async signal({ how, a, b }) {
    const signals = [a, a + 1].map((i) =>
        document.querySelector<HTMLElement>(
          `.palette [data-key="${pick(UNSHOWN, i)}"]`,
        )!,
      ),
      leaf = leafOf(pick(plotIds(page.ws.layout), b));
    for (const [i, el] of signals.slice(how ? 0 : 1).entries())
      await clickOn(el, { ctrl: i > 0 });
    await drag(
      centre(signals[1].querySelector(".sig-key")!),
      centre(leaf.querySelector(".plot-body")),
      [centre(leaf.querySelector(".trace-zone"))],
      200,
    );
    await dropped();
    return { moved: [leaf.dataset.plot] };
  },
  async tab({ a }) {
    const was = look().strip,
      from = pick(tabs(), a),
      onto = pick(tabs(), a + 1),
      [x, y] = centre(onto),
      start = centre(from.querySelector("span"));
    // The drag library places a tab by its middle, which keeps its distance from the pointer: that middle goes a third of the way past
    // `onto`'s, within the strip, and the tab is let go once the strip has made room.
    const grip = start[0] - centre(from)[0],
      to = [
        x +
          (onto.getBoundingClientRect().width / 3) * Math.sign(x - start[0]) +
          grip,
        y,
      ];
    await commands.mouse([
      ["move", ...start],
      ["down"],
      ["move", start[0] + 8, start[1] + 8],
      ...glide(start, [x + grip, y]),
      ...glide([x + grip, y], to),
    ]);
    await until(() => look().strip.join() !== was.join(), 2000);
    await commands.mouse([["up"]]);
    await dropped();
  },
  async legend({ a, b }) {
    const leaf = leafOf(pick(plotIds(page.ws.layout), a));
    // Pressed where it rests once the pointer is over its plot, which moves it out from under the header.
    await commands.mouse([["move", ...centre(leaf)]]);
    await settle(20);
    const [x, y] = centre(leaf.querySelector(".pinned-legend"));
    await drag([x, y], [x + pick([-60, -30, 30], b), y + 40]);
  },
  async cursor({ a, b }) {
    const ids = plotIds(page.ws.layout),
      moved = [pick(ids, a), pick(ids, a + 1)],
      pv = page.pv(moved[0]);
    page.ws.selection.only(moved);
    // Once the plot has drawn its tabs, laid out as it is now.
    await settle();
    const found = () =>
      pv.pressable.find(
        (t: { part: string; kind: string; name: string }) =>
          t.part === "tab" && t.kind === "x" && t.name === "a",
      );
    await until(found, 1000);
    const tab = found(),
      { x, y, w, h } = pv.geo.plot;
    await drag(
      [tab.x + tab.w / 2, tab.y + tab.h / 2],
      [x + w * pick([0.3, 0.5, 0.7], b), y + h / 2],
    );
    return { moved };
  },
  async menu({ a, b, m }) {
    const el = pick(
      [
        ".plot-body",
        ".plot-head",
        ".trace-chip .name",
        "[role=tab] span",
        ".palette .chip",
        "tr[id^=prop-]",
      ],
      a,
    );
    await rightClick(centre(pick(all(el), b)));
    // A row, and where it opens a menu of its own, a row of that.
    for (const menu of [
      "[data-slot=context-menu-content]",
      "[data-slot=context-menu-sub-content]",
    ]) {
      const rows = all(
        `${menu}[data-state=open] [role^=menuitem]:not([data-disabled])`,
      );
      if (rows.length) await clickOn(pick(rows, m));
      await settle();
    }
  },
  async key({ a, b, m }) {
    const ids = plotIds(page.ws.layout);
    page.ws.selection.only(ids.filter((_: string, i: number) => (b >> i) % 2));
    if (m % 3 === 0) page.ws.maximize([pick(ids, m), pick(ids, m + 1)]);
    flushSync();
    await pressKey(
      pick(
        [
          "Delete",
          "f",
          "|",
          "_",
          "Control+d",
          "Control+a",
          "2",
          "]",
          "l",
          "e",
          "Tab",
          "Enter",
          "Control+z",
          "Escape",
        ],
        a,
      ),
    );
  },
};

/** The plots whose tile is more than a pixel from the box the layout gives it, among those shown. */
function misplaced() {
  const { ws } = page,
    box = document.querySelector(".tile-box")?.getBoundingClientRect(),
    tree = ws.maximized
      ? restrict(ws.layout, new Set(ws.maximized))
      : ws.layout;
  if (!box) return [];
  return [
    ...rects(
      tree,
      { x: box.left, y: box.top, w: box.width, h: box.height },
      GUTTER,
    ),
  ].filter(([id, r]) => {
    const got = leafOf(id).getBoundingClientRect();
    return (
      Math.max(
        Math.abs(got.left - r.x),
        Math.abs(got.top - r.y),
        Math.abs(got.width - r.w),
        Math.abs(got.height - r.h),
      ) > 1
    );
  });
}
const shows = (
  tab: ReturnType<typeof look>["tabs"][number],
  id: string,
): string[] => tab.plots[id].items.map((i: { key: string }) => i.key);
const LAWS: Laws<Went> = {
  "nothing went wrong": [
    () => true,
    () => expect(errors.splice(0)).toEqual([]),
  ],
  "the tiles that show are the plots shown, each where the layout puts it, and only those are selected":
    [
      () => true,
      () => {
        expect([showing().sort(), misplaced()]).toEqual([
          [...page.ws.shownIds()].sort(),
          [],
        ]);
        expect(
          [...page.ws.selected].filter(
            (id) => !page.ws.shownIds().includes(id),
          ),
        ).toEqual([]);
      },
    ],
  "the strip shows the tabs in their order, and the docks keep their widths": [
    () => true,
    ({ a, b }) =>
      expect([a.strip, a.docks]).toEqual([
        a.tabs.map((t: { id: string }) => t.id),
        b.docks,
      ]),
  ],
  "it is one step to undo at most, which puts the tabs and the favorites back as they were, and done again, as it left them":
    [
      () => true,
      ({ a, b }) => {
        expect(a.undos - b.undos).toBeLessThanOrEqual(1);
        if (a.undos === b.undos)
          return void expect([a.tabs, a.stars]).toEqual([b.tabs, b.stars]);
        for (const [how, was] of a.undos > b.undos
          ? ([
              ["undo", b],
              ["redo", a],
            ] as const)
          : []) {
          page.history[how]();
          const now = look();
          expect([now.tabs === was.tabs, now.stars], how).toEqual([
            true,
            was.stars,
          ]);
        }
      },
    ],
  "a drag let go does something, and one put away with Escape, or a plot let go where no preview shows, nothing":
    [
      ({ s }) => s.t !== "menu" && s.t !== "key",
      ({ s, a, b, preview }) =>
        expect(a.tabs === b.tabs).toBe(
          s.how === "Escape" || (s.t === "plot" && !preview),
        ),
    ],
  "a plot lands where its preview showed": [
    ({ s, preview }) => preview && s.how !== "Escape" && s.how !== "center",
    ({ moved, preview }) =>
      around(moved).forEach((at, i) =>
        expect(Math.abs(at - preview![i])).toBeLessThan(1.5),
      ),
  ],
  "a gap ends where it was let go": [
    ({ s }) => s.t === "gap",
    ({ off }) => expect(off).toBeLessThan(1.5),
  ],
  "plots dragged to a tab are in it, and no longer in theirs": [
    ({ s }) => s.t === "plot to a tab",
    ({ s, a, b, moved }) => {
      const ids = (tabs: Went["a"]["tabs"]) =>
        tabs.map((t: { plots: object }) => Object.keys(t.plots));
      expect(ids(a.tabs)).toEqual(
        ids(b.tabs).map((was: string[], i: number) =>
          i === 0
            ? was.filter((id) => !moved.includes(id))
            : i === 1 + (s.m % 2)
              ? [...was, ...moved]
              : was,
        ),
      );
    },
  ],
  "a signal dragged onto a plot goes on it, with those picked with it, and they stay picked and the plots selected":
    [
      ({ s }) => s.t === "signal",
      ({ s, a, b, moved: [id] }) => {
        expect([a.signals.length, a.plots]).toEqual([s.how ? 2 : 1, b.plots]);
        expect(shows(a.tabs[0], id).sort()).toEqual(
          [...new Set([...shows(b.tabs[0], id), ...a.signals])].sort(),
        );
      },
    ],
  "an X cursor pulled out of its tab goes to one place on every plot selected, and no other":
    [
      ({ s }) => s.t === "cursor",
      ({ a, moved }) => {
        const x = (id: string) => a.tabs[0].plots[id].cursors?.x?.a ?? null,
          ids = plotIds(a.tabs[0].layout);
        expect(x(moved[0])).not.toBeNull();
        expect(ids.map(x)).toEqual(
          ids.map((id) => (moved.includes(id) ? x(moved[0]) : null)),
        );
      },
    ],
  "a tab dragged past the next changes places with it": [
    ({ s }) => s.t === "tab",
    ({ s, a, b }) => {
      const [from, to] = [s.a % b.strip.length, (s.a + 1) % b.strip.length],
        want = b.strip.filter((_, i) => i !== from);
      want.splice(to, 0, b.strip[from]);
      expect(a.strip).toEqual(want);
    },
  ],
};

it("a drag puts what it carries where it says, and whatever is done leaves the page sound", async () => {
  const laws = judge(LAWS),
    drawn = fc.record({ a: fc.nat(999), b: fc.nat(999), m: fc.nat(999) });
  await fc.assert(
    fc.asyncProperty(dealt(DECK, drawn), async (cards) => {
      for (const card of cards) {
        const s: Step = { how: "", ...card };
        await focusPage();
        await clearNotices();
        const b = look(),
          went = await PLAY[s.t](s);
        await closeAll();
        await settle();
        const at: Went = { moved: [], ...went, s, b, a: look() };
        laws.hold(at, s);
        // On to the next, from the tabs, the layout and the selection the page began with.
        const dialog = () =>
          document.querySelector("[role=dialog], [role=alertdialog]");
        if (dialog()) await pressKey("Escape");
        await until(() => !dialog());
        while (page.history.undos.length !== b.undos)
          page.history[page.history.undos.length > b.undos ? "undo" : "redo"]();
        page.ws.selectTab(b.tab);
        page.ws.maximize(null);
        // The tabs slide back to their places.
        await rested(
          () => JSON.stringify(tabs().map((t) => t.getBoundingClientRect())),
          2,
        );
      }
    }),
    AS_DEALT,
  );
  laws.allMet();
}, 300_000);
