// What is picked on the whole page, and what is then done with it: signals
// in the Signals list, plots, property rows and tabs. A run plays every card
// of `DECK` once, in any order, on one page that goes on from card to card;
// after each, `LAWS` compares what the page shows and keeps (`look`) with
// what it did before. Which rule picks what is selection.svelte.test.js's;
// here, that the page's presses, keys and menus follow it, and what a press
// anywhere on the page lets go of (`OUTSIDE`). What a real drag puts where
// is tests/page.test.ts's.
import { flushSync } from "svelte";
import { afterAll, beforeAll, expect, it } from "vitest";
import fc from "fast-check";
import { entry, message } from "../../tests/fixtures/hub.js";
import { colors } from "./colors.svelte.ts";
import { plotIds, presets } from "./layout.ts";
import { AS_DEALT, dealt, judge } from "./machine.ts";
import { DOUBLE_CLICK_MS, SIGNAL } from "./selection.svelte.ts";
import { SAVE_KEY, makeTab, newPlot } from "./tabs.ts";
import {
  all,
  blur,
  click,
  frames,
  key,
  menuOf,
  one,
  strike,
  whole,
} from "../../tests/harness/whole.ts";
import type { Laws } from "./machine.ts";
import type { Whole } from "../../tests/harness/whole.ts";

const SHOWN = ["sine.sine", "aux.triangle", "sine.cosine"],
  SIGNALS = [...SHOWN, "vector.x", "vector.y"],
  ROWS = ["gain", "offset", "temp"];
const RPCS = ROWS.map((name) => ({
  name,
  channel: name === "temp" ? "report" : "setting",
}));
let w: Whole;
beforeAll(async () => {
  const plots = SHOWN.map((key) => newPlot("time", "overlay", [key]));
  w = await whole(
    [
      makeTab("A", {
        plots: Object.fromEntries(plots.map((p) => [p.id, p])),
        layout: presets.columns(plots.map((p) => p.id)),
      }),
      makeTab("B"),
    ],
    SIGNALS,
    RPCS,
  );
});
afterAll(() => w.end());

const pick = <T>(of: readonly T[], n: number) => of[n % of.length];
const chip = (key: string) =>
  one(`.palette .chip[data-key="${key}"] .sig-key`)!;
const row = (name: string) =>
  all("tr[id^=prop-]").find((tr) => tr.textContent!.includes(name))!;
const body = (id: string) => one("canvas", w.leaf(id))!;
const tabOf = (id: string) => one(`[role=tab][data-tab="${id}"]`)!;

/** What the page shows and keeps. */
const look = () => ({
  signals: [...w.selection.signals],
  marked: all(".palette .chip[aria-selected=true]").map((c) => c.dataset.key!),
  cursor: document.getElementById(
    one(".palette")!.getAttribute("aria-activedescendant") ?? "",
  )?.dataset.key,
  plots: [...w.ws.selected],
  last: w.ws.focusedId,
  rows: [...w.selection.rows],
  tab: w.ws.activeId,
  tabs: w.ws.tabs,
  stars: [...w.history.favorites.names],
  max: w.ws.maximized,
  saved: localStorage.getItem(SAVE_KEY),
  ids: plotIds(w.ws.layout),
  shows: Object.fromEntries(
    Object.values(w.ws.plots).map((p) => [p.id, p.items.map((i) => i.key)]),
  ),
  undos: w.history.undos.length,
  redos: w.history.redos.length,
  colours: SIGNALS.map((key) => colors.of(key)),
});
type Look = ReturnType<typeof look>;

/** What a person does: `t`, a row of PLAY; `key`, the key pressed, or held as the mouse is, or the menu's row; and whether it is made on one of several `picked`; and the `plots` and the `signals` picked before it, by place, no plot maximized. What a card leaves out is as the steps before it left it, or drawn: the plots, those maximized, and what `n` and `m` pick. */
interface Card {
  t: string;
  key?: string;
  picked?: boolean;
  plots?: number[];
  signals?: number[];
}
const times = (n: number, card: Card): Card[] => Array(n).fill(card);
const DECK: readonly Card[] = [
  ...times(2, { t: "click" }),
  ...times(2, { t: "click", picked: true }),
  ...times(4, { t: "click", key: "Control" }),
  { t: "click", key: "Control", picked: true },
  ...times(3, { t: "click", key: "Shift" }),
  { t: "double" },
  { t: "double", picked: true },
  ...[
    "ArrowDown",
    "ArrowDown",
    "ArrowUp",
    "Home",
    "End",
    "Shift+ArrowDown",
    "Shift+ArrowDown",
    "Shift+ArrowUp",
    "Space",
    "Space",
    "Shift+Space",
    "Enter",
    "Enter",
    "Shift+Enter",
    "Delete",
    "Delete",
    "Backspace",
    "Control+a",
  ].map((key) => ({ t: "list", key })),
  ...["Enter", "Delete", "Shift+Enter"].map((key) => ({
    t: "list",
    key,
    picked: true,
  })),
  ...["", "Colour", "Copy name"].flatMap((key): Card[] => [
    { t: "menu", key },
    { t: "menu", key, picked: true },
  ]),
  { t: "menu", key: "", picked: true },
  ...times(3, { t: "plot" }),
  ...times(2, { t: "plot", key: "Shift" }),
  ...times(2, { t: "plot", key: "Escape" }),
  // On signals of which the one plot selected shows one; off plots that each show one of them; an arrow with none picked; and a click on one of three plots.
  { t: "menu", key: "", picked: true, plots: [0], signals: [0, 3] },
  { t: "list", key: "Delete", picked: true, plots: [0, 1], signals: [1, 0] },
  { t: "list", key: "Escape", plots: [], signals: [0, 3] },
  ...["Shift+ArrowDown", "Shift+ArrowUp"].map((key) => ({
    t: "list",
    key,
    signals: [],
  })),
  ...["", "Escape"].map((key) => ({ t: "plot", key, plots: [0, 1, 2] })),
  ...times(2, { t: "row" }),
  ...times(2, { t: "row", key: "Control" }),
  ...times(2, { t: "star" }),
  ...times(2, { t: "star", key: "Control" }),
  ...times(2, { t: "split" }),
  ...times(2, { t: "tab", key: "click" }),
  ...times(2, { t: "tab", key: "Enter" }),
];
interface Step extends Required<Omit<Card, "signals">> {
  signals?: number[];
  max: number[] | null;
  n: number;
  m: number;
}

/** A step as it went: the page before it and after it, and before the time of a double-click had passed; the signal, plot or row it was made on; and what its menu's row said. */
interface Went {
  s: Step;
  b: Look;
  mid: Look;
  a: Look;
  on: string;
  said?: string;
  copied: unknown[];
}
/** The signal step `s` is made on: one of those picked, or any. */
const signalOf = (s: Step) =>
  pick(s.picked ? [...w.selection.signals] : SIGNALS, s.n);
const PLAY: Record<string, (s: Step) => Promise<Pick<Went, "on" | "said">>> = {
  async click(s) {
    const on = signalOf(s);
    await click(chip(on), {
      ctrlKey: s.key === "Control",
      shiftKey: s.key === "Shift",
    });
    return { on };
  },
  async double(s) {
    const on = signalOf(s);
    await click(chip(on), { times: 2 });
    return { on };
  },
  async list(s) {
    const on = look().cursor!;
    await key(s.key);
    return { on };
  },
  async menu(s) {
    const on = signalOf(s);
    await menuOf(chip(on));
    const rows = all(
        "[data-slot=context-menu-content][data-state=open] [role=menuitem]",
      ),
      row = rows.find((r) =>
        s.key
          ? r.textContent!.trim().startsWith(s.key)
          : r.dataset.command !== "newPlot",
      )!;
    const said = `${row.textContent!.trim()}${row.hasAttribute("data-disabled") ? ", off" : ""}`;
    await click(row);
    if (s.key === "Colour") await click(pick(all(".swatch-choice"), s.m));
    if (one("[role=menu]")) await key("Escape");
    await frames(10);
    return { on, said };
  },
  async plot(s) {
    const on = pick(w.ws.shownIds(), s.n);
    await click(body(on), { shiftKey: s.key === "Shift" });
    if (s.key === "Escape") await key("Escape");
    return { on };
  },
  async row(s) {
    const on = pick(ROWS, s.n);
    await click(row(on).lastElementChild!, { ctrlKey: s.key === "Control" });
    return { on };
  },
  async star(s) {
    const on = pick(ROWS, s.n);
    await click(row(on).lastElementChild!);
    if (s.key)
      await click(row(pick(ROWS, s.n + 1)).lastElementChild!, {
        ctrlKey: true,
      });
    await click(one("button.star", row(pick(ROWS, s.m)))!);
    return { on };
  },
  async split() {
    blur();
    await key("|");
    return { on: "" };
  },
  async tab(s) {
    if (s.key === "click") await click(one("span", tabOf(w.ws.activeId))!);
    else {
      tabOf(w.ws.activeId).focus();
      await key("Enter");
    }
    return { on: w.ws.activeId };
  },
};

/** Whether step `s` is made among signals; puts the signals picked on the plots selected; takes them off. */
const among = (s: Step) => ["click", "double", "list", "menu"].includes(s.t);
const puts = ({ s, said }: Went) =>
  s.t === "double" ||
  (s.t === "list" && s.key === "Enter") ||
  !!said?.startsWith("Add");
const takes = ({ s, said }: Went) =>
  (s.t === "list" && /^(Delete|Backspace)$/.test(s.key)) ||
  !!said?.startsWith("Remove");
const held = ({ s }: Went, name: string) => s.key.split("+")[0] === name;
/** Whether step `w` is the arrows', and where they leave the list's cursor from `at`. */
const moved = (key: string, at: number, last: number) =>
  ({
    ArrowDown: Math.min(last, at + 1),
    ArrowUp: Math.max(0, at - 1),
    Home: 0,
    End: last,
  })[key.replace("Shift+", "")];
const inList = () => all(".palette .chip").map((c) => c.dataset.key!);
/** What is so after every step the first of each says, by what a person sees. */
const LAWS: Laws<Went> = {
  "the list marks the signals picked": [
    () => true,
    ({ a }) => expect([...a.marked].sort()).toEqual([...a.signals].sort()),
  ],
  "plots and property rows are never picked together, and only plots shown are":
    [
      () => true,
      ({ a }) => {
        expect(a.plots.length * a.rows.length).toBe(0);
        expect(
          [...a.plots, a.last].filter((id) => id !== null && !w.ws.shows(id)),
        ).toEqual([]);
      },
    ],
  "a step that changes the tabs or the stars is one to undo, and any other none":
    [
      () => true,
      ({ a, b }) =>
        expect(a.undos - b.undos).toBe(
          a.tabs === b.tabs && a.stars.join() === b.stars.join() ? 0 : 1,
        ),
    ],
  "an undo takes back what was done among the signals and leaves those picked, whatever has been picked since":
    [
      ({ s, a, b }) => among(s) && a.undos > b.undos,
      ({ a, b }) => {
        w.selection.pickRows([SIGNAL + SIGNALS[3]]);
        w.history.undo();
        expect([w.ws.tabs, [...w.selection.signals]]).toEqual([
          b.tabs,
          [SIGNALS[3]],
        ]);
        w.history.redo();
        expect(w.ws.tabs).toEqual(a.tabs);
        w.selection.pickRows(a.signals.map((key) => SIGNAL + key));
      },
    ],
  "a star given or taken, undone, picks again the rows picked before it, but one whose property went, and done again those after it":
    [
      ({ s }) => s.t === "star",
      ({ s, a, mid }) => {
        const gone = s.key && pick(ROWS, s.n + s.m),
          left = RPCS.filter((p) => p.name !== gone),
          kept = a.rows.filter((key) => !key.endsWith(`:${gone}`));
        expect(mid.rows.length).toBeGreaterThan(0);
        const say = (rpcs: typeof RPCS) => {
          w.hub.text(
            message("table", {
              seq: w.hub.seq + 1,
              rpcs: rpcs.map((p) => entry("f32", p)),
            }),
          );
          return flushSync();
        };
        w.selection.only([w.ws.shownIds()[0]]);
        say(left);
        for (const go of ["undo", "redo"] as const) {
          w.history[go]();
          flushSync();
          expect([[...w.ws.selected], [...w.selection.rows]], go).toEqual([
            [],
            kept,
          ]);
        }
        say(RPCS);
      },
    ],
  "a split puts an empty plot by each selected, and selects them all, focus in one of them; undone, it selects again those it was made on, and done again, the new ones":
    [
      ({ s, b }) => s.t === "split" && b.plots.length,
      ({ a, b }) => {
        const made = a.ids.filter((id) => !b.ids.includes(id));
        expect([
          made.length,
          [...a.plots].sort(),
          made.flatMap((id) => a.shows[id]),
        ]).toEqual([b.plots.length, [...made].sort(), []]);
        expect(made).toContain(
          document.activeElement?.closest<HTMLElement>(".leaf")?.dataset.plot,
        );
        for (const [go, was] of [
          ["undo", b],
          ["redo", a],
        ] as const) {
          w.history[go]();
          expect([...w.ws.selected], go).toEqual(was.plots);
        }
      },
    ],
  "Enter on the open tab changes nothing, and a click on it lets go of what is selected and changes nothing else":
    [
      ({ s }) => s.t === "tab",
      ({ s, a, b }) =>
        expect(a).toEqual(
          s.key === "Enter"
            ? { ...b, cursor: a.cursor }
            : {
                ...b,
                cursor: a.cursor,
                signals: [],
                marked: [],
                plots: [],
                last: null,
                rows: [],
              },
        ),
    ],
  "what is done among the signals leaves the plots selected": [
    ({ s }) => among(s),
    ({ a, b }) => expect(a.plots).toEqual(b.plots),
  ],
  "a click picks its signal alone, but one of several picked only once no second click has come":
    [
      ({ s }) => s.t === "click" && !s.key,
      ({ b, mid, a, on }) =>
        expect([mid.signals, a.signals, a.tabs]).toEqual([
          b.signals.includes(on) ? b.signals : [on],
          [on],
          b.tabs,
        ]),
    ],
  "with Ctrl it adds its signal or drops it": [
    (w) => w.s.t === "click" && held(w, "Control"),
    ({ b, a, on }) =>
      expect(a.signals).toEqual(
        b.signals.includes(on)
          ? b.signals.filter((key) => key !== on)
          : [...b.signals, on],
      ),
  ],
  "with Shift, a click, an arrow or Space picks a run of the list that ends there":
    [
      (w) =>
        (w.s.t === "click" || w.s.t === "list") &&
        held(w, "Shift") &&
        !w.s.key.endsWith("Enter"),
      ({ s, a, b, on }) => {
        const list = inList(),
          at = list.indexOf(a.cursor!),
          from = list.indexOf(a.signals[0]);
        expect(a.signals).toEqual(list.slice(from, from + a.signals.length));
        expect([
          list.indexOf(a.signals[0]),
          list.indexOf(a.signals.at(-1)!),
        ]).toContain(at);
        if (s.t === "click") expect(a.cursor).toBe(on);
        // With none picked, from the row the arrow leaves.
        else if (!b.signals.length && s.key !== "Shift+Space")
          expect(a.signals).toContain(on);
      },
    ],
  "an arrow, Home or End moves the cursor, to the ends of the list, and picks nothing but with Shift":
    [
      ({ s }) => s.t === "list" && moved(s.key, 0, 1) !== undefined,
      ({ s, a, b, on }) => {
        const list = inList();
        expect(a.cursor).toBe(
          list[moved(s.key, list.indexOf(on), list.length - 1)!],
        );
        if (!s.key.startsWith("Shift")) expect(a.signals).toEqual(b.signals);
      },
    ],
  "Escape lets go of them": [
    ({ s }) => s.t === "list" && s.key === "Escape",
    ({ a }) => expect(a.signals).toEqual([]),
  ],
  "Space picks the signal under the cursor alone, and Ctrl+A every signal the list shows":
    [
      ({ s }) => s.key === "Space" || s.key === "Control+a",
      ({ s, a, on }) =>
        expect(a.signals).toEqual(s.key === "Space" ? [on] : inList()),
    ],
  "what acts on signals is made on those picked, the one it is made on among them":
    [
      ({ s }) =>
        s.t === "menu" ||
        s.t === "double" ||
        (s.t === "list" && /Enter|Delete|Backspace/.test(s.key)),
      ({ a, b, on }) =>
        expect(a.signals).toEqual(b.signals.includes(on) ? b.signals : [on]),
    ],
  "Enter, a double-click and Add to plot put them after what each plot selected shows, and Delete, Backspace and Remove from plot take them off":
    [
      (w) => puts(w) || takes(w),
      (at) => {
        const { a, b } = at;
        for (const [id, was] of Object.entries(b.shows))
          expect(a.shows[id], id).toEqual(
            !b.plots.includes(id)
              ? was
              : puts(at)
                ? [...was, ...a.signals.filter((key) => !was.includes(key))]
                : was.filter((key) => !a.signals.includes(key)),
          );
      },
    ],
  "Shift+Enter puts them in one new plot, in the order picked": [
    ({ s }) => s.key === "Shift+Enter",
    ({ a, b }) =>
      expect(
        Object.entries(a.shows)
          .filter(([id]) => !b.shows[id])
          .map(([, keys]) => keys),
      ).toEqual([a.signals]),
  ],
  "their menu offers to take them off plots that show them all, or else to add them, with plots selected, and counts both":
    [
      ({ s }) => s.t === "menu" && !s.key,
      ({ a, b, said }) => {
        const lack = b.plots.filter((id) =>
            a.signals.some((key) => !b.shows[id].includes(key)),
          ),
          off = !!b.plots.length && !lack.length,
          on = off ? b.plots : lack,
          many = (n: number, what: string) => (n > 1 ? `${n} ${what}s` : "");
        expect(said).toBe(
          !b.plots.length
            ? "Add to plotNo plot selectedEnter, off"
            : off
              ? `Remove from plot${[many(a.signals.length, "signal"), many(on.length, "plot")].filter(Boolean).join(" from ")}Delete`
              : `Add to plot${[many(a.signals.length, "signal"), many(on.length, "plot")].filter(Boolean).join(" to ")}Enter`,
        );
      },
    ],
  "its Colour gives them all the colour picked, and no other": [
    ({ s }) => s.key === "Colour",
    ({ s, a, b }) =>
      expect(a.colours).toEqual(
        SIGNALS.map((key, i) =>
          a.signals.includes(key) ? s.m % 8 : b.colours[i],
        ),
      ),
  ],
  "its Copy name copies their names, one a line": [
    ({ s }) => s.key === "Copy name",
    ({ a, copied }) => expect(copied).toEqual([a.signals.join("\n")]),
  ],
  "a click selects its plot alone, but one of several selected only once no second click has come, and Escape stops that":
    [
      ({ s }) => s.t === "plot" && s.key !== "Shift",
      ({ s, b, mid, a, on }) => {
        if (s.key)
          return expect([mid.plots, a.plots]).toEqual(
            b.max ? [mid.plots, [on]] : [[], []],
          );
        expect([mid.plots, a.plots, a.last]).toEqual([
          b.plots.includes(on) ? b.plots : [on],
          [on],
          on,
        ]);
      },
    ],
  "with Shift it adds its plot or takes it out": [
    ({ s }) => s.t === "plot" && s.key === "Shift",
    ({ a, b, on }) =>
      expect(a.plots).toEqual(
        b.plots.includes(on)
          ? b.plots.filter((id) => id !== on)
          : [...b.plots, on],
      ),
  ],
  "a click picks a property’s row, alone or with Ctrl too, and lets go of the plots":
    [
      ({ s }) => s.t === "row",
      ({ s, a, b, on }) => {
        const is = `${on === "temp" ? "reports" : "settings"}:${on}`;
        expect([a.plots, a.rows]).toEqual([
          [],
          !s.key
            ? [is]
            : b.rows.includes(is)
              ? b.rows.filter((key) => key !== is)
              : [...b.rows, is],
        ]);
      },
    ],
};

it("the signals picked, the plots and the rows", async () => {
  const laws = judge(LAWS),
    drawn = fc.record({
      plots: fc.subarray([0, 1, 2]),
      max: fc.option(fc.subarray([0, 1, 2], { minLength: 1 }), { freq: 2 }),
      n: fc.nat(100),
      m: fc.nat(100),
    });
  await fc.assert(
    fc.asyncProperty(dealt(DECK, drawn), async (cards) => {
      for (const card of cards) {
        const s: Step = { key: "", picked: false, ...card },
          ids = plotIds(w.ws.layout);
        if (card.plots) s.max = null;
        w.ws.maximize(s.max && s.max.map((k) => ids[k]));
        if (s.t === "split") s.plots = s.n % 2 ? [0] : [0, 1];
        if (s.plots.length || among(s))
          w.selection.only(
            s.plots.map((k) => w.ws.shownIds()[k]).filter(Boolean),
          );
        if (s.signals)
          w.selection.pickRows(s.signals.map((k) => SIGNAL + SIGNALS[k]));
        // Two signals picked at least, where the step is made on one of several.
        if (s.picked && w.selection.signals.size < 2)
          for (const k of [0, 1])
            await click(chip(pick(SIGNALS, s.n + k)), { ctrlKey: !!k });
        if (s.t === "list") {
          strike("Shift");
          one(".palette")!.focus();
          if (s.picked || s.signals) w.selection.moveTo(SIGNAL + signalOf(s));
        }
        flushSync();
        w.copied.length = 0;
        const b = look(),
          went = await PLAY[s.t](s),
          mid = look();
        w.time.advance(DOUBLE_CLICK_MS + 10);
        await frames();
        const at: Went = {
          ...went,
          s,
          b,
          mid,
          a: look(),
          copied: [...w.copied],
        };
        laws.hold(at, s);
        while (w.history.undos.length > b.undos) w.history.undo();
        flushSync();
      }
    }),
    AS_DEALT,
  );
  laws.allMet();
}, 60_000);

/** What is outside the plots, a button of the top bar by its words and the rest by selector, and whether a press on it keeps the selection (round 2 Selection #16). */
const OUTSIDE: Record<string, boolean> = {
  "[role=tablist] [data-tab]": false,
  ".dock-head": false,
  ".status-bar": false,
  ".tiles .separator": false,
  'button[aria-label="Display settings"]': false,
  Layout: false,
  Live: false,
  ".top-bar": false,
  ".top-bar .window-field": true,
  ".top-bar .window-field input": true,
  'button[aria-label="Clear cursors"]': true,
  File: true,
  "button.search": true,
  'input[aria-label^="Search signals"]': true,
  ".palette .chip": true,
  ".palette": true,
};
it("a press outside the plots lets go of all that is selected, but on what works on it; with Shift, or the wheel, it never does; and one on a plot’s control selects that plot first, or keeps the selection it is in", () => {
  w.ws.maximize(null);
  flushSync();
  const [a, b, c] = w.ws.shownIds();
  const press = (el: Element, shiftKey = false) =>
    el.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        cancelable: true,
        shiftKey,
      }),
    );
  const chosen = () => [
    [...w.ws.selected],
    w.ws.focusedId,
    [...w.selection.signals],
  ];
  for (const [at, keeps] of Object.entries(OUTSIDE)) {
    w.selection.only([a, b]);
    w.selection.pickRows([SIGNAL + SIGNALS[3]]);
    const was = chosen(),
      el = /^\w+$/.test(at)
        ? all(".top-bar button").find((b) => b.textContent!.trim() === at)
        : one(at);
    expect(el, at).toBeTruthy();
    press(el!, true);
    el!.dispatchEvent(
      new WheelEvent("wheel", { bubbles: true, cancelable: true, deltaY: 100 }),
    );
    expect(chosen(), `${at}, with Shift and the wheel`).toEqual(was);
    press(el!);
    expect(chosen(), at).toEqual(keeps ? was : [[], null, []]);
  }
  const controls = all("button, [role=combobox]", w.leaf(c));
  expect(controls.length).toBeGreaterThan(5);
  for (const el of controls)
    for (const among of [
      [a, b],
      [a, c],
    ]) {
      w.selection.only(among);
      press(el);
      expect(chosen().slice(0, 2), el.ariaLabel ?? el.textContent!).toEqual([
        among.includes(c) ? among : [c],
        c,
      ]);
    }
});
