// The docks beside the plots, the gaps between the plots and the plots' own
// moves, on the whole page in jsdom: a run plays every card of `DECK` once,
// in any order, each a thing a person does and how it ends (`PLAY`,
// `end`). jsdom lays nothing out, so `boxOf` does: the docks and the tiles
// share a page WIDE px across as their panes say, and the plots lie in a box
// that stays. After every card `LAWS` compares what the page shows and keeps
// (`look`) with what it did before. The panels' arrangement by itself is
// docks.svelte.test.js's; the page as a browser lays it out, and a panel
// dragged by its header, tests/docks.test.js's.
import { flushSync, mount, tick, unmount } from "svelte";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import fc from "fast-check";
import App from "../App.svelte";
import { message } from "../../tests/fixtures/hub.js";
import * as clock from "./clock.ts";
import { Colors } from "./colors.svelte.ts";
import { DEFAULT, KEY, PANELS, SIDES } from "./docks.svelte.ts";
import { Favorites } from "./favorites.svelte.ts";
import { History } from "./history.svelte.ts";
import { Hub } from "./hub.svelte.ts";
import { lastKey } from "./keyrouter.ts";
import { GUTTER, plotIds, presets } from "./layout.ts";
import { AS_DEALT, dealt, judge } from "./machine.ts";
import { OUTER_INSET, STEP } from "./moves.ts";
import { Page } from "./page.svelte.ts";
import { PlotHost } from "./plothost.ts";
import { makeTab, newPlot } from "./tabs.ts";
import { Views } from "./views.ts";
import { Workspace } from "./workspace.svelte.ts";
import type { Panel, Side } from "./docks.svelte.ts";
import type { Box } from "./layout.ts";
import type { Laws } from "./machine.ts";

// What the panels and the plots show is not looked at here.
vi.mock("./PlotCard.svelte", () => ({ default: () => {} }));
vi.mock("./Properties.svelte", () => ({ default: () => {} }));

const WIDE = 1000,
  PLOTS = { x: 300, y: 60, w: 1600, h: 900 };
/** The least and the most a dock's width is and the width it starts at, as shares of the page, and what a rail of panels takes. */
const LEAST = 12,
  MOST = 45,
  START = 22,
  RAIL = 3.4;
/** Where a handle is let go, as the share its dock would have: on each side of each width that matters; or back on the press. */
const STOPS = [
  "press",
  0,
  RAIL,
  7.6,
  7.8,
  11.9,
  12.1,
  30,
  44.9,
  45.1,
  60,
] as const;
type Stop = number | "press";
/** Where a plot is let go, from the middle of another plot, or of the layout when `outer`: on each cell of the compass, or on none. */
const ACROSS = PLOTS.w / 2 - OUTER_INSET,
  DOWN = PLOTS.h / 2 - OUTER_INSET;
const SPOTS: Record<string, readonly [number, number]> = {
  center: [0, 0],
  left: [-STEP, 0],
  right: [STEP, 0],
  top: [0, -STEP],
  bottom: [0, STEP],
  none: [0, 2000],
  "outer left": [-ACROSS, 0],
  "outer right": [ACROSS, 0],
  "outer top": [0, -DOWN],
  "outer bottom": [0, DOWN],
};

/**
 * What a person does: `t`, a row of PLAY; `how` a drag ends (`end`), let go when not said, or the menu's row; where, the stop a handle goes to, `at`, or
 * a plot's `spot`; and what is `given`: the dock hidden or shown, or an edit just made. The rest is drawn: what `n` and `m` pick and, unless the
 * card says, the `side`, how far a gap goes, `by`, and the stops a handle goes to first, `via`.
 */
interface Card {
  t: string;
  how?: string;
  at?: Stop;
  spot?: string;
  given?: "hidden" | "shown" | "edited";
  by?: number;
  side?: Side;
  via?: readonly Stop[];
}
const times = (n: number, card: Card): Card[] => Array(n).fill(card);
const DECK: readonly Card[] = [
  ...STOPS.map((at): Card => ({ t: "handle", at })),
  ...([7.8, 12.1, 30] as const).map((at): Card => ({
    t: "handle",
    at,
    given: "hidden",
  })),
  { t: "handle", at: 0, via: [44.9] },
  { t: "handle", at: "press", via: [44.9] },
  { t: "handle", at: "press", via: [0] },
  { t: "handle", at: 0, how: "escape", given: "shown" },
  ...(["hidden", "shown"] as const).map((given): Card => ({
    t: "handle",
    at: 26,
    how: "escape",
    given,
  })),
  // Each to a width no other card leaves a dock at, so it always moves the dock.
  ...["blur", "narrow", "narrowEscape", "gone", "goneEscape"].map(
    (how, i): Card => ({ t: "handle", how, at: [18, 20, 24, 28, 32][i] }),
  ),
  { t: "double" },
  ...SIDES.map((side): Card => ({ t: "double", side, given: "hidden" })),
  { t: "rail", given: "hidden" },
  ...times(4, { t: "button" }),
  ...times(3, { t: "head" }),
  ...["Move up", "Move down", "Move to the", "Move to the"].map(
    (how): Card => ({ t: "menu", how }),
  ),
  { t: "gap" },
  ...times(2, { t: "gap", given: "edited", by: 170 }),
  { t: "gap", by: 2000 },
  { t: "gap", by: -2000 },
  ...["escape", "tab", "gone", "undo"].map((how): Card => ({
    t: "gap",
    how,
    given: "edited",
    by: 100,
  })),
  ...Object.keys(SPOTS).map((spot): Card => ({ t: "plot", spot })),
  ...["escape", "tab", "tabUp", "undo", "undoUp"].map((how): Card => ({
    t: "plot",
    how,
    given: "edited",
  })),
  ...["undo", "undo", "redo", "tab", "tab", "arrange", "arrange"].map((t) => ({
    t,
  })),
];

const all = (selector: string) => [
  ...document.querySelectorAll<HTMLElement>(selector),
];
const one = (selector: string) => document.querySelector<HTMLElement>(selector);
const handleOf = (side: Side) =>
  one(`[data-pane-resizer][aria-label^=${side} i]`)!;

/** Where `el` is on the page: a pane by its share, a plot or a gap by its style's shares of the plots' box and its gaps. */
function boxOf(el: HTMLElement): Box {
  if (el.matches(".tile-box")) return PLOTS;
  const across = (WIDE / 100) * +(el.style.flexGrow || 100);
  if (!el.matches(".leaf, .tiles .separator"))
    return { x: 0, y: 0, w: across, h: across };
  const [x, y, w, h] = [
    ...el.getAttribute("style")!.matchAll(/([-\d.]+)% \+ ([-\d.]+) \*/g),
  ].map(
    ([, share, gaps], i) =>
      (+share / 100) * (i % 2 ? PLOTS.h : PLOTS.w) + +gaps * GUTTER,
  );
  return { x: PLOTS.x + x, y: PLOTS.y + y, w, h };
}

/** Whether the window is narrow, and what tells the page when that changes. */
let narrow = false;
const asking = new EventTarget();
beforeAll(() => {
  const inert: CanvasRenderingContext2D = new Proxy(Object.create(null), {
    get: (own, k) =>
      (own[k] ??= () =>
        /^get(Shader|Program)Parameter$/.test(String(k)) || null),
  });
  vi.spyOn(HTMLCanvasElement.prototype, "getContext").mockReturnValue(inert);
  vi.stubGlobal("PointerEvent", class extends MouseEvent {});
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  vi.stubGlobal("matchMedia", () =>
    Object.defineProperty(asking, "matches", {
      get: () => narrow,
      configurable: true,
    }),
  );
  vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockImplementation(
    function (this: HTMLElement) {
      return boxOf(this).w;
    },
  );
  vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockImplementation(
    function (this: HTMLElement) {
      return boxOf(this).h;
    },
  );
  vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(
    function (this: HTMLElement) {
      const b = boxOf(this);
      return new DOMRect(b.x, b.y, b.w, b.h);
    },
  );
  vi.stubGlobal("getSelection", () => null);
  Object.assign(document, { elementsFromPoint: () => [] });
  Object.assign(Element.prototype, {
    getAnimations: () => [],
    hasPointerCapture: () => false,
    scrollIntoView() {},
  });
});
afterAll(() => {
  vi.restoreAllMocks();
  return vi.unstubAllGlobals();
});

let page: Page,
  time: ReturnType<typeof clock.virtual>,
  close = () => {};
/** Opens the page over the tabs of `ws`, closing the one before, and lets its docks come to rest. */
function open(ws: Workspace, history: History) {
  close();
  time = clock.virtual();
  const hub = new Hub(),
    views = new Views(hub);
  hub.close();
  hub.text(message("hub", { id: "test", seq: 0 }));
  page = new Page({
    hub,
    ws,
    history,
    views,
    plots: new PlotHost({ hub, ws, history, views, colors: new Colors(null) }),
  });
  const app = mount(App, {
    target: document.body,
    context: new Map([["page", page]]),
  });
  close = () => {
    void unmount(app);
    return time.end();
  };
  rest();
}
/** Lets a dock that slides come to rest. */
const rest = () => {
  flushSync();
  time.advance(600);
  return flushSync();
};
const narrowed = (is: boolean) => {
  narrow = is;
  asking.dispatchEvent(new Event("change"));
  return rest();
};
const escape = () => {
  document.body.dispatchEvent(
    new KeyboardEvent("keydown", {
      key: "Escape",
      bubbles: true,
      cancelable: true,
    }),
  );
  return flushSync();
};
/** The pointer at (x, y), on `el`, or over the page too once that has left it, sending events `types`. */
function mouse(el: Element, x: number, y: number, ...types: string[]) {
  for (const type of types)
    for (const at of el.isConnected ? [el] : [el, document.body])
      at.dispatchEvent(
        new (type.startsWith("pointer") ? PointerEvent : MouseEvent)(type, {
          bubbles: true,
          cancelable: true,
          clientX: x,
          clientY: y,
        }),
      );
  flushSync();
}

/** The panels kept for dock `side`. */
const kept = (side: Side): Panel[] =>
  (JSON.parse(localStorage.getItem(KEY) ?? "null") ?? DEFAULT)[side];
/** Dock `side`: its width, whether it is a rail, the panels it draws and what its button says; and the panels kept for it and the width it opens at. */
const dockOf = (side: Side) => ({
  width: +one(`[data-pane-id=dock-${side}]`)!.style.flexGrow,
  rail: one(`.dock-frame.${side}`)!.matches(".rail"),
  drawn: all(`.dock-frame.${side} .dock-panel`).map(
    (p) => `${p.ariaLabel}${p.matches(".open") ? "" : ", folded"}`,
  ),
  button: one(`.dock-frame.${side} .dock-button`)?.ariaLabel,
  has: kept(side).map(
    ({ id, open }) => `${PANELS[id].title}${open ? "" : ", folded"}`,
  ),
  opens: +(
    localStorage.getItem(side === "left" ? "tl-side-size" : "tl-right-size") ??
    START
  ),
});
/** What the page shows and keeps. */
const look = () => ({
  left: dockOf("left"),
  right: dockOf("right"),
  tab: page.ws.activeId,
  tabs: page.ws.tabs,
  layout: page.ws.layout,
  undos: page.history.undos.length,
  redos: page.history.redos.length,
  chosen: [...page.ws.selected, page.ws.focusedId],
  plots: all(".leaf").map((el) => ({ id: el.dataset.plot!, ...boxOf(el) })),
  gaps: all(".tiles .separator").map((el) => ({
    ...boxOf(el),
    at: +el.ariaValueNow!,
  })),
  /** What shows of a drag while it lasts: marks on the page, and the pointer's look. */
  dragging: [
    all(
      "[data-active=pointer], .separator.active, .drop-preview, .compass, .move-ghost",
    ).length,
    getComputedStyle(document.body).cursor,
  ],
});
type Look = ReturnType<typeof look>;

/** Does what `how` says to the page. `narrow` is the window made narrow and wide again, `gone` the page closed and opened again, and one ending in `Escape` that and then Escape; after one ending in `Up` the pointer is let go without moving. */
function end(how: string) {
  if (how.startsWith("narrow")) {
    narrowed(true);
    narrowed(false);
  }
  if (how === "blur") window.dispatchEvent(new FocusEvent("blur"));
  if (how.startsWith("undo")) page.history.undo();
  if (how.startsWith("tab"))
    page.ws.selectTab(page.ws.tabs.find((t) => t.id !== page.ws.activeId)!.id);
  if (how.startsWith("gone")) open(page.ws, page.history);
  if (/escape/i.test(how)) escape();
  flushSync();
}

const drawn = fc.record({
  side: fc.constantFrom(...SIDES),
  via: fc.array(fc.constantFrom(...STOPS), { maxLength: 2 }),
  by: fc.integer({ min: -350, max: 350 }),
  n: fc.nat(100),
  m: fc.nat(100),
});
type Step = Required<Omit<Card, "given">> &
  Pick<Card, "given"> & { n: number; m: number };
const pick = <T>(of: readonly T[], n: number) => of[n % of.length];
/** The header step `s` presses. */
const headOf = (s: Step) => pick(all(`.dock-frame.${s.side} .dock-head`), s.n);

/** A step as it went: the page before it and after it; and of a drag, the page just before its end and, where something other than the pointer ended it, as the pointer moves on; and the plot moved and the place shown for it. */
interface Went {
  s: Step;
  b: Look;
  a: Look;
  held?: Look;
  ended?: Look;
  preview?: Box | null;
  id?: string;
}
type Midway = Omit<Went, "s" | "b" | "a">;
/** Drags `el` from (x, y) through `via`, and ends it as step `s` says. */
function drag(
  s: Step,
  el: Element,
  x: number,
  y: number,
  via: readonly (readonly [number, number])[],
  id = "",
  down = () => mouse(el, x, y, "pointerdown", "mousedown"),
): Midway {
  const tab = page.ws.activeId;
  down();
  for (const [x, y] of via) mouse(el, x, y, "pointermove", "mousemove");
  const [atX, atY] = via.at(-1)!,
    preview = page.drags.preview && { ...page.drags.preview },
    held = look();
  end(s.how);
  if (s.how && !s.how.endsWith("Up"))
    mouse(el, atX, atY, "pointermove", "mousemove");
  const ended = look();
  mouse(el, atX, atY, "pointerup", "mouseup");
  if (s.how.startsWith("tab")) page.ws.selectTab(tab);
  return { held, ended, preview, id };
}

const PLAY: Record<string, (s: Step) => Midway | void | Promise<void>> = {
  handle(s) {
    const { width } = dockOf(s.side),
      out = s.side === "left" ? 10 : -10;
    return drag(
      s,
      handleOf(s.side),
      500,
      500,
      [...s.via, s.at]
        .map((to) => 500 + out * (to === "press" ? 0 : to - width))
        .map((at) => [at, at]),
    );
  },
  double: (s) => mouse(handleOf(s.side), 500, 500, "dblclick"),
  button: (s) => one(`.dock-frame.${s.side} .dock-button`)!.click(),
  rail: (s) => one(`.dock-side.${s.side}.rail`)!.click(),
  head(s) {
    const head = headOf(s);
    const [dx, dy] = pick(
      [
        [0, 0],
        [2, 0],
        [2, 2],
      ],
      s.m,
    );
    mouse(head, 50, 50, "pointerdown", "mousedown");
    mouse(head, 50 + dx, 50 + dy, "pointermove", "mousemove");
    const held = look();
    mouse(head, 50 + dx, 50 + dy, "pointerup", "mouseup", "click");
    return { held };
  },
  async menu(s) {
    mouse(headOf(s), 50, 50, "contextmenu");
    await tick();
    all("[role=menu][data-state=open] [role=menuitem]")
      .find((row) => row.textContent!.startsWith(s.how))!
      .click();
    await tick();
  },
  gap: (s) =>
    drag(s, pick(all(".tiles .separator"), s.n), 500, 500, [
      [500, 500],
      [500 + s.by, 500 + s.by],
    ]),
  plot(s) {
    const { plots } = look(),
      from = pick(plots, s.n),
      [dx, dy] = SPOTS[s.spot];
    const on = s.spot.startsWith("outer")
        ? PLOTS
        : pick(plots, s.n + 1 + (s.m % (plots.length - 1))),
      to = [on.x + on.w / 2 + dx, on.y + on.h / 2 + dy] as const;
    return drag(
      s,
      document.body,
      from.x,
      from.y,
      [[from.x + 9, from.y + 9], to],
      from.id,
      () =>
        page.drags.startMove(
          from.id,
          new PointerEvent("pointerdown", { clientX: from.x, clientY: from.y }),
        ),
    );
  },
  undo: () => void page.history.undo(),
  redo: () => void page.history.redo(),
  tab: () => end("tab"),
  arrange: (s) =>
    page.history.group("Arrange", () =>
      page.ws.arrange(pick(["rows", "columns", "grid", "focus"], s.n)),
    ),
};

const EDIT = ["tabs", "layout", "undos", "redos", "plots", "gaps"] as const;
/** What of the page a step of each kind may change; the rest, as the other dock's width and its panels, stays. */
const TOUCHES: Record<string, readonly string[]> = {
  menu: SIDES,
  gap: EDIT,
  plot: EDIT,
  arrange: EDIT,
  undo: [...EDIT, "tab"],
  redo: [...EDIT, "tab"],
  tab: ["tab", "layout", "plots", "gaps"],
};
/** `l` without `keys`, nor the plots selected, which a press anywhere may let go of, nor what shows of a drag. */
const without = (l: Look, keys: readonly string[]) =>
  Object.fromEntries(
    Object.entries(l).filter(
      ([k]) => !["chosen", "dragging", ...keys].includes(k),
    ),
  );
const byName = (a: string, b: string) => a.localeCompare(b);
/** The area boxes `a` and `b` share. */
const shared = (a: Box, b: Box) =>
  Math.max(0, Math.min(a.x + a.w, b.x + b.w) - Math.max(a.x, b.x)) *
  Math.max(0, Math.min(a.y + a.h, b.y + b.h) - Math.max(a.y, b.y));
/** Whether what ended drag `w` puts it down where the pointer is. */
const letGo = ({ s, held }: Went) =>
  held && (s.t === "handle" ? !/^escape|narrowEscape/.test(s.how) : !s.how);
/** Whether `w` is a handle let go at a stop of which `at` is true. */
const stopped = (w: Went, at: (stop: number) => boolean) =>
  w.s.t === "handle" && letGo(w) && at(Number(w.s.at));
/** What is so after every step the first of each says, by what a person sees. */
const LAWS: Laws<Went> = {
  "every panel is in one dock, and a dock draws its own, a rail none": [
    () => true,
    ({ a }) => {
      expect(
        [...a.left.has, ...a.right.has]
          .map((name) => name.split(",")[0])
          .sort(byName),
      ).toEqual(
        Object.values(PANELS)
          .map((p) => p.title)
          .sort(byName),
      );
      for (const side of SIDES)
        expect(a[side].drawn).toEqual(a[side].rail ? [] : a[side].has);
    },
  ],
  "a dock is as wide as it opens, or a rail": [
    () => true,
    ({ a }) => {
      for (const side of SIDES)
        expect(a[side].width).toBeCloseTo(
          a[side].rail ? RAIL : a[side].opens,
          1,
        );
    },
  ],
  "its button says what it does": [
    () => true,
    ({ a }) =>
      SIDES.forEach((side) =>
        expect(a[side].button).toBe(
          `${a[side].rail ? "Show" : "Hide"} the ${side} dock`,
        ),
      ),
  ],
  "the plots and the gaps fill their box and none lies on another": [
    () => true,
    ({ a }) => {
      const boxes = [...a.plots, ...a.gaps];
      expect(boxes.reduce((n, r) => n + shared(r, PLOTS), 0)).toBeCloseTo(
        PLOTS.w * PLOTS.h,
        0,
      );
      expect(
        boxes
          .flatMap((r, i) => boxes.slice(i + 1).map((q) => shared(r, q)))
          .reduce((n, v) => n + v, 0),
      ).toBeCloseTo(0, 0);
    },
  ],
  "a step changes only what it is about": [
    () => true,
    ({ s, b, a }) => {
      const about = TOUCHES[s.how.startsWith("undo") ? "undo" : s.t] ?? [
        s.side,
      ];
      expect(without(a, about)).toEqual(without(b, about));
    },
  ],
  "a drag that something else ended shows nothing more as the pointer moves on":
    [
      ({ s, ended }) => ended && s.how && !s.how.endsWith("Up"),
      ({ ended }) => expect(ended!.dragging).toEqual([0, ""]),
    ],
  "nothing of a drag stays, and the next Escape is the page’s": [
    ({ s, held }) => held && s.t !== "head",
    ({ a }) => {
      expect(a.dragging).toEqual([0, ""]);
      page.ws.selection.only([a.plots[0].id]);
      escape();
      expect([lastKey()?.by === "drag", page.ws.selected.size]).toEqual([
        false,
        0,
      ]);
    },
  ],
  "a drag called off leaves everything as it was": [
    (w) => w.held && w.s.t !== "head" && !letGo(w),
    ({ s, b, a, ended }) =>
      expect(without(a, [])).toEqual(
        without(s.how.startsWith("undo") ? ended! : b, []),
      ),
  ],
  "Escape of a plot’s move lets go of the plots selected too": [
    (w) => w.s.t === "plot" && w.s.how === "escape",
    ({ a }) => expect(a.chosen).toEqual([null]),
  ],
  "a handle back on its press leaves its dock as it was": [
    (w) => w.s.t === "handle" && w.s.at === "press",
    ({ a, b }) => expect(without(a, [])).toEqual(without(b, [])),
  ],
  "a handle let go leaves the dock’s edge at the pointer, from its least width to its most":
    [
      (w) => stopped(w, (at) => at >= LEAST),
      ({ s, a }) => {
        expect(a[s.side].rail).toBe(false);
        expect(a[s.side].width).toBeCloseTo(Math.min(MOST, Number(s.at)), 1);
      },
    ],
  "a handle let go nearer the rail than the least width hides its dock, which opens as wide as it was":
    [
      (w) => stopped(w, (at) => at < (LEAST + RAIL) / 2),
      ({ s, a, b }) =>
        expect([a[s.side].rail, a[s.side].opens]).toEqual([
          true,
          b[s.side].opens,
        ]),
    ],
  "a handle let go nearer the least width leaves its dock that wide, or hidden if it was":
    [
      (w) => stopped(w, (at) => at > (LEAST + RAIL) / 2 && at < LEAST),
      ({ s, a, b }) =>
        expect([a[s.side].rail, a[s.side].opens]).toEqual(
          b[s.side].rail ? [true, b[s.side].opens] : [false, LEAST],
        ),
    ],
  "a double-click on a handle gives its dock the width it starts at, and shows it":
    [
      ({ s }) => s.t === "double",
      ({ s, a }) =>
        expect(a[s.side]).toMatchObject({ opens: START, rail: false }),
    ],
  "the button hides a dock or shows it, and a click on a rail shows it; its panels and its width stay":
    [
      ({ s }) => s.t === "button" || s.t === "rail",
      ({ s, a, b }) => {
        const { has, opens, rail } = b[s.side];
        expect(a[s.side]).toMatchObject({ has, opens, rail: !rail });
      },
    ],
  "a click on a header folds its panel or unfolds it as it is let go": [
    ({ s, held }) => s.t === "head" && held,
    ({ s, a, b, held }) => {
      expect(without(held!, [])).toEqual(without(b, []));
      const at = s.n % b[s.side].has.length;
      expect(a[s.side]).toEqual({
        ...b[s.side],
        ...Object.fromEntries(
          (["drawn", "has"] as const).map((k) => [
            k,
            b[s.side][k].map((name, i) =>
              i !== at
                ? name
                : name.includes(",")
                  ? name.split(",")[0]
                  : `${name}, folded`,
            ),
          ]),
        ),
      });
    },
  ],
  "a row of a header’s menu moves its panel a place up or down, or last in the other dock, which shows, and leaves the others in their order":
    [
      ({ s }) => s.t === "menu",
      ({ s, a, b }) => {
        const { has } = b[s.side],
          name = pick(has, s.n),
          others = (l: Look) =>
            SIDES.map((side) => l[side].has.filter((is) => is !== name)),
          to = SIDES.find((side) => a[side].has.includes(name))!;
        expect(others(a)).toEqual(others(b));
        expect([to === s.side, a[to].rail]).toEqual([
          s.how !== "Move to the",
          false,
        ]);
        if (to === s.side)
          expect(a[to].has.indexOf(name)).toBe(
            Math.min(
              has.length - 1,
              Math.max(0, has.indexOf(name) + (s.how === "Move up" ? -1 : 1)),
            ),
          );
        else expect(a[to].has.at(-1)).toBe(name);
      },
    ],
  "a gap follows the pointer to the end of its travel, and stays where it is let go":
    [
      (w) => w.s.t === "gap" && letGo(w),
      ({ s, a, b, held }) => {
        expect(a.plots).toEqual(held!.plots);
        const at = s.n % b.gaps.length,
          [now, was] = [a.gaps[at], b.gaps[at]],
          moved = now.x - was.x || now.y - was.y;
        if (now.at === 8 || now.at === 92)
          expect(moved / (s.by || 1)).toBeLessThan(1.01);
        else expect(moved).toBeCloseTo(s.by, 0);
      },
    ],
  "a plot lands in the place it showed": [
    (w) => w.s.t === "plot" && letGo(w) && w.preview,
    ({ a, preview, id }) => {
      const landed = a.plots.find((p) => p.id === id)!;
      for (const k of ["x", "y", "w", "h"] as const)
        expect(landed[k]).toBeCloseTo(preview![k], 1);
    },
  ],
  "a plot let go where no place shows stays where it was": [
    (w) => w.s.t === "plot" && letGo(w) && !w.preview,
    ({ a, b }) => expect(without(a, [])).toEqual(without(b, [])),
  ],
  "an undo takes back the whole of a change, and a redo makes it again": [
    ({ s, a, b }) =>
      ["gap", "plot", "arrange"].includes(s.t) && a.undos > b.undos,
    ({ a, b }) => {
      expect([a.undos, a.redos]).toEqual([b.undos + 1, 0]);
      page.history.undo();
      expect(page.ws.tabs).toEqual(b.tabs);
      page.history.redo();
      expect(page.ws.tabs).toEqual(a.tabs);
    },
  ],
};

it("the docks, the gaps and the plots go where they are put, and stay where they were when they are not", async () => {
  const laws = judge(LAWS);
  await fc.assert(
    fc.asyncProperty(dealt(DECK, drawn), async (cards) => {
      localStorage.clear();
      const tabs = [presets.columns, presets.grid].map((preset, k) => {
        const plots = [0, 1, 2, 3]
          .slice(k)
          .map(() => newPlot("time", "overlay", []));
        return makeTab(`${k}`, {
          plots: Object.fromEntries(plots.map((p) => [p.id, p])),
          layout: preset(plots.map((p) => p.id)),
        });
      });
      const ws = new Workspace({ tabs, activeId: tabs[0].id });
      const history = new History(ws, new Favorites(null));
      open(ws, history);
      for (const card of cards) {
        const s: Step = { at: 30, spot: "center", how: "", ...card },
          { docks } = page;
        // Neither dock loses its last panel: on a page opened with a dock hidden, that dock, shown again, does not hide by its handle once the other is empty.
        if (s.how === "Move to the" && docks[s.side].length < 2)
          s.side = s.side === "left" ? "right" : "left";
        // Wider than it starts at.
        if (s.t === "double") void PLAY.handle(s);
        if (
          s.given === "hidden" ||
          s.given === "shown" ||
          s.t === "head" ||
          s.t === "menu"
        )
          docks.hide(s.side, s.given === "hidden");
        // The layouts before the edit and after it have the same gaps, each across the other way.
        if (s.given === "edited")
          for (const to of pick(
            [
              ["rows", "columns"],
              ["columns", "rows"],
            ] as const,
            s.m,
          ))
            history.group("Arrange", () => ws.arrange(to));
        if (s.t === "plot")
          ws.selection.only([pick(plotIds(ws.layout), s.n + 1)]);
        rest();
        const b = look(),
          midway = await PLAY[s.t](s);
        rest();
        const w: Went = { ...midway, s, b, a: look() };
        laws.hold(w, s);
        flushSync();
      }
      close();
      close = () => {};
    }),
    AS_DEALT,
  );
  laws.allMet();
}, 60_000);
