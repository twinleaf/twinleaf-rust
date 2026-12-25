// The docks as a browser lays them out, on two pages with the real mouse: the
// page's own arrangement with few rows, and one with the properties in the
// left dock and many. A page plays each of its cards once, in any order,
// each a thing a person does (`PLAY`), and as its docks rest every law of
// LAWS holds. Which panel is where, what is saved and which width a drag
// ends at are src/lib/docks.sim.test.ts's, whose page has no layout.
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { page as browser, commands } from "vitest/browser";
import { DEFAULT, KEY, PANELS, SIDES } from "../src/lib/docks.svelte.ts";
import { AS_DEALT, dealt, judge } from "../src/lib/machine.ts";
import { SCROLL_REST_MS } from "../src/lib/scrolling.ts";
import {
  centre,
  clickOn,
  dropped,
  glide,
  mountPage,
  pickItem,
  pressKey,
  rested,
  rightClick,
  settle,
  typeInto,
  until,
  wait,
  watchFrames,
} from "./harness/page.js";
import { entry, message, trace } from "./fixtures/hub.js";

const LIST = "[data-slot=scroll-area-viewport]",
  BAR = "[data-slot=scroll-area-scrollbar]",
  THUMB = "[data-slot=scroll-area-thumb]";
const FIELD = 'input[aria-label^="Filter the properties"]',
  PRESSED =
    "button, input, a[href], [role=button], [role=checkbox], [role=switch]";
/** Narrower than this, in px, a dock's frame is a rail or sliding to one. */
const LEAST = 100;

/** What a person does: `t`, a row of PLAY; `how`, or `what` it is done to; whether the other dock is hidden, a `rail`; and drawn, unless given, its dock, `side`, and what `n` and `m` pick. */
const DECK = [
  ...[900, 760, 520, 340].map((tall) => ({ t: "window", tall })),
  ...SIDES.flatMap((side) => [
    { t: "button", side },
    { t: "button", side },
  ]),
  ...[
    [0.04, 0, 0],
    [0.5, 2, 0],
    [0.96, 2, 2],
    [0.5, 0, 0],
  ].map((how, i) => ({ t: "fold", how, rail: i === 1 })),
  { t: "carry", how: "over", rail: true },
  { t: "menu" },
  ...["signals", "setting", "report", "action", "other"].map((what) => ({
    t: "grow",
    what,
  })),
  ...SIDES.flatMap((side) => [
    { t: "scroll", side },
    { t: "use", side },
  ]),
  { t: "filter", text: "p1" },
  { t: "filter", text: "" },
  { t: "pick" },
];
/** What goes the same way whatever the docks hold, done on the first page alone. */
const ONCE = [
  ...["shown", "outside", "hidden"].map((how) => ({ t: "handle", how })),
  ...["over", "escape", "amid"].map((how) => ({ t: "carry", how })),
  { t: "shut" },
];
const opened = (ids) => ids.map((id) => ({ id, open: true }));
/** Each page: its cards, before them the first panel of the dock with no filter, `bare`, carried out and back to the first place, for which the next slides down past the dock's button; the devices, the rows of each kind and the arrangement saved. */
const PAGES = [
  {
    bare: "left",
    cards: [...DECK, ...ONCE],
    routes: ["/", "/0"],
    rows: { signals: 3, setting: 2, report: 2, action: 2, other: 2 },
    saved: {},
  },
  {
    bare: "right",
    cards: DECK,
    routes: ["/", "/0", "/1"],
    rows: { signals: 30, setting: 14, report: 14, action: 10, other: 6 },
    saved: {
      [KEY]: {
        left: opened([
          "settings",
          "reports",
          "favorites",
          "actions",
          "other",
          "diagnostics",
        ]),
        right: opened(["devices", "signals"]),
        hidden: {},
      },
    },
  },
];
/** The panels of properties a page has rows for, and each one's kind: how its rows are named and what the hub says of them. */
const KINDS = {
  settings: {
    kind: "setting",
    channel: "setting",
    type: "f32",
    access: ["read", "write"],
  },
  reports: { kind: "report", channel: "report", type: "f32", access: ["read"] },
  actions: { kind: "action", channel: "action", type: null, access: [] },
  other: {
    kind: "other",
    channel: null,
    type: "f32",
    access: ["read", "write"],
  },
};
const namesOf = ({ kind }, rows) =>
  Array.from({ length: rows[kind] }, (_, i) => `${kind}.p${i}`);
/** The properties of a page of `rows`, as `mountPage` takes them. */
const table = (rows) =>
  Object.values(KINDS).flatMap((is) =>
    namesOf(is, rows).map((name, value) => ({
      name,
      value,
      channel: is.channel,
      type: is.type,
      access: is.access,
    })),
  );

const all = (selector, within = document) => [
  ...within.querySelectorAll(selector),
];
const across = (side) => (side === "left" ? "right" : "left");
const pick = (of, n) => of[n % of.length];
const frameOf = (side) => document.querySelector(`.dock-frame.${side}`);
const dockOf = (side) => frameOf(side).querySelector(".dock");
const handleOf = (side) =>
  document.querySelector(`[data-pane-resizer][aria-label^=${side} i]`);
const railed = (side) => frameOf(side).matches(".rail");
const panelsOf = (side) => all(".dock-panel", frameOf(side));
const panelOf = (id) =>
  document.querySelector(`.dock-panel[aria-label="${PANELS[id].title}"]`);
const titleIn = (panel) => panel.querySelector(".dock-title");
/** The panels of dock `side` that its filter is for. */
const filteredIn = (side) =>
  Object.keys(PANELS)
    .filter((id) => PANELS[id].channels)
    .map(panelOf)
    .filter((panel) => frameOf(side).contains(panel));
const kept = () =>
  JSON.parse(localStorage.getItem(KEY) ?? "null") ?? { ...DEFAULT, hidden: {} };
const shows = (side) => kept()[side].length > 0 && !kept().hidden[side];

/** The box {l, t, r, b} of `el`, and of what is within its border and beside its scroll bar, `inner`. */
const box = (el) =>
  (({ left, top, right, bottom }) => ({
    l: left,
    t: top,
    r: right,
    b: bottom,
  }))(el.getBoundingClientRect());
const inner = (el) =>
  (({ l, t }) => ({
    l: l + el.clientLeft,
    t: t + el.clientTop,
    r: l + el.clientLeft + el.clientWidth,
    b: t + el.clientTop + el.clientHeight,
  }))(box(el));
const meet = (a, b) => ({
  l: Math.max(a.l, b.l),
  t: Math.max(a.t, b.t),
  r: Math.min(a.r, b.r),
  b: Math.min(a.b, b.b),
});
const some = (a) => a.r - a.l > 0.5 && a.b - a.t > 0.5;

/** What shows of box `at`, of something in `el`: cut to every box about it that clips or scrolls, and to below its table's header where that stays as the rows scroll. */
function shown(el, at) {
  let out = at;
  for (let a = el; !a.matches(".dock-frame"); a = a.parentElement)
    if (getComputedStyle(a).overflow !== "visible")
      out = meet(out, a.clientWidth ? inner(a) : box(a));
  const head = !el.closest("thead") && el.closest("table")?.querySelector("th");
  return head && getComputedStyle(head).position === "sticky"
    ? meet(out, { ...out, t: box(head).b })
    : out;
}
/** The lane the browser draws dock `side`'s own scroll bar in, below the row its button is in; null while the dock does not scroll. */
function laneOf(side) {
  const dock = dockOf(side),
    at = box(dock),
    wide = dock.offsetWidth - dock.clientWidth;
  return dock.scrollHeight > dock.clientHeight
    ? {
        ...at,
        l: at.r - wide,
        t:
          at.t +
          (parseFloat(
            getComputedStyle(dock, "::-webkit-scrollbar-track").marginTop,
          ) || 0),
      }
    : null;
}
const alphaOf = (colour) =>
  +(colour.match(/(?:\/|^rgba.*,) ?([\d.]+)\)$/)?.[1] ?? 1);
/** A scroll bar's look: the widths of its lane and its thumb, how far in the thumb is, whether its ends are round, and how opaque it is. */
const lookOf = (lane, thumb, inset, css) => ({
  look: `${lane} ${thumb} ${inset} ${parseFloat(css.borderTopLeftRadius) >= thumb / 2}`,
  alpha: alphaOf(css.backgroundColor),
});
/** The look of each scroll bar dock `side` shows: its own, which the browser draws, and its lists'. */
function barsOf(side) {
  const lane = laneOf(side),
    css = getComputedStyle(dockOf(side), "::-webkit-scrollbar-thumb"),
    [left, right] = [css.borderLeftWidth, css.borderRightWidth].map(parseFloat),
    wide = lane && lane.r - lane.l;
  const lists = all(THUMB, dockOf(side))
    .filter((el) => some(box(el)))
    .map((el) => {
      const bar = box(el.parentElement),
        at = box(el);
      return lookOf(
        bar.r - bar.l,
        at.r - at.l,
        at.l - bar.l,
        getComputedStyle(el),
      );
    });
  // The browser draws the dock's bar as styled only while the dock leaves its width to that styling.
  return lane
    ? [
        lookOf(
          getComputedStyle(dockOf(side)).scrollbarWidth === "auto"
            ? wide
            : "its own",
          wide - left - right,
          left,
          css,
        ),
        ...lists,
      ]
    : lists;
}
/** Everything in dock `side`'s frame that is pressed or read and shows, each {what, el, at}: its controls, its text and its scroll bars. */
function things(side) {
  const frame = frameOf(side),
    out = [],
    walk = document.createTreeWalker(frame, NodeFilter.SHOW_TEXT),
    range = document.createRange();
  for (const el of all(`${PRESSED}, ${THUMB}`, frame))
    if (getComputedStyle(el).opacity !== "0")
      out.push({
        what: el.ariaLabel || el.textContent.trim() || el.dataset.slot,
        el,
        at: shown(el, box(el)),
      });
  for (let node; (node = walk.nextNode());) {
    range.selectNodeContents(node);
    const el = node.parentElement;
    if (node.data.trim() && getComputedStyle(el).visibility !== "hidden")
      out.push({
        what: `“${node.data.trim()}”`,
        el,
        at: shown(el, box(range)),
      });
  }
  if (laneOf(side))
    out.push({ what: "the dock’s scroll bar", at: laneOf(side) });
  return out.filter((thing) => some(thing.at));
}
/** Whether things `a` and `b`, neither in the other, lie one on the other: at some point of a grid over where their boxes meet the browser finds both. */
function overlap(a, b) {
  const m = meet(a.at, b.at);
  if (!some(m) || a.el?.contains(b.el) || b.el?.contains(a.el)) return false;
  return Array.from({ length: 25 }, (_, k) =>
    document.elementsFromPoint(
      m.l + ((m.r - m.l) * ((k % 5) + 0.5)) / 5,
      m.t + ((m.b - m.t) * (Math.floor(k / 5) + 0.5)) / 5,
    ),
  ).some((hits) =>
    [a, b].every(({ el }) => !el || hits.some((hit) => el.contains(hit))),
  );
}

/** The share of its dock's height that `panel` gives way down to, as the stylesheet states it, '66.667%', and that in px. */
const shareOf = (panel) => panel.computedStyleMap().get("height").toString();
const sharePx = (panel) =>
  (parseFloat(shareOf(panel)) / 100) * panel.parentElement.clientHeight;
const tallness = (panel) => panel.getBoundingClientRect().height;
const grown = (panel) => tallness(panel) > sharePx(panel) + 1;
/** What of a panel's own decides its height: its rows, an empty list's notice, and its edit bar. */
const OWN = [
  "tr, .chip, .device, [data-name]",
  ".props-empty, .sig-empty, .empty",
  ".write-bar",
];

/** The docks as they stand: each one's edges, whether it is a rail, its panels, its scroll bars, and where everything in it is. */
const look = () =>
  Object.fromEntries(
    SIDES.map((side) => {
      const at = box(frameOf(side)),
        panels = panelsOf(side).map((panel) => [
          panel.ariaLabel,
          {
            open: panel.matches(".open"),
            grown: grown(panel),
            tall: tallness(panel),
            wide: panel.clientWidth,
            own: OWN.map((own) => all(own, panel).length).join(),
          },
        ]);
      return [
        side,
        {
          ...at,
          wide: at.r - at.l,
          rail: railed(side),
          panels: Object.fromEntries(panels),
          bars: barsOf(side),
          placed: JSON.stringify(
            all(`${BAR}, ${LIST}, tr, .chip, .dock-head`, frameOf(side)).map(
              box,
            ),
          ),
        },
      ];
    }),
  );
/** How each dock's frame stands, as text: its classes, its left edge and its right. */
const stand = () =>
  JSON.stringify(
    SIDES.filter(frameOf).map((side) => [
      frameOf(side).className,
      box(frameOf(side)).l,
      box(frameOf(side)).r,
    ]),
  );
/** What is wrong with the docks as a frame draws them: panels in a rail or in a dock as narrow as one, but those faded out as it shuts, or a header under a button. */
const faults = () =>
  SIDES.filter(frameOf)
    .flatMap((side) => {
      const frame = frameOf(side),
        wide = frame.getBoundingClientRect().width,
        button = frame.querySelector(".dock-button"),
        faded = getComputedStyle(dockOf(side)).opacity < 0.01;
      const heads = faded
          ? []
          : all(".dock-head", frame).filter((head) =>
              some(meet(box(head), box(frame))),
            ),
        covered =
          button &&
          heads.find((head) =>
            overlap(
              { el: button, at: box(button) },
              { el: head, at: box(head) },
            ),
          );
      return [
        ...(heads.length && (railed(side) || wide < LEAST)
          ? [`the ${side} dock, ${wide} px wide, draws ${heads.length} panels`]
          : []),
        ...(covered ? [`the ${side} dock’s button is on a header`] : []),
      ];
    })
    .join("; ");
const buttonTops = () =>
  all(".dock-frame .dock-button")
    .map((el) => box(el).t)
    .join();

/** The page there is: what `mountPage` gave, the rows it has and what they are filtered by. */
let on;
/** Mounts page `page` of PAGES in place of the one there is. */
async function mount({ rows, routes, saved }) {
  on?.dispose();
  on = {
    ...(await mountPage(
      [["s0.x"]],
      "columns",
      0,
      Array.from({ length: rows.signals }, (_, i) => `s${i}.x`),
      table(rows),
      { routes, saved },
    )),
    rows: { ...rows },
    text: "",
  };
  await settle(6);
}
const slid = () =>
  !document.querySelector(
    ".layout.sliding, .dock-frame.opening, .dock-frame.closing",
  ) && SIDES.every((side) => railed(side) === !shows(side));
const overPlots = () => centre(document.querySelector(".tiles"));
/** Waits for the docks to rest: nothing carried or sliding, the pointer on the plots, no focus in a dock, and no scroll within the time one still counts. */
async function rest() {
  expect(
    (await dropped()) && (await until(slid)),
    "the docks come to rest",
  ).toBe(true);
  await commands.mouse([["move", ...overPlots()]]);
  document.activeElement?.blur();
  await settle();
  await wait(SCROLL_REST_MS + 50);
  expect(await rested(stand, 3), "the docks stand still").toBe(true);
}
/** Lets the rails widen for a panel held. */
const held = async () => {
  await wait(500);
  return await rested(stand, 3);
};
const press = (side) => clickOn(frameOf(side).querySelector(".dock-button"));
/** Moves `panel` to the other dock by its header's menu. */
async function sendAcross(panel) {
  titleIn(panel).scrollIntoView({ block: "nearest" });
  await rightClick(centre(titleIn(panel)));
  await pickItem("Move to the");
  await until(
    () => !document.querySelector("[data-slot=context-menu-content]"),
  );
}
const palette = () => document.querySelector("[data-slot=dialog-overlay]");

const PLAY = {
  window: ({ tall }) => browser.viewport(1200, tall),
  /** Drags the handle to where its dock is 160 to 500 px wide, and lets go there or `outside` the page; says how far the handle is from the pointer there. */
  async handle({ side, how, n, b }) {
    const [x, y] = centre(handleOf(side)),
      out = side === "left" ? 1 : -1,
      to = x + out * (160 + n * 3.4 - b[side].wide);
    await commands.mouse([
      ["move", x, y],
      ["down"],
      ...glide([x, y], [to, y]),
      ...(how === "outside" ? [["move", to, -40]] : []),
    ]);
    const off = centre(handleOf(side))[0] - to;
    await commands.mouse([["up"], ["move", to + 50, y]]);
    return { off, to, by: to - x };
  },
  button: ({ side }) => press(side),
  /** A click on a header, a share of the way across it, that moves a px or two before it is let go. */
  async fold({ panel, how: [share, dx, dy] }) {
    const head = panel.querySelector(".dock-head");
    head.scrollIntoView({ block: "nearest" });
    await settle();
    const { l, r } = box(head),
      at = [l + share * (r - l), centre(head)[1]];
    await commands.mouse([
      ["move", ...at],
      ["down"],
      ["wait", 50],
      ["move", at[0] + dx, at[1] + dy],
      ["wait", 80],
      ["up"],
      ["wait", 80],
    ]);
  },
  /** Carries a panel over the plots and lets go of it `over` the other dock, `back` in its own after the other, on the plots after `escape`, or in the other after a command to hide a dock, `amid`; says how wide each dock was meanwhile. */
  async carry({ side, panel, how, m }) {
    titleIn(panel).scrollIntoView({ block: "nearest" });
    await settle();
    const from = centre(titleIn(panel)),
      widths = watchFrames(() =>
        JSON.stringify(
          SIDES.map((s) => frameOf(s).getBoundingClientRect().width),
        ),
      );
    let at = [from[0] + 12, from[1] + 12];
    await commands.mouse([
      ["move", ...from],
      ["down"],
      ["move", from[0] + 6, from[1] + 6],
      ["wait", 60],
      ["move", ...at],
    ]);
    await held();
    const carry = async (to) => {
      await commands.mouse([
        ...glide(at, to, 5),
        ["wait", 120],
        ["move", to[0] + 2, to[1] + 3],
        ["wait", 120],
      ]);
      // Frame by frame through the slide of the panels that make room.
      await settle(12);
      at = to;
    };
    const spot = (s) =>
      railed(s)
        ? centre(frameOf(s))
        : [centre(dockOf(s))[0], box(dockOf(s)).t + 30 + m];
    await carry(overPlots());
    if (how === "amid") {
      await pressKey("Control+k");
      await until(palette);
      for (const key of `dock ${pick(
        SIDES.filter((s) => !railed(s)),
        m,
      )}`)
        await pressKey(key);
      await wait(100);
      await pressKey("Enter");
      expect(await until(() => !palette()), "the palette closes").toBe(true);
      await held();
    }
    if (how === "escape") await pressKey("Escape");
    else await carry(spot(across(side)));
    if (how === "back") {
      await carry(overPlots());
      await carry(spot(side));
    }
    await held();
    const places = all(".dock-side:not(.rail) .dock-button").flatMap((el) =>
      all(".dock-panel.shadow:first-child", el.closest(".dock-frame")).map(
        (place) => [shown(place, box(place)), box(el)],
      ),
    );
    const meanwhile = widths().map((text) => JSON.parse(text));
    await commands.mouse([["up"]]);
    return { meanwhile, places };
  },
  menu: ({ panel }) => sendAcross(panel),
  grow({ what, n }) {
    const { hub, rows } = on,
      was = rows[what];
    rows[what] += 1 + (n % 12);
    if (what !== "signals")
      return hub.session.text(
        message("table", {
          rpcs: table(rows).map(({ name, channel, type, access }) =>
            entry(type, {
              name,
              channel,
              access,
              readable: access.includes("read"),
            }),
          ),
        }),
      );
    for (let i = was; i < rows.signals; i++)
      hub.session.text(
        trace({
          id: hub.session.traces.size,
          name: `s${i}.x`,
          stream: `s${i}`,
        }),
      );
  },
  scroll({ side, n, m }) {
    for (const [i, el] of [dockOf(side), ...all(LIST, dockOf(side))].entries())
      el.scrollTop = ((i ? m : n) / 100) * (el.scrollHeight - el.clientHeight);
  },
  /** The pointer over the dock, a scroll of it and of each list in it, there and back, and the keys' focus on each header; says how the docks were in each, and what a header's focus ring lay on. */
  async use({ side, n }) {
    const uses = [],
      rings = [],
      note = (when) => uses.push([when, look()]);
    await commands.mouse([["move", ...centre(dockOf(side))]]);
    await settle();
    note("under the pointer");
    for (const el of [dockOf(side), ...all(LIST, dockOf(side))].filter(
      (el) => el.scrollHeight > el.clientHeight,
    )) {
      await rest();
      const was = el.scrollTop;
      el.scrollTop = was ? 0 : 1;
      await settle();
      el.scrollTop = was;
      await settle();
      note("scrolling");
      await wait(SCROLL_REST_MS / 2);
      note("half its rest after a scroll");
    }
    await rest();
    await pressKey("Shift");
    const heads = all(".dock-head", dockOf(side));
    pick(heads, n).focus({ preventScroll: true });
    await settle();
    await wait(SCROLL_REST_MS + 50);
    await settle();
    note("with the keys’ focus");
    // A list scrolled by a part of a row has that row under the ring's last px.
    for (const el of all(LIST, dockOf(side))) el.scrollTop = 0;
    for (const head of heads) {
      head.scrollIntoView({ block: "nearest" });
      await pressKey("Shift");
      head.focus();
      await settle();
      const ring = { at: box(document.querySelector(".focus-ring")) };
      rings.push(
        ...things(side)
          .filter((thing) => !head.contains(thing.el) && overlap(ring, thing))
          .map((thing) => `${titleIn(head).textContent}’s on ${thing.what}`),
      );
    }
    return { uses, rings };
  },
  /** Filters the properties by `text`, and moves a panel of them to the other dock. */
  async filter({ side, text }) {
    on.text = text;
    await typeInto(frameOf(side).querySelector(FIELD), text);
    await sendAcross(filteredIn(side)[0]);
  },
  /** Folds every panel of the properties in the dock. */
  async shut({ side }) {
    for (const panel of filteredIn(side))
      if (panel.matches(".open")) {
        await clickOn(titleIn(panel));
        await settle(6);
      }
  },
  /** Picks a setting, whose panel then shows its edit bar. */
  async pick() {
    if (!panelOf("settings").matches(".open")) {
      await clickOn(titleIn(panelOf("settings")));
      await settle(6);
    }
    panelOf("settings").querySelector(LIST).scrollTop = 0;
    await clickOn(panelOf("settings").querySelector("tr[id^=prop-] td"));
  },
};

/** How often each thing that no card is sure to bring was seen: each must be, in a run. */
const seen = {};
const see = (what, is) => (seen[what] = (seen[what] ?? 0) + !!is);
/** The height of the docks' buttons, as first seen. */
let buttonTop;
const near = (is, was, by = 1.5) =>
  expect(Math.abs(is - was), `${is} from ${was}`).toBeLessThanOrEqual(by);
/** The open panels of each dock that shows. */
const showing = () =>
  SIDES.filter((side) => !railed(side)).map((side) => [
    side,
    dockOf(side),
    panelsOf(side).filter((panel) => panel.matches(".open")),
  ]);
/** The steps that change neither dock's frame, nor any panel but by its own rows. */
const STILL = ["fold", "grow", "scroll", "use", "pick"];
/** What a law says of the docks at rest after any step, or after those of which `when` holds: `s` is the step, `title` the panel it was about, `b` and `a` the docks before it and after it, and the rest what each frame was, or what PLAY gave. */
const LAWS = {
  "the docks lie inside the window and beside the plots, as far from them on each side":
    [
      () => true,
      ({ a }) => {
        const plots = box(document.querySelector("main")),
          across = [
            0,
            a.left.l,
            a.left.r,
            plots.l,
            plots.r,
            a.right.l,
            a.right.r,
            innerWidth,
          ];
        expect([...across].sort((l, r) => l - r)).toEqual(across);
        near(plots.l - a.left.r, a.right.l - plots.r);
        expect(Math.max(a.left.b, a.right.b)).toBeLessThanOrEqual(innerHeight);
      },
    ],
  "a dock draws the panels kept for it, and a rail none": [
    () => true,
    () => {
      for (const side of SIDES)
        expect(
          panelsOf(side).map((p) => [p.ariaLabel, p.matches(".open")]),
        ).toEqual(
          shows(side)
            ? kept()[side].map((p) => [PANELS[p.id].title, p.open])
            : [],
        );
    },
  ],
  "every panel is reached by scrolling its dock, each below the one before": [
    () => true,
    () => {
      for (const [side, dock] of showing()) {
        const top = box(dock).t - dock.scrollTop,
          edges = [
            top,
            ...panelsOf(side).flatMap((panel) => [box(panel).t, box(panel).b]),
            top + dock.scrollHeight,
          ];
        expect(edges.filter((y, i) => y < edges[i - 1] - 1)).toEqual([]);
        see("a dock that scrolls", dock.scrollHeight > dock.clientHeight);
        if (dock.scrollHeight > dock.clientHeight)
          expect(getComputedStyle(dock).overflowY).toMatch(/auto|scroll/);
      }
    },
  ],
  "every panel gives way down to one share of its dock, and one past it takes only room its dock has":
    [
      () => true,
      () => {
        const panels = showing().flatMap(([, , panels]) => panels);
        expect([...new Set(panels.map(shareOf))].join()).toMatch(
          /^([\d.]+%)?$/,
        );
        for (const panel of panels.filter(grown))
          expect(
            panel.parentElement.scrollHeight - panel.parentElement.clientHeight,
          ).toBeLessThanOrEqual(1);
        see("a panel past its share", panels.some(grown));
      },
    ],
  "a list has a scroll bar just when it hides rows, only at its panel’s share and above no empty dock, and nothing else of a panel is cut off":
    [
      () => true,
      () => {
        for (const [side, dock, panels] of showing())
          for (const panel of panels) {
            const lists = all(LIST, panel);
            for (const el of [
              panel,
              panel.querySelector(".dock-body"),
              ...lists.map((list) => list.parentElement),
            ])
              expect(
                el.scrollHeight - el.clientHeight,
                `${panel.ariaLabel}’s px cut off`,
              ).toBeLessThanOrEqual(1);
            for (const list of lists) {
              const hides = list.scrollHeight > list.clientHeight;
              expect(
                all(BAR, list.parentElement).some((bar) => some(box(bar))),
                `${panel.ariaLabel}’s list has a bar`,
              ).toBe(hides);
              see("a list that scrolls", hides);
              if (!hides) continue;
              expect(getComputedStyle(list).overflowY).toMatch(/auto|scroll/);
              expect(tallness(panel)).toBeGreaterThanOrEqual(
                sharePx(panel) - 1,
              );
              expect(
                box(dock).b - box(panelsOf(side).at(-1)).b,
              ).toBeLessThanOrEqual(1);
            }
          }
      },
    ],
  "nothing a person presses or reads in a dock lies on anything else": [
    () => true,
    () => {
      for (const side of SIDES) {
        const list = things(side);
        expect(
          list.flatMap((a, i) =>
            list
              .slice(i + 1)
              .filter((b) => overlap(a, b))
              .map((b) => `${a.what} on ${b.what}`),
          ),
        ).toEqual([]);
      }
    },
  ],
  "a dock with a panel of properties has one filter, above its panels, the same in each dock, and its panels show the rows it finds":
    [
      () => true,
      () => {
        for (const side of SIDES) {
          const fields = all(FIELD, frameOf(side)),
            panels = shows(side)
              ? kept()[side].filter((p) => PANELS[p.id].channels)
              : [];
          expect(fields.map((field) => field.value)).toEqual(
            panels.length ? [on.text] : [],
          );
          for (const field of fields)
            expect([
              dockOf(side).contains(field),
              box(field).b <= box(dockOf(side)).t,
            ]).toEqual([false, true]);
          for (const { id } of panels.filter((p) => p.open && KINDS[p.id])) {
            const names = all(
              "tr[id^=prop-] .pname, [data-name]",
              panelOf(id),
            ).map((el) =>
              (el.matches(".pname") ? el.firstChild : el).textContent.trim(),
            );
            expect(names.sort()).toEqual(
              namesOf(KINDS[id], on.rows)
                .filter((name) => name.includes(on.text))
                .sort(),
            );
          }
        }
        see("a filter in each dock", on.text && all(FIELD).length === 2);
      },
    ],
  "a dock has one button, on its rail or at its top right, in the row of its filter or else of its first header, short of it, and over nothing":
    [
      () => true,
      () => {
        for (const side of SIDES.filter((side) => kept()[side].length)) {
          const frame = frameOf(side),
            buttons = all('button[aria-label$=" dock"]', frame),
            at = box(buttons[0]),
            f = box(frame);
          expect(buttons.map((el) => el.ariaLabel)).toEqual([
            `${railed(side) ? "Show" : "Hide"} the ${side} dock`,
          ]);
          expect([at.l >= f.l, at.r <= f.r, f.r - at.r <= 8]).toEqual([
            true,
            true,
            true,
          ]);
          if (railed(side)) continue;
          expect(
            all(".dock *", frame)
              .filter((el) =>
                overlap({ el: buttons[0], at }, { el, at: box(el) }),
              )
              .map((el) => el.outerHTML.slice(0, 60)),
          ).toEqual([]);
          expect(
            buttons[0].contains(
              document.elementFromPoint(...centre(buttons[0])),
            ),
          ).toBe(true);
          const field = frame.querySelector(FIELD),
            beside = field ?? frame.querySelector(".dock-head");
          see(`the ${side} dock ${field ? "with" : "without"} a filter`, true);
          if (!field && dockOf(side).scrollTop) continue;
          near(centre(beside)[1], centre(buttons[0])[1]);
          expect(at.l - box(beside).r).toBeGreaterThanOrEqual(2);
        }
      },
    ],
  "every scroll bar has one look, faint at rest": [
    () => true,
    ({ a }) => {
      const bars = SIDES.flatMap((side) => a[side].bars);
      expect(bars).toEqual(bars.map(() => bars[0]));
      for (const { alpha } of bars)
        expect(alpha > 0.08 && alpha < 0.3, `${alpha} is faint`).toBe(true);
      see(
        "a list’s bar beside its dock’s",
        SIDES.some((side) => laneOf(side) && a[side].bars.length > 1),
      );
    },
  ],
  "a dock in use has its scroll bars plain, the other’s stay faint, and nothing moves":
    [
      ({ uses }) => uses,
      ({ s, b, uses }) => {
        for (const [when, use] of uses)
          for (const side of SIDES) {
            expect(use[side].placed, when).toBe(b[side].placed);
            expect(
              use[side].bars.map((bar) => bar.look),
              when,
            ).toEqual(b[side].bars.map((bar) => bar.look));
            for (const [i, bar] of use[side].bars.entries())
              expect(
                side === s.side
                  ? bar.alpha >= 2 * b[side].bars[i].alpha
                  : bar.alpha === b[side].bars[i].alpha,
                `${when}, a bar of the ${side} dock ${bar.alpha}`,
              ).toBe(true);
          }
        see("a list’s bar in use", b[s.side].bars.length > !!laneOf(s.side));
      },
    ],
  "a header’s focus ring lies on nothing": [
    ({ rings }) => rings,
    ({ rings }) => expect(rings).toEqual([]),
  ],
  "a panel as wide as before is as tall, unless its own rows changed or it is past its share":
    [
      ({ s }) => s.t === "button" || STILL.includes(s.t),
      ({ b, a }) => {
        for (const side of SIDES)
          for (const [title, was] of Object.entries(b[side].panels)) {
            const is = a[side].panels[title];
            if (
              is &&
              was.open === is.open &&
              was.wide === is.wide &&
              was.own === is.own &&
              !was.grown &&
              !is.grown
            )
              expect(is.tall, title).toBe(was.tall);
          }
      },
    ],
  "neither dock’s frame moves at any frame of a click, new rows or a scroll": [
    ({ s }) => STILL.includes(s.t),
    ({ stood }) => expect(stood).toHaveLength(1),
  ],
  "a click anywhere on a header folds its panel or unfolds it": [
    ({ s }) => s.t === "fold",
    ({ s, b, a, title }) =>
      expect(a[s.side].panels[title].open).toBe(!b[s.side].panels[title].open),
  ],
  "a dock that shows keeps its width while a panel is carried, and a rail widens to take it":
    [
      ({ meanwhile }) => meanwhile,
      ({ b, meanwhile }) => {
        for (const [i, side] of SIDES.entries()) {
          const widths = meanwhile.map((at) => at[i]);
          if (b[side].rail)
            expect(Math.max(...widths)).toBeGreaterThan(b[side].wide + 10);
          else for (const width of new Set(widths)) near(width, b[side].wide);
          see("a rail widened", b[side].rail);
        }
      },
    ],
  "a panel let go in a dock is in it, one let go on its rail its last, and the dock shows":
    [
      ({ meanwhile }) => meanwhile,
      ({ s, a, title }) => {
        const titles = Object.keys(
          a[s.how === "escape" || s.how === "back" ? s.side : across(s.side)]
            .panels,
        );
        expect(s.rail ? titles.slice(-1) : titles).toContain(title);
      },
    ],
  "the first place in a dock, shown for a panel, ends short of the button": [
    ({ places }) => places?.length,
    ({ places }) =>
      expect(
        places.filter(([place, button]) => some(meet(place, button))),
      ).toEqual([]),
  ],
  "while a panel is carried and lands, a rail, or a dock as narrow as one, draws no panel, and no button is on a header, at any frame":
    [
      ({ meanwhile }) => meanwhile,
      ({ wrong }) => expect(wrong.filter(Boolean).join(" + ")).toBe(""),
    ],
  "every dock’s button is at one height at every frame": [
    () => true,
    ({ tops }) => {
      for (const top of tops.flatMap((at) => at.split(",")).filter(Boolean))
        expect(+top).toBe((buttonTop ??= +top));
    },
  ],
  "a handle stays under the pointer that drags it, and where it is let go": [
    ({ s }) => s.t === "handle",
    ({ s, off, to, by }) => {
      near(off, 0, 2 + Math.abs(by) / 25);
      return near(centre(handleOf(s.side))[0], to, 2 + Math.abs(by) / 25);
    },
  ],
  "a handle moves its own dock alone, at every frame": [
    ({ s }) => s.t === "handle",
    ({ s, b, stood }) => {
      const other = across(s.side);
      for (const [, l, r] of stood.map(
        (at) => JSON.parse(at)[SIDES.indexOf(other)],
      ))
        near(r - l, b[other].wide);
    },
  ],
  "no drag leaves its cursor, its handle lit or what it carried": [
    () => true,
    () => {
      expect(
        [document.documentElement, document.body]
          .map((el) => getComputedStyle(el).cursor)
          .join(),
      ).not.toMatch(/resize|grab/);
      expect(
        all(
          "[data-pane-resizer][data-active=pointer], #dnd-action-dragged-el, .dock-panel.shadow, .dock-frame.awaiting",
        ),
      ).toEqual([]);
    },
  ],
};

/** Settles which dock and which panel step `s` is about, and shows the dock or hides it, and the other one where its rail is asked for. */
async function ready(s) {
  const holding = (of) =>
    SIDES.find((side) => kept()[side].some((p) => of(p.id)));
  if (s.t === "filter" || s.t === "shut")
    s.side = holding((id) => PANELS[id].channels);
  else if (s.t === "pick") s.side = holding((id) => id === "settings");
  else if (s.t === "use") {
    // In a low window, and in a dock with a list that scrolls there, if one has.
    await browser.viewport(1200, 340);
    await rest();
    s.side =
      [s.side, across(s.side)].find(
        (side) => barsOf(side).length > !!laneOf(side),
      ) ?? s.side;
  }
  if (!kept()[s.side].length) s.side = across(s.side);
  const asked = {
    ...(["window", "button"].includes(s.t)
      ? {}
      : { [s.side]: s.how === "hidden" }),
    ...(s.rail && { [across(s.side)]: true }),
  };
  for (const side of SIDES)
    if (side in asked && railed(side) !== asked[side]) {
      await press(side);
      await rest();
    }
  s.panel = pick(panelsOf(s.side), s.n);
}

afterAll(() => {
  on.dispose();
  return browser.viewport(1200, 900);
});

it("the docks show their panels whole, apart and in reach, and stay where they are but for what is asked of them", async () => {
  const laws = judge(LAWS),
    draw = fc.record({
      side: fc.constantFrom(...SIDES),
      n: fc.nat(100),
      m: fc.nat(100),
    });
  const runs = PAGES.map(({ cards }) => dealt(cards, draw));
  await fc.assert(
    fc.asyncProperty(fc.tuple(...runs), async (runs) => {
      for (const [k, cards] of runs.entries()) {
        await browser.viewport(1200, 900);
        await mount(PAGES[k]);
        await rest();
        for (const s of [
          { t: "carry", how: "back", side: PAGES[k].bare, n: 0, m: -16 },
          ...cards,
        ]) {
          await ready(s);
          const b = look(),
            title = s.panel?.ariaLabel,
            watched = [faults, buttonTops, stand].map(watchFrames);
          const midway = await PLAY[s.t]({ ...s, b });
          await rest();
          const [wrong, tops, stood] = watched.map((stop) => stop()),
            w = { ...midway, s, b, a: look(), title, wrong, tops, stood };
          laws.hold(w, { ...s, panel: title, page: k, tall: innerHeight });
        }
      }
    }),
    AS_DEALT,
  );
  laws.allMet();
  expect(Object.keys(seen).filter((what) => !seen[what])).toEqual([]);
}, 300_000);
