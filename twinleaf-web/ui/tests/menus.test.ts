// What opens over the page, a menu, a dropdown, a popover, a list or a
// dialog, as far as only a browser can tell: how each menu looks, that it
// says what it said until it is gone, and, over random runs of presses,
// right-clicks, hovers, drags and keys, each of which may come while the
// layer before still fades, that one shows at a time, where it was asked for.
// What the rows say is src/lib/menus.test.ts's, and that a layer fits in the
// window layersfit.test.js's. One page takes it all.
import { afterAll, beforeAll, expect, it } from "vitest";
import { commands, page as browser } from "vitest/browser";
import fc from "fast-check";
import { change, entry, trace } from "./fixtures/hub.js";
import {
  MENUS,
  axisPopover,
  menuPage,
  openMenu,
  plotArea,
  row,
} from "./harness/menus.js";
import {
  centre,
  clearNotices,
  click,
  closeAll,
  dropped,
  focusPage,
  frames,
  glide,
  leafOf,
  pressKey,
  settle,
  until,
  wait,
  withExamples,
} from "./harness/page.js";
import { prefs } from "../src/lib/prefs.svelte.ts";
import { toast } from "../src/lib/toast.svelte.ts";

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const said = (el: Element) => el.textContent!.trim();
const button = (says: string) =>
  all("button").find((b) => said(b) === says || b.ariaLabel === says);

let page: Awaited<ReturnType<typeof menuPage>>,
  asMade = "";
/** What an undo does not put back: the tabs, whether a plot is maximized, and the docks' panels. */
const kept = () =>
  JSON.stringify([
    page.ws.tabs.map((t: { id: string }) => t.id),
    page.ws.activeId,
    page.ws.maximized,
    all(".dock-head, .dock-button").map((el) => [
      said(el),
      el.ariaLabel,
      el.ariaExpanded,
    ]),
  ]);
/** menuPage's page, 10 s of a plot of it more than a paste holds, its device with two actions, and 30 signals more in the list. */
async function open() {
  page = await menuPage({ rowsPerSecond: 10_000 });
  const { hub } = page,
    { rpcs } = hub.session.devices.get("/").table;
  hub.text(
    change("table", hub.seq + 1, {
      route: "/",
      groups: [],
      rpcs: [
        ...rpcs,
        ...["reboot", "save"].map((name) =>
          entry(null, { name, channel: "action" }),
        ),
      ],
    }),
  );
  for (let i = 0; i < 30; i++)
    hub.text(
      change(
        "trace",
        hub.seq + 1,
        trace({
          id: 10 + i,
          name: `vector.c${i}`,
          route: "/",
          stream: "vector",
          column: `c${i}`,
          units: "",
          rate: 100,
          epoch: "zero",
        }),
      ),
    );
  await settle();
  asMade = kept();
}
beforeAll(open);
afterAll(() => page.dispose());

/** Whether `el` shows: it and every element it is in are displayed. */
const shows = (el: Element) =>
  el.getClientRects().length > 0 &&
  getComputedStyle(el).visibility !== "hidden";
const ENDS = ".menu-value, [data-slot$=-shortcut], .lucide-chevron-right";
/** What the menus showed: rows whose end was measured, values, shortcuts, and rows that keep their value beside a shortcut. */
const looked = { edges: 0, values: 0, shortcuts: 0, keeps: 0 };
/** Checks menu `menu`'s look (round 1 "Menu look", round 2 Menus), and gives what of it every menu shares: its frame, and its rows' type and room. */
function checkLook(menu: HTMLElement, name: string) {
  const rows = all("[role^=menuitem]", menu).filter(
      (r) => r.closest("[data-slot$=-content]") === menu,
    ),
    captions = all("[data-slot$=-menu-label]", menu),
    { hints } = prefs;
  // A menu's rows lead with an icon; a submenu's list choices.
  if (!menu.matches("[data-slot$=-sub-content]"))
    expect(
      [
        menu.matches(".menu-icons"),
        rows.filter((r) => !r.querySelector(":scope > .menu-icon")).map(said),
      ],
      `${name}, its icons`,
    ).toEqual([true, []]);
  for (const caption of captions) {
    const rule = getComputedStyle(caption, "::after");
    expect(
      [
        getComputedStyle(caption).textTransform,
        rule.content !== "none" && rule.height,
        parseFloat(rule.width) > 8,
        !!caption.previousElementSibling?.matches("[data-slot$=-separator]"),
      ],
      `${name}: ${said(caption)}, uppercase, a rule after it and no line before`,
    ).toEqual(["uppercase", "1px", true, false]);
  }
  for (const r of rows) {
    const value = r.querySelector(".menu-value"),
      shortcut = r.querySelector("[data-slot$=-shortcut]"),
      where = `${name}, hints ${hints}: ${said(r)}`;
    // The hints show a shortcut in the value's place, but for a warning and why a row cannot be chosen.
    const keeps =
      !!value && (value.matches(".warn") || r.hasAttribute("data-disabled"));
    if (shortcut)
      expect(shows(shortcut), `${where}, its shortcut`).toBe(hints && !keeps);
    if (value)
      expect(shows(value), `${where}, its value`).toBe(
        !hints || !shortcut || keeps,
      );
    if (shortcut && shows(shortcut)) looked.shortcuts++;
    if (shortcut && keeps && hints) looked.keeps++;
    if (!value || !shows(value)) continue;
    expect(
      [
        getComputedStyle(value).fontVariantNumeric,
        parseFloat(getComputedStyle(value).minWidth) >= 60,
      ],
      `${where}, its value's digits and column`,
    ).toEqual(["tabular-nums", true]);
    looked.values++;
  }
  // One right edge: whatever a row ends with ends where its content does.
  for (const r of [...rows, ...captions]) {
    const end = captions.includes(r)
      ? r.querySelector(".menu-value")
      : [...r.children].filter(shows).at(-1);
    if (!end?.matches(ENDS)) continue;
    expect(
      Math.abs(
        end.getBoundingClientRect().right -
          r.getBoundingClientRect().right +
          parseFloat(getComputedStyle(r).paddingRight),
      ),
      `${name}: ${said(r)} ends on the edge`,
    ).toBeLessThanOrEqual(1);
    looked.edges++;
  }
  const s = getComputedStyle(menu),
    room = rows
      .map((r) => getComputedStyle(r))
      .map((i) =>
        [
          i.fontSize,
          i.lineHeight,
          i.paddingTop,
          i.paddingRight,
          i.paddingBottom,
        ].join(" "),
      );
  return JSON.stringify([
    s.borderRadius,
    s.boxShadow,
    s.padding,
    s.backgroundColor,
    [...new Set(room)],
  ]);
}

/** Where VITE_TL_SHOTS names a folder, each menu, popover and box is saved there as a picture, to compare by eye and pixel for pixel. */
const SHOTS = import.meta.env.VITE_TL_SHOTS;
/** Saves the page as `name`, and `el`, once nothing in it still fades in, as `name`.el, which holds still from run to run. */
async function shot(name: string, el: Element) {
  const path = `${SHOTS}/${name.replace(/[^\w-]+/g, "-")}`;
  await until(
    () =>
      !el
        .getAnimations({ subtree: true })
        .some((a) => a.playState === "running"),
    2000,
  );
  await browser.screenshot({ path: `${path}.png` });
  await browser.screenshot({ element: el, path: `${path}.el.png` });
}

it("every menu has the one look, as the hints switch says, and says what it said until it is gone, whatever the press that closes it changes", async () => {
  const looks = new Map<string, string>(),
    { selection } = page.ws;
  for (const [name, open] of Object.entries(MENUS)) {
    // The press outside lets go of the two plots selected, which changes what rows count.
    selection.only(page.ids.slice(0, 2));
    const menu: HTMLElement = await open(page, page.ids[0]);
    for (const [hints, picks] of [
      [true, 0],
      [false, 2],
    ] as const) {
      prefs.setHints(hints);
      selection.only(page.ids.slice(0, picks));
      await settle(1);
      looks.set(checkLook(menu, name), name);
      if (SHOTS) await shot(`${name}${hints ? "" : " unhinted"}`, menu);
    }
    await settle();
    const words = said(menu);
    await commands.mouse([
      ["move", ...centre(document.querySelector(".status-bar"))],
      ["down"],
    ]);
    for (let i = 0; i < 40 && menu.isConnected; i++) {
      // The menu, or the copy fading in its place.
      const shown = shows(menu) ? menu : menu.nextElementSibling;
      expect(shown ? said(shown) : words, `${name}, closing`).toBe(words);
      await frames(1);
    }
    await commands.mouse([["up"]]);
    expect(
      [await gone(), selection.plots.size],
      `${name} gone, and the plots let go of`,
    ).toEqual([true, 0]);
  }
  expect(
    [...looks.values()],
    "one frame, type and room, by the last menu of each",
  ).toHaveLength(1);
  for (const [what, n] of Object.entries(looked))
    expect(n, what).toBeGreaterThan(what === "keeps" ? 0 : 3);
});

it.skipIf(!SHOTS)(
  "every submenu, popover and box is saved as a picture",
  async () => {
    // The third plot a spectrum, so an axis of each kind has its popover.
    page.history.group("Prepare", () =>
      page.ws.setPlot(page.ids[2], { kind: "spectrum" }),
    );
    await wait(300);
    for (const sub of ["X cursors to peaks", "Layout"]) {
      await MENUS["the plot menu"](page, page.ids[0]);
      await click(centre(row(sub)));
      await shot(`the ${sub} submenu`, openMenu(true)!);
      await closeAll();
    }
    for (const [i, which] of [
      [0, "x"],
      [0, "y"],
      [1, "y"],
      [2, "x"],
      [2, "y"],
    ] as const) {
      await shot(
        `the ${which} axis popover of plot ${i}`,
        (await axisPopover(page, page.ids[i], which))!,
      );
      await closeAll();
    }
    await pressKey("Control+k");
    await settle();
    const list = all("[data-slot=command-list]")[0],
      box = list.closest("[role=dialog]")!;
    for (
      let at = 0;
      !at || list.scrollTop + list.clientHeight < list.scrollHeight - 1;
      at++
    ) {
      if (at) list.scrollTop += list.clientHeight;
      await settle();
      await shot(`the Commands box${at ? `, page ${at}` : ""}`, box);
    }
    await pressKey("Escape");
    await until(() => !all("[data-slot=dialog-overlay]").length, 2000);
    await pressKey("?");
    await settle();
    await shot("the keys sheet", all("[role=dialog]")[0]);
  },
);

/** A layer's content, open or closing: a submenu is its menu's. */
const LAYER = [
  "context-menu",
  "dropdown-menu",
  "popover",
  "select",
  "dialog",
  "alert-dialog",
]
  .map((of) => `[data-slot=${of}-content]`)
  .join();
const openIn = () => all(LAYER).filter((el) => el.dataset.state === "open");
/** The layers open, less those opened from inside another, as the decimation list from the display settings: a layer whose trigger, which controls it, is inside another open layer is that one's. */
function layers() {
  const open = openIn();
  return open.filter((el) => {
    const trigger =
      el.id && document.querySelector(`[aria-controls="${CSS.escape(el.id)}"]`);
    return !(trigger && open.some((o) => o !== el && o.contains(trigger)));
  });
}
const kinds = () =>
  layers().map((l) => l.dataset.slot!.replace("-content", ""));
/** The tooltips that show over a layer, though what each describes is not in it. */
const astray = () =>
  all("[data-slot=tooltip-content]")
    .filter(
      (t) =>
        /open/.test(t.dataset.state ?? "") &&
        !openIn().some((l) =>
          l.contains(
            document.querySelector(`[aria-describedby="${CSS.escape(t.id)}"]`),
          ),
        ),
    )
    .map(said);

/** The signals of the page: the Signals list's, and each plot's chips. */
const SIGNALS = {
  list: () => all(".palette .chip[data-key]"),
  chip: () => all(".tiles .leaf .trace-chip[data-key]"),
};
const search = () => all(".dock-panel input[type=search]")[0];
/** The middle of signal `el`'s name, scrolled into view. */
function spot(el: Element) {
  const name = el.querySelector(".sig-key, .name")!;
  name.scrollIntoView({ block: "nearest", inline: "nearest" });
  return centre(name);
}
/** The menu that shows: open, and neither hidden nor a copy fading. */
const shownMenu = () =>
  all("[data-slot=context-menu-content][data-state=open]").find(
    (m) => shows(m) && !m.inert,
  );
/** Every menu on the page, as a failure says them. */
const menus = () =>
  JSON.stringify(
    all("[data-slot=context-menu-content]").map((m) => [
      m.dataset.state,
      m.inert ? "copy" : (m.dataset.frozen ?? "shown"),
      said(m).slice(0, 40),
    ]),
  );

/** What the steps press, where it is and the button that opens it; null where the page does not show it now. */
type Target = [at: number[], button: "left" | "right"] | null;
const on = (
  el: Element | null | undefined,
  button: "left" | "right",
): Target => (el ? [centre(el), button] : null);
const TARGETS: Record<string, () => Target> = {
  Layout: () => on(button("Layout"), "left"),
  File: () => on(button("File"), "left"),
  "display settings": () => on(button("Display settings"), "left"),
  "the decimation list": () =>
    on(all("[data-slot=popover-content] [aria-label=Decimation]")[0], "left"),
  Commands: () => on(all("button.search")[0], "left"),
  // Where the plot area is, a layer open over it or not: the palette, open, covers it, and takes the press.
  "a plot": () =>
    page.pv(page.ids[1])?.geo
      ? [plotArea(page, page.ids[1], true), "right"]
      : null,
  "a y axis"() {
    const pv = page.pv(page.ids[1]),
      P = pv?.geo?.plot,
      band = pv?.axisBands?.[0];
    return P && band
      ? [[(band.x0 + band.x1) / 2, P.y + P.h / 2], "right"]
      : null;
  },
  "a tab": () => on(all("[role=tab]")[0], "right"),
  "a dock header": () => on(all(".dock-head")[0], "right"),
  "the kind picker": () => on(all(".kind-select")[0], "left"),
  "the + button": () =>
    on(
      leafOf(page.ids[1])?.querySelector('button[aria-label="Add a signal"]'),
      "left",
    ),
};
const NAMES = Object.keys(TARGETS),
  KEYS = [
    "Escape",
    "Escape",
    "Tab",
    "Enter",
    "Space",
    "ArrowDown",
    "ArrowLeft",
    "ArrowRight",
    "a",
    "k",
    "Control+k",
  ];

/** What a person does: `t`, a row of PLAY; what to, `on` and then `then`, the `key`, or the signal, plot or way `n` and `m` pick; and how long, in ms, they wait after a signal's menu: not at all, within a menu's fade, or past it. */
interface Step {
  t: string;
  on: string;
  then: string;
  key: string;
  n: number;
  m: number;
  pause: number;
}
const does = (t: string, given: Partial<Step> = {}): Step => ({
  t,
  on: "Layout",
  then: "Layout",
  key: "Escape",
  n: 0,
  m: 0,
  pause: 0,
  ...given,
});
const press = async (t: Target) =>
  t &&
  commands.mouse([
    ["move", ...t[0]],
    ["down", t[1]],
    ["up", t[1]],
  ]);
const gone = () => until(() => !document.querySelector(LAYER), 1500);
/** What the runs met: each step taken, each kind of layer, and each case a law is for. */
const met = new Map<string, number>();
const meet = (what: string) => met.set(what, (met.get(what) ?? 0) + 1);
/** The frames a menu takes to show, at most: far fewer than the menu before it takes to fade. */
const FEW = 4;

/** Right-clicks the `n`th signal of `where`, `rapid`ly after another: its menu shows at the pointer, for it and with a signal's rows, within FEW frames, whatever was open or fading. */
async function signal(
  { n, m, pause }: Step,
  where: keyof typeof SIGNALS,
  rapid = false,
) {
  const els = SIGNALS[where](),
    el = els[n % els.length];
  // The search may match no signal.
  if (!el) return;
  // One under an open menu cannot be pressed: the menu goes first, as a person has it go.
  if (!el.contains(document.elementFromPoint(...spot(el)))) {
    await pressKey("Escape");
    await gone();
  }
  const [x, y] = spot(el),
    view = el
      .closest("[data-slot=scroll-area-viewport]")
      ?.getBoundingClientRect(),
    right = [
      ["down", "right"],
      ["up", "right"],
    ];
  expect(
    el.contains(document.elementFromPoint(x, y)),
    `${el.dataset.key} can be pressed`,
  ).toBe(true);
  // Another in view with it, far enough that its menu does not cover this one.
  const apart =
    rapid && view
      ? els
          .map((c) => centre(c)[1])
          .filter(
            (at) => at > view.top && at < view.bottom && Math.abs(at - y) > 330,
          )
      : [];
  if (apart.length) meet("two right-clicks at once");
  meet(
    shownMenu()
      ? "a signal’s menu over an open one"
      : all("[data-slot=context-menu-content]").length
        ? "a signal’s menu over a fading one"
        : "a signal’s menu",
  );
  await commands.mouse([
    ...(apart.length ? [["move", x, apart[m % apart.length]], ...right] : []),
    ["move", x, y],
    ...right,
  ]);
  /** The menu that shows, at the pointer and for this signal alone, as its list or its row marks it. */
  const here = () => {
    const menu = shownMenu(),
      b = menu?.getBoundingClientRect(),
      marked = all("[data-menu-for]");
    return b &&
      Math.min(Math.abs(b.left - x), Math.abs(b.right - x)) < 24 &&
      b.top < y + 24 &&
      b.bottom > y - 24 &&
      marked.length === 1 &&
      marked[0] === el
      ? menu
      : null;
  };
  for (let i = 0; i < FEW && !here(); i++) await frames(1);
  expect(
    here(),
    `a menu shows for ${el.dataset.key} in ${FEW} frames: they are ${menus()}, for ${all("[data-menu-for]").map((c) => c.dataset.key)}`,
  ).toBeTruthy();
  const rows = all("[role^=menuitem]", here()!).map(said);
  expect(
    ["Colour", where === "list" ? "New plot" : "Remove"].filter(
      (name) => !rows.some((r) => r.startsWith(name)),
    ),
    `a signal's rows among ${rows}`,
  ).toEqual([]);
  if (pause) await wait(pause);
}

const PLAY: Record<string, (s: Step) => unknown> = {
  press: (s) => press(TARGETS[s.on]()),
  // Over the trigger long enough for its tooltip.
  async hover(s) {
    const t = TARGETS[s.on]();
    if (t)
      await commands.mouse([
        ["move", ...t[0]],
        ["wait", 450],
      ]);
  },
  // Opens one, closes it by Escape or a press outside, and presses the next while it fades.
  async closing(s) {
    await press(TARGETS[s.on]());
    await wait(60);
    await (s.m % 2 ? focusPage() : pressKey("Escape"));
    await press(TARGETS[s.then]());
  },
  // Two presses with no frame between, as a quick double press, or on one's button and then the next's.
  async twice(s) {
    const at = [TARGETS[s.on](), TARGETS[s.then]()].filter((t) => t !== null);
    await commands.mouse(
      at.flatMap(([to, by]) => [
        ["move", ...to],
        ["down", by],
        ["up", by],
      ]),
    );
  },
  key: (s) => pressKey(s.key),
  // Focus on the second plot, as the keys move it there.
  focus: () =>
    leafOf(page.ids[1])?.querySelector<HTMLElement>(".plot-card")!.focus(),
  list: (s) => signal(s, "list"),
  chip: (s) => signal(s, "chip"),
  rapid: (s) => signal(s, "list", true),
  // A signal carried to a plot, and let go there or called off by Escape.
  async drag(s) {
    await pressKey("Escape");
    await gone();
    const els = SIGNALS.list(),
      leaf = leafOf(page.ids[s.m % 2]);
    if (!els.length || !leaf) return;
    const from = spot(els[s.n % els.length]),
      off = from.map((v) => v + 8);
    await commands.mouse([
      ["move", ...from],
      ["down"],
      ["move", ...off],
      ...glide(off, centre(leaf.querySelector(".plot-body"))),
    ]);
    if (s.pause) await pressKey("Escape");
    await commands.mouse([["up"]]);
    await dropped();
    meet(s.pause ? "a drag called off" : "a drag landed");
  },
  outside: () => focusPage(),
  // The list searched, or every signal of it back.
  async search(s) {
    await press(on(search(), "left"));
    for (const key of s.n % 2 ? ["c", "1"] : ["Control+a", "Backspace"])
      await pressKey(key);
  },
  scroll() {
    const view = all(".palette")[0]?.closest(
      "[data-slot=scroll-area-viewport]",
    );
    if (view) view.scrollTop = view.scrollTop ? 0 : view.scrollHeight;
  },
  select: (s) => page.ws.selection.only(page.ids.slice(s.n % 2, s.m % 3)),
  // The right button's press alone, as when it is let go off the page, which no menu answers: the open menu hides behind its copy, and shows again once that has faded.
  async lone(s) {
    await signal(s, "list");
    const menu = shownMenu(),
      other = SIGNALS.list().at(-1);
    if (!menu || !other) return;
    other.dispatchEvent(
      new PointerEvent("pointerdown", {
        bubbles: true,
        cancelable: true,
        button: 2,
        pointerType: "mouse",
      }),
    );
    expect(shows(menu), "hidden behind its copy").toBe(false);
    expect(
      await until(() => shownMenu() === menu, 1500),
      `the menu shows again: they are ${menus()}`,
    ).toBe(true);
    meet("a menu left open by a press");
  },
  // Two actions picked with Ctrl and run: a question. A click, as a real press on the edit bar lets go of the rows picked.
  async question() {
    await pressKey("Escape");
    await gone();
    for (const name of ["reboot", "save"])
      all(`.action-grid button[data-name=${name}]`)[0]?.dispatchEvent(
        new MouseEvent("click", {
          bubbles: true,
          cancelable: true,
          ctrlKey: true,
        }),
      );
    await settle();
    all(".write-bar button")
      .find((b) => /^Run 2/.test(said(b)))
      ?.click();
  },
  // A notice is no layer: it leaves what is open as it is.
  async notice() {
    const before = kinds();
    toast("A notice");
    await rest();
    expect(kinds(), "a notice leaves what was open").toEqual(before);
    if (before.length) meet("a notice over a layer");
    await clearNotices();
  },
};
/** The steps the next may follow at once, a menu still open or fading. */
const AT_ONCE = [
  "list",
  "chip",
  "rapid",
  "outside",
  "search",
  "scroll",
  "select",
];
/** Lets a tooltip's or a menu's time pass, and waits until no layer is on its way out: one that closes stays on the page, closed, while it fades. */
async function rest() {
  await wait(120);
  await until(
    () => all(LAYER).every((el) => el.dataset.state === "open"),
    1000,
  );
  await settle(1);
}

/** The page as it was made, nothing open over it. */
async function reset() {
  for (let i = 0; i < 6 && document.querySelector(LAYER); i++) {
    await pressKey("Escape");
    await rest();
  }
  expect(document.querySelector(LAYER), "every layer closed").toBe(null);
  if (search()?.matches(":not(:placeholder-shown)"))
    await PLAY.search(does("search"));
  while (page.history.undos.length) page.history.undo();
  page.ws.selection.clear();
  await settle(1);
  if (kept() !== asMade) {
    meet("a page made again");
    page.dispose();
    await open();
  }
}

const T = [
  "press",
  "press",
  "closing",
  "closing",
  "twice",
  "twice",
  "key",
  "key",
  "key",
  "list",
  "list",
  "list",
  "chip",
  "rapid",
  ...Object.keys(PLAY),
];
const drawn = fc.record({
  t: fc.constantFrom(...T),
  on: fc.constantFrom(...NAMES),
  then: fc.constantFrom(...NAMES),
  key: fc.constantFrom(...KEYS),
  n: fc.nat(100),
  m: fc.nat(100),
  pause: fc.constantFrom(0, 0, 30, 120, 450),
});

it("whatever a person opens, closes and drags, one layer is open at a time, where it was asked for, no tooltip lies over it, and the keys go on from the page", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.array(drawn, { minLength: 1, maxLength: 5 }),
      async (steps) => {
        await reset();
        for (const [i, s] of steps.entries()) {
          const at = `after ${JSON.stringify(steps.slice(0, i + 1))}`,
            focused = !document.activeElement!.matches(
              "body, [data-state=closed] *",
            );
          try {
            await PLAY[s.t](s);
          } catch (e) {
            if (e instanceof Error) e.message += `, ${at}`;
            throw e;
          }
          meet(s.t);
          await (AT_ONCE.includes(s.t) ? settle(1) : rest());
          expect(
            kinds().length,
            `layers open, ${kinds()}, ${at}`,
          ).toBeLessThanOrEqual(1);
          if (layers().length) {
            meet(kinds()[0]);
            expect(astray(), `tooltips over ${kinds()} ${at}`).toEqual([]);
            if (!AT_ONCE.includes(s.t))
              expect(
                layers().filter((l) => !shows(l)),
                `${kinds()} shows ${at}`,
              ).toEqual([]);
          } else if (s.t === "key" && focused) {
            expect(
              document.activeElement !== document.body,
              `focus on the page ${at}`,
            ).toBe(true);
            meet("a key with nothing open");
          }
        }
      },
    ),
    withExamples([
      // The reported case: Layout's dropdown and File's both open, a tooltip on top.
      [
        [
          does("press"),
          does("hover", { on: "File" }),
          does("press", { on: "File" }),
          does("hover"),
          does("closing", { then: "File" }),
          does("hover"),
          does("press", { on: "a plot" }),
          does("press", { on: "display settings" }),
          does("press", { on: "the decimation list" }),
          does("press"),
        ],
      ],
      // The palette open over the plots, and a press where a plot is under it.
      [
        [
          does("press", { on: "Commands" }),
          does("press", { on: "a plot" }),
          does("closing", { then: "Commands" }),
          does("closing", { on: "a plot" }),
          does("key"),
        ],
      ],
      // A press on a tab's fading menu that leaves the second plot in another tab, then a step on its +.
      [
        [
          does("closing", { on: "a tab", then: "the kind picker" }),
          does("hover", { on: "the + button" }),
          does("closing"),
        ],
      ],
      [
        [
          does("press", { on: "a tab" }),
          does("closing", { on: "the kind picker", then: "the + button" }),
          does("press"),
        ],
      ],
      // A menu opened again while it fades from a press outside; and a question, the palette in its place.
      [
        [
          does("closing", { on: "a plot", then: "a plot", m: 1 }),
          does("closing", { on: "a plot", then: "a plot", m: 1 }),
          does("question"),
          does("hover", { on: "display settings" }),
          does("key", { key: "Control+k" }),
          does("key"),
          does("press", { on: "a plot" }),
          does("notice"),
        ],
      ],
      // From the keys alone: the plot's menu or a picker of its own, the palette in its place, and Escape.
      [
        [
          does("focus"),
          does("press", { on: "a plot" }),
          does("key", { key: "Control+k" }),
          does("key"),
          does("focus"),
          does("key", { key: "a" }),
          does("key", { key: "Control+k" }),
          does("key"),
          does("focus"),
          does("key", { key: "k" }),
          does("key", { key: "Control+k" }),
          does("key"),
        ],
      ],
      // One signal's menu, then another's while it is open: at once, within its fade, and past it.
      [
        [
          does("list"),
          does("list"),
          does("list", { n: 2, pause: 30 }),
          does("list", { n: 9, pause: 120 }),
          does("list", { n: 1, pause: 450 }),
          does("list", { n: 3 }),
          does("lone", { n: 1 }),
        ],
      ],
      [
        [
          does("chip"),
          does("chip"),
          does("chip", { n: 3, pause: 30 }),
          does("list", { n: 1 }),
          does("chip", { n: 1 }),
          does("list", { n: 5 }),
          does("rapid"),
          does("rapid", { n: 14, m: 1, pause: 30 }),
          does("outside"),
          does("list", { n: 3 }),
        ],
      ],
      [
        [
          does("drag", { n: 6, m: 1 }),
          does("list", { n: 1 }),
          does("drag", { n: 2, m: 1, pause: 30 }),
          does("list", { n: 2 }),
          does("list", { n: 3 }),
        ],
      ],
      [
        [
          does("list"),
          does("search", { n: 1 }),
          does("list", { n: 1 }),
          does("search"),
          does("scroll"),
          does("list", { n: 29 }),
          does("select", { m: 2 }),
          does("list", { n: 20 }),
          does("outside"),
          does("list", { n: 21 }),
        ],
      ],
    ]),
  );
  const LAYERS = [
      "context-menu",
      "dropdown-menu",
      "popover",
      "dialog",
      "alert-dialog",
    ],
    CASES = [
      "two right-clicks at once",
      "a signal’s menu over an open one",
      "a signal’s menu over a fading one",
      "a drag called off",
      "a drag landed",
      "a menu left open by a press",
      "a notice over a layer",
      "a key with nothing open",
    ];
  expect(
    [...Object.keys(PLAY), ...LAYERS, ...CASES].filter(
      (what) => !met.has(what),
    ),
    "never met",
  ).toEqual([]);
});
