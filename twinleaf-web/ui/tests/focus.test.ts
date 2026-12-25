// Keyboard focus on the whole page, as far as only a browser can tell: the
// page's one focus ring, on every thing that can take focus, found on the
// page and in each menu, popover and dialog it opens; where Tab goes; and
// what a real key does to the button that has focus. Whose key it is from
// each place is src/lib/keys.sim.test.ts's. One page answers them all.
// - The ring is FocusRing.svelte's: 2 px wide, in the ring colour, 3 px
//   outside what it surrounds, its corners that thing's own made 3 px
//   larger; cut only by the window's edge or a box that scrolls.
// - Focus from the keyboard shows it around the element, or around the
//   field's box for a field inside one.
// - A list on the page that keeps focus on itself shows it around its
//   current item.
// - While a menu is open, it shows around the item the menu was opened
//   for, where that is one of a list's items, and nowhere else.
// - What shows none (NONE) says why.
// - Nothing changes its own outline, shadow or border for focus.
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { commands } from "vitest/browser";
import { flushSync } from "svelte";
import { MENUS, axisPopover, closeAll, menuPage } from "./harness/menus.js";
import {
  clickOn,
  focusPage,
  frames,
  pressKey,
  quietApi,
  settle,
  until,
} from "./harness/page.js";
import { lastKey } from "../src/lib/keyrouter.ts";

/** What shows no ring when it has focus, and why. */
const NONE: Record<string, string> = {
  ".plot-card.selected":
    "a selected plot’s border marks it, and focus selects a plot",
  ".plot-body":
    "the plot is the stop the keys reach; its drawing takes focus only to open its menu",
  "[role=option]": "its list shows it as the current item",
  "input[role=combobox], [data-slot=command-input]":
    "a filter field: the list it chooses from highlights its row",
  "[role=menu], [role=menu] *": "a menu highlights its rows",
  "[role=dialog], [role=alertdialog], [data-slot$=-content]":
    "a layer’s own box, which holds focus until something in it takes it",
};
/** The menus opened for an item of a list, which the ring is around while they are. */
const FOR_ITEM = [
  "a chip’s menu",
  "the Signals list’s menu",
  "the Move to submenu",
  "the Axis submenu",
];
const OUT = 3,
  SIDES = ["left", "top", "right", "bottom"] as const;

let page: Awaited<ReturnType<typeof menuPage>>,
  colour = "";
beforeAll(async () => {
  quietApi();
  page = await menuPage();
  const probe = document.body.appendChild(document.createElement("div"));
  probe.style.borderTop = "1px solid var(--ring)";
  colour = getComputedStyle(probe).borderTopColor;
  probe.remove();
});
afterAll(() => {
  page.dispose();
  return vi.restoreAllMocks();
});
beforeEach(async () => {
  await closeAll();
  return await focusPage();
});

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const one = (selector: string) => document.querySelector<HTMLElement>(selector);
/** Every element of `root` that can take focus, by the keys or a press, and shows. */
const places = (root: ParentNode = document) =>
  all("button, input, select, textarea, a[href], [tabindex]", root).filter(
    (el) =>
      !el.matches(":disabled") &&
      !el.closest("[inert], [aria-hidden=true], [data-sonner-toaster]") &&
      el.getClientRects().length > 0 &&
      getComputedStyle(el).visibility !== "hidden",
  );
const named = (el: Element) =>
  `${el.tagName.toLowerCase()}.${el.classList[0]}[${(el.ariaLabel ?? el.role ?? el.textContent!.trim()).slice(0, 24)}]`;
/** What `el` draws of its own that could stand for focus: an outline, its shadow, and its border's colour, but a plot's, which is its selection's. */
function own(el: Element) {
  const cs = getComputedStyle(el);
  return {
    outline: cs.outlineStyle !== "none" && parseFloat(cs.outlineWidth) > 0,
    shadow: cs.boxShadow,
    border: el.matches(".plot-card") || cs.borderTopColor,
  };
}
/** Gives `el` focus as the keyboard does, a key pressed first. */
async function arrive(el: HTMLElement) {
  await pressKey("Shift");
  el.focus();
  flushSync();
  await frames(2);
}
/** Checks that the page shows one ring, the one look, around `target`; or with null, none. */
function expectRing(target: Element | null, said: string) {
  const rings = all(".focus-ring");
  expect(rings.length, `${said}: rings`).toBe(target ? 1 : 0);
  if (!target) return;
  const look = getComputedStyle(rings[0]),
    ring = rings[0].getBoundingClientRect(),
    t = target.getBoundingClientRect();
  expect(
    [look.borderTopWidth, look.borderTopColor],
    `${said}: its width and colour`,
  ).toEqual(["2px", colour]);
  // A pill's corners are a radius too large to add to exactly: both are rounder than either box.
  const corner = parseFloat(getComputedStyle(target).borderTopLeftRadius) || 0,
    round = Math.max(t.width, t.height),
    radius = parseFloat(look.borderTopLeftRadius);
  if (corner > round)
    expect(radius, `${said}: its corners`).toBeGreaterThan(round);
  else expect(radius, `${said}: its corners`).toBeCloseTo(corner + OUT, 1);
  // The boxes that cut it: the window, and each that scrolls or clips the element.
  const boxes = [
    new DOMRect(OUT, OUT, innerWidth - 2 * OUT, innerHeight - 2 * OUT),
  ];
  for (
    let a = target.parentElement;
    a && a !== document.body;
    a = a.parentElement
  )
    if (
      getComputedStyle(a).overflowX !== "visible" ||
      getComputedStyle(a).overflowY !== "visible"
    )
      boxes.push(a.getBoundingClientRect());
  for (const side of SIDES) {
    const out = side === "left" || side === "top" ? 1 : -1,
      by = (t[side] - ring[side]) * out;
    if (boxes.some((box) => (t[side] - box[side]) * out < 0))
      expect(by, `${said}: its ${side}, cut`).toBeLessThanOrEqual(OUT + 0.05);
    else expect(by, `${said}: its ${side}`).toBeCloseTo(OUT, 1);
  }
}
/** Gives each focusable thing of `root` focus from the keyboard, and checks what it shows. Returns how many showed the ring, and how many none. */
async function walk(root: ParentNode, where: string) {
  const seen = [0, 0];
  for (const el of places(root)) {
    if (!el.isConnected || !places(root).includes(el)) continue;
    if (document.activeElement instanceof HTMLElement)
      document.activeElement.blur();
    await frames(1);
    const rest = own(el),
      said = `${named(el)} in ${where}`;
    await arrive(el);
    if (document.activeElement !== el) continue;
    expect(own(el), `${said}: nothing of its own`).toEqual({
      ...rest,
      outline: false,
    });
    const current = el.getAttribute("aria-activedescendant"),
      why = Object.keys(NONE).find((sel) => el.matches(sel));
    expectRing(
      why
        ? null
        : current !== null
          ? document.getElementById(current)!
          : (el.closest("[data-slot=input-group], .window-field") ?? el),
      why ? `${said}, which shows none: ${NONE[why]}` : said,
    );
    seen[why ? 1 : 0]++;
  }
  return seen;
}

it("the ring is the one ring on every focusable thing of the page, its popovers and its dialogs, or none where the rule says none", async () => {
  const [ringed, bare] = await walk(document, "the page");
  expect(ringed).toBeGreaterThan(Math.max(40, bare * 2));
  // One popover of each kind a control of the page opens, found by its trigger; the y axis's, which a right-click opens; and the dialogs the keys open.
  const kinds = new Map(
    all("[aria-haspopup=dialog]")
      .filter((t) => places().includes(t))
      .map((t) => [
        (t.ariaLabel ?? t.textContent!)
          .trim()
          .split(/\s+/)
          .slice(0, 2)
          .join(" "),
        t,
      ]),
  );
  const POPOVER = "[data-slot=popover-content][data-state=open]",
    open: [string, () => unknown, string][] = [
      ...[...kinds.values()].map((t): [string, () => unknown, string] => [
        `the popover of ${named(t)}`,
        () => clickOn(t),
        POPOVER,
      ]),
      [
        "the y axis’s popover",
        () => axisPopover(page, page.ids[0], "y"),
        POPOVER,
      ],
      ...["Control+k", "?"].map((key): [string, () => unknown, string] => [
        `the dialog ${key} opens`,
        () => pressKey(key),
        "[role=dialog]",
      ]),
    ];
  expect(kinds.size).toBeGreaterThan(1);
  let shown = 0;
  for (const [name, opens, layer] of open) {
    await focusPage();
    await opens();
    expect(await until(() => one(layer), 1500), name).toBe(true);
    await settle();
    shown += (await walk(one(layer)!, name))[0];
    await pressKey("Escape");
    await until(() => !one(layer), 1500);
  }
  expect(shown).toBeGreaterThan(5);
}, 300_000);

it("with a menu open, the ring is around the item of a list it was opened for, or nowhere, and its rows show nothing of their own", async () => {
  for (const [name, open] of Object.entries(MENUS)) {
    await closeAll();
    await focusPage();
    const menu = await open(page, page.ids[0]);
    await settle();
    const item = one("[data-menu-for]");
    expect(
      [!!item, places(menu).length > 0],
      `${name} marks the item it is open for`,
    ).toEqual([FOR_ITEM.includes(name), true]);
    for (const row of places(menu)) {
      const rest = own(row);
      row.focus();
      flushSync();
      await frames(2);
      if (document.activeElement !== row) continue;
      expect(own(row), `a row of ${name}: nothing of its own`).toEqual(rest);
      expectRing(item, `a row of ${name}`);
    }
  }
}, 300_000);

it("in a list that keeps focus on itself the ring is around its current item, as the arrows move it, apart from the look of those picked", async () => {
  let moves = 0;
  // Found on the page: what moves among its own items and names the one it is on.
  for (const list of places().filter((el) =>
    el.matches("[data-focus-own]:not([role=tablist])"),
  )) {
    await arrive(list);
    for (const key of ["ArrowDown", "ArrowRight", "ArrowDown"]) {
      await pressKey(key);
      flushSync();
      await frames(2);
      const current = document.getElementById(
        list.getAttribute("aria-activedescendant") ?? "",
      );
      if (!current) continue;
      expect(
        own(current).outline,
        `${named(current)}: an outline of its own`,
      ).toBe(false);
      expectRing(current, `the current item of ${named(list)} after ${key}`);
      moves++;
    }
  }
  expect(moves).toBeGreaterThan(5);
  const [first, second] = all(".palette .chip"),
    look = (el: Element) => getComputedStyle(el).backgroundColor,
    rest = look(second);
  await clickOn(first);
  await pressKey("ArrowDown");
  // Off the rows, which look otherwise under the pointer.
  await commands.mouse([["move", 1, 1]]);
  await settle();
  expectRing(second, "the cursor of the Signals list");
  expect([
    first.ariaSelected,
    look(first) === rest,
    second.ariaSelected,
    look(second),
  ]).toEqual(["true", false, "false", rest]);
}, 300_000);

it("Tab from the first field of a y axis’s popover stops at each of its number settings", async () => {
  const axis: HTMLElement = await axisPopover(page, page.ids[0], "y"),
    stops = new Set<Element>();
  axis.querySelector("input")!.focus();
  for (let i = 0; i < 40 && axis.contains(document.activeElement); i++) {
    stops.add(document.activeElement!);
    await pressKey("Tab");
  }
  for (const setting of [
    ".axis-step button:not(:disabled)",
    "[data-command=yNotation]",
    "[data-command=yUnit]",
    "[data-command=yLabel]",
  ])
    expect(
      [...stops].some((el) => el.matches(setting)),
      setting,
    ).toBe(true);
});

it("Space and Enter on a button a press left focus on are the page’s, Space to pause, and let go they press nothing; on one the keyboard moved focus to, they press it once; Space after a click on a panel’s header pauses too, and drags no panel", async () => {
  const pressed: EventTarget[] = [],
    note = (e: Event) => pressed.push(e.target!),
    live = () => page.ids.map((id: string) => page.views.of(id).live).join();
  window.addEventListener("click", note, true);
  const [plain, ...opens] = [
    "[data-command=addSignal], .plot-head [data-command=pause]",
    ".plot-head [aria-haspopup]",
    ".top-bar [aria-haspopup=menu]",
    ".top-bar [aria-haspopup=dialog]",
  ].map((sel) => one(sel)!);
  for (const el of [plain, ...opens])
    for (const by of ["press", "keys"])
      for (const key of [" ", "Enter"]) {
        await focusPage();
        if (by === "keys") await arrive(el);
        else el.focus();
        const was = live(),
          said = `${key === " " ? "Space" : key} on ${named(el)}, focused by ${by}`;
        pressed.length = 0;
        await pressKey(key);
        await settle();
        const opened = el.ariaExpanded === "true";
        if (by === "keys")
          expect(
            [
              lastKey()!.by,
              el === plain ? pressed.length === 1 && pressed[0] === el : opened,
            ],
            said,
          ).toEqual([null, true]);
        else
          expect([opened, pressed, live() !== was], said).toEqual([
            false,
            [],
            key === " ",
          ]);
        await closeAll();
      }
  window.removeEventListener("click", note, true);
  const heads = () =>
      all(".dock-head").map((el) => [
        el.textContent,
        el.tabIndex,
        el.ariaExpanded,
      ]),
    head = one(".dock-head")!;
  await clickOn(head);
  await settle();
  expect(named(document.activeElement!)).toBe(named(head));
  const before = heads(),
    was = live();
  await pressKey(" ");
  await settle();
  expect([lastKey()!.by, live() !== was, heads()]).toEqual([
    "pause",
    true,
    before,
  ]);
  expect(before.every(([, stop]) => stop === 0)).toBe(true);
});

it("Rename, from the palette, opens the open tab’s name to edit, which stays open once the palette has gone", async () => {
  await pressKey("Control+k");
  await until(() =>
    document.activeElement?.matches("[data-slot=command-input]"),
  );
  for (const k of "rename") await pressKey(k);
  await settle();
  await pressKey("Enter");
  expect(await until(() => !one("[data-slot=dialog-overlay]"), 2000)).toBe(
    true,
  );
  await frames(10);
  expect(
    document.activeElement
      ?.closest<HTMLElement>("input")
      ?.closest<HTMLElement>("[data-tab]")?.dataset.tab,
  ).toBe(page.ws.activeId);
  await pressKey("Escape");
});
