// Property rows, their edit bar and their questions on the whole page, as
// far as only a browser can tell: what the real mouse and keyboard reach,
// where things lie, and what a drag passes over. What each press, key and
// answer does is src/lib/Properties.test.ts's. One page answers them all,
// each test beginning with no row picked and no star.
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { flushSync } from "svelte";
import { commands } from "vitest/browser";
import {
  centre,
  clearNotices,
  clickOn,
  dropped,
  focusPage,
  frames,
  glide,
  mountPage,
  pressKey,
  settle,
  typeInto,
  until,
  wait,
} from "./harness/page.js";
import { change } from "./fixtures/hub.js";
import { KEY as DOCKS_KEY, PANELS } from "../src/lib/docks.svelte.ts";
import type { RpcInfo } from "../src/lib/protocol.ts";

const LONG = "a.long.name.that.runs.past.the.end.of.its.cell";
const RPCS = [
  { name: LONG, channel: "setting" },
  { name: "gain", channel: "setting" },
  { name: "offset", channel: "setting" },
  { name: "enable", channel: "setting", type: "bool" },
  { name: "temp", channel: "report", access: ["read"] },
  { name: "errors", channel: "diagnostic", type: "u32", access: ["read"] },
  { name: "reboot", channel: "action", type: null, access: [] },
  { name: "save", channel: "action", type: null, access: [] },
  { name: "misc", channel: null, type: "u8" },
];
/** The calls the device marks to ask about first. */
const CONFIRM: Record<string, string> = { enable: "true", reboot: "always" };
/** Panels of rows in both docks, the Signals list between them and a folded one among them. */
const DOCKS = {
  left: [
    { id: "devices", open: false },
    { id: "settings", open: true },
    { id: "signals", open: true },
  ],
  right: ["favorites", "reports", "diagnostics", "actions", "other"].map(
    (id) => ({ id, open: id !== "diagnostics" }),
  ),
  hidden: { left: false, right: false },
};

let page: Awaited<ReturnType<typeof mountPage>>;
beforeAll(async () => {
  page = await mountPage(
    [["sine.sine"], ["aux.triangle"]],
    "columns",
    0,
    ["vector.x", "vector.y"],
    RPCS,
    { saved: { [DOCKS_KEY]: DOCKS } },
  );
  const rpcs = page.hub.session.devices
    .get("/")
    .table.rpcs.map((r: RpcInfo) => ({
      ...r,
      ...(CONFIRM[r.name] && { confirm: CONFIRM[r.name] }),
    }));
  page.hub.text(
    change("table", page.hub.seq + 1, { route: "/", groups: [], rpcs }),
  );
  await settle();
});
afterAll(() => page.dispose());
beforeEach(async () => {
  page.ws.selection.clear();
  page.history.group("Seed", () => page.history.favorites.set([]));
  page.hub.calls = [];
  await clearNotices();
  await settle();
});

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const box = (el: Element) => el.getBoundingClientRect();
const panel = (id: string) =>
  all(".dock-panel").find((el) =>
    Object.entries(PANELS).some(
      ([of, { title }]) => of === id && el.ariaLabel === title,
    ),
  )!;
const head = (id: string) =>
  panel(id).querySelector<HTMLElement>(".dock-head")!;
const button = (says: string, within: ParentNode = document) =>
  all("button", within).find((b) => b.textContent!.trim() === says)!;
const ROWS = "tr[id^=prop-], .action-grid button";
const nameOf = (el: HTMLElement) =>
  el.dataset.name ?? el.querySelector<HTMLElement>(".pname")!.dataset.name!;
/** The row, or the action's button, of a key as 'settings:gain', and where a press on it lands. */
const row = (key: string) =>
  all(ROWS, panel(key.split(":")[0])).find(
    (el) => nameOf(el) === key.split(":")[1],
  )!;
const cell = (key: string) =>
  row(key).querySelector<HTMLElement>("td:last-child") ?? row(key);
const picked = () => [...page.ws.selection.rows];
const stars = () => [...page.history.favorites.names].sort();
const question = () => document.querySelector("[role=alertdialog]");
/** Waits for the question `says`, with nothing sent before its answer, and presses `answer`. */
async function answer(says: string, answer: string) {
  expect(await until(() => question()), `the question ${says}`).toBe(true);
  expect([question()!.textContent, page.hub.calls]).toEqual([
    expect.stringContaining(says),
    [],
  ]);
  await clickOn(button(answer, question()!));
  expect(await until(() => !question()), "the question gone").toBe(true);
  await settle();
}
/** The calls made since it was last asked, each its row and its value. */
const calls = () =>
  page.hub.calls
    .splice(0)
    .map(({ name, value }: { name: string; value: string }) =>
      `${name} ${value}`.trim(),
    );

it("rows are picked in the order the page lays them out, across docks, past the signals, a folded panel and a hidden dock", async () => {
  // Left to right and top to bottom, the panels first and then the rows in each.
  const place = (el: HTMLElement) => [
    box(el.closest(".dock-side")!).left,
    box(el.closest(".dock-panel")!).top,
    box(el).top,
    box(el).left,
  ];
  const laid = all(ROWS).map(place);
  expect(laid).toEqual(
    laid.toSorted((a, b) => a.map((v, i) => v - b[i]).find(Boolean) ?? 0),
  );
  const gain = "settings:gain",
    offset = "settings:offset",
    enable = "settings:enable";
  const rest = ["reports:temp", "actions:reboot", "actions:save", "other:misc"];
  await clickOn(cell(gain));
  expect(picked()).toEqual([gain]);
  await clickOn(cell("other:misc"), { shift: true });
  expect([
    picked(),
    page.ws.selection.signals.size,
    all(".palette .chip").length,
  ]).toEqual([[gain, offset, enable, ...rest], 0, 2]);
  await clickOn(cell(offset), { ctrl: true });
  expect(picked()).toEqual([gain, enable, ...rest]);
  expect(all(".write-bar").map((bar) => bar.closest(".dock-panel"))).toEqual([
    panel("settings"),
  ]);
  // Shift keeps the rows through a press on the dock's button.
  await clickOn(all('button[aria-label="Hide the right dock"]')[0], {
    shift: true,
  });
  expect(
    await until(() => picked().length === 2),
    "those hidden are not picked",
  ).toBe(true);
  await clickOn(all('button[aria-label="Show the right dock"]')[0], {
    shift: true,
  });
  expect(
    await until(() => picked().length === 6),
    "and are again once they show",
  ).toBe(true);
  // The menu of a row picked keeps the rows; of another, picks it alone; an action's button has none.
  for (const [key, copies, then] of [
    [gain, "Copy 6 rows", [gain, enable, ...rest]],
    [offset, "Copy row", [offset]],
    ["actions:save", "", [offset]],
  ] as const) {
    await clickOn(cell(key), { right: true });
    await frames(4);
    expect(
      [
        all("[role=menuitem]")[0]
          ?.textContent!.trim()
          .slice(0, copies.length) ?? "",
        picked(),
      ],
      key,
    ).toEqual([copies, then]);
    if (copies) await pressKey("Escape");
    expect(
      await until(() => !document.querySelector("[role=menu]")),
      "the menu gone",
    ).toBe(true);
  }
  // A press on a dock's header lets go of the rows, as of the plots.
  await clickOn(head("reports"));
  expect(picked()).toEqual([]);
});

it("a star lies over the end of its name’s cell, shows under the pointer and once starred, and moves nothing", async () => {
  for (const key of ["settings:gain", `settings:${LONG}`]) {
    row(key).scrollIntoView({ block: "nearest" });
    const td = row(key).querySelector("td")!,
      name = row(key).querySelector<HTMLElement>(".pname")!,
      star = row(key).querySelector<HTMLElement>("button.star")!;
    const pad = parseFloat(getComputedStyle(td).paddingLeft);
    /** How much the star shows, whether the name fades out under it, and from where to where the name runs. */
    const looks = () => {
      const fades = getComputedStyle(name).maskImage !== "none";
      return [
        +getComputedStyle(star).opacity,
        fades,
        box(name).left - box(td).left,
        box(td).right - box(name).right,
      ];
    };
    const away = async () => {
      await commands.mouse([["move", ...centre(head("settings"))]]);
      return await frames(2);
    };
    await away();
    expect(looks(), `${key}, the pointer away`).toEqual([0, false, pad, pad]);
    expect([box(star).right, box(star).top, box(star).bottom]).toEqual([
      box(td).right,
      box(td).top,
      box(td).bottom,
    ]);
    expect(
      getComputedStyle(star).backgroundColor,
      "it has no fill to cut the name off",
    ).toBe("rgba(0, 0, 0, 0)");
    await commands.mouse([["move", ...centre(cell(key))]]);
    await frames(2);
    expect(looks(), `${key}, the pointer on its row`).toEqual([
      expect.toSatisfy((v: number) => v > 0 && v < 1),
      true,
      pad,
      pad,
    ]);
    await clickOn(star);
    await away();
    expect(looks(), `${key}, starred`).toEqual([1, true, pad, pad]);
  }
  const name = row(`settings:${LONG}`).querySelector(".pname")!;
  expect(
    name.scrollWidth,
    "the long name is cut short, and its tooltip holds it whole",
  ).toBeGreaterThan(name.clientWidth);
});

it("the edit bar, its notice, the question and the palette are what the mouse and the keys reach", async () => {
  await clickOn(cell("settings:gain"));
  await typeInto(document.querySelector(".write-bar input"), "7");
  await pressKey("Enter");
  await settle();
  expect([calls(), picked()]).toEqual([["gain 7"], ["settings:gain"]]);
  await clickOn(cell("settings:enable"));
  await clickOn(button("On"));
  await answer("Turn on enable?", "Cancel");
  expect(calls()).toEqual([]);
  await clickOn(button("On"));
  await answer("Turn on enable?", "Turn on");
  expect([calls(), picked()]).toEqual([["enable true"], ["settings:enable"]]);
  await clickOn(button("Off"));
  await settle();
  expect(calls()).toEqual(["enable false"]);
  // Revert is what the pointer hits, over whatever the notice covers.
  await clickOn(button("Revert"));
  await answer("Turn on enable?", "Turn on");
  expect(calls()).toEqual(["enable true"]);
  for (const [name, says, yes, made] of [
    ["enable", "Turn on enable?", "Turn on", ["enable true"]],
    ["reboot", "Run reboot?", "Cancel", []],
  ] as const) {
    await focusPage();
    await pressKey("Control+k");
    expect(
      await until(() =>
        document.activeElement?.matches("[data-slot=command-input]"),
      ),
      "the palette open",
    ).toBe(true);
    for (const key of [...name, "Tab"]) await pressKey(key);
    await settle();
    if (name === "enable") await clickOn(all("[data-pick=true]")[0]);
    else await pressKey("Enter");
    await answer(says, yes);
    expect(calls(), `${name} from the palette`).toEqual(made);
  }
});

it("a row or an action let go on Favorites, open or folded, is starred, and elsewhere is not; a header still drags its panel", async () => {
  const favorites = () => panel("favorites"),
    looks = () =>
      ["awaiting", "drop-target"].filter((look) =>
        favorites().classList.contains(look),
      );
  /** The panels as the docks show them, each with whether it is open. */
  const docks = () =>
    all(".dock-side").map((side) =>
      all(".dock-panel, .dock-head", side).map(
        (el) => el.getAttribute("aria-label") ?? el.ariaExpanded,
      ),
    );
  /** Drags row `key` to `to`, lets go, after Escape if `escape`, and says how Favorites looked under it. */
  async function carry(key: string, to: () => number[], escape = false) {
    row(key).scrollIntoView({ block: "nearest" });
    await frames();
    const from = centre(cell(key)),
      off = from.map((v: number) => v + 8),
      before = docks(),
      rows = picked();
    await commands.mouse([
      ["move", ...from],
      ["down"],
      ["move", ...off],
      ...glide(off, to(), 5),
    ]);
    flushSync();
    const seen = looks();
    expect(
      document.getElementById("dnd-action-dragged-el"),
      "no panel is dragged",
    ).toBe(null);
    if (escape) await pressKey("Escape");
    await commands.mouse([["up"]]);
    await settle();
    expect(
      [docks(), picked(), page.hub.calls, question(), looks()],
      "nothing else changes, and nothing is clicked",
    ).toEqual([before, rows, [], null, []]);
    return seen;
  }
  const onFavorites = () => centre(favorites()),
    undone = () => {
      page.history.undo();
      flushSync();
      return stars();
    };

  await clickOn(cell("settings:gain"));
  await clickOn(cell("actions:save"), { ctrl: true });
  expect(await carry("settings:gain", onFavorites)).toEqual([
    "awaiting",
    "drop-target",
  ]);
  expect([stars(), page.history.undoLabel, undone()]).toEqual([
    ["gain", "save"],
    "Add 2 to Favorites",
    [],
  ]);
  for (const el of [
    all(".tiles .leaf .plot-body")[0],
    all(".status-bar")[0],
    head("settings"),
    cell("settings:gain"),
  ])
    expect(
      await carry("settings:gain", () => centre(el)),
      el.className,
    ).toEqual(["awaiting"]);
  expect(
    await carry("settings:gain", onFavorites, true),
    "then Escape",
  ).toEqual(["awaiting", "drop-target"]);
  expect(stars()).toEqual([]);

  await clickOn(head("favorites"));
  expect(head("favorites").ariaExpanded, "a click after a drag is one").toBe(
    "false",
  );
  expect(
    await carry("actions:reboot", () => centre(head("favorites"))),
  ).toEqual(["awaiting", "drop-target"]);
  expect([stars(), page.history.undoLabel]).toEqual([
    ["reboot"],
    "Add to Favorites",
  ]);

  // Favorites' header, picked up, is carried to the left dock and let go there; a row is starred there as well.
  const from = centre(favorites().querySelector(".dock-title")),
    at = (by: number) => from.map((v: number) => v + by);
  await commands.mouse([
    ["move", ...from],
    ["down"],
    ["move", ...at(6)],
    ["wait", 60],
    ["move", ...at(12)],
  ]);
  await wait(500);
  const left = box(all(".dock-side.left .dock")[0]),
    to = [left.left + left.width / 2, left.top + 40];
  await commands.mouse([
    ...glide(at(12), to, 5),
    ["wait", 120],
    ["move", to[0] + 2, to[1] + 3],
    ["wait", 120],
    ["up"],
  ]);
  await dropped();
  await settle(4);
  expect(
    [!!favorites().closest(".dock-side.left"), stars()],
    "Favorites moved to the left dock, and starred nothing",
  ).toEqual([true, ["reboot"]]);
  expect(
    await carry("settings:offset", () => centre(head("favorites"))),
  ).toEqual(["awaiting", "drop-target"]);
  expect(stars()).toEqual(["offset", "reboot"]);
});
