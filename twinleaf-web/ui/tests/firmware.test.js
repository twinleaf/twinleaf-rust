// What only a browser can tell of firmware on the page: that a device's row
// is one height and nothing moves whatever it says, where focus goes, that
// the dialog fits a small window, and what the page around them hands them.
// What the row and the dialog say and ask is src/lib/FirmwareDialog.test.ts's.
//
// The hub is the harness's (harness/firmware.js `serveFirmware`).
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { page as browser } from "vitest/browser";
import {
  clickOn,
  holdHistory,
  mountPage,
  pickItem,
  plotMenu,
  pressKey,
  settle,
  until,
} from "./harness/page.js";
import { plotIds } from "../src/lib/layout.ts";
import { installed, release, serveFirmware } from "./harness/firmware.js";
import { RUNNING } from "../src/lib/firmware.ts";

const VMR = [
  release("VMR", "R4", "2026-07-01", "5d1494"),
  release("VMR", "R4", "2026-03-17", "0c22e1"),
  release("VMR", "R4", "2026-01-10", "aaaaaa"),
];
const OLD = installed("VMR", "R4", "2026-01-10", "aaaaaa", "0412");
/** One at the root, the signals', whose metadata gives an empty serial, and one the hub has not read yet above two more. */
const DEVICES = () => [
  {
    route: "/",
    name: "VMR",
    serial: "",
    installed: { ...OLD, serial: "0555" },
  },
  { route: "/0", name: "VMR", serial: "0412", installed: null, releases: VMR },
  {
    route: "/1",
    name: "OMG",
    serial: "0077",
    installed: installed("OMG", "R2", "2026-05-02", "77b0c3", "0077"),
  },
  {
    route: "/2",
    name: "SYNC",
    serial: "0003",
    installed: installed("SYNC", "R1", "2025-11-20", "19ae42", "0003"),
  },
];
/** Every state of the catalog, and of an upgrade, as the hub's `firmware` and `upgrade` messages say them. */
const CATALOGS = [
  { state: "unchecked" },
  { state: "checking" },
  { state: "unreachable", error: "no network" },
  ...["update", "current", "unknown"].map((status) => ({
    state: "checked",
    status,
    releases: VMR,
  })),
  ...["none", "development"].map((status) => ({
    state: "checked",
    status,
    releases: [],
  })),
];
const UPGRADES = [
  ...RUNNING.flatMap((state) =>
    state === "uploading"
      ? [0, 37_080, 206_000, 412_000].map((sent) => [
          state,
          { sent, size: 412_000 },
        ])
      : [[state]],
  ),
  ["done", { installed: installed("VMR", "R4", "2026-07-01", "5d1494") }],
  ...["check", "download", "upload", "finalize"].map((step) => [
    "failed",
    { step, error: "timed out" },
  ]),
];

let page, fw;
/** The page at `w` by `h` with DEVICES served, its left dock `dock` percent of the window wide. */
async function mount(w, h, dock) {
  await browser.viewport(w, h);
  page = await mountPage(
    [["sine.sin"], ["sine.cos"]],
    "rows",
    0,
    ["sine.sin", "sine.cos"],
    [],
    { saved: { "tl-side-size": dock } },
  );
  fw = serveFirmware(page.hub, DEVICES());
  await settle();
}
afterAll(() => browser.viewport(1200, 900));

const panel = () => document.querySelector(".devices");
const row = (route) =>
  [...document.querySelectorAll(".device")].find(
    (r) => r.querySelector(".route").textContent === route,
  );
const offer = (route) => row(route).querySelector(".offer");
const dialog = () =>
  document.querySelector(".firmware-dialog[data-state=open]");
const button = (text) =>
  [...dialog().querySelectorAll("button")].find(
    (b) => b.textContent.trim() === text,
  );
const gone = () => until(() => !document.querySelector(".firmware-dialog"));
/** Where `el` is: its left, top, width and height, in px. */
const box = (el) => {
  const r = el.getBoundingClientRect();
  return [r.left, r.top, r.width, r.height];
};
/** The furthest any number of `seen`, lists of boxes noted at different times, is from the first noted, in px. */
const moved = (seen) =>
  Math.max(
    ...seen.flatMap((boxes) =>
      boxes.length === seen[0].length
        ? boxes.flatMap((b, i) => b.map((v, k) => Math.abs(v - seen[0][i][k])))
        : Infinity,
    ),
  );
/** What a box may differ by and not have moved: what laying out text of another width rounds to, far under a pixel. */
const STILL = 0.1;

/** That the row of /0 is one height and moves nothing in every state it can be in. What it says is of the upgrade while there is one, else of the catalog (firmware.ts `rowState`). */
async function keepsStill() {
  // The row, its line, and all that is under it, the same from before the hub has read what the device runs.
  const others = () =>
    [
      row("/0"),
      row("/0").querySelector(".firmware"),
      row("/1"),
      row("/2"),
      ...[...panel().querySelectorAll("button")].filter(
        (b) => !b.closest(".device"),
      ),
    ].map(box);
  // Everything in the panel but the meter's fill and the number's own text, whose widths are the number: the room each keeps is here.
  const all = () =>
    [...panel().querySelectorAll("*")]
      .filter((el) => !el.closest(".meter, .fit") || el.matches(".meter, .fit"))
      .map(box);
  const first = others(),
    uploading = [],
    progress = [];
  async function seen(what) {
    await settle(1);
    expect(moved([first, others()]), what).toBeLessThan(STILL);
    // Text cut short says itself whole in its tooltip.
    for (const el of row("/0").querySelectorAll(
      ".version, .offer, .said, .word",
    ))
      if (el.scrollWidth > el.clientWidth)
        expect(
          el.title || el.parentElement.title,
          `a tooltip for what is cut, ${what}`,
        ).toBeTruthy();
    const pressed = offer("/0");
    if (!pressed) return;
    // What is pressed, and an upgrade's number and meter, are in the row, in view, and what a press there hits.
    const [left, , width] = box(row("/0"));
    for (const el of [pressed, ...pressed.querySelectorAll(".fit, .meter")]) {
      const [l, , w] = box(el);
      expect(
        w > 0 && l >= left - 0.5 && l + w <= left + width + 0.5,
        `${el.className} in the row, ${what}`,
      ).toBe(true);
    }
    const [l, t, w, h] = box(pressed);
    expect(
      pressed.contains(document.elementFromPoint(l + w / 2, t + h / 2)),
      `reachable, ${what}`,
    ).toBe(true);
    if (pressed.matches(".progress")) progress.push([box(pressed)]);
    if (what.startsWith("uploading")) uploading.push(all());
  }
  fw.reads("/0", OLD);
  for (const catalog of CATALOGS) {
    fw.say("/0", catalog);
    await seen(catalog.status ?? catalog.state);
  }
  for (const [state, more] of UPGRADES) {
    fw.tell("/0", state, more);
    await seen(`${state} ${more?.sent ?? more?.step ?? ""}`);
  }
  expect([progress.length, uploading.length]).toEqual([RUNNING.length + 3, 4]);
  expect(
    moved(progress),
    "the upgrade’s item from its first step to its last",
  ).toBeLessThan(STILL);
  expect(
    moved(uploading),
    "everything in the panel as the number changes",
  ).toBeLessThan(STILL);
  fw.tell("/0", "idle");
  fw.say("/0");
  await settle();
}

describe("at a usual dock", () => {
  beforeAll(() => mount(1280, 800, 22));
  afterAll(() => page.dispose());

  it(
    "a device’s row is one height, and nothing moves, whatever it says",
    keepsStill,
  );

  it("Tab reaches what a row offers, the dialog keeps focus among its controls, and Escape gives it back to the panel", async () => {
    row("/0").querySelector("[data-slot=checkbox]").focus();
    await pressKey("Tab");
    expect(document.activeElement, "Tab reaches what the row offers").toBe(
      offer("/0"),
    );
    await pressKey("Enter");
    expect(await until(dialog)).toBe(true);
    await settle();
    const reached = [];
    for (let i = 0; i < 8; i++) {
      expect(
        dialog().contains(document.activeElement),
        "focus stays in the dialog",
      ).toBe(true);
      reached.push(document.activeElement.textContent.trim());
      await pressKey("Tab");
    }
    expect(reached).toEqual(
      expect.arrayContaining([
        "Latest",
        "Another",
        "File",
        "Cancel",
        "Upgrade to 2026-07-01 5d1494",
      ]),
    );
    button("Upgrade to 2026-07-01 5d1494").focus();
    await pressKey("Enter");
    await settle();
    expect(fw.asks("upgrade")).toHaveLength(1);
    await pressKey("Escape");
    expect(await gone()).toBe(true);
    // The page hands focus back to the panel the dialog was opened from, as it does for its other dialogs.
    expect(
      document.activeElement.closest(".dock-panel")?.contains(row("/0")),
      "focus goes back to the Devices panel",
    ).toBe(true);
  });

  it("the panel’s menu opens the dialog of the device picked", async () => {
    await clickOn(document.querySelector("[data-focus-key=panel-devices]"), {
      right: true,
    });
    await pickItem("Upgrade firmware…", "/1 OMG");
    expect(await until(dialog)).toBe(true);
    expect(
      dialog().querySelector("[data-slot=dialog-description]").textContent,
    ).toBe("OMG 0077");
    await clickOn(button("Cancel"));
    expect(await gone()).toBe(true);
  });

  it("an export’s caption names a device by the serial its firmware reports where its metadata gives an empty one", async () => {
    // An export's figure is of a plot paused on the hub's history.
    const [id] = plotIds(page.ws.layout);
    holdHistory(page, { history: 600 });
    await settle();
    page.plots.commands.run("pause", { on: id });
    await settle(6);
    const drawn = vi.spyOn(CanvasRenderingContext2D.prototype, "fillText");
    await plotMenu(id);
    await pickItem("Export");
    expect(
      await until(() =>
        document.querySelector(".export-dialog[data-state=open] .stage-shown"),
      ),
      "the export dialog and its figure",
    ).toBe(true);
    await clickOn(
      [...document.querySelectorAll(".export-dialog button")].find(
        (b) => b.textContent.trim() === "Image",
      ),
    );
    expect(
      await until(() => drawn.mock.calls.some(([text]) => text === "VMR 0555")),
    ).toBe(true);
    vi.restoreAllMocks();
    await pressKey("Escape");
  });
});

describe("in a window 900 by 600, at the narrowest dock", () => {
  // 12% of the window (DockPanes.svelte DOCK.min).
  beforeAll(() => mount(900, 600, 12));
  afterAll(() => page.dispose());

  it(
    "a device’s row is one height, and nothing moves, whatever it says",
    keepsStill,
  );

  it("the dialog fits, whatever it shows", async () => {
    const fits = async (what) => {
      await settle();
      const [l, t, w, h] = box(dialog());
      expect(
        l >= 0 &&
          t >= 0 &&
          l + w <= 900 &&
          t + h <= 600 &&
          dialog().scrollHeight <= dialog().clientHeight &&
          dialog().scrollWidth <= dialog().clientWidth,
        what,
      ).toBe(true);
      expect(
        [...dialog().querySelectorAll("button")]
          .map(box)
          .every(([left, , width]) => left >= l && left + width <= l + w),
        `its buttons in it, ${what}`,
      ).toBe(true);
    };
    await clickOn(offer("/0"));
    expect(await until(dialog)).toBe(true);
    await fits("the newest release");
    await clickOn(button("Another"));
    await fits("another release");
    await clickOn(button("File"));
    const input = dialog().querySelector("input[type=file]"),
      given = new DataTransfer(),
      name = "VMR-R4-firmware-2026-07-01-5d1494-signed-development.bin";
    given.items.add(new File([new Uint8Array(412_000)], name));
    input.files = given.files;
    input.dispatchEvent(new Event("change", { bubbles: true }));
    await fits("a file of a long name");
    expect(button(`Upgrade to ${name}`).disabled).toBe(false);
    for (const [state, more] of UPGRADES.filter(
      ([state, more]) =>
        ["done", "failed"].includes(state) || more?.sent === 206_000,
    )) {
      fw.tell("/0", state, more);
      await fits(`${state} ${more.step ?? ""}`);
    }
  });
});
