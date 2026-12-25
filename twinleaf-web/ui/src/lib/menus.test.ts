// What the rows of every menu say (round 1 "Menu values", round 2 Menus), on
// the whole page in jsdom: a row's value says what its command acts on, a
// count over the plots, a setting they share or Mixed, or how many they are
// where the row names plots; a row that cannot be chosen says why, and one
// that holds too much warns. Left open on live plots while the hub streams, a
// menu or an axis's popover keeps what it says: a row waits for the hub's
// answer at most once, and goes on from it only as what it reports does. How
// the menus look, open, close and take each other's place is
// tests/menus.test.ts's.
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import App from "../App.svelte";
import { change, entry, message, reply } from "../../tests/fixtures/hub.js";
import { gone, press, settle, text } from "./alone.ts";
import * as clock from "./clock.ts";
import { withX, withY } from "./cursors.ts";
import { drawnPlots, wave } from "./drawn.ts";
import { api } from "./protocol.ts";

const UNITS = { "sine.sine": "V", "aux.triangle": "V", "mag.x": "nT" };
/** How long the hub takes to count, in ms: two frames, as one nearby does. */
const COUNTS_MS = 30;
const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const button = (says: string) =>
  all(".top-bar button").find((b) => text(b) === says)!;

let w: Awaited<ReturnType<typeof drawnPlots>>, plots: Record<string, string>;
/** The rows a second the hub counts of each signal. */
let rate: number;
/**
 * The page, every plot live, its view 10 s wide: A, a time overlay of
 * sine.sine and aux.triangle (both V) with X1 at 54 s, X2 at 56 s and a pair
 * of Y cursors; B, time, independent, sine.sine (V) and mag.x (nT); C, a
 * spectrum of sine.sine, its 50 bins; D, empty. One more tab, and a device
 * with gain 3 and offset 0.5.
 */
beforeAll(async () => {
  vi.stubGlobal("matchMedia", () =>
    Object.assign(new EventTarget(), { matches: false }),
  );
  w = await drawnPlots(
    [["sine.sine", "aux.triangle"], ["sine.sine", "mag.x"], ["sine.sine"], []],
    {
      whole: App,
      units: UNITS,
      fields: [{}, { mode: "independent" }, { kind: "spectrum" }],
    },
  );
  plots = Object.fromEntries(
    ["A", "B", "C", "D"].map((name, i) => [name, w.ids[i]]),
  );
  const { hub, page } = w,
    tab = page.ws.activeId,
    tell = (kind: string, fields: object) =>
      hub.text(change(kind, hub.seq + 1, { route: "/", ...fields }));
  vi.spyOn(api, "rows").mockImplementation(
    async ({ t0, t1 }) => (
      await new Promise<void>((done) => clock.after(COUNTS_MS, done)),
      reply("rows-past-limit", {
        count: Math.round((t1 - t0) * rate),
        oldest: 0,
      })
    ),
  );
  tell("routes", { mounts: null, routes: ["/"] });
  tell("device", { name: "test", serial: "1", presence: "alive" });
  tell("table", {
    groups: [],
    rpcs: ["gain", "offset"].map((name) =>
      entry("f32", {
        name,
        channel: "setting",
        access: ["read", "write"],
        readable: true,
      }),
    ),
  });
  tell("settings", { values: { gain: 3, offset: 0.5 } });
  let cursors = withX(withX(undefined, "time", "a", 54), "time", "b", 56);
  cursors = withY(
    withY(cursors, "time", "shared", "a", 0.1),
    "time",
    "shared",
    "b",
    0.5,
  );
  page.history.group(
    "Prepare",
    () => (
      page.ws.setPlot(plots.A, { cursors }),
      page.ws.arrange("rows"),
      page.ws.addTab(),
      page.ws.selectTab(tab)
    ),
  );
  for (const id of w.ids) page.views.of(id).follow();
  await w.draw();
});
afterAll(() => (gone(), vi.unstubAllGlobals(), vi.restoreAllMocks()));

/** What each menu or popover is opened by a right-click on, plot `id`'s where it is a plot's; or a press on its button. */
const MENUS: Record<string, (id: string) => Element> = {
  "the x axis": (id) => w.pv(id).overlay,
  "the y axis": (id) => w.pv(id).overlay,
  "the plot menu": (id) => w.pv(id).overlay,
  "a chip’s menu": (id) => all(".trace-chip .name", leaf(id))[0],
  "the readout’s menu": (id) => all(".cursor-readout", leaf(id))[0],
  "the add-signal menu": (id) => all(".trace-zone", leaf(id))[0],
  "the Signals list’s menu": () => all(".palette .chip")[0],
  "a tab’s menu": () => all("[role=tab]")[0],
  "a dock panel’s menu": () => all(".dock-head")[0],
  "the properties menu": () => all("tr[id^=prop-]")[0],
  "the File dropdown": () => button("File"),
  "the Layout dropdown": () => button("Layout"),
};
const leaf = (id: string) => all(`.leaf[data-plot="${id}"]`)[0];
const menu = () =>
  all(
    ":is([data-slot$=-menu-content], [data-slot=popover-content])[data-state=open]",
  )[0];
/** Opens menu `name` on plot `id`, the plots or property rows `picks` picked, the hub counting `counts` rows a second. */
async function open(name: string, id: string, picks: string[], counts = 100) {
  rate = counts;
  const { selection } = w.page,
    at = MENUS[name](id),
    { geo, axisBands } = w.pv(id || plots.A),
    { x, y, w: wide, h } = geo!.plot,
    band = axisBands![0];
  // On an axis, or in the middle of the plot or of whatever else it is.
  const [clientX, clientY] =
    name === "the x axis"
      ? [x + wide / 2, y + h + 8]
      : name === "the y axis"
        ? [(band.x0 + band.x1) / 2, y + h / 2]
        : [320, 160];
  if (picks.some((p) => p.includes(":"))) selection.pickRows(picks);
  else selection.only(picks.map((p) => plots[p]));
  if (at.matches("button")) press(at);
  else
    at.dispatchEvent(
      new MouseEvent("contextmenu", {
        bubbles: true,
        cancelable: true,
        button: 2,
        clientX,
        clientY,
      }),
    );
  await settle();
}
/** Presses `key` in the menu open. */
const key = (key: string) =>
  menu().dispatchEvent(
    new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true }),
  );
/** The value row `r` shows, ✓ for a check and '' for none; and whether it cannot be chosen, and warns, and of what. */
function says(r: Element) {
  const v = r.querySelector<HTMLElement>(".menu-value"),
    warns = v?.matches(".warn");
  return [
    v?.querySelector("svg") && !text(v) ? "✓" : text(v),
    r.matches("[data-disabled], :disabled") && "cannot be chosen",
    warns && v!.title,
  ]
    .filter(Boolean)
    .join(", ");
}
/** The menu open, as its rows read. */
const rows = () =>
  all("[role^=menuitem], [data-slot$=-menu-label], [data-command]", menu()).map(
    (r) => [
      text(r).replace(text(r.querySelector(".menu-value")), "") || r.ariaLabel!,
      says(r),
    ],
  );
const value = (row: string) =>
  rows().find(([label]) => label.startsWith(row))?.[1];
/** What the menu open says over `n` frames of streaming, in order: every signal's samples come with each frame, and what the hub holds with the first and with every third. */
async function stream(n: number) {
  const { hub } = w,
    { session } = hub,
    said: string[] = [],
    ids = Object.keys(UNITS).map((_, id) => id);
  for (let i = 0; i < n; i++) {
    const x = session.latest + clock.FRAME_MS / 1000;
    session.apply(
      {
        kind: "points",
        seq: 0,
        chunks: ids.map((id) => ({
          id,
          level: 0,
          brk: false,
          xs: Float64Array.of(x),
          ys: Float32Array.of(wave(id)(x)),
        })),
      },
      clock.now(),
    );
    if (i % 3 === 0)
      hub.text(
        message("memory", {
          bytes: 0,
          budget: 0,
          seconds: x,
          max_age: 600,
          rate: 0,
          held: null,
          oldest: Object.fromEntries(ids.map((id) => [id, 0])),
          paused: null,
        }),
      );
    await w.frames();
    const now = JSON.stringify(rows());
    if (said.at(-1) !== now) said.push(now);
  }
  return said;
}

/** Each case: the plots picked, the menu and the plot it is opened on, and what its rows say, worked out by hand; and the rows a second the hub counts, 100 when not said. */
const CASES: [
  picks: string[],
  menu: string,
  on: string,
  rows: Record<string, string>,
  rate?: number,
][] = [
  [
    ["A", "B", "C"],
    "the plot menu",
    "A",
    {
      // 2 signals × 1,000 rows on A and on B, and C's 50 bins.
      "Copy data": "4,050 rows",
      "Export…": "3 plots",
      // A's pair only, 2 s apart; A's shared axis, in V, and B's axis of sine.sine, in V, where C's is in V/√Hz.
      "Add X cursors": "2.000 s",
      "Add Y cursors": "Mixed",
      "Clear cursors": "4 placed",
      Kind: "Mixed",
      Layout: "Mixed",
      "Move to tab": "A",
      "Close plot": "3 plots",
    },
  ],
  [[], "the x axis", "A", { Pause: "", "Zoom to X1–X2": "" }],
  [
    [],
    "the y axis",
    "B",
    { "Move this axis to the right": "", "−": "cannot be chosen" },
  ],
  [
    [],
    "the plot menu",
    "B",
    {
      "Copy data": "2,000 rows",
      "Export…": "",
      "Add X cursors": "",
      "Add Y cursors": "sine.sine",
      "Clear cursors": "",
      Kind: "Time",
      Layout: "Independent Y",
      "Close plot": "2 signals",
    },
  ],
  // 2 signals × 10 s × 10,000 rows a second.
  [
    [],
    "the plot menu",
    "A",
    {
      "Copy data":
        "200,000 rows, cannot be chosen, More than a paste holds: export instead",
    },
    10_000,
  ],
  [
    ["A", "B"],
    "a chip’s menu",
    "A",
    { "Show only this": "Hides 1", Colour: "Auto", "Move to": "3 plots" },
  ],
  [
    ["A", "B"],
    "a chip’s menu",
    "B",
    { "Show only this": "Hides 1", Axis: "Left", "Move to": "3 plots" },
  ],
  // X, A's two signals, and the shared axis's Y.
  [
    ["A", "B"],
    "the readout’s menu",
    "A",
    {
      "Copy table": "4 rows",
      "Zoom to X1–X2": "2.000 s",
      "Clear X cursors": "X1 54 s",
      "Clear Y cursors": "1 axis",
      "Clear cursors": "4 placed",
    },
  ],
  [
    ["A", "B"],
    "the add-signal menu",
    "A",
    { "Remove every signal": "4 signals" },
  ],
  // The Signals list's first signal is aux.triangle.
  [
    [],
    "the Signals list’s menu",
    "",
    {
      "Add to plot": "No plot selected, cannot be chosen",
      "New plot": "Time · Overlay",
    },
  ],
  [["A"], "the Signals list’s menu", "", { "Remove from plot": "" }],
  [["B"], "the Signals list’s menu", "", { "Add to plot": "" }],
  [["B", "D"], "the Signals list’s menu", "", { "Add to plot": "2 plots" }],
  [[], "a tab’s menu", "", { Duplicate: "4 plots", Close: "4 plots" }],
  [
    [],
    "the File dropdown",
    "",
    { "Export every tab…": "2 tabs", "Export…": "4 plots" },
  ],
  [["A", "C"], "the File dropdown", "", { "Export…": "2 selected" }],
  [
    [],
    "the Layout dropdown",
    "",
    {
      "Arrange this tab": "4 plots",
      Rows: "✓",
      Columns: "",
      Grid: "",
      Quadrants: "",
      "One large": "",
    },
  ],
  // Devices is the first of the left dock's two panels; the right dock holds six.
  [
    [],
    "a dock panel’s menu",
    "",
    {
      "Move up": "1 of 2, cannot be chosen",
      "Move down": "1 of 2",
      "Move to the right dock": "6 panels",
    },
  ],
  // A right-click picks the first property, gain.
  [
    [],
    "the properties menu",
    "",
    { "Copy row": "3", "Add to Favorites": "0 starred" },
  ],
  [
    ["settings:gain", "settings:offset"],
    "the properties menu",
    "",
    { "Copy 2 rows": "2 rows · 1 device" },
  ],
];

it("every row says what its command acts on, why it cannot be chosen or what is too much, and says it still while the plots stream", async () => {
  for (const [picks, name, on, want, counts] of CASES) {
    await open(name, plots[on], picks, counts);
    // A plot's menu waits for the hub's count, and hears its next note after it.
    const said = await stream(on ? 6 : 2),
      where = `${name} on ${on || "the page"} with ${picks}`;
    for (const [row, says] of Object.entries(want))
      expect(value(row), `${where}: ${row}, of ${said.at(-1)}`).toBe(says);
    expect(
      said.filter((all) => !all.includes("Counting…")).length === 1 &&
        said.length < 3,
      `${where} said ${said.join(" → ")}`,
    ).toBe(true);
    key("Escape");
    await settle();
  }
});

it("Copy data’s count follows the view of every plot it would copy while the menu is open, the last one shown until the next comes", async () => {
  await open("the plot menu", plots.A, ["A", "B"]);
  await stream(4);
  expect(value("Copy data")).toBe("4,000 rows");
  // B's window halves: its 2 signals × 500 rows, beside A's 2,000.
  w.pv(plots.B).view.setSpan(5);
  expect((await stream(20)).filter((all) => all.includes("Counting…"))).toEqual(
    [],
  );
  expect(value("Copy data")).toBe("3,000 rows");
});

it("a key that no row of the open menu shows stays in it, and does nothing to the plots", async () => {
  await open("the plot menu", plots.A, ["A", "B"]);
  await stream(4);
  const before = w.state(),
    shown = all("[role^=menuitem]", menu())
      .map((r) => all("kbd", r).map((k) => text(k).toLowerCase()))
      .filter((keys) => !keys.includes("ctrl"))
      .map((keys) => keys.at(-1));
  for (const name of [
    ..."abcdefghijklmnopqrstuvwxyz0123456789[],.?/=-",
    "Backspace",
    "F2",
  ].filter((name) => !shown.includes(name))) {
    key(name);
    await settle();
    expect(
      [w.state(), all("[data-slot$=-content][data-state=open]")],
      name,
    ).toEqual([before, [menu()]]);
  }
});
