// The controls that move what stretch of time a plot shows, on one page in a
// browser, each wired to the steps src/lib/timeview.sim.test.ts holds to
// their laws. Each plot's header has Back and Forward, and its menu the
// splits (round 2 View history #1); under 480 px Back and Forward go. And
// the status bar's items hold still beside its History popover.
import { afterAll, beforeAll, expect, it } from "vitest";
import { commands, page } from "vitest/browser";
import fc from "fast-check";
import {
  centre,
  clickOn,
  closeAll,
  leafOf,
  mountPage,
  plotMenu,
  pressKey,
  settle,
  turnWheelToRest,
  typeInto,
  until,
  wait,
  withExamples,
} from "./harness/page.js";
import { plotIds } from "../src/lib/layout.ts";
import { prefs } from "../src/lib/prefs.svelte.ts";
import { IDLE_MS } from "../src/lib/history.svelte.ts";
import { WINDOW_LIMITS } from "../src/lib/window.ts";
import { message, trace } from "./fixtures/hub.js";

/** Where VITE_TL_SHOTS names a folder, relative to this file, pictures of the waterline go there. */
const SHOTS = import.meta.env.VITE_TL_SHOTS;
const KEYS = [["sine.sine"], ["aux.triangle"], ["sine.cosine"]];
let p, ids;
beforeAll(async () => {
  p = await mountPage(KEYS, "rows", 1, KEYS.flat());
  ids = plotIds(p.ws.layout);
  p.hub.session.offset = 1000;
  // The hub has no server to read history from.
  p.hub.session.fetchWindow = () => {};
});
afterAll(() => p.dispose());

const view = (id) => p.views.of(id);
/** What each plot shows, less where a live one's edge is. */
const shows = () =>
  ids
    .map((id) => view(id).state())
    .map((s) => JSON.stringify(s.live ? { ...s, right: null } : s));
/** Plot `id`'s header button whose label starts `label`, and the toolbar's that reads `text`. */
const button = (id, label) =>
  leafOf(id).querySelector(`.plot-head button[aria-label^="${label}"]`);
const toolbar = (text) =>
  [...document.querySelectorAll(".top-bar button")].find(
    (b) => b.textContent.trim() === text,
  );
const field = () =>
  document.querySelector('.top-bar input[aria-label="Time window"]');
const body = (id) => centre(leafOf(id).querySelector(".plot-body"));
const click = async (el) => {
  el.click();
  return settle(1);
};
const live = (id) => view(id).live;
/** Plot `id` and those selected with it; for no plot, as for a key, those selected, or every one while none is. */
const actsOn = (id) =>
  p.ws.selected.size && (!id || p.ws.selected.has(id))
    ? ids.filter((i) => p.ws.selected.has(i))
    : id
      ? [id]
      : ids;
/** Follows live by `press`, which acts on the plots `on`, at the window of each, or, unless it `restores`, at the span it shows; or, where `pauses`, pauses them. */
async function follow(press, on, restores, pauses = false) {
  const was = on.map((id) => view(id).state());
  await press();
  await settle(1);
  expect(on.map((id) => [live(id), view(id).span])).toEqual(
    was.map((s) => [!pauses, restores && !pauses ? s.window : s.span]),
  );
}

/** What a person does, on plot `id`; one of two steps gives what showed between them. */
const GESTURES = {
  drag: async (id) => {
    const [x, y] = body(id);
    await commands.mouse([
      ["move", x, y],
      ["down"],
      ["move", x + 40, y],
      ["move", x + 90, y],
    ]);
    await wait(IDLE_MS + 100);
    await commands.mouse([["move", x + 120, y], ["up"]]);
    expect(
      actsOn(id).filter(live),
      "follow live, of the plots dragged",
    ).toEqual([]);
  },
  wheel: async (id) => void (await turnWheelToRest(p, id, -100, { n: 3 })),
  "double-click": (id) =>
    follow(() => commands.mouse([["dblclick", ...body(id)]]), [id], true),

  "the plot’s button": (id) =>
    follow(
      () => click(button(id, live(id) ? "Pause" : "Follow live")),
      actsOn(id),
      false,
      live(id),
    ),
  "the toolbar’s button": () =>
    follow(
      () => click(toolbar("Live") ?? toolbar("Follow live")),
      ids,
      true,
      ids.every(live),
    ),
  // Each a span shorter, as one step.
  "the window field’s arrows and wheel": async () => {
    const [on] = actsOn();
    await clickOn(field());
    for (const turn of [
      () => pressKey("ArrowDown"),
      () =>
        field().dispatchEvent(
          new WheelEvent("wheel", {
            bubbles: true,
            cancelable: true,
            deltaY: -50,
          }),
        ),
    ]) {
      const was = view(on).window;
      await turn();
      expect(
        view(on).window < was || was === WINDOW_LIMITS[0],
        `${was} s to ${view(on).window} s`,
      ).toBe(true);
    }
    field().blur();
  },
  // A step of its own, however soon after the arrows.
  "a window typed": async () => {
    const on = actsOn(),
      s = view(on[0]).window === 45 ? 30 : 45;
    await clickOn(field());
    await pressKey("ArrowUp");
    const between = shows();
    await typeInto(field(), `${s}s`);
    await pressKey("Enter");
    expect(on.map((id) => view(id).window)).toEqual(on.map(() => s));
    field().blur();
    return between;
  },
  // The tab changed under a drag, which ends it: what comes next is a step of its own.
  "a plot leaving under a drag": async (id) => {
    const [x, y] = body(id);
    await commands.mouse([["move", x, y], ["down"], ["move", x + 90, y]]);
    const dragged = shows();
    await pressKey("]");
    await settle();
    await commands.mouse([["up"]]);
    await pressKey("[");
    await settle();
    await click(button(id, "Follow live"));
    await click(button(id, "Back"));
    expect(shows(), "Back past Follow live to the drag").toEqual(dragged);
  },
};

it("makes each gesture one step, which Back and Forward on any plot go through", async () => {
  const made = Object.fromEntries(
    Object.keys(GESTURES).map((name) => [name, 0]),
  );
  const step = fc.record({
    name: fc.constantFrom(...Object.keys(GESTURES)),
    on: fc.nat({ max: 2 }),
    other: fc.nat({ max: 2 }),
    all: fc.boolean(),
  });
  await fc.assert(
    fc.asyncProperty(
      fc.array(step, { minLength: 1, maxLength: 4 }),
      async (steps) => {
        for (const { name, on, other, all } of steps) {
          p.ws.selection.only(all ? ids : []);
          const before = shows(),
            was = (await GESTURES[name](ids[on])) ?? before;
          await settle(1);
          const now = shows();
          expect(
            !!toolbar("Live"),
            "the toolbar reads Live while every plot follows live",
          ).toBe(ids.every(live));
          const { history } = p,
            buttons = () =>
              expect(
                ids.map((id) => [
                  !button(id, "Back").disabled,
                  !button(id, "Forward").disabled,
                ]),
              ).toEqual(ids.map(() => [history.canBack, history.canForward]));
          buttons();
          if (String(now) !== String(was)) {
            made[name]++;
            await click(button(ids[other], "Back"));
            expect(shows(), `Back past ${name}`).toEqual(was);
            buttons();
            await click(button(ids[on], "Forward"));
            expect(shows(), `Forward to ${name}`).toEqual(now);
          }
          await wait(IDLE_MS + 100);
        }
      },
    ),
    // Every gesture, those that follow live after one that pauses; and with every plot selected.
    withExamples(
      [
        Object.keys(GESTURES).flatMap((name) =>
          name === "double-click" ? ["drag", name] : name,
        ),
        ["drag", "the toolbar’s button", "drag"],
      ].map((names, i) => [
        names.map((name) => ({ name, on: 0, other: 1, all: !!i })),
      ]),
    ),
  );
  // A replay of one failure runs that case alone.
  if (fc.readConfigureGlobal().path === undefined)
    expect(
      Object.entries(made).filter(([, n]) => !n),
      "moved nothing",
    ).toEqual([]);
}, 120_000);

it("carries a spectrum’s frequencies with a drag over it, as one step", async () => {
  const id = ids[2],
    f = Float32Array.from({ length: 50 }, (_, i) => i + 1),
    [x, y] = body(id);
  p.hub.session.apply({
    kind: "spectra",
    seq: p.hub.seq,
    spectra: [
      {
        id: p.hub.session.byKey.get(KEYS[2][0]).meta.id,
        f,
        a: f.map((v) => 1 / v),
        floor: 0.02,
      },
    ],
  });
  p.plots.commands.run("setKind", {
    on: id,
    from: "menu",
    how: { to: "spectrum" },
  });
  p.plots.commands.run("fRange", { on: id, how: { range: [5, 20] } });
  await settle();
  await commands.mouse([
    ["move", x, y],
    ["down"],
    ["move", x + 40, y],
    ["move", x + 90, y],
    ["up"],
  ]);
  expect(p.ws.plots[id].fRange[0]).toBeLessThan(5);
  await click(button(id, "Back"));
  expect(p.ws.plots[id].fRange).toEqual([5, 20]);
});

it("has Back and Forward in a plot’s header, under 480 px none, and the splits in its menu", async () => {
  const [id] = ids,
    has = (labels) =>
      labels.map(
        (label) =>
          !!button(id, label) &&
          getComputedStyle(button(id, label)).display !== "none",
      );
  const wide = ["Back", "Forward"],
    always = [
      "Show the legend",
      view(id).live ? "Pause" : "Follow live",
      "Maximize",
      "Close plot",
    ];
  expect(leafOf(id).offsetWidth).toBeGreaterThan(480);
  expect([has(wide), has(always), button(id, "Split")]).toEqual([
    [true, true],
    [true, true, true, true],
    null,
  ]);
  await plotMenu(id);
  expect(
    ["Split right", "Split down"].map((text) =>
      [...document.querySelectorAll("[role=menuitem]")].some((m) =>
        m.textContent.trim().startsWith(text),
      ),
    ),
  ).toEqual([true, true]);
  await closeAll();
  p.plots.commands.run("arrange", { from: "palette", how: { to: "grid" } });
  await settle();
  expect(leafOf(id).offsetWidth).toBeLessThan(480);
  expect([has(wide), has(always)]).toEqual([
    [false, false],
    [true, true, true, true],
  ]);
});

/** The hub's `memory` with an hour held of 1 GB, in `steady` bytes. */
const held = (steady) =>
  message("memory", {
    bytes: steady,
    seconds: 3600,
    max_age: 3600,
    rate: steady / 3600,
    oldest: { 0: 0 },
    paused: {
      steady,
      need: 2 * steady,
      keeps: (3600 * (1e9 - steady)) / steady,
      memory_binds: false,
    },
  });
/** Has the hub send `bytes`, and gives the data rate once the status bar reads another for them, as it does every half second. */
async function receive(bytes) {
  const rate = () => document.querySelector(".status-bar .num").textContent,
    was = rate();
  p.hub.bytes += bytes;
  await until(() => rate() !== was, 1100);
  return rate();
}

it("marks what fills the memory limit in the History popover, which holds still, with the status bar’s items before its button, while the counts and the data rate change", async () => {
  p.hub.text(held(760e6));
  await settle();
  const one = (sel) => document.querySelector(sel),
    box = (el) => el.getBoundingClientRect(),
    history = one(".status-bar .history");
  await clickOn(history);
  expect(await until(() => one(".history-set"))).toBe(true);
  for (const [steady, theme] of [
    [760e6, "light"],
    [760e6, "dark"],
    [380e6, "dark"],
    [380e6, "light"],
  ]) {
    prefs.setTheme(theme);
    p.hub.text(held(steady));
    await settle();
    // The tick is where a full hour fills the bar, and the band runs on from it over a paused plot's hour, an arrow after the bar where it goes on.
    const bar = box(one(".waterline")),
      tick = box(one(".waterline .tick")),
      band = box(one(".waterline .paused"));
    const off = [
      [(tick.left + tick.right) / 2, steady],
      [band.left, steady],
      [band.right, Math.min(1e9, 2 * steady)],
    ].map(([x, bytes]) => Math.abs(x - bar.left - (bytes / 1e9) * bar.width));
    expect(Math.max(...off), "px off its place").toBeLessThanOrEqual(1);
    if (steady > 5e8)
      expect(box(one(".past-end")).left).toBeGreaterThanOrEqual(bar.right - 1);
    if (SHOTS)
      await page.screenshot({
        path: `${SHOTS}/history-water-${theme}-${steady}.png`,
        element: one(".history-set").parentElement,
      });
  }
  prefs.setTheme("system");

  const items = [...document.querySelectorAll(".status-bar > *")],
    before = items.slice(0, items.indexOf(history) + 1);
  expect(before.length).toBeGreaterThan(3);
  const places = () => [
    ...before.map((el) => [box(el).left, box(el).right]),
    box(one(".history-set")).left,
    box(one(".history-set")).top,
  ];
  await receive(0);
  const was = places(),
    digits = new Set();
  for (const [kBs, devices, signals] of [
    [3, 0, 1],
    [42, 1, 3],
    [512, 2, 9],
    [9999, 10, 10],
    [1234, 12, 120],
    [0, 1, 1],
    [77, 0, 150],
  ]) {
    p.hub.text(
      message("routes", {
        seq: p.hub.seq + 1,
        routes: Array.from({ length: devices }, (_, i) => `/d${i}`),
      }),
    );
    for (let id = p.hub.session.signals.length; id < signals; id++)
      p.hub.text({
        ...trace({
          id: 100 + id,
          name: `more.c${id}`,
          stream: "more",
          column: `c${id}`,
        }),
        seq: p.hub.seq + 1,
      });
    digits.add((await receive(kBs * 500)).length);
    expect(
      places(),
      `${kBs} kB/s, ${devices} devices, ${signals} signals`,
    ).toEqual(was);
  }
  expect([...digits].sort(), "the rate shown with 1 to 4 digits").toEqual([
    1, 2, 3, 4,
  ]);
});
