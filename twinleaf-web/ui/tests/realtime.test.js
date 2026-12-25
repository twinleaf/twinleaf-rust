// The real-time smoke test. Every other page test steps a virtual clock; a
// page that only ever ran on one could stop following the browser's time
// and no test would see. Here the page is mounted on the real clock and
// nothing steps it: it draws frames by itself, a wheel burst ends by a real
// rest, a click on one of several selected plots narrows the selection a
// real moment later, and a menu closed by a press outside is gone when its
// fade is. Each waits real time, so they wait it together, on one page, and
// check that time passes for the page, not how long it takes.
import { afterAll, expect, it } from "vitest";
import { commands } from "vitest/browser";
import { flushSync } from "svelte";
import {
  centre,
  clickOn,
  feed,
  leafOf,
  mountPage,
  plotMenu,
  pressKey,
  turnWheel,
  turnWheelToRest,
  wait,
} from "./harness/page.js";
import * as clock from "../src/lib/clock.ts";
import { plotIds } from "../src/lib/layout.ts";
import { IDLE_MS } from "../src/lib/history.svelte.ts";
import { DOUBLE_CLICK_MS } from "../src/lib/selection.svelte.ts";

const SIGNALS = ["sine.sine", "aux.triangle"];
let page;
afterAll(() => page.dispose());

it("on the browser’s clock it draws and moves on by itself, and a wheel’s rest, a click’s moment and a menu’s fade pass", async () => {
  page = await mountPage([SIGNALS, SIGNALS, SIGNALS], "rows", 0, SIGNALS, [], {
    realClock: true,
  });
  feed(page.hub);
  const [id, clicked, live] = plotIds(page.ws.layout),
    view = page.views.get(id);
  const back = () =>
    leafOf(id).querySelector('.plot-head button[aria-label^="Back"]');
  const body = (of) => leafOf(of).querySelector(".plot-body");
  /** The newest time the live plot shows. */
  const edge = () => page.views.get(live).range(page.hub.now(clock.now()))[1];
  const start = edge(),
    at = clock.now();
  await wait(100);
  // A menu opened, and closed by a press outside it.
  await plotMenu(id);
  await commands.mouse([
    ["move", ...centre(document.querySelector(".status-bar"))],
    ["down"],
    ["up"],
  ]);
  const closed = clock.now();
  // Every plot selected, the first taken out, and one of the two left clicked.
  document.body.focus();
  await pressKey("Control+a");
  flushSync();
  expect(page.ws.selected.size).toBe(3);
  await clickOn(body(id), { shift: true });
  await clickOn(body(clicked));
  expect([...page.ws.selected].sort()).toEqual([clicked, live].sort());
  // Two turns of the wheel a moment apart, and one after nothing but a rest,
  // on a plot the selection holds neither before nor after.
  turnWheel(page, id, -120);
  await wait(40);
  await turnWheelToRest(page, id, -120);
  const burst = view.span;
  await wait(Math.max(IDLE_MS, DOUBLE_CLICK_MS) + 150);
  flushSync();
  expect([...page.ws.selected]).toEqual([clicked]);
  await turnWheelToRest(page, id, -120);
  expect(view.span).toBeLessThan(burst);
  back().click();
  flushSync();
  expect(view.span, "Back past the turn after the rest").toBe(burst);
  back().click();
  flushSync();
  expect(
    [view.live, back().disabled],
    "Back past the burst, both turns at once",
  ).toEqual([true, true]);
  // Longer than the fade and the longest the menu's copy is kept, and than the frame rate takes to be read.
  await wait(Math.max(closed + 900, at + 1700) - clock.now());
  flushSync();
  expect(
    document.querySelector("[data-slot$=-menu-content]"),
    "no menu, and no copy of one",
  ).toBeNull();
  expect(
    clock.now() - at,
    "the page’s time is the browser’s",
  ).toBeGreaterThanOrEqual(1600);
  expect(edge(), "the live edge moved on").toBeGreaterThan(start + 1);
  // A busy machine may draw its first frames later than that.
  const said = () =>
    [...document.querySelectorAll(".status-bar .item")].map(
      (el) => el.textContent,
    );
  const fps = () =>
    Number(
      said()
        .map((words) => words.match(/^(\d+) fps$/)?.[1])
        .find(Boolean),
    );
  await expect
    .poll(fps, { message: "frames drawn a second", timeout: 10_000 })
    .toBeGreaterThan(0);
  expect(page.pv(id).geo?.plot, "the plot is drawn").toBeTruthy();
});
