// What only a browser can tell of device captures on the page: the heading
// over them in the Signals list, where one dragged from it lands, that what
// a plot says of its capture is within the plot, and that its Spectrum view
// is as large as its Time view. What the plots show, ask of the hub and say,
// and what their axes' popovers offer, is src/lib/captures.sim.test.ts's.
import { afterAll, expect, it } from "vitest";
import { page as browser } from "vitest/browser";
import {
  centre,
  clearNotices,
  clickOn,
  drag,
  dropped,
  leafOf,
  mountPage,
  rightClick,
  settle,
  typeInto,
  until,
  wait,
} from "./harness/page.js";
import { fid, keyOf } from "./harness/captures.js";
import { plotIds } from "../src/lib/layout.ts";

/** Where VITE_TL_SHOTS names a folder, relative to this file, the screenshots go there. */
const SHOTS = import.meta.env.VITE_TL_SHOTS;
const shoot = async (name, element) =>
  SHOTS &&
  (await browser.screenshot({ path: `${SHOTS}/${name}.png`, element }));

const FID = keyOf("fid.capture"),
  PHASE = keyOf("phase.capture");
const CAPTURES = [
  {
    rpc: "fid.capture",
    label: { name: "FID", units: "V", x_name: "Time", x_units: "s" },
    shot: fid(),
  },
  { rpc: "phase.capture", label: null, shot: fid() },
];
const box = (el) => el.getBoundingClientRect(),
  one = (selector) => document.querySelector(selector);

/** A page of a time plot and an empty one, on a hub that lists CAPTURES. */
let page, time, id;
afterAll(() => page.dispose());

it("heads captures in the Signals list, takes one dragged to an empty plot alone, and says within the plot how it failed", async () => {
  page = await mountPage(
    [["sine.sin"], []],
    "rows",
    0,
    ["sine.sin", "sine.cos"],
    [],
    { captures: CAPTURES },
  );
  [time, id] = plotIds(page.ws.layout);
  const row = (key) => one(`.palette .chip[data-key="${key}"]`);
  /** The list's rows, each with the heading over it. */
  const listed = () => {
    const rows = [...document.querySelectorAll(".palette .chip[data-key]")];
    return rows.map((r) => [
      r.dataset.key,
      getComputedStyle(r, "::before").content,
    ]);
  };
  expect(listed()).toEqual([
    ["sine.cos", "none"],
    ["sine.sin", "none"],
    [FID, '"Captures"'],
    [PHASE, "none"],
  ]);
  // The heading has room of its own, clear of the signal before.
  const gap = (a, b) => box(row(b)).top - box(row(a)).bottom;
  expect(gap("sine.sin", FID)).toBeGreaterThan(
    gap("sine.cos", "sine.sin") + 12,
  );
  await shoot("list", one(".palette"));
  await typeInto(one(".dock-panel input[type=search]"), "fid");
  await settle();
  expect(listed(), "over the first the search finds").toEqual([
    [FID, '"Captures"'],
  ]);

  // Dragged to the time plot, which stays as it is, and then to the empty one.
  const holds = (plot) => [
    page.ws.plots[plot].kind,
    page.ws.plots[plot].items.map((i) => i.key),
  ];
  const dragTo = async (plot) => {
    await drag(
      centre(row(FID).querySelector(".sig-key")),
      centre(leafOf(plot).querySelector(".plot-body")),
    );
    await dropped();
    await settle();
  };
  await dragTo(time);
  expect([holds(time), holds(id)]).toEqual([
    ["time", ["sine.sin"]],
    ["time", []],
  ]);
  await dragTo(id);
  expect([holds(time), holds(id)]).toEqual([
    ["time", ["sine.sin"]],
    ["capture", [FID]],
  ]);
  // The notice that a time plot takes no capture lies over the plot's axis.
  await clearNotices();

  const trigger = async () => {
    await clickOn(
      leafOf(id).querySelector(".plot-head [data-command=captureNow]"),
    );
    await wait(150);
    await settle();
  };
  await trigger();
  page.hub.captures.failing["fid.capture"] = {
    error: "the device did not start the capture",
  };
  await trigger();
  const state = leafOf(id).querySelector(".capture-state"),
    said = box(state),
    P = page.pv(id).geo.plot;
  expect(state.textContent.trim()).toBe(
    "error: the device did not start the capture",
  );
  expect(getComputedStyle(state).pointerEvents, "it takes no press").toBe(
    "none",
  );
  const failed = getComputedStyle(state.querySelector(".failed .state")).color;
  expect(failed, "it stands out").not.toBe(getComputedStyle(state).color);
  await shoot("state-error", leafOf(id));
  expect(
    [said.left >= P.x, said.right <= P.x + P.w],
    "within the plot across",
  ).toEqual([true, true]);
  expect(
    [said.top >= P.y, said.bottom <= P.y + P.h],
    "and within it up and down",
  ).toEqual([true, true]);
  await trigger();

  const sizes = () =>
    [".plot-head", ".plot-body"].map((part) =>
      JSON.stringify(box(leafOf(id).querySelector(part))),
    );
  const before = sizes();
  await shoot("fid", leafOf(id));
  await rightClick([P.x + P.w / 2, P.y + P.h + 14]);
  expect(
    await until(() => one('[data-slot=popover-content] [aria-label="View"]')),
  ).toBe(true);
  const views = [...document.querySelectorAll('[aria-label="View"] button')];
  await clickOn(views.find((b) => b.textContent.trim() === "Spectrum"));
  await settle(6);
  await shoot("spectrum-x-popover", one("[data-slot=popover-content]"));
  expect(page.pv(id).config().kind).toBe("spectrum");
  expect(sizes()).toEqual(before);
  await shoot("spectrum", leafOf(id));
});
