// What the page asks of the hub and of the browser's storage as a whole:
// what it keeps for the next time it is opened, the count a plot's menu
// shows, and nothing once it is taken down.
import { afterEach, expect, it, vi } from "vitest";
import fc from "fast-check";
import { message, reply } from "../../tests/fixtures/hub.js";
import { feed } from "../../tests/harness/hub.js";
import * as clock from "./clock.ts";
import { presets } from "./layout.ts";
import { api } from "./protocol.ts";
import { loadTabs, makeTab, newPlot } from "./tabs.ts";
import {
  all,
  click,
  frames,
  gone,
  key,
  menuOf,
  one,
  whole,
} from "../../tests/harness/whole.ts";
import type { Whole } from "../../tests/harness/whole.ts";

const SIGNALS = ["sine.sine", "aux.triangle"];
let w: Whole;
afterEach(() => w.end());
const open = async () => {
  const plots = SIGNALS.map((key) => newPlot("time", "overlay", [key]));
  w = await whole(
    [
      makeTab("A", {
        plots: Object.fromEntries(plots.map((p) => [p.id, p])),
        layout: presets.columns(plots.map((p) => p.id)),
      }),
    ],
    SIGNALS,
  );
  return plots.map((p) => p.id);
};
const body = (id: string) => one("canvas", w.leaf(id))!;
const wheel = (id: string, deltaY: number) =>
  body(id).dispatchEvent(
    new WheelEvent("wheel", {
      bubbles: true,
      cancelable: true,
      deltaY,
      clientX: 200,
      clientY: 200,
    }),
  );
const row = (words: string) =>
  all("[role=menu][data-state=open] [role=menuitem]").find((r) =>
    r.textContent!.trim().startsWith(words),
  );

it("cursors placed on a plot are on it when the page is opened again, but the time X cursors once the hub no longer holds what the plot showed", async () => {
  const [a, b] = await open();
  for (const words of ["Add X cursors", "Add Y cursors"]) {
    await menuOf(body(a), { clientX: 200, clientY: 200 });
    await click(row(words)!);
    await frames(6);
  }
  const placed = w.ws.plots[a].cursors!;
  expect([
    placed.x!.a,
    placed.x!.b,
    placed.y!.time!.shared.a,
    placed.y!.time!.shared.b,
  ]).toEqual(Array(4).fill(expect.any(Number)));
  w.time.advance(1000);
  const saved = localStorage.getItem("tl-plot-tabs-v2")!;
  for (const oldest of [0, 15]) {
    w.end();
    w = await whole(loadTabs({ getItem: () => saved }), SIGNALS);
    feed(w.hub, 30);
    w.hub.text(message("memory", { oldest: { 0: oldest, 1: oldest } }));
    await frames(2);
    expect(
      [w.ws.plots[a].cursors, w.ws.plots[b].cursors],
      `the hub holds from ${oldest} s`,
    ).toEqual([oldest ? { y: placed.y } : placed, undefined]);
  }
});

it("the count a plot’s menu shows for a copy is, once every count is back, that of the window shown now, whatever order they came back in; and none is asked for with the menu closed", async () => {
  const [id] = await open(),
    pending: (() => void)[] = [],
    met = new Set<boolean>();
  // One row a millisecond, so each window has a count of its own.
  w.rows.mockImplementation(
    ({ t0, t1 }) =>
      new Promise((done) =>
        pending.push(() =>
          done(
            reply("rows-past-limit", {
              count: Math.round((t1 - t0) * 1000),
              oldest: t0 - 1,
            }),
          ),
        ),
      ),
  );
  const answer = async (k: number) => {
    pending.splice(k % pending.length, 1)[0]?.();
    return await frames();
  };
  const PLAY = {
    open: () => menuOf(body(id), { clientX: 200, clientY: 200 }),
    close: () => key("Escape"),
    in: async () => void wheel(id, -120),
    out: async () => void wheel(id, 120),
    rest: async () => w.time.advance(250),
  };
  /** Closes the menu, if one is open, and lets it go. */
  const shut = async () => {
    if (one("[role=menu][data-state=open]")) await key("Escape");
    await gone("[role=menu]");
  };
  await key("Space");
  const step = fc.oneof(
    fc.constantFrom(...(Object.keys(PLAY) as (keyof typeof PLAY)[])),
    fc.nat(9),
  );
  await fc.assert(
    fc.asyncProperty(
      fc.array(step, { minLength: 1, maxLength: 12 }),
      fc.boolean(),
      async (steps, last) => {
        for (const s of last ? steps : [...steps, "open" as const]) {
          const closed = s !== "open" && !one("[role=menu]"),
            was = w.rows.mock.calls.length;
          await (typeof s === "number" ? answer(s) : PLAY[s]());
          await frames();
          if (closed) expect(w.rows.mock.calls.length).toBe(was);
        }
        // A zoom eases over the frames, then the view rests, which an open menu counts after.
        await frames(36);
        w.time.advance(250);
        while (pending.length) await answer(steps.length);
        const shown =
            row("Copy data")?.querySelector(".menu-value")?.textContent,
          asked = w.rows.mock.calls.length;
        met.add(!!shown);
        await shut();
        if (!shown) return;
        await PLAY.open();
        const { t0, t1 } = w.rows.mock.lastCall![0];
        expect([w.rows.mock.calls.length, shown.trim()]).toEqual([
          asked + 1,
          `${Math.round((t1 - t0) * 1000).toLocaleString()} rows`,
        ]);
        await shut();
        while (pending.length) await answer(0);
      },
    ),
    // Three counts asked for, and the first the last to come back; and a zoom with the menu closed again.
    {
      numRuns: 12,
      endOnFailure: true,
      examples: [
        [["open", "in", "rest", "in", "rest"], true],
        [["open", "close", "in", "rest", "rest"], true],
      ],
    },
  );
  expect(met.size).toBe(2);
});

it("a page taken down asks the hub for no more windows, one its paused plot waits to read among them", async () => {
  const [id] = await open(),
    read = vi.mocked(api.window),
    lost: (() => void)[] = [];
  read.mockImplementation(
    () => new Promise((_, no) => lost.push(() => no(new Error("gone")))),
  );
  await key("Space");
  await frames(2);
  // Two moves in one frame: the second's read waits its turn, until the first's comes back.
  const { session } = w.hub,
    v = w.views.of(id);
  for (const by of [1, 2]) v.show(10 + by, 14 + by, clock.now());
  expect(session.reads.get(id)?.detail.waiting).toBeTruthy();
  w.close();
  const was = read.mock.calls.length;
  lost.forEach((fail) => fail());
  await frames(20);
  expect(read.mock.calls.length).toBe(was);
});
