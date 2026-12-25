// What only a browser can tell of the status bar's loss mark: its colours,
// that nothing else in the bar moves as it comes, counts and goes, that it
// stays as wide as the longest it says, and that no item has a hole inside
// what it says. What it reads and when is src/lib/StatusBar.test.ts's.
import { afterAll, expect, it } from "vitest";
import { flushSync } from "svelte";
import fc from "fast-check";
import { mountPage, settle, wait } from "./harness/page.js";
import * as clock from "../src/lib/clock.ts";
import { RECENT_MS } from "../src/lib/loss.svelte.ts";
import { LINK_DOWN } from "../src/lib/words.ts";
import { message, trace } from "./fixtures/hub.js";

let page, hub, bar;
afterAll(() => page.dispose());

const box = (el) => el.getBoundingClientRect();
const mark = () => bar.querySelector(".loss");
const holds = () =>
  hub.text(
    message("memory", { bytes: 5e6, seconds: 20, rate: 1e4, oldest: { 0: 0 } }),
  );
/** The bar's own colour of `value`. */
const colour = (value) => {
  const probe = bar.appendChild(
    Object.assign(document.createElement("i"), { style: `color: ${value}` }),
  );
  const computed = getComputedStyle(probe).color;
  probe.remove();
  return computed;
};
/**
 * Each item but the mark, as where it is and how wide; the Log item, which
 * grows into the bar's free room as it counts, as where it ends.
 */
const others = () =>
  [...bar.querySelectorAll(".item:not(.loss)")].map((el) => {
    const { left, right, width } = box(el);
    return (
      el.matches(".log") ? [el.className, right] : [el.className, left, width]
    ).join(" ");
  });

const step = fc.oneof(
  fc.record({
    t: fc.constant("lose"),
    cause: fc.constantFrom("skipped", "proxy", "hub"),
    n: fc.integer({ min: 1, max: 500_000 }),
  }),
  fc.record({
    t: fc.constant("line"),
    level: fc.constantFrom("error", "warn", "info"),
  }),
  fc.record({ t: fc.constant("behind"), n: fc.integer({ min: 1, max: 5000 }) }),
  fc.record({ t: fc.constantFrom("link", "quiet", "wait") }),
);
/** What the hub does, or the page as time passes. */
const STEPS = {
  lose: ({ cause, n }) => hub.lose("/", "sine", { [cause]: n }),
  line: ({ level }) => hub.line(level, "a line"),
  link: () =>
    hub.session.devices.get("/0").presence === "lost"
      ? hub.linkBack("/0", 3)
      : hub.linkDown("/0"),
  // A snapshot in place of `n` changes, with all it holds.
  behind({ n }) {
    hub.text(message("hub", { id: hub.session.id, seq: hub.seq, behind: n }));
    hub.text(message("routes", { routes: ["/", "/0"] }));
    for (const route of ["/", "/0"]) hub.presence(route, "alive");
    hub.text(
      trace({ name: "sine.sine", stream: "sine", column: "sine", rate: 100 }),
    );
    holds();
  },
  wait: () => wait(700),
  // A minute on, as the losses are told, the page itself not living through its frames.
  quiet: () => hub.loss.tick(clock.now() + RECENT_MS),
};

/** The mark stands after History, in the colour of its state, and is as wide whatever it counts. */
function holdMark(colours, widths) {
  const now = mark(),
    { state } = now.dataset,
    before = now.previousElementSibling;
  expect(before.classList.contains("history")).toBe(true);
  expect(box(now).left).toBe(
    box(before).right + parseFloat(getComputedStyle(bar).columnGap),
  );
  expect([getComputedStyle(now).color, box(now).width]).toEqual([
    colours[state],
    (widths[state] ??= box(now).width),
  ]);
  if (state !== "down") return;
  const longest = Object.assign(document.createElement("span"), {
    textContent: `${LINK_DOWN} 119 min`,
  });
  now.append(longest);
  expect(
    box(longest).width,
    "the longest it says has the room",
  ).toBeLessThanOrEqual(box(now.querySelector(".fit")).width);
  longest.remove();
}

it("moves nothing else as the mark comes, counts and goes, one width in a state and in its colour, with no hole in an item", async () => {
  const settings = [{ name: "gain", channel: "setting", value: 1 }];
  page = await mountPage([["sine.sine"]], "grid", 0, ["sine.sine"], settings, {
    routes: ["/", "/0"],
  });
  hub = page.hub;
  bar = document.querySelector(".status-bar");
  const colours = {
      missing: colour("var(--cursor-a)"),
      down: colour("var(--destructive)"),
    },
    widths = {},
    seen = {};
  holds();
  // The frame rate has been read by then.
  await wait(1200);
  await settle();
  // Where they are, and where while the devices' item says that one is lost.
  const still = { up: others() };
  await fc.assert(
    fc.asyncProperty(
      fc.array(step, { minLength: 8, maxLength: 8 }),
      async (steps) => {
        for (const s of steps) {
          const was = mark()?.dataset.state;
          await STEPS[s.t](s);
          flushSync();
          // Every item's words start where their room does, and what is left of it comes after them.
          for (const fit of bar.querySelectorAll(".fit"))
            expect(box(fit.firstElementChild).left, fit.dataset.room).toBe(
              box(fit).left,
            );
          const state = mark()?.dataset.state,
            change = `${was} to ${state}`;
          expect(others(), `after ${JSON.stringify(s)}`).toEqual(
            (still[state === "down" ? "down" : "up"] ??= others()),
          );
          seen[change] = (seen[change] ?? 0) + 1;
          if (state) holdMark(colours, widths);
        }
      },
    ),
    // Every change below, from a page that has lost nothing.
    {
      examples: [
        [
          ["lose", "lose", "quiet", "lose", "link", "line", "link", "wait"].map(
            (t) => ({ t, cause: "hub", n: 3, level: "warn" }),
          ),
        ],
      ],
    },
  );
  const CHANGES = [
    "undefined to missing",
    "missing to undefined",
    "missing to missing",
    "missing to down",
    "down to down",
    "down to missing",
  ];
  expect(Object.keys(seen)).toEqual(expect.arrayContaining(CHANGES));
  // The page reads the time by itself.
  if (mark()?.dataset.state !== "down") hub.linkDown("/0");
  await wait(700);
  const reads = () => Number(mark().textContent.match(/(\d+) s/)[1]),
    from = reads();
  await wait(2100);
  expect(reads() - from).toBeGreaterThanOrEqual(1);
});
