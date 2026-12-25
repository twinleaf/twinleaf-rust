// The History setting in the status bar's popover (HistorySettings.svelte):
// random runs of limits picked, raised and lowered, of Keep, Drop and Escape
// on the question it asks, on a stand-in hub that holds what its limits
// allow; what its waterline marks; and what the bar's loss mark reads. That
// the bar's items hold still beside them is tests/timeview.test.js's and
// tests/loss.test.js's, as jsdom lays nothing out.
import { createRawSnippet, flushSync, mount, tick, unmount } from "svelte";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import fc from "fast-check";
import Tips from "./Tips.svelte";
import { change, message } from "../../tests/fixtures/hub.js";
import * as clock from "./clock.ts";
import { HISTORY_BUDGETS, HISTORY_SPANS } from "./constants.ts";
import { Hub } from "./hub.svelte.ts";
import { api } from "./protocol.ts";
import StatusBar from "./StatusBar.svelte";
import { bytesText, spanText } from "./units.ts";

/** The limits set, in seconds and bytes; the bytes a second that come in; the seconds since the hub began, and since a plot paused, 0 while none is. */
interface Limits {
  seconds: number;
  bytes: number;
}
interface Held extends Limits {
  rate: number;
  age: number;
  paused: number;
}
let hub: Hub, held: Held, sent: [number, number][], end: () => void;

/** The seconds of live history the hub holds under `limits`, and those before its pause that a paused plot holds. */
const live = ({ seconds, bytes }: Limits) =>
  Math.min(held.age, seconds, bytes / held.rate);
const before = ({ seconds }: Limits) =>
  held.paused ? Math.min(held.age - held.paused, seconds) : 0;
/** Has the hub say what it holds, with `more` of its message. */
function say(more = {}) {
  const { seconds, bytes, rate, paused } = held,
    now = live(held),
    then = before(held);
  hub.text(
    message("memory", {
      seconds: now,
      bytes: now * rate,
      max_age: seconds,
      budget: bytes,
      rate,
      held: paused
        ? { seconds: then, bytes: (paused + then - now) * rate }
        : null,
      ...more,
    }),
  );
  flushSync();
}
const all = (sel: string) => [...document.querySelectorAll<HTMLElement>(sel)],
  one = (sel: string) => all(sel)[0];
const read = (el?: HTMLElement) => el?.textContent!.trim();
const TIME = '[aria-label="Time limit"]',
  LESS = '[aria-label="Less memory"]',
  MORE = '[aria-label="More memory"]',
  BUDGET = '[role=group][aria-label="Memory limit"] span',
  ASK = ".lower-ask",
  KEEP = `${ASK} button:first-child`,
  DROP = `${ASK} button:last-child`,
  POPOVER = ".history-set";
/** Lets what an event began run on: effects, and what the popups do a tick later. */
async function rest() {
  for (let i = 0; i < 3; i++) {
    flushSync();
    await tick();
    await new Promise((done) => setTimeout(done));
  }
}
const press = (el: HTMLElement, type: string) => {
    el.dispatchEvent(new MouseEvent(type, { bubbles: true, button: 0 }));
    return rest();
  },
  click = (el: HTMLElement) => {
    el.click();
    return rest();
  };
const escape = () => {
  document.activeElement!.dispatchEvent(
    new KeyboardEvent("keydown", {
      key: "Escape",
      bubbles: true,
      cancelable: true,
    }),
  );
  return rest();
};
const open = () => click(one(".history"));
/** Picks `to` s from the time limit's list, which marks the limit set. */
async function pick(to: number) {
  await press(one(TIME), "pointerdown");
  expect(all("[role=option][aria-selected=true]").map(read)).toEqual([
    spanText(held.seconds),
  ]);
  await press(
    all("[role=option]").find((o) => read(o) === spanText(to))!,
    "pointerup",
  );
}

beforeEach(() => {
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  Object.assign(Element.prototype, {
    hasPointerCapture: () => false,
    scrollIntoView() {},
  });
  hub = new Hub();
  vi.spyOn(api, "setHistory").mockImplementation(async (seconds, bytes) => {
    sent.push([seconds, bytes]);
    return { seconds, bytes };
  });
  const bar = { hub, hud: { rxKBs: 0, gpu: "", fps: 60 }, onKeys() {} },
    row = () => ({ label: "Show the log", icon: () => {} });
  const children = createRawSnippet(() => ({
    render: () => "<div></div>",
    setup: (target) => {
      const app = mount(StatusBar, { target, props: bar });
      return () => unmount(app);
    },
  }));
  const page = mount(Tips, {
    target: document.body,
    props: { delay: 0, children },
    context: new Map([["commands", { row }]]),
  });
  end = () => void unmount(page);
});
afterEach(() => {
  end();
  hub.close();
  vi.unstubAllGlobals();
  return vi.restoreAllMocks();
});

const acts = fc.array(
  fc.oneof(
    fc.constantFrom(...HISTORY_SPANS),
    fc.constantFrom("less", "more", "Keep", "Drop", "Escape"),
  ),
  { minLength: 1, maxLength: 8 },
);
// Ages that a lower limit falls short of by less than a second, which is not asked about, and by more. A paused plot's budget is ample:
// what one short of memory loses is `dropping`'s (session.sim.test.ts).
const holds = fc.oneof(
  ...[
    { rates: [1600, 5e8 / 3600, 1e6], paused: 0 },
    { rates: [1600], paused: 60 },
  ].map(({ rates, paused }) =>
    fc.record({
      seconds: fc.constantFrom(...HISTORY_SPANS),
      bytes: fc.constantFrom(...HISTORY_BUDGETS),
      rate: fc.constantFrom(...rates),
      age: fc.constantFrom(100, 1800.5, 1802, 3600, 1e5),
      paused: fc.constant(paused),
    }),
  ),
);

it("asks before a lower limit drops history held, and sends each limit set once", async () => {
  const seen: Record<string, number> = {
    set: 0,
    asks: 0,
    "paused plots lose": 0,
    Keep: 0,
    Drop: 0,
    Escape: 0,
    closed: 0,
  };
  await fc.assert(
    fc.asyncProperty(holds, acts, async (start, acts) => {
      held = start;
      say();
      if (!one(POPOVER)) await open();
      if (one(ASK)) await escape();
      // The lower limits it asks about, and the control that asked.
      let asked: (Limits & { from: string }) | null = null;
      for (const act of acts) {
        const { seconds, bytes } = held;
        let set: Limits | null = null;
        sent = [];
        if (act === "Escape" && !asked) {
          await escape();
          await vi.waitFor(
            () =>
              expect(
                one(POPOVER),
                "with nothing asked, Escape closes the popover",
              ).toBeUndefined(),
            { interval: 5 },
          );
          await open();
          seen.closed++;
        } else if (act === "Keep" || act === "Drop" || act === "Escape") {
          if (!asked) continue;
          await (act === "Escape"
            ? escape()
            : click(one(act === "Keep" ? KEEP : DROP)));
          if (act === "Drop")
            set = { seconds: asked.seconds, bytes: asked.bytes };
          else
            expect(
              document.activeElement,
              "kept, focus is back on what asked",
            ).toBe(one(asked.from));
          asked = null;
          seen[act]++;
        } else {
          const to =
            typeof act === "number"
              ? { seconds: act, bytes }
              : {
                  seconds,
                  bytes:
                    HISTORY_BUDGETS[
                      HISTORY_BUDGETS.indexOf(bytes) + (act === "more" ? 1 : -1)
                    ] ?? bytes,
                };
          await (typeof act === "number"
            ? pick(act)
            : click(one(act === "more" ? MORE : LESS)));
          // The limit set picked again, or a step past the last, changes nothing.
          if (to.seconds === seconds && to.bytes === bytes) continue;
          const lost = live(held) - live(to),
            pausedLost = before(held) - before(to);
          asked =
            lost >= 1 || pausedLost >= 1
              ? { ...to, from: act === "less" ? LESS : TIME }
              : null;
          if (!asked) {
            set = to;
            seen.set++;
          } else {
            expect(all(`${ASK} p`).map(read)).toEqual([
              ...(lost > 0
                ? [`This drops the oldest ${spanText(lost)} now held`]
                : []),
              ...(pausedLost > 0
                ? [
                    `Paused plots lose the oldest ${spanText(pausedLost)} they show`,
                  ]
                : []),
            ]);
            expect(read(one(DROP))).toBe(
              `Drop ${spanText(Math.max(lost, pausedLost))}`,
            );
            seen.asks++;
            if (pausedLost > 0) seen["paused plots lose"]++;
          }
        }
        expect(
          sent,
          "a limit is sent once, as it is set, and none while it asks or once kept",
        ).toEqual(set ? [[set.seconds, set.bytes]] : []);
        held = { ...held, ...set };
        say();
        expect(
          [read(one(TIME)), read(one(BUDGET)), !!one(ASK)],
          "the limits set show, and a question while it asks one",
        ).toEqual([spanText(held.seconds), bytesText(held.bytes), !!asked]);
        if (asked)
          expect(
            [document.activeElement, read(one(KEEP))],
            "Keep, which names the limit set, has focus",
          ).toEqual([
            one(KEEP),
            `Keep ${read(one(asked.from === LESS ? BUDGET : TIME))}`,
          ]);
      }
    }),
    {
      numRuns: fc.readConfigureGlobal().numRuns! / 5,
      examples: [
        [
          { seconds: 3600, bytes: 5e8, rate: 5e8 / 3600, age: 1e5, paused: 0 },
          [
            1800,
            "Keep",
            "less",
            "Escape",
            "less",
            "Drop",
            600,
            "Drop",
            "Escape",
          ],
        ],
        [
          { seconds: 3600, bytes: 1e9, rate: 1600, age: 1e5, paused: 60 },
          [1800, "Drop", 14400],
        ],
        [
          { seconds: 3600, bytes: 1e9, rate: 1600, age: 1800.5, paused: 0 },
          [1800],
        ],
      ],
    },
  );
  expect(
    Object.values(seen).every((n) => n > 0),
    JSON.stringify(seen),
  ).toBe(true);
}, 60_000);

// 760 MB an hour, within 1 GB: where the time limit fills the bar, and where a full paused history beside the live one does, in % along it.
it.each([
  [
    "time first, with room",
    3600,
    { steady: 380e6, need: 760e6, keeps: 3600, memory_binds: false },
    [38, 38],
    false,
    "A paused plot keeps its full 60 min",
    "380.0 MB of 1.00 GB. The time limit fills ~380 MB, and ~760 MB with a paused plot",
  ],
  [
    "time first, without room",
    3600,
    {
      steady: 760e6,
      need: 1.52e9,
      keeps: (240 / 760) * 3600,
      memory_binds: false,
    },
    [76, 24],
    true,
    "A paused plot keeps its full 60 min for ~19 min, then loses its oldest. All of it needs ~1.5 GB",
    "760.0 MB of 1.00 GB. The time limit fills ~760 MB, and ~1.5 GB with a paused plot, past the limit",
  ],
  [
    "memory first",
    14400,
    { steady: 3.04e9, need: 6.08e9, keeps: 0, memory_binds: true },
    null,
    false,
    "A paused plot loses its oldest at once. Its full 4 h needs ~6.1 GB",
    "1.00 GB of 1.00 GB",
  ],
] as const)(
  "marks on the waterline what fills the memory limit, %s, whatever the hub notes that it holds",
  async (_, seconds, paused, band, past, keeps, value) => {
    const bytes = Math.min(paused.steady, 1e9);
    held = { seconds, bytes: 1e9, rate: bytes / 3600, age: 3600, paused: 0 };
    say({ paused, bytes });
    await open();
    expect(one("[role=meter]").getAttribute("aria-valuetext")).toBe(value);
    for (let s = 0; s < 6; s++) {
      say({
        paused,
        bytes: bytes * (1 - s / 10),
        held: { bytes: (s * 760e6) / 3600, seconds: 3600 },
      });
      const at = (sel: string) => one(`.waterline ${sel}`)?.style;
      expect(
        [at(".tick")?.left, at(".paused")?.left, at(".paused")?.width].map(
          (v) => v && Math.round(parseFloat(v)),
        ),
      ).toEqual(band ? [band[0], ...band] : [undefined, undefined, undefined]);
      expect([!!one(".past-end"), read(one(".paused-keeps"))]).toEqual([
        past,
        keeps,
      ]);
    }
    expect(read(one(".water-notes"))).toContain(
      "Paused plots hold ~1.1 MB more",
    );
    // A lower limit that the live history fits in, and a paused plot's beside it does not.
    if (!band || past) return;
    say({ paused, bytes, held: { bytes, seconds: 3600 } });
    await click(one(LESS));
    expect(all(`${ASK} p`).map(read)).toEqual([
      "Paused plots lose the oldest 41 min they show",
    ]);
  },
);

it("marks what is missing of the last minute and its largest cause, or the link longest down, and opens the log on losses", async () => {
  const time = clock.virtual(),
    mark = () => one(".loss");
  const device = (route: string, name: string, presence: string) =>
    hub.text(
      change("device", hub.seq + 1, { route, name, serial: null, presence }),
    );
  /**
   * Has the hub say the losses of the device at `route`: its link's drops
   * and `seconds` down, and the samples of its 100 Hz stream `skipped`, and
   * dropped by the proxy and by the hub. It says so in a change, unless
   * `said` is a snapshot's message.
   */
  function lost(
    route: string,
    times: number,
    seconds: number,
    samples: number[] = [],
    said = change("loss", hub.seq + 1, {}),
  ) {
    const [skipped = 0, proxy = 0, dropped = 0] = samples;
    const streams = {
      sine: { rate: 100, skipped, link: 0, proxy, hub: dropped },
    };
    hub.text({ ...said, route, link: { times, seconds }, streams });
  }
  /** Lets `ms` pass; then what the mark says, with its state and its icon, and its tooltip, the time of day out of it. */
  const reads = async (ms = 0) => {
    time.advance(ms);
    hub.loss.tick(clock.now());
    flushSync();
    mark()?.dispatchEvent(new MouseEvent("pointermove", { bubbles: true }));
    await rest();
    if (!mark()) return undefined;
    const icon = [...mark().querySelector("svg")!.classList].find(
      (c) => c.startsWith("lucide-") && c !== "lucide-icon",
    )!;
    const says = read(mark())!.replace(/\s+/g, " "),
      tip = read(one("[data-slot=tooltip-content]"))!;
    return [
      mark().dataset.state,
      icon.slice(7),
      says,
      tip.replace(/\d\d:\d\d/, "then"),
    ];
  };
  const MISSING = ["missing", "triangle-exclamation-point"],
    DOWN = ["down", "unplug"];
  hub.text(message("hub", { id: "a", seq: 0 }));
  hub.text(change("routes", 1, { mounts: null, routes: ["/", "/0"] }));
  device("/", "VMR 0412", "alive");
  device("/0", "OMG 0077", "alive");
  lost("/", 3, 40, [100, 5, 7], message("loss"));
  expect(
    await reads(),
    "what the hub lost before the page heard it is not the page’s",
  ).toBeUndefined();
  // 312 of 100 samples a second are 3.12 s of the minute, and 2100 more 21 s.
  lost("/", 3, 40, [412, 5, 7]);
  const loss = { cause: "skipped", stream: "sine", samples: 312 };
  hub.text(
    change("log-proxy", hub.seq + 1, {
      n: 1,
      level: "warn",
      part: "hub",
      route: "/",
      text: "",
      loss,
    }),
  );
  expect(await reads()).toEqual([
    ...MISSING,
    "5% missing · skipped",
    "Since then: 312 samples skipped. Click for the log",
  ]);
  lost("/", 3, 40, [412, 2005, 107]);
  const both = [
    ...MISSING,
    "40% missing · dropped",
    "Since then: hub dropped 2.1 k · 312 samples skipped. Click for the log",
  ];
  expect(await reads()).toEqual(both);
  expect(await reads(59_000)).toEqual(both);
  expect(await reads(1000), "a minute on the mark is gone").toBeUndefined();
  expect(read(one(".log .num")), "and what the log has unseen is not").toBe(
    "1",
  );
  device("/0", "OMG 0077", "lost");
  const counted = "hub dropped 2.1 k · 312 samples skipped";
  const omg = `The link to OMG 0077 (/0) is down. Since then: ${counted}. Click for the log`;
  expect(await reads(1000)).toEqual([...DOWN, "link down 1 s", omg]);
  device("/", "VMR 0412", "lost");
  expect(await reads(2000), "the one longest down").toEqual([
    ...DOWN,
    "link down 3 s",
    omg,
  ]);
  device("/0", "OMG 0077", "alive");
  lost("/0", 1, 3);
  const vmr = `The link to VMR 0412 is down. Since then: link dropped 1×, 3 s · ${counted}. Click for the log`;
  expect(await reads()).toEqual([...DOWN, "link down 2 s", vmr]);
  device("/", "VMR 0412", "alive");
  expect((await reads())!.slice(0, 3)).toEqual([
    ...MISSING,
    "5% missing · link",
  ]);
  // 2048 changes the page fell behind are 33 s of the minute, on top of the link's 3.
  hub.text(message("hub", { id: "a", seq: 0, behind: 2048 }));
  const page = `Since then: link dropped 1×, 3 s · ${counted} · page behind 1×. Click for the log`;
  expect(await reads()).toEqual([...MISSING, "60% missing · page", page]);
  await click(mark());
  expect([hub.log.open, hub.log.lossOnly]).toEqual([true, true]);
  time.end();
});
