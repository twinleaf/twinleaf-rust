// Device properties in the command palette, on the whole page over two
// devices: a fragment typed finds a property, Space or Tab locks it, and
// Enter reads, writes or runs it, as the edit bar under the Properties
// panels does (which key does what is palette.test.js's; that each command's
// row runs it, controls.sim.test.ts's); and the rows that hide a dock.
import { flushSync } from "svelte";
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { outcome, reply } from "../../tests/fixtures/hub.js";
import { SHOWN } from "./palette.ts";
import { makeTab } from "./tabs.ts";
import {
  all,
  click,
  frames,
  gone,
  key,
  one,
  strike,
  type,
  whole,
} from "../../tests/harness/whole.ts";
import type { Whole } from "../../tests/harness/whole.ts";

const ROUTES = ["/0", "/1"],
  FILL = SHOWN + 5;
let w: Whole,
  reads: string[] = [];
beforeAll(async () => {
  w = await whole(
    [makeTab("A")],
    ["sine.sine"],
    [
      { name: "gain", channel: "setting", type: "u8", value: 5 },
      { name: "offset", channel: "setting", value: [2, 3] },
      { name: "enable", channel: "setting", type: "bool", value: true },
      { name: "temp", channel: "report", access: ["read"], value: 20 },
      { name: "reboot", channel: "action", type: null, access: [] },
      ...Array.from({ length: FILL }, (_, i) => ({
        name: `fill.n${i}`,
        channel: "diagnostic",
        access: ["read"],
        value: i,
      })),
    ],
    ROUTES,
  );
  w.hub.read = async (route: string, names: string[]) => {
    reads.push(`${names} ${route}`);
    return reply("read", {
      values: Object.fromEntries(
        names.map((n) => [
          n,
          outcome("ok", { route, value: n === "enable" ? false : 42 }),
        ]),
      ),
    });
  };
});
afterAll(() => w.end());
beforeEach(() => {
  vi.spyOn(w.hub, "call").mockClear();
  reads = [];
});

const text = (el: Element | null | undefined) =>
  el ? el.textContent!.replace(/\s+/g, " ").trim() : null;
const field = () => one<HTMLInputElement>("[data-slot=command-input]");
const closed = () => gone("[data-slot=dialog-overlay]");
/** What the palette shows, and what the devices were asked: the property locked, the field, the row highlighted, the rows of a property locked, why its value is not taken, what was read; and whether it is open. */
const look = () => ({
  open: !!one("[data-slot=dialog-content][data-state=open]"),
  chip: text(one(".pal-chip")),
  field: field()?.value,
  at: one("[data-slot=command-item][data-selected]")?.dataset.property,
  rows: one(".pal-chip") ? all("[data-slot=command-item]").map(text) : [],
  why: text(one(".pal-problem")),
  read: text(one(".pal-read")),
  calls: vi
    .mocked(w.hub.call)
    .mock.calls.map(([name, value, routes]) => `${name} ${value} ${routes}`),
  reads,
});
const notice = () => text(one("[data-sonner-toast]:not([data-removed=true])"));

it("a write from the palette says what one from the edit bar does, in its notice, whose Revert puts the value back, and in why it takes no other", async () => {
  const bar = async (value: string) => {
    type(
      one<HTMLInputElement>('input[aria-label="New value of gain"]')!,
      value,
    );
    return await frames();
  };
  await key("Control+k");
  for (const k of ["g", "a", "i", "n", "Tab", "3", "0", "0"]) await key(k);
  const why = look().why;
  for (const k of ["Backspace", "Backspace", "Backspace", "1", "2", "Enter"])
    await key(k);
  await closed();
  const said = notice()!;
  expect(said).toContain("Set gain to 12 (was 5) · 2 devices");
  const revert = () =>
    click(all("[data-sonner-toast] button").find((b) => text(b) === "Revert")!);
  await revert();
  expect(look().calls).toEqual(["gain 12 /0,/1", "gain 5 /0,/1"]);
  await click(
    all("tr[id^=prop-]").find((tr) => tr.textContent!.includes("gain"))!
      .lastElementChild!,
  );
  await bar("300");
  expect(text(one(".write-bar .why"))).toBe(why);
  await bar("12");
  await click(
    all(".write-bar button").find((b) => text(b) === "Write to 2 devices")!,
  );
  expect(notice()).toBe(said);
  await revert();
});

/** Runs of keys in the palette as it opens, a word typed a letter at a time, each with what `look` shows after it. */
const STORIES: Record<
  string,
  [keys: string, seen: Partial<ReturnType<typeof look>>][]
> = {
  "Tab locks the property found; Enter with nothing typed reads it afresh from the checked devices, and with a value typed, which hides what was read, writes it to them and closes":
    [
      ["gai", { at: "gain", chip: null, field: "gai" }],
      [
        "Tab",
        {
          chip: "gain",
          field: "",
          rows: ["Read from 2 devices5"],
          read: null,
          reads: [],
        },
      ],
      [
        "Enter",
        {
          chip: "gain",
          read: "gain = 42 · 2 devices · Enter closes",
          reads: ["gain /0", "gain /1"],
        },
      ],
      [
        "12",
        { read: null, rows: ["Write to 2 devices5"], why: null, calls: [] },
      ],
      ["Enter", { open: false, calls: ["gain 12 /0,/1"] }],
    ],
  "a value the property does not take says why and is not written; Backspace empties the field, then unlocks the property":
    [
      ["gain", {}],
      ["Space", { chip: "gain" }],
      ["300", { why: "300 is out of range: u8 takes 0 to 255" }],
      ["Enter", { open: true, calls: [] }],
      ["Backspace", { field: "30" }],
      ["Backspace", {}],
      ["Backspace", { field: "", chip: "gain" }],
      ["Backspace", { chip: null, field: "gain", at: "gain" }],
    ],
  "Enter reads a read-only property highlighted, and closes once it is read": [
    ["temp", { at: "temp" }],
    [
      "Enter",
      {
        open: true,
        read: "temp = 42 · 2 devices · Enter closes",
        reads: ["temp /0", "temp /1"],
      },
    ],
    ["Enter", { open: false, calls: [] }],
  ],
  "and a switch, which offers On and Off once Space turns to a value": [
    ["enable", {}],
    [
      "Enter",
      {
        chip: "enable",
        read: "enable = false · 2 devices · Enter closes",
        rows: ["Read from 2 devicestrue"],
      },
    ],
    ["Space", { read: null, rows: ["On2 devices", "Off2 devices"], calls: [] }],
  ],
  "and takes the one picked": [
    ["enable", {}],
    ["Tab", { rows: ["On2 devices", "Off2 devices"] }],
    ["ArrowDown", {}],
    ["Enter", { open: false, calls: ["enable false /0,/1"] }],
  ],
  "an action runs only once locked": [
    ["reboot", {}],
    ["Enter", { chip: "reboot", calls: [] }],
    ["Enter", { open: false, calls: ["reboot  /0,/1"] }],
  ],
};
it.each(Object.entries(STORIES))("%s", async (_, story) => {
  await key("Control+k");
  expect(document.activeElement?.className).toBe(field()?.className);
  for (const [keys, seen] of story) {
    for (const k of /^[a-z0-9]+$/.test(keys) ? keys : [keys]) {
      strike(k);
      flushSync();
    }
    await frames(4);
    expect(look(), keys).toMatchObject(seen);
  }
  if (one(".pal-chip")) {
    await key("Escape");
    await key("Escape");
  }
  await key("Escape");
  await closed();
});

it("it marks ≠ where the devices differ, and draws only the best matches", async () => {
  await key("Control+k");
  type(field()!, "offs");
  await frames(2);
  expect(text(one("[data-property=offset] .pal-value"))).toBe("≠");
  type(field()!, "fill");
  await frames(2);
  expect([
    all("[data-property]").length,
    text(one("[data-slot=dialog-content]")),
  ]).toEqual([
    SHOWN,
    expect.stringContaining(`Properties · best ${SHOWN} of ${FILL}`),
  ]);
  type(field()!, "filln1");
  await frames(4);
  // The first of them: as early and as tight as fill.n10, and shorter.
  expect([
    look().at,
    all("[data-property]").every((el) =>
      el.dataset.property!.startsWith("fill.n1"),
    ),
  ]).toEqual(["fill.n1", true]);
  await key("Escape");
  await closed();
});

it("its rows hide and show the dock they name, and no other", async () => {
  for (const [words, right] of [
    ["Hide the right dock", false],
    ["Show the right dock", true],
  ] as const) {
    await key("Control+k");
    await click(
      all("[data-slot=command-item]").find((row) => text(row) === words)!,
    );
    await closed();
    expect(
      [w.page.docks.shown("left"), w.page.docks.shown("right")],
      words,
    ).toEqual([true, right]);
  }
});
