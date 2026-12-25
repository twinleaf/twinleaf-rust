// The log drawer over a page's Log and its hub's devices. Which rows a
// filter shows is log.svelte.test.js's, what a click picks pick.test.js's,
// and following a scrolled list tests/log.test.js's.
import { flushSync, tick } from "svelte";
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { change, message } from "../../tests/fixtures/hub.js";
import { alone, gone, press, settle, text } from "./alone.ts";
import LogDrawer from "./LogDrawer.svelte";
import { LEVELS, shows } from "./log.svelte.ts";
import { pickBy } from "./pick.ts";
import { timeAxis } from "./plot.ts";
import { toast } from "./toast.svelte.ts";
import * as words from "./words.ts";
import type { Filter, Row } from "./log.svelte.ts";
import type { Mods } from "./pick.ts";

const NAMES: Record<string, string> = {
  "/": "VMR 0412",
  "/0": "OMG 0077 (/0)",
};
const named = (route: string) => NAMES[route];
const clockText = timeAxis("unix");
const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const one = (selector: string) =>
  document.querySelector<HTMLElement>(selector)!;
const rows = () => all(".log-row");
/** A row's level, source, message and count. */
const cells = (row: Element) =>
  [".lv", ".src", ".msg", ".n"].map((part) => text(row.querySelector(part)));
/** Everything the list holds: rows by their message, dividers marked, or why it holds none. */
const listed = () =>
  all(".log-list > *").map((el) =>
    el.matches(".log-row")
      ? cells(el)[2]
      : `${el.matches(".log-cut") ? "— " : ""}${text(el)}`,
  );
/** Presses key `key` in the list, `mods` held. */
const strike = (key: string, mods: KeyboardEventInit = {}) => {
  one(".log-list").dispatchEvent(
    new KeyboardEvent("keydown", {
      key,
      bubbles: true,
      cancelable: true,
      ...mods,
    }),
  );
  return flushSync();
};
const level = (name: string) => one(`.log-bar [data-level=${name}]`);

afterEach(() => {
  gone();
  return vi.restoreAllMocks();
});
/** The drawer over devices VMR 0412 at the root and OMG 0077 at /0. */
function open() {
  const made = alone(),
    { hub, page } = made;
  let n = 0;
  hub.text(change("routes", 1, { mounts: null, routes: ["/0", "/"] }));
  ["VMR 0412", "OMG 0077"].forEach((name, i) =>
    hub.text(
      change("device", 2 + i, {
        route: ["/", "/0"][i],
        name,
        serial: null,
        presence: "alive",
      }),
    ),
  );
  hub.log.show();
  made.show(LogDrawer, { log: hub.log, session: hub.session });
  /** The hub's next line: a device's own, or one its part `part` says. */
  const line = (
    level: string,
    text: string,
    {
      route = "/",
      part = null,
      time = 1,
      loss,
    }: {
      route?: string | null;
      part?: string | null;
      time?: number | null;
      loss?: object;
    } = {},
  ) =>
    hub.log.take(
      message(part ? "log-proxy" : "log-device", {
        n: ++n,
        wall: 1000 + n,
        time,
        level,
        route,
        text,
        ...(part && { part }),
        ...(loss && { loss }),
      }),
      false,
    );
  const copied: string[] = [];
  vi.stubGlobal("navigator", {
    ...navigator,
    clipboard: { writeText: async (text: string) => void copied.push(text) },
  });
  const run = vi.spyOn(page.plots.commands, "run").mockReturnValue(true);
  return Object.assign(made, { log: hub.log, line, copied, run });
}
/** The sources the select offers, headings marked, and the one named `to` picked, or every source where it offers none of that name. */
async function sources(to: string) {
  press(one(".log-source"));
  await settle();
  const options = all(
    "[data-slot=select-content][data-state=open] :is([role=option], [data-slot=select-label])",
  );
  press(options.find((o) => text(o) === to) ?? options[0]);
  await settle();
  return options.map((o) =>
    o.matches("[role=option]") ? text(o) : `# ${text(o)}`,
  );
}

describe("the log drawer", () => {
  it("writes each line in the page’s words, lines in a row that say the same as one, an outage as a divider after its drop, and names their sources, each under its heading", async () => {
    const w = open();
    expect(text(one(".props-empty"))).toBe("No lines yet");
    w.line("info", "hosted", { part: "server", route: null });
    for (let i = 0; i < 3; i++) w.line("info", "field lock acquired");
    w.line("error", "", {
      part: "hub",
      route: "/0",
      loss: { cause: "link", seconds: null },
    });
    w.line("info", "Opening", { part: "link", route: null });
    await tick();
    expect(rows().map(cells)).toEqual([
      ["INFO", "server", "hosted", ""],
      ["INFO", "VMR 0412", "field lock acquired", "×3"],
      ["ERROR", "hub", "OMG 0077 (/0): link down", ""],
      ["INFO", "link", "Opening", ""],
    ]);
    expect(
      rows().map((r) => [
        r.querySelector<HTMLElement>(".src")!.title,
        r.querySelector<HTMLElement>(".msg")!.title,
      ]),
    ).toEqual(rows().map((r) => cells(r).slice(1, 3)));
    expect(listed()[3]).toBe("— link to OMG 0077 (/0) down");
    w.line("info", "", {
      part: "hub",
      route: "/0",
      loss: { cause: "link", seconds: 11 },
    });
    w.line("warn", "", {
      part: "hub",
      loss: { cause: "hub", stream: "sine", samples: 1400 },
    });
    await tick();
    expect(listed().slice(2)).toEqual([
      "OMG 0077 (/0): link down",
      "— link to OMG 0077 (/0) down 11.0 s",
      "Opening",
      "OMG 0077 (/0): link back after 11.0 s",
      "VMR 0412: hub dropped 1.4 k samples of sine",
    ]);
    expect(await sources("OMG 0077 (/0)")).toEqual([
      "All sources",
      "# Devices",
      "VMR 0412",
      "OMG 0077 (/0)",
      "# Proxy",
      "hub",
      "link",
      "server",
    ]);
    press(level("error"));
    expect(
      [listed(), text(one(".log-source"))],
      "the divider stays with the lines of its device, its own row hidden",
    ).toEqual([
      [
        "— link to OMG 0077 (/0) down 11.0 s",
        "OMG 0077 (/0): link back after 11.0 s",
      ],
      "OMG 0077 (/0)",
    ]);
    await sources("server");
    expect(listed()).toEqual(["hosted"]);
    press(one("[data-filter=loss]"));
    expect(listed()).toEqual(["No data has been lost"]);
  });

  it("puts X1 at a row’s moment by its button, and by Enter on the row the arrows are on, or says why it cannot", async () => {
    const w = open(),
      warning = vi.spyOn(toast, "warning");
    w.line("warn", "in view", { time: 14.5 });
    w.line("info", "of no device", { part: "server", route: null, time: null });
    await tick();
    const go = all(".go") as HTMLButtonElement[];
    expect(
      go.map((b) => [b.disabled, b.title, b.getAttribute("aria-label")]),
    ).toEqual([
      [false, "Show on plots", "Show on plots"],
      [true, "No samples of this device had arrived", "Show on plots"],
    ]);
    press(go[0]);
    expect(all("[aria-selected=true]"), "the button picks no line").toEqual([]);
    strike("Enter");
    strike("Home");
    strike("Enter");
    const asked = ["x1At", { from: "button", how: { t: 14.5 } }];
    expect(w.run.mock.calls).toEqual([asked, asked]);
    w.run.mockReturnValue(false);
    strike("Enter");
    strike("End");
    strike("Enter");
    expect(warning.mock.calls).toEqual([
      [words.NO_TIME_PLOT],
      [words.NO_MOMENT],
    ]);
    press(one(".dock-button"));
    expect(w.run).toHaveBeenLastCalledWith("showLog", { from: "button" });
  });

  /** A line comes, a control is pressed, set or typed in, or a row pressed, dragged from or moved to by a key. */
  type Act = {
    line?: readonly [string, string, string | null, string | null];
    lose?: string;
    link?: number;
    level?: string;
    loss?: true;
    source?: string;
    query?: string;
    follow?: true;
    click?: number;
    drag?: readonly [number, number, boolean];
    key?: string;
    mods?: Mods;
    copy?: boolean;
  };
  const mods = fc.constantFrom<Mods[]>(
    {},
    { shiftKey: true },
    { shiftKey: true },
    { ctrlKey: true },
    { metaKey: true },
  );
  const act: fc.Arbitrary<Act> = fc.oneof(
    {
      weight: 4,
      arbitrary: fc.record({
        line: fc.tuple(
          fc.constantFrom<string[]>(...LEVELS),
          fc.constantFrom("lock lost", "lock back"),
          fc.constantFrom("/", "/0"),
          fc.constantFrom(null, null, "hub", "link"),
        ),
      }),
    },
    fc.record({ lose: fc.constantFrom("/", "/0") }),
    fc.record({ link: fc.constantFrom(0, 2) }),
    {
      weight: 2,
      arbitrary: fc.record({ level: fc.constantFrom<string[]>(...LEVELS) }),
    },
    fc.record({ loss: fc.constant(true as const) }),
    fc.record({ source: fc.constantFrom("", "/", "/0", "part:hub") }),
    fc.record({
      query: fc.constantFrom("", "", "LOCK  omg", "warn", "no such words"),
    }),
    fc.record({ follow: fc.constant(true as const) }),
    { weight: 5, arbitrary: fc.record({ click: fc.nat(20), mods }) },
    {
      weight: 2,
      arbitrary: fc.record({
        drag: fc.tuple(fc.nat(20), fc.nat(20), fc.boolean()),
      }),
    },
    {
      weight: 4,
      arbitrary: fc.record({
        key: fc.constantFrom(
          "ArrowUp",
          "ArrowDown",
          "PageUp",
          "PageDown",
          "Home",
          "End",
        ),
        mods: fc.constantFrom<Mods[]>({}, { shiftKey: true }),
      }),
    },
    fc.record({
      key: fc.constantFrom("a", "c"),
      mods: fc.constant({ ctrlKey: true }),
    }),
    fc.record({ key: fc.constant("Escape") }),
    fc.record({ copy: fc.constant(true) }),
  );

  /** Lines picked out of the list's order, one of them hidden, and copied; then every line shown picked, and the one hidden shown. */
  const HIDDEN: Act[] = [
    ...["error", "warn", "info", "warn"].map((level): Act => ({
      line: [level, "lock lost", "/", null],
    })),
    { click: 3 },
    ...[0, 1].map((click): Act => ({ click, mods: { ctrlKey: true } })),
    { level: "error" },
    { copy: true },
    { key: "a", mods: { ctrlKey: true } },
    { level: "error" },
  ];
  /** A link's drop picked with the line before it, and copied while its level is hidden and its divider alone shows. */
  const DIVIDER: Act[] = [
    { lose: "/" },
    { link: 0 },
    { click: 0 },
    { click: 1, mods: { shiftKey: true } },
    { level: "error" },
    { copy: true },
  ];

  it("shows the rows its controls say, counts what it holds and what came since it was followed, and picks and copies its lines as a sheet’s rows, whatever comes meanwhile", async () => {
    const seen = { picked: 0, hidden: 0, empty: 0, since: 0, copied: 0 };
    await fc.assert(
      fc.asyncProperty(
        fc.array(act, { minLength: 10, maxLength: 60, size: "max" }),
        async (acts) => {
          const w = open(),
            { log } = w,
            success = vi.spyOn(toast, "success");
          const filter: Filter = {
            levels: { error: true, warn: true, info: true, debug: false },
            lossOnly: false,
            source: "",
            query: "",
          };
          const nameOf = (source: string) =>
            source.startsWith("part:")
              ? source.slice(5)
              : (NAMES[source] ?? "All sources");
          const said = (row: Row) =>
            `${words.LEVEL_NAMES[row.level]} ${words.logSource(row, named)} ${words.logMessage(row, named)}`;
          const written = (row: Row) => [
            clockText.readout(row.wall),
            words.LEVEL_NAMES[row.level].toUpperCase(),
            words.logSource(row, named),
            words.logMessage(row, named),
            ...(row.count > 1 ? [`×${row.count}`] : []),
          ];
          /** What was picked, shown or not; the row the arrows are on; and the newest line as following stopped, or null while it follows. */
          let picks: { picked: readonly number[]; anchor: number | null } = {
              picked: [],
              anchor: null,
            },
            at: number | null = null,
            stopped: number | null = null;
          const items = () =>
            log.rows
              .map((row) => shows(row, filter, said))
              .filter((i) => i.line || i.cut);
          const order = () =>
            items()
              .filter((i) => i.line)
              .map((i) => i.row.id);
          const picked = () =>
            order().filter((id) => picks.picked.includes(id));
          const pick = (id: number, how: Mods) => {
            picks = pickBy(order(), { ...picks, picked: picked() }, id, how);
            return (at = id);
          };
          /** What a copy writes: the lines picked, or all the list shows. */
          const copies = () => {
            const shown = items(),
              chosen = shown.filter(
                (i) => i.line && picks.picked.includes(i.row.id),
              );
            const line = (row: Row) => written(row).join("\t"),
              cut = (row: Row) =>
                `— ${words.outageText(named(row.route!), row.back)} —`;
            if (chosen.length) return chosen.map((i) => line(i.row));
            return shown.flatMap((i) => [
              ...(i.line ? [line(i.row)] : []),
              ...(i.cut ? [cut(i.row)] : []),
            ]);
          };
          for (const a of acts) {
            const shown = order(),
              rowAt = (i: number) => rows()[i % shown.length],
              idAt = (i: number) => shown[i % shown.length],
              how = a.mods ?? {};
            if (a.line)
              w.line(a.line[0], a.line[1], {
                route: a.line[2],
                part: a.line[3],
              });
            else if (a.lose)
              w.line("warn", "", {
                part: "hub",
                route: a.lose,
                loss: { cause: "skipped", stream: "sine", samples: 700 },
              });
            else if (a.link !== undefined)
              w.line(a.link ? "info" : "error", "", {
                part: "hub",
                route: "/0",
                loss: { cause: "link", seconds: a.link || null },
              });
            else if (a.level) {
              press(level(a.level));
              Object.assign(filter.levels, {
                [a.level]: !filter.levels[a.level as Row["level"]],
              });
            } else if (a.loss) {
              press(one("[data-filter=loss]"));
              filter.lossOnly = !filter.lossOnly;
            } else if (a.source !== undefined) {
              // A part of the proxy is offered once it has said a line.
              const names = await sources(nameOf(a.source));
              filter.source = names.includes(nameOf(a.source)) ? a.source : "";
            } else if (a.query !== undefined) {
              const field = one(".log-filter") as HTMLInputElement;
              field.value = filter.query = a.query;
              field.dispatchEvent(new Event("input", { bubbles: true }));
            } else if (a.follow) {
              press(one(".log-follow"));
              stopped = stopped === null ? (log.rows.at(-1)?.n ?? 0) : null;
            } else if (a.click !== undefined && shown.length) {
              press(rowAt(a.click).querySelector(".msg")!, how);
              pick(idAt(a.click), how);
            } else if (a.drag && shown.length) {
              const [from, to, early] = a.drag,
                over = rowAt(to),
                pointer = (type: string) =>
                  window.dispatchEvent(new MouseEvent(type));
              Object.assign(document, {
                elementFromPoint: () => over.querySelector(".msg"),
              });
              rowAt(from).dispatchEvent(
                new MouseEvent("pointerdown", { bubbles: true }),
              );
              pointer("pointermove");
              // A release before the frame that takes the move still reaches to where it let go.
              if (!early) w.time.nextFrame();
              pointer("pointerup");
              pointer("pointermove");
              w.time.nextFrame();
              pick(idAt(from), {});
              if (idAt(to) !== at) pick(idAt(to), { shiftKey: true });
            } else if (a.key === "a") {
              strike("a", how);
              if (shown.length) {
                picks = { ...picks, picked: shown };
                at ??= shown.at(-1)!;
              }
            } else if (a.key === "c" || a.copy) {
              // Ctrl+C with no line picked is the page's.
              const want = copies(),
                from = w.copied.length;
              if (a.copy) press(one(".log-copy"));
              else if (!picked().length) continue;
              else strike("c", how);
              await settle();
              expect(w.copied.slice(from)).toEqual([`${want.join("\n")}\n`]);
              expect(success).toHaveBeenLastCalledWith(
                words.copiedLines(want.length),
              );
              seen.copied++;
            } else if (a.key === "Escape") {
              strike("Escape");
              picked().length && (picks = { ...picks, picked: [] });
            } else if (a.key && shown.length) {
              strike(a.key, how);
              const i = shown.indexOf(at!),
                by: Record<string, number> = {
                  ArrowDown: 1,
                  ArrowUp: -1,
                  PageDown: 10,
                  PageUp: -10,
                };
              pick(
                shown[
                  a.key === "Home"
                    ? 0
                    : a.key === "End" || i < 0
                      ? shown.length - 1
                      : Math.max(0, Math.min(shown.length - 1, i + by[a.key]))
                ],
                how,
              );
            }
            await settle();
            const now = items(),
              lines = now.filter((i) => i.line).map((i) => i.row),
              what = JSON.stringify(a);
            expect(listed(), what).toEqual(
              now.length
                ? now.flatMap(({ row, line, cut }) => [
                    ...(line ? [words.logMessage(row, named)] : []),
                    ...(cut
                      ? [`— ${words.outageText(named(row.route!), row.back)}`]
                      : []),
                  ])
                : [words.logEmpty(filter.lossOnly, log.rows.length > 0)],
            );
            expect(
              rows().map((r) =>
                [text(r.querySelector(".t")), ...cells(r)].filter(Boolean),
              ),
              what,
            ).toEqual(lines.map(written));
            expect(
              rows().map((r) => r.getAttribute("aria-selected") === "true"),
              what,
            ).toEqual(lines.map((r) => picks.picked.includes(r.id)));
            expect(
              one(".log-list").getAttribute("aria-activedescendant"),
              what,
            ).toBe(lines.some((r) => r.id === at) ? `log-row-${at}` : null);
            expect(
              LEVELS.map((l) => [
                text(level(l)),
                level(l).getAttribute("aria-pressed"),
              ]),
              what,
            ).toEqual(
              LEVELS.map((l) => [
                `${words.LEVEL_NAMES[l]}${log.counts[l]}`,
                `${filter.levels[l]}`,
              ]),
            );
            const since =
                stopped === null
                  ? 0
                  : lines.filter((r) => r.n > stopped!).length,
              n = picked().length;
            expect(
              [
                text(one("[data-filter=loss]")),
                text(one(".log-follow")),
                one(".log-follow").getAttribute("aria-pressed"),
                text(one(".log-source")),
                one(".log-copy").getAttribute("aria-label"),
              ],
              what,
            ).toEqual([
              `${words.LOG_LOSS}${log.counts.loss}`,
              `${words.FOLLOW}${since || ""}`,
              `${stopped === null}`,
              nameOf(filter.source),
              n ? words.copyPicked(n) : words.COPY_LINES,
            ]);
            for (const [kind, some] of Object.entries({
              picked: n > 1,
              hidden: picks.picked.length > n,
              empty: !now.length,
              since,
            }))
              if (some) seen[kind as keyof typeof seen]++;
          }
        },
      ),
      {
        examples: [[HIDDEN], [DIVIDER]],
        numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 5),
      },
    );
    for (const [what, n] of Object.entries(seen))
      expect(n, what).toBeGreaterThan(0);
  });
});
