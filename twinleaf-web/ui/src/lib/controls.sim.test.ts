// Every control of the page that names a command (`data-command`), and every
// key, runs that command once, on what the control is of: a plot, a signal
// of the Signals list or a tab, here none of them selected or open, or else
// the page; with the choice picked there. The controls are found on the
// whole page, in each of `places`, so a command added to the table
// (commands.ts) is held to this by its entry alone. Each command's run is
// put aside for a note of what it was made on (`did`), so the page stays as
// it was; what a command then does is page.sim.test.ts's.
// - Wherever a command shows, it reads as the table says: one label and one
//   icon, a button's name its label.
// - A key a menu row shows does what the row does, with the menu open and
//   once it is closed, and runs the row only with the Ctrl the row shows.
// - Enter in an open menu is the highlighted row's, whatever row shows
//   Enter, and however it was highlighted.
import { mount, unmount } from "svelte";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { change } from "../../tests/fixtures/hub.js";
import {
  installed,
  release,
  serveFirmware,
} from "../../tests/harness/firmware.js";
import * as clock from "./clock.ts";
import { COMMANDS, PLOTLESS, commandOf } from "./commands.ts";
import { withX, withY } from "./cursors.ts";
import { presets } from "./layout.ts";
import { makeTab, newPlot } from "./tabs.ts";
import {
  all,
  click,
  frames,
  key,
  menuOf,
  one,
  strike,
  type,
  whole,
} from "../../tests/harness/whole.ts";
import type { Command, CommandId, How, Where } from "./commands.ts";
import type { Whole } from "../../tests/harness/whole.ts";

const SIGNALS = ["sine.sine", "aux.triangle"],
  UNSHOWN = "mag.x";
let w: Whole, ids: string[];
/** What each command run was made on, in place of running. */
const calls: {
  id: string;
  plots: string[];
  on?: string;
  tab?: string;
  signals: string[];
  how: { to?: string; key?: string };
}[] = [];
/**
 * Four plots, each of both signals with its legend and its cursors, the
 * first independent, those on y on its second axis, and the last a
 * spectrum, another tab, a signal no plot shows, and a device a newer
 * release is published for: every command but a capture plot's, which
 * tests/captures.test.js has, shows somewhere, and can be chosen.
 */
beforeAll(async () => {
  const plots = [0, 1, 2, 3].map((i) => ({
    ...newPlot(
      i === 3 ? "spectrum" : "time",
      i ? "overlay" : "independent",
      SIGNALS,
    ),
    legend: true,
  }));
  ids = plots.map((p) => p.id);
  w = await whole(
    [
      makeTab("A", {
        plots: Object.fromEntries(plots.map((p) => [p.id, p])),
        layout: presets.rows(ids),
      }),
      makeTab("B"),
    ],
    [...SIGNALS, UNSHOWN],
  );
  serveFirmware(w.hub, [
    {
      route: "/",
      name: "VMR",
      installed: installed("VMR", "R4", "2026-01-10", "aaaaaa"),
      releases: [release("VMR", "R4", "2026-07-01", "5d1494")],
    },
  ]);
  w.hub.checkFirmware();
  w.time.advance(100);
  // Peaks either side of X1 and X2, so each peak command has somewhere to go.
  const { session } = w.hub,
    f = Float32Array.from({ length: 50 }, (_, i) => i + 1);
  session.apply(
    {
      kind: "spectra",
      seq: 0,
      spectra: [...session.traces.values()].map((t) => ({
        id: t.meta.id,
        f,
        a: f.map((v) => ([2, 5, 20].includes(v) ? 1 : 0.1)),
        floor: 0.02,
      })),
    },
    clock.now(),
  );
  w.history.group("Prepare", () =>
    plots.forEach(({ id, kind }, i) => {
      if (kind === "time") w.views.of(id).show(10, 20, clock.now());
      const axis = i ? "shared" : SIGNALS[1],
        [a, b] = kind === "time" ? [14, 16] : [3, 7];
      w.ws.setPlot(id, {
        cursors: withY(
          withY(
            withX(withX(undefined, kind, "a", a), kind, "b", b),
            kind,
            axis,
            "a",
            0.1,
          ),
          kind,
          axis,
          "b",
          0.5,
        ),
      });
    }),
  );
  await frames(20);
  for (const c of COMMANDS as readonly Command[])
    vi.spyOn(c, "run").mockImplementation(
      (ctx, how) =>
        void calls.push({
          id: c.id,
          plots: ctx.plots.map((t) => t.id),
          on: ctx.on?.id,
          tab: ctx.tab?.id,
          signals: ctx.signals,
          how: typeof how === "string" ? { key: how } : { ...(how as object) },
        }),
    );
});
afterAll(() => w.end());

const MENU = "[data-slot$=-menu-content]:not([data-state=closed])",
  POPOVER = "[data-slot=popover-content][data-state=open]",
  LIST = "[data-slot$=-menu-sub-content], [data-slot=select-content]",
  ROW = "[role^=menuitem]:not([data-disabled])";
const lastTab = () => all("[role=tab]").at(-1)!;
const button = (text: string) =>
  all("button").find((b) => b.textContent!.trim() === text)!;
/** Each place of the page that holds controls: its name, what a command made there is made on, `key` the signal of a chip or an axis, what opens it, a menu or a popover by `keys` or the mouse, and what holds them once it is open. */
function places(
  keys = false,
): [
  name: string,
  where: Where & { key?: string },
  open: () => unknown,
  holder: string | HTMLElement,
][] {
  return [
    ...[ids[0], ids[3]].flatMap((on): ReturnType<typeof places> => {
      const leaf = w.leaf(on),
        pv = w.plots.pv(on)!,
        P = pv.geo!.plot,
        axis = pv.yAxes.at(-1)!,
        body = one("canvas", leaf)!,
        x = P.x + P.w / 2,
        y = P.y + P.h / 2;
      return [
        [
          "the plot menu",
          { on },
          () => menuOf(body, { clientX: x, clientY: y, keys }),
          MENU,
        ],
        [
          "the legend’s menu",
          { on },
          () => menuOf(one(".pinned-legend", leaf)!, { keys }),
          MENU,
        ],
        [
          "the readout’s menu",
          { on },
          () => menuOf(one(".cursor-readout", leaf)!, { keys }),
          MENU,
        ],
        [
          "a legend row’s menu",
          { on, key: SIGNALS[0] },
          () => menuOf(one(".pinned-legend .row", leaf)!, { keys }),
          MENU,
        ],
        [
          "a chip’s menu",
          { on, key: SIGNALS[1] },
          () => menuOf(all(".trace-chip .name", leaf)[1], { keys }),
          MENU,
        ],
        [
          "the add-signal menu",
          { on },
          () => click(one("button.add-signal", leaf)!),
          MENU,
        ],
        ["the header", { on }, () => {}, one(".plot-head", leaf)!],
        [
          "the x axis",
          { on },
          () => menuOf(body, { clientX: x, clientY: P.y + P.h + 8, keys }),
          POPOVER,
        ],
        [
          "the y axis",
          { on, key: axis.key },
          () =>
            menuOf(body, {
              clientX: (axis.x0 + axis.x1) / 2,
              clientY: y,
              keys,
            }),
          POPOVER,
        ],
      ];
    }),
    ...[SIGNALS[0], UNSHOWN].map(
      (signal): ReturnType<typeof places>[number] => [
        "the Signals list’s menu",
        { signal },
        () => menuOf(one(`.palette [data-key="${signal}"] .sig-key`)!),
        MENU,
      ],
    ),
    ["a tab’s menu", { tab: w.ws.tabs[1].id }, () => menuOf(lastTab()), MENU],
    ["a tab’s buttons", { tab: w.ws.tabs[1].id }, () => {}, lastTab()],
    ["the toolbar", {}, () => {}, ".top-bar"],
    ["the File dropdown", {}, () => click(button("File")), MENU],
    ["the Layout dropdown", {}, () => click(button("Layout")), MENU],
    ["the tab strip", {}, () => {}, "[data-focus=tabs]"],
    ["the palette", {}, () => key("Control+k"), "[data-slot=command-list]"],
    ["the status bar", {}, () => {}, ".status-bar"],
    // Open, with a line that has a moment.
    [
      "the log drawer",
      {},
      () => {
        w.hub.text(change("log-device", w.hub.seq + 1, { n: 1, time: 15 }));
        w.hub.log.show();
        return frames(2);
      },
      ".log-frame",
    ],
  ];
}
/**
 * Opens place `at` and returns what holds its controls, which are then made with the second plot alone selected, as no control but the page's
 * is of it. A menu or a popover of a plot selects its plot first (round 1 #2), unless the plot is one of those selected `before`.
 */
async function at(
  [name, { on }, open, holder]: ReturnType<typeof places>[number],
  before: string[] = [],
) {
  await shut();
  w.selection.only(before);
  await open();
  const el = typeof holder === "string" ? all(holder).at(-1) : holder;
  expect(el, `${name} opens`).toBeTruthy();
  if (on && typeof holder === "string")
    expect(
      [[...w.ws.selected], w.ws.focusedId],
      `selected as ${name} opens`,
    ).toEqual([before.includes(on) ? before : [on], on]);
  w.selection.only([ids[1]]);
  return el!;
}
/** Closes whatever is open, and waits until it has gone. */
async function shut() {
  for (let i = 0; i < 20 && one("[data-slot$=-content], [role=dialog]"); i++)
    await (one(`${MENU}, ${LIST}, ${POPOVER}, [role=dialog]`) && i % 5 === 0
      ? key("Escape")
      : frames(1));
  w.hub.log.hide();
}

/** The name of an icon's picture. */
const picture = (svg: Element | null | undefined) =>
  [...(svg?.classList ?? [])].find(
    (n) => n.startsWith("lucide-") && n !== "lucide-icon",
  ) ?? null;
const drawn = new Map<unknown, string | null>();
/** The name of the picture icon component `Icon` draws. */
function named(Icon: Command["icon"] | null) {
  if (!Icon || drawn.has(Icon)) return drawn.get(Icon) ?? null;
  const target = document.createElement("div"),
    app = mount(Icon, { target });
  drawn.set(Icon, picture(one("svg", target)));
  void unmount(app);
  return drawn.get(Icon);
}
/** The words of menu row `row` less its value and its keys. */
function words(row: Element) {
  const copy = document.createElement("div");
  copy.append(...row.cloneNode(true).childNodes);
  all(".menu-value, [data-slot$=-shortcut], svg", copy).forEach((n) =>
    n.remove(),
  );
  return copy.textContent!.trim();
}
/** How control `d` shows its command, as [label, icon], or null for one that shows a value of it, or a signal: a field, a picker, or a row that adds one. */
function reading(
  d: HTMLElement,
  c: Command,
): [string | null, string | null] | null {
  if (d.matches("[role^=menuitem]"))
    return [words(d), picture(one("svg.menu-icon", d))];
  if (d.matches("[data-slot=command-item]"))
    return c.needs?.includes("signals") ? null : [d.textContent!.trim(), null];
  return c.label &&
    d.matches("button:not([role=combobox])") &&
    one("svg", d) &&
    !d.textContent!.trim()
    ? [d.ariaLabel, picture(one("svg", d))]
    : null;
}
/** What of `calls` command `c` made at `where` is noted as: on its plots of its kinds, and nothing with none, unless it runs with none. */
function due(c: Command, where: Where) {
  if (PLOTLESS.includes(c.scope))
    return [
      {
        id: c.id,
        plots: [],
        on: undefined,
        tab: c.scope === "tab" ? (where.tab ?? w.ws.activeId) : undefined,
      },
    ];
  const plots = [where.on ?? ids[1]].filter(
    (id) => !c.kinds || c.kinds.includes(w.ws.plots[id].kind),
  );
  return plots.length || c.empty
    ? [{ id: c.id, plots, on: where.on ?? undefined, tab: undefined }]
    : [];
}
const NAMES: Record<string, string> = { "⇧": "Shift", Ctrl: "Control" };
/** The keys menu row `row` shows, as `strike` names them. */
const keysOf = (row: Element) =>
  all("kbd", row)
    .map((k) => k.textContent!.trim())
    .map((k) => NAMES[k] ?? (k.length === 1 ? k.toLowerCase() : k))
    .join("+");
/** What `act` runs and copies, and what the plots then show, which it leaves as they were. */
function did(act: () => void) {
  calls.length = 0;
  const steps = w.history.undos.length;
  act();
  const items = ids.map((id) => w.ws.plots[id].items.map((i) => i.key)),
    ran = calls.map(({ on, how, ...call }) => ({ ...call, to: how.to }));
  while (w.history.undos.length > steps) w.history.undo();
  return JSON.stringify({ ran, items, copied: w.copied.splice(0) });
}

it("is run by each control that names it, on what the control is of, with the choice picked, by its key and by the key its menu row shows; and reads as the table says", async () => {
  const cmds = w.plots.commands,
    keyed = new Set<string>(),
    reached = new Set<string>(),
    shownIn = new Map<string, Set<string>>(),
    offered = new Map<string, boolean>();
  /** Checks that what is noted is command `c` run once from `place`, made at `where`, with the choice of name `picked`. */
  const check = (
    c: Command,
    place: string,
    where: Where & { key?: string },
    picked?: string,
  ) => {
    const said = `${c.id} from ${place}`;
    expect(
      calls.map(({ signals, how, ...call }) => call),
      said,
    ).toEqual(due(c, where));
    if (where.signal && c.needs?.includes("signals"))
      expect(calls[0].signals, said).toEqual([where.signal]);
    if (where.key && calls[0]) expect(calls[0].how.key, said).toBe(where.key);
    const to = calls[0]?.how.to;
    if (c.choices && picked)
      expect(
        [
          c.choices(cmds.context(c.id, where)).find(([v]) => v === to)?.[1],
          cmds.row(c.id, { ...where, how: { to } as How<CommandId> }).label,
        ],
        `${said} with ${to}`,
      ).toContain(picked);
    reached.add(c.id).add(`${c.id} in ${place}`);
  };
  for (const [n, place] of places().entries()) {
    const [name, where, , holder] = place;
    // From the keys, with no press, its plot is selected first too.
    if (where.on && typeof holder === "string") await at(places(true)[n]);
    let el = await at(place, [ids[1]]);
    // A field left as it was sets nothing.
    calls.length = 0;
    all("input", el).forEach((field) => {
      field.focus();
      return field.blur();
    });
    expect(calls, `${name}, its fields visited`).toEqual([]);
    const controls = () =>
        all("[data-command]", el).filter(
          (d) => el.matches("[role=tab]") || !d.closest("[role=tab]"),
        ),
      count = controls().length,
      slow: number[] = [];
    // What is chosen by one click, all of them before the page draws, so what holds them stays.
    controls().forEach((d, i) => {
      const c = commandOf(d.dataset.command as CommandId) as Command,
        off = d.matches(":disabled, [data-disabled]"),
        reads = reading(d, c);
      offered.set(
        `${c.id} in ${name}`,
        offered.get(`${c.id} in ${name}`) || !off,
      );
      if (reads) {
        const choices =
          d.matches("[aria-haspopup]") || !c.choices
            ? [undefined]
            : c.choices(cmds.context(c.id, where)).map(([to]) => ({ to }));
        expect(
          choices
            .map((how) =>
              cmds.row(c.id, { ...where, how: how as How<CommandId> }),
            )
            .map((r) => [
              r.label,
              reads[1] && named(r.icon as Command["icon"]),
            ]),
          `${c.id} in ${name}`,
        ).toContainEqual(reads);
        shownIn.set(c.id, (shownIn.get(c.id) ?? new Set()).add(name));
      }
      if (off || reached.has(`${c.id} in ${name}`)) return;
      if (d.matches("input, [aria-haspopup]") || one("input", d))
        return void slow.push(i);
      calls.length = 0;
      d.click();
      check(
        c,
        name,
        where,
        name === "the palette" ? d.textContent!.trim() : undefined,
      );
    });
    if (holder === MENU) {
      const rows = all(ROW, el)
        .filter((row) => keysOf(row))
        .map((row) => ({
          keys: keysOf(row),
          does: did(() => row.click()),
          said: `${words(row)} of ${name}, by ${keysOf(row)}`,
        }));
      for (const { keys, does, said } of rows) {
        expect(
          did(() => strike(keys)),
          `${said}, the menu open`,
        ).toBe(does);
        const other = keys.includes("Control+")
          ? keys.replace("Control+", "")
          : `Control+${keys}`;
        expect(
          did(() => strike(other)),
          `${said}, but ${other}`,
        ).toBe(rows.find((r) => r.keys === other)?.does ?? did(() => {}));
        keyed.add(name).add(keys.includes("Control") ? "Ctrl" : "plain");
      }
      await shut();
      // As the right-click left it.
      w.selection.only([where.on ?? ids[1]]);
      for (const { keys, does, said } of rows)
        expect(
          did(() => strike(keys)),
          `${said}, the menu closed`,
        ).toBe(does);
    }
    for (const i of slow) {
      el = await at(place, [ids[1], ids[0], ids[3]]);
      expect(controls().length, `${name}, opened again`).toBe(count);
      const d = controls()[i],
        c = commandOf(d.dataset.command as CommandId) as Command,
        field =
          d instanceof HTMLInputElement ? d : one<HTMLInputElement>("input", d);
      calls.length = 0;
      let picked: string | undefined;
      if (field) {
        for (const text of ["5", "0.001"])
          if (!calls.length) {
            field.focus();
            type(field, text);
            strike("Enter");
            if (calls.length)
              expect(
                Object.values(calls[0].how).flat(),
                `${text} in ${name}`,
              ).toContain(+text);
          }
      } else {
        await click(d);
        const value = all(LIST).flatMap((l) =>
          all(
            "[role=menuitemradio][aria-checked=false], [role=menuitem], [role=option]:not([aria-selected=true])",
            l,
          ),
        )[0];
        picked = value.textContent!.trim();
        await click(value);
      }
      check(c, name, where, picked);
    }
  }
  await shut();
  calls.length = 0;
  await click(one(".plot-head", w.leaf(ids[0]))!, { times: 2 });
  check(commandOf("maximize"), "a double-click on a header", { on: ids[0] });
  expect(
    [...offered].filter(([, ever]) => !ever).map(([what]) => what),
    "offered, and never to choose",
  ).toEqual([]);
  expect([...keyed], "menus whose rows show keys").toEqual(
    expect.arrayContaining([
      "Ctrl",
      "plain",
      "the plot menu",
      "the readout’s menu",
      "a chip’s menu",
      "the Signals list’s menu",
      "a tab’s menu",
    ]),
  );
  // The cursor commands show in a menu and in a popover or the toolbar both.
  for (const id of [
    "clearCursors",
    "clearXCursors",
    "clearYCursors",
    "addXCursors",
    "addYCursors",
    "zoomToCursors",
  ])
    expect(shownIn.get(id)?.size, id).toBeGreaterThan(1);
  expect(
    (COMMANDS as readonly Command[])
      .filter(
        (c) =>
          !c.keys &&
          !reached.has(c.id) &&
          (!c.kinds || c.kinds.some((k) => k !== "capture")),
      )
      .map((c) => c.id),
    "run from nowhere",
  ).toEqual([]);
});

it("is run by Enter on its row alone while the row is highlighted, by the pointer or the arrows", async () => {
  const place = places().find(([, where]) => where.signal === UNSHOWN)!;
  const menu = await at(place),
    does = all(ROW, menu).map((row) => did(() => row.click()));
  expect(one("kbd", menu)?.textContent, "a row that shows Enter").toBe("Enter");
  expect(does.length).toBeGreaterThan(3);
  for (const [i, one] of does.entries()) {
    const row = all(ROW, await at(place))[i],
      said = `${words(row)}, highlighted by the pointer`;
    row.dispatchEvent(new PointerEvent("pointermove", { bubbles: true }));
    await frames(1);
    expect(all("[data-highlighted]").map(words), said).toEqual([words(row)]);
    if (row.hasAttribute("aria-haspopup")) {
      await key("Enter");
      expect(row.ariaExpanded, said).toBe("true");
    } else
      expect(
        did(() => strike("Enter")),
        said,
      ).toBe(one);
  }
  const rows = all(ROW, await at(place));
  for (const row of rows) {
    await key("ArrowDown");
    expect(all("[data-highlighted]").map(words)).toEqual([words(row)]);
  }
  expect(did(() => strike("Enter"))).toBe(does.at(-1));
});
