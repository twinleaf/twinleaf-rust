// Device captures on the page: put on plots, asked of the hub, drawn along
// their own x or as spectra, and said where they stand. Random runs of what
// a person and a device do to a page of two plots, each drawn by its card
// (drawn.ts), beside the Signals list, with laws that hold of what shows
// after each. The hub is the harness's (harness/captures.js), which takes the
// page's asks as the hub does. Which shots an overlay or an average takes is
// shots.test.js's, what the page asks of the hub and takes back is
// captures.svelte.test.js's and page.sim.test.ts's, and what only a browser
// lays out is tests/captures.test.js's.
import { setContext } from "svelte";
import { afterEach, expect, it, vi } from "vitest";
import fc from "fast-check";
import {
  FID_PEAK,
  asKind,
  fid,
  keyOf,
  serveCaptures,
} from "../../tests/harness/captures.js";
import { gone, press, settle, text } from "./alone.ts";
import * as clock from "./clock.ts";
import CommandPalette from "./CommandPalette.svelte";
import { CAPTURE_DELAY, CAPTURE_DELAYS } from "./constants.ts";
import { drawnPlots } from "./drawn.ts";
import { allMet, machine } from "./machine.ts";
import { isCaptureKey } from "./protocol.ts";
import {
  SHOT_COUNT,
  SHOT_COUNTS,
  SHOT_MODES,
  captureView,
  shotMode,
  shown,
  shownText,
  spectraShown,
} from "./shots.ts";
import SignalList from "./SignalList.svelte";
import { APART, chip } from "./tabs.ts";
import { toast } from "./toast.svelte.ts";
import type { CommandId, How } from "./commands.ts";
import type { PlotView } from "./plot.ts";
import type { Shot } from "./shots.ts";

/** A capture of `n` 32-bit floats, `of(i)` at `i * dx`. */
const floats = (n: number, dx: number, of: (i: number) => number) => ({
  type: 0x42,
  calibration: 1,
  x0: 0,
  dx,
  elements: Float32Array.from({ length: n }, (_, i) => of(i)),
  spectrum: undefined,
});
/**
 * The device's captures, in the list's order: one along an angle; an FID
 * over time, of 1500 counts and from its sixth on 1000; and one the device
 * has not named.
 */
const CAPTURES = [
  {
    rpc: "angle.capture",
    title: "Angle",
    label: { name: "Angle", units: "rad", x_name: "Turn", x_units: "rad" },
    shot: () => floats(100, 0.01, (i) => i),
  },
  {
    rpc: "fid.capture",
    title: "FID",
    label: { name: "FID", units: "V", x_name: "Time", x_units: "s" },
    shot: (n: number) => fid(n > 5 ? 1000 : 1500)(n),
  },
  {
    rpc: "phase.capture",
    title: "phase.capture",
    label: null,
    shot: (n: number) => floats(750, 1e-6, (i) => 0.01 * i * n),
  },
];
const SIGNAL = "sine.sin";
const [ANGLE, FID, PHASE] = CAPTURES.map((c) => keyOf(c.rpc));
const captureOf = (key: string) => CAPTURES.find((c) => keyOf(c.rpc) === key)!;
/** The page's name of signal `key`. */
const titleOf = (key: string) =>
  isCaptureKey(key) ? captureOf(key).title : key;
/** What a device answers when a capture fails, and what the plot says of it. */
const FAILS = [
  ["busy", "busy"],
  ["timeout", "timed out"],
  [
    { error: "the device did not start the capture" },
    "error: the device did not start the capture",
  ],
] as const;
const NOT_TIME = "Its x is in rad, not time";

/** What holds of the page, as a person sees it. */
const LAWS = {
  asks:
    "A capture on Auto comes again and again at the shortest delay of the plots that show it so, " +
    "and any other by Trigger alone",
  one: "Trigger asks for each capture its plots show, and no other",
  header:
    "A capture plot has Trigger and Auto, pressed while it is on, and any other Pause",
  offered:
    "The rows of a capture plot are on no other, and they offer every delay, number and way of showing its shots",
  chips:
    "A chip reads as the list does: a capture by the name the device gives it, or else its RPC, " +
    "and its units, per √Hz in its Spectrum view",
  live: "A capture plot is never paused",
  shows:
    "A plot draws the capture the device sent last, in the device’s counts times its calibration, " +
    "over those before it or as their mean, as its settings say",
  lines: "Each shot shown is a line of its own, the older the fainter",
  note: "Beside its corner a plot says how many shots it shows of how many",
  x: "The x axis reads in the capture’s units with their prefix, and in Hz in the Spectrum view",
  stands:
    "A plot says where each of its captures stands, by name where there are several, " +
    "a failure standing out, and nothing at rest",
  steady:
    "On Auto of a device that captures at once, no word comes and goes with each capture",
  apart:
    "A plot of captures takes no signal, and one of signals no capture, and a notice says why; " +
    "an empty one takes either; and neither is made the other by its Kind",
  named: "An edit is one step, named by the name of the capture",
  noSpectrum:
    "A capture whose x is no time has no Spectrum to choose, and says why",
};
const { law, allMet: lawsMet } = machine<World, keyof typeof LAWS>(LAWS);
const same = (a: unknown, b: unknown) =>
  JSON.stringify(a) === JSON.stringify(b);
const near = (a: number, b: number) =>
  Math.abs(a - b) <= 1e-5 * Math.abs(b) + 1e-12;

/**
 * The page of an empty plot, or one `loaded` with the FID on Auto at 0.2 s,
 * and one of a signal, both following live, with the Signals list, on a hub
 * that then lists CAPTURES.
 */
async function open(loaded = false) {
  const w = await drawnPlots([[], [SIGNAL]]);
  const { ws, history } = w.page;
  const notices: string[] = [];
  vi.spyOn(toast, "warning").mockImplementation((said) => notices.push(said));
  if (loaded)
    history.group("Prepare", () => {
      ws.setPlot(w.ids[0], {
        kind: "capture",
        items: [chip(FID)],
        auto: true,
        autoDelay: 0.2,
      });
    });
  for (const id of w.ids) w.page.views.of(id).follow();
  const strengths = vi.spyOn(w.host.renderer!, "lane");
  // The list’s swatches read the page’s colours, which App.svelte gives them.
  const Listed: typeof SignalList = (...made) => {
    setContext("colors", w.host.colors);
    return SignalList(...made);
  };
  const list = w.show(Listed, { session: w.hub.session, drags: w.page.drags });
  const device = serveCaptures(w.hub, CAPTURES);
  await settle();
  const card = (id: string) => w.pv(id).body.closest(".plot-card")!;
  return Object.assign(w, {
    device,
    notices,
    list,
    ws,
    history,
    strengths,
    card,
    run: <Id extends CommandId>(id: string, command: Id, how?: How<Id>) =>
      w.host.commands.run(command, { on: id, how }),
    row: (id: string, command: CommandId) =>
      w.host.commands.row(command, { on: id }),
    button: (id: string, command: string) =>
      card(id).querySelector<HTMLElement>(
        `.plot-actions [data-command=${command}]`,
      ),
    /** What the plot's corner says of capture `key`: its name, its state and its note. */
    corner: (id: string, key: string) => {
      const of = card(id).querySelector(`.capture-state [data-key="${key}"]`);
      return ["b", ".state", ".note"].map((part) =>
        text(of?.querySelector(part)),
      );
    },
    slice: (id: string, key: string) =>
      w.pv(id).drawn?.plans.find((p) => p.t.key === key)?.s ?? null,
    /** What the page has asked of the device's captures, in order, each as "type rpc". */
    posted: () => {
      const asks = device.posted.filter((m) =>
        ["capture", "repeat", "stop"].includes(m.type),
      );
      return asks.map((m) => `${m.type} ${m.rpc}`);
    },
    label: () => history.undos.at(-1)?.label,
    lost: false,
    /** What the last capture of each came to, by key, where it failed. */
    failed: new Map<string, string>(),
    /** The captures of which the plot's word is not held. */
    stale: new Set<string>(),
  });
}
type World = Awaited<ReturnType<typeof open>>;
const items = (w: World, id: string) => w.ws.plots[id].items.map((i) => i.key);
const isCapture = (w: World, id: string) => w.ws.plots[id].kind === "capture";
const inSpectrum = (w: World, id: string) =>
  captureView(w.ws.plots[id].captureView) === "spectrum";

/** The buttons of plot `id`'s head, and which rows its menu has. */
function holdHeader(w: World, id: string) {
  const capture = isCapture(w, id);
  const says = (command: string) => {
    const button = w.button(id, command);
    return button?.ariaPressed ?? !!button;
  };
  const said = ["captureNow", "captureAuto", "pause"].map(says);
  law(
    "header",
    same(
      said,
      capture
        ? [true, String(!!w.ws.plots[id].auto), false]
        : [false, false, true],
    ),
    said,
  );
  const ROWS: [CommandId, unknown[] | null][] = [
    ["captureNow", null],
    ["captureAuto", null],
    ["captureDelay", CAPTURE_DELAYS],
    ["captureShots", SHOT_MODES.map(([mode]) => mode)],
    ["captureCount", SHOT_COUNTS],
  ];
  for (const [command, choices] of ROWS) {
    const row = w.row(id, command),
      latest = shotMode(w.ws.plots[id].shots) === "latest";
    // How many shots is asked of a plot that shows more than the newest.
    const offered = capture && !(command === "captureCount" && latest);
    law(
      "offered",
      row.offered === offered &&
        same(row.choices?.map(([to]) => to) ?? null, choices),
      [command, row.choices],
    );
  }
}

/** The chip of capture `key` on plot `id`. */
function holdChip(w: World, id: string, key: string) {
  const { title, label } = captureOf(key),
    chipped = w.card(id).querySelector(`.trace-chip[data-key="${key}"]`);
  const said = [".name", ".units"].map((part) =>
    text(chipped?.querySelector(part)),
  );
  law(
    "chips",
    same(said, [
      title,
      label ? label.units + (inSpectrum(w, id) ? "/√Hz" : "") : "",
    ]),
    said,
  );
}

/** How often the hub is asked for capture `key`. */
function holdAsks(w: World, key: string) {
  if (w.lost) return;
  const shows = w.ids
    .map((id) => w.ws.plots[id])
    .filter((p) => p.auto && p.items.some((i) => i.key === key));
  const { repeat } = w.device.asks(captureOf(key).rpc);
  law(
    "asks",
    (repeat ?? Infinity) ===
      Math.min(...shows.map((p) => p.autoDelay ?? CAPTURE_DELAY)),
    [key, repeat],
  );
}

/** Where plot `id` says that its capture `key` stands. */
function holdState(w: World, id: string, key: string) {
  if (w.stale.has(key)) return;
  const [name, state, note] = w.corner(id, key),
    several = items(w, id).length > 1;
  const want = w.lost ? "device gone" : (w.failed.get(key) ?? "");
  const standsOut = !!w.card(id).querySelector(`[data-key="${key}"].failed`);
  law("stands", state === want && (!want || w.lost || standsOut), [
    state,
    want,
  ]);
  law(
    "stands",
    name === (several && (state || note) ? captureOf(key).title : ""),
    [name, state, note],
  );
}

/** The shots plot `id` draws of its capture `key`: how strong it draws each under the newest, or null where it draws none. */
function holdShots(w: World, id: string, key: string) {
  const { rpc, shot } = captureOf(key),
    { shots } = w.hub.session.captures.find((c) => c.key === key)!;
  const n = w.device.number(rpc),
    last = shots.at(-1),
    sent = shot(n);
  // The device's last shot is the page's, its values at one place alike.
  law("shows", (last?.number ?? 0) === n, [key, n]);
  if (last)
    law("shows", near(last.y[90], sent.elements[90] * sent.calibration), [
      key,
      n,
      last.y[90],
    ]);

  const { shots: kept, shotCount = SHOT_COUNT } = w.ws.plots[id],
    mode = shotMode(kept),
    spectrum = inSpectrum(w, id);
  const want = (spectrum ? spectraShown : shown)(shots, mode, shotCount),
    drawn = w.slice(id, key);
  law("shows", !!drawn === !!want, [id, key, n]);
  if (!drawn || !want) return null;
  // The newest or the mean, value by value, along its own x.
  const { line } = want,
    [values, step] = "a" in line ? [line.a, line.f[1]] : [line.y, line.dx];
  law(
    "shows",
    drawn.number === n &&
      same([...drawn.a], [...values]) &&
      near(drawn.f[1], step),
    [id, key, n, mode, shotCount],
  );
  // And each shot under it, by its strength and one of its values.
  const under = drawn.under ?? [],
    valueOf = (of: Shot) => (spectrum ? of.spectrum!.a : of.y)[90];
  law(
    "shows",
    same(
      under.map((u) => [u.alpha, u.a[90]]),
      want.under.map((u) => [u.alpha, valueOf(u.shot)]),
    ),
    [id, key, n],
  );
  // The note is written a moment after, by when a capture on Auto has come again.
  const resting = CAPTURES.every((c) => w.device.asks(c.rpc).repeat === null);
  if (resting)
    law(
      "note",
      w.corner(id, key)[2] === shownText(mode, want),
      w.corner(id, key),
    );
  return under.map((u) => u.alpha);
}

/** The numbers along the x axis of capture plot `id`. */
function holdTicks(w: World, id: string) {
  const pv = w.pv(id),
    units = captureOf(items(w, id)[0] ?? ANGLE).label?.x_units;
  if (!pv.drawn?.plans.some((p) => p.s)) return;
  const said = pv.tickLabels
    .filter((b) => b.axis === undefined)
    .map((b) => b.text);
  const own =
    units === "s" ? /^0 s$| [µm]?s$/ : units ? / [µm]?rad$/ : /^[\d.]+$|e-\d+$/;
  law(
    "x",
    said.length > 1 &&
      said.every((t) => (inSpectrum(w, id) ? / [km]?Hz$/ : own).test(t)),
    said,
  );
}

/** Draws the page, as long after as its corners read what it drew, and again, and holds the laws of what shows. */
async function look(w: World) {
  w.host.draw(clock.now());
  await w.frames(5);
  w.strengths.mockClear();
  w.host.draw(clock.now());
  let lines = 0;
  const faint: number[] = [];
  for (const id of w.ids) {
    holdHeader(w, id);
    // A line of each signal that has points in view.
    lines +=
      w.pv(id).drawn?.plans.filter((p) => !p.s && p.a1 - p.a0 > 1).length ?? 0;
    if (!isCapture(w, id)) continue;
    law("live", w.page.views.of(id).live);
    holdTicks(w, id);
    for (const key of items(w, id)) {
      holdChip(w, id, key);
      holdAsks(w, key);
      holdState(w, id, key);
      const under = holdShots(w, id, key);
      if (under) lines += 1 + under.length;
      faint.push(...(under ?? []));
    }
  }
  const { drawCalls } = w.host.renderer!.stats,
    strengths = w.strengths.mock.calls.map((call) => call[7][3]);
  law(
    "lines",
    drawCalls === lines &&
      same(
        strengths.filter((a) => a < 1),
        faint,
      ),
    [drawCalls, lines, faint],
  );
}

/** Has the device take what was asked of it: at once, or once the wait after the last of a run on Auto is over. */
async function taken(w: World) {
  do await w.frames(10);
  while (CAPTURES.some(({ rpc }) => w.device.asks(rpc).once));
  await settle();
}
/** A fault the runs step around: a time plot of no signals keeps its pause, with no way back, as a capture is put on it. */
function unpause(w: World) {
  for (const id of w.ids)
    if (!items(w, id).length) w.page.views.of(id).follow();
}
const strike = (at: Element, key: string) =>
  void at.dispatchEvent(
    new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true }),
  );
/** Whether some plot has the captures of plot `id` come again and again. */
const onAuto = (w: World, id: string) =>
  items(w, id).some((k) => w.device.asks(captureOf(k).rpc).repeat !== null);

/** The captures of plot `id` came: the plot has nothing to say of them. */
function settled(w: World, id: string) {
  for (const k of items(w, id)) {
    w.stale.delete(k);
    w.failed.delete(k);
  }
}
/** Adds the list's row of `key` to the plots selected by the list's own gestures: a double-click, Enter on it, or its menu. */
async function addRow(w: World, key: string, how: number) {
  const row = w.list.querySelector<HTMLElement>(`.chip[data-key="${key}"]`)!;
  if (how === 0)
    row.dispatchEvent(new MouseEvent("dblclick", { bubbles: true }));
  else if (how === 1) strike(w.list.querySelector(".palette")!, "Enter");
  else {
    row.dispatchEvent(
      new MouseEvent("contextmenu", {
        bubbles: true,
        cancelable: true,
        button: 2,
      }),
    );
    await settle();
    const rows = [...document.querySelectorAll("[role=menuitem]")];
    press(rows.find((m) => text(m).startsWith("Add to plot"))!);
  }
  await settle();
}

/** What a person or the device does, on plot `id`, `n` choosing what with; each gives nothing, or false where there is nothing to do. */
const STEPS: Record<
  string,
  (w: World, id: string, n: number) => Promise<unknown>
> = {
  async "a row added"(w, id, n) {
    const key = [SIGNAL, SIGNAL, ANGLE, FID, PHASE, FID][n % 6],
      had = items(w, id);
    if (had.includes(key)) return false;
    const undos = w.history.undos.length,
      was = isCapture(w, id),
      capture = isCaptureKey(key);
    w.notices.length = 0;
    press(w.list.querySelector(`.chip[data-key="${key}"] .sig-key`)!);
    w.page.selection.only([id]);
    await addRow(w, key, n % 3);
    const now = items(w, id),
      said = [key, now, w.notices];
    if (had.length && was !== capture) {
      law(
        "apart",
        same([now, isCapture(w, id), w.notices], [had, was, [APART]]) &&
          w.history.undos.length === undos,
        said,
      );
      return;
    }
    law("apart", same([now, isCapture(w, id)], [[...had, key], capture]), said);
    law(
      "named",
      w.label() === `Add ${titleOf(key)}` &&
        w.history.undos.length === undos + 1,
      w.label(),
    );
  },
  async "a chip removed"(w, id, n) {
    const had = items(w, id),
      key = had[n % had.length];
    if (!key) return false;
    press(w.card(id).querySelector(`.trace-chip[data-key="${key}"] .x`)!);
    law(
      "named",
      w.label() === `Remove ${titleOf(key)}` && !items(w, id).includes(key),
      w.label(),
    );
    unpause(w);
  },
  async "another kind"(w, id) {
    const undos = w.history.undos.length,
      was = isCapture(w, id);
    w.run(id, "setKind", { to: was ? "time" : "capture" });
    law(
      "apart",
      isCapture(w, id) === was && w.history.undos.length === undos,
      was,
    );
  },
  // By the button, or by the key on every plot; the device takes each, or fails it.
  async trigger(w, id, n) {
    if (!isCapture(w, id)) return false;
    const byKey = n % 2 === 1;
    const on = (byKey ? w.ids : [id]).filter((i) => isCapture(w, i));
    const keys = [...new Set(on.flatMap((i) => items(w, i)))];
    const [fails, says] = FAILS[(n >> 2) % FAILS.length];
    const failing = n % 4 > 1 && !w.lost && !on.some((i) => onAuto(w, i));
    const before = w.posted().length;
    if (failing)
      for (const k of keys) w.device.failing[captureOf(k).rpc] = fails;
    w.page.selection.only(byKey ? w.ids : [id]);
    if (byKey) strike(document.body, "t");
    else press(w.button(id, "captureNow")!);
    const asked = [...new Set(w.posted().slice(before))].sort();
    law(
      "one",
      same(
        asked,
        w.lost ? [] : keys.map((k) => `capture ${captureOf(k).rpc}`).sort(),
      ),
      asked,
    );
    await taken(w);
    if (w.lost) return;
    for (const k of keys) {
      w.stale.delete(k);
      w.failed.delete(k);
      if (failing) w.failed.set(k, says);
    }
  },
  async auto(w, id, n) {
    if (!isCapture(w, id)) return false;
    const was = !!w.ws.plots[id].auto;
    w.page.selection.only([id]);
    if (n % 2) strike(document.body, "r");
    else press(w.button(id, "captureAuto")!);
    expect(!!w.ws.plots[id].auto).toBe(!was);
    if (!was && !w.lost) settled(w, id);
    await taken(w);
  },
  async delay(w, id, n) {
    return (
      isCapture(w, id) &&
      w.run(id, "captureDelay", { to: CAPTURE_DELAYS[n % 4] })
    );
  },
  async shots(w, id, n) {
    if (!isCapture(w, id)) return false;
    w.run(id, "captureShots", { to: SHOT_MODES[n % 3][0] });
    if (n % 2) w.run(id, "captureCount", { to: SHOT_COUNTS[(n >> 1) % 3] });
  },
  async view(w, id, n) {
    if (!isCapture(w, id)) return false;
    // A capture without units goes by the others'.
    const none =
      same(
        items(w, id).filter((k) => k !== PHASE),
        [ANGLE],
      ) && !inSpectrum(w, id);
    const to = n % 3 ? "spectrum" : "time";
    w.notices.length = 0;
    const { disabled, value } = w.row(id, "captureView");
    w.run(id, "captureView", { to });
    if (none) {
      law(
        "noSpectrum",
        same([disabled, value, inSpectrum(w, id)], [true, NOT_TIME, false]),
        value,
      );
      law(
        "noSpectrum",
        to === "time" || same(w.notices, [NOT_TIME]),
        w.notices,
      );
    } else
      expect([!!disabled, inSpectrum(w, id)]).toEqual([
        false,
        to === "spectrum",
      ]);
  },
  // Frame by frame, in which captures come on Auto.
  async "time passes"(w) {
    const auto = w.ids.filter(
      (id) => isCapture(w, id) && w.ws.plots[id].auto && !w.lost,
    );
    for (let i = 0; i < 90; i++) {
      await w.frames(1);
      for (const id of auto)
        for (const k of items(w, id))
          law("steady", w.corner(id, k)[1] === "", w.corner(id, k));
    }
  },
  // Said once it has been under way a moment, and then how far it is read.
  async "a long capture"(w, id) {
    if (!isCapture(w, id) || w.lost || !items(w, id).length || onAuto(w, id))
      return false;
    const [k] = items(w, id),
      says = async (frames: number) => {
        await w.frames(frames);
        return w.corner(id, k)[1];
      };
    w.device.latency = 2000;
    w.page.selection.only([id]);
    press(w.button(id, "captureNow")!);
    await settle();
    w.device.latency = 100;
    const said = [await says(6), await says(24)];
    w.device.reading(captureOf(k).rpc, 100, 400);
    said.push(await says(1), await says(100));
    settled(w, id);
    law("stands", same(said, ["", "capturing…", "reading 25%", ""]), said);
  },
  async "the device lost or back"(w) {
    w.lost = !w.lost;
    // A fault the runs step around: a capture on Auto as its device went says "device gone" once the device is
    // back, until it is next asked for.
    for (const id of w.ids.filter((id) => w.ws.plots[id].auto)) {
      if (w.lost) items(w, id).forEach((k) => w.stale.add(k));
      else settled(w, id);
    }
    if (w.lost) w.device.lose();
    else w.device.find();
    await taken(w);
  },
  // Every plot selected: the time plots pause or play, and the capture plots go on.
  async space(w) {
    w.page.selection.only(w.ids);
    strike(document.body, " ");
    unpause(w);
  },
};

type Run = {
  loaded: boolean;
  steps: { name: string; on: number; n: number }[];
};
const step = fc.record({
  name: fc.constantFrom(
    ...Object.keys(STEPS),
    "a row added",
    "trigger",
    "shots",
  ),
  on: fc.nat(1),
  n: fc.nat(23),
});
const run: fc.Arbitrary<Run> = fc.record({
  loaded: fc.boolean(),
  steps: fc.array(step, { minLength: 6, maxLength: 20 }),
});
type Told = [name: string, on: number, n: number];
const story = (loaded: boolean, ...steps: Told[]): [Run] => [
  { loaded, steps: steps.map(([name, on, n]) => ({ name, on, n })) },
];
/** What random runs seldom come to. */
const STORIES = [
  // Six shots of one capture shown each way, one that takes long, and its plot emptied and given a signal.
  story(
    false,
    ["a row added", 0, 3],
    ["trigger", 0, 0],
    ["trigger", 0, 0],
    ["trigger", 0, 0],
    ["shots", 0, 1],
    ["trigger", 0, 0],
    ["view", 0, 1],
    ["shots", 0, 5],
    ["trigger", 0, 0],
    ["view", 0, 0],
    ["trigger", 0, 0],
    ["trigger", 0, 0],
    ["shots", 0, 1],
    ["a long capture", 0, 0],
    ["a chip removed", 0, 0],
    ["a row added", 0, 0],
  ),
  // Two plots of one capture on Auto at unlike delays, the second let go, and the device lost and back.
  story(
    true,
    ["time passes", 0, 0],
    ["space", 0, 0],
    ["a chip removed", 1, 0],
    ["a row added", 1, 3],
    ["auto", 1, 0],
    ["delay", 1, 0],
    ["time passes", 0, 0],
    ["a chip removed", 1, 0],
    ["the device lost or back", 0, 0],
    ["the device lost or back", 0, 0],
    ["auto", 0, 1],
  ),
  // A plot of two captures, which fails each way and takes no signal and no other kind; then both plots
  // triggered by the key, and the device lost.
  story(
    false,
    ["a row added", 0, 2],
    ["view", 0, 1],
    ["a row added", 0, 3],
    ["trigger", 0, 2],
    ["trigger", 0, 6],
    ["trigger", 0, 10],
    ["trigger", 0, 0],
    ["a row added", 0, 0],
    ["another kind", 0, 0],
    ["a row added", 1, 4],
    ["a chip removed", 1, 0],
    ["a row added", 1, 4],
    ["trigger", 0, 3],
    ["the device lost or back", 0, 0],
  ),
];

afterEach(() => {
  gone();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

it("shows on its plots what the device sends of the captures they show, and says where each stands", async () => {
  const took = new Set<string>(),
    runs = STORIES.length + Math.ceil(fc.readConfigureGlobal().numRuns! / 50);
  await fc.assert(
    fc.asyncProperty(run, async ({ loaded, steps }) => {
      const w = await open(loaded);
      await look(w);
      for (const { name, on, n } of steps) {
        if ((await STEPS[name](w, w.ids[on], n)) === false) continue;
        took.add(name);
        await settle();
        await look(w);
      }
    }),
    { examples: STORIES, numRuns: runs },
  );
  allMet(Object.keys(STEPS), took);
  lawsMet();
});

/** The page with a plot of the FID, `shots` of it taken. */
async function fidPlot(shots: number) {
  const w = await open(),
    [id] = w.ids;
  w.history.group("Prepare", () =>
    w.ws.setPlot(id, { kind: "capture", items: [chip(FID)] }),
  );
  await settle();
  for (let n = 0; n < shots; n++) {
    press(w.button(id, "captureNow")!);
    await taken(w);
  }
  await w.draw();
  return Object.assign(w, { id, cmds: w.host.commands });
}
const pop = () => document.querySelector("[data-slot=popover-content]")!;
const groups = () =>
  [...pop().querySelectorAll("[role=group]")].map((g) =>
    g.getAttribute("aria-label"),
  );
const field = (label: string) =>
  pop().querySelector<HTMLInputElement>(`input[aria-label="${label}"]`)!;
/** Escape closes the popover. */
async function closeAll() {
  strike(document.activeElement!, "Escape");
  await vi.waitFor(() => expect(pop()).toBeNull(), { interval: 1 });
}
/** Right-clicks `pv` where `at` says of its plot area, which opens the popover of the axis there. */
async function rightClick(
  pv: PlotView,
  at: (P: { x: number; y: number; w: number; h: number }) => [number, number],
) {
  const [clientX, clientY] = at(pv.geo!.plot);
  pv.overlay.dispatchEvent(
    new MouseEvent("contextmenu", {
      bubbles: true,
      cancelable: true,
      clientX,
      clientY,
      button: 2,
    }),
  );
  await settle();
}
const xAxis = (pv: PlotView) =>
  rightClick(pv, (P) => [P.x + P.w / 2, P.y + P.h + 14]);
const yAxis = (pv: PlotView) =>
  rightClick(pv, (P) => [P.x - 12, P.y + P.h / 2]);
async function typeInto(el: HTMLInputElement, value: string) {
  el.value = value;
  el.dispatchEvent(new Event("input", { bubbles: true }));
  await settle();
}
const readout = (w: World, id: string) =>
  [...w.card(id).querySelectorAll(".cursor-readout tr")].map(text);

it("shows its shots’ spectra as a spectrum does: in Hz to Nyquist, per √Hz, on log axes, its cursors and peaks in Hz", async () => {
  const w = await fidPlot(3),
    { id, cmds, page } = w,
    pv = () => w.pv(id);
  // From the x axis's popover: its View, first, Time pressed.
  await xAxis(pv());
  const views = () => [...pop().querySelectorAll('[aria-label="View"] button')];
  expect(groups()[0], "the first row").toBe("View");
  expect(views().map((b) => [text(b), b.getAttribute("aria-pressed")])).toEqual(
    [
      ["Time", "true"],
      ["Spectrum", "false"],
    ],
  );
  press(views()[1]);
  await w.draw();
  expect([w.ws.plots[id].captureView, w.label(), pv().config().kind]).toEqual([
    "spectrum",
    "View Spectrum",
    "spectrum",
  ]);
  // The popover is a spectrum's now, its View where it was.
  expect(groups().slice(0, 2), "View, then the frequencies").toEqual([
    "View",
    "Frequency range",
  ]);
  expect(groups()).toContain("Frequency scale");
  expect(text(pop().querySelector(".axis-head"))).toBe("FrequencyHz");
  const range = ["Lowest", "Highest"].map((end) =>
    Number(field(`${end} frequency shown`).value),
  );
  expect(range, "its fields read the frequencies it shows").toEqual(
    pv().xd!.map((v) => +v.toPrecision(6)),
  );
  await closeAll();
  // From one bin above zero to below Nyquist, on log axes, per √Hz.
  expect(pv().xd![1]).toBeLessThan(1 / (2 * Math.fround(5e-7)));
  expect([
    pv().logX,
    pv().logY,
    pv().axisUnits("shared"),
    pv().xKind(),
  ]).toEqual([true, true, "V/√Hz", "hz"]);
  // X cursors in Hz, kept apart from those along its x; X1 to the line.
  cmds.run("addXCursors", { on: id });
  await w.draw();
  cmds.run("x1ToPeak", { on: id });
  await w.draw();
  const cursors = w.ws.plots[id].cursors!;
  expect([cursors.f?.a, cursors.c ?? null]).toEqual([
    CAPTURES[1].shot(3).spectrum!.f[FID_PEAK - 1],
    null,
  ]);
  expect(readout(w, id).some((row) => /Hz/.test(row))).toBe(true);
  // Back to Time: its own x, its own cursors, the frequencies' range gone with them.
  cmds.run("fRange", { on: id, how: { range: [1e4, 1e5] } });
  cmds.run("captureView", { on: id, how: { to: "time" } });
  await w.draw();
  expect([
    pv().config().kind,
    w.ws.plots[id].fRange ?? null,
    pv().logX,
  ]).toEqual(["capture", null, false]);
  expect(pv().xd).toEqual([0, Math.fround(1499 * 5e-7)]);
  expect(
    page.ws.plots[id].cursors!.f!.a,
    "the spectrum’s cursors kept for it",
  ).toBe(cursors.f!.a);
});

/** The clipboard's items, each by its type, as a copy writes them from now on. */
function clipboard() {
  const written: Record<string, Blob>[][] = [];
  const write = async (items: Record<string, Blob>[]) =>
    void written.push(items);
  vi.stubGlobal("ClipboardItem", Object);
  vi.stubGlobal("navigator", { ...navigator, clipboard: { write } });
  return written;
}
/** What `blob` holds, as text. */
const read = (blob: Blob) =>
  new Promise<string>((done) => {
    const reader = new FileReader();
    reader.onload = () => done(String(reader.result));
    reader.readAsText(blob);
  });

it("goes on a plot from the command palette by name, and takes cursors, peaks, axis settings and a copy", async () => {
  const written = clipboard();
  const w = await open(),
    {
      page,
      ws,
      host: { commands: cmds },
      ids: [id],
    } = w,
    pv = w.pv(id);
  // The Signals list has them after the signals, each by its name and units, or by its RPC's name.
  const listed = [...w.list.querySelectorAll(".chip[data-key]")];
  expect(
    listed.map((row) =>
      [".sig-key", ".sig-units"].map((part) => text(row.querySelector(part))),
    ),
  ).toEqual([
    [SIGNAL, "V"],
    ["Angle", "rad"],
    ["FID", "V"],
    ["phase.capture", ""],
  ]);
  page.selection.only([id]);
  w.show(CommandPalette, { open: true, session: w.hub.session });
  await settle();
  const rows = (command: string) => [
    ...document.querySelectorAll<HTMLElement>(
      `[data-slot=command-item][data-command=${command}]`,
    ),
  ];
  // The captures after the signals, each by the name the list gives it, to add or to make a plot of.
  for (const command of ["addToPlots", "newPlot"])
    expect(rows(command).map(text), command).toEqual([
      SIGNAL,
      "Angle",
      "FID",
      "phase.capture",
    ]);
  rows("addToPlots")[2].click();
  await settle();
  expect([isCapture(w, id), items(w, id), w.label()]).toEqual([
    true,
    [FID],
    "Add FID",
  ]);
  press(w.button(id, "captureNow")!);
  await w.draw();
  // X cursors, in the capture's x, a pair in view; the readout says so in µs.
  cmds.run("addXCursors", { on: id });
  await w.draw();
  const { a, b } = ws.plots[id].cursors!.c!;
  expect(a! > pv.xd![0] && b! > a! && b! < pv.xd![1]).toBe(true);
  expect(
    page.views.of(id).live,
    "a capture plot is not paused by a cursor",
  ).toBe(true);
  expect(readout(w, id).join(" | ")).toMatch(/µs/);
  // X1 to the peak nearest it: a point of the capture higher than those about it.
  expect(cmds.row("x1ToPeak", { on: id }).disabled).toBe(false);
  cmds.run("x1ToPeak", { on: id });
  const s = w.slice(id, FID)!,
    i = s.f.indexOf(ws.plots[id].cursors!.c!.a!),
    [before, at, after] = s.a.slice(i - 1, i + 2);
  expect(i, "on a point of the capture").toBeGreaterThan(0);
  expect(
    Math.abs(at) >= Math.abs(before) && Math.abs(at) >= Math.abs(after),
  ).toBe(true);
  // The x axis's popover: the capture's x by name and unit, its range, digits and notation, and no scale.
  await xAxis(pv);
  expect(text(pop().querySelector(".axis-head"))).toBe("Times");
  expect(groups()).toEqual(
    expect.arrayContaining([
      "X range",
      "X cursors",
      "Peaks",
      "Digits",
      "Notation",
    ]),
  );
  expect(groups()).not.toContain("Frequency scale");
  await typeInto(field("Lowest x shown"), "0.0001");
  await typeInto(field("Highest x shown"), "0.0003");
  strike(field("Highest x shown"), "Enter");
  await closeAll();
  await w.draw();
  expect([ws.plots[id].fRange, pv.xd]).toEqual([
    [0.0001, 0.0003],
    [0.0001, 0.0003],
  ]);
  // Notation Exp writes its ticks so.
  cmds.run("xNotation", { on: id, how: { to: "exp" } });
  await w.draw();
  for (const tick of pv.tickLabels.filter((t) => t.axis === undefined))
    expect(tick.text).toMatch(/^\d(\.\d+)?e-\d+ s$/);
  cmds.run("xNotation", { on: id, how: { to: "auto" } });
  cmds.run("fRange", { on: id, how: { range: null } });
  await w.draw();
  expect(pv.xd).toEqual([0, Math.fround(1499 * 5e-7)]);
  // The y axis's popover: a range, its unit among those of volts, and its scale, of values, not a density's.
  await yAxis(pv);
  expect(groups()).toEqual(
    expect.arrayContaining(["Y axis range", "Y cursors", "Unit", "Y scale"]),
  );
  expect(groups()).not.toContain("Density scale");
  await closeAll();
  // The unit fixed at mV: the axis's numbers and the chip's unit follow.
  cmds.run("yUnit", { on: id, how: { key: "shared", to: -3 } });
  await w.draw();
  expect(text(w.card(id).querySelector(".trace-chip .units"))).toBe("mV");
  // Copy data: the capture as the plot shows it, its x in the capture's own name and units.
  cmds.run("copyData", { on: id });
  await settle();
  const lines = (await read(written[0][0]["text/plain"])).split("\n");
  expect(lines.slice(0, 2)).toEqual(["Capture of FID", "Time (s)\tFID (V)"]);
  expect(lines.filter((l) => /^[-\d.e]+\t[-\d.e]+$/.test(l)).length).toBe(1500);
});

it("offers on its y axis every setting a spectrum’s and a time plot’s have, and a log scale that fits what is above zero", async () => {
  const w = await fidPlot(1),
    { id, cmds, ws } = w,
    pv = w.pv(id),
    other = w.ids[1];
  /** What the y axis popover of plot `on` offers: the commands its controls run, and its groups by name. */
  const offered = async (on: string) => {
    await yAxis(w.pv(on));
    const controls = [...pop().querySelectorAll<HTMLElement>("[data-command]")];
    const got = {
      commands: controls.map((el) => el.dataset.command),
      groups: groups(),
    };
    await closeAll();
    return got;
  };
  const capture = await offered(id),
    time = await offered(other);
  asKind(w.page, other, "spectrum");
  await w.draw();
  const spectrum = await offered(other);
  const lacks = (has: typeof capture) => [
    ...has.commands.filter((c) => !capture.commands.includes(c)),
    ...has.groups.filter(
      (g) => g !== "Density scale" && !capture.groups.includes(g),
    ),
  ];
  expect(
    lacks(spectrum),
    "what a spectrum’s y axis has and a capture plot’s lacks",
  ).toEqual([]);
  expect(
    lacks(time),
    "what a time plot’s y axis has and a capture plot’s lacks",
  ).toEqual([]);
  expect(capture.groups, "a scale of values, not of a density").toContain(
    "Y scale",
  );
  // Linear until set, its values of either sign shown.
  const positive = [...w.slice(id, FID)!.a].filter((v) => v > 0);
  const reads = () => [
    ws.plots[id].captureYScale,
    pv.logY,
    pv.yBounds("shared")![0] < 0,
  ];
  expect(reads()).toEqual([undefined, false, true]);
  // Log, from its popover: the range holds the values above zero, the spectrum's scale as it was.
  await yAxis(pv);
  press(
    [...pop().querySelectorAll('[aria-label="Y scale"] button')].find(
      (b) => text(b) === "Log",
    )!,
  );
  await w.draw();
  const [lo, hi] = pv.yBounds("shared")!,
    [least, most] = [Math.min(...positive), Math.max(...positive)];
  expect([...reads(), ws.plots[other].yScale, w.label()]).toEqual([
    "log",
    true,
    false,
    "log",
    "Log y scale",
  ]);
  expect(
    lo > 0 && lo <= least && hi >= most,
    `[${lo}, ${hi}] holds the values above zero, ${least} to ${most}`,
  ).toBe(true);
  // A bound at or below zero is refused on a log axis, and said so.
  const low = pop().querySelector<HTMLInputElement>(
    '[aria-label="Y axis range"] input',
  )!;
  await typeInto(low, "-1");
  strike(low, "Enter");
  await settle();
  expect(text(pop().querySelector(".axis-error"))).toBe(
    "A log axis starts above zero",
  );
  // Linear again: its values of either sign.
  cmds.run("yScale", { on: id, how: { key: "shared", to: "linear" } });
  await w.draw();
  expect(reads()).toEqual(["linear", false, true]);
});
