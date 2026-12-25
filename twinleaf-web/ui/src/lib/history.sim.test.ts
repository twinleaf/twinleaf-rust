// What Ctrl+Z, Ctrl+Y, Back and Forward each take back (round 2, View
// history #2 to #8, round 1 #29): random runs of what a person makes, a
// plot, a signal, a cursor, a kind or a star, and of what they look at, a
// pause, a pan, a zoom or a kind, with the four presses between, over a real
// Page of two tabs on the virtual clock. The hub is a stand-in that holds
// two minutes from its start, or one once it is told to keep less, so what
// a plot showed may be gone.
//
// `World` keeps what the page showed before and after each edit, and each
// look of each tab, read off the page as each was made or pressed. The laws
// say what a press shows of that. The test fails when a step or a law never
// came up. timeview.sim.test.ts holds the gestures that move a view.
import { flushSync } from "svelte";
import { expect, it, vi } from "vitest";
import fc from "fast-check";
import { toast as sonner } from "svelte-sonner";
import { alone, gone } from "./alone.ts";
import * as clock from "./clock.ts";
import { withX, withY } from "./cursors.ts";
import { GONE, IDLE_MS } from "./history.svelte.ts";
import { presets } from "./layout.ts";
import { machine } from "./machine.ts";
import { makeTab, newPlot } from "./tabs.ts";
import type { Step as Steps } from "./machine.ts";

vi.mock("svelte-sonner");

const text = (v: unknown) => JSON.stringify(v);
/** What a person can count on. */
const LAWS = {
  undo: "Ctrl+Z takes back all that the last edit changed, or Ctrl+Y makes it again, and nothing else changes",
  cursors:
    "Time X cursors come back to a live plot with the paused view they were on, and go as it goes live again",
  named: "The notice names the edit",
  tab: "The tab the edit was made in opens, with the plots selected then",
  look: "Back shows what the last look moved as it was, and Forward as it was before Back",
  others:
    "Neither moves a plot the look did not, nor changes an edit but a kind and time X cursors",
  can: "Back and Forward can be pressed just when a plot shown was moved",
  one: "An edit is one step, whatever it changed, and what changes nothing is none",
  kept: "Back and Forward throw no edit away",
  gone: "A paused plot whose start the hub dropped starts at the oldest held, never past the newest, and a notice says so",
  quiet: "No notice says that a moment is gone while none is",
  liveX: "A plot that follows live has no time X cursors",
  refused: "An edit outside a step is refused",
  holds:
    "A plot’s view and a tab’s looks are kept just while the tabs, an undo or a redo hold them",
};
const { law, step, any, take, allMet } = machine<World, keyof typeof LAWS>(
  LAWS,
);
type Step = Steps<World>;

/** The page as one sees it, part by part, each by its plot, tab or none and its name, as text: "stars", "ID tab", "ID kind". */
type Shot = Map<string, string>;
/** What a plot shows, which a look moves, and the cursors that go with it. */
const LOOK = ["kind", "frequencies", "view"],
  MOVED = [...LOOK, "x"];
const NONE = "null",
  TIME = '"time"';
const isView = (key: string) => key.endsWith(" view");
const live = (view: string | undefined) => !!view && JSON.parse(view).live;
/** The keys of the parts that differ between `a` and `b`. */
const changes = (a: Shot, b: Shot) =>
  [...new Set([...a.keys(), ...b.keys()])].filter((k) => a.get(k) !== b.get(k));
/** Whether part `key` is one an edit changes: any but what a view shows. */
const isEdit = (key: string) => !/ (view|frequencies)$/.test(key);
/** Whether an edit made `b` of `a`. */
const edited = (a: Shot, b: Shot) => changes(a, b).some(isEdit);

/** Page `is` with all that an edit changed from `from` to `to`, or back. A view is none of that, unless it `crosses`. */
function turned(from: Shot, to: Shot, is: Shot) {
  const out = new Map(is);
  for (const k of new Set([...from.keys(), ...to.keys()])) {
    const then = to.get(k);
    if (then === undefined) out.delete(k);
    else if (
      !is.has(k) ||
      (isEdit(k) && from.get(k) !== then) ||
      crosses(k, from, to, is)
    )
      out.set(k, then);
  }
  return out;
}
/** Whether an edit takes view `key` with it: its time X cursors come back to it live, or go as it goes live again. */
function crosses(key: string, from: Shot, to: Shot, is: Shot) {
  const x = key.replace(/view$/, "x");
  if (!isView(key) || from.get(x) === to.get(x)) return false;
  return live(is.get(key)) ? to.get(x) !== NONE : live(to.get(key));
}

interface Open {
  tab: string;
  selected: string[];
}
interface Edit {
  label: string;
  was: Shot;
  now: Shot;
  open: { was: Open; now: Open };
}
interface Look {
  ids: string[];
  was: Shot;
  now: Shot;
}
interface Line {
  backs: Look[];
  forwards: Look[];
}
type Side = "was" | "now";

/** How long the hub holds samples, in seconds, and its first, in device time. */
const HELD_S = 120,
  START = 1000;
/** How many edits undo keeps. */
const KEPT = 200;

/** Tab A, three time plots and a spectrum, and tab B, one of each, on a hub that has held samples for 10 s. */
class World {
  /** The edits Ctrl+Z takes back, and those Ctrl+Y makes again, the next last. */
  made: Edit[] = [];
  undone: Edit[] = [];
  lines = new Map<string, Line>();
  /** The burst of the wheel or keys still open to more. */
  turning: { of: string; at: number; was: Shot; line: Line } | null = null;
  names = new WeakMap<object, number>();
  /** The count of all made so far, so each is of its own. */
  n = 0;
  keeps = HELD_S;
  time;
  page;

  constructor() {
    const { time, hub, page } = alone();
    const plots = (tab: number, ...kinds: ("time" | "spectrum")[]) =>
      kinds.map((k, i) => newPlot(k, "overlay", [`s.${tab}${i}`]));
    const tabs = [
      plots(0, "time", "time", "time", "spectrum"),
      plots(1, "time", "spectrum"),
    ].map((of, tab) => {
      const layout = presets.grid(of.map((p) => p.id));
      return makeTab("AB"[tab], {
        plots: Object.fromEntries(of.map((p) => [p.id, p])),
        layout,
      });
    });
    this.time = time;
    this.page = page;
    hub.now = (perf) => START + (perf - 10_000) / 1000 + 10;
    page.views.held = () => ({
      oldest: this.oldest(),
      dropped: this.oldest() > START,
      history: null,
    });
    page.ws.restore(tabs);
    page.ws.selectTab(tabs[0].id);
    this.shot();
    flushSync();
    vi.mocked(sonner).mockClear();
    vi.mocked(sonner.warning).mockClear();
  }
  get ws() {
    return this.page.ws;
  }
  get history() {
    return this.page.history;
  }
  get steps() {
    return this.page.history;
  }
  /** Device time, and the oldest the hub holds. */
  now() {
    return this.page.hub.now(clock.now());
  }
  oldest() {
    return Math.max(START, this.now() - this.keeps);
  }

  shot(): Shot {
    const out: Shot = new Map([
      ["stars", text([...this.history.favorites.names].sort())],
      ["tabs", text(this.ws.tabs.map((t) => t.id))],
    ]);
    for (const { plots, id: tab, ...rest } of this.ws.tabs) {
      out.set(`${tab} tab`, text([rest, Object.keys(plots).sort()]));
      for (const [
        id,
        { kind, fRange, cursors: { x = null, ...cursors } = {}, ...settings },
      ] of Object.entries(plots)) {
        const parts = {
          settings,
          cursors,
          kind,
          x,
          frequencies: fRange ?? null,
          view: this.showing(id),
        };
        for (const [part, v] of Object.entries(parts))
          out.set(`${id} ${part}`, text(v));
      }
    }
    return out;
  }
  /** What the view of plot `id` shows: live, without the time it is at, and paused, with the spectra it holds, by `name`. */
  showing(id: string) {
    const { spectra, ...view } = this.page.views.of(id).state();
    if (view.live) return { ...view, right: null, pausedAt: null };
    return {
      ...view,
      held: [...(spectra ?? [])].map(([key, s]) => [key, this.name(s!)]),
    };
  }
  /** The number of `spectrum`, its own from when it is first seen. */
  name(spectrum: object) {
    if (!this.names.has(spectrum)) this.names.set(spectrum, ++this.n);
    return this.names.get(spectrum);
  }
  open(): Open {
    return { tab: this.ws.activeId, selected: [...this.ws.selected] };
  }
  line(tab = this.ws.activeId) {
    if (!this.lines.has(tab)) this.lines.set(tab, { backs: [], forwards: [] });
    return this.lines.get(tab)!;
  }
  /** The plots shown that `mask` takes, the first where it takes none. */
  some(mask: number) {
    const shown = this.ws.shownIds(),
      ids = shown.filter((_, i) => mask & (1 << i));
    return ids.length ? ids : shown.slice(0, 1);
  }
  /** What toast `of` has said since it was last asked. */
  said(of: typeof sonner.warning) {
    return vi
      .mocked(of)
      .mock.calls.splice(0)
      .map(([words]) => words);
  }

  /** Holds the page to be `want`, by law `l`, but for plots `ids`, which it puts back, where the hub has dropped their start. */
  shows(l: "undo" | "look", want: Shot, ids: readonly string[] = []) {
    const is = this.shot();
    const lost = ids.filter(
      (id) =>
        is.get(`${id} kind`) === TIME &&
        this.lost(want.get(`${id} view`), is.get(`${id} view`)),
    );
    const off = changes(want, is).filter(
      (k) => !lost.some((id) => k === `${id} view`),
    );
    const theirs = off.filter(
      (k) => l === "look" && !ids.includes(k.split(" ")[0]),
    );
    const says = (keys: string[]) =>
      keys.map((k) => [k, want.get(k), is.get(k)]);
    law(l, off.length === theirs.length, says(off));
    if (l === "look") law("others", !theirs.length, says(theirs));
    const said = this.said(sonner.warning);
    law(
      lost.length ? "gone" : "quiet",
      text(said) === text(lost.length ? [GONE] : []),
      said,
    );
    return is;
  }
  /** Whether the hub has dropped where paused view `want` starts; `is` then starts at the oldest held, else like `want`. */
  lost(want: string | undefined, is: string | undefined) {
    if (!want || !is) return false;
    const { span, right, pausedAt, ...rest } = JSON.parse(want);
    const { span: s, right: r, pausedAt: p, ...now } = JSON.parse(is);
    const oldest = this.oldest(),
      newest = this.now() - this.page.views.delay;
    // One that was at the oldest held already is there but for rounding.
    if (rest.live || right - span >= oldest - (want === is ? 1e-6 : 0))
      return false;
    const starts = Math.abs(r - s - oldest) < 1e-6,
      spans = Math.abs(s - Math.min(span, newest - oldest)) < 1e-6;
    law(
      "gone",
      starts && spans && r <= p && p <= newest && text(rest) === text(now),
      [want, is, oldest, newest],
    );
    return true;
  }

  /** Notes the edit that took the page from `was` to `now`, begun with `open`. */
  makes(was: Shot, now: Shot, open: Open) {
    const { label } = this.history.undos.at(-1)!;
    this.made = [
      ...this.made,
      { label, was, now, open: { was: open, now: this.open() } },
    ].slice(-KEPT);
  }
  /** Notes a look of each tab that has plots that show other than they did in `was` and do in `now`. */
  looks(was: Shot, now: Shot) {
    for (const t of this.ws.tabs) {
      const moved = (id: string) =>
        LOOK.some(
          (part) => was.get(`${id} ${part}`) !== now.get(`${id} ${part}`),
        );
      const ids = Object.keys(t.plots).filter(
        (id) => was.has(`${id} view`) && moved(id),
      );
      if (ids.length)
        this.lines.set(t.id, {
          backs: [...this.line(t.id).backs, { ids, was, now }],
          forwards: [],
        });
    }
  }
  /** Has a person do `fn`, one gesture. */
  act(fn: () => unknown) {
    const was = this.shot(),
      open = this.open();
    this.turning = null;
    fn();
    flushSync();
    const now = this.shot();
    if (edited(was, now)) {
      // A plot that pauses for a cursor pauses before the edit that places it, so it stays paused as that is taken back.
      const pauses = (k: string) =>
        isView(k) && live(was.get(k)) && now.has(k) && !live(now.get(k));
      this.makes(
        new Map([...was].map(([k, v]) => [k, pauses(k) ? now.get(k)! : v])),
        now,
        open,
      );
      this.undone = [];
    }
    this.looks(was, now);
  }
  /** Turns the wheel, or presses a key, once over plots `ids`, a change of `kind`. */
  turn(kind: string, ids: string[], fn: () => void) {
    const of = text([this.ws.activeId, kind, ids]),
      at = clock.now();
    if (this.turning?.of !== of || at - this.turning.at >= IDLE_MS) {
      this.turning = { of, at, was: this.shot(), line: { ...this.line() } };
    }
    this.steps.burst(
      kind,
      ids.map((id) => this.page.views.of(id)),
      fn,
    );
    // The turns so far are one look, in place of that of those before.
    this.turning.at = at;
    this.lines.set(this.ws.activeId, { ...this.turning.line });
    this.looks(this.turning.was, this.shot());
  }

  /** Presses Ctrl+Z, or Ctrl+Y with `redo`. */
  undo(redo: boolean) {
    const [from, to] = redo
      ? [this.undone, this.made]
      : [this.made, this.undone];
    const [off, on]: Side[] = redo ? ["was", "now"] : ["now", "was"];
    const is = this.shot(),
      open = this.open();
    this.turning = null;
    let edit = from.pop();
    // One that Back or Forward has done meanwhile has nothing to change.
    while (edit && !edited(is, turned(edit[off], edit[on], is)))
      edit = from.pop();
    this.page.undo(redo);
    flushSync();
    const said = this.said(sonner);
    law(
      "named",
      text(said) ===
        text(edit ? [`${redo ? "Redo" : "Undo"}: ${edit.label}`] : []),
      said,
    );
    if (!edit) {
      law("tab", text(this.open()) === text(open), [open, this.open()]);
      return void this.shows("undo", is);
    }
    const want = turned(edit[off], edit[on], is),
      views = changes(want, is).filter(isView);
    const now = this.shows(
      "undo",
      want,
      views.map((k) => k.split(" ")[0]),
    );
    for (const k of views)
      if (want.has(k) && is.has(k))
        law("cursors", live(want.get(k)) === live(now.get(k)));
    this.opened(edit.open[on]);
    // The press the other way shows just what this one found.
    Object.assign(edit, { [off]: is, [on]: now });
    to.push(edit);
    this.looks(is, now);
  }
  /** Holds that the tab of `open` is open, or the first where it is gone, with those of its plots selected that show. */
  opened({ tab, selected }: Open) {
    const { ws } = this,
      opens = ws.tabs.find((t) => t.id === tab) ?? ws.tabs[0];
    const same =
      text([...ws.selected].sort()) ===
      text(selected.filter((id) => ws.shows(id)).sort());
    law("tab", ws.activeId === opens.id && same, [tab, selected, this.open()]);
  }

  /** The plots of look `s` that a press shows as `on` has them: those in the open tab, but one its first signal made a capture's since. */
  takes(s: Look, on: Side) {
    const capture = (id: string) => s[on].get(`${id} kind`) === '"capture"';
    return s.ids.filter(
      (id) =>
        this.ws.plots[id] &&
        capture(id) === (this.ws.plots[id].kind === "capture"),
    );
  }
  /** The index of the look the next press of Back or Forward takes, or -1. */
  next(by: "back" | "forward") {
    const [list, on] =
      by === "back"
        ? (["backs", "was"] as const)
        : (["forwards", "now"] as const);
    return this.line()[list].findLastIndex((s) =>
      this.takes(s, on).some((id) => this.ws.shows(id)),
    );
  }
  /** Presses Back, or Forward. */
  look(by: "back" | "forward") {
    const { backs, forwards } = this.line(),
      i = this.next(by);
    const [from, to] = by === "back" ? [backs, forwards] : [forwards, backs];
    const [off, on]: Side[] = by === "back" ? ["now", "was"] : ["was", "now"];
    const is = this.shot(),
      open = this.open(),
      edits = this.history.undos.length;
    this.turning = null;
    law("can", this.steps[by]() === i >= 0, by);
    flushSync();
    if (i < 0) return void this.shows("look", is);
    const [s] = from.splice(i, 1),
      ids = this.takes(s, on);
    const now = this.shows("look", this.looked(s[on], ids, is), ids);
    // The press the other way shows just what this one found.
    const parts = ids.flatMap((id) => MOVED.map((part) => `${id} ${part}`));
    s[off] = new Map([
      ...s[off],
      ...parts.map((k): [string, string] => [k, is.get(k)!]),
    ]);
    to.push(s);
    law(
      "one",
      this.history.undos.length === Math.min(KEPT, edits + +edited(is, now)),
      by,
    );
    if (!edited(is, now)) return;
    this.makes(is, now, open);
    law(
      "named",
      this.made.at(-1)!.label === this.label(ids, is, now),
      this.made.at(-1)!.label,
    );
  }
  /** Page `is` with plots `ids` showing what they do in `then`: live without time X cursors, and paused again with those of then. */
  looked(then: Shot, ids: readonly string[], is: Shot) {
    const want = new Map(is);
    for (const id of ids) {
      for (const part of LOOK)
        want.set(`${id} ${part}`, then.get(`${id} ${part}`)!);
      const marks = live(is.get(`${id} view`)) ? then : is;
      want.set(
        `${id} x`,
        live(then.get(`${id} view`)) ? NONE : marks.get(`${id} x`)!,
      );
    }
    return want;
  }
  /** What the edit that Back or Forward makes of plots `ids` is called: by their kind, or their time X cursors. */
  label(ids: readonly string[], is: Shot, now: Shot) {
    const kinds = ids.filter(
      (id) => is.get(`${id} kind`) !== now.get(`${id} kind`),
    );
    const goes = ids.some(
      (id) => is.get(`${id} x`) !== NONE && live(now.get(`${id} view`)),
    );
    if (!kinds.length) return goes ? "Follow live" : "Pause";
    const kind =
      now.get(`${kinds[0]} kind`) === TIME ? "Kind Time" : "Kind Spectrum";
    return kinds.length > 1 ? `${kind} (${kinds.length} plots)` : kind;
  }

  /** What holds whatever was done last. */
  rests() {
    const { history, steps, made, undone } = this,
      is = this.shot();
    const labels = (of: readonly { label: string }[]) => of.map((s) => s.label);
    law("one", history.undos.length === made.length, [
      labels(history.undos),
      labels(made),
    ]);
    law("kept", history.redos.length === undone.length, [
      labels(history.redos),
      labels(undone),
    ]);
    const can = [steps.canBack, steps.canForward];
    law(
      "can",
      text(can) === text([this.next("back") >= 0, this.next("forward") >= 0]),
      can,
    );
    const marked = [...is.keys()].filter(
      (k) =>
        isView(k) &&
        live(is.get(k)) &&
        is.get(k.replace(/view$/, "x")) !== NONE,
    );
    law("liveX", !marked.length, [marked, [...is]]);
    this.holds(is);
  }
  /** Holds that the page keeps the views of the plots, and the looks of the tabs, that page `is` or an edit has, and no others. */
  holds(is: Shot) {
    const shots = [
      is,
      ...[...this.made, ...this.undone].flatMap((e) => [e.was, e.now]),
    ];
    const held = new Set(shots.flatMap((s) => [...s.keys()]));
    const plots = [...held]
      .filter(isView)
      .map((k) => k.split(" ")[0])
      .sort();
    law(
      "holds",
      text([...this.page.views.map.keys()].sort()) === text(plots),
      plots,
    );
    for (const [tab, { backs, forwards }] of this.lines) {
      if (backs.length + forwards.length)
        law("holds", this.steps.holds(tab) === held.has(`${tab} tab`), tab);
      if (!held.has(`${tab} tab`)) this.lines.delete(tab);
    }
  }
}

/** Which of the plots shown a step acts on, a bit each. */
const mask = fc.oneof(
  fc.constantFrom(1, 1, 2, 15),
  fc.integer({ min: 1, max: 15 }),
);

const WAYS = ["pause", "pan", "zoom", "y", "frequencies"] as const;
/** Moves what plot `id` shows, some `way`. */
function move(w: World, id: string, way: (typeof WAYS)[number]) {
  const v = w.page.views.of(id),
    perf = clock.now(),
    n = ++w.n;
  if (way === "pause") v.pause(perf);
  else if (way === "pan") v.pan(-0.25, perf);
  else if (way === "zoom") v.zoom(0.5, 0.5, perf);
  else if (way === "y")
    v.yByKind = new Map([
      [
        w.ws.plots[id].kind,
        new Map([["shared", { range: [0, n], auto: false }]]),
      ],
    ]);
  else w.ws.setView(id, { fRange: [n, n * 10] });
}
const looks = step(
  "look",
  8,
  fc.record({ mask, way: fc.constantFrom(...WAYS) }),
  (w, { mask, way }) => {
    w.act(() =>
      w.steps.step(() => w.some(mask).forEach((id) => move(w, id, way))),
    );
  },
);
const follow = step(
  "follow live",
  4,
  fc.record({ mask, restore: fc.boolean() }),
  (w, { mask, restore }) => {
    w.act(() => w.steps.follow(w.some(mask), restore));
  },
);

const drags = fc.record({
  mask,
  ways: fc.array(fc.constantFrom(...WAYS, "back to where it was"), {
    minLength: 1,
    maxLength: 3,
  }),
  cursor: fc.boolean(),
  then: fc.constantFrom("let go", "let go", "undo", "back"),
});
const drag = step("drag", 3, drags, (w, { mask, ways, cursor, then }) => {
  const ids = w.some(mask);
  w.act(() => {
    const at = ids.map((id) => w.page.views.of(id).state());
    w.steps.begin();
    for (const way of ways) {
      if (way === "back to where it was")
        ids.forEach((id, i) => w.page.views.of(id).restore(at[i], clock.now()));
      else ids.forEach((id) => move(w, id, way));
      w.time.advance(IDLE_MS);
    }
    if (cursor) place(w, ids, "x");
    if (then === "let go") w.steps.end();
  });
  // Ctrl+Z and Back end the drag they come in, and its release then does nothing.
  if (then === "undo") w.undo(false);
  if (then === "back") w.look("back");
  w.steps.end();
});

const turn = fc.record({
  by: fc.constantFrom(0.5, 2, 1),
  gap: fc.constantFrom(0, 50, IDLE_MS - 1, IDLE_MS),
});
const bursts = fc.record({
  mask,
  kind: fc.constantFrom("zoom", "pan"),
  turns: fc.array(turn, { minLength: 1, maxLength: 4 }),
});
const wheel = step("wheel", 5, bursts, (w, { mask, kind, turns }) => {
  const ids = w.some(mask);
  for (const { by, gap } of turns) {
    w.time.advance(gap);
    w.turn(kind, ids, () => {
      for (const id of ids) {
        const v = w.page.views.of(id);
        if (kind === "zoom") v.zoom(by, 1, clock.now());
        else v.pan((1 - by) / 4, clock.now());
      }
    });
  }
});

const kind = step(
  "kind",
  5,
  fc.record({ mask, to: fc.constantFrom("time", "spectrum") }),
  (w, { mask, to }) => {
    w.ws.selection.only(w.some(mask));
    const on = w.ws.focusedId;
    if (on)
      w.act(() =>
        w.page.plots.commands.run("setKind", { on, from: "menu", how: { to } }),
      );
  },
);
/** Places a cursor on each of plots `ids`: one on time pauses it. */
function place(w: World, ids: string[], on: "x" | "y") {
  const { plots } = w.page,
    n = ++w.n;
  const placed = (id: string) => {
    const { cursors, kind } = plots.plot(id);
    return on === "x"
      ? withX(cursors, kind, "a", n)
      : withY(cursors, kind, "shared", "a", n);
  };
  w.steps.step(() => {
    if (on === "x") ids.forEach((id) => plots.view(id).pause(clock.now()));
    plots.cursors.set(
      `Place ${on}`,
      new Map(ids.map((id) => [id, placed(id)])),
    );
  });
}
const cursors = step(
  "cursors",
  6,
  fc.record({ mask, what: fc.constantFrom("x", "x", "y", "clear") }),
  (w, { mask, what }) => {
    const ids = w.some(mask);
    w.act(() =>
      what === "clear" ? w.page.plots.cursors.clear(ids) : place(w, ids, what),
    );
    w.time.advance(IDLE_MS);
  },
);

/** What a person makes or changes, each one edit of plot `id`. */
const EDITS: Record<string, (w: World, id: string | undefined) => unknown> = {
  legend: (w, id) =>
    id && w.page.plots.commands.run("legend", { on: id, from: "menu" }),
  star(w) {
    const names = Array.from({ length: 3 }, () => `p${++w.n}`);
    w.history.group("Star", () => w.history.favorites.pin(names, true));
  },
  split: (w, id) => id && w.page.splitPlots([id], "row"),
  // A plot's first signal says what kind of plot it is.
  fill(w) {
    const empty = w.ws.shownIds().find((id) => !w.ws.plots[id].items.length);
    const { kind, items } = newPlot("capture", "overlay", ["capture:c"]);
    if (empty)
      w.steps.step(() =>
        w.history.group("Add signal", () =>
          w.ws.setPlot(empty, { kind, items }),
        ),
      );
  },
  close: (w, id) =>
    id && w.page.closePlots(w.ws.selected.has(id) ? [...w.ws.selected] : [id]),
  // Two groups inside a group.
  resize(w) {
    const ratios = [0.2, 0.8 - 1 / (2 + ++w.n)];
    if (w.ws.layout?.type !== "split") return;
    w.history.group("Resize", () =>
      ratios.forEach((r) =>
        w.history.group("Within", () => w.ws.setRatio("", r)),
      ),
    );
  },
  move(w, id) {
    const to = w.ws.tabs.at(w.ws.activeId === w.ws.tabs[0].id ? -1 : 0)!;
    if (id) w.history.group("Move plot", () => w.ws.movePlotToTab(id, to.id));
  },
  tab: (w) => w.history.group("New tab", () => w.ws.addTab()),
  "close tab": (w) =>
    w.history.group("Close tab", () => w.ws.closeTab(w.ws.tab)),
};
const edit = step(
  "edit",
  8,
  fc.record({ mask, what: fc.constantFrom(...Object.keys(EDITS)) }),
  (w, { mask, what }) => {
    w.act(() => EDITS[what](w, w.some(mask)[0]));
    w.time.advance(IDLE_MS);
  },
);

/** What `fn` throws, as text, or nothing. */
function thrown(fn: () => unknown) {
  try {
    fn();
  } catch (e) {
    return `${e}`;
  }
  return "";
}
step("nothing", 2, mask, (w, mask) => {
  const [id] = w.some(mask),
    { history, ws } = w,
    was = w.shot(),
    { selected } = w.open(),
    { name } = ws.tab;
  w.act(() => {
    history.group("There and back", () =>
      [`${name}!`, name].forEach((as) => ws.renameTab(ws.activeId, as)),
    );
    if (id)
      history.group("The same", () =>
        ws.setPlot(id, {
          kind: ws.plots[id].kind,
          legend: ws.plots[id].legend,
        }),
      );
    const { tabs } = ws;
    const breaks = () => {
      if (id) ws.closePlot(id);
      history.favorites.pin(["broken"], true);
      throw new Error("broken");
    };
    law(
      "one",
      thrown(() => history.group("Broken", breaks)).includes("broken") &&
        ws.tabs === tabs,
    );
  });
  law(
    "one",
    !changes(was, w.shot()).length &&
      text(w.open().selected) === text(selected),
    changes(was, w.shot()),
  );
  const rename = () => ws.renameTab(ws.activeId, "?");
  for (const outside of [
    rename,
    () => w.steps.step(rename),
    () => history.favorites.pin(["?"], true),
  ]) {
    const says = thrown(outside);
    law(
      "refused",
      says.includes("outside an undo step") && !changes(was, w.shot()).length,
      says,
    );
  }
});

const times = fc.integer({ min: 1, max: 3 });
const undo = step(
  "undo",
  9,
  fc.record({ n: times, redo: fc.boolean() }),
  (w, { n, redo }) => {
    for (let i = 0; i < n; i++) {
      w.undo(redo);
      w.rests();
    }
  },
);
const back = step(
  "back",
  9,
  fc.record({ n: times, by: fc.constantFrom("back", "back", "forward") }),
  (w, { n, by }) => {
    for (let i = 0; i < n; i++) {
      w.look(by);
      w.rests();
    }
  },
);
const showing = fc.record({
  mask,
  what: fc.constantFrom("maximize", "restore", "tab", "select"),
});
const show = step("show", 4, showing, (w, { mask, what }) => {
  const { ws } = w;
  if (what === "maximize") ws.maximize(w.some(mask));
  else if (what === "restore") ws.restoreLayout();
  else if (what === "tab")
    ws.selectTab(ws.tabs[(ws.tabs.indexOf(ws.tab) + 1) % ws.tabs.length].id);
  else ws.selection.only(w.some(mask));
  flushSync();
});
const waits = fc.record({
  ms: fc.constantFrom(IDLE_MS - 1, 5000, 30_000, 200_000),
  keeps: fc.constantFrom(HELD_S, HELD_S, HELD_S, HELD_S / 2),
});
const passes = step("time passes", 4, waits, (w, { ms, keeps }) => {
  const was = w.shot();
  w.keeps = Math.min(w.keeps, keeps);
  w.time.advance(ms);
  law("undo", !changes(was, w.shot()).length);
  // Each spectrum that follows live takes the newest estimate.
  for (const [id, v] of w.page.views.map)
    if (v.live) Object.assign(v, { spectra: new Map([[id, {}]]) });
});

function run(steps: readonly Step[]) {
  const w = new World();
  try {
    for (const s of steps) {
      take(s, w);
      w.rests();
    }
    // Then all the way through both ways and back, so every step made is pressed.
    for (const redo of [false, true])
      for (let n = (redo ? w.undone : w.made).length; n > 0; n--) w.undo(redo);
    for (const t of w.ws.tabs) {
      w.ws.selectTab(t.id);
      for (const by of ["back", "forward"] as const)
        while (w.next(by) >= 0) w.look(by);
    }
    w.rests();
  } finally {
    gone();
  }
}

// The steps of the stories, on the first plot shown, the second or both.
const A = 1,
  B = 2,
  AB = 3;
const z = undo({ n: 1, redo: false }),
  y = undo({ n: 1, redo: true });
const b = back({ n: 1, by: "back" }),
  f = back({ n: 1, by: "forward" });
const x = cursors({ mask: A, what: "x" }),
  clear = cursors({ mask: A, what: "clear" });
const pause = (mask: number) => looks({ mask, way: "pause" }),
  pan = looks({ mask: A, way: "pan" });
const goes = follow({ mask: A, restore: true });
const spectrum = kind({ mask: A, to: "spectrum" });
const [legend, star, split, fill, close, away, closeTab] = [
  "legend",
  "star",
  "split",
  "fill",
  "close",
  "move",
  "close tab",
].map((what) => edit({ mask: A, what }));
const [maximize, restore, other] = (
  ["maximize", "restore", "tab"] as const
).map((what) => show({ mask: A, what }));
const wait = (ms: number, keeps = HELD_S) => passes({ ms, keeps });
/** `n` turns of the wheel at once that each zoom by `by`. */
const zoom = (mask: number, by: 0.5 | 2, n = 1) =>
  wheel({
    mask,
    kind: "zoom",
    turns: Array.from({ length: n }, () => ({ by, gap: 0 })),
  });
const panned = (mask: number) =>
  wheel({ mask, kind: "pan", turns: [{ by: 2, gap: 0 }] });
const dragged = drag({ mask: A, ways: ["pan"], cursor: true, then: "let go" });
/** What random runs come to too seldom. */
const STORIES: Step[][] = [
  // Paused, made a spectrum, live and watched: Ctrl+Z makes it a time plot, still live.
  [pause(A), spectrum, goes, wait(30_000), z, y, z],
  // X cursors on a paused plot, live, and each way back to them, and on from there.
  [x, goes, z, y, z, wait(200_000), y, z],
  [x, goes, b, z, y, b, f, z, z],
  [x, goes, zoom(A, 0.5), z, y],
  [pan, x, clear, pan, goes, z, y, z],
  [x, clear, goes, wait(200_000), z],
  // Those a spectrum holds, and those of two plots.
  [x, spectrum, goes, z, y, b],
  [
    cursors({ mask: AB, what: "x" }),
    follow({ mask: AB, restore: true }),
    z,
    y,
    b,
  ],
  // Back over a kind switch with an edit to make again, and over one of two plots.
  [spectrum, legend, z, b, y, z, z, y, y],
  [spectrum, z, b, y, z],
  [kind({ mask: AB, to: "spectrum" }), b, z, b, f],
  // Follow live to make again, which Back has done since, and the plot paused again.
  [x, b, spectrum, z, z, b, pan, y],
  // A step of two plots, one of them hidden since.
  [pause(AB), looks({ mask: B, way: "zoom" }), maximize, b, f, restore, b, b],
  // A plot closed, moved to the other tab, and brought back once the hub dropped what it showed.
  [pan, x, close, other, b, wait(200_000), z, b],
  [pause(A), away, b, other, z, b, y],
  // An empty plot that its first signal makes a capture's, which was never a spectrum.
  [split, kind({ mask: B, to: "spectrum" }), fill, b, b, z],
  // One plot at its narrowest as the other goes on, and one wider than all the hub holds.
  [zoom(A, 0.5, 12), zoom(AB, 0.5, 4), b, b],
  [wait(200_000), zoom(A, 2, 6), pause(A), goes, wait(30_000, HELD_S / 2), b],
  // Turns of two kinds, and on two plots, at once.
  [zoom(A, 0.5), panned(A), zoom(B, 0.5), panned(B), b, b, b, b],
  // A burst that ends where it began, and one that a drag, a command, Ctrl+Z or Back comes in.
  [
    wait(5000),
    pan,
    b,
    wheel({
      mask: A,
      kind: "zoom",
      turns: [
        { by: 0.5, gap: 0 },
        { by: 2, gap: 0 },
      ],
    }),
    f,
  ],
  ...[b, z, pan, dragged].map((s) => [
    legend,
    zoom(A, 0.5),
    s,
    zoom(A, 0.5),
    b,
    b,
    b,
  ]),
  [
    drag({
      mask: A,
      ways: ["pan", "back to where it was"],
      cursor: false,
      then: "let go",
    }),
  ],
  // More edits than undo keeps, so a plot and a tab closed first are gone for good.
  [pause(A), close, closeTab, ...Array.from({ length: KEPT }, () => star)],
];

it("bring back a plot closed as the page loaded, which the hub has dropped, live and without its time X cursors", () => {
  const w = new World(),
    [id] = w.ws.shownIds(),
    { page } = w;
  try {
    place(w, [id], "x");
    const { window, span, right, pausedAt, pausedHistory, yRanges } = page.views
      .of(id)
      .state();
    page.views.load(
      new Map([
        [
          id,
          {
            live: false,
            window,
            span,
            right,
            pausedAt: pausedAt!,
            pausedHistory,
            yRanges,
          },
        ],
      ]),
      clock.now(),
    );
    page.closePlots([id]);
    w.time.advance(200_000);
    w.steps.settle(clock.now());
    page.undo(false);
    flushSync();
    expect([
      page.views.of(id).live,
      w.ws.plots[id].cursors,
      w.said(sonner.warning),
    ]).toEqual([true, undefined, []]);
  } finally {
    gone();
  }
});

it("take back what was made, by Ctrl+Z, and what was looked at, by Back, each and nothing else", () => {
  const runs = fc.property(
    fc.array(any(), { minLength: 1, maxLength: 30, size: "max" }),
    run,
  );
  const { numRuns }: fc.Parameters<unknown> = fc.readConfigureGlobal();
  fc.assert(runs, {
    examples: STORIES.map((s): [Step[]] => [s]),
    numRuns: STORIES.length + numRuns!,
  });
  allMet();
}, 60_000);
