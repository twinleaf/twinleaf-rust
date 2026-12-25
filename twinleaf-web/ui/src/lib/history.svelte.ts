// The one list of steps a person goes back through. Ctrl+Z and Ctrl+Y go
// through what they made: the tabs, their plots and layout, the cursors on
// the plots, and the starred properties. Back and Forward, on each plot, go
// through what they looked at in the open tab: what its plots' Views show,
// their view fields (tabs.ts VIEW_FIELDS) and their kinds.
//
// A gesture is one step, whatever it passes through: a command (`step`), a
// drag (`begin` to `end`), and turns of the wheel or keys of one kind on the
// same plots, each less than IDLE_MS after the last (`burst`). Every edit
// runs inside `group`, itself a step: History has the Workspace and the
// Favorites refuse, in development, one made outside. A step that made an
// edit is one of `undos`, and one that moved plots is one of Back's; a kind
// switch, and Follow live over time X cursors, are both. A step that leaves
// all as it was is neither, and takes nothing from redo or Forward.
//
// An undo or a redo changes what its edit changed and nothing else: a plot
// moved since stays where it is. One edit goes with a view. A plot that
// follows live has no time X cursors, which mark moments that scroll away:
// going live takes them, by an edit. So a live plot they come back to shows
// the paused view they were on, and one that went live with them goes live
// again.
//
// Back and Forward go to the nearest step that moved a plot shown, and show
// each of its plots still in the tab as it was, and can be pressed just when
// there is such a step. They change no edit but a plot's kind and
// the time X cursors that going live took, by an edit of their own that
// Ctrl+Z takes back and that leaves redo its steps.
//
// Each press leaves its step with the page as it was before the press, so
// the press the other way shows just that. A paused plot whose start the hub
// has dropped since starts at the oldest time held, and a notice says so.

import { SvelteMap } from "svelte/reactivity";
import * as clock from "./clock.ts";
import { KINDS, kindsFor } from "./constants.ts";
import { hasTimeX, withTimeX } from "./cursors.ts";
import { counted } from "./menus.ts";
import { sameView } from "./plot.ts";
import { VIEW_FIELDS } from "./tabs.ts";
import { toast } from "./toast.svelte.ts";
import type { Favorites } from "./favorites.svelte.ts";
import type { View, ViewState } from "./plot.ts";
import type { Snapshot } from "./selection.svelte.ts";
import type { Plot, Tab } from "./tabs.ts";
import type { Views } from "./views.ts";
import type { Workspace } from "./workspace.svelte.ts";

/** What one plot shows: its View's `state`, and the plot, for its kind, its view fields and its time X cursors. */
interface Look {
  view: ViewState;
  plot: Plot;
}
/** What the plots that have a View show, by plot id. */
type Looks = ReadonlyMap<string, Look>;

/** The page as an edit's step keeps it: the tabs, the frozen value they are, the starred names, and what every plot shows. */
interface Edited {
  tabs: readonly Tab[];
  favorites: string[];
  looks: Looks;
}
/** The open tab and its selection. */
type Selected = Snapshot & { tab: string };

export interface Step {
  label: string;
  before: Edited;
  after: Edited;
  selBefore: Selected;
  selAfter: Selected;
}
/** The plots of a tab that one gesture moved. */
interface Moved {
  before: Looks;
  after: Looks;
}
/** A tab's steps: those Back goes through, oldest first, and Forward, the next last. */
interface Line {
  backs: readonly Moved[];
  forwards: readonly Moved[];
}
type Side = "before" | "after";

/** How long, in ms, wheel turns or keys rest before the next is a step of its own. */
export const IDLE_MS = 500;
/** The notice for a view whose start the hub has dropped. */
export const GONE = "That moment is gone: showing the oldest data held";
/** How many steps undo keeps, and Back for each tab. */
const EDITS = 200,
  MOVES = 100;

/** The edits of a page as text, to compare: without view fields. */
const edits = ({ tabs, favorites }: Edited) =>
  JSON.stringify([tabs, favorites], (k, v) =>
    VIEW_FIELDS.has(k as keyof Plot) ? undefined : v,
  );
const fieldsOf = (plot: Plot): Partial<Plot> =>
  Object.fromEntries([...VIEW_FIELDS].map((f) => [f, plot[f]]));
/** Whether `a` and `b` show the same. */
const same = (a: Look, b: Look) =>
  a.plot.kind === b.plot.kind &&
  sameView(a.view, b.view) &&
  JSON.stringify(Object.values(fieldsOf(a.plot))) ===
    JSON.stringify(Object.values(fieldsOf(b.plot)));
/** `tabs` with each plot as `fn` gives it: `tabs` itself, and each tab of them, where that changes nothing of it. */
function withPlots(
  tabs: readonly Tab[],
  fn: (plot: Plot) => Plot,
): readonly Tab[] {
  const next = tabs.map((t) => {
    const plots = Object.fromEntries(
      Object.entries(t.plots).map(([id, p]) => [id, fn(p)]),
    );
    return Object.keys(plots).some((id) => plots[id] !== t.plots[id])
      ? { ...t, plots }
      : t;
  });
  return next.some((t, i) => t !== tabs[i]) ? next : tabs;
}

export class History {
  /** The steps undo goes back through, oldest first. */
  undos = $state.raw<readonly Step[]>([]);
  /** The steps redo goes forward through, the next last. */
  redos = $state.raw<readonly Step[]>([]);
  #lines = new SvelteMap<string, Line>(); // by tab id
  /** A count of the gestures that moved a view, read reactively: a View holds a y range with no word of it, so what views show is kept again as this changes. */
  gestures = $state(0);
  #editing = false;
  /** What the plots showed as the gesture under way began. */
  #held: Looks | null = null;
  /** The burst open to more: what the plots showed, and the tab's steps, as it began. */
  #burst: { of: string; at: number; was: Looks; line: Line } | null = null;

  declare ws: Workspace;
  declare favorites: Favorites;
  /** The Views of the plots of `ws`, which their PlotHost gives. */
  views: Views | null = null;

  constructor(ws: Workspace, favorites: Favorites) {
    this.ws = ws;
    this.favorites = favorites;
    if (import.meta.env?.DEV) {
      ws.guard = favorites.guard = () => {
        if (!this.#editing)
          throw new Error(
            "an edit outside an undo step: run it in history.group",
          );
      };
    }
  }

  /** What undo would take back, or null. */
  get undoLabel() {
    return this.undos.at(-1)?.label ?? null;
  }
  /** Whether Back would change what the open tab shows. */
  get canBack() {
    return this.#next("backs", "before") >= 0;
  }
  /** Whether Forward would change what the open tab shows. */
  get canForward() {
    return this.#next("forwards", "after") >= 0;
  }

  /** Runs `fn` as one step, and returns what it returns; inside a drag or another step, as part of that. */
  step<T>(fn: () => T): T {
    if (this.#held) return fn();
    this.begin();
    try {
      return fn();
    } finally {
      this.end();
    }
  }

  /**
   * Runs `fn` as one edit named `label`, kept if it changed anything, and
   * returns what it returns. A group inside a group is part of the outer.
   * When `fn` throws, what it changed is put back, and the error goes on.
   */
  group<T>(label: string, fn: () => T): T {
    return this.#editing ? fn() : this.step(() => this.#edit(label, [], fn));
  }

  /**
   * Runs `fn`, a wheel turn or a key that makes a change of `kind` to the
   * views `targets`, as part of the burst before it or as the first of one,
   * and returns what it returns.
   */
  burst<T>(kind: string, targets: readonly View[], fn: () => T): T {
    if (this.#held) return fn();
    const tab = this.ws.activeId,
      at = clock.now(),
      open = this.#burst;
    const ids = [...this.views!.map]
        .filter(([, v]) => targets.includes(v))
        .map(([id]) => id),
      of = [tab, kind, ...ids].join();
    const more = open?.of === of && at - open.at < IDLE_MS;
    const burst = more
      ? { ...open, at }
      : { of, at, was: this.#looks(), line: this.#line(tab) };
    this.#held = burst.was;
    try {
      return fn();
    } finally {
      // The turns so far are one step, in place of that of those before.
      this.#lines.set(tab, burst.line);
      this.end();
      this.#burst = burst;
    }
  }

  /** Starts a gesture held down, as a drag, which `end` makes one step. */
  begin() {
    this.end();
    this.#burst = null;
    this.#held = this.#looks();
  }

  /** Ends the gesture `begin` started, a step of each tab it moved plots of. */
  end() {
    const was = this.#held;
    if (!was) return;
    this.#held = null;
    const now = this.#looks();
    for (const t of this.ws.tabs) {
      const ids = Object.keys(t.plots).filter(
        (id) => was.has(id) && now.has(id) && !same(was.get(id)!, now.get(id)!),
      );
      const [before, after] = [was, now].map(
        (looks) => new Map(ids.map((id) => [id, looks.get(id)!])),
      );
      if (!ids.length) continue;
      this.#lines.set(t.id, {
        backs: [...this.#line(t.id).backs.slice(1 - MOVES), { before, after }],
        forwards: [],
      });
      this.gestures++;
    }
  }

  /**
   * Has the views of plots `ids` follow the newest samples again, as one
   * edit, each back at its window with `restore`, else on at the span it
   * shows (View `follow`).
   */
  follow(ids: readonly string[], restore?: boolean) {
    this.group("Follow live", () => {
      for (const id of ids) {
        this.views!.of(id).follow(restore);
        this.ws.setPlot(id, withTimeX(this.ws.plots[id]));
      }
    });
  }

  /**
   * Ends loading the plots kept paused, once the hub has said what it
   * holds, at page time `perf` (Views `settle`): each that still holds what
   * it shows stays paused with its cursors; each other follows live at its
   * window. That is the load's end and no step, so its time X cursors go
   * from every step too, and no undo or redo brings them back.
   */
  settle(perf: number) {
    const gone = this.views!.settle(perf);
    if (!gone.length) return;
    for (const id of gone) this.views!.of(id).follow(true);
    const settled = (tabs: readonly Tab[]) =>
      withPlots(tabs, (p) => (gone.includes(p.id) ? withTimeX(p) : p));
    for (const e of [...this.undos, ...this.redos].flatMap((s) => [
      s.before,
      s.after,
    ]))
      e.tabs = settled(e.tabs);
    this.ws.restore(settled(this.ws.tabs));
  }

  /** Takes back the last edit, and returns its label, or null when there is none. */
  undo() {
    this.end();
    return this.step(() => this.#press("undos", "redos", "after", "before"));
  }
  /** Does again the edit undo took back last, and returns its label, or null when there is none. */
  redo() {
    this.end();
    return this.step(() => this.#press("redos", "undos", "before", "after"));
  }
  /** Shows what the newest step that moved a plot shown in the open tab moved, as it was before; says whether there was one. */
  back() {
    return this.#go("backs", "forwards", "after", "before");
  }
  /** Shows again what Back went back past last; says whether there was any. */
  forward() {
    return this.#go("forwards", "backs", "before", "after");
  }

  /**
   * Plots `ids` are in the tabs again, as an undo brings back a plot closed:
   * each of the open tab's shows its view as Back shows one, as the hub may
   * have dropped where it starts.
   */
  returned(ids: readonly string[]) {
    const here = [...this.#looks()].filter(
      ([id]) => ids.includes(id) && this.ws.plots[id],
    );
    if (here.length) this.#show(here);
  }

  /** The ids of every tab and every plot the tabs hold, or an undo or a redo would bring back. */
  held() {
    const all = [
      this.ws.tabs,
      ...[...this.undos, ...this.redos].flatMap((s) => [
        s.before.tabs,
        s.after.tabs,
      ]),
    ].flat();
    return {
      tabs: new Set(all.map((t) => t.id)),
      plots: new Set(all.flatMap((t) => Object.keys(t.plots))),
    };
  }
  /** Lets go of Back's steps of every tab not in `tabs`, by id: `held`'s. */
  prune(tabs: ReadonlySet<string>) {
    for (const tab of [...this.#lines.keys()])
      if (!tabs.has(tab)) this.#lines.delete(tab);
  }
  /** Whether it keeps Back's steps of tab `tab`. */
  holds(tab: string) {
    return this.#lines.has(tab);
  }

  /** Runs `fn` as `group` does; an edit it makes leaves `redos` to redo. */
  #edit<T>(label: string, redos: readonly Step[], fn: () => T): T {
    const before = this.#read(),
      selBefore = this.#selection();
    let done = false;
    this.#editing = true;
    try {
      const out = fn();
      done = true;
      return out;
    } finally {
      const after = this.#read();
      if (!done) this.#turn(after, before, selBefore);
      this.#editing = false;
      if (done && edits(before) !== edits(after)) {
        this.undos = [
          ...this.undos.slice(1 - EDITS),
          { label, before, after, selBefore, selAfter: this.#selection() },
        ];
        this.redos = redos;
      }
    }
  }

  /** Takes the last step of `from` that has something to change from its side `off` to its side `on`, and moves it to `to`. */
  #press(from: "undos" | "redos", to: "undos" | "redos", off: Side, on: Side) {
    const was = this.#read();
    // One that Back or Forward has done since has nothing left to change, and goes.
    const i = this[from].findLastIndex(
        (s) => edits(was) !== edits({ ...was, ...this.#turned(s[off], s[on]) }),
      ),
      step = this[from][i];
    this[from] = this[from].slice(0, Math.max(i, 0));
    if (!step) return null;
    this.#editing = true;
    this.#turn(
      step[off],
      step[on],
      on === "before" ? step.selBefore : step.selAfter,
    );
    this.#editing = false;
    Object.assign(step, { [off]: was, [on]: this.#read() });
    this[to] = [...this[to], step];
    return step.label;
  }

  /**
   * The tabs and the stars with what differs from `from` to `to` changed: a
   * plot's view fields stay, and its kind and time X cursors where those
   * are the same in both.
   */
  #turned(from: Edited, to: Edited) {
    const now = this.#looks(),
      starred = from.favorites.join() !== to.favorites.join();
    const tabs = withPlots(to.tabs, (p) => {
      const is = now.get(p.id)?.plot,
        was = from.looks.get(p.id)?.plot;
      if (!is || !was) return p;
      const next = withTimeX(was, p) === was ? withTimeX(p, is) : p;
      const kind = was.kind === p.kind ? is.kind : p.kind,
        moved = [...VIEW_FIELDS].some((f) => is[f] !== p[f]);
      return moved || kind !== p.kind
        ? { ...next, ...fieldsOf(is), kind }
        : next;
    });
    return {
      tabs,
      favorites: starred ? to.favorites : [...this.favorites.names].sort(),
    };
  }

  /** Makes the page what `#turned` gives, and opens the tab of `sel` with its plots selected. */
  #turn(from: Edited, to: Edited, sel: Selected) {
    const now = this.#looks(),
      { tabs, favorites } = this.#turned(from, to);
    this.ws.restore(tabs);
    if (from.favorites.join() !== to.favorites.join())
      this.favorites.set(favorites);
    this.ws.selectTab(
      (this.ws.tabs.find((t) => t.id === sel.tab) ?? this.ws.tabs[0]).id,
    );
    this.ws.selection.restore(sel);
    // Time X cursors that came back to a live plot, or went as it went live, take its view with them.
    this.#put(
      [...this.#looks()].flatMap<[string, Look]>(([id, { view, plot }]) => {
        const then = to.looks.get(id),
          has = hasTimeX(plot.cursors),
          had = hasTimeX(now.get(id)?.plot.cursors);
        return then && (view.live ? has : then.view.live && had && !has)
          ? [[id, { view: then.view, plot }]]
          : [];
      }),
    );
  }

  /** The index in the open tab's `list` of the newest step whose `side` has a plot shown, or -1. */
  #next(list: keyof Line, side: Side) {
    const shown = this.ws.shownIds();
    return this.#line(this.ws.activeId)[list].findLastIndex((s) =>
      shown.some((id) => this.#takes(id, s[side].get(id))),
    );
  }
  /**
   * Whether plot `id` of the open tab can show `look`: one that its first
   * signal made another kind of plot (tabs.ts `joined`) has no way back to
   * its view of before.
   */
  #takes(id: string, look: Look | undefined) {
    const plot = this.ws.plots[id];
    return (
      !!look &&
      !!plot &&
      kindsFor(plot.kind).some(([kind]) => kind === look.plot.kind)
    );
  }
  /** Shows the open tab's step `#next(from)` as its side `on` has it, and moves it to `to`. */
  #go(from: keyof Line, to: keyof Line, off: Side, on: Side) {
    this.begin();
    const was = this.#held!,
      i = this.#next(from, on),
      line = this.#line(this.ws.activeId),
      step = line[from][i];
    if (step) {
      const here = [...step[on]].filter(([id, look]) => this.#takes(id, look));
      this.#show(here);
      const moved = {
        ...step,
        [off]: new Map([
          ...step[off],
          ...here.map(([id]): [string, Look] => [id, was.get(id)!]),
        ]),
      };
      this.#lines.set(this.ws.activeId, {
        ...line,
        [from]: line[from].toSpliced(i, 1),
        [to]: [...line[to], moved],
      });
    }
    // What it moved is no step of Back's.
    this.#held = null;
    return !!step;
  }

  /**
   * Shows plots of the open tab as `here` has them, by one edit where that
   * switches a kind, or takes the time X cursors of one that goes live or
   * brings back those of one that pauses again.
   */
  #show(here: readonly [string, Look][]) {
    const { plots } = this.ws,
      switched = here.filter(([id, { plot }]) => plot.kind !== plots[id].kind);
    const goes = here.some(
      ([id, { view }]) => view.live && hasTimeX(plots[id].cursors),
    );
    let label = goes ? "Follow live" : "Pause";
    if (switched.length)
      label = `Kind ${KINDS.find(([kind]) => kind === switched[0][1].plot.kind)![1]}`;
    if (switched.length > 1) label += ` (${counted(switched.length, "plot")})`;
    this.#edit(label, this.redos, () => {
      for (const [id, { view, plot }] of here) {
        const x = this.views!.get(id)!.live ? plot : plots[id];
        this.ws.setPlot(id, {
          ...withTimeX(plots[id], view.live ? undefined : x),
          kind: plot.kind,
        });
        this.ws.setView(id, fieldsOf(plot));
      }
      this.#put(here);
    });
  }

  /**
   * Shows the views of `looks`, a paused time plot's no earlier than the hub
   * holds (View `startHeld`), with the notice where that moved one.
   */
  #put(looks: readonly [string, Look][]) {
    let lost = false;
    for (const [id, { view, plot }] of looks) {
      const v = this.views!.get(id)!;
      v.restore(view, clock.now());
      lost = (plot.kind === "time" && v.startHeld(clock.now())) || lost;
    }
    if (lost) toast.warning(GONE);
  }

  #line(tab: string): Line {
    return this.#lines.get(tab) ?? { backs: [], forwards: [] };
  }
  #looks(): Looks {
    const plots = this.ws.tabs.flatMap((t) => Object.values(t.plots));
    return new Map(
      plots.flatMap<[string, Look]>((plot) => {
        const view = this.views?.get(plot.id)?.state();
        return view ? [[plot.id, { view, plot }]] : [];
      }),
    );
  }
  #read(): Edited {
    return {
      tabs: this.ws.tabs,
      favorites: [...this.favorites.names].sort(),
      looks: this.#looks(),
    };
  }
  #selection(): Selected {
    return { tab: this.ws.activeId, ...this.ws.selection.snapshot() };
  }
}
