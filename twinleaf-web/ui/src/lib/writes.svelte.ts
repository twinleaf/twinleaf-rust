// What the page writes to devices and runs on them, and what it shows of
// that. One DeviceWrites serves the page, so every panel that shows a row
// shows the same. It holds the Cells of the hub's session: what each cell
// shows beside what its device announces, and each device's outcome of its
// last call; a new session starts them empty. And it holds the one notice
// of device writes, which belongs to the write or Revert started last: one
// started earlier that answers later changes its cells, never the notice.
//
// A write offers Revert for REVERT_MS, kept while the pointer is on the
// notice. Revert writes each device's old value back where the device is
// checked and still shows the value written, and leaves any other device
// as it is, saying so. A device whose old value was unknown, as no value
// showed or a call of it was waiting for its answer, has no Revert, and
// the notice says so. Revert goes when its notice closes, when another
// write or Revert starts, and when a device written disconnects or
// reconnects, or the hub does. A run of actions reports with a notice of
// its own, with no Revert. Nothing here is an undo step: Ctrl+Z never
// writes to a device. Nor does it take back an edit made before the last
// write or run of actions while its notice shows, or before a write while
// its Revert is offered: it says why instead (`undo`). What the notices say
// is words.ts's.
//
// Every write, Revert and run asks a person first where a device it
// reaches marks the entry for the value sent (properties.ts `asks`): a
// Revert by the old value it puts back, so one that turns a switch back on
// asks where turning it on does. A run of several actions asks once,
// listing them. The question waits in `asking` until `answer`, nothing
// sent before a yes. A Revert's notice stays open while its question
// waits. A yes acts on what was asked: the rows, values and devices of a
// write or a run as it was asked, and the old values and devices Revert
// named as it was pressed, or nothing once that Revert has gone. A question
// asked while another waits takes its place, as a no to the first. What
// the questions say is words.ts's too.

import { SvelteMap } from "svelte/reactivity";
import { asks, sameShown } from "./properties.ts";
import * as words from "./words.ts";
import type { DeviceResult, Left, Notice } from "./words.ts";
import type { Outcome } from "./protocol.ts";
import type { Device, Session } from "./session.svelte.ts";
import type { Hub } from "./hub.svelte.ts";
import type { Step } from "./history.svelte.ts";
import * as clock from "./clock.ts";

/** What one device made of a call or a read of one row. */
interface Answer {
  state: Outcome["state"];
  value?: unknown;
  error?: string;
}
/** An `Answer` to a call, of the device at `route`. */
type Result = Answer & { route: string; name: string };

/** A row a write reaches, on `devices`. */
export interface Edit {
  name: string;
  devices: Device[];
}

/** The notice of a write or Revert; `revert` is whether it was made offering Revert. */
export type WriteNotice = Notice & { revert: boolean };

/** What shows the notices: `open` shows `notice`, or shows it anew, `close` takes it away, and `report` shows a run's report as a notice of its own. */
export interface Present {
  open(): void;
  close(): void;
  report(level: Notice["level"], text: string, detail: string[]): void;
}

/** What one write changed on one device. */
interface Entry {
  device: Device;
  /** The device's `connections` as it was written. */
  connections: number;
  name: string;
  old: unknown;
  wrote: unknown;
}

/** A Revert offered. */
interface Offer {
  session: Session;
  rows: string[];
  toggle: boolean;
  entries: Entry[];
  why: "revert";
  /** As `Done` has them. */
  edits: readonly Step[];
  held: boolean;
}

/** A write with no Revert or a run of actions, as Ctrl+Z holds for it. */
interface Done {
  why: "unknown" | "action";
  /** The steps undo could take back as it started. */
  edits: readonly Step[];
  /** Whether a Ctrl+Z took nothing back for it since. */
  held: boolean;
  /** The page time a run's hold ends. */
  until: number;
}

/** What Revert does now: the entries it puts back, those it leaves, and a call per row and old value. */
interface Plan {
  back: Entry[];
  left: Left[];
  groups: (Edit & { text: string })[];
}

type Question = ReturnType<typeof words.confirmAsk>;

/** How long a write's notice offers Revert, in ms, the pointer off it. */
export const REVERT_MS = 10_000;
/** How long a notice with no Revert stays, in ms, the pointer off it. */
export const NOTICE_MS = 5_000;
/** How long a cell shows that a call took, in ms. */
export const OK_MS = 1500;
/** How long Revert is marked after a Ctrl+Z it answers, in ms. */
export const POINT_MS = 1500;

const key = (route: string, name: string) => `${route}\u0000${name}`;
/** Value `v` as a write sends it. */
const asText = (v: unknown) => (typeof v === "string" ? v : JSON.stringify(v));
/** Whether a value is known: an old value that is not has no Revert. */
const known = (v: unknown) => v !== undefined && v !== null;
const unique = <T>(items: T[]) => [...new Set(items)];
/** How many devices `devices` are, each counted once. */
const countOf = (devices: { route: string }[]) =>
  new Set(devices.map((d) => d.route)).size;
/** Whether a call of `name` with `text`, or a run for none, asks first: its entry on one of `devices` is marked so. */
const marked = (name: string, text: string | undefined, devices: Device[]) =>
  devices.some((d) => {
    const rpc = d.table?.rpcs.find((r) => r.name === name);
    return !!rpc && asks(rpc, text);
  });

/**
 * What the cells of one hub's session show beside what the devices
 * announce. For each device and row: the calls of it waiting for an
 * answer, each showing the value it sends until it is answered, the
 * newest over the rest; the value the last that took came back with,
 * shown until the device announces anew; a value read on request; and the
 * device's outcome of its last call.
 */
class Cells {
  /** By key. `seen` is how many times the device's announced value had changed as the call was sent (Device `changes`). */
  written = new SvelteMap<
    string,
    {
      pending: { id: number; text: string; seen: number }[];
      settled: { value: unknown; seen: number } | null;
    }
  >();
  reads = new SvelteMap<string, unknown>();
  /** By key, the outcome of call `id`, busy until it is answered. */
  outcomes = new SvelteMap<
    string,
    { state: Outcome["state"] | "busy"; error?: string; id: number }
  >();
  #ids = 0;
  declare session: Session;

  constructor(session: Session) {
    this.session = session;
  }

  /** The value shown for `name` on device `d`, or undefined when none is known. */
  valueOf(d: Device, name: string) {
    const k = key(d.route, name),
      w = this.written.get(k),
      announced = d.values.get(name);
    if (w?.pending.length) return w.pending.at(-1)!.text;
    if (w?.settled && d.changes(name) === w.settled.seen)
      return w.settled.value;
    return announced !== undefined ? announced : this.reads.get(k);
  }

  /** The value shown for `name` on device `d` when no call of it waits for its answer; else undefined, as nobody knows it yet. */
  settled(d: Device, name: string) {
    return this.written.get(key(d.route, name))?.pending.length
      ? undefined
      : this.valueOf(d, name);
  }

  /**
   * Calls `name` with `text` on `devices` through `hub`, showing the value
   * sent while it waits when `writes`, and each device's outcome, and
   * returns the results. A value
   * that took shows until the device announces anew; one that may have, as
   * no answer came, shows what the device announces; one that did not take
   * leaves the cell as it was.
   */
  async call(
    hub: Pick<Hub, "call">,
    name: string,
    text: string,
    devices: Device[],
    writes: boolean,
  ) {
    const id = ++this.#ids;
    for (const d of devices) {
      const k = key(d.route, name);
      this.outcomes.set(k, { state: "busy", id });
      if (writes) {
        const w = this.written.get(k) ?? { pending: [], settled: null };
        this.written.set(k, {
          ...w,
          pending: [...w.pending, { id, text, seen: d.changes(name) }],
        });
      }
    }
    let results: (Answer & { route: string })[];
    try {
      results = (
        await hub.call(
          name,
          text,
          devices.map((d) => d.route),
        )
      ).results;
    } catch (error) {
      results = devices.map((d) => ({
        state: "unknown",
        route: d.route,
        error: (error as Error).message,
      }));
    }
    for (const r of results) {
      const k = key(r.route, name);
      if (writes) {
        const w = this.written.get(k)!;
        const sent = w.pending.find((p) => p.id === id)!;
        const settled =
          r.state === "ok"
            ? { value: r.value ?? text, seen: sent.seen }
            : r.state === "unknown"
              ? null
              : w.settled;
        this.written.set(k, {
          pending: w.pending.filter((p) => p !== sent),
          settled,
        });
      } else if (r.state === "ok" && known(r.value)) this.reads.set(k, r.value);
      // A cell shows the outcome of its newest call.
      if (this.outcomes.get(k)?.id !== id) continue;
      this.outcomes.set(k, { state: r.state, error: r.error, id });
      if (r.state === "ok")
        clock.after(
          OK_MS,
          () => this.outcomes.get(k)?.id === id && this.outcomes.delete(k),
        );
    }
    return results.map((r) => ({ ...r, name }));
  }
}

/**
 * A notice open for a time, kept while the pointer is on it. `present`
 * opens it and closes it, and `ended` runs as it goes, by its time or by
 * the person.
 */
class TimedNotice {
  /** What it says, or null while closed. */
  value = $state.raw<WriteNotice | null>(null);
  #timer: clock.Cancel | null = null;
  #left = 0;
  #since = 0;
  #hovered = false;
  #kept = false;

  declare present: Present;
  declare ended: () => void;

  constructor(present: Present, ended: () => void) {
    this.present = present;
    this.ended = ended;
  }

  /** Shows `value` in place of the one before, for `ms` the pointer is off it. */
  show(value: WriteNotice, ms: number) {
    this.value = value;
    this.present.open();
    this.#left = ms;
    this.#start();
  }
  /** The pointer came onto the notice, `on`, or left it. */
  hover(on: boolean) {
    if (on === this.#hovered) return;
    this.#hovered = on;
    this.#pause();
  }
  /** A question about the notice waits, `on`, or was answered: it stays while one waits. */
  keep(on: boolean) {
    if (on === this.#kept) return;
    this.#kept = on;
    this.#pause();
  }
  /** Stops its time while the pointer is on it or a question waits, else runs it on. */
  #pause() {
    if (this.#hovered || this.#kept) {
      if (this.#timer !== null) this.#left -= clock.now() - this.#since;
      this.#stop();
    } else this.#start();
  }
  /** Takes the notice away, closing it when `close`, as the person closed it otherwise. */
  end(close: boolean) {
    this.#stop();
    this.#hovered = false;
    this.#kept = false;
    this.ended();
    if (!this.value) return;
    this.value = null;
    if (close) this.present.close();
  }
  #start() {
    this.#stop();
    if (this.#hovered || this.#kept || !this.value) return;
    this.#since = clock.now();
    this.#timer = clock.after(this.#left, () => this.end(true));
  }
  #stop() {
    clock.cancel(this.#timer);
    this.#timer = null;
  }
}

export class DeviceWrites {
  /** The cells of the hub's session, or null before any. */
  #cells = $state.raw<Cells | null>(null);
  /** What Revert puts back, and Ctrl+Z holds for while it is offered. */
  #offer = $state.raw<Offer | null>(null);
  /**
   * The last write that took on a device with no Revert, as no old value
   * was known, or run of actions that ran on one. A run's hold ends
   * NOTICE_MS after it reports; a write's goes with its notice. A run
   * leaves the Revert offered before it, which holds once the run's hold
   * has ended.
   */
  #done = $state.raw<Done | null>(null);
  /** The question waiting for a person, or null. */
  asking = $state.raw<Question | null>(null);
  /** Answers the question waiting, yes or no; null while none waits. */
  #answer: ((yes: boolean) => void) | null = null;
  /** Whether Revert is marked, for POINT_MS after a Ctrl+Z that took nothing back. */
  pointed = $state(false);
  #pointing: clock.Cancel | null = null;
  /** The number of the write or Revert started last, whose notice shows. */
  #latest = 0;
  #notice: TimedNotice;
  declare hub: Pick<Hub, "session" | "call" | "read">;
  declare present: Present;
  declare checked: (route: string) => boolean;
  declare edits: () => readonly Step[];

  /**
   * `hub` is the page's Hub, whose `call` and `read` reach the devices.
   * `present` shows the notices. `checked(route)` says whether
   * the panels show the device at `route`, as Revert writes to no other.
   * `edits()` gives the steps undo can take back, History's `undos`.
   */
  constructor(
    hub: Pick<Hub, "session" | "call" | "read">,
    present: Present,
    {
      checked = () => true,
      edits = () => [],
    }: {
      checked?: (route: string) => boolean;
      edits?: () => readonly Step[];
    } = {},
  ) {
    this.hub = hub;
    this.present = present;
    this.checked = checked;
    this.edits = edits;
    this.#notice = new TimedNotice(present, () => {
      this.#offer = null;
      if (this.#done?.why === "unknown") this.#done = null;
    });
  }

  /** The notice of the last write or Revert, or null. */
  get notice() {
    return this.#notice.value;
  }

  /** The cells of the hub's session, or null while none were made of it. */
  #shown() {
    const c = this.#cells;
    return c && c.session === this.hub.session ? c : null;
  }
  /** The cells of the hub's session, made when none are. */
  #now() {
    return this.#shown() ?? (this.#cells = new Cells(this.hub.session));
  }

  /** The value shown for `name` on device `d`: a value sent and not yet answered, else the one that took while the device has not announced anew, else the one announced or read, or undefined. */
  valueOf(d: Device, name: string) {
    return this.#shown()?.valueOf(d, name) ?? d.values.get(name);
  }

  /** The outcome of the last call of `name` on the device at `route`, or undefined; ok shows for OK_MS. */
  outcomeOf(route: string, name: string) {
    return this.#shown()?.outcomes.get(key(route, name));
  }

  /** Reads `name` from each of `devices` that shows no value of it, as announcements keep only some entries. */
  readMissing(name: string, devices: Device[]) {
    this.read(
      name,
      devices.filter((d) => this.valueOf(d, name) === undefined),
    );
  }

  /**
   * Reads `name` afresh from each of `devices`, keeping each value read for
   * its cell, and gives each device's answer: `state` ok, error, or unknown
   * when no answer came.
   */
  read(
    name: string,
    devices: Device[],
  ): Promise<(Answer & { device: Device })[]> {
    if (!devices.length) return Promise.resolve([]);
    const c = this.#now();
    return Promise.all(
      devices.map((d) =>
        this.hub.read(d.route, [name]).then(
          (reply) => {
            const got: Answer | undefined = reply.values[name];
            if (got?.state === "ok") c.reads.set(key(d.route, name), got.value);
            return {
              device: d,
              state: got?.state ?? "unknown",
              value: got?.value,
              error: got?.error ?? "no value came back",
            };
          },
          (error: Error) => ({
            device: d,
            state: "unknown" as const,
            error: error.message,
          }),
        ),
      ),
    );
  }

  /**
   * Does `go` at once when `question` is none, else once the person says
   * yes to it (`answer`), and returns what `go` returns, or undefined for
   * a no. A question still waiting is answered no first.
   */
  #ask<T>(
    question: Question | false | 0,
    go: () => T,
  ): T | Promise<T | undefined> {
    if (!question) return go();
    this.#answer?.(false);
    this.asking = question;
    return new Promise<T | undefined>((done) => {
      this.#answer = (yes) => {
        this.#answer = null;
        this.asking = null;
        done(yes ? go() : undefined);
      };
    });
  }

  /** The person's answer to the question waiting: a yes does what it asks about, a no nothing. */
  answer(yes: boolean) {
    this.#answer?.(yes);
  }

  /** Starts a write or Revert: the one before it loses its Revert and its claim on the notice, and what Ctrl+Z held for goes. */
  #begin() {
    this.#offer = null;
    this.#done = null;
    return ++this.#latest;
  }

  /**
   * Writes `text` to each row of `edits`, a call per row at once, and shows
   * a notice of it, which offers Revert of every device whose old value was
   * known. `toggle` says the rows are switches. It asks first where a row
   * is marked for `text`.
   */
  write(edits: Edit[], text: string, toggle = false) {
    edits = edits.filter((e) => e.devices.length);
    const asked = edits
      .filter((e) => marked(e.name, text, e.devices))
      .map((e) => e.name);
    return this.#ask(
      asked.length &&
        words.confirmAsk(asked, text, countOf(edits.flatMap((e) => e.devices))),
      () => this.#write(edits, text, toggle),
    );
  }

  /** Writes `text` to `edits`, as `write` says, once asked. */
  async #write(edits: Edit[], text: string, toggle: boolean) {
    if (!edits.length) return;
    const session = this.hub.session,
      cells = this.#now(),
      mine = this.#begin(),
      steps = this.edits();
    const before = edits.flatMap((e) =>
      e.devices.map((d) => ({
        device: d,
        connections: d.connections,
        name: e.name,
        old: cells.settled(d, e.name),
      })),
    );
    const at = (r: Result) =>
      before.find((b) => b.device.route === r.route && b.name === r.name)!;
    const results = (
      await Promise.all(
        edits.map((e) => cells.call(this.hub, e.name, text, e.devices, true)),
      )
    )
      .flat()
      .map((r) => ({ ...r, label: words.device(at(r).device) }));
    if (mine !== this.#latest) return;
    const ok = results.filter((r) => r.state === "ok");
    const entries = ok
      .map((r) => ({ ...at(r), wrote: r.value ?? text }))
      .filter((e) => known(e.old));
    const unknownOld = unique(
      ok.filter((r) => !known(at(r).old)).map((r) => r.label),
    );
    const olds = unique(entries.map((e) => asText(e.old)));
    const was =
      edits.length === 1 && entries.length === ok.length && olds.length === 1
        ? entries[0].old
        : undefined;
    const rows = edits.map((e) => e.name);
    const current = session === this.hub.session;
    this.#offer =
      entries.length && current
        ? {
            session,
            rows,
            toggle,
            entries,
            why: "revert",
            edits: steps,
            held: false,
          }
        : null;
    const revert = !!this.#offer;
    this.#done =
      ok.length && current && !revert
        ? { why: "unknown", edits: steps, held: false, until: Infinity }
        : null;
    this.#notice.show(
      {
        ...words.wrote({
          rows,
          toggle,
          value: text,
          results,
          was,
          unknownOld,
          revert,
        }),
        revert,
      },
      revert ? REVERT_MS : NOTICE_MS,
    );
  }

  /**
   * What the write's notice says of Ctrl+Z once one took nothing back
   * since the write: to use Revert, while it can be pressed, or that the
   * old value was not known. Else null.
   */
  get undoHeld() {
    if (this.#done?.held)
      return this.#done.why === "unknown" ? words.UNDO_UNKNOWN : null;
    return this.canRevert && this.#offer!.held ? words.USE_REVERT : null;
  }

  /** Whether Revert is offered and can put the last write back: every device it wrote is connected as it was then. */
  get canRevert() {
    return !!this.#offer && !this.revertOff;
  }

  /** Why the last write's Revert went away while its notice shows, or null: `label` is the device's, or null for the hub. */
  get revertOff() {
    const o = this.#offer;
    if (!o) return null;
    if (o.session !== this.hub.session)
      return { label: null, why: "reconnected" };
    for (const e of o.entries) {
      const d = e.device,
        label = words.device(d);
      if (o.session.devices.get(d.route) !== d || d.presence !== "alive")
        return { label, why: "disconnected" };
      if (d.connections !== e.connections) return { label, why: "reconnected" };
    }
    return null;
  }

  /**
   * Puts the last write back: each checked device that still shows the
   * value written gets its old value, and the rest are left as they are,
   * which its notice says. It offers no Revert of its own. It asks first
   * where a row is marked for the old value it puts back, and the notice
   * stays while it asks.
   */
  revert() {
    if (!this.canRevert) return Promise.resolve();
    const o = this.#offer!,
      plan = this.#plan(o);
    const asked = plan.groups.filter((g) => marked(g.name, g.text, g.devices));
    if (!asked.length) return this.#revert(o, plan);
    const texts = unique(asked.map((g) => g.text));
    this.#notice.keep(true);
    return this.#ask(
      words.confirmAsk(
        unique(asked.map((g) => g.name)),
        texts.length === 1 ? texts[0] : null,
        countOf(plan.back.map((e) => e.device)),
      ),
      () => this.#revert(o, plan),
    ).finally(() => this.#notice.keep(false));
  }

  /** What Revert of offer `o` does now. */
  #plan(o: Offer): Plan {
    const cells = this.#now(),
      back: Entry[] = [],
      left: Left[] = [];
    for (const e of o.entries) {
      const label = words.device(e.device);
      if (!this.checked(e.device.route))
        left.push({ label, name: e.name, why: "unchecked" });
      else {
        const now = cells.valueOf(e.device, e.name);
        if (sameShown(now, e.wrote)) back.push(e);
        else left.push({ label, name: e.name, now, why: "changed" });
      }
    }
    const groups = new Map<string, Plan["groups"][number]>();
    for (const e of back) {
      const k = key(e.name, asText(e.old));
      if (!groups.has(k))
        groups.set(k, { name: e.name, text: asText(e.old), devices: [] });
      groups.get(k)!.devices.push(e.device);
    }
    return { back, left, groups: [...groups.values()] };
  }

  /** Puts back offer `o` as `plan` says, the plan made as Revert was pressed: nothing once its Revert is no longer offered. */
  async #revert(o: Offer, { back, left, groups }: Plan) {
    if (this.#offer !== o || !this.canRevert) return;
    const cells = this.#now(),
      mine = this.#begin();
    // A call per row and old value, all at once.
    const results = (
      await Promise.all(
        groups.map((g) =>
          cells.call(this.hub, g.name, g.text, g.devices, true),
        ),
      )
    )
      .flat()
      .map((r) => ({
        ...r,
        label: words.device(
          back.find((e) => e.device.route === r.route)!.device,
        ),
      }));
    if (mine !== this.#latest) return;
    const put = unique(
      results.filter((r) => r.state === "ok").map((r) => r.name),
    );
    const olds = unique(
      back.filter((e) => put.includes(e.name)).map((e) => asText(e.old)),
    );
    const old =
      put.length === 1 && olds.length === 1
        ? back.find((e) => e.name === put[0])!.old
        : undefined;
    const rows = unique(o.entries.map((e) => e.name));
    this.#notice.show(
      {
        ...words.reverted({ rows, toggle: o.toggle, results, old, left }),
        revert: false,
      },
      NOTICE_MS,
    );
  }

  /**
   * Runs actions `names` in order, each on the devices `devicesOf(name)`
   * gives, stopping at the first that does not run on every device, and
   * reports what ran with a notice of its own, and offers no Revert. It
   * asks first when there are several, or when the one is marked. One that
   * ran on any device is what Ctrl+Z holds for next.
   */
  run(names: string[], devicesOf: (name: string) => Device[]) {
    // The devices each runs on, as it is asked.
    const on = new Map(names.map((n) => [n, devicesOf(n)]));
    const reached = countOf([...on.values()].flat());
    const question =
      names.length > 1
        ? words.runAsk(names, reached)
        : names.some((n) => marked(n, undefined, on.get(n)!)) &&
          words.confirmAsk(names, undefined, reached);
    return this.#ask(question, () => this.#run(names, (n) => on.get(n)!));
  }

  /** Runs actions `names`, as `run` says, once asked. */
  async #run(names: string[], devicesOf: (name: string) => Device[]) {
    const cells = this.#now(),
      done: string[] = [],
      reached = new Set<string>(),
      steps = this.edits();
    let failed: { name: string; results: (Result & DeviceResult)[] } | null =
      null;
    for (const name of names) {
      const to = devicesOf(name);
      if (!to.length) continue;
      for (const d of to) reached.add(d.route);
      const results = (await cells.call(this.hub, name, "", to, false)).map(
        (r) => ({
          ...r,
          label: words.device(to.find((d) => d.route === r.route)!),
        }),
      );
      if (!results.every((r) => r.state === "ok")) {
        failed = { name, results };
        break;
      }
      done.push(name);
    }
    if (!done.length && !failed) return;
    if (done.length || failed!.results.some((r) => r.state === "ok"))
      this.#done = {
        why: "action",
        edits: steps,
        held: false,
        until: clock.now() + NOTICE_MS,
      };
    const n = words.ran({ names, done, failed, devices: reached.size });
    this.present.report(n.level, n.text, n.detail);
  }

  /**
   * Ctrl+Z, whose `take()` takes back the last edit, `step`, and returns
   * its label. Right after a write or a run of actions, Ctrl+Z
   * takes back no edit made before it: when `step` is none or one undo
   * could take back as it started, nothing is taken back, and it returns
   * {held: true}. A run's hold, for NOTICE_MS after it reports, comes
   * first, with a notice of its own saying an action cannot be undone; so
   * does the hold of a write with no Revert, while its notice shows, which
   * says the old value was not known. Else it holds while a write's Revert
   * is offered, a run since or not, and the write's notice says to use
   * Revert, which is marked for POINT_MS. The write's notice says so
   * (`undoHeld`) until a Ctrl+Z holds for something else or takes
   * something back. Otherwise it returns {label}, what `take()` returned.
   * A step made after the write or run, or brought back by redo since, is
   * taken back as ever, and so is any once every hold has ended.
   */
  undo<L>(step: Step | undefined, take: () => L) {
    const fits = (h: Done | Offer) => !step || h.edits.includes(step);
    const d = this.#done,
      o = this.canRevert ? this.#offer : null;
    const by =
      d && clock.now() < d.until && fits(d) ? d : o && fits(o) ? o : null;
    if (d && d.held !== (by === d)) this.#done = { ...d, held: by === d };
    if (this.#offer && this.#offer.held !== (!!by && by === o))
      this.#offer = { ...this.#offer, held: !!by && by === o };
    if (!by) return { label: take() };
    if (by.why === "action")
      this.present.report("warning", words.UNDO_ACTION, []);
    if (by.why === "revert") {
      this.pointed = true;
      clock.cancel(this.#pointing);
      this.#pointing = clock.after(POINT_MS, () => (this.pointed = false));
    }
    return { held: true };
  }

  /** The pointer came onto the notice, `on`, or left it: while it is on, the notice stays. */
  hover(on: boolean) {
    this.#notice.hover(on);
  }

  /** The person closed the notice: Revert goes with it. */
  closed() {
    this.#notice.end(false);
  }
}
