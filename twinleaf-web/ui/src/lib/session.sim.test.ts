// What the page keeps of a hub: its signals and their points, its devices'
// values, what it says it holds, its time, and the windows of its history
// that paused plots read. Random runs of what a hub, time and the plots do,
// on a real Hub and its Session on the virtual clock. The hub is a stand-in
// behind the socket and `fetch`, which knows what it has sent and heard.
// `World.frame` holds the laws of the clock, and `World.look` all others after
// every step. The test fails when a step or a law never came up. What a lower
// History setting drops is held against rows counted one by one.
import { expect, it, vi } from "vitest";
import fc from "fast-check";
import { message, reply, trace } from "../../tests/fixtures/hub.js";
import * as clock from "./clock.ts";
import { Hub } from "./hub.svelte.ts";
import { machine } from "./machine.ts";
import { holdMessage, spectraMessage } from "./protocol.ts";
import { dropping } from "./session.svelte.ts";
import type { Step as Steps } from "./machine.ts";
import type { PageMessage, TraceInfo } from "./protocol.ts";
import type {
  Device,
  Layer,
  Points,
  Session,
  Trace,
} from "./session.svelte.ts";

const text = (v: unknown) => JSON.stringify(v);
/** What holds of the page, as a person sees it. */
const LAWS = {
  signals:
    "The signals are listed by name, each one object while the page keeps the hub, as the hub last named it",
  points:
    "A trace holds at each level what the hub sent since it last sent its history, each point at its first index",
  keeps:
    "It has dropped the points older than the hub says the level keeps, and no other",
  pen: "The pen lifts where the hub says and where time runs back, and nowhere else",
  spectrum: "A signal shows the spectrum the hub last sent of it",
  devices:
    "The devices are those the hub lists, each with the values it last announced",
  values:
    "A device stays one object while it is listed, and only a value announced anew has changed",
  held: "What is held of signals begins with their longest history, or the page’s oldest point until the hub has said",
  gone: "Samples of signals are gone just when the hub dropped some of one of them since the page reached it",
  history: "The History setting is the one the hub last said, or none",
  sockets:
    "The page opens another socket just when it missed a change or heard of a trace it does not know",
  told: "The hub holds its history just while anyone holds a plot paused, and estimates just the spectra shown",
  once: "The hub is told nothing it was told already",
  even: "The clock runs within half a percent of real time however late the points come",
  atOnce:
    "Where the device’s time started over or jumped on, the clock is there at once",
  trails:
    "The clock trails the device by 4 to 20 ms, where points are 5 ms old as sent and up to 10 ms on their way",
  least: "It comes to trail by the least delay of the points of the last 2 s",
  aFrame:
    "A layer of a plot sends one read a frame at most, of the window last asked for",
  prompt: "An ask waits only for the read in flight or the next frame",
  served:
    "A read in flight goes on where it holds the view asked for and is no longer than the ask, and else is aborted",
  shown:
    "A layer shows the window of the read that landed last, and never that of one aborted",
  freed:
    "Only the last read of a layer is in flight, and none once the plot plays on or the history is replaced",
};
const { law, step, any, take, allMet } = machine<World, keyof typeof LAWS>(
  LAWS,
);
type Step = Steps<World>;

/** The page's end of a socket. */
class Socket {
  static OPEN = 1;
  static opened: Socket[] = [];
  static heard: (message: string) => void;
  readyState = 1;
  onmessage: ((ev: { data: unknown }) => void) | null = null;
  onclose: (() => void) | null = null;
  send = (message: string) => Socket.heard(message);
  constructor() {
    Socket.opened.push(this);
  }
  close() {
    this.readyState = 3;
    this.onclose?.();
  }
}
/** A binary frame of `kind` that holds `parts` one after another (twinleaf-web/src/wire.rs). */
function binary(kind: number, ...parts: ArrayBufferView[]) {
  const head = BigUint64Array.of(BigInt(kind), 0n);
  return Uint8Array.from(
    [head, ...parts].flatMap((p) => [...new Uint8Array(p.buffer)]),
  ).buffer;
}

/** A level of a trace: what the hub sent of it, and whether the pen lifts before each point. */
interface Line {
  sent: { x: number; y: number; lift: boolean }[];
  /** How many it sent before it last sent its history again. */
  before: number;
  /** The time before which the level keeps nothing. */
  from: number;
}
const lines = (): Line[] =>
  [0, 1, 2].map(() => ({ sent: [], before: 0, from: -Infinity }));
/** A signal of the hub, and the page's Trace of it. */
interface Signal {
  info: TraceInfo;
  lines: Line[];
  page?: Trace;
  spectrum?: { floor: number | null; a: number };
  /** The oldest time held of it, once said, and whether some was dropped since the page reached the hub. */
  oldest?: number;
  gone?: boolean;
}
interface Window {
  t0: number;
  t1: number;
  ids: number[];
}
/** A read of a window: the frame it went in, what answers it for each trace until it has landed, and whether it is in flight. */
interface Read extends Window {
  signal: AbortSignal;
  frame: number;
  answer: ((ok: boolean) => void)[];
  readonly open: boolean;
}
/** A layer of a plot: the window it last asked for while paused, the last read it sent, and the read it shows of each trace. */
interface Lane {
  plot: string;
  layer: Layer;
  asked: Window | null;
  read: Read | null;
  shows: Map<number, Read>;
}

const SIGNALS = ["wave.b", "wave.a", "1/wave.a", "aux.c"],
  ROUTES = ["/", "/0"],
  NAMES = ["gain", "mode"];
/** The seconds each level keeps, by History setting, in seconds: 0 for none. */
const LEVELS: Record<number, number[]> = {
  0: [1, 4, 16],
  60: [2, 3, 60],
  600: [1, 8, 600],
};
/** The layers that read windows, each of a plot 1 px wider than the last. */
const LANES: [string, Layer][] = [
    ["p", "detail"],
    ["p", "overview"],
    ["q", "detail"],
  ],
  WIDTH = 800;

/** A page on a hub that has two of its signals and a device. */
class World {
  time = clock.virtual();
  hub = new Hub();
  declare socket: Socket;
  /** The hub: its name, its last change, its signals and the samples sent of each, its devices' values, its History setting. */
  id = 1;
  seq = 0;
  signals: Signal[] = [];
  samples = 0;
  devices = new Map<string, Record<string, unknown>>([["/", {}]]);
  history = 60;
  /** Whether the next change is lost, whether one was and the page has not heard so, and the sockets it should have opened. */
  losing = false;
  missed = false;
  due = 1;
  /** What the page last told the hub, by type, and what it has to tell: who holds a plot paused, and the spectra shown. */
  told = new Map<string, string>();
  holders = new Set<string>();
  shown: string[] = [];
  lanes = LANES.map(([plot, layer]): Lane => ({
    plot,
    layer,
    asked: null,
    read: null,
    shows: new Map(),
  }));
  reads: Read[] = [];
  /** Whether a read went that should not have. */
  strayed = false;
  /** Each value of a device as the page last had it, and how often it had changed. */
  values = new Map<
    string,
    { device: Device; value: unknown; changes: number }
  >();
  /** Device time less page time, in seconds, and whether it slipped by less than the clock is set at once for. */
  zero = 5000;
  slipped = false;
  /** How many frames were drawn, and the last: its session, the page's time and the time shown, in seconds. */
  frames = 0;
  last: { session: Session | null; at: number; now: number } = {
    session: null,
    at: 0,
    now: 0,
  };

  constructor() {
    Socket.opened = [];
    Socket.heard = (message) => {
      const { type }: PageMessage = JSON.parse(message);
      law("once", this.told.get(type) !== message, message);
      this.told.set(type, message);
    };
    const fetch = (url: string, { signal }: { signal: AbortSignal }) =>
      this.fetch(new URL(url, location.href), signal);
    vi.stubGlobal("WebSocket", Socket);
    vi.stubGlobal("fetch", fetch);
    this.name(0);
    this.name(1);
    this.hub.connect();
    this.snapshot();
  }

  /** Device time now. */
  now() {
    return clock.now() / 1000 + this.zero;
  }
  /** Gives the hub signal `n`. */
  name(n: number) {
    const name = SIGNALS[n],
      [stream, column] = name.split(".");
    const info = {
      id: 10 * this.id - n,
      name,
      route: "/",
      stream,
      column,
      units: "V",
      rate: 60,
      epoch: "zero",
    };
    this.signals.push({ info, lines: lines() });
  }

  /** Sends the page a message or a frame, as change `seq` or in a snapshot, and answers the socket it opens for it. */
  send(data: object, seq?: number) {
    if (data instanceof ArrayBuffer)
      new DataView(data).setBigUint64(8, BigInt(seq ?? 0), true);
    this.socket.onmessage?.({
      data: data instanceof ArrayBuffer ? data : text({ ...data, seq }),
    });
    if (Socket.opened.at(-1) !== this.socket) this.snapshot();
  }
  /** Sends the next change, or loses it, one of a trace the page does not know unless `known`. */
  tell(data: object, known = true) {
    const { socket } = this;
    this.seq++;
    if (this.losing) {
      this.losing = false;
      this.missed = true;
      return;
    }
    if (this.missed || !known) this.due++;
    this.send(data, this.seq);
    // One more was on its way as the page closed the socket.
    if (this.socket !== socket)
      socket.onmessage?.({
        data: text({ ...message("clear"), seq: this.seq + 1 }),
      });
  }
  /** Sends all the hub has, on the socket the page opened last. */
  snapshot() {
    this.socket = Socket.opened.at(-1)!;
    this.losing = false;
    this.missed = false;
    this.told = new Map([["hold", holdMessage(false)]]);
    this.values = new Map();
    this.forget();
    this.send(message("hub", { id: `${this.id}` }), this.seq);
    for (const s of this.signals) {
      Object.assign(s, {
        lines: lines(),
        page: undefined,
        spectrum: undefined,
        gone: false,
      });
      this.send(trace(s.info));
    }
    this.send(message("config", { levels: LEVELS[this.history] }));
    this.send(this.copy(40));
    this.held(false);
    this.send(this.memory());
    this.send(message("routes", { routes: [...this.devices.keys()] }));
    for (const [route, values] of this.devices)
      this.send(message("settings", { route, values }));
  }
  memory() {
    const oldest = Object.fromEntries(
      this.signals.map((s) => [s.info.id, (s.oldest ??= this.now())]),
    );
    return message("memory", { max_age: this.history, oldest });
  }
  /**
   * One level of a signal for the next samples, at the times `xs`, as a
   * points frame holds it: every fourth point of the level finer than it,
   * the pen lifted before them with `brk`. Nothing, where it has none.
   */
  chunk(
    { info: { id }, lines }: Signal,
    level: number,
    xs: number[],
    brk: boolean,
  ) {
    const line = lines[level],
      first = this.samples;
    const own = xs.flatMap((x, i) =>
      (first + i) % 4 ** level ? [] : [{ x, y: first + i + id, lift: false }],
    );
    if (!own.length) return [];
    own[0].lift = brk;
    line.sent.push(...own);
    line.from = Math.max(
      line.from,
      own.at(-1)!.x - LEVELS[this.history][level],
    );
    const head = [
      Uint16Array.of(id),
      Uint8Array.of(+brk, level),
      Uint32Array.of(own.length),
    ];
    return [
      [
        ...head,
        Float64Array.from(own, (p) => p.x),
        Float32Array.from(own, (p) => p.y),
      ],
    ];
  }
  /** The next samples of every signal, at the times `xs`, the coarsest level first. */
  points(xs: number[], brk = false) {
    const chunks = this.signals.flatMap((s) =>
      [2, 1, 0].flatMap((level) => this.chunk(s, level, xs, brk)),
    );
    this.samples += xs.length;
    return binary(1, Uint16Array.of(chunks.length), ...chunks.flat());
  }
  /** `n` samples a tenth of a second apart, the newest 5 ms old. */
  copy(n: number) {
    return this.points(
      Array.from(
        { length: n },
        (_, i) => this.now() - 0.005 - (n - 1 - i) / 10,
      ),
    );
  }

  /** Notes a read of `lane`, sent to the hub `hub`. It strayed as the second of a frame, or of a window not last asked for. */
  begin(lane: Lane, hub: number, t0: number, t1: number, signal: AbortSignal) {
    const read: Read = {
      t0,
      t1,
      ids: [],
      signal,
      frame: this.frames,
      answer: [],
      get open() {
        return this.answer.length > 0 && !signal.aborted;
      },
    };
    this.strayed ||=
      lane.read?.frame === this.frames ||
      t0 !== lane.asked?.t0 ||
      t1 !== lane.asked.t1;
    if (lane.asked && hub === this.id) lane.read = read;
    this.reads.push(read);
    return read;
  }
  /** Takes a read of one trace's window. It ends as it is aborted, but for every other one, whose reply is then on its way. */
  fetch({ searchParams }: URL, signal: AbortSignal) {
    const [hub, id, t0, t1, width] = ["hub", "id", "t0", "t1", "width"].map(
      (k) => Number(searchParams.get(k)),
    );
    const begun = this.reads.find((r) => r.signal === signal);
    const read =
      begun ?? this.begin(this.lanes[width - WIDTH], hub, t0, t1, signal);
    const crosses = this.reads.length % 2;
    read.ids.push(id);
    return new Promise((done, refuse) => {
      const json = async () =>
        reply("window", {
          t0,
          t1,
          chunks: [
            { x: [t0], y: [id] },
            { x: [t1], y: [id] },
          ],
        });
      read.answer.push((ok) =>
        ok ? done({ ok, json }) : refuse(new TypeError("The hub is gone")),
      );
      signal.addEventListener("abort", () => crosses || refuse(signal.reason));
    });
  }
  /** Notes that `plot`, or every plot, reads nothing and shows none of the hub's history. */
  forget(plot?: string) {
    for (const lane of this.lanes) {
      if (!plot || lane.plot === plot)
        Object.assign(lane, { asked: null, read: null, shows: new Map() });
    }
  }

  /**
   * A frame `ms` after the last, with what comes meanwhile, the first with
   * points since the device's time `jumped`. Holds the laws of the clock, and
   * returns how far it trails the device.
   */
  frame(ms = clock.FRAME_MS, jumped = false) {
    // One shorter than the virtual clock's runs no callback.
    if (ms < clock.FRAME_MS) this.time.advance(ms);
    else {
      this.time.advance(ms - clock.FRAME_MS);
      this.frames++;
      this.time.nextFrame();
    }
    const {
      last,
      hub: { session },
    } = this;
    session.tick(clock.now());
    const at = clock.now() / 1000,
      now = session.now(clock.now());
    const lag = this.now() - now,
      trails = lag > 0.004 && lag < 0.02;
    const past = at - last.at,
      off = Math.abs(now - last.now - past);
    const set = session !== last.session || (jumped && !this.missed);
    if (set) this.slipped = false;
    law("atOnce", set ? trails : null, lag);
    law("even", set ? null : off <= 0.005 * past + 1e-9, { off, past });
    law("trails", this.missed || this.slipped ? null : trails, lag);
    this.last = { session, at, now };
    return lag;
  }

  /** Holds what is held of the signals, one by one, all and none, once the hub has said or before. */
  held(said = true) {
    const {
      hub: { session },
      signals,
      history,
    } = this;
    for (const of of [...signals.map((s) => [s]), signals, []]) {
      const pages = of.map((s) => session.traces.get(s.info.id)!);
      const is = session.held(pages);
      const told = said ? of.flatMap((s) => s.oldest ?? []) : [];
      const kept = pages.flatMap((t) =>
        t.levels.flatMap((l) => (l.length ? l.xAt(l.absStart) : [])),
      );
      const from = told.length ? told : kept;
      law("held", is.oldest === (from.length ? Math.min(...from) : null), {
        is,
        from,
      });
      law("gone", is.dropped === of.some((s) => s.gone), is);
      law("history", is.history === ((said && history) || null), is);
    }
  }
  /** Holds the laws of the points `l` of one level, of which the hub sent `line`. */
  line(l: Points | undefined, { sent, before, from }: Line) {
    const a0 = l?.absStart ?? 0,
      a1 = l?.absEnd ?? 0;
    const held = sent.slice(a0, a1),
      of = { a0, a1, before, sent: sent.length, from, first: held[0] };
    const same = held.every(
      ({ x, y }, i) => l!.xAt(a0 + i) === x && l!.yAt(a0 + i) === y,
    );
    const lifts = sent.flatMap(({ x, lift }, i) =>
      i > a0 && (lift || x < sent[i - 1].x) ? [i] : [],
    );
    law("points", a1 === sent.length && a0 >= before && same, of);
    law(
      "keeps",
      held.length
        ? held[0].x >= from && (a0 === before || sent[a0 - 1].x < from)
        : before === a1,
      of,
    );
    law("pen", !l || text(l.breaks) === text(lifts), l?.breaks);
  }
  /** Holds the laws of the signals, each beside the page's Trace of it. */
  listed() {
    const {
      hub: { session },
      signals,
    } = this;
    const names = session.signals.map((t) => t.key);
    law(
      "signals",
      text(names) === text(signals.map((s) => s.info.name).sort()),
      names,
    );
    for (const s of signals) {
      const page = session.traces.get(s.info.id)!;
      const one =
        page === session.byKey.get(s.info.name) && page === (s.page ??= page);
      law(
        "signals",
        one && text(page.meta) === text({ ...page.meta, ...s.info }),
        page.meta,
      );
      law(
        "spectrum",
        page.spectrum?.floor === s.spectrum?.floor &&
          page.spectrum?.a[0] === s.spectrum?.a,
        s.spectrum,
      );
      s.lines.forEach((line, k) => this.line(page.levels[k], line));
    }
  }
  /** Holds the laws of the devices, each value beside what it was after the last step. */
  announced() {
    const {
      hub: { session },
      devices,
      values,
    } = this;
    const routes = [...session.devices.keys()].sort();
    law("devices", text(routes) === text([...devices.keys()].sort()), routes);
    this.values = new Map();
    for (const [route, device] of session.devices)
      for (const name of NAMES) {
        const value = device.values.get(name),
          changes = device.changes(name),
          was = values.get(route + name);
        const same = text(was?.value) === text(value);
        const kept =
          device === was?.device &&
          changes === was.changes + +!same &&
          (!same || value === was.value);
        law("devices", text(value) === text(devices.get(route)![name]), {
          route,
          name,
          value,
        });
        law("values", was ? kept : null, { route, name, value });
        this.values.set(route + name, { device, value, changes });
      }
  }
  /** Holds the laws of what a layer of a plot reads and shows. */
  layer({ plot, layer, asked, read, shows }: Lane) {
    const {
      hub: { session },
      signals,
      frames,
    } = this;
    const same =
      text([read?.t0, read?.t1, read?.ids]) ===
      text([asked?.t0, asked?.t1, asked?.ids]);
    law(
      "prompt",
      asked && (same || (!!read && (read.open || read.frame === frames))),
      { plot, layer, asked, read },
    );
    for (const {
      info: { id },
    } of signals) {
      const w = session.windowOf(plot, layer, session.traces.get(id)!),
        r = shows.get(id);
      const is = w && text([w.t0, w.t1, w.xAt(1), w.yAt(0), w.breaks]);
      law("shown", is === (r && text([r.t0, r.t1, r.t1, id, [1]])), {
        plot,
        layer,
        id,
        is,
        r,
      });
    }
  }
  /** Holds the laws of what the page keeps now, unless it missed a change and has not heard so. */
  look() {
    if (this.missed) return;
    const { signals, shown, lanes, told, socket, reads } = this;
    const ids = signals
      .filter((s) => shown.includes(s.info.name))
      .map((s) => s.info.id)
      .sort((a, b) => a - b);
    const hold = told.get("hold") === holdMessage(this.holders.size > 0);
    const others = Socket.opened.some(
      (s) => (s.readyState === Socket.OPEN) !== (s === socket),
    );
    law("sockets", Socket.opened.length === this.due && !others, this.due);
    law("told", hold && told.get("spectra") === spectraMessage(ids), [...told]);
    this.listed();
    this.held();
    this.announced();
    for (const lane of lanes) this.layer(lane);
    law("aFrame", !this.strayed);
    law(
      "freed",
      reads.every((r) => !r.open || lanes.some((l) => l.read === r)),
    );
  }
}

const late = fc.double({ min: 0, max: 10, noNaN: true });
const batch = fc.record({
  gap: fc.constantFrom(16.7, 33.3),
  late,
  brk: fc.boolean(),
});
const streams = fc.record({
  ms: fc.integer({ min: 100, max: 2500 }),
  frame: fc.constantFrom(1000 / 240, clock.FRAME_MS, 100),
  batches: fc.array(batch, { maxLength: 6 }),
});
const stream = step(
  "points stream, or none come",
  8,
  streams,
  (w, { ms, frame, batches }) => {
    for (let i = 0, at = 0; batches.length; i++) {
      const { gap, late, brk } = batches[i % batches.length];
      at += gap;
      if (at + 10 > ms) break;
      const x = w.now() + at / 1000 - 0.005;
      clock.after(at + late, () => w.tell(w.points([x], brk)));
    }
    let lag = 0;
    for (let left = ms; left > 0; left -= frame) lag = w.frame(frame);
    const least = 0.005 + Math.min(...batches.map((b) => b.late)) / 1000;
    law(
      "least",
      ms > 4000 && !w.missed && !w.slipped
        ? Math.abs(lag - least) < 1e-4
        : null,
      { lag, least },
    );
  },
);
step(
  "the device’s time slips, or jumps on",
  2,
  fc.constantFrom(-0.3, 0.3, 0.45, 1, 3000),
  (w, by) => {
    // The clock is set at once for more than half a second, which two slips may be.
    if (by < 1 && w.slipped) return;
    w.frame();
    w.zero += by;
    w.slipped = by < 1;
    w.tell(w.copy(1));
    w.frame(clock.FRAME_MS, by >= 1);
  },
);
// A fault the runs step around: once the device's times start over, the page
// says no sample is gone until they pass the oldest first held. So what the
// hub says it holds goes on.
const shift = fc.oneof(
  fc.constant(0),
  fc.integer({ min: 1, max: 3000 }),
  fc.integer({ min: -3000, max: -1 }),
);
const copies = fc.record({ by: shift, n: fc.integer({ min: 2, max: 40 }) });
const again = step(
  "the hub sends its history again",
  3,
  copies,
  (w, { by, n }) => {
    w.frame();
    w.zero += by;
    for (const line of w.signals.flatMap((s) => s.lines)) {
      line.before = line.sent.length;
      line.from = -Infinity;
    }
    w.forget();
    w.tell(message("clear"));
    w.tell(w.copy(n));
    w.tell(message("config", { levels: LEVELS[w.history] }));
    w.frame(clock.FRAME_MS, by !== 0);
  },
);
step(
  "a snapshot, in place of changes or of another hub",
  1,
  fc.boolean(),
  (w, another) => {
    if (another) w.id++;
    for (const { info } of w.signals) info.id += another ? 10 : 0;
    w.snapshot();
  },
);
step("a change is lost", 2, fc.constant(null), (w) => (w.losing = true));
step("a trace the page does not know", 1, fc.boolean(), (w, spectrum) => {
  const points = binary(1, Uint16Array.of(1, 99, 0, 0, 0));
  w.tell(
    spectrum
      ? binary(2, Uint32Array.of(1, 0, 99, 0), Float64Array.of(1))
      : points,
    false,
  );
});
const units = fc.constantFrom("mV", "nT"),
  rate = fc.constantFrom(50, 100),
  epoch = fc.constantFrom("unix", "zero");
const named = fc.record({
  n: fc.nat({ max: 3 }),
  info: fc.record({ units, rate, epoch }),
});
step("the hub names a signal", 3, named, (w, { n, info }) => {
  if (!w.signals.some((s) => s.info.name === SIGNALS[n])) w.name(n);
  const signal = w.signals.find((s) => s.info.name === SIGNALS[n])!;
  Object.assign(signal.info, info);
  w.tell(trace(signal.info));
});
const spectra = fc.record({
  n: fc.nat({ max: 1 }),
  floor: fc.constantFrom(null, 1, 2),
  a: fc.integer({ min: 1, max: 9 }),
});
step("a spectrum", 3, spectra, (w, { n, floor, a }) => {
  const signal = w.signals[n];
  signal.spectrum = { floor, a };
  w.tell(
    binary(
      2,
      Uint32Array.of(1, 0, signal.info.id, 1),
      Float64Array.of(floor ?? NaN),
      Float32Array.of(1, a),
    ),
  );
});
step("the hub lists its devices", 2, fc.subarray(ROUTES), (w, routes) => {
  w.devices = new Map(
    routes.map((route) => [route, w.devices.get(route) ?? {}]),
  );
  w.tell(message("routes", { routes }));
});
const route = fc.constantFrom(...ROUTES),
  value = fc.constantFrom(1, "on", { x: 1 });
const settings = fc.record({
  route,
  values: fc.record({ gain: value, mode: value }, { requiredKeys: [] }),
});
step("a device says its values", 4, settings, (w, { route, values }) => {
  if (w.devices.has(route)) w.devices.set(route, values);
  w.tell(message("settings", { route, values }));
});
step(
  "a device says more",
  1,
  fc.record({ kind: fc.constantFrom("device", "table"), route }),
  (w, { kind, route }) => {
    w.tell(message(kind, { route }));
  },
);
const holds = fc.record({
  history: fc.constantFrom(0, 60, 600),
  drops: fc.subarray([0, 1, 2, 3]),
});
step("the hub says what it holds", 3, holds, (w, { history, drops }) => {
  w.history = history;
  for (const i of drops) {
    const signal = w.signals[i];
    if (signal?.oldest === undefined) continue;
    signal.oldest++;
    signal.gone = true;
  }
  w.tell(message("config", { levels: LEVELS[history] }));
  w.tell(w.memory());
});
const holder = fc.record({
  who: fc.constantFrom("page", "figure"),
  on: fc.boolean(),
});
step("a plot is held paused, or let go", 2, holder, (w, { who, on }) => {
  w.holders[on ? "add" : "delete"](who);
  w.hub.hold(who, on);
});
step(
  "signals are shown as spectra",
  2,
  fc.array(fc.constantFrom(...SIGNALS), { maxLength: 3 }),
  (w, keys) => {
    w.shown = keys;
    w.hub.showSpectra(keys);
  },
);
const move = fc.record({
  back: fc.double({ min: 0, max: 2, noNaN: true }),
  span: fc.constantFrom(0.3, 1.1, 2.7),
});
const moves = fc.array(move, { minLength: 1, maxLength: 4 });
const asking = fc.record({ n: fc.nat({ max: 2 }), all: fc.boolean(), moves });
const asks = step(
  "a paused plot asks for windows",
  10,
  asking,
  (w, { n, all, moves }) => {
    const { session } = w.hub,
      lane = w.lanes[n];
    const traces = [...session.traces.values()].slice(0, all ? 4 : 1),
      ids = traces.map((t) => t.meta.id);
    for (const { back, span } of moves) {
      // As a pan leaves them: the length of the view rounds one way or the other.
      const x0 = w.now() - (back + span),
        x1 = w.now() - back;
      const was = lane.read,
        flying = was?.open;
      lane.asked = { t0: x0 - span, t1: x1 + span, ids };
      session.fetchWindow(
        lane.plot,
        lane.layer,
        traces,
        x0,
        x1,
        span,
        WIDTH + n + 0.4,
      );
      if (!was || !flying) continue;
      const serves =
        was.t0 <= x0 && was.t1 >= x1 && was.t1 - was.t0 <= 3 * span + 1e-6;
      law("served", was.open === serves, { was, x0, x1 });
    }
  },
);
const landing = fc.record({
  n: fc.nat({ max: 2 }),
  ok: fc.constantFrom(true, true, false),
});
const lands = step("a reply lands", 14, landing, async (w, { n, ok }) => {
  const read = w.reads.filter((r) => r.answer.length).at(-1 - n);
  if (!read) return;
  const lane = w.lanes.find((l) => l.read === read && read.open);
  // A read that fails has failed for its first trace alone.
  read.ids.forEach((id, i) => (ok || i > 0) && lane?.shows.set(id, read));
  read.answer.splice(0).forEach((answer, i) => answer(ok || i > 0));
  for (let i = 0; i < 20; i++) await Promise.resolve();
});
step("a plot plays on", 1, fc.constantFrom("p", "q"), (w, plot) => {
  w.forget(plot);
  w.hub.session.clearWindows(plot);
});
const drawn = step("a frame", 5, fc.constant(null), (w) => w.frame());

/** Six seconds of points at 240 frames a second. */
const LONG = stream({
  ms: 6000,
  frame: 1000 / 240,
  batches: [7, 0.5, 10, 3].map((late, i) => ({
    gap: i % 3 ? 16.7 : 33.3,
    late,
    brk: false,
  })),
});
/** More points than a trace first has room for. */
const MANY = again({ by: 0, n: 3000 });
/** A drag of thirty moves before its first reply. */
const DRAG = asks({
  n: 0,
  all: true,
  moves: Array.from({ length: 30 }, (_, i) => ({ back: i / 29, span: 1.1 })),
});
const examples: [Step[]][] = [
  [[LONG]],
  [[MANY, MANY, LONG]],
  [[DRAG, drawn(null), lands({ n: 0, ok: true })]],
];

it("keeps what the hub sent, as last said, in time with the device, and reads each paused window last asked for", async () => {
  const runs = fc.array(any(), { minLength: 1, maxLength: 40, size: "max" });
  await fc.assert(
    fc.asyncProperty(runs, async (run) => {
      const w = new World();
      try {
        for (const step of run) {
          await take(step, w);
          w.look();
        }
      } finally {
        w.hub.close();
        w.time.end();
        vi.unstubAllGlobals();
      }
    }),
    { numRuns: 250, examples },
  );
  allMet();
});

/**
 * The rows a second apart that a hub holds: the `live` newest, and those
 * paused `pause` rows back, on to `beyond` past the last live one.
 */
const holding = fc.nat({ max: 40 }).chain((live) =>
  fc.record({
    live: fc.constant(live),
    pause: fc.nat({ max: 50 }),
    beyond: fc.nat({ max: live && 40 }),
    maxAge: fc.nat({ max: 60 }),
    budget: fc.nat({ max: 100 }),
    row: fc.constantFrom(1, 1600),
  }),
);

it("a lower History setting drops the oldest live rows, then the paused ones past its time or the memory left", () => {
  // An hour live and one paused 10 minutes ago, at 1600 B/s: 30 minutes of
  // 3.68 MB keep 1800 s live, and 1700 s of the hour paused.
  const hour = {
    seconds: 3600,
    bytes: 5.76e6,
    held: { seconds: 3600, bytes: 0.96e6 },
  };
  expect(dropping(hour, 1800, 3.68e6)).toEqual({ live: 1800, paused: 1900 });
  fc.assert(
    fc.property(holding, ({ live, pause, beyond, maxAge, budget, row }) => {
      const ages = Array.from(
          { length: Math.max(live, pause) + beyond },
          (_, age) => age,
        ),
        paused = ages.slice(pause);
      const kept = ages
        .slice(0, live)
        .filter((age) => age < maxAge && age < budget);
      let room = budget - kept.length;
      const pausedKept = paused.filter(
        (age) => age < pause + maxAge && (kept.includes(age) || room-- > 0),
      );
      const holds = { seconds: live, bytes: live * row },
        held = { seconds: paused.length, bytes: beyond * row };
      const drops = dropping({ ...holds, held }, maxAge, budget * row);
      expect(drops.live).toBeCloseTo(live - kept.length, 6);
      expect(drops.paused).toBeCloseTo(paused.length - pausedKept.length, 6);
      expect(dropping({ ...holds, held: null }, maxAge, budget * row)).toEqual({
        live: drops.live,
        paused: 0,
      });
    }),
  );
});
