// What the page and the hub say to each other. The messages and the /api
// routes are defined in twinleaf-web/src/protocol.rs and the binary frames
// in twinleaf-web/src/wire.rs. What the hub sends is recorded in
// tests/fixtures/hub, which the page's tests read.

/** Every member of a union with the other members' fields too, absent, so each reads before the union is narrowed. */
type Loose<
  U,
  K extends PropertyKey = U extends unknown ? keyof U : never,
> = U extends unknown
  ? U & Partial<Record<Exclude<K, keyof U>, undefined>>
  : never;

export type Presence = "connecting" | "alive" | "lost";
export type Level = "error" | "warn" | "info" | "debug";
/** Who said a line of the log: the device it names, or the proxy, of what its hub sees. */
export type Source = "device" | "proxy";

/** A trace, one float column of a stream. */
export interface TraceInfo {
  id: number;
  /** The name a page keeps it by, and which saved layouts hold: `sine.sine`, or `0/sine.sine` off the root. */
  name: string;
  route: string;
  stream: string;
  column: string;
  units: string;
  /** Samples per second. */
  rate: number;
  /** The timescale of its time: `unix`, `systime` (its source's uptime), `zero` (arbitrary) or `invalid`. */
  epoch: string;
}

/** One device the hub mounted, the subtree `source` of `url` at `prefix`. */
export interface MountInfo {
  url: string;
  source: string;
  prefix: string;
}

/** The raw history the hub captured while a page holds a plot paused. */
export interface Held {
  /** What it holds that the live buffer no longer does. */
  bytes: number;
  /** The seconds of each stream's time it holds, up to its newest row. */
  seconds: number;
}

/** What a plot paused keeps once the live history holds all it may. */
export interface Paused {
  /** The bytes of the History setting at the streams' rate. */
  steady: number;
  /** Those of the live history and a full paused one beside it. */
  need: number;
  /** The seconds from the pause it keeps the whole setting before it loses its oldest. */
  keeps: number;
  /** Whether `steady` fills the budget, so memory is the limit that comes first. */
  memory_binds: boolean;
}

/** How often the link to a device dropped, and for how many seconds in all. */
export interface Link {
  times: number;
  seconds: number;
}

/** The rows one stream lost before the hub's history, by where, and its `rate` in rows a second. */
export interface StreamLoss {
  rate: number;
  skipped: number;
  link: number;
  proxy: number;
  hub: number;
}

/** A link's drop, with no `seconds` yet, or its return after `seconds` down. */
export interface LinkLossLine {
  cause: "link";
  seconds: number | null;
  why?: string;
  url?: string;
}

/** Samples of one stream lost. */
export interface SampleLossLine {
  cause: "skipped" | "proxy" | "hub";
  stream: string;
  samples: number;
}

/** What a line of the log says was lost of its device. */
export type LossLine = LinkLossLine | SampleLossLine;

/** What a capture is of, as its metadata names it. */
export interface CaptureLabel {
  name: string;
  units: string;
  x_name: string;
  x_units: string;
}

export interface CaptureInfo {
  rpc: string;
  label: CaptureLabel | null;
}

/** Where a capture RPC stands. */
export type CaptureState = Loose<
  | { state: "idle" | "capturing" | "waiting" | "busy" | "timeout" }
  | { state: "reading"; read: number; size: number }
  | { state: "error"; error: string; gone: boolean }
>;

/** What a call of an entry may do. */
export type Access = "read" | "write";
/** An entry, or what a task takes, as a bound, a lock or an edge names it; `hidden` is one the session may not see. */
export type End = { entry: string } | "hidden" | { output: string };

/** A set of entries a device treats as one. */
export interface GroupInfo {
  name: string;
  /** The position of the group it lies in. */
  parent: number | null;
  depth: number;
  /** The entry that holds the group's conflict text. */
  conflict?: End;
  /** What the source of the device's firmware says of it. */
  about?: string;
}

/** One entry of an RPC table. A fact the device does not state is left out. */
export interface RpcInfo {
  name: string;
  /** The type it takes and returns, or null for none. */
  type: string | null;
  /** The class of value a person types for it. */
  class: "int" | "float" | "bool" | "string" | "bytes" | "none";
  min: string | null;
  max: string | null;
  /** Whether `min` and `max` are a range the device states. */
  ranged?: boolean;
  step?: string;
  /** The most bytes a string holds, or the bytes a byte array holds. */
  length: number | null;
  /** Whether a call of it runs it, with no value. */
  action: boolean;
  access: Access[];
  persistent: boolean;
  /** Whether a call with no argument reads its value. */
  readable: boolean;
  channel: "setting" | "report" | "protocol" | "action" | "diagnostic" | null;
  role?: "request" | "view" | "report" | "action" | "reason";
  unit?: string;
  /** The position of its group among the table's. */
  group?: number;
  /** Its name without the name of its group. */
  label?: string;
  sets?: End;
  caps?: End;
  floors?: End;
  owned_by?: End;
  capped_by?: End[];
  floored_by?: End[];
  /** The value whose write asks a person first. */
  confirm?: "true" | "false" | "always";
  /** The names of its values, the value being a name's position. */
  choices?: string[];
  /** The names of its value's bits, from bit zero. */
  bits?: string[];
  moves?: End[];
  follows?: End[];
  /** What the source of the device's firmware says of it. */
  about?: string;
}

/** A device's RPC table as it loaded, or why it did not. */
export type TableState = Loose<
  { rpcs: RpcInfo[]; groups?: GroupInfo[] } | { error: string }
>;

/** The firmware a device runs, as its `dev.desc` says. */
export interface Installed {
  name: string;
  revision: string;
  date: string | null;
  build: string | null;
  serial: string | null;
  development: boolean;
}

/** One published release. */
export interface ReleaseInfo {
  date: string;
  build: string;
  /** What an upgrade names it by. */
  file: string;
  /** Whether it is the build the device runs. */
  installed: boolean;
}

/** How a device's firmware compares with the newest release. */
export type UpdateStatus =
  "update" | "current" | "none" | "development" | "unknown";

/** What the catalog of published firmware holds for a device. */
export type CatalogState =
  | { state: "unchecked" }
  | { state: "checking" }
  | { state: "unreachable"; error: string }
  | { state: "checked"; status: UpdateStatus; releases: ReleaseInfo[] };

/** The image an upgrade asks for; a `file`'s `size` bytes follow in binary frames. */
export type ImageSource =
  | { kind: "latest" }
  | { kind: "release"; file: string }
  | { kind: "file"; name: string; size: number };
export type SourceKind = ImageSource["kind"];

/** The step an upgrade failed at; `check` is a failure before anything was stopped or sent. */
export type Step = "check" | "download" | "upload" | "finalize";

/** What names the image of every upgrade state but `idle`: its source, and the release as `<date> <build>` or the file's name. */
interface Target {
  source: SourceKind;
  target: string;
}

/** Where an upgrade stands. */
export type UpgradeState = Loose<
  | { state: "idle" }
  | (Target &
      (
        | { state: "queued" | "downloading" | "finalizing" | "restarting" }
        | { state: "uploading"; sent: number; size: number }
        | { state: "done"; installed: Installed | null }
        | { state: "failed"; step: Step; error: string }
      ))
>;

/** What a page asked that the hub refused. */
export type Ask = "upgrade" | "cancel" | "retry";

/** Starts a snapshot: the hub's id, the number of the last change it holds, and how many changes it is sent in place of. */
export interface HubStart {
  type: "hub";
  id: string;
  seq: number;
  behind: number;
}

export interface TraceMessage {
  type: "trace";
  trace: TraceInfo;
}

export interface ClearMessage {
  type: "clear";
}

export interface ConfigMessage {
  type: "config";
  pps: number;
  /** The seconds a page keeps each level of the decimation, finest first. */
  levels: number[];
}

export interface MemoryMessage {
  type: "memory";
  bytes: number;
  budget: number;
  seconds: number;
  max_age: number;
  rate: number;
  held: Held | null;
  /** The oldest time the history holds of each trace, by id. */
  oldest: Record<string, number>;
  paused: Paused | null;
}

export interface RoutesMessage {
  type: "routes";
  routes: string[];
  mounts: MountInfo[] | null;
}

export interface DeviceMessage {
  type: "device";
  route: string;
  name: string | null;
  serial: string | null;
  firmware: string | null;
  presence: Presence;
}

export interface LossMessage {
  type: "loss";
  route: string;
  link: Link;
  /** By stream name. */
  streams: Record<string, StreamLoss>;
}

export interface LogMessage {
  type: "log";
  n: number;
  wall: number;
  time: number | null;
  level: Level;
  source: Source;
  part?: string;
  route: string | null;
  text: string;
  loss?: LossLine;
}

export type TableMessage = { type: "table"; route: string } & TableState;

export interface SettingsMessage {
  type: "settings";
  route: string;
  values: Record<string, unknown>;
}

export interface CapturesMessage {
  type: "captures";
  route: string;
  captures: CaptureInfo[];
}

export type CaptureMessage = {
  type: "capture";
  route: string;
  rpc: string;
  number: number;
  repeat: number | null;
} & CaptureState;

export interface FirmwareMessage {
  type: "firmware";
  route: string;
  installed: Installed | null;
  catalog: CatalogState;
  image_limit: number;
}

export type UpgradeMessage = {
  type: "upgrade";
  route: string;
  cancellable: boolean;
} & UpgradeState;

export interface Refused {
  type: "refused";
  ask: Ask;
  route: string;
  error: string;
}

/** A snapshot's state or a change to it; only a change is numbered. */
type State =
  | TraceMessage
  | ClearMessage
  | ConfigMessage
  | MemoryMessage
  | RoutesMessage
  | DeviceMessage
  | LossMessage
  | LogMessage
  | TableMessage
  | SettingsMessage
  | CapturesMessage
  | CaptureMessage
  | FirmwareMessage
  | UpgradeMessage;

/** Every text message the hub sends. */
export type Message = HubStart | Refused | (State & { seq?: number });

/** Every text message the page sends. */
export type PageMessage =
  | { type: "spectra"; traces: number[] }
  | { type: "hold"; on: boolean }
  | { type: "capture" | "stop"; route: string; rpc: string }
  | { type: "repeat"; route: string; rpc: string; delay: number }
  | { type: "check" }
  | { type: "upgrade"; route: string; source: ImageSource }
  | { type: "cancel" | "retry"; route: string };

/** The bytes before a binary frame's body: u8 kind, 7 pad, u64 seq. */
const HEADER = 16;

/** What marks a capture's key among signal keys, ahead of its RPC's name. */
const CAPTURE = "capture:";

/**
 * The name a plot keeps a capture by: its RPC's name after `capture:`, with
 * the device's route ahead as a trace's `name` has it, as `capture:fid.capture`
 * and `0/capture:fid.capture`. No signal's key reads so.
 */
export function captureKey({ route, rpc }: { route: string; rpc: string }) {
  const at = route && route !== "/" ? `${route.slice(1)}/` : "";
  return `${at}${CAPTURE}${rpc}`;
}

/** Whether `key` is a capture's (`captureKey`) and no signal's. */
export const isCaptureKey = (key: string) =>
  key.slice(key.lastIndexOf("/") + 1).startsWith(CAPTURE);

/** The protocol's code of each element type a capture frame carries. */
export type ElementType =
  0x10 | 0x11 | 0x20 | 0x21 | 0x40 | 0x41 | 0x42 | 0x80 | 0x81 | 0x82;
export type Elements =
  | Uint8Array
  | Int8Array
  | Uint16Array
  | Int16Array
  | Uint32Array
  | Int32Array
  | Float32Array
  | BigUint64Array
  | BigInt64Array
  | Float64Array;
/** The typed array of each element type, by its code. */
const ELEMENTS: Record<
  ElementType,
  new (buffer: ArrayBuffer, offset: number, length: number) => Elements
> = {
  0x10: Uint8Array,
  0x11: Int8Array,
  0x20: Uint16Array,
  0x21: Int16Array,
  0x40: Uint32Array,
  0x41: Int32Array,
  0x42: Float32Array,
  0x80: BigUint64Array,
  0x81: BigInt64Array,
  0x82: Float64Array,
};
/** The name of each element type a capture frame carries, by the protocol's code, as the hub's wire format names them (twinleaf-web/src/wire.rs). */
export const ELEMENT_NAMES: Record<ElementType, string> = {
  0x10: "u8",
  0x11: "i8",
  0x20: "u16",
  0x21: "i16",
  0x40: "u32",
  0x41: "i32",
  0x42: "f32",
  0x80: "u64",
  0x81: "i64",
  0x82: "f64",
};
/** The bytes of a capture frame before its strings. */
const CAPTURE_HEAD = HEADER + 48;

/** A trace's points of one flush. */
export interface Chunk {
  id: number;
  /** The decimation the points are of, 0 the finest. */
  level: number;
  /** Lifts the pen before the first point. */
  brk: boolean;
  xs: Float64Array;
  ys: Float32Array;
}

export interface PointsFrame {
  kind: "points";
  seq: number;
  chunks: Chunk[];
}

export interface SpectraFrame {
  kind: "spectra";
  seq: number;
  spectra: {
    id: number;
    f: Float32Array;
    a: Float32Array;
    floor: number | null;
  }[];
}

export interface CaptureFrame {
  kind: "capture";
  /** Always 0: a capture is no numbered change. */
  seq: number;
  route: string;
  rpc: string;
  number: number;
  type: ElementType;
  calibration: number;
  x0: number;
  dx: number;
  name: string;
  units: string;
  xName: string;
  xUnits: string;
  /** The device's own, over the frame's bytes: element i is `elements[i] * calibration` in `units` at `x0 + i * dx` in `xUnits`. */
  elements: Elements;
  /** The hub's estimate of their amplitude spectral density, `f` in cycles per x unit and `a` in `units` per root cycle per x unit, empty where it has none. */
  spectrum: { f: Float32Array; a: Float32Array };
}

export type Frame = PointsFrame | SpectraFrame | CaptureFrame;

/**
 * Decodes one binary frame, change `seq` or 0 in a snapshot. A frame of
 * another kind, or a capture of an element type the page does not read, is
 * null.
 */
export function decodeFrame(buf: ArrayBuffer): Frame | null {
  const dv = new DataView(buf);
  const kind = dv.getUint8(0);
  const seq = Number(dv.getBigUint64(8, true));
  if (kind === 1) {
    const count = dv.getUint16(HEADER, true);
    const chunks: Chunk[] = [];
    let off = HEADER + 2;
    for (let c = 0; c < count; c++) {
      const id = dv.getUint16(off, true);
      const brk = dv.getUint8(off + 2) === 1;
      const level = dv.getUint8(off + 3);
      const n = dv.getUint32(off + 4, true);
      off += 8;
      const xs = new Float64Array(n),
        ys = new Float32Array(n);
      for (let i = 0; i < n; i++) xs[i] = dv.getFloat64(off + i * 8, true);
      off += n * 8;
      for (let i = 0; i < n; i++) ys[i] = dv.getFloat32(off + i * 4, true);
      off += n * 4;
      chunks.push({ id, level, brk, xs, ys });
    }
    return { kind: "points", seq, chunks };
  }
  if (kind === 2) {
    const count = dv.getUint16(HEADER, true);
    const spectra: SpectraFrame["spectra"] = [];
    let off = HEADER + 8;
    for (let s = 0; s < count; s++) {
      const id = dv.getUint16(off, true),
        n = dv.getUint32(off + 4, true),
        floor = dv.getFloat64(off + 8, true);
      off += 16;
      const f = new Float32Array(n),
        a = new Float32Array(n);
      for (let i = 0; i < n; i++) f[i] = dv.getFloat32(off + i * 4, true);
      for (let i = 0; i < n; i++) a[i] = dv.getFloat32(off + (n + i) * 4, true);
      off += n * 8;
      spectra.push({ id, f, a, floor: isNaN(floor) ? null : floor });
    }
    return { kind: "spectra", seq, spectra };
  }
  if (kind === 3) {
    const type = dv.getUint8(28) as ElementType,
      Elements = ELEMENTS[type];
    if (!Elements) return null;
    const utf8 = new TextDecoder();
    let off = CAPTURE_HEAD;
    const [route, rpc, name, units, xName, xUnits] = Array.from(
      { length: 6 },
      (_, i) => {
        const length = dv.getUint16(48 + 2 * i, true),
          text = utf8.decode(new Uint8Array(buf, off, length));
        off += length;
        return text;
      },
    );
    const start = Math.ceil(off / 8) * 8,
      elements = new Elements(buf, start, dv.getUint32(24, true));
    const bins = Math.ceil((start + elements.byteLength) / 8) * 8,
      m = dv.getUint32(bins, true);
    const spectrum = {
      f: new Float32Array(buf, bins + 8, m),
      a: new Float32Array(buf, bins + 8 + 4 * m, m),
    };
    return {
      kind: "capture",
      seq,
      route,
      rpc,
      number: Number(dv.getBigUint64(16, true)),
      type,
      calibration: dv.getFloat32(32, true),
      x0: dv.getFloat32(36, true),
      dx: dv.getFloat32(40, true),
      name,
      units,
      xName,
      xUnits,
      elements,
      spectrum,
    };
  }
  return null;
}

/** The page's message naming the trace ids it shows as spectra. */
export const spectraMessage = (ids: number[]) =>
  JSON.stringify({ type: "spectra", traces: ids } satisfies PageMessage);
/** Whether the page holds a plot paused, so the hub holds its history as it was then. */
export const holdMessage = (on: boolean) =>
  JSON.stringify({ type: "hold", on } satisfies PageMessage);
/**
 * The page's ask of capture RPC `rpc` of the device at `route`: `type`
 * 'capture' for one capture now, 'repeat' for captures again and again
 * `delay` seconds after each, or 'stop' to take both back.
 */
export const captureMessage = (
  type: "capture" | "repeat" | "stop",
  route: string,
  rpc: string,
  delay?: number,
) => JSON.stringify({ type, route, rpc, ...(type === "repeat" && { delay }) });

/** The page's ask that the hub look each device up in the catalog of published firmware. */
export const checkMessage = () =>
  JSON.stringify({ type: "check" } satisfies PageMessage);
/** The page's ask to upgrade the device at `route` from `source`, a file's bytes following with no other message between. */
export const upgradeMessage = (route: string, source: ImageSource) =>
  JSON.stringify({ type: "upgrade", route, source } satisfies PageMessage);
/** The source of an upgrade: the newest release, the release in `file`, or the file `name` of `size` bytes. */
export const imageSource = {
  latest: (): ImageSource => ({ kind: "latest" }),
  release: (file: string): ImageSource => ({ kind: "release", file }),
  file: (name: string, size: number): ImageSource => ({
    kind: "file",
    name,
    size,
  }),
};
/** The page's ask of the upgrade of the device at `route`: `type` 'cancel' to take it back or clear it, 'retry' to run a failed one again. */
export const upgradeAsk = (type: "cancel" | "retry", route: string) =>
  JSON.stringify({ type, route } satisfies PageMessage);

/** What one device made of a call or a read; `unknown` may or may not have taken effect, and `skipped` sent nothing as another refused. */
export type Outcome =
  | { state: "ok"; route: string; value: unknown }
  | { state: "error" | "unknown" | "refused"; route: string; error: string }
  | { state: "skipped"; route: string };

/** An outcome for every route the call named, in its order. Nothing was sent unless `sent`. */
export interface CallReply {
  sent: boolean;
  results: Outcome[];
}

/** An outcome per readable name. */
export interface ReadReply {
  values: Record<string, Outcome>;
}

export interface FoundDevice {
  url: string;
  /** How it is reached. */
  interface: string;
  name: string | null;
  /** The subdevices routed behind it. */
  routes: { route: string; name: string | null }[];
}

export interface DiscoverReply {
  devices: FoundDevice[];
  /** Why a part of the scan could not run. */
  notices: string[];
}

/** One device to open, the subtree `source` of `url`, the root for none. */
export interface MountArg {
  url: string;
  source?: string | null;
}

export interface Pps {
  pps: number;
}

export interface History {
  seconds: number;
  bytes: number;
}

/** One trace of the hub `hub`, as `HubStart` named it, or null before one has, which the server refuses, between two times. */
interface TraceRange {
  hub: string | null;
  id: number;
  t0: number;
  t1: number;
}

export interface WindowArgs extends TraceRange {
  /** The plot's width in pixels, which the rows are decimated to. */
  width: number;
  /** Aborts the read. */
  signal?: AbortSignal;
}

export interface WindowReply {
  t0: number;
  t1: number;
  /** Raw rows per point, 1 for raw rows. */
  ratio: number;
  /** Split where the samples have gaps. */
  chunks: { x: number[]; y: number[] }[];
}

export interface RowsArgs extends TraceRange {
  limit: number;
}

/** `x` and `y` are empty when there are more than `limit` rows. */
export interface RowsReply {
  count: number;
  oldest: number | null;
  /** The seconds at the start of the range the history no longer holds. */
  missing: number;
  x: number[];
  y: number[];
}

/** An export of the raw rows of traces `ids`, which `/api/export` serves as a file (exportfile.ts). */
export interface ExportRange {
  hub: string | null;
  ids: number[];
  t0: number;
  t1: number;
}

/** A request of an /api route, `R` its reply. */
interface Outgoing<R> {
  method: "GET" | "POST";
  url: string;
  body?: string;
  /** Never set: what `send` types the reply by. */
  reply?: R;
}

/** The /api request of `path`: a GET with `query`, or a POST of `body` as JSON. */
const request = <R>(
  path: string,
  {
    query,
    body,
  }: {
    query?: Record<string, string | number | boolean | null>;
    body?: object;
  } = {},
): Outgoing<R> => ({
  method: body === undefined ? "GET" : "POST",
  url: query
    ? `${path}?${new URLSearchParams(query as Record<string, string>)}`
    : path,
  ...(body !== undefined && { body: JSON.stringify(body) }),
});

/**
 * Sends `request` and returns its reply, or throws the server's refusal as
 * an Error. Aborting `signal` ends the request, its reply unread, and
 * throws the signal's reason.
 */
async function send<R>(
  { method, url, body }: Outgoing<R>,
  signal?: AbortSignal,
): Promise<R> {
  const init =
    method === "GET"
      ? { signal }
      : {
          method,
          headers: { "content-type": "application/json" },
          body,
          signal,
        };
  const r = await fetch(url, init);
  const reply = await r
    .json()
    .catch(() => ({ error: `${r.status} ${r.statusText}` }));
  if (!r.ok) throw new Error(reply.error ?? `${r.status} ${r.statusText}`);
  return reply;
}

/** The request of each /api route, the one `protocol.rs` declares, as `api` sends it. */
export const requests = {
  /** Calls RPC `name` with `value`, as typed, on every device of `routes`. */
  call: (name: string, value: string, routes: string[]) =>
    request<CallReply>("/api/call", { body: { name, value, routes } }),
  /** Reads `names` of the device at `route`. */
  read: (route: string, names: string[]) =>
    request<ReadReply>("/api/read", { body: { route, names } }),
  /** Looks for devices, on the network too when `network`. */
  discover: (network: boolean) =>
    request<DiscoverReply>("/api/discover", { query: { network } }),
  /** Opens the devices in place of the hub's, or the proxy's default for none. */
  mount: (mounts: MountArg[]) =>
    request<Record<string, never>>("/api/mount", { body: { mounts } }),
  /** Sets the decimation every page shares. */
  setPps: (pps: number) => request<Pps>("/api/pps", { body: { pps } }),
  /** Keeps `seconds` of each stream's raw history, in at most `bytes` across every stream. */
  setHistory: (seconds: number, bytes: number) =>
    request<History>("/api/history", {
      body: { seconds, bytes: Math.round(bytes) },
    }),
  /** Reads trace `id` of hub `hub` between t0 and t1 for a plot `width` px wide. */
  window: ({ hub, id, t0, t1, width }: WindowArgs) =>
    request<WindowReply>("/api/window", {
      query: { hub, id, t0, t1, width: Math.round(width) },
    }),
  /** Reads every raw row of trace `id` of hub `hub` between t0 and t1, or, past `limit` rows, only how many. */
  rows: ({ hub, id, t0, t1, limit }: RowsArgs) =>
    request<RowsReply>("/api/rows", { query: { hub, id, t0, t1, limit } }),
};

type Api = {
  [K in keyof typeof requests]: (typeof requests)[K] extends (
    ...args: infer A
  ) => Outgoing<infer R>
    ? (...args: A) => Promise<R>
    : never;
};

/**
 * The /api routes. Each sends the request of `requests` its arguments
 * build and returns its reply. A window read ends as `signal` among its
 * arguments aborts it.
 */
export const api = Object.fromEntries(
  Object.entries(requests).map(([name, build]) => [
    name,
    (...args: unknown[]) =>
      send(
        (build as (...args: unknown[]) => Outgoing<unknown>)(...args),
        (args[0] as { signal?: AbortSignal } | undefined)?.signal,
      ),
  ]),
) as Api;
