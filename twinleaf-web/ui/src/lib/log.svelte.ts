// The hub's log on the page: its lines as the log drawer lists them, what
// of them is unseen, and the drawer's own state, open or closed, its
// height and its filters.
//
// The hub sends each line as a `log` message (twinleaf-web/src/protocol.rs),
// the newest of them again in every snapshot. The lines are a hub's: a
// snapshot of a hub new to the page drops what the page held, and a line the
// page holds already, by its number, is not taken twice. The Hub
// (hub.svelte.ts) hands every snapshot and every `log` here, and the lines
// outlive its sessions.
//
// A row is one line, or several in a row that say the same: lines of one
// level from one source with the same words, or losses of one cause of one
// stream of one device, their samples summed. A link's drop is always a
// row of its own, and the line of its return gives that row how long the
// link was down, which the drawer draws as the outage's divider.
//
// A warning or an error that arrives while the drawer is closed is unseen
// until it opens. The lines a hub held before the page first heard it, its
// first snapshot's, were never unseen: they are what led up to now.
//
// Whether the drawer is open and how tall it is are kept under KEY, as the
// docks' arrangement is under its own.

import type {
  Level,
  LogMessage,
  LossLine,
  SampleLossLine,
  Source,
} from "./protocol.ts";

/** The most rows the page keeps: the oldest go first. */
export const KEPT = 1000;
/** The levels, gravest first, as the drawer's toggles list them. */
export const LEVELS: Level[] = ["error", "warn", "info", "debug"];
/** The localStorage key of the drawer's state. */
export const KEY = "tl-log-v1";
/** The drawer's height, a share of the page between the top bar and the status bar: where it starts, and how far a drag takes it. */
export const SIZE = { default: 30, min: 15, max: 70 };

/** What tells two lines that say the same apart from any other, or null for a line that is always a row of its own. */
function sameAs(line: LogMessage) {
  if (line.loss?.cause === "link") return null;
  if (line.loss)
    return `loss ${line.route} ${line.loss.cause} ${line.loss.stream}`;
  return `${line.level} ${line.source} ${line.part} ${line.route} ${line.text}`;
}

/** What marks a part of the proxy among the sources a filter may name, ahead of the part's name: no device's route starts so. */
export const PART = "part:";

/** One line, or several in a row that say the same. */
export interface Row {
  id: number;
  /** What lines must share to join it, or null for a row that takes none. */
  key: string | null;
  /** Its newest line's number. */
  n: number;
  /** How many lines it stands for. */
  count: number;
  /** This and the fields down to `text` are its newest line's. */
  wall: number;
  time: number | null;
  level: Level;
  source: Source;
  part: string | null;
  route: string | null;
  text: string;
  /** What it says was lost, its samples summed. */
  loss: LossLine | undefined;
  /** On the row of a link's drop, the seconds the link was down once it is back. */
  back?: number;
}

/** What of the rows the drawer shows. */
export interface Filter {
  levels: Record<Level, boolean>;
  lossOnly: boolean;
  source: string;
  query: string;
}

/** How many warnings and errors arrived unseen. */
export interface Unseen {
  error: number;
  warn: number;
}

/**
 * What of `row` shows under the filter: nothing unless it is of the source
 * chosen ('' for every source, a device's route for the lines of that
 * device, whoever said them, or PART and a part of the proxy for the lines
 * that part said). Then `line`, the row itself, while its level is on, it is
 * of a loss when only those show, and `text(row)`, what the drawer writes of
 * it, holds every word typed; and `cut`, the divider of the outage after the
 * row of a link's drop, whatever else the filter hides.
 */
export function shows(
  row: Row,
  { levels, lossOnly, source, query }: Filter,
  text: (row: Row) => string,
) {
  const of = !source || row.route === source || PART + row.part === source;
  const words = query.toLowerCase().split(/\s+/).filter(Boolean),
    said = words.length ? text(row).toLowerCase() : "";
  const line =
    of &&
    levels[row.level] &&
    (!lossOnly || !!row.loss) &&
    words.every((w) => said.includes(w));
  return {
    row,
    line,
    cut: of && row.loss?.cause === "link" && row.loss.seconds == null,
  };
}

export class Log {
  /** The rows kept, oldest first. */
  rows = $state.raw<Row[]>([]);
  /** How many warnings and errors arrived unseen, by level. */
  unseen = $state.raw<Unseen>({ error: 0, warn: 0 });
  /** Whether the drawer is open. */
  open = $state(false);
  /** The levels the drawer shows. */
  levels = $state<Record<Level, boolean>>({
    error: true,
    warn: true,
    info: true,
    debug: false,
  });
  /** Whether the drawer shows only the lines of a loss. */
  lossOnly = $state(false);
  /** The source whose lines the drawer shows: '' for all, a device's route, or PART and a part of the proxy. */
  source = $state("");
  /** What the drawer's filter holds. */
  query = $state("");
  /** The drawer's height, as a share of SIZE's. */
  size = $state(SIZE.default);

  /** The id of the hub the lines are of. */
  #hub: string | null = null;
  /** Whether the hub is new to the page since its last snapshot, so that snapshot's lines were never unseen. */
  #fresh = false;
  /** The number of the newest line taken of the hub. */
  #last = 0;

  declare storage: Pick<Storage, "getItem" | "setItem"> | null;

  /** `storage` is localStorage, or anything with its getItem and setItem. */
  constructor(storage: Pick<Storage, "getItem" | "setItem"> | null = null) {
    this.storage = storage;
    try {
      const saved = JSON.parse(storage?.getItem(KEY) ?? "null");
      this.open = saved?.open === true;
      if (saved?.size >= SIZE.min && saved?.size <= SIZE.max)
        this.size = saved.size;
    } catch {
      // What is saved cannot be read: the defaults stand.
    }
  }

  #save() {
    try {
      this.storage?.setItem(
        KEY,
        JSON.stringify({ open: this.open, size: this.size }),
      );
    } catch {
      // The storage refuses it: it is not kept.
    }
  }

  /** How many lines the rows kept stand for, by level, and `loss` those of a loss. */
  counts = $derived.by(() => {
    const out = { error: 0, warn: 0, info: 0, debug: 0, loss: 0 };
    for (const row of this.rows) {
      out[row.level] += row.count;
      if (row.loss) out.loss += row.count;
    }
    return out;
  });

  /** The sources the filter may name: the devices at `routes`, and the devices and the parts of the proxy the rows are of, with the one chosen while no row is of it. */
  sources(routes: Iterable<string>) {
    const of = this.rows.flatMap((row) => [
      row.route,
      row.part === null ? null : PART + row.part,
    ]);
    return [...new Set([...routes, ...of, this.source || null])].filter(
      (source) => source !== null,
    );
  }

  /** Notes a snapshot of hub `id`: the lines of another hub go, the unseen among them too. */
  snapshot(id: string) {
    this.#fresh = id !== this.#hub;
    if (!this.#fresh) return;
    this.#hub = id;
    this.#last = 0;
    this.rows = [];
    this.unseen = { error: 0, warn: 0 };
  }

  /** Takes `log` message `msg`, which a snapshot holds when `inSnapshot`. */
  take(msg: LogMessage, inSnapshot: boolean) {
    if (!(msg.n > this.#last)) return;
    this.#last = msg.n;
    const {
      n,
      wall,
      time = null,
      level,
      source,
      part = null,
      route = null,
      text,
      loss,
    } = msg;
    if (level in this.unseen && !this.open && !(inSnapshot && this.#fresh))
      this.unseen = {
        ...this.unseen,
        [level]: this.unseen[level as keyof Unseen] + 1,
      };
    const rows = this.rows.slice(),
      last = rows.at(-1),
      key = sameAs(msg);
    if (loss?.cause === "link" && loss.seconds != null) {
      const down = rows.findLastIndex(
        (r) =>
          r.route === route &&
          r.loss?.cause === "link" &&
          r.loss.seconds == null &&
          r.back === undefined,
      );
      if (down >= 0) rows[down] = { ...rows[down], back: loss.seconds };
    }
    if (last && key !== null && last.key === key) {
      // A link's lines have no key, so lines that share one lost samples.
      const summed = loss
        ? {
            ...(loss as SampleLossLine),
            samples:
              (last.loss as SampleLossLine).samples +
              (loss as SampleLossLine).samples,
          }
        : undefined;
      rows[rows.length - 1] = {
        ...last,
        n,
        count: last.count + 1,
        wall,
        time,
        text,
        loss: summed,
      };
    } else
      rows.push({
        id: n,
        key,
        n,
        count: 1,
        wall,
        time,
        level,
        source,
        part,
        route,
        text,
        loss,
      });
    this.rows = rows.length > KEPT ? rows.slice(rows.length - KEPT) : rows;
  }

  /** Opens the drawer, on the lines of a loss alone with `lossOnly`, on every line without: what was unseen is seen. */
  show(lossOnly = false) {
    this.lossOnly = lossOnly;
    this.open = true;
    this.unseen = { error: 0, warn: 0 };
    this.#save();
  }

  /** Closes the drawer. */
  hide() {
    this.open = false;
    this.#save();
  }

  /** Shows the lines of `level`, or hides them while they show. */
  toggleLevel(level: Level) {
    this.levels[level] = !this.levels[level];
  }

  /** Shows only the lines of a loss, with `on`, or every line. */
  onlyLoss(on: boolean) {
    this.lossOnly = on;
  }

  /** Shows the lines of `source`: '' for every source, a device's route, or PART and a part of the proxy. */
  setSource(source: string) {
    this.source = source;
  }

  /** Shows the lines that hold every word of `query`. */
  setQuery(query: string) {
    this.query = query;
  }

  /** Keeps `size` as the drawer's height, a share of SIZE's. */
  resize(size: number) {
    if (!(size >= SIZE.min && size <= SIZE.max) || size === this.size) return;
    this.size = size;
    this.#save();
  }
}
