// Copying plots' data to the clipboard: every raw sample of each plot's
// visible window, never the decimated points it draws, read from the hub's
// history. One block per plot, a title row then a header row then the rows,
// a blank line between blocks, as tab-separated text and as an HTML table,
// so a spreadsheet and a document each paste it as a table. Signals of one
// plot that sample at different times share the time column, each row
// holding the values sampled at that time.

import { api } from "./protocol.ts";
import { drawnKind, isSlice } from "./constants.ts";
import { timeAxis, titleOf } from "./plot.ts";
import type { CopyCheck, Target } from "./commands.ts";
import type {
  CaptureSignal,
  PlotSignal,
  PlotView,
  TraceSignal,
} from "./plot.ts";
import type { Session } from "./session.svelte.ts";
import type { Plot } from "./tabs.ts";

/** The most rows a copy holds; past it, a copy asks to export instead, as pastes this long bog down a spreadsheet. */
export const MAX_COPY_ROWS = 100_000;

/**
 * A sample's value as text: nine significant digits, which give back a
 * 32-bit float exactly, without the digits widening it to 64 bits invents.
 */
export const value = (v: number) => +v.toPrecision(9);

/** One signal's samples, `x` ascending. */
export interface Samples {
  key: string;
  units?: string;
  x: number[];
  y: number[];
}

/** One table of a copy. */
export interface Block {
  title?: string;
  header: string[];
  rows: unknown[][];
}

/**
 * One plot's table: a header of the time and each signal with its units,
 * and a row per distinct time, its value under each signal sampled then and
 * '' under the rest.
 */
export function blockTable(signals: Samples[], timeName = "time (s)") {
  const times = [...new Set(signals.flatMap((s) => s.x))].sort((a, b) => a - b);
  const index = new Map(times.map((t, i) => [t, i]));
  const rows = times.map((t) => [t, ...signals.map(() => "")]);
  signals.forEach((s, j) =>
    s.x.forEach((t, k) => (rows[index.get(t)!][j + 1] = value(s.y[k]))),
  );
  const header = [
    timeName,
    ...signals.map((s) => (s.units ? `${s.key} (${s.units})` : s.key)),
  ];
  return { header, rows };
}

/** The blocks as tab-separated text, a block with no title starting at its header. */
export function toTsv(blocks: Block[]) {
  return (
    blocks
      .map((b) =>
        [
          ...(b.title ? [b.title] : []),
          b.header.join("\t"),
          ...b.rows.map((r) => r.join("\t")),
        ].join("\n"),
      )
      .join("\n\n") + "\n"
  );
}

const escape = (v: unknown) =>
  String(v).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");

/** The blocks as HTML tables, each under its title. */
export function toHtml(blocks: Block[]) {
  const table = (b: Block) =>
    `${b.title ? `<p><b>${escape(b.title)}</b></p>` : ""}<table><thead><tr>${b.header.map((h) => `<th>${escape(h)}</th>`).join("")}</tr></thead><tbody>${b.rows
      .map((r) => `<tr>${r.map((v) => `<td>${escape(v)}</td>`).join("")}</tr>`)
      .join("")}</tbody></table>`;
  return `<meta charset="utf-8">${blocks.map(table).join("<br>")}`;
}

/** Puts the blocks on the clipboard, as tab-separated text and as HTML tables. */
export async function writeTables(blocks: Block[]) {
  await navigator.clipboard.write([
    new ClipboardItem({
      "text/plain": new Blob([toTsv(blocks)], { type: "text/plain" }),
      "text/html": new Blob([toHtml(blocks)], { type: "text/html" }),
    }),
  ]);
}

/**
 * The slices `plot`, a spectrum or a capture plot, shows, each as [trace,
 * slice]: as its PlotView `pv` shows them (PlotView `sliceOf`), or with
 * none on the page, each signal's newest spectrum; a signal with no slice
 * yet as one of no values.
 */
function slicesOf(session: Session, plot: Plot, pv: PlotView | undefined) {
  const captures = plot.kind === "capture";
  const traces = plot.items
    .map((i) => session.byKey.get(i.key) as PlotSignal | undefined)
    .filter((t) => t && !!t.shots === captures) as PlotSignal[];
  return traces.map(
    (t) =>
      [
        t,
        (pv ? pv.sliceOf(t) : (t as TraceSignal).spectrum) ?? { f: [], a: [] },
      ] as const,
  );
}

/**
 * What Ctrl+C on `targets`, plots as commands.ts gives them, would copy at
 * device time `now`, from the hub's count of the rows; the reason says why it
 * is not 'ok': more than a paste holds, or a window's start gone from history.
 */
export async function copyCheck(
  session: Session,
  now: number,
  targets: Target[],
): Promise<CopyCheck> {
  let total = 0,
    lost = 0;
  for (const { plot, view, pv } of targets) {
    if (!plot.items.length) continue;
    if (isSlice(plot.kind)) {
      total += Math.max(
        0,
        ...slicesOf(session, plot, pv).map(([, s]) => s.f.length),
      );
      continue;
    }
    const [t0, t1] = view.range(now);
    const traces = plot.items
      .map((i) => session.byKey.get(i.key))
      .filter(Boolean) as TraceSignal[];
    const replies = await Promise.all(
      traces.map((t) =>
        api.rows({ hub: session.id, id: t.meta.id, t0, t1, limit: 0 }),
      ),
    );
    total += replies.reduce((n, r) => n + r.count, 0);
    lost = Math.max(lost, ...replies.map((r) => r.missing));
  }
  if (total > MAX_COPY_ROWS)
    return {
      state: "too-many",
      rows: total,
      reason: "More than a paste holds: export instead",
    };
  if (lost)
    return {
      state: "partial",
      rows: total,
      reason: `The first ${lost.toFixed(1)} s are no longer in history`,
    };
  return { state: "ok", rows: total };
}

/**
 * Copies the data of `targets`, plots with signals, at device time `now`: a
 * time plot's every raw sample in its visible window, and a spectrum plot's
 * spectra as it shows them, each signal's density by frequency. Returns
 * `total`, the rows of every signal, past MAX_COPY_ROWS of which it copies
 * nothing; `rows`, those of the tables copied; and `lost`, the seconds from a
 * window's start that the history no longer holds.
 */
export async function copyData(
  session: Session,
  now: number,
  targets: Target[],
) {
  const blocks: Block[] = [];
  let total = 0,
    lost = 0;
  for (const { plot, view, pv } of targets) {
    if (isSlice(plot.kind)) {
      const slices = slicesOf(session, plot, pv),
        spectrum = drawnKind(plot) === "spectrum",
        meta = slices[0]?.[0].meta as CaptureSignal["meta"] | undefined;
      const table = blockTable(
        slices.map(([t, s]) => ({
          key: titleOf(t),
          units: spectrum
            ? t.meta.units
              ? `${t.meta.units}/√Hz`
              : "/√Hz"
            : t.meta.units,
          x: [...s.f],
          y: [...s.a],
        })),
        spectrum
          ? "frequency (Hz)"
          : `${meta?.xName || "x"}${meta?.xUnits ? ` (${meta.xUnits})` : ""}`,
      );
      total += table.rows.length;
      blocks.push({
        title: `${spectrum ? "Spectrum" : "Capture"} of ${slices.map(([t]) => titleOf(t)).join(", ")}`,
        ...table,
      });
      continue;
    }
    const [t0, t1] = view.range(now);
    const traces = plot.items
      .map((i) => session.byKey.get(i.key))
      .filter(Boolean) as TraceSignal[];
    const replies = await Promise.all(
      traces.map((t) =>
        api.rows({
          hub: session.id,
          id: t.meta.id,
          t0,
          t1,
          limit: MAX_COPY_ROWS,
        }),
      ),
    );
    total += replies.reduce((n, r) => n + r.count, 0);
    if (total > MAX_COPY_ROWS) continue;
    lost = Math.max(lost, ...replies.map((r) => r.missing));
    const time = timeAxis(traces[0].meta.epoch);
    const table = blockTable(
      traces.map((t, i) => ({
        key: t.key,
        units: t.meta.units,
        x: replies[i].x,
        y: replies[i].y,
      })),
      traces.every((t) => t.meta.epoch === "unix")
        ? "time (Unix s)"
        : "time (s)",
    );
    blocks.push({
      title: `${traces.map((t) => t.key).join(", ")} · ${time.readout(t0)} – ${time.readout(t1)}`,
      ...table,
    });
  }
  if (total <= MAX_COPY_ROWS) await writeTables(blocks);
  return { total, rows: blocks.reduce((n, b) => n + b.rows.length, 0), lost };
}
