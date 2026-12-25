// The cursors of a plot as one frame shows them: where their lines, tags,
// tabs and marks go (`layCursors`), how those are painted (`paintCursors`),
// and what a cursor dragged with Shift snaps to (`snapTarget`). A frame of
// plot.ts gives the values it drew its axes by, a `CursorFrame`, and gets
// back the parts a press lands on. Which part a press takes hold of, and
// where the drag puts its cursor, is plot.ts's.

import type { CursorName, Pair } from "./cursors.ts";
import type { Rect } from "./gl.ts";
import type { Axis, Geometry, Pressable, Side, Theme, YScale } from "./plot.ts";
import type { Candidate, SnapSignal } from "./snap.ts";
import { pickSnap, SNAP, snapCandidates } from "./snap.ts";

/** An axis as its pair of cursors reads it: the pair, the axis's scale, to client px, and how a tag writes a place on it. */
interface CursorAxis {
  pair: Pair;
  scale: YScale;
  text: (v: number) => string;
}

/** What a cursor dragged with Shift snapped to, with the cursor's axis and name. */
export type Snapped = Candidate & {
  kind: "x" | "y";
  name: CursorName;
  axisKey?: string;
};

/** What a frame gives its cursors to be laid out by. */
export interface CursorFrame {
  geo: Pick<Geometry, "plot" | "lanes" | "tabs" | "xTabs">;
  body: Rect;
  x: CursorAxis & { ticks: readonly number[] };
  ys: (CursorAxis & { axis: Axis })[];
  color: Record<CursorName, string>;
  width: (text: string) => number; // How wide a text is drawn, in px.
  labels: readonly (Rect & { axis?: string })[]; // The numbers on the axes, each with its y axis's key.
  snapped: Snapped | null;
  hover: { x: number; y: number } | null;
  hoverAxis?: Axis; // The pointer, and the y axis it is on.
  parted: { name: boolean; value: boolean }; // Whether X1's and X2's tags are on their outer sides, kept from frame to frame.
}

/** A tag laid in a lane, centred at height `cy`: along its `side`, or with null across the plot. */
export type LaidTag = Rect & { lane?: Rect; side: Side | null; cy: number };

/**
 * The least room, in px, between two of a y axis's numbers, between a lane's
 * numbers and the next lane's, and about the tabs of the Y cursors resting
 * in a lane.
 */
export const CLEAR = 2;
/** A cursor's tab, in px: its name, on the axis it reads, or resting where it is dragged out of; and from one tab or row of tags to the next, `step`. */
export const TAB = { w: 22, h: 14, step: 14 + CLEAR };
/** How near, in px, the tags of two cursors come before they part to their outer sides; and how much further apart they are before they come back. */
const TAG_NEAR = 4;
export const TAG_HELD = 6;
/**
 * How far a cursor's line runs past the plot's edge into its axis, in px:
 * as a tick mark would, short of the tick labels, which begin GUTTER.gap px
 * from the plot beside it and further below it.
 */
const CURSOR_STUB = 4;
/** How far to either side of a cursor's line, in px, a press still lands on it. */
const CURSOR_GRAB = 6;
/** The radius, in px, of the ring on what a cursor dragged with Shift snapped to. */
const SNAP_RING = 5;
const NAMES = ["a", "b"] as const;
const NAMED = { x: { a: "X1", b: "X2" }, y: { a: "Y1", b: "Y2" } };

/** Whether boxes `a` and `b` overlap. */
export const overlaps = (a: Rect, b: Rect) =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

/**
 * The left edge of a tag `w` wide and `h` high centred at height `cy`,
 * laid along `side` of `lane`: against the side, or further in past the
 * tags of `laid` there that it would overlap, so tags at one height stand
 * side by side. It joins `laid`.
 */
export function tagSlot(
  laid: LaidTag[],
  lane: Rect,
  side: Side,
  cy: number,
  w: number,
  h: number,
) {
  const left = side === "left",
    near = laid.filter(
      (t) =>
        t.lane === lane &&
        (t.side === side || t.side === null) &&
        Math.abs(t.cy - cy) < (t.h + h) / 2,
    );
  let x = left ? lane.x + 1 : lane.x + lane.w - 1 - w;
  // From the side inward, so past one it is past all before.
  for (const t of near.sort((s, t) =>
    left ? s.x - t.x : t.x + t.w - s.x - s.w,
  ))
    if (x < t.x + t.w + 2 && x + w + 2 > t.x)
      x = left ? t.x + t.w + 2 : t.x - 2 - w;
  laid.push({ lane, side, cy, x, y: cy - h / 2, w, h });
  return x;
}

/**
 * The cursors' parts, in the order they are drawn: every line, then the
 * mark on what a cursor dragged with Shift snapped to, then every tag, then
 * the tabs, so a tag lies over any line and what lies over another takes
 * the press there.
 *
 * X1 and X2 are lines through every lane, named just above the x axis,
 * their place at the top of the plot beside the line, and where the tags
 * of the two would come near each other, each on its line's outer side;
 * Y1 and Y2 lines across their axis's lane, named just inside it beside
 * the axis, their level next to the name. Every tag is inside the plot, so
 * none covers a tick label, and each line runs on CURSOR_STUB px past the
 * plot's edge into its axis, as a tick mark does, to be set against one. A
 * cursor out of view is named at the edge it lies beyond, with an arrow,
 * by a tag to drag it back into view by. A cursor not yet placed rests as
 * a tab to drag out, shown while the pointer is on its axis: X1 and X2 at
 * the x axis's left end, and Y1 with Y2 above it at the foot of each y
 * axis, at the axis's outer edge, above the time labels and clear of a
 * header floating over the plot's top. A stacked plot has a pair at the
 * foot of each lane; a lane with room for one tab alone has that of the
 * first cursor not placed, and a lane shorter than a tab has none. A pull
 * across an axis draws a cursor out too.
 */
export function layCursors({
  geo,
  body,
  x,
  ys,
  color,
  width,
  labels,
  snapped: s,
  hover,
  hoverAxis,
  parted,
}: CursorFrame): Pressable[] {
  const P = geo.plot,
    [from, to] = x.scale.domain();
  const lines: Pressable[] = [],
    tags: Pressable[] = [],
    tabs: Pressable[] = [],
    placed: LaidTag[] = [];
  const within = (v: number, lo: number, hi: number) =>
    Math.min(hi, Math.max(lo, v));
  // The box and text of a tag centred on (cx, cy), or, with `align`, beside cx on that side.
  const tag = (cx: number, cy: number, text: string, align = "center") => {
    const w = Math.max(TAB.w, width(text) + 6);
    const x = align === "left" ? cx : align === "right" ? cx - w : cx - w / 2;
    return {
      x: Math.round(x),
      y: Math.round(cy - TAB.h / 2),
      w,
      h: TAB.h,
      text,
    };
  };
  // An X cursor's tag where it is laid: at `box`, or, where that would cover
  // a tag laid before it, `row` px further into the plot, a row at a time.
  // The tags laid along the lanes' sides after it stand clear of it (`tagSlot`).
  const laid = (box: ReturnType<typeof tag>, row: number) => {
    while (
      placed.some((t) => overlaps(t, box)) &&
      box.y + row >= P.y &&
      box.y + row + box.h <= P.y + P.h
    )
      box = { ...box, y: box.y + row };
    const cy = box.y + box.h / 2;
    placed.push({
      ...box,
      lane: geo.lanes.find((l) => cy >= l.y && cy <= l.y + l.h),
      side: null,
      cy,
    });
    return box;
  };
  const xTagY = P.y + P.h - TAB.h / 2 - 1,
    xValueY = P.y + TAB.h / 2 + 2;
  // The X cursors in view, each with its tags where they sit with the other cursor away: its name
  // centred on its line, held inside the plot, and its value right of the line, or left of it at the plot's right edge.
  const seen = NAMES.flatMap((name) => {
    const v = x.pair[name];
    if (v === null || !(v >= from && v <= to)) return [];
    const px = Math.round(x.scale(v)) + 0.5,
      text = x.text(v),
      flip = px + width(text) + 10 > P.x + P.w;
    return {
      name,
      px,
      text,
      nameTag: tag(
        within(px, P.x + TAB.w / 2, P.x + P.w - TAB.w / 2),
        xTagY,
        NAMED.x[name],
      ),
      valueTag: tag(
        flip ? px - 2 : px + 2,
        xValueY,
        text,
        flip ? "right" : "left",
      ),
    };
  });
  // Two whose tags would come near each other have them on their outer sides, the left cursor's left of its
  // line and the right one's right of its, whichever of X1 and X2 each is, so each stays against its own line:
  // once their boxes come within TAG_NEAR px of each other along x, and from then until those are TAG_HELD px
  // further apart, so a pair held at the distance where they part does not change sides back and forth.
  // Staying inside the plot comes first: a value with no room on its outer side stays where it sits alone, and
  // a name is held in at the edge. Tags that still meet there are laid in rows (`laid`).
  const part = (which: "name" | "value", a: Rect, b: Rect) =>
    (parted[which] =
      Math.max(a.x, b.x) - Math.min(a.x + a.w, b.x + b.w) <
      TAG_NEAR + (parted[which] ? TAG_HELD : 0));
  if (seen.length === 2) {
    const [l, r] = seen[0].px <= seen[1].px ? seen : [seen[1], seen[0]];
    if (part("value", l.valueTag, r.valueTag)) {
      const left = tag(l.px - 2, xValueY, l.text, "right"),
        right = tag(r.px + 2, xValueY, r.text, "left");
      if (left.x >= P.x) l.valueTag = left;
      if (right.x + right.w <= P.x + P.w) r.valueTag = right;
    }
    if (part("name", l.nameTag, r.nameTag)) {
      const held = (b: ReturnType<typeof tag>) => ({
        ...b,
        x: within(b.x, Math.ceil(P.x), Math.floor(P.x + P.w - b.w)),
      });
      l.nameTag = held(tag(l.px, xTagY, NAMED.x[l.name], "right"));
      r.nameTag = held(tag(r.px, xTagY, NAMED.x[r.name], "left"));
    }
  } else parted.name = parted.value = false;
  for (const name of NAMES) {
    const v = x.pair[name],
      cursor = { kind: "x" as const, name, fill: color[name] },
      text = NAMED.x[name];
    const c = seen.find((s) => s.name === name);
    if (v === null)
      tabs.push({ part: "tab", ...cursor, text, ...geo.xTabs[name] });
    else if (c) {
      const at = c.px,
        runs = [
          ...geo.lanes.map((lane) => [at, lane.y, at, lane.y + lane.h]),
          [at, P.y + P.h, at, P.y + P.h + CURSOR_STUB],
        ];
      lines.push({
        part: "line",
        ...cursor,
        at,
        runs,
        x: at - CURSOR_GRAB,
        y: P.y,
        w: 2 * CURSOR_GRAB,
        h: P.h + CURSOR_STUB,
      });
      tags.push({ part: "tag", ...cursor, at, ...laid(c.nameTag, -TAB.step) });
      tags.push({ part: "tag", ...cursor, at, ...laid(c.valueTag, TAB.step) });
    } else {
      const step = name === "b" ? TAB.w + 10 : 0;
      const box =
        v < from
          ? tag(P.x + TAB.w / 2 + 4 + step, xTagY, `‹${text}`)
          : tag(P.x + P.w - TAB.w / 2 - 4 - step, xTagY, `${text}›`);
      tags.push({
        part: "tag",
        ...cursor,
        edge: true,
        ...laid(box, -TAB.step),
      });
    }
  }
  for (const { axis, pair, scale, text } of ys) {
    const { lane, side, key } = axis,
      left = side === "left",
      foot = lane.y + lane.h;
    // A tag of `text` centred at height `cy`, laid along the axis's side of the lane.
    const beside = (cy: number, text: string) => {
      const t = tag(0, cy, text, "left");
      return { ...t, x: Math.round(tagSlot(placed, lane, side, cy, t.w, t.h)) };
    };
    // The tabs of the cursors not yet placed, as many as the lane has room for, which made its axis wide enough for them.
    const room = geo.tabs[geo.lanes.indexOf(lane)],
      resting = NAMES.filter((name) => pair[name] === null).slice(0, room);
    for (const name of NAMES) {
      const v = pair[name],
        cursor = { kind: "y" as const, name, key, axis, fill: color[name] },
        named = NAMED.y[name],
        second = name === "b";
      if (v === null) {
        if (resting.includes(name))
          tabs.push({
            part: "tab",
            ...cursor,
            text: named,
            x: left ? axis.x0 + 2 : axis.x1 - TAB.w - 2,
            y: foot - (room === 2 && second ? 2 : 1) * TAB.step,
            w: TAB.w,
            h: TAB.h,
          });
        continue;
      }
      const at = scale(v);
      if (!isFinite(at)) continue;
      if (at >= lane.y && at <= foot) {
        const y = Math.round(at) + 0.5,
          x0 = lane.x - (left ? CURSOR_STUB : 0),
          x1 = lane.x + lane.w + (left ? 0 : CURSOR_STUB);
        lines.push({
          part: "line",
          ...cursor,
          at,
          runs: [[x0, y, x1, y]],
          x: x0,
          y: y - CURSOR_GRAB,
          w: x1 - x0,
          h: 2 * CURSOR_GRAB,
        });
        // Its name, then its level, side by side from the axis inward, kept within the lane.
        const cy = within(at, lane.y + TAB.h / 2, foot - TAB.h / 2);
        for (const s of [named, text(v)])
          tags.push({ part: "tag", ...cursor, at, ...beside(cy, s) });
      } else {
        const step = TAB.h / 2 + 1 + (second ? TAB.step : 0);
        tags.push({
          part: "tag",
          ...cursor,
          edge: true,
          ...(at < lane.y
            ? beside(lane.y + step, `${named}˄`)
            : beside(foot - step, `${named}˅`)),
        });
      }
    }
  }
  // While a cursor dragged with Shift is snapped, a mark on what it snapped
  // to: a ring on the signal's point; an outline about the tick's number
  // or the other cursor's name; or, for a tick with no number or 0, a ring
  // on the cursor's line at the pointer.
  const marks: Pressable[] = [];
  if (s) {
    const y = ys.find(({ axis }) =>
      s.kind === "y"
        ? axis.key === s.axisKey
        : axis.plans.some((p) => p.t.key === s.key),
    );
    const along = s.kind === "x" ? x.scale(s.v) : y ? y.scale(s.v) : NaN;
    const mark = {
      part: "snap" as const,
      through: true as const,
      name: s.name,
      fill: color[s.name],
    };
    const ring = (cx: number, cy: number) => ({
      ...mark,
      cx,
      cy,
      x: cx - SNAP_RING,
      y: cy - SNAP_RING,
      w: 2 * SNAP_RING,
      h: 2 * SNAP_RING,
    });
    const label =
      s.from === "tick" &&
      labels.find((b) =>
        s.kind === "x"
          ? b.axis === undefined && Math.abs(b.x + b.w / 2 - along) < 1
          : b.axis === s.axisKey && Math.abs(b.y + b.h / 2 - along) < 2,
      );
    const named =
      s.from === "cursor" &&
      tags.find(
        (t) =>
          t.kind === s.kind &&
          t.name !== s.name &&
          t.key === s.axisKey &&
          !t.edge &&
          t.text === NAMED[s.kind][t.name!],
      );
    const about = label || named;
    const it =
      s.point && y
        ? ring(x.scale(s.point.x), y.scale(s.point.y))
        : about
          ? {
              ...mark,
              x: about.x - 2,
              y: about.y - 2,
              w: about.w + 4,
              h: about.h + 4,
            }
          : hover &&
            (s.kind === "x" ? ring(along, hover.y) : ring(hover.x, along));
    if (it && [it.x, it.y].every(Number.isFinite)) marks.push(it);
  }
  const parts = [...lines, ...marks, ...tags, ...tabs];
  // A tab shows while the pointer is on it, plainly, or on its axis; or on another tab or edge tag of its y axis.
  const on =
    hover &&
    parts.findLast(
      (p) =>
        !p.through &&
        hover.x >= p.x &&
        hover.x < p.x + p.w &&
        hover.y >= p.y &&
        hover.y < p.y + p.h,
    );
  const overX =
    !!hover &&
    hover.y > P.y + P.h &&
    hover.x >= body.x &&
    hover.x <= body.x + body.w;
  for (const t of tabs) {
    const beside =
      t.kind === "x"
        ? overX
        : t.axis === hoverAxis ||
          ((on?.part === "tab" || on?.edge) && on.axis === t.axis);
    t.alpha = t === on ? 1 : beside ? 0.6 : 0;
  }
  return parts;
}

/** Shades the span between the cursors of each pair, and draws `parts` over it. */
export function paintCursors(
  ctx: CanvasRenderingContext2D,
  T: Theme,
  { geo: { plot: P, lanes }, x, ys }: CursorFrame,
  parts: readonly Pressable[],
) {
  ctx.fillStyle = T.span;
  if (x.pair.a !== null && x.pair.b !== null) {
    const [l, r] = [x.scale(x.pair.a), x.scale(x.pair.b)]
      .sort((a, b) => a - b)
      .map((px) => Math.min(P.x + P.w, Math.max(P.x, px)));
    if (r > l) for (const lane of lanes) ctx.fillRect(l, lane.y, r - l, lane.h);
  }
  for (const {
    axis: { lane },
    pair,
    scale,
  } of ys) {
    if (pair.a === null || pair.b === null) continue;
    const [t, b] = [scale(pair.a), scale(pair.b)]
      .sort((a, b) => a - b)
      .map((py) => Math.min(lane.y + lane.h, Math.max(lane.y, py)));
    if (b > t) ctx.fillRect(lane.x, t, lane.w, b - t);
  }
  for (const p of parts) {
    if (p.part === "line") {
      ctx.strokeStyle = p.fill;
      ctx.beginPath();
      for (const [x0, y0, x1, y1] of p.runs) {
        ctx.moveTo(x0, y0);
        ctx.lineTo(x1, y1);
      }
      ctx.stroke();
    } else if (p.part === "snap") {
      ctx.strokeStyle = p.fill;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      if (p.cx === undefined) ctx.rect(p.x + 0.5, p.y + 0.5, p.w - 1, p.h - 1);
      else ctx.arc(p.cx, p.cy!, SNAP_RING, 0, Math.PI * 2);
      ctx.stroke();
      ctx.lineWidth = 1;
    } else if (p.text && (p.alpha ?? 1) > 0) {
      ctx.globalAlpha = p.alpha ?? 1;
      ctx.fillStyle = p.fill!;
      ctx.fillRect(p.x, p.y, p.w, p.h);
      ctx.fillStyle = T.tagText;
      ctx.textAlign = "center";
      ctx.fillText(p.text, p.x + p.w / 2, p.y + TAB.h / 2 + 4);
      ctx.globalAlpha = 1;
    }
  }
}

/**
 * What cursor `name` dragged with Shift held snaps to (snap.ts), of what
 * `frame` drew and the `signals` it drew, when without Shift it would be at
 * client px `at` along its axis with the pointer at client px `across` the
 * other way: an X cursor, or with `key` a Y cursor of that y axis. `held` is
 * the id of what it snapped to on the move before. The target's `v` is
 * where the cursor goes; null to follow the pointer.
 *
 * Each target is placed as the plot draws it: a tick of the x axis at its
 * mark on the plot's bottom edge, of a y axis at its mark on the edge of
 * the axis's gutter by the plot, and a signal's point where its lane
 * draws it.
 */
export function snapTarget(
  { geo: { plot: P }, x, ys }: CursorFrame,
  signals: readonly SnapSignal[],
  name: CursorName,
  at: number,
  across: number,
  key?: string,
  held?: string,
): Candidate | null {
  const other = name === "a" ? "b" : "a",
    pointer = { along: at, across },
    [x0, x1] = x.scale.domain();
  if (key === undefined) {
    const near = [
      x.scale.invert(at - SNAP.jump),
      x.scale.invert(at + SNAP.jump),
    ] as const;
    const placed = snapCandidates({
      axis: "x",
      view: [x0, x1],
      ticks: x.ticks,
      other: x.pair[other],
      signals,
      near,
    }).map((c) => {
      const y =
        c.point &&
        ys.find(({ axis }) => axis.plans.some((p) => p.t.key === c.key));
      return {
        ...c,
        along: x.scale(c.v),
        across:
          c.from === "tick"
            ? P.y + P.h
            : c.point && y
              ? y.scale(c.point.y)
              : null,
      };
    });
    return pickSnap(placed, pointer, held);
  }
  const y = ys.find(({ axis }) => axis.key === key);
  if (!y) return null;
  const { axis, scale } = y,
    { lane } = axis,
    edge = axis.side === "left" ? axis.x1 : axis.x0;
  const placed = snapCandidates({
    axis: "y",
    view: [scale.invert(lane.y + lane.h), scale.invert(lane.y)],
    ticks: axis.ticks,
    other: y.pair[other],
    signals: signals.filter((s) => axis.plans.some((p) => p.t.key === s.key)),
    xs: [x.pair.a, x.pair.b],
    xView: [x0, x1],
  }).map((c) => ({
    ...c,
    along: scale(c.v),
    across: c.from === "tick" ? edge : c.point ? x.scale(c.point.x) : null,
  }));
  return pickSnap(placed, pointer, held);
}
