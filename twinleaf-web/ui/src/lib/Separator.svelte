<script lang="ts">
  // The gap between the two sides of a split, or the edge of what lies over
  // the page, as the log drawer, which a drag moves. While it is
  // dragged, `onMove(ratio)` gives the ratio under the pointer, for the tiles
  // to show; letting go gives it to `onSet(ratio)`, once. Escape, a
  // cancelled pointer, or a change to the layout it was dragged in, as an
  // undo, gives `onMove(null)` and sets nothing.
  import { onDestroy, untrack } from "svelte";
  import type { HTMLAttributes } from "svelte/elements";
  import { claim } from "./keyrouter.ts";
  import type { Gutter, Tree } from "./layout.ts";

  /** The smallest share either side keeps. */
  const MIN_SHARE = 0.08;

  /** A gap's length and its split's, along the way it moves. */
  type Measured = { ratio: number } & (
    | { dir: "row"; w: number; split: { w: number } }
    | { dir: "col"; h: number; split: { h: number } }
  );

  /** Anything more is the element's own, as its label. */
  interface Props extends HTMLAttributes<HTMLDivElement> {
    /** The split's gap, as layout.ts `gutters` gives it. */
    gap: Pick<Gutter, "dir" | "ratio">;
    /** The tree it is a gap of. */
    layout: Tree | null;
    /** The same gap in px of the page, as the tiles are now. */
    measure: () => Measured;
    /** Where it is drawn. */
    style?: string;
    onMove: (ratio: number | null) => void;
    onSet: (ratio: number) => void;
    /** What else it is, to the stylesheet. */
    class?: string;
  }

  let {
    gap,
    layout,
    measure,
    style = undefined,
    onMove,
    onSet,
    class: more = "",
    ...rest
  }: Props = $props();

  let dragging = $state(false);
  let end: (() => void) | null = null;

  function down(e: PointerEvent & { currentTarget: HTMLDivElement }) {
    if (e.button !== 0) return;
    e.preventDefault();
    e.stopPropagation();
    const el = e.currentTarget;
    // A press made by script has no pointer to hold.
    if (e.isTrusted) el.setPointerCapture(e.pointerId);
    const g = measure(),
      row = g.dir === "row";
    // The pointer keeps its place on the gap as the gap moves.
    const at = (ev: PointerEvent) => (row ? ev.clientX : ev.clientY);
    const start = at(e),
      from = g.ratio;
    const room = row ? g.split.w - g.w : g.split.h - g.h;
    let ratio = from;
    dragging = true;
    const move = (ev: PointerEvent) => {
      ratio = Math.min(
        1 - MIN_SHARE,
        Math.max(MIN_SHARE, from + (at(ev) - start) / room),
      );
      onMove(ratio);
    };
    const unclaim = claim("drag", { on: { cancel: () => stop(false) } });
    const up = () => stop(true);
    const cancel = () => stop(false);
    const stop = (set: boolean) => {
      el.removeEventListener("pointermove", move);
      el.removeEventListener("pointerup", up);
      el.removeEventListener("pointercancel", cancel);
      unclaim();
      if (el.hasPointerCapture(e.pointerId))
        el.releasePointerCapture(e.pointerId);
      dragging = false;
      end = null;
      onMove(null);
      if (set && ratio !== from) onSet(ratio);
    };
    el.addEventListener("pointermove", move);
    el.addEventListener("pointerup", up);
    el.addEventListener("pointercancel", cancel);
    end = () => stop(false);
  }

  $effect(() => {
    layout;
    untrack(() => end?.());
  });
  onDestroy(() => end?.());
</script>

<div
  {...rest}
  class="separator {more}"
  class:active={dragging}
  data-dir={gap.dir}
  role="separator"
  aria-orientation={gap.dir === "row" ? "vertical" : "horizontal"}
  aria-valuenow={Math.round(gap.ratio * 100)}
  aria-valuemin={MIN_SHARE * 100}
  aria-valuemax={100 - MIN_SHARE * 100}
  {style}
  onpointerdown={down}
></div>
