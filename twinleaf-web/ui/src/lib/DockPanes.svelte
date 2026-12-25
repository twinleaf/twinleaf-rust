<script lang="ts">
  // The page's docks and its tiles, side by side in one pane group: each
  // dock's width and its handle, the rail a hidden dock shuts to, and the
  // slide between the two. What is in the panes is the page's: `dock` draws
  // what dock `side`'s frame holds, its panels, or its rail while `railed`;
  // `tiles` the pane between the docks; and `onpress` hears a press in a
  // dock's frame.
  import { untrack } from "svelte";
  import { MediaQuery } from "svelte/reactivity";
  import * as Resizable from "$lib/components/ui/resizable/index.ts";
  import { claim } from "./keyrouter.ts";
  import { prefs } from "./prefs.svelte.ts";
  import * as clock from "./clock.ts";
  import type { Snippet } from "svelte";
  import type { Docks, Side } from "./docks.svelte.ts";

  interface Props {
    docks: Docks;
    dock: Snippet<[side: Side, railed: boolean]>;
    tiles: Snippet;
    onpress(e: PointerEvent): void;
  }
  let { docks, dock, tiles, onpress }: Props = $props();

  // Each dock's width, a share of the page, dragged at its edge or moved
  // with the arrows there, and kept for the next visit. A double-click puts
  // it back.
  const DOCK = {
    default: 22,
    min: 12,
    max: 45,
    keys: { left: "tl-side-size", right: "tl-right-size" },
  };
  // A narrow window puts the left dock above the tiles and the right below.
  const narrow = new MediaQuery("max-width: 760px");
  type Pane = ReturnType<typeof Resizable.Pane>;
  const dockPanes = $state<Record<Side, Pane | null>>({
    left: null,
    right: null,
  });
  const dockSize = Object.fromEntries(
    (["left", "right"] as const).map((side) => {
      try {
        const saved = Number(localStorage.getItem(DOCK.keys[side]));
        if (saved >= DOCK.min && saved <= DOCK.max) return [side, saved];
      } catch {}
      return [side, DOCK.default];
    }),
  ) as Record<Side, number>;
  /**
   * The panes are laid out anew, left, tiles and right, a hidden dock's
   * collapsed to its rail. A dock's handle, moving its pane, sets its width;
   * anything else the pane library lays out, as it does from the panes'
   * first sizes when a rail's size changes, is put back to the docks'
   * widths, unless a dock is sliding to its own.
   */
  function docksResized(sizes: number[]) {
    for (const [side, size] of [
      ["left", sizes[0]],
      ["right", sizes[2]],
    ] as [Side, number][]) {
      if (byHandle(side)) {
        if (docks.shown(side) && size >= DOCK.min) keepDockSize(side, size);
        continue;
      }
      const target = docks.shown(side) ? dockSize[side] : railPct[side];
      if (settled && !slide[side] && Math.abs(size - target) >= 0.01)
        dockPanes[side]?.resize(target);
    }
  }
  /**
   * Whether dock `side`'s handle is moving its pane: a drag of it under way
   * in the pane group it began in, or the keys on it. A group going, as the
   * window's narrowness changes, lays its panes out from their first sizes,
   * which no handle moved.
   */
  const byHandle = (side: Side) =>
    dragFrom[side]?.narrow === narrow.current ||
    (!!dockHandles[side] && document.activeElement === dockHandles[side]);
  /** Keeps `size` as dock `side`'s width, the one it shows at. */
  function keepDockSize(side: Side, size: number) {
    dockSize[side] = size;
    try {
      localStorage.setItem(DOCK.keys[side], String(size));
    } catch {}
  }
  /** A handle between panes: clear at rest, a line in the accent while the pointer is on it, and 3 px from each pane. */
  const HANDLE =
    "mx-[3px] bg-transparent transition-colors after:w-3 hover:bg-primary/60 data-[direction=vertical]:mx-0 data-[direction=vertical]:my-[3px] data-[direction=vertical]:after:h-3";
  /** Each dock's handle, the element. */
  const dockHandles = $state<Record<Side, HTMLElement | null>>({
    left: null,
    right: null,
  });
  /** A dock as a drag of its handle found it. */
  interface DragFrom {
    /** Its width, which it opens to again when that drag collapsed it, and which Escape puts back. */
    width: number;
    /** Whether it was hidden, which Escape puts back too. */
    hidden: boolean;
    /** The window's narrowness, which the pane group it drags in is keyed on. */
    narrow: boolean;
    /** Ends the drag's hold on Escape. */
    ends(): void;
  }
  /** Each dock's drag under way, or null. */
  const dragFrom: Record<Side, DragFrom | null> = { left: null, right: null };
  /**
   * While its handle moves its pane, dock `side` follows the pane: hidden
   * once the pane collapses to its rail, below the least width, to open
   * again at the width it had as a drag began; shown at the width the pane
   * opens to.
   */
  function dockResized(side: Side, size: number) {
    if (!byHandle(side)) return;
    if (size < DOCK.min) {
      if (!docks.shown(side)) return;
      if (dragFrom[side] !== null) keepDockSize(side, dragFrom[side]!.width);
      docks.hide(side, true);
    } else if (!docks.shown(side) && docks[side].length) {
      keepDockSize(side, size);
      docks.hide(side, false);
    }
  }
  /**
   * A drag of dock `side`'s handle begins or ends, as the pane library says.
   * It ends where the pointer is let go, on the page or off it, or where it
   * is as the window loses focus, which then hears no release; Escape ends
   * it where it began. Every end goes through the pane library's release,
   * which takes its resize cursor off the page. A drag lasts no longer than
   * the pane group it drags in (`$effect.pre` below), and a press that
   * begins one ends any other of the same handle.
   *
   * The pane library lays the panes out by how far the pointer is from the
   * press, and does nothing for a move that is no way from it: the pointer
   * back on the press puts the dock back here, as the drag found it.
   */
  function dockDragging(side: Side, dragging: boolean) {
    dragFrom[side]?.ends();
    dragFrom[side] = null;
    if (!dragging) return;
    const from = {
      width: dockSize[side],
      hidden: !docks.shown(side),
      narrow: narrow.current,
    } as DragFrom;
    const unclaim = claim("drag", {
      on: {
        cancel: () => {
          putBack(side, from);
          release();
          return from.ends();
        },
      },
    });
    const blur = () => {
      release();
      return from.ends();
    };
    const pressed = handlePress;
    const moved = (e: MouseEvent) =>
      pressed !== null &&
      along(e, from.narrow) === along(pressed, from.narrow) &&
      putBack(side, from);
    window.addEventListener("blur", blur);
    document.body.addEventListener("mousemove", moved);
    from.ends = () => {
      unclaim();
      window.removeEventListener("blur", blur);
      document.body.removeEventListener("mousemove", moved);
      window.removeEventListener("pointerup", from.ends);
    };
    dragFrom[side] = from;
  }
  /** The press on a dock's handle that began the drag of it under way, the mouse event, or null. */
  let handlePress: MouseEvent | null = null;
  /** Where mouse event `e` is along the way a handle moves: down the page in a `narrow` window, else across it, in px. */
  const along = (e: MouseEvent, narrow: boolean) =>
    narrow ? e.clientY : e.clientX;
  /**
   * Puts dock `side` back as a drag of its handle found it, `from`: at its
   * width, hidden or shown, in the panes there are now. With none, as the
   * page has gone, there is nothing to put back.
   */
  function putBack(side: Side, from: DragFrom) {
    const pane = dockPanes[side];
    if (!pane) return;
    keepDockSize(side, from.width);
    pane.resize(from.hidden ? railPct[side] : from.width);
    docks.hide(side, from.hidden);
  }
  /** The pane library's release of a drag of a handle, as the pointer let go. */
  const release = () => window.dispatchEvent(new MouseEvent("mouseup"));
  // The pane group lives as long as the page and the window's narrowness
  // (the `{#key}` about it): before it goes, a drag of its handles ends
  // where it is, released while its handle still hears it, so no drag
  // outlives the panes it moves. Escape still puts the dock back until the
  // pointer that held the drag is let go, as during the drag.
  $effect.pre(() => {
    void narrow.current;
    return () => {
      const held = (["left", "right"] as const)
        .map((side) => dragFrom[side])
        .filter(Boolean) as DragFrom[];
      dragFrom.left = dragFrom.right = null;
      if (held.length) release();
      for (const from of held) window.addEventListener("pointerup", from.ends);
    };
  });
  /** Puts dock `side` back to the width it starts at, showing it if hidden. */
  function resetDock(side: Side) {
    keepDockSize(side, DOCK.default);
    if (docks.shown(side)) dockPanes[side]?.resize(DOCK.default);
    else if (docks[side].length) docks.hide(side, false);
  }

  // A dock that hides or shows slides, as its pane collapses or opens to its
  // width, the tiles and their plots giving it room or taking its room back.
  // The pane group's `sliding` class carries the transition only for the
  // slide, so a drag of a handle follows the pointer.
  //
  // A dock and its rail are one frame in the dock's pane, which collapses to
  // the rail's width rather than to nothing, so the row keeps its width and
  // nothing beside the panes comes or goes. Sliding, the frame's outer edge,
  // top and bottom stay put and its inner edge moves with the pane's, the
  // tiles beside it in step. Its panels keep the width they have open,
  // `contentSize` in px, pinned to the outer edge and cut off by the moving
  // edge, so they never reflow; shutting, they fade out by the slide's
  // midpoint, and opening, they fade in after it. The dock's button is
  // placed from the frame's outer edge, so it stays where it is throughout.
  let dockGroup = $state<HTMLElement | null>(null);
  /** The room the panes share, in px: the group less its handles. */
  let paneRoom = $state(0);
  /** A rail's width in px: one holding panels has its dock's button, 6 px in from its border each side; an empty one is a strip to drop on, wider while a panel is dragged. */
  const RAIL_PX = { panels: 34, empty: 8, awaiting: 56 };
  const railPx = (side: Side) =>
    docks.dragging
      ? RAIL_PX.awaiting
      : docks[side].length
        ? RAIL_PX.panels
        : RAIL_PX.empty;
  /** A side's rail as a share of the panes' room, the size its pane collapses to. */
  const railShare = (side: Side) =>
    paneRoom ? (railPx(side) / paneRoom) * 100 : 0;
  const railLeft = $derived(railShare("left")),
    railRight = $derived(railShare("right"));
  /**
   * Each side's rail share. Each is a number of its own, so a pane, which
   * lays the panes out anew when told the size it collapses to, is told only
   * when that size changes, not whenever a panel folds or moves.
   */
  const railPct = {
    get left() {
      return railLeft;
    },
    get right() {
      return railRight;
    },
  };
  /**
   * The size `side`'s pane starts at, its width or its rail's while hidden.
   * Read once as the panes mount: a hide or a show after that is a slide.
   */
  const startSize = (side: Side) =>
    untrack(() => (docks.shown(side) ? dockSize[side] : railPct[side]));
  const paneSize = (el: HTMLElement) =>
    narrow.current ? el.offsetHeight : el.offsetWidth;
  const panesOf = () =>
    ([...(dockGroup?.children ?? [])] as HTMLElement[]).filter((el) =>
      el.hasAttribute("data-pane-id"),
    );
  $effect(() => {
    if (!dockGroup) return;
    const measure = () =>
      (paneRoom = panesOf().reduce((n, el) => n + paneSize(el), 0));
    const watch = new ResizeObserver(
      () => !dockGroup!.classList.contains("sliding") && measure(),
    );
    watch.observe(dockGroup);
    measure();
    return () => watch.disconnect();
  });
  // Whether a side's frame is its rail or holds its panels. It turns to the
  // rail only once a slide shut ends.
  let railed = $state(
    untrack(() => ({
      left: !docks.shown("left"),
      right: !docks.shown("right"),
    })),
  );
  /** Each side's slide under way, 'opening' or 'closing', or null. */
  let slide = $state<Record<Side, "opening" | "closing" | null>>({
    left: null,
    right: null,
  });
  let contentSize = $state<Record<Side, number | null>>({
    left: null,
    right: null,
  });
  /**
   * How long a dock takes to slide: opening over Material's duration-medium2,
   * shutting over medium1, as a collapse is quicker; both on its standard
   * easing (plot.css).
   */
  const DOCK_SLIDE_MS = { opening: 300, closing: 250 };
  /** How long a slide waits to start when no frame comes, in ms. */
  const SLIDE_START_MS = 100;
  let slideDone: clock.Cancel | undefined;
  let settled = false;
  $effect(() => {
    const want = { left: docks.shown("left"), right: docks.shown("right") };
    const rail = { left: railPct.left, right: railPct.right };
    untrack(() => {
      for (const side of ["left", "right"] as const) {
        const pane = dockPanes[side];
        const now = pane?.getSize?.();
        if (!pane || now === undefined || !paneRoom) continue;
        const target = want[side] ? dockSize[side] : rail[side];
        // Already there, as a drag of the handle collapses the pane itself:
        // the frame turns to the rail, or back, at once.
        if (Math.abs(now - target) < 0.01) {
          if (railed[side] === want[side])
            railed = { ...railed, [side]: !want[side] };
          continue;
        }
        // The first measure only sets a hidden dock's rail to its width: no slide.
        if (!settled) {
          pane.resize(target);
          continue;
        }
        const own = panesOf().find(
          (el) => el.dataset.paneId === `dock-${side}`,
        );
        // A rail growing or shrinking, as a panel is dragged, has no panels to pin.
        const kind =
          want[side] === railed[side]
            ? want[side]
              ? "opening"
              : "closing"
            : null;
        // The panels keep the width the frame has open: the width it has now
        // when shutting, the width it opens to when opening. A frame's border
        // and padding, 1 and 6 px a side, are not theirs.
        const open = want[side]
          ? (paneRoom * dockSize[side]) / 100
          : own
            ? paneSize(own)
            : 0;
        contentSize = { ...contentSize, [side]: kind ? open - 14 : null };
        slide = { ...slide, [side]: kind };
        if (want[side]) railed = { ...railed, [side]: false };
        clock.cancel(slideDone);
        const ms =
          kind === "opening" ? DOCK_SLIDE_MS.opening : DOCK_SLIDE_MS.closing;
        // The slide starts a frame after the panels mount, so the work of
        // mounting them is not the slide's first frame; or after
        // SLIDE_START_MS, on a page the browser draws no frames for, so the
        // dock still ends where it should.
        let started = false;
        const start = () => {
          if (started) return;
          started = true;
          dockGroup?.style.setProperty("--slide-ms", `${ms}ms`);
          dockGroup?.classList.add("sliding");
          pane.resize(target);
          slideDone = clock.after(ms + 50, () => {
            dockGroup?.classList.remove("sliding");
            railed = {
              left: !docks.shown("left"),
              right: !docks.shown("right"),
            };
            slide = { left: null, right: null };
            contentSize = { left: null, right: null };
          });
        };
        clock.frame(() => clock.frame(start));
        clock.after(SLIDE_START_MS, start);
      }
      if (paneRoom) settled = true;
    });
  });
</script>

{#snippet dockFrame(side: Side)}
  <!-- The dock's frame, its rail too: it fills its pane, and its panels keep their open size while it slides. It is no wider than its pane, cuts its panels off and does not scroll, so focus that lands in them moves nothing. -->
  <aside
    class="dock-frame {side} flex min-h-0 min-w-0 flex-1 cursor-crosshair flex-col overflow-clip rounded-lg border bg-card"
    class:rail={railed[side]}
    class:holding={docks[side].length > 0}
    class:awaiting={railed[side] && docks.dragging}
    class:opening={slide[side] === "opening"}
    class:closing={slide[side] === "closing"}
    class:pinned={contentSize[side] !== null}
    style:--content={contentSize[side] !== null
      ? `${contentSize[side]}px`
      : null}
    onpointerdown={onpress}
  >
    {@render dock(side, railed[side])}
  </aside>
{/snippet}

{#snippet dockHandle(side: Side)}
  <Resizable.Handle
    bind:ref={dockHandles[side]}
    disabled={!docks[side].length}
    data-dock-empty={docks[side].length ? undefined : ""}
    aria-label="{side === 'left' ? 'Left' : 'Right'} dock width"
    title={prefs.hints ? "Drag to resize; double-click resets" : undefined}
    class={HANDLE}
    ondblclick={() => resetDock(side)}
    onmousedown={(e) => (handlePress = e)}
    onDraggingChange={(dragging) => dockDragging(side, dragging)}
  />
{/snippet}

{#key narrow.current}
  <div class="docked" class:narrow={narrow.current}>
    <Resizable.PaneGroup
      direction={narrow.current ? "vertical" : "horizontal"}
      class="layout"
      bind:ref={dockGroup}
      onLayoutChange={docksResized}
    >
      <Resizable.Pane
        id="dock-left"
        order={1}
        bind:this={dockPanes.left}
        defaultSize={startSize("left")}
        minSize={DOCK.min}
        maxSize={DOCK.max}
        collapsible
        collapsedSize={railPct.left}
        onResize={(size) => dockResized("left", size)}
        class="flex min-h-0"
      >
        {@render dockFrame("left")}
      </Resizable.Pane>
      {@render dockHandle("left")}
      <Resizable.Pane
        id="tiles"
        order={2}
        defaultSize={100 - startSize("left") - startSize("right")}
        class="flex min-h-0 min-w-0"
      >
        {@render tiles()}
      </Resizable.Pane>
      {@render dockHandle("right")}
      <Resizable.Pane
        id="dock-right"
        order={3}
        bind:this={dockPanes.right}
        defaultSize={startSize("right")}
        minSize={DOCK.min}
        maxSize={DOCK.max}
        collapsible
        collapsedSize={railPct.right}
        onResize={(size) => dockResized("right", size)}
        class="flex min-h-0"
      >
        {@render dockFrame("right")}
      </Resizable.Pane>
    </Resizable.PaneGroup>
  </div>
{/key}
