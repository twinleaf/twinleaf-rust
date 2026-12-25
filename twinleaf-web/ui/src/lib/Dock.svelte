<script lang="ts">
  // One dock, left or right: its panels in a column, each under a header
  // that drags it, within this dock or to the other, and folds it with its
  // chevron. A dock that shows no panels, as it has none or is hidden, is a
  // rail along the page's edge, which draws no panel: a panel dropped on it
  // joins the dock's panels, at the end, and shows the dock, and a click on
  // a hidden dock's rail shows it. Only docks take panels, so none lands on the tiles.
  //
  // A dock that has panels has one button, which hides it and shows it
  // again, at one height whether the dock is shown or is its rail: shown,
  // at the dock's top right, the left dock's beside the tiles and the right
  // dock's at the page's edge; hidden, on the rail. Shown with `top`, the
  // dock's top row holds the button and, before it, what `top` draws, and
  // its panels scroll beneath that row. Shown without, the dock has no top
  // row: the button shares the first panel header's row, which ends short
  // of it, and what scrolls up past that row is cut away at the button's
  // corner (plot.css). Either way nothing is under the button.
  //
  // Property rows or actions carried over the page land on the panel that
  // takes them, the Favorites panel, anywhere on it: its header alone while
  // it is folded (drag.svelte.ts `carryRows`).
  //
  // The header's menu moves a panel without dragging, and the header folds
  // it on Enter, so the keyboard reaches all of it.
  //
  // While a panel is dragged, by `docks.dragging`, the panels shown are a
  // copy the drag library rearranges; at any other time they are the dock's
  // own, as `docks` has them. The drag is the page's, not this dock's: it
  // ends for both docks at once, so a dock the panel only passed over
  // follows `docks` again as the one it left and the one it landed in do.
  // The drop tells `docks` the one panel that moved and where it landed,
  // never a dock's panels as a list. Where the dragged panel would land
  // shows its header alone, and the place is read from the cursor, as the
  // panel dragged is its header too.
  import { onDestroy, tick } from "svelte";
  import { PAGE, claim } from "./keyrouter.ts";
  import * as clock from "./clock.ts";
  import { flip } from "svelte/animate";
  import {
    dragHandleZone,
    dragHandle,
    TRIGGERS,
    SHADOW_ITEM_MARKER_PROPERTY_NAME as SHADOW,
  } from "svelte-dnd-action";
  import * as ContextMenu from "$lib/components/ui/context-menu/index.ts";
  import RiGrip from "@lucide/svelte/icons/grip-vertical";
  import RiChevron from "@lucide/svelte/icons/chevron-right";
  import RiHideLeft from "@lucide/svelte/icons/panel-left-close";
  import RiShowLeft from "@lucide/svelte/icons/panel-left-open";
  import RiHideRight from "@lucide/svelte/icons/panel-right-close";
  import RiShowRight from "@lucide/svelte/icons/panel-right-open";
  import RiFold from "@lucide/svelte/icons/chevrons-down-up";
  import RiUp from "@lucide/svelte/icons/arrow-up";
  import RiDown from "@lucide/svelte/icons/arrow-down";
  import RiToLeft from "@lucide/svelte/icons/panel-left";
  import RiToRight from "@lucide/svelte/icons/panel-right";
  import RiReset from "@lucide/svelte/icons/rotate-ccw";
  import { PANELS } from "./docks.svelte.ts";
  import { enter, focusNode } from "./focus.ts";
  import { focusedByKeyboard } from "./keys.ts";
  import Tip from "./Tip.svelte";
  import { counted } from "./menus.ts";
  import type { Snippet } from "svelte";
  import type { DndEvent } from "svelte-dnd-action";
  import type { Docks, Panel, PanelId, Side } from "./docks.svelte.ts";
  import type { Drags } from "./drag.svelte.ts";

  interface Props {
    /** The page's Docks. */
    docks: Docks;
    /** This dock's side. */
    side: Side;
    /** Draws a panel's body. */
    content: Snippet<[PanelId]>;
    /** Draws the rows a panel's own commands have in its header's menu, above the rows every panel has. */
    menu?: Snippet<[PanelId]>;
    /** Draws what the dock's top row holds beside its button; without it the dock has no top row. */
    top?: Snippet<[Side]>;
    /** Draws the rail in the panels' place: the page says when, as a dock sliding shut keeps its panels until it has. */
    railed: boolean;
    /** What the page's Drags carries: while it is something, the panel that takes rows shows it does, and shows it more while the pointer is on it. */
    carrying?: Drags["carrying"];
  }

  let {
    docks,
    side,
    content,
    menu = undefined,
    top = undefined,
    railed,
    carrying = null,
  }: Props = $props();

  // Panels slide only while one is dragged, so a fold resizes them in place.
  const FLIP_MS = 150;
  /** How long to wait for a hidden dock's rail, which appears once the dock has slid shut, in ms. */
  const RAIL_WAIT_MS = 600;
  /**
   * Hides or shows the dock. Focus that was in it moves to what it shows
   * next: to its button once it is the rail, into its panels once shown.
   */
  function setHidden(hidden: boolean) {
    const had = root?.contains(document.activeElement);
    docks.hide(side, hidden);
    if (!had) return;
    const until = clock.now() + RAIL_WAIT_MS;
    const land = () => {
      const now = document.querySelector<HTMLElement>(
        hidden ? `.dock-side.${side}.rail` : `.dock-side.${side}:not(.rail)`,
      );
      if (!now) return void (clock.now() < until && clock.frame(land));
      const show = hidden && now.querySelector<HTMLElement>(".dock-button");
      if (show) focusNode(show);
      else if (!enter(now)) focusNode(now);
    };
    tick().then(land);
  }
  let root = $state<HTMLDivElement | null>(null);
  /** How far the pointer may move between press and release for a click on a header to fold it, not drag it, in px. */
  const CLICK_SLOP = 4;
  let pressedAt: { x: number; y: number } | null = null;
  /** Folds or unfolds panel `id` when a click on its header was a click, not the end of a drag. */
  function clickHead(e: MouseEvent, id: PanelId) {
    const still =
      pressedAt &&
      Math.hypot(e.clientX - pressedAt.x, e.clientY - pressedAt.y) < CLICK_SLOP;
    pressedAt = null;
    if (still && e.button === 0) docks.toggle(id);
  }
  /** The panel whose header is `head`. */
  const panelOf = (head: HTMLElement) =>
    items.find((p) => `panel-${p.id}` === head.dataset.focusKey);
  /** What a header's key does only when the keyboard moved focus to the header, as keys.ts has buttons keep the keys that press them; after a click the key is the page's, so Space pauses the plots. */
  const whenReached =
    (fn: (head: HTMLElement, panel: Panel) => unknown) =>
    (e: KeyboardEvent, head: EventTarget | null) =>
      focusedByKeyboard(head as HTMLElement)
        ? fn(head as HTMLElement, panelOf(head as HTMLElement)!)
        : PAGE;
  // A header's keys (keymap.ts, place 'panel'): Space folds or unfolds, and
  // Enter goes into the contents, unfolding them first. Neither reaches the
  // drag library, whose listeners on the header and its panel would start a
  // keyboard drag of the panel.
  onDestroy(
    claim("panel", {
      when: (e, at) =>
        at instanceof Element &&
        at.matches(".dock-head") &&
        !!root?.contains(at),
      on: {
        fold: whenReached((head, p) => void docks.toggle(p.id)),
        enter: whenReached((head, p) => {
          if (p.open) return void enter(head);
          docks.toggle(p.id);
          tick().then(() => enter(head));
        }),
      },
    }),
  );
  let items = $state<(Panel & { [SHADOW]?: boolean })[]>([]);
  const rail = $derived(railed);
  $effect(() => {
    const own = rail ? [] : docks[side];
    if (!docks.dragging) items = own.map((p) => ({ ...p }));
  });
  const other = $derived(side === "left" ? "right" : "left");
  const [HideIcon, ShowIcon] =
    side === "left" ? [RiHideLeft, RiShowLeft] : [RiHideRight, RiShowRight];

  function consider(e: CustomEvent<DndEvent<Panel>>) {
    if (e.detail.info.trigger === TRIGGERS.DRAG_STARTED) docks.startDrag();
    items = e.detail.items;
  }
  /** The drag ended. The dock the panel was let go in, or went back to, says where it landed; the dock it left for another only hears that it went. */
  function finalize(e: CustomEvent<DndEvent<Panel>>) {
    const { id, trigger } = e.detail.info;
    if (trigger === TRIGGERS.DROPPED_INTO_ANOTHER) return docks.endDrag();
    // A rail draws none of its dock's panels, so what lands on it joins them at the end.
    docks.drop(
      id as PanelId,
      side,
      rail ? docks[side].length : e.detail.items.findIndex((p) => p.id === id),
    );
  }
</script>

<!-- The drag zone holds the panels alone: the dock's button and its top row sit beside it. -->
<!-- svelte-ignore a11y_click_events_have_key_events, a11y_no_static_element_interactions -->
<div
  class="dock-side {side}"
  class:rail
  class:bare={!rail && !top}
  class:hidden={rail && docks[side].length > 0}
  class:awaiting={rail && docks.dragging}
  title={rail
    ? docks[side].length
      ? `Show the ${side} dock`
      : "Drop a panel here"
    : undefined}
  data-focus="dock"
  tabindex="-1"
  bind:this={root}
  onclick={() => rail && docks[side].length && setHidden(false)}
>
  {#if docks[side].length}
    {@const does = docks.hidden[side] ? "Show" : "Hide"}
    <Tip text="{does} the {side} dock">
      {#snippet children(tip)}
        <!-- Shown, the dock keeps it out of the Tab order, which steps between the panels; the panels' menu and the commands hide the dock too. -->
        <button
          {...tip}
          class="dock-button"
          aria-label="{does} the {side} dock"
          data-focus-skip={rail ? undefined : ""}
          onclick={(e) => {
            e.stopPropagation();
            setHidden(!docks.hidden[side]);
          }}
        >
          {#if docks.hidden[side]}<ShowIcon />{:else}<HideIcon />{/if}
        </button>
      {/snippet}
    </Tip>
  {/if}
  {#if !rail && top}<div class="dock-top">{@render top(side)}</div>{/if}
  <div
    class="dock"
    role="list"
    aria-label="{side === 'left' ? 'Left' : 'Right'} dock"
    use:dragHandleZone={{
      items,
      type: "panel",
      flipDurationMs: FLIP_MS,
      dropTargetStyle: {},
      dropTargetClasses: ["dock-target"],
      zoneTabIndex: -1,
      useCursorForDetection: true,
      morphDisabled: true,
    }}
    onconsider={consider}
    onfinalize={finalize}
  >
    {#each items as p, i (p.id)}
      <!-- The drag library's placeholder for a panel from the other dock has an id of its own. -->
      {@const panel = PANELS[p.id] ?? { title: "" }}
      <section
        class="dock-panel"
        class:shadow={p[SHADOW]}
        class:open={p.open}
        class:awaiting={carrying && panel.takes === "rows"}
        class:drop-target={carrying?.over && panel.takes === "rows"}
        data-takes={panel.takes}
        role="listitem"
        aria-label={panel.title}
        animate:flip={{ duration: docks.dragging ? FLIP_MS : 0 }}
      >
        <ContextMenu.Root>
          <ContextMenu.Trigger>
            {#snippet child({ props })}
              <header
                {...props}
                class="dock-head"
                role="button"
                use:dragHandle
                aria-label="{panel.title}: click or Space folds, Enter goes in, drag to move, the menu key moves"
                aria-expanded={p.open}
                tabindex="0"
                data-focus="panel"
                data-focus-key="panel-{p.id}"
                onpointerdowncapture={(e) => {
                  pressedAt = { x: e.clientX, y: e.clientY };
                  // The drag library keeps a press from focusing the header, so a
                  // press focuses it here, for Enter and Space to act on it next.
                  e.currentTarget.focus({ preventScroll: true });
                }}
                onclick={(e) => clickHead(e, p.id)}
              >
                <span class="dock-fold" aria-hidden="true"><RiChevron /></span>
                <span class="dock-title">{panel.title}</span>
                <RiGrip class="dock-grip" aria-hidden="true" />
              </header>
            {/snippet}
          </ContextMenu.Trigger>
          <ContextMenu.Content class="menu-icons">
            {@render menu?.(p.id)}
            <ContextMenu.Item onSelect={() => docks.toggle(p.id)}
              ><RiFold class="menu-icon" />{p.open
                ? "Fold"
                : "Unfold"}</ContextMenu.Item
            >
            <ContextMenu.Item
              disabled={i === 0}
              onSelect={() => docks.step(p.id, -1)}
              ><RiUp class="menu-icon" />Move up<span class="menu-value"
                >{i + 1} of {items.length}</span
              ></ContextMenu.Item
            >
            <ContextMenu.Item
              disabled={i === items.length - 1}
              onSelect={() => docks.step(p.id, 1)}
              ><RiDown class="menu-icon" />Move down<span class="menu-value"
                >{i + 1} of {items.length}</span
              ></ContextMenu.Item
            >
            <ContextMenu.Item
              onSelect={() => docks.moveTo(p.id, other, docks[other].length)}
              >{#if other === "left"}<RiToLeft
                  class="menu-icon"
                />{:else}<RiToRight class="menu-icon" />{/if}Move to the {other} dock<span
                class="menu-value">{counted(docks[other].length, "panel")}</span
              ></ContextMenu.Item
            >
            <ContextMenu.Separator />
            <ContextMenu.Item onSelect={() => setHidden(true)}
              ><HideIcon class="menu-icon" />Hide the {side} dock</ContextMenu.Item
            >
            <ContextMenu.Item onSelect={() => docks.reset()}
              ><RiReset class="menu-icon" />Reset every panel</ContextMenu.Item
            >
          </ContextMenu.Content>
        </ContextMenu.Root>
        {#if p.open && !p[SHADOW]}
          <div class="dock-body" data-focus-group="panel-{p.id}">
            {@render content(p.id)}
          </div>
        {/if}
      </section>
    {/each}
  </div>
</div>
