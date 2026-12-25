<script lang="ts">
  // The layout tabs: drag to reorder, double-click or F2 to rename, and a
  // menu on right-click. The strip is one stop in the Tab order, on the open
  // tab, and the arrows move focus along it (keymap.ts, `tabs`). A tab's
  // menu rows, its buttons and its keys run the tab commands (commands.ts),
  // made on that tab.
  import { getContext, onDestroy, tick } from "svelte";
  import { flip } from "svelte/animate";
  import { dndzone } from "svelte-dnd-action";
  import * as ContextMenu from "$lib/components/ui/context-menu/index.ts";
  import IconButton from "./IconButton.svelte";
  import CommandItem from "./CommandItem.svelte";
  import { plotIds } from "./layout.ts";
  import { claim } from "./keyrouter.ts";
  import { prefs } from "./prefs.svelte.ts";
  import type { DndEvent } from "svelte-dnd-action";
  import type { CommandId, commands as commandsOf } from "./commands.ts";
  import type { Drags } from "./drag.svelte.ts";
  import type { History } from "./history.svelte.ts";
  import type { Tab } from "./tabs.ts";
  import type { Workspace } from "./workspace.svelte.ts";

  interface Props {
    ws: Workspace;
    drags: Drags;
    /** Puts the tabs in the order of `ids`. */
    onReorder: (ids: string[]) => void;
  }

  let { ws, drags, onReorder }: Props = $props();
  const history = getContext<History>("history");
  const commands = getContext<ReturnType<typeof commandsOf>>("commands");
  /** Runs tab command `id`, made on tab `tab` from one of its buttons, or with no tab from the strip's. */
  const runOn = (id: CommandId, tab: string | null = null) =>
    commands.run(id, { tab, from: "button" });
  /** How New layout reads, for the strip's button. */
  const newRow = commands.row("newTab");

  const FLIP_MS = 150;
  let renaming = $state<string | null>(null);
  /** Opens tab `id`'s name for editing, the name selected: what the Rename command has the page do. */
  export async function startRename(id: string) {
    renaming = id;
    await tick();
    document
      .querySelector<HTMLInputElement>(`[data-tab="${id}"] input`)
      ?.select();
  }
  /** Ends a rename, focus going back to the tab. */
  async function endRename(id: string) {
    renaming = null;
    await tick();
    document.querySelector<HTMLElement>(`[data-tab="${id}"]`)?.focus();
  }
  function commitRename(t: Tab, name: string) {
    // Escape ends the rename first, so the blur that follows keeps nothing.
    if (renaming !== t.id) return;
    if (name.trim())
      history.group("Rename tab", () => ws.renameTab(t.id, name.trim()));
    renaming = null;
  }
  let strip = $state<HTMLDivElement | null>(null);
  /** What the keys that move among the tabs do, by action. */
  const moves: Partial<
    Record<string, (e: KeyboardEvent, at: HTMLElement) => void>
  > = {
    move(e, at) {
      const all = [...strip!.querySelectorAll<HTMLElement>("[role=tab]")],
        i = all.indexOf(at);
      const to = (
        {
          ArrowLeft: i - 1,
          ArrowRight: i + 1,
          Home: 0,
          End: all.length - 1,
        } as Record<string, number>
      )[e.key];
      all[Math.max(0, Math.min(all.length - 1, to))].focus();
    },
    open: (e, at) => void ws.selectTab(at.dataset.tab!),
  };
  // The keys of the tab with focus (keymap.ts, place 'tabs'): one that
  // moves among the tabs, or else a tab command's, made on that tab. The
  // router takes them before the drag library's listener on the tab's slot
  // hears Space or Enter, which it would take for a keyboard drag; the tabs
  // move by pointer and by their keys here.
  onDestroy(
    claim("tabs", {
      when: (e, at) =>
        at instanceof Element &&
        at.matches("[role=tab]") &&
        !!strip?.contains(at),
      on: (action, e, at) =>
        moves[action!]
          ? moves[action!]!(e, at as HTMLElement)
          : void commands.run(action as CommandId, {
              tab: (at as HTMLElement).dataset.tab,
              from: "key",
            }),
    }),
  );
  // While a tab is dragged, the strip shows the drag library's order, its
  // placeholder among the tabs; the tabs themselves change once, at the drop.
  let dragged = $state.raw<Tab[] | null>(null);
  const shown = $derived(dragged ?? ws.tabs);
  const consider = (e: CustomEvent<DndEvent<Tab>>) =>
    (dragged = e.detail.items);
  function finalize(e: CustomEvent<DndEvent<Tab>>) {
    dragged = null;
    onReorder(e.detail.items.map((t) => t.id));
  }
</script>

<div
  class="flex cursor-crosshair flex-wrap items-center gap-1.5"
  role="group"
  aria-label="Layout tabs"
  data-focus="tabs"
  tabindex="-1"
  onpointerdown={(e) => drags.startMarquee(e)}
>
  <div
    class="flex min-h-8 flex-wrap gap-1"
    onpointerdown={(e) => drags.startMarquee(e)}
    bind:this={strip}
    role="tablist"
    aria-label="Layouts"
    tabindex="-1"
    data-focus="tablist"
    data-focus-own
    use:dndzone={{
      items: shown as Tab[],
      type: "tab",
      flipDurationMs: FLIP_MS,
      dropTargetStyle: {},
      delayTouchStart: true,
      zoneTabIndex: -1,
      zoneItemTabIndex: -1,
      autoAriaDisabled: true,
    }}
    onconsider={consider}
    onfinalize={finalize}
  >
    {#each shown as t (t.id)}
      <div class="tab-slot" animate:flip={{ duration: FLIP_MS }}>
        <ContextMenu.Root>
          <ContextMenu.Trigger>
            {#snippet child({ props })}
              {@const [duplicate, close] = [
                commands.row("duplicateTab", { tab: t.id }),
                commands.row("closeTab", { tab: t.id }),
              ]}
              <div
                {...props}
                class="tab"
                class:active={t.id === ws.activeId}
                class:target={drags.moving?.target?.tabId === t.id}
                data-tab={t.id}
                role="tab"
                tabindex={t.id === ws.activeId ? 0 : -1}
                aria-selected={t.id === ws.activeId}
                onclick={() => ws.selectTab(t.id)}
                ondblclick={() => runOn("renameTab", t.id)}
              >
                {#if renaming === t.id}
                  <!-- svelte-ignore a11y_autofocus -->
                  <input
                    class="w-32 rounded border border-input bg-background px-1 text-sm outline-none"
                    value={t.name}
                    autofocus
                    onclick={(e) => e.stopPropagation()}
                    onblur={(e) => commitRename(t, e.currentTarget.value)}
                    onkeydown={(e) => {
                      e.stopPropagation();
                      if (e.key === "Enter")
                        commitRename(t, e.currentTarget.value);
                      if (e.key === "Enter" || e.key === "Escape")
                        endRename(t.id);
                    }}
                  />
                {:else}
                  <span
                    title={prefs.hints ? "Double-click to rename" : undefined}
                    >{t.name}</span
                  >
                  <span class="text-[11px] text-muted-foreground"
                    >{plotIds(t.layout).length}</span
                  >
                {/if}
                <IconButton
                  icon={duplicate.icon!}
                  label={duplicate.label!}
                  class="size-5"
                  tabindex={-1}
                  data-command="duplicateTab"
                  onclick={(e) => {
                    e.stopPropagation();
                    runOn("duplicateTab", t.id);
                  }}
                />
                <IconButton
                  icon={close.icon!}
                  label={close.label!}
                  class="size-5"
                  tabindex={-1}
                  data-command="closeTab"
                  onclick={(e) => {
                    e.stopPropagation();
                    runOn("closeTab", t.id);
                  }}
                />
              </div>
            {/snippet}
          </ContextMenu.Trigger>
          <ContextMenu.Content class="menu-icons">
            <CommandItem id="renameTab" tab={t.id} />
            <CommandItem id="duplicateTab" tab={t.id} />
            <ContextMenu.Separator />
            <CommandItem id="closeTab" tab={t.id} />
          </ContextMenu.Content>
        </ContextMenu.Root>
      </div>
    {/each}
  </div>
  <IconButton
    icon={newRow.icon!}
    label={newRow.label!}
    variant="outline"
    size="icon-sm"
    data-command="newTab"
    onclick={() => runOn("newTab")}
  />
</div>
