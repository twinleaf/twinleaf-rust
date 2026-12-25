<script lang="ts">
  // The page as it is drawn, from the state of its Page (page.svelte.ts): a
  // toolbar, a sidebar of devices and signals beside the layout tabs and
  // their plots, and the dialogs. What it shows comes from the hub
  // (hub.svelte.ts), what it lays out from the workspace
  // (workspace.svelte.ts), and every plot is drawn on one WebGL canvas
  // behind the page (gl.ts), each by its PlotView (plot.ts), a frame at a
  // time by the loop here. The plots reach the page through its PlotHost
  // (plothost.ts), which the Page serves.
  import { getContext, onDestroy, onMount, setContext } from "svelte";
  import { plotIds } from "./lib/layout.ts";
  import { ARRANGEMENTS, DECIMATIONS } from "./lib/constants.ts";
  import CommandItem from "./lib/CommandItem.svelte";
  import { escapeTyped } from "./lib/keys.ts";
  import { api } from "./lib/protocol.ts";
  import { THEMES, TRACE_WIDTH, prefs } from "./lib/prefs.svelte.ts";
  import RiSun from "@lucide/svelte/icons/sun";
  import RiMoon from "@lucide/svelte/icons/moon";
  import RiSystem from "@lucide/svelte/icons/monitor";
  import PlotCard from "./lib/PlotCard.svelte";
  import Tiles from "./lib/Tiles.svelte";
  import Devices from "./lib/Devices.svelte";
  import Properties from "./lib/Properties.svelte";
  import Dock from "./lib/Dock.svelte";
  import DockPanes from "./lib/DockPanes.svelte";
  import { PANELS } from "./lib/docks.svelte.ts";
  import SignalList from "./lib/SignalList.svelte";
  import TabStrip from "./lib/TabStrip.svelte";
  import DragOverlay from "./lib/DragOverlay.svelte";
  import FocusRing from "./lib/FocusRing.svelte";
  import Toasts from "./lib/Toasts.svelte";
  import { remember } from "./lib/focus.ts";
  import KeysDialog from "./lib/KeysDialog.svelte";
  import ExportDialog from "./lib/ExportDialog.svelte";
  import FirmwareDialog from "./lib/FirmwareDialog.svelte";
  import WindowField from "./lib/WindowField.svelte";
  import StatusBar from "./lib/StatusBar.svelte";
  import LogDrawer from "./lib/LogDrawer.svelte";
  import Separator from "./lib/Separator.svelte";
  import { SIZE as LOG_SIZE } from "./lib/log.svelte.ts";
  import HistorySettings from "./lib/HistorySettings.svelte";
  import CommandPalette from "./lib/CommandPalette.svelte";
  import IconButton from "./lib/IconButton.svelte";
  import Tip from "./lib/Tip.svelte";
  import { Button } from "$lib/components/ui/button/index.ts";
  import { Input } from "$lib/components/ui/input/index.ts";
  import * as Select from "$lib/components/ui/select/index.ts";
  import { Slider } from "$lib/components/ui/slider/index.ts";
  import { Checkbox } from "$lib/components/ui/checkbox/index.ts";
  import Tips from "./lib/Tips.svelte";
  import * as DropdownMenu from "$lib/components/ui/dropdown-menu/index.ts";
  import * as ContextMenu from "$lib/components/ui/context-menu/index.ts";
  import * as AlertDialog from "$lib/components/ui/alert-dialog/index.ts";
  import * as Popover from "$lib/components/ui/popover/index.ts";
  import RiSearch from "@lucide/svelte/icons/search";
  import RiSettings from "@lucide/svelte/icons/settings-2";
  import RiPlay from "@lucide/svelte/icons/play";
  import RiPause from "@lucide/svelte/icons/pause";
  import RiAdd from "@lucide/svelte/icons/plus";
  import RiGrid from "@lucide/svelte/icons/layout-grid";
  import RiDownload from "@lucide/svelte/icons/download";
  import { counted } from "./lib/menus.ts";
  import * as clock from "./lib/clock.ts";
  import "./lib/scrolling.ts";
  import type { Component } from "svelte";
  import type { Page } from "./lib/page.svelte.ts";
  import type { PanelId, Side } from "./lib/docks.svelte.ts";
  import type { Theme } from "./lib/prefs.svelte.ts";

  // The Page, whose keys are claimed here, before those of what it draws.
  const page = getContext<Page>("page");
  onDestroy(page.start());
  const { hub, ws, history, plots, selection, drags, docks, writes } = page;
  // The plot commands (commands.ts), which every menu row, key, button and
  // the palette run: the host's. The panels reach the History to make a
  // command one step.
  const { commands } = plots;
  setContext("history", history);
  setContext("selection", selection);
  setContext("writes", writes);
  setContext("commands", commands);
  setContext("colors", plots.colors);
  /** How Clear cursors reads, for the toolbar's button. */
  const clearRow = commands.row("clearCursors");
  /** Whether the host has its surface, the canvas behind the page, which the plots mount once it has. */
  let surfaced = $state(false);
  let glCanvas: HTMLCanvasElement;
  /** The tab strip, which opens a tab's name for editing. */
  let tabStrip: TabStrip;
  let importInput: HTMLInputElement;

  /**
   * The browser's own right-click menu shows only where it has something to
   * offer: in a field, and over text that is selected. Everywhere else a
   * right-click opens the page's menu for what is under it, or nothing.
   */
  function nativeMenu(e: MouseEvent) {
    if (
      e.target instanceof Element &&
      e.target.closest("input, textarea, [contenteditable]")
    )
      return;
    if (getSelection()?.toString()) return;
    e.preventDefault();
  }

  // The top bar's menus and popovers: each opens 2 px below the bar, as a
  // plot's header menus open below the header (its 24 px buttons sit 5 px
  // above the 34 px bar's foot), and a press on another's button opens it
  // (overlay.svelte.ts).
  const BAR_OFFSET = 7;
  /** Each theme's icon. */
  const THEME_ICONS: Record<Theme, Component> = {
    light: RiSun,
    dark: RiMoon,
    system: RiSystem,
  };
  let hud = $state({
    fps: 0,
    frameMs: 0,
    segments: 0,
    drawCalls: 0,
    uploadKBs: 0,
    rxKBs: 0,
    gpu: "",
  });
  /** Escape in the filter's field clears what is typed, before it does anything else. */
  const filterKey = (e: KeyboardEvent) =>
    escapeTyped(e, page.propertyFilter, "", () => (page.propertyFilter = ""));
  /** Whether dock `side` has a panel of properties, open or folded, and so holds the filter's field, in its top row. */
  const holdsFilter = (side: Side) =>
    docks[side].some((p) => PANELS[p.id].channels);

  // The log drawer, over the foot of the docks and the tiles while it is
  // open (log.svelte.ts): it lies on top of them, and nothing under it moves
  // or changes size as it opens, closes or is resized. Its height is a share
  // of theirs, dragged at its top edge, where Escape puts back the height
  // the drag began at, and kept for the next visit with whether it is open.
  // A double-click on the edge puts the height back.
  const log = hub.log;
  let pageSplit = $state<HTMLElement | null>(null);
  /** The drawer's height as a drag began, to put back if the drag is called off. */
  let logFrom: number | null = null;
  /** The share of the page above the drawer's top edge, which a drag of that edge moves. */
  const logEdge = $derived({ dir: "col" as const, ratio: 1 - log.size / 100 });
  /** Makes the drawer as tall as leaves its top edge at `ratio`, within the heights it may have. */
  const logTo = (ratio: number) =>
    log.resize(
      Math.max(LOG_SIZE.min, Math.min(LOG_SIZE.max, (1 - ratio) * 100)),
    );
  /** A drag of the drawer's top edge to `ratio`; null as the drag ends, which puts back the height it began at, for a drag let go to set again. */
  function dragLog(ratio: number | null) {
    if (ratio === null) {
      if (logFrom !== null) log.resize(logFrom);
      return void (logFrom = null);
    }
    logFrom ??= log.size;
    logTo(ratio);
  }

  onMount(() => {
    page.parts = {
      renameTab: (id) => tabStrip.startRename(id),
      pickImport: () => importInput.click(),
    };
    const release = plots.surface(glCanvas);
    surfaced = true;
    hub.connect();
    const HUD_MS = 500;
    let frames = 0,
      cpu = 0,
      last = clock.now(),
      lastBytes = 0,
      upload = 0,
      raf: clock.Cancel | undefined;
    const loop = (perf: number) => {
      const start = clock.now();
      hub.session.tick(perf);
      plots.draw(perf);
      const st = plots.renderer!.stats;
      upload += st.uploadBytes;
      cpu += clock.now() - start;
      frames++;
      const elapsed = perf - last;
      if (elapsed >= HUD_MS) {
        hud = {
          fps: (frames * 1000) / elapsed,
          frameMs: cpu / frames,
          segments: st.segments,
          drawCalls: st.drawCalls,
          uploadKBs: upload / 1e3 / (elapsed / 1000),
          rxKBs: (hub.bytes - lastBytes) / 1e3 / (elapsed / 1000),
          gpu: plots.renderer!.gpu,
        };
        frames = 0;
        cpu = 0;
        upload = 0;
        last = perf;
        lastBytes = hub.bytes;
        hub.loss.tick(perf);
        page.readWindow();
      }
      raf = clock.frame(loop);
    };
    raf = clock.frame(loop);
    // A hot reload unmounts the page without leaving it, so the socket, the
    // GPU context and the window reads go with the copy that made them.
    return () => {
      clock.cancel(raf);
      hub.close();
      release();
    };
  });
</script>

<!-- Nothing on the page drags natively: plots, signals and tabs move by
     pointer, and a native drag would only carry a picture of the page. -->
<svelte:window
  onfocusin={remember}
  onpointerdowncapture={(e) => selection.press(e)}
  oncontextmenu={nativeMenu}
  ondragstart={(e) => e.preventDefault()}
/>
<canvas class="gl-layer" bind:this={glCanvas}></canvas>

{#snippet plotTile(id: string)}
  <!-- Its own plot, so an edit to another plot does not reach this one. -->
  {@const plot = ws.plots[id]}
  {#key id}
    {#if surfaced && plot}<PlotCard {plot} host={plots} />{/if}
  {/key}
{/snippet}

{#snippet panelBody(id: PanelId)}
  {#if id === "devices"}
    <Devices session={hub.session} unchecked={page.unchecked} />
  {:else if id === "signals"}
    <!-- The whole panel keeps the plot selection: its search, its list and its scrollbar. -->
    <div class="contents" data-keeps-selection>
      <SignalList session={hub.session} {drags} bind:query={page.signalQuery} />
    </div>
  {:else}
    {#key hub.session}<Properties
        devices={page.checked}
        channels={PANELS[id].channels}
        panel={id}
        filter={page.propertyFilter}
        {drags}
      />{/key}
  {/if}
{/snippet}

{#snippet panelMenu(id: PanelId)}
  {#if id === "devices"}
    <CommandItem id="upgradeFirmware" />
    <CommandItem id="upgradeAll" />
    <CommandItem id="checkFirmware" />
    <ContextMenu.Separator />
  {/if}
{/snippet}

{#snippet dockTop()}
  <Input
    class="h-7 min-w-0 flex-1 text-xs"
    type="search"
    bind:value={page.propertyFilter}
    placeholder="Filter properties"
    aria-label="Filter the properties of every panel by name"
    data-rows
    onkeydown={filterKey}
  />
{/snippet}

<!-- A tooltip opens on hover and on keyboard focus, not on the focus a
     closing popover or menu hands back to its trigger. -->
<Tips>
  <div class="app" class:moving={drags.moving || drags.carrying}>
    <!-- One row: what acts on the plots, then the page's own settings. -->
    <header class="top-bar" data-focus="toolbar" tabindex="-1">
      <span class="brand">Twinleaf Hub</span>
      <button
        class="search"
        data-keeps-selection
        onclick={() => (page.paletteOpen = true)}
        ><RiSearch />Commands<kbd data-hint>Ctrl K</kbd></button
      >
      <span class="divider"></span>
      <Tip text={page.live ? "Pause every plot" : "Every plot follows live"}>
        {#snippet children(tip)}
          <Button
            {...tip}
            size="xs"
            variant={page.live ? "outline" : "default"}
            onclick={() => page.toggleLive()}
          >
            {#if page.live}<RiPause />Live{:else}<RiPlay />Follow live{/if}
          </Button>
        {/snippet}
      </Tip>
      <!-- The time window the plots show, typed or stepped. -->
      <WindowField
        data-command="window"
        value={page.span}
        onchange={(s, typed) =>
          commands.run("window", { from: "toolbar", how: { s, typed } })}
        widest={page.widestWindow}
      />
      <IconButton
        icon={clearRow.icon!}
        label={clearRow.label!}
        data-keeps-selection
        data-command="clearCursors"
        onclick={() => commands.run("clearCursors", { from: "toolbar" })}
      />
      <DropdownMenu.Root>
        <Tip text="Arrange this tab's plots">
          {#snippet children(tip)}
            <DropdownMenu.Trigger {...tip}>
              {#snippet child({ props })}<Button
                  {...props}
                  size="xs"
                  variant="ghost"><RiGrid />Layout</Button
                >{/snippet}
            </DropdownMenu.Trigger>
          {/snippet}
        </Tip>
        <!-- Each arrangement beside a picture of it, as the plot menus lead with icons. -->
        <DropdownMenu.Content
          class="menu-icons w-max"
          align="end"
          sideOffset={BAR_OFFSET}
        >
          <!-- A check on the arrangement the tab is in now, if any. -->
          <DropdownMenu.Label
            >Arrange this tab<span class="menu-value"
              >{counted(plotIds(ws.layout).length, "plot")}</span
            ></DropdownMenu.Label
          >
          {#each ARRANGEMENTS as [name]}<CommandItem
              id="arrange"
              how={{ to: name }}
              menu="dropdown"
            />{/each}
          <DropdownMenu.Separator />
          <CommandItem id="resetLayout" menu="dropdown" />
        </DropdownMenu.Content>
      </DropdownMenu.Root>
      <DropdownMenu.Root>
        <Tip text="Export or import the tabs">
          {#snippet children(tip)}
            <DropdownMenu.Trigger {...tip}>
              {#snippet child({ props })}<Button
                  {...props}
                  size="xs"
                  variant="ghost"
                  data-keeps-selection><RiDownload />File</Button
                >{/snippet}
            </DropdownMenu.Trigger>
          {/snippet}
        </Tip>
        <DropdownMenu.Content
          class="menu-icons w-max"
          align="end"
          sideOffset={BAR_OFFSET}
        >
          <CommandItem id="exportTabs" menu="dropdown" />
          <CommandItem id="importTabs" menu="dropdown" />
          <DropdownMenu.Separator />
          <CommandItem id="exportData" menu="dropdown" />
        </DropdownMenu.Content>
      </DropdownMenu.Root>
      <input
        type="file"
        accept="application/json,.json"
        hidden
        bind:this={importInput}
        onchange={(e) => page.importTabs(e)}
      />
      {#if page.importError}<span class="text-xs text-destructive"
          >{page.importError}</span
        >{/if}
      <Popover.Root>
        <Tip text="Display settings">
          {#snippet children(tip)}
            <Popover.Trigger {...tip}>
              {#snippet child({ props })}<Button
                  {...props}
                  size="icon-xs"
                  variant="ghost"
                  aria-label="Display settings"><RiSettings /></Button
                >{/snippet}
            </Popover.Trigger>
          {/snippet}
        </Tip>
        <!-- A grouped form: each section a heading over rows of a label and
             its control, the labels in one column and the controls in the
             other (plot.css, .settings-pop). -->
        <Popover.Content
          class="w-80 gap-0 p-0"
          align="end"
          sideOffset={BAR_OFFSET}
        >
          <div class="settings-pop">
            <section aria-labelledby="set-display">
              <h3 id="set-display">Display</h3>
              <div class="set-grid">
                <span>Theme</span>
                <!-- The theme as the icons every app shows it by: a sun, a moon, a screen for the system's. -->
                <div
                  class="seg theme-seg justify-self-end"
                  role="radiogroup"
                  aria-label="Theme"
                >
                  {#each THEMES as [value, label]}
                    {@const Icon = THEME_ICONS[value]}
                    <Tip text={label}>
                      {#snippet children(tip)}<button
                          {...tip}
                          role="radio"
                          aria-checked={prefs.theme === value}
                          aria-label={label}
                          class:on={prefs.theme === value}
                          onclick={() => prefs.setTheme(value)}><Icon /></button
                        >{/snippet}
                    </Tip>
                  {/each}
                </div>
                <span>Trace width</span>
                <div class="set-control">
                  <Slider
                    type="single"
                    value={prefs.traceWidth}
                    min={TRACE_WIDTH.min}
                    max={TRACE_WIDTH.max}
                    step={TRACE_WIDTH.step}
                    onValueChange={(px) => prefs.setTraceWidth(px)}
                    label="Trace width"
                  />
                  <span class="set-value">{prefs.traceWidth} px</span>
                </div>
                <label for="set-hints">Shortcut hints</label>
                <Checkbox
                  id="set-hints"
                  class="justify-self-end"
                  checked={prefs.hints}
                  onCheckedChange={(on) => prefs.setHints(on)}
                />
              </div>
            </section>
            <section aria-labelledby="set-stream">
              <h3 id="set-stream">Streaming</h3>
              <div class="set-grid">
                <span>Delay</span>
                <div class="set-control">
                  <Slider
                    type="single"
                    value={page.delayMs}
                    min={0}
                    max={500}
                    step={10}
                    onValueChange={(ms) => page.setDelay(ms)}
                    label="Delay"
                  />
                  <span class="set-value">{page.delayMs} ms</span>
                </div>
                <span>Decimation</span>
                <Select.Root
                  type="single"
                  value={String(hub.session.pps)}
                  onValueChange={(v) => api.setPps(+v)}
                >
                  <Select.Trigger
                    size="sm"
                    class="w-full text-xs"
                    aria-label="Decimation"
                    >{hub.session.pps} pts/s per trace</Select.Trigger
                  >
                  <Select.Content>
                    {#each DECIMATIONS as p}<Select.Item
                        value={String(p)}
                        label={`${p} pts/s per trace`}
                      />{/each}
                  </Select.Content>
                </Select.Root>
              </div>
            </section>
            {#if hub.session.memory}
              <section aria-labelledby="set-history">
                <h3 id="set-history">History</h3>
                <HistorySettings memory={hub.session.memory} />
              </section>
            {/if}
            <section aria-labelledby="set-renderer">
              <h3 id="set-renderer">Renderer</h3>
              <dl class="set-grid">
                <dt>Frames</dt>
                <dd class="set-value">
                  {hud.fps.toFixed(0)} fps · {hud.frameMs.toFixed(2)} ms CPU
                </dd>
                <dt>Drawn</dt>
                <dd class="set-value">
                  {hud.segments.toLocaleString()} segments · {hud.drawCalls} calls
                </dd>
                <dt>Received</dt>
                <dd class="set-value">{hud.rxKBs.toFixed(0)} kB/s</dd>
                <dt>To the GPU</dt>
                <dd class="set-value">{hud.uploadKBs.toFixed(1)} kB/s</dd>
              </dl>
            </section>
          </div>
        </Popover.Content>
      </Popover.Root>
    </header>

    <div class="page-split" bind:this={pageSplit}>
      <DockPanes {docks} onpress={(e) => drags.startMarquee(e)}>
        {#snippet dock(side: Side, railed: boolean)}
          <Dock
            {docks}
            {side}
            content={panelBody}
            menu={panelMenu}
            top={holdsFilter(side) ? dockTop : undefined}
            {railed}
            carrying={drags.carrying}
          />
        {/snippet}
        {#snippet tiles()}
          <main class="flex min-h-0 min-w-0 flex-1 flex-col gap-1.5">
            <TabStrip
              bind:this={tabStrip}
              {ws}
              {drags}
              onReorder={(ids) =>
                history.group("Move tab", () => ws.orderTabs(ids))}
            />
            <div
              class="tiles"
              data-focus="plots"
              tabindex="-1"
              class:has-max={ws.maximized}
              class:drop-target={drags.drop?.outer && !drags.drop.edge}
            >
              {#key ws.activeId}
                {#if ws.layout}
                  <Tiles
                    layout={ws.layout}
                    leafContent={plotTile}
                    drop={drags.drop}
                    maximized={ws.maximized}
                    lifted={drags.moving?.group}
                    landed={drags.landed}
                    onResize={(path, ratio) =>
                      history.group("Resize", () => ws.setRatio(path, ratio))}
                  />
                {:else}
                  <Tip text="Or drop a signal anywhere here">
                    {#snippet children(tip)}<Button
                        {...tip}
                        class="m-auto"
                        size="sm"
                        variant="outline"
                        onclick={() => page.newPlotWith([])}
                        ><RiAdd />Add a plot</Button
                      >{/snippet}
                  </Tip>
                {/if}
              {/key}
            </div>
          </main>
        {/snippet}
      </DockPanes>
      {#if log.open}
        <div class="log-pane" style:height="{log.size}%">
          <Separator
            class="log-handle"
            aria-label="Log height"
            title={prefs.hints
              ? "Drag to resize; double-click resets"
              : undefined}
            gap={logEdge}
            layout={null}
            measure={() => ({
              ...logEdge,
              split: { h: pageSplit!.clientHeight },
              h: 0,
            })}
            onMove={dragLog}
            onSet={logTo}
            ondblclick={() => log.resize(LOG_SIZE.default)}
          />
          <LogDrawer {log} session={hub.session} />
        </div>
      {/if}
    </div>

    <StatusBar {hub} {hud} onKeys={() => (page.keysOpen = true)} />
  </div>
</Tips>

<DragOverlay {drags} {ws} session={hub.session} />
<FocusRing />
<Toasts />
<KeysDialog bind:open={page.keysOpen} />
<ExportDialog bind:what={page.exporting} />
<FirmwareDialog bind:what={page.upgrading} />
<CommandPalette
  bind:open={page.paletteOpen}
  session={hub.session}
  devices={page.checked}
/>

<AlertDialog.Root
  open={!!page.closing}
  onOpenChange={(o) => !o && (page.closing = null)}
>
  <AlertDialog.Content>
    <AlertDialog.Header>
      <AlertDialog.Title>Close “{page.closing?.name}”?</AlertDialog.Title>
      <AlertDialog.Description>
        {@const n = plotIds(page.closing?.layout ?? null).length}
        {n === 1 ? "Its plot goes" : `Its ${n} plots go`} with it. Export first if
        you want to keep the layout.
      </AlertDialog.Description>
    </AlertDialog.Header>
    <AlertDialog.Footer>
      <AlertDialog.Cancel>Keep it</AlertDialog.Cancel>
      <AlertDialog.Action onclick={() => page.confirmClose()}
        >Close tab</AlertDialog.Action
      >
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>

<!-- The question a device write, Revert or run asks first, from whichever panel, palette or notice made it (writes.svelte.ts). -->
<AlertDialog.Root
  open={!!writes.asking}
  onOpenChange={(o) => !o && writes.answer(false)}
>
  <AlertDialog.Content>
    <AlertDialog.Header>
      <AlertDialog.Title>{writes.asking?.title}</AlertDialog.Title>
      <AlertDialog.Description>{writes.asking?.text}</AlertDialog.Description>
    </AlertDialog.Header>
    <AlertDialog.Footer>
      <AlertDialog.Cancel>{writes.asking?.cancel}</AlertDialog.Cancel>
      <AlertDialog.Action onclick={() => writes.answer(true)}
        >{writes.asking?.run}</AlertDialog.Action
      >
    </AlertDialog.Footer>
  </AlertDialog.Content>
</AlertDialog.Root>
