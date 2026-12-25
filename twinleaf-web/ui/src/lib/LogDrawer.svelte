<script lang="ts">
  // The log drawer, under the docks and the plots: the hub's log
  // (log.svelte.ts), its newest line last.
  //
  // Its bar holds what chooses the lines shown: a toggle for each level
  // with how many lines the log holds of it, one that leaves only the lines
  // of lost data, the source, one device's lines or one part of the proxy's,
  // and a filter of the words a line holds; then Follow and Copy. The
  // frame's button closes the drawer, as a dock's hides it.
  //
  // A row is a line, or several in a row that say the same, counted: the
  // time of day the hub took it, its level in the level's colour with a
  // strip of that colour at the row's edge, who said it and what it says.
  // The outage of a device's link is a divider after the line of its drop,
  // between the rows before it and those after, which says how long it
  // lasted once the link is back; it shows under any filter of levels and
  // words, with the lines of its device.
  //
  // While it follows, the newest row stays in view, and Follow is drawn as
  // the toolbar's Live is. Scrolling up stops that: Follow then is drawn
  // as the toolbar's Follow live is, counts the rows that came since, and
  // goes back to the newest; so does scrolling down to the end.
  //
  // A row's button, and Enter on the row the arrows are on (keymap.ts,
  // place 'log'), puts X1 at the line's moment on every time plot of the
  // open tab (commands.ts `x1At`). A line with no moment on the plots'
  // clock has no button to press.
  //
  // Lines are picked as a sheet's rows are (pick.ts), to copy: a click picks
  // one, Shift the run to it from the line a pick started at, Ctrl or ⌘ adds
  // or drops one, and a drag picks the run from the line pressed to the one
  // the pointer is over, the list scrolling as the pointer passes its edge.
  // The arrows pick the line they move to, with Shift the run to it, and
  // Ctrl+A picks every line shown. Ctrl+C, and Copy while any line is
  // picked, copies the lines picked; with none picked, Copy copies every row
  // shown. A line picked that a filter hides is not picked while it is
  // hidden. Escape lets go of them. The list holds still under a drag.
  import { getContext, onDestroy, tick } from "svelte";
  import * as clock from "./clock.ts";
  import { claim } from "./keyrouter.ts";
  import { escapeTyped } from "./keys.ts";
  import { LEVELS, PART, shows } from "./log.svelte.ts";
  import { pickBy } from "./pick.ts";
  import { timeAxis } from "./plot.ts";
  import { byRoute } from "./properties.ts";
  import { toast } from "./toast.svelte.ts";
  import * as words from "./words.ts";
  import Tip from "./Tip.svelte";
  import IconButton from "./IconButton.svelte";
  import { Button } from "$lib/components/ui/button/index.ts";
  import { Input } from "$lib/components/ui/input/index.ts";
  import { ScrollArea } from "$lib/components/ui/scroll-area/index.ts";
  import * as Select from "$lib/components/ui/select/index.ts";
  import RiFollow from "@lucide/svelte/icons/arrow-down-to-line";
  import RiCopy from "@lucide/svelte/icons/clipboard-copy";
  import type { commands as commandsOf } from "./commands.ts";
  import type { Log, Row } from "./log.svelte.ts";
  import type { Mods } from "./pick.ts";
  import type { Session } from "./session.svelte.ts";

  interface Props {
    /** The page's Log. */
    log: Log;
    /** The hub's, whose devices name the lines' sources. */
    session: Pick<Session, "devices">;
  }

  let { log, session }: Props = $props();
  const commands = getContext<ReturnType<typeof commandsOf>>("commands");
  const hide = $derived(commands.row("showLog"));
  /** How a row's button reads: the command's label and picture. */
  const show = commands.row("x1At");

  /** The rows PageUp and PageDown move by. */
  const PAGE = 10;
  /** How near its end the list counts as scrolled to it, in px. */
  const END_SLOP = 4;
  /** The least and the most a drag past the list's edge scrolls it, in px a frame. */
  const DRAG_SCROLL = [4, 40];
  /** The Select's value for every source, which the Log names ''. */
  const ALL = "all";

  /** How the page names the device at `route`. */
  const named = (route: string) =>
    words.device({ route, name: session.devices.get(route)?.name });
  const clockText = timeAxis("unix");
  const timeOf = (row: Row) => clockText.readout(row.wall);
  const sourceOf = (row: Row) => words.logSource(row, named);
  const messageOf = (row: Row) => words.logMessage(row, named);
  /** What a row says, which the filter's words are looked for in. */
  const said = (row: Row) =>
    `${words.LEVEL_NAMES[row.level]} ${sourceOf(row)} ${messageOf(row)}`;

  // The sources the filter lists, each [value, name]: the devices by route, and the parts of the proxy by name.
  const sources = $derived(log.sources(session.devices.keys()));
  const devices = $derived(
    sources
      .filter((s) => !s.startsWith(PART))
      .sort((a, b) => byRoute({ route: a }, { route: b }))
      .map((route): [string, string] => [route, named(route)]),
  );
  const parts = $derived(
    sources
      .filter((s) => s.startsWith(PART))
      .sort()
      .map((part): [string, string] => [part, part.slice(PART.length)]),
  );
  const sourceName = $derived(
    [...devices, ...parts].find(([value]) => value === log.source)?.[1] ??
      words.LOG_ALL,
  );

  /** What the list draws, in order, each {row, line, cut}: whether the row itself shows, and whether its outage's divider does. */
  const items = $derived(
    log.rows.map((row) => shows(row, log, said)).filter((i) => i.line || i.cut),
  );
  const lines = $derived(items.filter((i) => i.line).map((i) => i.row));

  // Following: the list stays scrolled to its end as rows come.
  let viewport = $state<HTMLElement | null>(null);
  let following = $state(true);
  /** The number of the newest line as following stopped. */
  let stoppedAt = $state(0);
  const fresh = $derived(
    following ? 0 : lines.filter((row) => row.n > stoppedAt).length,
  );
  /** Where the list was scrolled to as it was last heard. */
  let lastTop = 0;
  const toEnd = () =>
    viewport && (viewport.scrollTop = lastTop = viewport.scrollHeight);
  /** Whether a drag over the lines is under way, which holds the list still. */
  let dragging = $state(false);
  $effect(() => {
    void items;
    if (following && !dragging) toEnd();
  });
  $effect(() => {
    const el = viewport;
    if (!el) return;
    /** A scroll up stops the following; one to the end starts it again. */
    const scrolled = () => {
      const atEnd =
        el.scrollHeight - el.scrollTop - el.clientHeight <= END_SLOP;
      if (atEnd) following = true;
      else if (following && el.scrollTop < lastTop - 1) stop();
      lastTop = el.scrollTop;
    };
    el.addEventListener("scroll", scrolled, { passive: true });
    // The drawer resized keeps the newest row in view while it follows.
    const resized = new ResizeObserver(() => following && toEnd());
    resized.observe(el);
    return () => {
      el.removeEventListener("scroll", scrolled);
      return resized.disconnect();
    };
  });
  function stop() {
    stoppedAt = log.rows.at(-1)?.n ?? 0;
    following = false;
  }
  /** Follow's press: back to the newest row, or, while it follows, no further. */
  function toggleFollow() {
    if (following) return stop();
    following = true;
    toEnd();
  }

  /** The row the arrows are on, by id, or null. */
  let at = $state<Row["id"] | null>(null);
  const current = $derived(lines.find((row) => row.id === at) ?? null);
  let list = $state<HTMLDivElement | null>(null);

  // The lines picked, by id, in the order picked, shown or not, and the
  // line a Shift pick runs from.
  let picks = $state.raw<readonly Row["id"][]>([]);
  let anchor: Row["id"] | null = null;
  const order = $derived(lines.map((row) => row.id));
  /** The lines picked that the list shows. */
  const picked = $derived.by(() => {
    const shown = new Set(order);
    return new Set(picks.filter((id) => shown.has(id)));
  });
  /** Picks line `id` as a click with `mods`' keys does (pick.ts), and puts the arrows on it. */
  function pick(id: Row["id"], mods: Mods) {
    ({ picked: picks, anchor } = pickBy(
      order,
      { picked: [...picked], anchor },
      id,
      mods,
    ));
    at = id;
  }
  /** Ends the drag under way, if one is. */
  let endDrag: ((ev?: PointerEvent) => void) | null = null;
  onDestroy(() => endDrag?.());
  /**
   * A press on line `row`: it picks the line as a click does, and a drag
   * from there picks the run to the line the pointer is over, or the
   * nearest to it in view once the pointer is past the list's edge, which
   * scrolls the list that way.
   */
  function press(row: Row, e: PointerEvent) {
    if (e.button !== 0 || (e.target as Element).closest(".go")) return;
    pick(row.id, e);
    let point = [e.clientX, e.clientY],
      frame: ReturnType<typeof clock.frame> | null = null;
    /** Picks the run to the line at the pointer, or at the point of the list nearest to it. */
    const reach = () => {
      const box = viewport!.getBoundingClientRect();
      const x = Math.max(box.left + 1, Math.min(box.right - 1, point[0])),
        y = Math.max(box.top + 1, Math.min(box.bottom - 1, point[1]));
      const over = document
        .elementFromPoint(x, y)
        ?.closest?.<HTMLElement>(".log-row");
      const to =
        over && list!.contains(over)
          ? lines.find((line) => String(line.id) === over.dataset.id)
          : null;
      if (to && to.id !== at) pick(to.id, { shiftKey: true });
    };
    /** A frame of the drag: the list scrolls while the pointer is past its edge, and the pick reaches to the pointer. */
    const step = () => {
      frame = null;
      const box = viewport!.getBoundingClientRect();
      const past =
        point[1] < box.top
          ? point[1] - box.top
          : point[1] > box.bottom
            ? point[1] - box.bottom
            : 0;
      if (past)
        viewport!.scrollTop +=
          Math.sign(past) *
          Math.max(DRAG_SCROLL[0], Math.min(DRAG_SCROLL[1], Math.abs(past)));
      reach();
      if (past) frame = clock.frame(step);
    };
    const move = (ev: PointerEvent) => {
      point = [ev.clientX, ev.clientY];
      frame ??= clock.frame(step);
    };
    endDrag = (ev) => {
      // A release before the frame its last move asked for still reaches to where it let go.
      if (ev?.type === "pointerup" && frame !== null) reach();
      clock.cancel(frame);
      window.removeEventListener("pointermove", move);
      window.removeEventListener("pointerup", endDrag!);
      window.removeEventListener("pointercancel", endDrag!);
      endDrag = null;
      dragging = false;
    };
    dragging = true;
    window.addEventListener("pointermove", move);
    window.addEventListener("pointerup", endDrag);
    window.addEventListener("pointercancel", endDrag);
  }
  /** Puts X1 at `row`'s moment on the tab's time plots, or says why it cannot. */
  function showOnPlots(row: Row) {
    if (row.time === null) return void toast.warning(words.NO_MOMENT);
    if (!commands.run("x1At", { from: "button", how: { t: row.time } }))
      toast.warning(words.NO_TIME_PLOT);
  }
  // The list's keys (keymap.ts, place 'log'), pressed anywhere in it.
  onDestroy(
    claim("log", {
      when: (e, on) => !!list?.contains(on as Node | null),
      on: {
        move(e: KeyboardEvent) {
          const n = lines.length,
            i = lines.indexOf(current!);
          if (!n) return;
          // From no row, a move starts at the newest; Home at the oldest.
          const steps: Record<string, number> = {
            ArrowDown: 1,
            ArrowUp: -1,
            PageDown: PAGE,
            PageUp: -PAGE,
          };
          const to =
            e.key === "Home"
              ? 0
              : e.key === "End" || i < 0
                ? n - 1
                : i + steps[e.key];
          // The arrows pick the line they move to; with Shift they pick the run to it.
          pick(lines[Math.max(0, Math.min(n - 1, to))].id, {
            shiftKey: e.shiftKey,
          });
          tick().then(() =>
            document
              .getElementById(`log-row-${at}`)
              ?.scrollIntoView({ block: "nearest" }),
          );
        },
        show: () => (current ? void showOnPlots(current) : false),
        pickAll: () => {
          if (!lines.length) return false;
          picks = order;
          at ??= order.at(-1)!;
        },
        copy: () => (picked.size ? void copy() : false),
      },
    }),
  );
  // Escape in the list lets go of the lines picked, before it goes out of the list.
  onDestroy(
    claim("deselect", {
      when: (e, on) => picked.size > 0 && !!list?.contains(on as Node | null),
      on: { escape: () => void (picks = []) },
    }),
  );

  /** Escape in the filter clears what is typed, before it does anything else. */
  const filterKey = (e: KeyboardEvent) =>
    escapeTyped(e, log.query, "", () => log.setQuery(""));

  /** A line as a copy writes it: its parts as the list shows them, tabs between. */
  const lineText = (row: Row) =>
    [
      timeOf(row),
      words.LEVEL_NAMES[row.level].toUpperCase(),
      sourceOf(row),
      messageOf(row),
      ...(row.count > 1 ? [`×${row.count}`] : []),
    ].join("\t");
  /** Copies the lines picked, in the list's order, or with none picked every row shown, the dividers among them. */
  function copy() {
    const text = picked.size
      ? lines.filter((row) => picked.has(row.id)).map(lineText)
      : items.flatMap(({ row, line, cut }) => [
          ...(line ? [lineText(row)] : []),
          ...(cut
            ? [`— ${words.outageText(named(row.route!), row.back)} —`]
            : []),
        ]);
    navigator.clipboard.writeText(`${text.join("\n")}\n`).then(
      () => toast.success(words.copiedLines(text.length)),
      (error: Error) => toast.error(`Could not copy: ${error.message}`),
    );
  }
</script>

<!-- The frame a dock has, with its button; the bar is a dock's top row. -->
<aside
  class="dock-frame log-frame flex min-h-0 min-w-0 flex-1 flex-col overflow-clip rounded-lg border bg-card"
  data-focus="log"
  tabindex="-1"
  aria-label="Log"
>
  <div class="dock-top log-bar">
    <span class="log-title">Log</span>
    <div class="seg" role="group" aria-label="Levels shown">
      {#each LEVELS as level (level)}
        <button
          class:on={log.levels[level]}
          aria-pressed={log.levels[level]}
          data-level={level}
          onclick={() => log.toggleLevel(level)}
        >
          <i style:--c="var(--log-{level})"></i>{words.LEVEL_NAMES[level]}<span
            class="num">{words.countText(log.counts[level])}</span
          >
        </button>
      {/each}
    </div>
    <div class="seg">
      <button
        class:on={log.lossOnly}
        aria-pressed={log.lossOnly}
        data-filter="loss"
        onclick={() => log.onlyLoss(!log.lossOnly)}
      >
        {words.LOG_LOSS}<span class="num"
          >{words.countText(log.counts.loss)}</span
        >
      </button>
    </div>
    <Select.Root
      type="single"
      value={log.source || ALL}
      onValueChange={(value) => log.setSource(value === ALL ? "" : value)}
    >
      <Select.Trigger size="sm" class="log-source text-xs" aria-label="Source"
        >{sourceName}</Select.Trigger
      >
      <Select.Content>
        <Select.Item value={ALL} label={words.LOG_ALL} />
        {#each [[words.LOG_DEVICES, devices], [words.LOG_PARTS, parts]] as [string, [string, string][]][] as [heading, group] (heading)}
          {#if group.length}
            <Select.Group>
              <Select.Label>{heading}</Select.Label>
              {#each group as [value, label] (value)}<Select.Item
                  {value}
                  {label}
                />{/each}
            </Select.Group>
          {/if}
        {/each}
      </Select.Content>
    </Select.Root>
    <Input
      class="log-filter h-6 flex-1 text-xs"
      type="search"
      placeholder="Filter"
      aria-label="Filter the lines by the words they hold"
      bind:value={() => log.query, (value) => log.setQuery(value)}
      onkeydown={filterKey}
    />
    <Button
      size="xs"
      variant={following ? "outline" : "default"}
      class="log-follow"
      aria-pressed={following}
      onclick={toggleFollow}
    >
      <RiFollow />{words.FOLLOW}{#if fresh}<span class="num"
          >{words.countText(fresh)}</span
        >{/if}
    </Button>
    <IconButton
      icon={RiCopy}
      label={picked.size ? words.copyPicked(picked.size) : words.COPY_LINES}
      class="log-copy"
      onclick={copy}
    />
  </div>
  <ScrollArea class="log-rows" type="auto" bind:viewportRef={viewport}>
    <!-- svelte-ignore a11y_click_events_have_key_events -->
    <div
      class="log-list"
      role="listbox"
      aria-multiselectable="true"
      tabindex="0"
      data-focus-own
      aria-label="Log lines: arrows move, Enter shows the line on the plots"
      aria-activedescendant={current ? `log-row-${current.id}` : undefined}
      bind:this={list}
    >
      {#each items as { row, line, cut } (row.id)}
        {#if line}
          <div
            class="log-row"
            class:at={row.id === at}
            id="log-row-{row.id}"
            role="option"
            tabindex="-1"
            data-id={row.id}
            data-level={row.level}
            data-loss={row.loss ? row.loss.cause : undefined}
            aria-selected={picked.has(row.id)}
            onpointerdown={(e) => press(row, e)}
            onclick={() => list?.focus()}
          >
            <span class="t">{timeOf(row)}</span>
            <span class="lv">{words.LEVEL_NAMES[row.level].toUpperCase()}</span>
            <span class="src" title={sourceOf(row)}>{sourceOf(row)}</span>
            <span class="msg" title={messageOf(row)}>{messageOf(row)}</span>
            <span class="n"
              >{row.count > 1 ? `×${words.countText(row.count)}` : ""}</span
            >
            <button
              class="go"
              tabindex="-1"
              data-command="x1At"
              disabled={row.time === null}
              aria-label={show.label}
              title={row.time === null ? words.NO_MOMENT : show.label}
              onclick={(e) => {
                e.stopPropagation();
                showOnPlots(row);
              }}><show.icon /></button
            >
          </div>
        {/if}
        {#if cut}<div class="log-cut" role="separator" data-route={row.route}>
            <span>{words.outageText(named(row.route!), row.back)}</span>
          </div>{/if}
      {:else}
        <div class="props-empty">
          {words.logEmpty(log.lossOnly, log.rows.length > 0)}
        </div>
      {/each}
    </div>
  </ScrollArea>
  <!-- The frame's button, in its corner: the last of the drawer's stops, after its bar and its rows. -->
  <Tip text={hide.label} keys={hide.show ?? []}>
    {#snippet children(tip)}
      <button
        {...tip}
        class="dock-button"
        aria-label={hide.label}
        data-command="showLog"
        onclick={() => commands.run("showLog", { from: "button" })}
        ><hide.icon /></button
      >
    {/snippet}
  </Tip>
</aside>
