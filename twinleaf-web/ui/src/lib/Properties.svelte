<script lang="ts">
  // The Properties data table: a column per checked device and a row per
  // RPC name, merged and grouped as properties.ts says, of the channels a
  // panel shows, with an edit bar under it for the rows picked, or the row
  // the arrows are on (editbar.ts), under the panel the arrows are in. A
  // cell's tooltip holds its whole value, which the column may cut short.
  // A name's opens beside it, clear of the rows above and below: the whole
  // name, the sentence the firmware's source has of the entry, then its type
  // and access and what the devices state of it. A group's holds its sentence.
  // A panel of actions alone is a row of buttons instead: a click runs its
  // action on every checked device that has it, and Ctrl or Shift picks it
  // as a row, each picked button numbered in the order it runs. Running
  // several actions asks first, listing them, as the page's DeviceWrites
  // does.
  //
  // A cell shows the device's value as the page's DeviceWrites has it
  // (writes.svelte.ts): announced, read on request for an entry no
  // announcement keeps, or written and not yet announced anew. A row whose
  // devices' values differ, a known value beside an unknown one included,
  // is marked ≠. Writing sends one value to every checked device that has
  // the entry writable, each encoded by that device's own type, shows each
  // device's outcome in its cell, and a notice that offers Revert.
  //
  // Rows are picked as a sheet's are, to copy and to edit: a click picks
  // one, Shift the run to it from the row a pick started at, Ctrl or ⌘ adds
  // or drops one; Shift with the arrows extends, and Ctrl+A picks every row.
  // Ctrl+C, or Copy in the right-click menu, copies the picked rows, a
  // property and each device's value apiece, as a sheet pastes them. A star
  // pins a property to the Favorites panel, which shows every starred
  // property of the checked devices; so does dragging a row or an action
  // onto that panel, which carries every picked row when it is one of
  // them, as the star sets them. Nothing dragged out of Favorites leaves it.
  //
  // Up to MAX_COLUMNS devices get a column each; more share one column,
  // which shows the value they agree on or how many values they differ in.
  // Each cell reads its own device's value, so one device's change redraws
  // only its cells.
  //
  // What a device states of its entries shows as the hub's table gives it.
  // Its groups head their rows as a tree, each with the text of its
  // conflict entry while that is not empty. A row names an entry by its
  // name in its group, with notes beside it (words.ts `notes`) while the
  // devices state it alike; a cell shows a choice by its name and a value
  // with its unit, and a lock where the entry's owner is on, which leaves
  // that device out of a write, the bar counting only the devices written
  // and saying how many it leaves locked. Where the devices state it alike,
  // the edit bar offers a ranged request a slider (properties.ts
  // `sliderOf`) and a choice its names. The field holds what is typed: the
  // thumb shows the nearest place to the number there, or hides for none,
  // and only moving the thumb changes the field, or Up and Down in the field
  // of an entry with a stated step, which move its number by one (`stepped`). A write or a run the
  // device marks to confirm asks first, as every write does
  // (writes.svelte.ts).
  import { getContext, onDestroy, tick, untrack } from "svelte";
  import { claim } from "./keyrouter.ts";
  import { escapeTyped } from "./keys.ts";
  import * as Table from "$lib/components/ui/table/index.ts";
  import { ScrollArea } from "$lib/components/ui/scroll-area/index.ts";
  import { Button } from "$lib/components/ui/button/index.ts";
  import { Input } from "$lib/components/ui/input/index.ts";
  import Tip from "./Tip.svelte";
  import {
    controlOf,
    deviceLabel,
    isButtons,
    isFavorites,
    lockedOn,
    mergeRows,
    newGroups,
    panelRows,
    sameShown,
    sliderOf,
    stepped,
    valueText,
    writersOf,
  } from "./properties.ts";
  import { Slider } from "$lib/components/ui/slider/index.ts";
  import RiLock from "@lucide/svelte/icons/lock";
  import { checkValue, editBar, kindOf } from "./editbar.ts";
  import { counted } from "./menus.ts";
  import { writeTables } from "./copy.ts";
  import { toast } from "./toast.svelte.ts";
  import * as words from "./words.ts";
  import * as ContextMenu from "$lib/components/ui/context-menu/index.ts";
  import RiStar from "@lucide/svelte/icons/star";
  import RiCopy from "@lucide/svelte/icons/clipboard-copy";
  import type { Drags } from "./drag.svelte.ts";
  import type { History } from "./history.svelte.ts";
  import type { Channel, Row } from "./properties.ts";
  import type { Selection } from "./selection.svelte.ts";
  import type { Device } from "./session.svelte.ts";
  import type { DeviceWrites } from "./writes.svelte.ts";

  interface Props {
    /** The checked devices, a column each, in order. */
    devices: Device[];
    /** The RPC channels shown, as properties.ts names them, every one by default. */
    channels?: readonly Channel[];
    /** Names the panel, so its rows' picks are told from another panel's. */
    panel?: string;
    /** The words every row shown has in its name. */
    filter?: string;
    /** The page's Drags, which carries rows to Favorites. */
    drags?: Pick<Drags, "carryRows"> | null;
  }

  let {
    devices,
    channels = undefined,
    panel = "properties",
    filter = "",
    drags = null,
  }: Props = $props();

  /** The rows PageUp and PageDown move by. */
  const PAGE = 10;
  /** The most devices that get a column each. */
  const MAX_COLUMNS = 8;

  // The page's History, which makes each pin one step, and its stars.
  const history = getContext<History>("history");
  const favorites = history.favorites;

  /** Whether this is the Favorites panel, of every starred property. */
  const starredOnly = $derived(isFavorites(channels));
  const rows = $derived(panelRows(devices, channels, favorites, filter));
  const grouped = $derived(!channels || channels.length > 1 || starredOnly);
  const buttons = $derived(isButtons(channels));

  // The page's writes to devices: each value shown, each device's outcome
  // of its last call, and the notices.
  const writes = getContext<DeviceWrites>("writes");
  const valueOf = (d: Device, name: string) => writes.valueOf(d, name);
  const outcomeOf = (d: Device, name: string) =>
    writes.outcomeOf(d.route, name);
  const show = (v: unknown) =>
    v === undefined ? "" : v === null ? "·" : String(v);
  /** The values of `row` on the devices that have it. */
  const valuesOf = (row: Row) =>
    devices
      .filter((d) => row.entries.has(d.route))
      .map((d) => valueOf(d, row.name));
  /** Whether the devices that have `row` disagree, a known value beside an unknown one included. */
  const mixed = (row: Row) =>
    valuesOf(row).some((v, _, all) => !sameShown(v, all[0]));
  /** The value every device that has `row` agrees on, or undefined. */
  const shared = (row: Row) => (mixed(row) ? undefined : valuesOf(row)[0]);

  /** The devices whose last call of `row` failed, or may have, each with what came of it. */
  const failures = (row: Row) =>
    devices.flatMap((d) => {
      const out = outcomeOf(d, row.name);
      return out && ["error", "refused", "unknown"].includes(out.state)
        ? `${words.device(d)}: ${words.outcome(out.state, out.error)}`
        : [];
    });
  const busy = (row: Row) =>
    devices.some((d) => outcomeOf(d, row.name)?.state === "busy");

  /** Whether each device has a column of its own. */
  const apart = $derived(devices.length <= MAX_COLUMNS);
  /** The columns' headings, in the table and in what Copy copies. */
  const headings = $derived([
    "Property",
    ...(apart ? devices.map(deviceLabel) : [`${devices.length} devices`]),
  ]);

  // The rows picked, the page's row pick (selection.svelte.ts), which spans
  // panels, and the row the arrows are on, the page's one, when it is this
  // panel's, which is read when no announcement keeps it.
  const selection = getContext<Selection>("selection");
  const prefix = `${panel}:`;
  /** The index of the row the arrows are on, or -1 when it is another panel's or none. */
  const active = $derived(
    rows.findIndex((r) => prefix + r.name === selection.rowAt),
  );
  const current = $derived(active < 0 ? undefined : rows[active]);
  let tableEl = $state<HTMLTableElement | null>(null);
  /** The table's id: Escape from the edit bar's field goes out to the table, on the row it edits (focus.ts `data-focus-out`). */
  const gridId = $derived(`props-grid-${panel}`);
  $effect(() => {
    const row = current;
    if (row)
      untrack(() =>
        writes.readMissing(
          row.name,
          devices.filter((d) => row.entries.get(d.route)?.readable),
        ),
      );
  });

  const nameOf = (k: string) => k.slice(k.indexOf(":") + 1);
  /** The names of every picked row, each once, in page order. */
  const pickedNames = () => [
    ...new Set(
      (selection.rowOrder?.() ?? [...selection.rows])
        .filter((k) => selection.rows.has(k))
        .map(nameOf),
    ),
  ];

  // The edit bar: the rows picked, each property once, in the order they
  // were picked, or the row the arrows are on when none is. It shows under
  // the panel the arrows are in, and Enter edits its rows there; in another
  // panel's table, Enter does nothing.
  const byName = $derived(new Map(mergeRows(devices).map((r) => [r.name, r])));
  /** Every row picked, each property once, in the order picked. */
  const pickedRows = $derived(
    [...new Set([...selection.rows].map(nameOf))].flatMap(
      (n) => byName.get(n) ?? [],
    ),
  );
  const editing = $derived(
    !current ? [] : pickedRows.length ? pickedRows : [current],
  );
  const bar = $derived(editBar(editing, devices, valueOf));
  let draft = $state("");
  let editor = $state<HTMLInputElement | null>(null);
  let lastEdit: string | null = null;
  /** What the field shows for the rows it edits, before anything is typed: the value every device of every row agrees on. */
  const filled = () => (bar?.kind === "values" ? show(bar.shared) : "");
  $effect(() => {
    // New rows fill the field.
    const names = editing.map((r) => r.name).join("\n");
    if (names === lastEdit) return;
    lastEdit = names;
    draft = untrack(filled);
    sliding = false;
  });
  /** Why what is typed cannot be written to the bar's rows (editbar.ts `checkValue`), or null. */
  const problem = $derived(
    bar?.kind === "values" && draft.trim() !== ""
      ? checkValue(bar.rows, devices, draft.trim())
      : null,
  );
  /** The devices a write of `row` reaches and does not find locked. */
  const freeWriters = (row: Row) =>
    writersOf(row, devices).filter((d) => !lockedOn(row, d, valueOf));
  /** The slider of the bar's one row (properties.ts `sliderOf`), or null. */
  const slider = $derived(
    bar?.rows.length === 1 ? sliderOf(bar.rows[0], devices, valueOf) : null,
  );
  /** The number in the field, or null for text that is none. */
  const typedNumber = $derived(
    draft.trim() !== "" && Number.isFinite(Number(draft))
      ? Number(draft)
      : null,
  );
  /** Whether a person is moving the thumb, pressing it or with it focused for the keys: only then does the slider set the field, as it also moves its thumb itself to the position nearest the number there, or, hidden, to the low end for none. */
  let sliding = false;
  /** Writes `text` to every row of the bar, on the devices a write of each reaches and finds unlocked. */
  const writeBar = (text: string) =>
    writes.write(
      bar!.rows.map((r) => ({ name: r.name, devices: freeWriters(r) })),
      text,
      bar!.kind === "switches",
    );
  /** Runs the actions of `list` in order, each on every device that has it. */
  const run = (list: readonly Row[]) =>
    writes.run(
      list.map((r) => r.name),
      (n) =>
        writersOf(
          list.find((r) => r.name === n)!,
          devices,
        ),
    );
  /** Enter on the bar's rows: runs them, turns switches, or goes to the field; on rows of several kinds it says so. */
  function enter() {
    if (!bar) return;
    if (bar.kind === "kinds") toast(bar.hint);
    else if (bar.kind === "actions") run(bar.rows);
    else if (bar.kind === "switches") writeBar(bar.enter);
    else editor?.focus();
  }
  /** The names of the actions picked, in the order they run, when several are and nothing else is; else none. */
  const runs = $derived(
    pickedRows.length > 1 && pickedRows.every((r) => kindOf(r) === "action")
      ? pickedRows.map((r) => r.name)
      : [],
  );
  /** A click on the button of action `row`: it runs, picked alone; with Ctrl, ⌘ or Shift it is picked as a row is, and does not run. */
  function pillClick(row: Row, e: MouseEvent) {
    selection.pickRow(prefix + row.name, e);
    if (!(e.ctrlKey || e.metaKey || e.shiftKey)) run([row]);
  }
  /** The rows Copy and the menu's pins act on: every picked row, each property once, in page order, or the active one. */
  function acted() {
    const chosen = pickedNames().flatMap((n) => byName.get(n) ?? []);
    return chosen.length ? chosen : current ? [current] : [];
  }
  /** Stars `names` when `on`, or takes their stars away, as one step. */
  function pin(names: string[], on: boolean) {
    const changed = names.filter((n) => favorites.has(n) !== on);
    if (!changed.length) return;
    const what = `${on ? "Add" : "Remove"} ${changed.length > 1 ? `${changed.length} ` : ""}${on ? "to" : "from"} Favorites`;
    history.group(what, () => favorites.pin(changed, on));
  }
  /** The names a star or a drag on row `name` acts on: every picked row when it is one of them, else it alone. A star sets them all as this row turns. */
  const carried = (name: string) =>
    selection.rows.has(prefix + name) ? pickedNames() : [name];
  /** A press on row or action `name`, which a drag carries, with the rows picked with it, to Favorites, starring them as the star does. */
  const carry = (name: string, e: PointerEvent) =>
    drags?.carryRows(carried(name), e, (names) => pin(names, true));
  /** Copies the rows `acted()` gives: the headings, then each property and its values, as a sheet pastes them. */
  function copyRows() {
    const list = acted();
    if (!list.length) return;
    const body = list.map((r) => [
      r.name,
      ...(apart
        ? devices.map((d) =>
            r.entries.has(d.route) ? show(valueOf(d, r.name)) : "",
          )
        : [show(shared(r))]),
    ]);
    writeTables([{ title: "", header: headings, rows: body }]).then(
      () =>
        toast.success(
          `Copied ${list.length} propert${list.length === 1 ? "y" : "ies"}`,
        ),
      (error: Error) => toast.error(`Could not copy: ${error.message}`),
    );
  }

  // The table's keys (keymap.ts, place 'properties'), pressed anywhere in it.
  onDestroy(
    claim("properties", {
      when: (e, at) => !!tableEl?.contains(at as Node | null),
      on: {
        copy: copyRows,
        pickAll: () =>
          selection.pickRows(
            rows.map((r) => prefix + r.name),
            prefix + (current ?? rows[0]).name,
          ),
        move(e) {
          // From no row of this table, a move goes to its first row, or End to its last.
          const n = rows.length,
            steps: Record<string, number> = {
              ArrowDown: 1,
              ArrowUp: -1,
              PageDown: PAGE,
              PageUp: -PAGE,
            };
          const to =
            e.key === "Home"
              ? 0
              : e.key === "End"
                ? n - 1
                : active < 0
                  ? 0
                  : active + steps[e.key];
          // The arrows pick the row they move to; with Shift they pick the run to it.
          selection.pickRow(
            prefix + rows[Math.max(0, Math.min(n - 1, to))].name,
            { shiftKey: e.shiftKey },
          );
          tick().then(() =>
            document
              .getElementById(`prop-${active}`)
              ?.scrollIntoView({ block: "nearest" }),
          );
        },
        enter,
      },
    }),
  );
  /**
   * Enter in the edit bar's field writes what is typed. Escape, once
   * something is typed, puts the field back as it was filled and keeps the
   * key; with nothing typed it leaves the key to the page, which goes out to
   * the table, on the row edited (`gridId`).
   */
  function editorKey(e: KeyboardEvent) {
    const step = bar?.rows[0].rpc.step,
      way = ({ ArrowUp: 1, ArrowDown: -1 } as const)[
        e.key as "ArrowUp" | "ArrowDown"
      ];
    if (slider && step && way) {
      e.preventDefault();
      sliding = false;
      draft = String(stepped(slider, step, typedNumber ?? slider.lo, way));
    } else if (e.key === "Enter" && bar && draft.trim() !== "") {
      e.preventDefault();
      if (!problem) writeBar(draft.trim());
    } else escapeTyped(e, draft, filled(), () => (draft = filled()));
  }
</script>

<!-- What a tooltip says of an entry or a group: its name, unless what it is at shows that whole, the sentence of it, then each of `facts`. -->
{#snippet told(name: string | null, about: string | undefined, facts: string[])}
  <span class="told"
    >{#if name}<b>{name}</b>{/if}{#if about}<span>{about}</span
      >{/if}{#each facts as fact}<small>{fact}</small>{/each}</span
  >
{/snippet}

{#snippet nameCell(row: Row)}
  {@const starred = favorites.has(row.name)}
  <button
    class="star"
    class:on={starred}
    tabindex="-1"
    aria-pressed={starred}
    aria-label="{starred ? 'Remove' : 'Add'} {row.name} {starred
      ? 'from'
      : 'to'} Favorites"
    title={starred ? "Remove from Favorites" : "Add to Favorites"}
    onclick={(e) => {
      e.stopPropagation();
      pin(carried(row.name), !starred);
    }}><RiStar /></button
  >
  {@const said = row.differs ? [] : words.notes(row.rpc)}
  {@const kept = `${row.rpc.type ?? "no type"} · ${row.rpc.access.join("/") || "action"}${row.rpc.persistent ? " · persistent" : ""}`}
  {@const marks = [
    mixed(row) && words.DIFFER,
    row.differs && words.DECLARED_APART,
  ].filter((m) => m !== false)}
  <Tip side="left">
    {#snippet detail()}{@render told(row.name, row.about, [
        kept,
        ...said,
        ...marks,
      ])}{/snippet}
    {#snippet children(tip)}
      <!-- The arrows move the row, so a name is no stop of its own for Tab. -->
      <span
        {...tip}
        tabindex={undefined}
        class="pname"
        data-name={row.name}
        style:padding-left="{row.path.length * 10}px"
      >
        {row.path.length
          ? (row.rpc.label ?? row.name)
          : row.name}{#if mixed(row)}<b class="mark">≠</b
          >{/if}{#if row.differs}<b class="mark warn">!</b
          >{/if}{#if said.length}<span class="pnote">{said.join(" · ")}</span
          >{/if}
      </span>
    {/snippet}
  </Tip>
{/snippet}

{#snippet allCell(row: Row)}
  <!-- How many values the devices differ in, an unknown one included. -->
  {@const n = new Set(valuesOf(row).map((v) => JSON.stringify(v) ?? "unknown"))
    .size}
  {@const failed = failures(row)}
  <span class="cell {busy(row) ? 'busy' : ''}" title={failed.join("; ")}>
    {#if controlOf(row.rpc) === "action"}<span class="absent">action</span>
    {:else if n > 1}<span class="absent">{n} values</span>
    {:else}{valueText(row.rpc, shared(row))}{/if}
    {#if failed.length}<b class="mark bad">✕{failed.length}</b>{/if}
  </span>
{/snippet}

{#snippet valueCell(row: Row, device: Device)}
  {@const entry = row.entries.get(device.route)}
  {@const out = outcomeOf(device, row.name)}
  <span
    class="cell {out?.state ?? ''}"
    title={out && out.state !== "busy" && out.state !== "ok"
      ? words.outcome(out.state, out.error)
      : entry?.bits
        ? valueText(entry, valueOf(device, row.name))
        : show(valueOf(device, row.name))}
  >
    {#if !entry}<span class="absent" title="This device has no {row.name}"
        >—</span
      >
    {:else if controlOf(entry) === "action"}<span class="absent">action</span>
    {:else}{#if lockedOn(row, device, valueOf)}<span
          class="lock"
          title={words.lockedWhile(entry.owned_by!)}><RiLock /></span
        >{/if}{valueText(entry, valueOf(device, row.name))}{/if}
    {#if out?.state === "unknown"}<b class="mark warn">?</b
      >{:else if out?.state === "error" || out?.state === "refused"}<b
        class="mark bad">✕</b
      >{:else if out?.state === "skipped"}<b class="mark">–</b>{/if}
  </span>
{/snippet}

{#if !rows.length}
  <div class="props-empty">
    {filter.trim()
      ? "No property matches"
      : starredOnly
        ? "Star a property to add it here"
        : "Nothing here on the checked devices"}
  </div>
{:else if buttons}
  <ScrollArea class="props" type="auto">
    <div class="action-grid" data-rows>
      {#each rows as row (row.name)}
        {@const reach = writersOf(row, devices)}
        {@const failed = failures(row)}
        {@const order = runs.indexOf(row.name) + 1}
        {@const picked = selection.rows.has(prefix + row.name)}
        <Tip>
          {#snippet detail()}{@render told(
              null,
              row.about,
              failed.length ? failed : [words.runOn(reach.length)],
            )}{/snippet}
          {#snippet children(tip)}
            <Button
              {...tip}
              size="xs"
              variant="outline"
              class="{busy(row)
                ? 'opacity-60'
                : failed.length
                  ? 'text-destructive'
                  : ''} {picked ? 'picked' : ''}"
              disabled={!reach.length}
              data-name={row.name}
              aria-pressed={picked}
              onclick={(e) => pillClick(row, e)}
              onpointerdown={(e) => carry(row.name, e)}
            >
              {#if order}<b class="run-order" aria-label="runs {order}"
                  >{order}</b
                >{/if}{row.name}{#if failed.length}<b class="mark bad"
                  >✕{devices.length > 1 ? failed.length : ""}</b
                >{/if}
            </Button>
          {/snippet}
        </Tip>
      {/each}
    </div>
  </ScrollArea>
{:else}
  <ContextMenu.Root>
    <ContextMenu.Trigger>
      {#snippet child({ props })}
        <div {...props} class="props-wrap">
          <ScrollArea class="props" type="auto">
            <Table.Root
              class="props-table"
              id={gridId}
              role="grid"
              data-focus-own
              tabindex={0}
              aria-label="Properties: arrows move, Enter edits or runs"
              aria-activedescendant={current ? `prop-${active}` : undefined}
              bind:ref={tableEl}
            >
              <Table.Header>
                <Table.Row>
                  {#each headings as heading, i (i)}<Table.Head
                      class={i ? "text-right" : ""}>{heading}</Table.Head
                    >{/each}
                </Table.Row>
              </Table.Header>
              <Table.Body>
                {#each rows as row, i (row.name)}
                  {@const key = prefix + row.name}
                  {@const picked = selection.rows.has(key)}
                  {@const heads = grouped && row.group !== rows[i - 1]?.group}
                  {#if heads}
                    <Table.Row class="group-row" aria-hidden="true">
                      <Table.Cell colspan={headings.length}
                        >{row.group}</Table.Cell
                      >
                    </Table.Row>
                  {/if}
                  {#each newGroups(row, heads ? null : rows[i - 1]) as g (g.key)}
                    {@const end = g.conflict}
                    {@const said =
                      typeof end === "object" && "entry" in end
                        ? devices
                            .map((d) => valueOf(d, end.entry))
                            .find(
                              (v): v is string =>
                                typeof v === "string" && v !== "",
                            )
                        : undefined}
                    <Table.Row
                      class="group-row device-group"
                      data-group={g.key}
                    >
                      <Table.Cell
                        colspan={headings.length}
                        style="padding-left: {4 + g.depth * 10}px"
                        >{#if g.about}<Tip side="left">
                            {#snippet detail()}{@render told(
                                g.name,
                                g.about,
                                [],
                              )}{/snippet}
                            {#snippet children(tip)}<span
                                {...tip}
                                tabindex={undefined}>{g.name}</span
                              >{/snippet}
                          </Tip>{:else}{g.name}{/if}{#if said}<span
                            class="conflict"
                            title={said}>{words.conflict(said)}</span
                          >{/if}</Table.Cell
                      >
                    </Table.Row>
                  {/each}
                  <!-- A right-click on a row not picked picks it alone, as a sheet does. -->
                  <Table.Row
                    id="prop-{i}"
                    data-state={i === active ? "selected" : undefined}
                    class={picked ? "picked" : ""}
                    aria-selected={picked}
                    onclick={(e) => {
                      selection.pickRow(key, e);
                      tableEl?.focus();
                    }}
                    oncontextmenucapture={() => selection.rowMenu(key)}
                    onpointerdown={(e) => carry(row.name, e)}
                  >
                    <Table.Cell>{@render nameCell(row)}</Table.Cell>
                    {#if apart}
                      {#each devices as d (d.route)}<Table.Cell
                          class="text-right"
                          >{@render valueCell(row, d)}</Table.Cell
                        >{/each}
                    {:else}
                      <Table.Cell class="text-right"
                        >{@render allCell(row)}</Table.Cell
                      >
                    {/if}
                  </Table.Row>
                {/each}
              </Table.Body>
            </Table.Root>
          </ScrollArea>
        </div>
      {/snippet}
    </ContextMenu.Trigger>
    <ContextMenu.Content class="menu-icons">
      {@const list = acted()}
      {@const one = list.length === 1 ? list[0] : null}
      <ContextMenu.Item onSelect={copyRows}
        ><RiCopy class="menu-icon" />Copy {list.length > 1
          ? `${list.length} rows`
          : "row"}{#if list.length}<span class="menu-value"
            >{one
              ? show(shared(one)) || "Mixed"
              : `${counted(list.length, "row")} · ${counted(devices.filter((d) => list.some((r) => r.entries.has(d.route))).length, "device")}`}</span
          >{/if}<ContextMenu.Shortcut
          ><kbd>Ctrl</kbd><kbd>C</kbd></ContextMenu.Shortcut
        ></ContextMenu.Item
      >
      <!-- A pick some of whose rows are pinned offers both, each for the rows it changes. -->
      {@const names = list.map((r) => r.name)}
      {@const toPin = names.filter((n) => !favorites.has(n))}
      {@const toUnpin = names.filter((n) => favorites.has(n))}
      {@const count = (some: string[]) =>
        (toPin.length && toUnpin.length) || some.length > 1
          ? `${some.length} `
          : ""}
      {#if toPin.length}
        <ContextMenu.Item onSelect={() => pin(toPin, true)}
          ><RiStar class="menu-icon" />Add {count(toPin)}to Favorites<span
            class="menu-value">{favorites.names.size} starred</span
          ></ContextMenu.Item
        >
      {/if}
      {#if toUnpin.length}
        <ContextMenu.Item onSelect={() => pin(toUnpin, false)}
          ><RiStar class="menu-icon" />Remove {count(toUnpin)}from Favorites<span
            class="menu-value">{favorites.names.size} starred</span
          ></ContextMenu.Item
        >
      {/if}
    </ContextMenu.Content>
  </ContextMenu.Root>
{/if}

{#if bar && !(buttons && bar.rows.length < 2)}
  {@const row = bar.rows[0]}
  <!-- How many devices a write reaches and finds unlocked for one of the rows at least, and how many it leaves out, each locked for every row there. -->
  {@const n = bar.reach.filter((d) =>
    bar.rows.some((r) => freeWriters(r).includes(d)),
  ).length}
  {@const locked = bar.reach.length - n}
  {@const allLocked = bar.rows.length === 1 && locked > 0 && !n}
  <!-- The bar acts on the rows picked, so a press in it keeps them, as one among the rows does. -->
  <div
    class="write-bar"
    class:several={bar.rows.length > 1}
    class:problem={!!problem}
    data-rows
  >
    <span class="wname" title={bar.kind === "kinds" ? bar.detail : bar.label}
      >{bar.label}</span
    >
    {#if bar.kind === "kinds"}
      <span class="reach">{bar.hint}</span>
    {:else if bar.kind === "actions"}
      <Button
        size="xs"
        variant="outline"
        disabled={!n}
        onclick={() => run(bar.rows)}
        >{bar.rows.length > 1
          ? words.runSeveral(bar.rows.length)
          : words.runOn(n)}</Button
      >
    {:else if allLocked}
      <span class="reach locked"
        ><RiLock />{words.lockedWhile(
          row.entries.get(bar.reach[0].route)!.owned_by!,
        )}</span
      >
    {:else if bar.kind === "switches"}
      <Button
        size="xs"
        variant="outline"
        disabled={!n}
        onclick={() => writeBar("true")}>{words.ON}</Button
      >
      <Button
        size="xs"
        variant="outline"
        disabled={!n}
        onclick={() => writeBar("false")}>{words.OFF}</Button
      >
      <span class="reach">{words.reach(n)}</span>
    {:else if bar.rows.length === 1 && row.rpc.choices && !row.differs}
      <span class="choices" role="group" aria-label="Values of {bar.label}">
        {#each row.rpc.choices as choice, k (k)}
          <Button
            size="xs"
            variant="outline"
            class={sameShown(bar.shared, k) ? "chosen" : ""}
            aria-pressed={sameShown(bar.shared, k)}
            disabled={!n}
            onclick={() => writeBar(String(k))}>{choice}</Button
          >
        {/each}
      </span>
      <span class="reach">{words.reach(n)}</span>
    {:else}
      {#if slider}
        <Slider
          type="single"
          class="wslider"
          value={typedNumber ?? slider.lo}
          min={slider.lo}
          max={slider.hi}
          step={slider.step}
          disabled={!n}
          data-unset={typedNumber === null ? "" : undefined}
          label="{bar.label} from {slider.lo} to {slider.hi}"
          onpointerdowncapture={() => (sliding = true)}
          onfocusin={() => (sliding = true)}
          onfocusout={() => (sliding = false)}
          onValueChange={(v) => sliding && (draft = String(v))}
          onValueCommit={(v) => writeBar(String(v))}
        />
        <span class="reach" title={words.rangeText(row.rpc)}
          >{words.rangeText({
            ...row.rpc,
            min: slider.lo,
            max: slider.hi,
          })}</span
        >
      {/if}
      {@const differ =
        bar.rows.length > 1 ? bar.shared === undefined : mixed(row)}
      <Input
        class="wvalue h-6 text-xs"
        bind:ref={editor}
        bind:value={draft}
        placeholder={differ ? words.MIXED : (row.rpc.type ?? "")}
        aria-label="New value of {bar.label}"
        aria-invalid={problem ? "true" : undefined}
        data-focus-out={gridId}
        oninput={() => (sliding = false)}
        onkeydown={editorKey}
      />
      <Button
        size="xs"
        variant="outline"
        disabled={!n || draft.trim() === "" || !!problem}
        onclick={() => writeBar(draft.trim())}>{words.writeTo(n)}</Button
      >
      {#if problem}<span class="why" role="alert">{problem}</span>{/if}
    {/if}
    {#if locked && !allLocked && bar.kind !== "kinds"}<span class="reach locked"
        ><RiLock />{words.lockedOut(locked)}</span
      >{/if}
  </div>
{/if}
