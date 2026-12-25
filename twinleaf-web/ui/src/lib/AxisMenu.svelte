<script lang="ts">
  // The settings popover of an axis of a plot, x or y, which a right-click on it
  // opens (PlotCard.svelte): the range it shows, its scale, its cursors and how it
  // writes its numbers. Each control runs a command (commands.ts) made on that axis.
  import { untrack } from "svelte";
  import * as Popover from "$lib/components/ui/popover/index.ts";
  import * as Select from "$lib/components/ui/select/index.ts";
  import RiPause from "@lucide/svelte/icons/pause";
  import RiPlay from "@lucide/svelte/icons/play";
  import ColorPicker from "./ColorPicker.svelte";
  import Tip from "./Tip.svelte";
  import WindowField from "./WindowField.svelte";
  import * as clock from "./clock.ts";
  import { AXIS_SETTINGS, PEAKS, commandOf } from "./commands.ts";
  import { drawnKind } from "./constants.ts";
  import { CAPTURE_VIEWS, captureView } from "./shots.ts";
  import { yLogOf } from "./tabs.ts";
  import {
    DIGITS,
    axisFormat,
    fromUnit,
    inUnit,
    unitChoices,
  } from "./units.ts";
  import type { ButtonRow, CommandId, How } from "./commands.ts";
  import type { Region } from "./plot.ts";
  import type { PlotHost } from "./plothost.ts";
  import type { Capture } from "./session.svelte.ts";
  import type { Plot } from "./tabs.ts";

  interface Props {
    plot: Plot;
    host: PlotHost;
    /** The captures the plot shows, and signal `key`'s colour and unit on it. */
    captures: Capture[];
    colorFor: (key: string) => string;
    unitsShown: (key: string) => string;
  }

  let { plot, host, captures, colorFor, unitsShown }: Props = $props();
  const view = $derived(host.view(plot.id)),
    drawn = $derived(drawnKind(plot));
  /** Whether it is open, and where, in px from the left and top of the plot's body, which holds its `anchor`. */
  let open = $state(false),
    at = $state.raw({ x: 0, y: 0 }),
    anchor = $state<HTMLElement | null>(null);
  /** The y axis it is of, or null for the x axis. */
  let y = $state.raw<Extract<Region, { kind: "y" }> | null>(null);
  /** What a command made on the axis is made with. */
  const how = $derived(y ? { key: y.keys[0] } : {});
  /** The one signal a y axis scales, or null for a shared one. */
  const signal = $derived(
    y?.keys.length === 1 && y.keys[0] !== "shared" ? y.keys[0] : null,
  );
  /** What it calls the axis, its units, its range, what its fields hold and its scale, where it has them; a capture's x as its metadata names it. */
  const says = $derived.by(
    (): Partial<
      Record<"name" | "units" | "range" | "value" | "scale", string>
    > => {
      if (y)
        return {
          name: signal ?? "Y axis",
          units: signal ? unitsShown(signal) : "",
          range: "Y axis range",
          value: "value",
          scale: { time: "", spectrum: "Density scale", capture: "Y scale" }[
            drawn
          ],
        };
      if (drawn === "time") return { name: "Time", units: "s" };
      if (drawn === "spectrum")
        return {
          name: "Frequency",
          units: "Hz",
          range: "Frequency range",
          value: "frequency",
          scale: "Frequency scale",
        };
      return {
        name: captures[0]?.meta.xName || "X",
        units: captures[0]?.meta.xUnits,
        range: "X range",
        value: "x",
      };
    },
  );
  /** Whether that scale is log. */
  const log = $derived(
    y ? yLogOf(plot) : drawn === "spectrum" && plot.xScale !== "linear",
  );
  /** Runs command `id` on this plot, `how` as the command takes it. */
  const run = <Id extends CommandId>(id: Id, how?: How<Id>) =>
    host.commands.run(id, { on: plot.id, from: "button", how });

  /** The axis's range when it was last read or set, or null with none. */
  let range = $state.raw<readonly number[] | null>(null);
  /** The value of it the sample line writes: its middle, or, across zero, where the middle is no size of its values, its end further from zero. */
  const sample = $derived(
    range &&
      (range[0] < 0 && range[1] > 0
        ? -range[0] > range[1]
          ? range[0]
          : range[1]
        : (range[0] + range[1]) / 2),
  );
  /** What is typed in the range's fields, low then high; what they held at `range`; and why what is typed cannot be set. */
  let typed = $state(["", ""]),
    was = ["", ""],
    error = $state("");
  /** The unit a y axis writes its numbers in, where it fixes one (PlotView `yFixed`), which its range is typed in. */
  const fixed = () => (y ? host.pv(plot.id)?.yFixed(y.keys[0]) : undefined);
  /** Reads the axis's range, and shows it in the fields. */
  function read() {
    const pv = host.pv(plot.id);
    range =
      (y ? pv?.yBounds(y.keys[0]) : drawn === "time" ? null : pv?.xd) ?? null;
    was = range?.map((v) => String(+inUnit(v, fixed()).toPrecision(6))) ?? [
      "",
      "",
    ];
    typed = [...was];
  }
  /** Sets the range typed, or says why it cannot, and returns whether it holds. One left as shown sets nothing, so a field left as the popover closes changes no plot. */
  function apply() {
    if (typed.every((v, i) => v === was[i])) return true;
    const [lo, hi] = typed.map((v) =>
      v.trim() === "" ? NaN : fromUnit(Number(v), fixed()),
    );
    error =
      !isFinite(lo) || !isFinite(hi)
        ? "Enter a number in each"
        : lo >= hi
          ? "Max must be above min"
          : log && lo <= 0
            ? "A log axis starts above zero"
            : "";
    if (error) return false;
    if (y) run("yRange", { key: y.keys[0], lo, hi });
    else run("fRange", { range: [lo, hi] });
    [range, was] = [[lo, hi], [...typed]];
    return true;
  }
  /** Enter sets the range and closes; leaving a field sets it and stays. */
  const entered = (e: KeyboardEvent) =>
    e.key === "Enter" && apply() && (open = false);
  // The fields follow a y axis's unit as it changes with the popover open.
  const unit = $derived(open ? fixed()?.text : null);
  $effect(() => {
    if (unit !== null) untrack(read);
  });

  /** The window a time axis shows, read as its field sets it and, as it grows while a hub fills, many times a second while the popover is open. */
  let shown = $state(10);
  const readWindow = () => (shown = view.windowShown(clock.now()));
  $effect(() => (open ? clock.every(66, readWindow) : undefined));

  /** Opens it on axis `on`, at `spot` in the plot's body. */
  export function show(on: Exclude<Region, { kind: "plot" }>, spot: typeof at) {
    y = on.kind === "y" ? on : null;
    at = spot;
    error = "";
    read();
    readWindow();
    open = true;
  }
  /** Sets `to` by command `id`. A capture plot's other view shows another x, which the fields read once the plot has drawn it. */
  function choose(id: CommandId, to: string) {
    run(id, { ...how, to } as How);
    if (id === "captureView")
      clock.frame(() =>
        clock.frame(() => {
          error = "";
          return read();
        }),
      );
  }
</script>

<!-- A button that runs command `id` with `how` and closes the popover, drawn as the command reads,
     its tip with the pointer gesture or the keys that run it too, or a peak's with where it would go. -->
{#snippet tool(id: CommandId, how?: How)}
  {@const row = host.commands.row(id, { on: plot.id, how }) as ButtonRow}
  <Tip
    text={PEAKS.includes(id) ? `${row.label}: ${row.value}` : row.label}
    keys={row.gesture ?? row.show ?? undefined}
  >
    {#snippet children(tip)}<button
        {...tip}
        class="icon-btn"
        aria-label={row.label}
        data-command={id}
        disabled={row.disabled}
        onclick={() => {
          run(id, how);
          open = false;
        }}><row.icon /></button
      >{/snippet}
  </Tip>
{/snippet}
<!-- A row of buttons, one for each of `values`, [value, text], that command `id` sets, `current` pressed, and none
     but that one while the command cannot be chosen. A scale's row is `scale`; an axis setting's has its values' `names`. -->
{#snippet choice(
  id: CommandId,
  values: [string, string][],
  current: string,
  scale?: string,
  names?: ReadonlyMap<unknown, string>,
)}
  {@const row = host.commands.row(id, { on: plot.id, how: how as How })}
  <div
    class="axis-row"
    class:fill={names}
    role="group"
    aria-label={scale ?? row.label}
  >
    <span>{scale ? "Scale" : row.label}</span>
    <div class="seg">
      {#each values as [to, text]}
        {@const on = to === current}
        <button
          class:on
          aria-pressed={on}
          aria-label={names?.get(to)}
          data-command={id}
          disabled={row.disabled && !on}
          title={row.disabled && !on ? (row.value as string) : undefined}
          onclick={() => choose(id, to)}>{text}</button
        >
      {/each}
    </div>
  </div>
{/snippet}

<div
  class="axis-anchor"
  bind:this={anchor}
  style="left: {at.x}px; top: {at.y}px"
></div>
<Popover.Root bind:open>
  <Popover.Content
    customAnchor={anchor}
    side={y ? "right" : "top"}
    align="start"
    class="axis-pop w-auto gap-0 p-1.5"
  >
    <div class="axis-head">
      {#if signal}<i style="--c: {colorFor(signal)}"
        ></i>{/if}{says.name}{#if says.units}<span
          class="units"
          data-unit-of={signal}>{says.units}</span
        >{/if}
      {#if y && signal && plot.mode === "independent"}
        <span class="axis-tools">
          {#each [y.side === "left" ? "right" : "left", "none"] as const as to}{@render tool(
              "axisSide",
              { key: signal, to },
            )}{/each}
        </span>
      {:else if !y && drawn === "time" && host.live}
        <span class="axis-tools">
          <Tip
            text={view.live ? "Pause" : "Follow live"}
            keys={commandOf("pause").show!}
          >
            {#snippet children(tip)}<button
                {...tip}
                class="icon-btn"
                aria-label={view.live ? "Pause" : "Follow live"}
                data-command="pause"
                onclick={() => run("pause")}
                >{#if view.live}<RiPause />{:else}<RiPlay />{/if}</button
              >{/snippet}
          </Tip>
        </span>
      {/if}
    </div>
    <!-- A capture plot's view first, so the rows that change with it lie below it. -->
    {#if !y && plot.kind === "capture"}{@render choice(
        "captureView",
        CAPTURE_VIEWS,
        captureView(plot.captureView),
      )}{/if}
    {#if says.range}
      <!-- The range as a phrase, low to high, with the fit to all of it beside it. -->
      <div
        class="axis-range"
        role="group"
        aria-label={says.range}
        data-command={y ? "yRange" : "fRange"}
      >
        <input
          aria-label="Lowest {says.value} shown"
          type="text"
          inputmode="decimal"
          bind:value={typed[0]}
          onkeydown={entered}
          onblur={apply}
        />
        <span>to</span>
        <input
          aria-label="Highest {says.value} shown"
          type="text"
          inputmode="decimal"
          bind:value={typed[1]}
          onkeydown={entered}
          onblur={apply}
        />
        {#if y}{@render tool("fitYAxis", y.keys[0])}{:else}{@render tool(
            "fRange",
            { range: null },
          )}{/if}
      </div>
      {#if error}<div class="axis-error">{error}</div>{/if}
    {:else}
      <div class="axis-row">
        <span>Window</span>
        <WindowField
          data-command="window"
          value={shown}
          onchange={(s, typed) => {
            run("window", { s, typed });
            readWindow();
          }}
          widest={() => view.spans(clock.now())[1]}
        />
      </div>
    {/if}
    {#if says.scale}{@render choice(
        y ? "yScale" : "xScale",
        [
          ["log", "Log"],
          ["linear", "Linear"],
        ],
        log ? "log" : "linear",
        says.scale,
      )}{/if}
    <div
      class="axis-row"
      role="group"
      aria-label={y ? "Y cursors" : "X cursors"}
    >
      <span>Cursors</span>
      {#if y}
        <!-- This axis's Y cursors, which a pull up off the x axis also draws out. -->
        {@render tool("addYCursors", y.keys[0])}
        {@render tool("clearYCursors", { key: y.keys[0] })}
      {:else}
        {#each ["addXCursors", "zoomToCursors", "clearXCursors"] as const as id}{@render tool(
            id,
          )}{/each}
      {/if}
    </div>
    {#if !y && plot.items.length}
      <div class="axis-row" role="group" aria-label="Peaks">
        <span>Peaks</span>
        {#each PEAKS as id}{@render tool(id)}{/each}
      </div>
    {/if}
    {#if y || drawn !== "time"}
      <!-- How the axis writes its numbers, its ticks, tags and readout alike, and is labelled: first a sample of it, with
           − and + that step its digits through `steps`, fewest first, stopping at either end. -->
      {@const set = axisFormat(y ? plot.yFormat?.[y.keys[0]] : plot.xFormat)}
      {@const write = y
        ? host.pv(plot.id)?.yValueText(y.keys[0])
        : host.pv(plot.id)?.fText()}
      {@const digits = y ? "yDigits" : "xDigits"}
      {@const steps = [null, ...DIGITS]}
      {@const step = steps.indexOf(set.digits)}
      <div class="axis-sep"></div>
      <div class="axis-sample" role="group" aria-label="Digits">
        <output aria-label="Sample value"
          >{write && sample !== null ? write(sample) : "—"}</output
        >
        <span class="axis-step">
          <button
            aria-label="Fewer digits"
            data-command={digits}
            disabled={step <= 0}
            onclick={() => run(digits, { ...how, to: steps[step - 1] })}
            >−</button
          >
          <span>{set.digits === null ? "auto" : `${set.digits} fig`}</span>
          <button
            aria-label="More digits"
            data-command={digits}
            disabled={step >= steps.length - 1}
            onclick={() => run(digits, { ...how, to: steps[step + 1] })}
            >+</button
          >
        </span>
      </div>
      {@render choice(
        y ? "yNotation" : "xNotation",
        [
          ["auto", "Auto"],
          ["plain", "Plain"],
          ["exp", "Exp"],
        ],
        set.notation,
        undefined,
        AXIS_SETTINGS.notation.names,
      )}
      {#if y}
        {@const units = unitChoices(
          open ? host.pv(plot.id)?.axisUnits(y.keys[0]) : "",
        )}
        {#if units.length}
          {@const row = host.commands.row("yUnit", { on: plot.id, how })}
          <div class="axis-row fill" role="group" aria-label={row.label}>
            <span>{row.label}</span>
            <Select.Root
              type="single"
              value={fixed() ? String(set.unit) : "auto"}
              onValueChange={(v) =>
                run("yUnit", { ...how, to: v === "auto" ? null : Number(v) })}
            >
              <Select.Trigger
                size="sm"
                class="axis-unit"
                data-command="yUnit"
                aria-label="Unit: {row.value}">{row.value}</Select.Trigger
              >
              <Select.Content>
                <Select.Item value="auto" label="Auto" />
                {#each units as c}<Select.Item
                    value={String(c.e)}
                    label={c.text}
                  />{/each}
              </Select.Content>
            </Select.Root>
          </div>
        {/if}
        {@render choice(
          "yLabel",
          [
            ["off", "Off"],
            ["units", "Units"],
            ["name", "Name"],
          ],
          set.label,
          undefined,
          AXIS_SETTINGS.label.names,
        )}
      {/if}
    {/if}
    {#if signal}
      <div class="axis-sep"></div>
      <ColorPicker key={signal} ondone={() => (open = false)} />
    {/if}
  </Popover.Content>
</Popover.Root>
