<script lang="ts">
  // A plot's kind and layout: two independent choices, so two small
  // dropdowns whose triggers show the chosen one's icon, named in their
  // tooltips. Each item pairs its icon with its name, which teaches the icons. Layout applies to
  // spectra too: one shared axis, one axis with a y range per signal, or a
  // lane per signal.
  //
  // As in a menu bar, ← → move from one open dropdown to the other.
  import { getContext, onDestroy, tick } from "svelte";
  import { claim } from "./keyrouter.ts";
  import * as clock from "./clock.ts";
  import * as Select from "$lib/components/ui/select/index.ts";
  import RiTime from "@lucide/svelte/icons/chart-line";
  import RiSpectrum from "@lucide/svelte/icons/audio-lines";
  import RiOverlay from "@lucide/svelte/icons/layers";
  import RiIndependent from "@lucide/svelte/icons/unfold-vertical";
  import RiStacked from "@lucide/svelte/icons/rows-3";
  import Tip from "./Tip.svelte";
  import RiCapture from "@lucide/svelte/icons/camera";
  import { KINDS, MODES, kindsFor } from "./constants.ts";
  import { commandOf } from "./commands.ts";
  import type { commands as plotCommands, How } from "./commands.ts";
  import type { Kind, Mode } from "./constants.ts";
  import type { Plot } from "./tabs.ts";

  /** A choice runs the plot's Kind or Layout command (commands.ts), made on this plot. */
  interface Props {
    plot: Pick<Plot, "id" | "kind" | "mode">;
    /** Whether the kind dropdown is open, which the parent's K key opens. */
    open?: boolean;
    /** Hears both dropdowns, so the parent can take focus back once neither is open. */
    onOpenChange?: (open: boolean) => void;
  }

  let { plot, open = $bindable(false), onOpenChange }: Props = $props();
  const commands = getContext<ReturnType<typeof plotCommands>>("commands");
  /** Runs command `id`, made on this plot from its dropdown, with the value chosen. */
  const choose = (id: "setKind" | "setLayout") => (to: string) =>
    commands.run(id, {
      on: plot.id,
      from: "button",
      how: { to } as How<typeof id>,
    });

  const ICONS = {
    time: RiTime,
    spectrum: RiSpectrum,
    capture: RiCapture,
    overlay: RiOverlay,
    independent: RiIndependent,
    stacked: RiStacked,
  };
  const nameOf = (
    list: readonly (readonly [string, string])[],
    value: string,
  ) => list.find(([v]) => v === value)?.[1] ?? value;
  let layoutOpen = $state(false);
  let kindTrigger = $state<HTMLButtonElement | null>(null);
  let layoutTrigger = $state<HTMLButtonElement | null>(null);
  // An open dropdown takes the keys on its trigger, however it opened: by
  // click, by K, or from the other one.
  $effect(() => {
    if (open) kindTrigger?.focus();
  });
  $effect(() => {
    if (layoutOpen) layoutTrigger?.focus();
  });

  // ← → on the trigger of the open dropdown move to the other one (keymap.ts, place 'kind').
  onDestroy(
    claim("kind", {
      when: (e, at) =>
        (open && !!kindTrigger?.contains(at as Node | null)) ||
        (layoutOpen && !!layoutTrigger?.contains(at as Node | null)),
      on: {
        across() {
          const toLayout = open;
          open = false;
          layoutOpen = false;
          tick().then(() => (toLayout ? (layoutOpen = true) : (open = true)));
        },
      },
    }),
  );
  // Heard once the move between dropdowns is done, so a move is not a close.
  const changed = () =>
    clock.after(0, () => onOpenChange?.(open || layoutOpen));
</script>

{#snippet items(list: readonly (readonly [Kind | Mode, string])[])}
  {#each list as [value, name]}
    {@const Icon = ICONS[value]}
    <Select.Item {value} label={name}
      ><Icon class="text-muted-foreground" />{name}</Select.Item
    >
  {/each}
{/snippet}

<Select.Root
  type="single"
  value={plot.kind}
  onValueChange={choose("setKind")}
  bind:open
  onOpenChange={changed}
>
  <Tip text="Kind: {nameOf(KINDS, plot.kind)}" keys={commandOf("kind").show}>
    {#snippet children(tip)}
      {@const Icon = ICONS[plot.kind]}
      <Select.Trigger
        {...tip}
        bind:ref={kindTrigger}
        size="sm"
        class="kind-select"
        tabindex={-1}
        data-command="setKind"
        aria-label="Plot kind: {nameOf(KINDS, plot.kind)}"
      >
        <Icon />
      </Select.Trigger>
    {/snippet}
  </Tip>
  <!-- The kinds the plot may be: a plot of captures stays one (constants.ts `kindsFor`). -->
  <Select.Content>{@render items(kindsFor(plot.kind))}</Select.Content>
</Select.Root>
<Select.Root
  type="single"
  value={plot.mode}
  onValueChange={choose("setLayout")}
  bind:open={layoutOpen}
  onOpenChange={changed}
>
  <Tip text="Layout: {nameOf(MODES, plot.mode)}">
    {#snippet children(tip)}
      {@const Icon = ICONS[plot.mode]}
      <Select.Trigger
        {...tip}
        bind:ref={layoutTrigger}
        size="sm"
        class="kind-select"
        tabindex={-1}
        data-command="setLayout"
        aria-label="Plot layout: {nameOf(MODES, plot.mode)}"
      >
        <Icon />
      </Select.Trigger>
    {/snippet}
  </Tip>
  <Select.Content>{@render items(MODES)}</Select.Content>
</Select.Root>
