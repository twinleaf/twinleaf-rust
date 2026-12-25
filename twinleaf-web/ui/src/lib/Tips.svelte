<script module lang="ts">
  import { getContext, setContext, type Snippet } from "svelte";
  import { Tooltip as Kit, type TooltipTether } from "bits-ui";

  /** What a button's tooltip says (Tip.svelte), and whether a popup layer hides it now. */
  interface Said {
    text?: string;
    keys: readonly string[];
    detail?: Snippet;
    side: "top" | "left";
    hidden: () => boolean;
  }
  const TIPS = Symbol("tooltips");
  /** What ties a button to the tooltip of the `Tips` around it. */
  export const tips = () => getContext<TooltipTether<Said>>(TIPS);
</script>

<script lang="ts">
  // The one tooltip of the buttons inside it. It opens at the button the
  // pointer rests on or the keys focus, and moves from one to the next. None
  // shows over a popup layer its button is not inside (overlay.svelte.ts),
  // or once its button has gone.
  import * as Tooltip from "$lib/components/ui/tooltip/index.ts";

  let { delay = 300, children }: { delay?: number; children: Snippet } =
    $props();
  const tether = setContext(TIPS, Kit.createTether<Said>());
  let open = $state(false);
  /** Whether the button it is at may show it. */
  const may = () =>
    (tether.state.registry.activePayload as Said | null)?.hidden() === false;
  $effect(() => {
    if (open && !may()) open = false;
  });
</script>

<Tooltip.Provider delayDuration={delay} ignoreNonKeyboardFocus>
  {@render children()}
  <Tooltip.Root {tether} bind:open={() => open, (v) => (open = v && may())}>
    {#snippet children({ payload })}
      <Tooltip.Content side={payload?.side}>
        {#if payload?.detail}{@render payload.detail()}{:else}{payload?.text}{/if}{#each payload?.keys ?? [] as key}<kbd
            data-slot="kbd"
            data-hint>{key}</kbd
          >{/each}
      </Tooltip.Content>
    {/snippet}
  </Tooltip.Root>
</Tooltip.Provider>
