<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { Popover as PopoverPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let { open = $bindable(false), ...restProps }: PopoverPrimitive.RootProps =
    $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<PopoverPrimitive.Root bind:open {...restProps} />
