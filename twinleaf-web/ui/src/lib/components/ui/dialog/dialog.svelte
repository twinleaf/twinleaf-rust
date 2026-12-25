<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { Dialog as DialogPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let { open = $bindable(false), ...restProps }: DialogPrimitive.RootProps =
    $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<DialogPrimitive.Root bind:open {...restProps} />
