<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { ContextMenu as ContextMenuPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let {
    open = $bindable(false),
    ...restProps
  }: ContextMenuPrimitive.RootProps = $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<ContextMenuPrimitive.Root bind:open {...restProps} />
