<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { DropdownMenu as DropdownMenuPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let {
    open = $bindable(false),
    ...restProps
  }: DropdownMenuPrimitive.RootProps = $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<DropdownMenuPrimitive.Root bind:open {...restProps} />
