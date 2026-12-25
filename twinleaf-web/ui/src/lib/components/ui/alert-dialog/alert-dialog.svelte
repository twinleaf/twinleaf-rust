<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { AlertDialog as AlertDialogPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let {
    open = $bindable(false),
    ...restProps
  }: AlertDialogPrimitive.RootProps = $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<AlertDialogPrimitive.Root bind:open {...restProps} />
