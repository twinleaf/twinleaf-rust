<script lang="ts">
  // One popup layer open at a time (overlay.svelte.ts).
  import { Select as SelectPrimitive } from "bits-ui";
  import { overlayRoot } from "$lib/overlay.svelte.ts";

  let {
    open = $bindable(false),
    value = $bindable(),
    ...restProps
  }: SelectPrimitive.RootProps = $props();
  const shown = overlayRoot(() => (open = false));
  $effect(() => shown(open));
</script>

<SelectPrimitive.Root bind:open bind:value={value as never} {...restProps} />
