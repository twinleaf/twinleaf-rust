<script lang="ts">
	// No tooltip shows over a popup layer it is not inside (overlay.svelte.ts).
	import { Tooltip as TooltipPrimitive } from "bits-ui";
	import { tooltipHidden } from "$lib/overlay.svelte.ts";

	let { open = $bindable(false), disabled = false, ...restProps }: TooltipPrimitive.RootProps = $props();
	const hidden = tooltipHidden();
	$effect(() => {
		if (open && hidden()) open = false;
	});
</script>

<TooltipPrimitive.Root bind:open disabled={disabled || hidden()} {...restProps} />
