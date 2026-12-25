<script lang="ts">
  import { cn } from "$lib/utils.ts";
  import type { HTMLAttributes } from "svelte/elements";
  import type { WithElementRef } from "$lib/utils.ts";
  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  }: WithElementRef<HTMLAttributes<HTMLDivElement>> = $props();
</script>

<div
  bind:this={ref}
  data-slot="alert-dialog-footer"
  class={cn("flex justify-end gap-2 pt-1", className)}
  {...restProps}
>
  {@render children?.()}
</div>
