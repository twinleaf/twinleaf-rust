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
  data-slot="alert-dialog-header"
  class={cn("grid gap-1 text-left", className)}
  {...restProps}
>
  {@render children?.()}
</div>
