<script lang="ts">
  import { cn } from "$lib/utils.ts";
  import type { HTMLAttributes } from "svelte/elements";
  import type { WithElementRef } from "$lib/utils.ts";
  let {
    ref = $bindable(null),
    class: className,
    inset,
    children,
    ...restProps
  }: WithElementRef<HTMLAttributes<HTMLDivElement>> & {
    inset?: boolean;
  } = $props();
</script>

<div
  bind:this={ref}
  data-slot="dropdown-menu-label"
  data-inset={inset}
  class={cn(
    "text-muted-foreground pt-1.5 pb-0.5 pr-2 pl-6 text-[11px] font-medium data-inset:pl-7",
    className,
  )}
  {...restProps}
>
  {@render children?.()}
</div>
