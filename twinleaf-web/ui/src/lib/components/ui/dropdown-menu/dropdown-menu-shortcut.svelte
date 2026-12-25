<script lang="ts">
  // A hint: it shows only while the hints show (prefs.svelte.ts), so a menu
  // without them fits its labels, and its row's value takes its place.
  import { cn } from "$lib/utils.ts";
  import type { HTMLAttributes } from "svelte/elements";
  import type { WithElementRef } from "$lib/utils.ts";
  let {
    ref = $bindable(null),
    class: className,
    children,
    ...restProps
  }: WithElementRef<HTMLAttributes<HTMLSpanElement>> = $props();
</script>

<span
  bind:this={ref}
  data-slot="dropdown-menu-shortcut"
  data-hint
  class={cn(
    "text-muted-foreground group-focus/dropdown-menu-item:text-accent-foreground ml-auto pl-6 text-xs",
    className,
  )}
  {...restProps}
>
  {@render children?.()}
</span>
