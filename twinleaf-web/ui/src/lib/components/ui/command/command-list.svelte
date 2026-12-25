<script lang="ts">
  import { Command as CommandPrimitive } from "bits-ui";
  import { cn } from "$lib/utils.ts";

  let {
    ref = $bindable(null),
    class: className,
    ...restProps
  }: CommandPrimitive.ListProps = $props();
</script>

<CommandPrimitive.List
  bind:ref
  data-slot="command-list"
  class={cn(
    "no-scrollbar max-h-[min(18rem,calc(66dvh_-_5rem))] scroll-py-1 outline-none overflow-x-hidden overflow-y-auto",
    className,
  )}
  {...restProps}
/>
