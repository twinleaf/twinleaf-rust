<script lang="ts">
  import type { Component } from "svelte";
  import { Button, type ButtonProps } from "$lib/components/ui/button/index.ts";
  import Tip from "./Tip.svelte";

  /** Anything more is the button's own. */
  interface Props extends Omit<ButtonProps, "children"> {
    icon: Component;
    label: string;
    keys?: readonly string[];
  }

  /** An icon button whose label shows as a tooltip, with its `keys`, and names it for screen readers. */
  let {
    icon: Icon,
    label,
    keys = [],
    onclick,
    onpointerdown,
    variant = "ghost",
    size = "icon-xs",
    class: className = "",
    ...rest
  }: Props = $props();
</script>

<Tip text={label} {keys}>
  {#snippet children(props)}
    <Button
      {...props}
      {...rest}
      {variant}
      {size}
      class={className}
      aria-label={label}
      {onclick}
      {onpointerdown}
    >
      <Icon />
    </Button>
  {/snippet}
</Tip>
