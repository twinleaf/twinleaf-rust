<script lang="ts">
  import * as Dialog from "$lib/components/ui/dialog/index.ts";
  import { cn } from "$lib/utils.ts";
  import Command from "./command.svelte";
  import type { ComponentProps } from "svelte";
  import type { Snippet } from "svelte";
  import type { Command as CommandPrimitive } from "bits-ui";
  import type { WithoutChildrenOrChild } from "$lib/utils.ts";
  import type { Dialog as DialogPrimitive } from "bits-ui";
  let {
    open = $bindable(false),
    ref = $bindable(null),
    value = $bindable(""),
    title = "Command Palette",
    description = "Search for a command to run...",
    showCloseButton = false,
    portalProps,
    onEscapeKeydown,
    children,
    class: className,
    ...restProps
  }: WithoutChildrenOrChild<DialogPrimitive.RootProps> &
    WithoutChildrenOrChild<CommandPrimitive.RootProps> & {
      title?: string;
      description?: string;
      showCloseButton?: boolean;
      portalProps?: WithoutChildrenOrChild<
        ComponentProps<typeof Dialog.Portal>
      >;
      onEscapeKeydown?: DialogPrimitive.ContentProps["onEscapeKeydown"];
      children?: Snippet;
    } = $props();
</script>

<Dialog.Root bind:open {...restProps}>
  <Dialog.Header class="sr-only">
    <Dialog.Title>{title}</Dialog.Title>
    <Dialog.Description>{description}</Dialog.Description>
  </Dialog.Header>
  <Dialog.Content
    class={cn(
      "rounded-xl! top-1/3 translate-y-0 overflow-hidden p-0",
      className,
    )}
    {showCloseButton}
    {portalProps}
    {onEscapeKeydown}
  >
    <Command {...restProps} bind:value bind:ref {children} />
  </Dialog.Content>
</Dialog.Root>
