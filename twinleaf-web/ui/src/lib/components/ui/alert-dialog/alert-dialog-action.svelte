<script lang="ts">
  import { AlertDialog as AlertDialogPrimitive } from "bits-ui";
  import { buttonVariants } from "$lib/components/ui/button/index.ts";
  import { cn } from "$lib/utils.ts";
  import type {
    ButtonSize,
    ButtonVariant,
  } from "$lib/components/ui/button/index.ts";

  let {
    ref = $bindable(null),
    class: className,
    variant = "default",
    size = "sm",
    ...restProps
  }: AlertDialogPrimitive.ActionProps & {
    variant?: ButtonVariant;
    size?: ButtonSize;
  } = $props();
</script>

<AlertDialogPrimitive.Action
  bind:ref
  data-slot="alert-dialog-action"
  class={cn(buttonVariants({ variant, size }), "", className)}
  {...restProps}
/>
