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
    variant = "outline",
    size = "sm",
    ...restProps
  }: AlertDialogPrimitive.CancelProps & {
    variant?: ButtonVariant;
    size?: ButtonSize;
  } = $props();
</script>

<AlertDialogPrimitive.Cancel
  bind:ref
  data-slot="alert-dialog-cancel"
  class={cn(buttonVariants({ variant, size }), "", className)}
  {...restProps}
/>
