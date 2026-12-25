<script lang="ts">
  // The page's notices (toast.svelte.ts), at the foot of the page above the
  // status bar, in the page's theme.
  import { Toaster } from "$lib/components/ui/sonner/index.ts";
</script>

<Toaster position="bottom-center" offset={36} />
