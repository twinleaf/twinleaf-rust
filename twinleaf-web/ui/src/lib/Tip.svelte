<script lang="ts">
  // A button's tooltip: what it does, and its keys when it has any, which
  // show while the hints show (prefs.svelte.ts). Every button the label
  // alone does not explain takes one, so it shows on hover and on keyboard
  // focus alike.
  // Text, inputs, drag handles and other passive things keep the browser's
  // `title`, which stays out of the way while one types or drags.
  //
  // `children(props)` draws the button with the trigger's props. A menu's
  // trigger takes them, and merges them with its own.
  import type { Snippet } from 'svelte';
  import * as Tooltip from '$lib/components/ui/tooltip/index.ts';
  import { tooltipHidden } from './overlay.svelte.ts';
  import { tips } from './Tips.svelte';

  interface Props {
    text: string | undefined;
    keys?: readonly string[];
    children: Snippet<[Record<string, unknown>]>;
  }

  let { text, keys = [], children }: Props = $props();
  const tether = tips(), hidden = tooltipHidden();
</script>

<Tooltip.Trigger {tether} payload={{ text, keys, hidden }}>
  {#snippet child({ props })}{@render children(props)}{/snippet}
</Tooltip.Trigger>
