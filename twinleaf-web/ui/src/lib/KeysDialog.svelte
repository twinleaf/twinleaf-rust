<script lang="ts">
  // Every key and gesture, a section per place, as keymap.ts's sheet lists
  // them: the keys as caps, where a gesture is made beside them, then what
  // it does.
  import * as Dialog from "$lib/components/ui/dialog/index.ts";
  import { sheet } from "./keymap.ts";

  interface Props {
    open?: boolean;
  }

  let { open = $bindable(false) }: Props = $props();

  const sections = sheet();
</script>

<Dialog.Root bind:open>
  <Dialog.Content
    class="max-h-[calc(100dvh-2rem)] overflow-y-auto sm:max-w-4xl"
  >
    <Dialog.Header><Dialog.Title>Keys</Dialog.Title></Dialog.Header>
    <div class="keys">
      {#each sections as section (section.title)}
        <section>
          <h3>{section.title}</h3>
          <dl>
            {#each section.rows as row (row.id)}
              <dt>
                {#each row.show as k}<kbd>{k}</kbd>{/each}{#if row.on}<span
                    class="on">{row.on}</span
                  >{/if}
              </dt>
              <dd>{row.what}</dd>
            {/each}
          </dl>
        </section>
      {/each}
    </div>
  </Dialog.Content>
</Dialog.Root>
