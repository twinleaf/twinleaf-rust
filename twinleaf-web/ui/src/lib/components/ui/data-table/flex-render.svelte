<script
	lang="ts"
	generics="TContext extends object"
>
	import type { ColumnDefTemplate } from "@tanstack/table-core";
	import type { Attachment } from "svelte/attachments";
	import { RenderComponentConfig, RenderSnippetConfig } from "./render-helpers.ts";
	let {
		content,
		context,
		attach,
	}: {
		content?: ColumnDefTemplate<TContext>;
		context: TContext;
		attach?: Attachment;
	} = $props();
</script>

{#if typeof content === "string"}
	{content}
{:else if content instanceof Function}
	<!-- It's unlikely that a CellContext will be passed to a Header -->
	<!-- eslint-disable-next-line @typescript-eslint/no-explicit-any -->
	{@const result = content(context)}
	{#if result instanceof RenderComponentConfig}
		{@const { component: Component, props } = result}
		<Component {...props} {attach} />
	{:else if result instanceof RenderSnippetConfig}
		{@const { snippet, params } = result}
		{@render snippet({ ...params, attach })}
	{:else}
		{result}
	{/if}
{/if}