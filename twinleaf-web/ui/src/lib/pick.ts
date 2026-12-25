// How a click picks among the rows of a list, as a sheet picks: the one
// rule of it, which the page's row pick (selection.svelte.ts) and the log
// drawer's lines both go by.

/** The keys held on a click or a key that picks. */
export interface Mods {
  shiftKey?: boolean;
  ctrlKey?: boolean;
  metaKey?: boolean;
}

export interface Picked<Key> {
  /** The rows picked, in the order picked. */
  picked: readonly Key[];
  /** The row a Shift pick runs from. */
  anchor: Key | null;
}

/**
 * What a click on row `key` with `mods`' keys makes of a pick. `order` is
 * every row shown, in the order the list shows them.
 * The click picks the row alone; with Shift, the run to it from the anchor,
 * in the list's order, or the row alone when the anchor is not shown; with
 * Ctrl or ⌘, it adds the row or drops it. A run leaves the anchor where it
 * was, and any other pick moves it to the row.
 */
export function pickBy<Key>(
  order: readonly Key[],
  { picked, anchor }: Picked<Key>,
  key: Key,
  { shiftKey = false, ctrlKey = false, metaKey = false }: Mods = {},
): Picked<Key> {
  if (shiftKey && order.includes(anchor!) && order.includes(key)) {
    const [a, b] = [order.indexOf(anchor!), order.indexOf(key)].sort(
      (x, y) => x - y,
    );
    return { picked: order.slice(a, b + 1), anchor };
  }
  if (ctrlKey || metaKey) {
    const next = new Set(picked);
    if (!next.delete(key)) next.add(key);
    return { picked: [...next], anchor: key };
  }
  return { picked: [key], anchor: key };
}
