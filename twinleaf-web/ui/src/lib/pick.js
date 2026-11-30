// How a click picks among the rows of a list, as a sheet picks: the one
// rule of it, which the page's row pick (selection.svelte.js) and the log
// drawer's lines both go by.

/**
 * What a click on row `key` with `mods`' keys makes of a pick, {picked,
 * anchor}: the rows picked, in the order picked, and the row a Shift pick
 * runs from. `order` is every row shown, in the order the list shows them.
 * The click picks the row alone; with Shift, the run to it from the anchor,
 * in the list's order, or the row alone when the anchor is not shown; with
 * Ctrl or ⌘, it adds the row or drops it. A run leaves the anchor where it
 * was, and any other pick moves it to the row.
 */
export function pickBy(order, { picked, anchor }, key, { shiftKey = false, ctrlKey = false, metaKey = false } = {}) {
  if (shiftKey && order.includes(anchor) && order.includes(key)) {
    const [a, b] = [order.indexOf(anchor), order.indexOf(key)].sort((x, y) => x - y);
    return { picked: order.slice(a, b + 1), anchor };
  }
  if (ctrlKey || metaKey) {
    const next = new Set(picked);
    if (!next.delete(key)) next.add(key);
    return { picked: [...next], anchor: key };
  }
  return { picked: [key], anchor: key };
}
