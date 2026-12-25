// A component of the page by itself, for its unit test: mounted in jsdom
// over a real Page and a Hub with no socket, inside what App.svelte gives
// every component.
import {
  createRawSnippet,
  flushSync,
  getAllContexts,
  mount,
  unmount,
} from "svelte";
import { message } from "../../tests/fixtures/hub.js";
import Tips from "./Tips.svelte";
import * as clock from "./clock.ts";
import { Colors } from "./colors.svelte.ts";
import { Favorites } from "./favorites.svelte.ts";
import { History } from "./history.svelte.ts";
import { Hub } from "./hub.svelte.ts";
import { Page } from "./page.svelte.ts";
import { PlotHost } from "./plothost.ts";
import { makeTab } from "./tabs.ts";
import { Views } from "./views.ts";
import { Workspace } from "./workspace.svelte.ts";
import type { Component } from "svelte";

/** What takes away the page `alone` made last, each part of it. */
let ends: (() => void)[] = [];
/** Takes away the page `alone` made last. */
export const gone = () => ends.splice(0).forEach((end) => end());

/** An empty page on a virtual clock, in place of the last. `show(component, props)` mounts one of its components, and returns the element that holds it. */
export function alone() {
  gone();
  const time = clock.virtual(),
    hub = new Hub(),
    tab = makeTab("A");
  hub.text(message("hub", { seq: 0 }));
  const ws = new Workspace({ tabs: [tab], activeId: tab.id }),
    history = new History(ws, new Favorites(null)),
    views = new Views(hub);
  const plots = new PlotHost({
    hub,
    ws,
    history,
    views,
    colors: new Colors(null),
  });
  const page = new Page({
    hub,
    ws,
    history,
    views,
    plots,
    storage: { getItem: () => null, setItem() {} },
  });
  ends = [page.start(), () => time.end()];
  // jsdom lays nothing out: nothing in it is resized, scrolls into view or takes the pointer.
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  function show<Props extends Record<string, unknown>>(
    component: Component<Props, object, string>,
    props: Props,
  ) {
    const target = document.body.appendChild(document.createElement("div"));
    const children = createRawSnippet(() => ({
      render: () => "<div></div>",
      setup(el) {
        const made = mount(component, {
          target: el,
          props,
          context: getAllContexts(),
        });
        return () => void unmount(made);
      },
    }));
    const context = new Map<string, unknown>(
      Object.entries({
        page,
        history,
        selection: page.selection,
        writes: page.writes,
        commands: plots.commands,
      }),
    );
    const app = mount(Tips, { target, props: { delay: 0, children }, context });
    ends.unshift(() => {
      void unmount(app);
      return target.remove();
    });
    flushSync();
    return target;
  }
  return { time, hub, page, show };
}

/** Lets what was asked for with no time to wait for come, and draws the page. */
export async function settle() {
  for (let i = 0; i < 12; i++) await Promise.resolve();
  flushSync();
}
/** Rests the pointer on `el`, and returns each part of what its tooltip says. */
export async function tipOf(el: Element) {
  el.dispatchEvent(new MouseEvent("pointermove", { bubbles: true }));
  await settle();
  return [
    ...document.querySelectorAll("[data-slot=tooltip-content] .told > *"),
  ].map(text);
}
/** Presses `el` with the pointer, `mods` held. */
export function press(el: Element, mods: MouseEventInit = {}) {
  for (const type of ["pointerdown", "pointerup", "click"])
    el.dispatchEvent(
      new MouseEvent(type, {
        bubbles: true,
        cancelable: true,
        detail: 1,
        ...mods,
      }),
    );
  flushSync();
}
/** What `el` says, runs of spaces as one. */
export const text = (el: Element | null | undefined) =>
  (el?.textContent ?? "").replace(/\s+/g, " ").trim();
