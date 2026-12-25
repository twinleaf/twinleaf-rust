// The whole page in a unit test: App.svelte in jsdom, over a hub with no
// socket, on a virtual clock its libraries go by too, and what a person does
// to it. jsdom lays nothing out, so every plot is as large as `drawn.ts`
// ROOM, at the page's corner, and every other element small and there. It
// moves no focus and presses no button either, so `click` and `key` do both
// as a browser does; which element a real key or press then reaches is the
// browser tests' (tests/).
import { flushSync, mount, unmount } from "svelte";
import { vi } from "vitest";
import App from "../../src/App.svelte";
import { reply } from "../fixtures/hub.js";
import { feed, stubHub } from "./hub.js";
import * as clock from "../../src/lib/clock.ts";
import { colors } from "../../src/lib/colors.svelte.ts";
import { drawing, ROOM } from "../../src/lib/drawn.ts";
import { Favorites } from "../../src/lib/favorites.svelte.ts";
import { History } from "../../src/lib/history.svelte.ts";
import { Page } from "../../src/lib/page.svelte.ts";
import { PlotHost } from "../../src/lib/plothost.ts";
import { api } from "../../src/lib/protocol.ts";
import { Views } from "../../src/lib/views.ts";
import { Workspace } from "../../src/lib/workspace.svelte.ts";
import type { loadTabs, Tab } from "../../src/lib/tabs.ts";

export const all = (selector: string, of: ParentNode = document) => [
  ...of.querySelectorAll<HTMLElement>(selector),
];
export const one = <E extends HTMLElement = HTMLElement>(
  selector: string,
  of: ParentNode = document,
) => of.querySelector<E>(selector);

let time: ReturnType<typeof clock.virtual>;
/** Lets `n` frames of the page pass, and what each leads to. */
export async function frames(n = 1) {
  for (let i = 0; i < n; i++) {
    time.nextFrame();
    flushSync();
    // What waited on a promise settled runs.
    for (let n = 0; n < 20; n++) await null;
    flushSync();
  }
}

/** Waits until nothing matches `selector`, as what closes fades first, and throws when something still does after 100 frames. */
export async function gone(selector: string) {
  for (let i = 0; one(selector); i++) {
    if (i === 100) throw new Error(`${selector} stays`);
    await frames();
  }
}

/** The page over `tabs`, the first open, or over those a page kept (tabs.ts `loadTabs`), its hub as `stubHub` takes `signals`, `rpcs` and `routes`, fed 20 s of samples. */
export async function whole(
  tabs: Tab[] | ReturnType<typeof loadTabs>,
  signals: string[],
  rpcs: Parameters<typeof stubHub>[1] = [],
  routes = ["/"],
) {
  time = clock.virtual();
  drawing();
  const timers = new Map<number, clock.Cancel>();
  let ids = 1e9;
  const hold = (cancel: clock.Cancel) => {
      timers.set(++ids, cancel);
      return ids;
    },
    release = (id: number) => {
      clock.cancel(timers.get(id));
      return void timers.delete(id);
    };
  vi.stubGlobal(
    "setTimeout",
    (fn: (...args: unknown[]) => void, ms: number, ...args: unknown[]) =>
      hold(clock.after(ms, () => fn(...args))),
  );
  vi.stubGlobal("setInterval", (fn: () => void, ms: number) =>
    hold(clock.every(ms, fn)),
  );
  vi.stubGlobal("requestAnimationFrame", (fn: FrameRequestCallback) =>
    hold(clock.frame(fn)),
  );
  for (const name of ["clearTimeout", "clearInterval", "cancelAnimationFrame"])
    vi.stubGlobal(name, release);
  vi.stubGlobal(
    "PointerEvent",
    class extends MouseEvent {
      pointerType = "mouse";
    },
  );
  vi.stubGlobal(
    "ResizeObserver",
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  );
  // The styles set nothing, but that the plots the maximized ones hide are hidden.
  vi.stubGlobal("getComputedStyle", (el: Element) => ({
    getPropertyValue: () => "black",
    overflowX: "visible",
    overflowY: "visible",
    get visibility() {
      return el.closest(".leaf:not(.max)") && one(".leaf.max")
        ? "hidden"
        : "visible";
    },
  }));
  vi.stubGlobal("matchMedia", () =>
    Object.assign(new EventTarget(), { matches: false }),
  );
  const plotBox = new DOMRect(0, 0, ROOM.width, ROOM.height),
    box = new DOMRect(0, 0, 9, 9);
  vi.spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(
    function (this: Element) {
      return this.matches(".plot-card, .plot-body") ? plotBox : box;
    },
  );
  Object.assign(Element.prototype, {
    getClientRects: () => [box],
    checkVisibility: () => true,
    getAnimations: () => [],
    hasPointerCapture: () => false,
    setPointerCapture() {},
    releasePointerCapture() {},
    scrollIntoView() {},
  });
  Object.assign(document, { elementsFromPoint: () => [] });
  const copied: unknown[] = [],
    copy = async (what: unknown) => void copied.push(what);
  Object.assign(navigator, { clipboard: { writeText: copy, write: copy } });
  vi.spyOn(api, "window").mockImplementation(() => new Promise(() => {}));
  const rows = vi
    .spyOn(api, "rows")
    .mockImplementation(async () =>
      reply("rows-past-limit", { count: 0, oldest: null }),
    );
  localStorage.clear();
  const hub = stubHub(signals, rpcs, routes),
    ws = new Workspace(
      Array.isArray(tabs) ? { tabs, activeId: tabs[0].id } : tabs,
    ),
    history = new History(ws, new Favorites(null)),
    views = new Views(hub);
  const plots = new PlotHost({ hub, ws, history, views, colors }),
    page = new Page({ hub, ws, history, views, plots });
  const app = mount(App, {
    target: document.body,
    context: new Map([["page", page]]),
  });
  feed(hub);
  await frames(6);
  return {
    time,
    hub,
    ws,
    history,
    views,
    plots,
    page,
    rows,
    /** What was put on the clipboard, in order. */
    copied,
    selection: page.selection,
    leaf: (id: string) => one(`.leaf[data-plot="${id}"]`)!,
    /** Takes the page down, the clock going on. */
    close: () => unmount(app),
    end() {
      if (one("main, .leaf")) void unmount(app);
      time.end();
      vi.unstubAllGlobals();
      vi.restoreAllMocks();
    },
  };
}
export type Whole = Awaited<ReturnType<typeof whole>>;

/** What takes focus. */
const FOCUSABLE =
  "input, textarea, select, button:not([disabled]), a[href], [tabindex], [contenteditable]";
/** Takes focus from what has it. */
export function blur() {
  if (document.activeElement instanceof HTMLElement)
    document.activeElement.blur();
}
/** Clicks `el`, `times` over, at (x, y) with `mods`: the press gives focus to what takes it, or to nothing, unless the page keeps it from doing so. */
export async function click(
  el: Element,
  { times = 1, ...mods }: MouseEventInit & { times?: number } = {},
) {
  for (let detail = 1; detail <= times; detail++) {
    const at = { bubbles: true, cancelable: true, detail, ...mods },
      tell = (type: string) =>
        el.dispatchEvent(
          new (type.startsWith("pointer") ? PointerEvent : MouseEvent)(
            type,
            at,
          ),
        );
    tell("pointerdown");
    if (tell("mousedown"))
      (el.closest<HTMLElement>(FOCUSABLE) ?? { focus: blur }).focus();
    if (mods.button === 2) tell("contextmenu");
    tell("pointerup");
    tell("mouseup");
    if (mods.button !== 2) tell("click");
  }
  if (times === 2)
    el.dispatchEvent(
      new MouseEvent("dblclick", { bubbles: true, cancelable: true, ...mods }),
    );
  await frames(2);
}
/** Clicks `el` with the right button, or asks for its menu by `keys`, with no press. */
export const menuOf = (
  el: Element,
  { keys = false, ...at }: MouseEventInit & { keys?: boolean } = {},
) => {
  keys &&
    el.dispatchEvent(
      new MouseEvent("contextmenu", { bubbles: true, cancelable: true, ...at }),
    );
  return click(el, { button: 2, times: keys ? 0 : 1, ...at });
};

/** Presses the last key `name` names, those before it held, as 'Control+z', where focus is, and lets go of it. Enter and Space press the button focus is on, a letter goes into the field it is in and Backspace takes one out, unless the page takes them. */
export function strike(name: string) {
  const parts = name.length > 1 ? name.split("+") : [name],
    last = parts.at(-1)!,
    held = parts.slice(0, -1);
  const init = {
    key: last === "Space" ? " " : last,
    bubbles: true,
    cancelable: true,
    ctrlKey: held.includes("Control"),
    shiftKey: held.includes("Shift"),
  };
  const at = document.activeElement ?? document.body,
    kept = at.dispatchEvent(new KeyboardEvent("keydown", init)),
    button = at instanceof HTMLButtonElement;
  if (kept && button && last === "Enter") at.click();
  if (
    kept &&
    at instanceof HTMLInputElement &&
    !init.ctrlKey &&
    (last.length === 1 || last === "Backspace")
  )
    type(at, last === "Backspace" ? at.value.slice(0, -1) : at.value + last);
  if (
    at.dispatchEvent(new KeyboardEvent("keyup", init)) &&
    kept &&
    button &&
    last === "Space"
  )
    at.click();
}
/** Puts `text` in field `el`, as typing it does. */
export function type(el: HTMLInputElement, text: string) {
  el.value = text;
  el.dispatchEvent(new InputEvent("input", { bubbles: true }));
}
/** `strike`s, and lets the page draw what the key did. */
export const key = (name: string) => {
  strike(name);
  return frames(2);
};
