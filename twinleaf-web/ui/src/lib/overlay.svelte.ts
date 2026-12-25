// The page's one popup layer: a menu, a dropdown, a popover, a list or a
// dialog, with what opens from inside it, as a submenu or a list in a
// popover does. Every one of them opens through here, as the components/ui
// roots do: one opening closes every other open layer it was not opened
// from, so at most one shows at a time, however it opened, by a press, the
// keys or the page. While one is open, the only tooltips that show are those
// of controls inside it.
//
// A layer closed by a press outside it, or by another opening, leaves focus
// where that press or the other layer put it, rather than handing it back
// to its own trigger, so a press on another menu's button opens that menu at
// once. A layer that opened in another's place hands focus back, as it
// closes, to what had it before that one opened, as the one it replaced
// would have: the plot or button the keys or the pointer were on, not a
// menu item gone with its menu.
//
// Which layer a layer was opened from is Svelte's context: a root reads the
// layer whose content it is inside, which the content says for what it holds.

import { getContext, onDestroy, setContext, untrack } from "svelte";
import * as clock from "./clock.ts";

const ROOT = Symbol("overlay root");
const INSIDE = Symbol("overlay inside");
/** The parts of a layer's content that take Escape before it closes (`escapeFirst`), oldest first. */
const ESCAPE = Symbol("overlay escape");
/** What a layer's content is, on the page. */
const CONTENT = "[data-slot$=-content]";

/** The element focused last outside every layer. */
let outside: HTMLElement | null = null;
if (typeof document !== "undefined")
  document.addEventListener(
    "focusin",
    (e) =>
      e.target instanceof Element &&
      !e.target.closest(CONTENT) &&
      (outside = e.target as HTMLElement),
    true,
  );

export interface Layer {
  /** The layer it was opened from, or null for the page. */
  parent: Layer | null;
  close: () => void;
  /** Whether it leaves focus where it is as it closes. */
  keepFocus: boolean;
  /** For a layer that opened in others' place, where it hands focus back. */
  returnTo: HTMLElement | null;
}

/** Whether layer `layer` is `outer` or was opened from inside it. */
function within(layer: Layer, outer: Layer) {
  for (let l: Layer | null = layer; l; l = l.parent)
    if (l === outer) return true;
  return false;
}

/**
 * The layers open. They are a chain, each opened from the one before it.
 */
export class Layers {
  shown = $state.raw<Layer[]>([]);

  /**
   * Notes that `layer` is open: every other open layer it was not opened
   * from closes first, and it hands focus back, as it closes, to `before`,
   * what had focus outside every layer before they opened.
   */
  raise(layer: Layer, before: HTMLElement | null = null) {
    if (this.shown.includes(layer)) return;
    for (const other of this.shown) {
      if (within(layer, other)) continue;
      other.keepFocus = true;
      other.close();
      layer.returnTo = other.returnTo ?? before;
    }
    this.shown = [...this.shown.filter((l) => within(layer, l)), layer];
  }

  /** Notes that `layer` has closed, and with it what was opened from inside it. */
  drop(layer: Layer) {
    if (this.shown.some((l) => within(l, layer)))
      this.shown = this.shown.filter((l) => !within(l, layer));
  }

  /** Whether a tooltip inside layer `inside`, or on the page with null, is hidden now: some layer is open, and it is not the innermost. */
  hides(inside: Layer | null) {
    return this.shown.length > 0 && this.shown.at(-1) !== inside;
  }
}

/** The page's layers. */
const layers = new Layers();

/** The menus' elements on the page, each given by its content as it mounts. */
const menus = new Set<HTMLElement>();
/** How long a menu's copy stays if its fade never ends, in ms. */
const FADE_MS = 400;
/**
 * A press on `target`, seen before anything it does: this module listens
 * for presses from when it loads, ahead of the page. A menu shows what its
 * commands act on, live, while it is open; the press that closes it can
 * change that, and the menu would show the new words as it fades. So each
 * menu the press is outside of is hidden, and a copy of it as it reads now
 * fades in its place. The menu itself is untouched, and shows again where
 * the press did not end it: opened again before it has gone; left open by
 * a right-click on what it is the menu of, which moves it there; or left
 * open by any other press, once the copy has faded.
 */
function freezeMenus(target: Element) {
  // A press in a menu or a submenu is no press outside.
  if (
    target.closest?.(
      "[data-slot$=-menu-content], [data-slot$=-menu-sub-content]",
    )
  )
    return;
  for (const el of menus) {
    if (!el.isConnected) menus.delete(el);
    else if (el.dataset.state === "open" && el.dataset.frozen === undefined)
      fadeCopy(el);
  }
}
if (typeof window !== "undefined") {
  window.addEventListener(
    "pointerdown",
    (e) => e.target instanceof Element && freezeMenus(e.target),
    true,
  );
  // A right-click opens a menu, or moves the open menu of what it is on,
  // which closes nothing: a frame on, a menu still open is where it opens,
  // and shows there.
  window.addEventListener(
    "contextmenu",
    () =>
      frozen.size &&
      clock.frame(() => [...frozen.values()].forEach((opened) => opened())),
    true,
  );
}

/** The menus hidden behind a fading copy, each with what shows it again if the press that hid it left it open. */
const frozen = new Map<HTMLElement, () => void>();

function fadeCopy(el: HTMLElement) {
  const copy = el.cloneNode(true) as HTMLElement;
  copy.removeAttribute("id");
  copy.inert = true;
  Object.assign(copy.style, {
    position: "absolute",
    top: "0",
    left: "0",
    width: `${el.offsetWidth}px`,
    pointerEvents: "none",
  });
  copy.dataset.state = "closed";
  // Hidden by an attribute of its own (plot.css): the menu's style is its library's to write.
  el.dataset.frozen = "";
  el.after(copy);
  let closed = false;
  /** Shows the menu again, its copy gone. */
  const show = () => {
    watch.disconnect();
    clock.cancel(timer);
    copy.remove();
    frozen.delete(el);
    delete el.dataset.frozen;
  };
  /** Whether the press left the menu open: it has not closed since. */
  const stayed = () => !closed && el.dataset.state === "open";
  // A menu that closes stays hidden until it has left the page, or opens again before then.
  const watch = new MutationObserver(() => {
    const again = closed && el.dataset.state === "open";
    if (el.dataset.state === "closed") closed = true;
    if (!el.isConnected || again) show();
  });
  watch.observe(el, { attributes: true, attributeFilter: ["data-state"] });
  watch.observe(el.parentNode!, { childList: true });
  // The copy goes when its fade ends, and a menu the press left open shows again.
  const faded = () => (stayed() ? show() : copy.remove());
  copy.addEventListener("animationend", faded, { once: true });
  const timer = clock.after(FADE_MS, faded);
  frozen.set(el, () => (stayed() || !el.isConnected) && show());
}

/**
 * Makes the calling root component a layer, `close()` closing it, and
 * returns `shown(open)`, which it calls with whether it is open.
 */
export function overlayRoot(close: () => void) {
  const layer: Layer = {
    parent: getContext<Layer | null | undefined>(INSIDE) ?? null,
    close,
    keepFocus: false,
    returnTo: null,
  };
  setContext(ROOT, layer);
  onDestroy(() => untrack(() => layers.drop(layer)));
  return (open: boolean) =>
    untrack(() => (open ? layers.raise(layer, outside) : layers.drop(layer)));
}

/**
 * Marks the calling content component as its root's layer, for what opens
 * inside it. A menu's or a popover's content calls `outside()` as a press
 * outside closes it; and every content but a list's, which never takes
 * focus, calls `closing(e)` from its close autofocus, which keeps focus
 * where that press or another layer put it, or hands it to where a layer
 * that opened in another's place gives it back.
 */
export function overlayContent() {
  const layer = getContext<Layer | undefined>(ROOT) ?? null;
  setContext(INSIDE, layer);
  const firsts: (() => boolean)[] = [];
  setContext(ESCAPE, firsts);
  return {
    outside() {
      if (layer) layer.keepFocus = true;
    },
    /** A popover's content calls it with Escape's event: the part inside it that takes Escape first (`escapeFirst`), the newest, takes it, and the layer stays open. */
    escape(e: Event) {
      if (firsts.at(-1)?.()) e.preventDefault();
    },
    /** A menu's content gives its element, for `freezeMenus`. */
    element(el: HTMLElement) {
      menus.add(el);
      return () => menus.delete(el);
    },
    closing(e: Event) {
      if (!layer) return;
      const to = layer.returnTo;
      if (layer.keepFocus || to?.isConnected) e.preventDefault();
      if (!layer.keepFocus && to?.isConnected)
        to.focus({ preventScroll: true });
      layer.keepFocus = false;
      layer.returnTo = null;
    },
  };
}

/**
 * Makes the calling component, inside a popover's content, a part that
 * takes Escape before the popover closes, as a question it asks goes
 * first: `take()` answers whether it took the key. A part that answers
 * false, or one outside any popover, leaves Escape to the popover.
 */
export function escapeFirst(take: () => boolean) {
  const firsts = getContext<(() => boolean)[] | undefined>(ESCAPE);
  if (!firsts) return;
  firsts.push(take);
  onDestroy(() => firsts.splice(firsts.indexOf(take), 1));
}

/** For a tooltip: a function that says whether an open layer it is not inside hides it now. */
export function tooltipHidden() {
  const inside = getContext<Layer | null | undefined>(INSIDE) ?? null;
  return () => layers.hides(inside);
}
