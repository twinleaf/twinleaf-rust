// Who gets a key, wherever focus is on the whole page: the router's order
// (keyrouter.ts ORDER) from every place a key can be pressed, found on the
// page (`places`), so a control added to the page is held to these rules as
// it is.
import { flushSync } from "svelte";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import * as clock from "./clock.ts";
import { COMMANDS } from "./commands.ts";
import { withX } from "./cursors.ts";
import { cursorOf, out } from "./focus.ts";
import { lastKey } from "./keyrouter.ts";
import { presets } from "./layout.ts";
import { makeTab, newPlot } from "./tabs.ts";
import {
  all,
  blur,
  click,
  frames,
  key,
  one,
  strike,
  whole,
} from "../../tests/harness/whole.ts";
import type { Command } from "./commands.ts";
import type { Whole } from "../../tests/harness/whole.ts";

const SIGNALS = ["sine.sine", "aux.triangle", "aux.sawtooth"];
let w: Whole, ids: string[];
beforeAll(async () => {
  const plots = SIGNALS.map((key, i) => ({
    ...newPlot(i === 2 ? "spectrum" : "time", "overlay", [key]),
    legend: true,
  }));
  ids = plots.map((p) => p.id);
  w = await whole(
    [
      makeTab("A", {
        plots: Object.fromEntries(plots.map((p) => [p.id, p])),
        layout: presets.grid(ids),
      }),
      makeTab("B"),
    ],
    SIGNALS,
    [
      { name: "gain", channel: "setting" },
      { name: "enable", channel: "setting", type: "bool" },
      { name: "temp", channel: "report", access: ["read"] },
      { name: "reboot", channel: "action", type: null, access: [] },
    ],
  );
  // Paused, with its cursors and their readout, so there is something for a key to take away.
  w.history.group("Cursors", () => {
    w.views.of(ids[0]).show(10, 20, clock.now());
    return w.ws.setPlot(ids[0], {
      cursors: withX(withX(undefined, "time", "a", 14), "time", "b", 16),
    });
  });
  // A row picked, so the edit bar shows its field.
  await click(one("tr[id^=prop-] td:last-child")!);
  await frames(20);
});
afterAll(() => w.end());

/** What can take focus now. */
const places = () =>
  all(
    "button, input:not([type=file]), select, textarea, a[href], [tabindex]",
  ).filter(
    (el) =>
      !el.matches(":disabled") &&
      !el.closest("[inert], [aria-hidden=true], [data-sonner-toaster]") &&
      getComputedStyle(el).visibility !== "hidden",
  );
const named = (el: Element | null) =>
  el
    ? `${el.tagName.toLowerCase()}.${el.getAttribute("class")?.split(" ")[0]}[${el.ariaLabel ?? el.role ?? el.textContent!.trim().slice(0, 20)}]`
    : "nothing";
/** What a key that is another's changes nothing of: the tabs with their layouts and cursors, the open one, what is selected and maximized, what follows live, and the steps to undo. */
const kept = () => ({
  tabs: w.ws.tabs,
  open: w.ws.activeId,
  plots: [...w.ws.selected],
  rows: [...w.selection.rows],
  max: w.ws.maximized,
  live: ids.map((id) => w.views.of(id).live),
  steps: w.history.undos.length,
});
/** Gives `el` focus by a press, which acts on nothing here, or by the keys. */
function focus(el: HTMLElement, by: "press" | "keys") {
  if (by === "keys") strike("Shift");
  else window.dispatchEvent(new PointerEvent("pointerdown"));
  blur();
  el.focus();
}
/** Runs `fn` on each place that `matches`, the page as `set` makes it each time. */
async function each(
  matches: string,
  set: (el?: HTMLElement) => void,
  fn: (el: HTMLElement) => unknown,
) {
  const found = () => {
    set();
    flushSync();
    return places().filter((el) => el.matches(matches));
  };
  for (const [i, was] of found().entries()) {
    set(was);
    flushSync();
    await fn(was.isConnected ? was : found()[i]);
  }
}
/** `strike`s, and says who took the key: a claimant of the router's by its id, or null for the element or no one. */
const taker = (name: string) => {
  strike(name);
  flushSync();
  return lastKey()!.by;
};
const FIELD = "input:not([type=checkbox]), textarea",
  OPEN = "[data-slot$=-content]:not([data-state=closed])";

it("of a command acts on the plots selected, or with none, a view command’s on every plot and a plot command’s on none (round 2 Selection #3), wherever focus is but among property rows", () => {
  const ran: { id: string; plots: string[] }[] = [],
    cards = all(".plot-card");
  const spies = (COMMANDS as readonly Command[]).map((c) =>
    vi
      .spyOn(c, "run")
      .mockImplementation(
        (ctx) => void ran.push({ id: c.id, plots: ctx.plots.map((t) => t.id) }),
      ),
  );
  for (const c of (COMMANDS as readonly Command[]).filter(
    (c) => c.keys && c.place !== "list" && c.place !== "tabs",
  )) {
    for (const picked of [[], [ids[1]], [ids[1], ids[2]]]) {
      // On nothing, on a plot selected, on one not, on a control of a plot, where the arrows move between the controls, and among property rows, where Ctrl+C copies the rows.
      for (const el of [
        document.body,
        cards[1],
        cards[0],
        one("button", cards[0])!,
        one("[role=grid]")!,
      ]) {
        focus(el, "press");
        // The plot clicked last is not one of them, as after a click with Shift takes it out.
        w.selection.only(picked, ids[0]);
        ran.length = 0;
        strike(
          (c.ctrl ? "Control+" : "") +
            (c.shift ? "Shift+" : "") +
            (c.keys![0] === " " ? "Space" : c.keys![0]),
        );
        const aimed = picked.length || c.scope !== "view" ? picked : ids,
          plots = aimed.filter(
            (id) => !c.kinds || c.kinds.includes(w.ws.plots[id].kind),
          );
        const idle = el.matches("[role=grid]")
          ? !c.place || c.id === "copyData"
          : el.matches("button") && c.keys![0].startsWith("Arrow");
        expect(
          ran,
          `${c.id} by its key on ${named(el)}, ${picked.length} selected`,
        ).toEqual(
          idle || (!plots.length && !c.empty)
            ? []
            : [{ id: c.id, plots: c.scope === "page" ? [] : plots }],
        );
      }
    }
  }
  spies.forEach((spy) => spy.mockRestore());
});

it("Escape leaves the maximized view, the selection kept, then deselects, then goes out a level, from every place on the page", async () => {
  const met = new Set<string | null>();
  // One plot maximized, and it or a property row picked.
  await each(
    "*",
    (el) => {
      w.ws.maximize([ids[0]]);
      return el && !el.closest(".dock-panel")
        ? w.selection.only([ids[0]])
        : w.selection.pickRows(["settings:gain"]);
    },
    (el) => {
      focus(el, el.role ? "press" : "keys");
      for (let press = 1; press < 5; press++) {
        const was = kept(),
          on = document.activeElement!,
          node = cursorOf(on),
          up = node && out(node),
          said = `Escape ${press} on ${named(el)}`;
        const whose =
          on.matches(FIELD) || !(was.max || was.plots.length || was.rows.length)
            ? up
              ? "navigation"
              : null
            : was.max
              ? "restore"
              : "deselect";
        expect(taker("Escape"), said).toBe(whose);
        expect(kept(), said).toEqual({
          ...was,
          ...(whose === "restore" && { max: null }),
          ...(whose === "deselect" && { plots: [], rows: [] }),
        });
        if (whose === "navigation")
          expect(named(cursorOf(document.activeElement)), said).toBe(named(up));
        if (whose === "deselect") expect(w.ws.focusedId, said).toBe(null);
        met.add(whose);
      }
    },
  );
  expect(met.size).toBe(4);
});

it("Ctrl+C is the page’s, but with text selected the browser’s, to copy the text", () => {
  focus(document.body, "press");
  expect(taker("Control+c")).toBe("page");
  getSelection()!.selectAllChildren(one(".cursor-readout table")!);
  expect(taker("Control+c")).toBe(null);
  getSelection()!.removeAllRanges();
});

it("typed in a field is the field’s, in every field on the page; Escape then puts back what it showed, focus kept, and the next goes out a level", async () => {
  const met: string[] = [];
  // What is typed in the panels' filters hides rows, which are then picked no more.
  await each(
    FIELD,
    (el) =>
      el && !named(el).includes("New value")
        ? w.selection.only([ids[1]])
        : w.selection.pickRows(["settings:gain"]),
    (el) => {
      const field = el as HTMLInputElement,
        name = named(field);
      focus(field, "keys");
      const was = kept(),
        shown = field.value,
        up = out(cursorOf(field)!);
      for (const typed of [
        "a",
        "l",
        "f",
        "y",
        "k",
        "1",
        "]",
        "?",
        "Space",
        "Delete",
        "Backspace",
        "ArrowLeft",
        "Home",
        "Control+a",
        "Control+z",
        "Control+c",
      ]) {
        expect(taker(typed), `${typed} in ${name}`).toBe(null);
        expect(
          [kept(), document.activeElement === field, all(OPEN).length],
          `${typed} in ${name}`,
        ).toEqual([was, true, 0]);
      }
      expect(field.value, name).not.toBe(shown);
      expect(
        [taker("Escape"), field.value, document.activeElement === field],
        `Escape in ${name}`,
      ).toEqual([null, shown, true]);
      expect(
        [taker("Escape"), named(document.activeElement)],
        `Escape again in ${name}`,
      ).toEqual(["navigation", named(up)]);
      expect(kept()).toEqual(was);
      // Out of the edit bar's field is the table of the row it edits.
      if (name.includes("New value"))
        expect(up!.matches("[role=grid]")).toBe(true);
      met.push(name);
    },
  );
  expect(met.join()).toContain("New value of gain");
});

it("Space or Enter on a button is the page’s after a click, Space to pause and nothing pressed; after the keyboard moved focus there it presses the button once", async () => {
  const pressed: EventTarget[] = [],
    note = (e: Event) => {
      e.stopImmediatePropagation();
      e.preventDefault();
      return pressed.push(e.target!);
    },
    met = new Set<string>();
  window.addEventListener("click", note, true);
  await each(
    "button",
    () => {
      w.ws.maximize([ids[0]]);
      return w.selection.pickRows(["settings:gain"]);
    },
    async (el) => {
      // A list keeps every key pressed in it but Escape, however focus came; and the keyboard moves focus to no button of a list or a table, and a checkbox has a key of its own.
      const list = !!el.closest("[role=listbox]");
      for (const [by, name] of [
        ["press", "Space"],
        ["press", "Enter"],
        ["keys", "Space"],
        ["keys", "Enter"],
      ] as const) {
        if (by === "keys" && (el.tabIndex < 0 || el.role === "checkbox"))
          continue;
        focus(el, by);
        pressed.length = 0;
        const { live } = kept(),
          said = `${name} on ${named(el)}, focused by ${by}`,
          took = taker(name),
          opened = el.ariaExpanded === "true",
          pauses = by === "press" && name === "Space" && !list;
        if (list) expect(lastKey()!.page ? took : null, said).toBe(null);
        else if (by === "keys")
          expect([took, opened || pressed.length === 1], said).toEqual([
            null,
            true,
          ]);
        else expect([opened, pressed.length], said).toEqual([false, 0]);
        if (pauses) expect(took, said).toBe("pause");
        expect(kept().live.join() !== live.join(), said).toBe(pauses);
        met.add(list ? "in a list" : opened ? "opens" : by);
        if (opened) {
          await key("Escape");
          await frames(6);
        }
      }
    },
  );
  window.removeEventListener("click", note, true);
  expect(met.size).toBe(4);
  w.ws.maximize(null);
});

it("a digit selects its plot of those shown alone, whatever has focus, as F6 and Tab do the plot they come to, and Ctrl+A every plot shown, as if none was clicked", () => {
  blur();
  for (const max of [null, [ids[1], ids[2]]]) {
    w.ws.maximize(max);
    const shown = max ?? ids;
    for (const name of ["1", "2", "Control+a", "2", "Control+a"]) {
      expect(taker(name)).toBe("page");
      expect([[...w.ws.selected], w.ws.focusedId], name).toEqual(
        name === "Control+a"
          ? [shown, null]
          : [[shown[+name - 1]], shown[+name - 1]],
      );
    }
  }
  w.ws.maximize(null);
  one(".plot-card", w.leaf(ids[0]))!.focus();
  const met = new Set<string>();
  // F6 goes round every region, back to the plot it left.
  for (const name of ["Tab", "Tab", ...Array<string>(6).fill("F6")]) {
    w.selection.only([ids[0], ids[1]], null);
    taker(name);
    const to =
      document.activeElement!.closest<HTMLElement>(".leaf")?.dataset.plot;
    expect([[...w.ws.selected], w.ws.focusedId], name).toEqual(
      to ? [[to], to] : [[ids[0], ids[1]], null],
    );
    if (to) met.add(name);
  }
  expect(met.size).toBe(2);
});
