// The range typed in an axis's settings, on a y axis and on a spectrum's x
// axis: what sets it, what refuses it and says why, and what closes them. The
// unit it is typed in is axisformat.test.ts's.
import { afterEach, expect, it, vi } from "vitest";
import { gone, press, settle, text } from "./alone.ts";
import { drawnPlots } from "./drawn.ts";

afterEach(() => {
  gone();
  return vi.restoreAllMocks();
});

const pop = (selector: string) =>
  document.querySelector<HTMLElement>(
    `[data-slot=popover-content][data-state=open] ${selector}`,
  );
const sample = () => parseFloat(text(pop('[aria-label="Sample value"]'))),
  fields = () => [...pop(".axis-range")!.querySelectorAll("input")];
const NONE = "Enter a number in each",
  ORDER = "Max must be above min",
  LOG = "A log axis starts above zero";

it.each(["y", "x"])(
  "sets the range typed on a spectrum’s %s axis, as a field is left or by Enter, which closes them, and says what is wrong with one it cannot set",
  async (axis) => {
    const w = await drawnPlots([["mag.x"]], { fields: [{ kind: "spectrum" }] }),
      pv = w.pv(w.ids[0]),
      P = pv.geo!.plot,
      a = pv.yAxes[0];
    const [clientX, clientY] =
      axis === "y"
        ? [(a.x0 + a.x1) / 2, a.lane.y + 9]
        : [P.x + 9, P.y + P.h + 8];
    const open = async () => {
      pv.overlay.dispatchEvent(
        new MouseEvent("contextmenu", {
          bubbles: true,
          cancelable: true,
          clientX,
          clientY,
        }),
      );
      return settle();
    };
    const range = () =>
      (axis === "y" ? pv.yBounds(a.key) : pv.xd)!.map((v) => +v.toPrecision(6));
    /** Types a range, then leaves its last field, or presses Enter there. Returns what the settings then say, the value they sample, and the axis's range. */
    async function type(typed: string[], enter = false) {
      const last = fields().map((el, i) => {
        el.value = typed[i];
        el.dispatchEvent(new Event("input", { bubbles: true }));
        return el;
      })[1];
      last.dispatchEvent(
        enter
          ? new KeyboardEvent("keydown", { key: "Enter", bubbles: true })
          : new Event("blur"),
      );
      await w.draw();
      return [text(pop(".axis-error")), sample(), range()];
    }
    await open();
    // The plot was made a spectrum, which Back holds.
    w.host.history.prune(new Set());
    const was = range(),
      at = sample(),
      shown = fields().map((el) => el.value);
    expect(
      [await type(shown), w.host.history.canBack],
      "left as shown",
    ).toEqual([["", at, was], false]);
    for (const [lo, hi, why] of [
      ["", "8", NONE],
      ["2", "x", NONE],
      ["8", "8", ORDER],
      ["8", "2", ORDER],
      ["0", "8", LOG],
    ])
      for (const enter of [false, true])
        expect(await type([lo, hi], enter), `${lo} to ${hi}`).toEqual([
          why,
          at,
          was,
        ]);
    await open();
    expect(
      [text(pop(".axis-error")), fields().map((el) => el.value)],
      "opened again",
    ).toEqual(["", shown]);
    expect(await type(["2", "8"]), "a field left").toEqual(["", 5, [2, 8]]);
    await type(["3", "9"], true);
    expect([range(), pop("")], "Enter").toEqual([[3, 9], null]);
    await open();
    press(pop(".axis-range button")!);
    await w.draw();
    expect([range(), pop("")], "fitted").toEqual([was, null]);
  },
);
