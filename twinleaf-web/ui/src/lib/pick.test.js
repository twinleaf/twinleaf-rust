import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { pickBy } from "./pick.ts";

describe("a click among rows", () => {
  it("picks the row alone, with Ctrl adds it or drops it, and with Shift picks the run from the anchor, which only a pick without a run moves", () => {
    const order = fc.uniqueArray(fc.integer({ min: 0, max: 30 }), {
      minLength: 1,
      maxLength: 12,
    });
    fc.assert(
      fc.property(
        order,
        fc.array(fc.nat(), { maxLength: 12 }),
        fc.nat(),
        fc.nat(),
        fc.boolean(),
        fc.constantFrom("", "shift", "ctrl", "meta", "shift ctrl"),
        (rows, some, a, k, anchored, how) => {
          // A pick of rows shown, an anchor that is shown or not, and a click on a row shown.
          const picked = [...new Set(some.map((i) => rows[i % rows.length]))];
          const anchor = anchored ? rows[a % rows.length] : 99;
          const key = rows[k % rows.length];
          const mods = {
            shiftKey: how.includes("shift"),
            ctrlKey: how.includes("ctrl"),
            metaKey: how.includes("meta"),
          };
          const next = pickBy(rows, { picked, anchor }, key, mods);
          if (mods.shiftKey && anchored) {
            const [from, to] = [rows.indexOf(anchor), rows.indexOf(key)].sort(
              (x, y) => x - y,
            );
            expect(next).toEqual({ picked: rows.slice(from, to + 1), anchor });
          } else if (mods.ctrlKey || mods.metaKey) {
            expect(next.anchor).toBe(key);
            expect(new Set(next.picked)).toEqual(
              new Set(
                picked.includes(key)
                  ? picked.filter((r) => r !== key)
                  : [...picked, key],
              ),
            );
            expect(next.picked.filter((r) => r !== key)).toEqual(
              picked.filter((r) => r !== key),
            );
          } else expect(next).toEqual({ picked: [key], anchor: key });
        },
      ),
    );
  });
});
