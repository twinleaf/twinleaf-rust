// An axis's own label, digits, notation and unit, set as a person sets them,
// from its popover on a plot of `drawn.ts`'s page. How a number reads in a
// form is page.test.js's (units.ts `numberText`), and the texts of an axis's
// ticks plot.test.ts's (plot.ts `tickTexts`); that every place writes its
// axis's numbers by the axis's settings, and names its unit, is here.
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { gone, press, settle, text } from "./alone.ts";
import { AXIS_SETTINGS } from "./commands.ts";
import { drawnPlots, pictured, wave } from "./drawn.ts";
import { F_AUTO, Y_AUTO, tickTexts } from "./plot.ts";
import { loadTabs, saveTabs } from "./tabs.ts";
import {
  DIGITS,
  axisFormat,
  fixedUnit,
  formOf,
  inUnit,
  numberText,
  rangeText,
  unitChoices,
} from "./units.ts";
import type { PlotView } from "./plot.ts";
import type { AxisSettings, Plot } from "./tabs.ts";
import type { AxisFormat } from "./units.ts";

afterEach(() => {
  gone();
  document.body.removeAttribute("style");
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

const KEYS = ["mag.x", "mag.y"];
const LAYOUTS = (["overlay", "independent", "stacked"] as const).flatMap(
  (mode) => (["time", "spectrum"] as const).map((kind) => ({ mode, kind })),
);
/** An axis's settings at Auto, written out. */
const AT_AUTO: AxisFormat = {
  label: "off",
  digits: null,
  notation: "auto",
  unit: null,
};
const NAMED = {
  label: AXIS_SETTINGS.label.names,
  notation: AXIS_SETTINGS.notation.names,
};
/** Y1 and Y2 on each y axis, as shares of the signals' size, and X1 and X2 in s or Hz. */
const AT = {
  time: { y: { a: 0.1234, b: 0.5678 }, x: { a: 54, b: 56 } },
  spectrum: { y: { a: 0.05, b: 0.2 }, x: { a: 3, b: 8 } },
};

const pop = (selector: string) => [
  ...document.querySelectorAll<HTMLElement>(
    `[data-slot=popover-content][data-state=open] ${selector}`,
  ),
];
/** Closes the popover open and right-clicks axis `key` of `pv`, its x axis with none, which opens the axis's. */
async function open(pv: PlotView, key?: string) {
  document.activeElement!.dispatchEvent(
    new KeyboardEvent("keydown", {
      key: "Escape",
      bubbles: true,
      cancelable: true,
    }),
  );
  await vi.waitFor(
    () =>
      expect(document.querySelector("[data-slot=popover-content]")).toBeNull(),
    { interval: 1 },
  );
  const P = pv.geo!.plot,
    a = pv.yAxes.find((a) => a.key === key),
    [clientX, clientY] = a
      ? [(a.x0 + a.x1) / 2, a.lane.y + a.lane.h / 2]
      : [P.x + P.w / 2, P.y + P.h + 8];
  pv.overlay.dispatchEvent(
    new MouseEvent("contextmenu", {
      bubbles: true,
      cancelable: true,
      clientX,
      clientY,
      button: 2,
    }),
  );
  await settle();
}
/** Sets setting `field` in the open popover to the choice of `name`; its digits by − or +. */
async function set(field: keyof AxisFormat, name: string) {
  if (field === "unit") {
    for (const trigger of pop("[data-command=yUnit]")) press(trigger);
    await settle();
    for (const option of document.querySelectorAll(
      "[data-slot=select-content][data-state=open] [role=option]",
    ))
      if (text(option) === name) press(option);
  } else
    press(
      field === "digits"
        ? pop(".axis-step button")[+(name === "+")]
        : pop(`[aria-label=${AXIS_SETTINGS[field].what}] button`).find(
            (b) => b.ariaLabel === name,
          )!,
    );
  await settle();
}

type Box = { x: number; y: number; w: number; h: number };
const overlap = (a: Box, b: Box) =>
  a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;
/** Checks that each label `pv` drew is in its axis's band and lane, clear of every number, tag and tab and of the other labels. */
function placed(pv: PlotView, where: string) {
  for (const b of pv.labelBoxes) {
    const a = pv.yAxes.find((a) => a.key === b.axis)!,
      others = [
        ...pv.tickLabels,
        ...pv.pressable.filter((p) => p.part === "tag" || p.part === "tab"),
        ...pv.labelBoxes.filter((o) => o !== b),
      ];
    expect(
      b.x >= a.x0 &&
        b.x + b.w <= a.x1 &&
        b.y >= a.lane.y &&
        b.y + b.h <= a.lane.y + a.lane.h,
      `${where}: ${b.text} in its axis's band`,
    ).toBe(true);
    expect(
      others.filter((o) => overlap(o, b)),
      `${where}: what ${b.text} lies on`,
    ).toEqual([]);
  }
}

const settings = (s: AxisSettings | undefined) => JSON.stringify(s ?? {});
const step = fc.record({
  axis: fc.nat(2),
  field: fc.constantFrom<(keyof AxisFormat)[]>(
    "label",
    "digits",
    "digits",
    "notation",
    "unit",
  ),
  to: fc.nat(9),
  undo: fc.boolean(),
});
/** Every setting of an axis one after the other, its digits to the most there are, then some of the next axis and of a spectrum's x axis. */
const EACH: [axis: number, field: keyof AxisFormat, to: number][] = [
  [0, "digits", 1],
  [0, "digits", 1],
  [0, "digits", 1],
  [0, "digits", 1],
  [0, "label", 2],
  [0, "unit", 2],
  [0, "label", 1],
  [1, "label", 2],
  [1, "notation", 2],
  [2, "digits", 1],
  [2, "notation", 1],
];
const edits = fc.record({
  units: fc.constantFrom(["nT", "nT"], ["V", "V"], ["psi", "psi"], ["nT", "V"]),
  both: fc.boolean(),
  steps: fc.array(step, { minLength: 3, maxLength: 7 }),
});

describe("an axis’s settings", { timeout: 60_000 }, () => {
  it.each(LAYOUTS)(
    "on $mode $kind plots, are each one step of its popover, on the axis in its units of every plot acted on, and write its ticks, tags, readout, legend, hover, label and sample alike, its unit named wherever the plot names it",
    async ({ mode, kind }) => {
      await fc.assert(
        fc.asyncProperty(edits, async ({ units, both, steps }) => {
          const size = units[0] === "nT" ? 0.005 : 1,
            at = AT[kind],
            per = kind === "spectrum" ? "/√Hz" : "",
            cursors = {
              [per ? "f" : "x"]: at.x,
              y: {
                [kind]: Object.fromEntries(
                  ["shared", ...KEYS].map((k) => [
                    k,
                    { a: size * at.y.a, b: size * at.y.b },
                  ]),
                ),
              },
            };
          // The second plot's settings are written out at Auto, which draws it as the first, with none, is drawn.
          const want: {
            yFormat?: Plot["yFormat"];
            xFormat?: Plot["xFormat"];
          }[] = [
            {},
            {
              yFormat: Object.fromEntries(
                ["shared", ...KEYS].map((k) => [k, AT_AUTO]),
              ),
              xFormat: AT_AUTO,
            },
          ];
          const w = await drawnPlots([KEYS, KEYS], {
            fields: want.map((f) => ({
              mode,
              kind,
              legend: true,
              cursors,
              ...f,
            })),
            units: Object.fromEntries(KEYS.map((k, i) => [k, units[i]])),
            amplitude: size,
          });
          const { ws, history } = w.page,
            pvs = w.ids.map(w.pv),
            [pv] = pvs,
            keys = pv.yAxes.map((a) => a.key);
          /** The signals on axis `key`, the unit each is read in there, and the units of the axis. */
          const of = (key: string) => (key === "shared" ? KEYS : [key]),
            own = (key: string): string => units[KEYS.indexOf(key)],
            unitsOn = (key: string) =>
              [...new Set(of(key).map((k) => own(k) + per))].sort().join(" ");
          const held = (key: string, x: number) =>
            Math.fround(size * (per ? 1 / x : wave(KEYS.indexOf(key))(x)));
          const ticksOf = (p: PlotView, key?: string) =>
              p.tickLabels.filter((l) => l.axis === key).map((l) => l.text),
            number = (s: string) => parseFloat(s.replace("−", "-"));
          const auto = new Map(keys.map((k) => [k, ticksOf(pv, k)]));
          for (const texts of auto.values())
            expect(
              new Set(
                texts.map((s) =>
                  per ? s.slice(0, 2) : s.split(".")[1]?.length,
                ),
              ).size,
              `ticks at Auto: ${texts}`,
            ).toBe(1);
          expect(pictured(pvs[1].overlay)).toBe(pictured(pv.overlay));

          /** Checks everything plot `i` writes against its settings of `want`. */
          function check(i: number, where: string) {
            const p = pvs[i],
              { hover, body } = p,
              shown = (key: string) =>
                (mode === "overlay"
                  ? fixedUnit(
                      axisFormat(want[i].yFormat?.shared),
                      unitsOn("shared"),
                    )
                  : fixedUnit(
                      axisFormat(want[i].yFormat?.[key]),
                      own(key) + per,
                    )
                )?.text ?? own(key) + per;
            const rows = [
              ...body.querySelectorAll(".cursor-readout tbody tr"),
            ].map((r) => [...r.querySelectorAll("td")].slice(0, 3).map(text));
            const tags = (kind: "x" | "y", key?: string) =>
              p.pressable
                .flatMap((t) =>
                  t.part === "tag" &&
                  t.kind === kind &&
                  t.key === key &&
                  !/^[XY][12]$/.test(t.text)
                    ? [t.text]
                    : [],
                )
                .sort();
            for (const key of keys) {
              const f = axisFormat(want[i].yFormat?.[key]),
                on = unitsOn(key),
                axis = p.yAxes.find((a) => a.key === key)!,
                reads = `${where}: ${key}, ${settings(f)}`,
                full = auto.get(key)!,
                numbers = full.map(number);
              const write = (
                place: keyof typeof Y_AUTO,
                v: number,
                unit = own(of(key)[0]),
              ) =>
                numberText(
                  v,
                  formOf(Y_AUTO[place][kind]!, f, on),
                  per || place !== "value" ? "" : unit,
                );
              const values = (a: number, b: number, unit?: string) =>
                  [a, b, b - a].map((v) => write("value", v, unit)),
                y = values(size * at.y.a, size * at.y.b);
              expect(ticksOf(p, key), `${reads}: ticks`).toEqual(
                tickTexts(numbers, f, (v) => full[numbers.indexOf(v)], {
                  log: !!per,
                  units: on,
                }),
              );
              const ticks = numbers.map((v) => inUnit(v, fixedUnit(f, on)));
              expect(
                ticksOf(p, key).filter(
                  (t, n) =>
                    Math.abs(number(t) - ticks[n]) >
                    Math.max(...ticks.map(Math.abs)) / 20,
                ),
                `${reads}: ticks off their values, ${ticks}`,
              ).toEqual([]);
              expect(tags("y", key), `${reads}: tags`).toEqual(
                y.slice(0, 2).sort(),
              );
              expect(
                rows[1 + KEYS.length + keys.indexOf(key)],
                `${reads}: Y1, Y2 and Δ`,
              ).toEqual(y);
              const each = of(key).map(shown),
                names = [...new Set(each)];
              expect(
                p.labelBoxes.find((b) => b.axis === key)?.text,
                `${reads}: label`,
              ).toBe(
                {
                  off: undefined,
                  units: names.join(", "),
                  name:
                    names.length > 1
                      ? of(key)
                          .map((k, n) => `${k} (${each[n]})`)
                          .join(", ")
                      : `${of(key).join(", ")} (${names[0]})`,
                }[f.label],
              );
              const pointed = p.pressable.find(
                  (t) => t.part === "pointer" && t.key === key,
                ),
                tip = p.pressable.find((t) => t.part === "tip"),
                inLane =
                  hover &&
                  hover.y > axis.lane.y &&
                  hover.y < axis.lane.y + axis.lane.h;
              if (pointed && "value" in pointed)
                expect(pointed.value, `${reads}: the pointer`).toBe(
                  write("tag", p.axisScale(axis).invert(hover!.y)),
                );
              for (const k of of(key)) {
                const read = p.hoverRead?.reads.get(k);
                expect(
                  rows[1 + KEYS.indexOf(k)],
                  `${reads}: ${k} at X1, X2 and between`,
                ).toEqual(values(held(k, at.x.a), held(k, at.x.b), own(k)));
                if (read?.v === undefined) continue;
                expect(
                  text(
                    body.querySelector(`.pinned-legend [data-key="${k}"] .val`),
                  ),
                  `${reads}: ${k} in the legend`,
                ).toBe(write("legend", read.v));
                if (mode === "stacked" && inLane && tip && "value" in tip)
                  expect(tip.value, `${reads}: the tip`).toBe(
                    read.span
                      ? rangeText(
                          read.span.lo,
                          read.span.hi,
                          formOf(Y_AUTO.value[kind]!, f, on),
                          own(k),
                        )
                      : write("value", read.v),
                  );
              }
            }
            placed(p, where);
            const names = [
              ...body
                .closest(".plot-card")!
                .querySelectorAll<HTMLElement>("[data-unit-of]"),
            ].map((el) => [el.dataset.unitOf!, text(el)]);
            expect(
              new Set(names.map(String)),
              `${where}: the units the chips and the legend name`,
            ).toEqual(new Set(KEYS.map((k) => `${k},${shown(k)}`)));
            if (!per)
              return expect(
                ticksOf(p).join(),
                `${where}: the time axis`,
              ).toMatch(/^(\d\d s,?)+$/);
            const f = axisFormat(want[i].xFormat),
              hz = (v: number, place: keyof typeof F_AUTO) =>
                numberText(v, formOf(F_AUTO[place], f), "Hz"),
              x = [
                hz(at.x.a, "at"),
                hz(at.x.b, "at"),
                hz(at.x.b - at.x.a, "span"),
              ];
            expect(rows[0], `${where}: X1, X2 and Δ, ${settings(f)}`).toEqual(
              x,
            );
            expect(tags("x"), `${where}: X tags, ${settings(f)}`).toEqual(
              x.slice(0, 2).sort(),
            );
            const drawn = ticksOf(p),
              full = tickTexts([1, 2, 5, 10, 20, 50], f, (v) => `${v} Hz`, {
                log: true,
                x: "Hz",
              });
            expect(
              drawn.length > 1 && drawn,
              `${where}: frequencies, ${settings(f)}`,
            ).toEqual(full.filter((t) => drawn.includes(t)));
          }

          /** Draws both plots, the pointer over the first, and checks them. */
          const draw = async (where: string) => {
            const P = pv.geo!.plot;
            pv.overlay.dispatchEvent(
              new PointerEvent("pointermove", {
                bubbles: true,
                clientX: P.x + P.w / 2,
                clientY: P.y + P.h * 0.8,
              }),
            );
            await w.draw();
            pvs.forEach((_, i) => check(i, where));
          };
          await draw("at first");
          expect(
            !!pv.pressable.find((t) => t.part === "pointer") &&
              pv.hoverRead?.reads.size,
            "the pointer’s value and each signal’s there are drawn",
          ).toBe(2);
          let opened: string | null | undefined = null;
          const digits = [null, ...DIGITS];
          for (const { axis, field, to, undo } of steps) {
            const key =
                per &&
                axis === 2 &&
                (field === "digits" || field === "notation")
                  ? undefined
                  : keys[axis % keys.length],
              before = structuredClone(want),
              choices = key ? unitChoices(unitsOn(key)) : [];
            if (opened !== key) await open(pv, (opened = key));
            ws.selection.only(both ? w.ids : [w.ids[0]]);
            const now = axisFormat(
              key ? want[0].yFormat?.[key] : want[0].xFormat,
            );
            const [next, name] =
              field === "digits"
                ? [
                    digits[digits.indexOf(now.digits) + (to % 2 ? 1 : -1)] ??
                      now.digits,
                    "−+"[to % 2],
                  ]
                : field === "unit"
                  ? [choices[to]?.e ?? null, choices[to]?.text ?? "Auto"]
                  : [...NAMED[field]][to % 3];
            if (next === now[field]) continue;
            const where = `${units}, ${key ?? "x"} ${field} ${next}`,
              undos = history.undos.length;
            for (const plot of both ? want : want.slice(0, 1)) {
              const s = {
                  ...(key ? plot.yFormat?.[key] : plot.xFormat),
                  [field]: next,
                },
                set = Object.fromEntries(
                  Object.entries(s).filter(
                    ([k, v]) =>
                      v !== axisFormat(undefined)[k as keyof AxisFormat],
                  ),
                );
              if (!key)
                plot.xFormat = Object.keys(set).length ? set : undefined;
              else {
                const all = Object.entries({
                  ...plot.yFormat,
                  [key]: set,
                }).filter(([, s]) => Object.keys(s).length);
                plot.yFormat = all.length ? Object.fromEntries(all) : undefined;
              }
            }
            await set(field, name);
            const is = () =>
              w.ids.map((id) => ({
                yFormat: ws.plots[id].yFormat,
                xFormat: ws.plots[id].xFormat,
              }));
            expect(is(), where).toEqual(
              want.map((p) => ({ yFormat: p.yFormat, xFormat: p.xFormat })),
            );
            expect(
              history.undos.length - undos,
              `${where}: one undo step`,
            ).toBe(1);
            await draw(where);
            // The popover: its sample a value of the axis as the axis writes it, − and + stopped at either end, each setting as it is, and the range's fields and the heading in the axis's unit.
            const f = axisFormat(
                key ? want[0].yFormat?.[key] : want[0].xFormat,
              ),
              fixed = key ? fixedUnit(f, unitsOn(key)) : undefined,
              range = key ? pv.yBounds(key)! : pv.xd!,
              [lo, hi] = range,
              sample = lo < 0 && hi > 0 ? (-lo > hi ? lo : hi) : (lo + hi) / 2;
            expect(
              text(pop(".axis-sample output")[0]),
              `${where}: the sample`,
            ).toBe(
              key
                ? numberText(
                    sample,
                    formOf(Y_AUTO.value[kind]!, f, unitsOn(key)),
                    per ? "" : own(of(key)[0]),
                  )
                : numberText(sample, formOf(F_AUTO.at, f), "Hz"),
            );
            expect(
              [
                text(pop(".axis-step span")[0]),
                ...pop(".axis-step button").map((b) => b.matches(":disabled")),
              ],
              where,
            ).toEqual([
              f.digits ? `${f.digits} fig` : "auto",
              f.digits === null,
              f.digits === 5,
            ]);
            expect(
              pop(".axis-row.fill [aria-pressed=true]").map((b) => b.ariaLabel),
              where,
            ).toEqual([
              NAMED.notation.get(f.notation),
              ...(key ? [NAMED.label.get(f.label)] : []),
            ]);
            expect(
              pop("[data-command=yUnit]").map(text),
              `${where}: a unit is offered where the page knows it`,
            ).toEqual(choices.length ? [fixed?.text ?? "Auto"] : []);
            expect(
              pop(".axis-range input").map((el) =>
                el instanceof HTMLInputElement ? +el.value : el,
              ),
              `${where}: the range’s fields`,
            ).toEqual(range.map((v) => +inUnit(v, fixed).toPrecision(6)));
            expect(
              pop("[data-unit-of]").map(text),
              `${where}: the heading`,
            ).toEqual(
              key && key !== "shared" ? [fixed?.text ?? unitsOn(key)] : [],
            );
            if (undo) {
              history.undo();
              expect(
                is().map((p) => JSON.stringify([p.yFormat, p.xFormat])),
                `${where}: undone`,
              ).toEqual(
                before.map((p) => JSON.stringify([p.yFormat, p.xFormat])),
              );
              history.redo();
              await draw(`${where}, again`);
            }
          }
          // Kept with the tab, and read back as they were.
          let kept = "";
          saveTabs(
            { setItem: (_, json) => (kept = json) },
            ws.tabs,
            ws.activeId,
          );
          const [tab] = loadTabs({ getItem: () => kept }).tabs;
          expect(
            [w.ids[0]].map((id) => [
              tab.plots[id].yFormat,
              tab.plots[id].xFormat,
            ]),
          ).toEqual([[want[0].yFormat, want[0].xFormat]]);
          // A range typed is taken in the axis's unit, and read back as typed.
          const key = keys[steps[0].axis % keys.length],
            fixed = fixedUnit(axisFormat(want[0].yFormat?.[key]), unitsOn(key)),
            typed = [0.15, 0.55].map(
              (v) => +inUnit(size * v, fixed).toPrecision(4),
            );
          await open(pv, key);
          for (const [i, el] of pop(".axis-range input").entries())
            if (el instanceof HTMLInputElement) {
              el.value = String(typed[i]);
              el.dispatchEvent(new Event("input", { bubbles: true }));
              if (i)
                el.dispatchEvent(
                  new KeyboardEvent("keydown", {
                    key: "Enter",
                    bubbles: true,
                    cancelable: true,
                  }),
                );
            }
          await w.draw();
          [0.15, 0.55].forEach((v, i) =>
            expect(
              pv.yBounds(key)![i],
              `${typed} typed in ${fixed?.text}`,
            ).toBeCloseTo(size * v, 9),
          );
        }),
        {
          numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 50),
          examples: [
            [
              {
                units: ["nT", kind === "time" ? "nT" : "V"],
                both: true,
                steps: EACH.map(([axis, field, to], i) => ({
                  axis,
                  field,
                  to,
                  undo: !(i % 4),
                })),
              },
            ],
          ],
        },
      );
    },
  );

  it("name an axis too short for its signals’ names by its units, and one too short for those not at all, in room its gutter makes for a label", async () => {
    const w = await drawnPlots([KEYS, KEYS], {
        fields: [
          { mode: "stacked" },
          {
            mode: "stacked",
            yFormat: Object.fromEntries(
              KEYS.map((k) => [k, { label: "name" }]),
            ),
          },
        ],
      }),
      [bare, pv] = w.ids.map(w.pv),
      seen: (string | undefined)[] = [];
    for (let h = 700; h >= 120; h -= 10) {
      document.body.style.cssText = `width: 640px; height: ${h}px`;
      await w.draw();
      placed(pv, `${h} px high`);
      const texts = KEYS.map(
        (k) => pv.labelBoxes.find((b) => b.axis === k)?.text,
      );
      expect(texts[1]?.replace(".y", ".x"), `${h} px high`).toBe(texts[0]);
      expect(
        pv.geo!.widths.left[0] - bare.geo!.widths.left[0],
        `${h} px high: the gutter’s room for ${texts[0]}`,
      ).toBe(texts[0] ? 15 : 0);
      if (texts[0] !== seen.at(-1) || !seen.length) seen.push(texts[0]);
    }
    expect(seen).toEqual(["mag.x (V)", "V", undefined]);
  });
});
