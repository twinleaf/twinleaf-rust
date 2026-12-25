// The export dialog over a page of plots (`drawn.ts`), its files caught
// where the browser's save window would take them. What it says and asks and
// what its rows change is here; the figure's pixels, the drags on it and the
// dialog's own layout are tests/export.test.js's, an image's size and its
// bands figure.test.js's, and a capture's CSV shots.test.js's.
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { asKind, encodeCapture, keyOf } from "../../tests/harness/captures.js";
import { gone, press, settle, text } from "./alone.ts";
import * as clock from "./clock.ts";
import { HELD, LARGEST, ROOM, drawnPlots, pictured } from "./drawn.ts";
import { exportStamp } from "./exportfile.ts";
import ExportDialog from "./ExportDialog.svelte";
import { SHAPES, UNITS } from "./figure.ts";
import { shotsCsv } from "./shots.ts";
import { toast } from "./toast.svelte.ts";
import { bytesEstimate } from "./units.ts";
import type { PlotHost } from "./plothost.ts";
import type { Plot } from "./tabs.ts";

afterEach(() => {
  gone();
  vi.unstubAllGlobals();
  return vi.restoreAllMocks();
});

const all = (selector: string) => [
  ...document.querySelectorAll<HTMLElement>(
    `.export-dialog[data-state=open] ${selector}`,
  ),
];
/** The dialog's control that is labelled, or else reads, `name`. */
const control = (name: string) =>
  all("button, input, select").find(
    (el) => (el.ariaLabel ?? text(el)) === name,
  );
/** Presses the dialog's control `name`, or sets it to `value`. */
async function set(name: string, value?: string) {
  const el = control(name);
  if (
    value !== undefined &&
    (el instanceof HTMLInputElement || el instanceof HTMLSelectElement)
  ) {
    el.value = value;
    for (const type of ["input", "change"])
      el.dispatchEvent(new Event(type, { bubbles: true }));
  } else press(el ?? expect.fail(`no control ${name}`));
  await settle();
}
const valueOf = (name: string) => {
  const el = control(name);
  return el instanceof HTMLInputElement || el instanceof HTMLSelectElement
    ? el.value
    : undefined;
};
/** What file `blob` holds, as text. */
const read = (blob: Blob) =>
  new Promise<string>((done) => {
    const r = new FileReader();
    r.onload = () => done(String(r.result));
    r.readAsText(blob);
  });
/** The table of files: each its name whole, what it holds, its size and about how many bytes. */
const files = () =>
  all(".will tbody tr").map((r) =>
    [...r.querySelectorAll("td")].map((d) => d.title || text(d)),
  );

/**
 * The dialog over a page of plots. `open(...ids)` opens it from the menu of
 * the first with all of them selected, and returns the copy of each. `asked`
 * is what the hub was asked to export, answered by `answer`, and `saved` the
 * files the browser downloaded.
 */
async function dialog(...args: Parameters<typeof drawnPlots>) {
  const made = await drawnPlots(...args),
    { page, host } = made,
    copy = vi.spyOn(host, "copy");
  const saved: { name: string; blob: Blob }[] = [],
    asked: Record<string, string>[] = [],
    answer = vi.fn(async (_?: AbortSignal | null) => new Response("t,v\n"));
  let blob = new Blob();
  Object.assign(URL, {
    createObjectURL: (b: Blob) => {
      blob = b;
      return "blob:";
    },
    revokeObjectURL() {},
  });
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (
    this: HTMLAnchorElement,
  ) {
    saved.push({ name: this.download, blob });
  });
  vi.stubGlobal("fetch", async (url: string, init?: RequestInit) => {
    asked.push(
      Object.fromEntries(new URL(url, "http://127.0.0.1").searchParams),
    );
    return answer(init?.signal);
  });
  const notices = (["success", "error", "warning"] as const).map((level) =>
    vi.spyOn(toast, level).mockReturnValue(0),
  );
  made.show(ExportDialog, {
    get what() {
      return page.exporting;
    },
    set what(v) {
      page.exporting = v;
    },
  });
  const open = async (...ids: string[]) => {
    copy.mockClear();
    page.ws.selection.only(ids.length > 1 ? ids : []);
    host.commands.run("exportData", { on: ids[0] });
    await settle();
    await made.frames(3);
    return copy.mock.results.map((r): PlotHost => r.value);
  };
  /** Presses Save, waits until the dialog has closed, and returns the files saved. */
  const save = async () => {
    saved.length = 0;
    await set(control("Save data…") ? "Save data…" : "Save image…");
    for (let n = 0; page.exporting && n < 40; n++) await made.frames();
    expect(all("*"), "the dialog closed once saved").toEqual([]);
    return saved;
  };
  /** What the page's notices said since this was asked last. */
  const said = () =>
    notices.flatMap((n) => n.mock.calls.splice(0).map(([s]) => s));
  return Object.assign(made, { open, save, saved, asked, answer, said });
}

describe("the export dialog", { timeout: 60_000 }, () => {
  it("opens on the plots its menu acts on, each ticked, and shows and asks the hub for those ticked over the stretch picked, a file each or one of all, then leaves nothing of its copies", async () => {
    const signals = [["sine.sine", "aux.triangle"], ["aux.saw"], ["aux.saw"]],
      traces = ["sine.sine", "aux.triangle", "aux.saw"];
    const w = await dialog(signals, {
        fields: [
          { cursors: { x: { a: 54, b: 52 } } },
          {},
          { kind: "spectrum" },
        ],
      }),
      { host, hub, page } = w;
    host.history.step(() => host.view(w.ids[1]).show(20, 25, clock.now()));
    const cases = fc.record({
      opened: fc.subarray([0, 1, 2], { minLength: 1 }),
      off: fc.subarray([0, 1, 2]),
      range: fc.constantFrom("shows", "all", "cursors"),
      format: fc.constantFrom("csv", "h5"),
      one: fc.boolean(),
    });
    await fc.assert(
      fc.asyncProperty(cases, async ({ opened, off, range, format, one }) => {
        const now = hub.now(clock.now()),
          stamp = exportStamp(),
          was = w.state(),
          copies = await w.open(...opened.map((i) => w.ids[i]));
        expect(all(".thumb small").map(text)).toEqual(
          opened.map((i) => signals[i].join(", ")),
        );
        expect(all(".thumb input").map((el) => el.matches(":checked"))).toEqual(
          opened.map(() => true),
        );
        expect(
          all(".thumb img").map((el) => [
            el.getAttribute("src"),
            el.style.width,
            el.style.height,
          ]),
          "a thumbnail drawn at the size it shows",
        ).toEqual(opened.map(() => ["data:,116x58", "116px", "58px"]));
        expect(!!control("Saved as"), "one file or several").toBe(
          opened.length > 1,
        );
        // The stretch between X cursors is of the plot that has them: any other keeps what it shows.
        const cursors = all("[value=cursors]")[0];
        expect(cursors.matches(":disabled")).toBe(!opened.includes(0));
        if (range === "cursors" && !opened.includes(0)) range = "shows";
        await set("Time", range);
        await set("Format", format);
        if (opened.length > 1) await set("Saved as", one ? "one" : "each");
        const stretch = (i: number, data: boolean) =>
          i === 2
            ? null
            : range === "all"
              ? data
                ? [0, now]
                : host.view(w.ids[i]).limits(clock.now())
              : range === "cursors" && i === 0
                ? [52, 54]
                : host.view(w.ids[i]).range(now);
        opened.forEach((i, n) =>
          stretch(i, false)?.forEach((t, end) =>
            expect(
              copies[n].view(copies[n].id!).range(now)[end],
              `plot ${i}, ${range}: the figure`,
            ).toBeCloseTo(t, 6),
          ),
        );
        for (const i of off)
          if (opened.includes(i))
            await set(`Include plot ${opened.indexOf(i) + 1}`);
        const ticked = opened.filter((i) => !off.includes(i)),
          groups = one || ticked.length < 2 ? [ticked] : ticked.map((i) => [i]);
        if (!ticked.length) {
          expect([
            files(),
            control("Save data…")?.matches(":disabled"),
          ]).toEqual([[["Nothing: tick a plot at the side."]], true]);
          await set("Cancel");
        } else {
          const names = groups.map(
            (g, n) =>
              `twinleaf-${stamp}${groups.length > 1 ? `-${signals[g[0]].join("+")}${groups.slice(0, n).some(([i]) => signals[i].join() === signals[g[0]].join()) ? "-2" : ""}` : ""}.${format}`,
          );
          const spans = groups
              .map((g) => g.flatMap((i) => stretch(i, true) ?? []))
              .map((ts) =>
                ts.length ? [Math.min(...ts), Math.max(...ts)] : [0, now],
              ),
            ids = groups.map((g) => [...new Set(g.flatMap((i) => signals[i]))]);
          const held = groups.map((g) =>
            g.reduce(
              (n, i) =>
                n +
                signals[i].length *
                  Array.from({ length: HELD * 100 }, (_, k) => k / 100).filter(
                    (t) =>
                      t >= (stretch(i, true) ?? [0])[0] &&
                      t <= (stretch(i, true) ?? [0, now])[1],
                  ).length,
              0,
            ),
          );
          expect(files()).toEqual(
            names.map((name, n) => [
              name,
              ids[n].length === 1 ? ids[n][0] : `${ids[n].length} signals`,
              held[n].toLocaleString(),
              bytesEstimate(held[n] * (format === "csv" ? 14 : 8)),
            ]),
          );
          w.asked.length = 0;
          expect((await w.save()).map((f) => f.name)).toEqual(names);
          expect(w.asked).toEqual(
            names.map((name, n) => ({
              hub: hub.session.id,
              ids: ids[n].map((k) => traces.indexOf(k)).join(),
              t0: String(spans[n][0]),
              t1: String(spans[n][1]),
              format,
              name,
            })),
          );
          expect(w.said()).toEqual([
            expect.stringMatching(
              names.length > 1
                ? /^Saved 2 files, |^Saved 3 files, /
                : /^Saved twinleaf-[\d-]+\.\w+, /,
            ),
          ]);
        }
        expect(all("*"), "closed").toEqual([]);
        expect(
          copies.filter(
            (c) =>
              c.renderer ||
              hub.holders.has(c) ||
              hub.session.windows.has(c.id!),
          ),
          "copies left drawn, or holding the history or a window of it",
        ).toEqual([]);
        expect(w.state(), "the page as it was").toBe(was);
        expect(page.exporting).toBe(null);
      }),
      {
        numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 8),
        examples: [
          [
            {
              opened: [0, 1, 2],
              off: [],
              range: "shows",
              format: "csv",
              one: true,
            },
          ],
          [
            {
              opened: [0, 1, 2],
              off: [2],
              range: "cursors",
              format: "h5",
              one: false,
            },
          ],
          [
            {
              opened: [1, 2],
              off: [],
              range: "all",
              format: "csv",
              one: false,
            },
          ],
        ],
      },
    );
  });

  it("sizes an image by its shape, sides, units and resolution, saved as large, and refuses one past what the browser draws", async () => {
    const w = await dialog([["sine.sine"], ["aux.saw"]]);
    // Two plots of two shapes on the page.
    const screens = [ROOM, { width: 500, height: 400 }];
    Object.assign(
      document.querySelectorAll<HTMLElement>(".plot-card")[1].style,
      { width: "500px", height: "400px" },
    );
    await w.draw();
    const step = fc.oneof(
      fc.tuple(
        fc.constantFrom("Show plot 1", "Show plot 2"),
        fc.constant(undefined),
      ),
      fc.tuple(
        fc.constantFrom("Width", "Height"),
        fc.integer({ min: 5, max: 60 }).map((v) => v / 4),
      ),
      fc.tuple(
        fc.constantFrom("Shape"),
        fc.constantFrom(...SHAPES.map(([id]) => id)),
      ),
      fc.tuple(
        fc.constantFrom("Resolution"),
        fc.integer({ min: 72, max: 1200 }),
      ),
      fc.tuple(fc.constantFrom("px", "in", "in", "cm"), fc.constant(undefined)),
    );
    await fc.assert(
      fc.asyncProperty(
        fc.array(step, { minLength: 4, maxLength: 9 }),
        fc.constantFrom("PNG", "JPEG"),
        fc.boolean(),
        async (steps, format, one) => {
          await w.open(...w.ids);
          for (const name of ["Image", format, "px"]) await set(name);
          await set("Saved as", one ? "one" : "each");
          await set("Shape", "screen");
          // `at` is the plot shown, and `same` whether both images are as wide as one another.
          let unit: keyof typeof UNITS = "px",
            dpi = 300,
            large = false,
            at = 0,
            same = false;
          const css = (name: string) => Number(valueOf(name)) * UNITS[unit],
            sides = () => [css("Width"), css("Height")],
            room = () => (unit === "px" ? 0.5 : 0.005 * UNITS[unit]) + 1e-6;
          expect(sides(), "as on screen").toEqual([ROOM.width, ROOM.height]);
          /** Each plot's image in CSS px: as wide as the field says once it is set for both, and as on screen keeps the plot's own shape. */
          const images = () =>
            screens.map((s) => {
              const width = same ? css("Width") : s.width;
              return [
                width,
                valueOf("Shape") === "screen"
                  ? (width * s.height) / s.width
                  : css("Height"),
              ];
            });
          for (const [name, to] of [
            ...steps,
            ["cm", undefined],
            ["Resolution", 300],
          ] as const) {
            if (name === "Resolution" && unit === "px")
              expect(control(name), "px have no resolution").toBeUndefined();
            else {
              // A side is typed in px, inches or centimetres as long as inches would have it.
              const v =
                  name === "Width" || name === "Height"
                    ? Number(to) * { px: 100, in: 1, cm: 3 }[unit]
                    : to,
                [was, had] = [sides(), valueOf("Shape")];
              await set(name, v === undefined ? undefined : String(v));
              if (name === "px" || name === "in" || name === "cm") unit = name;
              if (name.startsWith("Show")) at = Number(name.at(-1)) - 1;
              if (name === "Width" || name === "Height" || name === "Shape")
                same = to !== "screen";
              if (name === "Resolution")
                expect(Number(valueOf(name))).toBe((dpi = Number(v)));
              if (name === "Width" || name === "Height")
                expect(Number(valueOf(name)), `${name} ${v} ${unit}`).toBe(
                  +Number(v).toFixed(2),
                );
              expect(valueOf("Shape"), "a height typed is of any shape").toBe(
                name === "Shape" ? to : name === "Height" ? "custom" : had,
              );
              if (
                name !== "Width" &&
                name !== "Height" &&
                to !== "screen" &&
                (same || !name.startsWith("Show"))
              )
                expect(
                  Math.abs(sides()[0] - was[0]),
                  `${name}: the width as it was`,
                ).toBeLessThan(2 * 0.5 + 2);
              const [, , aspect] = SHAPES.find(
                  ([id]) => id === valueOf("Shape"),
                )!,
                held =
                  aspect ??
                  (valueOf("Shape") === "screen"
                    ? screens[at].width / screens[at].height
                    : null);
              if (held)
                expect(
                  Math.abs(sides()[0] / held - sides()[1]),
                  `${name} ${v}: its shape`,
                ).toBeLessThan(3 * room() + 0.02);
            }
            await w.frames();
            const ratio = unit === "px" ? 1 : dpi / 96,
              pixels = files().map((f) => f[2].split(" × ").map(Number)),
              [a, b] = images(),
              want = one ? [[Math.max(a[0], b[0]), a[1] + b[1]]] : [a, b];
            expect(pixels.length).toBe(want.length);
            pixels.forEach((file, f) =>
              file.forEach((p, i) =>
                expect(
                  Math.abs(p - want[f][i] * ratio),
                  `${name} ${to}: ${valueOf("Width")} × ${valueOf("Height")} ${unit} at ${dpi}: ${p} px, of ${want[f]}`,
                ).toBeLessThan((room() * ratio + 1) * 2),
              ),
            );
            large = Math.max(...pixels.flat()) > LARGEST;
            expect([
              all("[role=alert]").map(text),
              control("Save image…")?.matches(":disabled"),
            ]).toEqual([large ? ["Too large for this browser"] : [], large]);
          }
          if (large) await set("Shape", "square");
          const sizes = files().map((f) => f[2]),
            [[, holds]] = files(),
            type = format === "PNG" ? "png" : "jpeg";
          expect(holds).toBe(one ? "2 plots" : "1 signal");
          const made = await w.save(),
            pictures = await Promise.all(made.map((f) => read(f.blob)));
          expect(
            made.map((f) => [f.name.replace(/\d{8}-\d{6}/, "at"), f.blob.type]),
          ).toEqual(
            (one ? [""] : ["-sine.sine", "-aux.saw"]).map((n) => [
              `twinleaf-at${n}.${type.replace("e", "")}`,
              `image/${type}`,
            ]),
          );
          expect(
            pictures.map((p) => JSON.parse(p).slice(0, 2).join(" × ")),
            "each image as large as the table said",
          ).toEqual(sizes);
          // One image holds both plots, one above the other.
          if (one)
            expect(
              JSON.parse(pictures[0])
                .slice(2)
                .map((call: unknown[]) => [call[0], ...call.slice(2)]),
            ).toEqual([
              ["drawImage", 0, 0],
              ["drawImage", 0, JSON.parse(JSON.parse(pictures[0])[2][1])[1]],
            ]);
        },
      ),
      {
        numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 20),
        examples: [
          [
            [
              ["Shape", "std"],
              ["Width", 5],
              ["in", undefined],
              ["Shape", "square"],
              ["Width", 3],
              ["Resolution", 200],
              ["Height", 4],
            ],
            "JPEG",
            true,
          ],
          [
            [
              ["Width", 5],
              ["Show plot 2", undefined],
            ],
            "PNG",
            false,
          ],
        ],
      },
    );
  });

  it("changes the figure and the image saved by each row of its inspector, as the plot’s own settings do, and nothing on the page", async () => {
    document.head.appendChild(document.createElement("style")).textContent =
      "html { --plot-bg: page } .dark { --plot-bg: dark } .light { --plot-bg: light }";
    const w = await dialog([["mag.x", "mag.y"]], {
        fields: [{ cursors: { x: { a: 54, b: 56 } } }],
        units: { "mag.x": "nT", "mag.y": "nT" },
      }),
      was = w.state(),
      [copy] = await w.open(...w.ids),
      id = copy.id!;
    const shown = () =>
      document.querySelector<HTMLCanvasElement>(".stage-shown")!;
    /** The figure shown, and where the legend and the readout lie on it. */
    const figure = () =>
      JSON.stringify([
        pictured(shown()),
        ...["legend", "readout"].map((n) =>
          all(`.stage-box :is(.pinned-${n}, .cursor-${n})`)[0]?.getAttribute(
            "style",
          ),
        ),
      ]);
    for (const [name, value] of [
      ["Image"],
      ["Shape", "custom"],
      ["Width", "480"],
      ["Height", "300"],
    ])
      await set(name, value);
    const rows: [name: string, value?: string, as?: Partial<Plot>][] = [
      [control("Dark")!.ariaPressed === "true" ? "White" : "Dark"],
      ["Grid", undefined, { grid: false }],
      ["Date and time"],
      ["Device"],
      ["X axis shows", "secs", { xTime: "seconds" }],
      ["X label", "Seconds of it"],
      ["Plot 1"],
      ["Title", "A title"],
      ["Independent", undefined, { mode: "independent" }],
      ["Stacked", undefined, { mode: "stacked" }],
      ["Overlay", undefined, { mode: "overlay" }],
      ["Legend shown", undefined, { legend: true }],
      ["Bottom left", undefined, { legendAt: { x: 0, y: 1 } }],
      ["Cursors middle right", undefined, { readoutAt: { x: 1, y: 0.5 } }],
      ["Name of mag.x", "Field"],
      ["Axis digits", "5"],
      ["Axis notation", "exp"],
      ["Axis label", "name"],
      [
        "Axis unit",
        "-12",
        {
          yFormat: {
            shared: { digits: 5, notation: "exp", label: "name", unit: -12 },
          },
        },
      ],
      ["Cursors shown", undefined, { readout: false }],
    ];
    await w.frames(3);
    for (const [name, value, as] of rows) {
      const before = figure();
      await set(name, value);
      await w.frames(4);
      if (name !== "Plot 1")
        expect(figure(), `${name} ${value ?? ""}: the figure changed`).not.toBe(
          before,
        );
      expect(copy.plot(id), name).toMatchObject(as ?? {});
    }
    expect(all(".stage-box .cursor-readout"), "the readout, hidden").toEqual(
      [],
    );
    // Everything the dialog and the figure name the axis's unit by names the one picked; the page's plot, its own.
    const named = (within: string) => [
      ...new Set(
        [...document.querySelectorAll(`${within} [data-unit-of]`)].map(text),
      ),
    ];
    expect([
      named(".export-dialog .insp"),
      named(".export-dialog .stage-box"),
      named(".plot-card:not(.export-dialog *)"),
    ]).toEqual([["pT"], ["pT"], ["nT"]]);
    expect(all('[aria-label="Axis unit"] option').map(text)).toEqual([
      "Auto",
      "fT",
      "pT",
      "nT",
      "µT",
      "mT",
      "T",
    ]);
    // A range typed is in that unit; one the wrong way round is not taken.
    const bounds = () => copy.pv(id)!.yBounds("shared"),
      had = bounds();
    await set("Range", "typed");
    await set("From", "-500");
    await set("To", "700");
    expect([valueOf("From"), valueOf("To"), bounds()]).toEqual([
      "-500",
      "700",
      [-0.5, 0.7],
    ]);
    await set("To", "-900");
    expect(bounds()).toEqual([-0.5, 0.7]);
    await set("Range", "fit");
    expect(bounds()).not.toEqual([-0.5, 0.7]);
    await set("Range", "plot");
    expect(bounds()).toEqual(had);
    // A colour picked is the copy's.
    await set("Colour of mag.x");
    press(document.querySelectorAll(".swatch-choice")[5]);
    await w.frames(4);
    expect([copy.colors.of("mag.x"), w.host.colors.picked]).toEqual([5, {}]);
    const last = pictured(shown()),
      [file] = await w.save();
    expect(await read(file.blob), "the image saved is the figure shown").toBe(
      last,
    );
    expect(w.state(), "the page as it was").toBe(was);
  });

  it("drags a stacked plot’s signals to reorder its legend and lanes, and no other’s", async () => {
    const keys = ["sine.sine", "aux.triangle", "aux.saw"],
      w = await dialog([keys], { units: { "aux.saw": "psi" } }),
      [copy] = await w.open(...w.ids),
      rows = () => all(".r.sig");
    for (const name of ["Image", "Plot 1", "Legend shown", "Stacked"])
      await set(name);
    /** Drags signal `from` onto signal `to`, and says where the line showed it would land. */
    const drag = async (from: number, to: number) => {
      const row = rows();
      for (const [el, type] of [
        [row[from], "dragstart"],
        [row[to], "dragover"],
      ] as const)
        el.dispatchEvent(new Event(type, { bubbles: true, cancelable: true }));
      await settle();
      const land = row.map((r) =>
        r.matches(".land") ? (r.matches(".after") ? "after" : "before") : "",
      );
      for (const [el, type] of [
        [row[to], "drop"],
        [row[from], "dragend"],
      ] as const)
        el.dispatchEvent(new Event(type, { bubbles: true, cancelable: true }));
      await w.frames(4);
      return land;
    };
    const want = [...keys];
    for (const [from, to] of [
      [2, 0],
      [0, 1],
      [1, 1],
    ]) {
      expect(await drag(from, to)).toEqual(
        want.map((_, i) =>
          i === to && from !== to ? (from < to ? "after" : "before") : "",
        ),
      );
      want.splice(to, 0, ...want.splice(from, 1));
      const pv = copy.pv(copy.id!)!;
      expect([
        rows().map((r) => r.dataset.key),
        all(".stage-box .pinned-legend .row").map((r) => r.dataset.key),
        pv.geo!.lanes.map((l) => pv.yAxes.find((a) => a.lane === l)?.key),
      ]).toEqual([want, want, want]);
    }
    // An axis in a unit the page does not know is offered none.
    for (const [key, known] of [
      ["sine.sine", true],
      ["aux.saw", false],
    ] as const) {
      await set(`Axis of ${key}`);
      expect(!!control("Axis unit"), key).toBe(known);
    }
    await set("Overlay");
    expect([
      rows().some((r) => r.draggable || r.querySelector(".grip")),
      await drag(0, 2),
    ]).toEqual([false, ["", "", ""]]);
    expect(rows().map((r) => r.dataset.key)).toEqual(want);
  });

  it("asks where at the press, then makes the files however long they take behind a bar, and writes them whole; closed, stopped or failed, it leaves the place as it was", async () => {
    const w = await dialog([["sine.sine"], ["aux.saw"]]),
      log: string[] = [],
      feeds: ReadableStreamDefaultController<Uint8Array>[] = [];
    w.answer.mockImplementation(
      async (signal) =>
        new Response(
          new ReadableStream({
            start: (feed) => {
              feeds.push(feed);
              signal?.addEventListener("abort", () =>
                feed.error(new DOMException("aborted", "AbortError")),
              );
            },
          }),
        ),
    );
    let refuse: string | null = null;
    const pick = (kind: string) => {
      log.push(`${kind}, ${w.asked.length} asked`);
      if (refuse) throw new DOMException("no", refuse);
    };
    const file = (name: string) => ({
      name,
      createWritable: async () => ({
        write: async (b: Blob) => void log.push(`${name} ${b.size}`),
        close: async () => {},
      }),
      remove: async () => void log.push("removed"),
    });
    vi.stubGlobal(
      "showSaveFilePicker",
      async ({ suggestedName }: { suggestedName: string }) => {
        pick("file");
        return file(suggestedName);
      },
    );
    vi.stubGlobal("showDirectoryPicker", async () => {
      pick("folder");
      return { getFileHandle: async (name: string) => file(name) };
    });
    const bar = () =>
        all("[role=progressbar]")[0]?.getAttribute("aria-valuenow"),
      feed = async (n: number, bytes: number, end = false) => {
        feeds[n].enqueue(new Uint8Array(bytes));
        if (end) feeds[n].close();
        for (let i = 0; i < 4; i++)
          await new Promise((done) => setTimeout(done));
        await settle();
      };
    /** What was picked and written, and what the notices said, since this was asked last. */
    const since = () =>
      [
        ...log.splice(0),
        ...w.said().map((s) => s.replace(/\d{8}-\d{6}/, "at")),
      ].map((s) => s.replace(/\d{8}-\d{6}/, "at"));
    await w.open(w.ids[0]);
    // Nothing picked, or a window the browser refuses: nothing is made.
    for (const [why, said] of [
      ["AbortError", []],
      ["SecurityError", ["Could not save: no"]],
    ] as const) {
      refuse = why;
      await set("Save data…");
      expect([since(), w.asked.length, bar(), !!control("Save data…")]).toEqual(
        [["file, 0 asked", ...said], 0, undefined, true],
      );
    }
    refuse = null;
    // Stopped, then failed, partway: the file picked goes.
    await set("Save data…");
    await feed(0, 1000);
    expect([since(), control("Save data…")]).toEqual([
      ["file, 0 asked"],
      undefined,
    ]);
    await set("Cancel");
    await settle();
    expect([since(), bar(), !!control("Save data…")]).toEqual([
      ["removed"],
      undefined,
      true,
    ]);
    await set("Save data…");
    await feed(1, 1000);
    feeds[1].error(new Error("the hub went away"));
    await feed(0, 0)
      .catch(() => new Promise((done) => setTimeout(done, 5)))
      .then(settle);
    expect([since(), bar()]).toEqual([
      ["file, 1 asked", "removed", "Could not export: the hub went away"],
      undefined,
    ]);
    // Made, over longer than a press lets a browser open a window, and written once whole.
    await set("Save data…");
    await feed(2, 5000);
    const part = Number(bar());
    expect([part > 0 && part < 97, text(all(".prog span")[0])]).toEqual([
      true,
      "5 kB",
    ]);
    w.time.advance(6500);
    expect(since()).toEqual(["file, 2 asked"]);
    await feed(2, 44, true);
    expect([since(), all("*")]).toEqual([
      ["twinleaf-at.csv 5044", "Saved twinleaf-at.csv, 5 kB"],
      [],
    ]);
    // Several go into a folder.
    await w.open(...w.ids);
    await set("Save data…");
    await feed(3, 1000, true);
    await feed(4, 2000, true);
    expect([since(), all("*")]).toEqual([
      [
        "folder, 3 asked",
        "twinleaf-at-sine.sine.csv 1000",
        "twinleaf-at-aux.saw.csv 2000",
        "Saved 2 files, 3 kB",
      ],
      [],
    ]);
    // Closed while it makes them: it stops.
    await w.open(...w.ids);
    await set("Save data…");
    w.page.exporting = null;
    await settle();
    await feed(5, 0).catch(settle);
    expect([since(), w.asked.length]).toEqual([["folder, 5 asked"], 6]);
  });

  it("writes a capture’s shots, as the plot showed them as the dialog opened, as CSV alone, beside the hub’s files, and its image", async () => {
    const w = await dialog([["sine.sine"], ["aux.saw"]]),
      { hub, host } = w,
      [id, other] = w.ids,
      key = keyOf("sine.sine.capture");
    /** The hub sends shot `number`, of 40 values. */
    const shot = (number: number) =>
      hub.binary(
        encodeCapture({
          route: "/",
          rpc: "sine.sine.capture",
          number,
          type: 0x42,
          calibration: 1,
          x0: 0,
          dx: 1e-3,
          name: "sine.sine",
          units: "V",
          xName: "Time",
          xUnits: "s",
          elements: Float32Array.from({ length: 40 }, (_, i) => number * i),
        }),
      );
    asKind(w.page, id, "capture", { shotCount: 4 });
    for (const n of [2, 3, 4, 5]) shot(n);
    const capture = hub.session.captures.find((c) => c.key === key)!,
      name = expect.stringMatching(
        /^twinleaf-\d{8}-\d{6}-capture_sine\.sine\.capture\.csv$/,
      );
    for (const [mode, samples] of [
      ["overlay", "160"],
      ["average", "40"],
      ["latest", "40"],
    ] as const) {
      host.commands.run("captureShots", { on: id, how: { to: mode } });
      await w.open(id);
      expect(files()).toEqual([
        [name, "sine.sine", samples, expect.any(String)],
      ]);
      expect([
        valueOf("Format"),
        all("[value=h5]").map((o) => [text(o), o.matches(":disabled")]),
        control("Time"),
      ]).toEqual(["csv", [["HDF5: not of a capture", true]], undefined]);
      // A shot that comes while the dialog is open is in no file.
      const held = capture.shots.slice();
      shot(held.at(-1)!.number + 1);
      const [file] = await w.save();
      expect(await read(file.blob)).toBe(
        shotsCsv(capture, held, mode, 4, "test /"),
      );
    }
    // With a time plot ticked too the hub's file is CSV as well; with the capture unticked, HDF5 may be picked.
    await w.open(id, other);
    expect([
      valueOf("Format"),
      !!control("Time"),
      files().map((f) => f[1]),
    ]).toEqual(["csv", true, ["aux.saw", "sine.sine"]]);
    expect(all(".thumb small").map(text), "each plot by what it shows").toEqual(
      ["sine.sine", "aux.saw"],
    );
    await set("Include plot 1");
    await set("Format", "h5");
    await set("Include plot 1");
    expect(valueOf("Format")).toBe("csv");
    await set("Include plot 1");
    await w.save();
    expect(w.asked.map((a) => [a.format, a.ids])).toEqual([["h5", "1"]]);
    await w.open(id);
    for (const [name, value] of [
      ["Image"],
      ["Shape", "custom"],
      ["Width", "480"],
      ["Height", "300"],
    ])
      await set(name, value);
    await w.frames(3);
    const last = pictured(
      document.querySelector<HTMLCanvasElement>(".stage-shown")!,
    );
    expect([
      control("X axis shows")?.matches(":disabled"),
      last.includes('"fillText","'),
    ]).toEqual([true, true]);
    const [image] = await w.save();
    expect([image.name.endsWith(".png"), await read(image.blob)]).toEqual([
      true,
      last,
    ]);
  });
});
