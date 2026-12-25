// What only a browser can tell of a picture of a plot and of the export
// dialog: that a paused copy's picture, a thumbnail, the figure and the
// image saved or copied are the plot as the page draws it, that its legend
// and its cursors' readout drag on the figure and never lie over each other,
// that the dialog fits a small window and Tab reaches every control, and
// where the keys go. What it shows, asks and saves is
// src/lib/ExportDialog.test.ts's, and a copy on its stage
// src/lib/PlotStage.test.ts's.
import { afterEach, describe, expect, it, vi } from "vitest";
import { commands, page as browser } from "vitest/browser";
import fc from "fast-check";
import { flushSync, mount, unmount } from "svelte";
import Stage from "./harness/Stage.svelte";
import {
  centre,
  clickOn,
  drawLines,
  focusPage,
  glide,
  holdHistory,
  leafOf,
  mountPage,
  pickItem,
  plotMenu,
  pressKey,
  rested,
  settle,
  until,
  withExamples,
} from "./harness/page.js";
import { plotIds } from "../src/lib/layout.ts";
import { colors } from "../src/lib/colors.svelte.ts";
import { prefs } from "../src/lib/prefs.svelte.ts";
import { theme } from "../src/lib/plot.ts";

/** How far apart, of 255, a channel of a pixel of two pictures of one plot may be: a line's edge is rounded by where on the page the plot is. */
const SAME = 10;
/** The mean difference of a channel, of 255, the figure shown and its file scaled to it may have. */
const LIKENESS = 6;
/** How far, of 255, a pixel may be from a trace's colour and be of it. */
const OF_IT = 40;

/** The page mounted, its plots, and the first one's last copy. */
let page, ids, copy;
afterEach(async () => {
  vi.restoreAllMocks();
  page.dispose();
  prefs.setTheme("system");
  await browser.viewport(1200, 900);
});
/** Waits until the y axes of `host`'s plot `id` have eased to what they fit. */
const eased = (host, id) =>
  rested(() =>
    host
      .pv(id)
      .yAxes.map((a) => host.pv(id).yBounds(a.key))
      .join(),
  );
/** The page with a plot of two signals, with X cursors, and one of a third under it, both paused, on a hub holding what they show, few enough rows that every window read has each. */
async function mounted() {
  page = await mountPage(
    [["sine.sine", "aux.triangle"], ["aux.saw"]],
    "rows",
    0,
    ["sine.sine", "aux.triangle", "aux.saw"],
  );
  const { now } = holdHistory(page, { history: 10 }),
    { plots } = page,
    made = plots.copy.bind(plots);
  await settle();
  ids = plotIds(page.ws.layout);
  page.history.group("Prepare", () =>
    page.ws.setPlot(ids[0], { cursors: { x: { a: now - 8, b: now - 6 } } }),
  );
  for (const id of ids) plots.commands.run("pause", { on: id });
  vi.spyOn(plots, "copy").mockImplementation((id) => {
    const c = made(id);
    if (id === ids[0]) copy = c;
    return c;
  });
  await focusPage();
  for (const id of ids) await eased(plots, id);
}
const all = (selector) => [
  ...document.querySelectorAll(`.export-dialog[data-state=open] ${selector}`),
];
/** The dialog's control that is labelled, or else reads, `name`. */
const control = (name) =>
  all("button, input, select").find(
    (el) => (el.ariaLabel ?? el.textContent.trim()) === name,
  );
const press = async (name) => {
  await clickOn(control(name));
  return await settle();
};
/** Opens the dialog from the first plot's menu with both plots selected, and waits until its figure is drawn. */
async function open() {
  page.ws.selection.only(ids);
  flushSync();
  await plotMenu(ids[0]);
  await pickItem("Export");
  await drawn();
}
/** Waits until the figure shows the first plot's copy drawn, its windows read. */
async function drawn() {
  expect(
    await until(
      () =>
        all(".stage-shown").length &&
        copy.registry.size &&
        !page.hub.session.reading(copy.id),
    ),
    "the figure drawn",
  ).toBe(true);
  await settle(6);
}

const pixels = (c, x = 0, y = 0, w = c.width, h = c.height) =>
  c.getContext("2d").getImageData(x, y, w, h).data;
/** `source`, an image, drawn `w` by `h` on a canvas. */
function scaled(source, w, h) {
  const c = document.createElement("canvas");
  [c.width, c.height] = [w, h];
  const ctx = c.getContext("2d");
  ctx.imageSmoothingQuality = "high";
  ctx.drawImage(source, 0, 0, w, h);
  return c;
}
/** The pixels of canvases `a` and `b`, of one size, that differ by more than SAME in a channel, as [x, y]. */
function differing(a, b) {
  const [p, q] = [pixels(a), pixels(b)],
    out = [];
  for (let i = 0; i < p.length; i += 4)
    if ([0, 1, 2, 3].some((c) => Math.abs(p[i + c] - q[i + c]) > SAME))
      out.push([(i / 4) % a.width, Math.floor(i / 4 / a.width)]);
  return out;
}
/** The share of canvas `c`'s pixels in the colour of trace colour `n` in the look `dark` or not. */
function share(c, n, dark = prefs.dark) {
  const p = pixels(c),
    rgb = theme(dark).tracesRgba[n].map((v) => v * 255);
  let hit = 0;
  for (let i = 0; i < p.length; i += 4)
    if ([0, 1, 2].every((k) => Math.abs(p[i + k] - rgb[k]) <= OF_IT)) hit++;
  return hit / (p.length / 4);
}

describe("a picture of a plot", () => {
  it("is the plot as the page draws it: its copy’s, its thumbnail, the figure in a look of its own, the image saved, finer, and the one copied", async () => {
    // Few pixels: the lines are drawn in software.
    drawLines();
    await browser.viewport(900, 640);
    prefs.setTheme("light");
    await mounted();
    const [id] = ids,
      { plots } = page,
      button = () => leafOf(id).querySelector(".plot-actions > .copy-image"),
      look = () => getComputedStyle(button());
    // Copy image, shown and pressed only while the pointer is on the plot.
    const written = [];
    vi.spyOn(navigator.clipboard, "write").mockImplementation(
      async ([item]) =>
        void written.push(
          await createImageBitmap(await item.getType("image/png")),
        ),
    );
    expect(
      await until(
        () => look().opacity === "0" && look().pointerEvents === "none",
      ),
      "no button while the pointer is away",
    ).toBe(true);
    const still = plots.picture(id);
    await commands.mouse([
      ["move", ...centre(leafOf(id).querySelector(".plot-body"))],
    ]);
    expect(
      await until(() => look().opacity === "1"),
      "a button while it is on the plot",
    ).toBe(true);
    await clickOn(button());
    await plotMenu(id);
    await pickItem("Copy image");
    expect(
      await until(() => written.length === 2),
      "copied from the button and from the menu",
    ).toBe(true);
    for (const image of written)
      expect(
        differing(scaled(image, image.width, image.height), still),
      ).toEqual([]);

    // A copy on a stage of the plot's size, at the same fraction of a pixel on the page, as both draw on its pixel grid; ended, its GL context is given back.
    const { left, top, width, height } = leafOf(id)
        .querySelector(".plot-body")
        .getBoundingClientRect(),
      twin = plots.copy(id),
      target = document.body.appendChild(document.createElement("div"));
    await focusPage();
    const stage = mount(Stage, {
      target,
      props: {
        host: twin,
        id: twin.id,
        width,
        height,
        pixelRatio: window.devicePixelRatio,
        left: 8 + (left % 1),
        top: 8 + (top % 1),
      },
    });
    await settle(6);
    // Its y axis fitted to its own window, as the plot's is, not to what it drew before that was read.
    twin.commands.run("fitY", { on: twin.id });
    await settle();
    const own = twin.picture(twin.id),
      { gl } = twin.renderer;
    await unmount(stage);
    twin.dispose();
    target.remove();
    expect([differing(own, still), gl.isContextLost()]).toEqual([[], true]);

    const keys = ["sine.sine", "aux.triangle"].map((k) => colors.of(k));
    await open();
    for (const [i, img] of all(".thumb img").entries()) {
      await img.decode();
      for (const n of i ? [colors.of("aux.saw")] : keys)
        expect(
          share(scaled(img, img.naturalWidth, img.naturalHeight), n),
          `thumbnail ${i + 1}: its pixels in colour ${n}`,
        ).toBeGreaterThan(0.01);
    }
    const figure = () => all(".stage-shown")[0],
      shown = () => scaled(figure(), figure().width, figure().height);
    await press("Image");
    await drawn();
    // The legend, where the figure's handle on it is, and nowhere else.
    await press("Plot 1");
    const bare = shown();
    await press("Legend shown");
    expect(await until(() => all("[data-handle=legend]").length)).toBe(true);
    await settle(6);
    const [at, on] = [figure(), all("[data-handle=legend]")[0]].map((el) =>
        el.getBoundingClientRect(),
      ),
      k = window.devicePixelRatio,
      changed = differing(shown(), bare).map(
        ([x, y]) =>
          x / k >= on.left - at.left - 2 &&
          x / k <= on.right - at.left + 2 &&
          y / k >= on.top - at.top - 2 &&
          y / k <= on.bottom - at.top + 2,
      );
    expect([
      changed.length > (on.width * on.height * k * k) / 8,
      changed.every(Boolean),
    ]).toEqual([true, true]);
    // A title, a colour picked, and the other look: the figure's traces and background, its title's band's too, and the image's, finer.
    control("Title").value = "A title";
    control("Title").dispatchEvent(new Event("input", { bubbles: true }));
    await press("Colour of sine.sine");
    await until(() => document.querySelector(".swatch-choice"));
    await clickOn(document.querySelectorAll(".swatch-choice")[6]);
    await until(() => !document.querySelector("[data-slot=popover-content]"));
    for (const name of ["Include plot 2", "All", "Dark", "in"])
      await press(name);
    for (const [name, value] of [
      ["Shape", "std"],
      ["Width", 4],
      ["Resolution", 200],
    ]) {
      control(name).value = value;
      control(name).dispatchEvent(new Event("change", { bubbles: true }));
      await settle();
    }
    await drawn();
    const saved = [];
    vi.spyOn(HTMLCanvasElement.prototype, "toBlob").mockImplementation(
      function (done, type) {
        saved.push(scaled(this, this.width, this.height));
        done(new Blob(["x"], { type }));
      },
    );
    vi.spyOn(window, "showSaveFilePicker").mockImplementation(async () => ({
      createWritable: async () => ({
        write: async () => {},
        close: async () => {},
      }),
    }));
    const last = shown();
    await press("Save image…");
    expect(await until(() => !all("*").length), "saved").toBe(true);
    const [first] = saved,
      small = scaled(first, last.width, last.height),
      [p, q] = [pixels(small), pixels(last)];
    expect([saved.length, first.width, first.height]).toEqual([1, 800, 600]);
    expect(
      p.reduce((n, v, i) => n + Math.abs(v - q[i]), 0) / p.length,
      "the file scaled to the figure",
    ).toBeLessThan(LIKENESS);
    expect([...pixels(first, 1, 1, 1, 1)].slice(0, 3)).toEqual(
      theme(true)
        .bgRgba.slice(0, 3)
        .map((v) => Math.round(v * 255)),
    );
    for (const [n, there] of [
      [6, true],
      [keys[1], true],
      [keys[0], false],
    ])
      expect(share(first, n, true) > 0.002, `colour ${n} in the image`).toBe(
        there,
      );
  }, 120_000);
});

describe("the export dialog", () => {
  it("moves the legend and the readout by dragging them or picking a place, never one over the other, fits a 900 × 600 window, every control reached by Tab, and keeps the keys and gives them back", async () => {
    await mounted();
    await open();
    for (const name of ["Image", "Plot 1", "Legend shown"]) await press(name);
    // Picked in any order, neither lies over the other, and the one picked last is where it was picked.
    const plot = () => copy.plot(copy.id),
      place = fc.record({
        x: fc.constantFrom(0, 0.5, 1),
        y: fc.constantFrom(0, 0.5, 1),
      }),
      named = ({ x, y }) =>
        `${["top", "middle", "bottom"][y * 2]} ${["left", "centre", "right"][x * 2]}`;
    await fc.assert(
      fc.asyncProperty(
        place,
        place,
        fc.boolean(),
        async (legend, readout, last) => {
          const [l, c] = [named(legend), named(readout)],
            picks = [l[0].toUpperCase() + l.slice(1), `Cursors ${c}`];
          for (const name of last ? picks.reverse() : picks) {
            control(name).click();
            await settle();
          }
          const [p, q] = [".pinned-legend", ".cursor-readout"].map((s) =>
            all(`.stage-box ${s}`)[0].getBoundingClientRect(),
          );
          expect(
            [
              p.left < q.right &&
                q.left < p.right &&
                p.top < q.bottom &&
                q.top < p.bottom,
              last ? plot().legendAt : plot().readoutAt,
            ],
            `${picks}`,
          ).toEqual([false, last ? legend : readout]);
        },
      ),
      withExamples([
        [{ x: 0, y: 0 }, { x: 0, y: 0 }, true],
        [{ x: 1, y: 0 }, { x: 1, y: 0 }, false],
        [{ x: 0.5, y: 0.5 }, { x: 0.5, y: 0.5 }, true],
      ]),
    );
    // Dragged on the figure, each stays where it is let go, or snaps to the corner it is let go near or past.
    const shown = all(".stage-shown")[0].getBoundingClientRect(),
      handle = (name) => centre(all(`[data-handle=${name}]`)[0]);
    await press("Cursors middle right");
    await press("Bottom left");
    await settle(6);
    const [x, y] = handle("legend");
    await press("Top left");
    for (const [name, end, corner] of [
      ["legend", [x + 90, y - 60]],
      ["legend", [x + 4, y - 4], "Bottom left"],
      [
        "readout",
        [shown.right + 20, shown.bottom + 20],
        "Cursors bottom right",
      ],
    ]) {
      await settle(6);
      const from = handle(name);
      await commands.mouse([
        ["move", ...from],
        ["down"],
        ...glide(from, end, 6),
        ["up"],
      ]);
      await settle(6);
      expect(
        [
          copy.history.undos.at(-1).label,
          corner
            ? control(corner).ariaPressed
            : handle(name).every((v, i) => Math.abs(v - end[i]) < 2),
        ],
        `the ${name} let go at ${end}`,
      ).toEqual([`Move the ${name}`, corner ? "true" : true]);
    }
    // In a small window.
    await browser.viewport(900, 600);
    for (const names of [["Data"], ["Image", "All"], ["Image", "Plot 1"]]) {
      for (const name of names) await press(name);
      const r = all(".dhead")[0].parentElement.getBoundingClientRect(),
        insp = all(".insp")[0],
        where = names.join();
      expect(
        [
          r.left >= 0,
          r.top >= 0,
          r.right <= 900,
          r.bottom <= 600,
          document.scrollingElement.scrollHeight <= 600,
        ],
        `${where}: within the window`,
      ).toEqual([true, true, true, true, true]);
      if (names.length > 1)
        expect(
          [
            insp.scrollHeight > insp.clientHeight,
            getComputedStyle(insp).overflowY,
          ],
          `${where}: the inspector scrolls`,
        ).toEqual([true, "auto"]);
      const left = new Set(
        all(":is(button, input, select):not(:disabled)").filter(
          (el) => el.checkVisibility() && !el.closest(".plot-stage"),
        ),
      );
      control(names[0]).focus();
      for (let n = left.size + 4; n > 0 && left.size; n--) {
        await pressKey("Tab");
        left.delete(document.activeElement);
      }
      expect(
        [...left].map((el) => el.ariaLabel ?? el.textContent.trim()),
        `${where}: controls Tab never reached`,
      ).toEqual([]);
    }
    // The legend's column and the cursors', side by side, nothing in either cut.
    const [a, b] = all(".overlay").map((c) => [
      c.getBoundingClientRect().top,
      c.scrollWidth <= c.clientWidth,
      c.querySelector(".chips").getBoundingClientRect().bottom >
        c.querySelector(".nine").getBoundingClientRect().top,
    ]);
    expect([Math.abs(a[0] - b[0]) < 1, ...a.slice(1), ...b.slice(1)]).toEqual([
      true,
      true,
      true,
      true,
      true,
    ]);
    // Past what this browser draws.
    await press("All");
    control("Width").value = 100_000;
    control("Width").dispatchEvent(new Event("change", { bubbles: true }));
    expect(
      await until(
        () =>
          all("[role=alert]")[0]?.textContent === "Too large for this browser",
      ),
    ).toBe(true);
    // A key pressed in it is not the page's; Escape ends it and its copies, and the keys are the plot's again.
    page.ws.selection.only(ids);
    await pressKey("l");
    await pressKey("Escape");
    expect(
      await until(() => !document.querySelector(".export-dialog")),
      "closed",
    ).toBe(true);
    await settle(4);
    expect([
      page.hub.session.windows.has(copy.id),
      page.ws.plots[ids[0]].legend,
      leafOf(ids[0]).contains(document.activeElement),
    ]).toEqual([false, false, true]);
  }, 120_000);
});
