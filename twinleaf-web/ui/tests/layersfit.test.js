// Every popup layer fits in the window, whatever its size. A menu, a popover
// or the command palette that is taller than the room it has stays inside and
// scrolls within itself; a tooltip stays inside wherever its button is and
// whatever it says, and wraps no narrower than it must. All are on one page,
// where something reaches past the window's edge throughout, as a layer may
// for a frame while it is placed: it brings the page no scroll bars.
import { afterAll, expect, it } from "vitest";
import { commands, page as browser } from "vitest/browser";
import { mount, unmount } from "svelte";
import { MENUS, click, menuPage, settle } from "./harness/menus.js";
import {
  OPEN,
  centre,
  clickOn,
  closeAll,
  pressKey,
  rested,
  until,
} from "./harness/page.js";
import TipStage from "./harness/TipStage.svelte";
import { TIP_EDGE } from "../src/lib/components/ui/tooltip/tooltip-content.svelte";
import { message } from "./fixtures/hub.js";

/** The window heights a layer is tried at, and the sizes a tooltip is: the page's, a small window's and two phones'. */
const SHORT = [420, 300],
  SIZES = [
    [1200, 900],
    [700, 500],
    [360, 640],
    [320, 568],
  ];
/** Each layer, as a person opens it. */
const LAYERS = {
  "the plot menu": (page) => MENUS["the plot menu"](page, page.ids[0]),
  "the Layout dropdown": (page) => MENUS["the Layout dropdown"](page),
  "the File dropdown": (page) => MENUS["the File dropdown"](page),
  "the display settings": () =>
    click(
      centre(document.querySelector('button[aria-label="Display settings"]')),
    ),
  "the command palette": () => pressKey("Control+k"),
};
const layers = () =>
  [...document.querySelectorAll(`${OPEN}, [role=dialog]`)].filter(
    (el) => el.dataset.state !== "closed",
  );
const tip = () => document.querySelector("[data-slot=tooltip-content]");
/** The least width a tooltip of more than one line fills, in px, where the window has the room. */
const TIP_LEAST = 200;
/** Where a tooltip's button is, as shares of the window: each edge, then each corner, half of them at each size; and what it says: a word, as much as the History popover's, more, and one long word. */
const PLACES = [
  [1, 0.5],
  [1, 1],
  [0, 0.5],
  [0, 0],
  [0.5, 0],
  [1, 0],
  [0.5, 1],
  [0, 1],
];
const TEXTS = [
  "Hide",
  "211 kB/s coming in. Holding 758.9 MB, 60 min of each stream.",
  Array(40).fill("stream.").join(" "),
  "/vmr0/ch1/stream/x-axis-field",
];

/** Whether `el`, once it rests, is inside the window, and the page is as big as the window, with no scroll bars. */
async function fits(el) {
  expect(
    await rested(() => JSON.stringify(el().getBoundingClientRect())),
    "it comes to rest",
  ).toBe(true);
  const { left, top, right, bottom } = el().getBoundingClientRect(),
    root = document.documentElement,
    over = Math.max(-left, -top, right - innerWidth, bottom - innerHeight);
  expect(
    [over <= 1, root.clientWidth, root.clientHeight],
    `“${el().textContent.trim().slice(0, 40)}”, ${over} px past the edge of ${innerWidth} × ${innerHeight}`,
  ).toEqual([true, innerWidth, innerHeight]);
}

/** Makes the window this big, and waits for the plots to fit it. */
async function size(width, height) {
  await browser.viewport(width, height);
  expect(
    await rested(
      () =>
        JSON.stringify(
          [...document.querySelectorAll(".leaf canvas")].map((el) => [
            el.width,
            el.height,
          ]),
        ),
      12,
    ),
    "the plots come to rest",
  ).toBe(true);
}

afterAll(() => browser.viewport(1200, 900));

it("a popup layer stays inside the window at any size, and reaches past its edge without a scroll bar for the page", async () => {
  const page = await menuPage(),
    past = document.body.appendChild(document.createElement("div"));
  let scrolled = 0,
    wrapped = 0;
  past.style.cssText =
    "position: absolute; left: calc(100vw - 19px); top: calc(100vh - 19px); width: 300px; height: 300px; pointer-events: none;";
  try {
    for (const height of SHORT) {
      await size(1200, height);
      for (const [name, open] of Object.entries(LAYERS)) {
        await open(page);
        expect(await until(() => layers().length, 2000), `${name} opens`).toBe(
          true,
        );
        for (const el of layers()) {
          await fits(() => el);
          // What does not fit can be reached: the layer, or a list in it, scrolls.
          const taller = [el, ...el.querySelectorAll("*")]
            .filter(
              (e) => e.scrollHeight > e.clientHeight + 1 && e.clientHeight > 40,
            )
            .map((e) => getComputedStyle(e).overflowY);
          if (taller.includes("hidden"))
            expect(taller.join(), `${name}, ${height} px`).toMatch(
              /auto|scroll/,
            );
          scrolled += /auto|scroll/.test(taller);
        }
        if (name === "the command palette") await pressKey("Escape");
        else await closeAll();
        await until(() => !layers().length, 2000);
      }
    }
    for (const [k, [width, height]] of SIZES.entries()) {
      await size(width, height);
      for (const [i, [x, y]] of PLACES.filter(
        (_, i) => i % 2 === k % 2,
      ).entries()) {
        const text = TEXTS[(i + k + (k >> 1)) % TEXTS.length],
          stage = mount(TipStage, {
            target: document.body,
            props: { text, left: x * (width - 16), top: y * (height - 16) },
          });
        await settle(1);
        await commands.mouse([
          ["move", x * (width - 16) + 8, y * (height - 16) + 8],
        ]);
        expect(await until(tip, 2000), "the tooltip opens").toBe(true);
        await fits(tip);
        const css = getComputedStyle(tip()),
          { width: wide, height: tall } = tip().getBoundingClientRect();
        if (
          tall - parseFloat(css.paddingTop) - parseFloat(css.paddingBottom) >
          1.5 * parseFloat(css.lineHeight)
        )
          expect(
            wide,
            `“${text}” in ${width} px, wrapped`,
          ).toBeGreaterThanOrEqual(
            (wrapped++, Math.min(TIP_LEAST, width - 2 * TIP_EDGE)),
          );
        unmount(stage);
        await commands.mouse([["move", width / 2, height / 2]]);
        await until(() => !tip(), 2000);
      }
      // The History popover's tooltip, while what it says changes.
      const memory = (rate) =>
        page.hub.text(
          message("memory", {
            bytes: 758.9e6,
            seconds: 3600,
            max_age: 3600,
            rate,
            oldest: { 0: 0 },
          }),
        );
      memory(211e3);
      await settle();
      await clickOn(document.querySelector(".status-bar .history"));
      const info = () =>
        document.querySelector("[data-slot=popover-content] .info");
      expect(await until(info, 2000), "the History popover opens").toBe(true);
      expect(
        await rested(() => JSON.stringify(info().getBoundingClientRect())),
        "the History popover comes to rest",
      ).toBe(true);
      await commands.mouse([["move", ...centre(info())]]);
      expect(await until(tip, 2000), "its tooltip opens").toBe(true);
      for (const rate of [9.9e9, 1]) {
        memory(rate);
        await settle();
        await fits(tip);
      }
      await closeAll();
    }
  } finally {
    past.remove();
    page.dispose();
  }
  expect(
    [scrolled, wrapped].map((n) => n > 0),
    "seen: a layer that scrolls, a tooltip that wraps",
  ).toEqual([true, true]);
}, 120_000);
