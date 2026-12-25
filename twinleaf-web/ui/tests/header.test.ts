// A plot's header, as only a browser can tell: its row of chips, the dashes
// under a row that runs past an edge, and the + after the last chip, over
// random runs of what changes them, on one page. Signals come, go, are hidden
// and reordered, and are dragged with the real mouse, resting on the chip
// rows and plots on the way; the plot and the chips get wider and narrower,
// and the row is scrolled. `checkHeader` says what holds of every plot's
// header after each step.
import { afterAll, beforeAll, expect, it } from "vitest";
import { flushSync } from "svelte";
import { commands } from "vitest/browser";
import fc from "fast-check";
import { openMenu } from "./harness/menus.js";
import {
  centre,
  clickOn,
  closeAll,
  dropped,
  feed,
  frames,
  glide,
  leafOf,
  mountPage,
  pressKey,
  settle,
  until,
  withExamples,
} from "./harness/page.js";
import { plotIds } from "../src/lib/layout.ts";
import { STEP } from "../src/lib/moves.ts";
import { chip } from "../src/lib/tabs.ts";
import type { Item, Plot } from "../src/lib/tabs.ts";

/** Signals of names six letters long, one, and up to 22, and one that only a drag from the Signals list gives a plot. */
const named = (n: number, letters: (i: number) => number, from: number) =>
  Array.from(
    { length: n },
    (_, i) =>
      `dev.${"signalnamewithmanyparts".slice(0, letters(i))}${from + i}`,
  );
const L = named(14, () => 6, 0),
  S = named(14, () => 1, 20),
  POOL = [...L, ...S, ...named(10, (i) => 4 + 2 * i, 40)],
  SPARE = "dev.spare";

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLElement>(selector),
];
const box = (el: Element) => el.getBoundingClientRect();
/** The page, and the first of its plots, which the steps change. */
let page: Awaited<ReturnType<typeof mountPage>>,
  id = "";
beforeAll(async () => {
  page = await mountPage([L.slice(0, 2), [L[13]], [L[2]]], "rows", 0, [
    ...POOL,
    SPARE,
  ]);
  feed(page.hub);
  await settle();
});
afterAll(() => page.dispose());
const plots = (): Plot[] =>
  plotIds(page.ws.layout).map((id) => page.ws.plots[id]);
const edit = (fields: Partial<Plot>) =>
  page.history.group("Change", () => page.ws.setPlot(id, fields));
const sized = (flex: string, maxWidth = "") =>
  Object.assign(leafOf(id).querySelector(".plot-card").style, {
    flex,
    maxWidth,
  });

/** The parts of plot `of`'s header: its row, the part of it, `shows`, that shows chips, its chips, its dashes and the strip they are in. */
function parts(of = id) {
  const head = all(".plot-head", leafOf(of))[0],
    row = all(".trace-zone", head)[0],
    b = box(row),
    strip = head.querySelector(".chip-dashes");
  // The row keeps room at its right end for the +, where chips scrolled under it are masked out.
  const shows = {
    left: b.left,
    right: b.right - (parseFloat(row.style.getPropertyValue("--add")) || 0),
  };
  return {
    head,
    row,
    shows,
    strip,
    chips: all(":scope > .trace-chip", row),
    dashes: all(".chip-dash", head),
    plus: all(".add-signal", head)[0],
    actions: box(head.querySelector(".plot-actions")!),
  };
}
type Parts = ReturnType<typeof parts>;
type Side = Pick<DOMRect, "left" | "right">;
const span = (c: Side, by: Side) =>
  Math.max(0, Math.min(c.right, by.right) - Math.max(c.left, by.left));
/** Whether `chip` is wholly within the part of the row that shows, or, wider than it, fills it. */
const wholly = (chip: Element, { shows }: Parts) =>
  Math.abs(
    span(box(chip), shows) -
      Math.min(box(chip).width, shows.right - shows.left),
  ) < 1;
/** Whether each chip is in view, as a person would say it: most of its width clear of the fades at the row's edges, or covering most of the row, or, failing any such, holding as much of the row as any chip does. */
function inView({ chips, row, shows }: Parts) {
  const fade = parseFloat(getComputedStyle(row).getPropertyValue("--fade"));
  const clear = {
    left: shows.left + (row.matches(".more-left") ? fade : 0),
    right: shows.right - (row.matches(".more-right") ? fade : 0),
  };
  const held = chips.map((c) => span(box(c), shows)),
    most = Math.max(...held);
  return chips.map(
    (c, i) =>
      span(box(c), clear) >= box(c).width / 2 ||
      held[i] >= (shows.right - shows.left) / 2 ||
      (most > 0 && held[i] >= most - 0.5),
  );
}
/** What the runs met: each step, and each way a row stood. */
const met = new Set<string>();
const meet = (what: string, is: unknown = true) => is && met.add(what);

/** What holds of `plot`'s header at any time. */
function checkHeader(plot: Plot, where: string) {
  const p = parts(plot.id),
    { head, row, shows, strip, chips, dashes, actions } = p,
    r = box(row),
    h = box(head),
    plus = box(p.plus);
  const past = row.scrollWidth > row.clientWidth + 1,
    over = past && chips.length > 0;
  expect(
    chips.map((c) => c.id),
    `${where}: a chip for each signal, in order`,
  ).toEqual(plot.items.map((i) => `chip-${i.id}`));
  expect(
    [h.height, !!strip],
    `${where}: the header as high with dashes as without, and dashes only under a row of chips that runs past an edge`,
  ).toEqual([28, over]);
  // The +: within the chips' gap after the last chip, or the text an empty row shows; or, while the row runs past its end, in the room at its end.
  const last = [...chips, ...all(".trace-empty", row)].at(-1)!,
    after = plus.left - box(last).right;
  expect(
    past
      ? plus.left >= shows.right - 0.5 && plus.right <= r.right + 0.5
      : after >= -0.5 &&
          after <= parseFloat(getComputedStyle(row).columnGap) + 0.5,
    `${where}: the + at ${plus.left}, ${after} px after the last chip, of a row at ${r.left} to ${r.right} showing to ${shows.right}`,
  ).toBe(true);
  // On no dash, and, in a header that holds what it has, before the actions, which keep to its right end.
  const s = strip && box(strip),
    end = h.right - parseFloat(getComputedStyle(head).paddingRight);
  expect(
    !!s &&
      s.bottom > plus.top + 0.5 &&
      plus.bottom > s.top + 0.5 &&
      dashes.some(
        (d) =>
          span(box(d), {
            left: Math.max(s.left, plus.left),
            right: Math.min(s.right, plus.right),
          }) > 0.5,
      ),
    `${where}: the + on a dash`,
  ).toBe(false);
  if (Math.max(actions.right, plus.right) <= end + 0.5)
    expect(
      [plus.right <= actions.left + 0.5, Math.abs(actions.right - end) < 1],
      `${where}: the + before the actions, at the header's right end`,
    ).toEqual([true, true]);
  (meet(over ? "runs past an edge" : "fits"), meet("empty", !chips.length));
  if (!s) return;
  // One dash for each signal, in its colour, dim exactly while its chip is out of view, and one lit while the row shows any.
  const seen = inView(p),
    colour = (el: Element, of?: string) =>
      getComputedStyle(el, of).backgroundColor;
  expect(
    dashes.map((d) => [
      d.dataset.key,
      colour(d, "::after"),
      getComputedStyle(d, "::after").opacity,
      getComputedStyle(d).opacity,
    ]),
    `${where}: its dashes, for chips at ${chips.map((c) => `${Math.round(box(c).left)}..${Math.round(box(c).right)}`)} of ${JSON.stringify(shows)}`,
  ).toEqual(
    chips.map((c, i) => [
      c.dataset.key,
      colour(c.querySelector(".swatch i")!),
      seen[i] ? "1" : "0.25",
      getComputedStyle(c).opacity,
    ]),
  );
  expect(seen, `${where}: a dash lit`).toContain(true);
  // Under the row, none narrower than 4 px, all of them showing or the strip fading at its end.
  const fits = dashes.length * 7 - 3 <= s.width;
  expect(
    [
      s.left >= r.left &&
        s.right <= r.right &&
        s.top >= r.bottom - 2 &&
        s.bottom <= h.bottom + 1,
      dashes.every((d) => box(d).width >= 4),
      strip.matches(".crowded"),
      !fits || box(dashes.at(-1)!).right <= s.right + 0.5,
    ],
    `${where}: ${dashes.length} dashes in ${s.width} px`,
  ).toEqual([true, true, !fits, true]);
  (meet("a chip out of view", seen.includes(false)),
    meet("dashes crowded", !fits),
    meet("no chip wholly in view", !chips.some((c) => wholly(c, p))),
    meet(
      "a chip lit, cut at an edge",
      chips.some((c, i) => !wholly(c, p) && seen[i]),
    ));
}

/** What a person does: `t`, a row of PLAY; what `of`, where not left to `n`; and what `n` and `m` pick: a signal, a plot, a place across. */
interface Step {
  t: string;
  of: string;
  n: number;
  m: number;
}
const does = (t: string, n = 0, m = 0, of = ""): Step => ({ t, of, n, m });
const pick = <T>(of: readonly T[], n: number) => of[n % of.length];
const EDGES: Record<string, number[]> = {
  left: [-STEP, 0],
  right: [STEP, 0],
  top: [0, -STEP],
  bottom: [0, STEP],
};

/** The pointer on the header, which a plot too small for it shows only then, and Copy image with it. */
async function onHead() {
  const { head } = parts();
  await commands.mouse([["move", ...centre(head)]]);
  await until(() =>
    [head, ...all(".copy-image", head)].every(
      (el) => getComputedStyle(el).opacity === "1",
    ),
  );
  return parts();
}
/** Where the header has room past the +, short of its actions, `n` hundredths across it; or null. */
function room({ head, plus, actions }: Parts, n: number) {
  const from = box(plus).right,
    width = actions.left - parseFloat(getComputedStyle(head).columnGap) - from;
  return width > 8
    ? [from + 2 + (n / 100) * (width - 4), centre(head)[1]]
    : null;
}
/** Where the add-signal menu opens from `where`, which closes again. */
async function addMenu(where: string) {
  expect(
    await until(() => openMenu()?.querySelector(".add-filter")),
    `the add-signal menu from ${where}`,
  ).toBe(true);
  const { left, top, right } = box(openMenu()!);
  await closeAll();
  return { left, top, right };
}

const PLAY: Record<string, (s: Step) => unknown> = {
  /** Up to 14 signals, of long names, short ones or any. */
  row: ({ n, m, of }) =>
    edit({
      legend: false,
      items: Array.from({ length: n % 15 }, (_, i) =>
        of ? { L, S }[of]![i] : POOL[(m + i * 5) % POOL.length],
      ).map(chip),
    }),
  width: ({ n }) =>
    sized(
      ...(n === 100
        ? ([""] as const)
        : ([`0 0 ${150 + 8 * n}px`, "100%"] as const)),
    ),
  reverse: () => edit({ items: page.ws.plots[id].items.toReversed() }),
  hide: ({ n }) =>
    edit({
      items: page.ws.plots[id].items.map(
        (i: Item, k: number, { length }: Item[]) =>
          k === n % length ? { ...i, hidden: true } : i,
      ),
    }),
  legend: () => edit({ legend: !page.ws.plots[id].legend }),
  /** A signal's value takes as much room as the longest. */
  widen: ({ n }) =>
    pick(all(".trace-zone .val", leafOf(id)), n)?.style.setProperty(
      "width",
      "30ch",
    ),
  wheel: ({ n }) =>
    parts().row.dispatchEvent(
      new WheelEvent("wheel", {
        deltaY: 40 + n,
        bubbles: true,
        cancelable: true,
      }),
    ),
  /** The row scrolled `n` hundredths of the way, or, of a `chip`, so that it starts `m` px from the row's start. */
  scroll({ n, m, of }) {
    const { row, chips } = parts();
    if (of !== "chip")
      row.scrollLeft = (n / 100) * (row.scrollWidth - row.clientWidth);
    else if (chips.length)
      row.scrollLeft += box(pick(chips, n)).left - box(row).left - m;
  },
  /** A click on a dash that shows, dim if any is: its chip comes wholly into view, one wider than the row at its start, and the dash lights. */
  async dash({ n }) {
    const p = await onHead(),
      shown = p.dashes.filter((d) => box(d).right <= box(p.strip!).right - 1),
      dim = shown.filter((d) => d.matches(".out"));
    const dash = pick(dim.length ? dim : shown, n),
      c = p.chips[p.dashes.indexOf(dash)];
    if (!dash) return;
    meet("a chip brought into view", !wholly(c, p));
    await clickOn(dash);
    await frames();
    expect(
      [
        wholly(c, p),
        dash.matches(".out"),
        box(c).width < box(p.row).width ||
          Math.abs(box(c).left - box(p.row).left) < 1,
      ],
      `${c.dataset.key} after a click on its dash`,
    ).toEqual([true, false, true]);
  },
  /** The + and the chips stay where they are as the pointer comes onto the header and leaves it. */
  async hover() {
    const { row, plus, head } = parts(),
      boxes = () =>
        [plus, ...row.children].map((el) => [
          box(el).left,
          box(el).top,
          box(el).width,
        ]);
    await commands.mouse([["move", 1, 1]]);
    await until(() =>
      all(".copy-image", head).every(
        (el) => getComputedStyle(el).opacity !== "1",
      ),
    );
    const away = boxes();
    await onHead();
    expect(boxes(), "the + and the chips, the pointer on the header").toEqual(
      away,
    );
    await commands.mouse([["move", 1, 1]]);
    await frames();
    expect(boxes(), "the + and the chips, the pointer gone").toEqual(away);
  },
  /** The add-signal menu opens under the + from a press on it, and there too from A on the plot. The free room past the + is the row's: a right-click there opens the menu, and a drag from there picks the plot up. */
  async plus({ n }) {
    const p = await onHead(),
      b = box(p.plus),
      to = room(p, n);
    await clickOn(p.plus);
    const menu = await addMenu("the +");
    expect(
      menu.top >= b.bottom - 1 &&
        menu.top <= b.bottom + 12 &&
        menu.left < b.right &&
        menu.right > b.left,
      `the menu at ${menu.left}, ${menu.top} under the + at ${b.left}, ${b.bottom}`,
    ).toBe(true);
    all(".plot-card", leafOf(id))[0].focus();
    await pressKey("a");
    expect(await addMenu("A"), "the menu from A, where the +’s is").toEqual(
      menu,
    );
    if (!to) return;
    await commands.mouse([
      ["move", ...to],
      ["down", "right"],
      ["up", "right"],
    ]);
    await addMenu(`a right-click ${n} hundredths across the free room`);
    await commands.mouse([
      ["move", ...to],
      ["down"],
      ...glide(to, [to[0] + 40, to[1] + 80], 2),
    ]);
    await frames(4);
    expect(all(".move-ghost"), "the plot picked up").toHaveLength(1);
    await pressKey("Escape");
    await commands.mouse([["up"]]);
    meet("a press in the free room");
  },
  /** A signal dragged by its chip, the `n`th, or from the `list`, to where `of` says: the first plot's free room, where it shows last in the row and lands so; or, by way of plot `m`'s chip row, its chips, its body, or a side of its compass or the layout's outer edge. It goes somewhere, never away. */
  async drag({ n, m, of }) {
    const [source, where] = of.split(" to "),
      el =
        source === "list"
          ? all(`.palette .chip[data-key="${SPARE}"]`)[0]
          : pick(all(".leaf .trace-chip"), n),
      key = el?.dataset.key;
    const onto = where === "room" ? leafOf(id) : leafOf(pick(plots(), m).id),
      free = where === "room" && room(parts(), m),
      before = JSON.stringify(plots());
    const signals = () =>
        [...new Set(plots().flatMap((p) => p.items.map((i) => i.key)))].sort(),
      held = [...new Set([...signals(), key])].sort();
    if (
      !key ||
      (where === "room" &&
        (!free || page.ws.plots[id].items.some((i: Item) => i.key === key)))
    )
      return;
    el.scrollIntoView({ block: "nearest", inline: "nearest" });
    const from = centre(el),
      off = from.map((v) => v + 8),
      zone = centre(onto.querySelector(".trace-zone"));
    const to =
      free ||
      (where === "chips"
        ? zone
        : where === "body"
          ? centre(onto.querySelector(".plot-body"))
          : centre(onto).map((v: number, k: number) => v + EDGES[where][k]));
    await commands.mouse([
      ["move", ...from],
      ["down"],
      ["move", ...off],
      ...(free
        ? glide(off, to, 4)
        : [...glide(off, zone, 2), ["wait", 200], ...glide(zone, to, 2)]),
      ["wait", 200],
    ]);
    if (free)
      expect(
        parts().chips.at(-1)?.matches(".ghost"),
        `${key} held ${m} hundredths across the free room, last in the row`,
      ).toBe(true);
    await commands.mouse([["up"]]);
    await dropped();
    await settle();
    expect(signals(), `the tab's signals, ${key} dropped`).toEqual(held);
    if (free)
      expect(
        page.ws.plots[id].items.at(-1).key,
        `the last signal, ${key} dropped in the free room`,
      ).toBe(key);
    meet(
      free ? `the ${source} to the free room` : "a signal moved",
      JSON.stringify(plots()) !== before,
    );
  },
  undo: () => page.history.undo(),
  redo: () => page.history.redo(),
};

const n = fc.nat(100),
  step = (t: string[], of: string[], m = n) =>
    fc.record({ t: fc.constantFrom(...t), of: fc.constantFrom(...of), n, m });
const ANY = fc.oneof(
  {
    weight: 4,
    arbitrary: step(Object.keys(PLAY), [""]).filter((s) => s.t !== "drag"),
  },
  {
    weight: 1,
    arbitrary: step(["scroll"], ["chip"], fc.integer({ min: -80, max: 80 })),
  },
  {
    weight: 1,
    arbitrary: step(
      ["drag"],
      ["chips", "body", "room", ...Object.keys(EDGES)].flatMap((to) => [
        `chip to ${to}`,
        `list to ${to}`,
      ]),
    ),
  },
);

it("a plot’s header shows its signals and, under a row that runs past an edge, a dash for each, dim while its chip is out of view; the + follows the last chip or holds the row’s end; and a signal dragged goes somewhere, never away", async () => {
  await fc.assert(
    fc.asyncProperty(
      step(["row"], ["", "L", "S"]),
      step(["width"], [""]),
      fc.array(ANY, { minLength: 1, maxLength: 5 }),
      async (row, width, then) => {
        while (page.history.undos.length) page.history.undo();
        for (const [i, s] of [row, width, ...then].entries()) {
          const where = JSON.stringify([row, width, ...then].slice(0, i + 1));
          flushSync();
          // The first plot, or the one after it once its last signal is dragged away and it closes.
          [id] = plotIds(page.ws.layout);
          if (!i) sized("");
          try {
            await PLAY[s.t](s);
          } catch (e) {
            if (e instanceof Error) e.message += `, after ${where}`;
            throw e;
          }
          meet(s.t);
          flushSync();
          // A row the layout moves among the page's elements goes back to its start, and is next measured when it scrolls or a size changes.
          if (["drag", "undo", "redo"].includes(s.t))
            for (const row of all(".trace-zone"))
              row.dispatchEvent(new Event("scroll"));
          await frames(2);
          for (const plot of plots()) checkHeader(plot, where);
        }
      },
    ),
    withExamples([
      // Three that fit; and twelve, scrolled to the left, the middle and the right.
      [
        does("row", 3, 0, "L"),
        does("width", 100),
        [
          does("row", 12, 0, "L"),
          does("dash", 11),
          does("scroll", 50),
          does("reverse"),
          does("dash"),
          does("scroll", 100),
          does("width", 50),
          does("dash"),
          does("wheel", 40),
          does("hover"),
        ],
      ],
      // Fourteen in a narrow plot, one hidden.
      [
        does("row", 14, 0, "L"),
        does("width", 2),
        [does("scroll", 30), does("hide", 2), does("dash", 2), does("plus")],
      ],
      // Four in a plot with room for about one, the third chip cut at both edges of the row, its left in the fade; and the second chip mostly out of view at the left, its value widened after the last scroll so that it, not the third, is mostly in view.
      [
        does("row", 4, 0, "L"),
        does("width", 44),
        [
          does("scroll", 2, 8, "chip"),
          does("dash"),
          does("width", 56),
          does("scroll", 1, -100, "chip"),
          does("widen", 1),
          does("dash", 1),
        ],
      ],
      // Two chips that fit once the legend takes their values, a signal dropped in the middle of the room past the +, from the Signals list and from the next plot.
      [
        does("row", 2, 0, "S"),
        does("width", 100),
        [
          does("legend"),
          does("plus", 50),
          does("drag", 0, 50, "list to room"),
          does("undo"),
          does("drag", 2, 50, "chip to room"),
        ],
      ],
      // An empty row, before and after a signal comes; and a signal held just past the + after one chip: the middle of the chip carried, which is narrower than the list's row and trails the pointer, lies over that chip.
      [
        does("row"),
        does("width", 100),
        [
          does("hover"),
          does("plus"),
          does("row", 1, 0, "L"),
          does("drag", 0, 0, "list to room"),
        ],
      ],
      // The one signal taken away from a narrow plot, whose empty row's text then runs past its end: no dashes.
      [
        does("row", 1, 0, "S"),
        does("width", 18),
        [does("row"), does("row", 1, 0, "S"), does("width"), does("row")],
      ],
      // The second chip dragged from the top plot through the middle plot's row into its body, and one of the middle plot's among the three left.
      [
        does("row", 4, 0, "L"),
        does("width", 100),
        [
          does("drag", 1, 1, "chip to body"),
          does("drag", 3, 0, "chip to chips"),
          does("undo"),
          does("redo"),
        ],
      ],
    ]),
  );
  const CASES = [
    "fits",
    "runs past an edge",
    "empty",
    "a chip out of view",
    "dashes crowded",
    "no chip wholly in view",
    "a chip lit, cut at an edge",
    "a chip brought into view",
    "a press in the free room",
    "the list to the free room",
    "the chip to the free room",
    "a signal moved",
  ];
  expect(
    [...Object.keys(PLAY), ...CASES].filter((what) => !met.has(what)),
    "never met",
  ).toEqual([]);
});
