// What only a browser can tell of the hub's log on the page: how wide the
// status bar's Log item is, that nothing under the drawer moves and none of
// its controls does while lines stream, following and dragging in a list
// that scrolls, where the keys go, and that it fits a small window at its
// neighbours' sizes. What it shows, picks and copies is
// src/lib/LogDrawer.test.ts's.
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { commands, page as browser } from "vitest/browser";
import {
  centre,
  clickOn,
  feed,
  focusPage,
  frames,
  mountPage,
  pressKey,
  settle,
  until,
} from "./harness/page.js";
import { plotIds } from "../src/lib/layout.ts";
import { cursorOf } from "../src/lib/focus.ts";
import { lastKey } from "../src/lib/keyrouter.ts";
import { KEY, LEVELS, SIZE } from "../src/lib/log.svelte.ts";

let page, hub;
/** A page of two time plots on a hub of two devices, VMR 0412 at the root and OMG 0077 at /0, with 20 s of samples. */
beforeAll(async () => {
  await browser.viewport(1200, 900);
  const signals = ["sine.sine", "aux.triangle"],
    settings = [{ name: "gain", channel: "setting", value: 3 }];
  page = await mountPage(
    signals.map((s) => [s]),
    "rows",
    0,
    signals,
    settings,
    { routes: ["/", "/0"] },
  );
  hub = page.hub;
  hub.names.set("/", "VMR 0412").set("/0", "OMG 0077");
  for (const route of ["/", "/0"]) hub.presence(route, "alive");
  feed(hub);
});
afterAll(async () => {
  page.dispose();
  await browser.viewport(1200, 900);
});

const box = (el) => el.getBoundingClientRect(),
  all = (selector, of = document) => [...of.querySelectorAll(selector)];
const bar = () => document.querySelector(".status-bar"),
  logItem = () => bar().querySelector(".log");
const drawer = () => document.querySelector(".log-frame"),
  part = (selector) => drawer().querySelector(selector);
const viewport = () => part(".log-rows [data-slot=scroll-area-viewport]"),
  rows = () => all(".log-row", drawer());
/** The lines picked, by their place in the list. */
const picked = () =>
  rows().flatMap((row, i) =>
    row.getAttribute("aria-selected") === "true" ? [i] : [],
  );
const kept = () => JSON.parse(localStorage.getItem(KEY));
/** Whether the list follows, as Follow is drawn, the count on it, and whether the list is scrolled to its end. */
const follow = () => {
  const { scrollHeight, scrollTop, clientHeight } = viewport(),
    button = part(".log-follow");
  const count = button.querySelector(".num")?.textContent ?? "";
  return [
    button.getAttribute("aria-pressed") === "true",
    count,
    scrollHeight - scrollTop - clientHeight <= 1,
  ];
};
const scroll = async (to) => {
  viewport().scrollTop = to;
  await settle();
};
/** The bar's controls and the frame's button. */
const controls = () => [...part(".log-bar").children, part(".dock-button")];
/** Has the hub say `n` lines, each its own. */
const fill = async (n, said = "line") => {
  for (let i = 0; i < n; i++) hub.line("info", `${said} ${i}`);
  await settle();
};
/** Presses the Log item, or does `by`, and waits for the drawer to open or to close. */
const toggle = async (open, by = () => clickOn(logItem())) => {
  await by();
  expect(
    await until(() => !!drawer() === open),
    open ? "the drawer opens" : "the drawer closes",
  ).toBe(true);
  await settle();
};

/** Each case starts with the drawer open and no line in it. */
beforeEach(async () => {
  if (!drawer()) await toggle(true);
  hub.log.rows = [];
  await settle();
});

it("the Log item counts what comes unseen, in the error’s colour once one is, as wide as its words, and ends where it did", async () => {
  await toggle(false);
  /** What it says. */
  const reads = () => {
    const parts = [...logItem().childNodes].filter(
      (n) => n.nodeType === Node.TEXT_NODE || n.matches?.(".num, kbd"),
    );
    return parts.map((n) => n.textContent.trim()).filter(Boolean);
  };
  const ends = () => [
      box(logItem()).right,
      box(bar().querySelector(".keys")).left,
    ],
    at = ends();
  const widths = [],
    colours = [];
  /** It says `count`, or as Keys does its word and its key alone, with no room kept for a count, and ends where it did. */
  const holds = async (count) => {
    await settle(1);
    expect(reads()).toEqual(count ? ["Log", count, "`"] : ["Log", "`"]);
    expect(ends(), "it ends where it did, and Keys stays put").toEqual(at);
    if (count)
      colours.push(getComputedStyle(logItem().querySelector(".num")).color);
    widths.push(box(logItem()).width);
  };
  await holds();
  hub.line("warn", "lock lost");
  await holds("1");
  hub.linkDown("/0");
  await holds("2");
  hub.log.unseen = { error: 1, warn: 201 };
  await holds("202");
  hub.log.unseen = { error: 1, warn: 1200 };
  await holds("999+");
  expect(widths[1] - widths[0]).toBeGreaterThan(widths[2] - widths[1]);
  expect(widths[2]).toBeLessThan(widths[3]);
  const [warning, error, more] = colours;
  expect(warning).not.toBe(error);
  expect([error !== getComputedStyle(logItem()).color, more === error]).toEqual(
    [true, true],
  );
  hub.linkBack("/0", 2);
  await toggle(true);
  expect([reads(), logItem().getAttribute("aria-pressed")]).toEqual([
    ["Log", "`"],
    "true",
  ]);
});

it("the drawer lies over the docks and the plots, which stay as they are as it grows, closes and opens again as tall", async () => {
  const DOCKS = ".dock-frame:not(.log-frame), .tiles";
  const edge = () => centre(document.querySelector(".log-handle")),
    height = () => box(drawer()).height;
  /** Where everything under the drawer is, and how large: each dock, the tiles and each plot. */
  const under = () =>
    all(`${DOCKS}, .tiles .leaf`).map((el) => JSON.stringify(box(el)));
  const still = under(),
    start = height();
  expect(still.length).toBeGreaterThanOrEqual(5);
  // It covers the foot of the tiles and of each dock, and what the pointer finds there is the drawer's.
  const covered = all(DOCKS).map((el) => [
    box(el).left + box(el).width / 2,
    box(el).bottom - 20,
  ]);
  for (const [x, y] of covered) {
    expect(y).toBeGreaterThan(box(drawer()).top);
    expect(drawer().contains(document.elementFromPoint(x, y))).toBe(true);
  }
  expect(kept()).toEqual({ open: true, size: SIZE.default });
  const [x, y] = edge();
  await commands.mouse([
    ["move", x, y],
    ["down"],
    ["move", x, y - 40],
    ["move", x, y - 90],
    ["up"],
  ]);
  await settle();
  const tall = height();
  expect(Math.abs(tall - start - 90)).toBeLessThanOrEqual(2);
  expect(under(), "nothing under it moved as it grew").toEqual(still);
  await commands.mouse([["move", ...edge()], ["down"], ["move", x, y - 30]]);
  await settle();
  expect(Math.abs(tall - height() - 60)).toBeLessThanOrEqual(2);
  await pressKey("Escape");
  await commands.mouse([["up"]]);
  await settle();
  expect(height(), "a drag called off leaves it as tall").toBe(tall);
  const { size } = kept();
  expect(size).toBeGreaterThan(SIZE.default);
  await toggle(false, () => clickOn(part(".dock-button")));
  expect(under(), "nothing under it moved as it closed").toEqual(still);
  const plots = covered.filter((at) =>
    document.elementFromPoint(...at)?.closest(".tiles"),
  );
  expect(plots.length, "the plots’ foot is theirs again").toBeGreaterThan(0);
  expect(kept()).toEqual({ open: false, size });
  await toggle(true);
  expect(under()).toEqual(still);
  expect(Math.abs(height() - tall)).toBeLessThanOrEqual(1);
});

it("follows the newest row until it is scrolled up, counts what came since, and follows again by Follow or at its end", async () => {
  await fill(60);
  expect(follow()).toEqual([true, "", true]);
  expect(box(rows().at(-1)).bottom).toBeLessThanOrEqual(
    box(viewport()).bottom + 1,
  );
  await scroll(viewport().scrollTop - 150);
  const top = viewport().scrollTop;
  await fill(3, "later");
  expect(
    [follow(), viewport().scrollTop],
    "scrolled up, it follows no more",
  ).toEqual([[false, "3", false], top]);
  expect(box(rows().at(-1)).top).toBeGreaterThanOrEqual(box(viewport()).bottom);
  await clickOn(part(".log-follow"));
  await settle();
  expect(follow()).toEqual([true, "", true]);
  // Follow pressed while it follows stops it where it is; scrolling to the end follows again.
  await clickOn(part(".log-follow"));
  await fill(1, "unseen below");
  expect(follow()).toEqual([false, "1", false]);
  await scroll(viewport().scrollHeight);
  expect(follow()).toEqual([true, "", true]);
});

it("scrolls under a drag held past its edge, picking what comes into view, and holds still under one as lines come", async () => {
  await fill(60);
  const inView = () =>
    rows().findIndex((row) => box(row).bottom > box(viewport()).top + 1);
  const run = (from) =>
    Array.from({ length: 57 - from + 1 }, (_, k) => from + k);
  const first = inView(),
    from = centre(rows()[57].querySelector(".msg"));
  // Pressed on a line, with lines coming: the list stays where it is.
  await commands.mouse([["move", ...from], ["down"]]);
  const held = viewport().scrollTop;
  await fill(5, "later");
  expect([viewport().scrollTop, picked()]).toEqual([held, [57]]);
  // Held above the list's top edge: it scrolls up frame by frame, and the pick reaches the first line in view.
  await commands.mouse([["move", from[0], box(viewport()).top - 30]]);
  await frames(12);
  expect(
    held - viewport().scrollTop,
    "further than one frame scrolls",
  ).toBeGreaterThan(90);
  expect(inView()).toBeLessThan(first);
  expect(picked()).toEqual(run(inView()));
  // Back inside, it scrolls no further, and the pick ends at the line under the
  // pointer, though it is let go before the page's next frame.
  const under = inView() + 2,
    rested = viewport().scrollTop;
  await commands.mouse([
    ["move", ...centre(rows()[under].querySelector(".msg"))],
    ["up"],
  ]);
  await frames(6);
  expect([viewport().scrollTop, picked(), follow()[0]]).toEqual([
    rested,
    run(under),
    false,
  ]);
});

it("none of its controls changes or moves at any frame while lines stream, but as a count gains a figure", async () => {
  /** A control of the bar: what it is and says beside its count, where it is, and its count. */
  const look = (el) => {
    const num = el.querySelector(".num"),
      { top, height, left, width } = box(el);
    const says = [...el.childNodes]
      .filter((n) => n !== num)
      .map((n) => n.textContent.trim());
    return {
      look: [
        top,
        height,
        el.className,
        el.getAttribute("aria-pressed"),
        ...says,
      ].join(" "),
      place: `${left} ${width}`,
      count: num?.textContent.trim() ?? "",
    };
  };
  const looks = () =>
    controls()
      .flatMap((el) => (el.classList.contains("seg") ? [...el.children] : [el]))
      .map(look);
  let held = 0;
  for (const up of [false, true]) {
    await fill(20, `filler ${up}`);
    await scroll(up ? 0 : viewport().scrollHeight);
    expect(follow()[0]).toBe(!up);
    for (let i = 0, before = looks(); i < 24; i++) {
      for (let k = 0; k <= i % 3; k++)
        hub.line(LEVELS[(i + k) % 4], `streamed ${up} ${i} ${k}`);
      if (i % 4 === 0) hub.lose("/", "sine", { skipped: 2 });
      await frames(1);
      const now = looks();
      expect(
        now.map((c) => c.look),
        `frame ${i}`,
      ).toEqual(before.map((c) => c.look));
      expect(
        now.every((c, k) => +c.count >= +before[k].count),
        "a count only grows",
      ).toBe(true);
      if (now.every((c, k) => c.count.length === before[k].count.length)) {
        expect(
          now.map((c) => c.place),
          `frame ${i}`,
        ).toEqual(before.map((c) => c.place));
        held++;
      }
      before = now;
    }
  }
  expect(
    held,
    "frames at which a count grew in as many figures",
  ).toBeGreaterThan(24);
});

it("is opened and closed by its key, reached by F6 and Tab, its rows by the arrows, and shown on the plots by Enter", async () => {
  await toggle(false);
  for (const [text, time] of [
    ["first", 12],
    ["second", 15],
    ["third", 16],
  ])
    hub.line("info", text, { time });
  await focusPage();
  await toggle(true, () => pressKey("`"));
  expect(lastKey()).toMatchObject({ key: "`", by: "page" });
  // F6 steps through the page's regions to it.
  for (
    let i = 0;
    i < 8 && !document.activeElement?.closest(".log-frame");
    i++
  ) {
    await pressKey("F6");
    await settle(1);
  }
  expect(
    document.activeElement,
    "a region the keys were never in takes focus itself",
  ).toBe(drawer());
  // Enter goes in, and Tab goes around its controls, each once.
  await pressKey("Enter");
  const stops = [document.activeElement];
  for (let i = 0; i < 16; i++) {
    await pressKey("Tab");
    if (stops.includes(document.activeElement)) break;
    stops.push(document.activeElement);
  }
  const after = [
    ".log-source",
    ".log-filter",
    ".log-follow",
    ".log-copy",
    ".log-list",
    ".dock-button",
  ];
  expect(stops).toEqual([...all(".seg button", drawer()), ...after.map(part)]);
  // A toggle the keys reached is pressed by Space.
  const tabTo = async (el) => {
    while (document.activeElement !== el) await pressKey("Tab");
  };
  const debug = part("[data-level=debug]");
  await tabTo(debug);
  await pressKey(" ");
  expect(debug.getAttribute("aria-pressed")).toBe("true");
  await pressKey(" ");
  // The arrows move through the rows from the newest, the ring on the row they are on; Enter shows it on the plots.
  await tabTo(part(".log-list"));
  await pressKey("ArrowUp");
  await pressKey("ArrowUp");
  await settle();
  expect(
    picked().map((i) => rows()[i].querySelector(".msg").textContent.trim()),
  ).toEqual(["second"]);
  expect(lastKey().by).toBe("log");
  const ring = box(document.querySelector(".focus-ring")),
    at = box(rows()[1]);
  const off = Math.max(
    Math.abs(ring.top - at.top),
    Math.abs(ring.bottom - at.bottom),
  );
  expect(off, "the ring is around the row").toBeLessThanOrEqual(4);
  await pressKey("Enter");
  await settle();
  expect(
    plotIds(page.ws.layout).map((id) => page.ws.plots[id].cursors?.x?.a),
  ).toEqual([15, 15]);
  // Escape lets go of the line picked, then goes out of the list to the drawer,
  // and the key closes it: focus goes to the Log item.
  await pressKey("Escape");
  expect([picked(), document.activeElement]).toEqual([[], part(".log-list")]);
  await pressKey("Escape");
  expect(cursorOf(document.activeElement)).toBe(drawer());
  await toggle(false, () => pressKey("`"));
  expect(document.activeElement).toBe(logItem());
});

/** Shows a page 900 by 600, its drawer half as tall as the tiles, holding seven lines: a part's, the longest it may, and an outage. */
async function small() {
  const url = "udp://192.168.1.41",
    proxy = (part) => ({ source: "proxy", part, route: null });
  hub.line(
    "info",
    "Proxy hosted by tio proxy (pid 4242) at tcp://127.0.0.1:7855",
    proxy("server"),
  );
  for (let i = 0; i < 3; i++) hub.line("warn", "field lock lost, reacquiring");
  hub.linkDown("/0", { why: "disconnected", url });
  hub.linkBack("/0", 11, { url });
  hub.lose("/", "sine", { hub: 1400 });
  const long =
    "background diagnostic index settled at lucky number 7421, which is a long line that runs past the end of a narrow drawer";
  hub.line("warn", long);
  hub.line(
    "info",
    "a part with a long name",
    proxy("tcp://a-very-long-host-name.example:7855"),
  );
  hub.log.size = 50;
  await browser.viewport(900, 600);
  await settle();
}

it("in a window 900 by 600 it cuts off and overlaps nothing, and a double-click on its edge puts its height back", async () => {
  await small();
  /** Whether `a` is within `outer`, or clear of `b`, to half a pixel. */
  const across = (a, outer) =>
    a.left >= outer.left - 0.5 && a.right <= outer.right + 0.5;
  const down = (a, outer) =>
    a.top >= outer.top - 0.5 && a.bottom <= outer.bottom + 0.5;
  const inside = (a, outer) => across(a, outer) && down(a, outer);
  const before = (a, b) => a.right <= b.left + 0.5 || a.bottom <= b.top + 0.5;
  const apart = (a, b) => before(a, b) || before(b, a);
  /** Each of `els` inside `outer` and clear of the others. */
  const laidOut = (els, outer) => {
    for (const a of els) {
      const clear = els.every((b) => a === b || apart(box(a), box(b)));
      expect(
        [inside(box(a), box(outer)), clear],
        `${a.className} of ${a.parentElement.textContent.trim()}`,
      ).toEqual([true, true]);
    }
  };
  expect(controls().length).toBeGreaterThanOrEqual(7);
  laidOut(controls(), drawer());
  expect(
    controls().filter(
      (c) => c.scrollWidth > c.clientWidth || c.scrollHeight > c.clientHeight,
    ),
  ).toEqual([]);
  const middles = [...part(".log-bar").children].map((c) =>
    Math.round(box(c).top + box(c).height / 2),
  );
  expect(new Set(middles).size, "the bar is one row").toBe(1);
  expect(box(part(".log-filter")).width).toBeGreaterThanOrEqual(80);
  expect(rows()).toHaveLength(7);
  for (const row of rows()) {
    laidOut([...row.children], row);
    expect(
      all(".t, .lv, .n", row).filter((c) => c.scrollWidth > c.clientWidth),
    ).toEqual([]);
  }
  // The source's column is as wide whatever it names.
  const columns = rows().map((row) => {
    const src = box(row.querySelector(".src"));
    return [src.left, src.width, box(row.querySelector(".msg")).left].join(" ");
  });
  expect(new Set(columns).size).toBe(1);
  expect(
    viewport().scrollWidth,
    "the list does not scroll sideways",
  ).toBeLessThanOrEqual(viewport().clientWidth);
  expect(box(drawer()).bottom).toBeLessThanOrEqual(box(bar()).top);
  laidOut(all(".item", bar()), bar());

  isDrawnAsItsNeighbours();

  const share = () =>
      (100 * box(drawer()).height) /
      box(document.querySelector(".tiles")).height,
    was = share();
  await commands.mouse([
    ["dblclick", ...centre(document.querySelector(".log-handle"))],
  ]);
  await settle();
  expect(Math.abs(share() / was - SIZE.default / 50)).toBeLessThan(0.05);
  expect(kept()).toEqual({ open: true, size: SIZE.default });
});

/** The drawer has a dock's frame, a toolbar's controls, and a list's rows and type. */
function isDrawnAsItsNeighbours() {
  const look = (el, ...props) => props.map((p) => getComputedStyle(el)[p]);
  const FRAME = [
    "borderTopWidth",
    "borderTopColor",
    "borderTopLeftRadius",
    "backgroundColor",
    "paddingTop",
    "paddingLeft",
  ];
  const TYPE = ["fontFamily", "fontSize"];
  const [left, right] = all(".dock-frame:not(.log-frame)");
  expect(look(drawer(), ...FRAME)).toEqual(look(left, ...FRAME));
  expect([box(drawer()).left, box(drawer()).right]).toEqual([
    box(left).left,
    box(right).right,
  ]);
  expect([box(left).bottom, box(right).bottom]).toEqual([
    box(drawer()).bottom,
    box(drawer()).bottom,
  ]);

  const live = all(".top-bar button").find((b) =>
    /live$/i.test(b.textContent.trim()),
  );
  for (const control of [
    ".seg",
    ".seg:has([data-filter=loss])",
    ".log-source",
    ".log-filter",
    ".log-follow",
    ".log-copy",
  ])
    expect(box(part(control)).height, control).toBe(box(live).height);
  expect(look(part(".log-follow"), ...TYPE, "borderTopLeftRadius")).toEqual(
    look(live, ...TYPE, "borderTopLeftRadius"),
  );

  // A line of the log is as tall as a device's row is without the line of its
  // firmware under its name, and the gap between the two.
  const device = document.querySelector(".device"),
    firmware = device.querySelector(".firmware");
  const name =
    box(device).height -
    box(firmware).height -
    parseFloat(getComputedStyle(device).rowGap);
  expect(box(rows()[0]).height).toBe(name);
  expect(look(rows()[0], ...TYPE)).toEqual(look(device, ...TYPE));
  const HEAD = [...TYPE, "fontWeight", "color"];
  expect(look(part(".log-title"), ...HEAD)).toEqual(
    look(document.querySelector(".dock-head"), ...HEAD),
  );
  expect(look(part(".log-cut"), "color")).toEqual(
    look(part("[data-level=error] .lv"), "color"),
  );

  /** A frame's button: its size, and its place in its corner. */
  const corner = (frame) => {
    const { width, height, right, top } = box(
      frame.querySelector(".dock-button"),
    );
    return [width, height, box(frame).right - right, top - box(frame).top];
  };
  expect(corner(drawer())).toEqual(corner(left));
}
