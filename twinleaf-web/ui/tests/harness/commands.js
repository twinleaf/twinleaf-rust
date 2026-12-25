// The browser commands the tests call through `commands` from
// 'vitest/browser'. They run in node, on the Playwright page, so the page
// gets trusted input as a person's would make it.

/**
 * Moves the real mouse through `steps`: ['move', x, y], x and y in the test
 * frame's CSS px; ['down'] and ['up'], or ['down', 'right'] and
 * ['up', 'right'] for the right button; ['dblclick', x, y]; ['hold', key]
 * and ['let go', key] for a keyboard key held meanwhile, as Playwright
 * names it; or ['wait', ms], of the page's time, which it lives through
 * (page.js `wait`). The wheel is not here:
 * a turn is dispatched (page.js turnWheel). ['release'] lets go of every
 * button and key still held, as a test that failed midway leaves them. A
 * step the browser has not taken within STEP_MS fails, naming it. The page
 * has a frame once the last is taken (page.js `pressed`).
 */
export async function mouse(ctx, steps) {
  const frame = await ctx.frame();
  const el = await frame.frameElement();
  const box = await el.boundingBox();
  const inner = await frame.evaluate(() => window.innerWidth);
  const scale = box.width / inner;
  const at = (x, y) => [box.x + x * scale, box.y + y * scale];
  const { buttons, keys } = heldOn(ctx.page);
  for (const step of steps) {
    const [type, x, y] = step;
    let take;
    if (type === "move") take = () => ctx.page.mouse.move(...at(x, y));
    else if (type === "down")
      take = () => {
        buttons.add(x ?? "left");
        return ctx.page.mouse.down({ button: x ?? "left" });
      };
    else if (type === "up")
      take = () => {
        buttons.delete(x ?? "left");
        return ctx.page.mouse.up({ button: x ?? "left" });
      };
    else if (type === "dblclick")
      take = () => ctx.page.mouse.dblclick(...at(x, y));
    else if (type === "hold")
      take = () => {
        keys.add(x);
        return ctx.page.keyboard.down(x);
      };
    else if (type === "let go")
      take = () => {
        keys.delete(x);
        return ctx.page.keyboard.up(x);
      };
    else if (type === "wait")
      take = () => frame.evaluate((ms) => window.pageWaits(ms), x);
    else if (type === "release")
      take = async () => {
        for (const b of [...buttons]) {
          buttons.delete(b);
          await ctx.page.mouse.up({ button: b });
        }
        for (const k of [...keys]) {
          keys.delete(k);
          await ctx.page.keyboard.up(k);
        }
      };
    await within(take(), STEP_MS, `the mouse step ${JSON.stringify(step)}`);
  }
  await frame.evaluate(() => window.pagePressed?.());
}

/** How fast the page's CSS transitions and animations run by themselves, of their own speed: 0, and a test moves them (page.js `animate`). */
export async function fades(ctx, playbackRate) {
  if (!animations.has(ctx.page)) {
    const browser = await ctx.page.context().newCDPSession(ctx.page);
    await browser.send("Animation.enable");
    animations.set(ctx.page, browser);
  }
  await animations
    .get(ctx.page)
    .send("Animation.setPlaybackRate", { playbackRate });
}
const animations = new WeakMap();

/** The mouse buttons and keyboard keys `mouse` holds down on each Playwright page. */
const held = new WeakMap();
const heldOn = (page) =>
  held.get(page) ??
  held.set(page, { buttons: new Set(), keys: new Set() }).get(page);

/** How long, in ms, a step of the mouse may take the browser. */
const STEP_MS = 10_000;

/** What `promise` gives, or a failure naming `what` once `ms` have passed without it. */
function within(promise, ms, what) {
  let late;
  const timeout = new Promise(
    (_, fail) =>
      (late = setTimeout(
        () => fail(new Error(`${what} not taken in ${ms} ms`)),
        ms,
      )),
  );
  return Promise.race([promise, timeout]).finally(() => clearTimeout(late));
}
