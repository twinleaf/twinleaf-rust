// What a live plot follows by itself, with nothing asked of it.
//
// Its y range fits itself to what the plot shows (plot.js `followY`): it
// holds every value drawn, frame by frame, as the signal grows and shrinks,
// and comes in only once the signal has stayed small for the settling time.
// A range set by hand holds, whatever the signal does, until a fit, which
// leaves the range fitting itself again.
//
// Its time is the hub's. Where a device's times start over, the hub sends
// its history again (twinleaf-web/src/hub.rs `flush`), and the plot shows
// the new rows at their times, with no reload.
import { describe, expect, it } from 'vitest';
import { feed, frames, mountPage, pressKey, settle } from './harness/page.js';
import * as clock from '../src/lib/clock.js';
import { plotIds } from '../src/lib/layout.js';
import { Y_FOLLOW } from '../src/lib/plot.js';
import { message } from './fixtures/hub.js';

const SIGNALS = ['sine.sine'];

/** One live time plot of a sine, fed twenty seconds of amplitude 1. */
async function onePlot() {
  const page = await mountPage([SIGNALS], 'rows', 0, SIGNALS);
  feed(page.hub);
  await settle();
  const id = plotIds(page.ws.layout)[0];
  return { ...page, id, plot: page.pv(id) };
}

/**
 * Streams the plot's signal for `ms` of the page's time at 100 Hz, a sine of
 * `amplitude`, a frame at a time, and calls `each` after each frame.
 */
async function sine(page, ms, amplitude, each = () => {}) {
  const session = page.hub.session, [trace] = session.traces.values();
  // The device's time runs with the page's from the newest sample on.
  const from = clock.now(), newest = Math.round(session.latest * 100);
  for (let passed = 0; passed < ms; passed += clock.FRAME_MS) {
    const first = Math.round(session.latest * 100) + 1, last = newest + Math.floor((clock.now() - from + clock.FRAME_MS) / 10);
    const xs = Float64Array.from({ length: Math.max(0, last - first + 1) }, (_, i) => (first + i) / 100);
    // Four turns a second, so every second shows the whole amplitude.
    if (xs.length) session.apply({ kind: 'points', chunks: [{ id: trace.meta.id, level: 0, brk: false, xs, ys: Float32Array.from(xs, (x) => amplitude * Math.sin(8 * Math.PI * x)) }] }, clock.now());
    await frames(1);
    each();
  }
}

describe('a live plot’s y range', () => {
  it('holds all the plot shows as its signal grows, comes in once it has stayed small, and holds where set by hand until a fit', async () => {
    const page = await onePlot();
    try {
      const { plot } = page, bounds = () => plot.yBounds('shared'), shown = () => plot.extents.get('shared');
      const holds = () => {
        const [lo, hi] = shown(), [a, b] = bounds();
        expect(a <= lo && b >= hi, `${a} to ${b} holds ${lo} to ${hi}`).toBe(true);
      };
      holds();
      const small = bounds();
      // The signal grows fivefold: every frame's values are within the range.
      await sine(page, 1500, 5, holds);
      const grown = bounds();
      expect(grown[1] - grown[0], 'the range grew with the signal').toBeGreaterThan(3 * (small[1] - small[0]));
      // It shrinks back, and scrolls out of the ten seconds shown. The range comes in after it, and no sooner than it settles.
      await sine(page, 1000, 1, holds);
      expect(bounds(), 'the range holds while the larger signal is in view').toEqual(grown);
      await sine(page, 10_000 + Y_FOLLOW.settleMs + 1500, 1, holds);
      const back = bounds();
      expect(back[1] - back[0], 'the range came in').toBeLessThan(0.5 * (grown[1] - grown[0]));
      // A range set by hand holds, though the signal leaves it.
      plot.setYBounds(['shared'], -2, 2);
      await sine(page, 1500, 5);
      expect(bounds()).toEqual([-2, 2]);
      // A fit holds what is shown at once, and follows from there.
      await pressKey('y');
      await frames(1);
      holds();
      await sine(page, 1500, 20, holds);
    } finally {
      page.dispose();
    }
  }, 120_000);
});

describe('a live plot of a device whose times start over', () => {
  it('shows the new rows at their times once the hub has sent its history again', async () => {
    const page = await onePlot();
    try {
      const { plot, hub } = page, session = hub.session, [trace] = session.traces.values();
      // The device has run for fifty minutes.
      const points = (from, seconds) => {
        const xs = Float64Array.from({ length: seconds * 100 }, (_, i) => from + i / 100);
        session.apply({ kind: 'points', chunks: [{ id: trace.meta.id, level: 0, brk: true, xs, ys: Float32Array.from(xs, (x) => Math.sin(x)) }] }, clock.now());
      };
      points(3000, 20);
      await settle();
      expect(plot.drawn.x1, 'the plot is at the device’s time').toBeGreaterThan(3010);
      // It restarts: the hub sends `clear`, then what it holds, five seconds from the device's start.
      session.text(message('clear'));
      points(0, 5);
      await settle();
      const { x0, x1, plans } = plot.drawn;
      expect(x1, 'the plot is at the new time').toBeLessThan(6);
      expect(x1).toBeGreaterThan(4);
      const [{ src, a0, a1 }] = plans;
      expect(a1 - a0, 'it draws the new rows').toBeGreaterThan(400);
      expect(src.xAt(a0) >= Math.min(0, x0) && src.xAt(a1 - 1) <= x1 + 0.1, 'and no other').toBe(true);
    } finally {
      page.dispose();
    }
  });
});
