// What a live plot follows by itself, with nothing asked of it.
//
// Its time is the hub's. Where a device's times start over, the hub sends
// its history again (twinleaf-web/src/hub.rs `flush`), and the plot shows
// the new rows at their times, with no reload.
import { describe, expect, it } from 'vitest';
import { feed, mountPage, settle } from './harness/page.js';
import * as clock from '../src/lib/clock.js';
import { plotIds } from '../src/lib/layout.js';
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
