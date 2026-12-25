// A hub with no socket, and samples for its signals: what the tests of the
// page in a browser and those of its state in jsdom stand in for the server.
import { Hub } from "../../src/lib/hub.svelte.ts";
import {
  change,
  entry,
  message,
  outcome,
  reply as recorded,
  trace,
} from "../fixtures/hub.js";
import * as clock from "../../src/lib/clock.ts";

/** A value typed into a write as the stub's devices take it: a bool, a number, or the text. */
const typed = (text) =>
  text === "true"
    ? true
    : text === "false"
      ? false
      : text !== "" && !isNaN(+text)
        ? +text
        : text;

/**
 * A hub with no socket that has announced `signals`, keys as 'stream.column',
 * each a trace of route '/' in volts unless `units`, by key, names others,
 * and, with `rpcs`, a device at each of `routes` whose RPC table they
 * are, each {name, channel, value, type, access, announced}: type f32 and
 * access read and write unless given, `value` one for every device or an
 * array of one per route, and `announced` false for an entry no
 * announcement keeps, which a read answers nothing of.
 *
 * Its devices answer calls as the server does (`twinleaf-web/src/devices.rs`
 * `call`): `calls` lists each {name, value, routes}, and `answer(name,
 * value, route)` gives each device's outcome, by default ok with the value
 * as the device takes it, or {state, error} for error, unknown or refused.
 * A device that refuses refuses the whole call: nothing is sent, and every
 * other device is skipped. A device that took a value of an entry it
 * announces announces it. While `slow`, each reply waits for `release()`,
 * which answers the oldest call waiting. `announce(route, values)` has a
 * device announce new values, as another client's write would, and
 * `presence(route, state)` changes a device's presence, the device named
 * as `names` has it by route, or 'test'. Each change it sends is numbered
 * the next after the last the hub applied.
 *
 * It keeps a log and counts what was lost as the server does
 * (`twinleaf-web/src/logbook.rs`, `loss.rs`): `line(level, text, {route,
 * source, part, time, loss})` sends a line, numbered the next, of the
 * device at `route`, or of none with null, said by the device unless
 * `source` is 'proxy', then by the proxy's `part`, the hub unless given,
 * its time the newest sample's unless given, and its time of day
 * the page's clock's. `linkDown(route, link)` drops a device's link and
 * `linkBack(route, seconds, link)` brings it back after that long, each
 * line with what `link` says of the link, {why, url}, nothing unless
 * given, and
 * `lose(route, stream, {skipped, proxy, hub})` loses samples of a stream,
 * each as the server says it: the device's presence, the lines of the
 * loss, and the device's `loss` counts.
 */
export function stubHub(signals = [], rpcs = [], routes = ["/"], units = {}) {
  const hub = new Hub();
  hub.close();
  hub.text(message("hub", { id: "test", seq: 0 }));
  signals.forEach((key, id) => {
    const [stream, column] = key.split(".");
    hub.text(
      change(
        "trace",
        hub.seq + 1,
        trace({
          id,
          name: `${stream}.${column}`,
          route: "/",
          stream,
          column,
          units: units[key] ?? "V",
          rate: 100,
          epoch: "zero",
        }),
      ),
    );
  });
  const table = rpcs.map(
    ({ name, channel, type = "f32", access = ["read", "write"] }) =>
      entry(type, {
        name,
        channel,
        access,
        persistent: false,
        readable: access.includes("read"),
      }),
  );
  const announced = new Set(
    rpcs
      .filter(
        (p) =>
          (p.access ?? ["read", "write"]).includes("read") &&
          p.announced !== false,
      )
      .map((p) => p.name),
  );
  const values = new Map(
    routes.map((route, i) => [
      route,
      Object.fromEntries(
        rpcs
          .filter((p) => announced.has(p.name))
          .map((p) => [
            p.name,
            (Array.isArray(p.value) ? p.value[i] : p.value) ?? 0,
          ]),
      ),
    ]),
  );
  hub.announce = (route, patch) => {
    Object.assign(values.get(route), patch);
    hub.text(
      change("settings", hub.seq + 1, {
        route,
        values: { ...values.get(route) },
      }),
    );
  };
  hub.names = new Map();
  hub.presence = (route, presence) =>
    hub.text(
      change("device", hub.seq + 1, {
        route,
        name: hub.names.get(route) ?? "test",
        serial: route,
        firmware: "1",
        presence,
      }),
    );
  let lines = 0;
  hub.line = (
    level,
    text,
    { route = "/", source = "device", part = "hub", time, loss } = {},
  ) => {
    const newest =
      route !== null && isFinite(hub.session.latest)
        ? hub.session.latest
        : null;
    hub.text(
      change(`log-${source}`, hub.seq + 1, {
        n: ++lines,
        wall: clock.wall() / 1000,
        time: time === undefined ? newest : time,
        level,
        ...(source === "proxy" && { part }),
        route,
        text,
        ...(loss && { loss }),
      }),
    );
  };
  const lost = new Map();
  const lostOf = (route) =>
    lost.get(route) ??
    lost.set(route, { times: 0, seconds: 0, streams: {} }).get(route);
  const tellLost = (route) =>
    hub.text(
      change("loss", hub.seq + 1, {
        route,
        link: { times: lostOf(route).times, seconds: lostOf(route).seconds },
        streams: structuredClone(lostOf(route).streams),
      }),
    );
  hub.linkDown = (route, link = {}) => {
    lostOf(route).times++;
    hub.presence(route, "lost");
    hub.line("error", "The link is down", {
      route,
      source: "proxy",
      loss: { cause: "link", seconds: null, ...link },
    });
    tellLost(route);
  };
  hub.linkBack = (route, seconds, link = {}) => {
    lostOf(route).seconds += seconds;
    hub.presence(route, "alive");
    hub.line("info", `The link is back after ${seconds.toFixed(1)} s`, {
      route,
      source: "proxy",
      loss: { cause: "link", seconds, ...link },
    });
    tellLost(route);
  };
  hub.lose = (route, stream, samples) => {
    const counts = (lostOf(route).streams[stream] ??= {
      rate: 100,
      skipped: 0,
      link: 0,
      proxy: 0,
      hub: 0,
    });
    for (const cause of ["skipped", "proxy", "hub"]) {
      if (!samples[cause]) continue;
      counts[cause] += samples[cause];
      hub.line("warn", `${samples[cause]} samples of ${stream} lost`, {
        route,
        source: "proxy",
        loss: { cause, stream, samples: samples[cause] },
      });
    }
    tellLost(route);
  };
  if (rpcs.length) {
    hub.text(change("routes", hub.seq + 1, { mounts: null, routes }));
    for (const route of routes) {
      hub.presence(route, "alive");
      hub.text(change("table", hub.seq + 1, { route, rpcs: table }));
      hub.announce(route, {});
    }
  }
  hub.calls = [];
  hub.answer = (name, value) => ({
    state: "ok",
    value: value === "" ? null : typed(value),
  });
  hub.slow = false;
  const waiting = [];
  hub.release = () => waiting.shift()?.();
  /** The reply to a call: refused and skipped when any device refuses, else each device's answer. */
  const reply = (name, value, to) => {
    const answers = to.map((route) => {
      const answer = hub.answer(name, value, route);
      return outcome(answer.state, { route, ...answer });
    });
    if (answers.some((r) => r.state === "refused")) {
      return recorded("call-refused", {
        results: answers.map((r) =>
          r.state === "refused"
            ? outcome("refused", { route: r.route, error: r.error })
            : outcome("skipped", { route: r.route }),
        ),
      });
    }
    for (const r of answers)
      if (r.state === "ok" && announced.has(name))
        hub.announce(r.route, { [name]: typed(value) });
    return recorded("call-ok", { results: answers });
  };
  hub.call = (name, value, to) => {
    hub.calls.push({ name, value, routes: to });
    if (!hub.slow) return Promise.resolve(reply(name, value, to));
    return new Promise((done) =>
      waiting.push(() => done(reply(name, value, to))),
    );
  };
  hub.read = async (route, names) =>
    recorded("read", {
      values: Object.fromEntries(
        names
          .filter((n) => announced.has(n))
          .map((n) => [
            n,
            outcome("ok", { route, value: values.get(route)?.[n] }),
          ]),
      ),
    });
  return hub;
}

/**
 * Gives each of `hub`'s traces `seconds` of samples at 100 Hz up to now, a
 * sine of `amplitude`, and a spectrum of 50 bins from 1 Hz to 50 Hz, as
 * large, so each plot draws its axes, its legend's values and its cursors'
 * readout.
 */
export function feed(hub, seconds = 20, amplitude = 1) {
  const session = hub.session,
    perf = clock.now(),
    traces = [...session.traces.values()];
  for (const t of traces) {
    const xs = Float64Array.from({ length: seconds * 100 }, (_, i) => i / 100);
    const ys = Float32Array.from(
      xs,
      (x) => amplitude * Math.sin(x + t.meta.id),
    );
    session.apply(
      {
        kind: "points",
        chunks: [{ id: t.meta.id, level: 0, brk: false, xs, ys }],
      },
      perf,
    );
  }
  const f = Float32Array.from({ length: 50 }, (_, i) => i + 1);
  session.apply(
    {
      kind: "spectra",
      spectra: traces.map((t) => ({
        id: t.meta.id,
        f,
        a: f.map((v) => amplitude / v),
        floor: 0.02 * amplitude,
      })),
    },
    perf,
  );
  session.tick(perf);
}
