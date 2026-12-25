// Property rows, the edit bar under them, and the notice of the last device
// write: the real components over a real Page, with no browser, and three
// devices that take a value, answer an error, refuse, answer late or go away.
//
// `walk` plays steps of a person, of the devices and of time, written as
// "click settings:gain; type 10 Enter; turn /1 gain 7; revert". Beside them
// it keeps a small model: what each device holds, the calls not answered
// yet, the rows picked, the stars, and what Revert would put back. After
// each step the page must be what the model says. STORIES are walks worth
// reading, each with what the page's notices said in it; the property plays
// them, and random ones. What holds in them all:
// - Rows are picked as pick.ts says, over the rows shown in page order,
//   across panels and past the Signals list, and those of a panel folded or
//   hidden are picked again once it shows (round 1 #8 to #11).
// - The menu, a star and a drag onto Favorites act on every row picked when
//   they are on one of them, else on that row alone, as one step of undo
//   (round 1 #13 and #27; round 2 Selection #13 and #15).
// - One edit bar, under the panel picked in last, edits the rows picked when
//   they are of one kind, else says they are of several (round 2 Selection
//   #8 to #11). It calls each row on the devices checked that have it and
//   find it unlocked, and only with what its type takes.
// - A cell shows the value sent until its answer comes, then what its device
//   holds, and beside it what became of the last call.
// - The notice is of the write or Revert started last. Revert puts the old
//   value back where a checked device still shows the one written, names the
//   rest, and is off once a device written has gone (round 2 Device writes
//   #1 to #6). A run of actions reports, and has none.
// - A call its device marks, and a run of several actions, ask first, send
//   nothing before a yes, and then do what was asked, whatever changed since.
// - Ctrl+Z writes to no device. It takes back no edit made before a write or
//   a run that could be put back or was just made, and says why.
import { flushSync } from "svelte";
import { toast as sonner } from "svelte-sonner";
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import {
  change,
  entry,
  message,
  outcome,
  reply,
  trace,
} from "../../tests/fixtures/hub.js";
import { alone, gone, press, settle, text, tipOf } from "./alone.ts";
import * as clock from "./clock.ts";
import { writeTables } from "./copy.ts";
import { PANELS, SIDES } from "./docks.svelte.ts";
import { lastKey } from "./keyrouter.ts";
import { pickBy } from "./pick.ts";
import Properties from "./Properties.svelte";
import * as words from "./words.ts";
import WriteNotice from "./WriteNotice.svelte";
import { NOTICE_MS, OK_MS, POINT_MS, REVERT_MS } from "./writes.svelte.ts";
import type { PanelId } from "./docks.svelte.ts";
import type { Step } from "./history.svelte.ts";
import type { Hub } from "./hub.svelte.ts";
import type { Channel } from "./properties.ts";
import type { GroupInfo, RpcInfo } from "./protocol.ts";
import type { DeviceResult, Left, Notice } from "./words.ts";

vi.mock("svelte-sonner");
vi.mock("./copy.ts", async (real) => ({
  ...(await real<typeof import("./copy.ts")>()),
  writeTables: vi.fn(async () => {}),
}));
afterEach(gone);

const all = <E extends HTMLElement>(
  selector: string,
  within: ParentNode = document,
) => [...within.querySelectorAll<E>(selector)];
const unique = <T>(items: readonly T[]) => [...new Set(items)];
const count = (n: number, one: string, many = `${one}s`) =>
  `${n} ${n === 1 ? one : many}`;
/** Presses `key` on `el`, `mods` held. */
function strike(el: Element, key: string, mods: KeyboardEventInit = {}) {
  el.dispatchEvent(
    new KeyboardEvent("keydown", {
      key,
      bubbles: true,
      cancelable: true,
      ...mods,
    }),
  );
  flushSync();
}
/** Types `value` in `field`, in place of what it holds. */
function typeIn(field: HTMLInputElement, value: string) {
  field.value = value;
  field.dispatchEvent(new Event("input", { bubbles: true }));
  flushSync();
}
/** The button of `within` whose words start with `name`, which can be pressed. */
const button = (name: string, within: ParentNode) =>
  all<HTMLButtonElement>("button", within).find(
    (b) => text(b).startsWith(name) && !b.disabled,
  );

const ROUTES = ["/0", "/1", "/2"];
const label = (route: string) => words.device({ route, name: "test" });
/** Every entry, with the type written to it, or 'action', or '' for one that only shows. */
const KINDS: Record<string, string> = {
  gain: "u8",
  level: "u8",
  mode: "u8",
  offset: "f32",
  enable: "bool",
  sync: "bool",
  temp: "",
  reboot: "action",
  save: "action",
  zero: "action",
  arm: "bool",
};
const has = (route: string, name: string) =>
  !(name === "level" && route === "/2") && !(name === "zero" && route === "/0");
/** The value of `name` whose write asks first on `route`, 'always' for any call, or none. */
const confirmOf = (route: string, name: string) =>
  name === "reboot"
    ? "always"
    : name === "arm"
      ? { "/1": "true", "/2": "false" }[route]
      : undefined;
/** The panels of rows as the docks show them: the first in the left one, over the Signals list, the rest in the right one. */
const SHOWN = ["settings", "favorites", "reports", "actions", "other"] as const;
/** The panel an entry is in, by its channel. */
const homeOf = (name: string): PanelId =>
  KINDS[name] === "action"
    ? "actions"
    : !KINDS[name]
      ? "reports"
      : name === "arm"
        ? "other"
        : "settings";
/** A row's key names its panel, then its entry. */
const nameOf = (key: string) => key.split(":")[1],
  panelOf = (key: string) => key.split(":")[0];

/** A call of row `name` on the devices at `routes`: a write of `text`, or a run for ''. */
interface Call {
  name: string;
  text: string;
  routes: string[];
}
/** Calls made as one, and what follows the last of their `left` answers. */
interface Op {
  left: number;
  results: DeviceResult[];
  end(results: DeviceResult[]): void;
}
/** What a write changed on one device, which had come back `back` times. */
interface Changed {
  name: string;
  route: string;
  old: string;
  wrote: string;
  back: number;
}
/** What keeps Ctrl+Z from the edits `made` before it: a run or a write with no Revert, `until` a time, or a Revert offered. */
interface Hold {
  why: "action" | "unknown" | "revert";
  made: readonly Step[];
  until: number;
}
interface Offer extends Hold {
  hub: number;
  toggle: boolean;
  changed: Changed[];
}

/** The devices behind `hub`: `holds` is what each holds, `is` how each answers, and `back` how often each came back. */
function rig(hub: Hub) {
  const first = (i: number): Record<string, unknown> => ({
    gain: 5,
    level: 4,
    offset: i ? 3 : 2,
    enable: !i,
    sync: false,
    temp: 20,
    arm: i === 2,
  });
  const holds = Object.fromEntries(ROUTES.map((route, i) => [route, first(i)]));
  const is = Object.fromEntries(ROUTES.map((route) => [route, "ok"])),
    back = Object.fromEntries(ROUTES.map((route) => [route, 0]));
  const calls: Call[] = [],
    waiting: ((reply: ReturnType<typeof message>) => void)[] = [];
  vi.spyOn(hub, "call").mockImplementation((name, text, routes) => {
    calls.push({ name, text, routes });
    return new Promise((done) => waiting.push(done));
  });
  vi.spyOn(hub, "read").mockImplementation(async () =>
    reply("read", { values: {} }),
  );
  const say = (type: string, fields: object) =>
    hub.text(change(type, hub.seq + 1, fields));
  /** What a device states of entry `name`: `gain` is locked while `sync` is on. */
  const stated = (route: string, name: string) => {
    const kind = KINDS[name],
      action = kind === "action",
      confirm = confirmOf(route, name),
      owner = name === "gain" && { owned_by: { entry: "sync" } };
    const [channel] = PANELS[homeOf(name)].channels!,
      access = action ? [] : kind ? ["read", "write"] : ["read"];
    return entry(action ? null : kind || "f32", {
      name,
      action,
      channel,
      access,
      readable: !action,
      ...(confirm && { confirm }),
      ...owner,
    });
  };
  const devices = {
    holds,
    is,
    back,
    calls,
    hubs: 0,
    /** Announces what `route` holds: no device announces `mode`, whose value is known once written. */
    announce(route: string) {
      const told = Object.entries(holds[route]).filter(
        ([name]) => has(route, name) && name !== "mode",
      );
      say("settings", { route, values: Object.fromEntries(told) });
    },
    presence: (route: string) =>
      say("device", {
        route,
        name: "test",
        serial: route,
        presence: is[route] === "lost" ? "lost" : "alive",
      }),
    /** Connects the page to a new hub of the devices. */
    connect() {
      hub.text(message("hub", { id: `hub ${++devices.hubs}`, seq: 0 }));
      say("routes", { mounts: null, routes: ROUTES });
      for (const id of [0, 1])
        hub.text({ seq: hub.seq + 1, ...trace({ id, name: `signal ${id}` }) });
      for (const route of ROUTES) {
        devices.presence(route);
        say("table", {
          route,
          groups: [],
          rpcs: Object.keys(KINDS)
            .filter((name) => has(route, name))
            .map((name) => stated(route, name)),
        });
        devices.announce(route);
      }
    },
    /** Answers `call`, the oldest one waiting, as the server does, and gives each device's outcome: where one refuses, none is sent it. */
    answer({ name, text, routes }: Call) {
      const refused = routes.some((r) => is[r] === "refused");
      const results = routes.map((route) => {
        if (refused)
          return is[route] === "refused"
            ? outcome("refused", { route, error: "no such RPC" })
            : outcome("skipped", { route });
        if (is[route] === "lost")
          return outcome("unknown", { route, error: "timed out" });
        if (is[route] === "busy")
          return outcome("error", { route, error: "busy" });
        if (text) {
          holds[route][name] = JSON.parse(text);
          devices.announce(route);
        }
        return outcome("ok", {
          route,
          value: is[route] === "bare" || !text ? null : JSON.parse(text),
        });
      });
      waiting.shift()!(
        reply(refused ? "call-refused" : "call-ok", { results }),
      );
      return results;
    },
  };
  devices.connect();
  return devices;
}

/** Plays `steps`, holds the page to the model after each, and returns what its notices said, in order. */
async function walk(steps: string) {
  const { hub, page, time, show } = alone(),
    { docks, drags, history, selection, writes } = page,
    ends = new AbortController();
  vi.clearAllMocks();
  document.elementsFromPoint = () => [];
  const devices = rig(hub),
    { holds, is, back } = devices;

  // The page: a panel of each kind of row, the notice, and a press heard first, as App.svelte hears it.
  docks.toggle("other");
  docks.moveTo("settings", "left", 0);
  const open = (id: PanelId) =>
    SIDES.some(
      (side) =>
        docks.shown(side) && docks[side].some((p) => p.id === id && p.open),
    );
  window.addEventListener("pointerdown", (e) => selection.press(e), {
    capture: true,
    signal: ends.signal,
  });
  const notices = show(WriteNotice, { writes }),
    panels: Record<string, HTMLElement> = {};
  for (const id of SHOWN) {
    const { channels } = PANELS[id];
    const props = {
      panel: id,
      channels,
      drags,
      get devices() {
        return open(id) ? page.checked : [];
      },
      get filter() {
        return page.propertyFilter;
      },
    };
    panels[id] = show(Properties, props);
  }
  panels.favorites.dataset.takes = "rows";
  const grid = (id: string) => panels[id].querySelector("[role=grid]"),
    bar = () => document.querySelector<HTMLElement>(".write-bar");
  const field = () => bar()?.querySelector("input"),
    menuItems = () => all("[role=menu][data-state=open] [role=menuitem]");
  /** The rows the page shows, left to right and top to bottom, as they were after the step before. */
  let rows: { key: string; el: HTMLElement }[] = [],
    order: string[] = [];
  const rowOf = (key: string) => rows.find((r) => r.key === key)?.el;

  // The model. Of the rows: those picked, shown or not, in the order picked; the one a Shift pick runs from, undefined once undo moved it;
  // the one picked last; the devices unchecked; the stars, and the steps of undo they made.
  let picks: string[] = [],
    anchor: string | null | undefined = null,
    at: string | null = null;
  let unchecked: string[] = [],
    stars: string[] = [],
    redos: string[] = [];
  const undos: string[] = [];
  /** Of the calls: those not answered, oldest first, each of the hub it went to; what each cell's last came to; and what `mode` took last. */
  const queue: (Call & { op: Op; hub: number })[] = [],
    took = new Map<string, string>();
  const last = new Map<
    string,
    { call: Call; state: string; error?: string; until: number }
  >();
  /** Of the notice: the write or Revert started last, the Revert offered, what holds Ctrl+Z else, what the last Ctrl+Z was held by, and the question asked. */
  let latest: Op | null = null,
    offer: Offer | null = null,
    hold: Hold | null = null,
    by: Hold | null = null,
    marked = 0;
  let notice: (Notice & { left: number }) | null = null,
    hovered = false,
    kept = false;
  let question: {
    says: ReturnType<typeof words.confirmAsk>;
    go(): void;
  } | null = null;
  /** What the page owes this step: its calls, and its other notices. */
  const calls: Call[] = [],
    owed: [level: string, text: string, detail: string][] = [];
  let draft = { of: "", text: "" };

  const checked = (name?: string) =>
    ROUTES.filter((r) => !unchecked.includes(r) && (!name || has(r, name)));
  const sending = (route: string, name: string) =>
    queue.findLast(
      (c) =>
        c.hub === devices.hubs &&
        c.name === name &&
        c.text &&
        c.routes.includes(route),
    );
  /** The value a cell shows: the one sent last while its answer is out, else what the device holds, as far as it told. */
  function shows(route: string, name: string) {
    const v =
      sending(route, name)?.text ??
      (name === "mode" ? took.get(route) : holds[route][name]);
    return v === undefined ? undefined : String(v);
  }
  const values = (names: string[]) =>
    names.flatMap((name) => checked(name).map((r) => shows(r, name)));
  const locked = (route: string, name: string) =>
    name === "gain" && shows(route, "sync") === "true";
  const picked = () => picks.filter((k) => order.includes(k));
  /** The names a menu, a star or a drag on row `key` acts on, in page order. */
  const carried = (key: string) =>
    picked().includes(key)
      ? unique(order.filter((k) => picks.includes(k)).map(nameOf))
      : [nameOf(key)];
  /** The names the bar edits: those picked, in the order picked, or the row picked last once none is. */
  const edited = () =>
    !at || !order.includes(at)
      ? []
      : unique((picked().length ? picked() : [at]).map(nameOf));
  const kinds = () => unique(edited().map((name) => KINDS[name]));
  /** Whether every device shows `v` for every row the bar edits. */
  const every = (v: string | undefined) =>
    values(edited()).every((shown) => shown === v);
  /** What the field holds as its rows are picked: the value they share. */
  const filled = () =>
    kinds().length === 1 && every(values(edited())[0])
      ? (values(edited())[0] ?? "")
      : "";
  /** Whether a device of the call marks it, to be asked about first. */
  const asks = ({ name, text, routes }: Call) =>
    routes.some((r) =>
      ["always", text || null].includes(confirmOf(r, name) ?? ""),
    );
  const reached = (on: readonly Call[]) =>
    unique(on.flatMap((c) => c.routes)).length;
  /** Why the Revert offered is off, or null while it is not. */
  function off({ hub, changed }: Offer) {
    if (hub !== devices.hubs) return words.revertOff(null, "reconnected");
    const gone = changed.find(
      (c) => is[c.route] === "lost" || back[c.route] !== c.back,
    )?.route;
    return gone
      ? words.revertOff(
          label(gone),
          is[gone] === "lost" ? "disconnected" : "reconnected",
        )
      : null;
  }

  /** Does `go` at once with nothing to ask, else once a person says yes to `says`. */
  const ask = (
    says: ReturnType<typeof words.confirmAsk> | false,
    go: () => void,
  ) => (says ? void (question = { says, go }) : go());
  /** Makes `on` at once, and has `end` follow the last answer. */
  function send(on: Call[], end: Op["end"]) {
    const op: Op = { left: on.length, results: [], end };
    for (const { name, text, routes } of on) {
      const call = { name, text, routes, op, hub: devices.hubs };
      queue.push(call);
      calls.push({ name, text, routes });
      for (const r of routes)
        last.set(`${name} ${r}`, { call, state: "busy", until: Infinity });
    }
    if (!on.length) end([]);
    return op;
  }
  /** Takes the notice away, and with it its Revert, or what a write with none held Ctrl+Z for. */
  function untell() {
    notice = offer = null;
    hovered = kept = false;
    if (hold?.why === "unknown") hold = null;
  }

  function write(names: string[], text: string) {
    const toggle = KINDS[names[0]] === "bool";
    const on = names
      .map((name) => ({
        name,
        text,
        routes: checked(name).filter((r) => !locked(r, name)),
      }))
      .filter((c) => c.routes.length);
    const marks = on.filter(asks).map((c) => c.name);
    ask(marks.length > 0 && words.confirmAsk(marks, text, reached(on)), () => {
      // The value a cell shows is the old one, unless it is one still being sent.
      const old = new Map(
        on.flatMap((c) =>
          c.routes.map((r) => [
            `${c.name} ${r}`,
            sending(r, c.name) ? undefined : shows(r, c.name),
          ]),
        ),
      );
      const hub = devices.hubs,
        made = history.undos,
        before = { ...back };
      offer = hold = null;
      const mine = (latest = send(on, (results) => {
        if (latest !== mine) return;
        const ok = results.filter((r) => r.state === "ok"),
          changed: Changed[] = [],
          unknownOld: string[] = [];
        for (const { name, route } of ok) {
          const was = old.get(`${name} ${route}`);
          if (was === undefined) unknownOld.push(label(route));
          else
            changed.push({
              name,
              route,
              old: was,
              wrote: text,
              back: before[route],
            });
        }
        // Revert is for the devices whose old value is known; with none of those, Ctrl+Z says so while the notice is up.
        if (changed.length && hub === devices.hubs)
          offer = {
            why: "revert",
            made,
            until: Infinity,
            hub,
            toggle,
            changed,
          };
        else if (ok.length && hub === devices.hubs)
          hold = { why: "unknown", made, until: Infinity };
        const olds = unique(changed.map((c) => c.old)),
          was =
            on.length === 1 && !unknownOld.length && olds.length === 1
              ? olds[0]
              : undefined;
        const says = words.wrote({
          rows: on.map((c) => c.name),
          toggle,
          value: text,
          results,
          was,
          unknownOld: unique(unknownOld),
          revert: !!offer,
        });
        notice = { ...says, left: offer ? REVERT_MS : NOTICE_MS };
      }));
    });
  }
  /** Revert, pressed while `mine` is offered: a call for each row and old value. Its notice stays while it asks. */
  function revert(mine: Offer) {
    const calls: Call[] = [],
      left: Left[] = [];
    for (const { name, route, old, wrote } of mine.changed) {
      const now = shows(route, name),
        same = calls.find((c) => c.name === name && c.text === old);
      if (unchecked.includes(route))
        left.push({ label: label(route), name, why: "unchecked" });
      else if (now !== wrote)
        left.push({ label: label(route), name, now, why: "changed" });
      else if (same) same.routes.push(route);
      else calls.push({ name, text: old, routes: [route] });
    }
    const marks = calls.filter(asks),
      texts = unique(marks.map((c) => c.text));
    kept = marks.length > 0;
    ask(
      kept &&
        words.confirmAsk(
          unique(marks.map((c) => c.name)),
          texts.length === 1 ? texts[0] : null,
          reached(calls),
        ),
      () => {
        if (offer !== mine || off(mine)) return;
        offer = hold = null;
        const op: Op = (latest = send(calls, (results) => {
          if (calls.length && latest !== op) return;
          const put = unique(
            results.filter((r) => r.state === "ok").map((r) => r.name),
          );
          const olds = unique(
              calls.filter((c) => put.includes(c.name)).map((c) => c.text),
            ),
            old = put.length === 1 && olds.length === 1 ? olds[0] : undefined;
          notice = {
            ...words.reverted({
              rows: unique(mine.changed.map((c) => c.name)),
              toggle: mine.toggle,
              results,
              old,
              left,
            }),
            left: NOTICE_MS,
          };
        }));
      },
    );
  }
  /** A run of actions `names`, one after the other, up to the first that does not run on every device. */
  function run(names: string[]) {
    const on = names.map((name) => ({ name, text: "", routes: checked(name) }));
    ask(
      names.length > 1
        ? words.runAsk(names, reached(on))
        : asks(on[0]) && words.confirmAsk(names, undefined, reached(on)),
      () => {
        const made = history.undos,
          done: string[] = [];
        function report(
          failed: { name: string; results: DeviceResult[] } | null,
        ) {
          if (done.length || failed!.results.some((r) => r.state === "ok"))
            hold = { why: "action", made, until: clock.now() + NOTICE_MS };
          const { level, text, detail } = words.ran({
            names,
            done,
            failed,
            devices: reached(on),
          });
          owed.push([level, text, detail.join("\n")]);
        }
        const next = () => {
          if (done.length === on.length) return report(null);
          const { name } = on[done.length];
          send([on[done.length]], (results) => {
            if (!results.every((r) => r.state === "ok"))
              return report({ name, results });
            done.push(name);
            next();
          });
        };
        next();
      },
    );
  }
  /** The oldest call is answered. A device that did not answer may have taken it, so what it holds is not known until it says. */
  async function answer() {
    const call = queue.shift()!,
      { name, op } = call,
      results = devices.answer(call);
    for (const { route, state, error } of results) {
      const cell = `${name} ${route}`,
        until = state === "ok" ? clock.now() + OK_MS : Infinity;
      // A cell shows what its newest call came to.
      if (last.get(cell)?.call === call)
        last.set(cell, { call, state, error, until });
      if (name !== "mode" || call.hub !== devices.hubs) continue;
      if (state === "ok") took.set(route, call.text);
      if (state === "unknown") took.delete(route);
    }
    await settle();
    op.results.push(
      ...results.map((r) => ({ ...r, name, label: label(r.route) })),
    );
    if (--op.left === 0) op.end(op.results);
  }

  /** Picks row `key`, with Ctrl or Shift held. */
  function pick(
    key: string,
    mods: { ctrlKey?: boolean; shiftKey?: boolean } = {},
  ) {
    const next = pickBy(
      order,
      { picked: picked(), anchor: anchor ?? null },
      key,
      mods,
    );
    picks = [...next.picked];
    anchor = next.anchor;
    at = key;
  }
  /** Stars `names`, or takes their stars away: one step of undo, named for how many it changes. */
  function pin(names: string[], on: boolean) {
    const n = names.filter((name) => stars.includes(name) !== on).length;
    if (!n) return;
    stars = on
      ? unique([...stars, ...names])
      : stars.filter((name) => !names.includes(name));
    undos.push(
      `${on ? "Add" : "Remove"} ${n > 1 ? `${n} ` : ""}${on ? "to" : "from"} Favorites`,
    );
    redos = [];
  }
  /** Undo or redo of `step` puts back the stars, and the rows picked with them. */
  function restored(
    says: string,
    { label }: Step,
    { favorites }: Step["before"],
    { rows, rowAt }: Step["selBefore"],
  ) {
    stars = [...favorites];
    picks = [...rows];
    anchor = undefined;
    if (rows.length) at = rowAt;
    owed.push(["", `${says}: ${label}`, ""]);
  }

  /** What a person does, each step first in the model, then on the page. A question covers the page, so none is made while one waits. */
  const PERSON: Record<string, (on: string, how: string) => unknown> = {
    click(key, held) {
      const el = rowOf(key);
      if (!el) return;
      const mods = {
        ctrlKey: held === "ctrl",
        shiftKey: held === "shift" && anchor !== undefined,
      };
      pick(key, mods);
      // A plain click on an action's button runs it.
      if (panelOf(key) === "actions" && !mods.ctrlKey && !mods.shiftKey)
        run([nameOf(key)]);
      press(el.querySelector("td:last-child") ?? el, mods);
    },
    /** A right-click picks a row not picked alone, and its menu acts on every row picked. An action's button has none. */
    async menu(key, item) {
      const el = rowOf(key);
      if (!el || panelOf(key) === "actions") return;
      if (!picked().includes(key)) pick(key);
      el.querySelector("td")!.dispatchEvent(
        new MouseEvent("contextmenu", {
          bubbles: true,
          cancelable: true,
          button: 2,
        }),
      );
      await settle();
      const names = carried(key),
        add = names.filter((n) => !stars.includes(n)),
        remove = names.filter((n) => stars.includes(n));
      const [same, another] = unique(values(names)),
        on = checked().filter((r) => names.some((n) => has(r, n))),
        rows = `${names.length} rows`;
      const n = (some: string[]) =>
        some.length > 1 || (add.length && remove.length)
          ? `${some.length} `
          : "";
      expect(menuItems().map(text), `the menu of ${key}`).toEqual([
        names.length > 1
          ? `Copy ${rows}${rows} · ${count(on.length, "device")}CtrlC`
          : `Copy row${(another === undefined && same) || "Mixed"}CtrlC`,
        ...(add.length
          ? [`Add ${n(add)}to Favorites${stars.length} starred`]
          : []),
        ...(remove.length
          ? [`Remove ${n(remove)}from Favorites${stars.length} starred`]
          : []),
      ]);
      const chosen = menuItems().find((m) => text(m).startsWith(item));
      if (!chosen)
        return strike(all("[role=menu][data-state=open]")[0], "Escape");
      press(chosen);
      if (item !== "Copy")
        return pin(item === "Add" ? add : remove, item === "Add");
      // Each row once, in page order, each value under its device.
      const header = ["Property", ...checked().map((r) => `${r} test`)];
      const copied = names.map((name) => [
        name,
        ...checked().map((r) => (has(r, name) ? (shows(r, name) ?? "") : "")),
      ]);
      expect(vi.mocked(writeTables).mock.lastCall).toEqual([
        [{ title: "", header, rows: copied }],
      ]);
      owed.push([
        "success",
        `Copied ${count(names.length, "property", "properties")}`,
        "",
      ]);
    },
    star(key) {
      const star = rowOf(key)?.querySelector("button.star");
      if (!star) return;
      pin(carried(key), !stars.includes(nameOf(key)));
      press(star);
    },
    /** A row or an action's button dragged onto Favorites is starred there, with those picked with it; elsewhere, or after Escape, nothing is. */
    carry(key, to) {
      const el = rowOf(key);
      if (!el) return;
      document.elementsFromPoint = () => [
        to === "elsewhere" ? document.body : panels.favorites,
      ];
      const mouse = (type: string, clientX: number) =>
        el.dispatchEvent(
          new MouseEvent(type, {
            bubbles: true,
            cancelable: true,
            clientX,
            buttons: 1,
          }),
        );
      mouse("pointerdown", 0);
      mouse("pointermove", 9);
      expect(drags.carrying).toMatchObject({
        names: carried(key),
        over: to !== "elsewhere",
      });
      if (to === "Escape") strike(document.body, "Escape");
      if (to === "Favorites") pin(carried(key), true);
      mouse("pointerup", 9);
      mouse("click", 9);
      expect(drags.carrying).toBe(null);
    },
    /** A key in a table moves over its rows, from its first when none of them is the one picked last; with Shift it picks the run; Ctrl+A picks them all. */
    move(id, key) {
      const keys = order.filter((k) => panelOf(k) === id),
        i = at === null ? -1 : keys.indexOf(at),
        end = keys.length - 1;
      if (!grid(id)) return;
      const [name, shiftKey] = [
        key.replace("Shift ", ""),
        key.startsWith("Shift ") && anchor !== undefined,
      ];
      const to = {
        Home: 0,
        End: end,
        ArrowDown: Math.min(end, i + 1),
        ArrowUp: Math.max(0, i - 1),
      }[name];
      if (to === undefined) [picks, at] = [keys, i < 0 ? keys[0] : at];
      else pick(keys[to], { shiftKey });
      strike(grid(id)!, name, { shiftKey, ctrlKey: name === "a" });
    },
    /** Enter in the table the bar is under runs its actions, turns its switches, or goes to its field; in another it does nothing. */
    enter(id) {
      const [kind, another] = at && panelOf(at) === id ? kinds() : [];
      if (!grid(id)) return;
      if (another !== undefined) owed.push(["", words.ONE_KIND, ""]);
      else if (kind === "action") run(edited());
      else if (kind === "bool")
        write(edited(), every("true") ? "false" : "true");
      strike(grid(id)!, "Enter");
      if (kind?.match(/\d/) && another === undefined && field())
        expect(
          document.activeElement === field(),
          "the field has the keys",
        ).toBe(true);
    },
    /** Text typed in the field is written by Enter or the button when it is a value of the rows' type, and put back by Escape. */
    type(typed, then) {
      const value = typed === "nothing" ? "" : typed;
      if (!field() || (then === "Escape" && value === filled())) return;
      const good =
        kinds()[0] === "f32"
          ? Number.isFinite(parseFloat(value))
          : /^\d+$/.test(value) && +value < 256;
      typeIn(field()!, value);
      const free = edited().some((name) =>
        checked(name).some((r) => !locked(r, name)),
      );
      const offered = [
        !!bar()!.querySelector(".why"),
        !!button("Write", bar()!),
      ];
      expect(
        offered,
        `${typed} is said to be wrong, and can be written`,
      ).toEqual([value !== "" && !good, good && free]);
      draft.text = then === "Escape" ? filled() : value;
      if (good && then !== "Escape") write(edited(), value);
      if (then !== "button") strike(field()!, then);
      else if (good && free) press(button("Write", bar()!)!);
    },
    press(name) {
      const pressed = bar() && button(name, bar()!);
      if (!pressed) return;
      if (name === "Run") run(edited());
      else write(edited(), name === "On" ? "true" : "false");
      press(pressed);
    },
    revert() {
      if (!offer || off(offer)) return;
      revert(offer);
      press(button(words.REVERT, notices)!);
    },
    /** Escape, or a press on nothing of the page's, lets go of the rows. */
    leave(how) {
      if (picked().length || how !== "Escape") [picks, anchor] = [[], null];
      if (how === "Escape") strike(document.body, "Escape");
      else press(document.body);
    },
    fold: (id) => SHOWN.forEach((panel) => panel === id && docks.toggle(panel)),
    hide: () => docks.hide("right", !docks.hidden.right),
    /** Ctrl+Z is held by the first hold that lasts, if the last edit was made before it; else it takes that edit back. */
    undo() {
      const step = history.undos.at(-1),
        holds = [hold, offer && !off(offer) ? offer : null];
      by =
        holds.find(
          (h) => h && clock.now() < h.until && (!step || h.made.includes(step)),
        ) ?? null;
      if (by?.why === "action") owed.push(["warning", words.UNDO_ACTION, ""]);
      if (by?.why === "revert") marked = clock.now() + POINT_MS;
      if (!by && step) {
        restored("Undo", step, step.before, step.selBefore);
        redos.push(undos.pop()!);
      }
      strike(document.body, "z", { ctrlKey: true });
    },
    redo() {
      const step = history.redos.at(-1);
      if (step) {
        restored("Redo", step, step.after, step.selAfter);
        undos.push(redos.pop()!);
      }
      strike(document.body, "y", { ctrlKey: true });
    },
    /** The pointer comes on the notice, or leaves it: while it is on, the notice stays. */
    point(on) {
      hovered = !!notice && on === "on";
      notices
        .querySelector(".write-notice")
        ?.dispatchEvent(
          new MouseEvent(on === "on" ? "pointerenter" : "pointerleave"),
        );
    },
    close: () => {
      untell();
      sonner.dismiss("device-write");
      return writes.closed();
    },
    filter: (words) => (page.propertyFilter = words === "none" ? "" : words),
  };
  /** What the devices and time do, and which devices are checked, whatever the page asks, and the answer to what it asks. */
  const REST: Record<string, (on: string, how: string) => unknown> = {
    answer(how) {
      const asked = question;
      question = null;
      kept = false;
      if (how === "yes") asked?.go();
      writes.answer(how === "yes");
    },
    check(route) {
      unchecked = unchecked.includes(route)
        ? unchecked.filter((r) => r !== route)
        : [...unchecked, route];
      if (!page.unchecked.delete(route)) page.unchecked.add(route);
    },
    /** From now on the device takes what it is sent, answers with no value (bare) or an error (busy), refuses, or is lost. */
    device(route, how) {
      const turned = (is[route] === "lost") !== (how === "lost");
      if (turned && how !== "lost") back[route]++;
      is[route] = how;
      if (turned) devices.presence(route);
    },
    /** The device's value changes with no call of this page's. */
    turn(route, to) {
      const [name, value] = to.split(" ");
      if (is[route] === "lost" || !has(route, name)) return;
      holds[route][name] = JSON.parse(value);
      devices.announce(route);
    },
    slow: (on) => (slow = on === "on"),
    reply: () => queue.length && answer(),
    /** Another hub of the same devices: nothing written through the one before can be put back. */
    hub() {
      if (question) return;
      took.clear();
      last.clear();
      unchecked = [];
      devices.connect();
    },
    wait(ms) {
      time.advance(+ms);
      if (notice && !hovered && !kept && (notice.left -= +ms) <= 0) untell();
    },
  };
  let slow = false;

  /** A row as a line: its key, the marks it has, and its cells. */
  const line = (key: string, marks: Record<string, boolean>, cells: string[]) =>
    [key, ...Object.keys(marks).filter((mark) => marks[mark]), ...cells].join(
      " | ",
    );
  /** A row as it should be: a cell for each device, with a lock, what became of its last call, and as its tooltip why that did not take, or the value. */
  function expectedRow(key: string) {
    const name = nameOf(key),
      names = unique(picked().map(nameOf)),
      vs = values([name]),
      marks = { picked: picked().includes(key) };
    const cells = checked().map((r) => {
      if (!has(r, name)) return "—";
      const { state, error, until } = last.get(`${name} ${r}`) ?? {
          state: "",
          until: 0,
        },
        came = clock.now() < until ? state : "";
      const mark = { unknown: "?", error: "✕", refused: "✕", skipped: "–" }[
        came
      ];
      const value = shows(r, name) ?? "",
        shown = KINDS[name] === "action" ? "action" : value;
      return `${locked(r, name) ? "locked " : ""}${shown}${mark ?? ""} ${came} (${mark ? words.outcome(came, error) : value})`;
    });
    // The devices state `arm` differently.
    const more = {
      starred: stars.includes(name),
      last: key === at,
      "≠": vs.some((v) => v !== vs[0]),
      "!": name === "arm" && cells.length > 1,
    };
    if (panelOf(key) !== "actions")
      return line(key, { ...marks, ...more }, cells);
    // An action's button has the devices it failed on, and its place among several actions picked.
    const place =
      names.length > 1 && names.every((n) => KINDS[n] === "action")
        ? names.indexOf(name) + 1
        : 0;
    const failed = cells.filter((cell) => /[✕?]/.test(cell)).length;
    return line(key, marks, [
      `${place || ""}${name}${failed ? `✕${cells.length > 1 ? failed : ""}` : ""}`,
    ]);
  }
  function drawnRow({ key, el }: { key: string; el: HTMLElement }) {
    const pressed = (it: Element | null) =>
      it?.getAttribute("aria-pressed") === "true";
    if (el.dataset.name) return line(key, { picked: pressed(el) }, [text(el)]);
    const cells = all("td .cell", el).map((cell) => {
      if (cell.querySelector(".absent[title]")) return text(cell);
      return `${cell.querySelector(".lock") ? "locked " : ""}${text(cell).replace(" ", "")} ${cell.classList[1] ?? ""} (${cell.title})`;
    });
    const picked = el.getAttribute("aria-selected") === "true";
    const marks: Record<string, boolean> = {
      picked,
      starred: pressed(el.querySelector(".star")),
      last: el.dataset.state === "selected",
    };
    for (const mark of all(".pname .mark", el)) marks[text(mark)] = true;
    return line(key, marks, cells);
  }
  /** The edit bar as it should be: the panel it is under, all it says, and what its field holds and hints, or what kinds its rows are of. */
  function expectedBar() {
    const names = edited(),
      [kind, another] = kinds(),
      n = names.length,
      under = at && panelOf(at);
    if (!kinds().some(Boolean) || (under === "actions" && n < 2)) return null;
    const on = (free: boolean) =>
      checked().filter((r) =>
        names.some(
          (name) => has(r, name) && KINDS[name] && !(free && locked(r, name)),
        ),
      ).length;
    const to = count(on(true), "device"),
      rest = on(false) > on(true) ? ` ${on(false) - on(true)} locked` : "";
    const name = (several: string) => (n > 1 ? several : names[0]);
    if (another !== undefined) {
      const each = (
        kind: string,
        n = names.filter((name) => KINDS[name] === kind).length,
      ) =>
        ({
          "": count(n, "read-only row"),
          action: count(n, "action"),
          bool: count(n, "switch", "switches"),
        })[kind] ?? `${count(n, "value")} (${kind})`;
      return [
        under,
        `${n} rows of ${kinds().length} kinds ${words.ONE_KIND}`,
        kinds()
          .map((kind) => each(kind))
          .join(", "),
      ];
    }
    if (kind === "action")
      return [
        under,
        n > 1 ? `${n} actions Run ${n}…` : `${names[0]} Run on ${to}`,
      ];
    if (n === 1 && !on(true))
      return [under, `${names[0]} Locked while sync is on`];
    if (kind === "bool")
      return [
        under,
        `${name(`${n} switches · ${every("true") ? "On" : every("false") ? "Off" : "Mixed"}`)} On Off ${to}${rest}`,
      ];
    const [v] = values(names),
      hint = !every(v) || (n > 1 && v === undefined) ? words.MIXED : kind;
    return [
      under,
      `${name(`${n} values (${kind})`)} Write to ${to}${rest}`,
      draft.text,
      hint,
    ];
  }
  function drawnBar() {
    if (!bar()) return null;
    const says = [...bar()!.children]
      .filter((el) => !el.matches(".why"))
      .map(text)
      .filter(Boolean)
      .join(" ");
    const more = field()
      ? [field()!.value, field()!.placeholder]
      : kinds().length > 1
        ? [bar()!.querySelector<HTMLElement>(".wname")!.title]
        : [];
    return [SHOWN.find((id) => panels[id].contains(bar())), says, ...more];
  }

  /** What the page's notices said, what the write's last did, and the ways the others say it. */
  let noticed = "";
  const said: string[] = [],
    toasts = {
      "": sonner,
      success: sonner.success,
      warning: sonner.warning,
      error: sonner.error,
    };
  /** Holds the page to the model after `step`. */
  function check(step: string) {
    const nameIn = (el: HTMLElement) =>
      el.dataset.name ?? el.querySelector<HTMLElement>(".pname")!.dataset.name!;
    rows = SHOWN.flatMap((id) =>
      all("tr[id^=prop-], .action-grid button", panels[id]).map((el) => ({
        key: `${id}:${nameIn(el)}`,
        el,
      })),
    );
    order = rows.map((r) => r.key);
    const starred = stars.filter(
      (name) =>
        open("favorites") &&
        name.includes(page.propertyFilter) &&
        checked(name).length,
    );
    expect(
      order
        .filter((k) => panelOf(k) === "favorites")
        .map(nameOf)
        .sort(),
      `after ${step}, the rows of Favorites`,
    ).toEqual(starred.sort());
    expect(
      selection.rowOrder?.().filter((k) => !k.startsWith("signals:")),
      `after ${step}, the rows in page order`,
    ).toEqual(order);
    expect(
      [[...selection.rows], selection.signals.size],
      `after ${step}, the rows picked, and no signal`,
    ).toEqual([picked(), 0]);
    expect(rows.map(drawnRow), `after ${step}, the rows`).toEqual(
      order.map(expectedRow),
    );
    const of = `${at && panelOf(at)} ${edited()}`;
    if (of !== draft.of) draft = { of, text: filled() };
    expect(all(".write-bar").length).toBeLessThan(2);
    expect(drawnBar(), `after ${step}, the edit bar`).toEqual(expectedBar());
    expect(writes.asking, `after ${step}, the question`).toEqual(
      question?.says ?? null,
    );
    expect(
      [history.undos, history.redos].map((of) => of.map((s) => s.label)),
      `after ${step}, the steps of undo`,
    ).toEqual([undos, redos]);

    const why = offer && off(offer),
      can = !!offer && !why;
    const held =
      by && by === hold && by.why === "unknown"
        ? words.UNDO_UNKNOWN
        : by && by === offer && can
          ? words.USE_REVERT
          : null;
    const says =
      notice &&
      [notice.level, notice.text, ...notice.detail, why, held].filter(Boolean);
    const shown = notices.querySelector<HTMLElement>(".write-notice");
    const drawn = shown && [
        shown.dataset.level,
        ...all(".write-notice-text, .write-notice-detail", shown).map(text),
      ],
      pressed = shown?.querySelector("button");
    expect(drawn, `after ${step}, the notice`).toEqual(says);
    expect(
      [!!pressed, !!pressed?.matches(".pointed")],
      `after ${step}, whether Revert is offered, and marked`,
    ).toEqual([can, can && clock.now() < marked]);
    const newest = (of: typeof sonner.custom | typeof sonner.dismiss) =>
      vi.mocked(of).mock.invocationCallOrder.at(-1) ?? 0;
    expect(
      newest(sonner.custom) > newest(sonner.dismiss),
      `after ${step}, whether the notice is open`,
    ).toBe(!!notice);
    const calledOf = (show: typeof sonner.success) =>
      vi.mocked(show).mock.calls.splice(0);
    const told = Object.entries(toasts).flatMap(([level, show]) =>
      calledOf(show).map(([text, more]) => [
        level,
        text,
        more?.description ?? "",
      ]),
    );
    expect(told, `after ${step}, the page's other notices`).toEqual(owed);
    const saying = says?.slice(1).join("; ") ?? "";
    if (saying && saying !== noticed) said.push(saying);
    noticed = saying;
    said.push(
      ...owed
        .splice(0)
        .map(([, text, detail]) =>
          [text, ...detail.split("\n")].filter(Boolean).join("; "),
        ),
    );
  }

  await settle();
  check("the start");
  for (const step of steps.split("; ")) {
    const [does, on, ...how] = step.split(" ");
    if (question && does in PERSON) continue;
    await (PERSON[does] ?? REST[does])(on, how.join(" "));
    const sent = async () => {
      await settle();
      return expect(devices.calls.splice(0), `the calls of ${step}`).toEqual(
        calls.splice(0),
      );
    };
    await sent();
    while (!slow && queue.length) {
      await answer();
      await sent();
    }
    check(step);
  }
  ends.abort();
  return said;
}

/** Walks worth reading: what each shows, its steps, and what the notices said in it, in order. */
const STORIES: [of: string, steps: string, says: string[] | null][] = [
  [
    "Revert puts back each device that still shows the value written, and names the rest",
    "click settings:gain; type 10 Enter; turn /1 gain 7; check /2; revert",
    [
      "Set gain to 10 (was 5) · 3 devices",
      "Put gain back to 5; test (/1) changed since; left at 7 and test (/2) is unchecked; left as is",
    ],
  ],
  [
    "Enter goes to the field in the table the bar is under alone, which writes what its type takes where the row is not locked",
    "click settings:gain; enter other; enter settings; type nothing button; type 300 Enter; type x Escape; turn /1 sync true; type 10 Enter; " +
      "turn /0 sync true; turn /2 sync true; enter settings",
    ["Set gain to 10 (was 5) · 2 devices"],
  ],
  [
    "Ctrl+Z takes back a star made after a write, then points at Revert while the notice is up, then takes back the star before it",
    "star settings:level; click settings:gain; type 10 Enter; star settings:offset; undo; undo; wait 9000; point on; wait 20000; undo; " +
      "point off; wait 1000; undo; redo",
    [
      "Set gain to 10 (was 5) · 3 devices",
      "Undo: Add to Favorites",
      "Set gain to 10 (was 5) · 3 devices; Nothing undone: press Revert to undo the write",
      "Undo: Add to Favorites",
      "Redo: Add to Favorites",
    ],
  ],
  [
    "after a write and then an action, Ctrl+Z is held by the action, and once that has passed by Revert",
    "click settings:gain; type 10 Enter; click actions:save; undo; wait 5000; undo",
    [
      "Set gain to 10 (was 5) · 3 devices",
      "Ran save · 3 devices",
      "Nothing undone: a device action can't be undone",
      "Set gain to 10 (was 5) · 3 devices; Nothing undone: press Revert to undo the write",
    ],
  ],
  [
    "Revert is off once a device written goes, comes back, or the hub does",
    "click settings:gain; type 10 Enter; device /1 lost; device /1 ok; revert; hub; undo",
    [
      "Set gain to 10 (was 5) · 3 devices",
      "Set gain to 10 (was 5) · 3 devices; Revert is off: test (/1) disconnected",
      "Set gain to 10 (was 5) · 3 devices; Revert is off: test (/1) reconnected",
      "Set gain to 10 (was 5) · 3 devices; Revert is off: the hub reconnected",
    ],
  ],
  [
    "a write or a Revert answered late leaves the notice to the write after it, whose old value nobody knows",
    "slow on; click settings:gain; type 10 Enter; type 11 Enter; reply; reply; type 12 Enter; reply; revert; type 13 Enter; reply; reply",
    [
      "Set gain to 11 · 3 devices; No Revert: old value unknown",
      "Set gain to 12 (was 11) · 3 devices",
      "Set gain to 13 · 3 devices; No Revert: old value unknown",
    ],
  ],
  [
    "the device that refused, answered an error or did not answer is named",
    "click settings:gain; device /1 refused; type 10 Enter; device /1 busy; type 10 Enter; device /1 lost; type 11 button",
    [
      "Could not set gain; test (/1) refused: no such RPC; Nothing was sent to the 2 other devices",
      "Set gain to 10 · 2 of 3 devices; test (/1): busy",
      "Set gain to 11 · 2 of 3 devices; test (/1) did not answer: timed out",
    ],
  ],
  [
    "several rows are written and put back together",
    "click settings:gain; click settings:level ctrl; type 9 Enter; revert; click settings:enable; click settings:sync ctrl; " +
      "enter settings; enter settings; revert",
    [
      "Set 2 values to 9 · 3 devices",
      "Put 2 values back · 3 devices",
      "Turned on 2 switches · 3 devices",
      "Turned off 2 switches · 3 devices",
      "Put 2 switches back · 3 devices",
    ],
  ],
  [
    "a write whose old value nobody knows has no Revert, and holds Ctrl+Z while its notice is up",
    "star settings:gain; click settings:mode; device /1 bare; type 3 Enter; undo; close; undo; type 4 Enter; device /2 lost; type 5 Enter",
    [
      "Set mode to 3 · 3 devices; No Revert: old value unknown",
      "Set mode to 3 · 3 devices; No Revert: old value unknown; Nothing undone: the old value isn't known",
      "Undo: Add to Favorites",
      "Set mode to 4 (was 3) · 3 devices",
      "Set mode to 4 (was 3) · 3 devices; Revert is off: test (/2) disconnected",
      "Set mode to 5 · 2 of 3 devices; test (/2) did not answer: timed out",
    ],
  ],
  [
    "several actions ask, run in the order picked, and hold Ctrl+Z for a while",
    "star settings:gain; click actions:save ctrl; click actions:zero ctrl; click actions:reboot ctrl; press Run; answer no; press Run; answer yes; " +
      "undo; wait 5000; undo",
    [
      "Ran save, then zero, then reboot · 3 devices",
      "Nothing undone: a device action can't be undone",
      "Undo: Add to Favorites",
    ],
  ],
  [
    "a run stops at the action that failed",
    "click actions:zero ctrl; click actions:save ctrl; click actions:reboot ctrl; device /0 busy; press Run; answer yes",
    [
      "save failed on 1 of 3 devices; test (/0): busy; Ran first: zero; Not run: reboot",
    ],
  ],
  [
    "one action runs at its button, and asks where its device says so",
    "click actions:save; click actions:reboot; answer yes; click settings:gain; carry actions:save Favorites; click favorites:save; press Run",
    ["Ran save · 3 devices", "Ran reboot · 3 devices", "Ran save · 3 devices"],
  ],
  [
    "a switch asks before the turn its device marks, and so does the Revert that makes it, whose notice waits",
    "click other:arm; press On; answer yes; press Off; answer yes; revert; wait 20000; answer no; revert; wait 20000; answer yes; wait 5000",
    [
      "Turned on arm · 3 devices",
      "Turned off arm (was on) · 3 devices",
      "Put arm back to on · 3 devices",
    ],
  ],
  [
    "a yes to a Revert that has gone since does nothing",
    "turn /1 arm true; turn /2 arm false; click other:arm; press Off; answer yes; revert; device /0 lost; answer yes",
    [
      "Turned off arm · 3 devices",
      "Turned off arm · 3 devices; Revert is off: test (/0) disconnected",
    ],
  ],
  [
    "a yes writes, runs or puts back what was asked, on the devices checked as it was asked",
    "click actions:reboot; check /1; answer yes; check /1; turn /1 arm true; click other:arm; press Off; check /2; turn /0 arm true; answer yes; " +
      "check /2; revert; check /1; answer yes",
    [
      "Ran reboot · 3 devices",
      "Turned off arm (was on) · 3 devices",
      "Put arm back to on · 3 devices",
    ],
  ],
  [
    "the menu, a star and a drag act on every row picked, across panels, and rows of several kinds edit nothing",
    "click settings:sync; click other:arm shift; menu reports:temp Copy; star reports:temp; star settings:gain; click settings:level; " +
      "click actions:save ctrl; click settings:enable ctrl; menu settings:level Remove; menu settings:level Add; enter settings; undo; " +
      "carry actions:save elsewhere; carry settings:level Escape",
    [
      "Copied 6 properties",
      "Pick one kind to edit",
      "Undo: Add 3 to Favorites",
    ],
  ],
  [
    "the arrows, Home and End move over the rows of their table and stop at its ends, and Shift and Ctrl+A pick several",
    "click settings:level; move settings ArrowDown; move settings Shift ArrowDown; move settings End; move settings ArrowDown; move settings a; " +
      "move other End; move settings ArrowUp; move settings ArrowUp",
    [],
  ],
  [
    "rows of a panel folded or a dock hidden are picked again once they show, and a press on the page lets go of them all",
    "click settings:gain; click other:arm shift; fold reports; hide; click settings:level ctrl; hide; fold reports; leave Escape; click reports:temp; " +
      "leave press",
    [],
  ],
];

/** The words of a random step that stand for one of several. */
const ANY: Record<string, readonly string[]> = {
  ROW: Object.keys(KINDS).flatMap((name) => [
    `${homeOf(name)}:${name}`,
    `favorites:${name}`,
  ]),
  PANEL: SHOWN,
  DEVICE: ROUTES,
  NUMBER: [
    "settings:gain",
    "settings:level",
    "settings:mode",
    "favorites:gain",
  ],
  SWITCH: ["settings:enable", "settings:sync", "other:arm"],
  ACTION: ["actions:save", "actions:zero", "actions:reboot"],
  TEXT: ["7", "7", "9", "300", "-1", "1.5", "x", "nothing"],
};
/** What happens in a random walk, and how often: each word one of `ANY`, or of those between its bars. */
const HAPPENS: Record<string, number> = {
  "leave Escape; click NUMBER ctrl; click NUMBER ctrl; type TEXT Enter|button": 4,
  "leave Escape; click SWITCH ctrl; click SWITCH ctrl; press On|Off; answer yes|yes|no": 3,
  "leave Escape; click ACTION ctrl; click ACTION ctrl; click ACTION ctrl; press Run; answer yes|yes|no": 2,
  "click ROW": 1,
  "click ROW ctrl|shift": 1,
  "menu ROW Copy|Add|Remove|none": 1,
  "star ROW": 1,
  "carry ROW Favorites|elsewhere|Escape": 1,
  "move PANEL Home|End|ArrowDown|ArrowUp|a": 1,
  "move PANEL Shift ArrowDown|ArrowUp": 1,
  "enter PANEL": 1,
  "type TEXT Enter|Escape": 1,
  revert: 2,
  undo: 2,
  redo: 1,
  close: 1,
  "point on|off": 1,
  "leave Escape|press": 1,
  "fold PANEL": 1,
  hide: 1,
  "filter none|none|e|a": 1,
  "check DEVICE": 1,
  "answer yes|no": 1,
  "device DEVICE ok|ok|bare|busy|refused|lost": 2,
  "turn DEVICE gain|level|offset 5|7": 1,
  "turn DEVICE enable|sync|arm true|false": 1,
  "slow on|off": 1,
  reply: 2,
  hub: 1,
  "wait 1000|5000|20000": 1,
};
const happening = fc.oneof(
  ...Object.entries(HAPPENS).map(([step, weight]) => {
    const words = step
      .split(/( )/)
      .map((word) => fc.constantFrom(...(ANY[word] ?? word.split("|"))));
    return {
      weight,
      arbitrary: fc.tuple(...words).map((words) => words.join("")),
    };
  }),
);
const story = fc
  .array(happening, { minLength: 3, maxLength: 20 })
  .map((steps): (typeof STORIES)[number] => [
    "a random walk",
    steps.join("; "),
    null,
  ]);

it("rows, writes and their notice are as the model has them, whatever a person, the devices and time do", async () => {
  const plays = fc.asyncProperty(story, async ([of, steps, says]) => {
    const said = await walk(steps);
    if (says) expect(said, of).toEqual(says);
  });
  await fc.assert(plays, {
    examples: STORIES.map((story) => [story]),
    numRuns: fc.readConfigureGlobal().numRuns! / 2,
  });
}, 60_000);

it("a question still waiting is answered no once another is asked", async () => {
  const { hub, page } = alone(),
    devices = rig(hub),
    first = page.writes.run(["save", "reboot"], () => page.checked);
  void page.writes.run(["reboot", "save"], () => page.checked);
  await first;
  expect(devices.calls).toEqual([]);
  expect(page.writes.asking).toEqual({
    title: "Run 2 actions?",
    text: "reboot, then save on 3 devices.",
    cancel: "Cancel",
    run: "Run 2",
  });
});

describe("a panel of devices that state what their entries are", () => {
  const board = message("table"),
    announced = Object.entries(message("settings").values);

  /** A panel of entry or group `filter` of a device at each of `routes`, and what it shows. */
  function boards(
    filter: string,
    routes: string[],
    channels: readonly Channel[] = ["setting"],
  ) {
    const { hub, page, show } = alone(),
      say = (type: string, fields: object) =>
        hub.text(change(type, hub.seq + 1, fields));
    const busy = (route: string) => outcome("error", { route, error: "busy" });
    const call = vi
      .spyOn(hub, "call")
      .mockImplementation(async (_, __, to) =>
        reply("call-ok", { results: to.map(busy) }),
      );
    vi.spyOn(hub, "read").mockImplementation(async () =>
      reply("read", { values: {} }),
    );
    say("routes", { mounts: null, routes });
    /** Makes each device the recorded board, but for `own`, by route and entry: the value it announces, or what else it states of it. */
    function set(own: Record<string, string | number | boolean | object>) {
      for (const route of routes) {
        const stated = (rpc: RpcInfo) =>
          Object.assign(
            {},
            rpc,
            typeof own[`${route} ${rpc.name}`] === "object" &&
              own[`${route} ${rpc.name}`],
          );
        const values = announced.map(([name, v]) => [
          name,
          typeof own[`${route} ${name}`] === "object"
            ? v
            : (own[`${route} ${name}`] ?? v),
        ]);
        say("device", {
          route,
          name: own[route] ?? "test",
          serial: route,
          presence: "alive",
        });
        const groups = board.groups.map((g: GroupInfo) =>
          Object.assign({}, g, own[`${route} ${g.name}/`]),
        );
        say("table", { ...board, route, groups, rpcs: board.rpcs.map(stated) });
        say("settings", { route, values: Object.fromEntries(values) });
      }
      flushSync();
    }
    set({});
    const panel = show(Properties, {
      panel: "settings",
      channels,
      filter,
      get devices() {
        return page.checked;
      },
    });
    const thumb = () => panel.querySelector("[role=slider]"),
      names = () => all(".pname", panel);
    return {
      set,
      call,
      panel,
      thumb,
      names,
      field: () => panel.querySelector("input")!,
      /** The table, a line for each row: a name's notes in brackets, and a locked cell saying so. */
      lines: () =>
        all("tr", panel).map((tr) => {
          const note = text(tr.querySelector(".pnote"));
          return all("th, td", tr)
            .map(
              (td) =>
                `${td.querySelector(".lock") ? "locked " : ""}${text(td).replace(note, note && ` (${note})`)}`,
            )
            .join(" | ");
        }),
      /** What each part of the bar says, the choice pressed in brackets; then where its slider's thumb is between its ends, – while it is hidden. */
      bar() {
        const part = (el: Element) =>
            el.matches("[aria-pressed=true]") ? `[${text(el)}]` : text(el),
          at = thumb();
        const says = all(".write-bar > :not(.choices), .choices > *", panel)
          .map(part)
          .filter(Boolean)
          .join(" ");
        const [lo, now, hi] = [
          "aria-valuemin",
          "aria-valuenow",
          "aria-valuemax",
        ].map((end) => at?.getAttribute(end));
        return at
          ? `${says}, ${lo} < ${at.closest("[data-unset]") ? "–" : now} < ${hi}`
          : says;
      },
    };
  }

  // Groups head their rows, a group with its conflict while there is one. A row is named within its group, with what the device states
  // of it beside it. A value has its unit, a choice its name, and a value its owner locks a lock. A device not at the root heads its
  // column by its route and its name, more than eight have one column between them. A name's tooltip starts with the whole of it, then
  // the sentence of whichever device has one, which makes no difference between them.
  it("shows its groups, notes, units, names, locks and sentences", async () => {
    const ramp = boards("ramp", ["/"]);
    ramp.set({ "/ ramp.enable": true, "/ ramp.level": 4 });
    expect(ramp.lines()).toEqual([
      "Property | test",
      "ramp.level (0 … 10 V · locked while ramp.enable is on) | locked 4 V",
      "ramp",
      "enable (asks before turning on · → ramp.sweep) | true",
      "most (0 … 10 V · caps ramp.level · → ramp.sweep) | 8 V",
      "least (0 … 10 V · floors ramp.level · → ramp.sweep) | 2 V",
      "pace (→ ramp.sweep) | slow",
    ]);
    expect(await tipOf(ramp.names()[2])).toEqual([
      "ramp.most",
      "u32 · read/write",
      "0 … 10 V",
      "caps ramp.level",
      "→ ramp.sweep",
    ]);
    const shot = boards("shot", ["/", "/0"], ["setting", "report"]);
    const told = {
      "/ shot/": { about: "One shot after another." },
      "/0 shot.second": { about: "The second wait." },
    };
    shot.set({
      "/": "VMR 0412",
      "/0": "OMG 0077",
      "/ shot.conflict": "shot.rate does not divide the clock",
      "/0 shot.first": 3,
      ...told,
    });
    expect(shot.lines()).toEqual([
      "Property | VMR 0412 | /0 OMG 0077",
      "Settings",
      "shot⚠ shot.rate does not divide the clock",
      "rate (1 … 1000 Hz · → shot.second.start, shot.rest) | 100 Hz | 100 Hz",
      "first≠ (→ shot.second.start, shot.rest) | 40 | 3",
      "second (→ shot.second.start, shot.rest) | 20 | 20",
      "Reports",
      "shot⚠ shot.rate does not divide the clock",
      "second.start (read-only · ← shot.rate, shot.first, shot.second, hidden) | 42 | 42",
      "rest (read-only · ← shot.rate, shot.first, shot.second, hidden) | 38 | 38",
      "conflict≠ (read-only) | shot.rate does not divide the clock | ",
    ]);
    expect(await tipOf(shot.names()[1])).toContain("The devices differ");
    expect((await tipOf(shot.names()[2])).slice(0, 2)).toEqual([
      "shot.second",
      "The second wait.",
    ]);
    expect(
      await tipOf(shot.panel.querySelector("[data-group=shot] span")!),
    ).toEqual(["shot", "One shot after another."]);
    const act = boards("dev.reboot", ["/"], ["action"]);
    act.set({ "/ dev.reboot": { about: "Starts it anew." } });
    expect(await tipOf(act.panel.querySelector("[data-name]")!)).toEqual([
      "Starts it anew.",
      "Run on 1 device",
    ]);
    const nine = boards("load.power", [
      "/0",
      "/1",
      "/2",
      "/3",
      "/4",
      "/5",
      "/6",
      "/7",
      "/8",
    ]);
    nine.set({ "/3 load.power": 6 });
    expect(nine.lines()).toEqual([
      "Property | 9 devices",
      "load",
      "power≠ (sets load.current · ← load.current, load.resistance) | 2 values",
    ]);
  });

  // The bar offers a slider from the highest floor to the lowest cap, and none where they cross; the names of a choice; and neither, nor
  // notes, for what the devices state differently, which ! marks. A device where the row is locked is counted out.
  const LEVEL = "ramp.level (0 … 10 V · locked while ramp.enable is on)",
    PACE = "pace (→ ramp.sweep)";
  it.for<
    [own: Record<string, number | boolean | object>, row: string, bar: string]
  >([
    [
      {},
      `${LEVEL} | 2 V | 2 V`,
      "ramp.level 2 … 8 V Write to 2 devices, 2 < 2 < 8",
    ],
    [
      { "/1 ramp.most": 6 },
      `${LEVEL} | 2 V | 2 V`,
      "ramp.level 2 … 6 V Write to 2 devices, 2 < 2 < 6",
    ],
    [
      { "/0 ramp.least": 9, "/1 ramp.most": 3 },
      `${LEVEL} | 2 V | 2 V`,
      "ramp.level Write to 2 devices",
    ],
    [
      { "/0 ramp.enable": true },
      `${LEVEL} | locked 2 V | 2 V`,
      "ramp.level 2 … 8 V Write to 1 device 1 locked, 2 < 2 < 8",
    ],
    [
      { "/0 ramp.enable": true, "/1 ramp.enable": true },
      `${LEVEL} | locked 2 V | locked 2 V`,
      "ramp.level Locked while ramp.enable is on",
    ],
    [
      { "/1 ramp.level": { max: "8" } },
      "ramp.level! | 2 V | 2 V",
      "ramp.level Write to 2 devices",
    ],
    [{}, `${PACE} | slow | slow`, "ramp.pace still [slow] fast 2 devices"],
    [
      { "/1 ramp.pace": 2 },
      `${PACE.replace(" ", "≠ ")} | slow | fast`,
      "ramp.pace still slow fast 2 devices",
    ],
    [
      { "/1 ramp.pace": { choices: ["off", "on", "both"] } },
      "pace! | slow | on",
      "ramp.pace Write to 2 devices",
    ],
  ])("offers what fits every device, with %o: %s", async ([own, row, bar]) => {
    const two = boards(bar.split(" ")[0], ["/0", "/1"]);
    two.set(own);
    press(two.names()[0]);
    await settle();
    expect([two.lines().at(-1), two.bar()]).toEqual([row, bar]);
  });

  it("writes the position of the choice pressed, or where the thumb is moved to; the field holds what is typed, wherever the thumb can be", async () => {
    const pace = boards("ramp.pace", ["/0", "/1"]);
    press(pace.names()[0]);
    press(button("fast", pace.panel)!);
    expect(pace.call.mock.calls).toEqual([["ramp.pace", "2", ["/0", "/1"]]]);
    const load = boards("load.resistance", ["/0", "/1"]),
      shown = async () => {
        await settle();
        return [load.field().value, load.bar().split(", ").at(-1)];
      };
    press(load.names()[0]);
    expect(await shown(), "as it is picked").toEqual([
      "20",
      "1 < 20.98 < 1000",
    ]);
    for (const [typed, thumb] of [
      ["50", "50.95"],
      ["350", "350.65"],
      ["1e", "–"],
      ["", "–"],
    ]) {
      typeIn(load.field(), typed);
      expect(await shown()).toEqual([typed, `1 < ${thumb} < 1000`]);
    }
    load.thumb()!.dispatchEvent(new FocusEvent("focusin", { bubbles: true }));
    strike(load.thumb()!, "ArrowRight");
    expect(await shown(), "the thumb moved from the low end").toEqual([
      "10.99",
      "1 < 10.99 < 1000",
    ]);
    expect(load.call.mock.calls).toEqual([
      ["load.resistance", "10.99", ["/0", "/1"]],
    ]);
  });
});

// A table's keys act on its rows, and the page's as they do anywhere; a plot's do nothing there, though from the page they act on a plot.
it.for<[by: string | null, keys: string[]]>([
  [
    "properties",
    [
      "ArrowDown",
      "ArrowUp",
      "Home",
      "End",
      "PageDown",
      "Enter",
      "Control a",
      "Control c",
    ],
  ],
  ["page", ["1", "?", "Control z"]],
  ["deselect", ["Escape"]],
  ["pause", [" "]],
  [null, ["l", "y", "k", "f", "Delete", "|", "_", "a"]],
])("a key pressed in a table of rows is taken by %s: %o", ([by, keys]) => {
  const { hub, page, show } = alone();
  hub.text(change("routes", 1, { mounts: null, routes: ["/"] }));
  hub.text(change("table", 2, { route: "/" }));
  page.newPlotWith([]);
  vi.spyOn(page.plots.commands, "run").mockReturnValue(true);
  const panel = show(Properties, {
    panel: "settings",
    channels: PANELS.settings.channels,
    get devices() {
      return page.checked;
    },
  });
  for (const key of keys) {
    press(panel.querySelector("td")!);
    const takes = (el: Element) => {
      strike(el, key.replace("Control ", ""), {
        ctrlKey: key.startsWith("Control "),
      });
      return lastKey()?.by;
    };
    expect(takes(panel.querySelector("[role=grid]")!), key).toBe(by);
    if (by === null)
      expect(takes(document.body), `${key} on the page`).toBe("plots");
  }
});
