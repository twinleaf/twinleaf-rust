// What a plot needs of its surroundings: a PlotHost. A plot's component
// (PlotCard.svelte) is given a host and the settings of one of the host's
// plots, and reaches everything else through the host, so a plot is drawn
// and edited the same wherever it lives. The page's tiles are the plots of
// the host main.ts makes over the page's tabs; a paused copy of one of them
// (`copy`) is the one plot of a host of its own, whose settings, view,
// cursors, colours and undo steps are the copy's alone.
//
// A host is:
// - where the data comes from: `hub`, whose session holds the traces, and
//   the windows of the hub's history a paused plot reads (`readWindows`),
//   which the host asks for as each view moves;
// - the settings document: `plot(id)`, the settings of plot `id`, of a
//   Workspace of its own (`ws`), edited through the commands, `edit` and
//   `setView`, each edit a step of `history`;
// - the view: `view(id)`, plot `id`'s View, whose moves are steps of
//   `history` too, which Back and Forward go through;
// - where commands land: `commands`, the command table (commands.ts) over
//   this host's plots, and `targets(id)`, the plots a command or a gesture
//   made on plot `id` acts on; `cursors`, what a person places on the plots;
//   `pickers`, what the keys open on each plot;
// - how it looks: `colors`, each signal's colour; `hover`, the plot under
//   the pointer; and the surface it is drawn on, `renderer`, a canvas with
//   its place, size and pixel ratio (gl.ts), which whoever shows the plots
//   gives with `surface` and draws each frame with `draw`. `picture(id)` is
//   the one way to a plot's pixels;
// - the selection: `selected`, `select`, `point` and `press`;
// - `place`, what a page that lays its plots out in tabs adds (`PlotPlace`),
//   or null. The page gives it, with what its commands need of a page,
//   through `serve`; a host never served has no workspace (commands.ts
//   `needs`), and its commands that need one do not run and have no rows.

import { byRoute } from "./properties.ts";
import { CursorEdits } from "./cursors.ts";
import { Views } from "./views.ts";
import { Workspace } from "./workspace.svelte.ts";
import { History } from "./history.svelte.ts";
import { Favorites } from "./favorites.svelte.ts";
import { commands as plotCommands } from "./commands.ts";
import { Renderer, windowFrame } from "./gl.ts";
import { theme } from "./plot.ts";
import { bandsOf, canvasFits, drawFigure, paintElement } from "./figure.ts";
import { leaf } from "./layout.ts";
import { makeTab, uid } from "./tabs.ts";
import { counted } from "./menus.ts";
import { toast } from "./toast.svelte.ts";
import * as clock from "./clock.ts";
import type { HoverTime, PlotView, View } from "./plot.ts";
import type { Hub } from "./hub.svelte.ts";
import type { Trace } from "./session.svelte.ts";
import type { Colors } from "./colors.svelte.ts";
import type { Frame } from "./gl.ts";
import type { Figure } from "./figure.ts";
import type { Item, Plot } from "./tabs.ts";
import type { Services } from "./commands.ts";

/**
 * The share of the view's span asked for either side of it, so a pan or a
 * zoom out stays within the window read until the next one lands.
 */
const DETAIL_PAD = 1;
/** The points a window read asks for, for each CSS px of the surface's width, at least. */
const DETAIL_POINTS = 2;
/** What the page lays over a plot's body that its picture holds: the legend and the cursors' table. */
const LAID_OVER = ".pinned-legend, .cursor-readout";

/** What a page that lays its plots out in tabs adds to each plot. */
export interface PlotPlace {
  startMove(id: string, e: PointerEvent): void;
  /** The tab's other plots, which a signal can move to. */
  otherPlots(id: string): { id: string; label: string }[];
  /** Moves signal `key` of plot `id` to plot `to`, or with null to a new one. */
  moveSignal(id: string, key: string, to: string | null): void;
  traceDragStart(): void;
  /** A dragged signal `item` was dropped among plot `id`'s chips, `items` as dropped. */
  landSignal(
    id: string,
    item: Pick<Item, "id" | "key">,
    items?: readonly Item[] | null,
  ): unknown;
}

/** What the commands that need a workspace run through: the page's share of their `Services`. */
export type PageServices = Pick<
  Services,
  | "split"
  | "close"
  | "newPlot"
  | "copy"
  | "copyCheck"
  | "copyImage"
  | "openExport"
  | "renameTab"
  | "closeTab"
  | "dockShown"
  | "toggleDock"
  | "logShown"
  | "toggleLog"
  | "exportTabs"
  | "importTabs"
  | "openUpgrade"
> & {
  /** Told as plot `id`'s view moves. */
  viewChanged?(id: string): void;
};

export class PlotHost {
  /** Each plot's pickers the keys open, by plot id: `open(action)` opens the one for keymap.ts plot action `action` and says whether it had one. */
  pickers = new Map<string, (action: string) => unknown>();
  /** The plot under the pointer, whose time every time plot here marks. */
  hover: HoverTime = { from: null };
  /** The Renderer of the canvas the plots are drawn on, or null before `surface` gives one. */
  renderer: Renderer | null = null;
  /** What the page adds for plots laid out in its tabs (`serve`), or null. */
  place: PlotPlace | null = null;
  /** Whether its plots are drawn bare, with no header, as a copy is: never a monitor (plot.ts `monitorOf`), and a legend of names alone. */
  bare = false;
  /** The page's services (`serve`), or null. */
  #page: PageServices | null = null;
  /** Plot id to what its overview was read for. */
  #overviews = new Map<string, string>();
  /** The signals of each time plot at the last `readChanged`, by plot id. */
  #signals = new Map<string, string>();

  declare hub: Hub;
  declare ws: Workspace;
  declare history: History;
  declare views: Views;
  /** The PlotViews on the surface. */
  declare registry: Set<PlotView>;
  declare colors: Colors;
  /** The frame the surface is drawn within. */
  declare frame: () => Frame;
  /** Whether its plots can follow the newest samples. */
  declare live: boolean;
  declare selection: Workspace["selection"];
  declare cursors: CursorEdits;
  declare commands: ReturnType<typeof plotCommands>;
  /** A copy's one plot. */
  declare id?: string;

  /**
   * `hub` is the Hub; `ws` the Workspace whose plots these are, `history`
   * its History and `views` its Views; `registry` the Set of PlotViews on
   * the surface, which `draw` draws; `colors` the Colors of its signals;
   * `frame` the frame its surface is drawn within (gl.ts), the window
   * unless given; `live` whether its plots can follow the newest samples.
   */
  constructor({
    hub,
    ws,
    history,
    views,
    registry = new Set(),
    colors,
    frame = windowFrame,
    live = true,
  }: {
    hub: Hub;
    ws: Workspace;
    history: History;
    views: Views;
    registry?: Set<PlotView>;
    colors: Colors;
    frame?: () => Frame;
    live?: boolean;
  }) {
    Object.assign(this, {
      hub,
      ws,
      history,
      views,
      registry,
      colors,
      frame,
      live,
      selection: ws.selection,
      cursors: new CursorEdits(ws, history),
    });
    history.views = views;
    views.onChange = (id) => this.#viewChanged(id);
    // Each view reads the oldest time its plot can show from what the hub holds of these.
    views.tracesOf = (id: string) =>
      this.#tracesOf(this.#anywhere(id) ?? { items: [] });
    this.commands = plotCommands({
      has: (need) => (need === "live" ? this.live : this.#page !== null),
      targets: (on) => this.targets(on),
      pageTargets: (scope) => this.selection.pageTargets(scope),
      signalTargets: (key) => this.selection.signalTargets(key),
      plotOf: (id) => ({
        id,
        plot: this.plot(id),
        view: this.view(id),
        pv: this.pv(id),
      }),
      last: () => ws.focusedId,
      ws,
      selection: this.selection,
      history,
      cursors: this.cursors,
      toast,
      edit: (ids, what, fn) => this.editEach(ids, what, fn),
      group: (what, fn) => history.group(what, fn),
      split: (ids, dir, fromKeys) => this.#page!.split(ids, dir, fromKeys),
      close: (ids, fromKeys) => this.#page!.close(ids, fromKeys),
      newPlot: (keys) => this.#page!.newPlot(keys),
      trigger: (keys) => hub.trigger(keys),
      titleOf: (key) =>
        (hub.session.byKey.get(key) as { title?: string } | undefined)?.title ??
        key,
      copy: (plots) => this.#page!.copy(plots),
      copyCheck: (plots) => this.#page!.copyCheck(plots),
      copyImage: (id) => this.#page!.copyImage(id),
      openExport: (plots) => this.#page!.openExport(plots),
      picker: (id, action) => !!this.pickers.get(id)?.(action),
      renameTab: (id) => this.#page!.renameTab(id),
      closeTab: (tab) => this.#page!.closeTab(tab),
      dockShown: (side) => this.#page!.dockShown(side),
      toggleDock: (side) => this.#page!.toggleDock(side),
      logShown: () => this.#page!.logShown(),
      toggleLog: () => this.#page!.toggleLog(),
      exportTabs: () => this.#page!.exportTabs(),
      importTabs: () => this.#page!.importTabs(),
      devices: () => [...hub.session.devices.values()].sort(byRoute),
      checkFirmware: () => hub.checkFirmware(),
      openUpgrade: (route) => this.#page!.openUpgrade(route),
    });
  }

  /** Has the page serve this host's plots, with what its commands run through and `place`. */
  serve({ place, ...page }: PageServices & { place: PlotPlace }) {
    this.#page = page;
    this.place = place;
  }

  /** The settings of plot `id` of the open tab. */
  plot(id: string) {
    return this.ws.plots[id];
  }

  /** Plot `id`'s View. */
  view(id: string): View {
    return this.views.of(id);
  }

  /** The PlotView of plot `id` while it is on the surface. */
  pv(id: string): PlotView | undefined {
    for (const p of this.registry) if (p.plotId === id) return p;
    return undefined;
  }

  /** The plots a command or a gesture made on plot `id` acts on, by id: every selected plot when it is one of them, else it alone. */
  targets(id: string) {
    return this.selection.targets(id);
  }

  /** Whether plot `id` is selected. */
  selected(id: string) {
    return this.ws.selected.has(id);
  }

  /** A click on plot `id`, with Shift when `shift`, the `clicks`th of a run. */
  select(id: string, shift: boolean, clicks: number) {
    this.selection.click(id, shift, clicks);
  }

  /** Plot `id` is the one pointed at: the plot focus is in, or a press landed on. */
  point(id: string) {
    this.selection.point(id);
  }

  /** A press on plot `id`'s controls, or a menu opened on it. */
  press(id: string) {
    this.selection.pressOn(id);
  }

  /** Gives each of plots `ids` the fields `fn(plot)` returns, if any, as one step undo names `what`, with how many plots it changed when several. */
  editEach(
    ids: readonly string[],
    what: string,
    fn: (plot: Plot) => Partial<Plot> | null | undefined,
  ) {
    const changed = ids.flatMap<[string, Partial<Plot>]>((i) => {
      const plot = this.ws.plots[i],
        patch = plot && fn(plot);
      return patch &&
        Object.entries(patch).some(
          ([k, v]) =>
            JSON.stringify(v ?? null) !==
            JSON.stringify(plot[k as keyof Plot] ?? null),
        )
        ? [[i, patch]]
        : [];
    });
    this.history.group(
      changed.length > 1
        ? `${what} (${counted(changed.length, "plot")})`
        : what,
      () => {
        for (const [i, patch] of changed) this.ws.setPlot(i, patch);
      },
    );
  }

  /** Gives plot `id` the fields of `patch`, as one step undo names `what`. */
  edit(id: string, what: string, patch: Partial<Plot>) {
    this.history.group(what, () => this.ws.setPlot(id, patch));
  }

  /** Gives the fields of `patch`, what a view shows (tabs.ts VIEW_FIELDS), to each plot of plot `id`'s kind that a command made on it acts on, as one view step. */
  setView(id: string, patch: Partial<Plot>) {
    const kind = this.ws.plots[id]?.kind;
    this.history.step(() =>
      this.targets(id).forEach(
        (i) => this.ws.plots[i]?.kind === kind && this.ws.setView(i, patch),
      ),
    );
  }

  /**
   * Has the plots drawn on `canvas`, within `frame` when given (gl.ts),
   * until the function it returns is called, which gives the canvas's
   * context back. `ratio()` is the pixel ratio its pictures are taken at
   * (`picture`), and its windows read for, the frame's own unless given.
   * Whoever gives a frame of another width, or another pixel ratio, has
   * the paused plots' windows read again for it (`rereadWindows`).
   */
  surface(
    canvas: HTMLCanvasElement,
    frame = this.frame,
    ratio = () => frame().dpr,
  ) {
    this.frame = frame;
    this.#ratio = ratio;
    const renderer = (this.renderer = new Renderer(canvas, frame, ratio));
    return () => {
      renderer.dispose();
      if (this.renderer === renderer) this.renderer = null;
    };
  }

  /** The pixel ratio pictures are taken at: the surface's (`surface`). */
  #ratio = () => this.frame().dpr;

  /**
   * Draws every plot on the surface, at page time `perf`: one frame; a
   * `still` one as if no pointer were on them (PlotView `draw`), at
   * `ratio` device pixels a CSS px in place of the frame's when given.
   */
  draw(
    perf: number,
    {
      still = false,
      ratio = null,
    }: { still?: boolean; ratio?: number | null } = {},
  ) {
    this.renderer!.begin(ratio);
    for (const pv of this.registry) pv.draw(perf, still);
  }

  /**
   * Plot `id`'s picture now, as a canvas, `into` when given: its traces
   * and, over them, its axes, cursors and readouts and what the page lays
   * over them, its legend and its cursors' table, as they show on the
   * page; no hover, tip or window readout, as no pointer is on it. It is
   * the size of its body in CSS px at `ratio` device pixels each, the
   * surface's picture ratio unless given, however large the surface shows
   * it: the layout, ticks and text are the body's at its size, finer or
   * coarser. With a `figure` (figure.ts), it is that figure: the body with
   * the figure's bands above and below it, on the plot's background. The
   * surface is drawn for it, as a frame is, and read before the browser
   * takes that frame, since a WebGL canvas keeps no pixels after.
   */
  picture(
    id: string,
    {
      ratio = this.#ratio(),
      into = null,
      figure = null,
    }: {
      ratio?: number;
      into?: HTMLCanvasElement | null;
      figure?: Figure | null;
    } = {},
  ) {
    const pv = this.pv(id)!;
    this.draw(clock.now(), { still: true, ratio });
    const body = pv.drawnOn!,
      at = this.renderer!.deviceRect(body),
      out = into ?? document.createElement("canvas");
    const bands = figure ? bandsOf(figure, body.w) : { top: 0, bottom: 0 };
    const w = pv.overlay.width,
      h = pv.overlay.height,
      top = Math.round(bands.top * ratio);
    const height = figure
      ? Math.round((body.h + bands.top + bands.bottom) * ratio)
      : h;
    if (out.width !== w || out.height !== height)
      [out.width, out.height] = [w, height];
    const ctx = out.getContext("2d")!,
      look = theme(this.colors.dark ?? undefined);
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, w, height);
    if (figure) {
      ctx.fillStyle = look.bg;
      ctx.fillRect(0, 0, w, height);
    }
    ctx.drawImage(this.renderer!.canvas, at.x, at.y, w, h, 0, top, w, h);
    ctx.drawImage(pv.overlay, 0, top);
    // What the page lays over the plot, drawn where it shows over the body.
    ctx.setTransform(
      ratio,
      0,
      0,
      ratio,
      -body.x * ratio,
      -body.y * ratio + top,
    );
    for (const el of pv.body.querySelectorAll(LAID_OVER)) paintElement(ctx, el);
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    if (figure)
      drawFigure(ctx, figure, {
        width: body.w,
        plotHeight: body.h,
        area: pv.geo
          ? { x: pv.geo.plot.x - body.x, w: pv.geo.plot.w }
          : { x: 0, w: body.w },
        look,
      });
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    return out;
  }

  /**
   * Why plot `id` has no picture `width` by `height` CSS px with `figure`
   * at `ratio`, or null when it can: past the largest canvas the browser
   * draws, for the traces' surface or the picture.
   */
  pictureRefused(
    id: string,
    {
      width,
      height,
      ratio,
      figure = null,
    }: { width: number; height: number; ratio: number; figure?: Figure | null },
  ) {
    const bands = figure ? bandsOf(figure, width) : { top: 0, bottom: 0 };
    const w = Math.round(width * ratio),
      body = Math.round((height - bands.top - bands.bottom) * ratio),
      whole = Math.round(height * ratio);
    if (body < 1 || w < 1) return "Too small";
    if (!this.renderer?.fits(w, body) || !canvasFits(w, whole))
      return "Too large for this browser";
    return null;
  }

  /** The plot of `id` in any tab. */
  #anywhere(id: string) {
    return this.ws.tabs.find((t) => t.plots[id])?.plots[id];
  }

  /** The traces of `plot`'s signals that stream which the hub has: those it holds a history of, which a capture plot has none of. */
  #tracesOf(plot: Pick<Plot, "items">) {
    return plot.items
      .map((i) => this.hub.session.byKey.get(i.key))
      .filter((t) => t && !(t as { shots?: unknown }).shots) as Trace[];
  }

  /** The most points a window read asks for: DETAIL_POINTS for each CSS px across the surface, a point for each device pixel of its pictures at least. */
  #points() {
    return this.frame().w * Math.max(DETAIL_POINTS, this.#ratio());
  }

  #viewChanged(id: string) {
    this.readWindows(id);
    this.holdPaused();
    this.#page?.viewChanged?.(id);
  }

  /** Tells the hub whether a time plot here, in any tab, is paused: it holds its points, where a paused spectrum holds the spectrum it shows, and a closed plot nothing. */
  holdPaused() {
    this.hub.hold(
      this,
      this.views.anyPaused((id) => this.#anywhere(id)?.kind === "time"),
    );
  }

  // Paused, every pan or zoom asks the server for the plot's view at full
  // resolution, read from its raw buffer, which reaches back as far as the
  // history kept. Live, the decimated stream is used.
  // Every move asks, and the session paces the reads (`Session.fetchWindow`).
  /** Reads what paused plot `id` shows of the hub's history, and its whole capture; a plot that follows live holds none. */
  readWindows(id: string) {
    const v = this.views.get(id);
    if (!v || v.live) return this.dropWindows(id);
    this.#readOverview(id, v);
    const plot = this.#anywhere(id);
    if (!plot || plot.kind !== "time") return;
    const [x0, x1] = v.range(this.hub.now(clock.now()));
    this.hub.session.fetchWindow(
      id,
      "detail",
      this.#tracesOf(plot),
      x0,
      x1,
      DETAIL_PAD * (x1 - x0),
      this.#points(),
    );
  }

  /** Reads paused plot `id`'s whole captured history once, again only when its signals or its pause change. */
  #readOverview(id: string, v: View) {
    const plot = this.#anywhere(id);
    if (!plot || plot.kind !== "time") return;
    const traces = this.#tracesOf(plot);
    const oldest = this.hub.session.memory?.oldest ?? {};
    const lo = Math.min(...traces.map((t) => oldest[t.meta.id] ?? Infinity));
    const hi = v.pausedAt;
    if (!isFinite(lo) || hi === null) return;
    const key = `${hi}|${traces.map((t) => t.meta.id).join(",")}`;
    if (this.#overviews.get(id) === key) return;
    this.#overviews.set(id, key);
    this.hub.session.fetchWindow(
      id,
      "overview",
      traces,
      lo,
      hi,
      0,
      this.#points(),
    );
  }

  /**
   * Reads the windows of each plot, in any tab, that is a time plot now and
   * was none at the last call, or one of other signals: what a paused plot
   * reads changes with these, which move no view.
   */
  readChanged() {
    const time = this.ws.tabs
      .flatMap((t) => Object.values(t.plots))
      .filter((p) => p.kind === "time");
    const now = new Map(
      time.map((p) => [p.id, p.items.map((i) => i.key).join()]),
    );
    for (const [id, keys] of now)
      if (this.#signals.get(id) !== keys) this.readWindows(id);
    this.#signals = now;
  }

  /** Reads every paused plot's windows again, as after the session dropped them all, or for a surface of another width or pixel ratio. */
  rereadWindows() {
    this.#overviews.clear();
    for (const id of this.ws.allPlotIds())
      if (this.views.get(id)?.live === false) this.readWindows(id);
  }

  /** Lets go of the windows read for plot `id`, as it closes or follows live. */
  dropWindows(id: string) {
    this.#overviews.delete(id);
    this.hub.session.clearWindows(id);
  }

  /**
   * A paused copy of plot `id`, as a host of its own whose one plot, `id`
   * of the host returned, has the plot's settings, cursors and colours and
   * shows what it shows now: the stretch of time it is paused at, or shows
   * as this is called, its y ranges and a paused spectrum's spectra. The
   * copy does not follow live. Whatever is done to it changes it alone:
   * neither this host's plots, their views and undo steps, nor the page's
   * colours. Its plot is drawn bare (`bare`). `dispose` ends it.
   */
  copy(id: string) {
    const from = this.plot(id),
      perf = clock.now();
    const plot = {
      ...from,
      id: uid("p"),
      items: from.items.map((i) => ({ ...i, id: uid("c") })),
    };
    const tab = makeTab("Copy", {
      plots: { [plot.id]: plot },
      layout: leaf(plot.id),
    });
    const ws = new Workspace({ tabs: [tab], activeId: tab.id });
    const views = new Views(this.hub);
    views.setDelay(this.views.delay);
    const host = new PlotHost({
      hub: this.hub,
      ws,
      history: new History(ws, new Favorites(null)),
      views,
      colors: this.colors.copy(),
      frame: this.frame,
      live: false,
    });
    host.id = plot.id;
    host.bare = true;
    const view = host.view(plot.id);
    view.restore(this.view(id).state(), perf);
    if (view.live) view.pause(perf);
    return host;
  }

  /** Ends a host made by `copy`: the windows read for its plots and its hold on the hub's history go. */
  dispose() {
    this.views.onChange = () => {};
    for (const id of this.ws.allPlotIds()) this.dropWindows(id);
    this.hub.hold(this, false);
  }
}
