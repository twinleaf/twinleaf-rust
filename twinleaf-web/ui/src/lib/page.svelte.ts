// The page's state and what it does, all that needs none of the page to be
// drawn; App.svelte draws it.
//
// Each time plot has a View of its own (views.ts). A gesture on a plot acts
// on every selected plot when the plot is one of them, or else on it alone.
// A command from the page or the keys acts on the selection; with none, a
// view command (the toolbar, Space, Ctrl+C, Export, the eraser, pan, zoom,
// follow, fit y) on every plot shown, and a plot command on none
// (selection.svelte.ts `pageTargets`). Space pauses spectra too; the
// toolbar, pan and zoom set time plots only. Each gesture and command
// that moves views is a step of the tab's (history.svelte.ts), which each
// plot's Back and Forward go through.
import { tick, untrack } from "svelte";
import { SvelteSet } from "svelte/reactivity";
import { Drags } from "./drag.svelte.ts";
import { plotIds } from "./layout.ts";
import {
  APART,
  exportText,
  importText,
  joined,
  newPlot,
  saveTabs,
} from "./tabs.ts";
import { claim } from "./keyrouter.ts";
import { keepsKey } from "./keys.ts";
import { Docks, PANELS, SIDES } from "./docks.svelte.ts";
import { byRoute, panelRows } from "./properties.ts";
import { ROWS, SIGNAL } from "./selection.svelte.ts";
import { listed } from "./SignalList.svelte";
import { noticeOf, toast } from "./toast.svelte.ts";
import { DeviceWrites } from "./writes.svelte.ts";
import WriteNotice from "./WriteNotice.svelte";
import { MAX_COPY_ROWS, copyCheck, copyData } from "./copy.ts";
import { navigate } from "./focus.ts";
import { WINDOW_LIMITS } from "./window.ts";
import { counted } from "./menus.ts";
import * as clock from "./clock.ts";
import type { CommandId, Target } from "./commands.ts";
import type { History } from "./history.svelte.ts";
import type { Hub } from "./hub.svelte.ts";
import type { Claim } from "./keyrouter.ts";
import type { Dir } from "./layout.ts";
import type { PlotHost } from "./plothost.ts";
import type { Tab } from "./tabs.ts";
import type { Views } from "./views.ts";
import type { Workspace } from "./workspace.svelte.ts";

const plotsText = (n: number) => counted(n, "plot");
/** The plot `el` is in, by id, or null. */
const plotAt = (el: EventTarget | null) =>
  (el as Element | null)?.closest?.<HTMLElement>(".leaf[data-plot]")?.dataset
    .plot ?? null;

export class Page {
  // As main.ts makes them: `ws` holds the tabs as the page edits them, and `plots` draws the PlotViews on the page each frame.
  declare hub: Hub;
  declare ws: Workspace;
  declare history: History;
  declare views: Views;
  declare plots: PlotHost;
  declare storage: Pick<Storage, "getItem" | "setItem">;
  /** What a press, a click, a key or an undo does to the plot selection: the Workspace's. */
  declare selection: Workspace["selection"];
  declare drags: Drags;
  declare docks: Docks;
  // What the panels write to devices and run on them, and its notices
  // (writes.svelte.ts). No device write is an undo step, Revert writes
  // only to the devices checked in the Devices panel, and while it is
  // offered Ctrl+Z takes back no edit made before the write.
  declare writes: DeviceWrites;
  #writeNotice: ReturnType<typeof noticeOf>;
  /** What takes an element of the page: opening tab `id`'s name for editing, and the picker of a file of tabs. App gives it as it mounts; before that each does nothing. */
  parts: { renameTab(id: string): unknown; pickImport(): unknown } = {
    renameTab() {},
    pickImport() {},
  };

  // What the toolbar shows: whether the tab's time plots all follow live, the window and the delay.
  live = $state(true);
  span = $state(10);
  delayMs = $state(150);
  #viewMoves = $state(0);
  // Closing a tab with plots asks first: `closing` is the tab the dialog
  // asks about, and shows it. The dialog's Close button closes the tab and
  // the dialog; its Cancel and Esc close the dialog only.
  closing = $state<Tab | null>(null);
  importError = $state("");
  paletteOpen = $state(false);
  keysOpen = $state(false);
  // The export the dialog offers, or null: the plots it exports.
  exporting = $state<{ ids: string[] } | null>(null);
  upgrading = $state<{ route: string } | { all: true } | null>(null);
  // The devices unchecked in the Devices panel, by route, one set per hub,
  // and the checked ones the Properties panels show.
  unchecked = $derived.by(() => {
    void this.hub.session;
    return new SvelteSet<string>();
  });
  checked = $derived.by(() =>
    [...this.hub.session.devices.values()]
      .sort(byRoute)
      .filter((d) => !this.unchecked.has(d.route)),
  );
  /** The words every property row shown has in its name: one filter for every panel of properties. */
  propertyFilter = $state("");
  /** What the Signals list's search holds: the signals it shows are those that match. */
  signalQuery = $state("");

  constructor({
    hub,
    ws,
    history,
    views,
    plots,
    storage = localStorage,
  }: {
    hub: Hub;
    ws: Workspace;
    history: History;
    views: Views;
    plots: PlotHost;
    storage?: Pick<Storage, "getItem" | "setItem">;
  }) {
    Object.assign(this, {
      hub,
      ws,
      history,
      views,
      plots,
      storage,
      selection: ws.selection,
    });
    this.selection.changed = () => this.refreshToolbar();
    const drags = (this.drags = new Drags(
      ws,
      () => this.refreshToolbar(),
      history,
    ));
    this.writes = new DeviceWrites(
      hub,
      {
        open: () => this.#writeNotice.open(),
        close: () => this.#writeNotice.close(),
        report: (level, text, detail) => toast[level](text, [], detail),
      },
      {
        checked: (route) => !this.unchecked.has(route),
        edits: () => history.undos,
      },
    );
    this.#writeNotice = noticeOf(
      "device-write",
      WriteNotice,
      { writes: this.writes },
      () => this.writes.closed(),
    );
    drags.closePlot = (id) => this.closePlot(id);
    drags.axisDropAt = (plotId, x, y) =>
      plots.pv(plotId)?.axisDropAt(x, y) ?? null;
    drags.refused = () => toast.warning(APART);
    const docks = (this.docks = new Docks(storage));
    // What the page serves its plots: what the commands that need a workspace
    // run through, and what a plot laid out in a tab can do there (PlotHost
    // `serve`).
    plots.serve({
      split: (ids, dir, fromKeys) => this.splitPlots(ids, dir, fromKeys),
      close: (ids, fromKeys) => this.closePlots(ids, fromKeys),
      newPlot: (keys) => this.newPlotWith(keys),
      copy: (targets) => this.copyData(targets),
      copyCheck: (targets) =>
        copyCheck(hub.session, hub.now(clock.now()), targets),
      copyImage: (id) => this.copyImage(id),
      openExport: (targets) => this.openExport(targets),
      renameTab: (id) => this.parts.renameTab(id),
      closeTab: (t) => this.closeTab(t),
      dockShown: (side) => docks.shown(side),
      toggleDock: (side) => docks.hide(side, docks.shown(side)),
      logShown: () => hub.log.open,
      toggleLog: () => this.toggleLog(),
      exportTabs: () => this.exportTabs(),
      importTabs: () => this.parts.pickImport(),
      openUpgrade: (route) =>
        void (this.upgrading = route === null ? { all: true } : { route }),
      // The toolbar shows a view that moved, and the tabs are kept with it.
      viewChanged: () => {
        this.refreshToolbar();
        this.#viewMoves++;
      },
      place: {
        startMove: (id, e) => drags.startMove(id, e),
        otherPlots: (id) =>
          plotIds(ws.layout)
            .filter((p) => p !== id)
            .map((p) => ({
              id: p,
              label:
                ws.plots[p]?.items.map((i) => i.key).join(", ") || "Empty plot",
            })),
        moveSignal: (id, key, to) => this.moveSignal(id, key, to),
        traceDragStart: () => drags.traceDragStart(),
        landSignal: (id, item, items) =>
          drags.landSignal(item, items ? id : null, items),
      },
    });
    // A time plot kept paused loads paused where it was, with its cursors,
    // and stays so once the hub first says what it holds if it holds what
    // the plot shows; else it follows live then (History `settle`).
    views.load(ws.loaded, clock.now());
    // The rows the page shows, in page order, which a Shift pick runs along:
    // each open panel of rows or action buttons, and the Signals list, of the
    // docks shown, left then right, top to bottom.
    this.selection.rowOrder = () =>
      SIDES.filter((side) => docks.shown(side))
        .flatMap((side) => docks[side].filter((p) => p.open))
        .flatMap(({ id }) =>
          SIGNAL === `${id}:`
            ? listed(hub.session, this.signalQuery).map((t) => SIGNAL + t.key)
            : PANELS[id].channels
              ? panelRows(
                  this.checked,
                  PANELS[id].channels,
                  history.favorites,
                  this.propertyFilter,
                ).map((r) => `${id}:${r.name}`)
              : [],
        );
    // An ask the hub refused is said as the page's other failures are.
    hub.onRefused = (refused) =>
      toast.error(`The hub refused: ${refused.error}`);
  }

  /** Claims the page's keys and begins what keeps its state in step; returns what ends both, and its notice of device writes with them. */
  start() {
    const { hub, ws, history, views, plots } = this;
    const claimed = this.#claimKeys();
    let placed = new Set<string>();
    const end = $effect.root(() => {
      // The toolbar shows the open tab's views: opening another tab shows its.
      $effect(() => {
        void ws.activeId;
        untrack(() => this.refreshToolbar());
      });
      // The tabs are kept as they change, and so are the views of paused time plots, as they move and as each gesture leaves them.
      $effect(() => {
        void this.#viewMoves;
        void history.gestures;
        saveTabs(this.storage, ws.tabs, ws.activeId, (id) => views.get(id));
      });
      // A plot keeps its view while an undo or a redo can bring it back, and a
      // tab its view history, each going once none can. A closed plot comes back
      // showing what it showed, by the rule Back shows a view by, as the hub may
      // have dropped its history meanwhile.
      $effect(() => {
        const held = history.held(),
          ids = new Set(ws.allPlotIds());
        views.prune(held.plots);
        history.prune(held.tabs);
        untrack(() => {
          const back = [...ids].filter((id) => !placed.has(id));
          history.returned(back);
          placed = ids;
          this.refreshToolbar();
        });
      });
      // A paused plot reads its history again as it comes back, becomes a time plot or changes signals.
      $effect(() => {
        void ws.tabs;
        untrack(() => plots.readChanged());
      });
      // The hub estimates the spectra of the open tab's spectrum plots only.
      $effect(() => hub.showSpectra(ws.spectrumKeys()));
      // And takes the captures its capture plots show: again and again for a plot on Auto, and none of a capture no plot shows.
      $effect(() => hub.showCaptures(ws.captureAsks()));
      // A new session, or a new decimation, drops every window, so each paused
      // plot reads its own again.
      $effect(() => {
        void hub.session.detailsDropped;
        untrack(() => plots.rereadWindows());
      });
      // Ends loading the plots kept paused.
      $effect(() => {
        if (hub.session.memory) untrack(() => history.settle(clock.now()));
      });
    });
    return () => {
      end();
      // The notice of device writes, whose Revert writes through this page, goes with it.
      this.#writeNotice.close();
      claimed.forEach((unclaim) => unclaim());
    };
  }

  /** Claims the page's keys, each a claimant of the key router, which holds their order (keyrouter.ts ORDER) and offers each the keys of its place in keymap.ts; returns what lets go of each. */
  #claimKeys() {
    const { ws, selection } = this;
    /**
     * Runs command `action` of key `e` (keymap.ts, a plot's keys and the
     * page's that are commands) on the plots it acts on (commands.ts), and
     * says whether it was taken: a command with no plots to act on, or that
     * declines, is not, and its key goes on.
     */
    const plotKey = (action: string | null, e: KeyboardEvent) => {
      const how = {
        back: e.key === "ArrowLeft" || e.key === "ArrowDown",
        shift: e.shiftKey,
      };
      return this.plots.commands.run(action as CommandId, { from: "key", how });
    };
    return Object.entries({
      palette: {
        on: { palette: () => void (this.paletteOpen = !this.paletteOpen) },
      },
      // A key pressed in a plot of the tiles is its plot command; but on a
      // control inside it, the arrows move between the controls, and what
      // keeps its own keys keeps them (keys.ts). A plot elsewhere, as a copy
      // on a stage, is another host's: its keys are not the page's.
      plot: {
        when(e, at) {
          const card = (at as Element | null)?.closest?.(".tiles .plot-card");
          if (!card) return false;
          const inside = at !== card && !(at as Element).matches(".trace-zone");
          return (
            !inside ||
            (!e.key.startsWith("Arrow") && !keepsKey(e, at as Element))
          );
        },
        on: plotKey,
      },
      restore: {
        when: () => !!ws.maximized,
        on: { escape: () => void ws.restoreLayout() },
      },
      deselect: {
        when: () =>
          ws.selected.size > 0 ||
          selection.rows.size > 0 ||
          selection.signals.size > 0,
        on: { escape: () => void selection.clear() },
      },
      // Tab, the arrows, Enter, Escape and F6 move through the page's tree
      // (focus.ts); a move that brings focus into another plot selects it.
      navigation: {
        on(action, e, at) {
          const from = plotAt(document.activeElement);
          if (!navigate(e, at)) return false;
          const to = plotAt(document.activeElement);
          if (to && to !== from && e.key !== "Escape") selection.arrived(to);
        },
      },
      page: {
        on: {
          undo: () => this.undo(false),
          redo: () => this.undo(true),
          copyData: (e) => plotKey("copyData", e),
          showLog: (e) => plotKey("showLog", e),
          // Every plot of the tab, not the page's text.
          selectAll: () => void selection.only(ws.shownIds(), null),
          goToPlot: (e) => {
            // The plots as they show: only the maximized ones while some are.
            const id = ws.shownIds()[+e.key - 1];
            if (!id) return false;
            selection.arrived(id);
            this.focusPlot(id);
          },
          help: () => void (this.keysOpen = true),
          stepTab: (e) =>
            ws.tabs.length > 1 && void this.stepTab(e.key === "]" ? 1 : -1),
        },
      },
      // Among property rows, which are what is picked there, a plot's keys do nothing.
      plots: {
        when: (e, at) => !(at as Element | null)?.closest?.(ROWS),
        on: plotKey,
      },
      pause: { on: { pause: (e) => plotKey("pause", e) } },
    } satisfies Record<string, Claim>).map(([id, claimant]) =>
      claim(id, claimant),
    );
  }

  /** The views the toolbar acts on: those of the time plots it acts on. */
  #chosen() {
    return this.selection
      .pageTargets("view")
      .filter((id) => this.ws.plots[id]?.kind === "time")
      .map((id) => this.views.of(id));
  }
  /** Reads the toolbar's window: what the first view it acts on can show of its window, which grows as a hub fills. */
  readWindow() {
    const vs = this.#chosen();
    if (vs.length) this.span = vs[0].windowShown(clock.now());
  }
  /** The widest window the first view the toolbar acts on can show now. */
  widestWindow = () =>
    this.#chosen()[0]?.spans(clock.now())[1] ?? WINDOW_LIMITS[1];
  /** Shows the views' state in the toolbar, whose Live button acts on every time plot's in the tab, and keeps every paused view's points. */
  refreshToolbar() {
    this.live = this.ws
      .timeIds()
      .map((id) => this.views.of(id))
      .every((v) => v.live);
    this.readWindow();
    this.plots.holdPaused();
  }
  /**
   * The toolbar's Live button: pauses every time plot of the tab while all
   * follow live, as one view step, or has them all follow live back at
   * their windows, as End does (History `follow`).
   */
  toggleLive() {
    const ids = this.ws.timeIds(),
      perf = clock.now();
    if (this.live)
      this.history.step(() =>
        ids.forEach((id) => this.views.of(id).pause(perf)),
      );
    else this.history.follow(ids, true);
    this.refreshToolbar();
  }
  setDelay(ms: number) {
    this.delayMs = ms;
    this.views.setDelay(ms / 1000);
  }

  closeTab(t: Tab) {
    if (plotIds(t.layout).length) this.closing = t;
    else this.history.group("Close tab", () => this.ws.closeTab(t));
  }
  confirmClose() {
    const t = this.closing;
    this.history.group("Close tab", () => this.ws.closeTab(t!));
    this.closing = null;
  }

  // Export and import: a JSON file of tabs, to share layouts.
  exportTabs() {
    const url = URL.createObjectURL(
      new Blob([exportText(this.ws.tabs)], { type: "application/json" }),
    );
    const a = Object.assign(document.createElement("a"), {
      href: url,
      download: "twinleaf-layouts.json",
    });
    a.click();
    clock.after(1000, () => URL.revokeObjectURL(url));
  }
  async importTabs(e: Event & { currentTarget: HTMLInputElement }) {
    const file = e.currentTarget.files?.[0];
    e.currentTarget.value = "";
    if (!file) return;
    try {
      const tabs = importText(await file.text());
      this.history.group("Import", () => this.ws.addTabs(tabs));
      this.importError = "";
    } catch (err) {
      this.importError = `Import failed: ${(err as Error).message}`;
    }
  }

  /** Opens the log drawer on every line, or closes it: focus that was in it goes to the status bar's Log item. */
  toggleLog() {
    const { log } = this.hub;
    if (!log.open) return log.show();
    const had = !!document.activeElement?.closest?.(".log-frame");
    log.hide();
    if (had)
      tick().then(() =>
        document.querySelector<HTMLElement>(".status-bar .log")?.focus(),
      );
  }

  /** Adds a plot of the signals `keys`, of the kind that shows the first, with those of them that kind shows (tabs.ts `joined`): a time plot of signals, a capture plot of captures. */
  newPlotWith(keys: string[]) {
    const empty = newPlot("time", "overlay", []);
    this.history.group("New plot", () =>
      this.ws.addPlot({ ...empty, ...joined(empty, keys) }),
    );
  }
  /** Moves keyboard focus to plot `id`, once it is on the page. */
  async focusPlot(id: string) {
    if (!this.ws.plots[id]) return;
    this.selection.point(id);
    await tick();
    document
      .querySelector<HTMLElement>(`.leaf[data-plot="${id}"] .plot-card`)
      ?.focus();
  }
  closePlot(id: string) {
    this.ws.closePlot(id);
    this.plots.dropWindows(id);
  }
  /**
   * Closes plots `ids` as one step. From the keys, focus goes to the plot
   * after the last of them, or else the one before the first.
   */
  closePlots(ids: string[], fromKeys = false) {
    const { ws } = this;
    // The plots as they show, so focus goes to one that does.
    const order = ws.shownIds();
    const at = ids.map((id) => order.indexOf(id)).filter((i) => i >= 0);
    this.history.group(
      ids.length > 1 ? `Close ${plotsText(ids.length)}` : "Close plot",
      () => {
        for (const id of ids) this.closePlot(id);
      },
    );
    if (!fromKeys) return;
    const next =
      order.slice(Math.max(...at) + 1).find((id) => ws.plots[id]) ??
      order.slice(0, Math.min(...at)).findLast((id) => ws.plots[id]);
    if (next) this.focusPlot(next);
    else this.selection.point(null);
  }
  /**
   * Puts an empty plot beside each of plots `ids`, on side `dir` of it, as
   * one step that selects the new plots, to fill next, so redo selects them
   * again. From the keys, focus goes to the first.
   */
  splitPlots(ids: string[], dir: Dir, fromKeys = false) {
    const made = ids.map(() => newPlot("time", "overlay", []));
    this.history.group(
      ids.length > 1 ? `Split ${plotsText(ids.length)}` : "Split",
      () => {
        ids.forEach((at, i) => this.ws.addPlot(made[i], at, dir));
        this.selection.only(made.map((p) => p.id));
      },
    );
    if (fromKeys) this.focusPlot(made[0].id);
  }
  /** Moves signal `key` from plot `from` to plot `to`, or to a new plot to its right with null, as a drag would. */
  moveSignal(from: string, key: string, to: string | null) {
    const item = this.ws.plots[from]?.items.find((i) => i.key === key);
    if (item)
      this.drags.moveSignal(
        item,
        to ? { plotId: to } : { plotId: from, edge: "right" },
      );
  }
  /** Goes `by` layout tabs along, wrapping, to the plot last focused there, its first plot, or else its tab. */
  async stepTab(by: number) {
    const { ws } = this;
    const i = ws.tabs.findIndex((t) => t.id === ws.activeId);
    ws.selectTab(ws.tabs[(i + by + ws.tabs.length) % ws.tabs.length].id);
    const to = ws.lastFocus.get(ws.activeId);
    if (ws.plots[to!]) return this.focusPlot(to!);
    if (plotIds(ws.layout).length) return this.focusPlot(plotIds(ws.layout)[0]);
    await tick();
    document
      .querySelector<HTMLElement>("[role=tab][aria-selected=true]")
      ?.focus();
  }

  /** Offers to export `targets`, plots as commands.ts gives them: those that show a signal the hub has. */
  openExport(targets: Target[]) {
    const session = this.hub.session;
    const ids = targets
      .filter((t) => t.plot.items.some((i) => session.byKey.get(i.key)))
      .map((t) => t.id);
    if (!ids.length)
      return toast.warning("Nothing to export: the plots show no signals");
    this.exporting = { ids };
  }
  /** Puts plot `id`'s picture, as the page shows it, on the clipboard as a PNG. */
  async copyImage(id: string) {
    const picture = this.plots.picture(id);
    const blob = await new Promise<Blob | null>((done) =>
      picture.toBlob(done, "image/png"),
    );
    await navigator.clipboard.write([
      new ClipboardItem({ "image/png": blob! }),
    ]);
    toast.success("Image copied");
  }
  /** Copies the data of `targets`, plots as commands.ts gives them (copy.ts), and says how much that was, or why it is none. */
  async copyData(targets: Target[]) {
    const plots = targets.filter((t) => t.plot.items.length);
    if (!plots.length)
      return toast.warning("Nothing to copy: the plots show no signals");
    const { total, rows, lost } = await copyData(
      this.hub.session,
      this.hub.now(clock.now()),
      plots,
    );
    if (total > MAX_COPY_ROWS)
      return toast.warning(
        `${total.toLocaleString()} rows is more than a paste holds well (${MAX_COPY_ROWS.toLocaleString()}); narrow the window, or export it`,
      );
    const missing = lost
      ? `; the first ${lost.toFixed(1)} s of the window are no longer in history`
      : "";
    toast.success(
      `Copied ${rows.toLocaleString()} rows of ${plotsText(plots.length)}${missing}`,
    );
  }

  /**
   * Takes the last edit back, or with `redo` does it again. Right after a
   * device write or action it may take nothing back, and a notice says why
   * (writes.svelte.ts `undo`).
   */
  undo(redo: boolean) {
    const { history } = this;
    const { label } = redo
      ? { label: history.redo() }
      : this.writes.undo(history.undos.at(-1), () => history.undo());
    if (label) toast(`${redo ? "Redo" : "Undo"}: ${label}`);
    this.refreshToolbar();
  }
}
