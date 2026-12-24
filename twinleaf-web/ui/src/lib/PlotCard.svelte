<script lang="ts">
  // One plot: its header of signals and actions, the plot body the WebGL
  // layer draws behind, and its menus. The drawing is plot.ts's PlotView;
  // this is the plot's controls. It is a plot of a PlotHost (plothost.ts),
  // a tab's or a copy's, and reaches its surroundings through that alone.
  import { onDestroy, onMount, setContext, tick, untrack } from 'svelte';
  import { dndzone, TRIGGERS, SHADOW_ITEM_MARKER_PROPERTY_NAME as SHADOW } from 'svelte-dnd-action';
  import * as ContextMenu from '$lib/components/ui/context-menu/index.ts';
  import * as Popover from '$lib/components/ui/popover/index.ts';
  import ColorPicker from './ColorPicker.svelte';
  import { counted } from './menus.ts';
  import RiShowOnly from '@lucide/svelte/icons/eye';
  import RiHide from '@lucide/svelte/icons/eye-off';
  import RiPalette from '@lucide/svelte/icons/palette';
  import RiMove from '@lucide/svelte/icons/square-arrow-out-up-right';
  import RiTrash from '@lucide/svelte/icons/trash-2';
  import { ScrollArea } from '$lib/components/ui/scroll-area/index.ts';
  import IconButton from './IconButton.svelte';
  import CommandItem from './CommandItem.svelte';
  import { AXIS_SETTINGS, commandOf, cursorPeers } from './commands.ts';
  import { DIGITS, axisFormat, fromUnit, inUnit, unitChoices } from './units.ts';
  import * as Select from '$lib/components/ui/select/index.ts';
  import KindPicker from './KindPicker.svelte';
  import { claim } from './keyrouter.ts';
  import Tip from './Tip.svelte';
  import RiDraggable from '@lucide/svelte/icons/grip-vertical';
  import RiBack from '@lucide/svelte/icons/arrow-left';
  import RiForward from '@lucide/svelte/icons/arrow-right';
  import RiPause from '@lucide/svelte/icons/pause';
  import RiPlay from '@lucide/svelte/icons/play';
  import RiAddSignal from '@lucide/svelte/icons/plus';
  import RiPeak from '@lucide/svelte/icons/mountain';
  import { PlotView, axisSlots, colorOf, monitorOf, shownUnit } from './plot.ts';
  import Swatch from './Swatch.svelte';
  import { DRAG_START, drawnKind, isSlice, kindLabel } from './constants.ts';
  import { kindWith, yLogOf } from './tabs.ts';
  import { CAPTURE_VIEWS, captureView } from './shots.ts';
  import { stepIn } from './keymap.ts';
  import WindowField from './WindowField.svelte';
  import * as clock from './clock.ts';
  import type { DndEvent } from 'svelte-dnd-action';
  import type { CommandId, CommandRow, CopyCheck, How } from './commands.ts';
  import type { Legend, PlotSignal, Region, Side, Span } from './plot.ts';
  import type { PlotHost } from './plothost.ts';
  import type { Capture } from './session.svelte.ts';
  import type { CaptureView } from './shots.ts';
  import type { At, Item, Plot } from './tabs.ts';
  import type { AxisLabel, AxisNotation } from './units.ts';

  interface Props {
    plot: Plot;
    /** The PlotHost it is a plot of, the same one for as long as the plot is shown. */
    host: PlotHost;
  }

  let { plot, host }: Props = $props();
  /**
   * What the host gives every plot of its: the hub, the time under the
   * pointer, the surface and the PlotViews on it, the view steps, the
   * cursors, the signals' colours, and the plot commands (commands.ts),
   * which this plot's rows, buttons and keys run, made on this plot.
   */
  // svelte-ignore state_referenced_locally
  const { hub, hover, renderer, registry, viewHistory, cursors, colors, commands } = host;
  // The rows and the colour pickers within the plot are this host's too.
  setContext('commands', commands);
  setContext('colors', colors);
  /** The plot's View, and whether it is selected. */
  const view = $derived(host.view(plot.id)), selected = $derived(host.selected(plot.id));
  /** An edit of this plot alone: its fields `patch`, as one step named `what`. */
  const onEdit = (what: string, patch: Partial<Plot>) => host.edit(plot.id, what, patch);
  /** The selection: focus or a press that lands here, a press on the plot's controls, and a click. */
  const onFocus = () => host.point(plot.id);
  const onPress = () => host.press(plot.id);
  const onSelect = (shift: boolean, clicks: number) => host.select(plot.id, shift, clicks);
  /** What a page that lays its plots out in tabs adds (PlotHost `place`), or null: moving the plot and its signals among the page's plots and tabs. */
  // svelte-ignore state_referenced_locally
  const place = host.place;
  const otherPlots = $derived(place?.otherPlots(plot.id) ?? []);
  const onStartMove = (e: PointerEvent) => place?.startMove(plot.id, e);
  const onTraceDragStart = () => place?.traceDragStart();
  const onLandSignal = (item: Item, items: Item[] | null) => place?.landSignal(plot.id, item, items);
  const onMoveSignal = (key: string, to: string | null) => place?.moveSignal(plot.id, key, to);
  /** Runs plot command `id` made on this plot from its button, `how` as the command takes it. */
  const runHere = <Id extends CommandId>(id: Id, how?: How<Id>) => commands.run(id, { on: plot.id, from: 'button', how });
  /** The peak commands, as the readout's menu, the plot's menu and the x axis's popover offer them. */
  const PEAKS = ['x1ToPeak', 'x2ToPeak', 'peakLeft', 'peakRight'] as const;
  /** The row of a command that has its button: it has a label and an icon. */
  type ButtonRow = CommandRow & { label: string; icon: NonNullable<CommandRow['icon']> };
  /** How the header's commands read on this plot, for their buttons. */
  const legendRow = $derived(commands.row('legend', { on: plot.id }) as ButtonRow);
  const maximizeRow = $derived(commands.row('maximize', { on: plot.id }) as ButtonRow);
  /** How Copy image reads on this plot, for its button in the plot's corner. */
  const copyImageRow = $derived(commands.row('copyImage', { on: plot.id }) as ButtonRow);
  const closeRow = $derived(commands.row('close', { on: plot.id }) as ButtonRow);

  /** Each axis setting's buttons, as [value, what the button reads]; its tip names the value in full (commands.ts AXIS_SETTINGS). */
  const CHOICES: { label: [AxisLabel, string][]; notation: [AxisNotation, string][] } = {
    label: [['off', 'Off'], ['units', 'Units'], ['name', 'Name']],
    notation: [['auto', 'Auto'], ['plain', 'Plain'], ['exp', 'Exp']],
  };
  /** The digits a sample line's − and + step through, fewest first. */
  const STEPS = [null, ...DIGITS];

  const session = $derived(hub.session);
  /** The signal `key`'s colour, units and rate, once the hub has its trace. */
  const colorFor = (key: string) => {
    const t = session.trace(key);
    return t ? colorOf(t, colors) : 'var(--muted-foreground)';
  };
  const unitsOf = (key: string) => session.trace(key)?.meta.units ?? '';
  /** What the plot names signal `key`: a capture's title, once a device lists it, else the key. */
  const nameOf = (key: string) => (session.trace(key) as PlotSignal | undefined)?.title ?? key;
  /** The kind the plot is drawn as (constants.ts `drawnKind`): a capture plot in its Spectrum view as a spectrum. */
  const drawn = $derived(drawnKind(plot));
  /** The captures the plot shows that a device lists: those of a capture plot's signals. */
  const captures = $derived(plot.kind === 'capture' ? (plot.items.map((i) => session.trace(i.key)).filter((c) => (c as Capture | undefined)?.shots) as Capture[]) : []);
  /** Whether the plot is a capture plot on Auto, asking for captures again and again. */
  const autoRow = $derived(commands.row('captureAuto', { on: plot.id }) as ButtonRow);
  const triggerRow = $derived(commands.row('captureNow', { on: plot.id }) as ButtonRow);
  /** How long a capture has been under way before the plot says so, in ms: one the device takes at once, as each of a run on Auto, comes and goes unsaid. */
  const CAPTURING_SHOWN_MS = 300;
  /** The page time the plot last read at, which it reads on while a capture of its is under way. */
  let readAt = $state(0);
  /**
   * Where capture `c` stands, said in a word or two, or nothing while it is
   * at rest: what it is doing, or why its last capture failed. A device
   * that is lost says so whatever the capture last said.
   */
  function stateText(c: Capture) {
    const s = c.status;
    if (session.devices.get(c.route)?.presence === 'lost' || (s.state === 'error' && s.gone)) return 'device gone';
    if (s.state === 'capturing') return readAt - s.since >= CAPTURING_SHOWN_MS ? 'capturing…' : '';
    if (s.state === 'reading') return `reading ${s.size! > 0 ? Math.floor((100 * s.read!) / s.size!) : 0}%`;
    if (s.state === 'busy') return 'busy';
    if (s.state === 'timeout') return 'timed out';
    if (s.state === 'error') return `error: ${s.error ?? 'unknown'}`;
    return '';
  }
  /** What the plot says of each capture it shows, beside the plot's corner: its name where there are several, its state, and how many shots the plot shows of it. */
  const captureLines = $derived(
    captures
      .map((c) => ({ key: c.key, name: captures.length > 1 ? c.title : '', state: stateText(c), failed: ['busy', 'timeout', 'error'].includes(c.status.state), note: legend.rows[c.key]?.note ?? '' }))
      .filter((l) => l.state || l.note),
  );
  /** An independent plot's axes, {left, right}, each the signal keys from the plot outward. */
  const slots = $derived.by(() => plot.mode === 'independent' ? axisSlots(drawnItems().map((i) => i.key), plot.axisSides) : null);
  /** Whether signal `key` has no axis of its own on an independent plot. */
  const axisless = (key: string) => !!slots && !slots.left.includes(key) && !slots.right.includes(key);

  // A right-click shows what it was on: the time axis's window, or the
  // plot's own items, in a menu; a y axis's settings, which take typing, in
  // a popover at the pointer, as menus hold no fields.
  let menuOpen = $state(false);
  let region = $state<Region | { kind: 'plot'; keys?: undefined }>({ kind: 'plot' });
  let axisOpen = $state(false);
  let xAxisOpen = $state(false);
  let readoutOpen = $state(false);
  let axisAt = $state({ x: 0, y: 0 });
  let axisAnchor = $state<HTMLDivElement | null>(null);
  let bounds = $state({ lo: '', hi: '' });
  let boundsError = $state('');
  const shown = (v: number) => String(+v.toPrecision(6));
  /** The one signal the axis right-clicked scales, whose colour its popover sets, or null for a shared axis. */
  const axisKey = $derived(region.kind === 'y' && region.keys.length === 1 && region.keys[0] !== 'shared' ? region.keys[0] : null);
  // What a copy of the plot would hold, asked of the hub at each right-click
  // that opens or moves the menu, since the window may have changed while it
  // was shut or open. The right-click sets the placeholder itself, so the
  // menu's first frame already has its line. A count asked again while the
  // menu stays open keeps the answer shown until its own comes: the row
  // never reads as an answer the page does not have.
  /** What Copy data says before the hub's first count since the right-click: a wait, which cannot be chosen. */
  const COUNTING: CopyCheck = { state: 'counting', rows: null };
  let copyCheck = $state<CopyCheck | null>(COUNTING);
  let copyAsk = $state(0);
  function recountCopy() {
    if (plot.items.length) copyCheck = COUNTING;
    copyAsk++;
  }
  /** How long the view must rest, while the menu is open, before the count is asked again, in ms. */
  const RECOUNT_MS = 200;
  $effect(() => {
    copyAsk;
    if (!plot.items.length) return void (copyCheck = null);
    // A closing menu keeps its line while it fades, so it does not change size on the way out.
    if (!menuOpen) return;
    let current = true, asked = 0, timer: ReturnType<typeof clock.after>;
    const ask = () => {
      const n = ++asked;
      commands.check('copyData', { on: plot.id }).then((check) => current && n === asked && (copyCheck = check), () => current && n === asked && (copyCheck = null));
    };
    // Asked when the menu opens, the plots it copies change, or a right-click asks again; never for what the count itself reads, as the hub's notes of what it holds.
    untrack(ask);
    // A wheel over a plot zooms it with the menu still open: the count
    // follows once the views of every plot a copy would hold rest, keeping
    // the last one shown meanwhile.
    const offs = commands.context('copyData', { on: plot.id }).plots.map(({ view }) =>
      view.onChange(() => {
        clock.cancel(timer);
        timer = clock.after(RECOUNT_MS, ask);
      }),
    );
    return () => {
      current = false;
      clock.cancel(timer);
      offs.forEach((off) => off());
    };
  });
  function contextAt(e: MouseEvent) {
    // The cursors' readout has a menu of its own.
    if ((e.target as Element).closest?.('.cursor-readout')) return;
    region = pv?.regionAt(e.clientX, e.clientY) ?? { kind: 'plot' };
    if (region.kind !== 'y' && region.kind !== 'x') return;
    // The axis's popover, in place of the plot's menu.
    e.preventDefault();
    e.stopPropagation();
    const r = body!.getBoundingClientRect();
    axisAt = { x: e.clientX - r.left, y: e.clientY - r.top };
    if (region.kind === 'x') {
      readFBounds();
      return void (xAxisOpen = true);
    }
    boundsError = '';
    readBounds();
    axisOpen = true;
  }
  /**
   * The value of range `r` a sample line writes as a value of
   * the axis: its middle, or, of a range across zero, whose middle is no
   * size of its values, its end further from zero.
   */
  const middle = (r: readonly number[]) => (r[0] < 0 && r[1] > 0 ? (-r[0] > r[1] ? r[0] : r[1]) : (r[0] + r[1]) / 2);
  /** The value the open axis popover's sample line writes, read as it opens and as its range is set. */
  let sampleAt = $state<number | null>(null);
  /** The unit the y axis right-clicked writes its numbers in, where it fixes one (PlotView `yFixed`), which its range fields read and take. */
  const fixedHere = () => (region.kind === 'y' && region.keys.length ? pv?.yFixed(region.keys[0]) : undefined);
  /** Shows the range of the y axis right-clicked in its fields, in the unit it writes, and samples its middle. */
  function readBounds() {
    const b = (region as { keys: string[] }).keys.length ? pv.yBounds((region as { keys: string[] }).keys[0]) : null, fixed = fixedHere();
    bounds = b ? { lo: shown(inUnit(b[0], fixed)), hi: shown(inUnit(b[1], fixed)) } : { lo: '', hi: '' };
    boundsShown = { ...bounds };
    sampleAt = b ? middle(b) : null;
  }
  // The fields follow the axis's unit as it changes with the popover open.
  const fixedText = $derived(axisOpen ? (plot.yFormat, fixedHere()?.text) : null);
  $effect(() => {
    fixedText;
    if (axisOpen && region.kind === 'y') untrack(readBounds);
  });
  /**
   * What the popovers' fields showed as they opened, or last set: bounds
   * left as shown set nothing, so a field that loses focus as its popover
   * closes leaves every plot as it was.
   */
  let boundsShown = { lo: '', hi: '' }, fBoundsShown = { lo: '', hi: '' };
  const edited = (b: typeof bounds, was: typeof bounds) => b.lo !== was.lo || b.hi !== was.hi;
  /** Sets the bounds typed in, and says why it cannot when they do not make a range. Returns whether they hold. */
  function applyBounds() {
    if (!edited(bounds, boundsShown)) return true;
    const fixed = fixedHere(), lo = fromUnit(Number(bounds.lo), fixed), hi = fromUnit(Number(bounds.hi), fixed);
    if (!isFinite(lo) || !isFinite(hi) || bounds.lo.trim() === '' || bounds.hi.trim() === '') boundsError = 'Enter a number in each';
    else if (lo >= hi) boundsError = 'Max must be above min';
    else if (yLogOf(plot) && lo <= 0) boundsError = 'A log axis starts above zero';
    else {
      boundsError = '';
      runHere('yRange', { key: (region as { keys: string[] }).keys[0], lo, hi });
      boundsShown = { ...bounds };
      sampleAt = middle([lo, hi]);
      return true;
    }
    return false;
  }
  // A slice's x range, a spectrum's frequencies or a capture plot's x, typed in its x axis's popover.
  let fBounds = $state({ lo: '', hi: '' });
  let fBoundsError = $state('');
  /** What a capture plot's x axis counts, {name, units}, as its first capture's metadata names it. */
  const captureX = $derived({ name: captures[0]?.meta.xName || 'X', units: captures[0]?.meta.xUnits ?? '' });
  /** Shows the x range a slice shows in the x axis popover's fields, and samples its middle. */
  function readFBounds() {
    fBoundsError = '';
    const xd = isSlice(plot.kind) ? pv?.xd : null;
    fBounds = xd ? { lo: shown(xd[0]), hi: shown(xd[1]) } : { lo: '', hi: '' };
    fBoundsShown = { ...fBounds };
    sampleAt = xd ? middle(xd) : null;
  }
  /** Shows a capture plot along its x or as its spectra (`captureView`) from the open x axis popover, whose fields read the x it then shows once the plot has drawn it. */
  function setView(to: CaptureView) {
    runHere('captureView', { to });
    clock.frame(() => clock.frame(readFBounds));
  }
  /** Sets the range of x typed in, and says why it cannot when it does not make a range. Returns whether it holds. */
  function applyFBounds() {
    if (!edited(fBounds, fBoundsShown)) return true;
    const lo = Number(fBounds.lo), hi = Number(fBounds.hi);
    if (!isFinite(lo) || !isFinite(hi) || fBounds.lo.trim() === '' || fBounds.hi.trim() === '') fBoundsError = 'Enter a number in each';
    else if (lo >= hi) fBoundsError = 'Max must be above min';
    else if (drawn === 'spectrum' && plot.xScale !== 'linear' && lo <= 0) fBoundsError = 'A log axis starts above zero';
    else {
      fBoundsError = '';
      runHere('fRange', { range: [lo, hi] });
      fBoundsShown = { ...fBounds };
      sampleAt = middle([lo, hi]);
      return true;
    }
    return false;
  }
  /** Enter sets the bounds and closes; leaving a field sets them and stays. */
  function boundsKey(e: KeyboardEvent) {
    if (e.key === 'Enter' && applyBounds()) axisOpen = false;
  }

  // The signals menu: every signal the plot does not show and can (tabs.ts
  // `kindWith`), a capture plot's the captures, filtered by a
  // substring of its name, and kept open so several can be added at once.
  // Focus stays in the filter, where the arrows move the highlight and Enter
  // adds the highlighted signal; the next one takes its place.
  let signalsOpen = $state(false);
  let signalFilter = $state('');
  let addActive = $state(0);
  const addable = $derived.by(() => {
    const has = new Set(plot.items.map((i) => i.key)), f = signalFilter.trim().toLowerCase();
    return ([...session.signals, ...session.captures] as PlotSignal[]).filter((t) => !has.has(t.key) && kindWith(plot, t.key) && `${t.key}\n${t.title ?? ''}`.toLowerCase().includes(f));
  });
  /** Adds signal `key` to each plot a command here acts on that does not show it. */
  const addSignal = (key: string) => commands.run('addToPlots', { on: plot.id, signals: [key], from: 'menu' });
  function filterKey(e: KeyboardEvent) {
    // Escape and Tab go on to the menu, which closes; every other key stays here.
    if (e.key === 'Escape' || e.key === 'Tab') return;
    e.stopPropagation();
    const to = ({ ArrowDown: addActive + 1, ArrowUp: addActive - 1, PageDown: addActive + 8, PageUp: addActive - 8 } as Partial<Record<string, number>>)[e.key];
    if (to !== undefined) addActive = Math.max(0, Math.min(addable.length - 1, to));
    else if (e.key === 'Enter' && addable[addActive]) {
      addSignal(addable[addActive].key);
      addActive = Math.max(0, Math.min(addActive, addable.length - 2));
    } else return;
    e.preventDefault();
    tick().then(() => document.getElementById(`add-${plot.id}-${addActive}`)?.scrollIntoView({ block: 'nearest' }));
  }

  // A click, not a drag, on the plot selects it; with Shift it adds the plot
  // to the selection or takes it out, and does nothing else: no pan, and no
  // pick-up from the header. The capture sees the press before the header
  // or the plot takes it for a move or a pan. A menu opened anywhere on the
  // plot, by the right button or the keys, selects it first as a press on
  // its controls does, so the menu acts on what is selected.
  // A click is a Shift+click by Shift as it was at the press: Shift pressed
  // during a press snaps a dragged cursor, and its release selects as a
  // plain click does.
  let pressedAt: [x: number, y: number] | null = null, pressedShift = false;
  /** The plot's header and controls, a press on which selects the plot first: its grip and its header start the same move. */
  const CONTROLS = '.plot-head, button, [role=button], [role=combobox], input';
  function pressed(e: PointerEvent) {
    pressedAt = [e.clientX, e.clientY];
    pressedShift = e.shiftKey;
    if (e.button === 0 && !e.shiftKey && (e.target as Element).closest?.(CONTROLS)) onPress?.();
    else onFocus();
  }
  function clicked(e: MouseEvent) {
    if (!pressedAt || Math.hypot(e.clientX - pressedAt[0], e.clientY - pressedAt[1]) >= DRAG_START) return;
    if ((e.target as Element).closest('button, input, [role=menuitem]')) return;
    onSelect?.(pressedShift, e.detail);
  }

  let body = $state<HTMLDivElement>();
  let overlay = $state<HTMLCanvasElement>();
  let pv: PlotView;

  // The readouts come from the plot view each frame; the page shows them a
  // few times a second, which is as fast as anyone reads, and at once in a
  // frame that draws the cursors elsewhere, so the readout reads them as
  // their tags do.
  const LEGEND_MS = 66;
  let legend = $state<Legend>({ rows: {}, cursors: null });

  // A plot too small for its header becomes a monitor, as plot.ts's
  // `monitorOf` decides from the traces it draws.
  let size = $state({ width: Infinity, height: Infinity });
  // A bare plot, as a copy is (PlotHost `bare`), has no header, and is never one.
  const monitor = $derived(!host.bare && monitorOf(size, plot.mode, plot.items.filter((i) => session.trace(i.key)).length));

  /**
   * The row of chips as last measured, for the dashes under it while it runs
   * past an edge and for its +: whether it does, where the strip of dashes
   * lies in the header (its content box, `left` and `width` in px), the ids
   * of the chips out of view, as `outOfView` decides, and where in the
   * header the + lies (`plus`, its left in px).
   */
  let chipRow = $state.raw({ over: false, left: 0, width: 0, out: new Set<string>(), plus: 0 });
  /** A dash under the row of chips, in px: its full width, its least, and the gap between two. */
  const DASH = { w: 14, min: 4, gap: 3 };
  /** How wide the fade at an edge of the row of chips is, in px, while the row runs past that edge: its `--fade`. */
  const FADE = 24;

  /** The + of the header that row `node` is in. */
  const plusOf = (node: Element | undefined) => node?.parentElement?.querySelector<HTMLElement>(':scope > .add-signal') ?? null;

  /**
   * The part of row `node`'s client box that shows chips: all of it but the
   * room it keeps at its right end for the + (`--add`).
   */
  function rowView(node: HTMLElement) {
    const b = node.getBoundingClientRect(), add = parseFloat(node.style.getPropertyValue('--add')) || 0;
    return { left: b.left, right: b.right - add, top: b.top, bottom: b.bottom, width: b.width - add };
  }

  /**
   * Marks a row of chips that runs past either edge, for the fade there, and
   * turns the wheel into a sideways scroll over it. The row is one line high
   * however many signals it holds, and spans the header's free room, so a
   * drop, a right-click or a press there is the row's. It keeps room at its
   * right end for the + (`--add`: the +'s width and the chips' gap), and the
   * + lies after its last chip, or the text an empty row shows, at the
   * chips' gap, or in that room while the row runs past its end. `chipRow`
   * follows it as it scrolls, resizes and its chips change.
   */
  function overflowEdges(node: HTMLElement) {
    node.style.setProperty('--fade', `${FADE}px`);
    const head = node.parentElement!;
    const mark = () => {
      const plus = plusOf(node), style = getComputedStyle(node), gap = parseFloat(style.columnGap) || 0;
      const add = `${gap + (plus?.offsetWidth ?? 0)}px`;
      if (node.style.getPropertyValue('--add') !== add) node.style.setProperty('--add', add);
      const left = node.scrollLeft > 1, right = node.scrollLeft + node.clientWidth < node.scrollWidth - 1;
      node.classList.toggle('more-left', left);
      node.classList.toggle('more-right', right);
      const over = node.scrollWidth > node.clientWidth + 1, padL = parseFloat(style.paddingLeft) || 0, padR = parseFloat(style.paddingRight) || 0;
      const chips = over ? [...node.querySelectorAll(':scope > .trace-chip')].map((c): [string, DOMRect] => [c.id, c.getBoundingClientRect()]) : [];
      const out = outOfView(chips, rowView(node), { left: left ? FADE : 0, right: right ? FADE : 0 });
      const b = node.getBoundingClientRect(), last = [...node.querySelectorAll(':scope > .trace-chip, :scope > .trace-empty')].at(-1)?.getBoundingClientRect();
      const at = Math.min(last ? last.right + gap : b.left + padL, b.right - padL - (plus?.offsetWidth ?? 0));
      chipRow = { over, left: node.offsetLeft + padL, width: node.clientWidth - padL - padR, out, plus: at - head.getBoundingClientRect().left };
    };
    const wheel = (e: WheelEvent) => {
      if (node.scrollWidth <= node.clientWidth || Math.abs(e.deltaX) > Math.abs(e.deltaY)) return;
      e.preventDefault();
      node.scrollLeft += e.deltaY;
    };
    // The row's own size, its header's, the +'s, and each chip's, as a value or a name changes its width.
    const sizing = new ResizeObserver(mark);
    const watch = () => [node, head, plusOf(node), ...node.children].forEach((el) => el && sizing.observe(el));
    watch();
    const chips = new MutationObserver(() => (watch(), mark()));
    chips.observe(node, { childList: true });
    node.addEventListener('scroll', mark, { passive: true });
    node.addEventListener('wheel', wheel, { passive: false });
    return {
      destroy() {
        sizing.disconnect();
        chips.disconnect();
        node.removeEventListener('scroll', mark);
        node.removeEventListener('wheel', wheel);
      },
    };
  }

  /**
   * The ids of the chips out of view in a row at client box `box` that fades
   * `fade.left` and `fade.right` px in from its edges, of `chips`, each
   * [id, client box]. A chip is in view when most of its width lies clear of
   * the fades, or when it holds as much of the row as any chip does, as one
   * covering most of the row does: while the row shows any chip, one is in view.
   */
  function outOfView(chips: [id: string, box: DOMRect][], box: { left: number; right: number }, fade: { left: number; right: number }) {
    const span = (r: { left: number; right: number }, a: number, b: number) => Math.max(0, Math.min(r.right, b) - Math.max(r.left, a));
    const most = Math.max(0, ...chips.map(([, r]) => span(r, box.left, box.right)));
    const shows = (r: DOMRect) => span(r, box.left + fade.left, box.right - fade.right) >= r.width / 2 || (most > 0 && span(r, box.left, box.right) >= most - 0.5);
    return new Set(chips.filter(([, r]) => !shows(r)).map(([id]) => id));
  }

  /**
   * Scrolls the row of chips just far enough that chip `id` is wholly in
   * view, clear of the fade at the edge when the row has room; a chip wider
   * than the row comes to its start.
   */
  function reveal(id: string) {
    const c = document.getElementById(`chip-${id}`);
    if (!c || !zone) return;
    const r = c.getBoundingClientRect(), box = rowView(zone);
    const clear = Math.max(0, Math.min(FADE, (box.width - r.width) / 2));
    if (r.width >= box.width) zone.scrollLeft += r.left - box.left;
    else if (r.left < box.left + clear) zone.scrollLeft -= box.left + clear - r.left;
    else if (r.right > box.right - clear) zone.scrollLeft += r.right - (box.right - clear);
  }

  // Whether the plot's view streams, for its play and pause button, and its window, for the time axis's window field.
  let streaming = $state(true);
  let windowSpan = $state(10);
  /** The widest window the plot's view can show now. */
  const widestWindow = () => view.spans(clock.now())[1];

  onMount(() => {
    // The window read is what the view can show of it, which grows as a hub fills.
    const readWindow = () => (windowSpan = view.windowShown(clock.now()));
    const poll = clock.every(LEGEND_MS, () => {
      readWindow();
      if (pv?.legend) legend = pv.legend;
      if (captures.some((c) => c.status.state === 'capturing')) readAt = clock.now();
    });
    pv = new PlotView({
      body: body!,
      overlay: overlay!,
      hub,
      view,
      // What a gesture on the plot moves: the views, and for a cursor the PlotViews, of the plots a command here acts on.
      targets: () => host.targets(plot.id).map((id) => host.view(id)),
      cursorTargets: (key) => cursorPeers(pv, host.targets(plot.id).map((id) => host.pv(id)).filter(Boolean) as PlotView[], key),
      cursors,
      colors,
      onFollow: () => runHere('follow'),
      onReadout: (drawn) => (legend = drawn),
      hoverTime: hover,
      plotId: plot.id,
      renderer: renderer!,
      onFocus,
      onFrequencies: (lo, hi) => host.setView(plot.id, { fRange: [lo, hi] }),
      onFitY: (key) => runHere('fitYAxis', key),
      viewHistory,
      config: () => ({ kind: drawnKind(plot), captures: plot.kind === 'capture', mode: plot.mode, sides: plot.axisSides, keys: drawnItems().map((i) => i.key), floorsHidden: drawnItems().filter((i) => i.floorHidden).map((i) => i.key), xLog: plot.xScale !== 'linear', yLog: yLogOf(plot), fRange: plot.fRange ?? null, shots: plot.shots, shotCount: plot.shotCount, yFormat: plot.yFormat ?? null, xFormat: plot.xFormat ?? null, grid: plot.grid ?? true, xTime: plot.xTime ?? null, readoutAt: overlayDrag?.place === 'readoutAt' ? null : atOf('readoutAt', READOUT_AT) }),
    });
    registry.add(pv);
    host.pickers.set(plot.id, openPicker);
    const sizing = new ResizeObserver(([entry]) => {
      const { width, height } = entry.contentRect;
      size = { width, height };
    });
    sizing.observe(card!);
    streaming = view.live;
    readWindow();
    const unwatch = view.onChange(() => ((streaming = view.live), readWindow()));
    return () => {
      pv.letGo();
      clock.cancel(poll);
      unwatch();
      sizing.disconnect();
      registry.delete(pv);
      if (host.pickers.get(plot.id) === openPicker) host.pickers.delete(plot.id);
    };
  });

  // While a chip is dragged over the header, the chips it shows, the drag
  // library's shadow among them; the plot's own stay as they are until the
  // drop, which the page lands as one step. dragOrigin: this plot's chips as
  // they were when one of them was picked up.
  /** A chip as the drag library holds it, which marks its shadow. */
  type Chip = Item & { [SHADOW]?: boolean };
  let chips = $state.raw<Chip[] | null>(null);
  let dragOrigin = $state.raw<Item[] | null>(null);
  const zoneItems = $derived<readonly Chip[]>(chips ?? plot.items);
  /** The signals the plot draws and gives axes to. */
  const drawnItems = () => plot.items.filter((i) => !i.hidden);
  // A chip being dragged is the drag library's shadow in the row it is over,
  // drawn as the chip faded and outlined at the place it would land, the
  // other chips trading places with it as the pointer crosses them. In its
  // own row the shadow takes the chip's own room, so the row keeps its width
  // and only its order changes. While the pointer is anywhere else, a shadow
  // of the row's own stands where the chip was, so the row keeps its chips in
  // place until the chip lands on another plot. That one has an id of its
  // own, so the chip coming back gets a new element, not the one the library
  // hid. Where the library adds its shadow beside that one, the row keeps the
  // library's.
  const HOME = 'home:'; // the id prefix of that shadow
  function consider(e: CustomEvent<DndEvent<Chip>>) {
    const { trigger, id } = e.detail.info;
    if (trigger === TRIGGERS.DRAG_STARTED) {
      dragOrigin = [...plot.items];
      onTraceDragStart?.();
    }
    const items = e.detail.items;
    const shadows = items.filter((i) => i[SHADOW]);
    const shadow = shadows.find((i) => !i.id.startsWith(HOME)) ?? shadows[0];
    // A row the chip only passed over shows the plot's own chips again.
    if (!shadow) chips = dragOrigin ? dragOrigin.map((i) => (i.id === id ? { ...i, id: HOME + i.id, [SHADOW]: true } : i)) : null;
    else chips = items.filter((i) => !i[SHADOW] || i === shadow);
  }
  // A pointer drop ends in one finalize that is not DROPPED_INTO_ANOTHER:
  // the zone the chip landed in, or the one it came from when it landed in
  // none. That one lands it, with the chips as dropped when it landed among
  // them; the zone it left only lets go of what it showed.
  function finalize(e: CustomEvent<DndEvent<Chip>>) {
    const { trigger, id } = e.detail.info;
    const items = e.detail.items.filter((i) => !i[SHADOW]);
    chips = null;
    dragOrigin = null;
    if (trigger === TRIGGERS.DROPPED_INTO_ANOTHER) return;
    const dropped = items.find((i) => i.id === id);
    if (dropped) onLandSignal?.(dropped, trigger === TRIGGERS.DROPPED_INTO_ZONE ? items : null);
  }
  // The plot body is a drop target of its own, which shows nothing: a signal
  // dropped there joins the header's chips, or a new plot when on an edge.
  let bodyItems = $state<Chip[]>([]);
  function bodyConsider(e: CustomEvent<DndEvent<Chip>>) {
    bodyItems = e.detail.items;
  }
  function bodyFinalize(e: CustomEvent<DndEvent<Chip>>) {
    const dropped = e.detail.items.filter((i) => !i[SHADOW]);
    bodyItems = [];
    for (const item of dropped) onLandSignal?.(item, [...plot.items, item]);
  }
  function remove(id: string | undefined) {
    const item = plot.items.find((i) => i.id === id);
    if (item) onEdit(`Remove ${nameOf(item.key)}`, { items: plot.items.filter((i) => i !== item) });
  }
  // A signal the plot keeps but does not draw, as a legend hides a series.
  let menuChip = $state<string | null>(null); // the signal a right-click on its chip opened the menu for
  let legendMenuOpen = $state(false);
  let legendKey = $state<string | null>(null); // the signal a right-click on its legend row opened the legend's menu for
  const toggleHidden = (key: string) => onEdit(`${plot.items.find((i) => i.key === key)?.hidden ? 'Show' : 'Hide'} ${nameOf(key)}`, { items: plot.items.map((i) => (i.key === key ? { ...i, hidden: !i.hidden } : i)) });
  // Whether a spectrum draws the signal's noise floor line, which its chip's eye turns on and off.
  const toggleFloor = (key: string) => onEdit(`${plot.items.find((i) => i.key === key)?.floorHidden ? 'Show' : 'Hide'} ${key}'s noise floor`, { items: plot.items.map((i) => (i.key === key ? { ...i, floorHidden: !i.floorHidden } : i)) });
  /** The unit this plot shows signal `key` in (plot.ts `shownUnit`), which every place in it that names the signal's unit names. */
  const unitsShown = (key: string) => shownUnit({ kind: drawnKind(plot), mode: plot.mode, keys: drawnItems().map((i) => i.key), yFormat: plot.yFormat }, key, unitsOf);
  const showOnly = (key: string) => onEdit(`Show only ${nameOf(key)}`, { items: plot.items.map((i) => ({ ...i, hidden: i.key !== key })) });
  const showAll = () => onEdit('Show every signal', { items: plot.items.map((i) => ({ ...i, hidden: false })) });
  /** Whether `e` happened on the header itself or the empty part of its chips. */
  const empty = (e: Event) => e.target === e.currentTarget || (e.target as Element).classList?.contains('trace-zone');

  // The keyboard. The plot is one stop in the page's Tab order; nothing in
  // it takes a stop of its own. Keys pressed while it has focus act on it,
  // and Enter moves into its signals, where the arrows move between them.
  // Which key does what is keymap.ts's.
  let card = $state<HTMLDivElement>();
  let zone = $state<HTMLDivElement>();
  let kindOpen = $state(false);
  let kindFromKeys = false;
  /** Opens the kind picker, which takes the keys until it closes. */
  function openKind() {
    kindFromKeys = true;
    kindOpen = true;
  }
  /** Gives focus back to the plot when a kind menu opened from the keys closes, after the closing key is done. */
  function kindClosed(open: boolean) {
    if (open || !kindFromKeys) return;
    kindFromKeys = false;
    clock.after(0, () => card?.focus());
  }
  let active = $state(0); // the signal the arrows are on, while the signals have focus
  /**
   * Makes signal `key` the one the signals' keys act on, the signals
   * focused: what a right-click on its chip or its legend row does, so the
   * keys its menu shows act on it once the menu has closed. Returns `key`.
   */
  function makeCurrent(key: string | null) {
    const at = plot.items.findIndex((i) => i.key === key);
    if (at < 0) return key;
    active = at;
    zoneFocused = true;
    zone?.focus();
    return key;
  }
  let zoneFocused = $state(false);
  let addFromKeys = false;
  /**
   * Opens the add-signal menu under `below`, the header's + by default, as
   * a right-click on the row does. From the keys, closing it gives focus back
   * to the plot.
   */
  function openAdd(below: Element = plusOf(zone) ?? zone!, fromKeys = true) {
    const r = below.getBoundingClientRect();
    addFromKeys = fromKeys;
    zone!.dispatchEvent(new MouseEvent('contextmenu', { bubbles: true, cancelable: true, clientX: r.left + 4, clientY: r.bottom }));
  }
  let addInput = $state<HTMLInputElement | null>(null);
  /** Keeps the add-signal menu open on its filter once every signal is removed, as adding one does, to add others. */
  function keepAdding(e: Event) {
    e.preventDefault();
    tick().then(() => addInput?.focus());
  }
  /** Gives focus back to the plot when a menu opened from the keys closes. */
  function signalsClosed(open: boolean) {
    if (open || !addFromKeys) return;
    addFromKeys = false;
    queueMicrotask(() => card?.focus());
  }

  /** Where a legend sits before it is dragged: the top right corner. */
  const LEGEND_AT = { x: 1, y: 0 };
  /** Where the cursors' readout sits before it is dragged: the top left corner. */
  const READOUT_AT = { x: 0, y: 0 };
  /** The space between the readout and the plot's edge, in px, as plot.css keeps it. */
  const READOUT_INSET = 4;
  /**
   * The space between the legend and the plot area's edges, in px, as
   * plot.css keeps it: its top clears the LIVE tag, and a monitor's header
   * while it shows.
   */
  const LEGEND_INSET = { side: 8, top: 22, monitorTop: 32 };
  /** How near, in px, a dragged legend or readout comes to an edge or the middle before it snaps there. */
  const LEGEND_SNAP = 12;
  type Place = 'legendAt' | 'readoutAt';
  /** The legend or readout being dragged: shown where the pointer has it, and kept once let go. */
  let overlayDrag = $state.raw<{ place: Place; at: At } | null>(null);
  /** Where the legend or readout `place` sits: `plot[place]`, or where a drag has it, or else `fallback`. */
  const atOf = (place: Place, fallback: At) => (overlayDrag?.place === place ? overlayDrag.at : plot[place]) ?? fallback;
  /**
   * Drags the legend or the cursors' readout within the plot, keeping where
   * it sits in `plot[place]`, as one edit when it is let go. That is a share
   * of the room around it, 0 to 1 across and down, so it stays in its place,
   * a corner or between, as the plot resizes. Across and down, it snaps to
   * either edge and the middle: the nine places of a corner, an edge's
   * middle or the centre.
   */
  function dragOverlay(e: PointerEvent & { currentTarget: HTMLElement }, place: Place) {
    // Its drag is its own, not the plot's pan.
    e.stopPropagation();
    if (e.button !== 0 || (e.target as Element).closest('.x, .swatch')) return;
    e.preventDefault();
    // A menu opened on it stays where it opened, so picking it up closes that.
    readoutOpen = false;
    legendMenuOpen = false;
    menuOpen = false;
    const own = e.currentTarget.getBoundingClientRect();
    const [dx, dy] = [e.clientX - own.left, e.clientY - own.top];
    // The room it moves in, in client px: the legend's within the plot area, the readout's within the body.
    const b = body!.getBoundingClientRect(), P = pv.geo?.plot;
    const room = place === 'legendAt' && P
      ? { l: P.x + LEGEND_INSET.side, t: Math.max(P.y + LEGEND_INSET.top, b.top + (monitor ? LEGEND_INSET.monitorTop : 0)), r: P.x + P.w - LEGEND_INSET.side, b: P.y + P.h - LEGEND_INSET.side }
      : { l: b.left + READOUT_INSET, t: b.top + READOUT_INSET, r: b.right - READOUT_INSET, b: b.bottom - READOUT_INSET };
    const share = (offset: number, room: number) => {
      if (room <= 0) return 0;
      const at = Math.min(1, Math.max(0, offset / room));
      return [0, 0.5, 1].find((a) => Math.abs(a - at) * room < LEGEND_SNAP) ?? at;
    };
    // The pointer is held to it, so the drag ends where it was let go, or
    // with nothing kept when the pointer is lost or Escape is pressed.
    const el = e.currentTarget, pointer = e.pointerId;
    // A press made by script has no pointer to hold.
    if (e.isTrusted) el.setPointerCapture(pointer);
    const move = (ev: PointerEvent) => {
      const at = { x: share(ev.clientX - dx - room.l, room.r - room.l - own.width), y: share(ev.clientY - dy - room.t, room.b - room.t - own.height) };
      overlayDrag = { place, at };
    };
    const end = (keep: boolean) => {
      el.removeEventListener('pointermove', move);
      el.removeEventListener('pointerup', up);
      el.removeEventListener('lostpointercapture', lost);
      unclaim();
      if (el.hasPointerCapture(pointer)) el.releasePointerCapture(pointer);
      endOverlayDrag = null;
      const d = overlayDrag;
      overlayDrag = null;
      if (d && keep) onEdit(place === 'legendAt' ? 'Move the legend' : 'Move the readout', { [place]: d.at });
    };
    const up = () => end(true);
    const lost = () => end(false);
    const unclaim = claim('drag', { on: { cancel: () => end(false) } });
    el.addEventListener('pointermove', move);
    el.addEventListener('pointerup', up);
    el.addEventListener('lostpointercapture', lost);
    endOverlayDrag = () => end(false);
  }
  /** Ends a legend or readout drag with nothing kept: the plot going away mid-drag. */
  let endOverlayDrag: (() => void) | null = null;
  onDestroy(() => endOverlayDrag?.());
  /** Opens this plot's picker for keymap.ts plot action `action`, as the page asks when the keys act on this plot; says whether it has one. */
  function openPicker(action: string) {
    const open = ({ enterSignals: () => (plot.items.length ? ((active = 0), zone!.focus()) : openAdd()), addSignals: () => openAdd(), kind: openKind } as Partial<Record<string, () => unknown>>)[action];
    open?.();
    return !!open;
  }
  // The keys of the plot's signals while they have focus (keymap.ts, place
  // 'signals'); the rest go on to the plot. A key of theirs shows the
  // signal the arrows are on, however the row got focus.
  onDestroy(
    claim('signals', {
      when: (e, at) => at === zone,
      on: {
        move(e) {
          zoneFocused = true;
          active = stepIn(e, active, plot.items.length)!;
          document.getElementById(`chip-${plot.items[active]?.id}`)?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
        },
        remove() {
          zoneFocused = true;
          remove(plot.items[active]?.id);
          active = Math.min(active, plot.items.length - 1);
          if (!plot.items.length) card!.focus();
        },
        leave: () => card!.focus(),
      },
    }),
  );
  const description = $derived(`${kindLabel(plot.kind, plot.mode)} plot: ${plot.items.map((i) => i.key).join(', ') || 'no signals'}`);
</script>

<!-- A row's value in its trailing column, when it has one. -->
{#snippet value(text: string | null | undefined)}{#if text}<span class="menu-value">{text}</span>{/if}{/snippet}
<!-- An axis setting's row of an axis popover, as command `id` reads, made
     with `how`: a button for each value, pressed at `current`, this plot's. -->
{#snippet axisSetting(id: 'xNotation' | 'yNotation' | 'yLabel', field: keyof typeof CHOICES, how: { key?: string }, current: string)}
  {@const row = commands.row(id, { on: plot.id, how })}
  <div class="axis-row fill" role="group" aria-label={row.label}>
    <span>{row.label}</span>
    <div class="seg">
      {#each CHOICES[field] as [to, text]}
        <button class:on={current === to} aria-pressed={current === to} aria-label={(AXIS_SETTINGS[field].names as Map<string, string>).get(to)} data-command={id} onclick={() => runHere(id, { ...how, to } as How<typeof id>)}>{text}</button>
      {/each}
    </div>
  </div>
{/snippet}
<!-- An axis's sample line: `text`, a value of the axis as it writes its
     values, and − and + that step digits command `id`, made with `how`,
     from this plot's `current` through STEPS, stopping at either end. -->
{#snippet sampleLine(id: 'xDigits' | 'yDigits', how: { key?: string }, current: number | null, text: string | undefined)}
  {@const at = STEPS.indexOf(current)}
  <div class="axis-sample" role="group" aria-label="Digits">
    <output aria-label="Sample value">{text}</output>
    <span class="axis-step">
      <button aria-label="Fewer digits" data-command={id} disabled={at <= 0} onclick={() => runHere(id, { ...how, to: STEPS[at - 1] })}>−</button>
      <span>{current === null ? 'auto' : `${current} fig`}</span>
      <button aria-label="More digits" data-command={id} disabled={at >= STEPS.length - 1} onclick={() => runHere(id, { ...how, to: STEPS[at + 1] })}>+</button>
    </span>
  </div>
{/snippet}
<!-- A scale's two buttons in an axis popover, which run command `id` with
     `how`; the one of a log scale is pressed while `log`. -->
{#snippet scale(id: 'xScale' | 'yScale', how: { key?: string }, log: boolean)}
  <div class="seg">
    <button class:on={log} aria-pressed={log} data-command={id} onclick={() => runHere(id, { ...how, to: 'log' } as How<typeof id>)}>Log</button>
    <button class:on={!log} aria-pressed={!log} data-command={id} onclick={() => runHere(id, { ...how, to: 'linear' } as How<typeof id>)}>Linear</button>
  </div>
{/snippet}
<!-- A button of an axis popover that runs command `id` with `how` and
     closes the popover: its picture, its name and its tip, with the pointer
     gesture or the keys that run it too, as the command reads. -->
{#snippet tool(id: CommandId, how?: How)}
  {@const row = commands.row(id, { on: plot.id, how }) as ButtonRow}
  <Tip text={row.label} keys={row.gesture ?? row.show ?? undefined}>
    {#snippet children(tip)}<button {...tip} class="icon-btn" aria-label={row.label} data-command={id} disabled={row.disabled} onclick={() => (runHere(id, how), (axisOpen = xAxisOpen = false))}><row.icon /></button>{/snippet}
  </Tip>
{/snippet}
<!-- The peak commands' rows, on a plot that shows a signal: each says where its X cursor would go. -->
{#snippet peakItems()}{#if plot.items.length}{#each PEAKS as id}<CommandItem {id} on={plot.id} />{/each}{/if}{/snippet}
<!-- A signal's own menu, on its chip and on its row of the legend: what
     it shows, how it looks, where it goes. `close` closes the menu it is in. -->
{#snippet signalMenu(key: string, close: () => void)}
  {@const item = plot.items.find((i) => i.key === key)}
  {@const hides = plot.items.filter((i) => i.key !== key && !i.hidden).length}
  <!-- Two rows: this signal alone or every signal, whichever it is not showing; and this signal hidden or shown. -->
  {#if !hides && !item?.hidden && plot.items.some((i) => i.hidden)}
    <ContextMenu.Item onSelect={showAll}><RiShowOnly class="menu-icon" />Show all</ContextMenu.Item>
  {:else}
    <ContextMenu.Item onSelect={() => showOnly(key)}><RiShowOnly class="menu-icon" />Show only this{@render value(hides ? `Hides ${hides}` : null)}</ContextMenu.Item>
  {/if}
  <ContextMenu.Item onSelect={() => toggleHidden(key)}>{#if item?.hidden}<RiShowOnly class="menu-icon" />Show{:else}<RiHide class="menu-icon" />Hide{/if}</ContextMenu.Item>
  <ContextMenu.Separator />
  <ContextMenu.Sub>
    <ContextMenu.SubTrigger><RiPalette class="menu-icon" />Colour<span class="menu-value"><i style="--c: {colorFor(key)}"></i>{#if colors.picked[key] === undefined}Auto{/if}</span></ContextMenu.SubTrigger>
    <ContextMenu.SubContent class="p-1.5"><ColorPicker {key} ondone={close} /></ContextMenu.SubContent>
  </ContextMenu.Sub>
  <CommandItem id="axisSide" on={plot.id} how={{ key }} />
  {#if place}
  <ContextMenu.Sub>
    <ContextMenu.SubTrigger><RiMove class="menu-icon" />Move to{@render value(counted(otherPlots.length, 'plot'))}</ContextMenu.SubTrigger>
    <ContextMenu.SubContent class="max-w-72">
      <ContextMenu.Item onSelect={() => onMoveSignal?.(key, null)}>New plot</ContextMenu.Item>
      {#if otherPlots.length}<ContextMenu.Separator />{/if}
      {#each otherPlots as p (p.id)}<ContextMenu.Item onSelect={() => onMoveSignal?.(key, p.id)}><span class="truncate">{p.label}</span></ContextMenu.Item>{/each}
    </ContextMenu.SubContent>
  </ContextMenu.Sub>
  {/if}
  <ContextMenu.Separator />
  <ContextMenu.Item variant="destructive" onSelect={() => item && remove(item.id)}><RiTrash class="menu-icon" />Remove<ContextMenu.Shortcut><kbd>Delete</kbd></ContextMenu.Shortcut></ContextMenu.Item>
{/snippet}
<div
  class:monitor
  class="plot-card flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden border bg-transparent {selected ? 'selected border-primary' : 'border-border'}"
  bind:this={card}
  onpointerdowncapture={pressed}
  oncontextmenucapture={() => onPress?.()}
  onclick={clicked}
  onfocusin={onFocus}
  role="group"
  tabindex="0"
  data-focus="plot"
  data-focus-arrows
  aria-label={description}
>
  <!-- The header picks the plot up from anywhere empty, as a title bar does. -->
  <div
    class="plot-head flex h-7 shrink-0 cursor-grab items-center gap-1.5 border-b bg-card px-1.5"
    ondblclick={(e) => empty(e) && runHere('maximize')}
    onpointerdown={(e) => !e.shiftKey && empty(e) && onStartMove(e)}
    role="toolbar"
    tabindex="-1"
  >
    <IconButton icon={RiDraggable} label="Drag onto a plot's edge to dock, its middle to swap, or a tab to move" class="grip cursor-grab touch-none text-muted-foreground" tabindex={-1} data-focus-skip onpointerdown={(e) => !e.shiftKey && onStartMove(e)} />
    <KindPicker {plot} bind:open={kindOpen} onOpenChange={kindClosed} />
    <!-- The plot's signals, each with its value at the hover, or its newest
         while live, unless the legend shows the values. Right-clicking them
         adds or removes signals. -->
    <ContextMenu.Root bind:open={signalsOpen} onOpenChange={signalsClosed}>
      <ContextMenu.Trigger>
        {#snippet child({ props })}
          <div
            {...props}
            bind:this={zone}
            class="trace-zone"
            role="listbox"
            data-focus="signals"
            data-focus-own
            aria-label="Signals in this plot"
            aria-activedescendant={zoneFocused && plot.items[active] ? `chip-${plot.items[active].id}` : undefined}
            use:overflowEdges
            use:dndzone={{ items: zoneItems as Chip[], type: 'trace', flipDurationMs: 0, dropTargetStyle: {}, dropTargetClasses: [], delayTouchStart: true, zoneTabIndex: -1, zoneItemTabIndex: -1, autoAriaDisabled: true, useCursorForDetection: true, morphDisabled: true }}
            onconsider={consider}
            onfinalize={finalize}
            oncontextmenucapture={(e: MouseEvent) => ((signalFilter = ''), (addActive = 0), (menuChip = makeCurrent(((e.target as Element).closest?.('.trace-chip') as HTMLElement | null | undefined)?.dataset.key ?? null)))}
            onfocus={(e) => (zoneFocused = e.currentTarget.matches(':focus-visible'))}
            onblur={() => (zoneFocused = false)}
          >
            {#each zoneItems as item, i (item.id)}
              {@const r = legend.rows[item.key]}
              <div id="chip-{item.id}" data-key={item.key} class:hidden-signal={item.hidden} class="trace-chip" class:ghost={item[SHADOW]} data-menu-for={signalsOpen && menuChip === item.key ? '' : undefined} class:unscaled={axisless(item.key)} role="option" aria-selected={zoneFocused && i === active} style="--c:{colorFor(item.key)}" title={axisless(item.key) ? 'No axis of its own: drag it beside the plot\'s left or right edge to give it one' : r?.info}>
                <Swatch key={item.key} />
                <span class="name">{nameOf(item.key)}</span>
                {#if unitsShown(item.key)}<span class="units" data-unit-of={item.key}>{unitsShown(item.key)}</span>{/if}
                {#if plot.kind === 'spectrum'}
                  <!-- A spectrum's chip shows its white noise floor, always,
                       the hover's values being in the legend and the tip; its
                       eye turns the floor's line on the plot on and off. -->
                  <span class="val floor" title={r?.floor === '—' ? 'No flat noise floor in this spectrum yet' : `White noise floor: ${r?.floor ?? ''} ${unitsShown(item.key)}`}>
                    <button class="eye" tabindex="-1" aria-pressed={!item.floorHidden} aria-label="{item.floorHidden ? 'Show' : 'Hide'} the noise floor of {item.key}" onclick={() => toggleFloor(item.key)}>
                      {#if item.floorHidden}<RiHide />{:else}<RiShowOnly />{/if}
                    </button>{r?.floor ?? ''}
                  </span>
                {:else if !plot.legend}
                  <!-- Always there, and as wide as the longest value, so a value that comes and goes on hover never moves the header. The legend, when shown, holds the values instead. -->
                  <span class="val">{r?.value ?? ''}</span>
                {/if}
                <button class="x" tabindex="-1" aria-label="Remove {item.key}" onclick={() => remove(item.id)}>×</button>
              </div>
            {/each}
            {#if !plot.items.length}<span class="trace-empty">Drop signals here, or right-click to add</span>{/if}
          </div>
        {/snippet}
      </ContextMenu.Trigger>
      <!-- While a row of signals runs past an edge: a dash per signal under it, in its
           colour and in its order, dim while its chip is out of view, as many
           as there are signals. The dashes share the row's width, down to a
           least width each, past which the strip fades at its end. A click
           brings the dash's chip into view. It lies over the header's foot,
           so it takes no room. -->
      {#if chipRow.over && zoneItems.length}
        {@const crowded = zoneItems.length * (DASH.min + DASH.gap) - DASH.gap > chipRow.width}
        <div class="chip-dashes" class:crowded role="group" aria-label="Signals in this plot, in view or not" style="left:{chipRow.left}px;width:{chipRow.width}px;gap:{DASH.gap}px">
          {#each zoneItems as item (item.id)}
            <button
              class="chip-dash"
              class:out={chipRow.out.has(`chip-${item.id}`)}
              class:hidden-signal={item.hidden}
              data-key={item.key}
              tabindex="-1"
              aria-label="Show {item.key}"
              style="--c:{colorFor(item.key)};flex-basis:{DASH.w}px;min-width:{DASH.min}px"
              onclick={() => reveal(item.id)}
            ></button>
          {/each}
        </div>
      {/if}
      <ContextMenu.Content class={menuChip ? 'menu-icons' : 'menu-icons w-64'}>
        {#if menuChip}
          {@render signalMenu(menuChip, () => (signalsOpen = false))}
        {:else}
        <div class="add-filter">
          <!-- svelte-ignore a11y_autofocus -->
          <input
            type="text"
            placeholder="Add a signal…"
            aria-label="Add a signal: type to filter"
            autofocus
            role="combobox"
            aria-expanded="true"
            aria-controls="add-{plot.id}"
            aria-activedescendant="add-{plot.id}-{addActive}"
            bind:this={addInput}
            bind:value={signalFilter}
            oninput={() => (addActive = 0)}
            onkeydown={filterKey}
          />
        </div>
        <ScrollArea class="signal-list">
        <div id="add-{plot.id}" role="listbox" aria-label="Signals to add">
          {#each addable as t, i (t.key)}
            <!-- The filter takes the keys for the whole list. -->
            <!-- svelte-ignore a11y_click_events_have_key_events -->
            <div
              id="add-{plot.id}-{i}"
              class="signal-row"
              class:active={i === addActive}
              role="option"
              aria-selected={i === addActive}
              tabindex="-1"
              data-command="addToPlots"
              onpointermove={() => (addActive = i)}
              onpointerdown={(e) => e.preventDefault()}
              onclick={() => addSignal(t.key)}
            >
              <span class="signal-option" style="--c:{colorOf(t, colors)}"><i></i>{t.title ?? t.key}<small>{t.meta.units}</small></span>
              <span class="rate">{t.shots ? 'capture' : `${t.meta.rate} Hz`}</span>
            </div>
          {:else}
            <div class="signal-none">{signalFilter ? 'No signal matches' : 'Every signal is shown'}</div>
          {/each}
        </div>
        </ScrollArea>
        {#if plot.items.length}
          <ContextMenu.Separator />
          <CommandItem id="clearSignals" on={plot.id} onran={keepAdding} />
        {/if}
        {/if}
      </ContextMenu.Content>
    </ContextMenu.Root>
    <!-- After the row's last chip, as the row places it. -->
    <IconButton icon={RiAddSignal} label="Add a signal" keys={commandOf('addSignals').show!} class="add-signal" tabindex={-1} style="left:{chipRow.plus}px" onclick={(e) => openAdd(e.currentTarget, false)} />
    <div class="plot-actions flex shrink-0 items-center">
      <!-- Copy image, shown while the pointer is on the plot. -->
      {#if copyImageRow.offered}<IconButton icon={copyImageRow.icon} label={copyImageRow.label} class="copy-image" tabindex={-1} data-command="copyImage" onclick={() => runHere('copyImage')} />{/if}
      <IconButton
        icon={legendRow.icon}
        label={legendRow.label}
        keys={legendRow.show!}
        class={plot.legend ? 'text-primary' : ''}
        aria-pressed={!!plot.legend}
        tabindex={-1}
        data-command="legend"
        onclick={() => runHere('legend')}
      />
      {#if plot.kind === 'capture'}
        <!-- A capture plot shows a capture until the next it asks for: one now, or on Auto again and again. -->
        <IconButton icon={triggerRow.icon} label={triggerRow.label} keys={triggerRow.show!} tabindex={-1} data-command="captureNow" onclick={() => runHere('captureNow')} />
        <IconButton icon={autoRow.icon} label={autoRow.label} keys={autoRow.show!} class={plot.auto ? 'text-primary' : ''} aria-pressed={!!plot.auto} tabindex={-1} data-command="captureAuto" onclick={() => runHere('captureAuto')} />
      {:else}
      <IconButton
        icon={streaming ? RiPause : RiPlay}
        label={streaming ? 'Pause' : 'Follow live'}
        keys={commandOf('pause').show!}
        class={streaming ? '' : 'text-primary'}
        tabindex={-1}
        data-command="pause"
        onclick={() => runHere('pause')}
      />
      {/if}
      <!-- Back and Forward through the views of the tab's plots (viewhistory.svelte.ts). -->
      <IconButton icon={RiBack} label="Back to the view before" class="view-step" disabled={!viewHistory.canBack} tabindex={-1} onclick={() => viewHistory.back()} />
      <IconButton icon={RiForward} label="Forward to the view after" class="view-step" disabled={!viewHistory.canForward} tabindex={-1} onclick={() => viewHistory.forward()} />
      <IconButton icon={maximizeRow.icon} label={maximizeRow.label} keys={maximizeRow.show!} class="maximize" tabindex={-1} data-command="maximize" onclick={() => runHere('maximize')} />
      <IconButton icon={closeRow.icon} label={closeRow.label} keys={closeRow.show!} tabindex={-1} data-command="close" onclick={() => runHere('close')} />
    </div>
  </div>

  <!-- The x axis's settings, as a y axis's: a time axis's window and
       stream, a frequency axis's scale, and its cursors. -->
  <Popover.Root bind:open={xAxisOpen}>
    <Popover.Content customAnchor={axisAnchor} side="top" align="start" class="axis-pop w-auto gap-0 p-1.5">
      <div class="axis-head">
        {drawn === 'time' ? 'Time' : drawn === 'capture' ? captureX.name : 'Frequency'}<span class="units">{drawn === 'time' ? 's' : drawn === 'capture' ? captureX.units : 'Hz'}</span>
        {#if plot.kind === 'time' && host.live}
          <span class="axis-tools">
            <Tip text={view.live ? 'Pause' : 'Follow live'} keys={commandOf('pause').show!}>
              {#snippet children(tip)}<button {...tip} class="icon-btn" aria-label={view.live ? 'Pause' : 'Follow live'} data-command="pause" onclick={() => runHere('pause')}>{#if view.live}<RiPause />{:else}<RiPlay />{/if}</button>{/snippet}
            </Tip>
          </span>
        {/if}
      </div>
      {#if plot.kind === 'capture'}
        <!-- A capture plot's view first, so the rows that change with it lie below it. -->
        {@const viewRow = commands.row('captureView', { on: plot.id })}
        <div class="axis-row" role="group" aria-label={viewRow.label}>
          <span>{viewRow.label}</span>
          <div class="seg">
            {#each CAPTURE_VIEWS as [to, text]}
              {@const on = captureView(plot.captureView) === to}
              <button class:on aria-pressed={on} data-command="captureView" disabled={viewRow.disabled && !on} title={viewRow.disabled && !on ? (viewRow.value as string) : undefined} onclick={() => setView(to)}>{text}</button>
            {/each}
          </div>
        </div>
      {/if}
      {#if plot.kind === 'time'}
        <div class="axis-row">
          <span>Window</span>
          <WindowField data-command="window" value={windowSpan} onchange={(s, typed) => runHere('window', { s, typed })} widest={widestWindow} />
        </div>
      {:else}
        <!-- The range as a phrase, low to high, in Hz or a capture's x units, with the fit to all of it beside it. -->
        {@const what = drawn === 'capture' ? 'x' : 'frequency'}
        <div class="axis-range" role="group" aria-label={drawn === 'capture' ? 'X range' : 'Frequency range'} data-command="fRange">
          <input aria-label="Lowest {what} shown" type="text" inputmode="decimal" bind:value={fBounds.lo} onkeydown={(e) => e.key === 'Enter' && applyFBounds() && (xAxisOpen = false)} onblur={applyFBounds} />
          <span>to</span>
          <input aria-label="Highest {what} shown" type="text" inputmode="decimal" bind:value={fBounds.hi} onkeydown={(e) => e.key === 'Enter' && applyFBounds() && (xAxisOpen = false)} onblur={applyFBounds} />
          {@render tool('fRange', { range: null })}
        </div>
        {#if fBoundsError}<div class="axis-error">{fBoundsError}</div>{/if}
        {#if drawn === 'spectrum'}
        <div class="axis-row" role="group" aria-label="Frequency scale">
          <span>Scale</span>
          {@render scale('xScale', {}, plot.xScale !== 'linear')}
        </div>
        {/if}
      {/if}
      <div class="axis-row" role="group" aria-label="X cursors">
        <span>Cursors</span>
        {@render tool('addXCursors')}
        {@render tool('zoomToCursors')}
        {@render tool('clearXCursors')}
      </div>
      {#if plot.items.length}
        <!-- Each peak command's button, its tip saying where its X cursor would go, or why it goes nowhere. -->
        <div class="axis-row" role="group" aria-label="Peaks">
          <span>Peaks</span>
          {#each PEAKS as id}
            {@const row = commands.row(id, { on: plot.id }) as ButtonRow}
            <Tip text="{row.label}: {row.value}" keys={row.show!}>
              {#snippet children(tip)}<button {...tip} class="icon-btn" aria-label={row.label} data-command={id} disabled={row.disabled} onclick={() => (runHere(id), (xAxisOpen = false))}><row.icon /></button>{/snippet}
            </Tip>
          {/each}
        </div>
      {/if}
      {#if isSlice(plot.kind)}
        <!-- How a slice's x is written: a sample of it, and its notation. -->
        {@const set = axisFormat(plot.xFormat)}
        <div class="axis-sep"></div>
        {@render sampleLine('xDigits', {}, set.digits, (plot.xFormat, sampleAt === null ? '—' : pv?.fText()(sampleAt)))}
        {@render axisSetting('xNotation', 'notation', {}, set.notation)}
      {/if}
    </Popover.Content>
  </Popover.Root>

  <!-- A y axis's settings: the signal it scales, its bounds, a fit, and the
       signal's colour when the axis is one signal's. -->
  <Popover.Root bind:open={axisOpen}>
    <Popover.Content customAnchor={axisAnchor} side="right" align="start" class="axis-pop w-auto gap-0 p-1.5">
      <div class="axis-head">
        {#if axisKey}<i style="--c: {colorFor(axisKey)}"></i>{axisKey}{#if unitsShown(axisKey)}<span class="units" data-unit-of={axisKey}>{unitsShown(axisKey)}</span>{/if}{:else}Y axis{/if}
        {#if axisKey && plot.mode === 'independent'}
          {@const other = (region as { side: Side }).side === 'left' ? 'right' : 'left'}
          <span class="axis-tools">
            {@render tool('axisSide', { key: axisKey, to: other })}
            {@render tool('axisSide', { key: axisKey, to: 'none' })}
          </span>
        {/if}
      </div>
      <!-- The range as a phrase, low to high, with the fit beside it. -->
      <div class="axis-range" role="group" aria-label="Y axis range" data-command="yRange">
        <input aria-label="Lowest value shown" type="text" inputmode="decimal" bind:value={bounds.lo} onkeydown={boundsKey} onblur={applyBounds} />
        <span>to</span>
        <input aria-label="Highest value shown" type="text" inputmode="decimal" bind:value={bounds.hi} onkeydown={boundsKey} onblur={applyBounds} />
        {@render tool('fitYAxis', (region as { keys: string[] }).keys[0])}
      </div>
      {#if isSlice(plot.kind)}
        <div class="axis-row" role="group" aria-label={drawn === 'spectrum' ? 'Density scale' : 'Y scale'}>
          <span>Scale</span>
          {@render scale('yScale', { key: (region as { keys: string[] }).keys[0] }, yLogOf(plot))}
        </div>
      {/if}
      <!-- This axis's Y cursors, which a pull up off the x axis also draws out. -->
      <div class="axis-row" role="group" aria-label="Y cursors">
        <span>Cursors</span>
        {@render tool('addYCursors', (region as { keys: string[] }).keys[0])}
        {@render tool('clearYCursors', { key: (region as { keys: string[] }).keys[0] })}
      </div>
      {#if boundsError}<div class="axis-error">{boundsError}</div>{/if}
      <!-- How the axis writes its numbers, its ticks, tags and readout alike, and is labelled. -->
      {@const key = (region as { keys?: string[] }).keys?.[0]}
      {@const set = axisFormat(plot.yFormat?.[key!])}
      {@const units = axisOpen && key !== undefined ? (pv?.axisUnits(key) ?? '') : ''}
      <div class="axis-sep"></div>
      {@render sampleLine('yDigits', { key }, set.digits, (plot.yFormat, sampleAt === null || key === undefined ? '—' : pv?.yValueText(key)(sampleAt)))}
      {@render axisSetting('yNotation', 'notation', { key }, set.notation)}
      {#if unitChoices(units).length}
        {@const row = commands.row('yUnit', { on: plot.id, how: { key } })}
        <div class="axis-row fill" role="group" aria-label={row.label}>
          <span>{row.label}</span>
          <Select.Root type="single" value={pv?.yFixed(key!) ? String(set.unit) : 'auto'} onValueChange={(v) => runHere('yUnit', { key, to: v === 'auto' ? null : Number(v) })}>
            <Select.Trigger size="sm" class="axis-unit" data-command="yUnit" aria-label="Unit: {row.value}">{row.value}</Select.Trigger>
            <Select.Content>
              <Select.Item value="auto" label="Auto" />
              {#each unitChoices(units) as c}<Select.Item value={String(c.e)} label={c.text} />{/each}
            </Select.Content>
          </Select.Root>
        </div>
      {/if}
      {@render axisSetting('yLabel', 'label', { key }, set.label)}
      {#if axisKey}
        <div class="axis-sep"></div>
        <ColorPicker key={axisKey} ondone={() => (axisOpen = false)} />
      {/if}
    </Popover.Content>
  </Popover.Root>
  <ContextMenu.Root bind:open={menuOpen}>
    <ContextMenu.Trigger>
      {#snippet child({ props })}
        <div {...props} class="plot-body" bind:this={body} oncontextmenucapture={(e) => (recountCopy(), contextAt(e))}>
          <canvas bind:this={overlay}></canvas>
          <div class="axis-anchor" bind:this={axisAnchor} style="left: {axisAt.x}px; top: {axisAt.y}px"></div>
          <!-- Where each capture stands and how many shots the plot shows of it, in the plot's lower left corner; a press goes through it. -->
          {#if captureLines.length}
            <div class="capture-state" role="status">
              {#each captureLines as line (line.key)}
                <div data-key={line.key} class:failed={line.failed}>{#if line.name}<b>{line.name}</b>{/if}{#if line.state}<span class="state">{line.state}</span>{/if}{#if line.note}<span class="note">{line.note}</span>{/if}</div>
              {/each}
            </div>
          {/if}
          <!-- The legend: each signal and its value, one short row apiece,
               no taller than part of the plot, where it was dragged to. A
               row's menu is its chip's. -->
          {#if plot.legend && plot.items.length}
            {@const at = atOf('legendAt', LEGEND_AT)}
            <div class="legend-layer" oncontextmenu={(e) => e.stopPropagation()}>
              <ContextMenu.Root bind:open={legendMenuOpen}>
                <ContextMenu.Trigger>
                  {#snippet child({ props })}
                    <div {...props} class="pinned-legend" data-focus-skip role="list" aria-label="Legend: drag to move" style="--x: {at.x}; --y: {at.y}" onpointerdowncapture={(e) => dragOverlay(e, 'legendAt')} oncontextmenucapture={(e: MouseEvent) => (legendKey = makeCurrent(((e.target as Element).closest?.('.row') as HTMLElement | null | undefined)?.dataset.key ?? null))}>
                      {#each plot.items as item (item.id)}
                        <div class="row" role="listitem" data-key={item.key} style="--c:{colorFor(item.key)}" title={item.key}>
                          <!-- A bare plot's legend names its signals, by the name given them where there is one, as a picture of it holds no values. -->
                          <Swatch key={item.key} /><span class="name">{item.label || nameOf(item.key)}</span>{#if !host.bare}<span class="val">{legend.rows[item.key]?.value ?? ''}</span>{/if}<span class="units" data-unit-of={item.key}>{unitsShown(item.key)}</span>
                          {#if !host.bare}
                            <Tip text="Remove from this plot" keys={['Delete']}>
                              {#snippet children(tip)}<button {...tip} class="x" tabindex="-1" aria-label="Remove {item.key}" onclick={() => remove(item.id)}>×</button>{/snippet}
                            </Tip>
                          {/if}
                        </div>
                      {/each}
                    </div>
                  {/snippet}
                </ContextMenu.Trigger>
                <ContextMenu.Content class="menu-icons">
                  {#if legendKey}
                    {@render signalMenu(legendKey, () => (legendMenuOpen = false))}
                  {:else}
                    <CommandItem id="legend" on={plot.id} />
                  {/if}
                </ContextMenu.Content>
              </ContextMenu.Root>
            </div>
          {/if}
          <!-- The cursors' readout, a scope's: where X1 and X2 are, then each
               signal there; then each y axis's Y1 and Y2. Column 1 is X1 or
               Y1, 2 is X2 or Y2. It floats in the plot where it was dragged
               to, as the legend does, taking none of the plot's height, and
               its menu copies it or clears the cursors. It shows unless the
               plot hides it, `readout` false. -->
          {#if legend.cursors && plot.readout !== false}
            {@const c = legend.cursors}
            {@const extra = !!c.x?.rate || c.ys.some((y) => y.ratio)}
            {@const at = atOf('readoutAt', READOUT_AT)}
            <div class="readout-layer" oncontextmenu={(e) => e.stopPropagation()}>
              <ContextMenu.Root bind:open={readoutOpen}>
                <ContextMenu.Trigger>
                  {#snippet child({ props })}
                    <div {...props} class="cursor-readout" data-focus-skip role="group" aria-label="Cursor readout: drag to move" style="--x: {at.x}; --y: {at.y}" onpointerdowncapture={(e) => dragOverlay(e, 'readoutAt')}>
                      <table>
                        <thead>
                          <tr>
                            <th></th>
                            <th class="a">1</th>
                            <th class="b">2</th>
                            <th>Δ = 2 − 1</th>
                            {#if extra}<th></th>{/if}
                          </tr>
                        </thead>
                        <tbody>
                          {#if c.x}
                            <tr class="position">
                              <th>X <var>{c.x.v}</var></th>
                              <td>{c.x.a}</td>
                              <td>{c.x.b}</td>
                              <td>{c.x.d}</td>
                              {#if extra}<td class="rate">{#if c.x.rate}<span>1/Δ<var>t</var></span> {c.x.rate}{/if}</td>{/if}
                            </tr>
                            {#each plot.items as item (item.id)}
                              {@const r = legend.rows[item.key]}
                              <tr>
                                <th style="--c:{colorFor(item.key)}"><i></i>{nameOf(item.key)}</th>
                                <td>{r?.a ?? '—'}</td>
                                <td>{r?.b ?? '—'}</td>
                                <td>{r?.d ?? '—'}</td>
                                {#if extra}<td></td>{/if}
                              </tr>
                            {/each}
                          {/if}
                          {#each c.ys as y (y.key)}
                            <tr class="position">
                              <th style={y.color ? `--c:${y.color}` : ''}>Y {#if y.color}<i></i>{/if}{y.name}</th>
                              <td>{y.a}</td>
                              <td>{y.b}</td>
                              <td>{y.d}</td>
                              {#if extra}<td class="rate">{y.ratio}</td>{/if}
                            </tr>
                          {/each}
                        </tbody>
                      </table>
                    </div>
                  {/snippet}
                </ContextMenu.Trigger>
                <ContextMenu.Content class="menu-icons">
                  <CommandItem id="copyReadout" on={plot.id} />
                  <CommandItem id="zoomToCursors" on={plot.id} />
                  {@render peakItems()}
                  <ContextMenu.Separator />
                  <CommandItem id="clearXCursors" on={plot.id} />
                  <CommandItem id="clearYCursors" on={plot.id} />
                  <CommandItem id="clearCursors" on={plot.id} />
                </ContextMenu.Content>
              </ContextMenu.Root>
            </div>
          {/if}
          <div
            class="legend-zone"
            use:dndzone={{ items: bodyItems, type: 'trace', flipDurationMs: 0, dropTargetStyle: {}, dropTargetClasses: [], dropAnimationDisabled: true, morphDisabled: true, zoneTabIndex: -1, zoneItemTabIndex: -1 }}
            onconsider={bodyConsider}
            onfinalize={bodyFinalize}
          >
            {#each bodyItems as item (item.id)}<div class="body-ghost"></div>{/each}
          </div>
        </div>
      {/snippet}
    </ContextMenu.Trigger>
    <ContextMenu.Content class="menu-icons">
      <!-- Four groups, each under its name, the most asked for first: the
           plot's data, its cursors, how it shows its signals, and where it
           is; then closing it. Copy data says first when a copy would hold
           too much or come back short, from the hub's count of the rows. -->
      {#if plot.items.length && place}
        <ContextMenu.Label>Data</ContextMenu.Label>
        <CommandItem id="copyData" on={plot.id} how={copyCheck as CopyCheck | undefined} />
        <CommandItem id="copyImage" on={plot.id} />
        <CommandItem id="exportData" on={plot.id} />
      {/if}
      <ContextMenu.Label>Cursors</ContextMenu.Label>
      <!-- Cursors are dragged out of the axes; these place a pair in view, Add Y cursors on the axis under the right-click. -->
      <CommandItem id="addXCursors" on={plot.id} />
      {#if plot.items.length}
        <!-- The peak commands in a submenu of their own, so the plot's menu stays short. -->
        <ContextMenu.Sub>
          <ContextMenu.SubTrigger><RiPeak class="menu-icon" />X cursors to peaks</ContextMenu.SubTrigger>
          <ContextMenu.SubContent class="menu-icons">{@render peakItems()}</ContextMenu.SubContent>
        </ContextMenu.Sub>
      {/if}
      <CommandItem id="addYCursors" on={plot.id} how={(region as { keys?: string[] }).keys?.[0]} />
      <CommandItem id="clearCursors" on={plot.id} />
      <CommandItem id="readout" on={plot.id} />
      <ContextMenu.Label>Show</ContextMenu.Label>
      <CommandItem id="setKind" on={plot.id} />
      <CommandItem id="setLayout" on={plot.id} />
      <!-- How a capture plot shows its shots, what of them, and how long Auto waits: a slice's own settings. -->
      <CommandItem id="captureView" on={plot.id} />
      <CommandItem id="captureShots" on={plot.id} />
      <CommandItem id="captureCount" on={plot.id} />
      <CommandItem id="captureDelay" on={plot.id} />
      <!-- Where the plot is among the page's plots and tabs, on a page that lays them out. -->
      {#if place}
      <ContextMenu.Label>Arrange</ContextMenu.Label>
      <CommandItem id="splitRight" on={plot.id} />
      <CommandItem id="splitDown" on={plot.id} />
      <CommandItem id="maximize" on={plot.id} />
      <CommandItem id="moveToTab" on={plot.id} />
      <ContextMenu.Separator />
      <CommandItem id="close" on={plot.id} />
      {/if}
    </ContextMenu.Content>
  </ContextMenu.Root>
</div>
