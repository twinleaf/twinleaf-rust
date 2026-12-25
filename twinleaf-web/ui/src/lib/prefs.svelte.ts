// The page's own preferences, kept in localStorage under KEY so they hold
// from visit to visit: the theme, how wide the plots draw their traces, and
// whether key caps and shortcut text show. System follows the system's
// light or dark, as it changes.
//
// The theme is the `dark` class on the page's root, which app.css's tokens
// follow. The class is set before `dark` changes, so whatever reads the
// tokens when `dark` changes, as plot.ts's theme() does, reads the new
// ones. The hints are the root's `data-hints`, 'on' or 'off', which shows
// or hides everything marked `data-hint` (plot.css).

const KEY = "tl-prefs";

/** The themes, as [value, label], in the order apps show them: light, dark, the system's. */
export const THEMES = [
  ["light", "Light"],
  ["dark", "Dark"],
  ["system", "System"],
] as const;
export type Theme = (typeof THEMES)[number][0];

/** The widths a trace may be drawn at, in CSS px: from `min` to `max` in steps of `step`. */
export const TRACE_WIDTH = { min: 1, max: 3, step: 0.25 };

/** `px` as a trace width: within TRACE_WIDTH, on one of its steps. */
export function traceWidthOf(px: number) {
  const { min, max, step } = TRACE_WIDTH;
  return Math.min(
    max,
    Math.max(min, min + Math.round((px - min) / step) * step),
  );
}

export class Prefs {
  /** Whether key caps and shortcut text show in menus, tooltips and the page. */
  hints = $state(true);
  theme = $state<Theme>("system");
  /** The width the plots draw traces at, within TRACE_WIDTH. */
  traceWidth = $state(1.25);
  /** Whether the page shows dark: the theme's, or with System, the system's. */
  dark = $state(true);

  /** Where they are kept, as localStorage. */
  declare storage: Pick<Storage, "getItem" | "setItem"> | null | undefined;
  /** The system's dark MediaQueryList. */
  declare media:
    Pick<MediaQueryList, "matches" | "addEventListener"> | null | undefined;

  /** None of either keeps them for this page, dark. */
  constructor(
    storage?: Pick<Storage, "getItem" | "setItem"> | null,
    media?: Pick<MediaQueryList, "matches" | "addEventListener"> | null,
  ) {
    this.storage = storage;
    this.media = media;
    try {
      const kept: { hints?: unknown; theme?: unknown; traceWidth?: unknown } =
        JSON.parse(storage?.getItem(KEY) ?? "{}");
      if (typeof kept.hints === "boolean") this.hints = kept.hints;
      if (THEMES.some(([v]) => v === kept.theme))
        this.theme = kept.theme as Theme;
      if (typeof kept.traceWidth === "number" && isFinite(kept.traceWidth))
        this.traceWidth = traceWidthOf(kept.traceWidth);
    } catch {
      // Unreadable preferences start from the defaults.
    }
    media?.addEventListener("change", () => this.apply());
    this.apply();
  }

  setHints(on: boolean) {
    this.hints = on;
    this.save();
    this.apply();
  }

  setTraceWidth(px: number) {
    this.traceWidth = traceWidthOf(px);
    this.save();
  }

  setTheme(theme: Theme) {
    this.theme = theme;
    this.save();
    this.apply();
  }

  /** Shows the theme, the root's class first and then `dark`, and the hints, as the root's `data-hints`. */
  apply() {
    const dark =
      this.theme === "dark" ||
      (this.theme === "system" && (this.media?.matches ?? true));
    if (typeof document !== "undefined") {
      document.documentElement.classList.toggle("dark", dark);
      document.documentElement.dataset.hints = this.hints ? "on" : "off";
    }
    this.dark = dark;
  }

  save() {
    try {
      this.storage?.setItem(
        KEY,
        JSON.stringify({
          hints: this.hints,
          theme: this.theme,
          traceWidth: this.traceWidth,
        }),
      );
    } catch {
      // Storage full or blocked: the preferences last for this page.
    }
  }
}

export const prefs = new Prefs(
  typeof localStorage === "undefined" ? null : localStorage,
  typeof matchMedia === "undefined"
    ? null
    : matchMedia("(prefers-color-scheme: dark)"),
);
