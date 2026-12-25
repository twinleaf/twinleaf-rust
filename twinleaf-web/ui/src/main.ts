import { mount } from "svelte";
import App from "./App.svelte";
import { Hub } from "./lib/hub.svelte.ts";
import { Workspace } from "./lib/workspace.svelte.ts";
import { History } from "./lib/history.svelte.ts";
import { Views } from "./lib/views.ts";
import { PlotHost } from "./lib/plothost.ts";
import { Page } from "./lib/page.svelte.ts";
import { colors } from "./lib/colors.svelte.ts";
import { favorites } from "./lib/favorites.svelte.ts";
import { loadTabs } from "./lib/tabs.ts";
import "./app.css";
import "./plot.css";
import type { PlotView } from "./lib/plot.ts";

// The page's state, made here so a test can mount the page with its own:
// the hub, the tabs, their undo and redo, the set of PlotViews the frame
// loop draws, each plot's view, the plots' host, through which each plot
// reaches the rest (plothost.ts), and the Page, which App and its dialogs
// read from the context `page`.
const hub = new Hub();
const ws = new Workspace(loadTabs(localStorage));
const history = new History(ws, favorites);
const registry = new Set<PlotView>();
const views = new Views(hub);
const plots = new PlotHost({ hub, ws, history, views, registry, colors });
const page = new Page({ hub, ws, history, views, plots });

mount(App, {
  target: document.getElementById("app")!,
  context: new Map([["page", page]]),
});
