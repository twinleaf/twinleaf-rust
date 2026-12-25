import { describe, expect, it } from "vitest";
import { Workspace } from "./workspace.svelte.ts";
import { emptyTab, makeTab, newPlot } from "./tabs.ts";
import { plotIds } from "./layout.ts";

function workspace() {
  const a = makeTab("A"),
    b = emptyTab("B");
  return new Workspace({ tabs: [a, b], activeId: a.id });
}

describe("the workspace", () => {
  it("always keeps a tab, and opens a neighbour when the open one closes", () => {
    const ws = workspace();
    const [a, b] = ws.tabs;
    ws.closeTab(a);
    expect(ws.activeId).toBe(b.id);
    ws.closeTab(ws.tabs[0]);
    expect(ws.tabs.length).toBe(1);
    expect(ws.layout).toBeNull();
  });

  it("names the signals the open tab shows as spectra", () => {
    const ws = workspace();
    expect(ws.spectrumKeys().sort()).toEqual([
      "aux.triangle",
      "sine.cosine",
      "sine.sine",
    ]);
    ws.addPlot(newPlot("spectrum", "overlay", ["x.y"]));
    expect(ws.spectrumKeys()).toContain("x.y");
  });
});

describe("what follows the open tab", () => {
  it("hears a change to one plot only where it reads that plot", async () => {
    const { flushSync } = await import("svelte");
    const { probe } = await import("./workspace.probe.svelte.js");
    const p = probe();
    p.change();
    flushSync();
    expect(p.runs).toEqual({ layout: 1, other: 1, changed: 2 });
    p.dispose();
  });

  it("keeps a plot moved to the tab it is in", () => {
    const t = makeTab("A");
    const ws = new Workspace({ tabs: [t], activeId: t.id });
    const [p] = plotIds(ws.layout);
    ws.movePlotToTab(p, t.id);
    expect(plotIds(ws.layout)).toContain(p);
    expect(ws.plots[p]).toBeTruthy();
  });
});
