// What a device's row and the dialog make of an upgrade, what the dialog's
// choices install, and the Device a session keeps from the hub's `firmware`
// and `upgrade` messages. What each state of the catalog reads as is
// FirmwareDialog.test.ts's.
import { describe, expect, it } from "vitest";
import fc from "fast-check";
import {
  RUNNING,
  choiceOf,
  failureText,
  percent,
  rowState,
  stepsOf,
} from "./firmware.ts";
import { Session } from "./session.svelte.ts";
import { message } from "../../tests/fixtures/hub.js";

const INSTALLED = {
  name: "VMR",
  revision: "R4",
  date: "2026-01-10",
  build: "aaaaaa",
  serial: "0412",
  development: false,
};
const RELEASES = [
  {
    date: "2026-07-01",
    build: "5d1494",
    file: "VMR-R4-firmware-2026-07-01-5d1494.bin",
  },
  {
    date: "2026-01-10",
    build: "aaaaaa",
    file: "VMR-R4-firmware-2026-01-10-aaaaaa.bin",
  },
];
const checked = (status, releases = RELEASES) => ({
  state: "checked",
  status,
  releases,
});
const device = (catalog, upgrade = null) => ({
  route: "/",
  name: "VMR",
  serial: "0412",
  fw: { installed: INSTALLED, catalog },
  upgrade,
});
const upgrade = (state, more = {}) => ({
  state,
  source: "latest",
  target: "2026-07-01 5d1494",
  ...more,
});

describe("a device’s row", () => {
  it("says where an upgrade is in place of the catalog, a percent only while it uploads, and a failure until it is cleared", () => {
    for (const state of RUNNING) {
      const said = rowState(
        device(checked("update"), upgrade(state, { sent: 50, size: 200 })),
      );
      expect(said.kind).toBe("progress");
      expect(said.percent).toBe(state === "uploading" ? 25 : null);
    }
    expect(
      rowState(
        device(
          checked("update"),
          upgrade("failed", { step: "upload", error: "x" }),
        ),
      ),
    ).toEqual({ kind: "failed", text: "Upgrade failed" });
    expect(rowState(device(checked("current"), upgrade("done")))).toEqual({
      kind: "note",
      text: "Up to date",
    });
  });

  it("counts whole percent of the upload, never past 100", () => {
    fc.assert(
      fc.property(fc.nat(1 << 24), fc.nat(1 << 24), (sent, size) => {
        const p = percent({ sent, size });
        expect(Number.isInteger(p) && p >= 0 && p <= 100).toBe(true);
        if (size && sent < size) expect(p).toBeLessThan(100);
      }),
    );
  });
});

describe("an upgrade", () => {
  it("lists the tool’s steps, a file’s without the download: those before the one under way done, those after waiting", () => {
    const at = (u) => stepsOf(u).map((s) => `${s.name} ${s.at}`);
    expect(at(upgrade("queued"))).toEqual([
      "Download wait",
      "Upload wait",
      "Finalize wait",
      "Restart wait",
    ]);
    expect(at(upgrade("uploading", { sent: 28800, size: 412000 }))).toEqual([
      "Download done",
      "Upload now",
      "Finalize wait",
      "Restart wait",
    ]);
    expect(
      stepsOf(upgrade("uploading", { sent: 28800, size: 412000 }))[1].value,
    ).toBe("29 kB of 412 kB");
    expect(at(upgrade("restarting", { source: "file" }))).toEqual([
      "Upload done",
      "Finalize done",
      "Restart now",
    ]);
    expect(at(upgrade("done"))).toEqual([
      "Download done",
      "Upload done",
      "Finalize done",
      "Restart done",
    ]);
  });

  it("that failed names the step and the reason, and one refused before anything was sent names no step", () => {
    const failed = upgrade("failed", {
      step: "upload",
      error: "firmware chunk 3/9 failed",
    });
    expect(stepsOf(failed).map((s) => s.at)).toEqual([
      "done",
      "failed",
      "wait",
      "wait",
    ]);
    expect(failureText(failed)).toBe(
      "Upload failed: firmware chunk 3/9 failed",
    );
    const refused = upgrade("failed", {
      step: "check",
      error: "the device takes signed packages",
    });
    expect(stepsOf(refused).map((s) => s.at)).toEqual([
      "wait",
      "wait",
      "wait",
      "wait",
    ]);
    expect(failureText(refused)).toBe(
      "Nothing was sent to the device: the device takes signed packages",
    );
  });
});

describe("the dialog", () => {
  it("installs the newest release, another, the newest after it that the device does not run until one is picked, or a file of a byte to the bound", () => {
    const d = device(
      checked(
        "update",
        ["2026-07-01", "2026-01-10", "2025-12-02"].map((date, i) => ({
          date,
          build: `b${i}`,
          file: `${i}.bin`,
          installed: i === 1,
        })),
      ),
    );
    d.fw.imageLimit = 5e6;
    for (const [picked, target, refused = null] of [
      [{ source: "latest", release: "2.bin" }, "2026-07-01 b0"],
      [{ source: "release" }, "2025-12-02 b2"],
      [{ source: "release", release: "1.bin" }, "2026-01-10 b1"],
      [{ source: "file" }, null],
      [
        { source: "file", file: { name: "a.bin", size: 0 } },
        null,
        "a.bin is empty.",
      ],
      [{ source: "file", file: { name: "a.bin", size: 5e6 } }, "a.bin"],
      [
        { source: "file", file: { name: "a.bin", size: 6e6 } },
        null,
        "a.bin is 6.0 MB, more than the 5.0 MB an upgrade takes.",
      ],
    ])
      expect(choiceOf(d, picked)).toMatchObject({
        source: picked.source,
        target,
        refused,
      });
  });
});

describe("a session", () => {
  it("keeps each device’s firmware and upgrade as the hub last said, an idle upgrade as none", () => {
    const session = new Session("h");
    const {
      installed,
      catalog,
      image_limit: imageLimit,
    } = message("firmware-checked");
    session.text(message("routes"));
    session.text(message("firmware-checked"));
    session.text(message("upgrade-uploading", { sent: 5000 }));
    session.text(message("firmware-checked", { route: "/9" }));
    const d = session.devices.get("/");
    expect(d.fw).toEqual({ installed, catalog, imageLimit });
    expect(rowState(d)).toEqual({
      kind: "progress",
      text: "Upload",
      percent: 25,
    });
    session.text(message("upgrade-idle"));

    expect(d.upgrade).toBe(null);
    expect(session.devices.has("/9")).toBe(false);
  });
});
