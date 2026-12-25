// A device's row in the Devices panel and the upgrade dialog it opens, over
// a hub that takes their asks and runs an upgrade as the hub does
// (tests/harness/firmware.js). An upgrade's steps and what the choices make
// are firmware.test.js's.
import { afterEach, describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import {
  installed,
  release,
  serveFirmware,
} from "../../tests/harness/firmware.js";
import { message } from "../../tests/fixtures/hub.js";
import { ask } from "../../tests/fixtures/page.js";
import { alone, gone, press, settle, text } from "./alone.ts";
import Devices from "./Devices.svelte";
import FirmwareDialog from "./FirmwareDialog.svelte";
import {
  choiceOf,
  deviceText,
  failureText,
  hasUpdate,
  percent,
  rowState,
  running,
  stepsOf,
  versionShort,
  versionText,
} from "./firmware.ts";
import { toast } from "./toast.svelte.ts";
import type { Picked } from "./firmware.ts";
import type { Device } from "./session.svelte.ts";

const VMR = [
  release("VMR", "R4", "2026-07-01", "5d1494"),
  release("VMR", "R4", "2026-03-17", "0c22e1"),
  release("VMR", "R4", "2026-01-10", "aaaaaa"),
];
/** A device of each standing: two a newer release is published for, one up to date, whose metadata gives an empty serial, one nothing is published for, one of a development build, and one that says no version. */
const DEVICES = [
  {
    route: "/0",
    name: "VMR",
    serial: "0412",
    installed: {
      ...installed("VMR", "R4", "2026-01-10", "aaaaaa"),
      serial: "0412",
    },
    releases: VMR,
  },
  {
    route: "/1",
    name: "OMG",
    serial: "0077",
    installed: {
      ...installed("OMG", "R2", "2026-02-11", "31c0de"),
      serial: "0077",
    },
    releases: [release("OMG", "R2", "2026-05-02", "77b0c3")],
  },
  {
    route: "/2",
    name: "VMR",
    serial: "",
    installed: {
      ...installed("VMR", "R4", "2026-07-01", "5d1494"),
      serial: "0555",
    },
    releases: VMR,
  },
  {
    route: "/3",
    name: "SYNC",
    serial: "0003",
    installed: {
      ...installed("SYNC", "R1", "2025-11-20", "19ae42"),
      serial: "0003",
    },
  },
  {
    route: "/4",
    name: "tio-test",
    serial: "0001",
    installed: installed("tio-test", "R1", "2026-06-08", "000001-DEV"),
  },
  {
    route: "/5",
    name: "VMR",
    serial: "0413",
    installed: { ...installed("VMR", "R4", null, null) },
    releases: VMR,
  },
];
const WARNING =
  "Streaming from the device stops during the upgrade, and it restarts afterwards. Keep it powered and connected.";
const LIMIT: number = message("firmware-unchecked").image_limit;

const all = (selector: string, within: ParentNode = document) => [
  ...within.querySelectorAll<HTMLButtonElement>(selector),
];
const row = (route: string) =>
  all(".device").find((r) => text(r.querySelector(".route")) === route)!;
/** What a device's row says of its firmware. */
const said = (route: string) =>
  all(".firmware > *", row(route)).map(text).join(" | ");
const dialog = () =>
  document.querySelector<HTMLElement>(".firmware-dialog[data-state=open]");
const inside = (selector: string) => all(selector, dialog()!);
/** Buttons by their words, one that cannot be pressed in brackets. */
const named = (buttons: HTMLButtonElement[]) =>
  buttons.map((b) => (b.disabled ? `(${text(b)})` : text(b)));
const footer = () => inside("[data-slot=dialog-footer] button");
const sources = () => inside("[aria-label=Source] button");
const picked = () =>
  text(sources().find((b) => b.getAttribute("aria-pressed") === "true"));
const notes = () => inside(".export-note").map(text);
const button = (name: string) =>
  all("button").find(
    (b) => text(b) === name || b.getAttribute("aria-label") === name,
  )!;

afterEach(() => {
  gone();
  return vi.restoreAllMocks();
});
function open() {
  const made = alone(),
    { hub, page, time } = made,
    fw = serveFirmware(hub, DEVICES);
  made.show(Devices, { session: hub.session, unchecked: page.unchecked });
  made.show(FirmwareDialog, {
    get what() {
      return page.upgrading;
    },
    set what(to) {
      page.upgrading = to;
    },
  });
  return Object.assign(made, {
    fw,
    async press(el: Element) {
      press(el);
      await settle();
    },
    async wait(ms: number) {
      time.advance(ms);
      await settle();
    },
    /** Opens the dialog of the device at `route`, by what its row offers or else by the row's menu. */
    async open(route: string) {
      const offer = row(route).querySelector(".offer");
      if (!offer) {
        press(row(route), { button: 2 });
        row(route).dispatchEvent(
          new MouseEvent("contextmenu", { bubbles: true, cancelable: true }),
        );
        await settle();
      }
      await this.press(
        offer ??
          document.querySelector(
            "[role=menu][data-state=open] [data-command=upgradeFirmware]",
          )!,
      );
    },
    /** Picks a file of `size` bytes, as the browser's window gives it, and returns it. */
    async choose(name: string, size: number) {
      const file = Object.defineProperties(new File([], name), {
        size: { value: size },
        arrayBuffer: { value: async () => new ArrayBuffer(size) },
      });
      const input = inside("input[type=file]")[0];
      Object.defineProperty(input, "files", {
        value: [file],
        configurable: true,
      });
      input.dispatchEvent(new Event("change", { bubbles: true }));
      await settle();
      return file;
    },
  });
}

describe("a device’s firmware", () => {
  it("reads in its row once the catalog was asked, and in the dialog, which starts on what the catalog has for it", async () => {
    const w = open(),
      rows = () => DEVICES.map((d) => said(d.route));
    expect(rows()).toEqual([
      "2026-01-10",
      "2026-02-11",
      "2026-07-01",
      "2025-11-20",
      "2026-06-08",
      "unknown",
    ]);
    expect(w.fw.posted, "the catalog is not asked until a person asks").toEqual(
      [],
    );
    await w.press(button("Check for firmware updates"));
    expect(said("/0")).toBe("2026-01-10 | Checking…");
    await w.wait(w.fw.latency);
    expect(rows()).toEqual([
      "2026-01-10 | 2026-07-01 available",
      "2026-02-11 | 2026-05-02 available",
      "2026-07-01 | Up to date",
      "2025-11-20 | None published",
      "2026-06-08 | Development build",
      "unknown | 2026-07-01 published",
    ]);
    expect(
      DEVICES.filter((d) => row(d.route).querySelector(".offer")).map(
        (d) => d.route,
      ),
      "a release to install is a button",
    ).toEqual(["/0", "/1", "/5"]);
    expect([
      row("/0").querySelector<HTMLElement>(".version")!.title,
      row("/2").title,
    ]).toEqual(["Runs firmware 2026-01-10 aaaaaa", "0555 fw"]);
    for (const [
      route,
      device,
      hardware,
      runs,
      ofSources,
      on,
      version,
      button,
      note,
    ] of [
      [
        "/0",
        "VMR 0412",
        "VMR R4",
        "2026-01-10 aaaaaa",
        ["Latest", "Another", "File"],
        "Latest",
        "2026-07-01 5d1494",
        "Upgrade to 2026-07-01 5d1494",
        [],
      ],
      [
        "/2",
        "VMR 0555",
        "VMR R4",
        "2026-07-01 5d1494",
        ["Latest", "Another", "File"],
        "Another",
        "2026-03-17 0c22e1",
        "Upgrade to 2026-03-17 0c22e1",
        [],
      ],
      [
        "/3",
        "SYNC 0003",
        "SYNC R1",
        "2025-11-20 19ae42",
        ["(Latest)", "(Another)", "File"],
        "File",
        "",
        "(Upgrade)",
        ["No firmware is published for SYNC R1."],
      ],
      [
        "/4",
        "tio-test 0001",
        "tio-test R1",
        "2026-06-08 000001-DEV",
        ["(Latest)", "(Another)", "File"],
        "File",
        "",
        "(Upgrade)",
        [
          "This device runs a development build, which no published release replaces. A file can still be installed.",
        ],
      ],
      [
        "/5",
        "VMR 0413",
        "VMR R4",
        "unknown",
        ["Latest", "Another", "File"],
        "Latest",
        "2026-07-01 5d1494",
        "Upgrade to 2026-07-01 5d1494",
        [
          "The installed build has no date, so whether the newest release is newer is not known.",
        ],
      ],
    ] as const) {
      await w.open(route);
      expect(
        text(dialog()!.querySelector("[data-slot=dialog-description]")),
      ).toBe(device);
      expect(inside(".facts > span").map(text)).toEqual([
        "Route",
        route,
        "Serial",
        device.split(" ")[1],
        "Hardware",
        hardware,
        "Installed",
        runs,
      ]);
      expect([
        named(sources()),
        picked(),
        text(inside("[data-version], [aria-label=Version]")[0]),
        named(footer()),
        notes(),
      ]).toEqual([
        ofSources,
        on,
        version,
        ["Cancel", button],
        [...note, WARNING],
      ]);
      await w.press(footer()[0]);
      expect(dialog()).toBe(null);
    }
    expect(w.fw.posted, "the catalog was asked once").toEqual([ask("check")]);
  });

  it("is said of nothing while the catalog is not reached, which opening the dialog asks again, and a file is still taken", async () => {
    const w = open(),
      error = vi.spyOn(toast, "error");
    w.fw.reachable = false;
    await w.open("/0");
    expect(notes()).toEqual([
      "Asking the catalog of published firmware…",
      WARNING,
    ]);
    await w.wait(w.fw.latency);
    expect([said("/0"), picked(), named(sources()), notes()[0]]).toEqual([
      "2026-01-10",
      "File",
      ["(Latest)", "(Another)", "File"],
      "The catalog could not be reached. A file from this computer can still be installed.",
    ]);
    await w.press(footer()[0]);
    await w.open("/0");
    expect(w.fw.posted).toEqual([ask("check"), ask("check")]);
    expect(error, "no error is raised of it").not.toHaveBeenCalled();
    // What the hub refuses is a notice, and so is a press with no hub to ask.
    const refused = message("refused", { route: "/0" });
    w.hub.text(refused);
    w.hub.post = () => false;
    await w.choose("a.bin", 9);
    await w.press(footer()[1]);
    expect(error.mock.calls).toEqual([
      [`The hub refused: ${refused.error}`],
      ["Not connected to the hub"],
    ]);
  });

  it("is replaced by the release picked, the installed one marked, or by a file, whole and in frames, one empty or over the bound refused", async () => {
    const w = open();
    await w.press(button("Check for firmware updates"));
    await w.wait(w.fw.latency);
    await w.open("/0");
    await w.press(sources()[1]);
    await w.press(inside("[aria-label=Version]")[0]);
    expect(all("[role=option]").map(text)).toEqual([
      "2026-07-01 5d1494",
      "2026-03-17 0c22e1",
      "2026-01-10 aaaaaa (installed)",
    ]);
    await w.press(all("[role=option]")[2]);
    expect(text(inside("[aria-label=Version]")[0])).toBe(
      "2026-01-10 aaaaaa (installed)",
    );
    await w.press(footer()[1]);
    await w.press(footer()[1]);
    await w.open("/3");
    for (const [name, size, why] of [
      ["empty.bin", 0, "empty.bin is empty."],
      [
        "huge.bin",
        LIMIT + 1,
        "huge.bin is 16.8 MB, more than the 16.8 MB an upgrade takes.",
      ],
    ] as const) {
      await w.choose(name, size);
      expect([notes()[1], named(footer())]).toEqual([
        why,
        ["Cancel", "(Upgrade)"],
      ]);
    }
    await w.choose("sync.bin", 150_000);
    expect([text(inside(".file")[0]), text(inside(".set-value")[0])]).toEqual([
      "sync.bin",
      "150 kB",
    ]);
    await w.press(footer()[1]);
    expect(w.fw.posted.slice(1)).toEqual([
      ask("upgrade-release", {
        route: "/0",
        source: { kind: "release", file: VMR[2].file },
      }),
      ask("upgrade-file", {
        route: "/3",
        source: { kind: "file", name: "sync.bin", size: 150_000 },
      }),
      { bytes: 65_536 },
      { bytes: 65_536 },
      { bytes: 18_928 },
    ]);
  });
});

describe("an upgrade", () => {
  /** What the dialog says under the steps of `d`'s upgrade, and its buttons. */
  function ends(d: Device): [string, string[]] {
    const u = d.upgrade!,
      on = `Installing ${u.target}. ${WARNING}`;
    if (u.state === "queued")
      return [
        "Waiting for another device's upgrade: the hub upgrades one at a time.",
        ["Cancel upgrade", "Close"],
      ];
    if (u.state === "done")
      return [
        `${deviceText(d)} now reports ${versionText(d.fw!.installed!)}.`,
        ["Close"],
      ];
    if (u.state === "failed")
      return [
        failureText(u),
        ["Close", u.step === "check" ? "Choose another" : "Retry"],
      ];
    return [
      on,
      [
        u.state === "downloading" ? "Cancel upgrade" : "(Cancel upgrade)",
        "Close",
      ],
    ];
  }
  const SOURCES: Record<string, Picked["source"]> = {
    Latest: "latest",
    Another: "release",
    File: "file",
  };
  /** A press on the dialog's button of that name, a wait, a file picked, the next upgrades failing at a step, the catalog reached or not, or a dialog opened. */
  type Act = {
    press?: string;
    wait?: number;
    file?: number;
    fail?: string;
    reachable?: boolean;
    open?: number;
  };
  const act: fc.Arbitrary<Act> = fc.oneof(
    {
      weight: 4,
      arbitrary: fc.record({
        press: fc.constantFrom(
          "Latest",
          "Another",
          "File",
          "Upgrade",
          "Upgrade",
          "Cancel upgrade",
          "Retry",
          "Choose another",
          "Cancel",
          "Close",
          "Escape",
        ),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({ wait: fc.constantFrom(60, 450, 1700, 9000) }),
    },
    { weight: 2, arbitrary: fc.record({ open: fc.nat(2) }) },
    fc.record({ file: fc.constantFrom(0, 4000, LIMIT + 1) }),
    fc.record({
      fail: fc.constantFrom("check", "download", "upload", "finalize"),
    }),
    fc.record({ reachable: fc.boolean() }),
  );
  /** An upgrade failing at each step and run again, then one closed and opened again while another waits for it. */
  const EVERY: Act[] = [
    { open: 0 },
    { wait: 60 },
    { fail: "download" },
    { press: "Upgrade" },
    { wait: 9000 },
    ...["upload", "finalize", "check"].flatMap((fail) => [
      { fail },
      { press: "Retry" },
      { wait: 9000 },
    ]),
    { press: "Choose another" },
    { press: "Upgrade" },
    { press: "Close" },
    { open: 1 },
    { press: "Upgrade" },
    { press: "Escape" },
    { open: 0 },
    { wait: 700 },
    { wait: 850 },
    { wait: 500 },
    { wait: 600 },
    { press: "Close" },
  ];

  it("shows the same in its row and in the dialog, asks the hub for what the button pressed says and no more, and is stopped by no closing, whatever is pressed and however long it takes", async () => {
    const seen = new Set<string>();
    await fc.assert(
      fc.asyncProperty(
        fc.array(act, { minLength: 10, maxLength: 40, size: "max" }),
        async (acts) => {
          const w = open(),
            refused = vi.spyOn(toast, "error"),
            devices = [...w.hub.session.devices.values()].slice(0, 3);
          /** The device whose dialog is open, and what was picked in it. */
          let d: Device | null = null,
            picks: Picked = {};
          for (const {
            press: name,
            wait,
            file,
            fail,
            reachable,
            open: to,
          } of acts) {
            const from = w.fw.posted.length,
              route = d?.route,
              c = choiceOf(d, picks),
              wants: unknown[] = [];
            if (wait !== undefined) await w.wait(wait);
            else if (reachable !== undefined) w.fw.reachable = reachable;
            else if (fail)
              devices.forEach((of) =>
                Object.assign(w.fw.failing, {
                  [of.route]: { step: fail, error: "timed out" },
                }),
              );
            else if (to !== undefined && !d) {
              d = devices[to];
              picks = {};
              if (["unchecked", "unreachable"].includes(d.fw!.catalog.state))
                wants.push(ask("check"));
              await w.open(d.route);
            } else if (
              file !== undefined &&
              d &&
              !d.upgrade &&
              c.source === "file"
            )
              picks = { ...picks, file: await w.choose("a.bin", file) };
            else if (name && d) {
              const button =
                name === "Escape"
                  ? null
                  : [...sources(), ...footer()].find(
                      (b) =>
                        !b.disabled &&
                        (name === "Upgrade"
                          ? /^Upgrade to/
                          : new RegExp(`^${name}$`)
                        ).test(text(b)),
                    );
              if (button === undefined) continue;
              if (SOURCES[name]) picks = { ...picks, source: SOURCES[name] };
              else if (name === "Upgrade")
                wants.push(
                  ...(c.source === "latest"
                    ? [ask("upgrade-latest", { route })]
                    : c.source === "release"
                      ? [
                          ask("upgrade-release", {
                            route,
                            source: { kind: "release", file: c.release!.file },
                          }),
                        ]
                      : [
                          ask("upgrade-file", {
                            route,
                            source: { kind: "file", name: "a.bin", size: 4000 },
                          }),
                          { bytes: 4000 },
                        ]),
                );
              else if (name === "Retry") wants.push(ask("retry", { route }));
              // Closing clears an upgrade that is done, and asks nothing of any other.
              else if (
                name === "Cancel upgrade" ||
                name === "Choose another" ||
                d.upgrade?.state === "done"
              )
                wants.push(ask("cancel", { route }));
              if (["Cancel", "Close", "Escape"].includes(name)) d = null;
              if (button) await w.press(button);
              else {
                dialog()!.dispatchEvent(
                  new KeyboardEvent("keydown", {
                    key: "Escape",
                    bubbles: true,
                  }),
                );
                await settle();
              }
            }
            expect(
              w.fw.posted.slice(from),
              JSON.stringify({ name, to }),
            ).toEqual(wants);
            const updates = devices.filter(hasUpdate).length;
            expect(all("[data-command=upgradeAll]").map(text)).toEqual(
              updates > 1 ? [`Upgrade all (${updates})`] : [],
            );
            for (const of of devices) {
              const state = rowState(of),
                offer = row(of.route).querySelector(".offer");
              expect(said(of.route)).toBe(
                [
                  ...(running(of.upgrade)
                    ? []
                    : [versionShort(of.fw!.installed!)]),
                  ...(state
                    ? [
                        `${state.text}${state.kind === "progress" && state.percent !== null ? `${state.percent}%` : ""}`,
                      ]
                    : []),
                ].join(" | "),
              );
              expect(offer?.classList[1]).toBe(
                state?.kind === "note" ? undefined : state?.kind,
              );
            }
            expect(!!dialog(), JSON.stringify({ name, to })).toBe(!!d);
            if (!d) continue;
            const u = d.upgrade,
              now = choiceOf(d, picks);
            expect(text(inside("[data-installed]")[0])).toBe(
              versionText(d.fw!.installed!),
            );
            expect(
              inside(".fw-step").map((s) => `${text(s)} ${s.dataset.at}`),
            ).toEqual(
              u
                ? stepsOf(u).map(
                    (s) => `${s.name} ${s.value && `${s.value} `}${s.at}`,
                  )
                : [],
            );
            expect(
              inside("[role=progressbar]").map((b) =>
                b.getAttribute("aria-valuenow"),
              ),
            ).toEqual(u?.state === "uploading" ? [`${percent(u)}`] : []);
            if (u)
              expect([notes(), named(footer())]).toEqual([
                [ends(d)[0]],
                ends(d)[1],
              ]);
            else
              expect([picked(), named(footer())]).toEqual([
                Object.keys(SOURCES).find(
                  (name) => SOURCES[name] === now.source,
                ),
                [
                  "Cancel",
                  now.target ? `Upgrade to ${now.target}` : "(Upgrade)",
                ],
              ]);
            seen.add(u ? `${u.state} ${u.step ?? ""}`.trim() : "choices");
          }
          expect(
            refused,
            "nothing asked for is refused",
          ).not.toHaveBeenCalled();
        },
      ),
      {
        examples: [[EVERY]],
        numRuns: Math.ceil(fc.readConfigureGlobal().numRuns! / 10),
      },
    );
    expect([...seen].sort()).toEqual([
      "choices",
      "done",
      "downloading",
      "failed check",
      "failed download",
      "failed finalize",
      "failed upload",
      "finalizing",
      "queued",
      "restarting",
      "uploading",
    ]);
  });

  it("of all runs on each device with a newer release, one at a time", async () => {
    const w = open(),
      rows = () =>
        all(".fw-all .row", dialog()!).map((r) =>
          [...r.children].map(text).join(" | "),
        );
    expect(button("Upgrade all (2)"), "not before the catalog was asked").toBe(
      undefined,
    );
    await w.press(button("Check for firmware updates"));
    await w.wait(w.fw.latency);
    await w.press(button("Upgrade all (2)"));
    expect(rows()).toEqual([
      "/0 | VMR | 2026-01-10 aaaaaa | 2026-07-01 available",
      "/1 | OMG | 2026-02-11 31c0de | 2026-05-02 available",
    ]);
    expect(named(footer())).toEqual(["Cancel", "Upgrade 2 devices"]);
    await w.press(footer()[1]);
    expect(w.fw.posted.slice(1)).toEqual(
      ["/0", "/1"].map((route) => ask("upgrade-latest", { route })),
    );
    await w.wait(w.fw.times.download + w.fw.times.chunk * 3);
    expect(rows()).toEqual([
      "/0 | VMR | 2026-01-10 aaaaaa | Upload30%",
      "/1 | OMG | 2026-02-11 31c0de | Waiting",
    ]);
    expect(
      [
        said("/1"),
        button("Upgrade all (2)"),
        text(inside(".foot")[0]),
        named(footer()),
      ],
      "none is left to offer",
    ).toEqual(["Waiting", undefined, "Closing stops nothing.", ["Close"]]);
    await w.wait(10_000);
    expect(rows()).toEqual([
      "/0 | VMR | 2026-07-01 5d1494 | Done",
      "/1 | OMG | 2026-05-02 77b0c3 | Done",
    ]);
    w.hub.text(message("upgrade-done-no-build", { route: "/1" }));
    await settle();
    expect(rows()[1], "one not seen back is not said to be done").toBe(
      "/1 | OMG | 2026-05-02 77b0c3 | Sent",
    );
    await w.press(footer()[0]);
    expect(w.fw.posted.slice(3), "closing clears those done").toEqual(
      ["/0", "/1"].map((route) => ask("cancel", { route })),
    );
    expect([said("/0"), said("/1")]).toEqual([
      "2026-07-01 | Up to date",
      "2026-05-02 | Up to date",
    ]);
  });
});
