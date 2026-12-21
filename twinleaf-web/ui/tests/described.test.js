// The Properties panels of a device that states what its entries are, as
// the hub records the simulated board's table and settings: its groups
// head their rows as a tree, the shot group with its conflict text; a
// row names its entry within its group, with its range, what locks it,
// what it bounds or sets, whether it is read-only and its edges beside it;
// a cell shows a choice by name and a value with its unit, and a lock
// while its owner is on. The edit bar of a locked request says so and
// writes nothing; once unlocked it offers a slider stopped at its floor and
// cap entries' values. A choice writes the position of the name pressed,
// and a write the device marks to confirm asks first, from the edit bar,
// from Revert on the write's notice, which asks by the value it puts back,
// and from the command palette, which asks before a marked action runs
// too. Over two devices, the edit bar's field holds what is typed, whatever
// the slider's steps; a range whose floor is above its cap offers no
// slider; a fact the devices state differently offers no slider, choices
// or notes; and a device where the entry is locked is counted out and not
// written. Every control is pressed with the real mouse.
import { describe, expect, it } from 'vitest';
import { flushSync } from 'svelte';
import { change, message } from './fixtures/hub.js';
import { clickOn, focusPage, frames, mountPage, pressKey, typeInto, until, wait } from './harness/page.js';
import { KEY as DOCKS_KEY } from '../src/lib/docks.svelte.js';

const DOCKS = {
  left: [{ id: 'devices', open: true }, { id: 'settings', open: true }],
  right: [{ id: 'reports', open: true }],
  hidden: { left: false, right: false },
};
const CONFLICT = 'shot.rate does not divide the clock';

async function settle() {
  flushSync();
  await wait(10);
  await frames(2);
}
const panel = (title) => document.querySelector(`.dock-panel[aria-label="${title}"]`);
const rowOf = (title, label) => [...panel(title).querySelectorAll('tr[id^=prop-]')].find((tr) => tr.querySelector('.pname').firstChild.textContent.trim() === label);
const noteOf = (title, label) => rowOf(title, label).querySelector('.pnote')?.textContent ?? '';
const cellOf = (title, label) => rowOf(title, label).querySelector('td:last-child');
const bar = () => document.querySelector('.write-bar');
const button = (scope, text) => [...scope.querySelectorAll('button')].find((b) => b.textContent.trim() === text);
const question = () => document.querySelector('[role=alertdialog]');
const notice = () => [...document.querySelectorAll('[data-sonner-toast]')].find((t) => t.dataset.removed !== 'true' && t.querySelector('.write-notice'));
/** Opens the command palette with Ctrl+K and locks property `name` with Tab. */
async function lockInPalette(name) {
  await focusPage();
  await pressKey('Control+k');
  expect(await until(() => document.activeElement?.matches('[data-slot=command-input]'), 2000), 'the palette open').toBe(true);
  for (const ch of name) await pressKey(ch);
  await settle();
  await pressKey('Tab');
  await settle();
  expect(document.querySelector('.pal-chip')?.textContent.trim()).toBe(name);
}
/** Waits until no question is open, as one closing still covers the page. */
async function noQuestion() {
  expect(await until(() => !question(), 2000), 'the question closed').toBe(true);
}

describe('the Properties panels of a device that states its entries', () => {
  it('show its groups, notes, units, names and locks, and write by slider, by name and after asking', async () => {
    const page = await mountPage([[]], 'columns', 0, [], [], { saved: { [DOCKS_KEY]: DOCKS } });
    const hub = page.hub;
    let values = { ...message('settings').values, 'ramp.enable': true, 'ramp.level': 4, 'shot.conflict': CONFLICT };
    const announce = (patch) => {
      values = { ...values, ...patch };
      hub.text(change('settings', hub.seq + 1, { route: '/', values }));
    };
    try {
      hub.text(change('routes', hub.seq + 1, { mounts: null, routes: ['/'] }));
      hub.text(change('device', hub.seq + 1, { route: '/', name: 'test', serial: '/', firmware: '1', presence: 'alive' }));
      hub.text(change('table', hub.seq + 1, { ...message('table'), route: '/' }));
      announce({});
      await settle();

      const heads = [...panel('Settings').querySelectorAll('tr.device-group')].map((tr) => tr.dataset.group);
      expect(heads).toEqual(['load', 'ramp', 'shot', 'therm']);
      const shot = panel('Settings').querySelector('tr[data-group=shot]').textContent;
      expect(shot).toContain(`⚠ ${CONFLICT}`);
      expect(panel('Settings').querySelector('tr[data-group=ramp]').textContent).not.toContain('⚠');
      expect(rowOf('Settings', 'most'), 'a row names its entry within its group').toBeTruthy();
      expect(rowOf('Settings', 'dev.autostart'), 'an entry in no group keeps its name').toBeTruthy();
      expect(noteOf('Settings', 'ramp.level')).toBe('0 … 10 V · locked while ramp.enable is on');
      expect(noteOf('Settings', 'enable')).toBe('asks before turning on · → ramp.sweep');
      expect(noteOf('Settings', 'most')).toContain('caps ramp.level');
      expect(noteOf('Settings', 'least')).toContain('floors ramp.level');
      expect(noteOf('Settings', 'power')).toContain('sets load.current');
      expect(noteOf('Reports', 'second.start')).toBe('read-only · ← shot.rate, shot.first, shot.second, hidden');
      expect(cellOf('Settings', 'pace').textContent.trim()).toBe('slow');
      expect(cellOf('Settings', 'most').textContent.trim()).toBe('8 V');
      expect(cellOf('Settings', 'ramp.level').querySelector('.lock'), 'locked while its owner is on').toBeTruthy();
      expect(cellOf('Settings', 'most').querySelector('.lock')).toBe(null);

      await clickOn(cellOf('Settings', 'ramp.level'));
      await settle();
      expect(bar().textContent).toContain('Locked while ramp.enable is on');
      expect(bar().querySelectorAll('input, [role=slider]').length).toBe(0);

      announce({ 'ramp.enable': false });
      await settle();
      expect(cellOf('Settings', 'ramp.level').querySelector('.lock')).toBe(null);
      const slider = bar().querySelector('[role=slider]');
      expect([slider.getAttribute('aria-valuemin'), slider.getAttribute('aria-valuemax'), slider.getAttribute('aria-valuenow')]).toEqual(['2', '8', '4']);
      expect(bar().textContent).toContain('2 … 8 V');
      announce({ 'ramp.most': 6 });
      await settle();
      expect(bar().querySelector('[role=slider]').getAttribute('aria-valuemax'), 'the slider follows its cap').toBe('6');

      hub.calls = [];
      await clickOn(cellOf('Settings', 'pace'));
      await settle();
      expect(button(bar(), 'slow').getAttribute('aria-pressed')).toBe('true');
      await clickOn(button(bar(), 'fast'));
      await settle();
      expect(hub.calls).toEqual([{ name: 'ramp.pace', value: '2', routes: ['/'] }]);

      hub.calls = [];
      await clickOn(cellOf('Settings', 'enable'));
      await settle();
      await clickOn(button(bar(), 'Off'));
      await settle();
      expect(document.querySelector('[role=alertdialog]'), 'turning off is not marked').toBe(null);
      expect(hub.calls.map((c) => c.value)).toEqual(['false']);
      hub.calls = [];
      await clickOn(button(bar(), 'On'));
      await settle();
      const asked = document.querySelector('[role=alertdialog]');
      expect(asked.textContent).toContain('Turn on ramp.enable?');
      expect(hub.calls, 'nothing is written before the yes').toEqual([]);
      await clickOn(button(asked, 'Turn on'));
      await settle();
      expect(hub.calls).toEqual([{ name: 'ramp.enable', value: 'true', routes: ['/'] }]);
      await noQuestion();

      // Revert of turning it off turns it back on, which asks as turning it on does.
      await clickOn(button(bar(), 'Off'));
      await settle();
      expect(question()).toBe(null);
      hub.calls = [];
      await clickOn(button(notice(), 'Revert'));
      await settle();
      expect(question()?.textContent ?? 'no question').toContain('Turn on ramp.enable?');
      expect(hub.calls, 'nothing put back before the yes').toEqual([]);
      await clickOn(button(question(), 'Turn on'));
      await settle();
      expect(hub.calls).toEqual([{ name: 'ramp.enable', value: 'true', routes: ['/'] }]);
      await noQuestion();

      // The palette asks as the panel does, before a write and before a run.
      hub.calls = [];
      await lockInPalette('ramp.enable');
      await clickOn(document.querySelector('[data-pick=true]'));
      await settle();
      expect(question()?.textContent ?? 'no question').toContain('Turn on ramp.enable?');
      expect(hub.calls).toEqual([]);
      await clickOn(button(question(), 'Turn on'));
      await settle();
      expect(hub.calls).toEqual([{ name: 'ramp.enable', value: 'true', routes: ['/'] }]);
      await noQuestion();
      hub.calls = [];
      await lockInPalette('dev.reboot');
      await pressKey('Enter');
      await settle();
      expect(question()?.textContent ?? 'no question').toContain('Run dev.reboot?');
      await clickOn(button(question(), 'Cancel'));
      await settle();
      await noQuestion();
      expect(hub.calls, 'nothing run on a no').toEqual([]);
    } finally {
      page.dispose();
    }
  });
});

describe('the edit bar over two devices that state their entries', () => {
  it('keeps what is typed, offers no slider or control it cannot hold for both, and counts a locked device out', async () => {
    const page = await mountPage([[]], 'columns', 0, [], [], { saved: { [DOCKS_KEY]: DOCKS } });
    const hub = page.hub, routes = ['/0', '/1'];
    const values = Object.fromEntries(routes.map((route) => [route, message('settings').values]));
    const announce = (route, patch) => {
      values[route] = { ...values[route], ...patch };
      hub.text(change('settings', hub.seq + 1, { route, values: values[route] }));
    };
    const table = (route, rpcs) => hub.text(change('table', hub.seq + 1, { ...message('table'), route, rpcs }));
    const field = () => bar().querySelector('input');
    const slider = () => bar().querySelector('.wslider');
    try {
      hub.text(change('routes', hub.seq + 1, { mounts: null, routes }));
      for (const route of routes) {
        hub.text(change('device', hub.seq + 1, { route, name: 'test', serial: route, firmware: '1', presence: 'alive' }));
        table(route, message('table').rpcs);
        announce(route, {});
      }
      await settle();

      // The field holds what is typed; the thumb shows it, or hides for no number.
      await clickOn(cellOf('Settings', 'resistance'));
      await settle();
      expect(field().value, 'opening the bar of a value off the slider’s steps').toBe('20');
      // 350 lies between two of resistance's steps, where the slider's own rounding moves its thumb.
      for (const text of ['50', '350', '.', '1e', '']) {
        await typeInto(field(), text);
        await settle();
        expect(field().value).toBe(text);
        if (text === '50') expect(slider().querySelector('[role=slider]').getAttribute('aria-valuenow'), 'the thumb at the nearest step').toBe('50.95');
        expect(slider().hasAttribute('data-unset'), `the thumb for "${text}"`).toBe(['.', '1e', ''].includes(text));
      }
      await typeInto(field(), '50');
      await settle();
      hub.calls = [];
      await pressKey('Enter');
      await settle();
      expect(hub.calls).toEqual([{ name: 'load.resistance', value: '50', routes }]);
      await clickOn(cellOf('Settings', 'ramp.level'));
      await settle();
      await typeInto(field(), '4.5');
      await settle();
      expect(field().value, 'an int’s slider leaves a fraction typed').toBe('4.5');

      // A floor above the cap leaves one value, so no slider and no range.
      for (const route of routes) announce(route, { 'ramp.least': 9, 'ramp.most': 3 });
      await settle();
      expect(slider()).toBe(null);
      expect([...bar().querySelectorAll('.reach')].map((r) => r.textContent).filter((t) => t.includes('…')), 'no range shown').toEqual([]);
      for (const route of routes) announce(route, { 'ramp.least': 2, 'ramp.most': 8 });

      // A device where the entry is locked is counted out and not written.
      announce('/0', { 'ramp.enable': true });
      await settle();
      expect(bar().textContent).toContain('Write to 1 device');
      expect(bar().textContent).toContain('1 locked');
      await typeInto(field(), '5');
      hub.calls = [];
      await pressKey('Enter');
      await settle();
      expect(hub.calls).toEqual([{ name: 'ramp.level', value: '5', routes: ['/1'] }]);
      announce('/0', { 'ramp.enable': false });

      // Facts one device states otherwise offer no slider, choices or notes.
      table('/1', message('table').rpcs.map((r) => (r.name === 'ramp.level' ? { ...r, max: '8' } : r.name === 'ramp.pace' ? { ...r, choices: ['off', 'on', 'both'] } : r)));
      await settle();
      expect(noteOf('Settings', 'ramp.level')).toBe('');
      expect(rowOf('Settings', 'ramp.level').querySelector('.mark.warn'), 'marked as stated differently').toBeTruthy();
      await clickOn(cellOf('Settings', 'ramp.level'));
      await settle();
      expect(slider()).toBe(null);
      await clickOn(cellOf('Settings', 'pace'));
      await settle();
      expect(button(bar(), 'slow') ?? button(bar(), 'off') ?? null, 'no choices').toBe(null);
      expect(field()).toBeTruthy();
    } finally {
      page.dispose();
    }
  });
});
