// Mutation testing of the page's logic modules against the unit tests
// (`npm run test:mutate`). Stryker's Vitest runner has no browser mode, so
// the tests in tests/ take no part; vitest.mutate.config.js is the unit
// project alone. The report is written to reports/mutation/.
//
// The score is of logic, not wording: no string is mutated anywhere. A
// mutator is left out for a whole run, not for a file, so the two modules
// that are tables of words, keymap.ts and words.ts, are a run of their own
// (stryker.wording.config.mjs), which also leaves their arrays, objects
// and regexes as they are.

/** The modules that are tables of words, mutated by stryker.wording.config.mjs. */
export const WORDING = ['src/lib/keymap.ts', 'src/lib/words.ts'];

/** What both runs share. `name` is the report's file name in reports/mutation/. */
export const run = (name) => ({
  testRunner: 'vitest',
  vitest: { configFile: 'vitest.mutate.config.js' },
  reporters: ['clear-text', 'progress', 'html', 'json'],
  htmlReporter: { fileName: `reports/mutation/${name}.html` },
  jsonReporter: { fileName: `reports/mutation/${name}.json` },
  tempDirName: '.stryker-tmp',
  timeoutMS: 10000,
});

/** @type {import('@stryker-mutator/api/core').PartialStrykerOptions} */
export default {
  ...run('mutation'),
  mutate: [
    'src/lib/layout.ts',
    'src/lib/moves.ts',
    'src/lib/selection.svelte.ts',
    'src/lib/history.svelte.ts',
    'src/lib/viewhistory.svelte.ts',
    'src/lib/cursors.ts',
    'src/lib/writes.svelte.ts',
    'src/lib/editbar.ts',
    'src/lib/properties.ts',
    'src/lib/commands.ts',
    'src/lib/keyrouter.ts',
    'src/lib/menus.ts',
    'src/lib/tabs.ts',
    'src/lib/window.ts',
    'src/lib/units.ts',
    'src/lib/workspace.svelte.ts',
    'src/lib/copy.ts',
    'src/lib/exportfile.ts',
    'src/lib/focus.ts',
    'src/lib/colors.svelte.ts',
    'src/lib/docks.svelte.ts',
    'src/lib/favorites.svelte.ts',
    'src/lib/prefs.svelte.ts',
    'src/lib/drag.svelte.ts',
    'src/lib/session.svelte.ts',
  ],
  mutator: { excludedMutations: ['StringLiteral'] },
};
