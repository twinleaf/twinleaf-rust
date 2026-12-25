// What the tests of random steps share. Such a test takes steps on the page
// at random and holds the page to laws after each. It fails, too, when a
// step or a law never came up in any of its runs: what was never tried was
// never held.
import fc from "fast-check";
import { expect } from "vitest";

const text = (v: unknown) => JSON.stringify(v);

/** Holds that each of `all` is among `met`, but in a replay of one failure, which runs that case alone. */
export function allMet(all: readonly string[], met: ReadonlySet<string>) {
  const { path }: fc.Parameters<unknown> = fc.readConfigureGlobal();
  if (path === undefined)
    expect(
      all.filter((what) => !met.has(what)),
      "never came up",
    ).toEqual([]);
}

/** One step of a run on a world `W`. A failure prints its name and what was drawn for it. */
export interface Step<W, More extends unknown[] = []> {
  name: string;
  run(w: W, ...more: More): unknown;
  [fc.toStringMethod](): string;
}

/** The steps of a test on a world `W`, and its laws, each by a short name `L` with what it says. */
export function machine<W, L extends string, More extends unknown[] = []>(
  laws: Record<L, string>,
) {
  const met = new Set<string>(),
    kinds: {
      name: string;
      weight: number;
      arbitrary: fc.Arbitrary<Step<W, More>>;
    }[] = [];
  return {
    /** Holds law `l` to be so: `holds`, or null where it says nothing. A failure prints `of`. */
    law(l: L, holds: boolean | null, of?: unknown) {
      if (holds === null) return;
      met.add(laws[l]);
      if (!holds) expect.fail(`${laws[l]}: ${text(of)}`);
    },
    /**
     * Adds the step `name`, drawn `weight` times as often as one of weight
     * 1, which does `run` with what `drawn` draws. Returns what makes one,
     * for an example.
     */
    step<How>(
      name: string,
      weight: number,
      drawn: fc.Arbitrary<How>,
      run: (w: W, how: How, ...more: More) => unknown,
    ) {
      const make = (how: How): Step<W, More> => ({
        name,
        run: (w, ...more) => run(w, how, ...more),
        [fc.toStringMethod]: () => `${name} ${text(how)}`,
      });
      kinds.push({ name, weight, arbitrary: drawn.map(make) });
      return make;
    },
    /** Any one of the steps added. */
    any: () => fc.oneof(...kinds),
    /** Takes step `s`. */
    take(s: Step<W, More>, w: W, ...more: More) {
      met.add(s.name);
      return s.run(w, ...more);
    },
    /** Holds that every step and every law came up. */
    allMet: () =>
      allMet(
        [...kinds.map((k) => k.name), ...Object.values<string>(laws)],
        met,
      ),
  };
}

/** Every card of `deck` once, in any order, each with what `drawn` draws for what it leaves open. */
export const dealt = <Card extends object, Drawn extends object>(
  deck: readonly Card[],
  drawn: fc.Arbitrary<Drawn>,
) =>
  fc
    .tuple(
      fc.shuffledSubarray([...deck], { minLength: deck.length }),
      fc.array(drawn, { minLength: deck.length, maxLength: deck.length }),
    )
    .map(([cards, draws]) =>
      cards.map((card, i): Drawn & Card => ({ ...draws[i], ...card })),
    );
/** How `fc.assert` runs a deck: once, and a failure as it was dealt. */
export const AS_DEALT = { numRuns: 1, endOnFailure: true };

/** The laws of a test that deals a deck, by what each says: when it says something of what went on, and what holds then. */
export type Laws<Went> = Record<
  string,
  [when: (w: Went) => unknown, holds: (w: Went) => void]
>;
/** Holds what went on to `laws`, and at the end that each of them came up. */
export function judge<Went>(laws: Laws<Went>) {
  const met = new Set<string>();
  return {
    /** Holds `w` to every law. A failure prints `of`, the step taken. */
    hold(w: Went, of: unknown) {
      for (const [name, [when, holds]] of Object.entries(laws)) {
        if (!when(w)) continue;
        met.add(name);
        try {
          holds(w);
        } catch (e) {
          throw new Error(
            `${name}: ${text(of)}: ${e instanceof Error ? e.message : e}`,
            { cause: e },
          );
        }
      }
    },
    allMet: () => allMet(Object.keys(laws), met),
  };
}
