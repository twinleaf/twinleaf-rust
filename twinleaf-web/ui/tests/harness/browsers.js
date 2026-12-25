// Vitest's Playwright provider with a browser for each of its workers.
import {
  playwright,
  PlaywrightBrowserProvider,
} from "@vitest/browser-playwright";

/**
 * Opens a browser for every worker, where the provider opens one that all
 * share: a browser draws all its pages in one process, which without a
 * graphics card keeps no more than two or three pages busy.
 */
class OwnBrowsers extends PlaywrightBrowserProvider {
  /** The browsers of the workers after the first, which has the provider's own. */
  others = [];
  shared = false;

  async openBrowser(options) {
    const browser = await super.openBrowser(options);
    if (!this.shared) {
      this.shared = true;
      return browser;
    }
    const { headless } = this.project.config.browser;
    const other = await browser
      .browserType()
      .launch({ ...this.options.launchOptions, headless });
    this.others.push(other);
    return other;
  }

  async close(options) {
    await super.close(options);
    await Promise.all(this.others.map((b) => b.close()));
  }
}

/** Playwright as Vitest's browser provider, each worker in a browser of its own; `options` as `playwright` takes them. */
export const ownBrowsers = (options) => ({
  ...playwright(options),
  providerFactory: (project) => new OwnBrowsers(project, options),
});
