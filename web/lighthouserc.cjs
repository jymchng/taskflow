/**
 * Lighthouse CI budget for the dashboard route.
 *
 * Runs against the production build served by `vite preview` (the same output
 * as `npm run build`). The byte-level JS budget lives in bundle-budget.json and
 * is enforced by scripts/bundle-budget.mjs; this config guards runtime metrics
 * and the overall performance score.
 *
 * Desktop emulation: the console is a desktop admin tool, so a desktop profile
 * is the honest budget (no 4x mobile CPU throttle on top of an already shared
 * CI runner).
 *
 * Thresholds can be overridden for local runs on a loaded machine, e.g.
 *   LHCI_PERF_MIN=0.5 LHCI_TBT_MAX=6000 npm run lighthouse
 * CI uses the defaults below.
 */
const num = (value, fallback) => (value === undefined ? fallback : Number(value));

module.exports = {
  ci: {
    collect: {
      startServerCommand: "npm run preview -- --port 4173 --strictPort",
      // Vite colours its banner, so match the uncoloured part of the URL line.
      startServerReadyPattern: "http://localhost",
      startServerReadyTimeout: 30000,
      url: ["http://localhost:4173/"],
      numberOfRuns: 1,
      settings: {
        chromeFlags: "--no-sandbox --headless=new",
        formFactor: "desktop",
        screenEmulation: {
          mobile: false,
          width: 1350,
          height: 940,
          deviceScaleFactor: 1,
          disabled: false,
        },
        throttling: {
          rttMs: 40,
          throughputKbps: 10 * 1024,
          cpuSlowdownMultiplier: 1,
        },
        skipAudits: ["canonical", "is-on-https"],
      },
    },
    assert: {
      assertions: {
        "categories:performance": [
          "error",
          { minScore: num(process.env.LHCI_PERF_MIN, 0.7) },
        ],
        "first-contentful-paint": [
          "error",
          { maxNumericValue: num(process.env.LHCI_FCP_MAX, 2000) },
        ],
        "largest-contentful-paint": [
          "error",
          { maxNumericValue: num(process.env.LHCI_LCP_MAX, 3000) },
        ],
        "total-blocking-time": [
          "error",
          { maxNumericValue: num(process.env.LHCI_TBT_MAX, 1500) },
        ],
        "cumulative-layout-shift": ["error", { maxNumericValue: 0.1 }],
        "total-byte-weight": ["error", { maxNumericValue: 409600 }],
        "unused-javascript": ["warn", { maxNumericValue: 102400 }],
      },
    },
    upload: {
      target: "filesystem",
      outputDir: "dist/lighthouse",
    },
  },
};
