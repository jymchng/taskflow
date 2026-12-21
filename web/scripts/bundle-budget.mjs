#!/usr/bin/env node
/**
 * Bundle-size budget for the web console.
 *
 * Reads the production build in dist/ (Vite manifest + emitted assets) and
 * fails when the dashboard's initial payload or the total JS payload exceeds
 * the budgets in web/bundle-budget.json. Run after `npm run build`.
 *
 * "Initial" is everything index.html loads for the dashboard route: the entry
 * chunk plus its static imports (vendor chunks) and CSS. Lazy route chunks are
 * reported separately and do not count.
 */
import { existsSync, readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { gzipSync } from "node:zlib";

const root = resolve(import.meta.dirname, "..");
const dist = join(root, "dist");
const budgetPath = join(root, "bundle-budget.json");

if (!existsSync(join(dist, ".vite", "manifest.json"))) {
  console.error(
    "No production build found. Run `npm run build` before `npm run budget`.",
  );
  process.exit(1);
}

const budget = JSON.parse(readFileSync(budgetPath, "utf8"));
const manifest = JSON.parse(
  readFileSync(join(dist, ".vite", "manifest.json"), "utf8"),
);

const kb = (bytes) => bytes / 1024;
const formatKb = (bytes) => `${kb(bytes).toFixed(2)} KB`;
const gzipSize = (file) =>
  gzipSync(readFileSync(join(dist, file)), { level: 9 }).length;

const entry = Object.values(manifest).find((chunk) => chunk.isEntry);
if (!entry) {
  console.error("The Vite manifest has no entry chunk.");
  process.exit(1);
}

// Walk static imports from the entry chunk. Dynamic imports are the lazy
// routes and are deliberately not part of the initial payload.
const initialJs = new Set();
const initialCss = new Set();
const visit = (chunk) => {
  if (initialJs.has(chunk.file)) return;
  initialJs.add(chunk.file);
  for (const css of chunk.css ?? []) initialCss.add(css);
  for (const imported of chunk.imports ?? []) {
    const next = manifest[imported];
    if (next) visit(next);
  }
};
visit(entry);

const allJs = readdirSync(join(dist, "assets"))
  .filter((file) => file.endsWith(".js"))
  .map((file) => `assets/${file}`);

const sum = (files) => [...files].reduce((total, file) => total + gzipSize(file), 0);
const initialJsBytes = sum(initialJs);
const initialCssBytes = sum(initialCss);
const totalJsBytes = sum(allJs);

const rows = [
  ["Initial JS (entry + static vendors)", initialJsBytes, budget.initialJsGzipKb],
  ["Initial CSS", initialCssBytes, budget.initialCssGzipKb],
  ["Total JS (all routes)", totalJsBytes, budget.totalJsGzipKb],
];

console.log("Bundle budget (gzip)\n");
for (const file of [...initialJs].sort()) {
  console.log(`  initial  ${file.padEnd(46)} ${formatKb(gzipSize(file))}`);
}
for (const file of allJs.filter((file) => !initialJs.has(file)).sort()) {
  console.log(`  lazy     ${file.padEnd(46)} ${formatKb(gzipSize(file))}`);
}
console.log("");

let failed = false;
for (const [label, actual, limitKb] of rows) {
  const limit = limitKb * 1024;
  const status = actual <= limit ? "PASS" : "FAIL";
  if (actual > limit) failed = true;
  console.log(
    `  ${status}  ${label}: ${formatKb(actual)} / ${limitKb} KB budget`,
  );
}

if (failed) {
  console.error("\nBundle budget exceeded. Trim the payload or justify a raise.");
  process.exit(1);
}
console.log("\nAll bundle budgets met.");
