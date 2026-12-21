/// <reference types="vitest/config" />
import { fileURLToPath, URL } from "node:url";

import react from "@vitejs/plugin-react";
import { visualizer } from "rollup-plugin-visualizer";
import { defineConfig } from "vite";

// The web console talks to the FastAPI admin service under /api. In development
// Vite proxies that prefix to the backend on :8000, so the client can always use
// a relative base URL and no CORS setup is needed.
//
// Bundle layout: routes are lazy (see src/App.tsx), and the long-lived vendor
// libraries are pinned to named chunks so a page deploy only invalidates that
// page's chunk, not the framework. `npm run build:analyze` writes
// dist/bundle-report.html from the same production build.
export default defineConfig(({ mode }) => {
  const analyze = mode === "analyze";

  return {
    plugins: [
      react(),
      analyze &&
        visualizer({
          filename: "dist/bundle-report.html",
          template: "treemap",
          gzipSize: true,
          brotliSize: true,
        }),
    ],
    resolve: {
      alias: {
        "@": fileURLToPath(new URL("./src", import.meta.url)),
      },
    },
    server: {
      port: 5173,
      proxy: {
        "/api": {
          target: "http://localhost:8000",
          changeOrigin: true,
        },
      },
    },
    preview: {
      port: 4173,
    },
    test: {
      // Component tests render into jsdom; the setup file wires up jest-dom
      // matchers and Testing Library cleanup.
      environment: "jsdom",
      setupFiles: ["./src/test/setup.ts"],
      include: ["src/**/*.{test,spec}.{ts,tsx}"],
      restoreMocks: true,
      unstubGlobals: true,
    },
    build: {
      // The bundle-budget check reads .vite/manifest.json to know which chunks
      // the first route loads.
      manifest: true,
      rollupOptions: {
        output: {
          manualChunks(id) {
            if (!id.includes("node_modules")) return;
            // Order matters: react-dom contains "react", and
            // @tanstack/react-query contains "react".
            if (id.includes("react-router")) return "router";
            if (id.includes("@tanstack")) return "query";
            if (id.includes("lucide-react")) return "icons";
            if (id.includes("react-dom") || id.includes("/react/"))
              return "react";
            if (id.includes("/scheduler/")) return "react";
          },
        },
      },
    },
  };
});
