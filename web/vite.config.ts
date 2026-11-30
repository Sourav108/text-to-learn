/// <reference types="vitest/config" />
import react from "@vitejs/plugin-react";
import { defineConfig, loadEnv } from "vite";
import { devAuth } from "./dev/devAuth.ts";

// The browser talks to /api on the dev server, which proxies to the API: same origin, so no CORS
// configuration on the API and the Retry-After header is readable. Deployed, the ingress does the
// same routing.
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), "");
  const target = env.API_PROXY_TARGET || "http://localhost:8080";
  return {
    plugins: [react(), devAuth()],
    // The main chunk is React, react-router and the Auth0 SDK (~160 kB gzipped); highlight.js is
    // split off with the lesson viewer.
    build: { chunkSizeWarningLimit: 600 },
    server: {
      port: 5173,
      strictPort: true,
      proxy: {
        "/api": {
          target,
          changeOrigin: true,
          rewrite: (path) => path.replace(/^\/api/, ""),
        },
      },
    },
    test: {
      environment: "jsdom",
      globals: true,
      setupFiles: ["./src/test-setup.ts"],
    },
  };
});
