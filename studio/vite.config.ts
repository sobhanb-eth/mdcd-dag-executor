import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  base: "/static/",
  plugins: [react()],
  build: {
    outDir: "../src/dagx/product/web",
    emptyOutDir: true,
    assetsDir: "assets",
    target: "es2022",
  },
  server: {
    port: 5173,
    proxy: {
      "/api": "http://127.0.0.1:8765",
      "/state": "http://127.0.0.1:8765",
      "/timeline": "http://127.0.0.1:8765",
      "/run": "http://127.0.0.1:8765",
      "/cancel": "http://127.0.0.1:8765",
    },
  },
});
