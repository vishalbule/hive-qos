import { defineConfig } from "vite";
import { resolve } from "path";

export default defineConfig({
  root: "public",
  server: {
    port: 5173,
    open: true,
  },
  resolve: {
    alias: { "/src": resolve(__dirname, "src") },
  },
  build: {
    lib: {
      entry: resolve(__dirname, "src/index.ts"),
      formats: ["es", "umd"],
      name: "HiveCollector",
      fileName: (format) => `hive-collector.${format}.js`,
    },
    outDir: "../dist",
    emptyOutDir: true,
  },
});
