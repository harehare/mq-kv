import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  // So that the build can be served from any directory.
  base: "./",
  plugins: [react()],
  server: { port: 8765 },
  preview: { port: 8765 },
});
