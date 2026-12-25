import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const api = "http://127.0.0.1:8140";
export default defineConfig({ plugins: [react()], server: { port: 8141, proxy: { "/api": api } } });
