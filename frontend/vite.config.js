import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Front-end local : aucun lien avec Docker. Port 5173 (libre : le projet utilise 8080, 4040, 8888, 9000, 9001, 9092).
export default defineConfig({
  plugins: [react()],
  server: { port: 5173, host: "localhost" },
});
