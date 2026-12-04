import { readFileSync } from "node:fs";
import { fileURLToPath, URL } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const documentationFiles = {
  "docs/index.html": new URL("../docs/architecture.html", import.meta.url),
  "docs/assets/super-tower-logo.png": new URL("../docs/assets/super-tower-logo.png", import.meta.url),
  "docs/assets/super-planet-logo.png": new URL("./public/homepage/assets/super-planet-logo.png", import.meta.url),
};

export default defineConfig({
  base: "/Super-Planet/",
  plugins: [
    react(),
    tailwindcss(),
    {
      name: "super-planet-docs",
      configureServer(server) {
        server.middlewares.use((request, response, next) => {
          const path = request.url?.split("?")[0]?.replace(/^\/(?:Super-Planet\/)?/, "");
          if (path === "docs") {
            const search = new URL(request.url ?? "", "http://localhost").search;
            response.writeHead(308, { Location: "/Super-Planet/docs/" + search });
            response.end();
            return;
          }

          const filename = path === "docs/" ? "docs/index.html" : path;
          if (!filename || !Object.hasOwn(documentationFiles, filename)) return next();

          const source = documentationFiles[filename as keyof typeof documentationFiles];
          response.setHeader("Content-Type", filename.endsWith(".html") ? "text/html; charset=utf-8" : "image/png");
          response.end(readFileSync(source));
        });
      },
      generateBundle() {
        for (const [fileName, path] of Object.entries(documentationFiles)) {
          this.emitFile({ type: "asset", fileName, source: readFileSync(path) });
        }
        this.emitFile({ type: "asset", fileName: ".nojekyll", source: "" });
      },
    },
  ],
  resolve: { alias: { "@": fileURLToPath(new URL("./src", import.meta.url)) } },
});
