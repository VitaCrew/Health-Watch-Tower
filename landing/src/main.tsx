import { createRoot } from "react-dom/client";
import "@fontsource-variable/geist";
import "./styles.css";
import "./landing-sections.css";
import { App } from "./app";

const landingAnchors = new Set(["", "#main", "#demo", "#use-cases", "#how-it-works", "#quick-start"]);
if (!landingAnchors.has(window.location.hash)) {
  window.location.replace(import.meta.env.BASE_URL + "docs/" + window.location.search + window.location.hash);
} else {
  createRoot(document.getElementById("root")!).render(<App />);
}
