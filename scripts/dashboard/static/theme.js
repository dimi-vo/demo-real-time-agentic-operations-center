// The theme, dark or light (D-101): the one picked with the header's Dark | Light, kept in
// localStorage so a dashboard's screen keeps it across reloads, else the system's, followed as it
// changes. Loaded in <head>, before the page paints, so a light page never flashes dark. The CSS
// keys off <html data-theme>; the buttons are any [data-theme-choice] (the setup page has none).
(() => {
  const KEY = "dashboard.theme";
  const root = document.documentElement;
  const system = matchMedia("(prefers-color-scheme: light)");
  const picked = () => { try { return localStorage.getItem(KEY); } catch { return null; } };
  function apply(theme) {
    root.dataset.theme = theme;
    for (const b of document.querySelectorAll("[data-theme-choice]")) {
      b.setAttribute("aria-pressed", String(b.dataset.themeChoice === theme));
    }
  }
  const current = () => picked() || (system.matches ? "light" : "dark");
  apply(current());
  system.addEventListener("change", () => apply(current()));
  document.addEventListener("DOMContentLoaded", () => apply(current()));
  document.addEventListener("click", e => {
    const b = e.target.closest?.("[data-theme-choice]");
    if (!b) return;
    try { localStorage.setItem(KEY, b.dataset.themeChoice); } catch { /* private mode: this visit only */ }
    apply(b.dataset.themeChoice);
  });
})();
