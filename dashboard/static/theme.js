// Loaded before the stylesheet paints, so the page never flashes the wrong theme.
(() => {
  let saved = null;
  try { saved = localStorage.getItem("theme"); } catch { /* storage is blocked */ }
  const dark = saved ? saved === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  document.documentElement.dataset.theme = dark ? "dark" : "light";
})();
