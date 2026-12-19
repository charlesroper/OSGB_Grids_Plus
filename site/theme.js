// Two-state theme toggle matching idsignpost: OS preference applies until overridden.
const THEME_KEY = "osgb-grids-theme";
const root = document.documentElement;
const button = document.getElementById("theme-toggle");
const media = window.matchMedia("(prefers-color-scheme: dark)");
let memoryOverride = null;

function effectiveTheme(stored, osDark) {
  if (stored === "light" || stored === "dark") return stored;
  return osDark ? "dark" : "light";
}

function nextOverride(stored, osDark) {
  const next = effectiveTheme(stored, osDark) === "dark" ? "light" : "dark";
  return next === (osDark ? "dark" : "light") ? null : next;
}

function stored() {
  try {
    return window.localStorage.getItem(THEME_KEY);
  } catch {
    return memoryOverride;
  }
}

function apply() {
  const choice = stored();
  if (choice === "light" || choice === "dark") root.setAttribute("data-theme", choice);
  else root.removeAttribute("data-theme");
  if (button) button.setAttribute("aria-pressed", String(effectiveTheme(choice, media.matches) === "dark"));
}

if (button) {
  button.addEventListener("click", () => {
    const next = nextOverride(stored(), media.matches);
    memoryOverride = next;
    try {
      if (next) window.localStorage.setItem(THEME_KEY, next);
      else window.localStorage.removeItem(THEME_KEY);
    } catch {
      // Keep the override in memory when storage is unavailable.
    }
    apply();
  });
}
media.addEventListener("change", apply);
apply();
