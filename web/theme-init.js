(function () {
  try {
    var saved = localStorage.getItem("openface-theme");
    var theme;
    if (saved === "light" || saved === "dark") {
      theme = saved;
    } else if (window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches) {
      theme = "light";
    } else {
      theme = "dark";
    }
    document.documentElement.setAttribute("data-theme", theme);
    var meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", theme === "light" ? "#f8f9fb" : "#09090b");
  } catch (_) {
    document.documentElement.setAttribute("data-theme", "dark");
  }
})();
