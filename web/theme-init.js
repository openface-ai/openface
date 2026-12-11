(function () {
  try {
    var saved = localStorage.getItem("openface-theme");
    var theme = saved === "light" || saved === "dark" ? saved : "dark";
    document.documentElement.setAttribute("data-theme", theme);
    var meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", theme === "light" ? "#f6f7f9" : "#09090b");
  } catch (_) {
    document.documentElement.setAttribute("data-theme", "dark");
  }
})();
