const state = {
  view: "explore",
  q: "",
  status: "", // "", "verified", "target"
  type: "",
  tier: "-1",
  license: "",
  health: "",
  tag: "",
  org: "",
  format: "",
  size: "",
  openRepo: "",
  openSubset: "",
  drawerPullSeed: true,
  sort: "endangered",
  userPickedSort: false,
  page: 1,
  limit: 25,
  total: 0,
  totalPages: 1,
  facets: { licenses: [], tags: [] },
  lastFacetsKey: "",
  fetchSeq: 0,
  fetchAbort: null,
  fullEntryCache: new Map(),
  layout: "list",
  budget: "500GB",
  region: "global",
  plannerRuntime: "docker", // "docker", "native", "watchdir"
  contribBudget: "250GB",
  contribRuntime: "docker", // "docker", "native", "watchdir"
  cacheMode: "seed",        // "seed", "multi", "dryrun"
  mirrorMode: "docker",     // "docker", "native"
  installMode: "cli",       // "cli", "all"
  allEntries: [],
  filteredEntries: [],
  siteConfig: {
    github_repo: "openface-ai/openface",
    docker_image: "ghcr.io/openface-ai/openface-seeder:latest",
    api_docker_image: "ghcr.io/openface-ai/openface-api:latest",
    opencollective_url: "",
    github_sponsors_url: "",
    contact_email: "",
    crypto: { btc: "", eth: "", sol: "", xmr: "" },
  },
};

const BUDGET_BYTES = {
  "50GB": 50e9,
  "100GB": 100e9,
  "500GB": 500e9,
  "2TB": 2e12,
  "20TB": 20e12,
};

function parseBudgetBytes(raw) {
  const s = String(raw || "").trim().toUpperCase().replace(/\s+/g, "");
  if (BUDGET_BYTES[s]) return BUDGET_BYTES[s];
  const m = s.match(/^(\d+(?:\.\d+)?)(MB|GB|TB|PB)$/);
  if (!m) return 0;
  const n = parseFloat(m[1]);
  const mult = { MB: 1e6, GB: 1e9, TB: 1e12, PB: 1e15 }[m[2]] || 0;
  return n > 0 ? Math.floor(n * mult) : 0;
}

function normalizeBudgetLabel(raw) {
  const s = String(raw || "").trim().toUpperCase().replace(/\s+/g, "");
  return /^\d+(?:\.\d+)?(MB|GB|TB|PB)$/.test(s) ? s : "500GB";
}

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1000)), units.length - 1);
  return `${(bytes / Math.pow(1000, i)).toFixed(i >= 3 ? 1 : 0)} ${units[i]}`;
}

function escapeHTML(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function seederLabel(n) {
  return `${n} ${n === 1 ? "seeder" : "seeders"}`;
}

function showToast(msg) {
  const t = $("#toast");
  t.textContent = msg;
  t.classList.remove("hidden");
  clearTimeout(window.__toastTimer);
  window.__toastTimer = setTimeout(() => t.classList.add("hidden"), 2400);
}

async function copyText(text, label = "Copied to clipboard") {
  try {
    await navigator.clipboard.writeText(text);
    showToast(label);
  } catch {
    showToast("Copy failed — select manually");
  }
}

/* ================= THEME TOGGLE (LIGHT / DARK) ================= */
function getCurrentTheme() {
  return document.documentElement.getAttribute("data-theme") === "light" ? "light" : "dark";
}

function applyTheme(theme, persist = true) {
  const next = theme === "light" ? "light" : "dark";
  document.documentElement.setAttribute("data-theme", next);
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute("content", next === "light" ? "#f6f7f9" : "#09090b");
  const btn = $("#theme-toggle");
  if (btn) {
    const label = next === "light" ? "Switch to dark theme" : "Switch to light theme";
    btn.setAttribute("aria-label", label);
    btn.setAttribute("title", label);
    btn.setAttribute("aria-pressed", String(next === "light"));
  }
  if (persist) {
    try {
      localStorage.setItem("openface-theme", next);
    } catch {
      // Ignore storage quota / private mode restrictions
    }
  }
}

/* ================= VIEW SWITCHING ================= */
const VALID_VIEWS = new Set(["explore", "swarm", "archive", "contribute"]);

let searchTimer = null;

function safeReplaceHistoryURL(nextURL) {
  if (!window.history || !window.history.replaceState) return;
  const currentURL = window.location.pathname + window.location.search + window.location.hash;
  if (nextURL === currentURL) return;
  try {
    window.history.replaceState(null, "", nextURL);
  } catch {
    // Ignore browser history throttling / SecurityError in restricted contexts
  }
}

function switchView(viewName, updateHash = true) {
  if (!VALID_VIEWS.has(viewName)) viewName = "explore";
  state.view = viewName;
  $$(".view").forEach((el) => el.classList.toggle("active", el.id === `view-${viewName}`));
  $$(".nav-tab").forEach((btn) => {
    const active = btn.dataset.view === viewName;
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });
  if (updateHash) {
    const targetHash = viewName === "explore" ? "" : `#${viewName}`;
    safeReplaceHistoryURL(window.location.pathname + window.location.search + targetHash);
  }
  window.scrollTo({ top: 0, behavior: "instant" });
  if (viewName === "swarm") renderRescuePlanner();
  if (viewName === "archive") fetchArchiveJobs();
}

function syncViewFromHash() {
  const hash = (window.location.hash || "").replace(/^#/, "").toLowerCase();
  if (VALID_VIEWS.has(hash)) {
    switchView(hash, false);
  }
}

/* ================= URL QUERY SYNC FOR EXPLORE ================= */
function readExploreStateFromURL() {
  const params = new URLSearchParams(window.location.search);
  state.q = (params.get("q") || "").trim();
  const st = (params.get("status") || "").toLowerCase();
  state.status = st === "verified" || st === "target" ? st : "";
  const tp = (params.get("type") || "").toLowerCase();
  state.type = tp === "model" || tp === "dataset" ? tp : "";
  const tr = params.get("tier");
  state.tier = tr === "0" || tr === "1" || tr === "2" ? tr : "-1";
  state.license = (params.get("license") || "").trim();
  const hl = (params.get("health") || "").toLowerCase();
  state.health = hl === "endangered" || hl === "vulnerable" || hl === "immortal" ? hl : "";
  state.tag = (params.get("tag") || "").trim().toLowerCase();
  state.org = (params.get("org") || "").trim();
  const fm = (params.get("format") || "").toLowerCase();
  state.format = ["gguf", "safetensors", "parquet", "multimodal"].includes(fm) ? fm : "";
  const sz = (params.get("size") || "").toLowerCase();
  state.size = ["lt10g", "10g-50g", "50g-250g", "gt250g"].includes(sz) ? sz : "";
  state.openRepo = (params.get("repo") || "").trim();
  state.openSubset = (params.get("subset") || "").trim();
  const so = (params.get("sort") || "").toLowerCase();
  const validSorts = new Set(["endangered", "relevance", "size_desc", "size_asc", "seeders_desc", "recent", "name_asc"]);
  if (validSorts.has(so)) {
    state.sort = so;
    state.userPickedSort = true;
  } else {
    state.sort = state.q ? "relevance" : "endangered";
    state.userPickedSort = false;
  }
  const pg = parseInt(params.get("page") || "1", 10);
  state.page = Number.isFinite(pg) && pg >= 1 ? pg : 1;
  const lm = parseInt(params.get("limit") || "25", 10);
  state.limit = [25, 50, 100].includes(lm) ? lm : 25;
}

function writeExploreStateToURL() {
  if (!window.history || !window.history.replaceState) return;
  const params = new URLSearchParams();
  if (state.q) params.set("q", state.q);
  if (state.status) params.set("status", state.status);
  if (state.type) params.set("type", state.type);
  if (state.tier !== "-1") params.set("tier", state.tier);
  if (state.license) params.set("license", state.license);
  if (state.health) params.set("health", state.health);
  if (state.tag) params.set("tag", state.tag);
  if (state.org) params.set("org", state.org);
  if (state.format) params.set("format", state.format);
  if (state.size) params.set("size", state.size);
  if (state.openRepo) {
    params.set("repo", state.openRepo);
    if (state.openSubset) params.set("subset", state.openSubset);
  }
  if (state.userPickedSort && state.sort !== "endangered") params.set("sort", state.sort);
  if (state.page > 1) params.set("page", String(state.page));
  if (state.limit !== 25) params.set("limit", String(state.limit));
  const qs = params.toString();
  const hash = state.view === "explore" ? "" : `#${state.view}`;
  const nextURL = window.location.pathname + (qs ? `?${qs}` : "") + hash;
  safeReplaceHistoryURL(nextURL);
}

function syncExploreControlsUI() {
  const searchInput = $("#hero-search");
  if (searchInput && searchInput.value !== state.q) searchInput.value = state.q;
  $("#search-clear-btn")?.classList.toggle("hidden", !state.q);
  $$("#status-filters .seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.status === state.status));
  $$("#type-filters .seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.type === state.type));
  if ($("#tier-select")) $("#tier-select").value = state.tier;
  if ($("#license-select")) $("#license-select").value = state.license;
  if ($("#health-select")) $("#health-select").value = state.health;
  if ($("#size-select")) $("#size-select").value = state.size;
  if ($("#format-select")) $("#format-select").value = state.format;
  if ($("#sort-select")) $("#sort-select").value = state.sort;
  if ($("#page-size-select")) $("#page-size-select").value = String(state.limit);
}

function hasActiveFilters() {
  return Boolean(
    state.q ||
    state.status ||
    state.type ||
    state.tier !== "-1" ||
    state.license ||
    state.health ||
    state.tag ||
    state.org ||
    state.format ||
    state.size
  );
}

function resetExploreFilters() {
  clearTimeout(searchTimer);
  state.q = "";
  state.status = "";
  state.type = "";
  state.tier = "-1";
  state.license = "";
  state.health = "";
  state.tag = "";
  state.org = "";
  state.format = "";
  state.size = "";
  state.sort = "endangered";
  state.userPickedSort = false;
  state.page = 1;
  syncExploreControlsUI();
  fetchRepos();
}

/* ================= SITE CONFIG (ZERO PLACEHOLDERS) ================= */
async function loadSiteConfig() {
  try {
    const res = await fetch("/site-config.json");
    if (res.ok) {
      const cfg = await res.json();
      state.siteConfig = { ...state.siteConfig, ...cfg };
    }
  } catch {
    // Use defaults
  }
  renderFundingChannels();
  renderContributeCommands();
  renderRescuePlanner();
}

function safeHTTPSURL(raw) {
  const s = String(raw || "").trim();
  return /^https:\/\/[^\s"'<>]+$/i.test(s) ? s : "";
}

function renderFundingChannels() {
  const box = $("#fund-channels-list");
  if (!box) return;
  const cfg = state.siteConfig;
  const rows = [];

  const ocURL = safeHTTPSURL(cfg.opencollective_url);
  if (ocURL) {
    rows.push(`
      <div class="fund-row">
        <div>
          <strong>Open Source Collective</strong>
          <div class="subcopy-sm">Transparent public ledger for recurring community backing</div>
        </div>
        <a class="btn-outline-sm" href="${escapeHTML(ocURL)}" target="_blank" rel="noopener">Sponsor</a>
      </div>
    `);
  }

  const ghSponsorsURL = safeHTTPSURL(cfg.github_sponsors_url);
  if (ghSponsorsURL) {
    rows.push(`
      <div class="fund-row">
        <div>
          <strong>GitHub Sponsors</strong>
          <div class="subcopy-sm">Directly fund OpenFace development and seed infrastructure</div>
        </div>
        <a class="btn-outline-sm" href="${escapeHTML(ghSponsorsURL)}" target="_blank" rel="noopener">Sponsor</a>
      </div>
    `);
  }

  if (cfg.contact_email) {
    rows.push(`
      <div class="fund-row">
        <div>
          <strong>University Mirrors &amp; Super-Seed Sponsorship</strong>
          <div class="subcopy-sm">Partner with idle academic bandwidth or sponsor Tier-0 super-seed nodes</div>
        </div>
        <a class="btn-outline-sm" href="mailto:${escapeHTML(cfg.contact_email)}">Contact</a>
      </div>
    `);
  }

  const hasCrypto = cfg.crypto && (cfg.crypto.btc || cfg.crypto.eth || cfg.crypto.sol || cfg.crypto.xmr);
  if (hasCrypto) {
    const nets = [
      cfg.crypto.btc ? "BTC" : "",
      cfg.crypto.eth ? "ETH" : "",
      cfg.crypto.sol ? "SOL" : "",
      cfg.crypto.xmr ? "XMR" : "",
    ].filter(Boolean).join(" / ");
    rows.push(`
      <div class="fund-row">
        <div>
          <strong>Crypto Donations (${nets})</strong>
          <div class="subcopy-sm">Direct archival &amp; bandwidth funding for OpenFace infrastructure</div>
        </div>
        <button class="btn-outline-sm" id="show-crypto-btn">View Addresses</button>
      </div>
    `);
  }

  // Always show real, actionable zero-cost ways to help today!
  rows.push(`
    <div class="fund-row">
      <div>
        <strong>Contribute Storage or Bandwidth Today</strong>
        <div class="subcopy-sm">The highest-impact contribution is running a Docker seeder or zero-disk witness worker</div>
      </div>
      <button class="btn-outline-sm" data-view-jump="swarm">Plan Pledge</button>
    </div>
  `);

  if (cfg.github_repo) {
    rows.push(`
      <div class="fund-row">
        <div>
          <strong>Open-Source Protocol &amp; Code (${escapeHTML(cfg.github_repo)})</strong>
          <div class="subcopy-sm">Inspect the MIT-licensed packer, CLI, and gateway or open a pull request</div>
        </div>
        <a class="btn-outline-sm" href="https://github.com/${escapeHTML(cfg.github_repo)}" target="_blank" rel="noopener">GitHub</a>
      </div>
    `);
  }

  box.innerHTML = rows.join("");

  const cryptoBtn = $("#show-crypto-btn");
  if (cryptoBtn) cryptoBtn.addEventListener("click", openCryptoDrawer);
  box.querySelectorAll("[data-view-jump]").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.viewJump));
  });
}

/* ================= DATA FETCHING ================= */
async function fetchStats() {
  try {
    const res = await fetch("/api/v1/stats");
    const st = await res.json();
    const verified = st.verified_repos ?? 0;
    const total = st.total_repos ?? 0;
    const pending = st.pending_targets ?? Math.max(0, total - verified);

    $("#stat-verified").textContent = verified;
    $("#stat-verified-bytes").textContent = verified > 0
      ? `${formatBytes(st.verified_bytes)} verified (.torrent)`
      : `Run openface index-hf to verify`;

    $("#stat-repos").textContent = total;
    $("#stat-breakdown").textContent = `${st.total_models ?? 0} models · ${st.total_datasets ?? 0} datasets`;

    const autoNodes = st.active_seed_nodes ?? 0;
    const maxSwarmSeeders = st.max_swarm_seeders ?? 0;
    const activeDownloads = st.active_swarm_leechers ?? 0;
    const liveSeeders = Math.max(autoNodes, maxSwarmSeeders);
    const nodesEl = $("#stat-nodes");
    nodesEl.textContent = maxSwarmSeeders > autoNodes ? `${liveSeeders}+` : String(liveSeeders);
    nodesEl.title = `${autoNodes} heartbeat auto-nodes · ≥${maxSwarmSeeders} live BitTorrent tracker seeders on top swarm · ${activeDownloads} active P2P downloads across catalog`;

    const qJobs = st.queued_jobs ?? 0;
    const subParts = [];
    if (activeDownloads > 0 || maxSwarmSeeders > autoNodes) {
      subParts.push(`${autoNodes} auto-${autoNodes === 1 ? "node" : "nodes"}`);
    }
    if (activeDownloads > 0) {
      subParts.push(`${activeDownloads} downloading`);
    }
    if (qJobs > 0 || subParts.length === 0) {
      subParts.push(`${qJobs} ${qJobs === 1 ? "job" : "jobs"} queued`);
    }
    $("#stat-queue-sub").textContent = subParts.join(" · ");

    $("#nav-endangered-count").textContent = pending;

    const pct = st.tier0_coverage_pct ?? 0;
    $("#stat-coverage").textContent = `${pct}%`;
    $("#stat-coverage-bar").style.width = `${pct}%`;
  } catch (err) {
    console.error("stats error", err);
  }
}

async function fetchAllEntriesForPlanner() {
  try {
    const res = await fetch("/api/v1/repos?sort=endangered&limit=200&slim=1");
    if (!res.ok) return;
    const data = await res.json();
    state.allEntries = data.items || [];
    renderRescuePlanner();
  } catch (err) {
    console.error("planner fetch error", err);
  }
}

async function fetchRepos(scrollToTop = false, allowPageClamp = true) {
  const seq = ++state.fetchSeq;
  if (state.fetchAbort) {
    try {
      state.fetchAbort.abort();
    } catch {
      // Ignore abort errors
    }
  }
  const controller = typeof AbortController !== "undefined" ? new AbortController() : null;
  state.fetchAbort = controller;

  const params = new URLSearchParams();
  if (state.q) params.set("q", state.q);
  if (state.status) params.set("status", state.status);
  if (state.type) params.set("type", state.type);
  if (state.tier !== "-1") params.set("tier", state.tier);
  if (state.license) params.set("license", state.license);
  if (state.health) params.set("health", state.health);
  if (state.tag) params.set("tag", state.tag);
  if (state.org) params.set("org", state.org);
  if (state.format) params.set("format", state.format);
  if (state.size) params.set("size", state.size);
  if (state.sort) params.set("sort", state.sort);
  params.set("page", String(state.page));
  params.set("limit", String(state.limit));
  params.set("slim", "1");

  writeExploreStateToURL();

  try {
    const res = await fetch(`/api/v1/repos?${params.toString()}`, controller ? { signal: controller.signal } : undefined);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    if (seq !== state.fetchSeq) return; // Ignore stale out-of-order responses

    const total = Number(data.total ?? (data.items || []).length);
    const totalPages = Math.max(1, Number(data.total_pages ?? 1));
    if (allowPageClamp && state.page > totalPages && total > 0) {
      state.page = totalPages;
      return fetchRepos(scrollToTop, false);
    }

    state.filteredEntries = data.items || [];
    state.total = total;
    state.totalPages = totalPages;
    if (data.facets) {
      state.facets = data.facets;
      renderFacets();
    }
    renderCatalog();
    renderResultsMeta();
    renderPagination();

    if (scrollToTop) {
      const anchor = $(".catalog-section");
      if (anchor) anchor.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  } catch (err) {
    if (err && err.name === "AbortError") return;
    if (seq !== state.fetchSeq) return;
    $("#catalog-container").innerHTML = `<div class="empty-state">Unable to load OpenFace catalog: ${escapeHTML(err.message)}</div>`;
  }
}

function renderFacets() {
  const key = JSON.stringify([state.facets.licenses || [], state.facets.tags || [], state.license, state.tag]);
  if (key === state.lastFacetsKey) return;
  state.lastFacetsKey = key;

  const licSel = $("#license-select");
  if (licSel && Array.isArray(state.facets.licenses)) {
    const current = state.license;
    const opts = [`<option value="">All Licenses</option>`];
    let matchedCurrent = !current;
    for (const f of state.facets.licenses) {
      if (f.value.toLowerCase() === current.toLowerCase()) matchedCurrent = true;
      opts.push(`<option value="${escapeHTML(f.value)}">${escapeHTML(f.value)} (${f.count})</option>`);
    }
    if (!matchedCurrent && current) {
      opts.push(`<option value="${escapeHTML(current)}">${escapeHTML(current)}</option>`);
    }
    licSel.innerHTML = opts.join("");
    licSel.value = current;
  }

  const tagBar = $("#tag-filter-bar");
  if (tagBar && Array.isArray(state.facets.tags)) {
    const visible = state.facets.tags.filter((t) => !t.value.includes(":")).slice(0, 12);
    tagBar.innerHTML = visible.map((t) => {
      const active = state.tag === t.value.toLowerCase();
      return `<button type="button" class="topic-chip${active ? " active" : ""}" data-tag="${escapeHTML(t.value.toLowerCase())}">${escapeHTML(t.value)} <span class="topic-chip-count">${t.count}</span></button>`;
    }).join("");
  }
}

const SIZE_LABELS = {
  "lt10g": "< 10 GB",
  "10g-50g": "10–50 GB",
  "50g-250g": "50–250 GB",
  "gt250g": "250 GB+",
};

const FORMAT_LABELS = {
  "gguf": "GGUF",
  "safetensors": "Safetensors",
  "parquet": "Parquet",
  "multimodal": "Multimodal",
};

function renderActiveFilterPills() {
  const box = $("#active-filter-pills");
  if (!box) return;
  const pills = [];
  if (state.org) pills.push({ key: "org", label: `org: ${state.org}` });
  if (state.size) pills.push({ key: "size", label: `size: ${SIZE_LABELS[state.size] || state.size}` });
  if (state.format) pills.push({ key: "format", label: `format: ${FORMAT_LABELS[state.format] || state.format}` });
  if (state.tag) pills.push({ key: "tag", label: `tag: ${state.tag}` });
  if (state.license) pills.push({ key: "license", label: `license: ${state.license}` });
  if (state.health) pills.push({ key: "health", label: `health: ${state.health}` });
  box.innerHTML = pills.map((p) =>
    `<button type="button" class="filter-pill" data-clear-filter="${escapeHTML(p.key)}" title="Remove ${escapeHTML(p.label)} filter">${escapeHTML(p.label)} <span class="filter-pill-x">×</span></button>`
  ).join("");
}

function renderResultsMeta() {
  const summaryEl = $("#results-summary");
  const resetBtn = $("#reset-filters-btn");
  const active = hasActiveFilters();
  resetBtn?.classList.toggle("hidden", !active);
  $("#search-clear-btn")?.classList.toggle("hidden", !state.q);
  renderActiveFilterPills();

  if (!summaryEl) return;
  if (state.total === 0) {
    summaryEl.textContent = state.q
      ? `0 repositories matching "${state.q}"`
      : "0 repositories match your active filters";
    return;
  }
  const start = (state.page - 1) * state.limit + 1;
  const end = Math.min(state.total, start + state.filteredEntries.length - 1);
  const noun = state.total === 1 ? "repository" : "repositories";
  let text = `Showing ${start}–${end} of ${state.total} ${noun}`;
  if (state.q) text += ` matching "${state.q}"`;
  summaryEl.textContent = text;
}

function buildPageRange(current, total) {
  if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
  const pages = [1];
  if (current > 3) pages.push("...");
  const start = Math.max(2, current - 1);
  const end = Math.min(total - 1, current + 1);
  for (let p = start; p <= end; p++) pages.push(p);
  if (current < total - 2) pages.push("...");
  pages.push(total);
  return pages;
}

function renderPagination() {
  const bar = $("#pagination-bar");
  const info = $("#pagination-info");
  const pagesEl = $("#pagination-pages");
  if (!bar || !info || !pagesEl) return;

  if (state.total === 0) {
    info.textContent = "0 results";
    pagesEl.innerHTML = "";
    return;
  }

  const start = (state.page - 1) * state.limit + 1;
  const end = Math.min(state.total, start + state.filteredEntries.length - 1);
  info.textContent = `Page ${state.page} of ${state.totalPages} · ${start}–${end} of ${state.total}`;

  const range = buildPageRange(state.page, state.totalPages);
  const btns = [];
  btns.push(`<button type="button" class="page-btn" data-page="${state.page - 1}" ${state.page <= 1 ? "disabled" : ""}>← Prev</button>`);
  for (const item of range) {
    if (item === "...") {
      btns.push(`<span class="page-ellipsis">…</span>`);
    } else {
      btns.push(`<button type="button" class="page-btn${item === state.page ? " active" : ""}" data-page="${item}" aria-current="${item === state.page ? "page" : "false"}">${item}</button>`);
    }
  }
  btns.push(`<button type="button" class="page-btn" data-page="${state.page + 1}" ${state.page >= state.totalPages ? "disabled" : ""}>Next →</button>`);
  pagesEl.innerHTML = btns.join("");
}

async function queueRepoForIndexing(entry) {
  const m = entry.manifest;
  try {
    const res = await fetch("/api/v1/archive/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        repo_id: m.repo_id,
        repo_type: m.repo_type,
        revision: m.revision || "main",
        submitted_by: "catalog-ui",
      }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Queue failed");
    showToast(`Queued ${m.repo_id} for indexing (job #${data.id})`);
    fetchStats();
    fetchArchiveJobs();
  } catch (err) {
    showToast(`Could not queue: ${err.message}`);
  }
}

/* ================= CATALOG RENDERING (100% TRUTHFUL) ================= */
function renderStatusBadge(entry) {
  if (!entry.has_torrent_blob) {
    return `<span class="health-badge hb-vulnerable"><span class="dot dot-warn"></span>Needs Index</span>`;
  }
  const sh = entry.slice_health;
  const dl = entry.tracker_leechers || 0;
  const dlSuffix = dl > 0 ? ` · ${dl} dl` : "";
  const hb = entry.health === "immortal" ? "hb-immortal" : entry.health === "vulnerable" ? "hb-vulnerable" : "hb-endangered";
  const dot = entry.health === "immortal" ? "dot-safe" : entry.health === "vulnerable" ? "dot-warn" : "dot-danger";
  const tipParts = [seederLabel(entry.seeder_count)];
  if (entry.tracker_seeders > 0) tipParts.push(`${entry.tracker_seeders} via BitTorrent trackers`);
  if (dl > 0) tipParts.push(`${dl} active P2P ${dl === 1 ? "downloader" : "downloaders"}`);

  // v0.2 truthful partial vs. full archive coverage readout (never masking external BitTorrent tracker seeders)
  if (sh && sh.total_slices > 1) {
    const effFull = Math.max(sh.full_seeders || 0, entry.seeder_count || 0);
    if (effFull === 0 && sh.covered_slices > 0) {
      const fullCoverage = sh.covered_slices >= sh.total_slices;
      const sliceHB = fullCoverage ? "hb-vulnerable" : "hb-endangered";
      const sliceDot = fullCoverage ? "dot-warn" : "dot-danger";
      const txt = fullCoverage
        ? `${sh.covered_slices}/${sh.total_slices} slices · 100% (${sh.min_slice_seeders}x min)${dlSuffix}`
        : `${sh.covered_slices}/${sh.total_slices} slices (${sh.coverage_pct}%)${dlSuffix}`;
      return `<span class="health-badge ${sliceHB}" title="Partial slice coverage: ${sh.partial_seeders} slice nodes, 0 full nodes${dl > 0 ? ` · ${dl} downloading` : ""}"><span class="dot ${sliceDot}"></span>${escapeHTML(txt)}</span>`;
    }
    if (effFull > 0 && sh.partial_seeders > 0) {
      return `<span class="health-badge ${hb}" title="${escapeHTML(tipParts.join(" · "))} · +${sh.partial_seeders} partial slice nodes"><span class="dot ${dot}"></span>${effFull} full · +${sh.partial_seeders} slice${escapeHTML(dlSuffix)}</span>`;
    }
  }
  return `<span class="health-badge ${hb}" title="${escapeHTML(tipParts.join(" · "))}"><span class="dot ${dot}"></span>${escapeHTML(seederLabel(entry.seeder_count) + dlSuffix)}</span>`;
}

function renderSubsetChip(m) {
  if (!m.subset) return "";
  const extra = m.part_total > 1 ? ` (${m.part_index}/${m.part_total})` : "";
  return `<span class="tag-chip tag-subset">subset: ${escapeHTML(m.subset)}${extra}</span>`;
}

function isHFGated(m) {
  return (m.tags || []).some((t) => String(t).toLowerCase() === "hf-gated");
}

function isOversizedForPublicWorker(m) {
  return (m.total_size_bytes || 0) > 250e9;
}

function buildCLIIndexCommand(m, origin) {
  const tokenPrefix = isHFGated(m) ? "HF_TOKEN=<your-hf-token> " : "";
  const chunkFlag = isOversizedForPublicWorker(m) ? " --max-archive-size 250GB" : "";
  return `${tokenPrefix}openface index-hf --type ${m.repo_type} --repo ${m.repo_id} --tier ${m.tier}${chunkFlag} --publish ${origin}`;
}

function buildPullCommand(m, origin, withSeed = true) {
  const typeFlag = m.repo_type && m.repo_type !== "model" ? `--type ${m.repo_type} ` : "";
  const subFlag = m.subset ? ` --subset ${m.subset}` : "";
  const seedFlag = withSeed ? " --seed" : "";
  const catFlag = origin && origin !== "https://openface.co" ? ` --catalog ${origin}` : "";
  return `openface pull ${typeFlag}${m.repo_id}${subFlag}${seedFlag}${catFlag}`;
}

function renderRepoNameHTML(repoID) {
  const s = String(repoID || "");
  const idx = s.indexOf("/");
  if (idx <= 0 || idx === s.length - 1) {
    return `<span class="repo-name">${escapeHTML(s)}</span>`;
  }
  const org = s.slice(0, idx);
  const name = s.slice(idx + 1);
  return `<span class="repo-name"><button type="button" class="repo-org-btn" data-org="${escapeHTML(org)}" title="Filter all repositories by ${escapeHTML(org)}">${escapeHTML(org)}</button><span class="repo-slash">/</span>${escapeHTML(name)}</span>`;
}

function renderRowActions(entry, idx) {
  const m = entry.manifest;
  if (entry.has_torrent_blob) {
    const tHref = `/api/v1/torrents/${encodeURIComponent(m.infohash_v2)}.torrent`;
    return `
      <a class="row-act-btn" href="${tHref}" download data-stop-open="1" title="Download canonical .torrent file">.torrent</a>
      <button class="row-act-btn" data-action="magnet" data-idx="${idx}">Magnet</button>
      <button class="row-act-btn" data-action="pull" data-idx="${idx}" title="Copy openface pull --seed command">Pull</button>
    `;
  }
  if (isHFGated(m)) {
    return `<button class="row-act-btn" data-action="cli-index" data-idx="${idx}">HF-Gated · CLI</button>`;
  }
  if (isOversizedForPublicWorker(m)) {
    return `<button class="row-act-btn" data-action="cli-index" data-idx="${idx}">CLI Partition</button>`;
  }
  return `
    <button class="row-act-btn" data-action="queue" data-idx="${idx}">Queue Index</button>
    <button class="row-act-btn" data-action="cli-index" data-idx="${idx}">CLI Index</button>
  `;
}

function entryHasPickle(entry) {
  const m = entry?.manifest || {};
  return Boolean(entry?.has_pickle_files || m.security?.has_pickle_files);
}

function entryHasPythonCode(entry) {
  const m = entry?.manifest || {};
  if (entry?.has_python_code || m.security?.has_python_code) return true;
  return (m.files || []).some((f) => /\.(py|pyc|pyo)$/i.test(String(f.path || "")));
}

function entryPythonFiles(entry) {
  const m = entry?.manifest || {};
  if (Array.isArray(entry?.python_files) && entry.python_files.length) return entry.python_files;
  if (Array.isArray(m.security?.python_files) && m.security.python_files.length) return m.security.python_files;
  return (m.files || []).map((f) => f.path).filter((p) => /\.(py|pyc|pyo)$/i.test(String(p || "")));
}

function renderOrgBadge(entry, verbose = false) {
  if (entry.verified_org) {
    return `<span class="tag-chip tag-official" title="Organization is on OpenFace's curated Official Org allowlist">✓ Official Org</span>`;
  }
  const lbl = verbose ? "Community / Unverified Org" : "Unverified Org";
  return `<span class="tag-chip tag-community" title="Not on the Official Org allowlist — verify publisher identity and files before loading weights">⚠ ${lbl}</span>`;
}

function renderSecurityChips(entry) {
  const out = [];
  if (entryHasPickle(entry)) {
    out.push(`<span class="tag-chip tag-pickle" title="Contains legacy PyTorch/pickle weight files (.bin/.pt/.pkl) which can execute arbitrary code when loaded">⚠ Pickle</span>`);
  }
  if (entryHasPythonCode(entry)) {
    const pyFiles = entryPythonFiles(entry);
    out.push(`<span class="tag-chip tag-pycode" title="Contains custom Python code (${pyFiles.length} .py file${pyFiles.length === 1 ? "" : "s"}) executed by trust_remote_code=True">⚠ Custom .py</span>`);
  }
  return out.join("");
}

function renderCatalog() {
  const box = $("#catalog-container");
  box.className = state.layout === "grid" ? "catalog-grid" : "catalog-list";

  if (!state.filteredEntries.length) {
    box.innerHTML = `<div class="empty-state">No repositories match your filter. Switch to the Archive tab to submit any public Hugging Face repository.</div>`;
    return;
  }

  if (state.layout === "grid") {
    box.innerHTML = state.filteredEntries.map((entry, idx) => {
      const m = entry.manifest;
      const typeChip = m.repo_type === "dataset" ? `<span class="tag-chip tag-dataset">dataset</span>` : "";
      const tierChip = m.tier === 0 ? `<span class="tag-chip tag-ark">Tier 0</span>` : "";

      return `
        <article class="repo-card" data-open-idx="${idx}">
          <div class="repo-row-title">
            ${renderRepoNameHTML(m.repo_id)}
            ${renderSubsetChip(m)}
          </div>
          <p class="repo-card-desc">${escapeHTML(m.summary || "Open-source AI repository tracked in OpenFace.")}</p>
          <div class="repo-card-meta">
            ${typeChip}
            ${tierChip}
            ${renderOrgBadge(entry, false)}
            <span class="tag-chip">${escapeHTML(m.license || "unknown")}</span>
            <span class="tag-chip">${formatBytes(m.total_size_bytes)}</span>
            ${renderSecurityChips(entry)}
          </div>
          <div class="repo-card-foot">
            ${renderStatusBadge(entry)}
            <div class="repo-row-actions">${renderRowActions(entry, idx)}</div>
          </div>
        </article>
      `;
    }).join("");
    return;
  }

  box.innerHTML = state.filteredEntries.map((entry, idx) => {
    const m = entry.manifest;
    const typeChip = m.repo_type === "dataset" ? `<span class="tag-chip tag-dataset">dataset</span>` : "";
    const tierChip = m.tier === 0 ? `<span class="tag-chip tag-ark">Tier 0</span>` : "";

    return `
      <div class="repo-row" data-open-idx="${idx}">
        <div class="repo-row-main">
          <div class="repo-row-title">
            ${renderRepoNameHTML(m.repo_id)}
            ${renderSubsetChip(m)}
            ${typeChip}
            ${tierChip}
            ${renderOrgBadge(entry, false)}
            ${renderSecurityChips(entry)}
          </div>
          <div class="repo-desc">${escapeHTML(m.summary || "Open-source AI repository tracked in OpenFace.")}</div>
        </div>
        <div class="repo-row-tags">
          <span class="tag-chip">${escapeHTML(m.license || "unknown")}</span>
          <span class="tag-chip">${formatBytes(m.total_size_bytes)}</span>
        </div>
        ${renderStatusBadge(entry)}
        <div class="repo-row-actions">${renderRowActions(entry, idx)}</div>
      </div>
    `;
  }).join("");
}

function renderSliceCoveragePanel(entry) {
  const sh = entry.slice_health;
  if (!entry.has_torrent_blob || !sh || sh.total_slices <= 1) return "";

  const cells = (sh.slices || []).map((sl) => {
    const cls = sl.seeder_count >= 3 ? "sc-ok" : sl.seeder_count >= 1 ? "sc-low" : "sc-zero";
    const title = `${sl.slice_id}: ${sl.file_count} files (${formatBytes(sl.size_bytes)}) — ${seederLabel(sl.seeder_count)}`;
    return `<div class="slice-cell ${cls}" title="${escapeHTML(title)}"></div>`;
  }).join("");

  const rows = (sh.slices || []).slice(0, 24).map((sl) => `
    <tr>
      <td class="mono">${escapeHTML(sl.slice_id)}</td>
      <td class="mono">${sl.file_count} files</td>
      <td class="mono">${formatBytes(sl.size_bytes)}</td>
      <td class="mono right">${escapeHTML(seederLabel(sl.seeder_count))}</td>
    </tr>
  `).join("");
  const truncatedNote = (sh.slices || []).length > 24
    ? `<div class="subcopy-sm" style="margin-top:8px;">Showing first 24 of ${sh.total_slices} slices.</div>`
    : "";

  return `
    <div class="surface-card" style="padding:14px;">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;">
        <h4 style="margin:0;">Swarm Slice Coverage (BEP-47/52)</h4>
        <span class="mono-pill">${sh.covered_slices}/${sh.total_slices} slices · ${sh.coverage_pct}%</span>
      </div>
      <div class="slice-strip">${cells}</div>
      <div class="slice-meta-row">
        <span>Full nodes: <strong>${sh.full_seeders}</strong></span>
        <span>Partial slice nodes: <strong>${sh.partial_seeders}</strong></span>
        <span>Min slice: <strong>${sh.min_slice_seeders}x</strong></span>
      </div>
      <details class="manifest-fold" style="margin-top:10px;">
        <summary>Inspect per-slice replication (${sh.total_slices} piece-aligned slices)</summary>
        <table class="ledger-table" style="font-size:0.75rem;margin-top:8px;">
          <tbody>${rows}</tbody>
        </table>
        ${truncatedNote}
      </details>
    </div>
  `;
}

function buildFileDownloadURL(m, filePath) {
  const cleanPath = String(filePath || "").replace(/^\/+/, "");
  if (!cleanPath || cleanPath.includes("..")) return "";
  const encodedPath = cleanPath.split("/").map((seg) => encodeURIComponent(seg)).join("/");
  const rev = encodeURIComponent(m.revision || "main");
  const typePrefix = m.repo_type === "dataset" ? "datasets/" : "";
  return `https://huggingface.co/${typePrefix}${m.repo_id}/resolve/${rev}/${encodedPath}`;
}

function renderFileBrowserRows(m, files, query, showAll) {
  const q = String(query || "").trim().toLowerCase();
  const matched = q
    ? files.filter((f) => String(f.path || "").toLowerCase().includes(q) || String(f.sha256 || "").toLowerCase().includes(q))
    : files;
  const limit = showAll ? matched.length : 50;
  const slice = matched.slice(0, limit);

  if (!slice.length) {
    return {
      countText: `0 / ${files.length} files`,
      html: `<div class="empty-state-sm">No files match "${escapeHTML(query)}".</div>`,
      hasMore: false,
      remaining: 0,
    };
  }

  const html = slice.map((f) => {
    const dlURL = buildFileDownloadURL(m, f.path);
    const sha = String(f.sha256 || "");
    const shaSub = sha ? `<span class="file-sha-sub">sha256:${escapeHTML(sha.slice(0, 16))}…</span>` : "";
    const shaBtn = sha
      ? `<button type="button" class="file-mini-btn" data-copy-sha="${escapeHTML(sha)}" title="Copy full SHA-256 digest">SHA</button>`
      : "";
    const dlBtn = dlURL
      ? `<a class="file-mini-btn" href="${escapeHTML(dlURL)}" target="_blank" rel="noopener" title="Direct file download (WebSeed / upstream)">DL</a>`
      : "";
    return `
      <div class="file-row">
        <div class="file-path-cell">
          <span class="file-path-name" title="${escapeHTML(f.path)}">${escapeHTML(f.path)}</span>
          ${shaSub}
        </div>
        <div class="file-row-right">
          <span class="file-size-lbl">${formatBytes(f.size_bytes)}</span>
          ${shaBtn}
          ${dlBtn}
        </div>
      </div>
    `;
  }).join("");

  return {
    countText: q ? `${matched.length} / ${files.length} files` : `${files.length} ${files.length === 1 ? "file" : "files"}`,
    html,
    hasMore: matched.length > limit,
    remaining: matched.length - limit,
  };
}

function buildShareURLForEntry(entry) {
  const m = entry.manifest;
  const params = new URLSearchParams();
  params.set("repo", `${m.repo_type || "model"}/${m.repo_id}`);
  if (m.subset) params.set("subset", m.subset);
  return `${window.location.origin}${window.location.pathname}?${params.toString()}`;
}

function entryCacheKey(m) {
  return `${m.repo_type || "model"}/${m.repo_id}${m.subset ? "::" + m.subset : ""}`;
}

/* ================= SLIDE-OVER ASSET INSPECTOR DRAWER ================= */
function openAssetDrawer(entry, syncURL = true) {
  const cacheKey = entryCacheKey(entry.manifest);
  if ((!Array.isArray(entry.manifest.files) || entry.manifest.files.length === 0) && state.fullEntryCache.has(cacheKey)) {
    entry = state.fullEntryCache.get(cacheKey);
  }
  const m = entry.manifest;
  const origin = window.location.origin;

  state.openRepo = `${m.repo_type || "model"}/${m.repo_id}`;
  state.openSubset = m.subset || "";
  if (syncURL) writeExploreStateToURL();

  const shareBtn = $("#drawer-share-btn");
  if (shareBtn) {
    shareBtn.classList.remove("hidden");
    shareBtn.onclick = () => copyText(buildShareURLForEntry(entry), `Copied direct link to ${m.repo_id}`);
  }

  const subsetSuffix = m.subset ? ` · SUBSET ${m.subset}` : "";
  $("#drawer-kicker").textContent = entry.has_torrent_blob
    ? `VERIFIED ${m.repo_type.toUpperCase()}${subsetSuffix} · TIER ${m.tier} · COMMIT ${m.revision.slice(0, 12)}`
    : `ARK TARGET (${m.repo_type.toUpperCase()}) · TIER ${m.tier} · AWAITING FIRST INDEX`;
  $("#drawer-title").textContent = m.subset ? `${m.repo_id} [${m.subset}]` : m.repo_id;

  const pullCmd = buildPullCommand(m, origin, state.drawerPullSeed);
  const hfCmd = `# 1. Start local P2P + WebSeed proxy on your machine\nopenface serve --addr localhost:8081 --catalog ${origin}\n# 2. Point transformers / vllm / diffusers at your local proxy\nexport HF_ENDPOINT=http://localhost:8081`;
  const isMultiTB = isOversizedForPublicWorker(m);
  const gated = isHFGated(m);
  const indexCmd = buildCLIIndexCommand(m, origin);
  let files = Array.isArray(m.files) ? m.files : [];
  const fileCount = Math.max(files.length, Number(entry.file_count || 0));
  const needsFullFiles = Boolean(entry.has_torrent_blob && files.length === 0 && fileCount > 0);

  let mainPanel = "";
  if (entry.has_torrent_blob) {
    const subsetRow = m.subset
      ? `<tr><td>Archive Subset</td><td class="mono right">${escapeHTML(m.subset)}${m.part_total > 1 ? ` (part ${m.part_index}/${m.part_total})` : ""}</td></tr>`
      : "";
    const initFiles = needsFullFiles
      ? { countText: `Loading ${fileCount} files...`, html: `<div class="empty-state-sm">Loading verified file manifest...</div>`, hasMore: false, remaining: 0 }
      : renderFileBrowserRows(m, files, "", false);
    mainPanel = `
      <div>
        <div class="drawer-tabs" id="drawer-cmd-tabs">
          <button class="dtab active" data-dtab="pull">CLI Pull</button>
          <button class="dtab" data-dtab="files">Files (${fileCount})</button>
          <button class="dtab" data-dtab="hf">HF_ENDPOINT</button>
          <button class="dtab" data-dtab="bt">BitTorrent / .torrent</button>
        </div>

        <div id="dpanel-pull" class="code-surface">
          <div class="code-surface-head">
            <span>Verified Multi-Source Download</span>
            <div class="code-head-actions">
              <label class="pull-seed-toggle" title="Register pulled weights for zero-copy background seeding">
                <input type="checkbox" id="drawer-pull-seed-toggle" ${state.drawerPullSeed ? "checked" : ""} />
                <span>Auto-seed (<code>--seed</code>)</span>
              </label>
              <button class="copy-chip" id="drawer-pull-copy" data-copy="${escapeHTML(pullCmd)}">Copy</button>
            </div>
          </div>
          <pre id="drawer-pull-pre">${escapeHTML(pullCmd)}</pre>
        </div>

        <div id="dpanel-files" class="file-browser-wrap hidden">
          <div class="file-browser-head">
            <input type="text" inputmode="search" id="drawer-file-search" class="file-search-input" placeholder="Filter files (.safetensors, Q4_K_M, .parquet)..." autocomplete="off" />
            <span class="file-browser-count" id="drawer-file-count">${escapeHTML(initFiles.countText)}</span>
          </div>
          <div class="file-list" id="drawer-file-list">${initFiles.html}</div>
          <button type="button" class="file-show-more${initFiles.hasMore ? "" : " hidden"}" id="drawer-file-more">Show all ${fileCount} files (${initFiles.remaining} more)</button>
        </div>

        <div id="dpanel-hf" class="code-surface hidden">
          <div class="code-surface-head">
            <span>Drop-In Hugging Face Proxy</span>
            <button class="copy-chip" data-copy="${escapeHTML(hfCmd)}">Copy</button>
          </div>
          <pre>${escapeHTML(hfCmd)}</pre>
        </div>

        <div id="dpanel-bt" class="code-surface hidden">
          <div class="code-surface-head">
            <span>Hybrid BitTorrent v2 + WebSeed Magnet</span>
            <button class="copy-chip" data-copy="${escapeHTML(m.magnet_uri)}">Copy Magnet</button>
          </div>
          <pre>${escapeHTML(m.magnet_uri)}</pre>
          <div style="padding: 10px 12px; border-top: 1px solid var(--border);">
            <a class="btn-outline-sm" href="/api/v1/torrents/${encodeURIComponent(m.infohash_v2)}.torrent">Download .torrent file</a>
            <p class="bt-compat-note">Hybrid BEP-52 v1+v2 · Recommended: qBittorrent 4.4+, Transmission 4.0.6+, aria2c, or <code>openface pull --p2p</code>. Ubuntu 24.04 <code>transmission-cli</code> 4.0.5 works via v1 + synthetic <code>.pad</code> WebSeeds (ignore harmless <code>file tree</code> stderr notices).</p>
          </div>
        </div>
      </div>

      ${renderSliceCoveragePanel(entry)}

      <div class="surface-card" style="padding:14px;">
        <h4 style="margin-bottom:10px;">Cryptographic Provenance</h4>
        <table class="ledger-table" style="font-size:0.78rem;">
          <tbody>
            ${subsetRow}
            ${(entry.tracker_seeders > 0 || entry.tracker_leechers > 0) ? `<tr><td>Live BitTorrent Swarm</td><td class="mono right">${entry.tracker_seeders || 0} seeders · ${entry.tracker_leechers || 0} downloading</td></tr>` : ""}
            <tr><td>Pinned Commit</td><td class="mono right">${escapeHTML(m.revision.slice(0, 16))}…</td></tr>
            <tr><td>BEP-52 InfoHash v2</td><td class="mono right" title="${escapeHTML(m.infohash_v2)}">${escapeHTML(m.infohash_v2.slice(0, 22))}…</td></tr>
            <tr><td>Hybrid InfoHash v1</td><td class="mono right">${escapeHTML(m.infohash_v1.slice(0, 22))}…</td></tr>
            <tr><td>Indexed Files</td><td class="mono right">${fileCount} files (${formatBytes(m.piece_length)} pieces)</td></tr>
            <tr><td>Ed25519 Witnesses</td><td class="mono right">${entry.verified_witnesses} verified</td></tr>
          </tbody>
        </table>
      </div>

      <details class="manifest-fold">
        <summary>Inspect Immutable Manifest v1 JSON</summary>
        <pre id="drawer-manifest-json">${escapeHTML(JSON.stringify(m, null, 2))}</pre>
      </details>
    `;
  } else {
    const targetNote = gated
      ? "Upstream Hugging Face requires accepting this model's license terms before downloading. Pass your own HF_TOKEN locally to stream-index it in RAM with zero disk writes."
      : isMultiTB
      ? "Exceeds the public worker's 250 GB single-job cap. Stream-index it in <=250 GB canonical partitions (--max-archive-size 250GB) or a specific prefix (--include-prefix) on any witness node."
      : "No fake hashes or seeders are shown—queue it for a distributed witness worker or stream-index it directly in RAM with the CLI.";
    const queueBtnHTML = (!gated && !isMultiTB)
      ? `<button class="btn-primary-sm" id="drawer-queue-btn">Queue for Witness Indexing</button>`
      : "";
    mainPanel = `
      <div class="surface-card" style="padding:16px;">
        <h4>Not Yet Cryptographically Indexed</h4>
        <p class="subcopy" style="margin-bottom:${queueBtnHTML ? "14px" : "0"};">This repository is on the curated Tier-${m.tier} Noah's Ark target list. ${targetNote}</p>
        ${queueBtnHTML}
      </div>

      <div class="code-surface">
        <div class="code-surface-head">
          <span>${gated ? "Zero-Disk Streaming Index (HF_TOKEN Required)" : isMultiTB ? "Chunked Zero-Disk Streaming Index (<=250GB Parts)" : "Zero-Disk Streaming Index Command"}</span>
          <button class="copy-chip" data-copy="${escapeHTML(indexCmd)}">Copy</button>
        </div>
        <pre>${escapeHTML(indexCmd)}</pre>
      </div>

      <div class="code-surface">
        <div class="code-surface-head">
          <span>Direct Pull via OpenFace CLI (Upstream Fallback)</span>
          <button class="copy-chip" data-copy="${escapeHTML(pullCmd)}">Copy</button>
        </div>
        <pre>${escapeHTML(pullCmd)}</pre>
      </div>
    `;
  }

  const hasPickle = entryHasPickle(entry);
  const hasPy = entryHasPythonCode(entry);
  const pyFiles = entryPythonFiles(entry);
  const securityBanners = [];
  if (!entry.verified_org) {
    securityBanners.push(`
      <div class="security-banner sb-warn">
        <strong>⚠ Community / Unverified Organization</strong>
        <span>Hash-Verified confirms files match the upstream Git commit, not publisher identity. Verify this author before loading weights.</span>
      </div>
    `);
  }
  if (hasPickle) {
    const pkList = (m.security?.pickle_files || []).slice(0, 4).map((p) => `<code>${escapeHTML(p)}</code>`).join(", ");
    securityBanners.push(`
      <div class="security-banner sb-danger">
        <strong>⚠ Legacy Pickle Weights Detected</strong>
        <span>Contains executable pickle serialization files (${pkList || ".bin/.pt/.pkl"}). Prefer <code>.safetensors</code> or <code>.gguf</code> when available.</span>
      </div>
    `);
  }
  if (hasPy) {
    const pyList = pyFiles.slice(0, 5).map((p) => `<code>${escapeHTML(p)}</code>`).join(", ");
    const pyMore = pyFiles.length > 5 ? ` (+${pyFiles.length - 5} more)` : "";
    securityBanners.push(`
      <div class="security-banner sb-warn">
        <strong>⚠ Custom Python Code Detected (<code>trust_remote_code</code>)</strong>
        <span>Includes ${pyFiles.length} Python file${pyFiles.length === 1 ? "" : "s"}: ${pyList}${pyMore}. Inspect code in the Files tab before running with <code>trust_remote_code=True</code>.</span>
      </div>
    `);
  }

  const safetyLabels = [];
  if (hasPickle) safetyLabels.push("Pickle");
  if (hasPy) safetyLabels.push("Custom .py");
  const safetySummary = safetyLabels.length ? safetyLabels.join(" + ") : "Safe";

  $("#drawer-body").innerHTML = `
    <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">
      ${renderOrgBadge(entry, true)}
      ${entry.has_torrent_blob ? `<span class="tag-chip tag-safe">Hash-Verified</span>` : ""}
      ${renderSecurityChips(entry)}
    </div>
    <p class="subcopy">${escapeHTML(m.summary || "Tracked under OpenFace Canonical Packing Spec v1.")}</p>

    ${securityBanners.join("")}

    <div class="drawer-stats">
      <div class="dstat">
        <span>Status</span>
        <div style="margin-top:3px">${renderStatusBadge(entry)}</div>
      </div>
      <div class="dstat">
        <span>${entry.has_torrent_blob ? "Verified Size" : "Est. Size"}</span>
        <strong>${formatBytes(m.total_size_bytes)}</strong>
      </div>
      <div class="dstat">
        <span>License &amp; Safety</span>
        <strong>${escapeHTML(m.license || "unknown")} · ${escapeHTML(safetySummary)}</strong>
      </div>
    </div>

    ${mainPanel}
  `;

  const tabBar = $("#drawer-cmd-tabs");
  if (tabBar) {
    tabBar.addEventListener("click", (e) => {
      const btn = e.target.closest(".dtab");
      if (!btn) return;
      $$("#drawer-cmd-tabs .dtab").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      ["pull", "files", "hf", "bt"].forEach((k) => {
        $(`#dpanel-${k}`)?.classList.toggle("hidden", k !== btn.dataset.dtab);
      });
    });
  }

  const seedToggle = $("#drawer-pull-seed-toggle");
  if (seedToggle) {
    seedToggle.addEventListener("change", () => {
      state.drawerPullSeed = seedToggle.checked;
      const nextCmd = buildPullCommand(m, origin, state.drawerPullSeed);
      const pre = $("#drawer-pull-pre");
      const copyBtn = $("#drawer-pull-copy");
      if (pre) pre.textContent = nextCmd;
      if (copyBtn) copyBtn.dataset.copy = nextCmd;
    });
  }

  let fileShowAll = false;
  const rerenderFiles = () => {
    const q = $("#drawer-file-search")?.value || "";
    const out = renderFileBrowserRows(m, files, q, fileShowAll);
    const listEl = $("#drawer-file-list");
    const cntEl = $("#drawer-file-count");
    const moreBtn = $("#drawer-file-more");
    if (listEl) listEl.innerHTML = out.html;
    if (cntEl) cntEl.textContent = out.countText;
    if (moreBtn) {
      moreBtn.classList.toggle("hidden", !out.hasMore);
      if (out.hasMore) moreBtn.textContent = `Show all matching files (${out.remaining} more)`;
    }
  };

  $("#drawer-file-search")?.addEventListener("input", () => {
    fileShowAll = false;
    rerenderFiles();
  });
  $("#drawer-file-more")?.addEventListener("click", () => {
    fileShowAll = true;
    rerenderFiles();
  });
  $("#drawer-file-list")?.addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-copy-sha]");
    if (!btn) return;
    copyText(btn.dataset.copySha, "SHA-256 digest copied");
  });

  const qBtn = $("#drawer-queue-btn");
  if (qBtn) {
    qBtn.addEventListener("click", () => queueRepoForIndexing(entry));
  }

  $("#drawer-body").querySelectorAll("[data-copy]").forEach((btn) => {
    btn.addEventListener("click", () => copyText(btn.dataset.copy, "Copied to clipboard"));
  });

  if (needsFullFiles) {
    const subQS = m.subset ? `?subset=${encodeURIComponent(m.subset)}` : "";
    const reqRepo = state.openRepo;
    const reqSub = state.openSubset;
    fetch(`/api/v1/repos/${encodeURIComponent(m.repo_type || "model")}/${m.repo_id}${subQS}`)
      .then((res) => (res.ok ? res.json() : null))
      .then((full) => {
        if (!full || !full.manifest) return;
        state.fullEntryCache.set(cacheKey, full);
        if (state.openRepo !== reqRepo || state.openSubset !== reqSub) return;
        files = Array.isArray(full.manifest.files) ? full.manifest.files : [];
        rerenderFiles();
        const mfPre = $("#drawer-manifest-json");
        if (mfPre) mfPre.textContent = JSON.stringify(full.manifest, null, 2);
      })
      .catch(() => {
        const listEl = $("#drawer-file-list");
        if (listEl && !files.length) {
          listEl.innerHTML = `<div class="empty-state-sm">Could not load full file manifest.</div>`;
        }
      });
  }

  $("#drawer-backdrop").classList.remove("hidden");
  $("#asset-drawer").classList.remove("hidden");
}

async function openRepoFromURL() {
  if (!state.openRepo) return;
  const parts = state.openRepo.split("/");
  if (parts.length < 3) return;
  const repoType = parts[0] === "dataset" ? "dataset" : "model";
  const repoID = parts.slice(1).join("/");
  const subQS = state.openSubset ? `?subset=${encodeURIComponent(state.openSubset)}` : "";
  try {
    const res = await fetch(`/api/v1/repos/${repoType}/${repoID}${subQS}`);
    if (!res.ok) return;
    const entry = await res.json();
    if (entry && entry.manifest && entry.manifest.repo_id) {
      openAssetDrawer(entry, false);
    }
  } catch (err) {
    console.error("deep-link repo fetch error", err);
  }
}

function openCryptoDrawer() {
  const c = state.siteConfig.crypto || {};
  $("#drawer-share-btn")?.classList.add("hidden");
  $("#drawer-kicker").textContent = "DIRECT ARCHIVAL FUNDING";
  $("#drawer-title").textContent = "Crypto Donation Addresses";
  const blocks = [];
  if (c.btc) blocks.push(`<div class="code-surface"><div class="code-surface-head"><span>Bitcoin (BTC · Taproot)</span><button class="copy-chip" data-copy="${escapeHTML(c.btc)}">Copy</button></div><pre>${escapeHTML(c.btc)}</pre></div>`);
  if (c.eth) blocks.push(`<div class="code-surface"><div class="code-surface-head"><span>Ethereum / EVM (ETH / USDC)</span><button class="copy-chip" data-copy="${escapeHTML(c.eth)}">Copy</button></div><pre>${escapeHTML(c.eth)}</pre></div>`);
  if (c.sol) blocks.push(`<div class="code-surface"><div class="code-surface-head"><span>Solana (SOL / USDC)</span><button class="copy-chip" data-copy="${escapeHTML(c.sol)}">Copy</button></div><pre>${escapeHTML(c.sol)}</pre></div>`);
  if (c.xmr) blocks.push(`<div class="code-surface"><div class="code-surface-head"><span>Monero (XMR)</span><button class="copy-chip" data-copy="${escapeHTML(c.xmr)}">Copy</button></div><pre>${escapeHTML(c.xmr)}</pre></div>`);

  $("#drawer-body").innerHTML = `
    <p class="subcopy">100% of donations fund bandwidth, trackers, and open archival infrastructure.</p>
    ${blocks.join("")}
  `;
  $("#drawer-body").querySelectorAll("[data-copy]").forEach((btn) => {
    btn.addEventListener("click", () => copyText(btn.dataset.copy, "Address copied"));
  });
  $("#drawer-backdrop").classList.remove("hidden");
  $("#asset-drawer").classList.remove("hidden");
}

function closeDrawer() {
  $("#drawer-backdrop").classList.add("hidden");
  $("#asset-drawer").classList.add("hidden");
  if (state.openRepo) {
    state.openRepo = "";
    state.openSubset = "";
    writeExploreStateToURL();
  }
}

/* ================= LIVE STORAGE PLEDGE PLANNER ================= */
function renderContributeCommands() {
  const origin = window.location.origin;
  const apiImage = state.siteConfig.api_docker_image || "ghcr.io/openface-ai/openface-api:latest";

  const contribEl = $("#contrib-seeder-cmd");
  const contribLbl = $("#contrib-seeder-label");
  if (contribEl && contribLbl) {
    const budget = normalizeBudgetLabel(state.contribBudget);
    const seederImage = state.siteConfig.docker_image || "ghcr.io/openface-ai/openface-seeder:latest";
    if (state.contribRuntime === "native") {
      contribLbl.textContent = "Native Static Seeder Binary (No Docker)";
      contribEl.textContent =
`curl -fsSL ${origin}/install.sh | OPENFACE_BINS="openface openface-seeder" sh
openface-seeder --api ${origin} --data-dir ~/.openface-seeder --budget ${budget}`;
    } else if (state.contribRuntime === "watchdir") {
      contribLbl.textContent = "Watch-Dir Handoff (qBittorrent / Transmission / aria2c)";
      contribEl.textContent =
`docker run -d --name openface-seeder --restart unless-stopped \\
  --security-opt no-new-privileges:true \\
  -v openface-data:/data -v /path/to/torrent-watch:/data/watch \\
  -e OPENFACE_API=${origin} -e STORAGE_BUDGET=${budget} \\
  -e ENABLE_P2P=false ${seederImage}`;
    } else {
      contribLbl.textContent = "Auto-Healing Docker Seeder (Multi-Arch amd64/arm64)";
      const apiFlag = origin && origin !== "https://openface.co" ? `-e OPENFACE_API=${origin} ` : "";
      contribEl.textContent =
`docker run -d --name openface-seeder --restart unless-stopped \\
  --security-opt no-new-privileges:true \\
  -v openface-data:/data -p 6881:6881/tcp -p 6881:6881/udp \\
  ${apiFlag}-e STORAGE_BUDGET=${budget} ${seederImage}`;
    }
  }

  const cacheEl = $("#cache-cmd");
  const cacheLbl = $("#cache-cmd-label");
  if (cacheEl && cacheLbl) {
    if (state.cacheMode === "dryrun") {
      cacheLbl.textContent = "Preview Discovered Local HF Snapshots";
      cacheEl.textContent = `openface seed-hf-cache --dry-run`;
    } else if (state.cacheMode === "multi") {
      cacheLbl.textContent = "One Node Across Multiple HF Cache Folders";
      cacheEl.textContent =
`openface seed-hf-cache \\
  --cache-dir ~/.cache/huggingface/hub \\
  --cache-dir /mnt/nvme2/hf-cache \\
  --api ${origin} --seed`;
    } else {
      cacheLbl.textContent = "Zero-Copy Live HF Cache Seeder";
      cacheEl.textContent = `openface seed-hf-cache --api ${origin} --seed`;
    }
  }

  const mirrorEl = $("#mirror-cmd");
  const mirrorLbl = $("#mirror-cmd-label");
  if (mirrorEl && mirrorLbl) {
    if (state.mirrorMode === "native") {
      mirrorLbl.textContent = "Native Static Binary Mirror";
      mirrorEl.textContent =
`curl -fsSL ${origin}/install.sh | OPENFACE_INSTALL_ALL=1 sh
openface mirror-sync --upstream ${origin} --data-dir ./mirror
openface-api --data-dir ./mirror --upstream-mirror ${origin} --addr :8080`;
    } else {
      mirrorLbl.textContent = "Auto-Syncing Docker Mirror (JSONL + .torrents)";
      mirrorEl.textContent =
`docker run -d --name openface-mirror --restart unless-stopped \\
  --security-opt no-new-privileges:true \\
  -p 8080:8080 -v openface-mirror:/data \\
  -e OPENFACE_UPSTREAM_MIRROR=${origin} \\
  ${apiImage}`;
    }
  }

  const instEl = $("#install-cmd");
  const instLbl = $("#install-cmd-label");
  if (instEl && instLbl) {
    if (state.installMode === "all") {
      instLbl.textContent = "Install CLI + Seeder + Mirror API (SHA-256 Verified)";
      instEl.textContent = `curl -fsSL ${origin}/install.sh | OPENFACE_INSTALL_ALL=1 sh`;
    } else {
      instLbl.textContent = "SHA-256 Verified Install Script";
      instEl.textContent = `curl -fsSL ${origin}/install.sh | sh`;
    }
  }

  const workerEl = $("#worker-cmd");
  if (workerEl) {
    workerEl.textContent =
`openface keygen --out witness.key
openface worker --api ${origin} --webseed-gateway ${origin} --sign-key witness.key --witness-id my-node`;
  }
}

function renderRescuePlanner() {
  const budgetLabel = normalizeBudgetLabel(state.budget);
  const budgetBytes = parseBudgetBytes(budgetLabel) || 500e9;
  const strategy = budgetBytes >= 15e12 ? "tier0-only" : "endangered-first";
  const api = window.location.origin;
  const region = state.region || "global";
  const image = state.siteConfig.docker_image || "ghcr.io/openface-ai/openface-seeder:latest";

  const cmdLabel = $("#planner-cmd-label");
  const cmdPre = $("#seeder-docker-cmd");
  if (state.plannerRuntime === "native") {
    if (cmdLabel) cmdLabel.textContent = "Native Static Seeder Binary (No Docker)";
    if (cmdPre) {
      cmdPre.textContent =
`curl -fsSL ${api}/install.sh | OPENFACE_BINS="openface openface-seeder" sh
openface-seeder --api ${api} --data-dir ~/.openface-seeder \\
  --budget ${budgetLabel} --strategy ${strategy} --region ${region}`;
    }
  } else if (state.plannerRuntime === "watchdir") {
    if (cmdLabel) cmdLabel.textContent = "Watch-Dir Handoff (qBittorrent / Transmission / aria2c)";
    if (cmdPre) {
      cmdPre.textContent =
`docker run -d --name openface-seeder --restart unless-stopped \\
  --security-opt no-new-privileges:true \\
  -v openface-data:/data -v /path/to/torrent-watch:/data/watch \\
  -e OPENFACE_API=${api} -e STORAGE_BUDGET=${budgetLabel} \\
  -e STRATEGY=${strategy} -e OPENFACE_REGION=${region} \\
  -e ENABLE_P2P=false ${image}`;
    }
  } else {
    if (cmdLabel) cmdLabel.textContent = "Auto-Healing Docker Seeder (Multi-Arch amd64/arm64)";
    if (cmdPre) {
      cmdPre.textContent =
`docker run -d --name openface-seeder --restart unless-stopped \\
  --security-opt no-new-privileges:true \\
  -v openface-data:/data -p 6881:6881/tcp -p 6881:6881/udp \\
  -e OPENFACE_API=${api} -e STORAGE_BUDGET=${budgetLabel} \\
  -e STRATEGY=${strategy} -e OPENFACE_REGION=${region} \\
  -e ENABLE_REBALANCE=true ${image}`;
    }
  }

  // Simulate truthful real seeder behavior:
  // 1) Active immediately: verified archives (.torrent present) fit first (full or piece-aligned slice).
  // 2) Upcoming growth: unindexed Noah's Ark targets auto-adopted later as workers index them up to the cap.
  let activeUsed = 0;
  let projectedUsed = 0;
  const picked = [];
  const allowPartialSlices = state.plannerRuntime !== "watchdir";

  const verifiedEntries = state.allEntries.filter((e) => e.has_torrent_blob);
  const targetEntries = state.allEntries.filter((e) => !e.has_torrent_blob);

  for (const entry of verifiedEntries) {
    if (strategy === "tier0-only" && entry.manifest.tier !== 0) continue;
    const sz = entry.manifest.total_size_bytes || 0;
    const rem = budgetBytes - activeUsed;
    if (sz > 0 && sz <= rem) {
      picked.push({ entry, mode: "full", bytes: sz, sliceCount: 0, totalSlices: entry.slice_health?.total_slices || 1 });
      activeUsed += sz;
    } else if (allowPartialSlices && entry.slice_health?.slices?.length > 1 && rem > 0) {
      const sortedSlices = [...entry.slice_health.slices].sort((a, b) => (a.seeder_count || 0) - (b.seeder_count || 0));
      let sliceBytes = 0;
      let count = 0;
      for (const sl of sortedSlices) {
        if (sl.size_bytes > 0 && sliceBytes + sl.size_bytes <= rem) {
          sliceBytes += sl.size_bytes;
          count++;
        }
      }
      if (count > 0) {
        picked.push({ entry, mode: "slice", bytes: sliceBytes, sliceCount: count, totalSlices: entry.slice_health.total_slices });
        activeUsed += sliceBytes;
      }
    }
  }

  projectedUsed = activeUsed;
  for (const entry of targetEntries) {
    if (strategy === "tier0-only" && entry.manifest.tier !== 0) continue;
    const sz = entry.manifest.total_size_bytes || 0;
    const rem = budgetBytes - projectedUsed;
    if (sz > 0 && sz <= rem) {
      picked.push({ entry, mode: "upcoming", bytes: sz, sliceCount: 0, totalSlices: 1 });
      projectedUsed += sz;
    }
  }

  const verifiedFull = picked.filter((p) => p.entry.has_torrent_blob && p.mode === "full").length;
  const verifiedSlices = picked.filter((p) => p.entry.has_torrent_blob && p.mode === "slice").length;
  const upcomingCount = picked.filter((p) => !p.entry.has_torrent_blob).length;
  const sliceNote = verifiedSlices > 0 ? ` + ${verifiedSlices} partial-slice` : "";
  const upcomingNote = upcomingCount > 0
    ? ` Plus headroom for <strong>${upcomingCount} upcoming Tier-0 targets</strong> (up to ${formatBytes(projectedUsed)}) as they finish indexing.`
    : "";

  $("#planner-summary").innerHTML = `Your <strong>${escapeHTML(budgetLabel)}</strong> pledge immediately seeds <strong>${verifiedFull} verified ${verifiedFull === 1 ? "archive" : "archives"}${sliceNote}</strong> using <strong>${formatBytes(activeUsed)}</strong> of disk today.${upcomingNote} ${allowPartialSlices ? "Multi-TB archives exceeding remaining budget automatically adopt piece-aligned slices." : "Watch-dir mode only drops whole archives that fit within budget."}`;
  $("#planner-utilization").textContent = `${formatBytes(activeUsed)} active now · ${budgetLabel} cap`;

  if (!picked.length) {
    $("#planner-rescue-list").innerHTML = `<div class="empty-state-sm">Increase storage pledge (or verify smaller archives) to adopt full or sliced models.</div>`;
    return;
  }

  $("#planner-rescue-list").innerHTML = picked.map(({ entry: e, mode, bytes, sliceCount, totalSlices }) => {
    const dot = e.has_torrent_blob ? "dot-safe" : "dot-warn";
    const statusTxt = !e.has_torrent_blob
      ? "upcoming target"
      : mode === "slice"
      ? `${sliceCount}/${totalSlices} slices`
      : seederLabel(e.seeder_count);
    const label = e.manifest.subset ? `${e.manifest.repo_id} [${e.manifest.subset}]` : e.manifest.repo_id;
    return `
      <div class="rescue-item">
        <div style="display:flex;align-items:center;gap:8px;min-width:0;">
          <span class="dot ${dot}"></span>
          <strong style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHTML(label)}</strong>
        </div>
        <span class="mono-meta">${formatBytes(bytes)} · ${statusTxt}</span>
      </div>
    `;
  }).join("");
}

/* ================= ARCHIVE QUEUE ================= */
async function fetchArchiveJobs() {
  try {
    const res = await fetch("/api/v1/archive/jobs");
    const data = await res.json();
    const items = data.items || [];
    $("#queue-count").textContent = `${items.length} ${items.length === 1 ? "job" : "jobs"}`;
    if (!items.length) {
      $("#archive-queue-list").innerHTML = `<div class="empty-state-sm">Queue is clear. Submit any public Hugging Face repo on the left to enqueue it.</div>`;
      return;
    }
    $("#archive-queue-list").innerHTML = items.map((j) => `
      <div class="queue-row">
        <div>
          <strong style="font-family:var(--mono);font-size:0.84rem;">${escapeHTML(j.repo_id)}</strong>
          <div class="subcopy-sm">${escapeHTML(j.repo_type)} @ ${escapeHTML(j.revision)}${j.error ? " · " + escapeHTML(j.error) : ""}</div>
        </div>
        <span class="mono-pill">${escapeHTML(j.status)}</span>
      </div>
    `).join("");
  } catch (err) {
    console.error("jobs error", err);
  }
}

/* ================= WIRE EVENTS ================= */
function wireEvents() {
  $("#theme-toggle")?.addEventListener("click", () => {
    const next = getCurrentTheme() === "light" ? "dark" : "light";
    applyTheme(next, true);
  });

  $$(".nav-tab").forEach((btn) => btn.addEventListener("click", () => switchView(btn.dataset.view)));
  $$("[data-view-link]").forEach((el) => {
    el.addEventListener("click", (e) => {
      e.preventDefault();
      switchView(el.dataset.viewLink);
    });
  });

  $$(".qtab").forEach((btn) => {
    btn.addEventListener("click", () => {
      $$(".qtab").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      $("#quick-cmd-text").textContent = btn.dataset.qcmd;
    });
  });
  $("#copy-quick-cmd").addEventListener("click", () => copyText($("#quick-cmd-text").textContent, "Command copied"));
  $("#copy-contrib-seeder-cmd")?.addEventListener("click", () => copyText($("#contrib-seeder-cmd").textContent, "Seeder command copied"));
  $("#copy-docker-cmd").addEventListener("click", () => copyText($("#seeder-docker-cmd").textContent, "Docker seeder command copied"));
  $("#copy-cache-cmd").addEventListener("click", () => copyText($("#cache-cmd").textContent, "Cache seeder command copied"));
  $("#copy-worker-cmd").addEventListener("click", () => copyText($("#worker-cmd").textContent, "Worker command copied"));
  $("#copy-mirror-cmd").addEventListener("click", () => copyText($("#mirror-cmd").textContent, "Mirror command copied"));
  $("#copy-install-cmd").addEventListener("click", () => copyText($("#install-cmd").textContent, "Installer command copied"));
  const agentPromptText = () => ($("#agent-prompt-text")?.textContent || "").replace(/https:\/\/openface\.co/g, window.location.origin);
  $("#copy-agent-prompt")?.addEventListener("click", () => copyText(agentPromptText(), "Agent setup prompt copied"));
  $("#copy-agent-prompt-inline")?.addEventListener("click", () => copyText(agentPromptText(), "Agent setup prompt copied"));

  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && document.activeElement.tagName !== "INPUT" && document.activeElement.tagName !== "TEXTAREA") {
      e.preventDefault();
      if (state.view !== "explore") switchView("explore");
      $("#hero-search").focus();
    } else if (e.key === "Escape") {
      closeDrawer();
    }
  });

  $("#hero-search").addEventListener("input", (e) => {
    clearTimeout(searchTimer);
    const val = e.target.value.trim();
    $("#search-clear-btn")?.classList.toggle("hidden", !val);
    if (val === state.q) return;
    searchTimer = setTimeout(() => {
      if (val === state.q) return;
      state.q = val;
      state.page = 1;
      if (!state.userPickedSort) {
        state.sort = val ? "relevance" : "endangered";
        if ($("#sort-select")) $("#sort-select").value = state.sort;
      }
      fetchRepos();
    }, 220);
  });

  $("#search-clear-btn")?.addEventListener("click", () => {
    clearTimeout(searchTimer);
    state.q = "";
    state.page = 1;
    if (!state.userPickedSort) state.sort = "endangered";
    syncExploreControlsUI();
    fetchRepos();
    $("#hero-search")?.focus();
  });

  $("#reset-filters-btn")?.addEventListener("click", resetExploreFilters);

  $("#active-filter-pills")?.addEventListener("click", (e) => {
    const pill = e.target.closest("button[data-clear-filter]");
    if (!pill) return;
    const k = pill.dataset.clearFilter;
    if (k === "org") state.org = "";
    else if (k === "size") state.size = "";
    else if (k === "format") state.format = "";
    else if (k === "tag") state.tag = "";
    else if (k === "license") state.license = "";
    else if (k === "health") state.health = "";
    state.page = 1;
    syncExploreControlsUI();
    fetchRepos();
  });

  $("#tag-filter-bar")?.addEventListener("click", (e) => {
    const chip = e.target.closest(".topic-chip");
    if (!chip) return;
    const tag = chip.dataset.tag || "";
    state.tag = state.tag === tag ? "" : tag;
    state.page = 1;
    fetchRepos();
  });

  $("#status-filters").addEventListener("click", (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn) return;
    $$("#status-filters .seg-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.status = btn.dataset.status;
    state.page = 1;
    fetchRepos();
  });

  $("#type-filters").addEventListener("click", (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn) return;
    $$("#type-filters .seg-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.type = btn.dataset.type;
    state.page = 1;
    fetchRepos();
  });

  $("#size-select")?.addEventListener("change", (e) => {
    state.size = e.target.value;
    state.page = 1;
    fetchRepos();
  });

  $("#format-select")?.addEventListener("change", (e) => {
    state.format = e.target.value;
    state.page = 1;
    fetchRepos();
  });

  $("#tier-select").addEventListener("change", (e) => {
    state.tier = e.target.value;
    state.page = 1;
    fetchRepos();
  });

  $("#license-select")?.addEventListener("change", (e) => {
    state.license = e.target.value;
    state.page = 1;
    fetchRepos();
  });

  $("#health-select")?.addEventListener("change", (e) => {
    state.health = e.target.value;
    state.page = 1;
    fetchRepos();
  });

  $("#sort-select").addEventListener("change", (e) => {
    state.sort = e.target.value;
    state.userPickedSort = true;
    state.page = 1;
    fetchRepos();
  });

  $("#pagination-pages")?.addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-page]");
    if (!btn || btn.disabled) return;
    const nextPage = parseInt(btn.dataset.page, 10);
    if (!Number.isFinite(nextPage) || nextPage < 1 || nextPage > state.totalPages || nextPage === state.page) return;
    state.page = nextPage;
    fetchRepos(true);
  });

  $("#page-size-select")?.addEventListener("change", (e) => {
    const nextLimit = parseInt(e.target.value, 10);
    if (![25, 50, 100].includes(nextLimit)) return;
    state.limit = nextLimit;
    state.page = 1;
    fetchRepos();
  });

  $("#layout-toggle").addEventListener("click", (e) => {
    const btn = e.target.closest(".seg-btn");
    if (!btn) return;
    $$("#layout-toggle .seg-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.layout = btn.dataset.layout;
    renderCatalog();
  });

  $("#catalog-container").addEventListener("click", (e) => {
    const orgBtn = e.target.closest("button[data-org]");
    if (orgBtn) {
      e.stopPropagation();
      const org = orgBtn.dataset.org || "";
      state.org = state.org.toLowerCase() === org.toLowerCase() ? "" : org;
      state.page = 1;
      syncExploreControlsUI();
      fetchRepos();
      return;
    }
    if (e.target.closest("[data-stop-open]")) {
      e.stopPropagation();
      return;
    }
    const actBtn = e.target.closest("button[data-action]");
    if (actBtn) {
      e.stopPropagation();
      const entry = state.filteredEntries[Number(actBtn.dataset.idx)];
      if (!entry) return;
      const action = actBtn.dataset.action;
      if (action === "magnet") {
        copyText(entry.manifest.magnet_uri, `Copied Magnet URI for ${entry.manifest.repo_id}`);
      } else if (action === "pull") {
        const cmd = buildPullCommand(entry.manifest, window.location.origin, true);
        copyText(cmd, `Copied pull & seed command for ${entry.manifest.repo_id}`);
      } else if (action === "queue") {
        queueRepoForIndexing(entry);
      } else if (action === "cli-index") {
        const cmd = buildCLIIndexCommand(entry.manifest, window.location.origin);
        copyText(cmd, `Copied CLI index command for ${entry.manifest.repo_id}`);
      }
      return;
    }
    const row = e.target.closest("[data-open-idx]");
    if (row) {
      const entry = state.filteredEntries[Number(row.dataset.openIdx)];
      if (entry) openAssetDrawer(entry);
    }
  });

  $("#budget-buttons").addEventListener("click", (e) => {
    const btn = e.target.closest(".pledge-btn");
    if (!btn) return;
    $$("#budget-buttons .pledge-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.budget = btn.dataset.budget;
    const customInput = $("#custom-budget-input");
    if (customInput) customInput.value = "";
    renderRescuePlanner();
  });

  $("#custom-budget-input")?.addEventListener("input", (e) => {
    const val = e.target.value.trim();
    if (parseBudgetBytes(val) > 0) {
      $$("#budget-buttons .pledge-btn").forEach((b) => b.classList.remove("active"));
      state.budget = normalizeBudgetLabel(val);
      renderRescuePlanner();
    }
  });

  $("#planner-region-select")?.addEventListener("change", (e) => {
    state.region = e.target.value;
    renderRescuePlanner();
  });

  $("#planner-runtime-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".dtab");
    if (!btn) return;
    $$("#planner-runtime-tabs .dtab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.plannerRuntime = btn.dataset.runtime;
    renderRescuePlanner();
  });

  $("#contrib-budget-buttons")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".pledge-btn");
    if (!btn) return;
    $$("#contrib-budget-buttons .pledge-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.contribBudget = btn.dataset.cbudget;
    renderContributeCommands();
  });

  $("#contrib-runtime-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".dtab");
    if (!btn) return;
    $$("#contrib-runtime-tabs .dtab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.contribRuntime = btn.dataset.cruntime;
    renderContributeCommands();
  });

  $("#cache-mode-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".dtab");
    if (!btn) return;
    $$("#cache-mode-tabs .dtab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.cacheMode = btn.dataset.cacheMode;
    renderContributeCommands();
  });

  $("#mirror-mode-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".dtab");
    if (!btn) return;
    $$("#mirror-mode-tabs .dtab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.mirrorMode = btn.dataset.mirrorMode;
    renderContributeCommands();
  });

  $("#install-mode-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest(".dtab");
    if (!btn) return;
    $$("#install-mode-tabs .dtab").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.installMode = btn.dataset.installMode;
    renderContributeCommands();
  });

  $("#archive-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const fb = $("#archive-feedback");
    const repoInput = $("#archive-input").value.trim();
    const repoType = $("#archive-type").value;
    const rev = $("#archive-rev").value.trim() || "main";
    fb.style.color = "var(--text-secondary)";
    fb.textContent = "Submitting to archival queue...";
    try {
      const res = await fetch("/api/v1/archive/jobs", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ repo_url: repoInput, repo_type: repoType, revision: rev, submitted_by: "web-studio" }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Submission failed");
      fb.style.color = "var(--safe)";
      fb.textContent = `Queued ${data.repo_id} (${data.repo_type}@${data.revision}) — job #${data.id}`;
      $("#archive-input").value = "";
      fetchArchiveJobs();
      fetchStats();
    } catch (err) {
      fb.style.color = "var(--danger)";
      fb.textContent = err.message;
    }
  });

  $("#close-drawer").addEventListener("click", closeDrawer);
  $("#drawer-backdrop").addEventListener("click", closeDrawer);
}

document.addEventListener("DOMContentLoaded", () => {
  applyTheme(getCurrentTheme(), false);
  if (window.matchMedia) {
    const mq = window.matchMedia("(prefers-color-scheme: light)");
    const onSystemThemeChange = (ev) => {
      try {
        const saved = localStorage.getItem("openface-theme");
        if (saved === "light" || saved === "dark") return;
      } catch {
        // Ignore storage restrictions
      }
      applyTheme(ev.matches ? "light" : "dark", false);
    };
    if (mq.addEventListener) mq.addEventListener("change", onSystemThemeChange);
  }
  requestAnimationFrame(() => document.documentElement.classList.add("theme-ready"));
  readExploreStateFromURL();
  wireEvents();
  syncExploreControlsUI();
  window.addEventListener("hashchange", syncViewFromHash);
  window.addEventListener("popstate", () => {
    readExploreStateFromURL();
    syncExploreControlsUI();
    syncViewFromHash();
    fetchRepos();
    if (state.openRepo) {
      openRepoFromURL();
    } else {
      $("#drawer-backdrop")?.classList.add("hidden");
      $("#asset-drawer")?.classList.add("hidden");
    }
  });
  syncViewFromHash();
  loadSiteConfig();
  fetchStats();
  fetchRepos();
  openRepoFromURL();
  fetchAllEntriesForPlanner();
  fetchArchiveJobs();
});
