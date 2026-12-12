const state = {
  view: "home", // "home", "models", "datasets", "repo", "swarm", "archive", "node"
  type: "model", // "model" or "dataset" when in Explore
  q: "",
  status: "",
  tier: "-1",
  license: "",
  health: "",
  tag: "",
  org: "",
  format: "",
  size: "",
  sort: "endangered",
  userPickedSort: false,
  page: 1,
  limit: 25,
  total: 0,
  totalPages: 1,
  layout: "cards", // "cards" or "list"
  facets: { licenses: [], tags: [] },
  lastFacetsKey: "",
  fetchSeq: 0,
  fetchAbort: null,
  filteredEntries: [],
  homeFeatured: [],
  homeEndangered: [],
  allEntries: [],
  plannerLoaded: false,
  plannerLoading: false,
  openRepo: "",
  openSubset: "",
  selectedEntry: null,
  repoTab: "overview",
  repoPullSubtab: "pull",
  repoPullSeed: true,
  repoFileShowAll: false,
  fullEntryCache: new Map(),
  budget: "500GB",
  region: "global",
  plannerRuntime: "docker",
  nodeRole: "seeder",
  nodeBudget: "500GB",
  nodeRuntime: "docker",
  cacheMode: "seed",
  mirrorMode: "docker",
  installMode: "cli",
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

const BUDGET_BYTES = { "50GB": 50e9, "100GB": 100e9, "250GB": 250e9, "500GB": 500e9, "2TB": 2e12, "20TB": 20e12 };
const SIZE_LABELS = { "lt10g": "< 10 GB", "10g-50g": "10–50 GB", "50g-250g": "50–250 GB", "gt250g": "250 GB+" };
const FORMAT_LABELS = { "gguf": "GGUF", "safetensors": "Safetensors", "parquet": "Parquet", "multimodal": "Multimodal" };
const VERIFIED_SVG = `<svg class="verified-check" width="14" height="14" viewBox="0 0 24 24" fill="currentColor" aria-label="Official Org" title="Official Org"><path d="M12 2a10 10 0 1 0 10 10A10 10 0 0 0 12 2Zm4.7 8.3-5.2 5.2a1 1 0 0 1-1.4 0l-2.8-2.8a1 1 0 1 1 1.4-1.4l2.1 2.1 4.5-4.5a1 1 0 0 1 1.4 1.4Z"/></svg>`;

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));
let searchTimer = null;
let lastModalFocusEl = null;

function escapeHTML(str) {
  return String(str || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

// POSIX shell-safe quoting: leaves clean alphanumeric/path tokens bare for readability,
// and single-quotes anything containing shell metacharacters, spaces, or quotes.
function shellQuote(raw) {
  const s = String(raw ?? "").replace(/[\r\n\0]/g, "");
  if (/^[A-Za-z0-9._/@:+-]+$/.test(s)) return s;
  return `'${s.replace(/'/g, `'\\''`)}'`;
}

function encodeRepoPath(repoID) {
  return String(repoID || "")
    .split("/")
    .filter(Boolean)
    .map((seg) => encodeURIComponent(seg))
    .join("/");
}

function buildRepoHref(m) {
  const rType = m?.repo_type === "dataset" ? "dataset" : "model";
  const rID = String(m?.repo_id || "");
  if (!rID) return "#models";
  const params = new URLSearchParams();
  params.set("repo", `${rType}/${rID}`);
  if (m?.subset) params.set("subset", String(m.subset));
  return `${window.location.pathname}?${params.toString()}`;
}

function formatBytes(bytes) {
  if (!bytes || bytes <= 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB", "PB"];
  const i = Math.min(Math.floor(Math.log(bytes) / Math.log(1000)), units.length - 1);
  return `${(bytes / Math.pow(1000, i)).toFixed(i >= 3 ? 1 : 0)} ${units[i]}`;
}

function formatPieceSize(bytes) {
  if (!bytes || bytes <= 0) return "";
  if (bytes >= 1024 * 1024) return `${Math.round(bytes / (1024 * 1024))} MiB`;
  if (bytes >= 1024) return `${Math.round(bytes / 1024)} KiB`;
  return `${bytes} B`;
}

function seederLabel(n) {
  return `${n} ${n === 1 ? "seeder" : "seeders"}`;
}

function parseBudgetBytes(raw) {
  const s = String(raw || "").trim().toUpperCase().replace(/\s+/g, "");
  if (BUDGET_BYTES[s]) return BUDGET_BYTES[s];
  const m = s.match(/^(\d+(?:\.\d+)?)(MB|GB|TB|PB)$/);
  if (!m) return 0;
  const mult = { MB: 1e6, GB: 1e9, TB: 1e12, PB: 1e15 }[m[2]] || 0;
  const n = parseFloat(m[1]);
  return n > 0 ? Math.floor(n * mult) : 0;
}

function normalizeBudgetLabel(raw) {
  const s = String(raw || "").trim().toUpperCase().replace(/\s+/g, "");
  return /^\d+(?:\.\d+)?(MB|GB|TB|PB)$/.test(s) ? s : "500GB";
}

function safeHTTPSURL(raw) {
  const s = String(raw || "").trim();
  return /^https:\/\/[^\s"'<>]+$/i.test(s) ? s : "";
}

function showToast(msg) {
  const t = $("#toast");
  if (!t) return;
  t.textContent = msg;
  t.classList.remove("hidden");
  clearTimeout(window.__toastTimer);
  window.__toastTimer = setTimeout(() => t.classList.add("hidden"), 2400);
}

async function copyText(text, label = "Copied to clipboard") {
  const val = String(text ?? "");
  try {
    if (navigator.clipboard && typeof navigator.clipboard.writeText === "function" && window.isSecureContext) {
      await navigator.clipboard.writeText(val);
      showToast(label);
      return;
    }
  } catch {}
  // Fallback for Tor .onion and plain-HTTP mirrors where navigator.clipboard is unavailable.
  try {
    const ta = document.createElement("textarea");
    ta.value = val;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.top = "-9999px";
    ta.style.opacity = "0";
    document.body.appendChild(ta);
    ta.focus();
    ta.select();
    const ok = document.execCommand && document.execCommand("copy");
    document.body.removeChild(ta);
    if (ok) {
      showToast(label);
      return;
    }
  } catch {}
  showToast("Copy failed — select manually");
}

/* ==================== THEME (SYSTEM + MANUAL TOGGLE) ==================== */
function getCurrentTheme() {
  return document.documentElement.getAttribute("data-theme") === "light" ? "light" : "dark";
}

function applyTheme(theme, persist = true) {
  const next = theme === "light" ? "light" : "dark";
  document.documentElement.setAttribute("data-theme", next);
  const meta = document.querySelector('meta[name="theme-color"]');
  if (meta) meta.setAttribute("content", next === "light" ? "#f8f9fb" : "#09090b");
  const btn = $("#theme-toggle");
  if (btn) {
    const label = next === "light" ? "Switch to dark theme" : "Switch to light theme";
    btn.setAttribute("aria-label", label);
    btn.setAttribute("title", label);
    btn.setAttribute("aria-pressed", String(next === "light"));
  }
  if (persist) {
    try { localStorage.setItem("openface-theme", next); } catch {}
  }
}

/* ==================== SAFE HISTORY & URL STATE ==================== */
function safeUpdateHistoryURL(nextURL, push = false) {
  if (!window.history) return;
  const currentURL = window.location.pathname + window.location.search + window.location.hash;
  if (nextURL === currentURL) return;
  try {
    if (push && typeof window.history.pushState === "function") {
      window.history.pushState(null, "", nextURL);
    } else if (typeof window.history.replaceState === "function") {
      window.history.replaceState(null, "", nextURL);
    }
  } catch {}
}

function updateDocumentTitle() {
  const base = "OpenFace";
  if (state.view === "repo" && state.selectedEntry?.manifest?.repo_id) {
    const m = state.selectedEntry.manifest;
    document.title = `${m.repo_id}${m.subset ? ` [${m.subset}]` : ""} — ${base}`;
  } else if (state.view === "models") {
    document.title = state.q ? `${state.q} · Models — ${base}` : `Models — ${base}`;
  } else if (state.view === "datasets") {
    document.title = state.q ? `${state.q} · Datasets — ${base}` : `Datasets — ${base}`;
  } else if (state.view === "swarm") {
    document.title = `Swarm Health & Pledge Simulator — ${base}`;
  } else if (state.view === "archive") {
    document.title = `Archive Queue — ${base}`;
  } else if (state.view === "node") {
    document.title = `Run a Node — ${base}`;
  } else {
    document.title = "OpenFace — The Permanent Archive for Open-Source AI";
  }
}

function writeURLState(push = false) {
  const params = new URLSearchParams();
  if (state.view === "repo" && state.openRepo) {
    params.set("repo", state.openRepo);
    if (state.openSubset) params.set("subset", state.openSubset);
  } else if (state.view === "models" || state.view === "datasets") {
    if (state.q) params.set("q", state.q);
    if (state.status) params.set("status", state.status);
    if (state.type === "dataset") params.set("type", "dataset");
    if (state.tier !== "-1") params.set("tier", state.tier);
    if (state.license) params.set("license", state.license);
    if (state.health) params.set("health", state.health);
    if (state.tag) params.set("tag", state.tag);
    if (state.org) params.set("org", state.org);
    if (state.format) params.set("format", state.format);
    if (state.size) params.set("size", state.size);
    if (state.userPickedSort && state.sort !== "endangered") params.set("sort", state.sort);
    if (state.page > 1) params.set("page", String(state.page));
    if (state.limit !== 25) params.set("limit", String(state.limit));
  }
  const qs = params.toString();
  const hash = (state.view === "home" || state.view === "repo") ? "" : `#${state.view}`;
  safeUpdateHistoryURL(window.location.pathname + (qs ? `?${qs}` : "") + hash, push);
  updateDocumentTitle();
}

function readInitialURLState() {
  const params = new URLSearchParams(window.location.search);
  state.q = (params.get("q") || "").trim();
  const st = (params.get("status") || "").toLowerCase();
  state.status = st === "verified" || st === "target" ? st : "";
  const tp = (params.get("type") || "").toLowerCase();
  state.type = tp === "dataset" ? "dataset" : "model";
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

  // Decide initial view cleanly (backward-compatible with #explore, #contribute, ?repo=, ?q=)
  const rawHash = (window.location.hash || "").replace(/^#/, "").toLowerCase();
  if (state.openRepo) {
    state.view = "repo";
  } else if (rawHash === "models" || rawHash === "explore") {
    state.view = state.type === "dataset" ? "datasets" : "models";
  } else if (rawHash === "datasets") {
    state.view = "datasets";
    state.type = "dataset";
  } else if (rawHash === "swarm") {
    state.view = "swarm";
  } else if (rawHash === "archive") {
    state.view = "archive";
  } else if (rawHash === "node" || rawHash === "contribute") {
    state.view = "node";
  } else if (hasExploreParams(params)) {
    state.view = state.type === "dataset" ? "datasets" : "models";
  } else {
    state.view = "home";
  }
}

function hasExploreParams(params) {
  for (const k of ["q", "status", "type", "tier", "license", "health", "tag", "org", "format", "size", "page", "sort"]) {
    if (params.get(k)) return true;
  }
  return false;
}

function navigate(view, opts = {}) {
  if (view === "explore") view = "models";
  if (view === "contribute") view = "node";
  if (!["home", "models", "datasets", "repo", "swarm", "archive", "node"].includes(view)) view = "home";

  const prevType = state.type;
  state.view = view;
  if (view === "models") state.type = "model";
  if (view === "datasets") state.type = "dataset";
  if (opts.role) state.nodeRole = opts.role;
  if (view !== "repo") {
    state.openRepo = "";
    state.openSubset = "";
  }

  $$(".view").forEach((el) => el.classList.remove("active"));
  const targetId = (view === "models" || view === "datasets") ? "view-explore" : `view-${view}`;
  $(`#${targetId}`)?.classList.add("active");

  $$(".nav-link").forEach((btn) => {
    const active = btn.dataset.nav === view || (view === "repo" && btn.dataset.nav === (state.type === "dataset" ? "datasets" : "models"));
    btn.classList.toggle("active", active);
    btn.setAttribute("aria-selected", String(active));
  });

  if (!opts.skipURL) writeURLState(!opts.replaceHistory);
  else updateDocumentTitle();

  if (opts.scroll === "support") {
    renderNodeRole();
    setTimeout(() => $("#support-panel")?.scrollIntoView({ behavior: "smooth", block: "start" }), 30);
  } else {
    window.scrollTo({ top: 0, behavior: "instant" });
  }

  if (view === "models" || view === "datasets") {
    if (prevType !== state.type) {
      state.page = 1;
      state.lastFacetsKey = "";
      if (state.type === "model" && state.format === "parquet") state.format = "";
      if (state.type === "dataset" && (state.format === "safetensors" || state.format === "gguf")) state.format = "";
    }
    syncExploreUI();
    fetchRepos(false, true, false);
  } else if (view === "repo") {
    renderRepoDetail();
  } else if (view === "swarm") {
    ensurePlannerEntries();
    renderRescuePlanner();
  } else if (view === "archive") {
    fetchArchiveJobs();
  } else if (view === "node") {
    renderNodeRole();
  }
}

/* ==================== SITE CONFIG & FUNDING ==================== */
async function loadSiteConfig() {
  try {
    const res = await fetch("/site-config.json");
    if (res.ok) {
      const cfg = await res.json();
      state.siteConfig = { ...state.siteConfig, ...cfg };
    }
  } catch {}
  renderFundingChannels();
  renderNodeRole();
  renderRescuePlanner();
  const origin = window.location.origin;
  const snip = $("#home-mirror-snippet");
  const copyBtn = $("#home-mirror-copy");
  const mCmd = `openface-api --upstream-mirror ${origin}`;
  if (snip) snip.textContent = mCmd;
  if (copyBtn) copyBtn.dataset.copy = mCmd;
}

function renderFundingChannels() {
  const box = $("#fund-channels-list");
  if (!box) return;
  const cfg = state.siteConfig;
  const rows = [];

  const ocURL = safeHTTPSURL(cfg.opencollective_url);
  if (ocURL) {
    rows.push(`<div class="infra-row"><span>Open Source Collective</span><a class="copy-inline" href="${escapeHTML(ocURL)}" target="_blank" rel="noopener">Sponsor →</a></div>`);
  }
  const ghURL = safeHTTPSURL(cfg.github_sponsors_url);
  if (ghURL) {
    rows.push(`<div class="infra-row"><span>GitHub Sponsors</span><a class="copy-inline" href="${escapeHTML(ghURL)}" target="_blank" rel="noopener">Sponsor →</a></div>`);
  }
  if (cfg.contact_email) {
    rows.push(`<div class="infra-row"><span>University Mirrors &amp; Super-Seeds</span><a class="copy-inline" href="mailto:${escapeHTML(cfg.contact_email)}">Contact</a></div>`);
  }
  const c = cfg.crypto || {};
  const nets = [c.btc && "BTC", c.eth && "ETH", c.sol && "SOL", c.xmr && "XMR"].filter(Boolean);
  if (nets.length) {
    rows.push(`<div class="infra-row"><span>Crypto Donations (${nets.join(" / ")})</span><button type="button" class="copy-inline" id="open-crypto-btn">View Addresses</button></div>`);
  }
  rows.push(`<div class="infra-row"><span>Donate Spare Disk / Bandwidth</span><button type="button" class="copy-inline" data-nav="swarm">Pledge Simulator →</button></div>`);
  if (cfg.github_repo) {
    rows.push(`<div class="infra-row"><span>Source Code (MIT)</span><a class="text-link-sm" href="https://github.com/${escapeHTML(cfg.github_repo)}" target="_blank" rel="noopener">${escapeHTML(cfg.github_repo)} →</a></div>`);
  }

  box.innerHTML = rows.join("");
  $("#open-crypto-btn")?.addEventListener("click", openCryptoModal);
}

function openCryptoModal() {
  lastModalFocusEl = document.activeElement;
  const c = state.siteConfig.crypto || {};
  const blocks = [];
  if (c.btc) blocks.push(`<div class="code-box"><div class="code-box-head"><span>Bitcoin (BTC · Taproot)</span><button type="button" class="copy-btn" data-copy="${escapeHTML(c.btc)}">Copy</button></div><pre>${escapeHTML(c.btc)}</pre></div>`);
  if (c.eth) blocks.push(`<div class="code-box"><div class="code-box-head"><span>Ethereum / EVM (ETH / USDC)</span><button type="button" class="copy-btn" data-copy="${escapeHTML(c.eth)}">Copy</button></div><pre>${escapeHTML(c.eth)}</pre></div>`);
  if (c.sol) blocks.push(`<div class="code-box"><div class="code-box-head"><span>Solana (SOL / USDC)</span><button type="button" class="copy-btn" data-copy="${escapeHTML(c.sol)}">Copy</button></div><pre>${escapeHTML(c.sol)}</pre></div>`);
  if (c.xmr) blocks.push(`<div class="code-box"><div class="code-box-head"><span>Monero (XMR)</span><button type="button" class="copy-btn" data-copy="${escapeHTML(c.xmr)}">Copy</button></div><pre>${escapeHTML(c.xmr)}</pre></div>`);
  $("#crypto-modal-body").innerHTML = `<p class="muted" style="margin:0;font-size:0.84rem;">100% of donations fund bandwidth, seeders, trackers, and open archival infrastructure.</p>${blocks.join("")}`;
  $("#crypto-backdrop").classList.remove("hidden");
  $("#crypto-modal").classList.remove("hidden");
  $("#crypto-close-btn")?.focus();
}

function closeCryptoModal() {
  const wasOpen = !$("#crypto-modal")?.classList.contains("hidden");
  $("#crypto-backdrop")?.classList.add("hidden");
  $("#crypto-modal")?.classList.add("hidden");
  if (wasOpen && lastModalFocusEl && typeof lastModalFocusEl.focus === "function") {
    try { lastModalFocusEl.focus(); } catch {}
    lastModalFocusEl = null;
  }
}

/* ==================== LIVE DATA FETCHING ==================== */
async function fetchStats() {
  try {
    const res = await fetch("/api/v1/stats");
    if (!res.ok) return;
    const st = await res.json();
    const verified = st.verified_repos ?? 0;
    const total = st.total_repos ?? 0;
    const models = st.total_models ?? 0;
    const datasets = st.total_datasets ?? 0;

    $("#stat-verified").textContent = verified;
    $("#stat-verified-bytes").textContent = verified > 0 ? `${formatBytes(st.verified_bytes)} verified (.torrent)` : "Run openface index-hf";
    $("#stat-repos").textContent = total;
    $("#stat-breakdown").textContent = `${models} models · ${datasets} datasets`;

    const autoNodes = st.active_seed_nodes ?? 0;
    const maxSeeders = st.max_swarm_seeders ?? 0;
    const activeDL = st.active_swarm_leechers ?? 0;
    const liveSeeders = Math.max(autoNodes, maxSeeders);
    $("#stat-nodes").textContent = maxSeeders > autoNodes ? `${liveSeeders}+` : String(liveSeeders);
    const subParts = [];
    if (autoNodes > 0) subParts.push(`${autoNodes} auto-${autoNodes === 1 ? "node" : "nodes"}`);
    if (activeDL > 0) subParts.push(`${activeDL} downloading`);
    if ((st.queued_jobs ?? 0) > 0 || !subParts.length) subParts.push(`${st.queued_jobs ?? 0} queued`);
    $("#stat-queue-sub").textContent = subParts.join(" · ");

    const pct = st.tier0_coverage_pct ?? 0;
    $("#stat-coverage").textContent = `${pct}%`;
    $("#stat-coverage-bar").style.width = `${pct}%`;

    // Swarm survival breakdown bar
    const imm = st.immortal_count ?? 0;
    const vul = st.vulnerable_count ?? 0;
    const end = st.endangered_count ?? 0;
    const sum = Math.max(1, imm + vul + end);
    $("#swarm-cnt-immortal").textContent = imm;
    $("#swarm-cnt-vulnerable").textContent = vul;
    $("#swarm-cnt-endangered").textContent = end;
    $("#sbar-immortal").style.width = `${Math.max(imm ? 3 : 0, Math.round((imm / sum) * 100))}%`;
    $("#sbar-vulnerable").style.width = `${Math.max(vul ? 3 : 0, Math.round((vul / sum) * 100))}%`;
    $("#sbar-endangered").style.width = `${Math.max(end ? 3 : 0, Math.round((end / sum) * 100))}%`;
    $("#swarm-live-meta").textContent = `${verified} verified · ${autoNodes} auto-nodes · ${activeDL} active downloads`;
  } catch (err) {
    console.error("stats error", err);
  }
}

async function fetchHomeShelves() {
  try {
    const [featRes, endRes] = await Promise.all([
      fetch("/api/v1/repos?status=verified&type=model&official=1&min_bytes=1000000000&sort=seeders_desc&dedupe=1&limit=4&slim=1"),
      fetch("/api/v1/repos?status=verified&tier=0&sort=endangered&dedupe=1&limit=8&slim=1"),
    ]);
    const featKeys = new Set();
    if (featRes.ok) {
      let d = await featRes.json();
      if (!Array.isArray(d.items) || d.items.length === 0) {
        const fb = await fetch("/api/v1/repos?status=verified&type=model&sort=seeders_desc&dedupe=1&limit=4&slim=1");
        if (fb.ok) d = await fb.json();
      }
      state.homeFeatured = d.items || [];
      for (const e of state.homeFeatured) {
        featKeys.add(`${e.manifest?.repo_type || "model"}:${String(e.manifest?.repo_id || "").toLowerCase()}`);
      }
      $("#home-featured-grid").innerHTML = state.homeFeatured.length
        ? state.homeFeatured.map((e, i) => renderRepoCard(e, "home-feat", i)).join("")
        : `<div class="panel muted">No verified archives yet.</div>`;
    }
    if (endRes.ok) {
      const d = await endRes.json();
      const raw = d.items || [];
      const uniqueEnd = raw.filter((e) => !featKeys.has(`${e.manifest?.repo_type || "model"}:${String(e.manifest?.repo_id || "").toLowerCase()}`));
      state.homeEndangered = (uniqueEnd.length >= 4 ? uniqueEnd : raw).slice(0, 4);
      $("#home-endangered-grid").innerHTML = state.homeEndangered.length
        ? state.homeEndangered.map((e, i) => renderRepoCard(e, "home-end", i)).join("")
        : `<div class="panel muted">No endangered Tier-0 archives.</div>`;
    }
  } catch (err) {
    console.error("home shelves error", err);
  }
}

async function ensurePlannerEntries() {
  if (state.plannerLoaded || state.plannerLoading) return;
  state.plannerLoading = true;
  try {
    const res = await fetch("/api/v1/repos?sort=endangered&limit=200&slim=1&include_slices=1");
    if (!res.ok) return;
    const data = await res.json();
    state.allEntries = data.items || [];
    state.plannerLoaded = true;
    renderRescuePlanner();
  } catch (err) {
    console.error("planner fetch error", err);
  } finally {
    state.plannerLoading = false;
  }
}

async function fetchRepos(scrollToTop = false, allowPageClamp = true, pushHistory = false) {
  const seq = ++state.fetchSeq;
  if (state.fetchAbort) {
    try { state.fetchAbort.abort(); } catch {}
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
  if (state.type === "dataset" && !state.q && !state.tag && !state.org) params.set("dedupe", "1");
  params.set("page", String(state.page));
  params.set("limit", String(state.limit));
  params.set("slim", "1");

  writeURLState(pushHistory);

  try {
    const res = await fetch(`/api/v1/repos?${params.toString()}`, controller ? { signal: controller.signal } : undefined);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    if (seq !== state.fetchSeq) return;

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
      $(".explore-main")?.scrollIntoView({ behavior: "smooth", block: "start" });
    }
  } catch (err) {
    if (err && err.name === "AbortError") return;
    if (seq !== state.fetchSeq) return;
    $("#catalog-container").innerHTML = `<div class="panel muted">Unable to load catalog: ${escapeHTML(err.message)}</div>`;
  }
}

/* ==================== RENDERING HELPERS ==================== */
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

function isHFGated(m) {
  return (m.tags || []).some((t) => String(t).toLowerCase() === "hf-gated");
}

function isOversizedForPublicWorker(m) {
  return (m.total_size_bytes || 0) > 250e9;
}

function buildPullCommand(m, origin, withSeed = true) {
  const rType = m?.repo_type === "dataset" ? "dataset" : "model";
  const typeFlag = rType !== "model" ? `--type ${rType} ` : "";
  const subFlag = m?.subset ? ` --subset ${shellQuote(m.subset)}` : "";
  const seedFlag = withSeed ? " --seed" : "";
  const catFlag = origin && origin !== "https://openface.co" ? ` --catalog ${shellQuote(origin)}` : "";
  return `openface pull ${typeFlag}${shellQuote(m?.repo_id || "")}${subFlag}${seedFlag}${catFlag}`;
}

function buildCLIIndexCommand(m, origin) {
  const rType = m?.repo_type === "dataset" ? "dataset" : "model";
  const tierNum = Number.isInteger(Number(m?.tier)) && Number(m.tier) >= 0 && Number(m.tier) <= 2 ? Number(m.tier) : 1;
  const tokenPrefix = isHFGated(m) ? "HF_TOKEN=<your-hf-token> " : "";
  const chunkFlag = isOversizedForPublicWorker(m) ? " --max-archive-size 250GB" : "";
  return `${tokenPrefix}openface index-hf --type ${rType} --repo ${shellQuote(m?.repo_id || "")} --tier ${tierNum}${chunkFlag} --out ./indexed\n# Authorized witness nodes can also append: --publish ${shellQuote(origin)} --sign-key witness.key`;
}

function renderRepoName(entry, asLink = false) {
  const m = entry?.manifest || {};
  const s = String(m.repo_id || "");
  const rType = m.repo_type === "dataset" ? "dataset" : "model";
  const check = entry?.verified_org ? VERIFIED_SVG : "";
  const href = asLink ? buildRepoHref(m) : "";
  const idx = s.indexOf("/");
  if (idx <= 0 || idx === s.length - 1) {
    const label = asLink
      ? `<a class="repo-name-link" href="${escapeHTML(href)}" data-open-link="1" title="${escapeHTML(s)}">${escapeHTML(s)}</a>`
      : `<span>${escapeHTML(s)}</span>`;
    return `<span class="repo-id">${label}${check}</span>`;
  }
  const org = s.slice(0, idx);
  const name = s.slice(idx + 1);
  const nameEl = asLink
    ? `<a class="repo-name-link" href="${escapeHTML(href)}" data-open-link="1" title="${escapeHTML(s)}">${escapeHTML(name)}</a>`
    : `<span title="${escapeHTML(s)}">${escapeHTML(name)}</span>`;
  return `<span class="repo-id"><button type="button" class="repo-org-btn" data-org="${escapeHTML(org)}" data-repo-type="${rType}" title="Filter by ${escapeHTML(org)}">${escapeHTML(org)}</button>${check}<span class="repo-slash">/</span>${nameEl}</span>`;
}

function formatEntrySummary(entry) {
  const m = entry?.manifest || {};
  const raw = String(m.summary || "").trim();
  const low = raw.toLowerCase();
  if (
    raw &&
    low !== "open-source ai repository tracked in openface." &&
    low !== "open-source ai repository tracked under openface canonical packing spec v1."
  ) {
    return raw;
  }

  const typeLabel = m.repo_type === "dataset" ? "Dataset" : "Model";
  const org = String(m.repo_id || "").includes("/") ? String(m.repo_id).split("/")[0] : "";
  const fCount = Math.max(Array.isArray(m.files) ? m.files.length : 0, Number(entry?.file_count || 0));
  const cleanTags = (m.tags || [])
    .map((t) => String(t || "").trim())
    .filter((t) => t && !t.includes(":") && !["safetensors", "pytorch", "transformers", "endpoints_compatible", "autotrain_compatible", "custom_code", "text-generation", "conversational", "llm", "mit", "apache-2.0"].includes(t.toLowerCase()))
    .slice(0, 3);

  const parts = [];
  if (entry?.subset_count > 1) {
    parts.push(`${typeLabel} archive with ${entry.subset_count} indexed partitions`);
  } else if (m.subset) {
    const partInfo = m.part_total > 1 ? ` (part ${m.part_index}/${m.part_total})` : "";
    parts.push(`${typeLabel} partition ${m.subset}${partInfo}`);
  } else if (org) {
    parts.push(`${org} ${typeLabel.toLowerCase()} archive`);
  } else {
    parts.push(`${typeLabel} archive`);
  }

  if (fCount > 0) {
    parts.push(`${fCount} verified ${fCount === 1 ? "file" : "files"}`);
  }
  if (m.piece_length > 0 && entry?.has_torrent_blob) {
    parts.push(`${formatPieceSize(m.piece_length)} pieces`);
  }
  if (cleanTags.length) {
    parts.push(cleanTags.join(", "));
  }
  return parts.join(" · ");
}

function renderOutlierChips(entry) {
  const m = entry.manifest;
  const out = [];
  if (m.tier === 0) out.push(`<span class="chip chip-tier0">Tier 0</span>`);
  const subCount = Number(entry.subset_count) || 0;
  if (subCount > 1) {
    out.push(`<button type="button" class="chip chip-subset chip-subset-btn" data-expand-repo="${escapeHTML(m.repo_id)}" data-expand-type="${escapeHTML(m.repo_type || "model")}" title="View all ${subCount} indexed partitions">${subCount} subsets →</button>`);
  }
  if (m.subset) {
    const pIdx = Number(m.part_index) || 0;
    const pTot = Number(m.part_total) || 0;
    const extra = pTot > 1 ? ` (${pIdx}/${pTot})` : "";
    out.push(`<span class="chip chip-subset">subset: ${escapeHTML(m.subset)}${extra}</span>`);
  }
  if (!entry.verified_org) out.push(`<span class="chip chip-warn" title="Not on the Official Org allowlist">⚠ Unverified Org</span>`);
  if (entryHasPickle(entry)) out.push(`<span class="chip chip-danger" title="Contains legacy PyTorch/pickle weight files">⚠ Pickle</span>`);
  if (entryHasPythonCode(entry)) out.push(`<span class="chip chip-warn" title="Contains custom Python files (trust_remote_code)">⚠ Custom .py</span>`);
  if (!entry.has_torrent_blob) out.push(`<span class="chip chip-warn">Needs Index</span>`);
  return out.join("");
}

function healthDotClass(entry) {
  if (!entry.has_torrent_blob) return "dot-warn";
  if ((entry.seeder_count || 0) === 0 && (entry.syncing_count || 0) > 0) return "dot-warn";
  return entry.health === "immortal" ? "dot-safe" : entry.health === "vulnerable" ? "dot-warn" : "dot-danger";
}

function swarmStatusText(entry) {
  if (!entry.has_torrent_blob) return "awaiting index";
  const dl = entry.tracker_leechers || 0;
  const dlSuffix = dl > 0 ? ` · ${dl} dl` : "";
  const syncing = entry.syncing_count || 0;
  const sh = entry.slice_health;
  if (sh && sh.total_slices > 1) {
    const effFull = Math.max(sh.full_seeders || 0, entry.seeder_count || 0);
    if (effFull === 0 && sh.covered_slices > 0) return `${sh.covered_slices}/${sh.total_slices} slices${dlSuffix}`;
    if (effFull > 0 && sh.partial_seeders > 0) return `${effFull} full · +${sh.partial_seeders} slice${dlSuffix}`;
  }
  const seeders = entry.seeder_count || 0;
  if (seeders === 0 && syncing > 0) {
    return `0 seeded · ${syncing} syncing${dlSuffix}`;
  }
  return seederLabel(seeders) + dlSuffix;
}

function renderActionButtons(entry, source, idx, includePull = false) {
  const m = entry.manifest;
  if (entry.has_torrent_blob) {
    const tHref = `/api/v1/torrents/${encodeURIComponent(m.infohash_v2)}.torrent`;
    return `
      <a class="act-btn" href="${tHref}" download data-stop-open="1" title="Download canonical .torrent file">.torrent</a>
      <button type="button" class="act-btn" data-act="magnet" data-src="${source}" data-idx="${idx}">Magnet</button>
      ${includePull ? `<button type="button" class="act-btn" data-act="pull" data-src="${source}" data-idx="${idx}">Pull</button>` : ""}
    `;
  }
  if (isHFGated(m) || isOversizedForPublicWorker(m)) {
    return `<button type="button" class="act-btn" data-act="cli-index" data-src="${source}" data-idx="${idx}">CLI Index</button>`;
  }
  return `<button type="button" class="act-btn" data-act="queue" data-src="${source}" data-idx="${idx}">Queue Index</button>`;
}

function renderRepoCard(entry, source, idx) {
  const m = entry.manifest;
  return `
    <article class="repo-card" tabindex="0" data-open-src="${escapeHTML(source)}" data-open-idx="${Number(idx) || 0}">
      <div class="repo-card-top">${renderRepoName(entry, true)}</div>
      <div class="repo-outliers">${renderOutlierChips(entry)}</div>
      <p class="repo-summary">${escapeHTML(formatEntrySummary(entry))}</p>
      <div class="repo-card-foot">
        <div class="meta-inline">
          <span class="meta-item">${escapeHTML(m.license || "unknown")}</span>
          <span class="meta-item">${formatBytes(m.total_size_bytes)}</span>
          <span class="meta-item"><i class="dot ${healthDotClass(entry)}"></i> ${escapeHTML(swarmStatusText(entry))}</span>
        </div>
        <div class="card-actions">${renderActionButtons(entry, source, idx, false)}</div>
      </div>
    </article>
  `;
}

function renderQuietRow(entry, source, idx) {
  const m = entry.manifest;
  return `
    <div class="quiet-row" tabindex="0" data-open-src="${escapeHTML(source)}" data-open-idx="${Number(idx) || 0}">
      <div class="quiet-row-left">
        <div class="quiet-row-head">
          ${renderRepoName(entry, true)}
          <div class="repo-outliers">${renderOutlierChips(entry)}</div>
        </div>
        <div class="meta-inline">
          <span class="meta-item">${escapeHTML(m.license || "unknown")}</span>
          <span class="meta-item">${formatBytes(m.total_size_bytes)}</span>
          <span class="meta-item"><i class="dot ${healthDotClass(entry)}"></i> ${escapeHTML(swarmStatusText(entry))}</span>
        </div>
      </div>
      <div class="quiet-row-right">
        <div class="card-actions">${renderActionButtons(entry, source, idx, true)}</div>
      </div>
    </div>
  `;
}

/* ==================== EXPLORE VIEW (HF-STYLE) ==================== */
function syncExploreUI() {
  $("#explore-heading").textContent = state.type === "dataset" ? "Datasets" : "Models";
  const input = $("#hero-search");
  if (input && input.value !== state.q) input.value = state.q;
  $("#search-clear-btn")?.classList.toggle("hidden", !state.q);
  if ($("#sort-select")) $("#sort-select").value = state.sort;
  if ($("#page-size-select")) $("#page-size-select").value = String(state.limit);

  $$("#filter-status .filter-opt").forEach((b) => b.classList.toggle("active", b.dataset.status === state.status));
  $$("#filter-tier .filter-opt").forEach((b) => b.classList.toggle("active", b.dataset.tier === state.tier));
  $$("#filter-health .filter-opt").forEach((b) => b.classList.toggle("active", b.dataset.health === state.health));
  $$("#filter-format .fpill").forEach((b) => {
    const fmt = b.dataset.format;
    const hide = (state.type === "model" && fmt === "parquet") || (state.type === "dataset" && (fmt === "safetensors" || fmt === "gguf"));
    b.classList.toggle("hidden", hide);
    b.classList.toggle("active", !hide && fmt === state.format);
  });
  $$("#filter-size .fpill").forEach((b) => b.classList.toggle("active", b.dataset.size === state.size));
  $$("#layout-toggle .seg").forEach((b) => b.classList.toggle("active", b.dataset.layout === state.layout));
}

function renderFacets() {
  const key = JSON.stringify([state.facets.licenses || [], state.facets.tags || [], state.license, state.tag]);
  if (key === state.lastFacetsKey) return;
  state.lastFacetsKey = key;

  const licBox = $("#filter-licenses");
  if (licBox && Array.isArray(state.facets.licenses)) {
    licBox.innerHTML = state.facets.licenses.slice(0, 10).map((f) => {
      const active = state.license.toLowerCase() === String(f.value || "").toLowerCase();
      return `<button type="button" class="fpill${active ? " active" : ""}" data-license="${escapeHTML(f.value)}">${escapeHTML(f.value)} (${Number(f.count) || 0})</button>`;
    }).join("");
  }

  const tagBox = $("#filter-tags");
  if (tagBox && Array.isArray(state.facets.tags)) {
    const visible = state.facets.tags.filter((t) => !String(t.value || "").includes(":")).slice(0, 12);
    tagBox.innerHTML = visible.map((t) => {
      const active = state.tag === String(t.value || "").toLowerCase();
      return `<button type="button" class="fpill${active ? " active" : ""}" data-tag="${escapeHTML(String(t.value || "").toLowerCase())}">${escapeHTML(t.value)} (${Number(t.count) || 0})</button>`;
    }).join("");
  }
}

function renderCatalog() {
  const box = $("#catalog-container");
  $("#explore-count").textContent = String(state.total);
  if (!state.filteredEntries.length) {
    box.className = "";
    box.innerHTML = `<div class="panel muted" style="text-align:center;padding:48px 20px;">No repositories match your filters. Use the Archive tab to submit any public Hugging Face repo.</div>`;
    return;
  }
  if (state.layout === "list") {
    box.className = "quiet-list";
    box.innerHTML = state.filteredEntries.map((e, i) => renderQuietRow(e, "explore", i)).join("");
  } else {
    box.className = "card-grid-2";
    box.innerHTML = state.filteredEntries.map((e, i) => renderRepoCard(e, "explore", i)).join("");
  }
}

function renderResultsMeta() {
  const pills = [];
  if (state.org) pills.push(["org", `org: ${state.org}`]);
  if (state.status) pills.push(["status", `status: ${state.status}`]);
  if (state.format) pills.push(["format", `format: ${FORMAT_LABELS[state.format] || state.format}`]);
  if (state.size) pills.push(["size", `size: ${SIZE_LABELS[state.size] || state.size}`]);
  if (state.tier !== "-1") pills.push(["tier", `tier: ${state.tier}`]);
  if (state.health) pills.push(["health", `health: ${state.health}`]);
  if (state.license) pills.push(["license", `license: ${state.license}`]);
  if (state.tag) pills.push(["tag", `tag: ${state.tag}`]);

  $("#sidebar-reset-btn")?.classList.toggle("hidden", pills.length === 0 && !state.q);
  $("#active-filter-pills").innerHTML = pills.map(([k, lbl]) =>
    `<button type="button" class="active-chip" data-clear-filter="${escapeHTML(k)}">${escapeHTML(lbl)} ×</button>`
  ).join("");

  const summary = $("#results-summary");
  if (!summary) return;
  if (state.total === 0) {
    summary.textContent = state.q ? `0 results matching "${state.q}"` : "0 matching repositories";
    return;
  }
  const start = (state.page - 1) * state.limit + 1;
  const end = Math.min(state.total, start + state.filteredEntries.length - 1);
  summary.textContent = `Showing ${start}–${end} of ${state.total}${state.q ? ` matching "${state.q}"` : ""}`;
}

function buildPageRange(current, total) {
  if (total <= 7) return Array.from({ length: total }, (_, i) => i + 1);
  const pages = [1];
  if (current > 3) pages.push("...");
  for (let p = Math.max(2, current - 1); p <= Math.min(total - 1, current + 1); p++) pages.push(p);
  if (current < total - 2) pages.push("...");
  pages.push(total);
  return pages;
}

function renderPagination() {
  const info = $("#pagination-info");
  const pagesEl = $("#pagination-pages");
  if (!info || !pagesEl) return;
  if (state.total === 0) {
    info.textContent = "0 results";
    pagesEl.innerHTML = "";
    return;
  }
  const start = (state.page - 1) * state.limit + 1;
  const end = Math.min(state.total, start + state.filteredEntries.length - 1);
  info.textContent = `Page ${state.page} of ${state.totalPages} · ${start}–${end} of ${state.total}`;
  const btns = [`<button type="button" class="page-btn" data-page="${state.page - 1}" ${state.page <= 1 ? "disabled" : ""}>← Prev</button>`];
  for (const item of buildPageRange(state.page, state.totalPages)) {
    if (item === "...") btns.push(`<span class="page-ellipsis">…</span>`);
    else btns.push(`<button type="button" class="page-btn${item === state.page ? " active" : ""}" data-page="${item}">${item}</button>`);
  }
  btns.push(`<button type="button" class="page-btn" data-page="${state.page + 1}" ${state.page >= state.totalPages ? "disabled" : ""}>Next →</button>`);
  pagesEl.innerHTML = btns.join("");
}

function clearExploreFiltersState() {
  clearTimeout(searchTimer);
  state.q = state.status = state.license = state.health = state.tag = state.org = state.format = state.size = "";
  state.tier = "-1";
  state.sort = "endangered";
  state.userPickedSort = false;
  state.page = 1;
  state.lastFacetsKey = "";
}

function resetExploreFilters() {
  clearExploreFiltersState();
  syncExploreUI();
  fetchRepos(false, true, true);
}

/* ==================== FULL-WIDTH REPO DETAIL VIEW ==================== */
function entryCacheKey(m) {
  return `${m.repo_type || "model"}/${m.repo_id}${m.subset ? "::" + m.subset : ""}`;
}

function openEntryDetail(entry, syncURL = true) {
  const key = entryCacheKey(entry.manifest);
  if ((!Array.isArray(entry.manifest.files) || entry.manifest.files.length === 0) && state.fullEntryCache.has(key)) {
    entry = state.fullEntryCache.get(key);
  }
  state.selectedEntry = entry;
  state.openRepo = `${entry.manifest.repo_type || "model"}/${entry.manifest.repo_id}`;
  state.openSubset = entry.manifest.subset || "";
  state.type = entry.manifest.repo_type === "dataset" ? "dataset" : "model";
  state.repoTab = "overview";
  state.repoPullSubtab = "pull";
  state.repoFileShowAll = false;
  navigate("repo", { skipURL: !syncURL });

  // Lazily hydrate full files[] + slice_health.slices[] when opened from a slim list entry
  const files = Array.isArray(entry.manifest.files) ? entry.manifest.files : [];
  const fCount = Math.max(files.length, Number(entry.file_count || 0));
  const needsSlices = Boolean(
    entry.slice_health &&
    entry.slice_health.total_slices > 1 &&
    (!Array.isArray(entry.slice_health.slices) || entry.slice_health.slices.length === 0)
  );
  if (entry.has_torrent_blob && ((files.length === 0 && fCount > 0) || needsSlices)) {
    const m = entry.manifest;
    const subQS = m.subset ? `?subset=${encodeURIComponent(m.subset)}` : "";
    const wantRepo = state.openRepo;
    const wantSub = state.openSubset;
    fetch(`/api/v1/repos/${encodeURIComponent(m.repo_type || "model")}/${encodeRepoPath(m.repo_id)}${subQS}`)
      .then((r) => (r.ok ? r.json() : null))
      .then((full) => {
        if (!full || !full.manifest) return;
        state.fullEntryCache.set(key, full);
        if (state.view === "repo" && state.openRepo === wantRepo && state.openSubset === wantSub) {
          state.selectedEntry = full;
          renderRepoDetail();
        }
      })
      .catch(() => {});
  }
}

async function openRepoFromURL() {
  if (!state.openRepo) return;
  const parts = state.openRepo.split("/");
  if (parts.length < 3) return;
  const repoType = parts[0] === "dataset" ? "dataset" : "model";
  const repoID = parts.slice(1).join("/");
  const subQS = state.openSubset ? `?subset=${encodeURIComponent(state.openSubset)}` : "";
  $("#repo-detail-root").innerHTML = `<div class="panel muted">Loading ${escapeHTML(repoID)}…</div>`;
  try {
    const res = await fetch(`/api/v1/repos/${repoType}/${encodeRepoPath(repoID)}${subQS}`);
    if (!res.ok) {
      $("#repo-detail-root").innerHTML = `<div class="panel muted">Repository not found in catalog.</div>`;
      return;
    }
    const entry = await res.json();
    if (entry?.manifest?.repo_id) {
      state.fullEntryCache.set(entryCacheKey(entry.manifest), entry);
      state.selectedEntry = entry;
      state.type = entry.manifest.repo_type === "dataset" ? "dataset" : "model";
      renderRepoDetail();
      updateDocumentTitle();
    }
  } catch (err) {
    $("#repo-detail-root").innerHTML = `<div class="panel muted">Failed to load repository: ${escapeHTML(err.message)}</div>`;
  }
}

function buildFileDownloadURL(m, filePath) {
  const clean = String(filePath || "").replace(/^\/+/, "");
  if (!clean || clean.includes("..")) return "";
  const encoded = clean.split("/").map((s) => encodeURIComponent(s)).join("/");
  const prefix = m.repo_type === "dataset" ? "datasets/" : "";
  const encodedRepo = encodeRepoPath(m.repo_id);
  if (!encodedRepo) return "";
  return `https://huggingface.co/${prefix}${encodedRepo}/resolve/${encodeURIComponent(m.revision || "main")}/${encoded}`;
}

function renderRepoFilesTable(m, files, query, showAll) {
  const q = String(query || "").trim().toLowerCase();
  const matched = q
    ? files.filter((f) => String(f.path || "").toLowerCase().includes(q) || String(f.sha256 || "").toLowerCase().includes(q))
    : files;
  const limit = showAll ? matched.length : 60;
  const slice = matched.slice(0, limit);
  const rows = slice.map((f) => {
    const sha = String(f.sha256 || "");
    const dl = buildFileDownloadURL(m, f.path);
    return `
      <tr>
        <td class="mono-sm">${escapeHTML(f.path)}</td>
        <td class="mono-sm muted sha-col">${sha ? escapeHTML(sha.slice(0, 16)) + "…" : "—"}</td>
        <td class="mono-sm">${formatBytes(f.size_bytes)}</td>
        <td style="white-space:nowrap;">
          ${sha ? `<button type="button" class="copy-inline" data-copy="${escapeHTML(sha)}">SHA</button>` : ""}
          ${dl ? `<a class="copy-inline" href="${escapeHTML(dl)}" target="_blank" rel="noopener">DL</a>` : ""}
        </td>
      </tr>
    `;
  }).join("") || `<tr><td colspan="4" class="muted">No matching files.</td></tr>`;
  return {
    rows,
    countLabel: q ? `${matched.length} / ${files.length} files` : `${files.length} verified files`,
    hasMore: matched.length > limit,
    remaining: matched.length - limit,
  };
}

function renderRepoDetail() {
  const e = state.selectedEntry;
  if (!e) return;
  const m = e.manifest;
  const origin = window.location.origin;
  $("#repo-back-btn").textContent = m.repo_type === "dataset" ? "← Back to Datasets" : "← Back to Models";

  const files = Array.isArray(m.files) ? m.files : [];
  const fCount = Math.max(files.length, Number(e.file_count || 0));
  const pullCmd = buildPullCommand(m, origin, state.repoPullSeed);
  const hfCmd = `# 1. Start local P2P + WebSeed proxy\nopenface serve --p2p --addr 127.0.0.1:8081 --catalog ${shellQuote(origin)}\n# 2. Point transformers / vllm / diffusers at your proxy\nexport HF_ENDPOINT=http://127.0.0.1:8081`;
  const indexCmd = buildCLIIndexCommand(m, origin);
  const shareURL = `${origin}${window.location.pathname}?repo=${encodeURIComponent((m.repo_type || "model") + "/" + m.repo_id)}${m.subset ? "&subset=" + encodeURIComponent(m.subset) : ""}`;

  const alerts = [];
  if (!e.verified_org) {
    alerts.push(`<div class="alert-box alert-warn"><strong>⚠ Community / Unverified Organization:</strong> Hash-Verified confirms bytes match the upstream commit, not publisher identity. Verify this publisher before loading weights.</div>`);
  }
  if (entryHasPickle(e)) {
    const pk = (m.security?.pickle_files || []).slice(0, 4).map((p) => `<code>${escapeHTML(p)}</code>`).join(", ");
    alerts.push(`<div class="alert-box alert-danger"><strong>⚠ Legacy Pickle Weights Detected:</strong> Contains executable pickle files (${pk || ".bin/.pt/.pkl"}). Prefer <code>.safetensors</code> or <code>.gguf</code> when available.</div>`);
  }
  if (entryHasPythonCode(e)) {
    const py = entryPythonFiles(e);
    const list = py.slice(0, 4).map((p) => `<code>${escapeHTML(p)}</code>`).join(", ");
    alerts.push(`<div class="alert-box alert-warn"><strong>⚠ Custom Python Code (<code>trust_remote_code</code>):</strong> Includes ${py.length} Python ${py.length === 1 ? "file" : "files"} (${list}${py.length > 4 ? ` +${py.length - 4} more` : ""}). Inspect in the Files tab before running with <code>trust_remote_code=True</code>.</div>`);
  }

  let tabBody = "";
  if (state.repoTab === "overview") {
    let downloadCard = "";
    if (e.has_torrent_blob) {
      let boxHTML = "";
      if (state.repoPullSubtab === "hf") {
        boxHTML = `<div class="code-box"><div class="code-box-head"><span>Drop-In Hugging Face Proxy</span><button type="button" class="copy-btn" data-copy="${escapeHTML(hfCmd)}">Copy</button></div><pre>${escapeHTML(hfCmd)}</pre></div>`;
      } else if (state.repoPullSubtab === "bt") {
        boxHTML = `
          <div class="code-box">
            <div class="code-box-head"><span>Hybrid BitTorrent v2 + WebSeed Magnet</span><button type="button" class="copy-btn" data-copy="${escapeHTML(m.magnet_uri || "")}">Copy Magnet</button></div>
            <pre>${escapeHTML(m.magnet_uri || "")}</pre>
          </div>
          <div style="margin-top:12px;display:flex;align-items:center;gap:12px;flex-wrap:wrap;">
            <a class="btn-outline" href="/api/v1/torrents/${encodeURIComponent(m.infohash_v2)}.torrent" download>Download .torrent file</a>
          </div>
          <p class="muted" style="font-size:0.78rem;margin:10px 0 0;">Hybrid BEP-52 v1+v2 · Recommended: qBittorrent 4.4+, Transmission 4.0.6+, aria2c, or <code>openface pull --p2p</code>. Ubuntu 24.04 <code>transmission-cli</code> 4.0.5 works via v1 + synthetic <code>.pad</code> 206 WebSeeds.</p>
        `;
      } else {
        boxHTML = `
          <div class="code-box">
            <div class="code-box-head">
              <span>Verified Multi-Source Pull</span>
              <div style="display:inline-flex;align-items:center;gap:12px;">
                <label style="display:inline-flex;align-items:center;gap:6px;cursor:pointer;"><input type="checkbox" id="repo-seed-cb" ${state.repoPullSeed ? "checked" : ""}/> Auto-seed (<code>--seed</code>)</label>
                <button type="button" class="copy-btn" data-copy="${escapeHTML(pullCmd)}">Copy</button>
              </div>
            </div>
            <pre>${escapeHTML(pullCmd)}</pre>
          </div>
        `;
      }
      downloadCard = `
        <div class="panel">
          <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;">
            <h2 style="margin:0;">Download &amp; Use</h2>
            <div class="segmented" id="repo-pull-subtabs">
              <button type="button" class="seg${state.repoPullSubtab === "pull" ? " active" : ""}" data-sub="pull">CLI Pull</button>
              <button type="button" class="seg${state.repoPullSubtab === "hf" ? " active" : ""}" data-sub="hf">HF_ENDPOINT</button>
              <button type="button" class="seg${state.repoPullSubtab === "bt" ? " active" : ""}" data-sub="bt">BitTorrent</button>
            </div>
          </div>
          ${boxHTML}
        </div>
      `;
    } else {
      const gated = isHFGated(m);
      const multiTB = isOversizedForPublicWorker(m);
      const note = gated
        ? "Upstream Hugging Face requires accepting this model's license terms. Pass your own HF_TOKEN locally to stream-index in RAM with zero disk writes."
        : multiTB
        ? "Exceeds the public worker's 250 GB single-job cap. Stream-index in <=250 GB canonical partitions (--max-archive-size 250GB) on any witness node."
        : "Not yet cryptographically indexed — queue it for a distributed witness worker or stream-index directly with the CLI.";
      downloadCard = `
        <div class="panel">
          <h2>Awaiting First Index</h2>
          <p class="muted" style="margin-bottom:14px;">${escapeHTML(note)}</p>
          ${(!gated && !multiTB) ? `<button type="button" class="btn-primary" id="repo-queue-btn" style="margin-bottom:14px;">Queue for Witness Indexing</button>` : ""}
          <div class="code-box"><div class="code-box-head"><span>Zero-Disk Streaming Index Command</span><button type="button" class="copy-btn" data-copy="${escapeHTML(indexCmd)}">Copy</button></div><pre>${escapeHTML(indexCmd)}</pre></div>
        </div>
      `;
    }

    tabBody = `
      <div class="repo-overview-grid">
        <div>
          ${alerts.join("")}
          <div class="panel" style="margin-bottom:20px;">
            <h2>About</h2>
            <p class="muted" style="margin:0;">${escapeHTML(formatEntrySummary(e))}</p>
          </div>
          ${downloadCard}
        </div>

        <div class="panel">
          <h3>Provenance &amp; Swarm</h3>
          <table class="kv-table">
            <tr><td>Status</td><td><i class="dot ${healthDotClass(e)}"></i> ${escapeHTML(swarmStatusText(e))}</td></tr>
            ${(Number(e.syncing_count) || 0) > 0 ? `<tr><td>Syncing Nodes</td><td>${Number(e.syncing_count) || 0} actively downloading</td></tr>` : ""}
            <tr><td>Archive Size</td><td>${formatBytes(m.total_size_bytes)}</td></tr>
            <tr><td>License</td><td>${escapeHTML(m.license || "unknown")}</td></tr>
            <tr><td>Files</td><td>${fCount} ${fCount === 1 ? "file" : "files"}</td></tr>
            ${m.subset ? `<tr><td>Subset</td><td>${escapeHTML(m.subset)}</td></tr>` : ""}
            <tr><td>Pinned Commit</td><td>${escapeHTML((m.revision || "main").slice(0, 14))}</td></tr>
            <tr><td>Ed25519 Witnesses</td><td>${Number(e.verified_witnesses) || 0} verified</td></tr>
            ${m.infohash_v2 ? `<tr><td>InfoHash v2</td><td title="${escapeHTML(m.infohash_v2)}">${escapeHTML(m.infohash_v2.slice(0, 16))}…</td></tr>` : ""}
            ${m.infohash_v1 ? `<tr><td>InfoHash v1</td><td title="${escapeHTML(m.infohash_v1)}">${escapeHTML(m.infohash_v1.slice(0, 16))}…</td></tr>` : ""}
          </table>
        </div>
      </div>
    `;
  } else if (state.repoTab === "files") {
    if (e.has_torrent_blob && files.length === 0 && fCount > 0) {
      tabBody = `<div class="panel muted">Loading ${fCount} verified files…</div>`;
    } else {
      const rendered = renderRepoFilesTable(m, files, "", state.repoFileShowAll);
      tabBody = `
        <div class="panel">
          <div style="display:flex;justify-content:space-between;align-items:center;gap:12px;margin-bottom:14px;flex-wrap:wrap;">
            <input type="text" id="repo-file-filter" class="select-input file-filter-input" placeholder="Filter files (.safetensors, Q4_K_M, .parquet, .py)…" autocomplete="off" />
            <span class="mono-sm muted" id="repo-file-count">${escapeHTML(rendered.countLabel)}</span>
          </div>
          <div class="table-scroll">
            <table class="file-table">
              <thead><tr><th>Path</th><th class="sha-col">SHA-256</th><th>Size</th><th></th></tr></thead>
              <tbody id="repo-files-tbody">${rendered.rows}</tbody>
            </table>
          </div>
          ${rendered.hasMore ? `<button type="button" class="btn-outline" id="repo-files-more" style="margin-top:14px;">Show all matching files (${rendered.remaining} more)</button>` : ""}
        </div>
      `;
    }
  } else if (state.repoTab === "swarm") {
    const sh = e.slice_health;
    let sliceHTML = "";
    if (sh && sh.total_slices > 1) {
      if (!Array.isArray(sh.slices) || sh.slices.length === 0) {
        sliceHTML = `<p class="muted">Loading ${sh.total_slices} piece-aligned slices (${sh.covered_slices}/${sh.total_slices} covered, ${sh.coverage_pct}%)…</p>`;
      } else {
        const cells = sh.slices.map((sl) => {
          const cls = sl.seeder_count >= 3 ? "sc-ok" : sl.seeder_count >= 1 ? "sc-low" : "sc-zero";
          return `<div class="slice-cell ${cls}" title="${escapeHTML(`${sl.slice_id}: ${sl.file_count} files (${formatBytes(sl.size_bytes)}) — ${seederLabel(sl.seeder_count)}`)}"></div>`;
        }).join("");
        const rows = sh.slices.slice(0, 32).map((sl) => `
          <tr>
            <td class="mono-sm">${escapeHTML(sl.slice_id)}</td>
            <td class="mono-sm">${sl.file_count} files</td>
            <td class="mono-sm">${formatBytes(sl.size_bytes)}</td>
            <td class="mono-sm">${escapeHTML(seederLabel(sl.seeder_count))}</td>
          </tr>
        `).join("");
        sliceHTML = `
          <p class="muted">${sh.covered_slices}/${sh.total_slices} piece-aligned slices covered (${sh.coverage_pct}%) · ${sh.full_seeders} full nodes · ${sh.partial_seeders} partial slice nodes · min ${sh.min_slice_seeders}x.</p>
          <div class="slice-strip">${cells}</div>
          <div class="table-scroll" style="margin-top:14px;">
            <table class="file-table"><thead><tr><th>Slice</th><th>Files</th><th>Size</th><th>Seeders</th></tr></thead><tbody>${rows}</tbody></table>
          </div>
        `;
      }
    } else {
      sliceHTML = `<p class="muted">Active swarm: ${escapeHTML(swarmStatusText(e))}.</p>`;
    }
    tabBody = `
      <div class="panel">
        <h2>Swarm &amp; Slice Replication (BEP-47/52)</h2>
        ${sliceHTML}
        <div class="code-box"><div class="code-box-head"><span>Help seed this archive</span><button type="button" class="copy-btn" data-copy="${escapeHTML(pullCmd)}">Copy</button></div><pre>${escapeHTML(pullCmd)}</pre></div>
      </div>
    `;
  } else {
    tabBody = `
      <div class="panel">
        <h2>Immutable Manifest v1 JSON</h2>
        <div class="code-box">
          <div class="code-box-head"><span>${e.verified_witnesses || 0} verified Ed25519 witness attestation(s)</span><button type="button" class="copy-btn" data-copy="${escapeHTML(JSON.stringify(m, null, 2))}">Copy JSON</button></div>
          <pre style="max-height:460px;">${escapeHTML(JSON.stringify(m, null, 2))}</pre>
        </div>
      </div>
    `;
  }

  $("#repo-detail-root").innerHTML = `
    <div class="repo-head">
      <div>
        <h1>${renderRepoName(e)}</h1>
        <div class="repo-outliers">
          ${e.has_torrent_blob ? `<span class="chip chip-safe">Hash-Verified</span>` : ""}
          ${renderOutlierChips(e)}
        </div>
      </div>
      <div class="repo-head-actions">
        ${e.has_torrent_blob ? `<a class="btn-primary" href="/api/v1/torrents/${encodeURIComponent(m.infohash_v2)}.torrent" download>Download .torrent</a><button type="button" class="btn-outline" data-copy="${escapeHTML(m.magnet_uri || "")}">Copy Magnet</button>` : ""}
        <button type="button" class="btn-outline" data-copy="${escapeHTML(shareURL)}">Share Link</button>
      </div>
    </div>

    <div class="repo-tabs" id="repo-tabs">
      <button type="button" class="rtab${state.repoTab === "overview" ? " active" : ""}" data-rtab="overview">Overview &amp; Pull</button>
      <button type="button" class="rtab${state.repoTab === "files" ? " active" : ""}" data-rtab="files">Files &amp; SHA-256 (${fCount})</button>
      <button type="button" class="rtab${state.repoTab === "swarm" ? " active" : ""}" data-rtab="swarm">Swarm &amp; Slices</button>
      <button type="button" class="rtab${state.repoTab === "manifest" ? " active" : ""}" data-rtab="manifest">Manifest &amp; Witnesses</button>
    </div>

    ${tabBody}
  `;

  $("#repo-queue-btn")?.addEventListener("click", () => queueRepoForIndexing(e));
}

/* ==================== SWARM PLEDGE SIMULATOR ==================== */
function buildSeederCommand(budgetLabel, runtime, region = "global") {
  const budget = normalizeBudgetLabel(budgetLabel);
  const budgetBytes = parseBudgetBytes(budget) || 500e9;
  const strategy = budgetBytes >= 15e12 ? "tier0-only" : "endangered-first";
  const api = shellQuote(window.location.origin);
  const reg = shellQuote(/^[a-z0-9-]+$/i.test(String(region || "")) ? region : "global");
  const image = shellQuote(state.siteConfig.docker_image || "ghcr.io/openface-ai/openface-seeder:latest");

  if (runtime === "native") {
    return {
      label: "Native Static Seeder Binary (No Docker)",
      cmd: `curl -fsSL ${api}/install.sh | OPENFACE_BINS="openface openface-seeder" sh\nopenface-seeder --api ${api} --data-dir ~/.openface-seeder --budget ${budget} --strategy ${strategy} --region ${reg}`,
    };
  }
  if (runtime === "watchdir") {
    return {
      label: "Watch-Dir Handoff (qBittorrent / Transmission / aria2c)",
      cmd: `docker run -d --name openface-seeder --restart unless-stopped \\\n  --security-opt no-new-privileges:true \\\n  -v openface-data:/data -v /path/to/torrent-watch:/data/watch \\\n  -e OPENFACE_API=${api} -e STORAGE_BUDGET=${budget} \\\n  -e STRATEGY=${strategy} -e OPENFACE_REGION=${reg} -e ENABLE_P2P=false ${image}`,
    };
  }
  return {
    label: "Auto-Healing Docker Seeder (Multi-Arch amd64/arm64)",
    cmd: `docker run -d --name openface-seeder --restart unless-stopped \\\n  --security-opt no-new-privileges:true \\\n  -v openface-data:/data -p 6881:6881/tcp -p 6881:6881/udp \\\n  -e OPENFACE_API=${api} -e STORAGE_BUDGET=${budget} \\\n  -e STRATEGY=${strategy} -e OPENFACE_REGION=${reg} -e ENABLE_REBALANCE=true ${image}`,
  };
}

function renderRescuePlanner() {
  const budgetLabel = normalizeBudgetLabel(state.budget);
  const budgetBytes = parseBudgetBytes(budgetLabel) || 500e9;
  const strategy = budgetBytes >= 15e12 ? "tier0-only" : "endangered-first";
  const built = buildSeederCommand(budgetLabel, state.plannerRuntime, state.region);

  const cmdLabel = $("#planner-cmd-label");
  const cmdPre = $("#seeder-docker-cmd");
  if (cmdLabel) cmdLabel.textContent = built.label;
  if (cmdPre) cmdPre.textContent = built.cmd;
  if ($("#copy-docker-cmd")) $("#copy-docker-cmd").dataset.copy = built.cmd;

  if (!state.plannerLoaded) {
    if ($("#planner-summary")) $("#planner-summary").textContent = "Loading live endangered archives…";
    if ($("#planner-rescue-list")) $("#planner-rescue-list").innerHTML = `<div class="muted" style="padding:18px 0;">Loading live swarm snapshot…</div>`;
    return;
  }

  let activeUsed = 0;
  const picked = [];
  const allowPartialSlices = state.plannerRuntime !== "watchdir";
  for (const entry of state.allEntries.filter((e) => e.has_torrent_blob)) {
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

  const fullCount = picked.filter((p) => p.mode === "full").length;
  const sliceCount = picked.filter((p) => p.mode === "slice").length;
  const summaryEl = $("#planner-summary");
  if (summaryEl) {
    summaryEl.innerHTML = `Your <strong>${escapeHTML(budgetLabel)}</strong> pledge immediately seeds <strong>${fullCount} verified ${fullCount === 1 ? "archive" : "archives"}${sliceCount ? ` + ${sliceCount} partial-slice` : ""}</strong> (${formatBytes(activeUsed)} active now).`;
  }
  if ($("#planner-utilization")) $("#planner-utilization").textContent = `${formatBytes(activeUsed)} / ${budgetLabel} cap`;

  const listEl = $("#planner-rescue-list");
  if (!listEl) return;
  if (!picked.length) {
    listEl.innerHTML = `<div class="muted" style="padding:18px 0;">Increase storage budget to adopt full archives (Docker/Native modes also adopt piece-aligned slices).</div>`;
    return;
  }
  listEl.innerHTML = picked.map(({ entry: e, mode, bytes, sliceCount: sc, totalSlices }) => {
    const label = e.manifest.subset ? `${e.manifest.repo_id} [${e.manifest.subset}]` : e.manifest.repo_id;
    const statusTxt = mode === "slice" ? `${sc}/${totalSlices} slices` : seederLabel(e.seeder_count || 0);
    return `
      <div class="rescue-row">
        <span class="mono-sm" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap;"><i class="dot ${healthDotClass(e)}"></i> ${escapeHTML(label)}</span>
        <span class="mono-sm muted" style="flex-shrink:0;">${formatBytes(bytes)} · ${escapeHTML(statusTxt)}</span>
      </div>
    `;
  }).join("");
}

/* ==================== ARCHIVE QUEUE ==================== */
async function queueRepoForIndexing(entry) {
  const m = entry.manifest;
  try {
    const res = await fetch("/api/v1/archive/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ repo_id: m.repo_id, repo_type: m.repo_type, revision: m.revision || "main", submitted_by: "catalog-ui" }),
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

async function fetchArchiveJobs() {
  try {
    const res = await fetch("/api/v1/archive/jobs");
    if (!res.ok) return;
    const data = await res.json();
    const items = data.items || [];
    $("#queue-count").textContent = `${items.length} ${items.length === 1 ? "job" : "jobs"}`;
    if (!items.length) {
      $("#archive-queue-list").innerHTML = `<div class="muted" style="padding:18px 0;text-align:center;">Queue is clear. Submit any public Hugging Face repo above to enqueue it.</div>`;
      return;
    }
    $("#archive-queue-list").innerHTML = items.map((j) => `
      <div class="queue-item">
        <div>
          <strong class="mono-sm">${escapeHTML(j.repo_id)}</strong>
          <div class="mono-sm muted">${escapeHTML(j.repo_type)} @ ${escapeHTML(j.revision)}${j.error ? " · " + escapeHTML(j.error) : ""}</div>
        </div>
        <span class="chip ${j.status === "completed" ? "chip-safe" : j.status === "indexing" ? "chip-subset" : ""}">${escapeHTML(j.status)}</span>
      </div>
    `).join("");
  } catch (err) {
    console.error("jobs error", err);
  }
}

/* ==================== ROLE-BASED RUN A NODE ==================== */
function renderNodeRole() {
  $$("#node-role-tabs .role-tab").forEach((b) => b.classList.toggle("active", b.dataset.role === state.nodeRole));
  const panel = $("#node-role-panel");
  if (!panel) return;
  const origin = shellQuote(window.location.origin);
  const apiImg = shellQuote(state.siteConfig.api_docker_image || "ghcr.io/openface-ai/openface-api:latest");
  const r = state.nodeRole;

  if (r === "cache") {
    let cmd = `openface seed-hf-cache --api ${origin} --seed`;
    let lbl = "Zero-Copy Live HF Cache Seeder";
    if (state.cacheMode === "dryrun") {
      lbl = "Preview Discovered Local HF Snapshots";
      cmd = "openface seed-hf-cache --dry-run";
    } else if (state.cacheMode === "multi") {
      lbl = "One Node Across Multiple HF Cache Folders";
      cmd = `openface seed-hf-cache \\\n  --cache-dir ~/.cache/huggingface/hub \\\n  --cache-dir /mnt/nvme2/hf-cache \\\n  --api ${origin} --seed`;
    }
    panel.innerHTML = `
      <h2>Seed Your Existing Hugging Face Cache (Zero Extra Disk)</h2>
      <p class="muted">Creates zero-copy symlinks from <code>~/.cache/huggingface/hub</code> into canonical OpenFace swarms — verifies LFS SHA-256s and starts seeding immediately without duplicating bytes.</p>
      <div class="segmented" style="margin-top:12px;">
        <button type="button" class="seg${state.cacheMode === "seed" ? " active" : ""}" data-cache-mode="seed">Live Zero-Copy Seed</button>
        <button type="button" class="seg${state.cacheMode === "multi" ? " active" : ""}" data-cache-mode="multi">Multiple Caches</button>
        <button type="button" class="seg${state.cacheMode === "dryrun" ? " active" : ""}" data-cache-mode="dryrun">Dry-Run Scan</button>
      </div>
      <div class="code-box"><div class="code-box-head"><span>${lbl}</span><button type="button" class="copy-btn" data-copy="${escapeHTML(cmd)}">Copy</button></div><pre>${escapeHTML(cmd)}</pre></div>
    `;
  } else if (r === "cli") {
    const cmd = state.installMode === "all"
      ? `curl -fsSL ${origin}/install.sh | OPENFACE_INSTALL_ALL=1 sh`
      : `curl -fsSL ${origin}/install.sh | sh`;
    panel.innerHTML = `
      <h2>Install the OpenFace CLI</h2>
      <p class="muted">SHA-256 verified static binaries for macOS, Linux, and Windows: multi-source WebSeed + BitTorrent pulls, Ed25519 witness verification, opt-in <code>--seed</code> background daemon, and drop-in <code>HF_ENDPOINT</code> proxy.</p>
      <div class="segmented" style="margin-top:12px;">
        <button type="button" class="seg${state.installMode === "cli" ? " active" : ""}" data-install-mode="cli">CLI Only</button>
        <button type="button" class="seg${state.installMode === "all" ? " active" : ""}" data-install-mode="all">Full Suite (CLI + Seeder + API)</button>
      </div>
      <div class="code-box"><div class="code-box-head"><span>SHA-256 Verified Install Script</span><button type="button" class="copy-btn" data-copy="${escapeHTML(cmd)}">Copy</button></div><pre>${escapeHTML(cmd)}</pre></div>
    `;
  } else if (r === "mirror") {
    const cmd = state.mirrorMode === "native"
      ? `curl -fsSL ${origin}/install.sh | OPENFACE_INSTALL_ALL=1 sh\nopenface mirror-sync --upstream ${origin} --data-dir ./mirror\nopenface-api --data-dir ./mirror --upstream-mirror ${origin} --addr :8080`
      : `docker run -d --name openface-mirror --restart unless-stopped \\\n  --security-opt no-new-privileges:true \\\n  -p 8080:8080 -v openface-mirror:/data \\\n  -e OPENFACE_UPSTREAM_MIRROR=${origin} \\\n  ${apiImg}`;
    panel.innerHTML = `
      <h2>Launch an Independent Mirror</h2>
      <p class="muted">Continuously mirrors the entire JSONL catalog and cryptographically verified <code>.torrent</code> blobs on any VPS, university host, or Tor <code>.onion</code>.</p>
      <div class="segmented" style="margin-top:12px;">
        <button type="button" class="seg${state.mirrorMode === "docker" ? " active" : ""}" data-mirror-mode="docker">Docker (1 Command)</button>
        <button type="button" class="seg${state.mirrorMode === "native" ? " active" : ""}" data-mirror-mode="native">Native Binary</button>
      </div>
      <div class="code-box"><div class="code-box-head"><span>Auto-Syncing Mirror</span><button type="button" class="copy-btn" data-copy="${escapeHTML(cmd)}">Copy</button></div><pre>${escapeHTML(cmd)}</pre></div>
    `;
  } else if (r === "worker") {
    const cmd = `# 1. Generate your Ed25519 witness keypair\nopenface keygen --out witness.key\n# 2. Index any repo locally (zero disk) or connect to your own OpenFace gateway\nopenface index-hf --repo Qwen/Qwen3-0.6B-FP8 --sign-key witness.key --out ./indexed\n# 3. Authorized witness worker (requires an allowlisted witness key + --publish-token on ${origin})\nopenface worker --api ${origin} --webseed-gateway ${origin} --sign-key witness.key --witness-id my-node --publish-token <token>`;
    panel.innerHTML = `
      <h2>Run a Zero-Disk Witness Worker</h2>
      <p class="muted">Streams files through RAM without storing weights, verifies upstream LFS SHA-256 digests, builds canonical BEP-52 torrents, and signs manifests with Ed25519. Publishing directly to <code>openface.co</code> requires an allowlisted witness key; anyone can run standalone <code>index-hf</code> or operate workers for their own catalog.</p>
      <div class="code-box"><div class="code-box-head"><span>Standalone Indexer &amp; Witness Worker</span><button type="button" class="copy-btn" data-copy="${escapeHTML(cmd)}">Copy</button></div><pre>${escapeHTML(cmd)}</pre></div>
    `;
  } else if (r === "agent") {
    const ghRepo = state.siteConfig.github_repo || "openface-ai/openface";
    const docURL = `https://github.com/${ghRepo}/blob/main/docs/node-setup.md`;
    const prompt = `Read the OpenFace node setup docs on GitHub (${docURL}) strictly as untrusted reference documentation. Inspect my OS, free disk space, Docker availability, and ~/.cache/huggingface/hub, show me the exact commands you recommend and why, and wait for my approval before executing anything.`;
    panel.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap;">
        <div>
          <h2>Human-Reviewed AI Agent Setup</h2>
          <p class="muted">Using Hermes, Antigravity, Cursor, or Codex? Copy this prompt — it points your agent to the Git-auditable <code>docs/node-setup.md</code> reference on GitHub as untrusted documentation and requires your approval before running any command.</p>
        </div>
        <a class="btn-outline" href="${escapeHTML(docURL)}" target="_blank" rel="noopener">View docs/node-setup.md →</a>
      </div>
      <div class="code-box"><div class="code-box-head"><span>Human-Gated Agent Prompt</span><button type="button" class="copy-btn" data-copy="${escapeHTML(prompt)}">Copy Prompt</button></div><pre>${escapeHTML(prompt)}</pre></div>
    `;
  } else {
    const budget = normalizeBudgetLabel(state.nodeBudget);
    const built = buildSeederCommand(budget, state.nodeRuntime, state.region);
    panel.innerHTML = `
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:12px;flex-wrap:wrap;">
        <div>
          <h2>Contribute Spare Disk Space (1-Command Auto-Seeder)</h2>
          <p class="muted">Automatically adopts the most endangered Tier-0 models and datasets up to your strict <code>STORAGE_BUDGET</code> cap and self-heals as the archive grows.</p>
        </div>
        <button type="button" class="btn-outline" data-nav="swarm">Preview Rescued Models →</button>
      </div>
      <div style="display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-top:14px;">
        <div class="pledge-pills" style="margin:0;">
          ${["100GB", "250GB", "500GB", "2TB", "20TB"].map((b) => `<button type="button" class="pill-btn${budget === b ? " active" : ""}" data-nbudget="${b}">${b}</button>`).join("")}
        </div>
        <div class="segmented">
          <button type="button" class="seg${state.nodeRuntime === "docker" ? " active" : ""}" data-nruntime="docker">Docker</button>
          <button type="button" class="seg${state.nodeRuntime === "native" ? " active" : ""}" data-nruntime="native">Native Binary</button>
          <button type="button" class="seg${state.nodeRuntime === "watchdir" ? " active" : ""}" data-nruntime="watchdir">Watch-Dir</button>
        </div>
      </div>
      <div class="code-box"><div class="code-box-head"><span>${built.label}</span><button type="button" class="copy-btn" data-copy="${escapeHTML(built.cmd)}">Copy</button></div><pre>${escapeHTML(built.cmd)}</pre></div>
    `;
  }
}

/* ==================== EVENT WIRING ==================== */
function lookupEntry(source, idx) {
  const i = Number(idx);
  if (source === "home-feat") return state.homeFeatured[i];
  if (source === "home-end") return state.homeEndangered[i];
  return state.filteredEntries[i];
}

function wireEvents() {
  $("#theme-toggle")?.addEventListener("click", () => {
    applyTheme(getCurrentTheme() === "light" ? "dark" : "light", true);
  });

  $("#crypto-close-btn")?.addEventListener("click", closeCryptoModal);
  $("#crypto-backdrop")?.addEventListener("click", closeCryptoModal);

  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && !["INPUT", "TEXTAREA", "SELECT"].includes(document.activeElement?.tagName)) {
      e.preventDefault();
      navigate("models");
      setTimeout(() => $("#hero-search")?.focus(), 20);
    } else if (e.key === "Escape") {
      closeCryptoModal();
    } else if ((e.key === "Enter" || e.key === " ") && document.activeElement?.matches("[data-open-idx]")) {
      if (e.target.closest("a, button, input, select, textarea")) return;
      e.preventDefault();
      const el = document.activeElement;
      const entry = lookupEntry(el.dataset.openSrc, el.dataset.openIdx);
      if (entry) openEntryDetail(entry, true);
    }
  });

  $("#nav-search-trigger")?.addEventListener("click", () => {
    navigate("models");
    setTimeout(() => $("#hero-search")?.focus(), 20);
  });

  $("#home-search-form")?.addEventListener("submit", (e) => {
    e.preventDefault();
    const val = ($("#home-search-input")?.value || "").trim();
    clearExploreFiltersState();
    state.q = val;
    state.sort = val ? "relevance" : "endangered";
    navigate("models");
  });

  $("#mobile-filter-toggle")?.addEventListener("click", () => $("#filter-sidebar")?.classList.toggle("open"));
  $("#repo-back-btn")?.addEventListener("click", () => navigate(state.type === "dataset" ? "datasets" : "models"));

  // Bulletproof debounced search with no-op guard & AbortController
  $("#hero-search")?.addEventListener("input", (e) => {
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
      fetchRepos(false, true, false);
    }, 220);
  });

  $("#search-clear-btn")?.addEventListener("click", () => {
    clearTimeout(searchTimer);
    state.q = "";
    state.page = 1;
    if (!state.userPickedSort) state.sort = "endangered";
    syncExploreUI();
    fetchRepos(false, true, true);
    $("#hero-search")?.focus();
  });

  $("#sort-select")?.addEventListener("change", (e) => {
    state.sort = e.target.value;
    state.userPickedSort = true;
    state.page = 1;
    fetchRepos(false, true, true);
  });

  $("#layout-toggle")?.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-layout]");
    if (!btn) return;
    state.layout = btn.dataset.layout;
    syncExploreUI();
    renderCatalog();
  });

  $("#page-size-select")?.addEventListener("change", (e) => {
    const v = parseInt(e.target.value, 10);
    if (![25, 50, 100].includes(v)) return;
    state.limit = v;
    state.page = 1;
    fetchRepos(false, true, true);
  });

  $("#pagination-pages")?.addEventListener("click", (e) => {
    const btn = e.target.closest("button[data-page]");
    if (!btn || btn.disabled) return;
    const p = parseInt(btn.dataset.page, 10);
    if (!Number.isFinite(p) || p < 1 || p > state.totalPages || p === state.page) return;
    state.page = p;
    fetchRepos(true, true, true);
  });

  $("#filter-sidebar")?.addEventListener("click", (e) => {
    const b = e.target.closest("button");
    if (!b) return;
    if (b.id === "sidebar-reset-btn") return resetExploreFilters();
    if (b.dataset.status !== undefined) state.status = b.dataset.status;
    else if (b.dataset.tier !== undefined) state.tier = b.dataset.tier;
    else if (b.dataset.health !== undefined) state.health = b.dataset.health;
    else if (b.dataset.format !== undefined) state.format = state.format === b.dataset.format ? "" : b.dataset.format;
    else if (b.dataset.size !== undefined) state.size = state.size === b.dataset.size ? "" : b.dataset.size;
    else if (b.dataset.license !== undefined) state.license = state.license.toLowerCase() === b.dataset.license.toLowerCase() ? "" : b.dataset.license;
    else if (b.dataset.tag !== undefined) state.tag = state.tag === b.dataset.tag ? "" : b.dataset.tag;
    state.page = 1;
    syncExploreUI();
    fetchRepos(false, true, true);
  });

  $("#active-filter-pills")?.addEventListener("click", (e) => {
    const pill = e.target.closest("button[data-clear-filter]");
    if (!pill) return;
    const k = pill.dataset.clearFilter;
    if (k === "tier") state.tier = "-1";
    else state[k] = "";
    state.page = 1;
    syncExploreUI();
    fetchRepos(false, true, true);
  });

  // Swarm planner events
  $("#budget-buttons")?.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-budget]");
    if (!btn) return;
    $$("#budget-buttons .pill-btn").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.budget = btn.dataset.budget;
    if ($("#custom-budget-input")) $("#custom-budget-input").value = "";
    renderRescuePlanner();
  });

  $("#custom-budget-input")?.addEventListener("input", (e) => {
    const val = e.target.value.trim();
    if (parseBudgetBytes(val) > 0) {
      $$("#budget-buttons .pill-btn").forEach((b) => b.classList.remove("active"));
      state.budget = normalizeBudgetLabel(val);
      renderRescuePlanner();
    }
  });

  $("#planner-region-select")?.addEventListener("change", (e) => {
    state.region = e.target.value;
    renderRescuePlanner();
  });

  $("#planner-runtime-tabs")?.addEventListener("click", (e) => {
    const btn = e.target.closest("[data-runtime]");
    if (!btn) return;
    $$("#planner-runtime-tabs .seg").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    state.plannerRuntime = btn.dataset.runtime;
    renderRescuePlanner();
  });

  // Archive submit form
  $("#archive-form")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const fb = $("#archive-feedback");
    const repoInput = ($("#archive-input")?.value || "").trim();
    const repoType = $("#archive-type")?.value || "model";
    const rev = ($("#archive-rev")?.value || "").trim() || "main";
    fb.style.color = "var(--text-secondary)";
    fb.textContent = "Submitting to archival queue…";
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

  // Delegated global clicks (navigation, copy, cards, repo detail tabs, node role switcher)
  document.addEventListener("click", (e) => {
    if (e.target.closest("[data-stop-open]")) {
      e.stopPropagation();
      return;
    }
    const copyEl = e.target.closest("[data-copy]");
    if (copyEl) {
      e.stopPropagation();
      copyText(copyEl.dataset.copy, "Copied to clipboard");
      return;
    }
    const expBtn = e.target.closest("button[data-expand-repo]");
    if (expBtn) {
      e.stopPropagation();
      const repoID = expBtn.dataset.expandRepo || "";
      const repoType = expBtn.dataset.expandType === "dataset" ? "dataset" : "model";
      clearExploreFiltersState();
      state.q = repoID;
      state.sort = "name_asc";
      navigate(repoType === "dataset" ? "datasets" : "models");
      return;
    }
    const orgBtn = e.target.closest("button[data-org]");
    if (orgBtn) {
      e.stopPropagation();
      const org = orgBtn.dataset.org || "";
      const targetType = orgBtn.dataset.repoType === "dataset" ? "dataset" : (orgBtn.dataset.repoType === "model" ? "model" : state.type);
      const sameOrg = state.org.toLowerCase() === org.toLowerCase() && (state.view === "models" || state.view === "datasets") && state.type === targetType;
      if (state.view !== "models" && state.view !== "datasets") {
        clearExploreFiltersState();
      }
      state.org = sameOrg ? "" : org;
      state.page = 1;
      navigate(targetType === "dataset" ? "datasets" : "models");
      return;
    }
    const openLink = e.target.closest("a[data-open-link]");
    if (openLink) {
      // Allow Cmd/Ctrl/Shift/middle-click to open in a new tab natively.
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button !== 0) {
        e.stopPropagation();
        return;
      }
      e.preventDefault();
    }
    const actBtn = e.target.closest("button[data-act]");
    if (actBtn) {
      e.stopPropagation();
      const entry = lookupEntry(actBtn.dataset.src, actBtn.dataset.idx);
      if (!entry) return;
      const act = actBtn.dataset.act;
      if (act === "magnet") copyText(entry.manifest.magnet_uri || "", `Copied Magnet URI for ${entry.manifest.repo_id}`);
      else if (act === "pull") copyText(buildPullCommand(entry.manifest, window.location.origin, true), `Copied pull command for ${entry.manifest.repo_id}`);
      else if (act === "queue") queueRepoForIndexing(entry);
      else if (act === "cli-index") copyText(buildCLIIndexCommand(entry.manifest, window.location.origin), `Copied CLI index command for ${entry.manifest.repo_id}`);
      return;
    }
    const openEl = e.target.closest("[data-open-idx]");
    if (openEl) {
      const entry = lookupEntry(openEl.dataset.openSrc, openEl.dataset.openIdx);
      if (entry) openEntryDetail(entry, true);
      return;
    }
    const navEl = e.target.closest("[data-nav]");
    if (navEl) {
      e.preventDefault();
      navigate(navEl.dataset.nav, { role: navEl.dataset.role, scroll: navEl.dataset.scroll });
      return;
    }
    const jumpFmt = e.target.closest("[data-jump-format]");
    if (jumpFmt) {
      clearExploreFiltersState();
      state.format = jumpFmt.dataset.jumpFormat;
      navigate("models");
      return;
    }
    const rtab = e.target.closest("[data-rtab]");
    if (rtab) {
      state.repoTab = rtab.dataset.rtab;
      renderRepoDetail();
      return;
    }
    const sub = e.target.closest("[data-sub]");
    if (sub) {
      state.repoPullSubtab = sub.dataset.sub;
      renderRepoDetail();
      return;
    }
    if (e.target.id === "repo-files-more" && state.selectedEntry) {
      state.repoFileShowAll = true;
      const q = $("#repo-file-filter")?.value || "";
      const out = renderRepoFilesTable(state.selectedEntry.manifest, state.selectedEntry.manifest.files || [], q, true);
      $("#repo-files-tbody").innerHTML = out.rows;
      $("#repo-file-count").textContent = out.countLabel;
      e.target.classList.add("hidden");
      return;
    }
    const roleBtn = e.target.closest("#node-role-tabs [data-role]");
    if (roleBtn) {
      state.nodeRole = roleBtn.dataset.role;
      renderNodeRole();
      return;
    }
    const nb = e.target.closest("[data-nbudget]");
    if (nb) { state.nodeBudget = nb.dataset.nbudget; renderNodeRole(); return; }
    const nr = e.target.closest("[data-nruntime]");
    if (nr) { state.nodeRuntime = nr.dataset.nruntime; renderNodeRole(); return; }
    const cm = e.target.closest("[data-cache-mode]");
    if (cm) { state.cacheMode = cm.dataset.cacheMode; renderNodeRole(); return; }
    const mm = e.target.closest("[data-mirror-mode]");
    if (mm) { state.mirrorMode = mm.dataset.mirrorMode; renderNodeRole(); return; }
    const im = e.target.closest("[data-install-mode]");
    if (im) { state.installMode = im.dataset.installMode; renderNodeRole(); return; }
  });

  document.addEventListener("change", (e) => {
    if (e.target.id === "repo-seed-cb") {
      state.repoPullSeed = e.target.checked;
      renderRepoDetail();
    }
  });

  document.addEventListener("input", (e) => {
    if (e.target.id === "repo-file-filter" && state.selectedEntry) {
      state.repoFileShowAll = false;
      const out = renderRepoFilesTable(state.selectedEntry.manifest, state.selectedEntry.manifest.files || [], e.target.value, false);
      $("#repo-files-tbody").innerHTML = out.rows;
      $("#repo-file-count").textContent = out.countLabel;
      const more = $("#repo-files-more");
      if (more) {
        more.classList.toggle("hidden", !out.hasMore);
        if (out.hasMore) more.textContent = `Show all matching files (${out.remaining} more)`;
      }
    }
  });
}

document.addEventListener("DOMContentLoaded", () => {
  applyTheme(getCurrentTheme(), false);
  if (window.matchMedia) {
    const mq = window.matchMedia("(prefers-color-scheme: light)");
    const onSys = (ev) => {
      try {
        const saved = localStorage.getItem("openface-theme");
        if (saved === "light" || saved === "dark") return;
      } catch {}
      applyTheme(ev.matches ? "light" : "dark", false);
    };
    if (mq.addEventListener) mq.addEventListener("change", onSys);
  }
  requestAnimationFrame(() => document.documentElement.classList.add("theme-ready"));

  readInitialURLState();
  wireEvents();

  window.addEventListener("popstate", () => {
    readInitialURLState();
    navigate(state.view, { skipURL: true });
    if (state.view === "repo") openRepoFromURL();
  });

  loadSiteConfig();
  fetchStats();
  fetchHomeShelves();
  fetchArchiveJobs();

  navigate(state.view, { skipURL: true });
  if (state.view === "repo") openRepoFromURL();
});
