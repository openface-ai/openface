"use strict";
const $ = (id) => document.getElementById(id),
  pages = [
    "Overview",
    "History",
    "Files",
    "Archives",
    "Network",
    "Impact",
    "Badges",
  ];
const esc = (v) =>
  String(v ?? "—").replace(
    /[&<>"']/g,
    (c) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        c
      ],
  );
const colors = [
  "#38bdf8",
  "#86efac",
  "#fcd34d",
  "#7dd3fc",
  "#fca5a5",
  "#c4a1ff",
];
const number = (n) =>
  Number.isFinite(n)
    ? n.toLocaleString("en-US", { maximumFractionDigits: 2 })
    : "—";
function bytes(n) {
  if (!Number.isFinite(n)) return "—";
  let k = Math.min(5, Math.floor(Math.log10(Math.max(1, Math.abs(n))) / 3));
  return number(n / 1000 ** k) + " " + ["B", "KB", "MB", "GB", "TB", "PB"][k];
}
const percent = (v, total) =>
  total > 0 ? number((v * 100) / total) + "%" : "—";
const ratio = (a, b) => (b > 0 ? number(a / b) + "×" : "—");
function precise(value) {
  if (!Number.isFinite(value)) return "—";
  return value > 0 && value < 0.1
    ? value.toLocaleString("en-US", { maximumSignificantDigits: 3 })
    : number(value);
}
const bytesPerRateUnit = () => (prefs.units === "Mbps" ? 125000 : 1000000);
function rate(v) {
  const value = v / bytesPerRateUnit();
  return precise(value) + " " + prefs.units;
}
const pair = (k, v) =>
  `<div class="row rule wide"><small>${esc(k)}${hint(k)}</small><b>${esc(v)}</b></div>`;
const panel = (name, html) =>
  `<section class="panel space"><h2>${esc(name)}${hint(name)}</h2>${html}</section>`;
const cards = (items) =>
  '<div class="cards">' +
  items
    .map(
      ([k, v, d], i) =>
        `<div class="panel"><span style="color:${colors[i]}">${esc(k)}${hint(k)}</span><div class="big">${esc(v)}</div><small>${esc(d)}</small></div>`,
    )
    .join("") +
  "</div>";
const bar = (v) =>
  `<div class="bar"><div style="width:${Math.max(0, Math.min(100, v || 0))}%"></div></div>`;
const button = (key, name, val = "") =>
  `<button data-action="${key}" data-value="${esc(val)}">${esc(name)}</button>`;
const defaultPrefs = () => ({
  units: "Mbps",
  compact: false,
  order: [
    "Bandwidth",
    "Storage",
    "Archive activity",
    "Milestones",
    "Daily uploads",
  ],
  hidden: [],
});
let prefs = defaultPrefs();
try {
  let p = JSON.parse(localStorage.openfaceDashboard);
  if (
    Array.isArray(p.order) &&
    p.order.length === prefs.order.length &&
    prefs.order.every((k) => p.order.includes(k)) &&
    Array.isArray(p.hidden) &&
    p.hidden.every((k) => prefs.order.includes(k))
  )
    prefs = p;
} catch {}
function save() {
  try {
    localStorage.openfaceDashboard = JSON.stringify(prefs);
  } catch {}
  document.body.classList.toggle("compact", !!prefs.compact);
}
let snapshot,
  extra,
  stats,
  page,
  paused = false,
  loading = false,
  editing = false,
  drag,
  lastGood = 0,
  minute = 15;
let files = [],
  records = [],
  system = [],
  selection = new Set(),
  traces = new Map(),
  sorts = {},
  exportsByName = {},
  offset = 0;
const f = {
  query: "",
  format: "All",
  repo: "All",
  status: "All",
  risk: "All",
  row: "Extension",
  column: "State",
  value: "Size",
  metric: "Daily uploads",
  chart: "Area",
  days: "30",
  pivot: false,
};
function select(key, label, items) {
  return `<label class="ctrl">${label}<select data-field="${key}">${items.map((x) => `<option${x === f[key] ? " selected" : ""}>${esc(x)}</option>`).join("")}</select></label>`;
}
function controls() {
  let html = "";
  if (page === "History")
    html =
      select("metric", "Measure", [
        "Daily uploads",
        "Daily downloads",
        "Upload rate",
        "Download rate",
        "Connections",
        "RSS",
        "Go heap",
        "Goroutines",
        "CPU %",
        "Read IOPS",
        "Write IOPS",
        "Read speed",
        "Write speed",
      ]) +
      select("chart", "Chart", [
        "Area",
        "Line",
        "Bars",
        "Heatmap",
        "Histogram",
        "Cumulative",
      ]) +
      select("days", "Daily window", ["7", "14", "30", "90", "365"]) +
      button("export", "CSV ↓", "history");
  if (page === "Archives" || page === "Files") {
    html = `<input type="search" data-field="query" placeholder="Search repository or file" aria-label="Search" value="${esc(f.query)}">`;
    if (page === "Files") {
      let unique = (k) => ["All", ...new Set(files.map((x) => x[k]).sort())];
      html +=
        select("format", "Extension", unique("Extension")) +
        select("repo", "Repository", unique("Repository")) +
        select("status", "State", ["All", "Complete", "Partial", "Pending"]) +
        button("pivot", f.pivot ? "Hide heatmap" : "Show pivot heatmap");
      if (f.pivot) {
        let dims = ["Extension", "Repository", "State", "Tier", "Catalog"];
        html +=
          select("row", "Rows", dims) +
          select("column", "Columns", dims) +
          select("value", "Value", ["Size", "Files", "Completed"]) +
          button("swap", "Swap axes") +
          button("export", "Pivot CSV ↓", "pivot");
      }
    } else
      html += select("risk", "Catalog", [
        "All",
        "Endangered",
        "Rescued",
        "Tier 0",
        "Full",
        "Slices",
      ]);
    html += button("clear", "Reset filters") + button("export", "CSV ↓", page);
  }
  $("controls").innerHTML = html;
}
function navigate() {
  page =
    pages.find((p) => p.toLowerCase() === location.hash.slice(1)) || "Overview";
  editing = false;
  offset = 0;
  $("heading").textContent = page === "Overview" ? "Seeder overview" : page;
  $("nav").innerHTML = pages
    .map(
      (p) =>
        `<a class="${p === page ? "on" : ""}" href="#${p.toLowerCase()}">${p}</a>`,
    )
    .join("");
  $("layout").hidden = page !== "Overview";
  $("layout").textContent = "Edit layout";
  controls();
  render();
  window.scrollTo(0, 0);
}
function chart(lines, labels, type = "Area", colorStart = 0) {
  if (
    !labels.length ||
    lines.some((l) => l.values.some((v) => !Number.isFinite(v)))
  )
    return "<p>Waiting for samples…</p>";
  const peak = Math.max(...lines.flatMap((l) => l.values));
  const { name, fmt } = lines[0];
  // Choose rounded steps in the displayed units, then plot raw values.
  const unit = fmt === rate ? bytesPerRateUnit() : 1;
  const scaleValues = chartScale(
    peak / unit,
    fmt === bytes || ["Connections", "Goroutines", "Samples"].includes(name),
  );
  const max = scaleValues.max * unit;
  const ticks = scaleValues.ticks.map((v) => v * unit);
  const n = labels.length;
  let legend =
    '<div class="legend">' +
    lines
      .map(
        (l, i) =>
          `<span style="color:${colors[i + colorStart]}">● ${esc(l.name)}${hint(l.name)} &nbsp; ${esc(l.fmt(l.values.at(-1)))}</span>`,
      )
      .join("") +
    "</div>";
  let axis = `<div class="row muted"><span>${esc(labels[0])}</span><span>Peak${hint("Peak")} ${esc(fmt(peak))}</span><span>${esc(labels.at(-1))}</span></div>`;
  let tooltip = (i) =>
    esc(
      labels[i] +
        " · " +
        lines.map((l) => l.name + " " + l.fmt(l.values[i])).join(" · "),
    );
  if (type === "Heatmap")
    return (
      legend +
      `<div class="color-key">${esc(fmt(0))}<span></span>${esc(fmt(max))}</div>` +
      '<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(24px,1fr));gap:4px;margin:16px 0">' +
      lines[0].values
        .map(
          (v, i) =>
            `<div title="${tooltip(i)}" style="height:24px;background:rgba(56,189,248,${0.08 + (0.92 * v) / max});border-radius:4px"></div>`,
        )
        .join("") +
      "</div>" +
      axis
    );
  let x = (i) => (n === 1 ? 500 : (i * 1000) / (n - 1)),
    y = (v) => 202 - (198 * v) / max;
  const scale = ticks
    .map(
      (v) => `<span style="top:${(100 * y(v)) / 210}%">${esc(fmt(v))}</span>`,
    )
    .join("");
  let svg = ticks
    .map(y)
    .map(
      (h) => `<path d="M0 ${h}h1000" stroke="#303038" stroke-dasharray="4 5"/>`,
    )
    .join("");
  lines.forEach(({ values }, j) => {
    const c = colors[j + colorStart],
      path = values
        .map((v, i) => (i ? "L" : "M") + x(i) + " " + y(v))
        .join(" ");
    if (type === "Bars")
      svg += values
        .map(
          (v, i) =>
            `<rect x="${(i * 1000) / n}" y="${y(v)}" width="${850 / n}" height="${202 - y(v)}" fill="${c}"/>`,
        )
        .join("");
    else
      svg += `<defs><linearGradient id="gradient${j + colorStart}" x2="0" y2="1"><stop stop-color="${c}" stop-opacity=".35"/><stop offset="1" stop-color="${c}" stop-opacity=".01"/></linearGradient></defs>${type === "Area" ? `<path d="${path}L1000 202H0Z" fill="url(#gradient${j + colorStart})"/>` : ""}<path d="${path}" stroke="${c}" stroke-width="2" fill="none" vector-effect="non-scaling-stroke"/><circle cx="${x(n - 1)}" cy="${y(values.at(-1))}" r="4" fill="${c}"/>`;
  });
  return (
    legend +
    `<div class="plot"><div class="scale">${scale}</div><svg viewBox="0 0 1000 210" preserveAspectRatio="none">${svg}${labels.map((_, i) => `<rect x="${(i * 1000) / n}" width="${1000 / n}" height="210" fill="transparent" class="hit"><title>${tooltip(i)}</title></rect>`).join("")}</svg></div>` +
    axis
  );
}
function table(key, headers, rows, formats = {}, limit = 0) {
  let [col, dir] = sorts[key] || [0, 1];
  if (col >= headers.length) col = 0;
  let data = rows.slice().sort(
    (a, b) =>
      dir *
      (typeof a[col] === "number" && typeof b[col] === "number"
        ? a[col] - b[col]
        : String(a[col]).localeCompare(String(b[col]), undefined, {
            numeric: true,
          })),
  );
  exportsByName[key] = [headers, ...data];
  let numeric = headers.map((_, i) => typeof data[0]?.[i] === "number");
  if (!data.length) return "<p>No matching records.</p>";
  let pager = "";
  if (limit) {
    if (offset >= data.length) offset = 0;
    pager = `<div class="row tools">${button("prev", "Previous")}<small>${offset + 1}–${Math.min(offset + limit, data.length)} of ${data.length}</small>${button("next", "Next")}</div>`;
    data = data.slice(offset, offset + limit);
  }
  return (
    `<div class="scroll"><table><thead><tr>${headers.map((h, i) => `<th class="${numeric[i] ? "num" : ""}"><button class="sort" data-action="sort" data-value="${key}:${i}">${esc(h)} ${col === i ? (dir === 1 ? "↑" : "↓") : "↕"}</button>${hint(key === "pivot" && i > 0 && i < headers.length - 1 ? f.value : h)}</th>`).join("")}</tr></thead><tbody>${data
      .map(
        (r) =>
          "<tr>" +
          r
            .slice(0, headers.length)
            .map(
              (v, i) =>
                `<td class="${numeric[i] ? "num" : ""}">${formats[i] ? formats[i](v, r) : esc(v)}</td>`,
            )
            .join("") +
          "</tr>",
      )
      .join("")}</tbody></table></div>` + pager
  );
}
const clock = (t) => new Date(t).toISOString().slice(11, 19);
const catalog = (a) =>
  a.endangered ? "Endangered" : a.rescued ? "Rescued" : "Standard";
const pill = (v) =>
  `<span class="pill ${v === "Endangered" ? "warn" : v === "Rescued" ? "tag" : ""}">${esc(v)}</span>`;
function archiveTable(a, key) {
  return table(
    key,
    ["Archive", "Catalog", "Tier", "Coverage", "Committed"],
    a.map((r) => [
      r.repo_id + (r.subset ? " · " + r.subset : ""),
      catalog(r),
      r.tier ?? "—",
      r.full ? "Full" : "Slices",
      r.size_bytes,
    ]),
    { 1: pill, 4: bytes },
  );
}
function bandwidth() {
  const all = stats.recent_rates || [],
    a = all.filter(
      (x) =>
        Date.parse(all.at(-1).timestamp) - Date.parse(x.timestamp) <=
        minute * 60000,
    );
  return (
    '<div class="group tools">' +
    [1, 5, 15]
      .map((n) => button("range", (minute === n ? "✓ " : "") + n + "m", n))
      .join("") +
    "</div>" +
    (() => {
      const lines = ["Upload", "Download"].map((name) => ({
          name,
          fmt: rate,
          values: a.map((r) => r[name.toLowerCase() + "_rate_bps"]),
        })),
        labels = a.map((x) => clock(x.timestamp));
      return (
        (prefs.split
          ? '<div class="split">' +
            lines.map((l, i) => chart([l], labels, "Area", i)).join("") +
            "</div>"
          : chart(lines, labels)) +
        '<div class="group tools">' +
        button("split", prefs.split ? "Overlay charts" : "Split charts") +
        "</div>"
      );
    })() +
    pair(
      "Upload limit",
      snapshot.max_upload_bps ? rate(snapshot.max_upload_bps) : "Unlimited",
    )
  );
}
function storage() {
  let pct = snapshot.storage_budget_bytes
    ? (100 * snapshot.used_bytes) / snapshot.storage_budget_bytes
    : 0;
  return (
    `<div class="ring"><svg viewBox="0 0 160 160" style="transform:rotate(-90deg)"><circle cx="80" cy="80" r="70" fill="none" stroke="#292930" stroke-width="12"/><circle cx="80" cy="80" r="70" pathLength="100" stroke="#38bdf8" stroke-width="12" fill="none" stroke-dasharray="${Math.min(100, pct)} 100"/></svg><div><b>${bytes(snapshot.used_bytes)}</b><br><small>of ${bytes(snapshot.storage_budget_bytes)}</small></div></div>` +
    pair("Volume free", bytes(snapshot.disk_free_bytes)) +
    pair("Free space floor", bytes(snapshot.min_free_disk_bytes)) +
    pair(
      "Volume used",
      percent(snapshot.disk_used_bytes, snapshot.disk_total_bytes),
    ) +
    diskPanel()
  );
}
function awards(full) {
  let next = snapshot.next_milestone,
    a = snapshot.milestones || [];
  return (
    (next
      ? pair(next.name, number(next.percent) + "%") + bar(next.percent)
      : "") +
    (full ? '<div class="grid">' : "") +
    (full ? a : a.filter((x) => x.earned).slice(-3))
      .map(
        (m, i) =>
          `<div class="${full ? "panel" : ""} award"><svg viewBox="0 0 48 50"><path d="M24 2L45 13V36L24 48L3 36V13Z" fill="#191921" stroke="${m.earned ? colors[i % 6] : "#666"}" stroke-width="2"/><path d="${m.earned ? "M13 25L21 33L35 17" : "M15 25H33"}" stroke="${m.earned ? colors[i % 6] : "#666"}" fill="none" stroke-width="3"/></svg><div><b>${esc(m.name)}</b><small>${esc(m.description)}</small>${full ? "<small>" + esc(m.earned ? "Earned locally " + (m.earned_at || "").slice(0, 10) : "In progress") + "</small>" : ""}</div></div>`,
      )
      .join("") +
    (full ? "</div>" : '<a href="#badges">All local milestones →</a>')
  );
}
function overview() {
  let a = snapshot.adopted || [],
    blocks = {
      Bandwidth: bandwidth,
      Storage: storage,
      "Archive activity": () =>
        archiveTable(a.slice(0, 5), "top") +
        '<p><a href="#archives">All assignments →</a></p>',
      Milestones: () => awards(false),
      "Daily uploads": () =>
        dailyChart(stats.recent_daily || [], "uploaded", "Bars"),
    };
  let visible = prefs.order.filter((k) => !prefs.hidden.includes(k));
  return (
    cards([
      [
        "↑ Upload",
        rate(stats.upload_rate_bps),
        bytes(stats.today_uploaded) + " today",
      ],
      [
        "↓ Download",
        rate(stats.download_rate_bps),
        bytes(stats.today_downloaded) + " today",
      ],
      [
        "Peer connections",
        stats.active_peers,
        stats.active_torrents + " active torrents",
      ],
      [
        "Share ratio",
        ratio(stats.lifetime_uploaded, stats.lifetime_downloaded),
        bytes(stats.lifetime_uploaded) + " uploaded",
      ],
    ]) +
    (editing
      ? '<div class="group tools">' +
        prefs.hidden.map((k) => button("show", "Show " + k, k)).join("") +
        "</div>"
      : "") +
    '<div id="modules">' +
    visible
      .map(
        (k, i) =>
          `<section class="panel ${i === visible.length - 1 && i % 2 === 0 ? "full" : ""}" draggable="${editing}" data-module="${k}">${editing ? `<div class="group move">⠿ ${button("up", "Earlier", k) + button("down", "Later", k) + button("hide", "Hide", k)}</div>` : ""}<h2>${esc(k)}${hint(k)}</h2>${blocks[k]()}</section>`,
      )
      .join("") +
    "</div>"
  );
}
function dailyChart(a, key, mode) {
  return series(
    a.map((x) => x.date),
    a.map((x) => x[key]),
    key,
    bytes,
    mode,
  );
}
function series(labels, values, name, fmt, mode) {
  exportsByName.history = [
    ["UTC", name],
    ...labels.map((v, i) => [v, values[i]]),
  ];
  if (mode === "Cumulative") {
    if (fmt !== bytes || !name.endsWith("ed"))
      return "<p>Cumulative totals require daily uploads or downloads.</p>";
    let total = 0;
    values = values.map((v) => (total += v));
  }
  if (mode === "Histogram" && values.length) {
    let max = Math.max(...values) || 1,
      bins = Array(12).fill(0);
    values.forEach((x) => bins[Math.min(11, Math.floor((x / max) * 12))]++);
    labels = bins.map(
      (_, i) => fmt((i * max) / 12) + " – " + fmt(((i + 1) * max) / 12),
    );
    values = bins;
    fmt = number;
    mode = "Bars";
    name = "Samples";
  }
  return chart([{ name, values, fmt }], labels, mode);
}
function historyView() {
  let daily = (extra.daily || []).filter(
    (x) =>
      x.date >=
      new Date(Date.parse(extra.time) - (Number(f.days) - 1) * 86400000)
        .toISOString()
        .slice(0, 10),
  );
  let rates = stats.recent_rates || [],
    html,
    note;
  if (f.metric.startsWith("Daily")) {
    html = dailyChart(
      daily,
      f.metric === "Daily uploads" ? "uploaded" : "downloaded",
      f.chart,
    );
    note = "Recorded UTC days only · Today is partial · Gaps are omitted";
  } else if (f.metric.endsWith("rate")) {
    let field =
      f.metric === "Upload rate" ? "upload_rate_bps" : "download_rate_bps";
    html = series(
      rates.map((x) => clock(x.timestamp)),
      rates.map((x) => x[field]),
      f.metric,
      rate,
      f.chart,
    );
    note = "Last 15 minutes · UTC · CSV values in bytes/s";
  } else {
    let a = system.filter((x) => Number.isFinite(x[f.metric]));
    html = series(
      a.map((x) => clock(x.time)),
      a.map((x) => x[f.metric]),
      f.metric,
      f.metric === "CPU %"
        ? (v) => precise(v) + "%"
        : f.metric.endsWith("IOPS")
          ? (v) => precise(v) + " IOPS"
          : f.metric.endsWith("speed")
            ? (v) => (v < 1 ? precise(v) + " B" : bytes(v)) + "/s"
            : ["RSS", "Go heap"].includes(f.metric)
              ? bytes
              : number,
      f.chart,
    );
    note =
      "Browser session · UTC · CPU and disk rates cover the visible cgroup, potentially including other workloads. Missing counters are omitted.";
    if (!a.length)
      html =
        "<p>No samples available yet. CPU and disk rates need two readings and visible Linux cgroup v2 counters.</p>";
  }
  const latest = system.at(-1) || {};
  return (
    cards([
      ["RSS", bytes(latest.RSS), "Seeder process"],
      [
        "CPU",
        Number.isFinite(latest["CPU %"]) ? number(latest["CPU %"]) + "%" : "—",
        "Cgroup · one core = 100%",
      ],
      ["Read IOPS", number(latest["Read IOPS"]), "Cgroup"],
      ["Write IOPS", number(latest["Write IOPS"]), "Cgroup"],
    ]) +
    panel(f.metric, html + "<p>" + note + "</p>") +
    panel(
      "Daily delivery",
      table(
        "daily",
        ["Date · UTC", "Uploaded", "Downloaded", "Share ratio"],
        daily.map((x) => [
          x.date,
          x.uploaded,
          x.downloaded,
          x.downloaded ? x.uploaded / x.downloaded : null,
        ]),
        { 1: bytes, 2: bytes, 3: (v) => (v === null ? "—" : number(v) + "×") },
      ),
    )
  );
}
function pivot(a) {
  let cols = [...new Set(a.map((x) => x[f.column]))].sort(),
    groups = new Map();
  if (cols.length > 60) {
    delete exportsByName.pivot;
    return panel(
      "Pivot heatmap",
      "<p>More than 60 columns. Swap axes or narrow the filter.</p>",
    );
  }
  for (let x of a) {
    let key = x[f.row];
    if (!groups.has(key)) groups.set(key, Array(cols.length).fill(0));
    groups.get(key)[cols.indexOf(x[f.column])] +=
      f.value === "Files" ? 1 : x[f.value];
  }
  let data = [...groups].map(([key, v]) => [
    key,
    ...v,
    v.reduce((s, n) => s + n, 0),
  ]);
  let max = Math.max(1, ...data.map((r) => Math.max(...r.slice(1, -1))));
  let fmt = f.value === "Files" ? number : bytes,
    formats = {};
  cols.forEach(
    (_, i) =>
      (formats[i + 1] = (v) =>
        `<span class="pill" style="background:rgba(56,189,248,${0.04 + (0.4 * v) / max})">${fmt(v)}</span>`),
  );
  formats[cols.length + 1] = fmt;
  return panel(
    "Pivot heatmap · " + f.value,
    table("pivot", [f.row, ...cols, "Total"], data, formats),
  );
}
function fileView() {
  let a = files.filter(
    (x) =>
      (f.repo === "All" || x.Repository === f.repo) &&
      (f.format === "All" || x.Extension === f.format) &&
      (f.status === "All" || x.State === f.status) &&
      (x.Repository + "/" + x.path)
        .toLowerCase()
        .includes(f.query.toLowerCase()),
  );
  let size = a.reduce((n, r) => n + r.Size, 0),
    done = a.reduce((n, r) => n + r.Completed, 0);
  let grid = table(
    "Files",
    [
      "File",
      "Repository",
      "Extension",
      "Size",
      "Drive %",
      "Completed",
      "Progress",
    ],
    a.map((x) => [
      x.path,
      x.Repository,
      x.Extension,
      x.Size,
      snapshot.disk_total_bytes
        ? (100 * x.Size) / snapshot.disk_total_bytes
        : null,
      x.Completed,
      x.Size ? (100 * x.Completed) / x.Size : null,
      x.id,
    ]),
    {
      0: (v, r) =>
        `<button class="link" data-action="trace" data-value="${esc(r[7])}" aria-pressed="${selection.has(r[7])}">${selection.has(r[7]) ? "✓ " : "＋ "}${esc(v)}</button>`,
      3: bytes,
      4: (v) =>
        v == null ? "—" : v > 0 && v < 0.01 ? "&lt;0.01%" : number(v) + "%",
      5: bytes,
      6: (v) => (v == null ? "—" : number(v) + "%"),
    },
    100,
  );
  let selected = [...selection]
    .map((id) => files.find((x) => x.id === id))
    .filter(Boolean);
  let history = "";
  if (selected.length) {
    let lines = selected.map((x) => ({
      name: x.Repository + " / " + x.path,
      values: traces.get(x.id).map((v) => v.value),
      fmt: bytes,
    }));
    let timestamps = [
      ...new Set(selected.flatMap((x) => traces.get(x.id).map((v) => v.time))),
    ].sort();
    let common = timestamps.filter((t) =>
      selected.every((x) => traces.get(x.id).some((v) => v.time === t)),
    );
    lines.forEach((l, i) => {
      let values = new Map(
        traces.get(selected[i].id).map((p) => [p.time, p.value]),
      );
      l.values = common.map((t) => values.get(t));
    });
    exportsByName.series = [
      ["UTC", ...lines.map((x) => x.name)],
      ...common.map((t, i) => [t, ...lines.map((l) => l.values[i])]),
    ];
    history = panel(
      "File completion · browser session",
      chart(lines, common.map(clock), "Line") +
        '<p>Completed bytes since selection. Torrent upload totals are on Network.</p><div class="group">' +
        button("export", "Series CSV ↓", "series") +
        button("clearTrace", "Clear comparison") +
        "</div>",
    );
  }
  return (
    cards([
      ["Files in view", a.length, files.length + " loaded"],
      [
        "Logical size",
        bytes(size),
        percent(size, snapshot.disk_total_bytes) + " of volume",
      ],
      ["Completed", bytes(done), percent(done, size) + " of selection"],
      ["Free space", bytes(snapshot.disk_free_bytes), "Physical volume"],
    ]) +
    (extra.truncated
      ? '<p class="gold">Inventory capped at 5,000 files. Totals and exports cover loaded rows only.</p>'
      : "") +
    (f.pivot ? pivot(a) : "") +
    history +
    panel(
      "File inventory",
      "<p>Choose up to six filenames to compare completion. Sizes describe assigned torrent files, including partial downloads.</p>" +
        grid,
    )
  );
}
function render() {
  if (!snapshot) return;
  let a = snapshot.adopted || [],
    nat = snapshot.nat_status || {},
    el = $("content");
  $("meta").innerHTML =
    `<span class="pill good">Local metrics</span> ${esc(snapshot.region)} · ${esc(snapshot.strategy)} · ${esc(snapshot.active_schedule || "Default limits")}`;
  let views = {
    Overview: overview,
    History: historyView,
    Files: fileView,
    Archives: () =>
      panel(
        "Adopted archives",
        archiveTable(
          a.filter(
            (x) =>
              x.repo_id.toLowerCase().includes(f.query.toLowerCase()) &&
              (f.risk === "All" ||
                (f.risk === "Tier 0"
                  ? x.tier === 0
                  : f.risk === "Full"
                    ? x.full
                    : f.risk === "Slices"
                      ? !x.full
                      : f.risk === "Rescued"
                        ? x.rescued
                        : x.endangered)),
          ),
          "Archives",
        ),
      ),
    Network: () =>
      cards([
        ["Connections", stats.active_peers, "Across torrents"],
        ["Torrents", stats.active_torrents, "Loaded"],
        [
          "Inbound",
          nat.external_reachable || "Unknown",
          "Port " + (nat.listen_port || "—"),
        ],
        [
          "Catalog",
          snapshot.catalog_seeding ? "Seeding" : "Inactive",
          "Snapshot",
        ],
      ]) +
      panel(
        "Torrent activity · current torrent lifetime",
        table(
          "traffic",
          ["Torrent", "Peers", "Connected seeds", "Uploaded", "Downloaded"],
          records.map((x) => [
            x.name,
            x.peers,
            x.seeders,
            x.uploaded,
            x.downloaded,
          ]),
          { 3: bytes, 4: bytes },
        ),
      ) +
      panel(
        "Tracker configuration",
        table(
          "tracker",
          ["Scheme", "Source", "Status", "Torrents"],
          (snapshot.trackers || []).map((t) => [
            t.scheme,
            t.source,
            t.status,
            t.torrent_count,
          ]),
        ),
      ),
    Impact: () =>
      cards([
        ["Today", bytes(stats.today_uploaded), "UTC"],
        ["7 days", bytes(stats.last_7d_uploaded), "Including today"],
        ["30 days", bytes(stats.last_30d_uploaded), "Including today"],
        [
          "Lifetime",
          bytes(stats.lifetime_uploaded),
          stats.active_days + " transfer days",
        ],
      ]) +
      panel(
        "Daily uploads",
        dailyChart(stats.recent_daily || [], "uploaded", "Bars"),
      ) +
      panel(
        "Preservation",
        pair("Tier 0", a.filter((x) => x.tier === 0).length) +
          pair("Endangered", a.filter((x) => x.endangered).length) +
          pair("Rescued", a.filter((x) => x.rescued).length) +
          pair(
            "Lifetime upload / current commitment",
            ratio(stats.lifetime_uploaded, snapshot.used_bytes),
          ),
      ),
    Badges: () => panel("Local milestones", awards(true)),
  };
  let scroll = [...el.querySelectorAll(".scroll")].map((e) => [
    e.scrollLeft,
    e.scrollTop,
  ]);
  hideTip();
  el.innerHTML = views[page]();
  el.querySelectorAll(".scroll").forEach((e, i) => {
    if (scroll[i]) e.scrollTo(...scroll[i]);
  });
}
function download(name) {
  let rows = exportsByName[name];
  if (!rows) return;
  let text = rows
    .map((r) => r.slice(0, rows[0].length).map(csvCell).join(","))
    .join("\r\n");
  let a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob([text], { type: "text/csv" }));
  a.download = "OpenFace-" + name + ".csv";
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 2000);
}
function sample() {
  let current = extra.system || {},
    previous = system.at(-1),
    elapsed = (Date.parse(extra.time) - Date.parse(previous?.time)) / 1000;
  if (elapsed === 0) return;
  function diff(k) {
    let delta = current[k] - previous?.raw[k];
    return elapsed > 0 && Number.isFinite(delta) && delta >= 0
      ? delta / elapsed
      : null;
  }
  let cpu = diff("cpu_usec");
  system.push({
    time: extra.time,
    raw: current,
    Connections: stats.active_peers,
    RSS: current.rss,
    "Go heap": current.heap,
    Goroutines: current.goroutines,
    "CPU %": cpu == null ? null : cpu / 10000,
    "Read IOPS": diff("rios"),
    "Write IOPS": diff("wios"),
    "Read speed": diff("rbytes"),
    "Write speed": diff("wbytes"),
  });
  if (system.length > 720) system.shift();
}
function capture() {
  for (let id of selection) {
    let x = files.find((y) => y.id === id);
    if (!x) {
      selection.delete(id);
      traces.delete(id);
      continue;
    }
    let a = traces.get(id) || [];
    if (a.at(-1)?.time !== extra.time)
      a.push({ time: extra.time, value: x.Completed });
    if (a.length > 720) a.shift();
    traces.set(id, a);
  }
}
function update() {
  let names = extra.names || {},
    adopted = new Map((snapshot.adopted || []).map((x) => [x.repo_id, x]));
  records = (extra.torrents || []).map((t) => ({
    ...t,
    name: names[t.hash] || t.hash.slice(0, 12),
  }));
  files = records.flatMap((t) =>
    (t.files || []).map((x) => {
      let a = adopted.get(t.name),
        name = x.path.split("/").at(-1);
      return {
        id: JSON.stringify([t.hash, x.path]),
        path: x.path,
        Repository: t.name,
        Extension: name.includes(".")
          ? name.split(".").at(-1).toLowerCase()
          : "(none)",
        Tier: a?.tier == null ? "Unknown" : "Tier " + a.tier,
        Catalog: a ? catalog(a) : "Unknown",
        Size: x.size,
        Completed: x.completed,
        State:
          x.completed === x.size
            ? "Complete"
            : x.completed
              ? "Partial"
              : "Pending",
      };
    }),
  );
  sample();
  capture();
}
async function poll() {
  if (loading || paused || document.hidden) return;
  loading = true;
  try {
    const [s, d] = await Promise.all(
      ["/api/stats", "/api/dashboard"].map(async (url) => {
        let r = await fetch(url, {
          cache: "no-store",
          signal: AbortSignal.timeout(12000),
        });
        if (!r.ok) throw Error(r.status);
        return r.json();
      }),
    );
    if (paused) return;
    let changed =
      !snapshot ||
      d.torrents?.length !== extra.torrents?.length ||
      d.torrents?.reduce((n, t) => n + (t.files?.length || 0), 0) !==
        files.length;
    snapshot = s;
    stats = s.stats;
    extra = d;
    update();
    if (
      changed &&
      page === "Files" &&
      !$("controls").contains(document.activeElement)
    )
      controls();
    if (
      !editing &&
      !contentBusy($("content"), document.activeElement) &&
      !$("content").querySelector(".plot:hover") &&
      !drag
    )
      render();
    lastGood = Date.now();
    $("status").textContent = "Updated " + clock(lastGood) + " UTC";
  } catch (e) {
    $("status").textContent = lastGood
      ? "Stale · last update " + clock(lastGood) + " UTC"
      : "Unavailable · retrying";
  } finally {
    loading = false;
  }
}
function move(k, target) {
  let a = prefs.order,
    j = a.indexOf(target);
  if (!a.includes(k) || j < 0) return;
  a.splice(a.indexOf(k), 1);
  a.splice(j, 0, k);
  save();
  render();
}
$("content").ondragstart = (e) => {
  if (editing && e.target instanceof Element)
    drag = e.target.closest("[data-module]")?.dataset.module;
};
$("content").ondragover = (e) => {
  if (drag) e.preventDefault();
};
$("content").ondrop = (e) => {
  e.preventDefault();
  if (e.target instanceof Element)
    move(drag, e.target.closest("[data-module]")?.dataset.module);
  drag = null;
};
$("content").ondragend = () => (drag = null);
$("controls").oninput = (e) => {
  if (e.target.dataset.field) {
    f[e.target.dataset.field] = e.target.value;
    offset = 0;
    render();
  }
};
document.addEventListener("click", (e) => {
  if (!(e.target instanceof Element)) return;
  let b = e.target.closest("[data-action]");
  if (!b) return;
  let { action, value: v } = b.dataset;
  switch (action) {
    case "export":
      return download(v);
    case "split":
      prefs.split = !prefs.split;
      save();
      break;
    case "range":
      minute = Number(v);
      break;
    case "pivot":
      f.pivot = !f.pivot;
      controls();
      break;
    case "swap":
      [f.column, f.row] = [f.row, f.column];
      controls();
      break;
    case "clear":
      Object.assign(f, {
        query: "",
        format: "All",
        repo: "All",
        status: "All",
        risk: "All",
      });
      offset = 0;
      controls();
      break;
    case "prev":
      offset = Math.max(0, offset - 100);
      break;
    case "next":
      if (offset + 100 < exportsByName.Files.length - 1) offset += 100;
      break;
    case "sort": {
      let [key, i] = v.split(":"),
        old = sorts[key];
      sorts[key] = [+i, old?.[0] === +i ? -old[1] : 1];
      offset = 0;
      break;
    }
    case "trace":
      if (selection.has(v)) {
        selection.delete(v);
        traces.delete(v);
      } else if (selection.size < 6) {
        selection.add(v);
        capture();
      } else {
        return;
      }
      break;
    case "clearTrace":
      selection.clear();
      traces.clear();
      break;
    case "hide":
      prefs.hidden.push(v);
      save();
      break;
    case "show":
      prefs.hidden = prefs.hidden.filter((k) => k !== v);
      save();
      break;
    case "up":
    case "down": {
      let a = prefs.order.filter((k) => !prefs.hidden.includes(k));
      return move(v, a[a.indexOf(v) + (action === "up" ? -1 : 1)]);
    }
  }
  render();
});
$("pause").onclick = () => {
  paused = !paused;
  $("pause").textContent = paused ? "Resume feed" : "Pause feed";
  if (paused) $("status").textContent = "Paused";
  else poll();
};
$("settings").onclick = () => {
  $("units").value = prefs.units;
  $("density").checked = prefs.compact;
  $("settingsPanel").showModal();
};
$("close").onclick = () => $("settingsPanel").close();
$("units").onchange = (e) => {
  prefs.units = e.target.value;
  save();
  render();
};
$("density").onchange = (e) => {
  prefs.compact = e.target.checked;
  save();
};
$("reset").onclick = () => {
  prefs = defaultPrefs();
  save();
  render();
  $("settingsPanel").close();
};
$("layout").onclick = () => {
  editing = !editing;
  $("layout").textContent = editing ? "Done" : "Edit layout";
  render();
};
window.onhashchange = navigate;
document.addEventListener("visibilitychange", poll);
save();
navigate();
poll();
setInterval(poll, 5000);
