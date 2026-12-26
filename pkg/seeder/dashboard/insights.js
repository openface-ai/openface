"use strict";
const help = {
  Upload: [
    "Data your node sends to other peers each second.",
    "2 Mbps means about 15 MB sent in a minute. Higher means more outbound traffic.",
  ],
  Download: [
    "Data arriving from peers each second.",
    "8 Mbps adds about 60 MB in a minute. This uses your incoming bandwidth.",
  ],
  "Peer connections": [
    "Open links across torrents, including idle links.",
    "One peer on two torrents can count twice. An open link can be idle.",
  ],
  "Share ratio": [
    "Bytes sent divided by bytes received for the indicated period.",
    "2× means you sent twice what you received. A dash means no download denominator.",
  ],
  Bandwidth: [
    "Recent network speeds from your node’s perspective.",
    "If blue rises while green stays flat, you are sending faster while receiving at the same rate.",
  ],
  "Upload limit": [
    "Configured ceiling for outgoing traffic.",
    "At 2.4 of 3 Mbps you are using 80% of the limit.",
  ],
  Storage: [
    "Space allocated to adopted archives against the node budget.",
    "3 TB of 4 TB uses 75% of your budget. Other programs also use disk space.",
  ],
  "Volume free": [
    "Unused physical space on the volume.",
    "1.6 TB free can include space reserved for other uses.",
  ],
  "Free space floor": [
    "Space the node aims to leave free.",
    "A 500 GB floor means the node should leave that much unused.",
  ],
  "Disk activity": [
    "Reads and writes across the visible Linux control group. Other programs may contribute.",
    "A busy disk with low network use can mean local verification. Missing counters would show as unavailable.",
  ],
  "Read IOPS": [
    "Disk read operations per second.",
    "120 means 120 reads in one second. Many small reads can raise this even at low MB/s.",
  ],
  "Write IOPS": [
    "Disk write operations per second.",
    "20 means 20 writes each second. Larger writes can move more bytes at the same count.",
  ],
  "Read speed": [
    "Bytes read from storage per second.",
    "12 MB/s means 120 MB read in ten seconds, possibly including verification.",
  ],
  "Write speed": [
    "Bytes written to storage per second.",
    "1 MB/s sustained writes about 60 MB a minute, including other work in the group.",
  ],
  File: [
    "A file inside an archive. Select it to compare local completion over time.",
    "Two archives may both contain config.json. Check the repository column.",
  ],
  Peers: [
    "Active peer connections for this torrent.",
    "Three connections can include idle peers and complete seeds.",
  ],
  "Local progress": [
    "Local bytes completed divided by file size.",
    "50% means half the file is present. You may already be sharing available pieces.",
  ],
  Completed: [
    "Bytes of this file already present locally according to the torrent client.",
    "6 GB of a 10 GB file is 60% complete. It tells you nothing about how much you sent.",
  ],
  Size: [
    "Full size on completion.",
    "A 10 GB file at 60% still has a size of 10 GB.",
  ],
  Extension: [
    "Last suffix in the filename.",
    "Use safetensors to isolate model weights.",
  ],
  Archive: [
    "A repository or subset your node has adopted for storage and sharing.",
    "An assignment can cover a whole model or selected slices. It can be idle.",
  ],
  Coverage: [
    "How much of the archive your node agreed to keep.",
    "Slices means selected parts only. Those parts may still be 100% complete.",
  ],
  Committed: [
    "Budget assigned to this archive.",
    "A 200 GB commitment reserves that amount even while files are arriving.",
  ],
  "Connected seeds": [
    "Connected peers reporting a complete torrent.",
    "Three seeds means three possible sources. They may all be idle.",
  ],
  Files: [
    "Distinct files within the selection.",
    "A file sent ten times counts once here.",
  ],
  Milestones: [
    "Local achievements measured from node statistics.",
    "A 75% bar means three quarters of the target has been reached.",
  ],
};
Object.assign(help, {
  "Drive %": [
    "Full file size divided by the node data volume capacity.",
    "A 10 GB file on a 1 TB volume is 1%, even if still downloading.",
  ],
  "Volume used": [
    "Space used by all programs on the data volume.",
    "90% used leaves 10% free, including reserved space.",
  ],
  Peak: [
    "Largest plotted sample across visible series.",
    "A peak of 3 Mbps is the highest observed speed in this window.",
  ],
  RSS: [
    "Physical memory resident in the seeder process.",
    "500 MB includes memory outside the Go heap.",
  ],
  "Go heap": [
    "Memory occupied by Go heap objects.",
    "A drop after a rise can indicate garbage collection.",
  ],
  Goroutines: [
    "Concurrent Go tasks in the seeder.",
    "100 tasks can be waiting on network traffic. This is not a thread count.",
  ],
  CPU: [
    "CPU use of the visible Linux control group.",
    "150% uses the equivalent of one and a half cores.",
  ],
  Repository: [
    "Model or dataset that owns this file.",
    "A tokenizer and its weights can share one repository.",
  ],
  State: [
    "Local completion status.",
    "Partial means some bytes are present. Pending means none yet.",
  ],
  Catalog: [
    "Archive status in the catalog, or whether this node shares the catalog snapshot.",
    "Endangered flags an archive needing more coverage. Seeding means the catalog itself is shared.",
  ],
  Tier: [
    "Preservation priority from the catalog.",
    "Tier 0 is the highest priority group.",
  ],
  Endangered: [
    "Adopted archives flagged as at risk.",
    "Two means two of your archives need more coverage.",
  ],
  Rescued: [
    "Adopted archives marked rescued by the catalog.",
    "One means a previously at-risk archive has been marked rescued.",
  ],
  "Date · UTC": [
    "Calendar day from midnight to midnight UTC.",
    "A transfer at 00:05 UTC belongs to the new day.",
  ],
  "Daily delivery": [
    "Node totals for each recorded UTC date.",
    "Compare yesterday’s uploaded and downloaded bytes to see which direction was busier.",
  ],
  Uploaded: [
    "Outgoing payload for this row’s day or torrent lifetime.",
    "2 GB means your node sent 2 GB, possibly to several peers.",
  ],
  Downloaded: [
    "Incoming payload for this day or torrent lifetime.",
    "1 GB means your node received 1 GB, including possible retries.",
  ],
  "Daily uploads": [
    "Bytes sent on each recorded UTC day.",
    "A 2 GB bar means you sent that much during that date.",
  ],
  "Daily downloads": [
    "Bytes received on each recorded UTC day.",
    "A 1 GB bar means you received that much during that date.",
  ],
  Torrent: [
    "A set of files shared together.",
    "One model can include several weight shards on the same torrent.",
  ],
  Torrents: [
    "Number of torrent jobs in this scope.",
    "Five loaded torrents may all be waiting for requests.",
  ],
  Inbound: [
    "Whether the node reports external reachability.",
    "Unknown means the port has not been confirmed reachable.",
  ],
  Scheme: ["Tracker transport protocol.", "UDP identifies a datagram tracker."],
  Source: [
    "How the tracker was configured.",
    "A custom source identifies a locally supplied tracker.",
  ],
  Status: [
    "Reported tracker state.",
    "An unreachable tracker may reduce peer discovery.",
  ],
  Today: [
    "Sent since midnight UTC.",
    "1 GB at noon covers only part of today.",
  ],
  "7 days": [
    "Sent over today and the previous six UTC days.",
    "7 GB averages 1 GB per calendar date.",
  ],
  "30 days": [
    "Sent over today and the previous 29 UTC days.",
    "60 GB averages 2 GB per date.",
  ],
  Lifetime: [
    "Total sent since local statistics began.",
    "1 TB includes transfers from previous runs.",
  ],
  "Lifetime upload / current commitment": [
    "All bytes sent divided by currently assigned storage.",
    "2× means you sent twice the space you currently commit.",
  ],
  Total: [
    "Sum across this pivot row.",
    "A total of 5 files includes all displayed column groups.",
  ],
  Samples: [
    "Count of observations in a histogram interval.",
    "10 means ten readings fell in this range.",
  ],
  "File completion · browser session": [
    "Local bytes observed while this tab was recording.",
    "A flat line means local completion has not increased.",
  ],
});
for (const [k, v] of Object.entries({
  "↑ Upload": "Upload",
  "↓ Download": "Download",
  "Upload rate": "Upload",
  "Download rate": "Download",
  "CPU %": "CPU",
  Connections: "Peer connections",
  Progress: "Local progress",
  "Adopted archives": "Archive",
  "Archive activity": "Archive",
  "Tier 0": "Tier",
  "Files in view": "Files",
  "Logical size": "Size",
  "Free space": "Volume free",
  "Local milestones": "Milestones",
  uploaded: "Daily uploads",
  downloaded: "Daily downloads",
  "File inventory": "Files",
  Preservation: "Archive",
  "Tracker configuration": "Status",
  "Torrent activity · current torrent lifetime": "Torrent",
}))
  help[k] = help[v];
function hint(k) {
  if (!Object.hasOwn(help, k)) return "";
  return `<button type="button" class="info" data-help="${esc(k)}" aria-label="Explain ${esc(k)}" aria-describedby="explain">i</button>`;
}
function hideTip() {
  $("explain").hidden = true;
}
function explain(e) {
  if (!(e.target instanceof Element)) return;
  const b = e.target.closest("[data-help]");
  if (!b) {
    if (e.type === "click") hideTip();
    return;
  }
  const k = b.dataset.help;
  if (!Object.hasOwn(help, k)) return;
  const [meaning, example] = help[k],
    tip = $("explain"),
    box = b.getBoundingClientRect();
  tip.innerHTML = `<b>${esc(k)}</b><p>${esc(meaning)}</p><strong>Example</strong> · ${esc(example)}`;
  tip.hidden = false;
  tip.style.left =
    Math.max(6, Math.min(innerWidth - tip.offsetWidth - 6, box.left - 30)) +
    "px";
  tip.style.top =
    Math.max(
      6,
      box.bottom + tip.offsetHeight + 12 > innerHeight
        ? box.top - tip.offsetHeight - 8
        : box.bottom + 8,
    ) + "px";
}
for (const event of ["mouseover", "focusin", "click"])
  document.addEventListener(event, explain);
for (const event of ["mouseout", "focusout"])
  document.addEventListener(event, (e) => {
    if (e.target instanceof Element && e.target.dataset.help) hideTip();
  });
document.addEventListener("scroll", hideTip, true);
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape") hideTip();
});
function diskPanel() {
  const latest = system.at(-1) || {};
  return (
    '<div class="row rule"><b>Disk activity' +
    hint("Disk activity") +
    '</b><small>Linux cgroup</small></div><div class="disk-io">' +
    ["Read", "Write"]
      .map((k) => {
        const speed = latest[k + " speed"];
        return `<div><small>${k} IOPS${hint(k + " IOPS")}</small><b>${number(latest[k + " IOPS"])}</b><small>${Number.isFinite(speed) ? bytes(speed) + "/s" : "—"}${hint(k + " speed")}</small></div>`;
      })
      .join("") +
    "</div>"
  );
}

// Use the same values for the plotted grid and the HTML labels. Keeping text
// outside the stretched SVG preserves its size on narrow and split charts.
function chartScale(peak, whole = false) {
  if (!Number.isFinite(peak) || peak <= 0) return { max: 1, ticks: [1, 0] };
  const target = peak / 4;
  const magnitude = 10 ** Math.floor(Math.log10(target));
  const step =
    [1, 2, 2.5, 5, 10]
      .map((n) => n * magnitude)
      .find((n) => n >= target && (!whole || Number.isInteger(n))) || 1;
  const count = Math.max(1, Math.ceil(peak / step));
  if (!Number.isFinite(count * step)) return { max: peak, ticks: [peak, 0] };
  return {
    max: count * step,
    ticks: Array.from({ length: count + 1 }, (_, i) => (count - i) * step),
  };
}

// An info button may keep focus after the explanation closes. Preserve other
// focused controls while allowing the next poll to replace a dismissed hint.
function contentBusy(content, active) {
  return (
    content.contains(active) &&
    !(active.matches(".info") && $("explain").hidden)
  );
}
function csvCell(x) {
  let value = String(x ?? "");
  if (
    typeof x === "string" &&
    (/^[\t\r]/.test(value) || /^\s*[=+@-]/.test(value))
  )
    value = "'" + value;
  return '"' + value.replaceAll('"', '""') + '"';
}
