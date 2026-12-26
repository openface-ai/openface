# Local seeder dashboard

See what your node is serving, explore assigned files and follow local milestones. The dashboard runs inside `openface-seeder`. All scripts, styles and the logo ship in the Go binary. It requires no separate web server, database, external fonts or analytics service.

![Overview showing live rates, peer connections, share ratio, pledge, archive coverage and local milestones](images/seeder/overview.png)

The screenshots use **synthetic telemetry** rendered by the same dashboard assets as the daemon. They illustrate the read-only UI, not a live node or measured network traffic.

## Open the dashboard

Use a build containing this feature. An older release image will continue to serve its original status page. For an existing installation, keep the current data directory, limits and other settings. Enable the metrics listener on the existing process. Never run a second writer against the same directory.

**Native build** — From the repository root, build the daemon with the toolchain in `go.mod`. For a new node, this example uses a separate data directory and a 100 GB storage budget. Starting it joins the network and can download data.

```bash
go build -o ./openface-seeder ./cmd/openface-seeder
./openface-seeder --data-dir ./seeder-data --budget 100GB --metrics-addr 127.0.0.1:9090
```

**Docker or NAS** — Build from the checkout with `docker build -f deploy/Dockerfile.seeder -t openface-seeder:dashboard .`. Merge these settings into the existing service, keeping its volume and torrent port mappings.

```yaml
image: openface-seeder:dashboard
environment:
  OPENFACE_METRICS_ADDR: ":9090"
ports:
  - "127.0.0.1:9090:9090"
```

Open [localhost/dashboard](http://127.0.0.1:9090/dashboard) on the host. From another machine, forward the loopback listener with `ssh -N -L 9090:127.0.0.1:9090 user@seeder-host` and open the same link locally. Keep the metrics listener private. It has no login and includes repository names and relative paths.

| Route | Purpose |
| --- | --- |
| `/` | Zero-JavaScript status page, automatically refreshed every five seconds, with an **Interactive Dashboard** link. |
| `/dashboard` | Interactive read-only dashboard. Refreshes data every five seconds while visible. |
| `/api/stats` | Existing node counters, adoption list, milestones and rate history. |
| `/api/dashboard` | Cached inventory, torrent totals, daily series and supported system counters. |
| `/metrics` | Existing Prometheus exposition. |
| `/badge.svg` | Local impact badge. |

If the page does not open, check the listener in the startup log. Empty `OPENFACE_METRICS_ADDR`, `--dry-run` and one-shot runs do not provide a persistent listener. If only `/` works, check the running binary or image version. The desktop `openface ui` command has its own interface.

## Follow live traffic

The **Overview** above shows the current payload rate, today’s transfers in UTC, peer connections summed across torrents and lifetime upload divided by download. A dash indicates a missing denominator or unavailable measurement. A peer connected to several torrents can appear several times.

- Choose **1m**, **5m** or **15m** and hover over the graph for paired samples. **Split charts** gives upload and download independent Y-axis scales. **Overlay charts** puts them back on a shared scale.
- Hover over, focus or tap an **ⓘ** for a definition and example. Press Escape to dismiss it.
- **Pause feed** freezes the display. Seeding continues. Resume to request fresh data.
- **Storage** compares committed bytes with the pledge. Volume free space and the minimum reserve describe the underlying filesystem. Disk activity shows read and write operations per second (IOPS) and bytes per second after two Linux cgroup v2 readings. Dashes indicate unavailable counters.
- The header shows the last successful update. Failed requests leave the last good view available and trigger a retry.

### Arrange your overview

Choose **Edit layout**. Drag a module, use **Earlier** or **Later**, or hide a module and restore it from the list. Choose **Done** to resume rendering.

**Settings** switches between megabits and megabytes per second, toggles compact tables and restores the default layout. Display preferences are local to this browser and origin.

## Inspect history

Choose a measurement and chart. Daily totals offer 7, 14, 30, 90 and 365-day windows. The daily table and CSV make it possible to inspect individual values. CSV exports contain raw values, including bytes and bytes per second.

Choose **Heatmap** to spot busy intervals. Read left to right in chronological order. Brighter cells represent larger values within this view. Hover to inspect a cell. Use a histogram for the distribution, line or area for trends, and cumulative mode for daily byte totals.

| Data | Scope and retention |
| --- | --- |
| Daily transfers | Up to 365 days in the existing local `seeder_stats.json`. Missing records are omitted. Today is partial. |
| Live upload and download | Up to 15 minutes from daemon memory. Restarting clears the window. |
| Connections, Go heap and goroutines | Up to 720 successful samples per open dashboard tab. |
| Resident memory | Linux process RSS when available. |
| CPU, IOPS and disk throughput | Deltas between Linux cgroup v2 readings. CPU uses 100% per core. IOPS sum operations across reported devices. The visible cgroup may include other workloads. |
| File comparison | Up to 720 in-memory samples per selected file. Shared times only. Closing or reloading the tab clears them. |

System rates need two readings. Pausing, hiding the tab or losing connectivity can leave gaps. Device counters, torrent payload and logical file size measure different things.

## Find and compare files

**Files** lists assigned non-padding files from loaded torrents. Search by path or repository, combine extension and completion filters, then select a column header to reverse the sort. The inventory shows 100 rows per page. **CSV** exports the complete filtered set of loaded rows.

![File inventory showing extension, size, drive share and completed bytes](images/seeder/files.png)

**Drive %** divides logical file size by total filesystem capacity. Sparse files, hard links and partial downloads can make actual allocation differ. The daemon limits each inventory to 5,000 files and flags truncation. Files awaiting torrent metadata and unassigned slices are absent.

### Pivot by extension, repository, state, tier or catalog label

Choose **Show pivot heatmap**. For example, put extensions in rows and completion states in columns to see which formats have the most incomplete data. Switch between logical size, completed bytes and file count. **Swap axes** transposes the view. Narrow a filter if the result exceeds 60 columns.

### Compare up to six files

Select filenames to start recording their completed bytes. Select a filename again to remove it. Use **Series CSV** to save the common sample window before closing the tab. The torrent library counts completed pieces and partial chunks, so this chart is not a verification receipt. A flat line is normal for a complete file even during heavy uploads.

For outgoing bytes, use **Network**. The client provides torrent totals without a reliable mapping from each successful upload to a specific file. The live dashboard does not infer recipients from connections or let a browser delete seeded content.

## Check archive coverage and connectivity

**Archives** searches adopted repositories and subsets. Filter for Tier 0, endangered, rescued, full or sliced assignments. Catalog labels describe cached flags. They do not establish how many live copies exist.

**Network** shows the inbound assessment, listening port, catalog status, connections, connected seeds and cumulative payload per loaded torrent. Torrent counters can reset when a torrent is removed and added again. An unmatched torrent displays a short hash. Tracker configuration does not imply reachability. Use `openface doctor` for probes.

## Review your contribution

**Impact** compares delivery today, over seven and thirty days, and since local accounting began. A transfer day includes either direction. Lifetime upload divided by current commitment differs from the share ratio on Overview.

**Badges** shows the local award rules, earned dates when available and the next delivery goal. Earning a milestone does not publish a profile or verify a public ranking.

## Use a narrow screen

Scroll the navigation strip to reach additional tabs. Wide tables scroll inside their own frames. Compact mode reduces row height.
