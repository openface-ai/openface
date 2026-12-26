package seeder

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"html"
	"log"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/p2p"
)

//go:embed logo.png
var embeddedLogoPNG []byte

// MetricsSnapshot is the JSON payload served by the optional local seeder metrics endpoint (/api/stats).
type MetricsSnapshot struct {
	PeerID            string              `json:"peer_id"`
	Region            string              `json:"region"`
	Strategy          string              `json:"strategy"`
	StorageBudget     int64               `json:"storage_budget_bytes"`
	UsedBytes         int64               `json:"used_bytes"`
	DiskTotalBytes    int64               `json:"disk_total_bytes"`
	DiskUsedBytes     int64               `json:"disk_used_bytes"`
	DiskFreeBytes     int64               `json:"disk_free_bytes"`
	MinFreeDiskBytes  int64               `json:"min_free_disk_bytes"`
	ActiveSchedule    string              `json:"active_schedule,omitempty"`
	MaxUploadBps      int64               `json:"max_upload_bps"`
	MaxDownloadBps    int64               `json:"max_download_bps"`
	PinnedRepos       []string            `json:"pinned_repos,omitempty"`
	NATStatus         *p2p.NATStatus      `json:"nat_status,omitempty"`
	CatalogSeeding              bool                `json:"catalog_seeding"`
	CatalogInfoHashV2           string              `json:"catalog_infohash_v2,omitempty"`
	CatalogMetadataBytesRead    int64               `json:"catalog_metadata_bytes_read,omitempty"`
	CatalogMetadataBytesWritten int64               `json:"catalog_metadata_bytes_written,omitempty"`
	Trackers                    []p2p.TrackerStatus `json:"trackers"`
	Stats             StatsSummary        `json:"stats"`
	AdoptedCount      int                 `json:"adopted_count"`
	Adopted           []AdoptedSummary    `json:"adopted"`
	Milestones        []Milestone         `json:"milestones,omitempty"`
	NextMilestone     *NextMilestone      `json:"next_milestone,omitempty"`
}

// AdoptedSummary describes one locally adopted archive in the seeder status page.
type AdoptedSummary struct {
	RepoID      string   `json:"repo_id"`
	RepoType    string   `json:"repo_type"`
	Subset      string   `json:"subset,omitempty"`
	InfoHashV1  string   `json:"infohash_v1,omitempty"`
	InfoHashV2  string   `json:"infohash_v2"`
	TorrentName string   `json:"-"`
	SizeBytes   int64    `json:"size_bytes"`
	Full        bool     `json:"full"`
	Slices      []string `json:"slices,omitempty"`
	Tier        *int     `json:"tier,omitempty"`
	Endangered  bool     `json:"endangered,omitempty"`
	Rescued     bool     `json:"rescued,omitempty"`
	State       string   `json:"state,omitempty"`
	ProgressPct float64  `json:"progress_pct,omitempty"`
	ActivePeers int      `json:"active_peers,omitempty"`
}

func (d *Daemon) currentTorrentProgress() ([]p2p.TorrentProgress, bool) {
	if d.progressFn != nil {
		return d.progressFn(), true
	}
	if d.p2pEngine != nil {
		return d.p2pEngine.Progress(), true
	}
	return nil, false
}

func enrichAdoptedProgress(items []AdoptedSummary, progress []p2p.TorrentProgress) {
	for i := range items {
		a := &items[i]
		matched := false
		for _, tp := range progress {
			if (a.TorrentName != "" && a.TorrentName == tp.Name) ||
				(a.InfoHashV1 != "" && strings.EqualFold(a.InfoHashV1, tp.InfoHash)) ||
				(len(tp.InfoHash) == 40 && strings.HasPrefix(strings.ToLower(a.InfoHashV2), strings.ToLower(tp.InfoHash))) {
				matched = true
				a.ActivePeers = tp.ActivePeers
				if tp.Seeding {
					a.State = "seeding"
					a.ProgressPct = 100
				} else if tp.TargetBytes > 0 {
					a.State = "syncing"
					pct := (float64(tp.BytesCompleted) / float64(tp.TargetBytes)) * 100
					if pct < 0 {
						pct = 0
					} else if pct > 100 {
						pct = 100
					}
					a.ProgressPct = pct
				} else {
					a.State = "queued"
				}
				break
			}
		}
		if !matched {
			a.State = "queued"
		}
	}
}

// MetricsSnapshot returns a consistent local snapshot of transfer telemetry, milestones, and adopted archives.
func (d *Daemon) MetricsSnapshot() MetricsSnapshot {
	d.mu.RLock()
	used := d.usedBytesSnap
	items := make([]AdoptedSummary, len(d.adoptedSnap))
	copy(items, d.adoptedSnap)
	activeSched := d.activeScheduleRule
	maxUp := d.activeMaxUpBps
	maxDown := d.activeMaxDownBps
	catalogIH := d.catalogInfoHashV2
	d.mu.RUnlock()

	diskUsage, err := d.volumeDiskUsage()
	if err != nil {
		diskUsage = DiskUsage{}
		if free, ferr := d.availableDiskBytes(); ferr == nil {
			diskUsage.FreeBytes = free
		}
	}
	var pinned []string
	if len(d.pinnedList) > 0 {
		pinned = append([]string(nil), d.pinnedList...)
	}
	natStatus := d.cachedNATStatus()
	var trackers []p2p.TrackerStatus
	var catalogMetaRead, catalogMetaWritten int64
	if d.p2pEngine != nil {
		trackers = d.p2pEngine.TrackerStatuses()
		est := d.p2pEngine.Stats()
		catalogMetaRead = est.MetadataBytesRead
		catalogMetaWritten = est.MetadataBytesWritten
	} else if len(d.cfg.Trackers) > 0 || len(d.cfg.ExtraTrackers) > 0 {
		trackers = configuredTrackerStatuses(d.cfg.Trackers, d.cfg.ExtraTrackers)
	}
	if trackers == nil {
		trackers = []p2p.TrackerStatus{}
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].RepoID != items[j].RepoID {
			return items[i].RepoID < items[j].RepoID
		}
		return items[i].Subset < items[j].Subset
	})
	if prog, ok := d.currentTorrentProgress(); ok && len(items) > 0 {
		enrichAdoptedProgress(items, prog)
	}

	now := time.Now().UTC()
	sum := d.stats.Summary(now)
	if sum.SeededBytes == 0 {
		sum.SeededBytes = used
	}
	tier0Count, endangeredCount, rescuedCount := countSummaryBadges(items)
	milestones, nextMilestone := EvaluateLocalMilestones(MilestoneInput{
		LifetimeUploaded: sum.LifetimeUploaded,
		SeededBytes:      sum.SeededBytes,
		ArchivesSeeded:   len(items),
		ActiveDays:       sum.ActiveDays,
		Tier0Count:       tier0Count,
		EndangeredCount:  endangeredCount,
		RescuedCount:     rescuedCount,
		PersistedEarned:  sum.PersistedEarned,
		Now:              now,
	})
	return MetricsSnapshot{
		PeerID:            d.cfg.PeerID,
		Region:            d.cfg.Region,
		Strategy:          d.cfg.Strategy,
		StorageBudget:     d.cfg.StorageBudget,
		UsedBytes:         used,
		DiskTotalBytes:    diskUsage.TotalBytes,
		DiskUsedBytes:     diskUsage.UsedBytes,
		DiskFreeBytes:     diskUsage.FreeBytes,
		MinFreeDiskBytes:  d.cfg.MinFreeDiskBytes,
		ActiveSchedule:    activeSched,
		MaxUploadBps:      maxUp,
		MaxDownloadBps:    maxDown,
		PinnedRepos:       pinned,
		NATStatus:         natStatus,
		CatalogSeeding:              catalogIH != "",
		CatalogInfoHashV2:           catalogIH,
		CatalogMetadataBytesRead:    catalogMetaRead,
		CatalogMetadataBytesWritten: catalogMetaWritten,
		Trackers:                    trackers,
		Stats:             sum,
		AdoptedCount:      len(items),
		Adopted:           items,
		Milestones:        milestones,
		NextMilestone:     nextMilestone,
	}
}

func configuredTrackerStatuses(customTrackers, extraTrackers []string) []p2p.TrackerStatus {
	out := make([]p2p.TrackerStatus, 0, len(customTrackers)+len(extraTrackers))
	seen := make(map[string]struct{}, len(customTrackers)+len(extraTrackers))
	add := func(list []string, source string) {
		for _, raw := range list {
			u := strings.TrimSpace(raw)
			if u == "" {
				continue
			}
			if _, dup := seen[u]; dup {
				continue
			}
			seen[u] = struct{}{}
			scheme := ""
			if parsed, err := url.Parse(u); err == nil {
				scheme = strings.ToLower(parsed.Scheme)
			}
			out = append(out, p2p.TrackerStatus{
				URL:    u,
				Scheme: scheme,
				Source: source,
				Status: "configured",
			})
		}
	}
	add(customTrackers, "custom")
	add(extraTrackers, "extra")
	return out
}

// MetricsHandler returns the HTTP handler for the optional local seeder metrics & status dashboard.
func (d *Daemon) MetricsHandler() http.Handler {
	mux := http.NewServeMux()
	d.registerDashboard(mux)
	mux.HandleFunc("/api/stats", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(d.MetricsSnapshot())
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snap := d.MetricsSnapshot()
		st := snap.Stats
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		fmt.Fprintf(w, "openface_seeder_uploaded_bytes_total %d\n", st.LifetimeUploaded)
		fmt.Fprintf(w, "openface_seeder_downloaded_bytes_total %d\n", st.LifetimeDownloaded)
		fmt.Fprintf(w, "openface_seeder_today_uploaded_bytes %d\n", st.TodayUploaded)
		fmt.Fprintf(w, "openface_seeder_7d_uploaded_bytes %d\n", st.Last7DaysUploaded)
		fmt.Fprintf(w, "openface_seeder_30d_uploaded_bytes %d\n", st.Last30DaysUploaded)
		fmt.Fprintf(w, "openface_seeder_active_days %d\n", st.ActiveDays)
		fmt.Fprintf(w, "openface_seeder_upload_rate_bytes_per_sec %.2f\n", st.UploadRateBps)
		fmt.Fprintf(w, "openface_seeder_download_rate_bytes_per_sec %.2f\n", st.DownloadRateBps)
		fmt.Fprintf(w, "openface_seeder_max_upload_bytes_per_sec %d\n", snap.MaxUploadBps)
		fmt.Fprintf(w, "openface_seeder_max_download_bytes_per_sec %d\n", snap.MaxDownloadBps)
		fmt.Fprintf(w, "openface_seeder_active_torrents %d\n", st.ActiveTorrents)
		fmt.Fprintf(w, "openface_seeder_active_peers %d\n", st.ActivePeers)
		fmt.Fprintf(w, "openface_seeder_adopted_archives %d\n", snap.AdoptedCount)
		fmt.Fprintf(w, "openface_seeder_used_bytes %d\n", snap.UsedBytes)
		fmt.Fprintf(w, "openface_seeder_budget_bytes %d\n", snap.StorageBudget)
		fmt.Fprintf(w, "openface_seeder_disk_total_bytes %d\n", snap.DiskTotalBytes)
		fmt.Fprintf(w, "openface_seeder_disk_used_bytes %d\n", snap.DiskUsedBytes)
		fmt.Fprintf(w, "openface_seeder_disk_free_bytes %d\n", snap.DiskFreeBytes)
		fmt.Fprintf(w, "openface_seeder_min_free_disk_bytes %d\n", snap.MinFreeDiskBytes)
		natOpen := 0
		if snap.NATStatus != nil && snap.NATStatus.ExternalReachable == p2p.NATReachableOpen {
			natOpen = 1
		}
		fmt.Fprintf(w, "openface_seeder_nat_open %d\n", natOpen)
		catalogSeeding := 0
		if snap.CatalogSeeding {
			catalogSeeding = 1
		}
		fmt.Fprintf(w, "openface_seeder_catalog_seeding %d\n", catalogSeeding)
		fmt.Fprintf(w, "openface_seeder_catalog_metadata_downloaded_bytes_total %d\n", snap.CatalogMetadataBytesRead)
		fmt.Fprintf(w, "openface_seeder_catalog_metadata_uploaded_bytes_total %d\n", snap.CatalogMetadataBytesWritten)
		workingTrackers := 0
		for _, tr := range snap.Trackers {
			if tr.Status == "working" {
				workingTrackers++
			}
		}
		fmt.Fprintf(w, "openface_seeder_trackers_total %d\n", len(snap.Trackers))
		fmt.Fprintf(w, "openface_seeder_trackers_working %d\n", workingTrackers)
	})
	mux.HandleFunc("/badge.svg", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snap := d.MetricsSnapshot()
		var svg []byte
		if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("style")), "card") {
			svg = RenderLocalImpactCardSVG(snap)
		} else {
			svg = RenderLocalImpactBadgeSVG(snap)
		}
		w.Header().Set("Content-Type", "image/svg+xml; charset=utf-8")
		w.Header().Set("Content-Security-Policy", localBadgeCSP)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write(svg)
		}
	})
	mux.HandleFunc("/logo.png", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "public, max-age=86400")
		if r.Method == http.MethodGet {
			_, _ = w.Write(embeddedLogoPNG)
		}
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		snap := d.MetricsSnapshot()
		st := snap.Stats
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; img-src 'self'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")

		pct := 0.0
		if snap.StorageBudget > 0 {
			pct = float64(snap.UsedBytes) * 100 / float64(snap.StorageBudget)
			if pct > 100 {
				pct = 100
			}
		}

		uploadLimitText := formatDashboardRateLimit(snap.MaxUploadBps)
		downloadLimitText := formatDashboardRateLimit(snap.MaxDownloadBps)
		scheduleChipHTML := ""
		if snap.ActiveSchedule != "" {
			scheduleChipHTML = fmt.Sprintf(`<span class="meta-chip meta-chip-accent" title="Active bandwidth schedule rule">Schedule <strong>%s</strong> <span class="muted">(↑ %s · ↓ %s)</span></span>`,
				html.EscapeString(snap.ActiveSchedule),
				html.EscapeString(uploadLimitText),
				html.EscapeString(downloadLimitText),
			)
		}
		catalogChipHTML := ""
		if snap.CatalogSeeding {
			shortHash := snap.CatalogInfoHashV2
			if len(shortHash) > 12 {
				shortHash = shortHash[:12]
			}
			title := "Seeding P2P catalog snapshot"
			if snap.CatalogInfoHashV2 != "" {
				title = "Seeding P2P catalog snapshot (" + snap.CatalogInfoHashV2 + ")"
			}
			hashHTML := ""
			if shortHash != "" {
				hashHTML = fmt.Sprintf(` <strong>%s</strong>`, html.EscapeString(shortHash))
			}
			catalogChipHTML = fmt.Sprintf(`<span class="meta-chip meta-chip-safe" title="%s">Catalog Snapshot%s</span>`,
				html.EscapeString(title),
				hashHTML,
			)
		}

		diskPanelHTML := ""
		if snap.DiskTotalBytes > 0 {
			diskPct := float64(snap.DiskUsedBytes) * 100 / float64(snap.DiskTotalBytes)
			if diskPct < 0 {
				diskPct = 0
			} else if diskPct > 100 {
				diskPct = 100
			}
			diskFillClass := "progress-fill"
			if diskPct >= 95 {
				diskFillClass = "progress-fill danger"
			} else if diskPct >= 85 {
				diskFillClass = "progress-fill warn"
			}
			floorSuffix := ""
			if snap.MinFreeDiskBytes > 0 {
				floorSuffix = fmt.Sprintf(` · <span class="nowrap">Guard floor: %s</span>`, html.EscapeString(formatHumanBytes(snap.MinFreeDiskBytes)))
			}
			diskPanelHTML = fmt.Sprintf(`<section class="panel disk-panel" aria-label="Actual data volume disk usage"><div class="disk-head"><div class="disk-title"><strong>Actual Disk Usage</strong> <span class="muted">· Data volume</span></div><div class="disk-meta"><span class="nowrap"><strong>%s</strong> used of <strong>%s</strong> (%.1f%%)</span> · <span class="nowrap text-safe"><strong>%s</strong> free</span>%s</div></div><div class="progress-track"><div class="%s" style="width:%.1f%%"></div></div></section>`,
				html.EscapeString(formatHumanBytes(snap.DiskUsedBytes)),
				html.EscapeString(formatHumanBytes(snap.DiskTotalBytes)),
				diskPct,
				html.EscapeString(formatHumanBytes(snap.DiskFreeBytes)),
				floorSuffix,
				diskFillClass,
				diskPct,
			)
		}

		// Tangible impact callout
		budgetText := formatHumanBytes(snap.StorageBudget)
		if snap.StorageBudget <= 0 {
			budgetText = formatHumanBytes(snap.UsedBytes)
		}
		impactHTML := ""
		if st.Last30DaysUploaded > 0 || st.LifetimeUploaded > 0 {
			impactHTML = fmt.Sprintf(`<div class="impact-banner"><span class="impact-dot" aria-hidden="true"></span><div>Your <strong>%s</strong> allocation helped deliver <strong>%s</strong> over the last 30 days (<span class="mono-inline">%s</span> lifetime across <strong>%d</strong> active day%s).</div></div>`,
				html.EscapeString(budgetText),
				html.EscapeString(formatHumanBytes(st.Last30DaysUploaded)),
				html.EscapeString(formatHumanBytes(st.LifetimeUploaded)),
				st.ActiveDays,
				pluralS(st.ActiveDays),
			)
		}

		// Pure-HTML/SVG rolling 15-minute upload/download bandwidth chart (zero JS, strict CSP compatible)
		bwChartHTML := renderBandwidthChartHTML(st.RecentRates, time.Now().UTC(), st.UploadRateBps, st.DownloadRateBps)

		// Pure-HTML/CSS 14-day daily upload chart (zero JS, strict CSP compatible)
		var maxDayUp int64
		var sum14Up int64
		for _, pt := range st.RecentDaily {
			sum14Up += pt.Uploaded
			if pt.Uploaded > maxDayUp {
				maxDayUp = pt.Uploaded
			}
		}
		var chartBars strings.Builder
		dayCeiling := max(maxDayUp, 2)
		if dayCeiling < 2000 {
			dayCeiling += dayCeiling % 2 // Keep the midpoint at a whole byte.
		}
		for _, pt := range st.RecentDaily {
			hPct := float64(pt.Uploaded) * 100 / float64(dayCeiling)
			cls := "cfill"
			if pt.Uploaded == 0 {
				cls = "cfill empty"
			}
			shortDay := pt.Date
			if len(shortDay) == 10 {
				shortDay = shortDay[5:] // MM-DD
			}
			tip := fmt.Sprintf("%s: uploaded %s · downloaded %s", pt.Date, formatHumanBytes(pt.Uploaded), formatHumanBytes(pt.Downloaded))
			chartBars.WriteString(fmt.Sprintf(`<div class="ccol" title="%s"><div class="ctrack"><div class="%s" style="height:%.1f%%"></div></div><span class="clbl">%s</span></div>`,
				html.EscapeString(tip), cls, hPct, html.EscapeString(shortDay)))
		}
		chartMeta := "No uploads yet"
		if maxDayUp > 0 {
			chartMeta = fmt.Sprintf("Peak %s/day · 14d %s", formatHumanBytes(maxDayUp), formatHumanBytes(sum14Up))
		}

		// Local starter milestones + next milestone progress
		var badgePills strings.Builder
		earnedCount := 0
		for _, m := range snap.Milestones {
			if m.Earned {
				earnedCount++
				earnedDate := ""
				if !m.EarnedAt.IsZero() {
					earnedDate = fmt.Sprintf(`<span class="mdate">%s</span>`, html.EscapeString(m.EarnedAt.UTC().Format("2006-01-02")))
				}
				badgePills.WriteString(fmt.Sprintf(`<span class="mbadge earned" title="%s (Local · earned %s)"><span class="mcheck" aria-hidden="true">✓</span>%s%s</span>`,
					html.EscapeString(m.Description), html.EscapeString(m.EarnedAt.UTC().Format("2006-01-02")), html.EscapeString(m.Name), earnedDate))
			} else {
				badgePills.WriteString(fmt.Sprintf(`<span class="mbadge locked" title="%s">%s</span>`,
					html.EscapeString(m.Description), html.EscapeString(m.Name)))
			}
		}
		nextHTML := ""
		if snap.NextMilestone != nil {
			nm := snap.NextMilestone
			nextHTML = fmt.Sprintf(`<div class="next-box"><div class="next-head"><span>Next milestone: <strong>%s</strong></span><span class="mono-sm muted">%s / %s (%.1f%%)</span></div><div class="progress-track"><div class="progress-fill warn" style="width:%.1f%%"></div></div></div>`,
				html.EscapeString(nm.Name),
				html.EscapeString(formatHumanBytes(nm.Current)),
				html.EscapeString(formatHumanBytes(nm.Target)),
				nm.Percent,
				nm.Percent,
			)
		}

		var rows strings.Builder
		tier0Count, rescuedCount, seedingCount, syncingCount := 0, 0, 0, 0
		for _, a := range snap.Adopted {
			if a.Tier != nil && *a.Tier == 0 {
				tier0Count++
			}
			if a.Rescued {
				rescuedCount++
			}
			covClass := "pill pill-safe"
			mode := "Full"
			if !a.Full {
				covClass = "pill pill-warn"
				mode = fmt.Sprintf("%d slice%s", len(a.Slices), pluralS(len(a.Slices)))
			}
			statusHTML := `<span class="pill pill-neutral">—</span>`
			switch a.State {
			case "seeding":
				seedingCount++
				if a.ActivePeers > 0 {
					statusHTML = fmt.Sprintf(`<span class="status-cell"><span class="pill pill-safe">Seeding</span><span class="mono-sm muted">%d peer%s</span></span>`, a.ActivePeers, pluralS(a.ActivePeers))
				} else {
					statusHTML = `<span class="pill pill-safe">Seeding</span>`
				}
			case "syncing":
				syncingCount++
				if a.ActivePeers > 0 {
					statusHTML = fmt.Sprintf(`<span class="status-cell"><span class="pill pill-warn">Syncing %.1f%%</span><span class="mono-sm muted">%d peer%s</span></span>`, a.ProgressPct, a.ActivePeers, pluralS(a.ActivePeers))
				} else {
					statusHTML = fmt.Sprintf(`<span class="pill pill-warn">Syncing %.1f%%</span>`, a.ProgressPct)
				}
			case "queued":
				statusHTML = `<span class="pill pill-neutral">Queued</span>`
			}
			var tags strings.Builder
			if a.Subset != "" {
				tags.WriteString(fmt.Sprintf(` <span class="pill pill-neutral">%s</span>`, html.EscapeString(a.Subset)))
			}
			if a.Tier != nil && *a.Tier == 0 {
				tags.WriteString(` <span class="pill pill-accent">T0</span>`)
			}
			if a.Rescued {
				tags.WriteString(` <span class="pill pill-danger">RESCUED</span>`)
			}
			rows.WriteString(fmt.Sprintf(`<tr><td><div class="archive-cell"><code>%s</code><span class="archive-tags">%s</span></div></td><td><span class="%s">%s</span></td><td>%s</td><td class="num">%s</td></tr>`+"\n",
				html.EscapeString(a.RepoID),
				tags.String(),
				covClass,
				html.EscapeString(mode),
				statusHTML,
				html.EscapeString(formatHumanBytes(a.SizeBytes)),
			))
		}
		if rows.Len() == 0 {
			rows.WriteString(`<tr><td colspan="4" class="empty-row">No archives adopted yet — waiting for first sync cycle.</td></tr>`)
		}
		var tableChips strings.Builder
		if seedingCount > 0 {
			tableChips.WriteString(fmt.Sprintf(`<span class="pill pill-safe">%d Seeding</span>`, seedingCount))
		}
		if syncingCount > 0 {
			tableChips.WriteString(fmt.Sprintf(`<span class="pill pill-warn">%d Syncing</span>`, syncingCount))
		}
		if tier0Count > 0 {
			tableChips.WriteString(fmt.Sprintf(`<span class="pill pill-accent">%d Tier-0</span>`, tier0Count))
		}
		if rescuedCount > 0 {
			tableChips.WriteString(fmt.Sprintf(`<span class="pill pill-danger">%d Rescued</span>`, rescuedCount))
		}

		trackersPanelHTML := renderTrackersPanelHTML(snap.Trackers)

		fmt.Fprintf(w, `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="5">
<link rel="icon" type="image/png" href="/logo.png">
<title>OpenFace Local Seeder — %s</title>
<style>
:root{
  color-scheme:dark;
  --bg:#09090b;
  --bg-elevated:#111114;
  --surface:#16161a;
  --surface-hover:#1d1d23;
  --border:rgba(255,255,255,.085);
  --border-strong:rgba(255,255,255,.16);
  --text:#f4f4f5;
  --text-secondary:#a1a1aa;
  --text-muted:#94949f;
  --topbar-bg:rgba(9,9,11,.86);
  --code-bg:#0c0c0f;
  --safe:#22c55e;
  --safe-text:#86efac;
  --safe-bg:rgba(34,197,94,.12);
  --safe-border:rgba(34,197,94,.3);
  --warn:#f59e0b;
  --warn-text:#fcd34d;
  --warn-bg:rgba(245,158,11,.12);
  --danger:#ef4444;
  --danger-text:#fca5a5;
  --danger-bg:rgba(239,68,68,.12);
  --accent:#38bdf8;
  --accent-bg:rgba(56,189,248,.12);
  --shadow-sm:none;
  --sans:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;
  --mono:ui-monospace,"SF Mono","Cascadia Mono",Menlo,Consolas,monospace;
}
@media (prefers-color-scheme:light){
  :root{
    color-scheme:light;
    --bg:#f8f9fb;
    --bg-elevated:#ffffff;
    --surface:#f3f5f8;
    --surface-hover:#eef1f5;
    --border:rgba(15,23,42,.09);
    --border-strong:rgba(15,23,42,.18);
    --text:#111318;
    --text-secondary:#4b5563;
    --text-muted:#59606d;
    --topbar-bg:rgba(255,255,255,.88);
    --code-bg:#f3f5f8;
    --safe:#16a34a;
    --safe-text:#15803d;
    --safe-bg:rgba(22,163,74,.1);
    --safe-border:rgba(22,163,74,.28);
    --warn:#d97706;
    --warn-text:#b45309;
    --warn-bg:rgba(217,119,6,.1);
    --danger:#dc2626;
    --danger-text:#b91c1c;
    --danger-bg:rgba(220,38,38,.09);
    --accent:#0369a1;
    --accent-bg:rgba(3,105,161,.1);
    --shadow-sm:0 1px 2px rgba(15,23,42,.04);
  }
}
*{box-sizing:border-box}
body{margin:0;font-family:var(--sans);background:var(--bg);color:var(--text);line-height:1.5;-webkit-font-smoothing:antialiased}
a{color:inherit;text-decoration:none}
code,.mono,.mono-sm,.mono-inline{font-family:var(--mono)}
.mono-sm{font-size:.78rem}
.mono-inline{font-size:.88em;font-weight:600}
.muted{color:var(--text-secondary)}
.nowrap{white-space:nowrap}
.text-safe{color:var(--safe)}
.shell{max-width:1120px;margin:0 auto;padding:0 32px}
.topbar{position:sticky;top:0;z-index:40;height:58px;background:var(--topbar-bg);backdrop-filter:blur(14px);border-bottom:1px solid var(--border)}
.topbar-inner{height:100%%;display:flex;align-items:center;justify-content:space-between;gap:12px}
.topbar-left,.topbar-right{display:flex;align-items:center;gap:10px;min-width:0}
.brand{display:inline-flex;align-items:center;gap:8px;font-weight:700;font-size:.98rem;letter-spacing:-.025em;white-space:nowrap}
.brand-logo{border-radius:50%%;display:block;flex-shrink:0}
.brand-dot{color:var(--text-muted);font-weight:500}
.live-pill{display:inline-flex;align-items:center;gap:6px;padding:3px 9px;border-radius:999px;font-size:.73rem;font-weight:600;background:var(--safe-bg);color:var(--safe-text);border:1px solid var(--safe-border);white-space:nowrap}
.live-dot{width:6px;height:6px;border-radius:50%%;background:var(--safe)}
.nav-link{display:inline-flex;align-items:center;gap:5px;padding:6px 10px;border-radius:7px;font-size:.82rem;font-weight:500;color:var(--text-secondary);border:1px solid transparent;white-space:nowrap;transition:color .12s ease,background .12s ease,border-color .12s ease}
.nav-link:hover{color:var(--text);background:var(--surface-hover);border-color:var(--border)}
main{padding:28px 0 48px}
.page-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:18px}
.page-head h1{margin:0 0 6px;font-size:1.55rem;letter-spacing:-.03em;line-height:1.15}
.meta-strip{display:flex;flex-wrap:wrap;gap:6px;align-items:center}
.meta-chip{display:inline-flex;align-items:center;gap:5px;padding:3px 9px;border-radius:6px;font-size:.76rem;color:var(--text-secondary);background:var(--bg-elevated);border:1px solid var(--border)}
.meta-chip strong{color:var(--text);font-family:var(--mono);font-weight:600}
.meta-chip-accent{background:var(--accent-bg);border-color:var(--accent);color:var(--text)}
.meta-chip-accent strong{color:var(--accent)}
.meta-chip-safe{background:var(--safe-bg);border-color:var(--safe-border);color:var(--text)}
.meta-chip-safe strong{color:var(--safe-text)}
.impact-banner{display:flex;align-items:center;gap:11px;padding:12px 16px;border-radius:10px;background:var(--safe-bg);border:1px solid var(--safe-border);color:var(--text);font-size:.88rem;margin-bottom:20px}
.impact-dot{width:8px;height:8px;border-radius:50%%;background:var(--safe);flex-shrink:0}
.stats-bar{display:grid;grid-template-columns:repeat(4,1fr);gap:1px;background:var(--border);border:1px solid var(--border);border-radius:12px;overflow:hidden;margin:0 0 22px;box-shadow:var(--shadow-sm)}
.stat-cell{background:var(--bg-elevated);padding:18px 20px;display:flex;flex-direction:column;gap:4px;min-width:0}
.stat-lbl{font-size:.75rem;color:var(--text-muted);font-weight:500}
.stat-val{font-family:var(--mono);font-size:1.42rem;font-weight:700;letter-spacing:-.02em;font-variant-numeric:tabular-nums;line-height:1.2}
.stat-sub{font-size:.77rem;color:var(--text-secondary);line-height:1.35}
.progress-track{height:6px;background:var(--surface-hover);border-radius:999px;overflow:hidden;margin-top:6px}
.progress-fill{height:100%%;background:var(--safe);border-radius:999px}
.progress-fill.warn{background:var(--warn)}
.progress-fill.danger{background:var(--danger)}
.disk-panel{padding:14px 20px;margin:0 0 22px}
.disk-head{display:flex;align-items:baseline;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-bottom:8px;font-size:.84rem}
.disk-title{color:var(--text)}
.disk-meta{font-family:var(--mono);font-size:.79rem;color:var(--text-secondary)}
.disk-meta strong{color:var(--text);font-weight:600}
.disk-meta .text-safe strong{color:var(--safe)}
.dash-grid{display:grid;grid-template-columns:1.15fr 1fr;gap:16px;margin-bottom:22px}
.bw-panel{margin:0 0 22px}
.bw-legend{display:flex;align-items:center;gap:14px;flex-wrap:wrap;font-size:.78rem;color:var(--text-secondary)}
.bw-leg-item{display:inline-flex;align-items:center;gap:6px;white-space:nowrap}
.bw-leg-item strong{color:var(--text);font-family:var(--mono);font-weight:600}
.bw-dot{width:8px;height:8px;border-radius:50%%;flex-shrink:0}
.bw-dot.up{background:var(--safe)}
.bw-dot.dn{background:var(--accent)}
.bw-frame{display:grid;grid-template-columns:72px 1fr;gap:8px;align-items:stretch}
.bw-yaxis{display:flex;flex-direction:column;justify-content:space-between;align-items:flex-end;padding:2px 0 22px;font-family:var(--mono);font-size:.69rem;color:var(--text-muted);white-space:nowrap}
.bw-plot-col{min-width:0;display:flex;flex-direction:column;gap:6px}
.bw-plot{position:relative;height:144px;background:var(--surface);border:1px solid var(--border);border-radius:8px;overflow:hidden}
.bw-svg{display:block;width:100%%;height:100%%}
.bw-grid{stroke:var(--border-strong);stroke-width:1;stroke-dasharray:3 4;vector-effect:non-scaling-stroke}
.bw-line-up{fill:none;stroke:var(--safe);stroke-width:2.2;stroke-linejoin:round;stroke-linecap:round;vector-effect:non-scaling-stroke}
.bw-area-up{fill:var(--safe);fill-opacity:.14}
.bw-line-dn{fill:none;stroke:var(--accent);stroke-width:2;stroke-linejoin:round;stroke-linecap:round;vector-effect:non-scaling-stroke}
.bw-area-dn{fill:var(--accent);fill-opacity:.11}
.bw-xaxis{display:flex;justify-content:space-between;font-family:var(--mono);font-size:.69rem;color:var(--text-muted)}
.bw-empty{height:110px;display:flex;align-items:center;justify-content:center;background:var(--surface);border:1px dashed var(--border-strong);border-radius:8px;color:var(--text-muted);font-size:.82rem;text-align:center;padding:12px}
.panel{background:var(--bg-elevated);border:1px solid var(--border);border-radius:12px;padding:18px 20px;box-shadow:var(--shadow-sm);min-width:0}
.panel-head{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:14px}
.panel-head h2{margin:0;font-size:.95rem;font-weight:650;letter-spacing:-.015em}
.panel-head-right{display:flex;align-items:center;gap:6px;flex-wrap:wrap}
.daily-frame{display:flex;gap:8px}
.daily-scale{height:100px;margin-top:6px;display:flex;flex-direction:column;justify-content:space-between;align-items:flex-end;white-space:nowrap;font: .66rem/1 var(--mono);color:var(--text-muted)}
.daily-scale span:first-child{transform:translateY(-50%%)}
.daily-scale span:last-child{transform:translateY(50%%)}
.chart{flex:1;min-width:0;display:flex;align-items:stretch;gap:6px;height:132px;padding-top:6px}
.ccol{flex:1;display:flex;flex-direction:column;align-items:center;gap:7px;min-width:0}
.ctrack{width:100%%;height:100px;display:flex;align-items:flex-end;background:var(--surface);border:1px solid var(--border);border-radius:6px;overflow:hidden;padding:1px}
.cfill{width:100%%;background:linear-gradient(180deg,var(--safe),rgba(34,197,94,.72));border-radius:4px 4px 2px 2px;transition:opacity .12s ease}
.ccol:hover .cfill{opacity:.85}
.cfill.empty{background:var(--surface-hover)}
.clbl{font-family:var(--mono);font-size:.66rem;color:var(--text-muted);white-space:nowrap}
.badges{display:flex;flex-wrap:wrap;gap:7px}
.mbadge{display:inline-flex;align-items:center;gap:5px;padding:4px 10px;border-radius:999px;font-size:.77rem;font-weight:600;border:1px solid var(--border);background:var(--surface)}
.mbadge.earned{background:var(--safe-bg);border-color:var(--safe-border);color:var(--safe-text)}
.mbadge.locked{color:var(--text-muted);font-weight:500;border-style:dashed}
.mcheck{font-weight:700}
.mdate{font-family:var(--mono);font-size:.67rem;font-weight:500;color:var(--text-muted);margin-left:2px}
.next-box{margin-top:16px;padding-top:14px;border-top:1px solid var(--border)}
.next-head{display:flex;justify-content:space-between;align-items:center;gap:10px;font-size:.82rem;color:var(--text-secondary);flex-wrap:wrap}
.next-head strong{color:var(--text)}
.table-panel{padding:0;overflow:hidden}
.table-panel .panel-head{padding:16px 20px 12px;margin:0;border-bottom:1px solid var(--border)}
.table-wrap{width:100%%;overflow-x:auto;-webkit-overflow-scrolling:touch}
table{width:100%%;border-collapse:collapse;background:transparent}
th,td{text-align:left;padding:11px 20px;border-bottom:1px solid var(--border);font-size:.86rem;vertical-align:middle}
tr:last-child td{border-bottom:none}
tbody tr:hover{background:var(--surface-hover)}
th{color:var(--text-muted);font-size:.72rem;font-weight:600;text-transform:uppercase;letter-spacing:.04em;white-space:nowrap;background:var(--surface)}
th.num,td.num{text-align:right;font-family:var(--mono);font-variant-numeric:tabular-nums;white-space:nowrap}
.archive-cell{display:flex;align-items:center;gap:8px;flex-wrap:wrap;min-width:0}
.archive-cell code{font-size:.84rem;font-weight:500;white-space:nowrap}
.archive-tags{display:inline-flex;align-items:center;gap:5px;flex-wrap:wrap}
.status-cell{display:inline-flex;align-items:center;gap:7px;white-space:nowrap}
.pill{display:inline-flex;align-items:center;padding:2px 7px;border-radius:999px;font-size:.71rem;font-weight:600;white-space:nowrap;border:1px solid transparent}
.pill-safe{background:var(--safe-bg);color:var(--safe-text)}
.pill-warn{background:var(--warn-bg);color:var(--warn-text)}
.pill-danger{background:var(--danger-bg);color:var(--danger-text)}
.pill-accent{background:var(--accent-bg);color:var(--accent)}
.pill-neutral{background:var(--surface);color:var(--text-secondary);border-color:var(--border);font-family:var(--mono)}
.empty-row{color:var(--text-muted);text-align:center;padding:26px 20px}
footer{margin-top:26px;padding-top:16px;border-top:1px solid var(--border);font-size:.78rem;color:var(--text-muted);display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap}
@media (max-width:900px){
  .dash-grid{grid-template-columns:1fr}
}
@media (max-width:768px){
  .shell{padding:0 16px}
  .stats-bar{grid-template-columns:repeat(2,1fr)}
  .nav-hide-sm{display:none !important}
}
@media (max-width:640px){
  main{padding:20px 0 36px}
  .topbar-left{gap:7px}
  .topbar-right{gap:4px}
  .brand{font-size:.9rem}
  .live-pill{padding:2px 7px;font-size:.7rem}
  .nav-link{padding:5px 7px;font-size:.77rem}
  .stat-cell{padding:14px 14px}
  .stat-val{font-size:1.22rem}
  .panel{padding:15px}
  .table-panel .panel-head{padding:14px 15px 12px}
  table{min-width:460px}
  th,td{padding:10px 14px;font-size:.82rem}
  .chart{gap:4px}
  .bw-frame{grid-template-columns:58px 1fr;gap:6px}
  .bw-yaxis{font-size:.63rem}
  .ccol .clbl{visibility:hidden}
  .ccol:nth-child(1) .clbl,.ccol:nth-child(5) .clbl,.ccol:nth-child(9) .clbl,.ccol:last-child .clbl{visibility:visible;font-size:.64rem}
}
</style>
</head>
<body>
<header class="topbar">
  <div class="shell topbar-inner">
    <div class="topbar-left">
      <a class="brand" href="/">
        <img src="/logo.png" alt="OpenFace logo" width="24" height="24" class="brand-logo">
        <span>openface<span class="brand-dot">.local</span></span>
      </a>
      <span class="live-pill"><span class="live-dot" aria-hidden="true"></span>Live<span class="nav-hide-sm"> · 5s</span></span>
    </div>
    <nav class="topbar-right" aria-label="Local telemetry endpoints">
      <a class="nav-link" href="/dashboard">Interactive Dashboard</a>
      <a class="nav-link" href="/api/stats">JSON</a>
      <a class="nav-link" href="/metrics">Prometheus</a>
      <a class="nav-link" href="/badge.svg">Badge SVG</a>
      <a class="nav-link nav-hide-sm" href="https://openface.co" target="_blank" rel="noopener">openface.co ↗</a>
    </nav>
  </div>
</header>

<main class="shell">
  <div class="page-head">
    <div>
      <h1>OpenFace Local Seeder</h1>
      <div class="meta-strip">
        <span class="meta-chip">Peer <strong>%s</strong></span>
        <span class="meta-chip">Region <strong>%s</strong></span>
        <span class="meta-chip">Strategy <strong>%s</strong></span>
        %s
        %s
        <span class="meta-chip">100%% Local · Zero Tracking</span>
      </div>
    </div>
  </div>

  %s

  <div class="stats-bar">
    <div class="stat-cell">
      <span class="stat-lbl">Uploaded Today</span>
      <strong class="stat-val text-safe">%s</strong>
      <span class="stat-sub"><span class="nowrap">7d: %s</span> · <span class="nowrap">30d: %s</span></span>
    </div>
    <div class="stat-cell">
      <span class="stat-lbl">Lifetime Uploaded</span>
      <strong class="stat-val">%s</strong>
      <span class="stat-sub"><span class="nowrap">Live: %s/s</span> · <span class="nowrap">Max: %s</span> · <span class="nowrap">%d peers</span></span>
    </div>
    <div class="stat-cell">
      <span class="stat-lbl">Lifetime Downloaded</span>
      <strong class="stat-val">%s</strong>
      <span class="stat-sub"><span class="nowrap">Live: %s/s</span> · <span class="nowrap">Max: %s</span> · <span class="nowrap">%d torrents</span></span>
    </div>
    <div class="stat-cell">
      <span class="stat-lbl">Assigned Budget (%.1f%%)</span>
      <strong class="stat-val">%s</strong>
      <div class="progress-track"><div class="progress-fill" style="width:%.1f%%"></div></div>
      <span class="stat-sub" style="margin-top:4px;">Cap: %s · %d archives</span>
    </div>
  </div>

  %s

  %s

  <div class="dash-grid">
    <section class="panel">
      <div class="panel-head">
        <h2>Daily Upload Delivery (Last 14 Days · UTC)</h2>
        <span class="mono-sm muted">%s</span>
      </div>
      <div class="daily-frame"><div class="daily-scale"><span>%s</span><span>%s</span><span>0 B</span></div><div class="chart">%s</div></div>
    </section>

    <section class="panel">
      <div class="panel-head">
        <h2>Local Milestones (%d/%d Earned)</h2>
        <div class="panel-head-right">
          <a href="/badge.svg?style=card" class="pill pill-neutral" download="openface-seeder-card.svg" title="Download self-contained local impact SVG card">Share Card SVG</a>
          <span class="pill pill-neutral">100%% Local</span>
        </div>
      </div>
      <div class="badges">%s</div>
      %s
    </section>
  </div>

  <section class="panel table-panel">
    <div class="panel-head">
      <h2>Adopted Archives <span class="pill pill-neutral" style="margin-left:6px;">%d</span></h2>
      <div class="panel-head-right">%s</div>
    </div>
    <div class="table-wrap">
      <table>
        <thead><tr><th>Archive</th><th>Coverage</th><th>Status</th><th class="num">Committed</th></tr></thead>
        <tbody>
%s
        </tbody>
      </table>
    </div>
  </section>

  %s

  <footer>
    <span>OpenFace Local Seeder · Persistent local telemetry in <code>seeder_stats.json</code></span>
    <span>Endpoints: <a href="/dashboard" class="mono-sm">Interactive Dashboard</a> · <a href="/api/stats" class="mono-sm">/api/stats</a> · <a href="/metrics" class="mono-sm">/metrics</a> · <a href="/badge.svg" class="mono-sm">/badge.svg</a></span>
  </footer>
</main>
</body></html>`,
			html.EscapeString(snap.PeerID),
			html.EscapeString(snap.PeerID),
			html.EscapeString(snap.Region),
			html.EscapeString(snap.Strategy),
			scheduleChipHTML,
			catalogChipHTML,
			impactHTML,
			html.EscapeString(formatHumanBytes(st.TodayUploaded)),
			html.EscapeString(formatHumanBytes(st.Last7DaysUploaded)),
			html.EscapeString(formatHumanBytes(st.Last30DaysUploaded)),
			html.EscapeString(formatHumanBytes(st.LifetimeUploaded)),
			html.EscapeString(formatHumanBytes(int64(st.UploadRateBps))),
			html.EscapeString(uploadLimitText),
			st.ActivePeers,
			html.EscapeString(formatHumanBytes(st.LifetimeDownloaded)),
			html.EscapeString(formatHumanBytes(int64(st.DownloadRateBps))),
			html.EscapeString(downloadLimitText),
			st.ActiveTorrents,
			pct,
			html.EscapeString(formatHumanBytes(snap.UsedBytes)),
			pct,
			html.EscapeString(formatHumanBytes(snap.StorageBudget)),
			snap.AdoptedCount,
			diskPanelHTML,
			bwChartHTML,
			html.EscapeString(chartMeta),
			html.EscapeString(formatHumanBytes(dayCeiling)),
			html.EscapeString(formatHumanBytes(dayCeiling / 2)),
			chartBars.String(),
			earnedCount,
			len(snap.Milestones),
			badgePills.String(),
			nextHTML,
			snap.AdoptedCount,
			tableChips.String(),
			rows.String(),
			trackersPanelHTML,
		)
	})
	return metricsSecurityMiddleware(mux, !d.cfg.AllowRemoteMetrics, explicitBindIP(d.cfg.MetricsAddr))
}

func renderTrackersPanelHTML(trackers []p2p.TrackerStatus) string {
	if len(trackers) == 0 {
		return ""
	}
	var trRows strings.Builder
	working, failing, unsupported := 0, 0, 0
	for _, tr := range trackers {
		var badge string
		titleAttr := ""
		if tr.LastError != "" {
			titleAttr = fmt.Sprintf(` title="%s"`, html.EscapeString(tr.LastError))
		}
		switch tr.Status {
		case "working":
			working++
			if tr.LatencyMs > 0 {
				badge = fmt.Sprintf(`<span class="status-cell"><span class="pill pill-safe">Working</span><span class="mono-sm muted">%d ms</span></span>`, tr.LatencyMs)
			} else {
				badge = `<span class="pill pill-safe">Working</span>`
			}
		case "timeout":
			failing++
			badge = fmt.Sprintf(`<span class="pill pill-danger"%s>Timeout</span>`, titleAttr)
		case "unreachable":
			failing++
			badge = fmt.Sprintf(`<span class="pill pill-danger"%s>Unreachable</span>`, titleAttr)
		case "unsupported_by_proxy":
			unsupported++
			badge = fmt.Sprintf(`<span class="pill pill-warn"%s>Unsupported by proxy</span>`, titleAttr)
		default:
			badge = `<span class="pill pill-neutral">Configured</span>`
		}
		trRows.WriteString(fmt.Sprintf(`<tr><td><code>%s</code></td><td><span class="pill pill-neutral">%s</span></td><td>%s</td><td class="num">%d</td></tr>`+"\n",
			html.EscapeString(tr.URL),
			html.EscapeString(tr.Source),
			badge,
			tr.TorrentCount,
		))
	}
	var chips strings.Builder
	if working > 0 {
		chips.WriteString(fmt.Sprintf(`<span class="pill pill-safe">%d Working</span>`, working))
	}
	if unsupported > 0 {
		chips.WriteString(fmt.Sprintf(`<span class="pill pill-warn">%d Unsupported by proxy</span>`, unsupported))
	}
	if failing > 0 {
		chips.WriteString(fmt.Sprintf(`<span class="pill pill-danger">%d Unreachable</span>`, failing))
	}
	return fmt.Sprintf(`<section class="panel table-panel" style="margin-top:16px;" aria-label="BitTorrent tracker reachability"><div class="panel-head"><h2>Trackers <span class="pill pill-neutral" style="margin-left:6px;">%d</span></h2><div class="panel-head-right">%s</div></div><div class="table-wrap"><table><thead><tr><th>Tracker</th><th>Source</th><th>Status</th><th class="num">Torrents</th></tr></thead><tbody>%s</tbody></table></div></section>`,
		len(trackers),
		chips.String(),
		trRows.String(),
	)
}

func pluralS(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

func formatDashboardRateLimit(bps int64) string {
	if bps <= 0 {
		return "Unlimited"
	}
	return formatHumanBytes(bps) + "/s"
}

func formatHumanRate(bps float64) string {
	if bps <= 0 {
		return "0 B/s"
	}
	return formatHumanBytes(int64(bps+0.5)) + "/s"
}

// renderBandwidthChartHTML builds a strict-CSP, zero-JS inline SVG rolling bandwidth chart
// covering the last 15 minutes for both upload and download transfer rates.
func renderBandwidthChartHTML(points []RateHistoryPoint, now time.Time, curUp, curDn float64) string {
	var peakUp, peakDn float64
	for _, pt := range points {
		if pt.UploadRateBps > peakUp {
			peakUp = pt.UploadRateBps
		}
		if pt.DownloadRateBps > peakDn {
			peakDn = pt.DownloadRateBps
		}
	}
	legend := fmt.Sprintf(`<div class="bw-legend"><span class="bw-leg-item"><span class="bw-dot up" aria-hidden="true"></span>Upload <strong>%s</strong> <span class="muted">(peak %s)</span></span><span class="bw-leg-item"><span class="bw-dot dn" aria-hidden="true"></span>Download <strong>%s</strong> <span class="muted">(peak %s)</span></span></div>`,
		html.EscapeString(formatHumanRate(curUp)),
		html.EscapeString(formatHumanRate(peakUp)),
		html.EscapeString(formatHumanRate(curDn)),
		html.EscapeString(formatHumanRate(peakDn)),
	)

	if len(points) == 0 {
		return fmt.Sprintf(`<section class="panel bw-panel" aria-label="Rolling 15-minute bandwidth chart"><div class="panel-head"><h2>Live Bandwidth (Last 15 Minutes)</h2>%s</div><div class="bw-empty">Collecting transfer rate samples — updates every 5s.</div></section>`, legend)
	}

	maxRate := peakUp
	if peakDn > maxRate {
		maxRate = peakDn
	}
	if maxRate < 100_000 {
		maxRate = 100_000 // 100 KB/s minimum ceiling so idle 0 B/s draws cleanly along the baseline
	}

	const (
		plotW = 800.0
		plotH = 140.0
		padY  = 6.0
	)
	usableH := plotH - 2*padY
	windowSec := rateHistoryWindow.Seconds()
	startTime := now.Add(-rateHistoryWindow)

	xOf := func(ts time.Time) float64 {
		frac := ts.Sub(startTime).Seconds() / windowSec
		if frac < 0 {
			frac = 0
		} else if frac > 1 {
			frac = 1
		}
		return frac * plotW
	}
	yOf := func(rate float64) float64 {
		if rate < 0 {
			rate = 0
		}
		frac := rate / maxRate
		if frac > 1 {
			frac = 1
		}
		return padY + (1.0-frac)*usableH
	}

	var upLine, dnLine strings.Builder
	var firstX, lastX float64
	for i, pt := range points {
		x := xOf(pt.Timestamp)
		if i == 0 {
			firstX = x
		}
		lastX = x
		if i > 0 {
			upLine.WriteByte(' ')
			dnLine.WriteByte(' ')
		}
		upLine.WriteString(fmt.Sprintf("%.1f,%.1f", x, yOf(pt.UploadRateBps)))
		dnLine.WriteString(fmt.Sprintf("%.1f,%.1f", x, yOf(pt.DownloadRateBps)))
	}

	// Single-sample fallback: draw a short visible horizontal segment so a lone point renders clearly.
	if len(points) == 1 {
		x0 := firstX - 10
		if x0 < 0 {
			x0 = 0
		}
		x1 := firstX + 10
		if x1 > plotW {
			x1 = plotW
		}
		firstX, lastX = x0, x1
		upY := yOf(points[0].UploadRateBps)
		dnY := yOf(points[0].DownloadRateBps)
		upLine.Reset()
		dnLine.Reset()
		upLine.WriteString(fmt.Sprintf("%.1f,%.1f %.1f,%.1f", x0, upY, x1, upY))
		dnLine.WriteString(fmt.Sprintf("%.1f,%.1f %.1f,%.1f", x0, dnY, x1, dnY))
	}

	baseY := plotH - padY
	upArea := fmt.Sprintf("%.1f,%.1f %s %.1f,%.1f", firstX, baseY, upLine.String(), lastX, baseY)
	dnArea := fmt.Sprintf("%.1f,%.1f %s %.1f,%.1f", firstX, baseY, dnLine.String(), lastX, baseY)
	midY := padY + usableH/2

	svg := fmt.Sprintf(`<svg class="bw-svg" viewBox="0 0 %.0f %.0f" preserveAspectRatio="none" role="img" aria-label="Upload and download transfer rate over the last 15 minutes"><line class="bw-grid" x1="0" y1="%.1f" x2="%.0f" y2="%.1f"/><line class="bw-grid" x1="0" y1="%.1f" x2="%.0f" y2="%.1f"/><line class="bw-grid" x1="0" y1="%.1f" x2="%.0f" y2="%.1f"/><polygon class="bw-area-dn" points="%s"/><polygon class="bw-area-up" points="%s"/><polyline class="bw-line-dn" points="%s"/><polyline class="bw-line-up" points="%s"/></svg>`,
		plotW, plotH,
		padY, plotW, padY,
		midY, plotW, midY,
		baseY, plotW, baseY,
		dnArea, upArea, dnLine.String(), upLine.String(),
	)

	return fmt.Sprintf(`<section class="panel bw-panel" aria-label="Rolling 15-minute bandwidth chart"><div class="panel-head"><h2>Live Bandwidth (Last 15 Minutes)</h2>%s</div><div class="bw-frame"><div class="bw-yaxis" aria-hidden="true"><span>%s</span><span>%s</span><span>0 B/s</span></div><div class="bw-plot-col"><div class="bw-plot">%s</div><div class="bw-xaxis" aria-hidden="true"><span>-15m</span><span>-10m</span><span>-5m</span><span>Now</span></div></div></div></section>`,
		legend,
		html.EscapeString(formatHumanRate(maxRate)),
		html.EscapeString(formatHumanRate(maxRate/2)),
		svg,
	)
}

func explicitBindIP(listenAddr string) net.IP {
	addr := strings.TrimSpace(listenAddr)
	if addr == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	host = strings.Trim(strings.TrimSpace(host), "[]")
	if host == "" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.IsUnspecified() {
		return nil
	}
	return ip
}

func isAllowedMetricsHostHeader(hostHeader string, allowedBindIP net.IP) bool {
	h := strings.TrimSpace(hostHeader)
	if h == "" {
		return false
	}
	host := h
	if parsedHost, _, err := net.SplitHostPort(h); err == nil {
		host = parsedHost
	}
	host = strings.TrimRight(strings.Trim(host, "[]"), ".")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	if ip.IsLoopback() {
		return true
	}
	return allowedBindIP != nil && ip.Equal(allowedBindIP)
}

// metricsSecurityMiddleware guards the local metrics dashboard against DNS rebinding
// (enforced by default even on :9090 Docker bindings unless AllowRemoteMetrics is set,
// while permitting Host headers matching an explicit non-wildcard MetricsAddr IP)
// and cross-origin browser reads (Origin / Sec-Fetch-Site).
func metricsSecurityMiddleware(next http.Handler, enforceLoopbackHost bool, allowedBindIP net.IP) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if enforceLoopbackHost && !isAllowedMetricsHostHeader(r.Host, allowedBindIP) {
			http.Error(w, "forbidden host: pass --metrics-allow-remote or OPENFACE_METRICS_ALLOW_REMOTE=true for trusted LAN/Docker access", http.StatusForbidden)
			return
		}
		if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
			u, err := url.Parse(origin)
			if err != nil || u.Host == "" || !strings.EqualFold(u.Host, r.Host) {
				http.Error(w, "cross-origin request blocked", http.StatusForbidden)
				return
			}
		}
		if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
			mode := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Mode")))
			if r.URL.Path != "/" || mode != "navigate" {
				http.Error(w, "cross-site request blocked", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (d *Daemon) startMetricsServer(ctx context.Context) *http.Server {
	addr := strings.TrimSpace(d.cfg.MetricsAddr)
	if addr == "" || d.cfg.DryRun {
		return nil
	}
	mctx, mcancel := context.WithCancel(ctx)
	d.mu.Lock()
	d.metricsCancel = mcancel
	d.mu.Unlock()

	srv := &http.Server{
		Addr:              addr,
		Handler:           d.MetricsHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	d.metricsWG.Add(2)
	go func() {
		defer d.metricsWG.Done()
		log.Printf("[openface-seeder] local metrics & status dashboard listening on http://%s (/dashboard, /, /api/stats, /api/dashboard, /metrics)", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[openface-seeder] metrics server warning (%s): %v", addr, err)
		}
	}()
	go func() {
		defer d.metricsWG.Done()
		<-mctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
	return srv
}
