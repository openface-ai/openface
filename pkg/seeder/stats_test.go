package seeder

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/p2p"
)

func TestStatsStoreRollingWindowsAndRestartPersistence(t *testing.T) {
	dir := t.TempDir()
	st := OpenStatsStore(dir)

	day1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	day10 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	day13 := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	// Day 1 transfer (12 days ago -> inside 30d, outside 7d).
	st.RecordSessionCounters(day1, 1000, 500, 2, 4, 10_000)
	// Day 10 transfer (3 days ago -> inside 7d and 30d).
	st.RecordSessionCounters(day10, 3500, 1500, 2, 5, 10_000)
	// Day 13 transfer (today).
	st.RecordSessionCounters(day13, 5500, 2500, 3, 6, 10_000)
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	// Simulate process restart by opening a fresh StatsStore from the same directory!
	st2 := OpenStatsStore(dir)
	// Session counter resets to 0 and uploads 400 more bytes today.
	st2.RecordSessionCounters(day13.Add(5*time.Second), 400, 100, 3, 7, 10_000)
	if err := st2.Flush(); err != nil {
		t.Fatalf("Flush after restart: %v", err)
	}

	sum := st2.Summary(day13.Add(5 * time.Second))
	if sum.LifetimeUploaded != 5900 || sum.LifetimeDownloaded != 2600 {
		t.Fatalf("lifetime mismatch: up=%d dn=%d want 5900/2600", sum.LifetimeUploaded, sum.LifetimeDownloaded)
	}
	if sum.TodayUploaded != 2400 || sum.TodayDownloaded != 1100 {
		t.Fatalf("today mismatch: up=%d dn=%d want 2400/1100", sum.TodayUploaded, sum.TodayDownloaded)
	}
	if sum.Last7DaysUploaded != 4900 {
		t.Fatalf("7d uploaded=%d want 4900", sum.Last7DaysUploaded)
	}
	if sum.Last30DaysUploaded != 5900 {
		t.Fatalf("30d uploaded=%d want 5900", sum.Last30DaysUploaded)
	}

	// Read-only helper matches persisted totals.
	ro, ok := ReadStatsSummary(dir, day13.Add(5*time.Second))
	if !ok || ro.LifetimeUploaded != 5900 || ro.TodayUploaded != 2400 {
		t.Fatalf("ReadStatsSummary mismatch: ok=%v %+v", ok, ro)
	}
}

func TestDaemonMetricsHandlerEndpoints(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDaemon(Config{
		DataDir:           dir,
		StorageBudget:     500_000_000_000,
		Strategy:          "endangered-first",
		Region:            "eu-central",
		EnableEmbeddedP2P: false,
		DryRun:            true,
	})
	if err != nil {
		t.Fatalf("NewDaemon: %v", err)
	}
	defer d.Close()

	d.stats.RecordSessionCounters(time.Now().UTC(), 1234567, 7654321, 2, 9, 250_000_000)

	h := d.MetricsHandler()

	// 1. /api/stats JSON
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/stats status=%d", rec.Code)
	}
	var snap MetricsSnapshot
	if err := json.NewDecoder(rec.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /api/stats: %v", err)
	}
	if snap.Stats.LifetimeUploaded != 1234567 || snap.Stats.ActivePeers != 9 {
		t.Fatalf("unexpected /api/stats payload: %+v", snap.Stats)
	}

	// 2. /metrics Prometheus
	recProm := httptest.NewRecorder()
	h.ServeHTTP(recProm, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/metrics", nil))
	if recProm.Code != http.StatusOK || !strings.Contains(recProm.Body.String(), "openface_seeder_uploaded_bytes_total 1234567") {
		t.Fatalf("unexpected /metrics output: %d %s", recProm.Code, recProm.Body.String())
	}

	// 3. / HTML status page with strict CSP
	recHTML := httptest.NewRecorder()
	h.ServeHTTP(recHTML, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	if recHTML.Code != http.StatusOK || !strings.Contains(recHTML.Body.String(), "OpenFace Local Seeder") {
		t.Fatalf("unexpected / HTML status=%d", recHTML.Code)
	}
	if !strings.Contains(recHTML.Header().Get("Content-Security-Policy"), "default-src 'none'") {
		t.Fatalf("missing strict CSP on local status page: %q", recHTML.Header().Get("Content-Security-Policy"))
	}
}

func TestRebalanceNeverEvictsRescuedUpstreamArchive(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDaemon(Config{
		DataDir:                 dir,
		StorageBudget:           100_000_000, // 100 MB cap
		Strategy:                "endangered-first",
		EnableEmbeddedP2P:       false,
		OverReplicatedThreshold: 25,
		EndangeredThreshold:     3,
		MinHoldDuration:         -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	rescuedIH := strings.Repeat("a", 64)
	endangeredIH := strings.Repeat("b", 64)

	d.adopted[rescuedIH] = adoptedRepo{
		RepoID:     "org/deleted-classic",
		RepoType:   "model",
		InfoHashV2: rescuedIH,
		SizeBytes:  80_000_000,
		Full:       true,
		AdoptedAt:  time.Now().UTC().Add(-24 * time.Hour),
	}
	d.usedBytes = 80_000_000

	rescuedLive := catalog.Entry{
		Manifest:       manifest.Manifest{RepoID: "org/deleted-classic", RepoType: "model", Tier: 2, InfoHashV2: rescuedIH, TotalSizeBytes: 80_000_000},
		SeederCount:    100, // Heavily over-replicated (> 25)
		HasTorrentBlob: true,
		UpstreamStatus: catalog.UpstreamDeleted,
	}
	endangeredTarget := catalog.Entry{
		Manifest:       manifest.Manifest{RepoID: "org/tier0-endangered", RepoType: "model", Tier: 0, InfoHashV2: endangeredIH, TotalSizeBytes: 80_000_000},
		SeederCount:    1,
		HasTorrentBlob: true,
	}

	changed := d.rebalanceForEndangeredTier0(
		context.Background(),
		[]catalog.Entry{endangeredTarget, rescuedLive},
		map[string]catalog.Entry{rescuedIH: rescuedLive, endangeredIH: endangeredTarget},
	)
	if changed {
		t.Fatal("rebalance MUST NOT evict an archive deleted upstream (RESCUED)")
	}
	if _, stillHeld := d.adopted[rescuedIH]; !stillHeld {
		t.Fatal("rescued archive was unexpectedly evicted from local disk")
	}
}

func TestStatsFlushDoesNotOverwriteCleanAndDryRunNeverWrites(t *testing.T) {
	dir := t.TempDir()
	// Pre-write an unparseable/busy stats file and verify Flush() on a clean store does NOT clobber it.
	statsPath := filepath.Join(dir, statsFilename)
	sentinel := []byte(`{"corrupt_sentinel": true}`)
	if err := os.WriteFile(statsPath, sentinel, 0o644); err != nil {
		t.Fatal(err)
	}
	st := OpenStatsStore(dir)
	if err := st.Flush(); err != nil {
		t.Fatalf("clean Flush: %v", err)
	}
	got, _ := os.ReadFile(statsPath)
	if string(got) != string(sentinel) {
		t.Fatalf("clean Flush overwrote existing stats file: got %q", string(got))
	}

	// DryRun daemon Close() must not flush dirty stats to disk.
	dryDir := t.TempDir()
	d, err := NewDaemon(Config{DataDir: dryDir, StorageBudget: 10_000, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	d.stats.dirty = true
	d.Close()
	if _, err := os.Stat(filepath.Join(dryDir, statsFilename)); !os.IsNotExist(err) {
		t.Fatalf("DryRun Close() unexpectedly created %s", statsFilename)
	}
}

func TestMetricsSecurityMiddlewareBlocksDNSRebindingAndCrossOrigin(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDaemon(Config{
		DataDir:       dir,
		StorageBudget: 100_000,
		MetricsAddr:   "127.0.0.1:9090",
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h := d.MetricsHandler()

	// Valid loopback Host succeeds.
	reqOK := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil)
	recOK := httptest.NewRecorder()
	h.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 on loopback Host, got %d", recOK.Code)
	}

	// DNS rebinding Host must be rejected with 403.
	reqRebind := httptest.NewRequest(http.MethodGet, "http://evil.rebind.test:9090/api/stats", nil)
	recRebind := httptest.NewRecorder()
	h.ServeHTTP(recRebind, reqRebind)
	if recRebind.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on DNS-rebound Host, got %d", recRebind.Code)
	}

	// Cross-origin Origin header must be rejected with 403.
	reqOrigin := httptest.NewRequest(http.MethodGet, "http://localhost:9090/api/stats", nil)
	reqOrigin.Header.Set("Origin", "https://attacker.example")
	recOrigin := httptest.NewRecorder()
	h.ServeHTTP(recOrigin, reqOrigin)
	if recOrigin.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin Origin, got %d", recOrigin.Code)
	}

	// Cross-site Sec-Fetch-Site on /metrics must be rejected with 403.
	reqSFS := httptest.NewRequest(http.MethodGet, "http://localhost:9090/metrics", nil)
	reqSFS.Header.Set("Sec-Fetch-Site", "cross-site")
	recSFS := httptest.NewRecorder()
	h.ServeHTTP(recSFS, reqSFS)
	if recSFS.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-site /metrics, got %d", recSFS.Code)
	}

	// POST / must be rejected with 405.
	reqPost := httptest.NewRequest(http.MethodPost, "http://localhost:9090/", nil)
	recPost := httptest.NewRecorder()
	h.ServeHTTP(recPost, reqPost)
	if recPost.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST /, got %d", recPost.Code)
	}

	// Docker wildcard bind (:9090) MUST STILL enforce loopback Host by default (protects 127.0.0.1:9090:9090).
	dDocker, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 100_000,
		MetricsAddr:   ":9090",
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dDocker.Close()
	hDocker := dDocker.MetricsHandler()

	recDockerLoop := httptest.NewRecorder()
	hDocker.ServeHTTP(recDockerLoop, httptest.NewRequest(http.MethodGet, "http://[::1]:9090/metrics", nil))
	if recDockerLoop.Code != http.StatusOK {
		t.Fatalf("expected 200 on [::1]:9090 with :9090 bind, got %d", recDockerLoop.Code)
	}
	recDockerRebind := httptest.NewRecorder()
	hDocker.ServeHTTP(recDockerRebind, httptest.NewRequest(http.MethodGet, "http://evil.rebind.test:9090/api/stats", nil))
	if recDockerRebind.Code != http.StatusForbidden {
		t.Fatalf("SECURITY: :9090 bind must block DNS-rebound Host by default, got %d", recDockerRebind.Code)
	}

	// Explicit AllowRemoteMetrics opt-in allows non-loopback Host while still blocking cross-origin Origin.
	dRemote, err := NewDaemon(Config{
		DataDir:            t.TempDir(),
		StorageBudget:      100_000,
		MetricsAddr:        ":9090",
		AllowRemoteMetrics: true,
		DryRun:             true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dRemote.Close()
	hRemote := dRemote.MetricsHandler()

	recRemoteOK := httptest.NewRecorder()
	hRemote.ServeHTTP(recRemoteOK, httptest.NewRequest(http.MethodGet, "http://seeder.lan:9090/metrics", nil))
	if recRemoteOK.Code != http.StatusOK {
		t.Fatalf("expected 200 on remote Host when AllowRemoteMetrics=true, got %d", recRemoteOK.Code)
	}
	reqRemoteXOrigin := httptest.NewRequest(http.MethodGet, "http://seeder.lan:9090/api/stats", nil)
	reqRemoteXOrigin.Header.Set("Origin", "https://attacker.example")
	recRemoteXOrigin := httptest.NewRecorder()
	hRemote.ServeHTTP(recRemoteXOrigin, reqRemoteXOrigin)
	if recRemoteXOrigin.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on cross-origin Origin even when AllowRemoteMetrics=true, got %d", recRemoteXOrigin.Code)
	}

	// Verify 403 message guides operators to --metrics-allow-remote / OPENFACE_METRICS_ALLOW_REMOTE=true.
	if body := recDockerRebind.Body.String(); !strings.Contains(body, "--metrics-allow-remote") || !strings.Contains(body, "OPENFACE_METRICS_ALLOW_REMOTE=true") {
		t.Fatalf("expected actionable 403 message, got %q", body)
	}

	// Explicit non-wildcard IP bind (e.g. --metrics-addr 192.168.1.50:9090) accepts matching IP Host
	// while still rejecting DNS-rebinding hostnames and other IPs!
	dExplicitIP, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 100_000,
		MetricsAddr:   "192.168.1.50:9090",
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dExplicitIP.Close()
	hExplicit := dExplicitIP.MetricsHandler()

	recMatchIP := httptest.NewRecorder()
	hExplicit.ServeHTTP(recMatchIP, httptest.NewRequest(http.MethodGet, "http://192.168.1.50:9090/api/stats", nil))
	if recMatchIP.Code != http.StatusOK {
		t.Fatalf("expected 200 on Host matching explicit MetricsAddr IP, got %d (%s)", recMatchIP.Code, recMatchIP.Body.String())
	}
	recOtherIP := httptest.NewRecorder()
	hExplicit.ServeHTTP(recOtherIP, httptest.NewRequest(http.MethodGet, "http://192.168.1.99:9090/api/stats", nil))
	if recOtherIP.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on non-matching IP Host, got %d", recOtherIP.Code)
	}
	recRebindIP := httptest.NewRecorder()
	hExplicit.ServeHTTP(recRebindIP, httptest.NewRequest(http.MethodGet, "http://evil.rebind.test:9090/api/stats", nil))
	if recRebindIP.Code != http.StatusForbidden {
		t.Fatalf("SECURITY: explicit IP bind must still block DNS-rebound hostname, got %d", recRebindIP.Code)
	}

	// Wildcard 0.0.0.0:9090 must NOT treat 0.0.0.0 as an allowed bind IP or allow arbitrary LAN IPs by default.
	dWildcard, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 100_000,
		MetricsAddr:   "0.0.0.0:9090",
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dWildcard.Close()
	recWildcardLAN := httptest.NewRecorder()
	dWildcard.MetricsHandler().ServeHTTP(recWildcardLAN, httptest.NewRequest(http.MethodGet, "http://192.168.1.50:9090/api/stats", nil))
	if recWildcardLAN.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on LAN IP Host for wildcard 0.0.0.0:9090 bind without AllowRemoteMetrics, got %d", recWildcardLAN.Code)
	}
}

func TestRebalanceTier0OnlySkipsNonTier0RescuedAndUsesRescuedThreshold(t *testing.T) {
	dir := t.TempDir()
	d, err := NewDaemon(Config{
		DataDir:                 dir,
		StorageBudget:           100_000_000,
		Strategy:                "tier0-only",
		OverReplicatedThreshold: 25,
		EndangeredThreshold:     3,
		MinHoldDuration:         -1,
		AllowUnverified:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	heldIH := strings.Repeat("c", 64)
	tier2RescuedIH := strings.Repeat("d", 64)
	d.adopted[heldIH] = adoptedRepo{
		RepoID:     "org/popular",
		RepoType:   "model",
		InfoHashV2: heldIH,
		SizeBytes:  80_000_000,
		Full:       true,
		AdoptedAt:  time.Now().UTC().Add(-24 * time.Hour),
	}
	d.usedBytes = 80_000_000

	heldLive := catalog.Entry{
		Manifest:       manifest.Manifest{RepoID: "org/popular", RepoType: "model", Tier: 1, InfoHashV2: heldIH, TotalSizeBytes: 80_000_000},
		SeederCount:    50,
		HasTorrentBlob: true,
	}
	tier2Rescued := catalog.Entry{
		Manifest:       manifest.Manifest{RepoID: "org/deleted-tier2", RepoType: "model", Tier: 2, InfoHashV2: tier2RescuedIH, TotalSizeBytes: 80_000_000},
		SeederCount:    5, // < 10 rescued threshold, >= 3 normal endangered threshold
		HasTorrentBlob: true,
		UpstreamStatus: catalog.UpstreamDeleted,
	}

	// Under tier0-only, Tier-2 rescued target must NOT trigger eviction.
	changed := d.rebalanceForEndangeredTier0(
		context.Background(),
		[]catalog.Entry{tier2Rescued, heldLive},
		map[string]catalog.Entry{heldIH: heldLive, tier2RescuedIH: tier2Rescued},
	)
	if changed {
		t.Fatal("tier0-only strategy must not evict for a Tier-2 rescued target")
	}
	if _, stillHeld := d.adopted[heldIH]; !stillHeld {
		t.Fatal("healthy archive was evicted under tier0-only for a Tier-2 target")
	}

	// endangeredRescueBytesNeeded must respect the elevated rescued threshold (10) for seederCount=5.
	if got := d.endangeredRescueBytesNeeded(tier2Rescued, 10); got != 80_000_000 {
		t.Fatalf("expected rescued archive with 5 seeders (<10) to need 80MB, got %d", got)
	}
	if got := d.endangeredRescueBytesNeeded(tier2Rescued, 3); got != 0 {
		t.Fatalf("expected non-rescued threshold 3 to return 0 for seederCount=5, got %d", got)
	}
}

func TestLocalMilestonesPersistenceAndDashboardChart(t *testing.T) {
	dir := t.TempDir()
	st := OpenStatsStore(dir)
	day := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	// Record 150 GB uploaded on a 50 GB allocation (3x ratio -> earns Hello Swarm, First Seed, 100 GB Club, Small but Mighty!)
	st.RecordSessionCounters(day, 150_000_000_000, 50_000_000_000, 2, 5, 50_000_000_000)
	st.RecordMilestones(day, 2, 1, 1, 1)
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}

	// Re-open after restart: previously earned milestones remain earned even with zero live Tier-0/Rescued counts!
	st2 := OpenStatsStore(dir)
	sum := st2.Summary(day)
	if len(sum.RecentDaily) != recentDailyWindow {
		t.Fatalf("expected %d daily chart points, got %d", recentDailyWindow, len(sum.RecentDaily))
	}
	if sum.ActiveDays != 1 {
		t.Fatalf("expected 1 active day, got %d", sum.ActiveDays)
	}
	milestones, next := EvaluateLocalMilestones(MilestoneInput{
		LifetimeUploaded: sum.LifetimeUploaded,
		SeededBytes:      50_000_000_000,
		ArchivesSeeded:   2,
		ActiveDays:       sum.ActiveDays,
		PersistedEarned:  sum.PersistedEarned,
		Now:              day.Add(24 * time.Hour),
	})
	earned := make(map[string]bool)
	for _, m := range milestones {
		if m.Earned {
			earned[m.ID] = true
		}
	}
	for _, want := range []string{"hello_swarm", "first_seed", "club_100gb", "small_but_mighty", "quiet_guardian", "first_rescue"} {
		if !earned[want] {
			t.Fatalf("expected milestone %q to be earned (got %+v)", want, earned)
		}
	}
	if next == nil || next.ID != "terabyte_club" {
		t.Fatalf("expected next milestone terabyte_club, got %+v", next)
	}

	// Verify local dashboard renders daily chart, impact callout, and local milestones under strict CSP.
	d, err := NewDaemon(Config{DataDir: dir, StorageBudget: 500_000_000_000, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	rec := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	body := rec.Body.String()
	for _, want := range []string{"Daily Upload Delivery", `class="daily-scale"`, `<span>0 B</span>`, "Local Milestones", "Terabyte Club", "helped deliver"} {
		if !strings.Contains(body, want) {
			t.Fatalf("local dashboard missing %q", want)
		}
	}
}

func TestDashboardDisplaysConfiguredBandwidthLimitsAndSchedule(t *testing.T) {
	// 1. Both limits unlimited, no schedule active.
	dUnlim, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 100_000_000,
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dUnlim.Close()

	recUnlim := httptest.NewRecorder()
	dUnlim.MetricsHandler().ServeHTTP(recUnlim, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	if recUnlim.Code != http.StatusOK {
		t.Fatalf("unlimited dashboard status=%d", recUnlim.Code)
	}
	bodyUnlim := recUnlim.Body.String()
	if strings.Count(bodyUnlim, "Max: Unlimited") != 2 {
		t.Fatalf("expected both upload and download to show Max: Unlimited, got body snippet")
	}
	if strings.Contains(bodyUnlim, "Active bandwidth schedule rule") {
		t.Fatalf("did not expect schedule chip when no schedule is active")
	}

	// 2. Explicit static upload cap + unlimited download cap.
	dStatic, err := NewDaemon(Config{
		DataDir:              t.TempDir(),
		StorageBudget:        100_000_000,
		MaxUploadBytesPerSec: 25_000_000,
		DryRun:               true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dStatic.Close()

	recStatic := httptest.NewRecorder()
	dStatic.MetricsHandler().ServeHTTP(recStatic, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	bodyStatic := recStatic.Body.String()
	if !strings.Contains(bodyStatic, "Max: 25.0 MB/s") {
		t.Fatalf("expected static upload limit 'Max: 25.0 MB/s' in dashboard HTML")
	}
	if !strings.Contains(bodyStatic, "Max: Unlimited") {
		t.Fatalf("expected static download limit 'Max: Unlimited' in dashboard HTML")
	}

	// 3. Active bandwidth schedule overrides limits and shows the active rule + effective caps.
	dSched, err := NewDaemon(Config{
		DataDir:           t.TempDir(),
		StorageBudget:     100_000_000,
		BandwidthSchedule: "00:00-24:00=up:2MB/down:10MB",
		DryRun:            true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer dSched.Close()

	recSched := httptest.NewRecorder()
	dSched.MetricsHandler().ServeHTTP(recSched, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	bodySched := recSched.Body.String()
	for _, want := range []string{
		"00:00-24:00=up:2MB/down:10MB",
		"Max: 2.0 MB/s",
		"Max: 10.0 MB/s",
		"↑ 2.0 MB/s · ↓ 10.0 MB/s",
	} {
		if !strings.Contains(bodySched, want) {
			t.Fatalf("scheduled dashboard missing %q", want)
		}
	}

	// Prometheus metrics also expose configured max rates.
	recProm := httptest.NewRecorder()
	dSched.MetricsHandler().ServeHTTP(recProm, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/metrics", nil))
	promBody := recProm.Body.String()
	for _, want := range []string{
		"openface_seeder_max_upload_bytes_per_sec 2000000",
		"openface_seeder_max_download_bytes_per_sec 10000000",
	} {
		if !strings.Contains(promBody, want) {
			t.Fatalf("prometheus metrics missing %q", want)
		}
	}
}

func TestDashboardShowsActualDiskUsageAndAssignedBudgetLabel(t *testing.T) {
	d, err := NewDaemon(Config{
		DataDir:          t.TempDir(),
		StorageBudget:    400_000_000_000,
		MinFreeDiskBytes: 25_000_000_000,
		DryRun:           true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	d.diskUsageFn = func(string) (DiskUsage, error) {
		return DiskUsage{
			TotalBytes: 2_000_000_000_000, // 2.00 TB
			UsedBytes:  1_200_000_000_000, // 1.20 TB (60.0%)
			FreeBytes:  800_000_000_000,   // 800.00 GB
		}, nil
	}

	// 1. /api/stats exposes disk_total_bytes, disk_used_bytes, and disk_free_bytes.
	recJSON := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recJSON, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil))
	if recJSON.Code != http.StatusOK {
		t.Fatalf("/api/stats status=%d", recJSON.Code)
	}
	var snap MetricsSnapshot
	if err := json.NewDecoder(recJSON.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /api/stats: %v", err)
	}
	if snap.DiskTotalBytes != 2_000_000_000_000 || snap.DiskUsedBytes != 1_200_000_000_000 || snap.DiskFreeBytes != 800_000_000_000 {
		t.Fatalf("unexpected disk metrics in /api/stats: total=%d used=%d free=%d", snap.DiskTotalBytes, snap.DiskUsedBytes, snap.DiskFreeBytes)
	}

	// 2. /metrics Prometheus exposes disk total & used gauges.
	recProm := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recProm, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/metrics", nil))
	promBody := recProm.Body.String()
	for _, want := range []string{
		"openface_seeder_disk_total_bytes 2000000000000",
		"openface_seeder_disk_used_bytes 1200000000000",
		"openface_seeder_disk_free_bytes 800000000000",
	} {
		if !strings.Contains(promBody, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}

	// 3. HTML labels assigned budget clearly and renders actual disk usage.
	recHTML := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recHTML, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	body := recHTML.Body.String()
	for _, want := range []string{
		"Assigned Budget",
		"Actual Disk Usage",
		"1.20 TB",
		"2.00 TB",
		"60.0%",
		"800.00 GB",
		"Guard floor: 25.00 GB",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard HTML missing %q", want)
		}
	}
	if strings.Contains(body, "Storage Budget (") {
		t.Fatalf("expected 'Storage Budget' label to be replaced with 'Assigned Budget'")
	}

	// 4. High occupancy (>=95%) switches progress fill to danger state.
	d.diskUsageFn = func(string) (DiskUsage, error) {
		return DiskUsage{
			TotalBytes: 1_000_000_000_000,
			UsedBytes:  960_000_000_000,
			FreeBytes:  40_000_000_000,
		}, nil
	}
	recDanger := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recDanger, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	if !strings.Contains(recDanger.Body.String(), `class="progress-fill danger"`) {
		t.Fatalf("expected danger progress bar class at 96%% disk usage")
	}
}

func TestStatsStoreRollingRateHistoryWindowAndCap(t *testing.T) {
	dir := t.TempDir()
	st := OpenStatsStore(dir)

	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	// Initial sample establishes baseline only (no dt yet).
	st.RecordSessionCounters(base, 0, 0, 2, 4, 1_000_000)
	// Old sample at +5s (will age out after >15m).
	st.RecordSessionCounters(base.Add(5*time.Second), 5_000_000, 10_000_000, 2, 4, 1_000_000)
	// Recent samples at +15m10s and +15m15s.
	t1 := base.Add(15*time.Minute + 10*time.Second)
	st.RecordSessionCounters(t1, 15_000_000, 30_000_000, 2, 4, 1_000_000)
	t2 := base.Add(15*time.Minute + 15*time.Second)
	st.RecordSessionCounters(t2, 40_000_000, 40_000_000, 2, 4, 1_000_000)

	sum := st.Summary(t2)
	if len(sum.RecentRates) != 2 {
		t.Fatalf("expected 2 in-window rate samples (old sample pruned), got %d: %+v", len(sum.RecentRates), sum.RecentRates)
	}
	last := sum.RecentRates[len(sum.RecentRates)-1]
	if last.UploadRateBps != 5_000_000 || last.DownloadRateBps != 2_000_000 {
		t.Fatalf("unexpected latest sample rates: up=%.1f dn=%.1f want 5000000/2000000", last.UploadRateBps, last.DownloadRateBps)
	}

	// Verify sample ring buffer caps at maxRateSamples under high-frequency recording.
	cur := t2
	var up, dn int64 = 40_000_000, 40_000_000
	for i := 0; i < maxRateSamples+50; i++ {
		cur = cur.Add(1 * time.Second)
		up += 1_000_000
		dn += 500_000
		st.RecordSessionCounters(cur, up, dn, 2, 4, 1_000_000)
	}
	sumCapped := st.Summary(cur)
	if len(sumCapped.RecentRates) != maxRateSamples {
		t.Fatalf("expected RecentRates capped at %d, got %d", maxRateSamples, len(sumCapped.RecentRates))
	}
}

func TestDashboardRollingBandwidthChart(t *testing.T) {
	d, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 500_000_000_000,
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// 1. Before rate samples exist, show clean empty state with 5s refresh, interactive dashboard links and strict CSP.
	recEmpty := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recEmpty, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	bodyEmpty := recEmpty.Body.String()
	for _, want := range []string{
		"Live Bandwidth (Last 15 Minutes)",
		"Collecting transfer rate samples",
		`<meta http-equiv="refresh" content="5">`,
		`Live<span class="nav-hide-sm"> · 5s</span>`,
		`href="/dashboard">Interactive Dashboard</a>`,
		`href="/dashboard" class="mono-sm">Interactive Dashboard</a>`,
	} {
		if !strings.Contains(bodyEmpty, want) {
			t.Fatalf("empty bandwidth dashboard missing %q", want)
		}
	}
	if !strings.Contains(recEmpty.Header().Get("Content-Security-Policy"), "default-src 'none'") {
		t.Fatalf("missing strict CSP on dashboard")
	}

	// 2. Record rolling upload & download samples over the last 10 minutes.
	now := time.Now().UTC()
	d.stats.RecordSessionCounters(now.Add(-10*time.Minute), 0, 0, 3, 5, 100_000_000)
	d.stats.RecordSessionCounters(now.Add(-5*time.Minute), 300_000_000, 600_000_000, 3, 6, 100_000_000)
	d.stats.RecordSessionCounters(now.Add(-10*time.Second), 600_000_000, 1_200_000_000, 3, 7, 100_000_000)
	d.stats.RecordSessionCounters(now.Add(-5*time.Second), 650_000_000, 1_225_000_000, 3, 8, 100_000_000)

	// /api/stats returns recent_rates.
	recJSON := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recJSON, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil))
	var snap MetricsSnapshot
	if err := json.NewDecoder(recJSON.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /api/stats: %v", err)
	}
	if len(snap.Stats.RecentRates) != 3 {
		t.Fatalf("expected 3 recent_rates in /api/stats, got %d", len(snap.Stats.RecentRates))
	}

	// HTML renders inline SVG with both upload and download series + labeled rate units.
	recChart := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recChart, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	bodyChart := recChart.Body.String()
	for _, want := range []string{
		"<svg class=\"bw-svg\"",
		"class=\"bw-line-up\"",
		"class=\"bw-line-dn\"",
		"10.0 MB/s",
		"5.0 MB/s",
		"-15m",
		"Now",
		"0 B/s",
	} {
		if !strings.Contains(bodyChart, want) {
			t.Fatalf("bandwidth chart HTML missing %q", want)
		}
	}
	if strings.Contains(bodyChart, "<script") {
		t.Fatalf("dashboard must remain zero-JS under strict CSP")
	}
}

func TestShouldLogDownloadProgressThrottlesStalledDownloads(t *testing.T) {
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	tr := &transferTracker{lastBytes: 480, lastSample: base}

	// 1. First sample always logs immediately.
	if !shouldLogDownloadProgress(tr, 480, base.Add(5*time.Second)) {
		t.Fatal("expected first download sample to log immediately")
	}
	tr.lastLoggedAt = base.Add(5 * time.Second)

	// 2. Stalled download (no byte change) within 5 minutes is suppressed.
	if shouldLogDownloadProgress(tr, 480, base.Add(10*time.Second)) {
		t.Fatal("expected stalled download to be throttled after 5s")
	}
	if shouldLogDownloadProgress(tr, 480, base.Add(4*time.Minute+59*time.Second)) {
		t.Fatal("expected stalled download to remain throttled before 5m interval")
	}

	// 3. Stalled download logs again once the throttle interval elapses.
	if !shouldLogDownloadProgress(tr, 480, base.Add(5*time.Minute+5*time.Second)) {
		t.Fatal("expected stalled download to log once throttle interval elapses")
	}
	tr.lastLoggedAt = base.Add(5*time.Minute + 5*time.Second)

	// 4. Actual byte progress always logs immediately even right after a prior log.
	if !shouldLogDownloadProgress(tr, 1024, base.Add(5*time.Minute+10*time.Second)) {
		t.Fatal("expected active progress (byte increase) to log immediately")
	}
}

func TestDashboardAdoptedArchivesShowLiveSyncStatus(t *testing.T) {
	d, err := NewDaemon(Config{
		DataDir:       t.TempDir(),
		StorageBudget: 400_000_000_000,
		DryRun:        true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	ihSeed := strings.Repeat("a", 64)
	ihSync := strings.Repeat("b", 64)
	ihQueue := strings.Repeat("c", 64)
	d.adopted[ihSeed] = adoptedRepo{
		RepoID:      "Qwen/Qwen3-0.6B-FP8",
		RepoType:    "model",
		InfoHashV2:  ihSeed,
		TorrentName: "Qwen--Qwen3-0.6B-FP8@111111111111",
		SizeBytes:   1_078_885_538,
		Full:        true,
	}
	d.adopted[ihSync] = adoptedRepo{
		RepoID:      "local-inference-lab/Step-5-Preview-FLARE",
		RepoType:    "model",
		InfoHashV2:  ihSync,
		TorrentName: "local-inference-lab--Step-5-Preview-FLARE@397b7562e7e8",
		SizeBytes:   7000,
		Full:        true,
	}
	d.adopted[ihQueue] = adoptedRepo{
		RepoID:      "org/queued-archive",
		RepoType:    "dataset",
		InfoHashV2:  ihQueue,
		TorrentName: "org--queued-archive@222222222222",
		SizeBytes:   5_000_000,
		Full:        false,
		Slices:      []string{"s00"},
	}
	d.refreshAdoptedSnapshot()

	d.progressFn = func() []p2p.TorrentProgress {
		return []p2p.TorrentProgress{
			{
				Name:           "Qwen--Qwen3-0.6B-FP8@111111111111",
				InfoHash:       ihSeed[:40],
				BytesCompleted: 1_078_885_538,
				TargetBytes:    1_078_885_538,
				ActivePeers:    12,
				Seeding:        true,
			},
			{
				Name:           "local-inference-lab--Step-5-Preview-FLARE@397b7562e7e8",
				InfoHash:       ihSync[:40],
				BytesCompleted: 480,
				TargetBytes:    7000,
				ActivePeers:    14,
				Seeding:        false,
			},
		}
	}

	// 1. /api/stats exposes state, progress_pct, and active_peers on adopted archives.
	recJSON := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recJSON, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil))
	if recJSON.Code != http.StatusOK {
		t.Fatalf("/api/stats status=%d", recJSON.Code)
	}
	var snap MetricsSnapshot
	if err := json.NewDecoder(recJSON.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /api/stats: %v", err)
	}
	byRepo := make(map[string]AdoptedSummary, len(snap.Adopted))
	for _, a := range snap.Adopted {
		byRepo[a.RepoID] = a
	}
	if a := byRepo["Qwen/Qwen3-0.6B-FP8"]; a.State != "seeding" || a.ProgressPct != 100 || a.ActivePeers != 12 {
		t.Fatalf("unexpected seeding summary: %+v", a)
	}
	if a := byRepo["local-inference-lab/Step-5-Preview-FLARE"]; a.State != "syncing" || a.ProgressPct < 6.8 || a.ProgressPct > 6.9 || a.ActivePeers != 14 {
		t.Fatalf("unexpected syncing summary: %+v", a)
	}
	if a := byRepo["org/queued-archive"]; a.State != "queued" {
		t.Fatalf("unexpected queued summary: %+v", a)
	}

	// 2. HTML dashboard renders Status column, summary chips, and per-row pills cleanly.
	recHTML := httptest.NewRecorder()
	d.MetricsHandler().ServeHTTP(recHTML, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	body := recHTML.Body.String()
	for _, want := range []string{
		"<th>Status</th>",
		"1 Seeding",
		"1 Syncing",
		"Syncing 6.9%",
		"12 peers",
		"14 peers",
		">Queued<",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard HTML missing %q", want)
		}
	}
}

func TestDashboardAndMetricsShowRealTrackerReachability(t *testing.T) {
	eng, err := p2p.NewEngine(p2p.Config{
		DataDir:     t.TempDir(),
		DisableDHT:  true,
		DisableUPnP: true,
		Trackers: []string{
			"https://tracker.aburaya.live:443/announce",
			"udp://tracker.openface.co:6969/announce",
			"udp://tracker.opentrackr.org:1337/announce",
		},
	})
	if err != nil {
		t.Fatalf("p2p.NewEngine: %v", err)
	}
	defer eng.Close()

	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	eng.RecordTrackerProbeResult("https://tracker.aburaya.live:443/announce", p2p.TrackerProbeResult{
		URL: "https://tracker.aburaya.live:443/announce", Scheme: "https", Reachable: true, Status: "http-200", LatencyMs: 85,
	}, now)
	eng.RecordTrackerProbeResult("udp://tracker.openface.co:6969/announce", p2p.TrackerProbeResult{
		URL: "udp://tracker.openface.co:6969/announce", Scheme: "udp", Reachable: false, Status: "timeout", Error: "timed out",
	}, now)
	eng.RecordTrackerProbeResult("udp://tracker.opentrackr.org:1337/announce", p2p.TrackerProbeResult{
		URL: "udp://tracker.opentrackr.org:1337/announce", Scheme: "udp", Reachable: false, Status: "unsupported_by_proxy", Error: "proxy lacks UDP ASSOCIATE",
	}, now)

	d, err := NewDaemon(Config{
		DataDir: t.TempDir(),
		DryRun:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.p2pEngine = eng

	h := d.MetricsHandler()

	// 1. /api/stats reports real reachability states.
	recJSON := httptest.NewRecorder()
	h.ServeHTTP(recJSON, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/api/stats", nil))
	var snap MetricsSnapshot
	if err := json.NewDecoder(recJSON.Body).Decode(&snap); err != nil {
		t.Fatalf("decode /api/stats: %v", err)
	}
	if len(snap.Trackers) != 3 ||
		snap.Trackers[0].Status != "working" || snap.Trackers[0].LatencyMs != 85 ||
		snap.Trackers[1].Status != "timeout" ||
		snap.Trackers[2].Status != "unsupported_by_proxy" {
		t.Fatalf("unexpected tracker statuses in /api/stats: %+v", snap.Trackers)
	}

	// 2. /metrics exposes openface_seeder_trackers_working.
	recProm := httptest.NewRecorder()
	h.ServeHTTP(recProm, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/metrics", nil))
	promBody := recProm.Body.String()
	for _, want := range []string{"openface_seeder_trackers_total 3", "openface_seeder_trackers_working 1"} {
		if !strings.Contains(promBody, want) {
			t.Fatalf("/metrics missing %q", want)
		}
	}

	// 3. Root HTML renders zero-JS Trackers reachability panel cleanly.
	recHTML := httptest.NewRecorder()
	h.ServeHTTP(recHTML, httptest.NewRequest(http.MethodGet, "http://127.0.0.1:9090/", nil))
	htmlBody := recHTML.Body.String()
	for _, want := range []string{
		"1 Working",
		"1 Unsupported by proxy",
		"1 Unreachable",
		"https://tracker.aburaya.live:443/announce",
		"85 ms",
		">Timeout<",
		">Unsupported by proxy<",
	} {
		if !strings.Contains(htmlBody, want) {
			t.Fatalf("dashboard HTML missing tracker reachability element %q", want)
		}
	}
}
