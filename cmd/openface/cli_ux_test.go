package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/p2p"
	"github.com/openface-ai/openface/pkg/seeder"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestParseFlagsFlexibleAutoDetectsBoolAndAliases(t *testing.T) {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	var apiURL string
	fs.StringVar(&apiURL, "api", "https://openface.co", "")
	fs.StringVar(&apiURL, "catalog", "https://openface.co", "")
	dryRun := fs.Bool("dry-run", false, "")
	var port int
	fs.IntVar(&port, "listen-port", 6882, "")
	fs.IntVar(&port, "port", 6882, "")

	args := []string{"pos-first", "--dry-run", "--catalog", "https://mirror.example", "pos-second", "--port", "7777"}
	if err := parseFlagsFlexible(fs, args); err != nil {
		t.Fatalf("parseFlagsFlexible failed: %v", err)
	}
	if !*dryRun || apiURL != "https://mirror.example" || port != 7777 {
		t.Fatalf("unexpected parsed flags: dryRun=%v api=%q port=%d", *dryRun, apiURL, port)
	}
	if fs.NArg() != 2 || fs.Arg(0) != "pos-first" || fs.Arg(1) != "pos-second" {
		t.Fatalf("unexpected positional args: %v", fs.Args())
	}
}

func TestResolvePullModeMatrix(t *testing.T) {
	hfWebSeeds := []string{"https://huggingface.co/org/repo/resolve/main/"}
	withSeeders := &catalog.Entry{HasTorrentBlob: true, SeederCount: 3, UpstreamStatus: catalog.UpstreamAlive, Manifest: manifest.Manifest{WebSeeds: hfWebSeeds}}
	noSeeders := &catalog.Entry{HasTorrentBlob: true, SeederCount: 0, UpstreamStatus: catalog.UpstreamAlive, Manifest: manifest.Manifest{WebSeeds: hfWebSeeds}}
	deleted := &catalog.Entry{HasTorrentBlob: true, SeederCount: 0, UpstreamStatus: catalog.UpstreamDeleted, Manifest: manifest.Manifest{WebSeeds: hfWebSeeds}}
	gated := &catalog.Entry{HasTorrentBlob: true, SeederCount: 0, UpstreamStatus: catalog.UpstreamGated, Manifest: manifest.Manifest{WebSeeds: hfWebSeeds}}
	gatedWithSeeders := &catalog.Entry{HasTorrentBlob: true, SeederCount: 2, UpstreamStatus: catalog.UpstreamGated, Manifest: manifest.Manifest{WebSeeds: hfWebSeeds}}
	noWebSeeds := &catalog.Entry{HasTorrentBlob: true, SeederCount: 0, UpstreamStatus: catalog.UpstreamAlive}
	btNative := &catalog.Entry{HasTorrentBlob: true, SeederCount: 0, UpstreamStatus: catalog.UpstreamBitTorrentNative, Manifest: manifest.Manifest{Tags: []string{"bittorrent-native"}}}

	if _, useP2P, autoSw, err := resolvePullMode("auto", false, false, false, false, false, withSeeders); err != nil || !useP2P || !autoSw {
		t.Fatalf("auto with seeders should choose P2P, got useP2P=%v auto=%v err=%v", useP2P, autoSw, err)
	}
	if _, useP2P, _, err := resolvePullMode("auto", false, false, false, false, false, noSeeders); err != nil || useP2P {
		t.Fatalf("auto with 0 seeders alive and WebSeeds should choose HTTP, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, autoSw, err := resolvePullMode("auto", false, false, false, false, false, noWebSeeds); err != nil || !useP2P || !autoSw {
		t.Fatalf("auto with HasTorrentBlob and len(WebSeeds)==0 must auto-switch to P2P, got useP2P=%v auto=%v err=%v", useP2P, autoSw, err)
	}
	if _, useP2P, autoSw, err := resolvePullMode("auto", false, false, false, false, true, btNative); err != nil || !useP2P || !autoSw {
		t.Fatalf("auto with BitTorrent-native entry must auto-switch to P2P even with HF_TOKEN, got useP2P=%v auto=%v err=%v", useP2P, autoSw, err)
	}
	if _, useP2P, _, err := resolvePullMode("auto", false, false, false, false, false, deleted); err != nil || !useP2P {
		t.Fatalf("auto with deleted upstream should choose P2P, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, _, err := resolvePullMode("auto", false, false, false, false, true, deleted); err != nil || !useP2P {
		t.Fatalf("auto with deleted upstream must still choose P2P even with HF_TOKEN, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, _, err := resolvePullMode("auto", false, false, false, false, false, gated); err != nil || !useP2P {
		t.Fatalf("auto with gated upstream and no HF_TOKEN should choose P2P, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, autoSw, err := resolvePullMode("auto", false, false, false, false, true, gated); err != nil || useP2P || autoSw {
		t.Fatalf("auto with gated upstream, 0 seeders, and HF_TOKEN must stay on HTTP, got useP2P=%v auto=%v err=%v", useP2P, autoSw, err)
	}
	if _, useP2P, autoSw, err := resolvePullMode("auto", false, false, false, false, true, gatedWithSeeders); err != nil || !useP2P || !autoSw {
		t.Fatalf("auto with gated upstream and active seeders should choose P2P, got useP2P=%v auto=%v err=%v", useP2P, autoSw, err)
	}
	if _, useP2P, _, err := resolvePullMode("auto", false, true, false, false, false, withSeeders); err != nil || useP2P {
		t.Fatalf("--http must force HTTP even when seeders > 0, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, _, err := resolvePullMode("http", false, false, false, false, false, withSeeders); err != nil || useP2P {
		t.Fatalf("--mode http must force HTTP, got useP2P=%v err=%v", useP2P, err)
	}
	if _, useP2P, _, err := resolvePullMode("p2p", false, false, false, false, false, noSeeders); err != nil || !useP2P {
		t.Fatalf("--mode p2p must choose P2P, got useP2P=%v err=%v", useP2P, err)
	}
	if _, _, _, err := resolvePullMode("auto", true, true, false, false, false, withSeeders); err == nil {
		t.Fatal("expected error for --p2p + --http conflict")
	}
	if _, _, _, err := resolvePullMode("invalid", false, false, false, false, false, withSeeders); err == nil {
		t.Fatal("expected error for invalid --mode")
	}
	if _, _, _, err := resolvePullMode("http", false, false, true, false, false, withSeeders); err == nil {
		t.Fatal("expected error for --mode http + --dht conflict")
	}
}

func TestProgressRendererTTYFallbackAndConcurrency(t *testing.T) {
	// 1. Interactive TTY mode renders visual bar, bytes, EWMA speed, ETA, and mode.
	var ttyBuf bytes.Buffer
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	pr := newProgressRendererWithMode(&ttyBuf, "model.safetensors", true)
	pr.startedAt = now
	pr.lastSampleAt = now
	pr.nowFn = func() time.Time { return now }

	now = now.Add(time.Second)
	pr.Update(50_000_000, 100_000_000, formatP2PModeLabel(4, true))
	now = now.Add(time.Second)
	pr.Update(100_000_000, 100_000_000, formatP2PModeLabel(4, true))
	pr.Finish(false)

	ttyOut := ttyBuf.String()
	for _, want := range []string{"[", "█", "░", "50.0%", "100.0%", "MB/s", "ETA", "P2P (4 peers) + WebSeed", "\r"} {
		if !strings.Contains(ttyOut, want) {
			t.Fatalf("expected %q in TTY progress output, got:\n%s", want, ttyOut)
		}
	}

	// 2. Non-TTY / NO_COLOR fallback emits clean newline-terminated lines without carriage return.
	var logBuf bytes.Buffer
	now2 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	pr2 := newProgressRendererWithMode(&logBuf, "[1/2] weights.gguf", false)
	pr2.startedAt = now2
	pr2.lastSampleAt = now2
	pr2.nowFn = func() time.Time { return now2 }

	now2 = now2.Add(2 * time.Second)
	pr2.Update(20_000_000, 100_000_000, formatHTTPModeLabel(16))
	now2 = now2.Add(2 * time.Second)
	pr2.Update(100_000_000, 100_000_000, formatHTTPModeLabel(16))
	pr2.Finish(true)

	logOut := logBuf.String()
	if strings.Contains(logOut, "\r") {
		t.Fatalf("non-TTY fallback must not emit carriage return, got %q", logOut)
	}
	if !strings.Contains(logOut, "HTTP 16x") || !strings.Contains(logOut, "100.0%") {
		t.Fatalf("unexpected non-TTY progress output:\n%s", logOut)
	}

	// 3. Concurrent updates from 16 goroutines are race-free.
	var raceBuf bytes.Buffer
	prRace := newProgressRendererWithMode(&raceBuf, "shard.safetensors", false)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		step := int64(g+1) * 1_000_000
		go func() {
			defer wg.Done()
			prRace.Update(step, 16_000_000, "HTTP 16x")
		}()
	}
	wg.Wait()
	prRace.Finish(true)

	// 4. Huge ETA caps at >99h without int64 overflow, and Finish(true) clears using tracked lastLineLen.
	var clearBuf bytes.Buffer
	now3 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	prCap := newProgressRendererWithMode(&clearBuf, "very-long-model-shard-filename.safetensors", true)
	prCap.startedAt = now3
	prCap.lastSampleAt = now3
	prCap.nowFn = func() time.Time { return now3 }
	now3 = now3.Add(time.Second)
	prCap.Update(2, 10_000_000_000_000, "P2P (128 peers) + WebSeed (long mode description to exceed 110 cols)")
	if !strings.Contains(clearBuf.String(), "ETA >99h") {
		t.Fatalf("expected ETA >99h cap for extreme remaining duration, got:\n%s", clearBuf.String())
	}
	wantClearLen := prCap.lastLineLen
	if wantClearLen <= 110 {
		t.Fatalf("expected tracked lastLineLen > 110 for long line, got %d", wantClearLen)
	}
	clearBuf.Reset()
	prCap.Finish(true)
	wantClear := "\r" + strings.Repeat(" ", wantClearLen) + "\r"
	if clearBuf.String() != wantClear {
		t.Fatalf("Finish(true) cleared %d spaces, want %d", len(clearBuf.String())-2, wantClearLen)
	}
}

func TestHandleFilteredPullSeedZeroMatchedPrintsClearNote(t *testing.T) {
	entry := &catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:     "org/multi-quant-gguf",
			RepoType:   "model",
			InfoHashV2: strings.Repeat("a", 64),
			Files: []manifest.FileEntry{
				{Path: "model-Q4.gguf", SizeBytes: 1_000_000_000},
				{Path: "model-Q8.gguf", SizeBytes: 2_000_000_000},
			},
		},
	}
	var warn bytes.Buffer
	handleFilteredPullSeed(context.Background(), t.TempDir(), "https://openface.co", entry, t.TempDir(), []string{"nonexistent.gguf"}, true, false, &warn)
	msg := warn.String()
	if !strings.Contains(msg, "--seed skipped") || !strings.Contains(msg, "0/2") {
		t.Fatalf("expected clear stderr explanation when 0 files matched filtered --seed, got %q", msg)
	}
}

func TestRegisterPartialPulledRepoMergesQuantsAndAutoPromotesToFull(t *testing.T) {
	dir := t.TempDir()
	f1 := filepath.Join(dir, "model-IQ3_XXS.gguf")
	f2 := filepath.Join(dir, "model-Q4_K_M.gguf")
	_ = os.WriteFile(f1, []byte("quant-iq3-bytes-1"), 0o644)
	_ = os.WriteFile(f2, []byte("quant-q4-bytes-22"), 0o644)
	packed, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{Name: "org--merge-quants@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	_ = os.MkdirAll(seedTorrentsDir(home), 0o755)
	_ = os.WriteFile(filepath.Join(seedTorrentsDir(home), packed.InfoHashV2+".torrent"), packed.TorrentBytes, 0o644)

	entry := &catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:         "org/merge-quants",
			RepoType:       "model",
			Revision:       "rev1",
			InfoHashV1:     packed.InfoHashV1,
			InfoHashV2:     packed.InfoHashV2,
			TotalSizeBytes: packed.TotalBytes,
			PieceLength:    packed.PieceLength,
			Files: []manifest.FileEntry{
				{Path: "model-IQ3_XXS.gguf", SizeBytes: 17},
				{Path: "model-Q4_K_M.gguf", SizeBytes: 17},
			},
		},
	}

	// 1. Register first quant only -> Partial: true with 1 file in FileMap.
	if err := registerPartialPulledRepoForSeeding(context.Background(), home, "https://openface.co", entry, dir, []string{"model-IQ3_XXS.gguf"}, nil); err != nil {
		t.Fatalf("first partial register failed: %v", err)
	}
	reg := loadSeedRegistry(home)
	if len(reg) != 1 || !reg[0].Partial || len(reg[0].FileMap) != 1 || reg[0].FileMap["model-IQ3_XXS.gguf"] == "" {
		t.Fatalf("unexpected registry after first quant: %+v", reg)
	}

	// 2. Register second quant on the SAME repo -> merges FileMap and auto-promotes Partial: false!
	if err := registerPartialPulledRepoForSeeding(context.Background(), home, "https://openface.co", entry, dir, []string{"model-Q4_K_M.gguf"}, nil); err != nil {
		t.Fatalf("second partial register failed: %v", err)
	}
	reg = loadSeedRegistry(home)
	if len(reg) != 1 || reg[0].Partial || len(reg[0].FileMap) != 2 || reg[0].FileMap["model-IQ3_XXS.gguf"] == "" || reg[0].FileMap["model-Q4_K_M.gguf"] == "" {
		t.Fatalf("expected merged full archive after second quant, got: %+v", reg)
	}

	// 3. First-time P2P pull into nested <downloadDir>/<tName>/ before .torrent is cached MUST resolve!
	p2pParent := t.TempDir()
	nestedDir := filepath.Join(p2pParent, "org--merge-quants@rev1")
	_ = os.MkdirAll(nestedDir, 0o755)
	_ = os.WriteFile(filepath.Join(nestedDir, "model-IQ3_XXS.gguf"), []byte("quant-iq3-bytes-1"), 0o644)
	freshHome := t.TempDir()
	tsrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/torrents/"+packed.InfoHashV2+".torrent" {
			_, _ = w.Write(packed.TorrentBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer tsrv.Close()
	if err := registerPartialPulledRepoForSeeding(context.Background(), freshHome, tsrv.URL, entry, p2pParent, []string{"model-IQ3_XXS.gguf"}, nil); err != nil {
		t.Fatalf("first-time nested P2P partial register failed: %v", err)
	}
	freshReg := loadSeedRegistry(freshHome)
	if len(freshReg) != 1 || !freshReg[0].Partial || !strings.Contains(freshReg[0].FileMap["model-IQ3_XXS.gguf"], "org--merge-quants@rev1") {
		t.Fatalf("expected nested P2P file resolution in freshHome, got: %+v", freshReg)
	}
}

func TestHandleFilteredPullSeedCoveredSliceRegistersPartial(t *testing.T) {
	// Build a valid torrent with 2 files totaling > 4 GB? Wait: we only need registerPartialPulledRepoForSeeding
	// to succeed; test the slice registration path directly with synthetic 2-slice manifest!
	dir := t.TempDir()
	f1 := filepath.Join(dir, "part1.bin")
	f2 := filepath.Join(dir, "part2.bin")
	_ = os.WriteFile(f1, []byte("slice-one-bytes"), 0o644)
	_ = os.WriteFile(f2, []byte("slice-two-bytes"), 0o644)
	packed, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{Name: "org--sliced@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	_ = os.MkdirAll(seedTorrentsDir(home), 0o755)
	_ = os.WriteFile(filepath.Join(seedTorrentsDir(home), packed.InfoHashV2+".torrent"), packed.TorrentBytes, 0o644)

	entry := &catalog.Entry{
		HasTorrentBlob: true,
		Manifest: manifest.Manifest{
			RepoID:         "org/sliced",
			RepoType:       "model",
			Revision:       "rev1",
			InfoHashV1:     packed.InfoHashV1,
			InfoHashV2:     packed.InfoHashV2,
			TotalSizeBytes: packed.TotalBytes,
			PieceLength:    packed.PieceLength,
			Files: []manifest.FileEntry{
				{Path: "part1.bin", SizeBytes: 15},
				{Path: "part2.bin", SizeBytes: 15},
			},
		},
	}
	if err := registerPartialPulledRepoForSeeding(context.Background(), home, "https://openface.co", entry, dir, []string{"part1.bin"}, []string{"s00"}); err != nil {
		t.Fatalf("registerPartialPulledRepoForSeeding failed: %v", err)
	}
	reg := loadSeedRegistry(home)
	if len(reg) != 1 || !reg[0].Partial || len(reg[0].CoveredSlices) != 1 || reg[0].CoveredSlices[0] != "s00" || reg[0].FileMap["part1.bin"] == "" {
		t.Fatalf("unexpected partial registry entry: %+v", reg)
	}
}

func TestUntrustedWitnessErrorPrintsSigningKey(t *testing.T) {
	t.Setenv("OPENFACE_TRUSTED_WITNESSES", "")
	roguePub, roguePriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	rogueHex := hex.EncodeToString(roguePub)
	m := manifest.Manifest{
		SchemaVersion: manifest.SchemaVersion,
		RepoID:        "custom/model",
		RepoType:      "model",
		Revision:      "abc123",
		InfoHashV2:    strings.Repeat("a", 64),
		Files:         []manifest.FileEntry{{Path: "model.safetensors", SizeBytes: 10, SHA256: strings.Repeat("1", 64)}},
		CreatedAt:     time.Now().UTC().Truncate(time.Second),
	}
	if err := m.Sign("community-witness", roguePriv); err != nil {
		t.Fatal(err)
	}
	err = verifyEntryWitness(&catalog.Entry{Manifest: m, HasTorrentBlob: true}, "model", "custom/model", "", "https://openface.co", "", false, nil)
	if err == nil {
		t.Fatal("expected untrusted witness error")
	}
	if !strings.Contains(err.Error(), rogueHex) || !strings.Contains(err.Error(), "--trusted-witnesses "+rogueHex) {
		t.Fatalf("expected error to include signing key %s and --trusted-witnesses pin command, got:\n%v", rogueHex, err)
	}
}

func TestUpdateWritabilityPrecheckSuggestions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("chmod read-only dir semantics differ on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("running as root bypasses read-only dir check")
	}

	// 1. Standard read-only bin dir -> suggests sudo openface update.
	roDir := filepath.Join(t.TempDir(), "bin")
	_ = os.MkdirAll(roDir, 0o755)
	exe1 := filepath.Join(roDir, "openface")
	_ = os.WriteFile(exe1, []byte("bin"), 0o755)
	_ = os.Chmod(roDir, 0o555)
	t.Cleanup(func() { _ = os.Chmod(roDir, 0o755) })
	err := checkUpdateTargetWritable(exe1)
	if err == nil || !strings.Contains(err.Error(), "sudo openface update") {
		t.Fatalf("expected sudo openface update hint, got %v", err)
	}

	// 2. Read-only Python site-packages/openface_ai/bin -> suggests pip install -U openface-ai.
	pyDir := filepath.Join(t.TempDir(), "site-packages", "openface_ai", "bin")
	_ = os.MkdirAll(pyDir, 0o755)
	exe2 := filepath.Join(pyDir, "openface")
	_ = os.WriteFile(exe2, []byte("bin"), 0o755)
	_ = os.Chmod(pyDir, 0o555)
	t.Cleanup(func() { _ = os.Chmod(pyDir, 0o755) })
	err2 := checkUpdateTargetWritable(exe2)
	if err2 == nil || !strings.Contains(err2.Error(), "pip install -U openface-ai") {
		t.Fatalf("expected pip install -U openface-ai hint, got %v", err2)
	}
}

func TestCatalogOnlyRepoMissReturnsExitCode44(t *testing.T) {
	// End-to-end test through cmdPull with mocked HTTP transport:
	// 1. Missing repo (HTTP 404) with --catalog-only -> typed exitCodeError with code 44.
	// 2. Indexed repo with missing optional --file chat_template.jinja -> normal error (exit code 1, NOT 44!).
	pub, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)
	rev := strings.Repeat("a", 40)
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/indexed",
		RepoType:       "model",
		Revision:       rev,
		TotalSizeBytes: 128,
		InfoHashV2:     strings.Repeat("1", 64),
		Files: []manifest.FileEntry{
			{Path: "config.json", SizeBytes: 128, SHA256: strings.Repeat("2", 64)},
		},
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	if err := m.Sign("test-witness", priv); err != nil {
		t.Fatal(err)
	}
	entryJSON, _ := json.Marshal(catalog.Entry{HasTorrentBlob: true, Manifest: m})

	origTransport := http.DefaultTransport
	http.DefaultTransport = handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/model/org/indexed" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(entryJSON)
			return
		}
		http.NotFound(w, r)
	})
	t.Cleanup(func() { http.DefaultTransport = origTransport })

	// 1. Unindexed repo -> exit code 44!
	errMiss := cmdPull([]string{"--catalog-only", "--no-dht", "--api", "https://catalog.test", "--trusted-witnesses", pubHex, "org/not-in-catalog"})
	if errMiss == nil {
		t.Fatal("expected error for missing catalog repo")
	}
	if !errors.Is(errMiss, errCatalogNotFound) {
		t.Fatalf("expected errCatalogNotFound, got %v", errMiss)
	}
	var ec *exitCodeError
	if !errors.As(errMiss, &ec) || ec.code != 44 {
		t.Fatalf("expected exitCodeError with code 44, got err=%v ec=%+v", errMiss, ec)
	}

	// 2. Indexed repo, valid --rev alias, missing optional --file -> exit code 1 (NOT 44)!
	errFileMiss := cmdPull([]string{
		"--catalog-only", "--no-dht", "--http",
		"--api", "https://catalog.test",
		"--trusted-witnesses", pubHex,
		"--rev", rev,
		"--file", "chat_template.jinja",
		"org/indexed",
	})
	if errFileMiss == nil {
		t.Fatal("expected error for missing optional file")
	}
	var ecFile *exitCodeError
	if errors.As(errFileMiss, &ecFile) {
		t.Fatalf("missing optional file must NOT return exit code %d, got err=%v", ecFile.code, errFileMiss)
	}
	if !strings.Contains(errFileMiss.Error(), "not found") {
		t.Fatalf("expected missing file error message, got %v", errFileMiss)
	}
}

func TestPullHFCacheEmitsRevisionMarker(t *testing.T) {
	pub, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)
	rev := strings.Repeat("e", 40)
	payload := []byte(`{"model_type":"qwen3","ok":true}`)
	sum := sha256.Sum256(payload)
	sumHex := hex.EncodeToString(sum[:])

	var srvURL string
	var entryJSON []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/model/org/hfcache-demo":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(entryJSON)
		case "/files/config.json":
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.Header().Set("Accept-Ranges", "bytes")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/hfcache-demo",
		RepoType:       "model",
		Revision:       rev,
		TotalSizeBytes: int64(len(payload)),
		InfoHashV2:     strings.Repeat("3", 64),
		WebSeeds:       []string{srvURL + "/files"},
		Files: []manifest.FileEntry{
			{Path: "config.json", SizeBytes: int64(len(payload)), SHA256: sumHex},
		},
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}
	if err := m.Sign("test-witness", priv); err != nil {
		t.Fatal(err)
	}
	entryJSON, _ = json.Marshal(catalog.Entry{HasTorrentBlob: true, Manifest: m})

	hubDir := t.TempDir()
	origStdout := os.Stdout
	rPipe, wPipe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = wPipe
	pullErr := cmdPull([]string{
		"--catalog-only", "--hf-cache", "--no-clobber-ref", "--no-dht", "--http", "--no-seed",
		"--api=" + srvURL,
		"--out=" + hubDir,
		"--trusted-witnesses=" + pubHex,
		"--repo=org/hfcache-demo",
	})
	_ = wPipe.Close()
	os.Stdout = origStdout
	outBytes, _ := io.ReadAll(rPipe)
	_ = rPipe.Close()

	if pullErr != nil {
		t.Fatalf("cmdPull --hf-cache failed: %v\nstdout:\n%s", pullErr, string(outBytes))
	}
	wantLine := "[openface] hf-cache-revision: " + rev
	if !strings.Contains(string(outBytes), wantLine) {
		t.Fatalf("expected stdout to include %q, got:\n%s", wantLine, string(outBytes))
	}
	snapFile := filepath.Join(hubDir, "models--org--hfcache-demo", "snapshots", rev, "config.json")
	got, err := os.ReadFile(snapFile)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("expected committed HF cache file at %s, err=%v", snapFile, err)
	}
}

func TestDoctorChecksAndCompletionScripts(t *testing.T) {
	// 1. Offline doctor check succeeds and covers all 12 sections (including proxy, hf_mirrors, trackers, dht, disk_space, and nat_reachability).
	rep := runDoctorChecks(context.Background(), doctorOptions{
		APIURL:           "https://openface.co",
		SeedHome:         t.TempDir(),
		HFCacheDir:       t.TempDir(),
		Offline:          true,
		LinkProbeBaseDir: t.TempDir(),
	})
	if !rep.Passed {
		t.Fatalf("expected offline doctor check to pass, got:\n%s", renderDoctorReport(rep))
	}
	if len(rep.Checks) != 12 {
		t.Fatalf("expected 12 doctor checks, got %d", len(rep.Checks))
	}

	// 2. Online doctor check with mocked HTTP 200 gateway & NAT reachability probes!
	mockClient := &http.Client{
		Transport: handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"status":"ok"}`)
		}),
	}
	repOnline := runDoctorChecks(context.Background(), doctorOptions{
		APIURL:           "https://openface.co",
		SeedHome:         t.TempDir(),
		HFCacheDir:       t.TempDir(),
		HTTPClient:       mockClient,
		LinkProbeBaseDir: t.TempDir(),
		NATProbeFn: func(_ context.Context, port int, upnpEnabled bool) p2p.NATStatus {
			return p2p.NATStatus{
				ListenPort:        port,
				UPnPEnabled:       upnpEnabled,
				UPnPMapped:        true,
				ExternalReachable: p2p.NATReachableOpen,
				ExternalIP:        "203.0.113.10",
			}
		},
	})
	if !repOnline.Passed || repOnline.Checks[0].Status != "ok" {
		t.Fatalf("expected online mock doctor check to pass, got:\n%s", renderDoctorReport(repOnline))
	}
	if !strings.Contains(renderDoctorReport(repOnline), "Open (UPnP)") {
		t.Fatalf("expected Open (UPnP) in online doctor report, got:\n%s", renderDoctorReport(repOnline))
	}

	// Firewalled NAT probe reports actionable forward TCP/UDP port hint.
	fwCheck := doctorCheckNATReachability(context.Background(), doctorOptions{
		SeedHome: t.TempDir(),
		NATProbeFn: func(_ context.Context, port int, upnpEnabled bool) p2p.NATStatus {
			return p2p.NATStatus{
				ListenPort:        port,
				UPnPEnabled:       upnpEnabled,
				ExternalReachable: p2p.NATReachableFirewalled,
				Detail:            "double NAT",
			}
		},
	})
	if fwCheck.Status != "warn" || !strings.Contains(fwCheck.Summary, "Firewalled/NAT — forward TCP/UDP") {
		t.Fatalf("unexpected firewalled NAT check: %+v", fwCheck)
	}

	repBadKey := runDoctorChecks(context.Background(), doctorOptions{
		APIURL:           "https://openface.co",
		SeedHome:         t.TempDir(),
		HFCacheDir:       t.TempDir(),
		TrustedWitnesses: "not-a-valid-hex-key",
		Offline:          true,
		LinkProbeBaseDir: t.TempDir(),
	})
	if repBadKey.Passed {
		t.Fatal("expected doctor to fail on invalid --trusted-witnesses key")
	}

	// 3. Seeder controls: schedule parsing, rate-limit switching, and additive seedConfig round-trip.
	sched, err := seeder.ParseBandwidthSchedule("23:00-07:00=unlimited,07:00-23:00=up:5MB/down:10MB")
	if err != nil {
		t.Fatalf("ParseBandwidthSchedule failed: %v", err)
	}
	type capRec struct{ up, down int64 }
	var rec capRec
	stubLim := rateLimitFunc(func(u, d int64) { rec = capRec{u, d} })
	cfg := seedConfig{MaxUploadBytesPerS: 1_000_000, MaxDownloadBytesPerS: 2_000_000}
	uDay, dDay, ruleDay := applySeedBandwidthSchedule(stubLim, cfg, sched, time.Date(2026, 12, 14, 14, 0, 0, 0, time.UTC))
	if uDay != 5_000_000 || dDay != 10_000_000 || rec.up != 5_000_000 || rec.down != 10_000_000 || ruleDay == "" {
		t.Fatalf("unexpected daytime schedule limits: up=%d down=%d rule=%q rec=%+v", uDay, dDay, ruleDay, rec)
	}
	uNight, dNight, _ := applySeedBandwidthSchedule(stubLim, cfg, sched, time.Date(2026, 12, 14, 2, 0, 0, 0, time.UTC))
	if uNight != 0 || dNight != 0 || rec.up != 0 || rec.down != 0 {
		t.Fatalf("unexpected quiet-hours unlimited limits: up=%d down=%d rec=%+v", uNight, dNight, rec)
	}
	if err := cmdSeedOn([]string{"--home", t.TempDir(), "--schedule", "invalid-spec"}); err == nil {
		t.Fatal("expected invalid --schedule in seed on to fail")
	}

	// 4. Completion scripts for bash, zsh, fish, powershell cover key commands & flags.
	for _, sh := range []string{"bash", "zsh", "fish", "powershell"} {
		script, err := generateCompletionScript(sh)
		if err != nil {
			t.Fatalf("generateCompletionScript(%q) failed: %v", sh, err)
		}
		for _, tok := range []string{"doctor", "completion", "publish", "dht-backfill", "upgrade", "mode", "run", "list", "rm", "archive", "sync", "lmstudio", "comfyui", "ipns", "catalog-torrent", "git-mirror", "dns-txt", "ipns-bundle", "bluesky"} {
			if !strings.Contains(script, tok) {
				t.Fatalf("completion(%s) missing token %q", sh, tok)
			}
		}
		if sh == "zsh" && !strings.Contains(script, `if [ "$funcstack[1]" = "_openface" ]; then _openface "$@"; else compdef _openface openface; fi`) {
			t.Fatalf("zsh completion missing guarded compdef at EOF:\n%s", script)
		}
		if sh == "bash" && !strings.Contains(script, `compgen -W "1.2 1.1 1.0"`) {
			t.Fatalf("bash completion must offer every --packing-version (1.2 1.1 1.0):\n%s", script)
		}
	}
	if _, err := generateCompletionScript("csh"); err == nil {
		t.Fatal("expected unsupported shell csh to return error")
	}
}

type rateLimitFunc func(up, down int64)

func (f rateLimitFunc) SetRateLimits(up, down int64) { f(up, down) }

func TestArgsHaveHelpFlag(t *testing.T) {
	if !argsHaveHelpFlag([]string{"--help"}) || !argsHaveHelpFlag([]string{"Qwen/Qwen3", "-h"}) || !argsHaveHelpFlag([]string{"-help"}) {
		t.Fatal("expected -h/--help/-help to be detected")
	}
	if argsHaveHelpFlag([]string{"Qwen/Qwen3", "--p2p"}) {
		t.Fatal("did not expect normal flags to match help")
	}
	if argsHaveHelpFlag([]string{"--", "--help"}) {
		t.Fatal("did not expect --help after -- separator to match help")
	}
}
