// Package p2p wraps github.com/anacrolix/torrent to provide native pure-Go BitTorrent,
// Mainline DHT, PEX, BEP-19 WebSeed, and exact per-file selective downloading for OpenFace.
package p2p

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/anacrolix/torrent"
	"github.com/anacrolix/torrent/metainfo"
	"github.com/anacrolix/torrent/storage"
	"golang.org/x/time/rate"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

// Config configures the embedded OpenFace BitTorrent P2P swarm client.
type Config struct {
	DataDir              string
	ListenPort           int           // 0 = ephemeral port
	Seed                 bool          // Continue seeding pieces back to the swarm
	DisableDHT           bool
	MaxUploadBytesPerSec int64         // 0 = unlimited; caps peer upload bandwidth when > 0
	LatencyPadMin        time.Duration // Optional minimum outbound P2P/DHT RTT padding (0 = disabled)
	LatencyPadMax        time.Duration // Optional maximum outbound P2P/DHT RTT padding (0 = disabled)
}

// SwarmStats reports live telemetry from the embedded P2P engine.
type SwarmStats struct {
	ActiveTorrents int   `json:"active_torrents"`
	ConnectedPeers int   `json:"connected_peers"`
	BytesRead      int64 `json:"bytes_read"`
	BytesWritten   int64 `json:"bytes_written"`
}

// TorrentProgress captures live download/verification/seeding progress for a single torrent.
type TorrentProgress struct {
	InfoHash       string
	Name           string
	BytesCompleted int64
	TargetBytes    int64
	TotalBytes     int64
	ActivePeers    int
	Seeding        bool
}

// Engine manages native BitTorrent/DHT/WebSeed swarms inside OpenFace binaries.
type Engine struct {
	client    *torrent.Client
	dataDir   string
	extraLnrs []io.Closer
}

// NewEngine starts a pure-Go BitTorrent + Mainline DHT + WebSeed engine.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join(os.TempDir(), "openface-p2p")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}

	tc := torrent.NewDefaultClientConfig()
	tc.DataDir = cfg.DataDir
	tc.DefaultStorage = storage.NewFile(cfg.DataDir)
	tc.Seed = cfg.Seed
	tc.NoDHT = cfg.DisableDHT
	tc.ListenPort = cfg.ListenPort
	tc.HTTPUserAgent = "openface-p2p/1.0 (+https://openface.co)"

	// Tune BEP-19 WebSeed HTTP transport for high-throughput parallel range downloads:
	// Use dedicated parallel HTTP/1.1 TCP streams (empty TLSNextProto avoids HTTP/2
	// single-connection window throttling on high-RTT links), large per-host pools,
	// and DisableCompression so binary weight shards stream directly without gzip overhead.
	tc.WebTransport = &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(authority string, c *tls.Conn) http.RoundTripper),
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		MaxConnsPerHost:       32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ReadBufferSize:        256 * 1024,
		WriteBufferSize:       64 * 1024,
		DisableCompression:    true,
	}

	hashers := runtime.NumCPU()
	if hashers < 4 {
		hashers = 4
	}
	if hashers > 8 {
		hashers = 8
	}
	tc.PieceHashersPerTorrent = hashers
	tc.EstablishedConnsPerTorrent = 80
	tc.HalfOpenConnsPerTorrent = 40
	if cfg.MaxUploadBytesPerSec > 0 {
		burst := int(cfg.MaxUploadBytesPerSec)
		if burst < 256*1024 {
			burst = 256 * 1024
		}
		tc.UploadRateLimiter = rate.NewLimiter(rate.Limit(cfg.MaxUploadBytesPerSec), burst)
	}

	padEnabled := cfg.LatencyPadMax > 0 || cfg.LatencyPadMin > 0
	padMin, padMax := cfg.LatencyPadMin, cfg.LatencyPadMax
	if padMax < padMin {
		padMax = padMin
	}
	if padEnabled {
		// Pad all UDP/uTP peer connections, Mainline DHT queries/replies, and UDP trackers.
		wrapPacket := func(network, addr string) (net.PacketConn, error) {
			pc, err := net.ListenPacket(network, addr)
			if err != nil {
				return nil, err
			}
			return newDelayPacketConn(pc, padMin, padMax), nil
		}
		tc.ListenPacket = wrapPacket
		tc.TrackerListenPacket = wrapPacket
		// Replace default unwrapped TCP sockets with latency-padded TCP dialer + listener below.
		tc.DisableTCP = true
	}

	cl, err := torrent.NewClient(tc)
	if err != nil {
		return nil, fmt.Errorf("p2p: start client: %w", err)
	}

	eng := &Engine{client: cl, dataDir: cfg.DataDir}
	if padEnabled {
		// Outgoing latency-padded TCP dialers (IPv4 + IPv6).
		cl.AddDialer(&delayTCPDialer{network: "tcp4", dialer: net.Dialer{Timeout: 15 * time.Second}, minD: padMin, maxD: padMax})
		cl.AddDialer(&delayTCPDialer{network: "tcp6", dialer: net.Dialer{Timeout: 15 * time.Second}, minD: padMin, maxD: padMax})
		// Incoming latency-padded TCP listener (falls back cleanly to ephemeral if ListenPort is busy).
		listenAddr := fmt.Sprintf(":%d", cfg.ListenPort)
		ln, lErr := net.Listen("tcp", listenAddr)
		if lErr != nil && cfg.ListenPort != 0 {
			ln, lErr = net.Listen("tcp", ":0")
		}
		if lErr == nil {
			dln := &delayTCPListener{Listener: ln, minD: padMin, maxD: padMax}
			eng.extraLnrs = append(eng.extraLnrs, dln)
			cl.AddListener(dln)
		}
	}
	return eng, nil
}

// Close gracefully shuts down the embedded BitTorrent client.
func (e *Engine) Close() {
	if e == nil {
		return
	}
	for _, l := range e.extraLnrs {
		_ = l.Close()
	}
	if e.client != nil {
		e.client.Close()
	}
}

// TorrentName parses a raw .torrent blob and returns its validated single-segment root directory name.
func TorrentName(raw []byte) (string, error) {
	mi, err := metainfo.Load(bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("p2p: load metainfo: %w", err)
	}
	info, err := mi.UnmarshalInfo()
	if err != nil {
		return "", fmt.Errorf("p2p: unmarshal info: %w", err)
	}
	name := strings.TrimSpace(info.Name)
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return "", fmt.Errorf("p2p: unsafe torrent root name %q", info.Name)
	}
	return name, nil
}

// defaultTrackerTiers returns each DefaultTracker in its own BEP-12 tier so
// anacrolix/torrent announces to udp://tracker.openface.co:6969/announce and all
// backup public UDP trackers in parallel without mutating the torrent infohash.
func defaultTrackerTiers() [][]string {
	tiers := make([][]string, 0, len(torrentpack.DefaultTrackers))
	for _, tr := range torrentpack.DefaultTrackers {
		if strings.TrimSpace(tr) != "" {
			tiers = append(tiers, []string{tr})
		}
	}
	return tiers
}

// AddTorrentBytes loads a canonical .torrent blob immediately (zero magnet metadata delay)
// and injects OpenFace's default tracker roster at runtime (preserving infohash identity).
func (e *Engine) AddTorrentBytes(raw []byte) (*torrent.Torrent, error) {
	mi, err := metainfo.Load(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("p2p: load metainfo: %w", err)
	}
	t, err := e.client.AddTorrent(mi)
	if err != nil {
		return nil, err
	}
	t.AddTrackers(defaultTrackerTiers())
	return t, nil
}

// AddMagnet joins a swarm by hybrid Magnet URI (with embedded trackers and BEP-19 WebSeeds)
// and merges OpenFace's default tracker roster at runtime.
func (e *Engine) AddMagnet(magnetURI string) (*torrent.Torrent, error) {
	t, err := e.client.AddMagnet(magnetURI)
	if err != nil {
		return nil, err
	}
	t.AddTrackers(defaultTrackerTiers())
	return t, nil
}

// SeedArchive adds an OpenFace archive (preferring raw .torrent bytes over magnet) and starts
// downloading/seeding it continuously via Mainline DHT + PEX + BEP-19 WebSeeds.
func (e *Engine) SeedArchive(torrentBytes []byte, magnetURI string) (*torrent.Torrent, error) {
	return e.SeedArchiveSlice(torrentBytes, magnetURI, nil)
}

// SeedArchiveSlice adds an OpenFace archive and selectively downloads/seeds ONLY the files
// listed in allowedPaths (normalized repo-relative paths) using per-file piece priorities
// (PiecePriorityNone on non-assigned files). Because canonical OpenFace .torrent files are
// BEP-47/BEP-52 piece-aligned, partial slice seeding wastes zero boundary bytes.
// When allowedPaths is empty, all files are downloaded and seeded (v0.1 full-archive mode).
func (e *Engine) SeedArchiveSlice(torrentBytes []byte, magnetURI string, allowedPaths map[string]bool) (*torrent.Torrent, error) {
	var t *torrent.Torrent
	var err error
	if len(torrentBytes) > 0 {
		t, err = e.AddTorrentBytes(torrentBytes)
	} else {
		t, err = e.AddMagnet(magnetURI)
	}
	if err != nil {
		return nil, err
	}
	// Copy allowedPaths so caller mutations never race with the info-ready goroutine.
	var allowCopy map[string]bool
	if len(allowedPaths) > 0 {
		allowCopy = make(map[string]bool, len(allowedPaths))
		for k, v := range allowedPaths {
			if v {
				allowCopy[strings.TrimPrefix(filepath.ToSlash(k), "/")] = true
			}
		}
	}
	go func() {
		<-t.GotInfo()
		if len(allowCopy) == 0 {
			t.DownloadAll()
			return
		}
		applySlicePriorities(t, allowCopy)
	}()
	return t, nil
}

// SeedExistingLocal loads a canonical .torrent blob backed by pre-existing local files
// (such as a zero-copy symlinked Hugging Face cache tree under DataDir/<torrentName>/)
// and verifies the local pieces in-place for immediate seeding without downloading or
// overwriting any upstream cache files.
func (e *Engine) SeedExistingLocal(torrentBytes []byte) (*torrent.Torrent, error) {
	mi, err := metainfo.Load(bytes.NewReader(torrentBytes))
	if err != nil {
		return nil, fmt.Errorf("p2p: load metainfo: %w", err)
	}
	spec, err := torrent.TorrentSpecFromMetaInfoErr(mi)
	if err != nil {
		return nil, fmt.Errorf("p2p: build torrent spec: %w", err)
	}
	// Use a dedicated read-preserving storage backend that safely follows our staged
	// zero-copy symlinks into ~/.cache/huggingface/hub/blobs without touching permissions,
	// mmap, or files inside the original HF cache directory.
	spec.Storage = storage.NewFileOpts(storage.NewFileClientOpts{
		ClientBaseDir:                 e.dataDir,
		DisableMmap:                   true,
		KeepFileModes:                 true,
		FollowSymlinksOutOfTorrentDir: true,
	})
	t, _, err := e.client.AddTorrentSpec(spec)
	if err != nil {
		return nil, err
	}
	t.AddTrackers(defaultTrackerTiers())
	<-t.GotInfo()
	// Ensure zero files are queued for download (pure verification & seeding).
	for _, f := range t.Files() {
		f.SetPriority(torrent.PiecePriorityNone)
	}
	t.VerifyData()
	return t, nil
}

// DropArchive stops seeding/downloading an active torrent cleanly and releases its handles.
// Matches by v1/v2 infohash or canonical torrent root name, returning the torrent root name if dropped.
func (e *Engine) DropArchive(infoHashV2, infoHashV1, torrentName string) (string, bool) {
	if e == nil || e.client == nil {
		return "", false
	}
	wantV2 := strings.ToLower(strings.TrimSpace(infoHashV2))
	wantV1 := strings.ToLower(strings.TrimSpace(infoHashV1))
	wantName := strings.TrimSpace(torrentName)
	for _, t := range e.client.Torrents() {
		ih := strings.ToLower(t.InfoHash().HexString())
		name := t.Name()
		matched := (wantV1 != "" && ih == wantV1) ||
			(wantV2 != "" && len(ih) == 40 && strings.HasPrefix(wantV2, ih)) ||
			(wantName != "" && name == wantName)
		if matched {
			t.Drop()
			return name, true
		}
	}
	return "", false
}

// applySlicePriorities enables Normal priority on assigned slice files and None on all others
// (including BEP-47 .pad alignment files).
func applySlicePriorities(t *torrent.Torrent, allowed map[string]bool) int {
	selected := 0
	rootPrefix := strings.Trim(filepath.ToSlash(t.Name()), "/")
	for _, f := range t.Files() {
		dp := normalizeTorrentRelPath(rootPrefix, f.DisplayPath())
		if isPadPath(dp) || !allowed[dp] {
			f.SetPriority(torrent.PiecePriorityNone)
			continue
		}
		f.SetPriority(torrent.PiecePriorityNormal)
		f.Download()
		selected++
	}
	return selected
}

func normalizeTorrentRelPath(rootName, displayPath string) string {
	dp := strings.TrimPrefix(filepath.ToSlash(displayPath), "/")
	if rootName != "" && strings.HasPrefix(dp, rootName+"/") {
		dp = strings.TrimPrefix(dp, rootName+"/")
	}
	return dp
}

func isPadPath(rel string) bool {
	return rel == ".pad" || strings.HasPrefix(rel, ".pad/") || strings.Contains(rel, "/.pad/")
}

// FetchFile implements hfproxy.P2PFileFetcher: selectively downloads ONLY relPath from a
// multi-file OpenFace torrent (leveraging BEP-52 piece padding for exact zero-waste alignment)
// and writes the verified bytes atomically to destPath.
func (e *Engine) FetchFile(ctx context.Context, entry *catalog.Entry, relPath, destPath string) error {
	return e.FetchFileWithTorrent(ctx, entry, nil, relPath, destPath)
}

// FetchFileWithTorrent selectively downloads ONLY relPath, preferring raw .torrent bytes
// (zero magnet metadata latency) when available and falling back to MagnetURI.
func (e *Engine) FetchFileWithTorrent(ctx context.Context, entry *catalog.Entry, torrentBytes []byte, relPath, destPath string) error {
	if entry == nil || (len(torrentBytes) == 0 && entry.Manifest.MagnetURI == "") {
		return fmt.Errorf("p2p: missing torrent blob and magnet URI")
	}

	var t *torrent.Torrent
	var err error
	if len(torrentBytes) > 0 {
		t, err = e.AddTorrentBytes(torrentBytes)
	} else {
		t, err = e.AddMagnet(entry.Manifest.MagnetURI)
	}
	if err != nil {
		return err
	}

	// Bound metadata lookup so firewalled networks fall back to 16x parallel HTTP WebSeed quickly.
	metaCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	select {
	case <-t.GotInfo():
	case <-metaCtx.Done():
		return fmt.Errorf("p2p: metadata lookup timed out (falling back to parallel WebSeed)")
	}

	normTarget := strings.TrimPrefix(filepath.ToSlash(relPath), "/")
	rootPrefix := strings.Trim(filepath.ToSlash(t.Name()), "/")
	var matched *torrent.File
	for _, f := range t.Files() {
		dp := normalizeTorrentRelPath(rootPrefix, f.DisplayPath())
		if dp == normTarget || strings.TrimPrefix(filepath.ToSlash(f.DisplayPath()), "/") == normTarget {
			matched = f
		} else {
			f.SetPriority(torrent.PiecePriorityNone)
		}
	}
	if matched == nil {
		return fmt.Errorf("p2p: file %q not found in torrent %s", relPath, t.Name())
	}

	matched.SetPriority(torrent.PiecePriorityNormal)
	matched.Download()

	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.%d.p2p.tmp", destPath, time.Now().UnixNano())
	defer func() { _ = os.Remove(tmpPath) }()

	reader := matched.NewReader()
	defer reader.Close()
	reader.SetReadahead(4 * 1024 * 1024)

	var expectedSHA string
	for _, fe := range entry.Manifest.Files {
		if strings.TrimPrefix(filepath.ToSlash(fe.Path), "/") == normTarget {
			expectedSHA = fe.SHA256
			break
		}
	}

	out, err := os.Create(tmpPath)
	if err != nil {
		return err
	}
	hasher := sha256.New()
	copyErrCh := make(chan error, 1)
	go func() {
		_, err := io.Copy(io.MultiWriter(out, hasher), reader)
		copyErrCh <- err
	}()

	select {
	case <-ctx.Done():
		_ = reader.Close()
		<-copyErrCh
		_ = out.Close()
		return ctx.Err()
	case err := <-copyErrCh:
		closeErr := out.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if expectedSHA != "" && !strings.EqualFold(hex.EncodeToString(hasher.Sum(nil)), expectedSHA) {
		return fmt.Errorf("p2p: SHA-256 verification failed for %s", relPath)
	}
	return os.Rename(tmpPath, destPath)
}

// DownloadRepo downloads an entire repository via P2P + WebSeed swarming with live progress callbacks.
func (e *Engine) DownloadRepo(ctx context.Context, torrentBytes []byte, magnetURI string, onProgress func(done, total int64, peers int)) (*torrent.Torrent, error) {
	var t *torrent.Torrent
	var err error
	if len(torrentBytes) > 0 {
		t, err = e.AddTorrentBytes(torrentBytes)
	} else {
		t, err = e.AddMagnet(magnetURI)
	}
	if err != nil {
		return nil, err
	}

	select {
	case <-t.GotInfo():
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	t.DownloadAll()
	total := t.Length()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		done := t.BytesCompleted()
		if onProgress != nil {
			onProgress(done, total, t.Stats().ActivePeers)
		}
		if done >= total {
			return t, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

// Stats aggregates live P2P swarm activity across all active torrents.
func (e *Engine) Stats() SwarmStats {
	var st SwarmStats
	if e == nil || e.client == nil {
		return st
	}
	torrents := e.client.Torrents()
	st.ActiveTorrents = len(torrents)
	for _, t := range torrents {
		ts := t.Stats()
		st.ConnectedPeers += ts.ActivePeers
		st.BytesRead += ts.BytesReadData.Int64()
		st.BytesWritten += ts.BytesWrittenData.Int64()
	}
	return st
}

// Progress returns live download, verification, and seeding progress per active torrent.
// For partial slice torrents, TargetBytes reflects only the assigned non-padding files.
func (e *Engine) Progress() []TorrentProgress {
	if e == nil || e.client == nil {
		return nil
	}
	torrents := e.client.Torrents()
	out := make([]TorrentProgress, 0, len(torrents))
	for _, t := range torrents {
		tp := TorrentProgress{
			InfoHash:    strings.ToLower(t.InfoHash().HexString()),
			Name:        t.Name(),
			ActivePeers: t.Stats().ActivePeers,
		}
		if t.Info() != nil {
			tp.TotalBytes = t.Length()
			rootPrefix := strings.Trim(filepath.ToSlash(t.Name()), "/")
			var done, target int64
			for _, f := range t.Files() {
				dp := normalizeTorrentRelPath(rootPrefix, f.DisplayPath())
				if isPadPath(dp) {
					continue
				}
				if f.Priority() == torrent.PiecePriorityNone {
					continue
				}
				done += f.BytesCompleted()
				target += f.Length()
			}
			if target == 0 && tp.TotalBytes > 0 {
				done = t.BytesCompleted()
				target = tp.TotalBytes
			}
			tp.BytesCompleted = done
			tp.TargetBytes = target
			tp.Seeding = target > 0 && done >= target
		}
		out = append(out, tp)
	}
	return out
}
