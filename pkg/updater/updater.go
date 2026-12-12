// Package updater provides privacy-respecting 24h release update checks and
// SHA-256 verified atomic binary upgrades from official GitHub Releases.
package updater

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultLatestAPIURL    = "https://api.github.com/repos/openface-ai/openface/releases/latest"
	DefaultDownloadBaseURL = "https://github.com/openface-ai/openface/releases/download"
	DefaultCheckInterval   = 24 * time.Hour
	maxSumsBytes           = 1 << 20
	maxBinaryBytes         = 128 << 20
)

// CheckResult describes the outcome of comparing the running binary against the latest release.
type CheckResult struct {
	CurrentVersion  string    `json:"current_version"`
	LatestVersion   string    `json:"latest_version"`
	UpdateAvailable bool      `json:"update_available"`
	ReleaseURL      string    `json:"release_url,omitempty"`
	CheckedAt       time.Time `json:"checked_at"`
	FromCache       bool      `json:"from_cache,omitempty"`
}

// Options configures update checking and self-update downloads.
type Options struct {
	CurrentVersion  string
	TargetVersion   string // Optional explicit tag (e.g. "v0.2.7"); empty = latest release
	CacheDir        string
	LatestAPIURL    string
	DownloadBaseURL string
	HTTPClient      *http.Client
	ForceCheck      bool
	GOOS            string
	GOARCH          string
}

type cachedCheck struct {
	LatestVersion string    `json:"latest_version"`
	ReleaseURL    string    `json:"release_url,omitempty"`
	CheckedAt     time.Time `json:"checked_at"`
}

func safeGitHubRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("updater: stopped after 10 redirects")
	}
	if !strings.EqualFold(req.URL.Scheme, "https") {
		return fmt.Errorf("updater: blocked non-HTTPS redirect to %s", req.URL.Scheme)
	}
	host := strings.ToLower(req.URL.Hostname())
	allowed := host == "github.com" || host == "api.github.com" ||
		strings.HasSuffix(host, ".github.com") || strings.HasSuffix(host, ".githubusercontent.com")
	if !allowed {
		return fmt.Errorf("updater: blocked redirect to untrusted host %q", host)
	}
	return nil
}

func defaultHTTPClient(timeout time.Duration, rawURL string) *http.Client {
	c := &http.Client{Timeout: timeout}
	if u, err := url.Parse(rawURL); err == nil {
		host := strings.ToLower(u.Hostname())
		if host == "github.com" || host == "api.github.com" {
			c.CheckRedirect = safeGitHubRedirect
		}
	}
	return c
}
// Disabled reports whether update checks are opted out via OPENFACE_NO_UPDATE_CHECK.
func Disabled() bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv("OPENFACE_NO_UPDATE_CHECK")))
	return v == "1" || v == "true" || v == "yes"
}

// NormalizeVersion strips a leading "v" and surrounding whitespace.
func NormalizeVersion(v string) string {
	return strings.TrimPrefix(strings.TrimSpace(v), "v")
}

// CompareSemver returns -1 if a < b, 0 if a == b, or +1 if a > b.
func CompareSemver(a, b string) int {
	pa := parseSemver(a)
	pb := parseSemver(b)
	for i := 0; i < 3; i++ {
		if pa[i] < pb[i] {
			return -1
		}
		if pa[i] > pb[i] {
			return 1
		}
	}
	return 0
}

func parseSemver(raw string) [3]int {
	s := NormalizeVersion(raw)
	if idx := strings.IndexAny(s, "-+"); idx >= 0 {
		s = s[:idx]
	}
	parts := strings.Split(s, ".")
	var out [3]int
	for i := 0; i < 3 && i < len(parts); i++ {
		n, _ := strconv.Atoi(parts[i])
		out[i] = n
	}
	return out
}

// IsSafeReleaseTag validates a tag like "v0.2.6" or "0.2.6-rc1" before interpolating into URLs.
func IsSafeReleaseTag(tag string) bool {
	s := strings.TrimSpace(tag)
	if len(s) == 0 || len(s) > 48 {
		return false
	}
	if strings.Contains(s, "..") || strings.ContainsAny(s, `/\?&# `) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '.' || c == '-' || c == '_'
		if !ok {
			return false
		}
	}
	return strings.Contains(NormalizeVersion(s), ".")
}

// CheckLatest checks whether a newer OpenFace release is available, using a 24h local cache
// unless ForceCheck is true.
func CheckLatest(ctx context.Context, opts Options) (CheckResult, error) {
	res := CheckResult{CurrentVersion: NormalizeVersion(opts.CurrentVersion)}
	cachePath := ""
	if opts.CacheDir != "" {
		cachePath = filepath.Join(opts.CacheDir, "update_check.json")
	}

	if !opts.ForceCheck && cachePath != "" {
		if raw, err := os.ReadFile(cachePath); err == nil {
			var cc cachedCheck
			if json.Unmarshal(raw, &cc) == nil && cc.LatestVersion != "" && time.Since(cc.CheckedAt) < DefaultCheckInterval {
				res.LatestVersion = NormalizeVersion(cc.LatestVersion)
				res.ReleaseURL = cc.ReleaseURL
				res.CheckedAt = cc.CheckedAt
				res.FromCache = true
				res.UpdateAvailable = CompareSemver(res.CurrentVersion, res.LatestVersion) < 0
				return res, nil
			}
		}
	}

	apiURL := opts.LatestAPIURL
	if apiURL == "" {
		apiURL = DefaultLatestAPIURL
	}
	client := opts.HTTPClient
	if client == nil {
		client = defaultHTTPClient(4*time.Second, apiURL)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return res, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "openface-updater/"+res.CurrentVersion)

	resp, err := client.Do(req)
	if err != nil {
		return res, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return res, fmt.Errorf("release check HTTP %d", resp.StatusCode)
	}
	var payload struct {
		TagName string `json:"tag_name"`
		HTMLURL string `json:"html_url"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return res, err
	}
	if !IsSafeReleaseTag(payload.TagName) {
		return res, fmt.Errorf("unexpected release tag %q", payload.TagName)
	}

	now := time.Now().UTC()
	res.LatestVersion = NormalizeVersion(payload.TagName)
	res.ReleaseURL = payload.HTMLURL
	res.CheckedAt = now
	res.UpdateAvailable = CompareSemver(res.CurrentVersion, res.LatestVersion) < 0

	if cachePath != "" {
		_ = os.MkdirAll(filepath.Dir(cachePath), 0o755)
		cc := cachedCheck{LatestVersion: res.LatestVersion, ReleaseURL: res.ReleaseURL, CheckedAt: now}
		if raw, err := json.MarshalIndent(cc, "", "  "); err == nil {
			tmp := cachePath + ".tmp"
			if os.WriteFile(tmp, raw, 0o644) == nil {
				_ = os.Rename(tmp, cachePath)
			}
		}
	}
	return res, nil
}

// AssetName returns the official release asset filename for a binary on the given OS/arch.
func AssetName(binName, goos, goarch string) string {
	ext := ""
	if goos == "windows" {
		ext = ".exe"
	}
	return fmt.Sprintf("%s-%s-%s%s", binName, goos, goarch, ext)
}

// ParseSHA256Sums parses a sha256sum file into filename -> lowercase hex sha256.
func ParseSHA256Sums(r io.Reader) map[string]string {
	out := make(map[string]string)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		fields := strings.Fields(strings.TrimSpace(sc.Text()))
		if len(fields) < 2 {
			continue
		}
		sum := strings.ToLower(fields[0])
		name := strings.TrimPrefix(fields[1], "*")
		name = filepath.Base(name)
		if len(sum) == 64 {
			out[name] = sum
		}
	}
	return out
}

// FetchChecksums downloads and parses SHA256SUMS.txt for the given release tag.
func FetchChecksums(ctx context.Context, tag string, opts Options) (map[string]string, error) {
	if !IsSafeReleaseTag(tag) {
		return nil, fmt.Errorf("invalid release tag %q", tag)
	}
	base := opts.DownloadBaseURL
	if base == "" {
		base = DefaultDownloadBaseURL
	}
	base = strings.TrimRight(base, "/")
	client := opts.HTTPClient
	if client == nil {
		client = defaultHTTPClient(30*time.Second, base)
	}
	u := fmt.Sprintf("%s/%s/SHA256SUMS.txt", base, tag)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "openface-updater/"+NormalizeVersion(opts.CurrentVersion))
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch SHA256SUMS.txt HTTP %d", resp.StatusCode)
	}
	sums := ParseSHA256Sums(io.LimitReader(resp.Body, maxSumsBytes))
	if len(sums) == 0 {
		return nil, fmt.Errorf("empty SHA256SUMS.txt for %s", tag)
	}
	return sums, nil
}

// InstallVerifiedBinary downloads binName for tag, verifies its exact SHA-256 against sums,
// and atomically replaces destPath.
func InstallVerifiedBinary(ctx context.Context, tag, binName, destPath string, sums map[string]string, opts Options) (string, error) {
	if !IsSafeReleaseTag(tag) {
		return "", fmt.Errorf("invalid release tag %q", tag)
	}
	goos := opts.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := opts.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	asset := AssetName(binName, goos, goarch)
	wantSHA, ok := sums[asset]
	if !ok {
		return "", fmt.Errorf("asset %q not found in SHA256SUMS.txt for %s", asset, tag)
	}

	base := opts.DownloadBaseURL
	if base == "" {
		base = DefaultDownloadBaseURL
	}
	base = strings.TrimRight(base, "/")
	client := opts.HTTPClient
	if client == nil {
		client = defaultHTTPClient(5*time.Minute, base)
	}
	u := fmt.Sprintf("%s/%s/%s", base, tag, asset)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "openface-updater/"+NormalizeVersion(opts.CurrentVersion))
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s HTTP %d", asset, resp.StatusCode)
	}

	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	// Create an unpredictable 0o600 temp file (O_EXCL) so an unverified binary is never executable
	// and predictable-name symlink attacks in shared directories are prevented.
	out, err := os.CreateTemp(dir, ".openface-update-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := out.Name()
	defer func() { _ = os.Remove(tmpPath) }()

	h := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(out, h), io.LimitReader(resp.Body, maxBinaryBytes+1))
	syncErr := out.Sync()
	closeErr := out.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if syncErr != nil {
		return "", syncErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if written == 0 {
		return "", fmt.Errorf("downloaded empty binary for %s", asset)
	}
	if written > maxBinaryBytes {
		return "", fmt.Errorf("downloaded binary for %s exceeds maximum safety limit (%d bytes)", asset, maxBinaryBytes)
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(gotSHA, wantSHA) {
		return "", fmt.Errorf("SHA-256 mismatch for %s (got=%s want=%s)", asset, gotSHA, wantSHA)
	}

	// Only mark executable AFTER exact SHA-256 verification passes.
	if err := os.Chmod(tmpPath, 0o755); err != nil {
		return "", err
	}
	if err := atomicReplaceBinary(tmpPath, destPath, goos); err != nil {
		return "", err
	}
	return gotSHA, nil
}

func atomicReplaceBinary(tmpPath, destPath, goos string) error {
	if goos == "windows" {
		oldPath := destPath + ".old"
		_ = os.Remove(oldPath)
		if _, err := os.Stat(destPath); err == nil {
			if err := os.Rename(destPath, oldPath); err != nil {
				return err
			}
		}
		if err := os.Rename(tmpPath, destPath); err != nil {
			_ = os.Rename(oldPath, destPath)
			return err
		}
		return nil
	}
	return os.Rename(tmpPath, destPath)
}

// NotifyIfOutdated checks the 24h release cache (refreshing quickly with a 2s timeout)
// and prints a single concise upgrade hint to w when a newer release exists.
func NotifyIfOutdated(currentVersion, cacheDir string, w io.Writer) {
	if Disabled() || w == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	res, err := CheckLatest(ctx, Options{
		CurrentVersion: currentVersion,
		CacheDir:       cacheDir,
		HTTPClient:     &http.Client{Timeout: 2 * time.Second},
	})
	if err != nil || !res.UpdateAvailable {
		return
	}
	fmt.Fprintf(w, "[openface] update available: v%s -> v%s (run `openface update` to upgrade; disable with OPENFACE_NO_UPDATE_CHECK=1)\n",
		res.CurrentVersion, res.LatestVersion)
}
