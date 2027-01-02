package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/mirror"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

type coSignPayload struct {
	RepoType    string               `json:"repo_type"`
	RepoID      string               `json:"repo_id"`
	Subset      string               `json:"subset,omitempty"`
	InfoHashV2  string               `json:"infohash_v2"`
	Attestation manifest.Attestation `json:"attestation"`
}

func validateWitnessID(raw string) (string, error) {
	id := strings.TrimSpace(raw)
	if id == "" || len(id) > 128 {
		return "", fmt.Errorf("--witness-id must be between 1 and 128 characters")
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("--witness-id contains invalid control characters")
		}
	}
	return id, nil
}

func validateManifestFilePaths(files []manifest.FileEntry) error {
	if len(files) == 0 {
		return fmt.Errorf("manifest contains no files")
	}
	seen := make(map[string]bool, len(files))
	for _, f := range files {
		if f.Path == "" || strings.HasPrefix(f.Path, "/") || strings.ContainsAny(f.Path, "\\\x00:") {
			return fmt.Errorf("unsafe manifest file path %q", f.Path)
		}
		for _, seg := range strings.Split(f.Path, "/") {
			if seg == "" || seg == "." || seg == ".." {
				return fmt.Errorf("unsafe manifest file path segment in %q", f.Path)
			}
		}
		if f.SizeBytes < 0 {
			return fmt.Errorf("negative file size for %q", f.Path)
		}
		if seen[f.Path] {
			return fmt.Errorf("duplicate manifest file path %q", f.Path)
		}
		seen[f.Path] = true
	}
	return nil
}

func cmdCoSign(args []string) error {
	fs := flag.NewFlagSet("co-sign", flag.ExitOnError)
	repoID := fs.String("repo", "", "Repository ID to independently verify & co-sign (e.g. Qwen/Qwen3-0.6B-FP8)")
	repoType := fs.String("type", "model", "model or dataset")
	subset := fs.String("subset", "", "Optional subset label for partitioned dataset archives")
	apiURL := fs.String("api", "https://openface.co", "OpenFace catalog API URL")
	signKeyPath := fs.String("sign-key", os.Getenv("OPENFACE_SIGN_KEY"), "Path to Ed25519 witness private key file (hex)")
	witnessID := fs.String("witness-id", os.Getenv("OPENFACE_WITNESS_ID"), "Human-readable witness ID bound into the v2 Ed25519 signature")
	localDir := fs.String("dir", "", "Verify against an existing local directory (mutually exclusive with --from-hf)")
	fromHF := fs.Bool("from-hf", false, "Stream every file zero-disk from Hugging Face at the exact pinned commit SHA")
	hfToken := fs.String("hf-token", os.Getenv("HF_TOKEN"), "Optional Hugging Face token when using --from-hf")
	trustedWitnesses := fs.String("trusted-witnesses", os.Getenv("OPENFACE_TRUSTED_WITNESSES"), "Optional comma-separated Ed25519 witness keys overriding built-in pins when fetching manifest")
	allowUnverified := fs.Bool("allow-unverified", false, "Allow fetching an unverified manifest before independent re-hashing")
	dryRun := fs.Bool("dry-run", false, "Verify and print the signed co-sign JSON payload without posting to --api")
	skipIfSigned := fs.Bool("skip-if-signed", false, "Exit 0 without re-streaming if this witness ID or public key already attested the manifest")
	if err := parseFlagsFlexible(fs, args); err != nil {
		return err
	}

	if *repoID == "" && fs.NArg() > 0 {
		*repoID = fs.Arg(0)
	}
	*repoID = strings.TrimSpace(*repoID)
	if *repoID == "" {
		return fmt.Errorf("usage: openface co-sign <org/repo> --sign-key <path> --witness-id <id> [--from-hf | --dir <path>]")
	}
	if err := validateRepoID(*repoID); err != nil {
		return err
	}
	validType, err := validateRepoType(*repoType)
	if err != nil {
		return err
	}
	*repoType = validType
	if strings.TrimSpace(*signKeyPath) == "" {
		return fmt.Errorf("--sign-key (or OPENFACE_SIGN_KEY) is required")
	}
	cleanWitnessID, err := validateWitnessID(*witnessID)
	if err != nil {
		return err
	}
	if *localDir != "" && *fromHF {
		return fmt.Errorf("--dir and --from-hf are mutually exclusive")
	}
	useHF := *fromHF || strings.TrimSpace(*localDir) == ""

	priv, err := loadPrivateKeyHex(*signKeyPath)
	if err != nil {
		return err
	}
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("invalid Ed25519 private key length %d (expected %d)", len(priv), ed25519.PrivateKeySize)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	apiBase := strings.TrimRight(strings.TrimSpace(*apiURL), "/")
	apiMirrors := mirror.BuildCandidateList(apiBase, nil)
	httpClient := &http.Client{Timeout: 30 * time.Second}
	entryPath := fmt.Sprintf("/api/v1/repos/%s/%s", *repoType, *repoID)
	if strings.TrimSpace(*subset) != "" {
		entryPath += "?subset=" + url.QueryEscape(strings.TrimSpace(*subset))
	}

	resp, winner, err := mirror.GetWithFailover(ctx, httpClient, apiMirrors, entryPath)
	if err != nil {
		return fmt.Errorf("fetch catalog entry: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("catalog entry HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var entry catalog.Entry
	if err := json.NewDecoder(io.LimitReader(resp.Body, 25<<20)).Decode(&entry); err != nil {
		return fmt.Errorf("decode catalog entry: %w", err)
	}
	if !entry.HasTorrentBlob || len(entry.Manifest.Files) == 0 {
		return fmt.Errorf("%s has no verified indexed manifest yet", *repoID)
	}
	if err := verifyEntryWitness(&entry, *repoType, *repoID, *subset, *apiURL, *trustedWitnesses, *allowUnverified, os.Stderr); err != nil {
		return err
	}
	if winner != "" && winner != apiBase {
		fmt.Printf("[co-sign] fetched catalog entry via failover mirror %s\n", winner)
	}

	m := entry.Manifest
	pubHex := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	if *skipIfSigned && manifestHasWitnessAttestation(m, cleanWitnessID, pubHex) {
		fmt.Printf("[SKIP] %s@%s already co-signed by %s (skipping re-verification)\n",
			m.RepoID, m.Revision[:min(12, len(m.Revision))], cleanWitnessID)
		return nil
	}
	fmt.Printf("[co-sign] independently re-verifying %s@%s (%d files, %.1f MB)...\n",
		m.RepoID, m.Revision[:min(12, len(m.Revision))], len(m.Files), float64(m.TotalSizeBytes)/1e6)

	var packRes *torrentpack.PackResult
	if useHF {
		hf := hfclient.NewClient(*hfToken)
		packRes, err = repackManifestFromHF(ctx, hf, m)
	} else {
		packRes, err = repackManifestFromDir(*localDir, m)
	}
	if err != nil {
		return fmt.Errorf("independent verification failed (refusing to sign): %w", err)
	}

	att, err := verifyAndCoSignManifest(m, packRes, cleanWitnessID, priv)
	if err != nil {
		return fmt.Errorf("cryptographic mismatch (refusing to sign): %w", err)
	}

	payload := coSignPayload{
		RepoType:    m.RepoType,
		RepoID:      m.RepoID,
		Subset:      m.Subset,
		InfoHashV2:  m.InfoHashV2,
		Attestation: att,
	}

	if *dryRun {
		raw, _ := json.MarshalIndent(payload, "", "  ")
		fmt.Println(string(raw))
		return nil
	}

	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	postURL := apiBase + "/api/v1/witnesses/cosign"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, postURL, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "openface-cli/"+version)
	postResp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("submit co-signature to %s: %w", postURL, err)
	}
	defer postResp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(postResp.Body, 4096))
	if postResp.StatusCode != http.StatusOK {
		return fmt.Errorf("co-sign rejected HTTP %d: %s", postResp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var out struct {
		Added             bool `json:"added"`
		AlreadySigned     bool `json:"already_signed"`
		VerifiedWitnesses int  `json:"verified_witnesses"`
	}
	_ = json.Unmarshal(respBody, &out)
	if out.AlreadySigned {
		fmt.Printf("[OK] already co-signed %s@%s as %s (verified_witnesses=%d)\n",
			m.RepoID, m.Revision[:min(12, len(m.Revision))], att.WitnessID, out.VerifiedWitnesses)
		return nil
	}
	fmt.Printf("[OK] independently verified & co-signed %s@%s as %s (infohash_v2=%s, verified_witnesses=%d)\n",
		m.RepoID, m.Revision[:min(12, len(m.Revision))], att.WitnessID, m.InfoHashV2[:16]+"...", out.VerifiedWitnesses)
	return nil
}

func repackManifestFromDir(dir string, m manifest.Manifest) (*torrentpack.PackResult, error) {
	if err := validateManifestFilePaths(m.Files); err != nil {
		return nil, err
	}
	if !torrentpack.IsCanonicalManifestPackingVersion(m.PackingVersion) {
		return nil, fmt.Errorf("non-canonical manifest packing_version %q (expected \"\", %q, or %q)", m.PackingVersion, torrentpack.PackProfileV1, torrentpack.PackProfileV1_1)
	}
	profile, err := torrentpack.NormalizePackProfile(m.PackingVersion)
	if err != nil {
		return nil, err
	}
	if !torrentpack.IsValidPieceLength(m.PieceLength) {
		return nil, fmt.Errorf("invalid manifest piece_length %d (must be a power of 2 in [%d, %d])", m.PieceLength, torrentpack.BlockSize, torrentpack.MaxPieceLength)
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	realDir, err := filepath.EvalSymlinks(absDir)
	if err != nil {
		realDir = absDir
	}
	allowedRoot := realDir
	if filepath.Base(filepath.Dir(realDir)) == "snapshots" {
		// Allow standard HF cache symlinks snapshots/<rev>/file -> ../../blobs/<sha256> inside the repo cache dir.
		allowedRoot = filepath.Dir(filepath.Dir(realDir))
	}

	// For full-repo (non-subset, non-partitioned) manifests, enforce exact 1-to-1 file set equality
	// against the local directory so truncated or omitted-file manifests are never co-signed.
	if m.Subset == "" && len(m.IncludePrefixes) == 0 && m.PartTotal == 0 {
		dirSpecs, err := torrentpack.CollectDirectoryFilesWithProfile(absDir, profile)
		if err != nil {
			return nil, fmt.Errorf("collect directory files in %s: %w", dir, err)
		}
		manifestPaths := make(map[string]bool, len(m.Files))
		for _, f := range m.Files {
			manifestPaths[f.Path] = true
		}
		if len(dirSpecs) != len(manifestPaths) {
			return nil, fmt.Errorf("directory file set mismatch in %s: local has %d files, manifest has %d", dir, len(dirSpecs), len(manifestPaths))
		}
		for _, ds := range dirSpecs {
			if !manifestPaths[ds.RelPath] {
				return nil, fmt.Errorf("local directory contains extra file %q not listed in manifest", ds.RelPath)
			}
		}
	}

	specs := make([]torrentpack.FileSpec, 0, len(m.Files))
	for _, f := range m.Files {
		fp, err := safeJoinUnder(absDir, f.Path)
		if err != nil {
			return nil, fmt.Errorf("unsafe manifest path %q: %w", f.Path, err)
		}
		realFile, err := filepath.EvalSymlinks(fp)
		if err != nil {
			return nil, fmt.Errorf("missing file %s in %s: %w", f.Path, dir, err)
		}
		if realFile != allowedRoot && !strings.HasPrefix(realFile, allowedRoot+string(filepath.Separator)) {
			return nil, fmt.Errorf("SECURITY: refusing symlink outside local directory root for %q", f.Path)
		}
		info, err := os.Stat(realFile)
		if err != nil {
			return nil, fmt.Errorf("missing file %s in %s: %w", f.Path, dir, err)
		}
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("non-regular file %s", f.Path)
		}
		if info.Size() != f.SizeBytes {
			return nil, fmt.Errorf("size mismatch for %s: local=%d manifest=%d", f.Path, info.Size(), f.SizeBytes)
		}
		filePath := realFile
		specs = append(specs, torrentpack.FileSpec{
			RelPath: f.Path,
			Size:    info.Size(),
			Open:    func() (io.ReadCloser, error) { return os.Open(filePath) },
		})
	}
	return torrentpack.PackStream(specs, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalSubsetName(m.RepoID, m.Subset, m.Revision),
		Profile:     profile,
		PieceLength: m.PieceLength,
		Concurrency: defaultHashConcurrency(),
	})
}

func verifyCoSignHFTree(ctx context.Context, hf *hfclient.Client, m manifest.Manifest) error {
	if !torrentpack.IsCanonicalManifestPackingVersion(m.PackingVersion) {
		return fmt.Errorf("non-canonical manifest packing_version %q (expected \"\", %q, or %q)", m.PackingVersion, torrentpack.PackProfileV1, torrentpack.PackProfileV1_1)
	}
	profile, err := torrentpack.NormalizePackProfile(m.PackingVersion)
	if err != nil {
		return err
	}
	rev := strings.ToLower(strings.TrimSpace(m.Revision))
	if !isValidHex40(rev) {
		return fmt.Errorf("SECURITY: refusing --from-hf co-sign for non-commit revision %q (require 40-char hex commit SHA)", m.Revision)
	}
	upstream := make(map[string]hfclient.TreeEntry)
	if len(m.IncludePrefixes) > 0 {
		for _, pref := range m.IncludePrefixes {
			partTree, err := hf.FetchRepoTreePrefix(ctx, m.RepoType, m.RepoID, m.Revision, pref)
			if err != nil {
				return fmt.Errorf("fetch upstream tree (%s): %w", pref, err)
			}
			for _, te := range partTree {
				rel := strings.TrimPrefix(te.Path, "/")
				if !torrentpack.ShouldExcludePathForProfile(profile, rel) {
					upstream[rel] = te
				}
			}
		}
	} else {
		tree, err := hf.FetchRepoTree(ctx, m.RepoType, m.RepoID, m.Revision)
		if err != nil {
			return fmt.Errorf("fetch upstream tree: %w", err)
		}
		for _, te := range tree {
			rel := strings.TrimPrefix(te.Path, "/")
			if !torrentpack.ShouldExcludePathForProfile(profile, rel) {
				upstream[rel] = te
			}
		}
	}

	manifestPaths := make(map[string]bool, len(m.Files))
	for _, f := range m.Files {
		manifestPaths[f.Path] = true
		te, ok := upstream[f.Path]
		if !ok {
			return fmt.Errorf("manifest file %q not found in upstream %s@%s", f.Path, m.RepoID, m.Revision)
		}
		upSize := hfclient.EntrySize(te)
		if upSize != f.SizeBytes {
			return fmt.Errorf("upstream size mismatch for %s: manifest=%d upstream=%d", f.Path, f.SizeBytes, upSize)
		}
		if te.LFS != nil && te.LFS.OID != "" && !strings.EqualFold(te.LFS.OID, f.SHA256) {
			return fmt.Errorf("upstream LFS SHA-256 mismatch for %s: manifest=%s upstream=%s", f.Path, f.SHA256, te.LFS.OID)
		}
	}
	// For unpartitioned full-repo manifests, reject omitted upstream files so truncated manifests cannot be co-signed.
	if m.Subset == "" && len(m.IncludePrefixes) == 0 && m.PartTotal == 0 {
		for rel := range upstream {
			if !manifestPaths[rel] {
				return fmt.Errorf("manifest omits upstream file %q from %s@%s", rel, m.RepoID, m.Revision)
			}
		}
	}
	return nil
}

func repackManifestFromHF(ctx context.Context, hf *hfclient.Client, m manifest.Manifest) (*torrentpack.PackResult, error) {
	if err := validateManifestFilePaths(m.Files); err != nil {
		return nil, err
	}
	if !torrentpack.IsCanonicalManifestPackingVersion(m.PackingVersion) {
		return nil, fmt.Errorf("non-canonical manifest packing_version %q (expected \"\", %q, or %q)", m.PackingVersion, torrentpack.PackProfileV1, torrentpack.PackProfileV1_1)
	}
	profile, err := torrentpack.NormalizePackProfile(m.PackingVersion)
	if err != nil {
		return nil, err
	}
	if !torrentpack.IsValidPieceLength(m.PieceLength) {
		return nil, fmt.Errorf("invalid manifest piece_length %d (must be a power of 2 in [%d, %d])", m.PieceLength, torrentpack.BlockSize, torrentpack.MaxPieceLength)
	}
	if err := verifyCoSignHFTree(ctx, hf, m); err != nil {
		return nil, err
	}
	packCtx, packCancel := context.WithCancel(ctx)
	defer packCancel()
	var logMu sync.Mutex
	specs := make([]torrentpack.FileSpec, 0, len(m.Files))
	for i, f := range m.Files {
		fileEntry := f
		idx := i + 1
		total := len(m.Files)
		specs = append(specs, torrentpack.FileSpec{
			RelPath: fileEntry.Path,
			Size:    fileEntry.SizeBytes,
			Open: func() (io.ReadCloser, error) {
				logMu.Lock()
				fmt.Printf("  [%d/%d] streaming %s (%.1f MB)...\n", idx, total, fileEntry.Path, float64(fileEntry.SizeBytes)/1e6)
				logMu.Unlock()
				return hf.OpenFileStream(packCtx, m.RepoType, m.RepoID, m.Revision, fileEntry.Path, fileEntry.SizeBytes, nil)
			},
		})
	}
	return torrentpack.PackStream(specs, torrentpack.PackOptions{
		Name:        torrentpack.CanonicalSubsetName(m.RepoID, m.Subset, m.Revision),
		Profile:     profile,
		PieceLength: m.PieceLength,
		Concurrency: defaultHashConcurrency(),
		OnAbort:     packCancel,
	})
}

// verifyAndCoSignManifest enforces byte-for-byte agreement between an independently repacked
// PackResult and the catalog manifest (exact InfoHashV2, InfoHashV1, total bytes, canonical
// piece length, security audit fields, file list, sizes, and per-file SHA-256 digests) before
// emitting a v2 Ed25519 attestation.
func verifyAndCoSignManifest(m manifest.Manifest, packRes *torrentpack.PackResult, witnessID string, priv ed25519.PrivateKey) (manifest.Attestation, error) {
	if packRes == nil {
		return manifest.Attestation{}, fmt.Errorf("nil pack result")
	}
	if !torrentpack.IsCanonicalManifestPackingVersion(m.PackingVersion) {
		return manifest.Attestation{}, fmt.Errorf("non-canonical manifest packing_version %q (expected \"\", %q, or %q)", m.PackingVersion, torrentpack.PackProfileV1, torrentpack.PackProfileV1_1)
	}
	profile, err := torrentpack.NormalizePackProfile(m.PackingVersion)
	if err != nil {
		return manifest.Attestation{}, err
	}
	cleanID, err := validateWitnessID(witnessID)
	if err != nil {
		return manifest.Attestation{}, err
	}
	if len(priv) != ed25519.PrivateKeySize {
		return manifest.Attestation{}, fmt.Errorf("invalid Ed25519 private key length %d", len(priv))
	}
	if err := validateManifestFilePaths(m.Files); err != nil {
		return manifest.Attestation{}, err
	}
	if !strings.EqualFold(packRes.InfoHashV2, m.InfoHashV2) {
		return manifest.Attestation{}, fmt.Errorf("infohash_v2 mismatch: computed=%s manifest=%s", packRes.InfoHashV2, m.InfoHashV2)
	}
	if m.InfoHashV1 != "" && !strings.EqualFold(packRes.InfoHashV1, m.InfoHashV1) {
		return manifest.Attestation{}, fmt.Errorf("infohash_v1 mismatch: computed=%s manifest=%s", packRes.InfoHashV1, m.InfoHashV1)
	}
	if m.TotalSizeBytes != packRes.TotalBytes {
		return manifest.Attestation{}, fmt.Errorf("total_size_bytes mismatch: computed=%d manifest=%d", packRes.TotalBytes, m.TotalSizeBytes)
	}
	canonPL := torrentpack.CanonicalPieceLengthForProfile(profile, packRes.TotalBytes)
	if m.PieceLength != canonPL || packRes.PieceLength != canonPL {
		return manifest.Attestation{}, fmt.Errorf("piece_length mismatch: manifest=%d computed=%d canonical=%d", m.PieceLength, packRes.PieceLength, canonPL)
	}
	expectedSec := manifest.AuditSecurity(m.Files)
	if m.Security.Status != expectedSec.Status ||
		m.Security.HasPickleFiles != expectedSec.HasPickleFiles ||
		m.Security.HasPythonCode != expectedSec.HasPythonCode {
		return manifest.Attestation{}, fmt.Errorf("security audit mismatch: manifest=(status=%q pickle=%v py=%v) computed=(status=%q pickle=%v py=%v)",
			m.Security.Status, m.Security.HasPickleFiles, m.Security.HasPythonCode,
			expectedSec.Status, expectedSec.HasPickleFiles, expectedSec.HasPythonCode)
	}
	if len(packRes.Files) != len(m.Files) {
		return manifest.Attestation{}, fmt.Errorf("file count mismatch: computed=%d manifest=%d", len(packRes.Files), len(m.Files))
	}

	byPath := make(map[string]torrentpack.PackedFile, len(packRes.Files))
	for _, pf := range packRes.Files {
		byPath[pf.Path] = pf
	}
	for _, want := range m.Files {
		got, ok := byPath[want.Path]
		if !ok {
			return manifest.Attestation{}, fmt.Errorf("missing file %q in independent repack", want.Path)
		}
		if got.SizeBytes != want.SizeBytes {
			return manifest.Attestation{}, fmt.Errorf("size mismatch for %s: computed=%d manifest=%d", want.Path, got.SizeBytes, want.SizeBytes)
		}
		if !strings.EqualFold(got.SHA256Hex, want.SHA256) {
			return manifest.Attestation{}, fmt.Errorf("SHA-256 mismatch for %s: computed=%s manifest=%s", want.Path, got.SHA256Hex, want.SHA256)
		}
		if want.PiecesRoot != "" && !strings.EqualFold(got.PiecesRootHex, want.PiecesRoot) {
			return manifest.Attestation{}, fmt.Errorf("pieces_root mismatch for %s: computed=%s manifest=%s", want.Path, got.PiecesRootHex, want.PiecesRoot)
		}
	}

	cloned := m
	cloned.Attestations = nil
	if err := cloned.Sign(cleanID, priv); err != nil {
		return manifest.Attestation{}, err
	}
	if len(cloned.Attestations) != 1 {
		return manifest.Attestation{}, fmt.Errorf("failed to generate v2 witness attestation")
	}
	return cloned.Attestations[0], nil
}

// manifestHasWitnessAttestation reports whether m already carries an attestation
// from the given witnessID or Ed25519 public key (hex, case-insensitive).
func manifestHasWitnessAttestation(m manifest.Manifest, witnessID, pubHex string) bool {
	cleanID := strings.TrimSpace(witnessID)
	cleanPub := strings.ToLower(strings.TrimSpace(pubHex))
	for _, att := range m.Attestations {
		if cleanID != "" && strings.TrimSpace(att.WitnessID) == cleanID {
			return true
		}
		if cleanPub != "" && strings.ToLower(strings.TrimSpace(att.PublicKeyHex)) == cleanPub {
			return true
		}
	}
	return false
}
