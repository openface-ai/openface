package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/hfclient"
	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestRepackAndVerifyCoSignRefusesTamperedBytes(t *testing.T) {
	dir := t.TempDir()
	weightPath := filepath.Join(dir, "model.safetensors")
	orig := []byte("verified-open-weights-payload")
	if err := os.WriteFile(weightPath, orig, 0o644); err != nil {
		t.Fatal(err)
	}

	packRes, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{
		Name: torrentpack.CanonicalSubsetName("org/test-cosign", "", "abcdef123456"),
	})
	if err != nil {
		t.Fatal(err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/test-cosign",
		RepoType:       "model",
		Revision:       "abcdef123456",
		TotalSizeBytes: packRes.TotalBytes,
		PieceLength:    packRes.PieceLength,
		InfoHashV1:     packRes.InfoHashV1,
		InfoHashV2:     packRes.InfoHashV2,
		MagnetURI:      packRes.MagnetURI,
		Files: []manifest.FileEntry{
			{
				Path:       packRes.Files[0].Path,
				SizeBytes:  packRes.Files[0].SizeBytes,
				SHA256:     packRes.Files[0].SHA256Hex,
				PiecesRoot: packRes.Files[0].PiecesRootHex,
			},
		},
		Security:  manifest.SecurityAudit{Status: "safe"},
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}

	_, priv, _ := ed25519.GenerateKey(rand.Reader)

	// 1. Intact directory passes verification and emits valid v2 attestation.
	repacked, err := repackManifestFromDir(dir, m)
	if err != nil {
		t.Fatalf("repackManifestFromDir intact: %v", err)
	}
	att, err := verifyAndCoSignManifest(m, repacked, "independent-lab-witness", priv)
	if err != nil {
		t.Fatalf("verifyAndCoSignManifest intact: %v", err)
	}
	digest, _ := m.CanonicalDigest()
	if att.SignatureV2Hex == "" || !manifest.VerifyAttestationWithDigest(att, digest) {
		t.Fatalf("generated co-sign attestation failed verification: %+v", att)
	}

	// 2. Flip 1 byte (same file length!) -> MUST refuse to sign!
	tampered := append([]byte(nil), orig...)
	tampered[0] ^= 0x01
	if err := os.WriteFile(weightPath, tampered, 0o644); err != nil {
		t.Fatal(err)
	}
	repackedBad, err := repackManifestFromDir(dir, m)
	if err != nil {
		t.Fatalf("repackManifestFromDir tampered: %v", err)
	}
	if _, err := verifyAndCoSignManifest(m, repackedBad, "independent-lab-witness", priv); err == nil {
		t.Fatal("expected verifyAndCoSignManifest to refuse signing 1-byte tampered directory")
	}

	// 3. Extra unattested file in local directory for full-repo manifest -> MUST fail!
	if err := os.WriteFile(weightPath, orig, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "extra_backdoor.py"), []byte("print(1)"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := repackManifestFromDir(dir, m); err == nil {
		t.Fatal("expected repackManifestFromDir to reject extra unattested file for full-repo manifest")
	}
	_ = os.Remove(filepath.Join(dir, "extra_backdoor.py"))

	// 4. Forged Security.Status="safe" on a manifest with .py file -> MUST fail verifyAndCoSignManifest!
	mForgedSec := m
	mForgedSec.Security = manifest.SecurityAudit{Status: "caution_python_code", HasPythonCode: true}
	if _, err := verifyAndCoSignManifest(mForgedSec, repacked, "independent-lab-witness", priv); err == nil {
		t.Fatal("expected verifyAndCoSignManifest to reject mismatched SecurityAudit")
	}

	// 5. Forged TotalSizeBytes -> MUST fail!
	mBadTotal := m
	mBadTotal.TotalSizeBytes = packRes.TotalBytes + 123
	if _, err := verifyAndCoSignManifest(mBadTotal, repacked, "independent-lab-witness", priv); err == nil {
		t.Fatal("expected verifyAndCoSignManifest to reject mismatched TotalSizeBytes")
	}

	// 6. Invalid witness ID with control chars -> MUST fail!
	if _, err := verifyAndCoSignManifest(m, repacked, "bad\nwitness", priv); err == nil {
		t.Fatal("expected verifyAndCoSignManifest to reject newline in witnessID")
	}
}

func TestCoSignDualProfileV1_0AndV1_1FromDirAndHF(t *testing.T) {
	rev := "3ef64303abd00000000000000000000000000000"
	repoID := "unsloth/Qwen4-35B-A3B-GGUF"

	// Populate a shared directory containing real weights plus v1.1-excluded files (.gitattributes, __pycache__, id_rsa, .pem).
	dir := t.TempDir()
	allFiles := map[string][]byte{
		"a/b":                 bytes.Repeat([]byte("x"), 16385),
		"a.txt":               []byte("hello"),
		".gitattributes":      []byte("*.gguf filter=lfs\n"),
		"__pycache__/mod.pyc": []byte("bytecode"),
		"keys/id_rsa":         []byte("ssh-priv"),
		"certs/ca.pem":        []byte("pem-cert"),
	}
	for rel, content := range allFiles {
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	buildManifest := func(profile string, packRes *torrentpack.PackResult) manifest.Manifest {
		files := make([]manifest.FileEntry, 0, len(packRes.Files))
		for _, pf := range packRes.Files {
			files = append(files, manifest.FileEntry{
				Path:       pf.Path,
				SizeBytes:  pf.SizeBytes,
				SHA256:     pf.SHA256Hex,
				PiecesRoot: pf.PiecesRootHex,
			})
		}
		pv := ""
		if profile != torrentpack.PackProfileV1 {
			pv = profile
		}
		return manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			PackingVersion: pv,
			RepoID:         repoID,
			RepoType:       "model",
			Revision:       rev,
			TotalSizeBytes: packRes.TotalBytes,
			PieceLength:    packRes.PieceLength,
			InfoHashV1:     packRes.InfoHashV1,
			InfoHashV2:     packRes.InfoHashV2,
			MagnetURI:      packRes.MagnetURI,
			Files:          files,
			Security:       manifest.AuditSecurity(files),
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		}
	}

	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	// Build mock HF client serving the exact same repo tree (for --from-hf dual-profile co-sign verification).
	hfMock := hfclient.NewClient("")
	hfMock.BaseURL = "https://hf.test"
	hfMock.HTTPClient = &http.Client{
		Transport: handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasPrefix(r.URL.Path, "/api/models/"+repoID+"/tree/"):
				var tree []hfclient.TreeEntry
				for p, b := range allFiles {
					sum := sha256.Sum256(b)
					tree = append(tree, hfclient.TreeEntry{
						Type: "file",
						Path: p,
						Size: int64(len(b)),
						OID:  hex.EncodeToString(sum[:]),
					})
				}
				_ = json.NewEncoder(w).Encode(tree)
			case strings.HasPrefix(r.URL.Path, "/"+repoID+"/resolve/"+rev+"/"):
				rel := strings.TrimPrefix(r.URL.Path, "/"+repoID+"/resolve/"+rev+"/")
				b, ok := allFiles[rel]
				if !ok {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write(b)
			default:
				http.NotFound(w, r)
			}
		}),
	}

	// 1. Co-sign a Packing Standard v1.1 manifest (golden vector!) from BOTH local dir and --from-hf.
	packV11, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName(repoID, rev),
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackDirectory v1.1: %v", err)
	}
	if packV11.InfoHashV2 != "d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815" {
		t.Fatalf("unexpected v1.1 golden infohash_v2: %s", packV11.InfoHashV2)
	}
	mV11 := buildManifest(torrentpack.PackProfileV1_1, packV11)

	repackedDirV11, err := repackManifestFromDir(dir, mV11)
	if err != nil {
		t.Fatalf("repackManifestFromDir v1.1: %v", err)
	}
	attDirV11, err := verifyAndCoSignManifest(mV11, repackedDirV11, "witness-v11-dir", priv)
	if err != nil {
		t.Fatalf("verifyAndCoSignManifest v1.1 dir: %v", err)
	}
	digestV11, _ := mV11.CanonicalDigest()
	if !manifest.VerifyAttestationWithDigest(attDirV11, digestV11) {
		t.Fatal("v1.1 dir co-sign attestation failed verification")
	}

	repackedHFV11, err := repackManifestFromHF(context.Background(), hfMock, mV11)
	if err != nil {
		t.Fatalf("repackManifestFromHF v1.1: %v", err)
	}
	attHFV11, err := verifyAndCoSignManifest(mV11, repackedHFV11, "witness-v11-hf", priv)
	if err != nil {
		t.Fatalf("verifyAndCoSignManifest v1.1 hf: %v", err)
	}
	if !manifest.VerifyAttestationWithDigest(attHFV11, digestV11) {
		t.Fatal("v1.1 hf co-sign attestation failed verification")
	}

	// 2. Co-sign a legacy OpenFace v1.0 manifest (PackingVersion == "") from BOTH local dir and --from-hf.
	packV10, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{
		Name:    torrentpack.CanonicalRepoName(repoID, rev),
		Profile: torrentpack.PackProfileV1,
	})
	if err != nil {
		t.Fatalf("PackDirectory v1.0: %v", err)
	}
	mV10 := buildManifest(torrentpack.PackProfileV1, packV10)
	if mV10.PackingVersion != "" {
		t.Fatalf("expected legacy v1.0 manifest PackingVersion='', got %q", mV10.PackingVersion)
	}

	repackedDirV10, err := repackManifestFromDir(dir, mV10)
	if err != nil {
		t.Fatalf("repackManifestFromDir v1.0: %v", err)
	}
	attDirV10, err := verifyAndCoSignManifest(mV10, repackedDirV10, "witness-v10-dir", priv)
	if err != nil {
		t.Fatalf("verifyAndCoSignManifest v1.0 dir: %v", err)
	}
	digestV10, _ := mV10.CanonicalDigest()
	if !manifest.VerifyAttestationWithDigest(attDirV10, digestV10) {
		t.Fatal("v1.0 dir co-sign attestation failed verification")
	}

	repackedHFV10, err := repackManifestFromHF(context.Background(), hfMock, mV10)
	if err != nil {
		t.Fatalf("repackManifestFromHF v1.0: %v", err)
	}
	attHFV10, err := verifyAndCoSignManifest(mV10, repackedHFV10, "witness-v10-hf", priv)
	if err != nil {
		t.Fatalf("verifyAndCoSignManifest v1.0 hf: %v", err)
	}
	if !manifest.VerifyAttestationWithDigest(attHFV10, digestV10) {
		t.Fatal("v1.0 hf co-sign attestation failed verification")
	}

	// 3. Cross-profile tampering (v1.1 hashes claiming legacy PackingVersion=="") MUST be rejected.
	mWrongProfile := mV11
	mWrongProfile.PackingVersion = ""
	if _, err := repackManifestFromDir(dir, mWrongProfile); err == nil {
		t.Fatal("expected repackManifestFromDir to fail when v1.1 manifest claims v1.0 profile")
	}
	if _, err := verifyAndCoSignManifest(mWrongProfile, repackedDirV10, "witness-bad", priv); err == nil {
		t.Fatal("expected verifyAndCoSignManifest to refuse cross-profile mismatch")
	}

	// 4. Unsupported or non-canonical PackingVersion MUST fail cleanly (rejecting aliases & whitespace).
	for _, badPV := range []string{"2.0", "v1.1", "1.1 ", " 1.1", "1", "v1.0", "1.0 ", " 1.0"} {
		mBadPV := mV11
		mBadPV.PackingVersion = badPV
		if _, err := repackManifestFromDir(dir, mBadPV); err == nil {
			t.Fatalf("expected repackManifestFromDir to reject non-canonical packing_version %q", badPV)
		}
		if _, err := repackManifestFromHF(context.Background(), hfMock, mBadPV); err == nil {
			t.Fatalf("expected repackManifestFromHF to reject non-canonical packing_version %q", badPV)
		}
		if _, err := verifyAndCoSignManifest(mBadPV, repackedDirV11, "witness-bad", priv); err == nil {
			t.Fatalf("expected verifyAndCoSignManifest to reject non-canonical packing_version %q", badPV)
		}
	}

	// 4b. PieceLength <= 0 or non-canonical PieceLength MUST NEVER bypass verification!
	for _, badPL := range []int64{0, -1, -262144, 16384, 1 << 20, 512 << 20} {
		mBadPL := mV11
		mBadPL.PieceLength = badPL
		if _, err := verifyAndCoSignManifest(mBadPL, repackedDirV11, "witness-bad", priv); err == nil {
			t.Fatalf("SECURITY: verifyAndCoSignManifest allowed invalid/non-canonical piece_length=%d", badPL)
		}
		if badPL <= 0 || !torrentpack.IsValidPieceLength(badPL) {
			if _, err := repackManifestFromDir(dir, mBadPL); err == nil {
				t.Fatalf("expected repackManifestFromDir to reject invalid piece_length=%d", badPL)
			}
		}
	}
	// Explicit canonical "1.0" PackingVersion is valid in IsCanonicalManifestPackingVersion.
	if !torrentpack.IsCanonicalManifestPackingVersion("") ||
		!torrentpack.IsCanonicalManifestPackingVersion("1.0") ||
		!torrentpack.IsCanonicalManifestPackingVersion("1.1") ||
		!torrentpack.IsCanonicalManifestPackingVersion("1.2") {
		t.Fatal("IsCanonicalManifestPackingVersion must accept \"\", \"1.0\", \"1.1\", and \"1.2\"")
	}
	for _, nonCanon := range []string{"v1.1", "v1.2", "v1.0", "1", " 1.1", "1.1 ", "1.3", "2.0"} {
		if torrentpack.IsCanonicalManifestPackingVersion(nonCanon) {
			t.Fatalf("IsCanonicalManifestPackingVersion must reject %q", nonCanon)
		}
	}

	// 5. CLI cmdPack defaults to Packing Standard v1.1 and supports --packing-version 1.0 override.
	outV11 := t.TempDir()
	if err := cmdPack([]string{"--dir", dir, "--repo", repoID, "--rev", rev, "--out", outV11}); err != nil {
		t.Fatalf("cmdPack default v1.1 failed: %v", err)
	}
	rawM11, err := os.ReadFile(filepath.Join(outV11, "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0.manifest.v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var parsedM11 manifest.Manifest
	if err := json.Unmarshal(rawM11, &parsedM11); err != nil {
		t.Fatal(err)
	}
	if parsedM11.PackingVersion != "1.1" || parsedM11.InfoHashV2 != "d0ec013e7d72f63c5e181f81e1d0defffdb2a0343fb1d72621c678af412d0815" {
		t.Fatalf("cmdPack default v1.1 mismatch: packing_version=%q ih2=%s", parsedM11.PackingVersion, parsedM11.InfoHashV2)
	}

	outV10 := t.TempDir()
	if err := cmdPack([]string{"--dir", dir, "--repo", repoID, "--rev", rev, "--packing-version", "1.0", "--out", outV10}); err != nil {
		t.Fatalf("cmdPack legacy 1.0 failed: %v", err)
	}
	rawM10, err := os.ReadFile(filepath.Join(outV10, "unsloth--Qwen4-35B-A3B-GGUF@3ef64303abd0.manifest.v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawM10), `"packing_version"`) {
		t.Fatalf("expected legacy v1.0 manifest JSON to omit packing_version, got: %s", string(rawM10))
	}
	var parsedM10 manifest.Manifest
	if err := json.Unmarshal(rawM10, &parsedM10); err != nil {
		t.Fatal(err)
	}
	if parsedM10.InfoHashV2 != packV10.InfoHashV2 {
		t.Fatalf("cmdPack legacy v1.0 infohash mismatch: got=%s want=%s", parsedM10.InfoHashV2, packV10.InfoHashV2)
	}

	if err := cmdPack([]string{"--dir", dir, "--repo", repoID, "--rev", rev, "--packing-version", "9.9", "--out", t.TempDir()}); err == nil {
		t.Fatal("expected cmdPack to reject unsupported --packing-version 9.9")
	}
	if err := cmdIndexHF([]string{"--repo", repoID, "--packing-version", "9.9"}); err == nil {
		t.Fatal("expected cmdIndexHF to reject unsupported --packing-version 9.9")
	}
	if err := cmdWorker([]string{"--packing-version", "9.9"}); err == nil {
		t.Fatal("expected cmdWorker to reject unsupported --packing-version 9.9")
	}
	if err := cmdSeedHFCache([]string{"--packing-version", "9.9", "--dry-run"}); err == nil {
		t.Fatal("expected cmdSeedHFCache to reject unsupported --packing-version 9.9")
	}
}

// co-sign must verify a divergent repo (a piece-aligned and a 0-byte file before the only padded
// file) under both Packing Standard v1.2 and frozen v1.1, where the two rules give different
// torrents, and must refuse a manifest whose hashes come from the other profile.
func TestCoSignDivergentRepoV1_2AndFrozenV1_1RejectsCrossProfile(t *testing.T) {
	rev := "4444444444444444444444444444444444444444"
	repoID := "org/divergent-pads"
	allFiles := map[string][]byte{
		"a.bin": bytes.Repeat([]byte("x"), 262144), // piece-aligned: no pad
		"b.txt": {},                                // 0-byte: no pad
		"c.txt": []byte("hello"),                   // the only padded file
	}
	dir := t.TempDir()
	for rel, content := range allFiles {
		if err := os.WriteFile(filepath.Join(dir, rel), content, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	hfMock := hfclient.NewClient("")
	hfMock.BaseURL = "https://hf.test"
	hfMock.HTTPClient = &http.Client{
		Transport: handlerRoundTripper(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasPrefix(r.URL.Path, "/api/models/"+repoID+"/tree/"):
				var tree []hfclient.TreeEntry
				for p, b := range allFiles {
					sum := sha256.Sum256(b)
					tree = append(tree, hfclient.TreeEntry{Type: "file", Path: p, Size: int64(len(b)), OID: hex.EncodeToString(sum[:])})
				}
				_ = json.NewEncoder(w).Encode(tree)
			case strings.HasPrefix(r.URL.Path, "/"+repoID+"/resolve/"+rev+"/"):
				b, ok := allFiles[strings.TrimPrefix(r.URL.Path, "/"+repoID+"/resolve/"+rev+"/")]
				if !ok {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write(b)
			default:
				http.NotFound(w, r)
			}
		}),
	}
	buildManifest := func(pv string, packRes *torrentpack.PackResult) manifest.Manifest {
		files := make([]manifest.FileEntry, 0, len(packRes.Files))
		for _, pf := range packRes.Files {
			files = append(files, manifest.FileEntry{Path: pf.Path, SizeBytes: pf.SizeBytes, SHA256: pf.SHA256Hex, PiecesRoot: pf.PiecesRootHex})
		}
		return manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			PackingVersion: pv,
			RepoID:         repoID,
			RepoType:       "model",
			Revision:       rev,
			TotalSizeBytes: packRes.TotalBytes,
			PieceLength:    packRes.PieceLength,
			InfoHashV1:     packRes.InfoHashV1,
			InfoHashV2:     packRes.InfoHashV2,
			MagnetURI:      packRes.MagnetURI,
			Files:          files,
			Security:       manifest.AuditSecurity(files),
			CreatedAt:      time.Now().UTC().Truncate(time.Second),
		}
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	packs := map[string]*torrentpack.PackResult{}
	for _, pv := range []string{torrentpack.PackProfileV1_2, torrentpack.PackProfileV1_1} {
		packRes, err := torrentpack.PackDirectory(dir, torrentpack.PackOptions{Name: torrentpack.CanonicalRepoName(repoID, rev), Profile: pv})
		if err != nil {
			t.Fatalf("PackDirectory %s: %v", pv, err)
		}
		packs[pv] = packRes
	}
	if packs["1.2"].InfoHashV2 == packs["1.1"].InfoHashV2 {
		t.Fatalf("fixture must diverge between v1.2 and v1.1, both gave %s", packs["1.2"].InfoHashV2)
	}

	// 1. Each profile co-signs its own manifest, from the local dir and from Hugging Face.
	for _, pv := range []string{torrentpack.PackProfileV1_2, torrentpack.PackProfileV1_1} {
		m := buildManifest(pv, packs[pv])
		digest, _ := m.CanonicalDigest()
		repackedDir, err := repackManifestFromDir(dir, m)
		if err != nil {
			t.Fatalf("repackManifestFromDir %s: %v", pv, err)
		}
		att, err := verifyAndCoSignManifest(m, repackedDir, "witness-dir", priv)
		if err != nil || !manifest.VerifyAttestationWithDigest(att, digest) {
			t.Fatalf("v%s dir co-sign: err=%v att=%+v", pv, err, att)
		}
		repackedHF, err := repackManifestFromHF(context.Background(), hfMock, m)
		if err != nil {
			t.Fatalf("repackManifestFromHF %s: %v", pv, err)
		}
		att, err = verifyAndCoSignManifest(m, repackedHF, "witness-hf", priv)
		if err != nil || !manifest.VerifyAttestationWithDigest(att, digest) {
			t.Fatalf("v%s hf co-sign: err=%v att=%+v", pv, err, att)
		}
	}

	// 2. Hashes of one profile under the other's packing_version must be refused.
	for _, tc := range []struct{ hashesFrom, claimed string }{
		{torrentpack.PackProfileV1_2, torrentpack.PackProfileV1_1},
		{torrentpack.PackProfileV1_1, torrentpack.PackProfileV1_2},
	} {
		m := buildManifest(tc.claimed, packs[tc.hashesFrom])
		repacked, err := repackManifestFromDir(dir, m)
		if err != nil {
			t.Fatalf("repackManifestFromDir (v%s hashes as %q): %v", tc.hashesFrom, tc.claimed, err)
		}
		if _, err := verifyAndCoSignManifest(m, repacked, "witness-dir", priv); err == nil {
			t.Fatalf("co-sign accepted v%s hashes under packing_version %q", tc.hashesFrom, tc.claimed)
		}
	}
}

func TestCmdCoSignValidatesRepoIDAndTypeUpfront(t *testing.T) {
	for _, badRepo := range []string{"../evil", "bad..repo", "org/repo/extra", "org/.."} {
		err := cmdCoSign([]string{badRepo, "--sign-key", "/nonexistent", "--witness-id", "w1"})
		if err == nil || !strings.Contains(err.Error(), "invalid repo_id") {
			t.Fatalf("expected cmdCoSign to reject invalid repo_id %q upfront, got %v", badRepo, err)
		}
	}
	err := cmdCoSign([]string{"Qwen/Qwen3-0.6B-FP8", "--type", "space", "--sign-key", "/nonexistent", "--witness-id", "w1"})
	if err == nil || !strings.Contains(err.Error(), "invalid --type") {
		t.Fatalf("expected cmdCoSign to reject invalid --type upfront, got %v", err)
	}
}
