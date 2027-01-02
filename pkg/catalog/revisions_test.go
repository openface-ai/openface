package catalog

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func makeRevisionPackAndManifest(
	t *testing.T,
	repoID, rev string,
	files map[string][]byte,
	witnessID string,
	priv []byte,
) (manifest.Manifest, *torrentpack.PackResult) {
	t.Helper()
	specs := make([]torrentpack.FileSpec, 0, len(files))
	fileEntries := make([]manifest.FileEntry, 0, len(files))
	for p, data := range files {
		d := append([]byte(nil), data...)
		sum := sha256.Sum256(d)
		specs = append(specs, torrentpack.FileSpec{
			RelPath: p,
			Size:    int64(len(d)),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(d)), nil
			},
		})
		fileEntries = append(fileEntries, manifest.FileEntry{
			Path:      p,
			SizeBytes: int64(len(d)),
			SHA256:    hex.EncodeToString(sum[:]),
			Format:    manifest.DetectFormat(p),
		})
	}
	sort.Slice(fileEntries, func(i, j int) bool { return fileEntries[i].Path < fileEntries[j].Path })
	sort.Slice(specs, func(i, j int) bool { return specs[i].RelPath < specs[j].RelPath })
	pack, err := torrentpack.PackStream(specs, torrentpack.PackOptions{
		Name:    strings.ReplaceAll(repoID, "/", "--") + "@" + rev,
		Profile: torrentpack.PackProfileV1_1,
	})
	if err != nil {
		t.Fatalf("PackStream(%s@%s): %v", repoID, rev, err)
	}
	m := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		PackingVersion: torrentpack.PackProfileV1_1,
		RepoID:         repoID,
		RepoType:       "model",
		Revision:       rev,
		License:        "apache-2.0",
		Tier:           0,
		Summary:        "Test model " + repoID,
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		Files:          fileEntries,
		Security:       manifest.AuditSecurity(fileEntries),
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}
	if len(priv) > 0 {
		if err := m.Sign(witnessID, priv); err != nil {
			t.Fatalf("m.Sign(%s): %v", witnessID, err)
		}
	}
	return m, pack
}

func TestPathClassificationHelpers(t *testing.T) {
	weights := []string{
		"model.safetensors",
		"shards/model-00001-of-00004.SAFETENSORS",
		"Q4_K_M/model-Q4_K_M.gguf",
		"pytorch_model.bin",
		"adapter.pt",
		"weights.pth",
		"model.ckpt",
		"model.onnx",
		"flax_model.msgpack",
		"tf_model.h5",
		"data/train-00000.parquet",
		"weights.strata",
		"coreml.mlmodel",
		"rust_model.ot",
		"mobile.tflite",
		"saved_model.pb",
	}
	for _, p := range weights {
		if !IsWeightFilePath(p) {
			t.Errorf("IsWeightFilePath(%q) = false, want true", p)
		}
	}
	nonWeights := []string{
		"",
		".gitattributes",
		".gitignore",
		".safetensors",
		".bin",
		"training_args.bin",
		"config.json",
		"tokenizer.json",
		"tokenizer.model",
		"README.md",
		"vocab.txt",
		"chat_template.jinja",
	}
	for _, p := range nonWeights {
		if IsWeightFilePath(p) {
			t.Errorf("IsWeightFilePath(%q) = true, want false", p)
		}
	}

	docs := []string{
		"README",
		"README.md",
		"README_zh.md",
		"LICENSE",
		"LICENSE.txt",
		"LICENSE-MIT",
		"NOTICE",
		"AUTHORS",
		"CITATION.bib",
		"MODEL_CARD.md",
		"USE_POLICY.md",
		"ACCEPTABLE_USE_POLICY.md",
		".gitattributes",
		".gitignore",
		"docs/guide.markdown",
		"notes.txt",
		"docs/intro.rst",
		"assets/logo.png",
		"assets/arch.jpg",
		"assets/banner.jpeg",
		"assets/chart.webp",
		"assets/diagram.svg",
		"assets/demo.gif",
		"paper.pdf",
		"assets/preview.avif",
	}
	for _, p := range docs {
		if !IsDocsOnlyFilePath(p) {
			t.Errorf("IsDocsOnlyFilePath(%q) = false, want true", p)
		}
	}
	nonDocs := []string{
		"vocab.txt",
		"merges.txt",
		"tokenizer.txt",
		"tokenizer_vocab.txt",
		"requirements.txt",
		"requirements-dev.txt",
		"config.json",
		"chat_template.jinja",
		"generation_config.json",
		"README.py",
		"LICENSE.sh",
		"MODEL_CARD.safetensors",
		"README.pkl",
	}
	for _, p := range nonDocs {
		if IsDocsOnlyFilePath(p) {
			t.Errorf("IsDocsOnlyFilePath(%q) = true, want false", p)
		}
	}

	unsafe := []string{
		"modeling_evil.py",
		"__pycache__/mod.pyc",
		"mod.pyo",
		"payload.pkl",
		"payload.pickle",
		"payload.pkl.gz",
		"weights.pt",
		"weights.pth",
		"weights.ckpt",
		"model.joblib",
		"model.dill",
		"pytorch_model.bin",
		"install.sh",
		"run.bash",
		"setup.zsh",
		"run.bat",
		"run.cmd",
		"drop.ps1",
		"bin.exe",
		"libnative.so",
		"libnative.so.1.2",
		"native.dll",
		"native.dylib",
		"pkg-1.0-py3-none-any.whl",
		"script.sh.tar.gz",
		"evil.py::$DATA",
		"evil.sh.",
		"README.md\x00evil.py",
	}
	for _, p := range unsafe {
		if !IsUnsafeCodeOrPicklePath(p) {
			t.Errorf("IsUnsafeCodeOrPicklePath(%q) = false, want true", p)
		}
	}
	safe := []string{
		"model.safetensors",
		"model-Q4_K_M.gguf",
		"config.json",
		"tokenizer.json",
		"chat_template.jinja",
		"README.md",
		"vocab.txt",
		"data/train-00000.parquet",
	}
	for _, p := range safe {
		if IsUnsafeCodeOrPicklePath(p) {
			t.Errorf("IsUnsafeCodeOrPicklePath(%q) = true, want false", p)
		}
	}
}

func TestClassifyUpstreamDiffAllFiveClasses(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	rev1 := strings.Repeat("1", 40)
	rev2 := strings.Repeat("2", 40)
	wSHA := sha256Hex("weights-v1")
	wSHA2 := sha256Hex("weights-v2")
	cfgSHA := sha256Hex("config-v1")

	baseManifest := manifest.Manifest{
		RepoID:         "org/Inkling-2-Mini",
		RepoType:       "model",
		PackingVersion: torrentpack.PackProfileV1_1,
		Revision:       rev1,
		TotalSizeBytes: 10_000_000_000 + 2000 + 1000,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000, SHA256: sha256Hex("readme-v1")},
		},
	}

	// 1. docs_only: README edit (+ benign .gitattributes excluded under v1.1) -> SafeAutoRefresh=false
	dsDocs := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1250},
		{Path: ".gitattributes", SizeBytes: 120},
	}, rev2, "Update README\nwith\tbenchmarks", "2026-12-17T09:30:00Z", now)
	if dsDocs.Class != DriftDocsOnly || dsDocs.SafeAutoRefresh || dsDocs.SoftDeleteSuspected {
		t.Fatalf("docs_only mismatch: %+v", dsDocs)
	}
	if dsDocs.ModifiedFiles != 1 || dsDocs.AddedFiles != 0 || len(dsDocs.SampleChanged) != 1 || dsDocs.SampleChanged[0] != "README.md" {
		t.Fatalf("expected only README.md changed (skipping v1.1 .gitattributes), got %+v", dsDocs)
	}
	if strings.ContainsAny(dsDocs.CommitTitle, "\r\n\t") || dsDocs.CommitTitle != "Update README with benchmarks" {
		t.Fatalf("CommitTitle not sanitized cleanly: %q", dsDocs.CommitTitle)
	}

	// 1b. Zero byte/hash diff commit (1-byte same-length README tweak without Modified flag) -> docs_only
	dsZeroDiff := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Fix typo in README", "2026-12-17T09:31:00Z", now)
	if dsZeroDiff.Class != DriftDocsOnly || dsZeroDiff.SafeAutoRefresh {
		t.Fatalf("expected zero-size-diff commit to classify docs_only (no swarm churn), got %+v", dsZeroDiff)
	}

	// 2. config_fix: config.json modified + chat_template.jinja added -> SafeAutoRefresh=true
	dsCfg := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2050},
		{Path: "chat_template.jinja", SizeBytes: 640},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Fix chat template", "2026-12-17T09:35:00Z", now)
	if dsCfg.Class != DriftConfigFix || !dsCfg.SafeAutoRefresh || dsCfg.SoftDeleteSuspected {
		t.Fatalf("config_fix mismatch: %+v", dsCfg)
	}
	if dsCfg.AddedFiles != 1 || dsCfg.ModifiedFiles != 1 {
		t.Fatalf("config_fix counts mismatch: %+v", dsCfg)
	}

	// 2b. Same-byte-length config.json edit signaled via UpstreamTreeFile.Modified -> config_fix
	dsSameLenCfg := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, Modified: true},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Fix rope_theta digit", "2026-12-17T09:36:00Z", now)
	if dsSameLenCfg.Class != DriftConfigFix || !dsSameLenCfg.SafeAutoRefresh || dsSameLenCfg.ModifiedFiles != 1 {
		t.Fatalf("same-length Modified=true config_fix mismatch: %+v", dsSameLenCfg)
	}

	// 2c. vocab.txt added -> config_fix (NOT docs_only!)
	dsVocab := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
		{Path: "vocab.txt", SizeBytes: 50000},
	}, rev2, "Add vocab.txt", "2026-12-17T09:37:00Z", now)
	if dsVocab.Class != DriftConfigFix || !dsVocab.SafeAutoRefresh {
		t.Fatalf("vocab.txt must classify config_fix, got %+v", dsVocab)
	}

	// 3. weights_added: new GGUF quant added -> SafeAutoRefresh=true
	dsAddedW := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "model-Q4_K_M.gguf", SizeBytes: 4_500_000_000, SHA256: sha256Hex("q4")},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1100},
	}, rev2, "Upload Q4_K_M GGUF", "2026-12-17T09:40:00Z", now)
	if dsAddedW.Class != DriftWeightsAdded || !dsAddedW.SafeAutoRefresh || dsAddedW.AddedWeights != 1 || dsAddedW.SizeDeltaBytes != 4_500_000_100 {
		t.Fatalf("weights_added mismatch: %+v", dsAddedW)
	}

	// 4. weights_modified: .safetensors SHA-256 changed (same size) -> SafeAutoRefresh=false
	dsModW := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA2},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Re-upload weights", "2026-12-17T09:45:00Z", now)
	if dsModW.Class != DriftWeightsModified || dsModW.SafeAutoRefresh || dsModW.SoftDeleteSuspected || dsModW.ModifiedWeights != 1 {
		t.Fatalf("weights_modified mismatch: %+v", dsModW)
	}

	// 4b. Pre-existing .bin in archived manifest is NOT flagged as NewUnsafeFiles on doc edit or weight edit.
	legacyBinManifest := manifest.Manifest{
		RepoID:         "org/LegacyBin",
		RepoType:       "model",
		Revision:       rev1,
		TotalSizeBytes: 5_000_000_000 + 1000,
		Files: []manifest.FileEntry{
			{Path: "pytorch_model.bin", SizeBytes: 5_000_000_000, SHA256: wSHA},
			{Path: "README.md", SizeBytes: 1000},
		},
	}
	dsLegacyDocs := ClassifyUpstreamDiff(legacyBinManifest, []UpstreamTreeFile{
		{Path: "pytorch_model.bin", SizeBytes: 5_000_000_000, SHA256: wSHA},
		{Path: "README.md", SizeBytes: 1200},
	}, rev2, "Docs update", "2026-12-17T09:46:00Z", now)
	if dsLegacyDocs.Class != DriftDocsOnly || len(dsLegacyDocs.NewUnsafeFiles) != 0 {
		t.Fatalf("existing .bin must not be flagged as new unsafe file: %+v", dsLegacyDocs)
	}
	dsLegacyMod := ClassifyUpstreamDiff(legacyBinManifest, []UpstreamTreeFile{
		{Path: "pytorch_model.bin", SizeBytes: 5_000_000_000, SHA256: wSHA2},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Modify bin", "2026-12-17T09:47:00Z", now)
	if dsLegacyMod.Class != DriftWeightsModified || len(dsLegacyMod.NewUnsafeFiles) != 0 || dsLegacyMod.SafeAutoRefresh {
		t.Fatalf("modified existing .bin should be weights_modified without NewUnsafeFiles: %+v", dsLegacyMod)
	}

	// 5a. destructive_or_unsafe: new modeling_evil.py added (even with new GGUF) -> highest risk wins!
	dsEvilPy := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "model-Q4_K_M.gguf", SizeBytes: 4_500_000_000},
		{Path: "modeling_evil.py", SizeBytes: 512},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Add custom modeling", "2026-12-17T09:50:00Z", now)
	if dsEvilPy.Class != DriftDestructiveOrUnsafe || dsEvilPy.SafeAutoRefresh || dsEvilPy.SoftDeleteSuspected {
		t.Fatalf("new .py mismatch: %+v", dsEvilPy)
	}
	if len(dsEvilPy.NewUnsafeFiles) != 1 || dsEvilPy.NewUnsafeFiles[0] != "modeling_evil.py" {
		t.Fatalf("expected NewUnsafeFiles=[modeling_evil.py], got %+v", dsEvilPy.NewUnsafeFiles)
	}

	// 5b. destructive_or_unsafe: new .pkl file added
	dsPkl := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "payload.pkl", SizeBytes: 4096},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Add pickle", "2026-12-17T09:51:00Z", now)
	if dsPkl.Class != DriftDestructiveOrUnsafe || dsPkl.SafeAutoRefresh || len(dsPkl.NewUnsafeFiles) != 1 || dsPkl.NewUnsafeFiles[0] != "payload.pkl" {
		t.Fatalf("new .pkl mismatch: %+v", dsPkl)
	}

	// 5c. destructive_or_unsafe: weight file deleted -> SoftDeleteSuspected=true
	dsDelW := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Remove weights", "2026-12-17T09:52:00Z", now)
	if dsDelW.Class != DriftDestructiveOrUnsafe || dsDelW.SafeAutoRefresh || !dsDelW.SoftDeleteSuspected || dsDelW.RemovedWeights != 1 {
		t.Fatalf("removed weight mismatch: %+v", dsDelW)
	}

	// 5d. destructive_or_unsafe: >25% soft-delete blanking of weight file in place -> SoftDeleteSuspected=true
	dsBlank := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 1024, SHA256: sha256Hex("blanked")},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Empty repo", "2026-12-17T09:53:00Z", now)
	if dsBlank.Class != DriftDestructiveOrUnsafe || dsBlank.SafeAutoRefresh || !dsBlank.SoftDeleteSuspected {
		t.Fatalf("soft-delete >25%% size drop mismatch: %+v", dsBlank)
	}

	// 5e. destructive_or_unsafe: empty upstream tree -> SoftDeleteSuspected=true
	dsEmpty := ClassifyUpstreamDiff(baseManifest, nil, rev2, "Wipe repo", "2026-12-17T09:54:00Z", now)
	if dsEmpty.Class != DriftDestructiveOrUnsafe || dsEmpty.SafeAutoRefresh || !dsEmpty.SoftDeleteSuspected || dsEmpty.RemovedFiles != 3 {
		t.Fatalf("empty upstream tree mismatch: %+v", dsEmpty)
	}

	// 5f. Modifying an existing .py file must NOT auto-refresh!
	pyManifest := manifest.Manifest{
		RepoID:         "org/CustomCode",
		RepoType:       "model",
		Revision:       rev1,
		TotalSizeBytes: 5_000_000_000 + 2048,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 5_000_000_000, SHA256: wSHA},
			{Path: "modeling_custom.py", SizeBytes: 2048, SHA256: sha256Hex("py-v1")},
		},
	}
	dsModPy := ClassifyUpstreamDiff(pyManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 5_000_000_000, SHA256: wSHA},
		{Path: "modeling_custom.py", SizeBytes: 2200},
	}, rev2, "Edit python code", "2026-12-17T09:55:00Z", now)
	if dsModPy.Class != DriftDestructiveOrUnsafe || dsModPy.SafeAutoRefresh {
		t.Fatalf("modifying existing .py must classify destructive_or_unsafe with SafeAutoRefresh=false, got %+v", dsModPy)
	}

	// Sanitization truncation caps: CommitTitle <= 140 runes, CommitDate <= 40 runes, SampleChanged/NewUnsafeFiles <= 10.
	longTitle := strings.Repeat("🚀", 200)
	longDate := strings.Repeat("9", 80)
	manyUnsafe := make([]UpstreamTreeFile, 0, 20)
	manyUnsafe = append(manyUnsafe, UpstreamTreeFile{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA})
	for i := 0; i < 15; i++ {
		manyUnsafe = append(manyUnsafe, UpstreamTreeFile{Path: fmt.Sprintf("evil_%02d.py", i), SizeBytes: 10})
	}
	dsCap := ClassifyUpstreamDiff(baseManifest, manyUnsafe, rev2, longTitle, longDate, now)
	if len([]rune(dsCap.CommitTitle)) != 140 {
		t.Fatalf("expected CommitTitle truncated to 140 runes, got %d", len([]rune(dsCap.CommitTitle)))
	}
	if len([]rune(dsCap.CommitDate)) != 40 {
		t.Fatalf("expected CommitDate truncated to 40 runes, got %d", len([]rune(dsCap.CommitDate)))
	}
	if len(dsCap.NewUnsafeFiles) != 10 || len(dsCap.SampleChanged) != 10 {
		t.Fatalf("expected NewUnsafeFiles & SampleChanged capped at 10, got unsafe=%d sample=%d", len(dsCap.NewUnsafeFiles), len(dsCap.SampleChanged))
	}
}

// Packing Standard v1.2 keeps v1.1's file exclusions, so a "1.2" archive must skip
// .gitattributes and dotfiles upstream exactly like "1.1" does; a legacy v1.0 archive
// counts them.
func TestClassifyUpstreamDiffPackingV1_2UsesV1_1Exclusions(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	rev1 := strings.Repeat("1", 40)
	rev2 := strings.Repeat("2", 40)
	wSHA := sha256Hex("weights-v1")
	cfgSHA := sha256Hex("config-v1")
	upstream := []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1250},
		{Path: ".gitattributes", SizeBytes: 120},
	}
	for _, tc := range []struct {
		pv        string
		wantAdded int
	}{
		{torrentpack.PackProfileV1_2, 0},
		{torrentpack.PackProfileV1_1, 0},
		{"", 1},
	} {
		archived := manifest.Manifest{
			RepoID:         "org/Inkling-2-Mini",
			RepoType:       "model",
			PackingVersion: tc.pv,
			Revision:       rev1,
			TotalSizeBytes: 10_000_000_000 + 2000 + 1000,
			Files: []manifest.FileEntry{
				{Path: "model.safetensors", SizeBytes: 10_000_000_000, SHA256: wSHA},
				{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
				{Path: "README.md", SizeBytes: 1000, SHA256: sha256Hex("readme-v1")},
			},
		}
		ds := ClassifyUpstreamDiff(archived, upstream, rev2, "Update README", "2026-12-17T09:30:00Z", now)
		if ds.AddedFiles != tc.wantAdded || ds.ModifiedFiles != 1 {
			t.Fatalf("packing_version %q: added=%d modified=%d, want added=%d modified=1 (%+v)",
				tc.pv, ds.AddedFiles, ds.ModifiedFiles, tc.wantAdded, ds)
		}
		if tc.pv != "" && (ds.Class != DriftDocsOnly || len(ds.SampleChanged) != 1 || ds.SampleChanged[0] != "README.md") {
			t.Fatalf("packing_version %q: expected docs_only with only README.md changed, got %+v", tc.pv, ds)
		}
	}
}

func TestComputeManifestDiff(t *testing.T) {
	w1 := sha256Hex("w1")
	w2 := sha256Hex("w2")
	oldM := manifest.Manifest{
		Revision:       strings.Repeat("a", 40),
		TotalSizeBytes: 1000 + 200,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 1000, SHA256: w1},
			{Path: "config.json", SizeBytes: 200, SHA256: sha256Hex("c1")},
		},
	}
	newM := manifest.Manifest{
		Revision:       strings.Repeat("b", 40),
		TotalSizeBytes: 1000 + 250 + 500,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 1000, SHA256: w2},
			{Path: "config.json", SizeBytes: 250, SHA256: sha256Hex("c2")},
			{Path: "extra.gguf", SizeBytes: 500, SHA256: sha256Hex("g1")},
		},
	}
	cls, diff := ComputeManifestDiff(oldM, newM)
	if cls != DriftWeightsModified {
		t.Fatalf("expected DriftWeightsModified, got %q", cls)
	}
	if diff.AddedFiles != 1 || diff.ModifiedFiles != 2 || diff.RemovedFiles != 0 || diff.AddedBytes != 550 || diff.RemovedBytes != 0 {
		t.Fatalf("unexpected diff: %+v", diff)
	}
	if diff.Summary == "" || len(diff.SampleChanged) != 3 {
		t.Fatalf("expected summary and 3 sample paths, got %+v", diff)
	}
}

func TestUpsertManifestAppendOnlyRevisionsLookupAndHeartbeats(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}

	rev1 := "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	rev2 := "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	rev3 := "3333333ccccccccccccccccccccccccccccccccc"

	m1, pack1 := makeRevisionPackAndManifest(t, "Qwen/Immutable-7B", rev1, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("A"), 2048),
		"config.json":       []byte(`{"v":1}`),
		"README.md":         []byte("# v1"),
	}, "witness-1", priv)

	e1, err := store.UpsertManifest(m1, pack1.TorrentBytes)
	if err != nil {
		t.Fatalf("Upsert v1: %v", err)
	}
	if e1.RevisionCount != 0 || len(e1.Revisions) != 0 {
		t.Fatalf("expected 0 revision history on first upload, got count=%d len=%d", e1.RevisionCount, len(e1.Revisions))
	}

	// Seed v1 with one peer and record upstream drift toward rev2.
	store.RecordHeartbeatFromSource("peer-v1-a", "eu-west", "203.0.113.10", []string{pack1.InfoHashV2}, nil)
	m1WeightSHA := ""
	for _, f := range m1.Files {
		if f.Path == "model.safetensors" {
			m1WeightSHA = f.SHA256
		}
	}
	driftToRev2 := ClassifyUpstreamDiff(m1, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 2048, SHA256: m1WeightSHA},
		{Path: "config.json", SizeBytes: 18},
		{Path: "README.md", SizeBytes: 4},
	}, rev2, "Fix config", "2026-12-17T10:00:00Z", time.Now().UTC())
	if !store.RecordUpstreamDriftSummary("model", "Qwen/Immutable-7B", driftToRev2) {
		t.Fatal("expected RecordUpstreamDriftSummary to report changed=true")
	}

	// Upsert v2 (config_fix): must archive v1, keep v1 .torrent blob, and clear Drift since catalog caught up to rev2!
	m2, pack2 := makeRevisionPackAndManifest(t, "Qwen/Immutable-7B", rev2, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("A"), 2048),
		"config.json":       []byte(`{"v":2,"fix":true}`),
		"README.md":         []byte("# v1"),
	}, "witness-1", priv)

	e2, err := store.UpsertManifest(m2, pack2.TorrentBytes)
	if err != nil {
		t.Fatalf("Upsert v2: %v", err)
	}
	if e2.RevisionCount != 2 || len(e2.Revisions) != 1 {
		t.Fatalf("expected RevisionCount=2 len(Revisions)=1, got count=%d len=%d", e2.RevisionCount, len(e2.Revisions))
	}
	if e2.Drift != nil || e2.UpstreamAhead {
		t.Fatalf("expected Drift & UpstreamAhead cleared after catching up to rev2, got drift=%+v ahead=%v", e2.Drift, e2.UpstreamAhead)
	}
	if e2.Revisions[0].DriftClass != DriftConfigFix || e2.Revisions[0].Diff == nil || e2.Revisions[0].Diff.ModifiedFiles != 1 {
		t.Fatalf("expected v1 archived diff DriftConfigFix, got class=%q diff=%+v", e2.Revisions[0].DriftClass, e2.Revisions[0].Diff)
	}

	// Upsert v3 (weights_added): archives v2 alongside v1.
	m3, pack3 := makeRevisionPackAndManifest(t, "Qwen/Immutable-7B", rev3, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("A"), 2048),
		"model-Q4.gguf":     bytes.Repeat([]byte("G"), 1024),
		"config.json":       []byte(`{"v":2,"fix":true}`),
		"README.md":         []byte("# v1"),
	}, "witness-1", priv)
	e3, err := store.UpsertManifest(m3, pack3.TorrentBytes)
	if err != nil {
		t.Fatalf("Upsert v3: %v", err)
	}
	if e3.RevisionCount != 3 || len(e3.Revisions) != 2 {
		t.Fatalf("expected RevisionCount=3 len(Revisions)=2, got count=%d len=%d", e3.RevisionCount, len(e3.Revisions))
	}

	// All three .torrent blobs must remain on disk and downloadable via HasTorrent / TorrentBytes!
	for name, pack := range map[string]*torrentpack.PackResult{"v1": pack1, "v2": pack2, "v3": pack3} {
		if !store.HasTorrent(pack.InfoHashV2) {
			t.Fatalf("expected HasTorrent(%s)=true", name)
		}
		gotBytes, err := store.TorrentBytes(pack.InfoHashV2)
		if err != nil || !bytes.Equal(gotBytes, pack.TorrentBytes) {
			t.Fatalf("TorrentBytes(%s) mismatch: err=%v len=%d", name, err, len(gotBytes))
		}
	}
	for _, rev := range []string{rev1, rev2, rev3} {
		if !store.HasVerifiedRepo("model", "Qwen/Immutable-7B", rev) {
			t.Fatalf("expected HasVerifiedRepo=true for archived/active revision %s", rev)
		}
	}

	// RecordHeartbeat on historical v1 infohash tracks live seeders on v1 WITHOUT changing active v3 seeder count!
	store.RecordHeartbeatFromSource("peer-v1-b", "us-east", "198.51.100.20", []string{pack1.InfoHashV2}, nil)
	curV3, ok := store.Get("model", "Qwen/Immutable-7B")
	if !ok || curV3.SeederCount != 0 {
		t.Fatalf("active v3 seeder count must stay 0 when heartbeats target historical v1, got %d", curV3.SeederCount)
	}

	// GetByInfoHash resolves historical v1 with exact Manifest, VerifiedWitness=1, and SeederCount=2!
	gotByIH, ok := store.GetByInfoHash(pack1.InfoHashV2)
	if !ok {
		t.Fatal("GetByInfoHash(v1) returned not found")
	}
	if gotByIH.Manifest.Revision != rev1 || !gotByIH.HasTorrentBlob || gotByIH.VerifiedWitness != 1 || gotByIH.SeederCount != 2 {
		t.Fatalf("GetByInfoHash(v1) mismatch: rev=%s blob=%v witness=%d seeders=%d",
			gotByIH.Manifest.Revision, gotByIH.HasTorrentBlob, gotByIH.VerifiedWitness, gotByIH.SeederCount)
	}
	if gotByV1, ok := store.GetByInfoHash(pack1.InfoHashV1); !ok || gotByV1.Manifest.InfoHashV2 != pack1.InfoHashV2 {
		t.Fatalf("GetByInfoHash(v1 infohash_v1) mismatch: ok=%v entry=%+v", ok, gotByV1)
	}

	// LookupHeldMeta also returns accurate telemetry for historical v1.
	held := store.LookupHeldMeta([]string{pack1.InfoHashV2, pack3.InfoHashV2})
	if held[pack1.InfoHashV2].SeederCount != 2 || held[pack3.InfoHashV2].SeederCount != 0 {
		t.Fatalf("LookupHeldMeta mismatch: %+v", held)
	}

	// GetRevision resolves current and historical by full SHA (case-insensitive), unique >=7 prefix, and infohash_v2.
	for _, query := range []string{rev1, strings.ToUpper(rev1), rev1[:7], rev1[:12], pack1.InfoHashV2} {
		got, ok := store.GetRevision("model", "Qwen/Immutable-7B", "", query)
		if !ok || got.Manifest.InfoHashV2 != pack1.InfoHashV2 || got.SeederCount != 2 || got.RevisionCount != 3 || len(got.Revisions) != 2 {
			t.Fatalf("GetRevision(%q) mismatch: ok=%v got=%+v", query, ok, got)
		}
	}
	if got, ok := store.GetRevision("model", "Qwen/Immutable-7B", "", rev3[:7]); !ok || got.Manifest.InfoHashV2 != pack3.InfoHashV2 {
		t.Fatalf("GetRevision(current prefix) failed: ok=%v", ok)
	}
	// Reject too-short (<7) prefix.
	if _, ok := store.GetRevision("model", "Qwen/Immutable-7B", "", rev1[:6]); ok {
		t.Fatal("expected GetRevision to reject <7-char prefix")
	}

	// ListRevisions returns Current first, then archived newest-to-oldest (v3, v2, v1 Genesis).
	// Each transition's DriftClass/Diff appears ONCE on its superseded archived row (not duplicated on Current).
	summaries, _, ok := store.ListRevisions("model", "Qwen/Immutable-7B", "")
	if !ok || len(summaries) != 3 {
		t.Fatalf("ListRevisions mismatch: ok=%v len=%d", ok, len(summaries))
	}
	if !summaries[0].Current || summaries[0].Revision != rev3 || summaries[0].DriftClass != "" || summaries[0].Diff != nil {
		t.Fatalf("summaries[0] should be Current v3 without duplicated transition diff: %+v", summaries[0])
	}
	if summaries[1].Current || summaries[1].Revision != rev2 || summaries[1].DriftClass != DriftWeightsAdded || summaries[1].Diff == nil {
		t.Fatalf("summaries[1] should be archived v2 with DriftWeightsAdded diff: %+v", summaries[1])
	}
	if summaries[2].Current || summaries[2].Revision != rev1 || summaries[2].DriftClass != DriftConfigFix || summaries[2].SeederCount != 2 {
		t.Fatalf("summaries[2] should be Genesis v1 with DriftConfigFix and 2 seeders: %+v", summaries[2])
	}

	// Ambiguous >=7-char prefix MUST be rejected by both GetRevision and PromoteRevision!
	ambigRevA := "abcdef1200000000000000000000000000000001"
	ambigRevB := "abcdef1200000000000000000000000000000002"
	mA, pA := makeRevisionPackAndManifest(t, "Qwen/Ambig", ambigRevA, map[string][]byte{"model.safetensors": []byte("1111")}, "w", priv)
	mB, pB := makeRevisionPackAndManifest(t, "Qwen/Ambig", ambigRevB, map[string][]byte{"model.safetensors": []byte("2222")}, "w", priv)
	if _, err := store.UpsertManifest(mA, pA.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(mB, pB.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.GetRevision("model", "Qwen/Ambig", "", "abcdef12"); ok {
		t.Fatal("expected GetRevision to reject ambiguous prefix")
	}
	if _, err := store.PromoteRevision("model", "Qwen/Ambig", "", "abcdef12"); !errors.Is(err, ErrRevisionAmbiguous) {
		t.Fatalf("expected ErrRevisionAmbiguous from PromoteRevision, got %v", err)
	}
}

func TestPromoteRevisionRollbackPreservesWitnessesAndBlobs(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv1, _ := manifest.GenerateKeypair()
	_, priv2, _ := manifest.GenerateKeypair()

	rev1 := "aaaaaaa111111111111111111111111111111111"
	rev2 := "bbbbbbb222222222222222222222222222222222"

	m1, pack1 := makeRevisionPackAndManifest(t, "org/RollbackModel", rev1, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("1"), 1024),
	}, "witness-alpha", priv1)
	m2, pack2 := makeRevisionPackAndManifest(t, "org/RollbackModel", rev2, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("2"), 1024),
	}, "witness-beta", priv2)

	if _, err := store.UpsertManifest(m1, pack1.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(m2, pack2.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	store.RecordHeartbeatFromSource("seed-1", "eu", "203.0.113.1", []string{pack1.InfoHashV2}, nil)
	store.RecordHeartbeatFromSource("seed-2", "us", "198.51.100.2", []string{pack1.InfoHashV2, pack2.InfoHashV2}, nil)

	// Promote v1 back to active using 7-char prefix.
	promoted, err := store.PromoteRevision("model", "org/RollbackModel", "", rev1[:7])
	if err != nil {
		t.Fatalf("PromoteRevision(v1): %v", err)
	}
	if promoted.Manifest.InfoHashV2 != pack1.InfoHashV2 || promoted.Manifest.Revision != rev1 {
		t.Fatalf("expected v1 active after promotion, got %s (%s)", promoted.Manifest.Revision, promoted.Manifest.InfoHashV2)
	}
	if promoted.VerifiedWitness != 1 || promoted.Manifest.VerifiedWitnessCount() != 1 {
		t.Fatalf("expected v1 Ed25519 witness attestation preserved, got %d", promoted.VerifiedWitness)
	}
	if promoted.SeederCount != 2 {
		t.Fatalf("expected promoted v1 to reflect 2 active seeders, got %d", promoted.SeederCount)
	}
	if len(promoted.Revisions) != 1 || promoted.Revisions[0].Manifest.InfoHashV2 != pack2.InfoHashV2 {
		t.Fatalf("expected displaced v2 preserved in Revisions, got %+v", promoted.Revisions)
	}
	if promoted.Revisions[0].VerifiedWitness != 1 || promoted.Revisions[0].Manifest.VerifiedWitnessCount() != 1 {
		t.Fatalf("expected displaced v2 Ed25519 witness preserved, got %d", promoted.Revisions[0].VerifiedWitness)
	}
	if promoted.Revisions[0].SeederCount != 1 {
		t.Fatalf("expected displaced v2 seeder count = 1, got %d", promoted.Revisions[0].SeederCount)
	}
	if !store.HasTorrent(pack1.InfoHashV2) || !store.HasTorrent(pack2.InfoHashV2) {
		t.Fatal("expected BOTH v1 and v2 .torrent blobs preserved on disk after PromoteRevision")
	}

	// Idempotent promotion of already-active revision succeeds cleanly with no duplication.
	same, err := store.PromoteRevision("model", "org/RollbackModel", "", rev1)
	if err != nil || same.Manifest.InfoHashV2 != pack1.InfoHashV2 || len(same.Revisions) != 1 {
		t.Fatalf("idempotent PromoteRevision failed: err=%v entry=%+v", err, same)
	}

	// Missing revision returns ErrRevisionNotFound.
	if _, err := store.PromoteRevision("model", "org/RollbackModel", "", "deadbeef"); !errors.Is(err, ErrRevisionNotFound) {
		t.Fatalf("expected ErrRevisionNotFound, got %v", err)
	}
}

func TestMaxArchivedRevisionsPreservesGenesisAndGCsMiddle(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, _ := manifest.GenerateKeypair()

	const totalUploads = MaxArchivedRevisions + 3 // 35 total -> active rev34 + 32 archived (Genesis rev0 + rev3..rev33), evicting rev1 & rev2
	hashes := make([]string, totalUploads)
	revs := make([]string, totalUploads)

	for i := 0; i < totalUploads; i++ {
		rev := fmt.Sprintf("%040x", i+1)
		revs[i] = rev
		m, pack := makeRevisionPackAndManifest(t, "org/GenesisCap", rev, map[string][]byte{
			"model.safetensors": []byte(fmt.Sprintf("weights-version-%03d", i)),
		}, "witness-cap", priv)
		hashes[i] = pack.InfoHashV2
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
			t.Fatalf("Upsert #%d: %v", i, err)
		}
		store.RecordHeartbeatFromSource(fmt.Sprintf("peer-%d", i), "eu", "", []string{pack.InfoHashV2}, nil)
	}

	cur, ok := store.Get("model", "org/GenesisCap")
	if !ok {
		t.Fatal("expected entry to exist")
	}
	if cur.Manifest.InfoHashV2 != hashes[totalUploads-1] {
		t.Fatalf("expected active rev=%d, got %s", totalUploads-1, cur.Manifest.InfoHashV2)
	}
	if len(cur.Revisions) != MaxArchivedRevisions || cur.RevisionCount != MaxArchivedRevisions+1 {
		t.Fatalf("expected %d archived revisions (count=%d), got %d (count=%d)",
			MaxArchivedRevisions, MaxArchivedRevisions+1, len(cur.Revisions), cur.RevisionCount)
	}
	// Index 0 MUST be Genesis (rev0)!
	if cur.Revisions[0].Manifest.InfoHashV2 != hashes[0] || cur.Revisions[0].Manifest.Revision != revs[0] {
		t.Fatalf("Genesis revision was NOT preserved at Revisions[0]: got %s want %s",
			cur.Revisions[0].Manifest.Revision, revs[0])
	}
	// Index 1 MUST be rev3 (rev1 and rev2 evicted)!
	if cur.Revisions[1].Manifest.InfoHashV2 != hashes[3] {
		t.Fatalf("expected Revisions[1] to be rev3 (%s), got %s", hashes[3], cur.Revisions[1].Manifest.InfoHashV2)
	}
	// Genesis .torrent MUST remain on disk!
	if !store.HasTorrent(hashes[0]) {
		t.Fatal("Genesis .torrent blob was evicted from disk")
	}
	// Active and retained tail .torrents MUST remain on disk!
	for i := 3; i < totalUploads; i++ {
		if !store.HasTorrent(hashes[i]) {
			t.Fatalf("retained revision #%d .torrent blob missing", i)
		}
	}
	// Evicted middle revisions rev1 and rev2 MUST have been garbage-collected!
	for _, evictedIdx := range []int{1, 2} {
		if store.HasTorrent(hashes[evictedIdx]) {
			t.Fatalf("expected evicted middle revision #%d .torrent blob to be GC'd", evictedIdx)
		}
		store.hbMu.Lock()
		_, hasHB := store.heartbeats[hashes[evictedIdx]]
		store.hbMu.Unlock()
		if hasHB {
			t.Fatalf("expected evicted middle revision #%d heartbeats to be GC'd", evictedIdx)
		}
	}
}

func TestDeleteCleansUpActiveAndHistoricalRevisions(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, _ := manifest.GenerateKeypair()

	var hashes []string
	for i := 1; i <= 3; i++ {
		rev := fmt.Sprintf("%040x", i)
		m, pack := makeRevisionPackAndManifest(t, "org/TakedownRepo", rev, map[string][]byte{
			"model.safetensors": []byte(fmt.Sprintf("payload-%d", i)),
		}, "w", priv)
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, pack.InfoHashV2)
		store.RecordHeartbeatFromSource(fmt.Sprintf("p-%d", i), "us", "", []string{pack.InfoHashV2}, nil)
	}

	deleted, err := store.Delete("model", "org/TakedownRepo", "")
	if err != nil || !deleted {
		t.Fatalf("Delete failed: deleted=%v err=%v", deleted, err)
	}
	for i, ih := range hashes {
		if store.HasTorrent(ih) {
			t.Fatalf("expected Delete to remove .torrent blob #%d (%s)", i, ih)
		}
		if _, err := os.Stat(store.torrentPath(ih)); !os.IsNotExist(err) {
			t.Fatalf("expected blob #%d deleted from disk, stat err=%v", i, err)
		}
		if _, ok := store.GetByInfoHash(ih); ok {
			t.Fatalf("expected GetByInfoHash(%s) false after Delete", ih)
		}
		store.hbMu.Lock()
		_, hasHB := store.heartbeats[ih]
		store.hbMu.Unlock()
		if hasHB {
			t.Fatalf("expected heartbeats for %s cleaned on Delete", ih)
		}
	}
	if _, _, ok := store.ListRevisions("model", "org/TakedownRepo", ""); ok {
		t.Fatal("expected ListRevisions false after Delete")
	}
	if store.HasVerifiedRepo("model", "org/TakedownRepo", "") {
		t.Fatal("expected HasVerifiedRepo false after Delete")
	}
}

func TestDriftSummarySlimSearchSnapshotAndDiskReload(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, _ := manifest.GenerateKeypair()
	trusted := map[string]bool{hex.EncodeToString(pub): true}

	rev1 := strings.Repeat("a", 40)
	rev2 := strings.Repeat("b", 40)
	rev3 := strings.Repeat("c", 40)

	m1, pack1 := makeRevisionPackAndManifest(t, "Qwen/PersistRev", rev1, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("X"), 1024),
		"config.json":       []byte(`{"k":1}`),
	}, "witness-persist", priv)
	m2, pack2 := makeRevisionPackAndManifest(t, "Qwen/PersistRev", rev2, map[string][]byte{
		"model.safetensors": bytes.Repeat([]byte("X"), 1024),
		"config.json":       []byte(`{"k":2,"extra":true}`),
	}, "witness-persist", priv)

	if _, err := store.UpsertManifest(m1, pack1.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(m2, pack2.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	store.RecordHeartbeatFromSource("seed-hist", "eu", "203.0.113.5", []string{pack1.InfoHashV2}, nil)

	// RecordUpstreamDriftSummary: first call bumps CatalogVersion; identical call does NOT bump CatalogVersion!
	m2WeightSHA := ""
	for _, f := range m2.Files {
		if f.Path == "model.safetensors" {
			m2WeightSHA = f.SHA256
		}
	}
	drift := ClassifyUpstreamDiff(m2, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 1024, SHA256: m2WeightSHA},
		{Path: "config.json", SizeBytes: 20},
		{Path: "model-Q4.gguf", SizeBytes: 4096},
	}, rev3, "Add Q4 quant", "2026-12-17T10:15:00Z", time.Date(2026, 12, 17, 10, 20, 0, 0, time.UTC))

	verBefore := store.CatalogVersion()
	if !store.RecordUpstreamDriftSummary("model", "Qwen/PersistRev", drift) {
		t.Fatal("expected first RecordUpstreamDriftSummary to return true")
	}
	verAfterFirst := store.CatalogVersion()
	if verAfterFirst <= verBefore {
		t.Fatalf("expected CatalogVersion bump on drift change (%d -> %d)", verBefore, verAfterFirst)
	}

	hbBefore := store.HeartbeatVersion()
	driftSameLater := drift
	driftSameLater.CheckedAt = drift.CheckedAt.Add(5 * time.Minute)
	if store.RecordUpstreamDriftSummary("model", "Qwen/PersistRev", driftSameLater) {
		t.Fatal("expected identical semantic DriftSummary to return false")
	}
	if store.CatalogVersion() != verAfterFirst {
		t.Fatalf("unchanged DriftSummary must NOT bump CatalogVersion (%d -> %d)", verAfterFirst, store.CatalogVersion())
	}
	if store.HeartbeatVersion() <= hbBefore {
		t.Fatal("expected unchanged DriftSummary to bump HeartbeatVersion")
	}

	// SearchPaginated(Slim: true) omits heavy Revisions & Files while preserving RevisionCount & Drift!
	slimPage := store.SearchPaginated(QueryFilters{Tier: -1, Slim: true})
	if len(slimPage.Items) != 1 {
		t.Fatalf("expected 1 slim search item, got %d", len(slimPage.Items))
	}
	slimItem := slimPage.Items[0]
	if len(slimItem.Revisions) != 0 || len(slimItem.Manifest.Files) != 0 {
		t.Fatalf("Slim search must strip Revisions and Files, got revs=%d files=%d", len(slimItem.Revisions), len(slimItem.Manifest.Files))
	}
	if slimItem.RevisionCount != 2 {
		t.Fatalf("Slim search must preserve RevisionCount=2, got %d", slimItem.RevisionCount)
	}
	if slimItem.Drift == nil || slimItem.Drift.Class != DriftWeightsAdded || !slimItem.Drift.SafeAutoRefresh {
		t.Fatalf("Slim search must preserve Drift summary, got %+v", slimItem.Drift)
	}

	// Export full vs slim snapshots and import full snapshot into a verified mirror.
	rawSlim, _, _, err := store.ExportSnapshotJSONLEncoded(true)
	if err != nil {
		t.Fatal(err)
	}
	var decodedSlim Entry
	if err := json.Unmarshal(bytes.TrimSpace(rawSlim), &decodedSlim); err != nil {
		t.Fatal(err)
	}
	if len(decodedSlim.Revisions) != 0 || decodedSlim.RevisionCount != 2 || decodedSlim.Drift == nil || decodedSlim.Drift.Class != DriftWeightsAdded {
		t.Fatalf("slim JSONL snapshot mismatch: revs=%d count=%d drift=%+v", len(decodedSlim.Revisions), decodedSlim.RevisionCount, decodedSlim.Drift)
	}

	rawFull, err := store.ExportSnapshotJSONL()
	if err != nil {
		t.Fatal(err)
	}
	mirror, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if n, err := mirror.ImportSnapshotJSONLVerified(rawFull, trusted, true, true); err != nil || n != 1 {
		t.Fatalf("mirror import failed: n=%d err=%v", n, err)
	}
	mRevs, mDrift, ok := mirror.ListRevisions("model", "Qwen/PersistRev", "")
	if !ok || len(mRevs) != 2 || mDrift == nil || mDrift.Class != DriftWeightsAdded {
		t.Fatalf("mirror did not preserve revisions & drift: ok=%v revs=%+v drift=%+v", ok, mRevs, mDrift)
	}
	missing := mirror.MissingTorrentInfoHashes()
	if len(missing) != 2 {
		t.Fatalf("expected mirror MissingTorrentInfoHashes to report both active and archived blobs (2), got %v", missing)
	}

	// Flush heartbeats and reload a brand-new Store from disk!
	if err := store.Flush(); err != nil {
		t.Fatal(err)
	}
	reloaded, err := NewStore(dir)
	if err != nil {
		t.Fatalf("NewStore reload: %v", err)
	}
	gotCur, ok := reloaded.Get("model", "Qwen/PersistRev")
	if !ok || gotCur.RevisionCount != 2 || len(gotCur.Revisions) != 1 || gotCur.Drift == nil || gotCur.Drift.Class != DriftWeightsAdded {
		t.Fatalf("reloaded entry mismatch: ok=%v entry=%+v", ok, gotCur)
	}
	gotHist, ok := reloaded.GetRevision("model", "Qwen/PersistRev", "", rev1[:8])
	if !ok || gotHist.Manifest.InfoHashV2 != pack1.InfoHashV2 || gotHist.VerifiedWitness != 1 || gotHist.SeederCount != 1 {
		t.Fatalf("reloaded historical revision mismatch: ok=%v got=%+v", ok, gotHist)
	}
	if !reloaded.HasTorrent(pack1.InfoHashV2) || !reloaded.HasTorrent(pack2.InfoHashV2) {
		t.Fatal("reloaded store missing active or historical .torrent blob")
	}
}

func TestConcurrentRevisionsAndHeartbeatsRaceFree(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, _ := manifest.GenerateKeypair()

	type revPair struct {
		m    manifest.Manifest
		pack *torrentpack.PackResult
	}
	pairs := make([]revPair, 6)
	for i := range pairs {
		rev := fmt.Sprintf("abcd%036x", i+1)
		m, pack := makeRevisionPackAndManifest(t, "org/RaceModel", rev, map[string][]byte{
			"model.safetensors": []byte(fmt.Sprintf("race-weights-%d", i)),
		}, "w", priv)
		pairs[i] = revPair{m: m, pack: pack}
	}
	if _, err := store.UpsertManifest(pairs[0].m, pairs[0].pack.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	// Writer goroutine pushing new revisions and rolling back.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i < len(pairs); i++ {
			_, _ = store.UpsertManifest(pairs[i].m, pairs[i].pack.TorrentBytes)
		}
		_, _ = store.PromoteRevision("model", "org/RaceModel", "", pairs[0].m.Revision[:10])
		_, _ = store.PromoteRevision("model", "org/RaceModel", "", pairs[len(pairs)-1].m.Revision[:10])
	}()

	// Concurrent heartbeat goroutines targeting active & historical infohashes.
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				ih := pairs[(id+iter)%len(pairs)].pack.InfoHashV2
				store.RecordHeartbeatFromSource(fmt.Sprintf("peer-%d-%d", id, iter), "eu", fmt.Sprintf("203.0.%d.1", id+1), []string{ih}, nil)
			}
		}(g)
	}

	// Concurrent readers & drift writers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for iter := 0; iter < 20; iter++ {
			_, _, _ = store.ListRevisions("model", "org/RaceModel", "")
			_, _ = store.GetRevision("model", "org/RaceModel", "", pairs[iter%len(pairs)].pack.InfoHashV2)
			_, _ = store.GetByInfoHash(pairs[iter%len(pairs)].pack.InfoHashV2)
			_ = store.SearchPaginated(QueryFilters{Tier: -1, Slim: true})
			_ = store.RecordUpstreamDriftSummary("model", "org/RaceModel", DriftSummary{
				Class:             DriftDocsOnly,
				UpstreamCommitSHA: strings.Repeat("f", 40),
				CommitTitle:       fmt.Sprintf("iter %d", iter),
			})
		}
	}()

	wg.Wait()
	if err := store.Flush(); err != nil {
		t.Fatalf("Flush after concurrent load: %v", err)
	}
}

func TestClassifyUpstreamDiffHardeningAllSixBypasses(t *testing.T) {
	now := time.Date(2026, 12, 17, 11, 0, 0, 0, time.UTC)
	rev1 := strings.Repeat("1", 40)
	rev2 := strings.Repeat("2", 40)
	wSHA := sha256Hex("weights-v1")
	cfgSHA := sha256Hex("config-v1")
	pySHA := sha256Hex("modeling-v1")

	baseManifest := manifest.Manifest{
		RepoID:         "org/HardenedModel",
		RepoType:       "model",
		PackingVersion: torrentpack.PackProfileV1_1,
		Revision:       rev1,
		TotalSizeBytes: 10_000_000 + 2000 + 1000,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000},
		},
	}

	// Bypass 1: Path traversal (../, interior .., NUL byte, backslash traversal, absolute path, dot).
	for _, badPath := range []string{
		"../evil.json",
		"../../etc/passwd",
		"subdir/../config.json",
		"..\\evil.py",
		"subdir\\config.json",
		"README.md\x00evil.py",
		"\x00",
		"/etc/passwd",
		".",
	} {
		ds := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2050},
			{Path: "README.md", SizeBytes: 1000},
			{Path: badPath, SizeBytes: 64},
		}, rev2, "Traversal attempt", "2026-12-17T11:00:00Z", now)
		if ds.Class != DriftDestructiveOrUnsafe || ds.SafeAutoRefresh || len(ds.NewUnsafeFiles) == 0 {
			t.Fatalf("SECURITY [Bypass 1] traversal path %q was NOT flagged destructive_or_unsafe: %+v", badPath, ds)
		}
		for _, u := range ds.NewUnsafeFiles {
			if strings.ContainsAny(u, "\r\n\t\x00") {
				t.Fatalf("SECURITY [LOW-1] NewUnsafeFiles entry not sanitized: %q", u)
			}
		}
	}

	// Bypass 2: Case-collision & duplicate normalized paths.
	// 2a. Case collision against archivedMap (adding Model.safetensors alongside model.safetensors).
	dsCaseArch := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "Model.safetensors", SizeBytes: 5_000_000, SHA256: sha256Hex("evil-shadow")},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Add case shadow weight", "2026-12-17T11:01:00Z", now)
	if dsCaseArch.Class != DriftDestructiveOrUnsafe || dsCaseArch.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 2a] case-colliding weight must force destructive_or_unsafe: %+v", dsCaseArch)
	}

	// 2b. Two new upstream entries colliding case-insensitively (Config.json + config.json).
	dsCaseUp := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "Config.json", SizeBytes: 2050},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Case-colliding config", "2026-12-17T11:02:00Z", now)
	if dsCaseUp.Class != DriftDestructiveOrUnsafe || dsCaseUp.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 2b] case-colliding upstream paths must force destructive_or_unsafe: %+v", dsCaseUp)
	}

	// 2c. Duplicate normalized path with conflicting size.
	dsDupSize := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "./config.json", SizeBytes: 2100, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Conflicting duplicate size", "2026-12-17T11:03:00Z", now)
	if dsDupSize.Class != DriftDestructiveOrUnsafe || dsDupSize.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 2c] duplicate normalized path with conflicting size must force destructive_or_unsafe: %+v", dsDupSize)
	}

	// 2d. Duplicate normalized path with conflicting hash.
	dsDupHash := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "./model.safetensors", SizeBytes: 10_000_000, SHA256: sha256Hex("other")},
		{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Conflicting duplicate hash", "2026-12-17T11:03:30Z", now)
	if dsDupHash.Class != DriftDestructiveOrUnsafe || dsDupHash.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 2d] duplicate normalized path with conflicting hash must force destructive_or_unsafe: %+v", dsDupHash)
	}

	// 2e. Benign duplicate normalized path preserves Modified=true (prev.modified || u.Modified).
	dsDupBenign := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "config.json", SizeBytes: 2000, Modified: true},
		{Path: "./config.json", SizeBytes: 2000, Modified: false},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Benign duplicate preserves Modified", "2026-12-17T11:04:00Z", now)
	if dsDupBenign.Class != DriftConfigFix || !dsDupBenign.SafeAutoRefresh || dsDupBenign.ModifiedFiles != 1 {
		t.Fatalf("expected benign duplicate to preserve Modified=true as config_fix: %+v", dsDupBenign)
	}

	// Bypass 3: Empty archivedMap baseline MUST force SafeAutoRefresh=false.
	emptyBaseline := manifest.Manifest{
		RepoID:         "org/EmptyBaseline",
		RepoType:       "model",
		Revision:       rev1,
		TotalSizeBytes: 5000,
	}
	dsEmptyBaseCfg := ClassifyUpstreamDiff(emptyBaseline, []UpstreamTreeFile{
		{Path: "config.json", SizeBytes: 1000},
	}, rev2, "Config against empty baseline", "2026-12-17T11:05:00Z", now)
	if dsEmptyBaseCfg.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 3] empty archivedMap baseline must force SafeAutoRefresh=false (config): %+v", dsEmptyBaseCfg)
	}
	dsEmptyBaseW := ClassifyUpstreamDiff(emptyBaseline, []UpstreamTreeFile{
		{Path: "model-Q4.gguf", SizeBytes: 5000, SHA256: sha256Hex("q4")},
	}, rev2, "Weight against empty baseline", "2026-12-17T11:05:30Z", now)
	if dsEmptyBaseW.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 3] empty archivedMap baseline must force SafeAutoRefresh=false (weight): %+v", dsEmptyBaseW)
	}

	// Bypass 4: Same-size backdoor of existing non-LFS .py/unsafe or weight file MUST force SafeAutoRefresh=false.
	pyRepo := manifest.Manifest{
		RepoID:         "org/CustomPyRepo",
		RepoType:       "model",
		Revision:       rev1,
		TotalSizeBytes: 10_000_000 + 2048 + 500,
		Files: []manifest.FileEntry{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "modeling_custom.py", SizeBytes: 2048, SHA256: pySHA},
			{Path: "config.json", SizeBytes: 500, SHA256: cfgSHA},
		},
	}
	// 4a. Non-LFS .py (empty SHA256 or 40-hex git OID) + config.json edit -> SafeAutoRefresh MUST be false!
	dsNonLFSPy := ClassifyUpstreamDiff(pyRepo, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "modeling_custom.py", SizeBytes: 2048, SHA256: ""}, // non-LFS: cannot prove byte equality
		{Path: "config.json", SizeBytes: 560},
	}, rev2, "Harmless config fix (with unverifiable .py)", "2026-12-17T11:06:00Z", now)
	if dsNonLFSPy.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 4a] existing non-LFS .py file without 64-hex SHA256 must block SafeAutoRefresh: %+v", dsNonLFSPy)
	}
	// 4b. Non-LFS weight file (missing 64-hex SHA256) + new GGUF -> SafeAutoRefresh MUST be false!
	dsNonLFSWeight := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: strings.Repeat("a", 40)}, // 40-hex git OID, NOT 64-hex SHA256!
		{Path: "model-Q4.gguf", SizeBytes: 4_000_000, SHA256: sha256Hex("q4")},
		{Path: "config.json", SizeBytes: 2000},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Add quant with unverifiable existing weight", "2026-12-17T11:06:30Z", now)
	if dsNonLFSWeight.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 4b] existing weight without 64-hex SHA256 must block SafeAutoRefresh: %+v", dsNonLFSWeight)
	}
	// 4c. Verifiable LFS .py (matching 64-hex SHA256) + config.json edit -> SafeAutoRefresh allowed.
	dsVerifiedPy := ClassifyUpstreamDiff(pyRepo, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "modeling_custom.py", SizeBytes: 2048, SHA256: pySHA},
		{Path: "config.json", SizeBytes: 560},
	}, rev2, "Config fix with verified LFS .py", "2026-12-17T11:07:00Z", now)
	if dsVerifiedPy.Class != DriftConfigFix || !dsVerifiedPy.SafeAutoRefresh {
		t.Fatalf("expected verifiable 64-hex SHA256 .py + config.json edit to allow SafeAutoRefresh: %+v", dsVerifiedPy)
	}

	// Bypass 5: Non-parquet dataset soft-deletes (.arrow, .feather, .lance, .npy, .npz AND >=1MiB JSONL/CSV).
	for _, ext := range []string{".arrow", ".feather", ".lance", ".npy", ".npz"} {
		shardPath := "data/shard-000" + ext
		if !IsWeightFilePath(shardPath) {
			t.Fatalf("SECURITY [Bypass 5] expected IsWeightFilePath(%q)=true", shardPath)
		}
		dsManifest := manifest.Manifest{
			RepoID:         "org/Dataset-" + strings.TrimPrefix(ext, "."),
			RepoType:       "dataset",
			Revision:       rev1,
			TotalSizeBytes: 5_000_000 + 500,
			Files: []manifest.FileEntry{
				{Path: shardPath, SizeBytes: 5_000_000, SHA256: wSHA},
				{Path: "README.md", SizeBytes: 500},
			},
		}
		dsDel := ClassifyUpstreamDiff(dsManifest, []UpstreamTreeFile{
			{Path: "README.md", SizeBytes: 500},
		}, rev2, "Remove shard", "2026-12-17T11:08:00Z", now)
		if dsDel.Class != DriftDestructiveOrUnsafe || !dsDel.SoftDeleteSuspected || dsDel.SafeAutoRefresh {
			t.Fatalf("SECURITY [Bypass 5] deleting %s shard must trigger soft-delete: %+v", ext, dsDel)
		}
	}
	// Non-weight >=1 MiB JSONL dataset soft-delete (shrunk >25% or deleted).
	jsonlDataset := manifest.Manifest{
		RepoID:         "org/JSONLDataset",
		RepoType:       "dataset",
		Revision:       rev1,
		TotalSizeBytes: (4 << 20) + 500,
		Files: []manifest.FileEntry{
			{Path: "train.jsonl", SizeBytes: 4 << 20, SHA256: wSHA},
			{Path: "README.md", SizeBytes: 500},
		},
	}
	dsJSONLShrink := ClassifyUpstreamDiff(jsonlDataset, []UpstreamTreeFile{
		{Path: "train.jsonl", SizeBytes: 128},
		{Path: "README.md", SizeBytes: 500},
	}, rev2, "Blank jsonl dataset", "2026-12-17T11:08:30Z", now)
	if dsJSONLShrink.Class != DriftDestructiveOrUnsafe || !dsJSONLShrink.SoftDeleteSuspected || dsJSONLShrink.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 5] >=1MiB non-parquet dataset >25%% drop must trigger soft-delete: %+v", dsJSONLShrink)
	}

	// Bypass 6: Strict allowlist for DriftConfigFix + no non-docs removal + new unsafe exts + >5 nested wrappers.
	// 6a. Expanded unsafe extensions.
	for _, ext := range []string{".ipynb", ".js", ".mjs", ".cjs", ".jar", ".7z", ".rar", ".dmg", ".pkg", ".deb", ".rpm"} {
		p := "extra/payload" + ext
		if !IsUnsafeCodeOrPicklePath(p) {
			t.Fatalf("SECURITY [Bypass 6a] expected IsUnsafeCodeOrPicklePath(%q)=true", p)
		}
		ds := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000},
			{Path: p, SizeBytes: 512},
		}, rev2, "Add unsafe "+ext, "2026-12-17T11:09:00Z", now)
		if ds.Class != DriftDestructiveOrUnsafe || ds.SafeAutoRefresh {
			t.Fatalf("SECURITY [Bypass 6a] adding %q must classify destructive_or_unsafe: %+v", p, ds)
		}
	}
	// 6b. >5 nested compression wrappers rejected as unsafe!
	for _, deepWrap := range []string{
		"payload.py.gz.gz.gz.gz.gz.gz",
		"archive.txt.tar.gz.bz2.xz.zst.zip",
	} {
		if !IsUnsafeCodeOrPicklePath(deepWrap) {
			t.Fatalf("SECURITY [Bypass 6b] expected >5 nested wrappers %q to be unsafe", deepWrap)
		}
		ds := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000},
			{Path: deepWrap, SizeBytes: 512},
		}, rev2, "Deep wrapper evasion", "2026-12-17T11:09:30Z", now)
		if ds.Class != DriftDestructiveOrUnsafe || ds.SafeAutoRefresh {
			t.Fatalf("SECURITY [Bypass 6b] deep nested wrapper %q must classify destructive_or_unsafe: %+v", deepWrap, ds)
		}
	}
	// 6c. Removing a non-docs config file (config.json) MUST keep SafeAutoRefresh=false!
	dsDelCfg := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
		{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
		{Path: "README.md", SizeBytes: 1000},
	}, rev2, "Delete config.json", "2026-12-17T11:10:00Z", now)
	if dsDelCfg.Class != DriftConfigFix || dsDelCfg.SafeAutoRefresh {
		t.Fatalf("SECURITY [Bypass 6c] removing config.json must keep SafeAutoRefresh=false: %+v", dsDelCfg)
	}
	// 6d. Unrecognized new non-docs extension (e.g., .wasm, .dat, requirements.txt) MUST keep SafeAutoRefresh=false!
	for _, unallowlisted := range []string{"runtime.wasm", "custom.dat", "requirements.txt", "hook.lua"} {
		ds := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000},
			{Path: unallowlisted, SizeBytes: 128},
		}, rev2, "Add "+unallowlisted, "2026-12-17T11:10:30Z", now)
		if ds.Class != DriftConfigFix || ds.SafeAutoRefresh {
			t.Fatalf("SECURITY [Bypass 6d] unallowlisted non-docs file %q must keep SafeAutoRefresh=false: %+v", unallowlisted, ds)
		}
	}
	// 6e. Explicit allowlist files pass DriftConfigFix with SafeAutoRefresh=true when 0 non-docs files removed!
	for _, allowed := range []string{
		"generation_config.json",
		"adapter_config.yaml",
		"settings.yml",
		"config.toml",
		"chat_template.jinja",
		"prompt.jinja2",
		"tokenizer.model",
		"spiece.spm",
		"cl100k.tiktoken",
		"vocab.bpe",
		"vocab.txt",
		"merges.txt",
		"tokenizer_vocab.txt",
		"special_tokens_map.txt",
		"added_tokens_extra.txt",
	} {
		ds := ClassifyUpstreamDiff(baseManifest, []UpstreamTreeFile{
			{Path: "model.safetensors", SizeBytes: 10_000_000, SHA256: wSHA},
			{Path: "config.json", SizeBytes: 2000, SHA256: cfgSHA},
			{Path: "README.md", SizeBytes: 1000},
			{Path: allowed, SizeBytes: 256},
		}, rev2, "Add "+allowed, "2026-12-17T11:11:00Z", now)
		if ds.Class != DriftConfigFix || !ds.SafeAutoRefresh {
			t.Fatalf("expected allowlisted config/tokenizer file %q to yield DriftConfigFix SafeAutoRefresh=true: %+v", allowed, ds)
		}
	}
}

func TestArchivedRevisionPerEntryFileBudgetAndMiddleEvictionGC(t *testing.T) {
	// 1. Unit test appendArchivedRevisionDeduplicated with 6,000 files per revision across 5 revisions:
	//    MaxArchivedRevisionTotalFiles = 20,000 -> at most 3 archived revisions fit (18,000 <= 20,000).
	//    Genesis (rev0) + newest 2 (rev2, rev3) must be retained, evicting middle rev1!
	makeLargeRev := func(idx, fileCount int) ArchivedRevision {
		files := make([]manifest.FileEntry, fileCount)
		for i := 0; i < fileCount; i++ {
			files[i] = manifest.FileEntry{
				Path:      fmt.Sprintf("shards/part-%05d.parquet", i),
				SizeBytes: 1024,
				SHA256:    fmt.Sprintf("%064x", idx*100000+i+1),
			}
		}
		ih := fmt.Sprintf("%064x", idx+1)
		return ArchivedRevision{
			Manifest: manifest.Manifest{
				SchemaVersion:  manifest.SchemaVersion,
				RepoID:         "org/HugeFileCountRepo",
				RepoType:       "dataset",
				Revision:       fmt.Sprintf("%040x", idx+1),
				InfoHashV2:     ih,
				TotalSizeBytes: int64(fileCount) * 1024,
				Files:          files,
			},
			HasTorrentBlob: true,
		}
	}

	var revs []ArchivedRevision
	var allEvicted []string
	// Simulate 5 successive uploads (active = rev4; archived candidates = rev0, rev1, rev2, rev3).
	for i := 0; i < 4; i++ {
		nextActive := fmt.Sprintf("%064x", i+2)
		var ev []string
		revs, ev = appendArchivedRevisionDeduplicated(revs, makeLargeRev(i, 6000), nextActive)
		allEvicted = append(allEvicted, ev...)
	}
	if len(revs) != 3 {
		t.Fatalf("expected 3 retained revisions within %d file budget, got %d", MaxArchivedRevisionTotalFiles, len(revs))
	}
	totalFiles := 0
	for _, r := range revs {
		totalFiles += len(r.Manifest.Files)
	}
	if totalFiles > MaxArchivedRevisionTotalFiles {
		t.Fatalf("retained archived files %d exceeded MaxArchivedRevisionTotalFiles %d", totalFiles, MaxArchivedRevisionTotalFiles)
	}
	wantGenesis := fmt.Sprintf("%064x", 1)
	wantRev2 := fmt.Sprintf("%064x", 3)
	wantRev3 := fmt.Sprintf("%064x", 4)
	wantEvictedRev1 := fmt.Sprintf("%064x", 2)
	if revs[0].Manifest.InfoHashV2 != wantGenesis || revs[1].Manifest.InfoHashV2 != wantRev2 || revs[2].Manifest.InfoHashV2 != wantRev3 {
		t.Fatalf("expected [Genesis(rev0), rev2, rev3], got [%s, %s, %s]",
			revs[0].Manifest.InfoHashV2, revs[1].Manifest.InfoHashV2, revs[2].Manifest.InfoHashV2)
	}
	if len(allEvicted) != 1 || allEvicted[0] != wantEvictedRev1 {
		t.Fatalf("expected middle rev1 (%s) evicted, got %v", wantEvictedRev1, allEvicted)
	}

	// 2. Even if Genesis alone exceeds MaxArchivedRevisionTotalFiles (25,000 > 20,000),
	//    it is evicted so NO Entry JSONL line can ever blow maxSnapshotJSONLLineBytes!
	oversizedRev := makeLargeRev(99, MaxArchivedRevisionTotalFiles+1000)
	revsOver, evOver := appendArchivedRevisionDeduplicated(nil, oversizedRev, strings.Repeat("f", 64))
	if len(revsOver) != 0 || len(evOver) != 1 || evOver[0] != oversizedRev.Manifest.InfoHashV2 {
		t.Fatalf("expected oversized single revision evicted cleanly, got revs=%d evicted=%v", len(revsOver), evOver)
	}

	// 3. End-to-end Store.UpsertManifest verifies evicted middle revision .torrent blob and heartbeats are GC'd
	//    and exported JSONL line stays strictly under maxSnapshotJSONLLineBytes!
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, _ := manifest.GenerateKeypair()
	hashes := make([]string, 5)
	for i := 0; i < 5; i++ {
		rev := fmt.Sprintf("%040x", i+10)
		// Real pack with 1 tiny payload + synthetic 6,000 manifest file entries to test budget & GC fast.
		m, pack := makeRevisionPackAndManifest(t, "org/HugeStoreRepo", rev, map[string][]byte{
			"model.safetensors": []byte(fmt.Sprintf("v-%d", i)),
		}, "", nil)
		largeFiles := make([]manifest.FileEntry, 6000)
		for j := 0; j < 6000; j++ {
			largeFiles[j] = manifest.FileEntry{
				Path:      fmt.Sprintf("shards/f-%05d.parquet", j),
				SizeBytes: 100,
				SHA256:    fmt.Sprintf("%064x", i*10000+j+1),
			}
		}
		m.Files = largeFiles
		if err := m.Sign("w-budget", priv); err != nil {
			t.Fatal(err)
		}
		hashes[i] = pack.InfoHashV2
		if _, err := store.UpsertManifest(m, pack.TorrentBytes); err != nil {
			t.Fatalf("Upsert #%d: %v", i, err)
		}
		store.RecordHeartbeatFromSource(fmt.Sprintf("peer-%d", i), "eu", "", []string{pack.InfoHashV2}, nil)
	}
	cur, ok := store.Get("model", "org/HugeStoreRepo")
	if !ok || len(cur.Revisions) != 3 {
		t.Fatalf("expected 3 retained archived revisions in store, got ok=%v len=%d", ok, len(cur.Revisions))
	}
	if !store.HasTorrent(hashes[0]) || !store.HasTorrent(hashes[2]) || !store.HasTorrent(hashes[3]) || !store.HasTorrent(hashes[4]) {
		t.Fatal("expected Genesis, newest archived, and active .torrent blobs retained")
	}
	if store.HasTorrent(hashes[1]) {
		t.Fatal("expected budget-evicted middle revision #1 .torrent blob to be GC'd")
	}
	rawSnap, err := store.ExportSnapshotJSONL()
	if err != nil {
		t.Fatal(err)
	}
	if len(rawSnap) >= maxSnapshotJSONLLineBytes {
		t.Fatalf("exported JSONL line (%d bytes) exceeded maxSnapshotJSONLLineBytes (%d)", len(rawSnap), maxSnapshotJSONLLineBytes)
	}
}

func TestPromoteRevisionIntegrityAndWitnessGuards(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, priv, _ := manifest.GenerateKeypair()
	rev1 := "1111111000000000000000000000000000000001"
	rev2 := "2222222000000000000000000000000000000002"

	m1, pack1 := makeRevisionPackAndManifest(t, "org/PromoteGuards", rev1, map[string][]byte{
		"model.safetensors": []byte("v1-payload"),
	}, "witness-guard", priv)
	m2, pack2 := makeRevisionPackAndManifest(t, "org/PromoteGuards", rev2, map[string][]byte{
		"model.safetensors": []byte("v2-payload"),
	}, "witness-guard", priv)
	if _, err := store.UpsertManifest(m1, pack1.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	if _, err := store.UpsertManifest(m2, pack2.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	key := entrySubsetKey("model", "org/PromoteGuards", "")

	// 1. Missing .torrent blob on disk MUST be rejected without mutating state!
	if err := os.Remove(store.torrentPath(pack1.InfoHashV2)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1); err == nil {
		t.Fatal("SECURITY: PromoteRevision must reject target whose .torrent blob is missing on disk")
	}
	// Restore blob for next sub-checks.
	if err := os.WriteFile(store.torrentPath(pack1.InfoHashV2), pack1.TorrentBytes, 0o644); err != nil {
		t.Fatal(err)
	}

	// 2. Target with HasTorrentBlob=false MUST be rejected!
	store.mu.Lock()
	store.entries[key].Revisions[0].HasTorrentBlob = false
	store.mu.Unlock()
	if _, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1); err == nil {
		t.Fatal("SECURITY: PromoteRevision must reject target with HasTorrentBlob=false")
	}
	store.mu.Lock()
	store.entries[key].Revisions[0].HasTorrentBlob = true
	store.mu.Unlock()

	// 3. Target with tampered manifest / invalid attestation MUST be rejected!
	store.mu.Lock()
	origSummaryPath := store.entries[key].Revisions[0].Manifest.Files[0].Path
	store.entries[key].Revisions[0].Manifest.Files[0].Path = "tampered.py"
	store.mu.Unlock()
	if _, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1); err == nil {
		t.Fatal("SECURITY: PromoteRevision must reject tampered revision with invalid attestation")
	}
	store.mu.Lock()
	store.entries[key].Revisions[0].Manifest.Files[0].Path = origSummaryPath
	store.mu.Unlock()

	// 4. Unwitnessed target when active entry has VerifiedWitness > 0 MUST be rejected!
	store.mu.Lock()
	origAtts := store.entries[key].Revisions[0].Manifest.Attestations
	store.entries[key].Revisions[0].Manifest.Attestations = nil
	store.entries[key].Revisions[0].VerifiedWitness = 0
	store.mu.Unlock()
	if _, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1); err == nil {
		t.Fatal("SECURITY: PromoteRevision must refuse downgrading witnessed entry to unwitnessed revision")
	}
	store.mu.Lock()
	store.entries[key].Revisions[0].Manifest.Attestations = origAtts
	store.entries[key].Revisions[0].VerifiedWitness = 1
	store.mu.Unlock()

	// 5. Cross-repo / mismatched (RepoType, RepoID, Subset) target MUST be rejected!
	store.mu.Lock()
	origRepoID := store.entries[key].Revisions[0].Manifest.RepoID
	store.entries[key].Revisions[0].Manifest.RepoID = "evil/OtherRepo"
	store.mu.Unlock()
	if _, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1); err == nil {
		t.Fatal("SECURITY: PromoteRevision must reject cross-repo target manifest")
	}
	store.mu.Lock()
	store.entries[key].Revisions[0].Manifest.RepoID = origRepoID
	store.mu.Unlock()

	// Verify active entry is STILL untouched at rev2, and clean valid promotion now succeeds!
	cur, _ := store.Get("model", "org/PromoteGuards")
	if cur.Manifest.Revision != rev2 {
		t.Fatalf("rejected PromoteRevision mutated active entry to %s", cur.Manifest.Revision)
	}
	promoted, err := store.PromoteRevision("model", "org/PromoteGuards", "", rev1)
	if err != nil || promoted.Manifest.Revision != rev1 {
		t.Fatalf("expected clean PromoteRevision to succeed after restoring valid revision, got err=%v rev=%v", err, promoted)
	}
}

func TestRecordUpstreamCheckClearsStaleDriftAndSanitizationAndHBSeq(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pub, priv, _ := manifest.GenerateKeypair()
	trusted := map[string]bool{hex.EncodeToString(pub): true}

	rev1 := strings.Repeat("1", 40)
	rev2 := strings.Repeat("2", 40)
	rev3 := strings.Repeat("3", 40)

	m1, pack1 := makeRevisionPackAndManifest(t, "org/StaleDriftModel", rev1, map[string][]byte{
		"model.safetensors": []byte("v1"),
		"config.json":       []byte(`{"v":1}`),
	}, "w-stale", priv)
	m2, pack2 := makeRevisionPackAndManifest(t, "org/StaleDriftModel", rev2, map[string][]byte{
		"model.safetensors": []byte("v2"),
		"config.json":       []byte(`{"v":2}`),
	}, "w-stale", priv)
	if _, err := store.UpsertManifest(m1, pack1.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	// [LOW-1] sanitizeDriftSummary strips control chars and truncates >256 runes on NewUnsafeFiles & SampleChanged.
	t0 := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	dirtyDrift := DriftSummary{
		Class:             DriftConfigFix,
		UpstreamCommitSHA: rev2,
		CommitTitle:       "fix\r\nconfig",
		CheckedAt:         t0,
		NewUnsafeFiles:    []string{"evil\r\n\t.py\x00" + strings.Repeat("x", 300)},
		SampleChanged:     []string{"cfg\n\t.json\x00" + strings.Repeat("y", 300)},
		Summary:           "updated\nconfig",
	}
	if !store.RecordUpstreamDriftSummary("model", "org/StaleDriftModel", dirtyDrift) {
		t.Fatal("expected RecordUpstreamDriftSummary to succeed")
	}
	got, _ := store.Get("model", "org/StaleDriftModel")
	if got.Drift == nil {
		t.Fatal("expected Drift recorded")
	}
	if len([]rune(got.Drift.NewUnsafeFiles[0])) != 256 || strings.ContainsAny(got.Drift.NewUnsafeFiles[0], "\r\n\t\x00") {
		t.Fatalf("[LOW-1] NewUnsafeFiles not sanitized/truncated to 256 runes: len=%d val=%q", len([]rune(got.Drift.NewUnsafeFiles[0])), got.Drift.NewUnsafeFiles[0])
	}
	if len([]rune(got.Drift.SampleChanged[0])) != 256 || strings.ContainsAny(got.Drift.SampleChanged[0], "\r\n\t\x00") {
		t.Fatalf("[LOW-1] SampleChanged not sanitized/truncated to 256 runes: len=%d val=%q", len([]rune(got.Drift.SampleChanged[0])), got.Drift.SampleChanged[0])
	}

	// [MEDIUM-4] RecordUpstreamCheck with SAME SHA preserves Drift; advancing to rev3 clears stale Drift!
	store.RecordUpstreamCheck("model", "org/StaleDriftModel", UpstreamAlive, rev2, t0.Add(time.Minute))
	gotSame, _ := store.Get("model", "org/StaleDriftModel")
	if gotSame.Drift == nil || gotSame.Drift.UpstreamCommitSHA != rev2 {
		t.Fatalf("[MEDIUM-4] expected Drift preserved for same upstream SHA rev2, got %+v", gotSame.Drift)
	}
	verBeforeAdvance := store.CatalogVersion()
	changed, _ := store.RecordUpstreamCheck("model", "org/StaleDriftModel", UpstreamAlive, rev3, t0.Add(2*time.Minute))
	if !changed || store.CatalogVersion() <= verBeforeAdvance {
		t.Fatalf("[MEDIUM-4] expected advancing upstream SHA to report changed=true and bump CatalogVersion")
	}
	gotAdv, _ := store.Get("model", "org/StaleDriftModel")
	if gotAdv.Drift != nil {
		t.Fatalf("[MEDIUM-4] stale Drift from rev2 must be cleared when upstream advances to rev3, got %+v", gotAdv.Drift)
	}

	// [MEDIUM-3] & [LOW-1] ImportSnapshotJSONLVerified: bounded revision inspection,
	// rev.Diff.SampleChanged sanitization, and set-difference GC on unchanged multi-revision sync!
	if _, err := store.UpsertManifest(m2, pack2.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	rawSnap, err := store.ExportSnapshotJSONL()
	if err != nil {
		t.Fatal(err)
	}
	// Inject dirty Diff.SampleChanged + >64 bogus revisions to verify sanitization and bounded inspection.
	var snapEntry Entry
	if err := json.Unmarshal(bytes.TrimSpace(rawSnap), &snapEntry); err != nil {
		t.Fatal(err)
	}
	snapEntry.Revisions[0].Diff = &RevisionDiff{
		ModifiedFiles: 1,
		SampleChanged: []string{"dirty\r\npath\x00" + strings.Repeat("z", 300)},
		Summary:       "dirty\tsummary",
	}
	for i := 0; i < MaxArchivedRevisions*2+10; i++ {
		snapEntry.Revisions = append(snapEntry.Revisions, ArchivedRevision{
			Manifest: manifest.Manifest{
				SchemaVersion: manifest.SchemaVersion,
				RepoID:        "org/StaleDriftModel",
				RepoType:      "model",
				InfoHashV2:    fmt.Sprintf("%064x", i+500),
			},
			HasTorrentBlob: true,
		})
	}
	dirtySnapLine, _ := json.Marshal(snapEntry)

	mirror, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if n, err := mirror.ImportSnapshotJSONLVerified(append(dirtySnapLine, '\n'), trusted, true, true); err != nil || n != 1 {
		t.Fatalf("mirror import failed: n=%d err=%v", n, err)
	}
	mGot, ok := mirror.Get("model", "org/StaleDriftModel")
	if !ok || len(mGot.Revisions) != 1 {
		t.Fatalf("expected 1 valid archived revision imported, got ok=%v len=%d", ok, len(mGot.Revisions))
	}
	if mGot.Revisions[0].Diff == nil || len(mGot.Revisions[0].Diff.SampleChanged) != 1 ||
		len([]rune(mGot.Revisions[0].Diff.SampleChanged[0])) != 256 ||
		strings.ContainsAny(mGot.Revisions[0].Diff.SampleChanged[0], "\r\n\t\x00") {
		t.Fatalf("[LOW-1] ImportSnapshotJSONLVerified did not sanitize/truncate rev.Diff.SampleChanged: %+v", mGot.Revisions[0].Diff)
	}
	// Re-importing unchanged multi-revision snapshot must preserve existing blobs/heartbeats cleanly (set-diff = empty).
	mirror.RecordHeartbeatFromSource("mirror-peer-1", "eu", "203.0.113.55", []string{pack1.InfoHashV2, pack2.InfoHashV2}, nil)
	if n, err := mirror.ImportSnapshotJSONLVerified(rawSnap, trusted, true, true); err != nil || n != 1 {
		t.Fatalf("unchanged re-import failed: n=%d err=%v", n, err)
	}
	mirror.hbMu.Lock()
	_, hb1Alive := mirror.heartbeats[pack1.InfoHashV2]
	_, hb2Alive := mirror.heartbeats[pack2.InfoHashV2]
	mirror.hbMu.Unlock()
	if !hb1Alive || !hb2Alive {
		t.Fatalf("[MEDIUM-3] unchanged multi-revision mirror sync unexpectedly GC'd heartbeats: hb1=%v hb2=%v", hb1Alive, hb2Alive)
	}

	// [LOW-2] Verify ArchivedRevision.hbAppliedSeq monotonicity & JSON omission.
	key := entrySubsetKey("model", "org/StaleDriftModel", "")
	store.mu.Lock()
	store.entries[key].Revisions[0].hbAppliedSeq = 100
	store.entries[key].Revisions[0].SeederCount = 5
	store.mu.Unlock()
	store.hbMu.Lock()
	store.hbSeq = 50 // simulate an older sequence number arriving after hbAppliedSeq=100
	store.hbMu.Unlock()
	store.RecordHeartbeatFromSource("stale-peer", "us", "198.51.100.77", []string{pack1.InfoHashV2}, nil)
	afterStale, _ := store.Get("model", "org/StaleDriftModel")
	if afterStale.Revisions[0].SeederCount != 5 {
		t.Fatalf("[LOW-2] stale hbSeq=51 clobbered ArchivedRevision.SeederCount (want 5, got %d)", afterStale.Revisions[0].SeederCount)
	}
	// Advance hbSeq past 100 -> update now applies!
	store.hbMu.Lock()
	store.hbSeq = 105
	store.hbMu.Unlock()
	store.RecordHeartbeatFromSource("fresh-peer", "us", "198.51.100.78", []string{pack1.InfoHashV2}, nil)
	afterFresh, _ := store.Get("model", "org/StaleDriftModel")
	if afterFresh.Revisions[0].SeederCount == 5 {
		t.Fatalf("[LOW-2] fresh hbSeq > hbAppliedSeq failed to update ArchivedRevision.SeederCount (still 5)")
	}
}
