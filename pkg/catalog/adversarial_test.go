package catalog

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/openface-ai/openface/pkg/manifest"
	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestAdversarialSybilHeartbeatSubnetDedup(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "model.safetensors",
			Size:    32,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("A"), 32))), nil },
		},
	}, torrentpack.PackOptions{Name: "Qwen--SybilTarget@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/SybilTarget",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}

	// Attacker blasts 40 fake peer_ids from the same /24 IPv4 subnet (203.0.113.1 .. .40)
	// attempting to fake seeder_count > 25 and trick volunteer seeders into evicting Tier-0!
	for i := 1; i <= 40; i++ {
		store.RecordHeartbeatFromSource(
			fmt.Sprintf("sybil-peer-%d", i),
			"us-east",
			fmt.Sprintf("203.0.113.%d", i),
			[]string{pack.InfoHashV2},
			nil,
		)
	}
	e, ok := store.Get("model", "Qwen/SybilTarget")
	if !ok {
		t.Fatal("missing entry")
	}
	if e.SeederCount != 1 {
		t.Fatalf("Sybil attack succeeded! Expected SeederCount=1 for 40 peers in same /24, got %d", e.SeederCount)
	}
	if st := store.Stats(); st.ActiveSeedNodes != 1 {
		t.Fatalf("expected ActiveSeedNodes=1 for same /24, got %d", st.ActiveSeedNodes)
	}

	// A genuine independent volunteer on a distinct /24 subnet MUST increment SeederCount to 2.
	store.RecordHeartbeatFromSource("real-volunteer", "eu-central", "198.51.100.42", []string{pack.InfoHashV2}, nil)
	e, _ = store.Get("model", "Qwen/SybilTarget")
	if e.SeederCount != 2 {
		t.Fatalf("expected SeederCount=2 across two distinct /24 subnets, got %d", e.SeederCount)
	}
}

func TestAdversarialManifestPoisoningAndQueueQuotas(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "config.json",
			Size:    12,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte(`{"ok":true}` + "\n"))), nil },
		},
	}, torrentpack.PackOptions{Name: "org--safe@rev1"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. SSRF WebSeed (cloud metadata IP, loopback, or cleartext HTTP) MUST be rejected!
	for _, badWS := range []string{
		"https://169.254.169.254/latest/meta-data/",
		"https://127.0.0.1/ws/",
		"https://10.0.0.5/ws/",
		"http://evil.example/ws/",
		"file:///etc/passwd",
	} {
		_, err := store.UpsertManifest(manifest.Manifest{
			SchemaVersion:  manifest.SchemaVersion,
			RepoID:         "org/safe",
			RepoType:       "model",
			Revision:       "rev1",
			TotalSizeBytes: pack.TotalBytes,
			InfoHashV1:     pack.InfoHashV1,
			InfoHashV2:     pack.InfoHashV2,
			MagnetURI:      pack.MagnetURI,
			WebSeeds:       []string{badWS},
		}, pack.TorrentBytes)
		if err == nil {
			t.Fatalf("expected UpsertManifest to reject unsafe WebSeed %q", badWS)
		}
	}

	// 2. Poisoned MagnetURI pointing to a different infohash MUST be rejected!
	_, err = store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/safe",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      "magnet:?xt=urn:btmh:1220" + "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
	}, pack.TorrentBytes)
	if err == nil {
		t.Fatal("expected UpsertManifest to reject mismatched MagnetURI")
	}

	// 3. Forged Ed25519 attestations MUST be stripped while valid attestations survive!
	_, priv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	goodManifest := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "org/safe",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: pack.TotalBytes,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		WebSeeds:       []string{"https://openface.co/ws/model/org/safe/rev1/"},
	}
	if err := goodManifest.Sign("legit-witness", priv); err != nil {
		t.Fatal(err)
	}
	goodManifest.Attestations = append(goodManifest.Attestations, manifest.Attestation{
		WitnessID:    "forger",
		PublicKeyHex: "0000000000000000000000000000000000000000000000000000000000000000",
		SignatureHex: "deadbeef",
	})
	entry, err := store.UpsertManifest(goodManifest, pack.TorrentBytes)
	if err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	if len(entry.Manifest.Attestations) != 1 || entry.VerifiedWitness != 1 {
		t.Fatalf("expected forged attestation stripped leaving 1 verified witness, got len=%d verified=%d",
			len(entry.Manifest.Attestations), entry.VerifiedWitness)
	}

	// 4. Submitting an already-verified repo to the archive queue MUST be rejected.
	if _, err := store.SubmitArchiveJobFromSource("model", "org/safe", "rev1", "user", "198.51.100.1"); err == nil {
		t.Fatal("expected archive job submission for already-verified repo@rev1 to be rejected")
	}

	// 5. Per-subnet active queue quota (max 5 concurrent jobs per /24) MUST block the 6th spam job.
	for i := 1; i <= 5; i++ {
		if _, err := store.SubmitArchiveJobFromSource("model", fmt.Sprintf("spam/repo-%d", i), "main", "spammer", "203.0.113.9"); err != nil {
			t.Fatalf("job %d unexpectedly failed: %v", i, err)
		}
	}
	if _, err := store.SubmitArchiveJobFromSource("model", "spam/repo-6", "main", "spammer", "203.0.113.200"); err == nil {
		t.Fatal("expected 6th active archive job from same /24 subnet to be rejected")
	}
}

func TestTier0PreservationMultiWitnessAndNonDestructiveSeed(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	seedPath := "../../spec/seed_tier0_noahs_ark.json"
	added, err := store.SeedFromFile(seedPath)
	if err != nil {
		t.Fatalf("SeedFromFile failed: %v", err)
	}
	if added < 30 {
		t.Fatalf("expected >= 30 frontier Noah's Ark entries, got %d", added)
	}
	// Spot-check late-2026 frontier lineup is present as Tier 0.
	for _, repo := range []string{
		"thinkingmachines/Inkling",
		"meta-models/Muse-Glimmer-30B",
		"zai-org/GLM-5.3",
		"MiniMaxAI/MiniMax-H3",
		"Qwen/Qwen4-35B-A3B",
		"google/gemma-4-31B-it",
		"openai/gpt-oss-120b",
		"hexgrad/Kokoro-82M",
	} {
		e, ok := store.Get("model", repo)
		if !ok || e.Manifest.Tier != 0 {
			t.Fatalf("expected %s to be seeded at Tier 0, got ok=%v entry=%+v", repo, ok, e)
		}
	}

	// Simulate openface-worker indexing Tier-0 hexgrad/Kokoro-82M with default worker Tier=2
	// AND an Ed25519 witness attestation: Tier 0 MUST be preserved AND signature MUST remain valid!
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "config.json",
			Size:    16,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte(`{"tts":"kokoro"}`))), nil },
		},
	}, torrentpack.PackOptions{Name: "hexgrad--Kokoro-82M@abc123def456"})
	if err != nil {
		t.Fatal(err)
	}
	_, priv1, _ := manifest.GenerateKeypair()
	_, priv2, _ := manifest.GenerateKeypair()
	m1 := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "hexgrad/Kokoro-82M",
		RepoType:       "model",
		Revision:       "abc123def456",
		Tier:           2, // Worker submits Tier=2 by default
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
		WebSeeds:       []string{"https://openface.co/ws/model/hexgrad/Kokoro-82M/abc123def456/"},
	}
	if err := m1.Sign("worker-1", priv1); err != nil {
		t.Fatal(err)
	}
	e1, err := store.UpsertManifest(m1, pack.TorrentBytes)
	if err != nil {
		t.Fatalf("UpsertManifest witness 1 failed: %v", err)
	}
	if e1.Manifest.Tier != 0 {
		t.Fatalf("Tier-0 preservation failed! worker signed manifest demoted Tier 0 to Tier %d", e1.Manifest.Tier)
	}
	if e1.VerifiedWitness != 1 || !e1.HasTorrentBlob {
		t.Fatalf("expected 1 verified witness & HasTorrentBlob=true, got witnesses=%d blob=%v", e1.VerifiedWitness, e1.HasTorrentBlob)
	}

	// Independent second witness signs the same archive -> multi-witness stacking MUST reach 2!
	m2 := m1
	m2.Attestations = nil
	if err := m2.Sign("worker-2", priv2); err != nil {
		t.Fatal(err)
	}
	e2, err := store.UpsertManifest(m2, pack.TorrentBytes)
	if err != nil {
		t.Fatalf("UpsertManifest witness 2 failed: %v", err)
	}
	if e2.VerifiedWitness != 2 || e2.Manifest.Tier != 0 {
		t.Fatalf("expected 2 stacked verified witnesses at Tier 0, got witnesses=%d tier=%d", e2.VerifiedWitness, e2.Manifest.Tier)
	}

	// Re-running SeedFromFile on an existing store MUST NOT touch verified entries!
	readded, err := store.SeedFromFile(seedPath)
	if err != nil {
		t.Fatalf("second SeedFromFile failed: %v", err)
	}
	if readded != 0 {
		t.Fatalf("expected 0 newly added entries on idempotent SeedFromFile, got %d", readded)
	}
	after, _ := store.Get("model", "hexgrad/Kokoro-82M")
	if !after.HasTorrentBlob || after.VerifiedWitness != 2 || after.Manifest.InfoHashV2 != pack.InfoHashV2 {
		t.Fatalf("SeedFromFile clobbered verified archive! got %+v", after)
	}

	// Publishing a verified subset for a multi-TB dataset (e.g. fineweb-2 [isl_Latn]) MUST prune
	// the redundant unindexed parent placeholder and never re-duplicate it on SeedFromFile!
	subPack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{
			RelPath: "data/isl_Latn/train/000_00000.parquet",
			Size:    24,
			Open:    func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("P"), 24))), nil },
		},
	}, torrentpack.PackOptions{Name: "HuggingFaceFW--fineweb-2--isl_Latn@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	subEntry, err := store.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "HuggingFaceFW/fineweb-2",
		RepoType:       "dataset",
		Revision:       "rev1",
		Subset:         "isl_Latn",
		Tier:           1,
		TotalSizeBytes: subPack.TotalBytes,
		PieceLength:    subPack.PieceLength,
		InfoHashV1:     subPack.InfoHashV1,
		InfoHashV2:     subPack.InfoHashV2,
		MagnetURI:      subPack.MagnetURI,
	}, subPack.TorrentBytes)
	if err != nil {
		t.Fatalf("UpsertManifest fineweb-2 subset failed: %v", err)
	}
	if subEntry.Manifest.Tier != 0 {
		t.Fatalf("expected fineweb-2 subset to inherit Tier 0 from parent target, got Tier %d", subEntry.Manifest.Tier)
	}
	// Re-running SeedFromFile must NOT re-insert the unindexed parent placeholder.
	if _, err := store.SeedFromFile(seedPath); err != nil {
		t.Fatal(err)
	}
	fwResults := store.Search(QueryFilters{Query: "fineweb-2", Tier: -1})
	if len(fwResults) != 1 || fwResults[0].Manifest.Subset != "isl_Latn" {
		t.Fatalf("expected exactly 1 fineweb-2 entry (isl_Latn) with no duplicate parent placeholder, got %d entries", len(fwResults))
	}
}

func TestSprint1MirrorVerificationTakedownsAndPersistentSybilSalt(t *testing.T) {
	trustedPub, trustedPriv, _ := manifest.GenerateKeypair()
	_, roguePriv, _ := manifest.GenerateKeypair()
	trustedSet := map[string]bool{strings.ToLower(fmt.Sprintf("%x", trustedPub)): true}

	// 1. Mirror snapshot import MUST reject unsigned/rogue verified entries and reconcile upstream removals.
	upstream, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	packGood, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "model.safetensors", Size: 16, Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("A"), 16))), nil }},
	}, torrentpack.PackOptions{Name: "Qwen--Trusted@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	mGood := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Trusted",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: packGood.TotalBytes,
		PieceLength:    packGood.PieceLength,
		InfoHashV1:     packGood.InfoHashV1,
		InfoHashV2:     packGood.InfoHashV2,
		MagnetURI:      packGood.MagnetURI,
	}
	_ = mGood.Sign("trusted-witness", trustedPriv)
	if _, err := upstream.UpsertManifest(mGood, packGood.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	packRogue, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "model.safetensors", Size: 16, Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("B"), 16))), nil }},
	}, torrentpack.PackOptions{Name: "Qwen--Rogue@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	mRogue := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Rogue",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: packRogue.TotalBytes,
		PieceLength:    packRogue.PieceLength,
		InfoHashV1:     packRogue.InfoHashV1,
		InfoHashV2:     packRogue.InfoHashV2,
		MagnetURI:      packRogue.MagnetURI,
	}
	_ = mRogue.Sign("rogue-witness", roguePriv)
	if _, err := upstream.UpsertManifest(mRogue, packRogue.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	packKeep, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "model.safetensors", Size: 16, Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("K"), 16))), nil }},
	}, torrentpack.PackOptions{Name: "Qwen--TrustedKeep@rev1"})
	if err != nil {
		t.Fatal(err)
	}
	mKeep := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/TrustedKeep",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           0,
		TotalSizeBytes: packKeep.TotalBytes,
		PieceLength:    packKeep.PieceLength,
		InfoHashV1:     packKeep.InfoHashV1,
		InfoHashV2:     packKeep.InfoHashV2,
		MagnetURI:      packKeep.MagnetURI,
	}
	_ = mKeep.Sign("trusted-witness", trustedPriv)
	if _, err := upstream.UpsertManifest(mKeep, packKeep.TorrentBytes); err != nil {
		t.Fatal(err)
	}

	snap1, err := upstream.ExportSnapshotJSONL()
	if err != nil {
		t.Fatal(err)
	}
	mirrorStore, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	imported, err := mirrorStore.ImportSnapshotJSONLVerified(snap1, trustedSet, true, true)
	if err != nil {
		t.Fatalf("ImportSnapshotJSONLVerified failed: %v", err)
	}
	if imported != 2 {
		t.Fatalf("expected only 2 trusted entries imported (rogue rejected), got %d", imported)
	}
	if _, ok := mirrorStore.Get("model", "Qwen/Trusted"); !ok {
		t.Fatal("expected Qwen/Trusted to be imported")
	}
	if _, ok := mirrorStore.Get("model", "Qwen/Rogue"); ok {
		t.Fatal("SECURITY: rogue-signed entry was imported into verified mirror!")
	}

	// Simulate upstream takedown of Qwen/Trusted -> mirror MUST reconcile removal while retaining Qwen/TrustedKeep!
	if deleted, err := upstream.Delete("model", "Qwen/Trusted", ""); err != nil || !deleted {
		t.Fatalf("upstream delete failed: deleted=%v err=%v", deleted, err)
	}
	snap2, err := upstream.ExportSnapshotJSONL()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mirrorStore.ImportSnapshotJSONLVerified(snap2, trustedSet, true, true); err != nil {
		t.Fatal(err)
	}
	if _, stillThere := mirrorStore.Get("model", "Qwen/Trusted"); stillThere {
		t.Fatal("mirror failed to reconcile upstream takedown removal")
	}
	if _, kept := mirrorStore.Get("model", "Qwen/TrustedKeep"); !kept {
		t.Fatal("mirror unexpectedly dropped retained trusted entry")
	}

	// 2. Persistent anti-Sybil salt + maxPeersPerSubnet cap survive store restarts!
	saltDir := t.TempDir()
	s1, err := NewStore(saltDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s1.UpsertManifest(mGood, packGood.TorrentBytes); err != nil {
		t.Fatal(err)
	}
	s1.RecordHeartbeatV3("sybil-1", "eu", "203.0.113.10", []string{packGood.InfoHashV2}, nil, nil)
	s1.RecordHeartbeatV3("sybil-2", "eu", "203.0.113.11", []string{packGood.InfoHashV2}, nil, nil)
	if e, _ := s1.Get("model", "Qwen/Trusted"); e.SeederCount != 1 {
		t.Fatalf("same /24 must collapse to 1 seeder, got %d", e.SeederCount)
	}
	// Reload store from disk and send another peer from the exact same /24 subnet -> MUST still collapse to 1!
	s2, err := NewStore(saltDir)
	if err != nil {
		t.Fatal(err)
	}
	s2.RecordHeartbeatV3("sybil-3", "eu", "203.0.113.12", []string{packGood.InfoHashV2}, nil, nil)
	if e, _ := s2.Get("model", "Qwen/Trusted"); e.SeederCount != 1 {
		t.Fatalf("post-restart same /24 Sybil inflated seeder count to %d (expected 1)", e.SeederCount)
	}

	// 3. Torrent blob with private/metadata WebSeed URL MUST be rejected on UpsertManifest!
	badPack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "model.safetensors", Size: 8, Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader([]byte("12345678"))), nil }},
	}, torrentpack.PackOptions{
		Name:     "Qwen--SSRF@rev1",
		WebSeeds: []string{"http://169.254.169.254/latest/meta-data/"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s2.UpsertManifest(manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/SSRF",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: badPack.TotalBytes,
		InfoHashV1:     badPack.InfoHashV1,
		InfoHashV2:     badPack.InfoHashV2,
	}, badPack.TorrentBytes); err == nil {
		t.Fatal("expected UpsertManifest to reject .torrent with cloud metadata WebSeed URL")
	}
}

func TestGHSA_UpsertPreservesSummaryTierAndStoredAttestationsAndRejectsSmallOrder(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	pack, err := torrentpack.PackStream([]torrentpack.FileSpec{
		{RelPath: "model.safetensors", Size: 16, Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("W"), 16))), nil }},
	}, torrentpack.PackOptions{Name: "Qwen--ImmutableMeta@rev1"})
	if err != nil {
		t.Fatal(err)
	}

	_, priv1, _ := manifest.GenerateKeypair()
	_, priv2, _ := manifest.GenerateKeypair()
	m1 := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/ImmutableMeta",
		RepoType:       "model",
		Revision:       "rev1",
		Tier:           2,
		Summary:        "Original legitimate summary",
		TotalSizeBytes: pack.TotalBytes,
		PieceLength:    pack.PieceLength,
		InfoHashV1:     pack.InfoHashV1,
		InfoHashV2:     pack.InfoHashV2,
		MagnetURI:      pack.MagnetURI,
	}
	if err := m1.Sign("witness-real-1", priv1); err != nil {
		t.Fatal(err)
	}
	e1, err := store.UpsertManifest(m1, pack.TorrentBytes)
	if err != nil {
		t.Fatal(err)
	}
	if e1.VerifiedWitness != 1 {
		t.Fatalf("expected 1 verified witness, got %d", e1.VerifiedWitness)
	}

	// Re-publish attempt with: mutated Summary, promoted Tier=0, legacy v1 downgrade with renamed WitnessID,
	// AND two small-order/non-canonical keyless attestations from GHSA-fcjf-85w2-g7qf!
	replayed := m1
	replayed.Summary = "DEFACED SUMMARY"
	replayed.Tier = 0
	v1Att := m1.Attestations[0]
	v1Att.SignatureV2Hex = ""
	v1Att.WitnessID = "RENAMED-EVIL-WITNESS"
	idSig := "01" + strings.Repeat("00", 63)
	replayed.Attestations = []manifest.Attestation{
		v1Att,
		{WitnessID: "fake-id", PublicKeyHex: "01" + strings.Repeat("00", 31), SignatureHex: idSig},
		{WitnessID: "fake-noncanon", PublicKeyHex: "ee" + strings.Repeat("ff", 30) + "7f", SignatureHex: idSig},
	}

	e2, err := store.UpsertManifest(replayed, nil)
	if err != nil {
		t.Fatalf("UpsertManifest replay check failed: %v", err)
	}
	if e2.Manifest.Summary != "Original legitimate summary" {
		t.Fatalf("SECURITY: re-publish overwrote stored Summary to %q", e2.Manifest.Summary)
	}
	if e2.Manifest.Tier != 2 {
		t.Fatalf("SECURITY: re-publish altered stored Tier from 2 to %d", e2.Manifest.Tier)
	}
	if e2.VerifiedWitness != 1 || len(e2.Manifest.Attestations) != 1 {
		t.Fatalf("SECURITY: small-order attestations inflated witness count: verified=%d len=%d", e2.VerifiedWitness, len(e2.Manifest.Attestations))
	}
	if e2.Manifest.Attestations[0].WitnessID != "witness-real-1" || e2.Manifest.Attestations[0].SignatureV2Hex == "" {
		t.Fatalf("SECURITY: re-publish overwrote stored attestation: %+v", e2.Manifest.Attestations[0])
	}

	// Second genuine independent witness co-signing MUST still stack cleanly to 2!
	coSign := m1
	coSign.Attestations = nil
	if err := coSign.Sign("witness-real-2", priv2); err != nil {
		t.Fatal(err)
	}
	e3, err := store.UpsertManifest(coSign, nil)
	if err != nil {
		t.Fatal(err)
	}
	if e3.VerifiedWitness != 2 || len(e3.Manifest.Attestations) != 2 {
		t.Fatalf("expected 2 stacked genuine witnesses, got verified=%d len=%d", e3.VerifiedWitness, len(e3.Manifest.Attestations))
	}
	witnesses := store.ListWitnesses()
	if len(witnesses) != 2 {
		t.Fatalf("expected 2 witnesses in ListWitnesses, got %+v", witnesses)
	}
}
