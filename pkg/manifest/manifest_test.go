package manifest

import (
	"testing"
	"time"
)

func TestManifestMultiWitnessSignAndTamperDetection(t *testing.T) {
	m := &Manifest{
		SchemaVersion:  SchemaVersion,
		RepoID:         "Qwen/Qwen2.5-7B-Instruct",
		RepoType:       "model",
		Revision:       "a09a35458c702b33eeacc393d103063234e8bc28",
		License:        "Apache-2.0",
		TotalSizeBytes: 15200000000,
		PieceLength:    8388608,
		InfoHashV1:     "0123456789abcdef0123456789abcdef01234567",
		InfoHashV2:     "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		MagnetURI:      "magnet:?xt=urn:btmh:12200123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		Files: []FileEntry{
			{Path: "model.safetensors", SizeBytes: 15200000000, SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		},
		Security:  AuditSecurity([]FileEntry{{Path: "model.safetensors"}}),
		CreatedAt: time.Now().UTC(),
	}

	if m.Security.Status != "safe" || m.Security.HasPickleFiles {
		t.Fatalf("expected safe audit, got %+v", m.Security)
	}

	_, priv1, err := GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	_, priv2, err := GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}

	if err := m.Sign("witness-eu-1", priv1); err != nil {
		t.Fatal(err)
	}
	if err := m.Sign("witness-us-2", priv2); err != nil {
		t.Fatal(err)
	}
	// Duplicate signature from same witness key should not double-count.
	if err := m.Sign("witness-eu-1-dup", priv1); err != nil {
		t.Fatal(err)
	}

	if count := m.VerifiedWitnessCount(); count != 2 {
		t.Fatalf("expected 2 unique verified witnesses, got %d", count)
	}

	// Tampering with infohash must immediately invalidate all witness signatures.
	m.InfoHashV2 = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	if count := m.VerifiedWitnessCount(); count != 0 {
		t.Fatalf("expected 0 verified witnesses after tamper, got %d", count)
	}
}

func TestPickleSecurityAudit(t *testing.T) {
	audit := AuditSecurity([]FileEntry{
		{Path: "config.json"},
		{Path: "pytorch_model.bin"},
		{Path: "weights/adapter.pt"},
	})
	if audit.Status != "caution_pickle" || !audit.HasPickleFiles || len(audit.PickleFiles) != 2 {
		t.Fatalf("expected caution_pickle with 2 files, got %+v", audit)
	}
}
