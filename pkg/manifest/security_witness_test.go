package manifest

import (
	"encoding/hex"
	"testing"
	"time"
)

func TestAuditSecurityPickleAndPythonDetection(t *testing.T) {
	safe := AuditSecurity([]FileEntry{
		{Path: "config.json", SizeBytes: 512},
		{Path: "model-00001-of-00002.safetensors", SizeBytes: 1000},
		{Path: "quant-Q4_K_M.gguf", SizeBytes: 2000},
	})
	if safe.Status != "safe" || safe.HasPickleFiles || safe.HasPythonCode {
		t.Fatalf("expected safe audit, got %+v", safe)
	}

	pyOnly := AuditSecurity([]FileEntry{
		{Path: "model.safetensors", SizeBytes: 1000},
		{Path: "modeling_custom.py", SizeBytes: 300},
		{Path: "configuration_custom.py", SizeBytes: 200},
	})
	if pyOnly.Status != "caution_python_code" || pyOnly.HasPickleFiles || !pyOnly.HasPythonCode || len(pyOnly.PythonFiles) != 2 {
		t.Fatalf("expected caution_python_code with 2 files, got %+v", pyOnly)
	}

	pickleOnly := AuditSecurity([]FileEntry{
		{Path: "pytorch_model.bin", SizeBytes: 1000},
		{Path: "weights.pth", SizeBytes: 500},
	})
	if pickleOnly.Status != "caution_pickle" || !pickleOnly.HasPickleFiles || pickleOnly.HasPythonCode || len(pickleOnly.PickleFiles) != 2 {
		t.Fatalf("expected caution_pickle with 2 files, got %+v", pickleOnly)
	}

	both := AuditSecurity([]FileEntry{
		{Path: "weights.pt", SizeBytes: 1000},
		{Path: "tokenization_custom.py", SizeBytes: 400},
	})
	if both.Status != "caution_pickle_and_code" || !both.HasPickleFiles || !both.HasPythonCode {
		t.Fatalf("expected caution_pickle_and_code, got %+v", both)
	}
}

func TestWitnessPinningAndTamperRejection(t *testing.T) {
	trustedPub, trustedPriv, err := GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	roguePub, roguePriv, err := GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	trustedSet := ParseTrustedWitnessKeys(hex.EncodeToString(trustedPub))

	m := Manifest{
		SchemaVersion:  SchemaVersion,
		RepoID:         "Qwen/Qwen3-0.6B-FP8",
		RepoType:       "model",
		Revision:       "deadbeef",
		TotalSizeBytes: 1024,
		InfoHashV2:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Files: []FileEntry{
			{Path: "modeling_qwen.py", SizeBytes: 512, SHA256: "1111111111111111111111111111111111111111111111111111111111111111"},
		},
		// Simulate an older v0.2 manifest signed without HasPythonCode set.
		Security: SecurityAudit{
			Status:         "safe",
			HasPickleFiles: false,
		},
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	}

	if err := m.Sign("official-witness", trustedPriv); err != nil {
		t.Fatal(err)
	}

	// Valid trusted witness must pass, and EffectiveSecurity must detect .py WITHOUT breaking the signature!
	wid, ok := m.VerifyTrustedWitness(trustedSet)
	if !ok || wid != "official-witness" {
		t.Fatalf("expected valid trusted witness, got wid=%q ok=%v", wid, ok)
	}
	eff := EffectiveSecurity(m)
	if !eff.HasPythonCode || len(eff.PythonFiles) != 1 {
		t.Fatalf("expected EffectiveSecurity to detect .py retroactively, got %+v", eff)
	}
	if _, stillOK := m.VerifyTrustedWitness(trustedSet); !stillOK {
		t.Fatal("EffectiveSecurity must not invalidate existing Ed25519 signature")
	}

	// Tampering with a file SHA-256 MUST fail verification.
	tampered := m
	tampered.Files = append([]FileEntry(nil), m.Files...)
	tampered.Files[0].SHA256 = "9999999999999999999999999999999999999999999999999999999999999999"
	if _, ok := tampered.VerifyTrustedWitness(trustedSet); ok {
		t.Fatal("tampered manifest must fail VerifyTrustedWitness")
	}
	if !tampered.HasInvalidAttestation() {
		t.Fatal("tampered manifest must report HasInvalidAttestation=true")
	}

	// Valid signature from an UNTRUSTED rogue key MUST fail trusted pinning.
	rogueManifest := m
	rogueManifest.Attestations = nil
	if err := rogueManifest.Sign("rogue-witness", roguePriv); err != nil {
		t.Fatal(err)
	}
	if rogueManifest.HasInvalidAttestation() {
		t.Fatal("rogue signature itself is mathematically valid for roguePub")
	}
	if _, ok := rogueManifest.VerifyTrustedWitness(trustedSet); ok {
		t.Fatalf("untrusted witness key %x must NOT pass trusted witness pinning", roguePub)
	}
}

func TestResolveTrustedWitnessKeys(t *testing.T) {
	t.Setenv("OPENFACE_TRUSTED_WITNESSES", "")

	keys, enforce := ResolveTrustedWitnessKeys("https://openface.co", "")
	if !enforce || len(keys) != len(DefaultTrustedWitnessKeys) {
		t.Fatalf("expected official openface.co to enforce %d default pins, got enforce=%v len=%d", len(DefaultTrustedWitnessKeys), enforce, len(keys))
	}

	keys, enforce = ResolveTrustedWitnessKeys("https://us.mirror.openface.co", "")
	if !enforce || len(keys) != len(DefaultTrustedWitnessKeys) {
		t.Fatalf("expected official mirror subdomain to enforce default pins")
	}

	keys, enforce = ResolveTrustedWitnessKeys("http://127.0.0.1:8080", "")
	if enforce || len(keys) != 0 {
		t.Fatalf("expected localhost custom gateway without explicit pins to stay unforced, got enforce=%v", enforce)
	}

	pub, _, _ := GenerateKeypair()
	keys, enforce = ResolveTrustedWitnessKeys("http://127.0.0.1:8080", hex.EncodeToString(pub))
	if !enforce || !keys[hex.EncodeToString(pub)] {
		t.Fatalf("expected explicit --trusted-witnesses override to enforce on custom gateway")
	}

	// Official EU Tor .onion mirror MUST automatically enforce OpenFace witness pins!
	keys, enforce = ResolveTrustedWitnessKeys("http://"+DefaultTorOnionHost, "")
	if !enforce || len(keys) != len(DefaultTrustedWitnessKeys) {
		t.Fatalf("expected official Tor .onion mirror to enforce %d default pins, got enforce=%v len=%d", len(DefaultTrustedWitnessKeys), enforce, len(keys))
	}

	// Strict key parser MUST reject malformed keys instead of silently ignoring them.
	if _, err := ParseTrustedWitnessKeysStrict("not-a-valid-key"); err == nil {
		t.Fatal("expected ParseTrustedWitnessKeysStrict to reject malformed key")
	}
	if _, err := ParseTrustedWitnessKeysStrict(hex.EncodeToString(pub) + ",badkey"); err == nil {
		t.Fatal("expected ParseTrustedWitnessKeysStrict to reject mixed valid/malformed keys")
	}
	strictKeys, err := ParseTrustedWitnessKeysStrict(hex.EncodeToString(pub))
	if err != nil || !strictKeys[hex.EncodeToString(pub)] {
		t.Fatalf("expected valid key to pass ParseTrustedWitnessKeysStrict, got err=%v", err)
	}
}
