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

func TestGHSA_SmallOrderAndNonCanonicalKeysRejected(t *testing.T) {
	// Exact PoC from GHSA-fcjf-85w2-g7qf: canonical identity point, non-canonical y = p+1,
	// plus all remaining E[8] torsion points with R=identity, S=0.
	badKeys := []string{
		"0100000000000000000000000000000000000000000000000000000000000000", // (0, 1) order 1
		"eeffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // y = p + 1 non-canonical
		"0100000000000000000000000000000000000000000000000000000000000080", // (0, 1) non-canonical sign
		"ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f", // (0, p-1) order 2
		"0000000000000000000000000000000000000000000000000000000000000000", // order 4
		"0000000000000000000000000000000000000000000000000000000000000080", // order 4
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a", // order 8
		"c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa", // order 8
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05", // order 8
		"26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85", // order 8
	}
	idSigHex := "01" + "0000000000000000000000000000000000000000000000000000000000000000" +
		"00000000000000000000000000000000000000000000000000000000000000"

	m := Manifest{
		SchemaVersion:  SchemaVersion,
		RepoID:         "Qwen/Qwen3-0.6B-FP8",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: 1024,
		InfoHashV2:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}
	for i, k := range badKeys {
		if _, err := ParseTrustedWitnessKeysStrict(k); err == nil {
			t.Fatalf("ParseTrustedWitnessKeysStrict must reject small-order/non-canonical key %s", k)
		}
		m.Attestations = append(m.Attestations, Attestation{
			WitnessID:    "keyless-forger-" + string(rune('a'+i)),
			PublicKeyHex: k,
			SignatureHex: idSigHex,
			SignedAt:     time.Now().UTC(),
		})
	}
	if cnt := m.VerifiedWitnessCount(); cnt != 0 {
		t.Fatalf("SECURITY: small-order/non-canonical keys counted as %d verified witnesses (want 0)", cnt)
	}
	if !m.HasInvalidAttestation() {
		t.Fatal("SECURITY: HasInvalidAttestation must return true for small-order/non-canonical keys")
	}
}

func TestGHSA_WitnessV2BindsNameAndTimeAndV1SpoofResistantLabels(t *testing.T) {
	pub, priv, err := GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	pubHex := hex.EncodeToString(pub)
	trusted := map[string]bool{pubHex: true}

	m := Manifest{
		SchemaVersion:  SchemaVersion,
		RepoID:         "Qwen/TestBinding",
		RepoType:       "model",
		Revision:       "rev1",
		TotalSizeBytes: 512,
		InfoHashV2:     "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}
	if err := m.Sign("real-witness-node", priv); err != nil {
		t.Fatal(err)
	}
	if m.Attestations[0].SignatureV2Hex == "" {
		t.Fatal("expected Sign() to populate SignatureV2Hex")
	}
	if wid, ok := m.VerifyTrustedWitness(trusted); !ok || wid != "real-witness-node" {
		t.Fatalf("expected verified v2 witness label 'real-witness-node', got wid=%q ok=%v", wid, ok)
	}

	// 1. Renaming witness_id on a v2-signed manifest MUST fail verification!
	renamed := m
	renamed.Attestations = append([]Attestation(nil), m.Attestations...)
	renamed.Attestations[0].WitnessID = "spoofed-openai-witness"
	if !renamed.HasInvalidAttestation() {
		t.Fatal("SECURITY: renaming witness_id on v2 attestation must set HasInvalidAttestation=true")
	}
	if _, ok := renamed.VerifyTrustedWitness(trusted); ok {
		t.Fatal("SECURITY: renamed v2 attestation must fail VerifyTrustedWitness")
	}
	if cnt := renamed.VerifiedWitnessCount(); cnt != 0 {
		t.Fatalf("SECURITY: renamed v2 attestation must not count as verified, got %d", cnt)
	}

	// 2. Altering signed_at on a v2-signed manifest MUST fail verification!
	backdated := m
	backdated.Attestations = append([]Attestation(nil), m.Attestations...)
	backdated.Attestations[0].SignedAt = m.Attestations[0].SignedAt.Add(-24 * time.Hour)
	if !backdated.HasInvalidAttestation() {
		t.Fatal("SECURITY: altering signed_at on v2 attestation must set HasInvalidAttestation=true")
	}
	if _, ok := backdated.VerifyTrustedWitness(trusted); ok {
		t.Fatal("SECURITY: backdated v2 attestation must fail VerifyTrustedWitness")
	}

	// 3. Downgrading to legacy v1 (stripping SignatureV2Hex) & renaming witness_id:
	// legacy signature still verifies for backward compatibility, but VerifyTrustedWitness MUST NOT
	// display the forged witness_id!
	v1Downgraded := m
	v1Downgraded.Attestations = append([]Attestation(nil), m.Attestations...)
	v1Downgraded.Attestations[0].SignatureV2Hex = ""
	v1Downgraded.Attestations[0].WitnessID = "spoofed-label"
	wid, ok := v1Downgraded.VerifyTrustedWitness(trusted)
	if !ok {
		t.Fatal("expected legacy v1 signature to remain backward-compatible")
	}
	if wid == "spoofed-label" {
		t.Fatalf("SECURITY: legacy v1 attestation displayed untrusted spoofed label %q", wid)
	}
}
