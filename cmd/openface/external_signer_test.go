package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/manifest"
)

func TestExternalWitness(t *testing.T) {
	dir := t.TempDir()
	cmd := filepath.Join(dir, "test signer")
	if runtime.GOOS == "windows" {
		cmd += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", cmd, "./testdata/witness_signer.go").CombinedOutput(); err != nil {
		t.Fatalf("build test signer: %v: %s", err, out)
	}
	for _, name := range []string{"TMPDIR", "TEMP", "TMP", "APPDATA", "LOCALAPPDATA"} {
		t.Setenv(name, dir)
	}
	pub, priv, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	key := hex.EncodeToString(pub)
	m := manifest.Manifest{RepoType: "model", RepoID: "org/model", Revision: "abc"}
	signed := m
	if err := signed.Sign("lab", priv); err != nil {
		t.Fatal(err)
	}
	att := signed.Attestations[0]
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(cmd+".reply", []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	reply := func(a manifest.Attestation) {
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		write(string(raw))
	}
	reply(att)
	t.Setenv("HF_TOKEN", "fixture")
	ctx := context.Background()
	signer, err := newWitnessSigner(ctx, "", cmd, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := signer(m, "lab"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(cmd + ".request")
	if err != nil {
		t.Fatal(err)
	}
	var req signingRequest
	digest, err := m.CanonicalDigest()
	if err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal(raw, &req) != nil || req.Digest != hex.EncodeToString(digest[:]) || req.WitnessID != "lab" || req.Purpose != "openface-witness-attestation" || req.Version != 1 {
		t.Fatal("unexpected signing request")
	}
	if _, err := newWitnessSigner(ctx, "key", cmd, key); err == nil {
		t.Fatal("accepted two signers")
	}
	if _, err := newWitnessSigner(ctx, "", cmd, ""); err == nil {
		t.Fatal("accepted missing key pin")
	}
	if _, err := signer(m, "other"); err == nil {
		t.Fatal("accepted wrong witness")
	}
	other, _, _ := ed25519.GenerateKey(nil)
	wrong, err := newWitnessSigner(ctx, "", cmd, hex.EncodeToString(other))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wrong(m, "lab"); err == nil {
		t.Fatal("accepted wrong key")
	}
	changed := m
	changed.Revision = "other"
	if _, err := signer(changed, "lab"); err == nil {
		t.Fatal("accepted signature for another revision")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := runWitnessSigner(cancelled, cmd, req); err == nil {
		t.Fatal("ignored cancellation")
	}
	// Go's time parser can silently truncate precision or accept a UTC
	// offset that cannot be marshaled back to JSON. Require the signed form.
	raw, err = json.Marshal(att)
	if err != nil {
		t.Fatal(err)
	}
	canonical := att.SignedAt.Format(time.RFC3339)
	for _, stamp := range []string{
		strings.TrimSuffix(canonical, "Z") + ".0000000001Z",
		att.SignedAt.Add(24*time.Hour).Format("2006-01-02T15:04:05") + "+24:00",
	} {
		write(strings.Replace(string(raw), canonical, stamp, 1))
		if _, err := signer(m, "lab"); err == nil || !strings.Contains(err.Error(), "signed_at") {
			t.Errorf("expected signed_at error for %q, got %v", stamp, err)
		}
	}
	for _, offset := range []time.Duration{-24 * time.Hour, 24 * time.Hour} {
		shifted := att
		shifted.SignedAt = att.SignedAt.Add(offset)
		message := "openface-witness-v2\nlab\n" + shifted.SignedAt.Format(time.RFC3339) + "\n" + req.Digest
		shifted.SignatureV2Hex = hex.EncodeToString(ed25519.Sign(priv, []byte(message)))
		if !manifest.VerifyAttestationWithDigest(shifted, digest) {
			t.Fatal("invalid test signature")
		}
		reply(shifted)
		if _, err := signer(m, "lab"); err == nil || !strings.Contains(err.Error(), "signed_at") {
			t.Fatalf("expected timestamp error for %v, got %v", offset, err)
		}
	}
	att.SignatureV2Hex = ""
	reply(att)
	if _, err := signer(m, "lab"); err == nil {
		t.Fatal("accepted missing v2 signature")
	}
	for _, body := range []string{"silent", "invalid", strings.Repeat("x", 9000)} {
		write(body)
		if _, err := signer(m, "lab"); err == nil {
			t.Fatal("accepted invalid signer output")
		}
	}
	write("malformed")
	if _, err := signer(m, "lab"); err == nil || !strings.Contains(err.Error(), "vault locked") {
		t.Errorf("missing diagnostic for malformed output: %v", err)
	}
	write("fail")
	_, err = signer(m, "lab")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("expected signer exit code 3, got %v", err)
	}
	msg := err.Error()
	if !strings.Contains(msg, "approval denied") || len(msg) > 2200 || strings.ContainsAny(msg, "\n\x1b") || strings.Contains(msg, "discard this") {
		t.Fatalf("expected a bounded, single-line diagnostic, got %d bytes", len(msg))
	}
}

// Exercise every allowlist even when CI only runs on one platform.
func TestSignerEnvironment(t *testing.T) {
	dirs := map[string]string{"TMPDIR": "darwin", "TEMP": "windows", "TMP": "windows", "APPDATA": "windows", "LOCALAPPDATA": "windows"}
	for name := range dirs {
		t.Setenv(name, "fixture")
	}
	t.Setenv("HF_TOKEN", "fixture")
	for _, platform := range []string{"linux", "darwin", "windows"} {
		env := signerEnvironment(platform)
		for name, target := range dirs {
			if slices.Contains(env, name+"=fixture") != (platform == target) {
				t.Errorf("unexpected %s handling on %s", name, platform)
			}
		}
		if slices.Contains(env, "HF_TOKEN=fixture") {
			t.Errorf("forwarded HF_TOKEN on %s", platform)
		}
	}
}

func TestSignerTimeValid(t *testing.T) {
	start := time.Unix(1700000000, 0)
	end := start.Add(85 * time.Second)
	for _, valid := range []time.Time{start.Add(-time.Minute), start, end, end.Add(time.Minute)} {
		if !signerTimeValid(valid, start, end) {
			t.Errorf("rejected timestamp %v during an approval wait", valid)
		}
	}
	for _, invalid := range []time.Time{{}, start.Add(-61 * time.Second), end.Add(61 * time.Second), start.Add(time.Millisecond)} {
		if signerTimeValid(invalid, start, end) {
			t.Errorf("accepted timestamp %v", invalid)
		}
	}
}
