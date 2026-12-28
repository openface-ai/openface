package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/openface-ai/openface/pkg/manifest"
)

func TestExternalWitness(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("test fixture uses a POSIX executable")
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
	cmd := filepath.Join(t.TempDir(), "test signer")
	write := func(body string) {
		t.Helper()
		if err := os.WriteFile(cmd, []byte("#!/bin/sh\n"+body+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	reply := func(a manifest.Attestation) {
		raw, err := json.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		write(`test -z "$HF_TOKEN" || exit 8
read -r line
printf '%s' "$line" > "$0.request"
printf '%s' '` + string(raw) + `'`)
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
	att.SignatureV2Hex = ""
	reply(att)
	if _, err := signer(m, "lab"); err == nil {
		t.Fatal("accepted missing v2 signature")
	}
	for _, body := range []string{"exit 9", "echo invalid", "head -c 9000 /dev/zero"} {
		write(body)
		if _, err := signer(m, "lab"); err == nil {
			t.Fatal("accepted invalid signer output")
		}
	}
}
