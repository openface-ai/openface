package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/manifest"
)

type witnessSigner func(manifest.Manifest, string) (manifest.Attestation, error)

type signingRequest struct {
	Version    int    `json:"version"`
	Purpose    string `json:"purpose"`
	RepoType   string `json:"repo_type"`
	RepoID     string `json:"repo_id"`
	Revision   string `json:"revision"`
	InfoHashV2 string `json:"infohash_v2"`
	WitnessID  string `json:"witness_id"`
	Digest     string `json:"canonical_digest_hex"`
}

func newWitnessSigner(ctx context.Context, keyFile, command, publicKey string) (witnessSigner, error) {
	if (command == "") == (keyFile == "") {
		return nil, fmt.Errorf("specify exactly one of --sign-key or --sign-cmd")
	}
	if command == "" {
		if publicKey != "" {
			return nil, fmt.Errorf("--sign-pubkey requires --sign-cmd")
		}
		priv, err := loadPrivateKeyHex(keyFile)
		if err != nil {
			return nil, err
		}
		return localSigner(priv), nil
	}
	if !filepath.IsAbs(command) {
		return nil, fmt.Errorf("--sign-cmd requires an absolute executable path")
	}
	if _, err := exec.LookPath(command); err != nil {
		return nil, err
	}
	expected, ok := manifest.ParseCanonicalEd25519PublicKey(publicKey)
	if !ok {
		return nil, fmt.Errorf("--sign-cmd requires a valid --sign-pubkey")
	}
	return func(m manifest.Manifest, id string) (manifest.Attestation, error) {
		digest, err := m.CanonicalDigest()
		if err != nil {
			return manifest.Attestation{}, err
		}
		input := signingRequest{
			Version:    1,
			Purpose:    "openface-witness-attestation",
			RepoType:   m.RepoType,
			RepoID:     m.RepoID,
			Revision:   m.Revision,
			InfoHashV2: m.InfoHashV2,
			WitnessID:  id,
			Digest:     hex.EncodeToString(digest[:]),
		}
		att, err := runWitnessSigner(ctx, command, input)
		if err != nil {
			return manifest.Attestation{}, err
		}
		key, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !ok || key != expected || att.WitnessID != id || att.SignedAt.IsZero() ||
			strings.TrimSpace(att.SignatureV2Hex) == "" || !manifest.VerifyAttestationWithDigest(att, digest) {
			return manifest.Attestation{}, fmt.Errorf("invalid external witness attestation")
		}
		return att, nil
	}, nil
}

// Avoid retaining unbounded data from a malfunctioning signer.
type signerOutput struct{ data bytes.Buffer }

func (o *signerOutput) Write(p []byte) (int, error) {
	if len(p) > 8192-o.data.Len() {
		return 0, fmt.Errorf("signer output exceeds 8 KiB")
	}
	return o.data.Write(p)
}

func runWitnessSigner(parent context.Context, command string, req signingRequest) (manifest.Attestation, error) {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	input, err := json.Marshal(req)
	if err != nil {
		return manifest.Attestation{}, err
	}
	cmd := exec.CommandContext(ctx, command)
	cmd.WaitDelay = time.Second
	cmd.Env = []string{}
	for _, name := range []string{"HOME", "PATH", "USERPROFILE", "SystemRoot", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
		if value, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
	}
	var output signerOutput
	cmd.Stdin = bytes.NewReader(append(input, '\n'))
	cmd.Stdout = &output
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return manifest.Attestation{}, ctx.Err()
		}
		return manifest.Attestation{}, fmt.Errorf("external signer failed: %w", err)
	}
	var att manifest.Attestation
	if err := json.Unmarshal(output.data.Bytes(), &att); err != nil {
		return manifest.Attestation{}, fmt.Errorf("invalid JSON from external signer")
	}
	return att, nil
}
