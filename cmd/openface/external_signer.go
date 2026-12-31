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
	"runtime"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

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
		started := time.Now()
		att, err := runWitnessSigner(ctx, command, input)
		if err != nil {
			return manifest.Attestation{}, err
		}
		if !signerTimeValid(att.SignedAt, started, time.Now()) {
			return manifest.Attestation{}, fmt.Errorf("invalid external signer signed_at: expected whole seconds within one minute of the signing interval (check the signer clock)")
		}
		key, ok := manifest.ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !ok || key != expected || att.WitnessID != id ||
			strings.TrimSpace(att.SignatureV2Hex) == "" || !manifest.VerifyAttestationWithDigest(att, digest) {
			return manifest.Attestation{}, fmt.Errorf("invalid external witness attestation")
		}
		return att, nil
	}, nil
}

// Allow clock skew on both sides of the call, including time spent waiting
// for approval. The v2 signature binds the timestamp to whole seconds.
func signerTimeValid(signedAt, start, end time.Time) bool {
	return signedAt.Nanosecond() == 0 &&
		!signedAt.Before(start.Truncate(time.Second).Add(-time.Minute)) &&
		!signedAt.After(end.Add(time.Minute))
}

// Avoid retaining unbounded data from a malfunctioning signer.
type signerOutput struct{ data bytes.Buffer }

func (o *signerOutput) Write(p []byte) (int, error) {
	if len(p) > 8192-o.data.Len() {
		return 0, fmt.Errorf("signer output exceeds 8 KiB")
	}
	return o.data.Write(p)
}

// Drain stderr even when it exceeds the limit. Keep the last diagnostic
// without letting a noisy signer fill memory or block on a full pipe.
type signerStderr struct{ data bytes.Buffer }

func (s *signerStderr) Write(p []byte) (int, error) {
	const limit = 2048
	n := len(p)
	if n >= limit {
		s.data.Reset()
		p = p[n-limit:]
	} else if excess := s.data.Len() + n - limit; excess > 0 {
		s.data.Next(excess)
	}
	s.data.Write(p)
	return n, nil
}

// Keep errors on a single line. Escaping arbitrary binary bytes with %q
// would expand the captured tail well beyond its byte limit.
func (s *signerStderr) annotate(err error) error {
	detail := strings.Map(func(r rune) rune {
		if r == utf8.RuneError || !unicode.IsPrint(r) {
			return ' '
		}
		return r
	}, s.data.String())
	if detail = strings.TrimSpace(detail); detail != "" {
		return fmt.Errorf("%w: %s", err, detail)
	}
	return err
}

func signerEnvironment(platform string) []string {
	env := []string{}
	names := []string{"HOME", "PATH", "USERPROFILE", "SystemRoot", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"}
	switch platform {
	case "windows":
		names = append(names, "TEMP", "TMP", "APPDATA", "LOCALAPPDATA")
	case "darwin":
		names = append(names, "TMPDIR")
	}
	for _, name := range names {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

func runWitnessSigner(parent context.Context, command string, req signingRequest) (manifest.Attestation, error) {
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	input, err := json.Marshal(req)
	if err != nil {
		return manifest.Attestation{}, err
	}
	cmd := exec.CommandContext(ctx, command)
	cmd.WaitDelay = time.Second
	cmd.Env = signerEnvironment(runtime.GOOS)
	var output signerOutput
	var stderr signerStderr
	cmd.Stdin = bytes.NewReader(append(input, '\n'))
	cmd.Stdout = &output
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return manifest.Attestation{}, ctx.Err()
		}
		return manifest.Attestation{}, stderr.annotate(fmt.Errorf("external signer failed: %w", err))
	}
	// Check the wire value before time.Time can normalize an invalid offset
	// or discard fractional digits. The v2 signing message uses UTC seconds.
	var reply struct {
		manifest.Attestation
		SignedAt string `json:"signed_at"`
	}
	if err := json.Unmarshal(output.data.Bytes(), &reply); err != nil {
		return manifest.Attestation{}, stderr.annotate(fmt.Errorf("invalid JSON from external signer"))
	}
	signedAt, err := time.Parse(time.RFC3339, reply.SignedAt)
	if err != nil || reply.SignedAt != signedAt.UTC().Format(time.RFC3339) {
		return manifest.Attestation{}, stderr.annotate(fmt.Errorf("invalid external signer signed_at: expected YYYY-MM-DDTHH:MM:SSZ"))
	}
	reply.Attestation.SignedAt = signedAt
	return reply.Attestation, nil
}
