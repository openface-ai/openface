package manifest

import (
	"crypto/ed25519"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strings"
)

// DefaultTorOnionHost is the official OpenFace EU Tor v3 mirror onion hostname,
// pinned alongside openface.co so Tor users retain strict Ed25519 witness verification.
const DefaultTorOnionHost = "khhesi4kbuidv7rxsrvxhzfltwpfycnfhqu6ss2tlml347o7xlu5krid.onion"

// DefaultTrustedWitnessKeys pins OpenFace's official Ed25519 witness public keys (hex).
// Clients connecting to openface.co or *.openface.co verify manifests against these keys
// by default so a compromised mirror or MITM cannot forge manifests or swap weights.
// Operators can override this set via --trusted-witnesses or OPENFACE_TRUSTED_WITNESSES.
var DefaultTrustedWitnessKeys = []string{
	"1040fc46439a75614f4efeda20008ee3774a859080b1646e64fa0580fd636e71", // openface-epyc-datasets (10 Gbps primary witness)
	"61c4c7ba48d414f6a3b191271d2e08e8ab2bfb9a7b22bc3e12c047838c0c0837", // openface-witness-1 (Helsinki witness)
}

// DefaultTrustedWitnessNames maps OpenFace's pinned witness public keys to their authoritative
// labels so legacy v1 attestations (where witness_id is outside the signature) cannot have
// their displayed name spoofed by renaming the unsigned field.
var DefaultTrustedWitnessNames = map[string]string{
	"1040fc46439a75614f4efeda20008ee3774a859080b1646e64fa0580fd636e71": "openface-epyc-datasets",
	"61c4c7ba48d414f6a3b191271d2e08e8ab2bfb9a7b22bc3e12c047838c0c0837": "openface-witness-1",
}

// DisplayWitnessLabel returns a spoof-resistant human-readable label for a verified attestation:
//   - For v2 attestations (SignatureV2Hex verified), witness_id is cryptographically bound and returned directly.
//   - For legacy v1 attestations without SignatureV2Hex, returns the pinned authoritative name if known,
//     or a key fingerprint marked "(unverified v1 label)" rather than trusting the unsigned witness_id field.
func DisplayWitnessLabel(att Attestation) string {
	pk, ok := ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
	if !ok {
		return "invalid-key"
	}
	pkHex := hex.EncodeToString(pk[:])
	if strings.TrimSpace(att.SignatureV2Hex) != "" {
		if id := strings.TrimSpace(att.WitnessID); id != "" {
			return id
		}
		if pinned, exists := DefaultTrustedWitnessNames[pkHex]; exists {
			return pinned
		}
		return "key:" + pkHex[:12]
	}
	if pinned, exists := DefaultTrustedWitnessNames[pkHex]; exists {
		return pinned
	}
	return "key:" + pkHex[:12] + " (unverified v1 label)"
}

// ParseTrustedWitnessKeys parses a comma-separated list of 64-char hex Ed25519 public keys.
func ParseTrustedWitnessKeys(csv string) map[string]bool {
	out, _ := ParseTrustedWitnessKeysStrict(csv)
	return out
}

// ParseTrustedWitnessKeysStrict parses a comma-separated list of 64-char hex Ed25519 public keys,
// rejecting malformed hex, non-canonical encodings, and small-order torsion keys.
func ParseTrustedWitnessKeysStrict(csv string) (map[string]bool, error) {
	out := make(map[string]bool)
	for _, part := range strings.Split(csv, ",") {
		k := strings.ToLower(strings.TrimSpace(part))
		if k == "" {
			continue
		}
		if len(k) != ed25519.PublicKeySize*2 {
			return out, fmt.Errorf("invalid Ed25519 witness key length (%d chars, expected 64 hex): %q", len(k), part)
		}
		raw, err := hex.DecodeString(k)
		if err != nil {
			return out, fmt.Errorf("invalid hex in Ed25519 witness key %q: %w", part, err)
		}
		if !ValidateEd25519PublicKey(raw) {
			return out, fmt.Errorf("rejected non-canonical or small-order Ed25519 witness key %q", part)
		}
		out[k] = true
	}
	return out, nil
}

// DefaultTrustedWitnessSet returns a fresh map of DefaultTrustedWitnessKeys.
func DefaultTrustedWitnessSet() map[string]bool {
	out := make(map[string]bool, len(DefaultTrustedWitnessKeys))
	for _, k := range DefaultTrustedWitnessKeys {
		out[strings.ToLower(strings.TrimSpace(k))] = true
	}
	return out
}

// IsOfficialGatewayURL returns true when apiURL points to openface.co, any *.openface.co mirror,
// or the official OpenFace Tor v3 .onion mirror.
func IsOfficialGatewayURL(apiURL string) bool {
	u, err := url.Parse(strings.TrimSpace(apiURL))
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "openface.co" || strings.HasSuffix(host, ".openface.co") || host == DefaultTorOnionHost
}

// ResolveTrustedWitnessKeys returns the active trusted witness key set and whether strict
// Ed25519 witness enforcement should apply for catalogAPI.
// Precedence:
//  1. Explicit flagOrEnvCSV (or OPENFACE_TRUSTED_WITNESSES env var) -> enforce with those keys.
//  2. Official openface.co / *.openface.co gateway -> enforce with DefaultTrustedWitnessKeys.
//  3. Custom/localhost private gateway with no explicit keys -> no forced pin (preserves self-hosted compatibility).
func ResolveTrustedWitnessKeys(catalogAPI, flagOrEnvCSV string) (map[string]bool, bool) {
	raw := strings.TrimSpace(flagOrEnvCSV)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("OPENFACE_TRUSTED_WITNESSES"))
	}
	if raw != "" {
		keys := ParseTrustedWitnessKeys(raw)
		return keys, true
	}
	if IsOfficialGatewayURL(catalogAPI) {
		return DefaultTrustedWitnessSet(), true
	}
	return nil, false
}

// VerifyTrustedWitness checks that at least one canonical, non-small-order Ed25519 attestation
// on m is signed by a key present in trusted AND cryptographically verifies against m.CanonicalDigest()
// (computed once), returning a spoof-resistant witness label.
func (m *Manifest) VerifyTrustedWitness(trusted map[string]bool) (witnessID string, ok bool) {
	if len(trusted) == 0 || len(m.Attestations) == 0 {
		return "", false
	}
	trustedBytes := make(map[[32]byte]bool, len(trusted))
	for k, allowed := range trusted {
		if !allowed {
			continue
		}
		if pk, valid := ParseCanonicalEd25519PublicKey(k); valid {
			trustedBytes[pk] = true
		}
	}
	if len(trustedBytes) == 0 {
		return "", false
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return "", false
	}
	limit := len(m.Attestations)
	if limit > MaxAttestations {
		limit = MaxAttestations
	}
	seen := make(map[[32]byte]bool, limit)
	for _, att := range m.Attestations[:limit] {
		pk, valid := ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !valid || !trustedBytes[pk] || seen[pk] {
			continue
		}
		seen[pk] = true
		if VerifyAttestationWithDigest(att, digest) {
			return DisplayWitnessLabel(att), true
		}
	}
	return "", false
}

// HasInvalidAttestation returns true if m carries any attestation whose Ed25519 signature
// fails cryptographic verification (indicating tampering even on self-hosted gateways).
func (m *Manifest) HasInvalidAttestation() bool {
	if len(m.Attestations) == 0 {
		return false
	}
	if len(m.Attestations) > MaxAttestations {
		return true
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return true
	}
	for _, att := range m.Attestations {
		if !VerifyAttestationWithDigest(att, digest) {
			return true
		}
	}
	return false
}
