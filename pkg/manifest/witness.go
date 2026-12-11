package manifest

import (
	"crypto/ed25519"
	"encoding/hex"
	"net/url"
	"os"
	"strings"
)

// DefaultTrustedWitnessKeys pins OpenFace's official Ed25519 witness public keys (hex).
// Clients connecting to openface.co or *.openface.co verify manifests against these keys
// by default so a compromised mirror or MITM cannot forge manifests or swap weights.
// Operators can override this set via --trusted-witnesses or OPENFACE_TRUSTED_WITNESSES.
var DefaultTrustedWitnessKeys = []string{
	"1040fc46439a75614f4efeda20008ee3774a859080b1646e64fa0580fd636e71", // openface-epyc-datasets (10 Gbps primary witness)
	"61c4c7ba48d414f6a3b191271d2e08e8ab2bfb9a7b22bc3e12c047838c0c0837", // openface-witness-1 (Helsinki witness)
}

// ParseTrustedWitnessKeys parses a comma-separated list of 64-char hex Ed25519 public keys.
func ParseTrustedWitnessKeys(csv string) map[string]bool {
	out := make(map[string]bool)
	for _, part := range strings.Split(csv, ",") {
		k := strings.ToLower(strings.TrimSpace(part))
		if len(k) != ed25519.PublicKeySize*2 {
			continue
		}
		if _, err := hex.DecodeString(k); err != nil {
			continue
		}
		out[k] = true
	}
	return out
}

// DefaultTrustedWitnessSet returns a fresh map of DefaultTrustedWitnessKeys.
func DefaultTrustedWitnessSet() map[string]bool {
	out := make(map[string]bool, len(DefaultTrustedWitnessKeys))
	for _, k := range DefaultTrustedWitnessKeys {
		out[strings.ToLower(strings.TrimSpace(k))] = true
	}
	return out
}

// IsOfficialGatewayURL returns true when apiURL points to openface.co or any *.openface.co mirror.
func IsOfficialGatewayURL(apiURL string) bool {
	u, err := url.Parse(strings.TrimSpace(apiURL))
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "openface.co" || strings.HasSuffix(host, ".openface.co")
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

// VerifyTrustedWitness checks that at least one Ed25519 attestation on m is signed by a key
// present in trusted AND cryptographically verifies against m.CanonicalDigest().
func (m *Manifest) VerifyTrustedWitness(trusted map[string]bool) (witnessID string, ok bool) {
	if len(trusted) == 0 {
		return "", false
	}
	for _, att := range m.Attestations {
		key := strings.ToLower(strings.TrimSpace(att.PublicKeyHex))
		if !trusted[key] {
			continue
		}
		if m.VerifyAttestation(att) {
			return att.WitnessID, true
		}
	}
	return "", false
}

// HasInvalidAttestation returns true if m carries any attestation whose Ed25519 signature
// fails cryptographic verification (indicating tampering even on self-hosted gateways).
func (m *Manifest) HasInvalidAttestation() bool {
	for _, att := range m.Attestations {
		if !m.VerifyAttestation(att) {
			return true
		}
	}
	return false
}
