// Package manifest implements OpenFace Manifest v1 serialization,
// automated pickle/supply-chain safety auditing, and Ed25519 multi-witness signing.
package manifest

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const SchemaVersion = "openface.manifest.v1"

// Manifest is the immutable cryptographic descriptor for an archived open-source AI snapshot.
type Manifest struct {
	SchemaVersion   string        `json:"schema_version"`
	RepoID          string        `json:"repo_id"`
	RepoType        string        `json:"repo_type"` // "model" or "dataset"
	Revision        string        `json:"revision"`
	Subset          string        `json:"subset,omitempty"`           // Optional v0.2 subset/partition label (e.g. "eng_Latn", "eng_Latn-p001-of-004")
	IncludePrefixes []string      `json:"include_prefixes,omitempty"` // Optional v0.2 repo-relative prefixes included in this sub-archive
	PartIndex       int           `json:"part_index,omitempty"`       // Optional 1-based partition index when split via --max-archive-size
	PartTotal       int           `json:"part_total,omitempty"`       // Optional total partitions in the split
	UpstreamURL     string        `json:"upstream_url,omitempty"`
	License         string        `json:"license,omitempty"`
	Tier            int           `json:"tier"`
	Tags            []string      `json:"tags,omitempty"`
	Summary         string        `json:"summary,omitempty"`
	TotalSizeBytes  int64         `json:"total_size_bytes"`
	PieceLength     int64         `json:"piece_length"`
	InfoHashV1      string        `json:"infohash_v1"`
	InfoHashV2      string        `json:"infohash_v2"`
	MagnetURI       string        `json:"magnet_uri"`
	WebSeeds        []string      `json:"webseeds,omitempty"`
	Trackers        []string      `json:"trackers,omitempty"`
	Files           []FileEntry   `json:"files"`
	Security        SecurityAudit `json:"security"`
	Attestations    []Attestation `json:"attestations,omitempty"`
	CreatedAt       time.Time     `json:"created_at"`
}

// FileEntry records verifiable cryptographic digests for each file inside the archive.
type FileEntry struct {
	Path       string `json:"path"`
	SizeBytes  int64  `json:"size_bytes"`
	SHA256     string `json:"sha256"`
	PiecesRoot string `json:"pieces_root,omitempty"`
	Format     string `json:"format,omitempty"`
}

// SecurityAudit flags potentially dangerous executable weight formats (e.g. Python pickle)
// and custom Python code files (.py) executed via trust_remote_code=True.
// New v0.3 fields use omitempty so existing v0.2 Ed25519 manifest digests remain 100% valid.
type SecurityAudit struct {
	Status         string   `json:"status"` // "safe", "caution_pickle", "caution_python_code", "caution_pickle_and_code", "unknown"
	HasPickleFiles bool     `json:"has_pickle_files"`
	PickleFiles    []string `json:"pickle_files,omitempty"`
	HasPythonCode  bool     `json:"has_python_code,omitempty"`
	PythonFiles    []string `json:"python_files,omitempty"`
	Notes          string   `json:"notes,omitempty"`
}

// Attestation is a cryptographic Ed25519 signature by an independent witness node verifying the archive.
type Attestation struct {
	WitnessID      string    `json:"witness_id"`
	PublicKeyHex   string    `json:"public_key_hex"`
	SignatureHex   string    `json:"signature_hex"`
	SignatureV2Hex string    `json:"signature_v2_hex,omitempty"` // Domain-separated Ed25519 signature binding witness_id, signed_at, and CanonicalDigest
	SignedAt       time.Time `json:"signed_at"`
}

var pickleExtensions = map[string]bool{
	".pkl":    true,
	".pickle": true,
	".bin":    true,
	".pt":     true,
	".pth":    true,
	".ckpt":   true,
	".joblib": true,
}

var pythonCodeExtensions = map[string]bool{
	".py":  true,
	".pyc": true,
	".pyo": true,
}

// AuditSecurity inspects all file entries for pickle-based executable serialization formats
// and custom Python code files (.py) invoked when trust_remote_code=True.
func AuditSecurity(files []FileEntry) SecurityAudit {
	var riskyPickle []string
	var riskyPython []string
	for _, f := range files {
		ext := strings.ToLower(filepath.Ext(f.Path))
		if pickleExtensions[ext] {
			riskyPickle = append(riskyPickle, f.Path)
		}
		if pythonCodeExtensions[ext] {
			riskyPython = append(riskyPython, f.Path)
		}
	}
	sort.Strings(riskyPickle)
	sort.Strings(riskyPython)

	hasPickle := len(riskyPickle) > 0
	hasPython := len(riskyPython) > 0
	switch {
	case hasPickle && hasPython:
		return SecurityAudit{
			Status:         "caution_pickle_and_code",
			HasPickleFiles: true,
			PickleFiles:    riskyPickle,
			HasPythonCode:  true,
			PythonFiles:    riskyPython,
			Notes:          "Contains both legacy pickle weights (.bin/.pt/.pkl) and custom Python code (.py / trust_remote_code). Inspect all code and prefer .safetensors or .gguf.",
		}
	case hasPickle:
		return SecurityAudit{
			Status:         "caution_pickle",
			HasPickleFiles: true,
			PickleFiles:    riskyPickle,
			Notes:          "Contains legacy PyTorch/pickle files (.bin/.pt/.pkl) which can execute arbitrary code when loaded. Prefer .safetensors or .gguf.",
		}
	case hasPython:
		return SecurityAudit{
			Status:        "caution_python_code",
			HasPythonCode: true,
			PythonFiles:   riskyPython,
			Notes:         "Contains custom Python files (.py) executed when trust_remote_code=True. Audit every .py file before running.",
		}
	default:
		return SecurityAudit{
			Status:         "safe",
			HasPickleFiles: false,
			Notes:          "No pickle-based executable weights or custom Python code detected.",
		}
	}
}

// EffectiveSecurity merges a manifest's stored SecurityAudit with a fresh scan of m.Files
// without mutating m (preserving Ed25519 signatures on older v0.2 manifests that lacked has_python_code).
func EffectiveSecurity(m Manifest) SecurityAudit {
	sec := m.Security
	if len(m.Files) == 0 {
		return sec
	}
	scanned := AuditSecurity(m.Files)
	if scanned.HasPickleFiles && !sec.HasPickleFiles {
		sec.HasPickleFiles = true
		sec.PickleFiles = scanned.PickleFiles
	} else if len(sec.PickleFiles) == 0 && len(scanned.PickleFiles) > 0 {
		sec.PickleFiles = scanned.PickleFiles
	}
	if scanned.HasPythonCode && !sec.HasPythonCode {
		sec.HasPythonCode = true
		sec.PythonFiles = scanned.PythonFiles
	} else if len(sec.PythonFiles) == 0 && len(scanned.PythonFiles) > 0 {
		sec.PythonFiles = scanned.PythonFiles
	}
	switch {
	case sec.HasPickleFiles && sec.HasPythonCode:
		sec.Status = "caution_pickle_and_code"
	case sec.HasPickleFiles:
		sec.Status = "caution_pickle"
	case sec.HasPythonCode:
		sec.Status = "caution_python_code"
	case sec.Status == "":
		sec.Status = "safe"
	}
	return sec
}

// DetectFormat normalizes a file's extension into a human-friendly ML format tag.
func DetectFormat(path string) string {
	ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(path)), ".")
	if ext == "" {
		return "raw"
	}
	return ext
}

// CanonicalDigest computes the deterministic SHA-256 digest of the manifest's immutable payload
// (excluding Attestations and editorial curation fields Summary/Tier so multiple witnesses can
// independently sign the exact same cryptographic digest and catalog tier/summary updates never
// invalidate Ed25519 attestations).
func (m *Manifest) CanonicalDigest() ([32]byte, error) {
	clone := *m
	clone.Attestations = nil
	clone.Summary = ""
	clone.Tier = 0
	// Normalize CreatedAt to UTC RFC3339 for stable cross-platform signing.
	clone.CreatedAt = clone.CreatedAt.UTC().Truncate(time.Second)
	raw, err := json.Marshal(clone)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// GenerateKeypair creates a fresh Ed25519 witness signing keypair.
func GenerateKeypair() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// smallOrderEd25519Points contains the exact 8 canonical torsion points in E[8] on Edwards25519
// plus the 2 non-canonical sign-bit encodings of (0, 1) and (0, p-1).
// Go's crypto/ed25519.Verify accepts small-order keys without a private key; rejecting them
// ensures keyless attestations can never verify or be counted as witnesses.
var smallOrderEd25519Points = map[[32]byte]bool{
	mustHex32("0100000000000000000000000000000000000000000000000000000000000000"): true, // (0, 1) order 1
	mustHex32("0100000000000000000000000000000000000000000000000000000000000080"): true, // (0, 1) non-canonical sign
	mustHex32("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"): true, // (0, p-1) order 2
	mustHex32("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"): true, // (0, p-1) non-canonical sign
	mustHex32("0000000000000000000000000000000000000000000000000000000000000000"): true, // (+sqrt(-1), 0) order 4
	mustHex32("0000000000000000000000000000000000000000000000000000000000000080"): true, // (-sqrt(-1), 0) order 4
	mustHex32("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a"): true, // order 8
	mustHex32("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa"): true, // order 8
	mustHex32("26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05"): true, // order 8
	mustHex32("26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85"): true, // order 8
}

func mustHex32(s string) [32]byte {
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != 32 {
		panic("manifest: invalid 32-byte constant " + s)
	}
	var out [32]byte
	copy(out[:], b)
	return out
}

// isCanonicalEd25519Y reports whether the 255-bit little-endian y-coordinate in pt is strictly < p (2^255 - 19).
func isCanonicalEd25519Y(pt []byte) bool {
	if len(pt) != ed25519.PublicKeySize {
		return false
	}
	// p = 2^255 - 19 = [0xed, 0xff, ..., 0xff, 0x7f] in little-endian.
	// Thus y >= p iff (pt[31]&0x7f) == 0x7f, pt[1..30] are all 0xff, and pt[0] >= 0xed.
	if (pt[31] & 0x7f) != 0x7f {
		return true
	}
	for i := 1; i <= 30; i++ {
		if pt[i] != 0xff {
			return true
		}
	}
	return pt[0] < 0xed
}

// ValidateEd25519PublicKey checks that pub is 32 bytes, canonically encoded (y < p),
// and not one of the 8 Ed25519 small-order torsion points.
func ValidateEd25519PublicKey(pub []byte) bool {
	if !isCanonicalEd25519Y(pub) {
		return false
	}
	var key [32]byte
	copy(key[:], pub)
	return !smallOrderEd25519Points[key]
}

// ParseCanonicalEd25519PublicKey decodes a 64-char hex Ed25519 public key and validates
// canonical encoding and non-small-order membership.
func ParseCanonicalEd25519PublicKey(hexStr string) ([32]byte, bool) {
	s := strings.TrimSpace(hexStr)
	if len(s) != ed25519.PublicKeySize*2 {
		return [32]byte{}, false
	}
	raw, err := hex.DecodeString(s)
	if err != nil || !ValidateEd25519PublicKey(raw) {
		return [32]byte{}, false
	}
	var out [32]byte
	copy(out[:], raw)
	return out, true
}

func witnessV2SigningMessage(witnessID string, signedAt time.Time, digest [32]byte) ([]byte, error) {
	if strings.ContainsAny(witnessID, "\r\n\x00") {
		return nil, fmt.Errorf("manifest: witness_id contains disallowed control characters")
	}
	if signedAt.IsZero() {
		return nil, fmt.Errorf("manifest: signed_at is required for v2 witness attestation")
	}
	ts := signedAt.UTC().Truncate(time.Second).Format(time.RFC3339)
	msg := "openface-witness-v2\n" + witnessID + "\n" + ts + "\n" + hex.EncodeToString(digest[:])
	return []byte(msg), nil
}

// Sign attaches a verifiable Ed25519 witness attestation to the manifest, emitting both
// the legacy v1 digest signature (for backward compatibility with v0.3.0-v0.3.4 nodes)
// and a domain-separated v2 signature binding witness_id, signed_at, and CanonicalDigest.
func (m *Manifest) Sign(witnessID string, priv ed25519.PrivateKey) error {
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("manifest: invalid Ed25519 private key length %d", len(priv))
	}
	pub := priv.Public().(ed25519.PublicKey)
	if !ValidateEd25519PublicKey(pub) {
		return fmt.Errorf("manifest: invalid or small-order Ed25519 public key")
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return err
	}
	signedAt := time.Now().UTC().Truncate(time.Second)
	msgV2, err := witnessV2SigningMessage(witnessID, signedAt, digest)
	if err != nil {
		return err
	}
	sigV1 := ed25519.Sign(priv, digest[:])
	sigV2 := ed25519.Sign(priv, msgV2)

	m.Attestations = append(m.Attestations, Attestation{
		WitnessID:      witnessID,
		PublicKeyHex:   hex.EncodeToString(pub),
		SignatureHex:   hex.EncodeToString(sigV1),
		SignatureV2Hex: hex.EncodeToString(sigV2),
		SignedAt:       signedAt,
	})
	return nil
}

// MaxAttestations caps the number of Ed25519 witness attestations processed per manifest
// to defend against pre-auth algorithmic verification DoS.
const MaxAttestations = 32

// VerifyAttestationWithDigest verifies a single Ed25519 witness attestation against a
// precomputed CanonicalDigest, rejecting small-order and non-canonical keys/R points and
// enforcing v2 witness_id + signed_at binding whenever SignatureV2Hex is present.
func VerifyAttestationWithDigest(att Attestation, digest [32]byte) bool {
	pub, ok := ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
	if !ok {
		return false
	}
	sig, err := hex.DecodeString(strings.TrimSpace(att.SignatureHex))
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	if !ValidateEd25519PublicKey(sig[:32]) {
		return false
	}
	if !ed25519.Verify(ed25519.PublicKey(pub[:]), digest[:], sig) {
		return false
	}
	if v2Hex := strings.TrimSpace(att.SignatureV2Hex); v2Hex != "" {
		sigV2, err := hex.DecodeString(v2Hex)
		if err != nil || len(sigV2) != ed25519.SignatureSize {
			return false
		}
		if !ValidateEd25519PublicKey(sigV2[:32]) {
			return false
		}
		msgV2, err := witnessV2SigningMessage(att.WitnessID, att.SignedAt, digest)
		if err != nil {
			return false
		}
		if !ed25519.Verify(ed25519.PublicKey(pub[:]), msgV2, sigV2) {
			return false
		}
	}
	return true
}

// VerifyAttestation checks whether a single Ed25519 witness attestation matches the manifest payload.
func (m *Manifest) VerifyAttestation(att Attestation) bool {
	digest, err := m.CanonicalDigest()
	if err != nil {
		return false
	}
	return VerifyAttestationWithDigest(att, digest)
}

// VerifiedWitnessCount counts unique canonical, non-small-order public keys with valid
// cryptographic signatures on this manifest.
func (m *Manifest) VerifiedWitnessCount() int {
	if len(m.Attestations) == 0 {
		return 0
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return 0
	}
	seen := make(map[[32]byte]bool)
	limit := len(m.Attestations)
	if limit > MaxAttestations {
		limit = MaxAttestations
	}
	for _, att := range m.Attestations[:limit] {
		pk, ok := ParseCanonicalEd25519PublicKey(att.PublicKeyHex)
		if !ok || seen[pk] {
			continue
		}
		if VerifyAttestationWithDigest(att, digest) {
			seen[pk] = true
		}
	}
	return len(seen)
}
