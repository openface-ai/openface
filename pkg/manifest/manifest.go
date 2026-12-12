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
	WitnessID    string    `json:"witness_id"`
	PublicKeyHex string    `json:"public_key_hex"`
	SignatureHex string    `json:"signature_hex"`
	SignedAt     time.Time `json:"signed_at"`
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

// Sign attaches a verifiable Ed25519 witness attestation to the manifest.
func (m *Manifest) Sign(witnessID string, priv ed25519.PrivateKey) error {
	if len(priv) != ed25519.PrivateKeySize {
		return fmt.Errorf("manifest: invalid Ed25519 private key length %d", len(priv))
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return err
	}
	sig := ed25519.Sign(priv, digest[:])
	pub := priv.Public().(ed25519.PublicKey)

	m.Attestations = append(m.Attestations, Attestation{
		WitnessID:    witnessID,
		PublicKeyHex: hex.EncodeToString(pub),
		SignatureHex: hex.EncodeToString(sig),
		SignedAt:     time.Now().UTC().Truncate(time.Second),
	})
	return nil
}

// MaxAttestations caps the number of Ed25519 witness attestations processed per manifest
// to defend against pre-auth algorithmic verification DoS.
const MaxAttestations = 32

// VerifyAttestationWithDigest verifies a single Ed25519 witness attestation against a
// precomputed CanonicalDigest, avoiding redundant full-manifest JSON marshaling in loops.
func VerifyAttestationWithDigest(att Attestation, digest [32]byte) bool {
	pub, err := hex.DecodeString(att.PublicKeyHex)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return false
	}
	sig, err := hex.DecodeString(att.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub), digest[:], sig)
}

// VerifyAttestation checks whether a single Ed25519 witness attestation matches the manifest payload.
func (m *Manifest) VerifyAttestation(att Attestation) bool {
	digest, err := m.CanonicalDigest()
	if err != nil {
		return false
	}
	return VerifyAttestationWithDigest(att, digest)
}

// VerifiedWitnessCount counts unique public keys with valid cryptographic signatures on this manifest.
func (m *Manifest) VerifiedWitnessCount() int {
	if len(m.Attestations) == 0 {
		return 0
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return 0
	}
	seen := make(map[string]bool)
	limit := len(m.Attestations)
	if limit > MaxAttestations {
		limit = MaxAttestations
	}
	for _, att := range m.Attestations[:limit] {
		pk := strings.ToLower(strings.TrimSpace(att.PublicKeyHex))
		if !seen[pk] && VerifyAttestationWithDigest(att, digest) {
			seen[pk] = true
		}
	}
	return len(seen)
}
