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

// SecurityAudit flags potentially dangerous executable weight formats (e.g. Python pickle).
type SecurityAudit struct {
	Status         string   `json:"status"` // "safe", "caution_pickle", "unknown"
	HasPickleFiles bool     `json:"has_pickle_files"`
	PickleFiles    []string `json:"pickle_files,omitempty"`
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

// AuditSecurity inspects all file entries for pickle-based executable serialization formats.
func AuditSecurity(files []FileEntry) SecurityAudit {
	var risky []string
	for _, f := range files {
		ext := strings.ToLower(filepath.Ext(f.Path))
		if pickleExtensions[ext] {
			risky = append(risky, f.Path)
		}
	}
	if len(risky) > 0 {
		sort.Strings(risky)
		return SecurityAudit{
			Status:         "caution_pickle",
			HasPickleFiles: true,
			PickleFiles:    risky,
			Notes:          "Contains legacy PyTorch/pickle files (.bin/.pt/.pkl) which can execute arbitrary code when loaded. Prefer .safetensors or .gguf.",
		}
	}
	return SecurityAudit{
		Status:         "safe",
		HasPickleFiles: false,
		Notes:          "No pickle-based executable weight files detected.",
	}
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

// VerifyAttestation checks whether a single Ed25519 witness attestation matches the manifest payload.
func (m *Manifest) VerifyAttestation(att Attestation) bool {
	pub, err := hex.DecodeString(att.PublicKeyHex)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return false
	}
	sig, err := hex.DecodeString(att.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return false
	}
	digest, err := m.CanonicalDigest()
	if err != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub), digest[:], sig)
}

// VerifiedWitnessCount counts unique public keys with valid cryptographic signatures on this manifest.
func (m *Manifest) VerifiedWitnessCount() int {
	seen := make(map[string]bool)
	for _, att := range m.Attestations {
		if !seen[att.PublicKeyHex] && m.VerifyAttestation(att) {
			seen[att.PublicKeyHex] = true
		}
	}
	return len(seen)
}
