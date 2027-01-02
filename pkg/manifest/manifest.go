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
	"unicode"
)

const SchemaVersion = "openface.manifest.v1"

// Manifest is the immutable cryptographic descriptor for an archived open-source AI snapshot.
type Manifest struct {
	SchemaVersion   string        `json:"schema_version"`
	PackingVersion  string        `json:"packing_version,omitempty"` // "" or "1.0" = OpenFace v1 legacy; "1.1" / "1.2" = Packing Standard v1.1 / v1.2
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
	".pkl":         true,
	".pickle":      true,
	".cloudpickle": true,
	".bin":         true,
	".pt":          true,
	".pth":         true,
	".ckpt":        true,
	".joblib":      true,
	".dill":        true,
	".keras":       true,
	".h5":          true,
	".hdf5":        true,
	".mar":         true,
}

var pythonCodeExtensions = map[string]bool{
	".py":    true,
	".pyw":   true,
	".pyz":   true,
	".pyzw":  true,
	".pyc":   true,
	".pyo":   true,
	".pyd":   true,
	".so":    true,
	".dylib": true,
	".dll":   true,
}

var compressedWrapperExtensions = map[string]bool{
	".gz":   true,
	".bz2":  true,
	".xz":   true,
	".lzma": true,
	".zst":  true,
	".z":    true,
	".tar":  true,
	".tgz":  true,
	".tbz2": true,
	".txz":  true,
	".zip":  true,
}

func normalizeAuditPath(raw string) string {
	s := strings.ReplaceAll(strings.TrimSpace(raw), "\\", "/")
	s = strings.TrimRightFunc(s, func(r rune) bool {
		return r == '/' || r == '\\' || r == '.' || unicode.IsSpace(r)
	})
	baseStart := strings.LastIndexByte(s, '/') + 1
	if colon := strings.IndexByte(s[baseStart:], ':'); colon >= 0 {
		s = s[:baseStart+colon]
	}
	return strings.TrimRightFunc(s, func(r rune) bool {
		return r == '/' || r == '\\' || r == '.' || unicode.IsSpace(r)
	})
}

func isVersionedSharedLib(path string) bool {
	base := strings.ToLower(strings.ReplaceAll(path, "\\", "/"))
	if slash := strings.LastIndexByte(base, '/'); slash >= 0 {
		base = base[slash+1:]
	}
	idx := strings.LastIndex(base, ".so.")
	if idx < 0 {
		return false
	}
	ver := base[idx+4:]
	if ver == "" {
		return false
	}
	for _, part := range strings.Split(ver, ".") {
		if part == "" {
			return false
		}
		for i := 0; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
	}
	return true
}

func classifyAuditCandidate(cand string) (isPickle, isCode bool) {
	rawExt := strings.ToLower(filepath.Ext(cand))
	norm := normalizeAuditPath(cand)
	normExt := strings.ToLower(filepath.Ext(norm))
	isPickle = pickleExtensions[rawExt] || pickleExtensions[normExt]
	isCode = pythonCodeExtensions[rawExt] || pythonCodeExtensions[normExt] ||
		isVersionedSharedLib(cand) || isVersionedSharedLib(norm)
	if (!isPickle || !isCode) && compressedWrapperExtensions[normExt] {
		cur := norm
		curExt := normExt
		for depth := 0; depth < 5 && compressedWrapperExtensions[curExt] && len(cur) > len(curExt); depth++ {
			cur = normalizeAuditPath(cur[:len(cur)-len(curExt)])
			curExt = strings.ToLower(filepath.Ext(cur))
			if pickleExtensions[curExt] {
				isPickle = true
			}
			if pythonCodeExtensions[curExt] || isVersionedSharedLib(cur) {
				isCode = true
			}
			if isPickle && isCode {
				break
			}
		}
	}
	return isPickle, isCode
}

func securityAuditNotes(status string) string {
	switch status {
	case "caution_pickle_and_code":
		return "Contains both legacy pickle/executable weights (.bin/.pt/.pkl/.keras/.h5) and custom/native code (.py/.so/.dylib/.dll). Inspect all code and prefer .safetensors or .gguf."
	case "caution_pickle":
		return "Contains legacy PyTorch/pickle/Keras files (.bin/.pt/.pkl/.keras/.h5) which can execute arbitrary code when loaded. Prefer .safetensors or .gguf."
	case "caution_python_code":
		return "Contains custom Python or native library files (.py/.so/.dylib/.dll) executed when trust_remote_code=True. Audit every code file before running."
	case "safe":
		return "No pickle-based executable weights or custom Python code detected."
	default:
		return "Security audit status is unknown."
	}
}

func unionSortedStrings(a, b []string) []string {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, s := range a {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	for _, s := range b {
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out
}

// AuditSecurity inspects all file entries for pickle-based executable serialization formats
// and custom Python/native code files (.py/.so/.dylib/.dll) invoked when trust_remote_code=True.
func AuditSecurity(files []FileEntry) SecurityAudit {
	var riskyPickle []string
	var riskyPython []string
	for _, f := range files {
		// Normalize trailing slashes, backslashes, whitespace, dots, and NTFS Alternate Data
		// Stream (::$DATA / :stream) suffixes, detect Linux versioned shared libraries
		// (*.so.<digits>[.<digits>...]), and inspect all NUL-separated segments so embedded
		// NUL bytes never hide risky extensions on either side of '\x00'.
		isPickle, isCode := classifyAuditCandidate(f.Path)
		if strings.IndexByte(f.Path, 0) >= 0 {
			for _, seg := range strings.Split(f.Path, "\x00") {
				if seg == "" {
					continue
				}
				sp, sc := classifyAuditCandidate(seg)
				isPickle = isPickle || sp
				isCode = isCode || sc
			}
		}
		if isPickle {
			riskyPickle = append(riskyPickle, f.Path)
		}
		if isCode {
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
			Notes:          securityAuditNotes("caution_pickle_and_code"),
		}
	case hasPickle:
		return SecurityAudit{
			Status:         "caution_pickle",
			HasPickleFiles: true,
			PickleFiles:    riskyPickle,
			Notes:          securityAuditNotes("caution_pickle"),
		}
	case hasPython:
		return SecurityAudit{
			Status:        "caution_python_code",
			HasPythonCode: true,
			PythonFiles:   riskyPython,
			Notes:         securityAuditNotes("caution_python_code"),
		}
	default:
		return SecurityAudit{
			Status:         "safe",
			HasPickleFiles: false,
			Notes:          securityAuditNotes("safe"),
		}
	}
}

// EffectiveSecurity merges a manifest's stored SecurityAudit with a fresh scan of m.Files
// without mutating m (preserving Ed25519 signatures on older v0.2 manifests that lacked has_python_code).
func EffectiveSecurity(m Manifest) SecurityAudit {
	sec := m.Security
	origStatus := sec.Status
	origHasPickle := sec.HasPickleFiles
	origHasPython := sec.HasPythonCode
	switch sec.Status {
	case "caution_pickle":
		sec.HasPickleFiles = true
	case "caution_python_code":
		sec.HasPythonCode = true
	case "caution_pickle_and_code":
		sec.HasPickleFiles = true
		sec.HasPythonCode = true
	}
	var scanned SecurityAudit
	if len(m.Files) > 0 {
		scanned = AuditSecurity(m.Files)
	}
	sec.PickleFiles = unionSortedStrings(sec.PickleFiles, scanned.PickleFiles)
	sec.PythonFiles = unionSortedStrings(sec.PythonFiles, scanned.PythonFiles)
	sec.HasPickleFiles = sec.HasPickleFiles || scanned.HasPickleFiles || len(sec.PickleFiles) > 0
	sec.HasPythonCode = sec.HasPythonCode || scanned.HasPythonCode || len(sec.PythonFiles) > 0
	switch {
	case sec.HasPickleFiles && sec.HasPythonCode:
		sec.Status = "caution_pickle_and_code"
	case sec.HasPickleFiles:
		sec.Status = "caution_pickle"
	case sec.HasPythonCode:
		sec.Status = "caution_python_code"
	case sec.Status == "safe" || sec.Status == "unknown":
		// Preserve valid non-caution status values.
	default:
		// Normalize empty or unrecognized status values outside the 5 canonical enum values.
		if len(m.Files) > 0 {
			sec.Status = "safe"
		} else {
			sec.Status = "unknown"
		}
	}
	if sec.Status != origStatus || sec.HasPickleFiles != origHasPickle || sec.HasPythonCode != origHasPython || strings.TrimSpace(sec.Notes) == "" {
		sec.Notes = securityAuditNotes(sec.Status)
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
