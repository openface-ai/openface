package torrentpack

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
)

// BEP-52 defines a fixed 16 KiB Merkle leaf block size.
const BlockSize = 16384

// zeroHash is 32 zero bytes (level-0 BEP-52 padding hash).
var zeroHash [32]byte

// CanonicalPieceLength computes the deterministic piece length per OpenFace Spec v1 Section 3.
func CanonicalPieceLength(totalBytes int64) int64 {
	const (
		MiB = 1024 * 1024
		GiB = 1024 * MiB
	)
	switch {
	case totalBytes <= 64*MiB:
		return 256 * 1024 // 256 KiB
	case totalBytes <= 512*MiB:
		return 1 * MiB
	case totalBytes <= 4*GiB:
		return 4 * MiB
	case totalBytes <= 32*GiB:
		return 8 * MiB
	default:
		return 16 * MiB
	}
}

// FileHashResult holds all cryptographic digests computed in a single streaming pass over a file.
type FileHashResult struct {
	SizeBytes   int64
	SHA256Hex   string
	PiecesRoot  []byte // 32 bytes (nil for empty files)
	PieceLayer  []byte // Concatenated 32-byte piece hashes (only populated when SizeBytes > pieceLength)
	V1PieceSHA1 []byte // Concatenated 20-byte SHA-1 hashes for hybrid v1 alignment
}

// MerkleBuilder computes BEP-52 SHA-256 Merkle root + piece layers using O(numPieces) memory
// by reducing each completed piece down to a single 32-byte hash as bytes stream in.
type MerkleBuilder struct {
	pieceLength    int64
	blocksPerPiece int
	blockBuf       []byte
	blockBufLen    int
	curPieceLeaves [][32]byte
	pieceHashes    [][32]byte
	totalBytes     int64
}

// NewMerkleBuilder initializes a streaming BEP-52 Merkle tree builder for the given power-of-2 pieceLength.
func NewMerkleBuilder(pieceLength int64) *MerkleBuilder {
	return &MerkleBuilder{
		pieceLength:    pieceLength,
		blocksPerPiece: int(pieceLength / BlockSize),
		blockBuf:       make([]byte, BlockSize),
	}
}

// Write feeds bytes into the streaming Merkle builder.
func (m *MerkleBuilder) Write(p []byte) (int, error) {
	written := len(p)
	m.totalBytes += int64(written)
	for len(p) > 0 {
		space := BlockSize - m.blockBufLen
		n := len(p)
		if n > space {
			n = space
		}
		copy(m.blockBuf[m.blockBufLen:], p[:n])
		m.blockBufLen += n
		p = p[n:]

		if m.blockBufLen == BlockSize {
			h := sha256.Sum256(m.blockBuf)
			m.curPieceLeaves = append(m.curPieceLeaves, h)
			m.blockBufLen = 0
			if len(m.curPieceLeaves) == m.blocksPerPiece {
				m.pieceHashes = append(m.pieceHashes, foldBalanced(m.curPieceLeaves, zeroHash))
				m.curPieceLeaves = m.curPieceLeaves[:0]
			}
		}
	}
	return written, nil
}

// Finalize computes the BEP-52 pieces root and optional piece layer bytes.
// For zero-length files, both return values are nil.
// For files <= pieceLength, pieceLayer is nil (per BEP-52).
func (m *MerkleBuilder) Finalize() (piecesRoot []byte, pieceLayer []byte) {
	if m.totalBytes == 0 {
		return nil, nil
	}
	if m.blockBufLen > 0 {
		h := sha256.Sum256(m.blockBuf[:m.blockBufLen])
		m.curPieceLeaves = append(m.curPieceLeaves, h)
		m.blockBufLen = 0
	}

	// Single-piece file (<= pieceLength): pad leaf layer only to next power of 2 of actual blocks.
	if m.totalBytes <= m.pieceLength {
		if len(m.pieceHashes) == 1 {
			root := m.pieceHashes[0]
			return root[:], nil
		}
		root := foldBalanced(m.curPieceLeaves, zeroHash)
		return root[:], nil
	}

	// Multi-piece file (> pieceLength): pad the trailing partial piece to blocksPerPiece leaves.
	if len(m.curPieceLeaves) > 0 {
		padded := make([][32]byte, m.blocksPerPiece)
		copy(padded, m.curPieceLeaves)
		// Remaining entries are zeroHash by Go zero-initialization.
		m.pieceHashes = append(m.pieceHashes, foldBalanced(padded, zeroHash))
		m.curPieceLeaves = nil
	}

	// Emit piece layer (exact concatenation of real piece hashes, excluding virtual padding subtrees).
	pieceLayer = make([]byte, len(m.pieceHashes)*32)
	for i, ph := range m.pieceHashes {
		copy(pieceLayer[i*32:(i+1)*32], ph[:])
	}

	// Compute pad hash at the piece layer level: H_d where 2^d == blocksPerPiece.
	piecePadHash := zeroHash
	for stride := 1; stride < m.blocksPerPiece; stride <<= 1 {
		piecePadHash = hashPair(piecePadHash, piecePadHash)
	}

	root := foldBalanced(m.pieceHashes, piecePadHash)
	return root[:], pieceLayer
}

// foldBalanced folds hashes up a binary SHA-256 Merkle tree, padding to the next power of 2
// using padHash at the starting layer (and derived parent pad hashes above).
func foldBalanced(nodes [][32]byte, padHash [32]byte) [32]byte {
	if len(nodes) == 0 {
		return padHash
	}
	if len(nodes) == 1 {
		return nodes[0]
	}
	target := nextPow2(len(nodes))
	layer := make([][32]byte, target)
	copy(layer, nodes)
	for i := len(nodes); i < target; i++ {
		layer[i] = padHash
	}
	for len(layer) > 1 {
		next := make([][32]byte, len(layer)/2)
		for i := 0; i < len(layer); i += 2 {
			next[i/2] = hashPair(layer[i], layer[i+1])
		}
		layer = next
	}
	return layer[0]
}

func hashPair(left, right [32]byte) [32]byte {
	var combined [64]byte
	copy(combined[:32], left[:])
	copy(combined[32:], right[:])
	return sha256.Sum256(combined[:])
}

func nextPow2(n int) int {
	if n <= 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// StreamHashFile reads r completely once using fixed-size RAM buffers and computes:
// - full-file SHA-256
// - BEP-52 SHA-256 Merkle pieces root + piece layer
// - BEP-3 hybrid v1 piece SHA-1 hashes (zero-padded to pieceLength if padFinalPiece is true).
func StreamHashFile(r io.Reader, pieceLength int64, padFinalPiece bool) (FileHashResult, error) {
	fileSHA := sha256.New()
	merkle := NewMerkleBuilder(pieceLength)
	v1Acc := newV1PieceHasher(pieceLength)

	buf := make([]byte, 64*1024)
	var total int64
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			total += int64(n)
			_, _ = fileSHA.Write(chunk)
			_, _ = merkle.Write(chunk)
			v1Acc.Write(chunk)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return FileHashResult{}, err
		}
	}

	root, layer := merkle.Finalize()
	v1Pieces := v1Acc.Finalize(padFinalPiece)

	return FileHashResult{
		SizeBytes:   total,
		SHA256Hex:   hex.EncodeToString(fileSHA.Sum(nil)),
		PiecesRoot:  root,
		PieceLayer:  layer,
		V1PieceSHA1: v1Pieces,
	}, nil
}
