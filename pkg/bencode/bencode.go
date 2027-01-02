// Package bencode implements deterministic RFC-compliant Bencode serialization
// and parsing for OpenFace canonical BitTorrent v1/v2 (.torrent) files.
package bencode

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
)

// Marshal encodes v into canonical Bencode bytes (dictionary keys strictly sorted).
func Marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := Encode(&buf, v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Encode writes v in canonical Bencode format to w.
func Encode(w io.Writer, v any) error {
	switch val := v.(type) {
	case int:
		_, err := fmt.Fprintf(w, "i%de", val)
		return err
	case int64:
		_, err := fmt.Fprintf(w, "i%de", val)
		return err
	case uint64:
		_, err := fmt.Fprintf(w, "i%de", val)
		return err
	case string:
		if _, err := fmt.Fprintf(w, "%d:", len(val)); err != nil {
			return err
		}
		_, err := io.WriteString(w, val)
		return err
	case []byte:
		if _, err := fmt.Fprintf(w, "%d:", len(val)); err != nil {
			return err
		}
		_, err := w.Write(val)
		return err
	case []string:
		if _, err := w.Write([]byte{'l'}); err != nil {
			return err
		}
		for _, item := range val {
			if err := Encode(w, item); err != nil {
				return err
			}
		}
		_, err := w.Write([]byte{'e'})
		return err
	case []any:
		if _, err := w.Write([]byte{'l'}); err != nil {
			return err
		}
		for _, item := range val {
			if err := Encode(w, item); err != nil {
				return err
			}
		}
		_, err := w.Write([]byte{'e'})
		return err
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if _, err := w.Write([]byte{'d'}); err != nil {
			return err
		}
		for _, k := range keys {
			if err := Encode(w, k); err != nil {
				return err
			}
			if err := Encode(w, val[k]); err != nil {
				return err
			}
		}
		_, err := w.Write([]byte{'e'})
		return err
	default:
		return fmt.Errorf("bencode: unsupported type %T", v)
	}
}

const (
	maxBencodeDepth  = 64
	maxBencodeString = 32 * 1024 * 1024 // 32 MiB cap against OOM attacks
)

// isCanonicalBencodeInt validates strict BEP-3 canonical integer syntax:
// "0" or optional "-" followed by [1-9][0-9]* (rejecting empty, -0, -01, 00, 01, +0, +1, non-digits).
func isCanonicalBencodeInt(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if len(raw) == 1 {
		return raw[0] >= '0' && raw[0] <= '9'
	}
	i := 0
	if raw[0] == '-' {
		i = 1
	}
	if raw[i] < '1' || raw[i] > '9' {
		return false
	}
	for i++; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

// isCanonicalBencodeLen validates strict BEP-3 canonical byte-string length syntax:
// "0" or [1-9][0-9]* (rejecting empty, 00, 04, +4, -0, non-digits).
func isCanonicalBencodeLen(raw []byte) bool {
	if len(raw) == 0 {
		return false
	}
	if len(raw) == 1 {
		return raw[0] >= '0' && raw[0] <= '9'
	}
	if raw[0] < '1' || raw[0] > '9' {
		return false
	}
	for i := 1; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return false
		}
	}
	return true
}

// Unmarshal parses a single Bencode value from data, rejecting trailing bytes.
// Byte strings are decoded as []byte, integers as int64, lists as []any, dicts as map[string]any.
func Unmarshal(data []byte) (any, error) {
	r := bufio.NewReader(bytes.NewReader(data))
	val, err := decodeValue(r, 0, len(data))
	if err != nil {
		return nil, err
	}
	if _, err := r.ReadByte(); err != io.EOF {
		return nil, errors.New("bencode: trailing bytes after root value")
	}
	return val, nil
}

func decodeValue(r *bufio.Reader, depth int, maxBytes int) (any, error) {
	if depth > maxBencodeDepth {
		return nil, errors.New("bencode: maximum nesting depth exceeded")
	}
	b, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch {
	case b == 'i':
		line, err := r.ReadString('e')
		if err != nil {
			return nil, fmt.Errorf("bencode: unterminated integer: %w", err)
		}
		raw := line[:len(line)-1]
		if !isCanonicalBencodeInt([]byte(raw)) {
			return nil, fmt.Errorf("bencode: invalid integer %q", raw)
		}
		return strconv.ParseInt(raw, 10, 64)

	case b == 'l':
		var list []any
		for {
			peek, err := r.Peek(1)
			if err != nil {
				return nil, fmt.Errorf("bencode: unterminated list: %w", err)
			}
			if peek[0] == 'e' {
				_, _ = r.ReadByte()
				return list, nil
			}
			item, err := decodeValue(r, depth+1, maxBytes)
			if err != nil {
				return nil, err
			}
			list = append(list, item)
		}

	case b == 'd':
		dict := make(map[string]any)
		var prevKey string
		hasPrev := false
		for {
			peek, err := r.Peek(1)
			if err != nil {
				return nil, fmt.Errorf("bencode: unterminated dict: %w", err)
			}
			if peek[0] == 'e' {
				_, _ = r.ReadByte()
				return dict, nil
			}
			keyVal, err := decodeValue(r, depth+1, maxBytes)
			if err != nil {
				return nil, err
			}
			keyBytes, ok := keyVal.([]byte)
			if !ok {
				return nil, errors.New("bencode: dictionary key must be byte string")
			}
			ks := string(keyBytes)
			if hasPrev && ks <= prevKey {
				return nil, fmt.Errorf("bencode: non-canonical or duplicate dictionary key %q", ks)
			}
			prevKey = ks
			hasPrev = true
			val, err := decodeValue(r, depth+1, maxBytes)
			if err != nil {
				return nil, err
			}
			dict[ks] = val
		}

	case b >= '0' && b <= '9':
		if err := r.UnreadByte(); err != nil {
			return nil, err
		}
		lenStr, err := r.ReadString(':')
		if err != nil {
			return nil, fmt.Errorf("bencode: invalid string length: %w", err)
		}
		rawLen := lenStr[:len(lenStr)-1]
		if !isCanonicalBencodeLen([]byte(rawLen)) {
			return nil, fmt.Errorf("bencode: non-canonical string length %q", rawLen)
		}
		n, err := strconv.Atoi(rawLen)
		if err != nil || n < 0 || n > maxBytes || n > maxBencodeString {
			return nil, fmt.Errorf("bencode: out-of-bounds string length %q", lenStr)
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, fmt.Errorf("bencode: truncated byte string: %w", err)
		}
		return buf, nil

	default:
		return nil, fmt.Errorf("bencode: unexpected token %q", b)
	}
}

// ExtractInfoRaw returns the exact raw bencoded bytes of the top-level "info" dictionary
// inside a .torrent byte slice, preserving exact wire bytes for infohash verification while
// enforcing BEP-3 strictly ascending unique root keys and rejecting trailing garbage bytes.
func ExtractInfoRaw(torrentData []byte) ([]byte, error) {
	if len(torrentData) == 0 || torrentData[0] != 'd' {
		return nil, errors.New("bencode: torrent root must be a dictionary")
	}
	pos := 1
	var prevKey string
	hasPrev := false
	infoStart, infoEnd := -1, -1
	closed := false
	for pos < len(torrentData) {
		if torrentData[pos] == 'e' {
			pos++
			closed = true
			break
		}
		key, nextPos, err := readByteStringSpan(torrentData, pos)
		if err != nil {
			return nil, err
		}
		ks := string(key)
		if hasPrev && ks <= prevKey {
			return nil, fmt.Errorf("bencode: non-canonical or duplicate root key %q", ks)
		}
		prevKey = ks
		hasPrev = true
		valStart := nextPos
		valEnd, err := skipValueSpan(torrentData, valStart, 1)
		if err != nil {
			return nil, err
		}
		if ks == "info" {
			if valStart >= len(torrentData) || torrentData[valStart] != 'd' {
				return nil, errors.New("bencode: top-level info value must be a dictionary")
			}
			infoStart, infoEnd = valStart, valEnd
		}
		pos = valEnd
	}
	if !closed {
		return nil, errors.New("bencode: unterminated root dictionary")
	}
	if pos != len(torrentData) {
		return nil, errors.New("bencode: unexpected trailing bytes after root dictionary")
	}
	if infoStart < 0 {
		return nil, errors.New("bencode: top-level info dictionary not found")
	}
	out := make([]byte, infoEnd-infoStart)
	copy(out, torrentData[infoStart:infoEnd])
	return out, nil
}

// ExtractRootKeyRaw returns the exact raw bencoded value bytes for a top-level dictionary key,
// enforcing BEP-3 strictly ascending unique root keys and rejecting trailing bytes.
func ExtractRootKeyRaw(torrentData []byte, targetKey string) ([]byte, bool, error) {
	if targetKey == "" {
		return nil, false, errors.New("bencode: empty root key")
	}
	if len(torrentData) == 0 || torrentData[0] != 'd' {
		return nil, false, errors.New("bencode: torrent root must be a dictionary")
	}
	pos := 1
	var prevKey string
	hasPrev := false
	valStart, valEnd := -1, -1
	closed := false
	for pos < len(torrentData) {
		if torrentData[pos] == 'e' {
			pos++
			closed = true
			break
		}
		key, nextPos, err := readByteStringSpan(torrentData, pos)
		if err != nil {
			return nil, false, err
		}
		ks := string(key)
		if hasPrev && ks <= prevKey {
			return nil, false, fmt.Errorf("bencode: non-canonical or duplicate root key %q", ks)
		}
		prevKey = ks
		hasPrev = true
		vStart := nextPos
		vEnd, err := skipValueSpan(torrentData, vStart, 1)
		if err != nil {
			return nil, false, err
		}
		if ks == targetKey {
			valStart, valEnd = vStart, vEnd
		}
		pos = vEnd
	}
	if !closed {
		return nil, false, errors.New("bencode: unterminated root dictionary")
	}
	if pos != len(torrentData) {
		return nil, false, errors.New("bencode: unexpected trailing bytes after root dictionary")
	}
	if valStart < 0 {
		return nil, false, nil
	}
	out := make([]byte, valEnd-valStart)
	copy(out, torrentData[valStart:valEnd])
	return out, true, nil
}

// ReplaceRootKey replaces (or inserts in BEP-3 lexicographical order) a top-level outer metadata
// key in a canonical bencoded dictionary while preserving EVERY other key/value span (including
// the raw "info" dictionary and "piece layers") byte-for-byte verbatim. Refuses to mutate "info".
func ReplaceRootKey(torrentData []byte, targetKey string, newVal any) ([]byte, error) {
	if targetKey == "" {
		return nil, errors.New("bencode: empty root key")
	}
	if targetKey == "info" || targetKey == "piece layers" {
		return nil, fmt.Errorf("bencode: refusing to mutate cryptographic %q dictionary", targetKey)
	}
	if len(torrentData) == 0 || torrentData[0] != 'd' {
		return nil, errors.New("bencode: torrent root must be a dictionary")
	}
	encodedKey, err := Marshal(targetKey)
	if err != nil {
		return nil, err
	}
	encodedVal, err := Marshal(newVal)
	if err != nil {
		return nil, err
	}

	pos := 1
	var prevKey string
	hasPrev := false
	replaceStart, replaceEnd := -1, -1
	insertAt := -1
	closed := false
	for pos < len(torrentData) {
		if torrentData[pos] == 'e' {
			if insertAt < 0 && replaceStart < 0 {
				insertAt = pos
			}
			pos++
			closed = true
			break
		}
		entryStart := pos
		key, nextPos, err := readByteStringSpan(torrentData, pos)
		if err != nil {
			return nil, err
		}
		ks := string(key)
		if hasPrev && ks <= prevKey {
			return nil, fmt.Errorf("bencode: non-canonical or duplicate root key %q", ks)
		}
		prevKey = ks
		hasPrev = true
		vEnd, err := skipValueSpan(torrentData, nextPos, 1)
		if err != nil {
			return nil, err
		}
		if ks == targetKey {
			replaceStart, replaceEnd = entryStart, vEnd
		} else if ks > targetKey && insertAt < 0 && replaceStart < 0 {
			insertAt = entryStart
		}
		pos = vEnd
	}
	if !closed {
		return nil, errors.New("bencode: unterminated root dictionary")
	}
	if pos != len(torrentData) {
		return nil, errors.New("bencode: unexpected trailing bytes after root dictionary")
	}

	var out bytes.Buffer
	if replaceStart >= 0 {
		out.Grow(len(torrentData) - (replaceEnd - replaceStart) + len(encodedKey) + len(encodedVal))
		out.Write(torrentData[:replaceStart])
		out.Write(encodedKey)
		out.Write(encodedVal)
		out.Write(torrentData[replaceEnd:])
	} else {
		out.Grow(len(torrentData) + len(encodedKey) + len(encodedVal))
		out.Write(torrentData[:insertAt])
		out.Write(encodedKey)
		out.Write(encodedVal)
		out.Write(torrentData[insertAt:])
	}
	return out.Bytes(), nil
}

func readByteStringSpan(data []byte, pos int) ([]byte, int, error) {
	if pos >= len(data) {
		return nil, pos, errors.New("bencode: unexpected EOF")
	}
	colon := bytes.IndexByte(data[pos:], ':')
	if colon < 1 || colon > 12 {
		return nil, pos, errors.New("bencode: malformed string key")
	}
	rawLen := data[pos : pos+colon]
	if !isCanonicalBencodeLen(rawLen) {
		return nil, pos, fmt.Errorf("bencode: non-canonical string length %q", string(rawLen))
	}
	n, err := strconv.Atoi(string(rawLen))
	if err != nil || n < 0 {
		return nil, pos, errors.New("bencode: invalid string length")
	}
	start := pos + colon + 1
	if n > len(data)-start {
		return nil, pos, errors.New("bencode: string out of bounds")
	}
	end := start + n
	return data[start:end], end, nil
}

func skipValueSpan(data []byte, pos int, depth int) (int, error) {
	if depth > maxBencodeDepth {
		return pos, errors.New("bencode: maximum nesting depth exceeded")
	}
	if pos >= len(data) {
		return pos, errors.New("bencode: unexpected EOF")
	}
	switch data[pos] {
	case 'i':
		end := bytes.IndexByte(data[pos+1:], 'e')
		if end < 0 {
			return pos, errors.New("bencode: unterminated integer")
		}
		raw := data[pos+1 : pos+1+end]
		if !isCanonicalBencodeInt(raw) {
			return pos, fmt.Errorf("bencode: invalid integer %q", string(raw))
		}
		if len(raw) > 20 {
			return pos, fmt.Errorf("bencode: integer out of int64 range %q", string(raw))
		}
		if _, err := strconv.ParseInt(string(raw), 10, 64); err != nil {
			return pos, fmt.Errorf("bencode: integer out of int64 range %q: %w", string(raw), err)
		}
		return pos + 1 + end + 1, nil
	case 'l':
		p := pos + 1
		for p < len(data) && data[p] != 'e' {
			var err error
			p, err = skipValueSpan(data, p, depth+1)
			if err != nil {
				return p, err
			}
		}
		if p >= len(data) {
			return p, errors.New("bencode: unterminated list")
		}
		return p + 1, nil
	case 'd':
		p := pos + 1
		var prevKey string
		hasPrev := false
		for p < len(data) && data[p] != 'e' {
			var key []byte
			var err error
			key, p, err = readByteStringSpan(data, p)
			if err != nil {
				return p, err
			}
			ks := string(key)
			if hasPrev && ks <= prevKey {
				return p, fmt.Errorf("bencode: non-canonical or duplicate dictionary key %q", ks)
			}
			prevKey = ks
			hasPrev = true
			p, err = skipValueSpan(data, p, depth+1)
			if err != nil {
				return p, err
			}
		}
		if p >= len(data) {
			return p, errors.New("bencode: unterminated dict")
		}
		return p + 1, nil
	default:
		if data[pos] >= '0' && data[pos] <= '9' {
			_, end, err := readByteStringSpan(data, pos)
			return end, err
		}
		return pos, fmt.Errorf("bencode: invalid token %q at %d", data[pos], pos)
	}
}
