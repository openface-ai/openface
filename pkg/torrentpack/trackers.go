package torrentpack

import (
	"fmt"
	"strings"

	"github.com/openface-ai/openface/pkg/bencode"
)

// MergeTrackersInTorrent returns a copy of raw .torrent bytes with extra tracker URLs
// prepended to the top-level announce-list (and announce if empty). Because announce and
// announce-list sit outside the `info` dictionary, InfoHashV1 and InfoHashV2 remain
// cryptographically identical (verified before returning).
func MergeTrackersInTorrent(raw []byte, extra []string) ([]byte, error) {
	if len(raw) == 0 || len(extra) == 0 {
		return raw, nil
	}
	origV1, origV2, err := VerifyTorrentInfoHashes(raw)
	if err != nil {
		return nil, err
	}

	val, err := bencode.Unmarshal(raw)
	if err != nil {
		return nil, fmt.Errorf("torrentpack: decode torrent: %w", err)
	}
	root, ok := val.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("torrentpack: torrent root is not a dictionary")
	}

	seen := make(map[string]bool)
	var tiers []any
	addURL := func(u string) {
		u = strings.TrimSpace(u)
		if u == "" || seen[u] {
			return
		}
		seen[u] = true
		tiers = append(tiers, []any{u})
	}

	// Prepend extra trackers (e.g. udp://tracker.openface.co:6969/announce) first.
	for _, tr := range extra {
		addURL(tr)
	}

	// Preserve existing announce URL and announce-list entries.
	if ann, ok := root["announce"]; ok {
		switch v := ann.(type) {
		case []byte:
			addURL(string(v))
		case string:
			addURL(v)
		}
	}
	if al, ok := root["announce-list"].([]any); ok {
		for _, tier := range al {
			if list, ok := tier.([]any); ok {
				for _, item := range list {
					switch v := item.(type) {
					case []byte:
						addURL(string(v))
					case string:
						addURL(v)
					}
				}
			}
		}
	}

	if len(tiers) > 0 {
		if firstTier, ok := tiers[0].([]any); ok && len(firstTier) > 0 {
			if firstURL, ok := firstTier[0].(string); ok {
				root["announce"] = firstURL
			}
		}
		root["announce-list"] = tiers
	}

	out, err := bencode.Marshal(root)
	if err != nil {
		return nil, fmt.Errorf("torrentpack: re-encode torrent: %w", err)
	}

	// Defense in depth: assert both v1 and v2 infohashes are 100% unchanged!
	gotV1, gotV2, err := VerifyTorrentInfoHashes(out)
	if err != nil {
		return nil, fmt.Errorf("torrentpack: verify merged torrent: %w", err)
	}
	if !strings.EqualFold(gotV1, origV1) || !strings.EqualFold(gotV2, origV2) {
		return nil, fmt.Errorf("torrentpack: infohash drift detected after tracker merge")
	}
	return out, nil
}
