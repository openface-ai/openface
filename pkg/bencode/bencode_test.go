package bencode

import (
	"bytes"
	"testing"
)

func TestMarshalDeterministicKeyOrder(t *testing.T) {
	m := map[string]any{
		"z": 1,
		"a": "hello",
		"m": []any{int64(42), []byte("bytes")},
	}
	got, err := Marshal(m)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	want := []byte("d1:a5:hello1:mli42e5:bytese1:zi1ee")
	if !bytes.Equal(got, want) {
		t.Fatalf("Marshal mismatch:\n got: %q\nwant: %q", got, want)
	}
}

func TestUnmarshalRoundTripAndExtractInfoRaw(t *testing.T) {
	info := map[string]any{
		"meta version": 2,
		"name":         "Qwen--Qwen2.5-7B",
		"piece length": 262144,
	}
	root := map[string]any{
		"announce": "udp://tracker.opentrackr.org:1337/announce",
		"info":     info,
		"url-list": []string{"https://huggingface.co/"},
	}

	raw, err := Marshal(root)
	if err != nil {
		t.Fatalf("Marshal root failed: %v", err)
	}
	expectedInfo, err := Marshal(info)
	if err != nil {
		t.Fatalf("Marshal info failed: %v", err)
	}

	extracted, err := ExtractInfoRaw(raw)
	if err != nil {
		t.Fatalf("ExtractInfoRaw failed: %v", err)
	}
	if !bytes.Equal(extracted, expectedInfo) {
		t.Fatalf("ExtractInfoRaw mismatch:\n got: %q\nwant: %q", extracted, expectedInfo)
	}

	parsed, err := Unmarshal(raw)
	if err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	dict, ok := parsed.(map[string]any)
	if !ok {
		t.Fatalf("expected root map, got %T", parsed)
	}
	if string(dict["announce"].([]byte)) != "udp://tracker.opentrackr.org:1337/announce" {
		t.Fatalf("unexpected announce: %v", dict["announce"])
	}
}

func TestBencodeRejectsOOMAndDeepNestingAttacks(t *testing.T) {
	// Huge declared string length must fail immediately without allocating.
	if _, err := Unmarshal([]byte("999999999999:a")); err == nil {
		t.Fatal("expected error for OOM string length bomb")
	}
	// Deeply nested lists must fail cleanly without stack overflow.
	deep := append(bytes.Repeat([]byte("l"), 200), bytes.Repeat([]byte("e"), 200)...)
	if _, err := Unmarshal(deep); err == nil {
		t.Fatal("expected error for excessive bencode nesting depth")
	}
	if _, err := ExtractInfoRaw(append([]byte("d4:info"), append(deep, 'e')...)); err == nil {
		t.Fatal("expected error in ExtractInfoRaw for excessive nesting depth")
	}
}

func TestBencodeRejectsDuplicateUnsortedAndTrailingGarbage(t *testing.T) {
	// Duplicate "info" key smuggling must be rejected by both Unmarshal and ExtractInfoRaw.
	dupInfo := []byte("d4:infod4:name1:ae4:infod4:name1:bee")
	if _, err := Unmarshal(dupInfo); err == nil {
		t.Fatal("expected Unmarshal to reject duplicate dictionary keys")
	}
	if _, err := ExtractInfoRaw(dupInfo); err == nil {
		t.Fatal("expected ExtractInfoRaw to reject duplicate info keys")
	}

	// Unsorted dictionary keys must be rejected.
	unsorted := []byte("d1:bi1e1:ai2ee")
	if _, err := Unmarshal(unsorted); err == nil {
		t.Fatal("expected Unmarshal to reject unsorted dictionary keys")
	}

	// Trailing garbage after root dict must be rejected.
	trailing := []byte("d4:infod4:name1:aeeEXTRA")
	if _, err := Unmarshal(trailing); err == nil {
		t.Fatal("expected Unmarshal to reject trailing bytes")
	}
	if _, err := ExtractInfoRaw(trailing); err == nil {
		t.Fatal("expected ExtractInfoRaw to reject trailing bytes")
	}

	// Non-dictionary "info" value must be rejected.
	nonDictInfo := []byte("d4:info4:abcee")
	if _, err := ExtractInfoRaw(nonDictInfo); err == nil {
		t.Fatal("expected ExtractInfoRaw to reject non-dictionary info value")
	}
}

func TestBencodeStrictBEP3CanonicalSyntaxAndNestedDictKeys(t *testing.T) {
	// 1. Duplicate and unsorted keys inside info and deeply nested dicts must be rejected
	//    by BOTH Unmarshal and ExtractInfoRaw.
	badNestedTorrents := []struct {
		name string
		raw  string
	}{
		{"dup_key_inside_info", "d4:infod4:name1:a4:name1:bee"},
		{"unsorted_keys_inside_info", "d4:infod1:bi1e1:ai2eee"},
		{"dup_key_inside_file_tree", "d4:infod9:file treed1:ad1:bi1e1:bi2eeeee"},
		{"unsorted_key_inside_list_dict", "d4:infod5:filesld1:bi1e1:ai2eeeee"},
		{"dup_key_in_sibling_dict", "d1:ad1:xi1e1:xi2ee4:infod4:name1:aee"},
	}
	for _, tc := range badNestedTorrents {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Unmarshal([]byte(tc.raw)); err == nil {
				t.Errorf("SECURITY: Unmarshal accepted %s (%q)", tc.name, tc.raw)
			}
			if _, err := ExtractInfoRaw([]byte(tc.raw)); err == nil {
				t.Errorf("SECURITY: ExtractInfoRaw accepted %s (%q)", tc.name, tc.raw)
			}
		})
	}

	// 2. Non-canonical integers must be rejected by BOTH Unmarshal and ExtractInfoRaw.
	badInts := []string{"ie", "i-e", "i-0e", "i-01e", "i00e", "i01e", "i+0e", "i+1e", "i12ae", "i 1e"}
	for _, bi := range badInts {
		if _, err := Unmarshal([]byte(bi)); err == nil {
			t.Errorf("SECURITY: Unmarshal accepted non-canonical integer %q", bi)
		}
		wrapped := "d4:infod1:a" + bi + "ee"
		if _, err := Unmarshal([]byte(wrapped)); err == nil {
			t.Errorf("SECURITY: Unmarshal accepted wrapped non-canonical integer %q", wrapped)
		}
		if _, err := ExtractInfoRaw([]byte(wrapped)); err == nil {
			t.Errorf("SECURITY: ExtractInfoRaw accepted wrapped non-canonical integer %q", wrapped)
		}
	}

	// 3. Non-canonical byte-string lengths must be rejected by BOTH Unmarshal and ExtractInfoRaw.
	badStrTorrents := []string{
		"d04:infod4:name1:aee",
		"d+4:infod4:name1:aee",
		"d-0:i1e4:infod4:name1:aee",
		"d00:i1e4:infod4:name1:aee",
		"d4:infod04:name1:aee",
		"d4:infod4:name01:aee",
		"d4:infod4:name+1:aee",
		"d4:infod4:name00:ee",
	}
	for _, bs := range badStrTorrents {
		if _, err := Unmarshal([]byte(bs)); err == nil {
			t.Errorf("SECURITY: Unmarshal accepted non-canonical string length in %q", bs)
		}
		if _, err := ExtractInfoRaw([]byte(bs)); err == nil {
			t.Errorf("SECURITY: ExtractInfoRaw accepted non-canonical string length in %q", bs)
		}
	}
	for _, bs := range []string{"00:", "04:info", "+4:info", "-0:", "1a:x"} {
		if _, err := Unmarshal([]byte(bs)); err == nil {
			t.Errorf("SECURITY: Unmarshal accepted bare non-canonical string %q", bs)
		}
	}

	// 4. Canonical edge values (0, -1, MinInt64, MaxInt64, empty string 0:) remain valid.
	validTorrent := []byte("d4:infod0:0:1:ai0e1:bi-1e1:ci-9223372036854775808e1:di9223372036854775807eee")
	if _, err := Unmarshal(validTorrent); err != nil {
		t.Fatalf("Unmarshal rejected canonical torrent: %v", err)
	}
	if _, err := ExtractInfoRaw(validTorrent); err != nil {
		t.Fatalf("ExtractInfoRaw rejected canonical torrent: %v", err)
	}
}

func TestBencodeExtractInfoRawEnforcesInt64Range(t *testing.T) {
	overflowCases := []struct {
		name string
		raw  string
	}{
		{"huge_positive", "d4:infod1:ai99999999999999999999999999eee"},
		{"huge_negative", "d4:infod1:ai-99999999999999999999999999eee"},
		{"max_int64_plus_one", "d4:infod1:ai9223372036854775808eee"},
		{"min_int64_minus_one", "d4:infod1:ai-9223372036854775809eee"},
		{"overflow_outside_info", "d1:ai99999999999999999999999999e4:infod4:name1:aee"},
	}
	for _, tc := range overflowCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ExtractInfoRaw([]byte(tc.raw)); err == nil {
				t.Fatalf("SECURITY: ExtractInfoRaw accepted out-of-int64-range integer in %q", tc.raw)
			}
			if _, err := Unmarshal([]byte(tc.raw)); err == nil {
				t.Fatalf("SECURITY: Unmarshal accepted out-of-int64-range integer in %q", tc.raw)
			}
		})
	}
}

func TestExtractAndReplaceRootKeyPreservesInfoRaw(t *testing.T) {
	orig, err := Marshal(map[string]any{
		"announce": "udp://tracker.openface.co:6969/announce",
		"info": map[string]any{
			"name":         "demo",
			"piece length": 262144,
			"length":       42,
		},
		"url-list": []string{
			"https://openface.co/ws/dataset/org/repo/rev1/",
			"https://huggingface.co/datasets/org/repo/resolve/rev1/",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	origInfo, err := ExtractInfoRaw(orig)
	if err != nil {
		t.Fatal(err)
	}

	rawUL, ok, err := ExtractRootKeyRaw(orig, "url-list")
	if err != nil || !ok {
		t.Fatalf("ExtractRootKeyRaw(url-list) ok=%v err=%v", ok, err)
	}
	if _, err := Unmarshal(rawUL); err != nil {
		t.Fatalf("Unmarshal(rawUL): %v", err)
	}

	// Replace existing url-list in place.
	updated, err := ReplaceRootKey(orig, "url-list", []string{
		"https://openface.co/ws/dataset/org/repo/rev1/",
		"https://openface.fi/ws/dataset/org/repo/rev1/",
		"https://openface.cx/ws/dataset/org/repo/rev1/",
		"https://huggingface.co/datasets/org/repo/resolve/rev1/",
	})
	if err != nil {
		t.Fatalf("ReplaceRootKey(url-list): %v", err)
	}
	newInfo, err := ExtractInfoRaw(updated)
	if err != nil {
		t.Fatalf("ExtractInfoRaw(updated): %v", err)
	}
	if !bytes.Equal(origInfo, newInfo) {
		t.Fatal("SECURITY: ReplaceRootKey mutated raw info dictionary bytes")
	}

	// Insert missing key in sorted position ("comment" sits between "announce" and "info").
	withComment, err := ReplaceRootKey(updated, "comment", "canonical")
	if err != nil {
		t.Fatalf("ReplaceRootKey(comment): %v", err)
	}
	if infoAfterInsert, err := ExtractInfoRaw(withComment); err != nil || !bytes.Equal(origInfo, infoAfterInsert) {
		t.Fatalf("insert broke canonical ordering or info bytes: err=%v", err)
	}

	// Refuses to mutate "info" or "piece layers".
	if _, err := ReplaceRootKey(orig, "info", map[string]any{"name": "evil"}); err == nil {
		t.Fatal("SECURITY: ReplaceRootKey must refuse mutating info dictionary")
	}
	if _, err := ReplaceRootKey(orig, "piece layers", map[string]any{}); err == nil {
		t.Fatal("SECURITY: ReplaceRootKey must refuse mutating piece layers dictionary")
	}
	if _, _, err := ExtractRootKeyRaw(orig, ""); err == nil {
		t.Fatal("expected ExtractRootKeyRaw to reject empty key")
	}

	// Rejects non-canonical / trailing garbage input.
	if _, err := ReplaceRootKey(append(append([]byte(nil), orig...), 'x'), "url-list", []string{"https://openface.fi/ws/"}); err == nil {
		t.Fatal("expected trailing garbage rejection")
	}
}
