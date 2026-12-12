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
