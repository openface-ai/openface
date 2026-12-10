package main

import (
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/openface-ai/openface/pkg/torrentpack"
)

func TestReorderFlagsParsesPositionalBeforeFlags(t *testing.T) {
	raw := []string{"Qwen/Qwen3-0.6B-FP8", "--out", "./qwen", "--p2p", "--subset", "isl_Latn", "--type=dataset"}
	reordered := reorderFlags(raw, map[string]bool{"p2p": true})

	fs := flag.NewFlagSet("pull", flag.ContinueOnError)
	out := fs.String("out", "", "")
	p2pFlag := fs.Bool("p2p", false, "")
	subset := fs.String("subset", "", "")
	repoType := fs.String("type", "model", "")
	if err := fs.Parse(reordered); err != nil {
		t.Fatalf("flag parse failed: %v", err)
	}
	if fs.Arg(0) != "Qwen/Qwen3-0.6B-FP8" || *out != "./qwen" || !*p2pFlag || *subset != "isl_Latn" || *repoType != "dataset" {
		t.Fatalf("unexpected parsed values: arg=%q out=%q p2p=%v subset=%q type=%q",
			fs.Arg(0), *out, *p2pFlag, *subset, *repoType)
	}
}

func TestStageZeroCopySymlinkTree(t *testing.T) {
	src := t.TempDir()
	nested := filepath.Join(src, "weights")
	_ = os.MkdirAll(nested, 0o755)
	_ = os.WriteFile(filepath.Join(nested, "part.bin"), []byte("hello-zero-copy"), 0o644)

	dst := filepath.Join(t.TempDir(), "staged")
	err := stageZeroCopySymlinkTree(src, dst, []torrentpack.PackedFile{
		{Path: "weights/part.bin", SizeBytes: 15},
	})
	if err != nil {
		t.Fatalf("stageZeroCopySymlinkTree failed: %v", err)
	}
	linkPath := filepath.Join(dst, "weights", "part.bin")
	fi, err := os.Lstat(linkPath)
	if err != nil {
		t.Fatalf("Lstat failed: %v", err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected symlink for zero-copy staging, got mode %v", fi.Mode())
	}
	got, err := os.ReadFile(linkPath)
	if err != nil || string(got) != "hello-zero-copy" {
		t.Fatalf("read via symlink failed: %q err=%v", string(got), err)
	}
}
