package seeder

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/manifest"
)

func TestSeederAdoptEntryEnforcesWitnessPinning(t *testing.T) {
	trustedPub, trustedPriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}
	_, roguePriv, err := manifest.GenerateKeypair()
	if err != nil {
		t.Fatal(err)
	}

	d, err := NewDaemon(Config{
		CatalogAPI:       "http://127.0.0.1:9999",
		DataDir:          t.TempDir(),
		StorageBudget:    10_000_000_000,
		TrustedWitnesses: map[string]bool{hex.EncodeToString(trustedPub): true},
		DryRun:           true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	base := manifest.Manifest{
		SchemaVersion:  manifest.SchemaVersion,
		RepoID:         "Qwen/Qwen3-0.6B-FP8",
		RepoType:       "model",
		Revision:       "abc123",
		TotalSizeBytes: 1024,
		InfoHashV2:     "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	}

	// Unsigned manifest must be rejected before fetching any .torrent.
	err = d.adoptEntry(context.Background(), catalog.Entry{Manifest: base, HasTorrentBlob: true}, nil)
	if err == nil || !strings.Contains(err.Error(), "SECURITY: rejected unverified manifest") {
		t.Fatalf("expected unverified manifest rejection, got %v", err)
	}

	// Rogue-signed manifest must be rejected.
	rogue := base
	if err := rogue.Sign("rogue-node", roguePriv); err != nil {
		t.Fatal(err)
	}
	err = d.adoptEntry(context.Background(), catalog.Entry{Manifest: rogue, HasTorrentBlob: true}, nil)
	if err == nil || !strings.Contains(err.Error(), "SECURITY: rejected unverified manifest") {
		t.Fatalf("expected rogue manifest rejection, got %v", err)
	}

	// Tampered trusted-signed manifest must be rejected.
	tampered := base
	if err := tampered.Sign("official", trustedPriv); err != nil {
		t.Fatal(err)
	}
	tampered.TotalSizeBytes = 999999
	err = d.adoptEntry(context.Background(), catalog.Entry{Manifest: tampered, HasTorrentBlob: true}, nil)
	if err == nil || !strings.Contains(err.Error(), "SECURITY: rejected tampered manifest") {
		t.Fatalf("expected tampered manifest rejection, got %v", err)
	}
}
