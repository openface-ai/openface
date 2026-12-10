// Package worker implements OpenFace's distributed zero-disk archival indexer worker.
// Volunteers run `openface worker` to claim queued Hugging Face archive jobs from openface-api,
// stream-hash files in fixed RAM, sign manifests with Ed25519 witness keys, and publish them.
package worker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/openface-ai/openface/pkg/catalog"
	"github.com/openface-ai/openface/pkg/hfclient"
)

const (
	DefaultMaxWorkerRepoBytes int64         = 250_000_000_000  // 250 GB safety cap against multi-TB queue DoS
	DefaultMaxWorkerFiles     int           = 25_000           // Cap file count per queued repo against tiny-file flood DoS
	DefaultMaxJobDuration     time.Duration = 90 * time.Minute // Hard per-job timeout so stalled streams never wedge the queue
)

// Config controls a distributed OpenFace streaming indexer worker.
type Config struct {
	CatalogAPI     string // Internal or public Catalog API URL for claiming jobs and publishing
	WebSeedGateway string // Public BEP-19 WebSeed gateway URL embedded in generated .torrent files (e.g. "https://openface.co")
	WorkerID       string
	PublishToken   string
	HFToken        string
	WitnessID      string
	SignKey        ed25519.PrivateKey
	PollInterval   time.Duration
	MaxRepoBytes   int64         // Safety cap per queued repo (0 defaults to DefaultMaxWorkerRepoBytes; <0 = unlimited)
	MaxJobDuration time.Duration // Per-job deadline (0 defaults to DefaultMaxJobDuration)
}

// Worker claims archival jobs and executes zero-disk streaming indexing.
type Worker struct {
	cfg        Config
	httpClient *http.Client
	hf         *hfclient.Client
}

// New creates a new distributed indexer worker.
func New(cfg Config) *Worker {
	if cfg.CatalogAPI == "" {
		cfg.CatalogAPI = "https://openface.co"
	}
	cfg.CatalogAPI = strings.TrimRight(cfg.CatalogAPI, "/")
	if cfg.WebSeedGateway == "" {
		if strings.HasPrefix(cfg.CatalogAPI, "https://") {
			cfg.WebSeedGateway = cfg.CatalogAPI
		} else {
			cfg.WebSeedGateway = "https://openface.co"
		}
	}
	cfg.WebSeedGateway = strings.TrimRight(cfg.WebSeedGateway, "/")
	if cfg.WorkerID == "" {
		cfg.WorkerID = "openface-worker"
	}
	if cfg.WitnessID == "" {
		cfg.WitnessID = cfg.WorkerID
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 15 * time.Second
	}
	if cfg.MaxRepoBytes == 0 {
		cfg.MaxRepoBytes = DefaultMaxWorkerRepoBytes
	}
	if cfg.MaxJobDuration <= 0 {
		cfg.MaxJobDuration = DefaultMaxJobDuration
	}
	return &Worker{
		cfg:        cfg,
		httpClient: &http.Client{Timeout: 60 * time.Second},
		hf:         hfclient.NewClient(cfg.HFToken),
	}
}

// Run loops continuously claiming and indexing jobs until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	log.Printf("[openface-worker] online id=%s api=%s witness=%v", w.cfg.WorkerID, w.cfg.CatalogAPI, len(w.cfg.SignKey) == ed25519.PrivateKeySize)
	for {
		processed, err := w.RunOnce(ctx)
		if err != nil {
			log.Printf("[openface-worker] cycle error: %v", err)
		}
		if processed {
			continue // Immediately check if another job is waiting
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(w.cfg.PollInterval):
		}
	}
}

// RunOnce claims a single queued archival job, indexes it in RAM, signs it, and publishes it.
// Returns true if a job was claimed and processed.
func (w *Worker) RunOnce(ctx context.Context) (bool, error) {
	job, err := w.claimJob(ctx)
	if err != nil {
		return false, err
	}
	if job == nil {
		return false, nil
	}

	log.Printf("[openface-worker] claimed job #%s: %s (%s@%s)", job.ID, job.RepoID, job.RepoType, job.Revision)
	maxBytes := w.cfg.MaxRepoBytes
	if maxBytes < 0 {
		maxBytes = 0
	}
	jobCtx, cancelJob := context.WithTimeout(ctx, w.cfg.MaxJobDuration)
	defer cancelJob()

	res, indexErr := w.hf.StreamIndexRepo(jobCtx, hfclient.IndexOptions{
		RepoType:       job.RepoType,
		RepoID:         job.RepoID,
		Revision:       job.Revision,
		Tier:           2,
		MaxTotalSize:   maxBytes,
		MaxFiles:       DefaultMaxWorkerFiles,
		WebSeedGateway: w.cfg.WebSeedGateway,
		OnFileStart: func(path string, size int64, idx, total int) {
			log.Printf("[openface-worker] job #%s [%d/%d] streaming %s (%d bytes)", job.ID, idx, total, path, size)
		},
	})
	if indexErr != nil {
		_ = w.reportJobStatus(ctx, job.ID, "failed", indexErr.Error())
		return true, fmt.Errorf("index %s failed: %w", job.RepoID, indexErr)
	}

	if len(w.cfg.SignKey) == ed25519.PrivateKeySize {
		if err := res.Manifest.Sign(w.cfg.WitnessID, w.cfg.SignKey); err != nil {
			_ = w.reportJobStatus(ctx, job.ID, "failed", err.Error())
			return true, err
		}
	}

	if err := w.publishArchive(ctx, res); err != nil {
		_ = w.reportJobStatus(ctx, job.ID, "failed", err.Error())
		return true, err
	}

	if err := w.reportJobStatus(ctx, job.ID, "completed", ""); err != nil {
		return true, err
	}
	log.Printf("[openface-worker] completed job #%s -> %s infohash_v2=%s", job.ID, res.Manifest.RepoID, res.Pack.InfoHashV2[:16]+"...")
	return true, nil
}

func (w *Worker) claimJob(ctx context.Context) (*catalog.ArchiveJob, error) {
	body, _ := json.Marshal(map[string]string{"worker_id": w.cfg.WorkerID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cfg.CatalogAPI+"/api/v1/archive/jobs/claim", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.PublishToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.PublishToken)
	}
	resp, err := w.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("claim HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var job catalog.ArchiveJob
	if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
		return nil, err
	}
	return &job, nil
}

func (w *Worker) publishArchive(ctx context.Context, res *hfclient.IndexResult) error {
	payload, err := json.Marshal(map[string]any{
		"manifest":       res.Manifest,
		"torrent_base64": base64.StdEncoding.EncodeToString(res.Pack.TorrentBytes),
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.cfg.CatalogAPI+"/api/v1/repos", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.PublishToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.PublishToken)
	}
	resp, err := w.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("publish HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (w *Worker) reportJobStatus(ctx context.Context, jobID, status, errMsg string) error {
	body, _ := json.Marshal(map[string]string{
		"status": status,
		"error":  errMsg,
	})
	u := fmt.Sprintf("%s/api/v1/archive/jobs/%s/complete", w.cfg.CatalogAPI, jobID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if w.cfg.PublishToken != "" {
		req.Header.Set("Authorization", "Bearer "+w.cfg.PublishToken)
	}
	resp, err := w.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("complete job HTTP %d", resp.StatusCode)
	}
	return nil
}
