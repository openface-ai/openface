package hfclient

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	prefetchChunkSize = 4 * 1024 * 1024 // 4 MiB per parallel range slot
	prefetchWorkers   = 12              // 12 * 4 MiB = 48 MiB bounded RAM
	prefetchThreshold = 8 * 1024 * 1024 // Use parallel prefetch for files >= 8 MiB
)

type chunkSlot struct {
	data []byte
	err  error
	done chan struct{}
}

// parallelRangeReader streams a remote HTTP file sequentially while prefetching
// upcoming byte ranges across N concurrent HTTP Range requests in bounded RAM (zero disk).
type parallelRangeReader struct {
	ctx        context.Context
	cancel     context.CancelFunc
	client     *http.Client
	url        string
	token      string
	totalSize  int64
	chunkSize  int64
	numChunks  int
	nextChunk  int
	curBuf     []byte
	curOffset  int
	bytesRead  int64
	startedAt  time.Time
	lastReport time.Time
	onProgress func(done, total int64, bytesPerSec float64)

	mu        sync.Mutex
	slots     map[int]*chunkSlot
	dispatchQ chan int
	wg        sync.WaitGroup
}

func newParallelRangeReader(
	ctx context.Context,
	client *http.Client,
	fileURL string,
	token string,
	totalSize int64,
	workers int,
	chunkSize int64,
	onProgress func(done, total int64, bytesPerSec float64),
) *parallelRangeReader {
	if workers <= 0 {
		workers = prefetchWorkers
	}
	if chunkSize <= 0 {
		chunkSize = prefetchChunkSize
	}
	numChunks := int((totalSize + chunkSize - 1) / chunkSize)
	if workers > numChunks {
		workers = numChunks
	}

	cctx, cancel := context.WithCancel(ctx)
	r := &parallelRangeReader{
		ctx:        cctx,
		cancel:     cancel,
		client:     client,
		url:        fileURL,
		token:      token,
		totalSize:  totalSize,
		chunkSize:  chunkSize,
		numChunks:  numChunks,
		startedAt:  time.Now(),
		lastReport: time.Now(),
		onProgress: onProgress,
		slots:      make(map[int]*chunkSlot),
		dispatchQ:  make(chan int, workers*2),
	}

	for w := 0; w < workers; w++ {
		r.wg.Add(1)
		go r.workerLoop()
	}

	// Prime the bounded prefetch window [0 .. workers-1]
	r.scheduleAhead(0, workers)
	return r
}

func (r *parallelRangeReader) scheduleAhead(fromIdx, count int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := fromIdx; i < fromIdx+count && i < r.numChunks; i++ {
		if _, exists := r.slots[i]; !exists {
			r.slots[i] = &chunkSlot{done: make(chan struct{})}
			select {
			case r.dispatchQ <- i:
			case <-r.ctx.Done():
				return
			}
		}
	}
}

func (r *parallelRangeReader) workerLoop() {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case idx, ok := <-r.dispatchQ:
			if !ok {
				return
			}
			start := int64(idx) * r.chunkSize
			end := start + r.chunkSize - 1
			if end >= r.totalSize {
				end = r.totalSize - 1
			}
			data, err := r.fetchRange(start, end)
			r.mu.Lock()
			slot := r.slots[idx]
			r.mu.Unlock()
			if slot != nil {
				slot.data = data
				slot.err = err
				close(slot.done)
			}
		}
	}
}

func (r *parallelRangeReader) fetchRange(start, end int64) ([]byte, error) {
	want := int(end - start + 1)
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		if r.ctx.Err() != nil {
			return nil, r.ctx.Err()
		}
		req, err := http.NewRequestWithContext(r.ctx, http.MethodGet, r.url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		req.Header.Set("User-Agent", "openface-indexer/1.0 (+https://openface.co)")
		if r.token != "" {
			req.Header.Set("Authorization", "Bearer "+r.token)
		}
		resp, err := r.client.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(200*(attempt+1)) * time.Millisecond)
			continue
		}
		if resp.StatusCode != http.StatusPartialContent && !(start == 0 && resp.StatusCode == http.StatusOK) {
			resp.Body.Close()
			lastErr = fmt.Errorf("HTTP %d for range %d-%d", resp.StatusCode, start, end)
			time.Sleep(time.Duration(200*(attempt+1)) * time.Millisecond)
			continue
		}
		buf := make([]byte, want)
		_, readErr := io.ReadFull(resp.Body, buf)
		resp.Body.Close()
		if readErr == nil {
			return buf, nil
		}
		lastErr = readErr
		time.Sleep(time.Duration(200*(attempt+1)) * time.Millisecond)
	}
	return nil, lastErr
}

func (r *parallelRangeReader) Read(p []byte) (int, error) {
	for r.curOffset >= len(r.curBuf) {
		if r.nextChunk >= r.numChunks {
			return 0, io.EOF
		}
		idx := r.nextChunk
		r.mu.Lock()
		slot := r.slots[idx]
		r.mu.Unlock()
		if slot == nil {
			r.scheduleAhead(idx, prefetchWorkers)
			r.mu.Lock()
			slot = r.slots[idx]
			r.mu.Unlock()
		}
		select {
		case <-slot.done:
		case <-r.ctx.Done():
			return 0, r.ctx.Err()
		}
		// Free slot from map immediately to keep RAM strictly bounded!
		r.mu.Lock()
		delete(r.slots, idx)
		r.mu.Unlock()
		if slot.err != nil {
			return 0, slot.err
		}
		r.curBuf = slot.data
		r.curOffset = 0
		r.nextChunk++
		// Enqueue next chunk at the far edge of the sliding window.
		r.scheduleAhead(r.nextChunk, prefetchWorkers)
	}

	n := copy(p, r.curBuf[r.curOffset:])
	r.curOffset += n
	r.bytesRead += int64(n)
	if r.onProgress != nil && (time.Since(r.lastReport) >= time.Second || r.bytesRead >= r.totalSize) {
		r.lastReport = time.Now()
		elapsed := time.Since(r.startedAt).Seconds()
		bps := float64(r.bytesRead)
		if elapsed > 0 {
			bps = float64(r.bytesRead) / elapsed
		}
		r.onProgress(r.bytesRead, r.totalSize, bps)
	}
	return n, nil
}

func (r *parallelRangeReader) Close() error {
	r.cancel()
	close(r.dispatchQ)
	r.wg.Wait()
	return nil
}
