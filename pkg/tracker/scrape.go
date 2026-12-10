// Package tracker implements native BEP-15 UDP BitTorrent tracker scraping so
// openface-api can measure real global swarm seeder & leecher counts across public trackers.
package tracker

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"time"
)

const (
	udpProtocolID uint64 = 0x41727101980
	actionConnect uint32 = 0
	actionScrape  uint32 = 2
)

// ScrapeResult holds live swarm counts returned by a BitTorrent tracker for an infohash.
type ScrapeResult struct {
	InfoHashV1 string `json:"infohash_v1"`
	Seeders    int    `json:"seeders"`
	Completed  int    `json:"completed"`
	Leechers   int    `json:"leechers"`
	Tracker    string `json:"tracker"`
}

// BuildConnectRequest builds a 16-byte BEP-15 UDP connect packet.
func BuildConnectRequest(txID uint32) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint64(buf[0:8], udpProtocolID)
	binary.BigEndian.PutUint32(buf[8:12], actionConnect)
	binary.BigEndian.PutUint32(buf[12:16], txID)
	return buf
}

// ParseConnectResponse validates a 16-byte BEP-15 connect response and returns the connection ID.
func ParseConnectResponse(resp []byte, expectedTxID uint32) (uint64, error) {
	if len(resp) < 16 {
		return 0, fmt.Errorf("tracker: connect response too short (%d bytes)", len(resp))
	}
	act := binary.BigEndian.Uint32(resp[0:4])
	txID := binary.BigEndian.Uint32(resp[4:8])
	if act != actionConnect || txID != expectedTxID {
		return 0, fmt.Errorf("tracker: invalid connect response (action=%d tx=%d)", act, txID)
	}
	return binary.BigEndian.Uint64(resp[8:16]), nil
}

// BuildScrapeRequest builds a BEP-15 UDP scrape request for up to 74 20-byte infohashes.
func BuildScrapeRequest(connID uint64, txID uint32, infoHashesV1 []string) ([]byte, error) {
	if len(infoHashesV1) == 0 || len(infoHashesV1) > 74 {
		return nil, errors.New("tracker: scrape supports between 1 and 74 infohashes per packet")
	}
	buf := make([]byte, 16+20*len(infoHashesV1))
	binary.BigEndian.PutUint64(buf[0:8], connID)
	binary.BigEndian.PutUint32(buf[8:12], actionScrape)
	binary.BigEndian.PutUint32(buf[12:16], txID)
	for i, ih := range infoHashesV1 {
		b, err := hex.DecodeString(ih)
		if err != nil || len(b) != 20 {
			return nil, fmt.Errorf("tracker: invalid 40-char infohash_v1 %q", ih)
		}
		copy(buf[16+i*20:16+(i+1)*20], b)
	}
	return buf, nil
}

// ParseScrapeResponse decodes a BEP-15 UDP scrape response into per-infohash Swarm counts.
func ParseScrapeResponse(resp []byte, expectedTxID uint32, infoHashesV1 []string, trackerURL string) ([]ScrapeResult, error) {
	minLen := 8 + 12*len(infoHashesV1)
	if len(resp) < minLen {
		return nil, fmt.Errorf("tracker: scrape response too short (%d < %d)", len(resp), minLen)
	}
	act := binary.BigEndian.Uint32(resp[0:4])
	txID := binary.BigEndian.Uint32(resp[4:8])
	if act != actionScrape || txID != expectedTxID {
		return nil, fmt.Errorf("tracker: invalid scrape response (action=%d tx=%d)", act, txID)
	}
	out := make([]ScrapeResult, len(infoHashesV1))
	for i, ih := range infoHashesV1 {
		off := 8 + i*12
		out[i] = ScrapeResult{
			InfoHashV1: ih,
			Seeders:    int(binary.BigEndian.Uint32(resp[off : off+4])),
			Completed:  int(binary.BigEndian.Uint32(resp[off+4 : off+8])),
			Leechers:   int(binary.BigEndian.Uint32(resp[off+8 : off+12])),
			Tracker:    trackerURL,
		}
	}
	return out, nil
}

// ScrapeUDP queries a live BEP-15 UDP tracker (e.g. udp://tracker.opentrackr.org:1337/announce).
func ScrapeUDP(ctx context.Context, trackerURL string, infoHashesV1 []string) ([]ScrapeResult, error) {
	u, err := url.Parse(trackerURL)
	if err != nil || u.Scheme != "udp" || u.Host == "" {
		return nil, fmt.Errorf("tracker: invalid udp tracker URL %q", trackerURL)
	}

	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "udp", u.Host)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	deadline := time.Now().Add(6 * time.Second)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)

	tx1 := randUint32()
	if _, err := conn.Write(BuildConnectRequest(tx1)); err != nil {
		return nil, err
	}
	respBuf := make([]byte, 2048)
	n, err := conn.Read(respBuf)
	if err != nil {
		return nil, err
	}
	connID, err := ParseConnectResponse(respBuf[:n], tx1)
	if err != nil {
		return nil, err
	}

	tx2 := randUint32()
	scrapeReq, err := BuildScrapeRequest(connID, tx2, infoHashesV1)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write(scrapeReq); err != nil {
		return nil, err
	}
	n, err = conn.Read(respBuf)
	if err != nil {
		return nil, err
	}
	return ParseScrapeResponse(respBuf[:n], tx2, infoHashesV1, trackerURL)
}

func randUint32() uint32 {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return binary.BigEndian.Uint32(b[:])
}
