package tracker

import (
	"encoding/binary"
	"strings"
	"testing"
)

func TestBEP15ConnectAndScrapeCodec(t *testing.T) {
	tx := uint32(0x12345678)
	connReq := BuildConnectRequest(tx)
	if len(connReq) != 16 {
		t.Fatalf("expected 16-byte connect request, got %d", len(connReq))
	}

	// Build mock connect response
	connResp := make([]byte, 16)
	binary.BigEndian.PutUint32(connResp[0:4], actionConnect)
	binary.BigEndian.PutUint32(connResp[4:8], tx)
	binary.BigEndian.PutUint64(connResp[8:16], 0xdeadbeefcafebabe)
	connID, err := ParseConnectResponse(connResp, tx)
	if err != nil || connID != 0xdeadbeefcafebabe {
		t.Fatalf("ParseConnectResponse failed: id=%x err=%v", connID, err)
	}

	hashes := []string{
		strings.Repeat("a", 40),
		strings.Repeat("b", 40),
	}
	scrapeReq, err := BuildScrapeRequest(connID, tx+1, hashes)
	if err != nil || len(scrapeReq) != 16+40 {
		t.Fatalf("BuildScrapeRequest failed: len=%d err=%v", len(scrapeReq), err)
	}

	scrapeResp := make([]byte, 8+24)
	binary.BigEndian.PutUint32(scrapeResp[0:4], actionScrape)
	binary.BigEndian.PutUint32(scrapeResp[4:8], tx+1)
	// Hash 0: 42 seeders, 900 completed, 7 leechers
	binary.BigEndian.PutUint32(scrapeResp[8:12], 42)
	binary.BigEndian.PutUint32(scrapeResp[12:16], 900)
	binary.BigEndian.PutUint32(scrapeResp[16:20], 7)
	// Hash 1: 2 seeders, 5 completed, 1 leecher
	binary.BigEndian.PutUint32(scrapeResp[20:24], 2)
	binary.BigEndian.PutUint32(scrapeResp[24:28], 5)
	binary.BigEndian.PutUint32(scrapeResp[28:32], 1)

	results, err := ParseScrapeResponse(scrapeResp, tx+1, hashes, "udp://tracker.opentrackr.org:1337/announce")
	if err != nil {
		t.Fatalf("ParseScrapeResponse failed: %v", err)
	}
	if len(results) != 2 || results[0].Seeders != 42 || results[1].Seeders != 2 {
		t.Fatalf("unexpected scrape results: %+v", results)
	}
}
