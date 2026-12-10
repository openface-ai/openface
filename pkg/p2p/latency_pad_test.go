package p2p

import (
	"bytes"
	"net"
	"testing"
	"time"
)

func TestParseLatencyPad(t *testing.T) {
	cases := []struct {
		in      string
		wantMin time.Duration
		wantMax time.Duration
		wantErr bool
	}{
		{"", 0, 0, false},
		{"0", 0, 0, false},
		{"off", 0, 0, false},
		{"80", 80 * time.Millisecond, 80 * time.Millisecond, false},
		{"120ms", 120 * time.Millisecond, 120 * time.Millisecond, false},
		{"50-200", 50 * time.Millisecond, 200 * time.Millisecond, false},
		{"50ms-200ms", 50 * time.Millisecond, 200 * time.Millisecond, false},
		{"200ms-50ms", 0, 0, true},
		{"-10ms", 0, 0, true},
		{"10s", 0, 0, true},
		{"bad", 0, 0, true},
	}
	for _, tc := range cases {
		lo, hi, err := ParseLatencyPad(tc.in)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ParseLatencyPad(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
		}
		if !tc.wantErr && (lo != tc.wantMin || hi != tc.wantMax) {
			t.Fatalf("ParseLatencyPad(%q) = (%v,%v), want (%v,%v)", tc.in, lo, hi, tc.wantMin, tc.wantMax)
		}
	}
}

func TestDelayConnPreservesOrderAndPadsLatency(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c2.Close()

	dc := newDelayConn(c1, 60*time.Millisecond, 80*time.Millisecond)
	defer dc.Close()

	start := time.Now()
	chunks := [][]byte{[]byte("alpha-"), []byte("beta-"), []byte("gamma")}
	for _, ch := range chunks {
		if _, err := dc.Write(ch); err != nil {
			t.Fatalf("delayConn.Write: %v", err)
		}
	}

	got := make([]byte, 0, 16)
	buf := make([]byte, 32)
	var firstArrival time.Duration
	for len(got) < len("alpha-beta-gamma") {
		n, err := c2.Read(buf)
		if err != nil {
			t.Fatalf("pipe read: %v", err)
		}
		if firstArrival == 0 {
			firstArrival = time.Since(start)
		}
		got = append(got, buf[:n]...)
	}

	if !bytes.Equal(got, []byte("alpha-beta-gamma")) {
		t.Fatalf("byte order corrupted: got %q", got)
	}
	if firstArrival < 50*time.Millisecond {
		t.Fatalf("expected >=50ms latency padding, got %v", firstArrival)
	}
}
