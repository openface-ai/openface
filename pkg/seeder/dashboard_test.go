package seeder

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestInteractiveDashboard(t *testing.T) {
	d, err := NewDaemon(Config{DataDir: t.TempDir(), DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	d.stats.RecordSessionCounters(time.Now(), 100, 20, 1, 2, 300)
	h := d.MetricsHandler()
	get := func(method, path, origin string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, "http://localhost:9090"+path, nil)
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for _, p := range []string{"/dashboard", "/dashboard/app.css", "/dashboard/app.js", "/dashboard/insights.js", "/api/dashboard"} {
		w := get("GET", p, "")
		if w.Code != 200 || w.Body.Len() == 0 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("bad response %s: %d", p, w.Code)
		}
		if get("POST", p, "").Code != http.StatusMethodNotAllowed || get("GET", p, "https://example.org").Code != 403 || get("HEAD", p, "").Body.Len() != 0 {
			t.Fatal(p)
		}
	}
	page := get("GET", "/dashboard", "")
	if !strings.Contains(page.Header().Get("Content-Security-Policy"), "script-src 'self';") || !strings.Contains(page.Body.String(), "/dashboard/app.js") {
		t.Fatal("unexpected dashboard policy or script")
	}
	if strings.Contains(page.Body.String(), "http-equiv=\"refresh\"") {
		t.Fatal("interactive dashboard must poll without reloading the document")
	}
	var data dashboardData
	if err := json.Unmarshal(get("GET", "/api/dashboard", "").Body.Bytes(), &data); err != nil || len(data.Daily) == 0 || data.Time.IsZero() {
		t.Fatalf("history: %+v, %v", data, err)
	}
}

// A single handler shares the inventory cache across concurrent browser tabs.
func TestDashboardCacheAndRefresh(t *testing.T) {
	d, err := NewDaemon(Config{DataDir: t.TempDir(), DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h := d.MetricsHandler()
	read := func() (dashboardData, error) {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "http://localhost:9090/api/dashboard", nil))
		var data dashboardData
		err := json.Unmarshal(w.Body.Bytes(), &data)
		return data, err
	}
	first, err := read()
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan dashboardData, 12)
	errs := make(chan error, 12)
	for range 12 {
		go func() { data, err := read(); results <- data; errs <- err }()
	}
	for range 12 {
		data := <-results
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		if !data.Time.Equal(first.Time) {
			t.Fatal("concurrent clients must reuse the cached snapshot")
		}
	}
	time.Sleep(time.Until(first.Time.Add(5*time.Second)) + 50*time.Millisecond)
	next, err := read()
	if err != nil {
		t.Fatal(err)
	}
	if !next.Time.After(first.Time) {
		t.Fatal("expired inventory must refresh")
	}
	if next.System["heap"] <= 0 || next.System["goroutines"] <= 0 {
		t.Fatalf("missing portable system counters: %+v", next.System)
	}
}

func TestDashboardRequestBoundaries(t *testing.T) {
	d, err := NewDaemon(Config{DataDir: t.TempDir(), DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	h := d.MetricsHandler()
	for _, path := range []string{"/dashboard", "/dashboard/app.js", "/dashboard/insights.js", "/dashboard/app.css", "/api/dashboard"} {
		for _, tc := range []struct {
			name, method, host, origin, site string
			status                           int
		}{
			{"same-origin", "GET", "localhost:9090", "http://localhost:9090", "same-origin", 200},
			{"foreign-host", "GET", "example.org:9090", "", "", 403},
			{"foreign-origin", "GET", "localhost:9090", "https://example.org", "", 403},
			{"cross-site", "GET", "localhost:9090", "", "cross-site", 403},
			{"delete", "DELETE", "localhost:9090", "", "", 405},
			{"put", "PUT", "localhost:9090", "", "", 405},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				r := httptest.NewRequest(tc.method, "http://"+tc.host+path, nil)
				r.Header.Set("Origin", tc.origin)
				r.Header.Set("Sec-Fetch-Site", tc.site)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != tc.status {
					t.Fatalf("got %d, want %d", w.Code, tc.status)
				}
			})
		}
	}
}

func TestDashboardDiskCounters(t *testing.T) {
	m := map[string]float64{}
	addDashboardCounters(m, "8:0 rbytes=10 wbytes=20 rios=3 wios=5 discard=1\n8:1 wios=1 rios=7 wbytes=2 rbytes=11\n8:2 rios=-4 wbytes=bad rbytes=NaN")
	if len(m) != 4 || m["rbytes"] != 21 || m["wbytes"] != 22 || m["rios"] != 10 || m["wios"] != 6 {
		t.Fatalf("unexpected counters %v", m)
	}
}
