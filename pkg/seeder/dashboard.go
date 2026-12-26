package seeder

import (
	"embed"
	"encoding/json"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/openface-ai/openface/pkg/p2p"
)

//go:embed dashboard/*
var dashboardAssets embed.FS

type dashboardData struct {
	Time      time.Time              `json:"time"`
	Daily     []DailyHistoryPoint    `json:"daily"`
	Names     map[string]string      `json:"names"`
	Torrents  []p2p.DashboardTorrent `json:"torrents"`
	Truncated bool                   `json:"truncated"`
	System    map[string]float64     `json:"system"`
}

func (d *Daemon) dashboardData() dashboardData {
	var data dashboardData
	data.Time = time.Now().UTC()
	data.System = dashboardSystem()
	d.mu.RLock()
	data.Names = d.dashboardNames // immutable after publication
	d.mu.RUnlock()
	if s := d.stats; s != nil {
		s.mu.Lock()
		for date, v := range s.data.Daily {
			data.Daily = append(data.Daily, DailyHistoryPoint{Date: date, Uploaded: v.Uploaded, Downloaded: v.Downloaded})
		}
		s.mu.Unlock()
		sort.Slice(data.Daily, func(i, j int) bool { return data.Daily[i].Date < data.Daily[j].Date })
	}
	data.Torrents, data.Truncated = d.p2pEngine.DashboardInventory(5000)
	return data
}

func (d *Daemon) registerDashboard(mux *http.ServeMux) {
	// One bounded inventory scan per interval across all browser tabs.
	var mu sync.Mutex
	var snapshot dashboardData
	for route, asset := range map[string]string{"/dashboard": "index.html", "/dashboard/app.js": "app.js", "/dashboard/insights.js": "insights.js", "/dashboard/app.css": "app.css", "/api/dashboard": ""} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet && r.Method != http.MethodHead {
				http.Error(w, "method not allowed", 405)
				return
			}
			h := w.Header()
			h.Set("Cache-Control", "no-store")
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Content-Security-Policy", "default-src 'none'; connect-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
			h.Set("Content-Type", map[string]string{"index.html": "text/html; charset=utf-8", "app.js": "text/javascript; charset=utf-8", "insights.js": "text/javascript; charset=utf-8", "app.css": "text/css; charset=utf-8", "": "application/json"}[asset])
			if r.Method == http.MethodHead {
				return
			}
			if asset != "" {
				b, err := dashboardAssets.ReadFile("dashboard/" + asset)
				if err != nil {
					http.NotFound(w, r)
					return
				}
				_, _ = w.Write(b)
				return
			}
			mu.Lock()
			if time.Since(snapshot.Time) >= 5*time.Second {
				snapshot = d.dashboardData()
			}
			current := snapshot
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(current)
		})
	}
}
