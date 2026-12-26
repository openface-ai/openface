package seeder

import (
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"strings"
)

// Omit unsupported counters. Cgroup values can include sibling workloads.
func dashboardSystem() map[string]float64 {
	m := map[string]float64{}
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/sched/goroutines:goroutines"}}
	metrics.Read(s)
	for i, key := range []string{"heap", "goroutines"} {
		if s[i].Value.Kind() == metrics.KindUint64 {
			m[key] = float64(s[i].Value.Uint64())
		}
	}
	if runtime.GOOS != "linux" {
		return m
	}
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if v := strings.Fields(line); len(v) == 3 && v[0] == "VmRSS:" {
				if n, e := strconv.ParseFloat(v[1], 64); e == nil {
					m["rss"] = n * 1024
				}
			}
		}
	}
	for _, name := range []string{"cpu.stat", "io.stat"} {
		b, err := os.ReadFile("/sys/fs/cgroup/" + name)
		if err != nil {
			continue
		}
		addDashboardCounters(m, string(b))
	}
	return m
}

func addDashboardCounters(m map[string]float64, rawCounters string) {
	for _, line := range strings.Split(rawCounters, "\n") {
		v := strings.Fields(line)
		if len(v) < 2 {
			continue
		}
		if v[0] == "usage_usec" {
			if n, e := strconv.ParseFloat(v[1], 64); e == nil {
				m["cpu_usec"] = n
			}
			continue
		}
		for _, field := range v[1:] {
			key, raw, ok := strings.Cut(field, "=")
			if ok && (key == "rios" || key == "wios" || key == "rbytes" || key == "wbytes") {
				if n, e := strconv.ParseUint(raw, 10, 64); e == nil {
					m[key] += float64(n)
				}
			}
		}
	}
}
