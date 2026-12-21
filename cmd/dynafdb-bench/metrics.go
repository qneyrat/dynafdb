package main

import (
	"bufio"
	"context"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Server-side counters read from the admin listeners (/metrics) before and
// after the measured window: their difference attributes CPU, FDB retries
// (1020 = conflict) and 5xx answers to the run.
var scrapedPrefixes = []string{
	"dynafdb_fdb_retry_errors_total",
	"dynafdb_requests_total",
	"dynafdb_fdb_commit_duration_seconds_count",
	"dynafdb_fdb_commit_duration_seconds_sum",
	"dynafdb_fdb_loop_duration_seconds_count",
	"dynafdb_fdb_loop_duration_seconds_sum",
	"process_cpu_seconds_total",
	"go_gc_duration_seconds_count",
	"go_gc_duration_seconds_sum",
	"go_memstats_heap_inuse_bytes",
	"process_resident_memory_bytes",
}

type sample map[string]float64

func scrape(ctx context.Context, hc *http.Client, urls []string) (sample, error) {
	s := sample{}
	for _, u := range urls {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		resp, err := hc.Do(req)
		if err != nil {
			cancel()
			return nil, err
		}
		sc := bufio.NewScanner(resp.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			line := sc.Text()
			if line == "" || line[0] == '#' {
				continue
			}
			ok := false
			for _, p := range scrapedPrefixes {
				if strings.HasPrefix(line, p) {
					ok = true
					break
				}
			}
			if !ok {
				continue
			}
			i := strings.LastIndexByte(line, ' ')
			if i < 0 {
				continue
			}
			v, err := strconv.ParseFloat(line[i+1:], 64)
			if err != nil {
				continue
			}
			s[line[:i]] += v // summed over the endpoints
		}
		resp.Body.Close()
		cancel()
	}
	return s, nil
}

// delta returns after-before for the counters, after for the gauges, with
// zero entries removed.
func delta(before, after sample) map[string]float64 {
	d := map[string]float64{}
	for k, v := range after {
		if strings.HasPrefix(k, "go_memstats_heap_inuse_bytes") || strings.HasPrefix(k, "process_resident_memory_bytes") {
			d[k] = v
			continue
		}
		if x := v - before[k]; x != 0 {
			d[k] = x
		}
	}
	return d
}

func sortedKeys(m map[string]float64) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

// sumPrefix adds the series of m whose name starts with p and whose labels
// contain every one of sub.
func sumPrefix(m map[string]float64, p string, sub ...string) float64 {
	var t float64
next:
	for k, v := range m {
		if !strings.HasPrefix(k, p) {
			continue
		}
		for _, s := range sub {
			if !strings.Contains(k, s) {
				continue next
			}
		}
		t += v
	}
	return t
}
