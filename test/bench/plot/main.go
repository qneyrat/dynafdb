// Command plot turns the JSON results of the campaign (test/bench/*.sh,
// dynafdb-bench run -out) into the Markdown tables and the SVG curve of
// docs/04-bench.md.
//
//	go run ./test/bench/plot -dir $OUT -svg docs/04-bench-scaling.svg > tables.md
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type opStats struct {
	Count  uint64         `json:"count"`
	Errors map[string]int `json:"errors"`
	P50Us  float64        `json:"p50_us"`
	P95Us  float64        `json:"p95_us"`
	P99Us  float64        `json:"p99_us"`
	P999Us float64        `json:"p999_us"`
}

type run struct {
	Workload  string             `json:"workload"`
	Client    string             `json:"client"`
	Clients   int                `json:"clients"`
	Endpoints int                `json:"endpoints"`
	Target    float64            `json:"target_ops_s"`
	HotKeys   int                `json:"hot_keys"`
	Label     string             `json:"label"`
	ClientCPU float64            `json:"client_cpu_s"`
	Server    map[string]float64 `json:"server"`
	Result    struct {
		Throughput float64             `json:"throughput_ops_s"`
		Ops        map[string]*opStats `json:"ops"`
		Errors     map[string]int      `json:"errors"`
		Seconds    float64             `json:"seconds"`
	} `json:"result"`
}

func sum(m map[string]float64, prefix string, sub ...string) float64 {
	t := 0.0
next:
	for k, v := range m {
		if !strings.HasPrefix(k, prefix) {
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

func (r *run) ops() float64 {
	n := 0.0
	for _, s := range r.Result.Ops {
		n += float64(s.Count)
	}
	return n
}

func (r *run) errs() string {
	if len(r.Result.Errors) == 0 {
		return "0"
	}
	var ks []string
	for k, v := range r.Result.Errors {
		ks = append(ks, fmt.Sprintf("%s: %d", k, v))
	}
	sort.Strings(ks)
	return strings.Join(ks, ", ")
}

func ms(us float64) string { return fmt.Sprintf("%.1f", us/1e3) }

func main() {
	dir := flag.String("dir", ".", "directory of the JSON results")
	svg := flag.String("svg", "", "write the scaling curve here")
	flag.Parse()
	files, _ := filepath.Glob(filepath.Join(*dir, "*.json"))
	runs := map[string]*run{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var r run
		if json.Unmarshal(b, &r) != nil || r.Label == "" {
			continue
		}
		runs[r.Label] = &r
	}
	var labels []string
	for l := range runs {
		labels = append(labels, l)
	}
	sort.Slice(labels, func(i, j int) bool { return natLess(labels[i], labels[j]) })

	fmt.Println("| run | ops/s | op | p50 ms | p95 ms | p99 ms | p99.9 ms | errors | server CPU (cores) | conflicts/op | client CPU (cores) |")
	fmt.Println("|---|---:|---|---:|---:|---:|---:|---|---:|---:|---:|")
	for _, l := range labels {
		r := runs[l]
		var names []string
		for k := range r.Result.Ops {
			names = append(names, k)
		}
		sort.Strings(names)
		sec := r.Result.Seconds
		cpu := sum(r.Server, "process_cpu_seconds_total") / sec
		conf := sum(r.Server, "dynafdb_fdb_retry_errors_total", `code="1020"`) / math.Max(r.ops(), 1)
		for i, k := range names {
			s := r.Result.Ops[k]
			first := ""
			tp, scpu, cf, ccpu, e := "", "", "", "", ""
			if i == 0 {
				first = l
				tp = fmt.Sprintf("%.0f", r.Result.Throughput)
				scpu = fmt.Sprintf("%.2f", cpu)
				cf = fmt.Sprintf("%.3f", conf)
				ccpu = fmt.Sprintf("%.2f", r.ClientCPU/sec)
				e = r.errs()
			}
			fmt.Printf("| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", first, tp, k,
				ms(s.P50Us), ms(s.P95Us), ms(s.P99Us), ms(s.P999Us), e, scpu, cf, ccpu)
		}
	}
	if *svg != "" {
		if err := os.WriteFile(*svg, []byte(scalingSVG(runs)), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}

// natLess orders labels with their numbers compared as numbers.
func natLess(a, b string) bool {
	for a != "" && b != "" {
		da, db := lead(a), lead(b)
		if da != "" && db != "" {
			if len(da) != len(db) {
				return len(da) < len(db)
			}
			if da != db {
				return da < db
			}
			a, b = a[len(da):], b[len(db):]
			continue
		}
		if a[0] != b[0] {
			return a[0] < b[0]
		}
		a, b = a[1:], b[1:]
	}
	return len(a) < len(b)
}

func lead(s string) string {
	i := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
	}
	return s[:i]
}

// Categorical slots 1-6 of the reference palette (dataviz skill), light
// surface.
var colors = []string{"#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17"}

// blues is a sequential ramp for the ordinal series (1, 2, 4 api
// processes) of the second panel, so that its colors do not reuse the
// workload identities of the first.
var blues = []string{"#86b6ec", "#3f86d9", "#174f8f"}

type pt struct{ x, y float64 }

// scalingSVG draws two panels: throughput by api processes (128 clients,
// one line per workload) and read p99 by throughput for workload C
// (one line per api count, points = 8 to 512 clients).
func scalingSVG(runs map[string]*run) string {
	wls := []string{"A", "B", "C", "D", "E", "F"}
	pods := []int{1, 2, 4}
	var b strings.Builder
	W, H := 960.0, 400.0
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %.0f %.0f" font-family="system-ui, -apple-system, Segoe UI, sans-serif" font-size="12">`+"\n", W, H)
	b.WriteString(`<rect width="100%" height="100%" fill="#ffffff"/>` + "\n")

	// Panel 1.
	series := map[string][]pt{}
	maxY := 0.0
	for _, w := range wls {
		for _, p := range pods {
			if r := runs[fmt.Sprintf("m1-%s-p%d-c128", w, p)]; r != nil {
				series[w] = append(series[w], pt{float64(p), r.Result.Throughput})
				maxY = math.Max(maxY, r.Result.Throughput)
			}
		}
	}
	x0, y0, pw, ph := 70.0, 50.0, 330.0, 280.0
	maxY = niceCeil(maxY)
	fmt.Fprintf(&b, `<text x="%.0f" y="24" font-size="14" font-weight="600" fill="#191919">Débit par nombre de processus API (128 clients)</text>`+"\n", x0-40)
	axes(&b, x0, y0, pw, ph, maxY, "ops/s", []float64{1, 2, 4}, func(v float64) float64 { return (v - 1) / 3 }, "processus API")
	for i, w := range wls {
		pts := series[w]
		if len(pts) == 0 {
			continue
		}
		line(&b, pts, colors[i], func(p pt) (float64, float64) { return x0 + (p.x-1)/3*pw, y0 + ph - p.y/maxY*ph },
			func(p pt) string { return fmt.Sprintf("%s, %d API: %.0f ops/s", w, int(p.x), p.y) })
		last := pts[len(pts)-1]
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" fill="#191919">%s</text>`+"\n", x0+(last.x-1)/3*pw+8, y0+ph-last.y/maxY*ph+4, w)
	}

	// Panel 2.
	x1 := 560.0
	series2 := map[int][]pt{}
	maxX, maxP := 0.0, 0.0
	for _, p := range pods {
		for _, c := range []int{8, 32, 128, 256, 512} {
			if r := runs[fmt.Sprintf("m1-C-p%d-c%d", p, c)]; r != nil && r.Result.Ops["read"] != nil {
				v := r.Result.Ops["read"].P99Us / 1e3
				series2[p] = append(series2[p], pt{r.Result.Throughput, v})
				maxX, maxP = math.Max(maxX, r.Result.Throughput), math.Max(maxP, v)
			}
		}
	}
	maxX, maxP = niceCeil(maxX), niceCeil(maxP)
	fmt.Fprintf(&b, `<text x="%.0f" y="24" font-size="14" font-weight="600" fill="#191919">C (lecture) : p99 en fonction du débit</text>`+"\n", x1-40)
	var ticks []float64
	for v := 0.0; v <= maxX+1; v += niceStep(maxX) {
		ticks = append(ticks, v)
	}
	axes(&b, x1, y0, pw, ph, maxP, "p99 ms", ticks, func(v float64) float64 { return v / maxX }, "ops/s (8, 32, 128, 256, 512 clients)")
	for i, p := range pods {
		pts := series2[p]
		if len(pts) == 0 {
			continue
		}
		line(&b, pts, blues[i], func(q pt) (float64, float64) { return x1 + q.x/maxX*pw, y0 + ph - q.y/maxP*ph },
			func(q pt) string { return fmt.Sprintf("%d API: %.0f ops/s, p99 %.1f ms", p, q.x, q.y) })
		last := pts[len(pts)-1]
		fmt.Fprintf(&b, `<text x="%.1f" y="%.1f" fill="#191919">%d API</text>`+"\n", x1+last.x/maxX*pw+8, y0+ph-last.y/maxP*ph+4, p)
	}
	fmt.Fprintf(&b, `<text x="%.0f" y="%.0f" fill="#666666">Un conteneur 6 CPU / 8 Go (Mac M2 Pro), FDB 7.4.8 3 processus, redondance single ; client sur l'hôte. Pas une preuve de scalabilité horizontale.</text>`+"\n", x0-40, H-12)
	b.WriteString("</svg>\n")
	return b.String()
}

// niceCeil rounds v up to a multiple of a round step (1, 2 or 5 times a
// power of ten) such that the axis has at most 6 intervals.
func niceCeil(v float64) float64 {
	if v <= 0 {
		return 1
	}
	st := niceStep(v)
	return math.Ceil(v/st) * st
}

func niceStep(v float64) float64 {
	raw := v / 5
	e := math.Pow(10, math.Floor(math.Log10(raw)))
	for _, m := range []float64{1, 2, 5, 10} {
		if m*e >= raw {
			return m * e
		}
	}
	return 10 * e
}

func axes(b *strings.Builder, x0, y0, w, h, maxY float64, ylab string, xt []float64, xf func(float64) float64, xlab string) {
	st := niceStep(maxY)
	n := int(math.Round(maxY / st))
	for i := 0; i <= n; i++ {
		v := st * float64(i)
		y := y0 + h - v/maxY*h
		fmt.Fprintf(b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#e5e5e5" stroke-width="1"/>`+"\n", x0, y, x0+w, y)
		fmt.Fprintf(b, `<text x="%.1f" y="%.1f" text-anchor="end" fill="#666666">%s</text>`+"\n", x0-6, y+4, short(v))
	}
	for _, t := range xt {
		x := x0 + xf(t)*w
		fmt.Fprintf(b, `<text x="%.1f" y="%.1f" text-anchor="middle" fill="#666666">%s</text>`+"\n", x, y0+h+18, short(t))
	}
	fmt.Fprintf(b, `<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#999999" stroke-width="1"/>`+"\n", x0, y0+h, x0+w, y0+h)
	fmt.Fprintf(b, `<text x="%.1f" y="%.1f" text-anchor="middle" fill="#666666">%s</text>`+"\n", x0+w/2, y0+h+36, xlab)
	fmt.Fprintf(b, `<text x="%.1f" y="%.1f" fill="#666666">%s</text>`+"\n", x0-40, y0-10, ylab)
}

func short(v float64) string {
	switch {
	case v >= 1000:
		return fmt.Sprintf("%gk", v/1000)
	case v == math.Trunc(v):
		return fmt.Sprintf("%.0f", v)
	default:
		return fmt.Sprintf("%.1f", v)
	}
}

func line(b *strings.Builder, pts []pt, color string, xy func(pt) (float64, float64), tip func(pt) string) {
	var d strings.Builder
	for i, p := range pts {
		x, y := xy(p)
		if i == 0 {
			fmt.Fprintf(&d, "M%.1f %.1f", x, y)
		} else {
			fmt.Fprintf(&d, " L%.1f %.1f", x, y)
		}
	}
	fmt.Fprintf(b, `<path d="%s" fill="none" stroke="%s" stroke-width="2" stroke-linejoin="round"/>`+"\n", d.String(), color)
	for _, p := range pts {
		x, y := xy(p)
		fmt.Fprintf(b, `<circle cx="%.1f" cy="%.1f" r="4" fill="%s" stroke="#ffffff" stroke-width="2"><title>%s</title></circle>`+"\n", x, y, color, tip(p))
	}
}
