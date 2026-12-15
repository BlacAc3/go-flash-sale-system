// lbtest fires concurrent reservation requests at the inventory load balancer
// and reports how many requests each replica served (via the X-Served-By
// response header) and how fast each replica was.
//
// Once concurrency limits shed load, "req/s" counts fast rejections too, so it
// also reports goodput (2xx responses per second) and latency over 2xx only:
// the numbers that say how well real work is being served.
//
// It talks to Traefik directly (http://traefik:80), so it must run inside the
// Docker network, and it sets X-User-ID itself, standing in for the gateway.
// That bypasses the gateway's rate limiter, which would otherwise throttle a
// single-IP load test to a few requests per second.
//
// Run it with scripts/lb-test.sh.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"text/tabwriter"
	"time"
)

type result struct {
	replica string
	status  int
	latency time.Duration
	err     error
}

func main() {
	url := flag.String("url", "http://traefik:80/api/v1/tickets/reserve", "target URL")
	total := flag.Int("n", 600, "total requests")
	concurrency := flag.Int("c", 30, "concurrent workers")
	eventID := flag.String("event", "evt-1", "event_id to reserve against")
	flag.Parse()

	// Keep one idle connection per worker. Go's default is only 2 per host, so
	// with 30 workers 28 connections would be closed after every request; each
	// closed connection holds a local port in TIME_WAIT for ~60s, and a long
	// test runs out of ports ("connect: cannot assign requested address").
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = *concurrency
	client := &http.Client{Timeout: 10 * time.Second, Transport: transport}
	body := []byte(fmt.Sprintf(`{"event_id":%q,"ticket_count":1,"amount_cents":5000}`, *eventID))
	runID := time.Now().UnixNano()

	// Worker pool: a fixed number of goroutines pull request numbers from a
	// channel, so at most `concurrency` requests are in flight at once.
	jobs := make(chan int)
	results := make(chan result, *total)
	var wg sync.WaitGroup

	for w := 0; w < *concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				req, _ := http.NewRequest(http.MethodPost, *url, bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				// Unique user per request, so the "one reservation per user"
				// rule in Redis never rejects us with 409.
				req.Header.Set("X-User-ID", fmt.Sprintf("lbtest-%d-%d", runID, i))

				start := time.Now()
				resp, err := client.Do(req)
				r := result{latency: time.Since(start), err: err}
				if err == nil {
					r.status = resp.StatusCode
					r.replica = resp.Header.Get("X-Served-By")
					// Drain the body before closing. Go only returns a
					// connection to the keep-alive pool if the body was read
					// to EOF; otherwise it closes the TCP connection.
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				results <- r
			}
		}()
	}

	start := time.Now()
	fmt.Printf("load started at %s\n", start.Format("15:04:05"))
	for i := 0; i < *total; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(results)
	elapsed := time.Since(start)

	type stats struct {
		count     int
		latencies []time.Duration
		ok        []time.Duration // 2xx only
	}
	perReplica := map[string]*stats{}
	statuses := map[int]int{}
	errors := 0
	errorKinds := map[string]int{}
	var allOK []time.Duration

	for r := range results {
		if r.err != nil {
			errors++
			errorKinds[r.err.Error()]++
			continue
		}
		statuses[r.status]++
		if r.replica == "" {
			// Traefik's in-flight ceiling answers 429 itself, before any
			// replica sees the request, so there's no X-Served-By header.
			r.replica = "(traefik)"
		}
		s, ok := perReplica[r.replica]
		if !ok {
			s = &stats{}
			perReplica[r.replica] = s
		}
		s.count++
		s.latencies = append(s.latencies, r.latency)
		if r.status >= 200 && r.status < 300 {
			s.ok = append(s.ok, r.latency)
			allOK = append(allOK, r.latency)
		}
	}

	fmt.Printf("\n%d requests, %d concurrent, %.1fs, %.0f req/s\n",
		*total, *concurrency, elapsed.Seconds(), float64(*total)/elapsed.Seconds())
	fmt.Printf("goodput: %d ok (2xx), %.0f ok/s, p95 of ok %v, rejected/failed %d\n\n",
		len(allOK), float64(len(allOK))/elapsed.Seconds(),
		p95(allOK).Round(time.Millisecond), *total-len(allOK))

	names := make([]string, 0, len(perReplica))
	for name := range perReplica {
		names = append(names, name)
	}
	sort.Slice(names, func(a, b int) bool { return perReplica[names[a]].count > perReplica[names[b]].count })

	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "REPLICA\tREQUESTS\tSHARE\tAVG LATENCY\tP95 LATENCY\tOK\tP95 OK\t")
	for _, name := range names {
		s := perReplica[name]
		fmt.Fprintf(tw, "%s\t%d\t%.1f%%\t%v\t%v\t%d\t%v\t%s\n",
			name, s.count, 100*float64(s.count)/float64(*total),
			avg(s.latencies).Round(time.Millisecond), p95(s.latencies).Round(time.Millisecond),
			len(s.ok), p95(s.ok).Round(time.Millisecond),
			bar(s.count, *total))
	}
	tw.Flush()

	fmt.Printf("\nstatus codes: %v", statuses)
	if errors > 0 {
		fmt.Printf("  transport errors: %d", errors)
	}
	fmt.Println()
	shown := 0
	for msg, n := range errorKinds {
		if shown == 3 {
			break
		}
		fmt.Printf("  %5d x %s\n", n, msg)
		shown++
	}
}

func avg(ds []time.Duration) time.Duration {
	var sum time.Duration
	for _, d := range ds {
		sum += d
	}
	return sum / time.Duration(len(ds))
}

func p95(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
	return sorted[(len(sorted)*95)/100]
}

func bar(n, total int) string {
	width := n * 40 / total
	out := make([]byte, width)
	for i := range out {
		out[i] = '#'
	}
	return string(out)
}
