// Command loadgen drives an HTTP endpoint of ttl-kv-service with concurrent
// closed-loop clients and prints throughput and latency percentiles.
// It follows leader redirects, so any node can be the target.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type result struct {
	Label       string  `json:"label"`
	Op          string  `json:"op"`
	Concurrency int     `json:"concurrency"`
	Seconds     float64 `json:"seconds"`
	OK          int     `json:"ok"`
	Errors      int     `json:"errors"`
	OpsPerSec   float64 `json:"ops_per_sec"`
	P50ms       float64 `json:"p50_ms"`
	P99ms       float64 `json:"p99_ms"`
	MaxMs       float64 `json:"max_ms"`
}

func main() {
	targets := flag.String("targets", "http://127.0.0.1:8080", "comma-separated base URLs; requests are spread across them")
	op := flag.String("op", "put", "put | get (reads keys written by a preceding put run, linearizable unless -stale)")
	conc := flag.Int("c", 16, "concurrent clients")
	dur := flag.Duration("d", 10*time.Second, "measurement duration")
	warm := flag.Duration("warmup", 2*time.Second, "warmup before measuring (results discarded)")
	keys := flag.Int("keys", 1000, "key space size")
	size := flag.Int("size", 128, "value size in bytes")
	stale := flag.Bool("stale", false, "for -op get: allow possibly-stale local reads")
	discover := flag.Bool("discover", false, "probe the first target with a write and send all traffic to the node it ends up on (the leader), avoiding redirect hops")
	label := flag.String("label", "", "label echoed in the output")
	asJSON := flag.Bool("json", false, "print one JSON object instead of text")
	flag.Parse()

	urls := strings.Split(*targets, ",")
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *conc * 2, MaxIdleConns: *conc * 2 * len(urls)},
	}
	if *discover {
		urls = []string{leaderOf(client, urls[0])}
	}
	val := bytes.Repeat([]byte("x"), *size)

	var measuring atomic.Bool
	var stop atomic.Bool
	lat := make([][]time.Duration, *conc)
	errs := make([]int, *conc)
	var wg sync.WaitGroup
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; !stop.Load(); i += *conc {
				base := urls[i%len(urls)]
				key := fmt.Sprintf("%s/v1/keys/k%d", base, i%*keys)
				var req *http.Request
				switch *op {
				case "put":
					req, _ = http.NewRequest(http.MethodPut, key, bytes.NewReader(val))
				case "get":
					if *stale {
						key += "?stale=true"
					}
					req, _ = http.NewRequest(http.MethodGet, key, nil)
				default:
					fmt.Fprintln(os.Stderr, "unknown -op", *op)
					os.Exit(2)
				}
				start := time.Now()
				resp, err := client.Do(req)
				d := time.Since(start)
				good := err == nil
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					good = resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK
				}
				if !measuring.Load() {
					continue
				}
				if good {
					lat[w] = append(lat[w], d)
				} else {
					errs[w]++
				}
			}
		}(w)
	}
	time.Sleep(*warm)
	t0 := time.Now()
	measuring.Store(true)
	time.Sleep(*dur)
	measuring.Store(false)
	elapsed := time.Since(t0)
	stop.Store(true)
	wg.Wait()

	var all []time.Duration
	nerr := 0
	for w := range lat {
		all = append(all, lat[w]...)
		nerr += errs[w]
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	r := result{Label: *label, Op: *op, Concurrency: *conc, Seconds: elapsed.Seconds(), OK: len(all), Errors: nerr}
	if len(all) > 0 {
		r.OpsPerSec = float64(len(all)) / elapsed.Seconds()
		r.P50ms = ms(all[len(all)*50/100])
		r.P99ms = ms(all[min(len(all)-1, len(all)*99/100)])
		r.MaxMs = ms(all[len(all)-1])
	}
	if *asJSON {
		_ = json.NewEncoder(os.Stdout).Encode(r)
		return
	}
	fmt.Printf("%s op=%s c=%d: %d ok, %d errors, %.0f ops/s, p50=%.2fms p99=%.2fms max=%.2fms\n",
		r.Label, r.Op, r.Concurrency, r.OK, r.Errors, r.OpsPerSec, r.P50ms, r.P99ms, r.MaxMs)
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// leaderOf sends a write to base, follows redirects, and returns the base URL
// of the node that finally accepted it. It retries while the cluster is
// still electing.
func leaderOf(c *http.Client, base string) string {
	for i := 0; i < 60; i++ {
		req, _ := http.NewRequest(http.MethodPut, base+"/v1/keys/_probe", strings.NewReader("p"))
		if resp, err := c.Do(req); err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				return resp.Request.URL.Scheme + "://" + resp.Request.URL.Host
			}
		}
		time.Sleep(time.Second)
	}
	fmt.Fprintln(os.Stderr, "no node accepted a write within 60s")
	os.Exit(1)
	return ""
}
