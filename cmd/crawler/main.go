// Command crawler is the CLI entry point for the concurrent web crawler.
//
// Example:
//
//	go run ./cmd/crawler -url https://go.dev -depth 2 -workers 16 -rps 20 -same-domain
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"time"

	"github.com/sparsh1258/go-crawler/internal/crawler"
)

func main() {
	cfg := crawler.Config{}
	flag.StringVar(&cfg.StartURL, "url", "", "seed URL to crawl (required)")
	flag.IntVar(&cfg.MaxDepth, "depth", 2, "max link-hops to follow from the seed")
	flag.IntVar(&cfg.Workers, "workers", 16, "number of concurrent worker goroutines")
	flag.BoolVar(&cfg.SameDomain, "same-domain", true, "only follow links on the seed's host")
	flag.Float64Var(&cfg.RPS, "rps", 0, "global request rate cap (requests/sec; 0 = unlimited)")
	flag.DurationVar(&cfg.Timeout, "timeout", 10*time.Second, "per-request timeout")
	flag.Parse()

	if cfg.StartURL == "" {
		fmt.Fprintln(os.Stderr, "error: -url is required")
		flag.Usage()
		os.Exit(2)
	}

	c, err := crawler.New(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}

	// Ctrl-C cancels the crawl gracefully and still prints a summary.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	start := time.Now()
	results := c.Crawl(ctx)
	elapsed := time.Since(start)

	sort.Slice(results, func(i, j int) bool {
		if results[i].Depth != results[j].Depth {
			return results[i].Depth < results[j].Depth
		}
		return results[i].URL < results[j].URL
	})

	var ok, failed int
	for _, r := range results {
		if r.Err != nil {
			failed++
			fmt.Printf("[d%d] ERR   %s  (%v)\n", r.Depth, r.URL, r.Err)
			continue
		}
		ok++
		fmt.Printf("[d%d] %-4d %s  (%d links)\n", r.Depth, r.Status, r.URL, len(r.Links))
	}

	fmt.Printf("\n%d pages crawled (%d ok, %d failed) in %s using %d workers\n",
		len(results), ok, failed, elapsed.Round(time.Millisecond), cfg.Workers)
}
