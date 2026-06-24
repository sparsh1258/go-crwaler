// Package crawler implements a bounded-concurrency web crawler built on
// goroutines, channels, and a worker pool. It demonstrates the core Go
// concurrency primitives: a fixed pool of worker goroutines draining a shared
// channel, a mutex-guarded visited set for deduplication, a WaitGroup-based
// in-flight counter that knows when the frontier is exhausted, a token-bucket
// rate limiter, and context-based graceful cancellation.
package crawler

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Config controls a crawl. The zero value is not useful; use New.
type Config struct {
	StartURL   string        // seed URL
	MaxDepth   int           // how many link-hops to follow from the seed (0 = seed only)
	Workers    int           // number of concurrent worker goroutines
	SameDomain bool          // if true, only follow links on the seed's host
	RPS        float64       // global request rate cap (requests/sec); <=0 means unlimited
	UserAgent  string        // User-Agent header to send
	Timeout    time.Duration // per-request timeout
}

// Result is the outcome of fetching a single URL.
type Result struct {
	URL    string
	Depth  int
	Status int
	Links  []string
	Err    error
}

// Crawler coordinates the worker pool and shared state.
type Crawler struct {
	cfg     Config
	client  *http.Client
	limiter *rateLimiter
	host    string

	mu      sync.Mutex      // guards visited
	visited map[string]bool // dedup set, keyed by normalized URL

	inFlight sync.WaitGroup // counts queued-but-not-yet-processed tasks
	queue    chan task
	results  chan Result
}

type task struct {
	url   string
	depth int
}

// New validates cfg and returns a ready-to-run Crawler.
func New(cfg Config) (*Crawler, error) {
	u, err := url.Parse(cfg.StartURL)
	if err != nil {
		return nil, err
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 8
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = "go-crawler/1.0 (+https://github.com/sparsh1258/go-crawler)"
	}
	return &Crawler{
		cfg:     cfg,
		client:  &http.Client{Timeout: cfg.Timeout},
		limiter: newRateLimiter(cfg.RPS),
		host:    u.Host,
		visited: make(map[string]bool),
	}, nil
}

// Crawl runs the crawl until the frontier is exhausted or ctx is cancelled,
// and returns every Result collected. It is safe to call once per Crawler.
func (c *Crawler) Crawl(ctx context.Context) []Result {
	c.queue = make(chan task, c.cfg.Workers*4)
	c.results = make(chan Result, 256)

	// Start the fixed worker pool.
	var workers sync.WaitGroup
	for i := 0; i < c.cfg.Workers; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for t := range c.queue {
				c.process(ctx, t)
				c.inFlight.Done()
			}
		}()
	}

	// Seed the frontier.
	c.enqueue(task{url: c.cfg.StartURL, depth: 0})

	// Once no tasks are in flight, the frontier is exhausted: close the queue
	// so workers exit, then close results once they have all returned.
	go func() {
		c.inFlight.Wait()
		close(c.queue)
	}()
	go func() {
		workers.Wait()
		close(c.results)
	}()

	var out []Result
	for r := range c.results {
		out = append(out, r)
	}
	return out
}

// enqueue registers one task, but only the first time a URL is seen. Dedup
// happens HERE, before the frontier grows, so a densely-linked site collapses
// to one task per unique URL instead of one per discovered link — without it,
// an n-page fully-connected site would spawn O(n^2) blocked goroutines.
//
// The send runs in its own goroutine so a worker discovering many links never
// blocks on a full queue (which would deadlock against the very workers meant
// to drain it).
func (c *Crawler) enqueue(t task) {
	if !c.markVisited(t.url) {
		return // already queued or visited
	}
	c.inFlight.Add(1)
	go func() { c.queue <- t }()
}

// process handles a single task: rate-limit, fetch, then fan out new links.
// Deduplication already happened in enqueue, so every task here is unique work.
func (c *Crawler) process(ctx context.Context, t task) {
	if ctx.Err() != nil {
		return // cancelled: drain the task quickly without doing work
	}
	if err := c.limiter.wait(ctx); err != nil {
		return
	}

	res := c.fetch(ctx, t)
	select {
	case c.results <- res:
	case <-ctx.Done():
		return
	}

	if res.Err != nil || t.depth >= c.cfg.MaxDepth {
		return
	}
	for _, link := range res.Links {
		if c.shouldFollow(link) {
			c.enqueue(task{url: link, depth: t.depth + 1})
		}
	}
}

// fetch performs the HTTP GET and extracts absolute links from the response.
func (c *Crawler) fetch(ctx context.Context, t task) Result {
	r := Result{URL: t.url, Depth: t.depth}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.url, nil)
	if err != nil {
		r.Err = err
		return r
	}
	req.Header.Set("User-Agent", c.cfg.UserAgent)

	resp, err := c.client.Do(req)
	if err != nil {
		r.Err = err
		return r
	}
	defer resp.Body.Close()
	r.Status = resp.StatusCode

	if ct := resp.Header.Get("Content-Type"); ct != "" && !strings.Contains(ct, "text/html") {
		return r // only parse HTML for links
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20)) // cap at 4 MiB
	if err != nil {
		r.Err = err
		return r
	}
	base, err := url.Parse(t.url)
	if err == nil {
		r.Links = extractLinks(base, string(body))
	}
	return r
}

// markVisited records url and reports whether this caller is the first to see
// it (true) versus a duplicate (false).
func (c *Crawler) markVisited(rawURL string) bool {
	key := normalize(rawURL)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.visited[key] {
		return false
	}
	c.visited[key] = true
	return true
}

// shouldFollow decides whether a discovered link is in scope.
func (c *Crawler) shouldFollow(rawURL string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	if c.cfg.SameDomain && u.Host != c.host {
		return false
	}
	return true
}

// normalize canonicalizes a URL so equivalent links dedup to one entry:
// it drops the fragment, lowercases scheme and host, removes the default
// port, and treats an empty path as "/". This collapses "https://x.com",
// "https://X.com:443/" and "https://x.com/#top" into a single key. Distinct
// trailing slashes on non-root paths are deliberately preserved, since they
// can legitimately address different resources.
func normalize(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	u.Fragment = ""
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	if (u.Scheme == "http" && strings.HasSuffix(u.Host, ":80")) ||
		(u.Scheme == "https" && strings.HasSuffix(u.Host, ":443")) {
		u.Host = u.Host[:strings.LastIndex(u.Host, ":")]
	}
	if u.Path == "" {
		u.Path = "/"
	}
	return u.String()
}
