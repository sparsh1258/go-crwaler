package crawler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// newTestSite returns an httptest server hosting a small link graph:
//
//	/        -> /a, /b
//	/a       -> /c, /a   (self-link must not loop forever)
//	/b       -> /c
//	/c       -> (leaf)
//	/ext     -> links to an absolute external host
//
// hits counts how many times each path is fetched, so the test can assert
// every page is fetched exactly once despite cross-links.
func newTestSite() (*httptest.Server, *map[string]*int32) {
	counts := map[string]*int32{
		"/": new(int32), "/a": new(int32), "/b": new(int32), "/c": new(int32),
	}
	pages := map[string]string{
		"/":  `<a href="/a">a</a> <a href="/b">b</a>`,
		"/a": `<a href="/c">c</a> <a href="/a">self</a> <a href="https://example.com/out">ext</a>`,
		"/b": `<a href="/c">c</a>`,
		"/c": `leaf`,
	}
	mux := http.NewServeMux()
	for path, html := range pages {
		p, h := path, html
		mux.HandleFunc(p, func(w http.ResponseWriter, r *http.Request) {
			if c := counts[p]; c != nil {
				atomic.AddInt32(c, 1)
			}
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprint(w, h)
		})
	}
	srv := httptest.NewServer(mux)
	return srv, &counts
}

func TestCrawlVisitsEachPageOnce(t *testing.T) {
	srv, counts := newTestSite()
	defer srv.Close()

	c, err := New(Config{
		StartURL:   srv.URL + "/",
		MaxDepth:   5,
		Workers:    4,
		SameDomain: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	results := c.Crawl(context.Background())

	if len(results) != 4 {
		t.Fatalf("expected 4 pages crawled, got %d", len(results))
	}
	for path, n := range *counts {
		if got := atomic.LoadInt32(n); got != 1 {
			t.Errorf("page %s fetched %d times, want exactly 1", path, got)
		}
	}
}

func TestSameDomainBlocksExternal(t *testing.T) {
	srv, _ := newTestSite()
	defer srv.Close()

	c, _ := New(Config{StartURL: srv.URL + "/", MaxDepth: 5, Workers: 4, SameDomain: true})
	for _, r := range c.Crawl(context.Background()) {
		if r.URL == "https://example.com/out" {
			t.Fatalf("crawler followed an external link with SameDomain=true")
		}
	}
}

func TestMaxDepthIsRespected(t *testing.T) {
	srv, _ := newTestSite()
	defer srv.Close()

	// Depth 1 from "/" reaches /a and /b but not /c (which is depth 2).
	c, _ := New(Config{StartURL: srv.URL + "/", MaxDepth: 1, Workers: 4, SameDomain: true})
	for _, r := range c.Crawl(context.Background()) {
		if r.URL == srv.URL+"/c" {
			t.Fatalf("reached /c at MaxDepth=1; depth not enforced")
		}
	}
}

func TestContextCancelStopsCrawl(t *testing.T) {
	srv, _ := newTestSite()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before starting

	c, _ := New(Config{StartURL: srv.URL + "/", MaxDepth: 5, Workers: 4, SameDomain: true})
	done := make(chan []Result, 1)
	go func() { done <- c.Crawl(ctx) }()

	select {
	case <-done:
		// returned promptly, as required
	case <-time.After(2 * time.Second):
		t.Fatal("Crawl did not return promptly after context cancellation")
	}
}
