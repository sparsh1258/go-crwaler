package crawler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// waitForGoroutines polls until the live goroutine count settles at or below
// base+tol, or fails after timeout. Polling (rather than a single fixed sleep)
// keeps the leak check robust across environments — CI under -race tears down
// keep-alive connections on different timing than a local run.
func waitForGoroutines(t *testing.T, base, tol int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last int
	for time.Now().Before(deadline) {
		runtime.GC()
		last = runtime.NumGoroutine()
		if last <= base+tol {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("possible goroutine leak: baseline=%d still=%d after %s", base, last, timeout)
}

// newDenseSite builds a synthetic site of n pages where EVERY page links to
// EVERY other page. That means the crawler discovers each URL ~n times, so it
// is a worst case for duplicate-enqueue pressure: with n=300 the frontier sees
// ~90,000 link discoveries that must all collapse to 300 unique fetches.
func newDenseSite(n int) *httptest.Server {
	// Pre-render one body that links to every page; identical for all pages.
	body := ""
	for i := 0; i < n; i++ {
		body += fmt.Sprintf(`<a href="/p%d">p%d</a>`, i, i)
	}
	var fetches int64
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&fetches, 1)
		w.Header().Set("Content-Type", "text/html")
		fmt.Fprint(w, body)
	})
	return httptest.NewServer(mux)
}

// TestStressDenseGraph hammers the crawler with a fully-connected graph and
// asserts (a) every page is fetched exactly once despite ~n^2 discoveries and
// (b) no goroutines are leaked once Crawl returns.
func TestStressDenseGraph(t *testing.T) {
	const n = 300
	srv := newDenseSite(n)
	defer srv.Close()

	base := runtime.NumGoroutine()

	c, err := New(Config{
		StartURL:   srv.URL + "/p0",
		MaxDepth:   50, // deep enough that depth never limits this dense graph
		Workers:    32,
		SameDomain: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Sample peak goroutine count while the crawl runs, to expose how the
	// frontier scales with link-discovery pressure.
	var peak int64
	stopSampler := make(chan struct{})
	go func() {
		for {
			select {
			case <-stopSampler:
				return
			default:
				if g := int64(runtime.NumGoroutine()); g > atomic.LoadInt64(&peak) {
					atomic.StoreInt64(&peak, g)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}()

	start := time.Now()
	results := c.Crawl(context.Background())
	elapsed := time.Since(start)
	close(stopSampler)
	t.Logf("PEAK goroutines during dense n=%d crawl: %d", n, atomic.LoadInt64(&peak))

	// Every page that exists (/p0../p{n-1}) must appear exactly once.
	seen := make(map[string]int)
	for _, r := range results {
		seen[r.URL]++
	}
	for i := 0; i < n; i++ {
		u := fmt.Sprintf("%s/p%d", srv.URL, i)
		if seen[u] != 1 {
			t.Fatalf("page %s fetched %d times, want exactly 1", u, seen[u])
		}
	}
	if len(results) != n {
		t.Fatalf("got %d results, want %d", len(results), n)
	}

	// Goroutine-leak check: close idle keep-alive connections (those carry
	// background read/write goroutines that are not a crawler leak), give
	// stragglers a moment, then compare to baseline.
	c.client.CloseIdleConnections()
	srv.CloseClientConnections()
	t.Logf("dense n=%d crawled in %s; goroutines baseline=%d", n, elapsed.Round(time.Millisecond), base)
	waitForGoroutines(t, base, 5, 2*time.Second)
}

// TestStressCancelMidFlight starts a large crawl and cancels almost immediately,
// asserting Crawl unwinds promptly and leaks no goroutines.
func TestStressCancelMidFlight(t *testing.T) {
	srv := newDenseSite(500)
	defer srv.Close()

	base := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()

	c, _ := New(Config{StartURL: srv.URL + "/p0", MaxDepth: 50, Workers: 64, SameDomain: true})

	done := make(chan int, 1)
	go func() { done <- len(c.Crawl(ctx)) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Crawl did not unwind promptly after cancellation")
	}

	// Drop keep-alive connections (their background goroutines are net/http's,
	// not the crawler's) before checking for a true leak.
	c.client.CloseIdleConnections()
	srv.CloseClientConnections()
	waitForGoroutines(t, base, 5, 2*time.Second)
}
