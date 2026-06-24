# 🕸️ Concurrent Web Crawler

> A bounded-concurrency web crawler written in **pure Go** — a fixed pool of
> worker goroutines, a shared channel frontier, and a `WaitGroup`-based
> termination protocol that shuts down cleanly without deadlocking.

[![CI](https://github.com/sparsh1258/go-crawler/actions/workflows/ci.yml/badge.svg)](https://github.com/sparsh1258/go-crawler/actions/workflows/ci.yml)
[![Go 1.22+](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/dl/)
[![Dependencies](https://img.shields.io/badge/dependencies-0-success)](go.mod)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Why this project exists

Fetching pages in parallel is the easy part. The genuinely hard part of a
concurrent crawler is **knowing when it's finished** — because every worker is
*both* a consumer of URLs *and* a producer of new ones. Close the work queue
too early and you drop pages; never close it and the program hangs forever.

This crawler solves that termination problem precisely, and does it with nothing
but the Go standard library. It's a compact, readable demonstration of the
concurrency primitives that show up in real distributed systems: worker pools,
channel fan-out/fan-in, mutex-protected shared state, rate limiting, and
context-driven cancellation.

---

## Highlights

- 🧵 **Fixed worker pool** — `-workers` goroutines drain one shared channel; no goroutine-per-URL explosion.
- 🛑 **Deadlock-free termination** — a `WaitGroup` in-flight counter closes the frontier *exactly* when the last reachable page is done.
- 🔒 **Safe shared state** — the visited set is a `map` guarded by a `sync.Mutex`, so cycles and cross-links are de-duplicated correctly under load.
- 🚦 **Politeness** — a global token-bucket rate limiter caps requests/second across all workers.
- ✋ **Graceful cancellation** — `context.Context` wired to `Ctrl-C`; the crawl stops promptly and still prints a summary.
- 🎯 **Scoped** — same-domain filter and max-depth bound keep the crawl focused.
- 📦 **Zero dependencies** — standard library only. `go build` just works.
- ✅ **Tested** — table of `httptest`-driven tests covering dedup, scope, depth, and cancellation.

---

## Architecture

```
                         ┌──────────────────────────────────────┐
        seed URL ───────▶│            frontier (chan task)        │
                         └──────────────────────────────────────┘
                              ▲                       │  fan-out
              enqueue child   │                       ▼
              links (depth+1) │        ┌───────────────────────────┐
                         ┌────┴────┐   │  worker pool (N goroutines)│
                         │  found  │   │                            │
                         │  links  │◀──┤  for t := range frontier { │
                         └─────────┘   │     dedup  (mutex)         │
                                       │     rate-limit (bucket)    │
                                       │     fetch + parse links    │
                                       │     emit Result            │
                                       │  }                         │
                                       └─────────────┬──────────────┘
                                                     │ fan-in
                                                     ▼
                                       ┌───────────────────────────┐
                                       │     results (chan Result)  │──▶ printed summary
                                       └───────────────────────────┘

   termination:  inFlight.Add(1) on every enqueue · inFlight.Done() after each task
                 closer goroutine: inFlight.Wait() → close(frontier) → workers drain → close(results)
```

### The termination protocol (the interesting bit)

```go
enqueue(url):   inFlight.Add(1); go func(){ frontier <- url }()
worker:         for url := range frontier { process(url); inFlight.Done() }
closer:         inFlight.Wait(); close(frontier)   // frontier is now provably empty
```

Each task is counted **before** it enters the queue and marked done **only
after** it is fully processed — *including* fanning out its child links. So the
in-flight counter can only reach zero once every reachable page has been
handled. At that instant the closer goroutine closes the frontier, the
`for range` loops in the workers terminate, and a second goroutine closes the
results channel. No sentinels, no polling, no `time.Sleep` guesswork.

The enqueue send runs in its own goroutine on purpose: a worker that discovers
100 links must never block trying to push them into a full queue that only the
worker pool can drain — that would be a classic self-deadlock.

---

## Concurrency design at a glance

| Concern              | Mechanism                                                      |
| -------------------- | ------------------------------------------------------------- |
| Parallel fetching    | Fixed pool of `-workers` goroutines                           |
| Work distribution    | Buffered `chan task` frontier (fan-out)                       |
| Result collection    | Buffered `chan Result` (fan-in)                               |
| Deduplication        | `map[string]bool` guarded by `sync.Mutex`                     |
| Termination          | `sync.WaitGroup` in-flight counter + closer goroutine         |
| Politeness           | Global token-bucket rate limiter (`-rps`)                     |
| Cancellation         | `context.Context` via `signal.NotifyContext` (`Ctrl-C`)       |
| Scope control        | Same-domain filter + max-depth bound                          |

---

## Quick start

```bash
git clone https://github.com/sparsh1258/go-crawler.git
cd go-crawler

go build ./...        # builds with zero external downloads
go test  ./...        # runs the test suite

# Crawl go.dev, 2 hops deep, 16 workers, capped at 20 req/s, same host only:
go run ./cmd/crawler -url https://go.dev -depth 2 -workers 16 -rps 20 -same-domain
```

### Example run

```text
$ go run ./cmd/crawler -url https://example.com -depth 1 -workers 8
[d0] 200  https://example.com  (1 links)

1 pages crawled (1 ok, 0 failed) in 285ms using 8 workers
```

(`example.com`'s only link points off-domain, so with `-same-domain` it is
correctly *not* followed.) Point it at a richer site to watch the pool spread
out across depths:

```text
$ go run ./cmd/crawler -url https://go.dev -depth 1 -workers 16 -rps 20 -same-domain
[d0] 200  https://go.dev            (99 links)
[d1] 200  https://go.dev/blog       (66 links)
[d1] 200  https://go.dev/dl         (8313 links)
[d1] 200  https://go.dev/doc        (142 links)
...
46 pages crawled (46 ok, 0 failed) in 5.88s using 16 workers
```

### Flags

| Flag            | Default | Description                                        |
| --------------- | ------- | -------------------------------------------------- |
| `-url`          | —       | Seed URL to crawl (**required**)                   |
| `-depth`        | `2`     | Max link-hops to follow from the seed              |
| `-workers`      | `16`    | Number of concurrent worker goroutines             |
| `-same-domain`  | `true`  | Only follow links on the seed's host               |
| `-rps`          | `0`     | Global request rate cap (req/s; `0` = unlimited)   |
| `-timeout`      | `10s`   | Per-request HTTP timeout                           |

Press **`Ctrl-C`** at any time for a clean shutdown with a partial summary.

---

## Testing

```bash
go test ./...              # standard run
go test ./... -race        # under the race detector (needs a 64-bit C toolchain)
```

The suite stands up an in-process `httptest` server hosting a small link graph
— with self-links and cross-links — and asserts the properties that matter for
a concurrent crawler:

| Test                              | Property verified                                   |
| --------------------------------- | --------------------------------------------------- |
| `TestCrawlVisitsEachPageOnce`     | Every page fetched **exactly once** despite cycles  |
| `TestSameDomainBlocksExternal`    | External hosts are not followed when scoped         |
| `TestMaxDepthIsRespected`         | Depth bound is enforced                             |
| `TestContextCancelStopsCrawl`     | A cancelled context returns **promptly**            |

> The dedup test counts fetches per path with `atomic` counters, so it would
> fail loudly if the mutex were missing — the synchronization is verified, not
> assumed.

---

## Project layout

```
go-crawler/
├── cmd/crawler/main.go            # CLI: flags, signal handling, summary output
├── internal/crawler/
│   ├── crawler.go                 # worker pool · frontier · termination protocol
│   ├── parse.go                   # link extraction + relative-URL resolution
│   ├── ratelimit.go               # token-bucket limiter
│   └── crawler_test.go            # httptest-based concurrency tests
├── .github/workflows/ci.yml       # vet · build · race tests on every push
├── Makefile                       # build / test / race / vet / run
└── go.mod                         # no dependencies
```

---

## Design decisions & trade-offs

- **Standard library only.** Link extraction uses a focused regex rather than
  `golang.org/x/net/html`. For a hyperlink crawler the regex is robust and
  keeps the project dependency-free and instantly buildable; swapping in a full
  HTML tokenizer is a clean, localized change in `parse.go` if stricter parsing
  is ever needed.
- **Global rate limiter, not per-host.** A single token bucket is simple and
  sufficient for single-domain crawls. Per-host buckets would be the natural
  extension for polite multi-domain crawling.
- **In-memory visited set.** Fine for the depth/breadth this tool targets. A
  disk-backed or Bloom-filter set would be the move for web-scale frontiers.
- **`internal/` package.** The crawler is a library first; the CLI is just one
  consumer of it, so it could be embedded in a larger service unchanged.

## Possible extensions

- Per-host rate limiting and `robots.txt` compliance
- Persisting results (JSON / sitemap output)
- Pluggable link extractors (HTML tokenizer, sitemap, JSON-LD)
- Distributed frontier (Redis/queue) for horizontal scale

---

## License

[MIT](LICENSE) © 2026 Sparsh Gupta
