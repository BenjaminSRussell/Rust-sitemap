# Rust Sitemap Crawler

Concurrent web crawler in Rust. Up to 512 concurrent workers with adaptive concurrency control, sharded frontier, persistent state with WAL, distributed crawling with Redis.

Available as both a standalone CLI tool and a Python package.

## Install

### Python Package (Recommended)

```bash
pip install rustmapper
```

### From Source (Rust)

```bash
cargo build --release
```

## Usage

### Python Package

`pip install rustmapper` installs the **Python library**. The command-line tool is the Rust binary `rust_sitemap`. Install it with `cargo install --git https://github.com/BenjaminSRussell/Rust-sitemap`, or build it with `cargo build --release`. The examples below call it `rustmapper`: run `alias rustmapper=rust_sitemap` first, or substitute the binary name.

```bash
# Basic crawl
rustmapper crawl --start-url example.com

# With options
rustmapper crawl --start-url example.com --workers 128 --timeout 10

# Resume
rustmapper resume --data-dir ./data

# Export sitemap
rustmapper export-sitemap --data-dir ./data --output sitemap.xml

# Classify tech stacks from crawl JSONL
rustmapper classify --data-dir ./data --out tech_report.json
rustmapper classify --input ./fixtures/sample.jsonl --out tech_report.json --shopify-only
```

### Python API

```python
from rustmapper import Crawler

crawler = Crawler(start_url="https://example.com", data_dir="./data", workers=256, timeout=20)

# Stream results as the crawler writes data/sitemap.jsonl (memory stays flat)
for r in crawler.crawl_stream():
    print(r.url, r.status_code, r.title)

# ...or collect them: crawler.crawl() -> List[CrawlResult]
crawler.export_sitemap(output="sitemap.xml", include_lastmod=True)
```

The wrapper runs the `rust_sitemap` binary. It looks in `binary=`, then `$RUSTMAPPER_BIN`, then `PATH`. Maturin-built wheels also include an in-process crawler, `rustmapper.native.Crawler`. See [python/rustmapper/README.md](python/rustmapper/README.md) for both install paths, streaming semantics and the `CrawlResult` fields.

### Rust CLI (from source)

```bash
# Basic crawl
cargo run --release -- crawl --start-url example.com

# With options
cargo run --release -- crawl --start-url example.com --workers 128 --timeout 10

# Resume
cargo run --release -- resume --data-dir ./data

# Export sitemap
cargo run --release -- export-sitemap --data-dir ./data --output sitemap.xml
```

## Options

| Flag | Default | Description |
|------|---------|-------------|
| `--start-url` | required | Starting URL |
| `--workers` | 512 | Concurrent requests (adaptive) |
| `--timeout` | 20 | Request timeout (seconds) |
| `--data-dir` | ./data | Storage location |
| `--seeding-strategy` | all | none/sitemap/ct/commoncrawl/all |
| `--seeder-timeout` | 120 | Seconds each seeder may run; on expiry the crawl starts with what was seeded |
| `--wal-checkpoint-every` | 64 | Truncate the WAL after N committed batches (0 = off) |
| `--wal-max-bytes` | 67108864 | Truncate the WAL once it reaches this size (0 = off) |
| `--ignore-robots` | false | Skip robots.txt |
| `--enable-redis` | false | Distributed mode |
| `--redis-url` | - | Redis connection |
| `--html-report` | off | Write a static HTML report at end of crawl |
| `--idle-plateau-secs` / `--idle-grace-secs` | 30 / 60 | The crawl exits once the frontier is empty, nothing is in flight, no new URL has appeared for the plateau, and that has held for the grace period (#65) |
| `--metrics-addr` | off | Serve Prometheus `/metrics` and a live `/report` (crawl and resume) |

## Seeding Strategies

- `none` - Only start URL
- `sitemap` - Discover from sitemap.xml
- `ct` - Certificate Transparency logs (finds subdomains)
- `commoncrawl` - Query Common Crawl index
- `all` - Use all methods

## Performance

**Timing breakdown per URL:**
- Body download: 700-900ms (70-90%)
- Network fetch: 50-550ms (10-20%)
- Everything else: <50ms (<5%)

**Throughput:** 50-200 URLs/minute depending on page size. Network I/O bound.

**Recommended settings:**
```bash
# Focused crawl (skip subdomains)
--timeout 10 --seeding-strategy sitemap

# University sites (avoid internal hosts)
--timeout 5 --seeding-strategy sitemap --start-url www.university.edu

# Maximum discovery (all seeders)
--workers 256 --timeout 10 --seeding-strategy all
```

## Output

Sitemap export (`export-sitemap`) writes a single `sitemap.xml` urlset when the crawl has ≤50,000 URLs. Larger crawls split into `sitemap-1.xml`, `sitemap-2.xml`, … and write a `sitemapindex` at the `--output` path (override the cap with `--max-urls-per-sitemap`).


**JSONL** (automatic): `./data/sitemap.jsonl`
```json
{"url":"https://example.com/","depth":0,"status_code":200,"content_length":1024,"title":"Example","link_count":5}
```

**XML sitemap:**
```bash
cargo run --release -- export-sitemap --data-dir ./data --output sitemap.xml
```

## Handoff to Scrapy (Parquet / Delta export, #33)

The discovery output (`data/sitemap.jsonl`) can be exported as a typed, versioned table. The Scrapy lakehouse, or anything that reads Arrow, can load it without custom parsing:

```bash
pip install "rustmapper[parquet]"     # pyarrow; add [delta] for Delta Lake (deltalake)

# Parquet: one zstd file per export in data/parquet/discovery/
python -m rustmapper.export_parquet --data-dir ./data --output ./data/parquet/discovery/

# Delta Lake: append to a table (use --mode overwrite to replace it)
python -m rustmapper.export_parquet --data-dir ./data --delta ./data/delta/stage1_discovery

python -m rustmapper.export_parquet --print-schema    # the column contract below
```

The export is part of the Python package, so the Rust binary keeps the same size and dependencies. It streams the JSONL in batches (`--batch-rows`, default 50,000), so memory stays flat. A malformed line fails the export with `file:line`.

To load the output:

```python
import pyarrow.dataset as ds
table = ds.dataset("data/parquet/discovery", format="parquet").to_table()   # every export so far

from deltalake import DeltaTable
table = DeltaTable("data/delta/stage1_discovery").to_pyarrow_table()
```

For Scrapy, the issue describes the stage-1 entry point as `StorageManager.delta.write_batch('stage1_discovery', ...)`. You can pass it `table.to_pylist()` (one dict per URL, with the keys below), or point Scrapy's Delta reader straight at the `--delta` table.

**Schema v1.** Every row carries `schema_version`, and the Parquet file metadata stores `rustmapper.export_schema_version`. Existing columns never change name, type or order without a version bump; new fields are appended as nullable columns.

| Column | Type | Nullable | Meaning |
|---|---|---|---|
| `schema_version` | `int16` | no | export schema version (this table's contract) |
| `node_schema_version` | `int16` | yes | SitemapNode schema version that produced the record |
| `url` | `string` | no | URL as discovered |
| `url_normalized` | `string` | yes | normalized URL used for de-duplication |
| `host` | `string` | yes | lower-cased host of url |
| `depth` | `int32` | no | BFS depth from the start URL |
| `parent_url` | `string` | yes | page the URL was discovered on |
| `status_code` | `int32` | yes | HTTP status; null when not fetched |
| `content_type` | `string` | yes | Content-Type header |
| `content_length` | `int64` | yes | response size in bytes |
| `title` | `string` | yes | <title> |
| `link_count` | `int32` | yes | links found on the page |
| `response_time_ms` | `int64` | yes | fetch latency |
| `discovered_at` | `timestamp[us, UTC]` | yes | when the URL entered the frontier |
| `fetched_at` | `timestamp[us, UTC]` | yes | when it was crawled (SitemapNode.crawled_at); null if never |
| `description` | `string` | yes | meta description |
| `canonical_url` | `string` | yes | rel=canonical |
| `language` | `string` | yes | page language |
| `tech_profile` | `string` | yes | technology classification (e.g. Shopify, Next.js) |
| `privacy_signals_json` | `string` | yes | privacy_signals object as JSON (absent with --no-emit-privacy) |
| `exported_at` | `timestamp[us, UTC]` | no | when this export ran |

## Distributed Crawling

```bash
# Instance 1
cargo run --release -- crawl --start-url example.com --enable-redis --redis-url redis://localhost:6379

# Instance 2
cargo run --release -- crawl --start-url example.com --enable-redis --redis-url redis://localhost:6379
```

Automatic URL deduplication, work stealing, distributed locks.

## Architecture

- **Frontier**: Sharded queues (CPU-core based sharding), bloom filter dedup, per-host politeness
- **State**: Embedded redb database + WAL for crash recovery
- **Governor**: Adaptive concurrency control (32-512 workers) based on commit latency
- **Workers**: Async task pool with semaphore-based backpressure
- **Privacy**: Collects metadata (cookies, tracking pixels, third-party scripts) for privacy analysis. JSONL rows include a `privacy_signals` object (`cookie_count`, `high_risk_cookie_count`, `third_party_api_count`, `external_resource_count`, `tracking_suspected`, `has_etag`). Disable with `--no-emit-privacy`.

## Troubleshooting

| Issue | Cause | Solution |
|-------|-------|----------|
| Slow crawling | Normal - large pages take ~1s to download | Network I/O bound, expected |
| Crawl start stalls on seeding | crt.sh / Common Crawl slow or rate-limiting | Lower `--seeder-timeout 30`; seeders log `accepted/rejected/errors/timed_out` |
| Many timeouts | Internal/unreachable hosts (CT log discovery) | Reduce timeout: `--timeout 5` or use `--seeding-strategy sitemap` |
| Out of memory | Too many concurrent large pages | Reduce workers: `--workers 64` |
| Stops unexpectedly | Check if naturally completed (frontier empty, `GRACEFUL SHUTDOWN: Crawl Complete` in stderr) | Use `resume` to continue |
| Small site takes ~90 s to exit after the last page | Default idle plateau (30 s) + grace (60 s) | Lower `--idle-plateau-secs` / `--idle-grace-secs` |

## Distributed mode (Redis) and its tests (#40)

`--enable-redis --redis-url redis://host:6379` turns on per-URL locks (`SET NX EX` with owner-checked release and renew) and work stealing from the `crawler:work_queue` list.
- **Misconfiguration is fatal.** If the URL is missing, or Redis doesn't answer within 5 s, the crawl exits with `could not connect to Redis at … for URL locks`. It no longer silently runs single-node.
- Work stealing reserves local capacity *before* it pops an item, so items are never taken off the shared queue and then dropped.

Tests:

```bash
cargo test                                  # Redis tests skip cleanly if nothing listens on REDIS_URL
docker run -d -p 6379:6379 redis:7-alpine   # or a local redis-server
cargo test --features redis-tests           # strict: Redis tests fail if Redis is unreachable
```

`REDIS_URL` overrides the default `redis://127.0.0.1:6379`. CI runs the strict mode against a `redis:7-alpine` service container. What's covered:
- two workers racing over 200 URLs never double-fetch
- lock holders are mutually exclusive
- TTL expiry and renewal
- the steal path, including backpressure and garbage items
- unreachable or misconfigured Redis returns an error

## Crash recovery and `resume` (#30)

The frontier is persisted as you go, so no separate checkpoint file or interval is needed. Before a shard queues a URL, it appends an `AddNodeFact` to the WAL, which is fsynced every 100 ms. The uncrawled nodes in `--data-dir` (redb, plus the WAL replayed on start) therefore *are* the frontier checkpoint. After a `kill -9`, an OOM, or a power loss, at most the last ~100 ms of discoveries are lost.

`rustmapper resume --data-dir ./data`, and also any start that has to replay a WAL left behind by a crash:

1. makes one pass over the nodes table. Uncrawled nodes (URL, depth, parent) are re-queued into the sharded frontier.
2. pre-loads each shard's Bloom filter with the URLs it already crawled. When a finished page is rediscovered, it is checked against redb and skipped instead of being fetched again.

Measured locally (debug build, 400-page site, `kill -9` after 47 pages):
- The restore scan took **3 ms**.
- **354** pending URLs were re-queued.
- Only the 2 pages that were in flight at kill time were fetched again.
- The hot path is unchanged, because persistence rides on the existing WAL writes.

Transient failures (timeouts, DNS, connection errors) leave the node uncrawled, so `resume` retries them.

## Testing

```bash
cargo test
```
## License

MIT


### Platform parsers (#39)

Optional crawl flags:

- `--enable-nextjs-parser` — extract URLs from `__NEXT_DATA__` on Next.js pages
- `--enable-shopify-parser` — enqueue Shopify product `.json` discovery URLs

Both default **off** so baseline crawls stay lean.

### Operator HTML report (#35)

Pass `--html-report ./report.html` on `crawl` to write a static Metrics summary at end of run (no Prometheus required).
The report includes the per-host budget table described below.

### Prometheus endpoint and live report (#34)

`--metrics-addr 127.0.0.1:9100` (on `crawl` or `resume`) starts a small HTTP server. It is off by default, so CLI and Python embeds stay quiet.

| Path | Content |
|------|---------|
| `/metrics` | Prometheus text exposition |
| `/report` (or `/`) | The HTML report, regenerated per request and auto-refreshing every 5 s |
| `/healthz` | `ok` |

Exported series:

| Metric | Type | Meaning |
|--------|------|---------|
| `rustmapper_urls_discovered_total` / `_fetched_total` / `_processed_total` | counter | Throughput |
| `rustmapper_urls_failed_total`, `rustmapper_urls_timeout_total` | counter | Errors and timeouts |
| `rustmapper_commit_ewma_ms` | gauge | Writer commit EWMA that drives the governor |
| `rustmapper_throttle_adjustments_total`, `rustmapper_throttle_permits_available` | counter / gauge | Governor activity |
| `rustmapper_writer_batches_total`, `rustmapper_writer_batch_bytes_total`, `rustmapper_wal_appends_total`, `rustmapper_wal_checkpoints_total` | counter | Persistence |
| `rustmapper_wal_size_bytes` | gauge | Current WAL size (see `--wal-max-bytes`) |
| `rustmapper_seconds_since_last_discovery` | gauge | Plateau signal |
| `rustmapper_http_responses_total{version}` | counter | HTTP/1.1, 2 and 3 mix |
| `rustmapper_hosts{status}` | gauge | Hosts that are ready, delayed, saturated, in backoff, or blocked |

All values are read from counters the crawler already maintains, so scraping adds no work to the fetch path.

```yaml
# prometheus.yml
scrape_configs:
  - job_name: rustmapper
    scrape_interval: 5s
    static_configs:
      - targets: ["127.0.0.1:9100"]
```

Example Grafana panels:
- Throughput: `rate(rustmapper_urls_processed_total[1m])`
- Timeout ratio: `rate(rustmapper_urls_timeout_total[5m]) / rate(rustmapper_urls_fetched_total[5m])`
- Governor pressure: `rustmapper_commit_ewma_ms`
- Starved hosts: `sum(rustmapper_hosts{status=~"backoff|blocked"})`

### Per-host rate-limit budget (#36)

Both the static and the live report list the 25 most constrained hosts, built from each frontier shard's politeness state. Columns:

- status (`blocked` > `backoff` > `saturated` > `delayed` > `ready`)
- inflight / max concurrent requests, and the slots remaining
- robots.txt crawl-delay
- seconds until the host is next eligible
- seconds of error backoff left
- consecutive failures

When any host is in backoff or blocked, the report shows a red starvation alert, because those hosts' queued URLs are not being fetched. For a live view during a crawl, keep `http://127.0.0.1:9100/report` open in a browser.

## Development & CI
`cargo fmt --all -- --check`, `cargo clippy --all-features --all-targets -- -D warnings`, `cargo audit`, and tests on
Linux (with Redis), macOS and Windows. `tests/cli_e2e.rs` and `tests/crawl_exits_when_idle.rs` drive the real binary
against a local HTTP site (crawl, robots.txt, export, index splitting, wipe, exit codes). Locally set
`RUSTFLAGS="--cfg reqwest_unstable"` for `--all-features`, and start Redis (`docker run -p 6379:6379 redis:7-alpine`)
for the lock/work-stealing tests.
