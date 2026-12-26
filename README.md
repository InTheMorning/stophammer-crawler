# stophammer-crawler

Unified feed crawler for the
[stophammer](https://github.com/inthemorning/stophammer) V4V music index.
Fetches RSS feeds, hashes content, parses with the `stophammer-parser` Rust
library dependency, and submits results to a stophammer node's
`/ingest/feed` endpoint.

The crawler is not trusted. The node examines each feed that the crawler sends.

The crawler has seven modes:

- **feed** (alias **crawl**): crawl a list of URLs from arguments, a file, the environment or standard input.
- **refresh**: crawl again each feed that the node holds (stophammer ADR 0047).
- **podcastindex**: send the feeds of the PodcastIndex music list that the node does not hold (stophammer ADR 0081).
- **import**: scan a PodcastIndex SQLite snapshot, with a resume cursor.
- **gossip**: read the podping stream of a gossip listener. It runs all the time.
- **ndjson**: send cached feed bodies again, with no fetch.
- **podcastindex-tag**: write the feeds of one PodcastIndex tag list to a file, for research. It sends nothing to the node.

## Schedule Of A Packaged Install

The units in `packaging/systemd/` of the stophammer repository start the modes:

| Mode | Unit | Start |
|---|---|---|
| `gossip` | `stophammer-gossip.service` | Always on |
| `podcastindex` | `stophammer-podcastindex.timer` | Each 3 hours, at minute 30 |
| `refresh` | `stophammer-refresh.timer` | Sunday at 03:00 |
| `crawl` | `stophammer-crawl.timer` | Each hour, for the URLs in `FEED_URLS` |
| `import` | `stophammer-import.service` | The operator starts it. No timer starts it (stophammer ADR 0118) |

## Requirements

- Rust 1.88 or later (edition 2024). The code uses `let` chains.
- For import mode: a [PodcastIndex](https://podcastindex.org) database snapshot

## Installation

### Published artifacts

The recommended operator install surfaces are published from the main
[`stophammer`](https://github.com/inthemorning/stophammer) release pipeline:

- `stophammer-crawler-<version>.tar.gz`
- `ghcr.io/<owner>/stophammer-crawler`
- the Arch `stophammer-crawler` package built from the main repo packaging assets

The crawler release bundle includes:

- `stophammer-crawler`
- the systemd units of `gossip`, `podcastindex`, `refresh`, `crawl` and `import`, and the timers of `podcastindex`, `refresh` and `crawl`
- example env files
- `sysusers.d` / `tmpfiles.d` snippets

### Build from source

Source builds require a sibling `stophammer-parser` checkout because the crawler
depends on it via a local Cargo path dependency:

```bash
git clone https://github.com/inthemorning/stophammer-parser
git clone https://github.com/inthemorning/stophammer-crawler

cd stophammer-crawler
cargo build --release --bins
```

The container build does not require that sibling checkout in the Docker
context. [Dockerfile](Dockerfile) uses a `stophammer-parser` directory in the
context when one is there. If not, it clones `stophammer-parser` from Git
during the builder stage. It accepts optional build args:

```bash
docker build \
  --build-arg STOPHAMMER_PARSER_REF=main \
  -t stophammer-crawler .
```

The `cargo build` command makes `target/release/stophammer-crawler`.
The `docker build` command makes the image `stophammer-crawler`.

Quick checks from this checkout:

```bash
cargo run -- feed --help
cargo run -- import --help
cargo run -- ndjson --help
cargo run -- gossip --help
cargo run -- refresh --help
cargo run -- podcastindex --help
```

## Usage

The examples below assume `stophammer-crawler` is on your `PATH`. After a local
source build, use `./target/release/stophammer-crawler` instead.

### Global options

`--force` and `--no-revalidate` apply to every mode. Each flag can be before
or after the mode name.

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--force` | `FORCE_REINGEST` | off | Force re-ingestion even if content has not changed |
| `--no-revalidate` | | off | Send no conditional GET, even when the fetch cache holds a row |

```bash
stophammer-crawler --force --no-revalidate feed https://example.com/feed.xml
```

### feed

Fetch and ingest a list of feed URLs:

```bash
# From arguments
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler feed https://example.com/feed.xml

# From a file
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler feed feeds.txt

# From env
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
FEED_URLS="https://a.com/feed,https://b.com/feed" \
stophammer-crawler feed

# From stdin
cat urls.txt | CRAWL_TOKEN=secret \
  INGEST_URL=http://127.0.0.1:8008/ingest/feed \
  stophammer-crawler feed
```

Force re-ingestion even if feed content is unchanged:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler --force feed https://example.com/feed.xml
```

#### feed options

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--concurrency` | `CONCURRENCY` | `5` | Parallel fetch+ingest workers |
| `--host-delay-ms` | `HOST_DELAY_MS` | `1500` | Minimum ms between fetches to the same host |
| `--failed-feeds-output` | `FAILED_FEEDS_OUTPUT` | `./failed_feeds.txt` | Plain-text output file for retryable feed URLs |
| `--feed-cache` | `FEED_CACHE_DB` | `./feed_cache.db` | Shared cross-mode fetch cache (ADR 0050) |

### refresh

Run a corrective pass over the feeds the node already holds. The mode reads the
feed list of the node, then runs the same pipeline as `feed` over it.

The mode first reads the groups of the node from `GET /node/info`. A node
with no `mediums` field holds only `music` with the admission `open`. The
corpus comes from `feeds/recent` at `limit=100` and `medium=all` on the path
of each `open` group, and from `GET /node/publisher-feeds`. Each list is paged
to the end. The path of `music` is `/v1`, and the path of each other group is
`/{group}/v1` (`stophammer` ADR 0110 §9.3).

The mode derives each address from the origin of `INGEST_URL`, so it reads the
node it writes to. The `podcastindex` mode reads the same lists. `refresh`
uses the fetch cache. It does not use `feed_skip.db` or `import_state.db` to
select the corpus, because those files record what the crawler attempted and
not what the index holds. stophammer ADR 0047 owns this decision.

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler refresh \
  --concurrency 5
```

Add `--force` when the feeds hold unchanged content. Without it the crawler
sends no feed that gives `304` and that the node answered before. The node
stops each other unchanged feed at `ContentHashVerifier`:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler refresh \
  --force \
  --concurrency 3 \
  --host-delay-ms 3000
```

#### refresh options

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--concurrency <n>` | `CONCURRENCY` | `5` | Parallel fetch+ingest workers |
| `--host-delay-ms <ms>` | `HOST_DELAY_MS` | `1500` | Minimum ms between fetches to the same host |
| `--failed-feeds-output <path>` | `FAILED_FEEDS_OUTPUT` | `./failed_feeds.txt` | Plain-text output file for retryable feed URLs |
| `--force` | `FORCE_REINGEST` | off | Force re-ingestion even if content has not changed |
| `--feed-cache <path>` | `FEED_CACHE_DB` | `./feed_cache.db` | Shared cross-mode fetch cache (ADR 0050) |

The mode prints the corpus size before it starts. A page that fails stops the
whole pass, and the pipeline never runs on a partial corpus.

One host serves most of the corpus, so raise `--host-delay-ms` and lower
`--concurrency` for a large pass. A run against Wavlake at the default spacing
receives HTTP 429.

The crawler writes each outcome to standard error. Capture it to count the
results:

```bash
stophammer-crawler refresh --force 2>&1 | tee run.log
analysis/bin/refresh_log_summary.sh run.log .
```

At the end, the mode reads `GET /v1/publisher-links/stats` and writes one line
that starts with `refresh: publisher links:`.

### podcastindex

Run one pass over the PodcastIndex music list. The mode reads the list from
the PodcastIndex API and the feed list of the node. It sends each music feed
that the node does not hold to the same pipeline as `feed`. stophammer ADR
0081 owns this decision.

The API needs a key and a secret. Set `PODCASTINDEX_API_KEY` and
`PODCASTINDEX_API_SECRET` in the environment. Keep them outside Git.

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
PODCASTINDEX_API_KEY=key \
PODCASTINDEX_API_SECRET=secret \
stophammer-crawler podcastindex \
  --dry-run
```

Remove `--dry-run` after the first report looks correct.

#### podcastindex options

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--state <path>` | | `./import_state.db` | State database. It holds `music_list_attempts`, `import_gap_passes`, `import_gap_rows` and `music_list_url_differences` |
| `--skip-db <path>` | | `./feed_skip.db` | Shared skip database. The pass writes each fetch outcome with the source mode `podcastindex` |
| `--feed-cache <path>` | `FEED_CACHE_DB` | `./feed_cache.db` | Shared cross-mode fetch cache (ADR 0050) |
| `--api-base <url>` | `PODCASTINDEX_API_BASE` | `https://api.podcastindex.org/api/1.0` | API base URL. Use another value only with a local test server |
| `--concurrency <n>` | `CONCURRENCY` | `5` | Parallel fetch+ingest workers |
| `--host-delay-ms <ms>` | `HOST_DELAY_MS` | `1500` | Minimum ms between fetches to the same host |
| `--failed-feeds-output <path>` | `FAILED_FEEDS_OUTPUT` | `./failed_feeds.txt` | Plain-text output file for retryable feed URLs |
| `--dry-run` | | off | Read both lists and print the report. Send no URL to the pipeline |

The global flags `--force` and `--no-revalidate` apply as in the other modes.

At the end of the pass, the mode writes one report line to standard error:

```text
podcastindex: rows=8601 held=8403 candidates=198 url_differences=0 waiting=142 sent=56 accepted=56 rejected=0 import_gap=none
```

The mode stops with an error and sends nothing in these conditions
(stophammer ADR 0081 §6):

- The list has fewer than 1,000 rows or more than 20,000 rows.
- More than 2,000 candidates are due.

When the node holds the group `podcast` with the admission `open`, the mode
also reads the VTS tag list (stophammer ADR 0114 §5).

A dry run also prints `podcastindex: dry run, no URL went to the pipeline`.

A candidate that fails waits 7 days before the next attempt. The wait is in
`music_list_attempts`. No timer starts `import` (stophammer ADR 0118). The
pass counts each feed that a manual `import` run accepted and that the music
list does not hold. It counts only the feeds that `import` tried after the
start of the last pass. The first pass counts nothing.

### podcastindex-tag

Read each page of one PodcastIndex tag list (`/podcasts/bytag`), and write
one NDJSON row for each feed. Each row has `id`, `title`, `url` and
`podcastGuid`. The mode is for research counts. It fetches no feed and sends
nothing to the node.

The mode sends one request at a time, and it waits between the requests. It
reads from `--start-at` until a page has no feeds or until `--max-requests`
requests. When `nextStartAt` is
missing or is not larger than `start_at`, the next request starts at the
largest feed ID of the page plus 1. The mode then writes a log line. When
that value is also not larger than `start_at`, the mode stops with an error.
PodcastIndex can give `nextStartAt=1` for `start_at=1`.

The mode stops at the first error, also at a `429`. It then writes the rows
that it has, writes `complete: no` and exits with status 1.

```bash
PODCASTINDEX_API_KEY=key \
PODCASTINDEX_API_SECRET=secret \
stophammer-crawler podcastindex-tag \
  --tag podcast-valueTimeSplit \
  --output ./vts_feeds.ndjson
```

At the end, the mode writes its counts to standard output. They are the
requests, the pages with feeds, the feeds, the distinct feed IDs and the
`total` value of the API.

#### podcastindex-tag options

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--tag <name>` | | `podcast-valueTimeSplit` | The tag parameter of `/podcasts/bytag`: letters, digits and `-` only |
| `--max <n>` | | `5000` | The `max` value of each request, from 1 to 5000 |
| `--start-at <id>` | | `1` | The `start_at` value of the first request, a PodcastIndex feed ID |
| `--output <path>` | | `./podcastindex_tag.ndjson` | The NDJSON output file |
| `--page-delay-ms <ms>` | | `2000` | The wait between two requests |
| `--max-requests <n>` | | `200` | The largest number of requests in one run |
| `--api-base <url>` | `PODCASTINDEX_API_BASE` | `https://api.podcastindex.org/api/1.0` | API base URL. Use another value only with a local test server |

### import

Batch-scan a PodcastIndex snapshot for music feeds:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler import \
  --batch 100 --concurrency 5
```

Normal snapshot import excludes Wavlake-hosted rows. Use `--wavlake-only` for
the Wavlake-specific pass. With no stored cursor, the default `all_feeds`
scope starts at the first PodcastIndex ID of the music feeds, not at `0`.

Restart or resume from an explicit `PodcastIndex` id:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler import \
  --cursor 5000000 \
  --batch 100 --concurrency 5
```

Wavlake-only import from the same snapshot:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler import \
  --wavlake-only \
  --cursor 0
```

If `--db` does not exist yet, the importer downloads the latest PodcastIndex
snapshot archive from `--db-url`. The default is
`https://public.podcastindex.org/podcastindex_feeds.db.tgz`. The importer
extracts the `.db` to a temporary file, moves it into place, and does not keep
the `.tgz` on disk.
Use `--refresh-db` to check the remote snapshot with `If-Modified-Since` and
download only when it changed.
Downloads are streamed through gzip/tar extraction, so RAM usage stays low even
for multi-gigabyte snapshots.

#### Import options

| Flag | Env | Default | Description |
| ---- | --- | ------- | ----------- |
| `--db <path>` | | `./podcastindex_feeds.db` | PodcastIndex snapshot path |
| `--db-url <url>` | `PODCASTINDEX_DB_URL` | (public PI URL) | Snapshot archive URL |
| `--refresh-db` | | off | Conditionally refresh the snapshot if the remote archive changed |
| `--state <path>` | | `./import_state.db` | Progress cursor database |
| `--skip-db <path>` | | `./feed_skip.db` | Shared cross-mode skip database |
| `--feed-cache <path>` | `FEED_CACHE_DB` | `./feed_cache.db` | Shared cross-mode fetch cache (ADR 0050) |
| `--batch <n>` | | `100` | Feeds per DB query batch |
| `--concurrency <n>` | `CONCURRENCY` | `5` | Parallel fetch+ingest workers |
| `--audit-output <path>` | | off | Optional cached-feed NDJSON dump of successfully ingested `200 OK` feeds |
| `--audit-replace` | | off | Replace `--audit-output` instead of appending to it |
| `--dry-run` | | off | Log without fetching/ingesting |
| `--skip-known-non-music` | | off | Skip rows that the importer memory records as outside the groups of the node. The memory gives the medium, a medium refusal of the node, or a parse error with no `podcast:medium` |
| `--skip-known-success` | | off | Skip rows already known to have reached `accepted`, `no_change`, or `skipped_known_success` in importer memory |
| `--wavlake-only` | | off | Restrict snapshot import to `wavlake.com` / `www.wavlake.com` feeds; without this flag, normal import excludes Wavlake rows |
| `--cursor <id>` | | stored cursor | Start from an explicit PodcastIndex id instead of the stored cursor |

The importer's `--dry-run` opens no fetch cache, so it never writes
`feed_cache.db`.

Progress is stored in `--state`. If the process is interrupted,
the next run resumes from the last completed batch. A crash
mid-batch re-processes that batch -- safe because stophammer
deduplicates on content hash. `--cursor <id>` overrides the stored
starting point for that run; in non-dry runs the override is also
persisted to the state DB before the batch loop starts. Cursor state is
scoped by import mode inside the state DB, so normal import and
`--wavlake-only` do not overwrite each other's resume positions.

`--state` stores both the batch cursor and durable per-row importer memory
in `import_feed_memory`, including the latest fetch status, outcome,
`raw_medium`, `attempt_duration_ms`, and attempt counter for each attempted
PodcastIndex row.

Import mode guards each feed crawl with a hard deadline. If a feed
gets stuck below the normal HTTP timeout layer, the importer logs an explicit
timeout error for that row, records a retryable failure in `import_feed_memory`,
and continues. Import mode does not retry failed rows within the same run; the
state DB is the retry/memory mechanism. Slow batches emit heartbeat lines with
the currently pending row IDs and URLs instead of going silent.

`--wavlake-only` is intentionally slower than normal import mode. Normal import
skips Wavlake-hosted snapshot rows entirely. The Wavlake-specific mode queries
only those rows, forces single-flight fetches, applies a small delay between
requests, and if Wavlake returns `429 Too Many Requests` or `503` it backs off
using the server's `Retry-After` value before attempting the next feed. With
no `Retry-After` value it waits 300 seconds. Each Wavlake `429` or `503` also
increases the ongoing inter-fetch delay by 1 second for the rest of that run. Wavlake scope does not imply any skip policy; use
`--skip-known-success` and/or `--skip-known-non-music` if you want to trade
freshness for speed on reruns.

If `--audit-output` is set, import mode writes newly accepted feeds and
`no_change` re-submissions of already-ingested feeds to cached-feed NDJSON.
Rejected feeds, parse errors, missing or unaccepted `podcast:medium` values,
and non-`200` fetches are not written. By default, `--audit-output` appends and
the writer de-dupes by `source_db.feed_guid` plus `fetch.content_sha256` so
reruns do not append the same fetched body again. Use `--audit-replace` to
truncate and rewrite the file instead. Import mode also creates an adjacent
lock file while writing the NDJSON, so only one importer can target a given
output path at a time.

Import takes the lock file `<state>.lock`, so only one import runs with one
state file at a time.

Operational note:

- initial auto-download only needs space for the extracted `.db`
- `--refresh-db` temporarily needs room for both the existing `.db` and the new
  replacement `.db` while the importer swaps them safely

### ndjson

Replay cached feed NDJSON rows into stophammer without re-fetching feeds.
Parses each row's `raw_xml`, posts it to `/ingest/feed`, and tracks progress
with a resume cursor.

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler ndjson \
  --input ./stored-feeds.ndjson \
  --concurrency 5
```

Force re-ingestion of all rows:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler ndjson \
  --input ./stored-feeds.ndjson \
  --force \
  --reset
```

Dry-run to preview what would be ingested:

```bash
stophammer-crawler ndjson \
  --input ./stored-feeds.ndjson \
  --dry-run
```

#### ndjson options

| Flag | Env | Default | Description |
|------|-----|---------|-------------|
| `--input <path>` | | `./stored-feeds.ndjson` | Path to cached feed NDJSON file |
| `--state <path>` | | `./ndjson_state.db` | Resume-cursor state database |
| `--batch <n>` | | `100` | Rows per processing batch |
| `--limit <n>` | | off | Maximum NDJSON rows to process this run |
| `--concurrency <n>` | `CONCURRENCY` | `5` | Parallel parse+ingest workers |
| `--force` | `FORCE_REINGEST` | off | Force re-ingestion even if content has not changed |
| `--dry-run` | | off | Log candidates without posting to stophammer |
| `--reset` | | off | Clear resume cursor and start from the first row |

Progress is stored in `--state`. If the process is interrupted, the next run
resumes from the last completed batch. `--reset` clears the cursor.

Rows without `raw_xml` (e.g. fetch errors captured in the NDJSON) are
automatically skipped. A row gets at most 3 ingest attempts when the
node answers `408`, `425`, `429`, `502`, `503` or `504`, or when the connection
fails. The wait between attempts is the `Retry-After` value of the node. With
no such value, the wait doubles. Each POST also follows the node `429`
rule of the `gossip` section.

### gossip

Listen to a local gossip-listener SSE stream for live podping notifications.

#### Prerequisites

- A running `gossip-listener` instance from `podping.alpha` (provides the SSE
  stream and archive)
- The crawler process must have read access to the archive database
- `CRAWL_TOKEN` and `INGEST_URL` environment variables set

Typical host setup:

1. Install and start `podping.alpha` / `gossip-listener`
2. Enable archive writing in that service
3. Confirm the resulting `archive.db` path on disk
4. Point `--archive-db` at that path

`--archive-db` has no default. Give the path of the archive:

```bash
stophammer-crawler gossip --archive-db /some/other/path/archive.db
```

For packaged systemd installs, the usual pattern is to add the
`stophammer-crawler` service user to the `podping` group so it can read the
archive written by `gossip-listener`.

For Docker installs, the root repo's reference `docker-compose.yml` runs
`podping.alpha`'s `gossip-listener` as a sibling `podping-listener` service
and shares its `archive.db` with the crawler over a named Docker volume. That
default path inside the crawler container is:

- `GOSSIP_ARCHIVE_DB=/podping/archive.db`
- `GOSSIP_SSE_URL=http://podping-listener:8089/events`

#### Archive-backed mode (recommended)

Uses gossip-listener's `archive.db` as a durable podping backlog. Survives
restarts, SSE disconnects, and process crashes without losing notifications.

First-time bootstrap. With no `--since-hours` and no stored cursor, the mode
starts at the oldest archive row. This example starts 24 hours ago:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler gossip \
  --archive-db /path/to/archive.db \
  --since-hours 24 \
  --skip-known-non-music \
  --skip-ttl-days 30
```

Subsequent runs resume from the stored cursor automatically:

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler gossip \
  --archive-db /path/to/archive.db \
  --skip-known-non-music \
  --skip-ttl-days 30
```

On startup, the crawler validates the archive schema, checks cursor continuity
(exits fatally if notifications were lost), replays missed notifications in
batches of ~500 with backpressure, then connects to SSE for live events.
A background reconciliation task queries the archive periodically (10 s, then
60 s steady-state, backing off to 5 min when idle) to catch anything SSE missed.

If the stored cursor is older than the oldest retained archive row, the crawler
exits with a fatal error. Delete `gossip_state.db` to re-bootstrap.

#### Live-only mode (best-effort)

Without `--archive-db`, gossip mode streams SSE events only. Not restart-safe
— any events that arrive while the process is down are lost.

```bash
CRAWL_TOKEN=secret \
INGEST_URL=http://127.0.0.1:8008/ingest/feed \
stophammer-crawler gossip
```

#### Feed memory and skip logic

Podpings of one URL inside its window give one more crawl when the window
closes (stophammer ADR 0062). The window is 30 seconds. After a crawl that
changes nothing, it doubles, to a maximum of 1 hour. A follow URL has its own
cooldown of 5 minutes.

`gossip_state.db` records the latest crawl result for each feed URL (HTTP
status, outcome, medium, attempt count). With `--skip-known-non-music`, feeds
proven irrelevant by a prior crawl are skipped on future notifications:

- HTTP 200 with a `raw_medium` that is in no `open` group of the node and is
  not `publisher` or `person`, or
- a `[medium_music]` or `[medium_group]` refusal for a medium in no `open`
  group.

The skip database applies only with `--skip-known-non-music`, in `gossip` and
`import`. `feed` and `refresh` do not read it. `podcastindex` only writes it.

The gossip, import and refresh modes read the groups of the node from
`GET /node/info` at the start of each pass (`stophammer` ADR 0110 §9.1 and
§9.2). The refusal `[publisher] publisher_not_named`, and a refusal of a feed
with no `podcast:medium`, skip the feed for 30 days (ADR 0110 §9.4). A follow
from the publisher reference of a music feed does not read the skip.

The shared skip database also skips a feed for 7 days after a parse error or
after a node `413` (`stophammer` ADR 0030, ADR 0110 §9.8). The `413` rule
applies to each feed. After 7 days, one fetch tries the feed again. A channel
with no `<title>` or no `podcast:guid`, and with no `podcast:medium`, skips with
no time limit (`stophammer` ADR 0074 §3b).

No skip applies while the last answer of the node has `retire_pending: true`
(ADR 0110 §10.5).

Fetch errors (404, 429, timeouts), a node `429` and prior successful feeds are
never skipped. `--skip-ttl-days <n>` expires skip decisions after N days so
feeds are periodically re-evaluated.

When the node answers `429` to an ingest POST, or does not accept the
connection, the crawler sends the same POST again, at most 8 times in all. It
waits for the `Retry-After` of the node, or 1, 2, 4, 8, 16, 32 and 60 seconds.
The longest wait is 60 seconds. So a fast pass slows down, and a short restart
of the node drops no feed. After the eighth attempt, the crawler records an
ingest error.

#### Gossip options

| Flag | Env | Default | Description |
| ---- | --- | ------- | ----------- |
| `--state <path>` | | `./gossip_state.db` | Cursor and feed memory database |
| `--skip-db <path>` | | `./feed_skip.db` | Shared cross-mode skip database |
| `--feed-cache <path>` | `FEED_CACHE_DB` | `./feed_cache.db` | Shared cross-mode fetch cache (ADR 0050) |
| `--sse-url <url>` | | `http://localhost:8089/events` | SSE endpoint URL |
| `--archive-db <path>` | | off | gossip-listener archive database path |
| `--since-hours <n>` | | off | Bootstrap from N hours ago (requires `--archive-db`) |
| `--concurrency <n>` | `CONCURRENCY` | `3` | Parallel fetch+ingest workers |
| `--host-delay-ms <ms>` | `HOST_DELAY_MS` | `1500` | Minimum ms between fetches to the same host, for a follow fetch (ADR 0049 §2) |
| `--skip-known-non-music` | | off | Skip feeds proven non-music by prior crawl |
| `--skip-ttl-days <n>` | | off | Re-evaluate skip decisions after N days |
| `-q, --quiet` | | off | Hide non-music medium rejections |
| `--audit-output <path>` | | off | Write the accepted `200 OK` feeds as cached-feed NDJSON |
| `--audit-replace` | | off | Replace `--audit-output` instead of appending to it |

The packaged unit and the Compose service start `gossip` from environment
values. Each value adds one flag: `GOSSIP_STATE_DB` (`--state`),
`FEED_SKIP_DB` (`--skip-db`), `GOSSIP_SSE_URL` (`--sse-url`),
`GOSSIP_ARCHIVE_DB` (`--archive-db`), `GOSSIP_SINCE_HOURS` (`--since-hours`),
`GOSSIP_SKIP_TTL_DAYS` (`--skip-ttl-days`), `CONCURRENCY`,
`GOSSIP_SKIP_KNOWN_NON_MUSIC` (default `1`) and `GOSSIP_QUIET`. The crawler
itself does not read the `GOSSIP_` values.

### Fetch cache

`feed`, `refresh`, `podcastindex`, `gossip`, and `import` share one cache file, `feed_cache.db`
by default. The file holds the validators and the last body of each URL the
crawler fetched. The crawler sends a conditional GET when the cache holds a
row for that URL. A `304` answer skips the ingest POST when the node already
holds that content. The crawler sends the kept body again after
`[publisher] publisher_not_named` or `[person] person_not_named`, or while the node reports
`retire_pending: true`. The cache keeps no row after a medium rejection or a
node `413`. Each cache file clears its cached node answers `rejected` and its
parse error answers one time, and records this in `feed_cache_meta`
(ADR 0110 §10.6).

A forced pass still submits the kept body on a `304`. Pass `--no-revalidate`
to send no conditional header, for a host that answers with an incorrect
`ETag`. The `ndjson` mode does not fetch, so it has no `--feed-cache` flag.

#### Chapters files

A remote value time split names a song only by its GUIDs. Before the crawler
submits a feed body, it reads the `podcast:chapters` file of each episode with
a remote split. It sends the chapter title of each such split in the
`chapter_titles` field of the ingest request (stophammer ADR 0136). `feed`,
`refresh`, `podcastindex` and `gossip` do this. `import` and `ndjson` read no
chapters file.

The crawler reads a file only when its type is missing or contains `json`. It
fetches only public hosts, and it reads at most 1 MiB of a decoded body. One
limit of 10 seconds applies to a file, with its redirects. The crawler waits
250 ms between two files. After a `429`, it reads no more files of that host
for that submission.

The table `chapters_cache` of the cache file keeps one row for each chapters
URL. The row holds the validators, the chapter list and two times: the last
good read and the last failure.

- A list that is less than 24 hours old needs no request. An older one gets a
  conditional GET, unless the pass has `--no-revalidate`.
- After a failed read, the crawler sends no request for 7 days.
- One submission reads at most 20 files and uses at most 30 seconds for them.
  Files with no row come first, then the files of the newest episodes.
- A forced pass ignores the wait of 7 days and has no limit of files. Its
  time limit for one submission is 5 minutes.
- The crawler uses a list only when it is less than 24 hours old after the
  reads.

A failed read does not stop the submission. The titles of one submission have
at most 1 MiB of text. When the node answers `413` to a submission with titles,
the crawler sends it again without them, and writes a line to the log.

#### Replay the cache

`scripts/export-feed-cache-ndjson.py` writes the cache rows of the stored feed
URLs as `ndjson` input. The repair of stophammer ADR 0051 section 6 then
applies each source body again with no request to a feed host:

```bash
./scripts/export-feed-cache-ndjson.py --cache /data/feed_cache.db \
    --node-db /data/stophammer.db --output /data/repair.ndjson
stophammer-crawler --force ndjson --input /data/repair.ndjson \
    --state /data/repair_state.db --reset
```

`--since` with a Unix time exports only the rows that the crawler fetched at
or after that time. The script opens both databases read-only. stophammer ADR 0051 owns the
rule that the replay applies.

Three options export a different set of rows. Each needs `--force` in the
replay:

- `--self-links` exports the rows at a declared self link that is not the
  stored feed URL. The replay moves each such record (stophammer ADR 0052 §2).
- `--copies` exports the rows at the URL of a feed copy. The node classifies
  each body as a mirror, changes no record, and stores the copy summary again,
  with its item titles and image (stophammer ADR 0058 §1c).
- `--value-blocks` exports the feeds of the refill pass of stophammer
  ADR 0098 §6.

### What A Fetch Does

- The crawler fetches only public hosts. It refuses a private or local address
  before each redirect hop (stophammer ADR 0054).
- It follows at most 10 redirects. The ingest request gives each hop.
- It reads at most 16 MiB of a body.
- `feed`, `refresh`, `podcastindex` and `gossip` send one gone report to the
  node for a `404` or `410` with no redirect, and for a `200` body that it
  cannot parse (stophammer ADR 0067 and ADR 0121). `import` and `ndjson` send
  no gone report.
- `feed`, `refresh` and `gossip` follow the publisher link of a feed and the
  albums of a `musicL` list. They also follow the `feedUrl` of each credit of
  a work (stophammer ADR 0130 §6) and the `itunes:new-feed-url` of a feed
  (stophammer ADR 0052 §2). `feed` and `refresh` follow in three waves: the
  input feeds, the feeds that they name, and the album list of a publisher
  that an album names. `gossip` follows in two levels. One feed gives at most
  200 follow URLs, or 1,000 for a `musicL` list. One pass takes at most 50,000
  follow URLs.

## Environment variables

- **`CRAWL_TOKEN`** (required for each mode that sends to the node) --
  Shared secret for stophammer ingest auth. `podcastindex-tag` and
  `ndjson --dry-run` do not use it.
- **`INGEST_URL`** --
  Stophammer ingest endpoint.
  Default: `http://localhost:8008/ingest/feed`
- **`FORCE_REINGEST`** --
  Force re-ingestion of feeds even if content has not changed.
  Set to `1` to enable. Can also be passed as `--force` flag at the top level.
- **`FEED_CACHE_DB`** --
  Path to the shared fetch cache (ADR 0050).
  Default: `./feed_cache.db`. Not read by `ndjson` mode, which does not fetch.
- **`CONCURRENCY`** --
  Worker pool size.
  Default: `5` (feed, refresh, podcastindex, import, ndjson) / `3` (gossip)
- **`DISCOVER_GROUPS`** --
  Groups that `gossip` and `import` can send without a node record.
  Default: `music`. Set comma-separated group names.
- **`HOST_DELAY_MS`** --
  Minimum distance between fetches to the same host. The feed, refresh and
  podcastindex modes always apply it. Gossip mode applies it to a follow fetch only (ADR 0049
  §2).
  Default: `1500`
- **`FAILED_FEEDS_OUTPUT`** --
  The file of retryable feed URLs, for feed, refresh and podcastindex.
  Default: `./failed_feeds.txt`
- **`FEED_URLS`** --
  Comma- or newline-separated URLs (feed mode only).
- **`PODCASTINDEX_DB_URL`** --
  Override the PodcastIndex snapshot archive URL for
  import mode.
- **`PODCASTINDEX_API_KEY`** and **`PODCASTINDEX_API_SECRET`** --
  Credentials for the PodcastIndex API (the modes podcastindex, ADR 0081,
  and podcastindex-tag). Keep
  them outside Git.
- **`PODCASTINDEX_API_BASE`** --
  Base URL of the PodcastIndex API. Use another value only with a local test
  server. Default: `https://api.podcastindex.org/api/1.0`

## Architecture

```text
stophammer-crawler
  src/
    main.rs              CLI dispatcher (clap subcommands)
    crawl.rs             Shared pipeline: fetch → SHA-256 → parse → POST
    fetch_guard.rs       Public hosts only (stophammer ADR 0054)
    follow.rs            Publisher and musicL follow URLs
    url_queue.rs         Limit of follow URLs in one pass
    feed_cache.rs        Shared fetch cache (ADR 0050)
    chapters.rs          Chapter titles of remote splits (stophammer ADR 0136)
    feed_skip.rs         Shared skip-memory database for proven irrelevant feeds
    node_mediums.rs      Groups of the node and DISCOVER_GROUPS
    ping_window.rs       Podping window (stophammer ADR 0062)
    dedup.rs             Cooldown of follow URLs (gossip mode)
    pool.rs              Bounded concurrency pool (tokio semaphore)
    podcastindex_api.rs  PodcastIndex API client
    modes/
      batch.rs           Load URLs from file/env/stdin, run pool (feed)
      refresh.rs         Feed list of the node
      podcastindex.rs    PodcastIndex music list pass
      podcastindex_tag.rs  PodcastIndex tag list export
      import.rs          PodcastIndex DB batches, resume cursor, import memory
      ndjson.rs          Replay cached feed NDJSON without re-fetching
      gossip.rs          SSE listener and optional archive replay for gossip-listener
```

The core pipeline in `crawl.rs` calls `stophammer-parser` as a Rust library — no
subprocess spawning. The modes `feed`, `refresh`, `podcastindex`, `import` and
`gossip` send URLs into the same `crawl_feed()` function. `ndjson` sends a
stored body into `ingest_cached_feed()`, with no fetch. `podcastindex-tag`
reads the PodcastIndex tag list and crawls no feed. `crawl_feed()` does these
steps:

1. **Fetch** the RSS feed via `reqwest`
2. **Hash** the raw response body with SHA-256
3. **Parse** the XML with `stophammer-parser::profile::stophammer()`. No mode
   gives a fallback GUID. A body with no `<channel>`, no `<title>` or no
   `podcast:guid` is a parse error, and the crawler sends no feed data for it
   (`stophammer` ADR 0074 §3). For a `200` answer, the modes with gone reports
   send a report with `parse_error` (`stophammer` ADR 0121)
4. **Read** the node record for each group not named in `DISCOVER_GROUPS`.
   Gossip and import do this before they send the feed. Other modes ignore it.
5. **POST** the result as JSON to the stophammer `/ingest/feed` endpoint

Concurrency is bounded by a tokio semaphore. The feed, refresh, podcastindex
and import modes drain a fixed task list; gossip mode runs an unbounded stream with a permit-based cap.

## Docker

Published releases also push a crawler runtime image:

- `ghcr.io/<owner>/stophammer-crawler`

The main `stophammer` repo's [docker-compose.yml](../docker-compose.yml) includes
multi-mode crawler support with shared `crawler-data` volume:

```bash
# One-shot feed crawl
docker compose run --rm stophammer-crawler feed https://example.com/feed.xml

# Force re-ingestion
docker compose run --rm stophammer-crawler --force feed https://example.com/feed.xml

# Replay NDJSON corpus
docker compose run --rm stophammer-crawler ndjson --input /data/stored-feeds.ndjson

# Long-running gossip listener
docker compose up -d gossip

# Batch import from PodcastIndex
docker compose run --rm import

# Wavlake-only import
docker compose run --rm import-wavlake

# One pass of the PodcastIndex music list
docker compose run --rm podcastindex
```

The Compose stack has no `refresh` service. Run `refresh` with the
`stophammer-crawler` service.

The `stophammer-crawler` service requires `CRAWL_TOKEN` and `INGEST_URL` in
[packaging/env/crawler-feed.compose.env](../packaging/env/crawler-feed.compose.env).
The `gossip`, `import`, `import-wavlake` and `podcastindex` services each use
their own env file in `packaging/env/`. Compose has no timer. Start the
one-shot services from a scheduler of the host, with the schedule in
[Schedule Of A Packaged Install](#schedule-of-a-packaged-install).

## License

AGPL-3.0-only — see [LICENSE](LICENSE).
