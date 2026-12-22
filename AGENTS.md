# stophammer-crawler Agent Guidelines

Fetches RSS feeds, hashes the content, parses it with `stophammer-parser`, and
submits the result to a stophammer node at `/ingest/feed`. It is a client of
that node. It holds no index and no authority.

Follow the `project-baseline` skill. It holds the shared working rules.

`stophammer/docs/adr/` owns every decision that shapes this crate.
`stophammer/docs/adr/README.md` is the index. `README.md` here holds the
operator command lines and the environment variables.

## Where The Work Stands

2026-09-23: `stophammer` ADR 0043 is Accepted and deployed. A feed corrects
itself on the next read. A feed with unchanged content needs `--force`, because
the node stops an unchanged feed.

[stophammer ADR 0047](../docs/adr/0047-a-corrective-pass-reads-the-index.md) is
Accepted and implemented. The `refresh` mode in `src/modes/refresh.rs` takes
its corpus from the feed list of the node. The index is what defines the feeds
the node holds. The pass has run.

[stophammer ADR 0049](../docs/adr/archive/0049-publisher-relationships-are-rss-facts.md)
is Accepted and implemented here. `feed` and `refresh` follow a publisher
link, through `src/follow.rs` and `src/modes/batch.rs`. The walk has three
waves: the input feeds, the feeds they name, and the album list of a
publisher found through an album. `gossip` follows in two levels, in
`src/modes/gossip.rs`, with its own follow semaphore and host throttle.
Deployed on 2026-09-24.

[stophammer ADR 0052](../docs/adr/0052-a-source-moves-its-own-feed.md) task
005 is complete and deployed on 2026-09-25. Each feed fetch client uses
`redirect::Policy::none()`, and `fetch_following_redirects` in `src/crawl.rs`
follows at most 10 hops. The ingest request carries `redirects`, one entry for
each hop with its status. `follow_urls` also returns a declared
`itunes:new-feed-url`. The gossip SSE stream keeps its own client with the
default redirect policy.

[stophammer ADR 0054](../docs/adr/archive/0054-a-fetch-reaches-only-public-feed-hosts.md)
tasks 001 and 002 are complete and deployed on 2026-09-25. `src/fetch_guard.rs` holds
`check_target` and `PublicOnlyResolver`. Both use `is_public_ip` of the crate
`musicindex-fetch-guard`, which owns the address test (musicindex ADR 0104).
Each feed fetch client
resolves through `PublicOnlyResolver`, and `fetch_following_redirects` calls
`check_target` before each hop. A rejected target is a final fetch error with
the reason `fetch_target_not_public`. `CrawlConfig::allow_private_targets` is
for tests with a local stub server only, and no environment value sets it.
A feed body is read in chunks to at most 16 MiB, or the fetch fails with
`body_too_large`. `follow_urls` returns at most 200 URLs for one feed, or at
most 1,000 URLs for a `musicL` list feed (ADR 0060 §6).
`FollowQueueLimit` in `src/url_queue.rs` admits at most 50,000 follow URLs in
one batch pass, and in one gossip replay, reconciliation batch or SSE
session.

[stophammer ADR 0060](../docs/adr/archive/0060-a-list-feed-keeps-its-items.md) task 003
is complete and deployed on 2026-09-26. A `musicL` feed gives the `remote_feed_url` of
each channel remote item with the `medium` `music` or with no `medium` (ADR
0060 §5). A feed reached through a list is fetched at
`FollowLevel::Publisher`. A music feed gives no follow URL at that level, so
the walk stops after one level.

[stophammer ADR 0057](../docs/adr/archive/0057-a-feed-can-block-this-index.md) task 003
is complete. The parser sends the `blocks` field in `IngestFeedData`. The
crawler submits it unchanged. `source_blocked` is not in
`UNCACHED_NODE_REASONS` (ADR 0051 §5, ADR 0053 §1), so the crawler keeps it as
the cached node answer, and a later `304` skips the ingest. When the publisher
removes the tag, the body changes, and the next `200` is submitted. A feed
with a `source_blocked` answer gives no follow URL.

[stophammer ADR 0081](../docs/adr/0081-a-daily-pass-reads-the-podcastindex-music-list.md)
adds the `podcastindex` mode. The module `src/modes/podcastindex.rs` reads the
PodcastIndex music list and the feed list of the node. When the node has an
open group `podcast`, the mode also reads the VTS tag list of ADR 0114 §5.
It skips the PeerTube feed paths from that record. It sends missing feeds
through the `feed` pipeline, and a failed candidate waits 7 days.

No timer starts `import` ([stophammer ADR 0118](../docs/adr/0118-import-runs-on-request.md)).
The operator starts each run.

The fetch cache keeps no row for a medium rejection or for an ingest answer
of `413` (`CrawlOutcome::keeps_no_cache_row`). The skip list waits seven days
after a `413` for each feed. The node refuses a request body over 2 MiB each
time. On 2026-09-25, 221 rows with the answer `ingest_error` held 216 MiB of
the 252 MiB cache.

A `304` sends the kept body again after `[publisher] publisher_not_named` or
`[person] person_not_named`, or while `retire_pending` is true.
No skip applies while `retire_pending` is true (`stophammer` ADR 0110 §10.5).

`FORCE_REINGEST` and `--force` stay global to a run. `src/crawl.rs` adds
`force_reingest` to payloads with a feed body. Gone reports keep it `false`. Thus a
forced pass must use `refresh`, which reads only feeds the index holds. A
forced `import` run ingests feeds the index never held, and it grows the corpus
during a corrective pass.

## What Is True Here

- **This crawler is untrusted.** ADR 0006. The node verifies what this crate
  sends. Never move a check out of the node to save a request.
- **Seven modes**, in `src/modes/`: `feed`, `import`, `ndjson`, `gossip`,
  `refresh`, `podcastindex` and `podcastindex-tag`. `crawl` is an alias of
  `feed`. There is no `podping` mode. The
  `gossip` mode consumes the stream that carries podping notifications.
- **A podping is never dropped.** [stophammer ADR
  0062](../docs/adr/0062-a-podping-is-never-dropped.md) owns the rule, and
  `src/ping_window.rs` holds it. A podping inside the window of its URL is
  merged into one more crawl when the window closes. Deployed on 2026-09-26.

  The window is 30 seconds. It doubles to at most 1 hour after a crawl that
  changes nothing. The skip list runs before the window. A follow URL keeps its own cooldown of
  5 minutes in `src/dedup.rs`.
- **`feed`, `refresh` and `gossip` follow publisher links, list feeds and work credits.**
  The tests of the archived stophammer ADR 0049 section 2 own the publisher
  rule. The tests of the archived ADR 0060 sections 5 and 6 own the list
  rule.

  ADR 0130 §6 owns the work credit rule. Channel and item credits give
  their `feedUrl`. A person feed gives no URL from its remote items.
  A refusal of a person feed causes no skip.
- **The node owns the index.** Local SQLite holds progress and memory of
  attempts only.
- `DISCOVER_GROUPS` controls new feeds in `gossip` and `import`. Its default
  is `music`. Other modes do not read it (stophammer ADR 0114 §6).
- Lints are `[lints.clippy] pedantic = "deny"` and nothing more.
- Tests are inline `#[cfg(test)]` modules. There is no `tests/` directory.

## Commits

`git@github.com:InTheMorning/stophammer-crawler.git`. This crate depends on
`stophammer-parser` by the path `../stophammer-parser`, and on
`musicindex-fetch-guard` by a Git revision of `musicindex-lib` in `Cargo.toml`.
