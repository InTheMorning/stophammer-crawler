use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use reqwest::Client;
use rusqlite::{Connection, params};
use std::sync::mpsc;
use tokio::sync::{Mutex, Semaphore};

use crate::crawl::{
    CrawlConfig, CrawlOutcome, CrawlReport, DEFAULT_USER_AGENT, FeedCache, crawl_feed_report,
};
use crate::dedup::Dedup;
use crate::feed_cache::FeedCacheDb;
use crate::feed_skip::{is_index_medium, prior_medium_gate_skip};
use crate::follow::FollowLevel;
use crate::modes::batch::{HostThrottle, report_follow_urls};
use crate::modes::import::{
    ImportAuditCommand, ImportAuditWriter, build_audit_row_from_url, enqueue_import_audit,
};
use crate::ping_window::PingDecision;
use crate::url_queue::{FollowQueueLimit, MAX_FOLLOW_QUEUE_URLS, host_key};

/// Builds a client for a feed fetch (`stophammer` ADR 0052 §2).
///
/// Redirects are off. The crawler follows a redirect chain itself, so it
/// can put a conditional header on every hop, and record each hop. The
/// client accepts and decodes `gzip` and `br` bodies (`stophammer` ADR 0072
/// §1), through the crate's `reqwest` features.
pub(crate) fn create_async_client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .use_rustls_tls()
        .connect_timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        // The DNS resolver accepts only a public answer. It pins the
        // client to the address it resolved (`stophammer` ADR 0054 §1).
        .dns_resolver(Arc::new(crate::fetch_guard::PublicOnlyResolver))
        .build()
        .expect("failed to create async HTTP client")
}

/// Builds a client for the gossip-listener SSE stream.
///
/// This request must follow its own redirect, so it does not share
/// [`create_async_client`]'s policy. That policy turns redirects off, for
/// the manual chain a feed fetch builds (`stophammer` ADR 0052 §2).
///
/// The stream is not a feed fetch, so it does not ask for compression
/// (`stophammer` ADR 0072 §1).
fn create_sse_client() -> reqwest::Client {
    reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .use_rustls_tls()
        .connect_timeout(Duration::from_secs(10))
        .no_gzip()
        .no_brotli()
        .build()
        .expect("failed to create async HTTP client")
}

const GOSSIP_LISTENER_SSE_URL: &str = "http://localhost:8089/events";
const ARCHIVE_REPLAY_BATCH_SIZE: usize = 500;
const RECONCILIATION_INITIAL_DELAY_SECS: u64 = 10;
const RECONCILIATION_STEADY_STATE_SECS: u64 = 60;
const RECONCILIATION_MAX_INTERVAL_SECS: u64 = 300;

// The queries on `archive.db`. The listener indexes `created_at` and `hash`
// separately. An `ORDER BY created_at DESC, hash DESC` with no `WHERE` thus
// reads the full archive. The test `archive_queries_use_the_listener_index`
// examines the plan of each query in this block.
const ARCHIVE_HAS_ROWS_SQL: &str = "SELECT EXISTS(SELECT 1 FROM messages LIMIT 1)";
const ARCHIVE_OLDEST_CREATED_AT_SQL: &str = "SELECT MIN(created_at) FROM messages";
const ARCHIVE_NEWEST_CREATED_AT_SQL: &str = "SELECT MAX(created_at) FROM messages";
const ARCHIVE_HIGH_WATER_SQL: &str = "SELECT created_at, hash FROM messages
     WHERE created_at = (SELECT MAX(created_at) FROM messages)
     ORDER BY hash DESC
     LIMIT 1";
const ARCHIVE_LEGACY_CURSOR_SQL: &str = "SELECT created_at, hash FROM messages
     WHERE created_at >= ?1
     ORDER BY created_at ASC, hash ASC
     LIMIT 1";
const ARCHIVE_REPLAY_AFTER_CURSOR_SQL: &str = "SELECT hash, payload, created_at FROM messages
     WHERE (created_at > ?1 OR (created_at = ?1 AND hash > ?2))
       AND (created_at < ?3 OR (created_at = ?3 AND hash <= ?4))
     ORDER BY created_at ASC, hash ASC
     LIMIT ?5";
const ARCHIVE_REPLAY_SINCE_SQL: &str = "SELECT hash, payload, created_at FROM messages
     WHERE created_at >= ?1
       AND (created_at < ?2 OR (created_at = ?2 AND hash <= ?3))
     ORDER BY created_at ASC, hash ASC
     LIMIT ?4";
const ARCHIVE_RECONCILIATION_SQL: &str = "SELECT hash, payload, created_at FROM messages
     WHERE created_at > ?1 OR (created_at = ?1 AND hash > ?2)
     ORDER BY created_at ASC, hash ASC
     LIMIT 1000";

#[derive(Debug, serde::Deserialize)]
struct GossipNotification {
    #[allow(dead_code)]
    version: String,
    #[allow(dead_code)]
    sender: String,
    #[allow(dead_code)]
    medium: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    iris: Option<Vec<String>>,
    #[allow(dead_code)]
    signature: Option<String>,
    #[allow(dead_code)]
    sig_status: Option<String>,
    #[serde(default)]
    timestamp: Option<u64>,
}

impl GossipNotification {
    fn all_urls(&self) -> Vec<&str> {
        self.iris
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(String::as_str)
            .collect()
    }

    fn effective_timestamp(&self) -> u64 {
        self.timestamp.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
        })
    }
}

fn should_accept(msg: &GossipNotification) -> bool {
    // Accept all notifications - the parser will verify podcast:medium
    // Only reject newValueBlock (payment-only events)
    msg.reason.as_deref() != Some("newValueBlock")
}

/// Archive cursor stored as a `(created_at, hash)` pair for stable replay
/// ordering even when multiple messages share the same `created_at` value.
#[derive(Debug, Clone)]
struct ArchiveCursor {
    created_at: i64,
    hash: String,
}

struct ProgressStore {
    conn: Connection,
    groups: crate::node_mediums::NodeMediums,
}

impl ProgressStore {
    #[cfg(test)]
    fn open(path: &str) -> Self {
        Self::open_with_groups(path, crate::node_mediums::NodeMediums::default_node())
    }

    fn open_with_groups(path: &str, groups: crate::node_mediums::NodeMediums) -> Self {
        if let Some(parent) = std::path::Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).unwrap_or_else(|e| {
                panic!(
                    "failed to create gossip state directory {}: {e}",
                    parent.display()
                )
            });
        }

        let conn = Connection::open(path).expect("failed to open gossip state DB");
        conn.pragma_update(None, "journal_mode", "MEMORY")
            .expect("failed to set gossip state journal mode");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS gossip_progress (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS gossip_feed_memory (
                feed_url           TEXT PRIMARY KEY,
                fetch_http_status  INTEGER,
                fetch_outcome      TEXT NOT NULL,
                outcome_reason     TEXT,
                raw_medium         TEXT,
                parsed_feed_guid   TEXT,
                attempt_duration_ms INTEGER NOT NULL DEFAULT 0,
                first_attempted_at INTEGER NOT NULL,
                last_attempted_at  INTEGER NOT NULL,
                attempt_count      INTEGER NOT NULL DEFAULT 1
            )",
        )
        .expect("failed to create gossip state tables");

        ProgressStore { conn, groups }
    }

    fn get_last_timestamp(&self) -> Option<u64> {
        self.conn
            .query_row(
                "SELECT value FROM gossip_progress WHERE key = 'last_seen_timestamp'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()
            .and_then(|v| v.parse().ok())
    }

    fn set_last_timestamp(&self, timestamp: u64) {
        let result = self.conn.execute(
            "INSERT OR REPLACE INTO gossip_progress (key, value) VALUES ('last_seen_timestamp', ?1)",
            params![timestamp.to_string()],
        );
        if let Err(e) = result {
            eprintln!("gossip: WARNING: failed to persist cursor at timestamp={timestamp}: {e}");
        }
    }

    fn get_archive_cursor(&self) -> Option<ArchiveCursor> {
        let created_at: i64 = self
            .conn
            .query_row(
                "SELECT value FROM gossip_progress WHERE key = 'archive_cursor_created_at'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()
            .and_then(|v| v.parse().ok())?;
        let hash: String = self
            .conn
            .query_row(
                "SELECT value FROM gossip_progress WHERE key = 'archive_cursor_hash'",
                [],
                |row| row.get::<_, String>(0),
            )
            .ok()?;
        Some(ArchiveCursor { created_at, hash })
    }

    fn set_archive_cursor(&self, cursor: &ArchiveCursor) {
        let result = self
            .conn
            .execute(
                "INSERT OR REPLACE INTO gossip_progress (key, value) VALUES ('archive_cursor_created_at', ?1)",
                rusqlite::params![cursor.created_at],
            )
            .and_then(|_| {
                self.conn.execute(
                    "INSERT OR REPLACE INTO gossip_progress (key, value) VALUES ('archive_cursor_hash', ?1)",
                    rusqlite::params![cursor.hash],
                )
            });
        if let Err(e) = result {
            eprintln!(
                "gossip: WARNING: failed to persist archive cursor at ({}, {}): {e}",
                cursor.created_at, cursor.hash
            );
        }
    }

    /// Migrate legacy `last_seen_timestamp` to an archive cursor by looking up
    /// the first matching row in `archive.db`. Returns the migrated cursor if
    /// successful, or `None` if migration is not applicable.
    fn migrate_legacy_cursor(&self, archive_conn: &Connection) -> Option<ArchiveCursor> {
        let timestamp = self.get_last_timestamp()?;
        if self.get_archive_cursor().is_some() {
            return None;
        }

        let ts_i64 = i64::try_from(timestamp).unwrap_or(i64::MAX);
        let cursor = archive_conn
            .query_row(ARCHIVE_LEGACY_CURSOR_SQL, params![ts_i64], |row| {
                Ok(ArchiveCursor {
                    created_at: row.get(0)?,
                    hash: row.get(1)?,
                })
            })
            .ok()?;

        self.set_archive_cursor(&cursor);
        let _ = self.conn.execute(
            "DELETE FROM gossip_progress WHERE key = 'last_seen_timestamp'",
            [],
        );
        eprintln!(
            "gossip: migrated legacy cursor timestamp={timestamp} to archive cursor ({}, {})",
            cursor.created_at, cursor.hash
        );
        Some(cursor)
    }

    fn upsert_feed_memory(&self, url: &str, report: &CrawlReport, duration_ms: i64) {
        let now = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap_or(i64::MAX);
        let result = self.conn.execute(
            "INSERT INTO gossip_feed_memory (
                feed_url, fetch_http_status, fetch_outcome, outcome_reason,
                raw_medium, parsed_feed_guid, attempt_duration_ms,
                first_attempted_at, last_attempted_at, attempt_count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, 1)
            ON CONFLICT(feed_url) DO UPDATE SET
                fetch_http_status = excluded.fetch_http_status,
                fetch_outcome = excluded.fetch_outcome,
                outcome_reason = excluded.outcome_reason,
                raw_medium = excluded.raw_medium,
                parsed_feed_guid = excluded.parsed_feed_guid,
                attempt_duration_ms = excluded.attempt_duration_ms,
                last_attempted_at = excluded.last_attempted_at,
                attempt_count = attempt_count + 1",
            params![
                url,
                report.fetch_http_status.map(i64::from),
                report.kept_label(),
                report.kept_reason(),
                report.raw_medium.as_deref(),
                report.parsed_feed_guid.as_deref(),
                duration_ms,
                now,
            ],
        );
        if let Err(e) = result {
            eprintln!("gossip: WARNING: failed to upsert feed memory for {url}: {e}");
        }
    }

    /// Check if a feed should be skipped based on prior crawl results.
    /// Returns the skip reason if the feed is known irrelevant, or `None` to proceed.
    fn should_skip_feed(&self, url: &str, skip_ttl_days: Option<u64>) -> Option<String> {
        let row = self
            .conn
            .query_row(
                "SELECT fetch_http_status, fetch_outcome, outcome_reason, raw_medium, last_attempted_at
                 FROM gossip_feed_memory WHERE feed_url = ?1",
                params![url],
                |row| {
                    Ok((
                        row.get::<_, Option<i64>>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, i64>(4)?,
                    ))
                },
            )
            .ok()?;

        let (http_status, outcome, reason, medium, last_attempted) = row;

        // `stophammer` ADR 0121 §4: no skip applies while the node waits for
        // a second report of a body that does not parse.
        if crate::feed_skip::is_retire_pending(reason.as_deref()) {
            return None;
        }

        // Check TTL expiry — if set and expired, re-evaluate
        if let Some(ttl_days) = skip_ttl_days {
            let now = i64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
            )
            .unwrap_or(i64::MAX);
            let ttl_secs = i64::try_from(ttl_days)
                .unwrap_or(i64::MAX)
                .saturating_mul(86400);
            if now - last_attempted > ttl_secs {
                return None;
            }
        }

        // Skip if HTTP 200 and the medium is outside the index
        // (`stophammer` ADR 0060 §5).
        if http_status == Some(200)
            && let Some(ref m) = medium
            && !is_index_medium(m, &self.groups)
        {
            return Some(format!("known non-music medium: {m}"));
        }

        // Skip if medium-gate rejection (includes absent podcast:medium),
        // except for a publisher feed (`stophammer` ADR 0101 §4).
        let age_secs = i64::try_from(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs(),
        )
        .unwrap_or(i64::MAX)
        .saturating_sub(last_attempted);
        prior_medium_gate_skip(
            &outcome,
            reason.as_deref(),
            medium.as_deref(),
            &self.groups,
            age_secs,
        )
    }
}

#[derive(Default)]
struct GossipCounters {
    notifications_seen: u64,
    notifications_accepted: u64,
    notifications_filtered: u64,
    urls_seen: u64,
    urls_launched: u64,
    urls_dedup_skipped: u64,
    urls_feed_memory_skipped: u64,
    /// Follow fetches launched for a publisher link (ADR 0049 §2,
    /// `stophammer` repository), at any level. Never counts a URL from a
    /// notification.
    follow_fetches_launched: u64,
    /// Follow URLs the follow queue dropped, past its limit (ADR 0054 §3,
    /// `stophammer` repository).
    follow_urls_dropped: u64,
}

/// Maximum bytes buffered in a single SSE line before it is discarded.
/// Protects against a misbehaving source that never emits newlines.
const SSE_MAX_LINE_BYTES: usize = 1024 * 1024; // 1 MiB

#[derive(Default)]
struct SseParser {
    line_buffer: String,
    event_data: String,
    in_event: bool,
}

impl SseParser {
    fn push_chunk(&mut self, text: &str) -> Vec<String> {
        self.line_buffer.push_str(text);

        // Guard against unbounded growth when the source sends no newlines.
        if self.line_buffer.len() > SSE_MAX_LINE_BYTES {
            eprintln!(
                "gossip: WARNING: SSE line buffer exceeded {SSE_MAX_LINE_BYTES} bytes without a newline; discarding buffer",
            );
            self.line_buffer.clear();
            self.event_data.clear();
            self.in_event = false;
            return Vec::new();
        }

        let mut completed_events = Vec::new();

        while let Some(newline_idx) = self.line_buffer.find('\n') {
            let mut line = self.line_buffer[..newline_idx].to_string();
            if line.ends_with('\r') {
                line.pop();
            }
            self.line_buffer.drain(..=newline_idx);

            if line.starts_with("event:") {
                let event_type = line.trim_start_matches("event:").trim();
                self.in_event = event_type == "podping";
            } else if line.starts_with("data:") && self.in_event {
                let data = line.trim_start_matches("data:").trim();
                if !self.event_data.is_empty() {
                    self.event_data.push('\n');
                }
                self.event_data.push_str(data);
            } else if line.is_empty() {
                if self.in_event && !self.event_data.is_empty() {
                    completed_events.push(std::mem::take(&mut self.event_data));
                } else {
                    self.event_data.clear();
                }
                self.in_event = false;
            }
        }

        completed_events
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "gossip notification processing requires many shared resources"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the crawl task holds its URL through the window of ADR 0062, and a helper would take the same 16 shared resources"
)]
async fn process_notification_urls(
    notification: &GossipNotification,
    counters: &mut GossipCounters,
    dedup: &Arc<Mutex<Dedup>>,
    client: &Arc<Client>,
    config: &Arc<CrawlConfig>,
    sem: &Arc<Semaphore>,
    host_throttle: &Arc<HostThrottle>,
    follow_sem: &Arc<Semaphore>,
    follow_launches: &Arc<FollowQueueLimit>,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: &FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    audit_tx: Option<&mpsc::Sender<ImportAuditCommand>>,
) {
    if !should_accept(notification) {
        counters.notifications_filtered += 1;
        return;
    }
    counters.notifications_accepted += 1;

    // ADR 0062 §4 (`stophammer` repository): a live notification is not
    // delayed by the window of its URL.
    let live = matches!(notification.reason.as_deref(), Some("live" | "liveEnd"));

    for url in notification.all_urls() {
        counters.urls_seen += 1;

        if skip_known_non_music {
            let groups = progress.lock().unwrap().groups.clone();
            // Check shared cross-mode skip DB first
            if let Some(reason) =
                skip_db
                    .lock()
                    .unwrap()
                    .should_skip_for_groups(url, skip_ttl_days, &groups)
            {
                counters.urls_feed_memory_skipped += 1;
                if !quiet {
                    eprintln!("  skipped (shared: {reason}): {url}");
                }
                continue;
            }

            // Then check mode-specific feed memory
            if let Some(reason) = progress
                .lock()
                .unwrap()
                .should_skip_feed(url, skip_ttl_days)
            {
                counters.urls_feed_memory_skipped += 1;
                if !quiet {
                    eprintln!("  skipped ({reason}): {url}");
                }
                continue;
            }
        }

        // ADR 0062 §1 (`stophammer` repository): the skip checks run first,
        // so a skipped URL does not change its window. A podping inside the
        // window of its URL is merged into the crawl of the owner, and never
        // dropped.
        let decision = dedup
            .lock()
            .await
            .pings
            .on_ping(url, live, std::time::Instant::now());
        if decision == PingDecision::Merged {
            counters.urls_dedup_skipped += 1;
            continue;
        }

        counters.urls_launched += 1;

        let url = url.to_string();
        let client = Arc::clone(client);
        let config = Arc::clone(config);
        let sem = Arc::clone(sem);
        let host_throttle = Arc::clone(host_throttle);
        let follow_sem = Arc::clone(follow_sem);
        let follow_launches = Arc::clone(follow_launches);
        let dedup = Arc::clone(dedup);
        let progress = Arc::clone(progress);
        let skip_db = Arc::clone(skip_db);
        let cache = Arc::clone(cache);
        let audit_tx = audit_tx.cloned();

        // ADR 0062 (`stophammer` repository): this task owns the URL until
        // its window closes. It crawls once more when a podping set the
        // pending mark, and at once for a live podping.
        tokio::spawn(async move {
            let mut keep_window = false;
            loop {
                let window_start = std::time::Instant::now();
                // `report` carries `raw_xml` and the full parsed feed. It must
                // drop before the window sleep below: a replay of the archive
                // starts thousands of these tasks in minutes, and each held its
                // feed body through a wall-clock window until the host ran out
                // of memory (stophammer ADR 0062). This block gives back only
                // what the rest of the task needs, so `report` drops at its end.
                let (changed, follow) = {
                    let permit = sem.acquire().await.expect("semaphore closed");
                    let start = Instant::now();
                    let report = crawl_feed_report(&client, &url, &config, Some(&cache)).await;
                    drop(permit);
                    let duration_ms =
                        i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);
                    let changed = matches!(report.outcome, CrawlOutcome::Accepted { .. });

                    // ADR 0049 §2 (`stophammer` repository): read the follow URLs
                    // as soon as the report arrives. The notification crawl is
                    // `FollowLevel::Input`.
                    let follow = report_follow_urls(&report, FollowLevel::Input);

                    if !(quiet && report.outcome.is_medium_rejection()) {
                        eprintln!("  {}: {url}", report.outcome);
                    }
                    if report.wasted_200 {
                        // ADR 0072 §6 (`stophammer` repository): prints
                        // even in a quiet pass, so an operator can still
                        // see a host that sends a validator which does not
                        // match its own body.
                        let host = host_key(&url).unwrap_or_else(|| "(none)".to_string());
                        eprintln!("  wasted_200: {host} {url}");
                    }

                    if let Some(ref tx) = audit_tx {
                        let fetched_at = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .unwrap()
                            .as_secs();
                        let fetched_at_i64 =
                            i64::try_from(fetched_at).expect("unix timestamp fits i64");
                        if let Some(audit_row) = build_audit_row_from_url(
                            &url,
                            &report,
                            fetched_at_i64,
                            &progress.lock().unwrap().groups,
                        ) {
                            enqueue_import_audit(tx, audit_row);
                        }
                    }

                    skip_db
                        .lock()
                        .unwrap()
                        .record_outcome(&url, &report, "gossip");
                    progress
                        .lock()
                        .unwrap()
                        .upsert_feed_memory(&url, &report, duration_ms);

                    (changed, follow)
                };

                // A fetch of one of these URLs is a level-1 follow fetch
                // (task 010b): `FollowLevel::Publisher`. It gives its own
                // links only when it parses as a publisher feed.
                spawn_follow_fetches(
                    follow,
                    FollowLevel::Publisher,
                    &client,
                    &config,
                    &dedup,
                    &follow_sem,
                    &host_throttle,
                    &follow_launches,
                    &progress,
                    &skip_db,
                    &cache,
                    skip_known_non_music,
                    skip_ttl_days,
                    quiet,
                )
                .await;

                let (until, live_signal) =
                    dedup
                        .lock()
                        .await
                        .pings
                        .finish_crawl(&url, changed, window_start, keep_window);
                tokio::select! {
                    () = tokio::time::sleep_until(tokio::time::Instant::from_std(until)) => {
                        if !dedup.lock().await.pings.end_window(&url) {
                            break;
                        }
                        keep_window = false;
                    }
                    () = live_signal.notified() => {
                        dedup.lock().await.pings.clear_pending(&url);
                        keep_window = true;
                    }
                }
            }
        });
    }
}

/// Spawns a follow fetch for each URL in `follow`, at `level`, that passes
/// [`should_launch_follow_url`] (ADR 0049 §2, `stophammer` repository).
///
/// A notification fetch's own task calls this at [`FollowLevel::Publisher`]
/// when its `CrawlReport` is done (task 012). A [`FollowLevel::Publisher`]
/// fetch that itself parses as a publisher feed calls this again, at
/// [`FollowLevel::Listed`], for its own `medium="music"` links (task 010b).
/// This function never receives [`FollowLevel::Input`]: that level names
/// the notification crawl itself, which is not a follow fetch.
///
/// Admits each launch, at any level, into `follow_launches` (`stophammer`
/// ADR 0054 §3). Past that queue's limit, a follow URL is dropped instead of
/// spawned, and `follow_launches` counts the drop.
///
/// This function returns a boxed future. It is not an `async fn`. The
/// reason: [`run_follow_fetch`] calls this function, and this function
/// spawns [`run_follow_fetch`]. Two `async fn` items with that cycle
/// would each get an opaque return type that refers to the other. The
/// compiler cannot check the `Send` auto trait on such a cycle. A boxed,
/// type-erased future breaks it.
#[expect(
    clippy::too_many_arguments,
    reason = "a follow fetch needs the same shared resources as a notification fetch, plus the resources to spawn its own level-2 fetches"
)]
fn spawn_follow_fetches<'a>(
    follow: Vec<String>,
    level: FollowLevel,
    client: &'a Arc<Client>,
    config: &'a Arc<CrawlConfig>,
    dedup: &'a Arc<Mutex<Dedup>>,
    follow_sem: &'a Arc<Semaphore>,
    host_throttle: &'a Arc<HostThrottle>,
    follow_launches: &'a Arc<FollowQueueLimit>,
    progress: &'a Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: &'a Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: &'a FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let read_skip = follow_reads_skip(level, skip_known_non_music);
        for follow_url in follow {
            let launch = should_launch_follow_url(
                &follow_url,
                dedup,
                skip_db,
                progress,
                read_skip,
                skip_ttl_days,
                quiet,
            )
            .await;
            if !launch {
                continue;
            }

            // `stophammer` ADR 0054 §3: the follow queue of one pass holds
            // at most `MAX_FOLLOW_QUEUE_URLS` URLs, in total. Past that, a
            // new follow URL is dropped here, and never fetched.
            if !follow_launches.try_admit() {
                continue;
            }

            match level {
                FollowLevel::Publisher => {
                    tokio::spawn(run_follow_fetch(
                        follow_url,
                        Arc::clone(client),
                        Arc::clone(config),
                        Arc::clone(dedup),
                        Arc::clone(follow_sem),
                        Arc::clone(host_throttle),
                        Arc::clone(follow_launches),
                        Arc::clone(progress),
                        Arc::clone(skip_db),
                        Arc::clone(cache),
                        skip_known_non_music,
                        skip_ttl_days,
                        quiet,
                    ));
                }
                FollowLevel::Listed => {
                    tokio::spawn(run_leaf_follow_fetch(
                        follow_url,
                        Arc::clone(client),
                        Arc::clone(config),
                        Arc::clone(follow_sem),
                        Arc::clone(host_throttle),
                        Arc::clone(progress),
                        Arc::clone(skip_db),
                        Arc::clone(cache),
                        quiet,
                    ));
                }
                FollowLevel::Input => unreachable!(
                    "spawn_follow_fetches is called only for a follow fetch's own level; \
                     FollowLevel::Input names the notification crawl, never a follow fetch"
                ),
            }
        }
    })
}

/// Decides whether a follow URL should be fetched (ADR 0049 §2, `stophammer`
/// repository).
///
/// Gives `true` when a follow URL at `level` reads the skip stores.
///
/// A follow from the publisher reference of a music feed does not read the
/// skip (`stophammer` ADR 0110 §9.4). A new music feed can name a publisher
/// feed that the node refused before. A notification of a publisher feed
/// also gives its listed feeds at this level, so those follows also do not
/// read the skip.
fn follow_reads_skip(level: FollowLevel, skip_known_non_music: bool) -> bool {
    skip_known_non_music && level != FollowLevel::Publisher
}

/// Applies the same dedup and skip checks that a notification URL gets in
/// [`process_notification_urls`]: the dedup store, the shared cross-mode
/// skip database, and the mode-specific feed memory. Gives `false`, and
/// prints a skip message unless `quiet`, for a URL that any of the three
/// checks refuses.
async fn should_launch_follow_url(
    url: &str,
    dedup: &Arc<Mutex<Dedup>>,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
) -> bool {
    if !dedup.lock().await.should_process(url) {
        return false;
    }

    if skip_known_non_music {
        let groups = progress.lock().unwrap().groups.clone();
        if let Some(reason) =
            skip_db
                .lock()
                .unwrap()
                .should_skip_for_groups(url, skip_ttl_days, &groups)
        {
            if !quiet {
                eprintln!("  skipped follow (shared: {reason}): {url}");
            }
            return false;
        }

        if let Some(reason) = progress
            .lock()
            .unwrap()
            .should_skip_feed(url, skip_ttl_days)
        {
            if !quiet {
                eprintln!("  skipped follow ({reason}): {url}");
            }
            return false;
        }
    }

    true
}

/// Fetches one follow URL at [`FollowLevel::Publisher`] (ADR 0049 §2,
/// `stophammer` repository) — a level-1 follow fetch (task 012).
///
/// Acquires a permit from `follow_sem`, its own `Semaphore`, not the
/// notification `Semaphore`. Then it waits for the host throttle, then it
/// calls [`crawl_feed_report`]. It records the outcome through
/// [`record_follow_outcome`], as a notification fetch does.
///
/// The report can be `Accepted` or `NoChange`, and parse as a publisher
/// feed. Then it reads the feed's `medium="music"` links. For each one it
/// spawns a [`FollowLevel::Listed`] fetch, through
/// [`run_leaf_follow_fetch`] (task 010b). Otherwise the walk stops here.
///
/// A second semaphore stops a slow run of follow fetches from holding a
/// notification permit for minutes. A Wavlake publisher feed can name
/// more than one hundred albums. The host throttle passes one fetch each
/// `host_delay_ms`, so such a run takes minutes. Without its own
/// semaphore, that run would delay real-time notification crawls.
#[expect(
    clippy::too_many_arguments,
    reason = "a follow fetch needs the same shared resources as a notification fetch, plus the resources to spawn its own level-2 fetches"
)]
async fn run_follow_fetch(
    url: String,
    client: Arc<Client>,
    config: Arc<CrawlConfig>,
    dedup: Arc<Mutex<Dedup>>,
    follow_sem: Arc<Semaphore>,
    host_throttle: Arc<HostThrottle>,
    follow_launches: Arc<FollowQueueLimit>,
    progress: Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
) {
    let _permit = follow_sem.acquire().await.expect("semaphore closed");
    let lease = host_throttle.acquire(&url).await;
    let start = Instant::now();
    let report = crawl_feed_report(&client, &url, &config, Some(&cache)).await;
    host_throttle.release(&lease, &report, Duration::ZERO).await;
    let duration_ms = i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);

    // ADR 0049 §2 (`stophammer` repository): read the level-2 follow URLs
    // before `record_follow_outcome` is called. A notification fetch
    // reads its own follow URLs the same way, before its report is set
    // aside.
    let listed = report_follow_urls(&report, FollowLevel::Publisher);

    record_follow_outcome(&url, &report, duration_ms, quiet, &skip_db, &progress);

    if listed.is_empty() {
        return;
    }

    spawn_follow_fetches(
        listed,
        FollowLevel::Listed,
        &client,
        &config,
        &dedup,
        &follow_sem,
        &host_throttle,
        &follow_launches,
        &progress,
        &skip_db,
        &cache,
        skip_known_non_music,
        skip_ttl_days,
        quiet,
    )
    .await;
}

/// Fetches one follow URL at [`FollowLevel::Listed`] (ADR 0049 §2,
/// `stophammer` repository) — a level-2 follow fetch (task 010b). A
/// level-1 fetch's publisher feed listed this URL as an album.
///
/// Acquires a permit from `follow_sem`, waits for the host throttle, calls
/// [`crawl_feed_report`], and records the outcome through
/// [`record_follow_outcome`], exactly as [`run_follow_fetch`] does. It has
/// no `dedup` or `follow_launches` parameter, so it has no way to reach
/// [`spawn_follow_fetches`]. The walk stops here (ADR 0049 §2 step 3), the
/// same way [`record_follow_outcome`] never reads a report's parsed feed.
#[expect(
    clippy::too_many_arguments,
    reason = "a follow fetch needs the same shared resources as a notification fetch"
)]
async fn run_leaf_follow_fetch(
    url: String,
    client: Arc<Client>,
    config: Arc<CrawlConfig>,
    follow_sem: Arc<Semaphore>,
    host_throttle: Arc<HostThrottle>,
    progress: Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: FeedCache,
    quiet: bool,
) {
    let _permit = follow_sem.acquire().await.expect("semaphore closed");
    let lease = host_throttle.acquire(&url).await;
    let start = Instant::now();
    let report = crawl_feed_report(&client, &url, &config, Some(&cache)).await;
    host_throttle.release(&lease, &report, Duration::ZERO).await;
    let duration_ms = i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);

    record_follow_outcome(&url, &report, duration_ms, quiet, &skip_db, &progress);
}

/// Records a follow fetch's `report` in `skip_db` and the progress store,
/// exactly as a notification fetch records its own report.
///
/// Never reads `report.parsed_feed`. It plays no part in the decision
/// whether the walk reaches another level (ADR 0049 §2, `stophammer`
/// repository). [`run_follow_fetch`] reads the level-2 follow URLs
/// itself, before this function is called.
fn record_follow_outcome(
    url: &str,
    report: &CrawlReport,
    duration_ms: i64,
    quiet: bool,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
) {
    if !(quiet && report.outcome.is_medium_rejection()) {
        eprintln!("  follow {}: {url}", report.outcome);
    }
    if report.wasted_200 {
        // ADR 0072 §6 (`stophammer` repository): prints even in a quiet
        // pass, the same as the notification crawl's own wasted-200 line.
        let host = host_key(url).unwrap_or_else(|| "(none)".to_string());
        eprintln!("  wasted_200: {host} {url}");
    }

    skip_db
        .lock()
        .unwrap()
        .record_outcome(url, report, "gossip");
    progress
        .lock()
        .unwrap()
        .upsert_feed_memory(url, report, duration_ms);
}

/// Validate that `archive.db` has the expected `messages(hash, payload, created_at)` schema.
fn validate_archive_schema(conn: &Connection) -> Result<(), String> {
    let mut stmt = conn
        .prepare("PRAGMA table_info(messages)")
        .map_err(|e| format!("failed to query archive schema: {e}"))?;

    let columns: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(|e| format!("failed to read archive schema: {e}"))?
        .filter_map(Result::ok)
        .collect();

    if columns.is_empty() {
        return Err("archive.db has no 'messages' table".to_string());
    }

    for required in ["hash", "payload", "created_at"] {
        if !columns.iter().any(|c| c == required) {
            return Err(format!(
                "archive.db 'messages' table missing required column '{required}'"
            ));
        }
    }

    // One row is sufficient. A count reads each row of a large archive at
    // each start.
    let has_rows: bool = conn
        .query_row(ARCHIVE_HAS_ROWS_SQL, [], |row| row.get(0))
        .map_err(|e| format!("failed to read archive messages: {e}"))?;
    if !has_rows {
        return Err("archive.db 'messages' table is empty".to_string());
    }

    Ok(())
}

/// Return the newest `(created_at, hash)` row in the archive.
fn get_archive_high_water_mark(conn: &Connection) -> Option<ArchiveCursor> {
    conn.query_row(ARCHIVE_HIGH_WATER_SQL, [], |row| {
        Ok(ArchiveCursor {
            created_at: row.get(0)?,
            hash: row.get(1)?,
        })
    })
    .ok()
}

/// Return the `created_at` of the newest row in the archive.
fn get_archive_newest_created_at(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row(ARCHIVE_NEWEST_CREATED_AT_SQL, [], |row| row.get(0))
}

/// Return the `created_at` of the oldest row in the archive.
fn get_archive_oldest_created_at(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    conn.query_row(ARCHIVE_OLDEST_CREATED_AT_SQL, [], |row| row.get(0))
}

/// Fail-closed check: is the stored archive cursor still within the retained archive window?
fn check_archive_continuity(conn: &Connection, cursor: &ArchiveCursor) -> Result<(), String> {
    let min_created_at = get_archive_oldest_created_at(conn)
        .map_err(|e| format!("failed to query archive min created_at: {e}"))?
        .ok_or("archive.db 'messages' table has no created_at value")?;

    if cursor.created_at < min_created_at {
        return Err(format!(
            "archive gap: cursor created_at={} is older than the oldest retained row \
             created_at={} ({} seconds of notifications may be lost). \
             Remove gossip_state.db to re-bootstrap from the oldest archive row.",
            cursor.created_at,
            min_created_at,
            min_created_at - cursor.created_at,
        ));
    }
    Ok(())
}

/// A single row from the archive replay query, carrying the cursor position.
struct ArchiveMessage {
    created_at: i64,
    hash: String,
    payload: Vec<u8>,
}

fn collect_archive_messages(
    rows: rusqlite::MappedRows<
        '_,
        impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<ArchiveMessage>,
    >,
) -> Vec<ArchiveMessage> {
    let mut messages = Vec::new();
    for row in rows {
        match row {
            Ok(message) => messages.push(message),
            Err(e) => {
                eprintln!("gossip: WARNING: failed to decode archive row: {e}");
            }
        }
    }
    messages
}

#[expect(
    clippy::too_many_arguments,
    reason = "archive replay requires many shared resources"
)]
#[allow(
    clippy::too_many_lines,
    reason = "archive replay threads through shared clients, counters, progress, and output policy"
)]
async fn replay_from_archive(
    archive_path: &str,
    cursor: Option<&ArchiveCursor>,
    since: u64,
    high_water: &ArchiveCursor,
    dedup: &Arc<Mutex<Dedup>>,
    client: &Arc<Client>,
    config: &Arc<CrawlConfig>,
    sem: &Arc<Semaphore>,
    host_throttle: &Arc<HostThrottle>,
    follow_sem: &Arc<Semaphore>,
    concurrency: usize,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: &FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    audit_tx: Option<&mpsc::Sender<ImportAuditCommand>>,
) -> GossipCounters {
    let follow_launches = Arc::new(FollowQueueLimit::new(MAX_FOLLOW_QUEUE_URLS));
    let conn = match Connection::open_with_flags(
        archive_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("gossip: ERROR: failed to open archive db: {e}");
            return GossipCounters::default();
        }
    };

    if let Err(e) = validate_archive_schema(&conn) {
        eprintln!("gossip: ERROR: archive schema validation failed: {e}");
        return GossipCounters::default();
    }

    eprintln!(
        "gossip: replaying archive in batches of {ARCHIVE_REPLAY_BATCH_SIZE} \
         (high-water: ({}, {}))",
        high_water.created_at, high_water.hash,
    );

    let mut total_counters = GossipCounters::default();
    let mut current_cursor: Option<ArchiveCursor> = cursor.cloned();
    let since_i64 = i64::try_from(since).unwrap_or(i64::MAX);
    let limit = i64::try_from(ARCHIVE_REPLAY_BATCH_SIZE).unwrap_or(i64::MAX);
    let mut batch_number = 0u64;

    loop {
        let messages: Vec<ArchiveMessage> = if let Some(ref cur) = current_cursor {
            let mut stmt = match conn.prepare(ARCHIVE_REPLAY_AFTER_CURSOR_SQL) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("gossip: ERROR: failed to prepare cursor batch query: {e}");
                    break;
                }
            };
            match stmt.query_map(
                params![
                    cur.created_at,
                    cur.hash,
                    high_water.created_at,
                    high_water.hash,
                    limit,
                ],
                |row| {
                    Ok(ArchiveMessage {
                        hash: row.get(0)?,
                        payload: row.get::<_, Vec<u8>>(1)?,
                        created_at: row.get(2)?,
                    })
                },
            ) {
                Ok(rows) => collect_archive_messages(rows),
                Err(e) => {
                    eprintln!("gossip: ERROR: failed to query archive batch: {e}");
                    break;
                }
            }
        } else {
            let mut stmt = match conn.prepare(ARCHIVE_REPLAY_SINCE_SQL) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("gossip: ERROR: failed to prepare since batch query: {e}");
                    break;
                }
            };
            match stmt.query_map(
                params![since_i64, high_water.created_at, high_water.hash, limit],
                |row| {
                    Ok(ArchiveMessage {
                        hash: row.get(0)?,
                        payload: row.get::<_, Vec<u8>>(1)?,
                        created_at: row.get(2)?,
                    })
                },
            ) {
                Ok(rows) => collect_archive_messages(rows),
                Err(e) => {
                    eprintln!("gossip: ERROR: failed to query archive batch: {e}");
                    break;
                }
            }
        };

        if messages.is_empty() {
            break;
        }

        let batch_count = messages.len();
        batch_number += 1;
        let pre_launched = total_counters.urls_launched;
        let pre_skipped =
            total_counters.urls_dedup_skipped + total_counters.urls_feed_memory_skipped;

        for msg in &messages {
            let notif: GossipNotification = match serde_json::from_slice(&msg.payload) {
                Ok(n) => n,
                Err(_) => continue,
            };

            total_counters.notifications_seen += 1;
            current_cursor = Some(ArchiveCursor {
                created_at: msg.created_at,
                hash: msg.hash.clone(),
            });

            process_notification_urls(
                &notif,
                &mut total_counters,
                dedup,
                client,
                config,
                sem,
                host_throttle,
                follow_sem,
                &follow_launches,
                progress,
                skip_db,
                cache,
                skip_known_non_music,
                skip_ttl_days,
                quiet,
                audit_tx,
            )
            .await;
        }

        // Drain: wait for all in-flight crawl tasks to complete before next batch
        let drain = sem
            .acquire_many(u32::try_from(concurrency).expect("concurrency fits u32"))
            .await
            .expect("semaphore closed");
        drop(drain);

        // Persist cursor after each batch for resume granularity
        if let Some(ref cur) = current_cursor {
            progress.lock().unwrap().set_archive_cursor(cur);
        }

        let batch_launched = total_counters.urls_launched - pre_launched;
        let batch_skipped = (total_counters.urls_dedup_skipped
            + total_counters.urls_feed_memory_skipped)
            - pre_skipped;
        eprintln!(
            "gossip: replay batch {batch_number}: {batch_count} notifications, \
             launched={batch_launched}, skipped={batch_skipped}",
        );

        if batch_count < ARCHIVE_REPLAY_BATCH_SIZE {
            break;
        }
    }

    total_counters.follow_fetches_launched =
        u64::try_from(follow_launches.admitted()).unwrap_or(u64::MAX);
    total_counters.follow_urls_dropped =
        u64::try_from(follow_launches.dropped()).unwrap_or(u64::MAX);

    eprintln!(
        "gossip: replay complete ({batch_number} batches): seen={} accepted={} filtered={} \
         urls_seen={} launched={} merged={} memory_skipped={} follow_launched={} \
         follow_dropped={}",
        total_counters.notifications_seen,
        total_counters.notifications_accepted,
        total_counters.notifications_filtered,
        total_counters.urls_seen,
        total_counters.urls_launched,
        total_counters.urls_dedup_skipped,
        total_counters.urls_feed_memory_skipped,
        total_counters.follow_fetches_launched,
        total_counters.follow_urls_dropped,
    );

    total_counters
}

#[expect(
    clippy::too_many_arguments,
    reason = "SSE streaming requires many shared resources"
)]
async fn stream_sse_events(
    sse_url: &str,
    dedup: &Arc<Mutex<Dedup>>,
    client: &Arc<Client>,
    config: &Arc<CrawlConfig>,
    sem: &Arc<Semaphore>,
    host_throttle: &Arc<HostThrottle>,
    follow_sem: &Arc<Semaphore>,
    follow_launches: &Arc<FollowQueueLimit>,
    counters: &mut GossipCounters,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: &FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    audit_tx: Option<&mpsc::Sender<ImportAuditCommand>>,
) -> Result<(), String> {
    eprintln!("gossip: connecting to SSE at {sse_url}");

    let async_client = create_sse_client();
    let response = async_client
        .get(sse_url)
        .header("Accept", "text/event-stream")
        .send()
        .await
        .map_err(|e| format!("failed to connect to SSE: {e}"))?;

    if !response.status().is_success() {
        return Err(format!("SSE endpoint returned {}", response.status()));
    }

    eprintln!("gossip: connected, streaming events...");

    let stream = response.bytes_stream();
    futures_util::pin_mut!(stream);

    let mut parser = SseParser::default();

    loop {
        let chunk = match tokio::time::timeout(Duration::from_secs(120), stream.next()).await {
            Ok(Some(result)) => result.map_err(|e| format!("SSE stream error: {e}"))?,
            Ok(None) => break,
            Err(_) => return Err("SSE stream stalled: no data for 120s".to_string()),
        };
        let text = String::from_utf8_lossy(&chunk);

        for event_data in parser.push_chunk(&text) {
            if let Ok(notif) = serde_json::from_str::<GossipNotification>(&event_data) {
                counters.notifications_seen += 1;

                let ts = notif.effective_timestamp();
                progress.lock().unwrap().set_last_timestamp(ts);

                process_notification_urls(
                    &notif,
                    counters,
                    dedup,
                    client,
                    config,
                    sem,
                    host_throttle,
                    follow_sem,
                    follow_launches,
                    progress,
                    skip_db,
                    cache,
                    skip_known_non_music,
                    skip_ttl_days,
                    quiet,
                    audit_tx,
                )
                .await;
            }
        }
    }

    Ok(())
}

/// Reads the archive rows after the cursor of `progress`, at most 1,000.
/// Gives no row when the archive or the cursor cannot be read. Each failure
/// is logged. The connection closes before the caller awaits anything.
fn read_rows_after_cursor(
    archive_path: &str,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
) -> Vec<ArchiveMessage> {
    let conn = match Connection::open_with_flags(
        archive_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    ) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("gossip: reconciliation: failed to open archive: {e}");
            return Vec::new();
        }
    };

    let Some(cursor) = progress.lock().unwrap().get_archive_cursor() else {
        return Vec::new();
    };

    // ADR 0062 §8: a cursor that falls behind must show in the log.
    if let Ok(Some(newest)) = get_archive_newest_created_at(&conn)
        && let Some(warning) = cursor_lag_warning(cursor.created_at, newest)
    {
        eprintln!("{warning}");
    }

    let mut stmt = match conn.prepare(ARCHIVE_RECONCILIATION_SQL) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("gossip: reconciliation: failed to prepare query: {e}");
            return Vec::new();
        }
    };

    // ADR 0062 §8 (`stophammer` repository): the listener stores the
    // payload as a BLOB. Read it as bytes, as `replay_from_archive`
    // does. A row that still fails is logged, never dropped in silence.
    match stmt.query_map(params![cursor.created_at, cursor.hash], |row| {
        Ok(ArchiveMessage {
            hash: row.get(0)?,
            payload: row.get::<_, Vec<u8>>(1)?,
            created_at: row.get(2)?,
        })
    }) {
        Ok(rows) => rows
            .filter_map(|row| {
                row.map_err(|e| {
                    eprintln!(
                        "gossip: reconciliation: WARNING: failed to read an archive row: {e}"
                    );
                })
                .ok()
            })
            .collect(),
        Err(e) => {
            eprintln!("gossip: reconciliation: failed to query archive: {e}");
            Vec::new()
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "archive reconciliation requires many shared resources"
)]
async fn reconcile_archive_batch(
    archive_path: &str,
    dedup: &Arc<Mutex<Dedup>>,
    client: &Arc<Client>,
    config: &Arc<CrawlConfig>,
    sem: &Arc<Semaphore>,
    host_throttle: &Arc<HostThrottle>,
    follow_sem: &Arc<Semaphore>,
    progress: &Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: &Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: &FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    audit_tx: Option<&mpsc::Sender<ImportAuditCommand>>,
) -> u64 {
    // Collect all messages synchronously, then drop the connection before any .await
    let messages = read_rows_after_cursor(archive_path, progress);

    if messages.is_empty() {
        return 0;
    }

    let count = messages.len() as u64;
    let mut counters = GossipCounters::default();
    let follow_launches = Arc::new(FollowQueueLimit::new(MAX_FOLLOW_QUEUE_URLS));
    let mut last_cursor: Option<ArchiveCursor> = None;

    for msg in &messages {
        let notif: GossipNotification = match serde_json::from_slice(&msg.payload) {
            Ok(n) => n,
            Err(_) => continue,
        };

        counters.notifications_seen += 1;
        last_cursor = Some(ArchiveCursor {
            created_at: msg.created_at,
            hash: msg.hash.clone(),
        });

        process_notification_urls(
            &notif,
            &mut counters,
            dedup,
            client,
            config,
            sem,
            host_throttle,
            follow_sem,
            &follow_launches,
            progress,
            skip_db,
            cache,
            skip_known_non_music,
            skip_ttl_days,
            quiet,
            audit_tx,
        )
        .await;
    }

    if let Some(ref cur) = last_cursor {
        progress.lock().unwrap().set_archive_cursor(cur);
    }

    counters.follow_fetches_launched =
        u64::try_from(follow_launches.admitted()).unwrap_or(u64::MAX);
    counters.follow_urls_dropped = u64::try_from(follow_launches.dropped()).unwrap_or(u64::MAX);

    eprintln!(
        "gossip: reconciliation: {count} rows, launched={}, skipped={}, follow_launched={}, \
         follow_dropped={}",
        counters.urls_launched,
        counters.urls_dedup_skipped + counters.urls_feed_memory_skipped,
        counters.follow_fetches_launched,
        counters.follow_urls_dropped,
    );

    count
}

#[expect(
    clippy::too_many_arguments,
    reason = "archive reconciliation loop requires many shared resources"
)]
async fn archive_reconciliation_loop(
    archive_path: String,
    dedup: Arc<Mutex<Dedup>>,
    client: Arc<Client>,
    config: Arc<CrawlConfig>,
    sem: Arc<Semaphore>,
    host_throttle: Arc<HostThrottle>,
    follow_sem: Arc<Semaphore>,
    progress: Arc<std::sync::Mutex<ProgressStore>>,
    skip_db: Arc<std::sync::Mutex<crate::feed_skip::FeedSkipDb>>,
    cache: FeedCache,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    audit_tx: Option<mpsc::Sender<ImportAuditCommand>>,
) {
    let mut interval_secs = RECONCILIATION_INITIAL_DELAY_SECS;

    loop {
        tokio::time::sleep(Duration::from_secs(interval_secs)).await;

        let rows = reconcile_archive_batch(
            &archive_path,
            &dedup,
            &client,
            &config,
            &sem,
            &host_throttle,
            &follow_sem,
            &progress,
            &skip_db,
            &cache,
            skip_known_non_music,
            skip_ttl_days,
            quiet,
            audit_tx.as_ref(),
        )
        .await;

        if interval_secs == RECONCILIATION_INITIAL_DELAY_SECS {
            // After the first (fast) reconciliation, switch to steady-state cadence
            interval_secs = RECONCILIATION_STEADY_STATE_SECS;
        } else if rows > 0 {
            interval_secs = RECONCILIATION_STEADY_STATE_SECS;
        } else {
            interval_secs = std::cmp::min(
                interval_secs.saturating_mul(2),
                RECONCILIATION_MAX_INTERVAL_SECS,
            );
        }
    }
}

/// The most that the archive cursor may lag the newest archive row before
/// the reconciliation logs a warning (ADR 0062 §8, `stophammer` repository).
const CURSOR_LAG_WARNING_SECS: i64 = 15 * 60;

/// The line that the crawler logs when the reconciliation loop ends. The
/// loop never returns, so an end is a panic or a cancellation.
fn reconciliation_end_message(result: &Result<(), tokio::task::JoinError>) -> String {
    match result {
        Ok(()) => "gossip: ERROR: the archive reconciliation loop returned; \
                   stopping so the cursor does not freeze"
            .to_string(),
        Err(e) => format!(
            "gossip: ERROR: the archive reconciliation loop ended ({e}); \
             stopping so the cursor does not freeze"
        ),
    }
}

/// Gives a warning when the archive cursor lags the newest archive row by
/// more than [`CURSOR_LAG_WARNING_SECS`]. Both values are `created_at`
/// seconds of archive rows.
fn cursor_lag_warning(cursor_created_at: i64, newest_created_at: i64) -> Option<String> {
    let lag = newest_created_at.saturating_sub(cursor_created_at);
    (lag > CURSOR_LAG_WARNING_SECS).then(|| {
        format!(
            "gossip: WARNING: the archive cursor lags the newest podping by {lag}s \
             (more than {CURSOR_LAG_WARNING_SECS}s)"
        )
    })
}

#[allow(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::fn_params_excessive_bools
)]
pub async fn run(
    state_path: String,
    skip_db_path: String,
    feed_cache_path: String,
    sse_url: Option<String>,
    archive_db: Option<String>,
    since_hours: Option<u64>,
    concurrency: usize,
    host_delay_ms: u64,
    skip_known_non_music: bool,
    skip_ttl_days: Option<u64>,
    quiet: bool,
    force: bool,
    revalidate: bool,
    audit_output: Option<String>,
    audit_replace: bool,
) {
    let sse_url = sse_url.unwrap_or_else(|| GOSSIP_LISTENER_SSE_URL.to_string());

    let discover_groups = crate::node_mediums::NodeMediums::discover_groups_from_env()
        .unwrap_or_else(|err| {
            eprintln!("gossip: {err}");
            std::process::exit(1);
        });
    let config = Arc::new(
        CrawlConfig::from_env_with_force(force)
            .with_revalidate(revalidate)
            .with_report_gone(true)
            .with_discover_groups(discover_groups),
    );
    let client = Arc::new(create_async_client());
    let sem = Arc::new(Semaphore::new(concurrency));
    // ADR 0049 §2 (`stophammer` repository): one host throttle, shared by
    // every follow fetch. The gossip mode has no other host pacing.
    let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(host_delay_ms)));
    // A follow fetch does not acquire a permit from `sem`. A Wavlake
    // publisher feed can name more than one hundred albums. The host
    // throttle passes one fetch each `host_delay_ms`. A follow fetch that
    // shared `sem` could hold a notification permit for minutes. That
    // could delay real-time notification crawls. `follow_sem` gives a
    // follow fetch its own permit pool, the same permit count as `sem`.
    let follow_sem = Arc::new(Semaphore::new(concurrency));
    let dedup = Arc::new(Mutex::new(Dedup::new()));
    let info_client = reqwest::Client::new();
    let origin = crate::modes::refresh::query_origin_from_ingest_url(&config.ingest_url)
        .unwrap_or_else(|err| {
            eprintln!("gossip: failed to locate node origin: {err}");
            std::process::exit(1);
        });
    let node_mediums = crate::node_mediums::NodeMediums::read(&info_client, &origin)
        .await
        .unwrap_or_else(|err| {
            eprintln!("gossip: failed to read node groups: {err}");
            std::process::exit(1);
        });
    let progress_store = ProgressStore::open_with_groups(&state_path, node_mediums);
    let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
        &skip_db_path,
    )));
    // ADR 0050 §1 (`stophammer` repository): the shared fetch cache, opened
    // once beside the skip database, and passed by reference to each of
    // the three fetch call sites (the notification fetch, and the two
    // follow-fetch levels).
    let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(&feed_cache_path)));

    let archive_cursor = progress_store.get_archive_cursor();

    // --- Archive-backed startup: validate, check continuity, resolve cursor ---
    let (effective_cursor, high_water, since) = if let Some(ref archive) = archive_db {
        let archive_conn = match Connection::open_with_flags(
            archive,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("gossip: FATAL: failed to open archive db {archive}: {e}");
                std::process::exit(1);
            }
        };

        if let Err(e) = validate_archive_schema(&archive_conn) {
            eprintln!("gossip: FATAL: archive schema validation failed: {e}");
            std::process::exit(1);
        }

        // Resolve cursor: stored > legacy migration > none
        let effective_cursor = if let Some(ref cur) = archive_cursor {
            if let Err(e) = check_archive_continuity(&archive_conn, cur) {
                eprintln!("gossip: FATAL: {e}");
                std::process::exit(1);
            }
            archive_cursor.clone()
        } else if progress_store.get_last_timestamp().is_some() {
            progress_store.migrate_legacy_cursor(&archive_conn)
        } else {
            None
        };

        let high_water =
            get_archive_high_water_mark(&archive_conn).expect("archive validated non-empty above");

        // Resolve since: --since-hours > cursor (unused) > oldest archive row
        let since = if let Some(hours) = since_hours {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
                .saturating_sub(hours * 3600)
        } else if effective_cursor.is_some() {
            0 // cursor-based replay, since is unused
        } else {
            // Bootstrap from oldest available archive row
            get_archive_oldest_created_at(&archive_conn)
                .ok()
                .flatten()
                .map_or(0, |created_at| u64::try_from(created_at).unwrap_or(0))
        };

        (effective_cursor, Some(high_water), since)
    } else {
        // Live-only mode: no archive validation
        let since = if let Some(hours) = since_hours {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
                .saturating_sub(hours * 3600)
        } else if let Some(ts) = progress_store.get_last_timestamp() {
            ts
        } else {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
                .saturating_sub(86400)
        };
        (None, None, since)
    };

    // --- Startup logging ---
    if let Some(ref _archive) = archive_db {
        if let Some(ref cur) = effective_cursor {
            eprintln!(
                "gossip: archive-backed mode, cursor=({}, {}), state={state_path}, concurrency={concurrency}",
                cur.created_at, cur.hash,
            );
        } else {
            eprintln!(
                "gossip: archive-backed mode, since={since}, state={state_path}, concurrency={concurrency}",
            );
        }
    } else if let Some(ts) = progress_store.get_last_timestamp() {
        eprintln!(
            "gossip: live-only mode (best-effort, not restart-safe), state={state_path}, \
             last_seen_timestamp={ts}, concurrency={concurrency}",
        );
    } else {
        eprintln!(
            "gossip: live-only mode (best-effort, not restart-safe), state={state_path}, \
             concurrency={concurrency}",
        );
    }
    if skip_known_non_music {
        eprintln!(
            "gossip: skip-known-non-music enabled{}",
            skip_ttl_days.map_or(String::new(), |d| format!(", ttl={d}d")),
        );
    }
    eprintln!("gossip: SSE endpoint={sse_url}");

    let progress = Arc::new(std::sync::Mutex::new(progress_store));

    let audit_writer = audit_output
        .as_deref()
        .map(|path| ImportAuditWriter::spawn(path, !audit_replace));
    let audit_tx = audit_writer.as_ref().map(|w| w.tx.clone());

    // --- Archive replay with batched backpressure ---
    if let Some(ref archive) = archive_db {
        let hw = high_water.as_ref().expect("set above for archive mode");
        replay_from_archive(
            archive,
            effective_cursor.as_ref(),
            since,
            hw,
            &dedup,
            &client,
            &config,
            &sem,
            &host_throttle,
            &follow_sem,
            concurrency,
            &progress,
            &skip_db,
            &cache,
            skip_known_non_music,
            skip_ttl_days,
            quiet,
            audit_tx.as_ref(),
        )
        .await;

        // Spawn archive reconciliation to catch missed SSE events
        let recon_archive = archive.clone();
        let recon_dedup = Arc::clone(&dedup);
        let recon_client = Arc::clone(&client);
        let recon_config = Arc::clone(&config);
        let recon_sem = Arc::clone(&sem);
        let recon_host_throttle = Arc::clone(&host_throttle);
        let recon_follow_sem = Arc::clone(&follow_sem);
        let recon_progress = Arc::clone(&progress);
        let recon_skip_db = Arc::clone(&skip_db);
        let recon_cache = Arc::clone(&cache);
        let recon_audit_tx = audit_tx.clone();
        let reconciliation = tokio::spawn(async move {
            archive_reconciliation_loop(
                recon_archive,
                recon_dedup,
                recon_client,
                recon_config,
                recon_sem,
                recon_host_throttle,
                recon_follow_sem,
                recon_progress,
                recon_skip_db,
                recon_cache,
                skip_known_non_music,
                skip_ttl_days,
                quiet,
                recon_audit_tx,
            )
            .await;
        });
        // ADR 0062 §8 (`stophammer` repository): only this loop moves the
        // archive cursor. When it ends, the crawler stops, and the restart
        // policy starts it again from the cursor.
        tokio::spawn(async move {
            let result = reconciliation.await;
            eprintln!("{}", reconciliation_end_message(&result));
            std::process::exit(1);
        });
    }

    let dedup_cleanup = Arc::clone(&dedup);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(10 * 60));
        loop {
            interval.tick().await;
            dedup_cleanup.lock().await.cleanup();
        }
    });

    loop {
        let mut session_counters = GossipCounters::default();
        let follow_launches = Arc::new(FollowQueueLimit::new(MAX_FOLLOW_QUEUE_URLS));

        match stream_sse_events(
            &sse_url,
            &dedup,
            &client,
            &config,
            &sem,
            &host_throttle,
            &follow_sem,
            &follow_launches,
            &mut session_counters,
            &progress,
            &skip_db,
            &cache,
            skip_known_non_music,
            skip_ttl_days,
            quiet,
            audit_tx.as_ref(),
        )
        .await
        {
            Ok(()) => {
                eprintln!("gossip: SSE stream ended, reconnecting...");
            }
            Err(e) => {
                eprintln!("gossip: SSE error: {e}, reconnecting in 5s...");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }

        session_counters.follow_fetches_launched =
            u64::try_from(follow_launches.admitted()).unwrap_or(u64::MAX);
        session_counters.follow_urls_dropped =
            u64::try_from(follow_launches.dropped()).unwrap_or(u64::MAX);

        if session_counters.notifications_seen > 0 || session_counters.urls_launched > 0 {
            eprintln!(
                "gossip: session stats: seen={} accepted={} filtered={} urls_seen={} launched={} merged={} memory_skipped={} follow_launched={} follow_dropped={}",
                session_counters.notifications_seen,
                session_counters.notifications_accepted,
                session_counters.notifications_filtered,
                session_counters.urls_seen,
                session_counters.urls_launched,
                session_counters.urls_dedup_skipped,
                session_counters.urls_feed_memory_skipped,
                session_counters.follow_fetches_launched,
                session_counters.follow_urls_dropped
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;
    use stophammer_parser::types::{IngestFeedData, IngestRemoteFeedRef};

    /// Makes an archive with the table and the index of the podping listener
    /// (`podping-gossipwatcher`, `src/archive.rs`).
    fn create_test_archive(messages: &[(&str, &str, i64)]) -> Connection {
        let conn = Connection::open_in_memory().expect("in-memory db");
        conn.execute_batch(
            "CREATE TABLE messages (
                hash       TEXT PRIMARY KEY,
                payload    BLOB,
                created_at INTEGER
            );
            CREATE INDEX idx_messages_created_at ON messages(created_at);",
        )
        .expect("create messages table");
        for (hash, payload, created_at) in messages {
            conn.execute(
                "INSERT INTO messages (hash, payload, created_at) VALUES (?1, ?2, ?3)",
                params![hash, payload.as_bytes(), created_at],
            )
            .expect("insert message");
        }
        conn
    }

    #[test]
    fn sse_parser_handles_data_line_split_across_chunks() {
        let mut parser = SseParser::default();

        let first = "event: podping\ndata: {\"iris\":[\"https://exa";
        let second = "mple.com/feed.xml\"],\"timestamp\":123}\n\n";

        assert!(parser.push_chunk(first).is_empty());

        let events = parser.push_chunk(second);
        assert_eq!(events.len(), 1);
        assert_eq!(
            events[0],
            "{\"iris\":[\"https://example.com/feed.xml\"],\"timestamp\":123}"
        );
    }

    #[test]
    fn sse_parser_joins_multiple_data_lines() {
        let mut parser = SseParser::default();

        let events = parser.push_chunk("event: podping\ndata: {\"a\":1,\ndata: \"b\":2}\n\n");

        assert_eq!(events, vec!["{\"a\":1,\n\"b\":2}".to_string()]);
    }

    #[test]
    fn progress_store_creates_feed_memory_table() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let count: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM gossip_feed_memory", [], |row| {
                row.get(0)
            })
            .expect("feed memory table should exist");
        assert_eq!(count, 0);
    }

    #[test]
    fn cursor_lag_warning_fires_only_past_fifteen_minutes() {
        assert_eq!(
            cursor_lag_warning(1_000, 1_000 + 900),
            None,
            "15 minutes is still on time"
        );
        let warning = cursor_lag_warning(1_000, 1_000 + 901).expect("a warning past 15 minutes");
        assert!(
            warning.contains("901s"),
            "the warning gives the lag: {warning}"
        );
        assert_eq!(
            cursor_lag_warning(2_000, 1_000),
            None,
            "a cursor at the newest row is on time"
        );
    }

    #[tokio::test]
    async fn a_panicked_reconciliation_loop_gives_an_error_line() {
        let handle = tokio::spawn(async { panic!("poisoned lock") });
        let message = reconciliation_end_message(&handle.await);
        assert!(
            message.starts_with("gossip: ERROR: the archive reconciliation loop ended"),
            "unexpected message: {message}"
        );
    }

    #[test]
    fn archive_cursor_round_trips() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        assert!(store.get_archive_cursor().is_none());

        let cursor = ArchiveCursor {
            created_at: 1_700_000_000,
            hash: "abc123def456".to_string(),
        };
        store.set_archive_cursor(&cursor);

        let loaded = store.get_archive_cursor().expect("cursor should exist");
        assert_eq!(loaded.created_at, 1_700_000_000);
        assert_eq!(loaded.hash, "abc123def456");
    }

    #[test]
    fn legacy_migration_converts_timestamp_to_archive_cursor() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));
        store.set_last_timestamp(1000);

        let archive_conn = create_test_archive(&[
            ("hash_a", "{}", 999),
            ("hash_b", "{}", 1000),
            ("hash_c", "{}", 1001),
        ]);

        let migrated = store
            .migrate_legacy_cursor(&archive_conn)
            .expect("migration should succeed");
        assert_eq!(migrated.created_at, 1000);
        assert_eq!(migrated.hash, "hash_b");

        // Legacy key should be removed
        assert!(store.get_last_timestamp().is_none());

        // Archive cursor should be persisted
        let stored = store.get_archive_cursor().expect("cursor should exist");
        assert_eq!(stored.created_at, 1000);
        assert_eq!(stored.hash, "hash_b");
    }

    #[test]
    fn legacy_migration_skips_when_archive_cursor_exists() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));
        store.set_last_timestamp(1000);
        store.set_archive_cursor(&ArchiveCursor {
            created_at: 999,
            hash: "existing".to_string(),
        });

        let archive_conn = create_test_archive(&[("hash_a", "{}", 1000)]);

        assert!(store.migrate_legacy_cursor(&archive_conn).is_none());
    }

    #[test]
    fn validate_archive_schema_accepts_valid_db() {
        let conn = create_test_archive(&[("hash_a", "{}", 1000)]);
        assert!(validate_archive_schema(&conn).is_ok());
    }

    #[test]
    fn validate_archive_schema_rejects_empty_db() {
        let conn = create_test_archive(&[]);
        let result = validate_archive_schema(&conn);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("empty"));
    }

    #[test]
    fn validate_archive_schema_rejects_missing_table() {
        let conn = Connection::open_in_memory().expect("in-memory db");
        let result = validate_archive_schema(&conn);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("no 'messages' table"));
    }

    #[test]
    fn validate_archive_schema_rejects_missing_column() {
        let conn = Connection::open_in_memory().expect("in-memory db");
        conn.execute_batch("CREATE TABLE messages (hash TEXT PRIMARY KEY, payload BLOB)")
            .expect("create table");
        conn.execute("INSERT INTO messages (hash, payload) VALUES ('h', 'p')", [])
            .expect("insert");
        let result = validate_archive_schema(&conn);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("created_at"));
    }

    #[test]
    fn cursor_based_replay_orders_by_created_at_then_hash() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let archive_path = tempdir.path().join("archive.db");
        let conn = Connection::open(&archive_path).expect("open");
        conn.execute_batch(
            "CREATE TABLE messages (
                hash TEXT PRIMARY KEY,
                payload BLOB,
                created_at INTEGER
            )",
        )
        .expect("create");

        // Three messages at the same created_at, hashes out of alphabetical order
        let payload =
            r#"{"version":"1.1","sender":"abc","iris":["https://example.com"],"timestamp":100}"#;
        conn.execute(
            "INSERT INTO messages VALUES ('zzz', ?1, 1000)",
            params![payload],
        )
        .expect("insert zzz");
        conn.execute(
            "INSERT INTO messages VALUES ('aaa', ?1, 1000)",
            params![payload],
        )
        .expect("insert aaa");
        conn.execute(
            "INSERT INTO messages VALUES ('mmm', ?1, 1000)",
            params![payload],
        )
        .expect("insert mmm");
        drop(conn);

        // Replay from cursor at (1000, "aaa") should skip "aaa" and return "mmm" then "zzz"
        let conn = Connection::open_with_flags(
            &archive_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .expect("open read-only");

        let cursor = ArchiveCursor {
            created_at: 1000,
            hash: "aaa".to_string(),
        };
        let mut stmt = conn.prepare(ARCHIVE_RECONCILIATION_SQL).expect("prepare");
        let results: Vec<String> = stmt
            .query_map(params![cursor.created_at, cursor.hash], |row| {
                row.get::<_, String>(0)
            })
            .expect("query")
            .filter_map(Result::ok)
            .collect();

        assert_eq!(results, vec!["mmm", "zzz"]);
    }

    #[tokio::test]
    async fn replay_from_archive_accepts_blob_payload_rows() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let archive_path = tempdir.path().join("archive.db");
        let archive_conn = Connection::open(&archive_path).expect("open archive");
        archive_conn
            .execute_batch(
                "CREATE TABLE messages (
                    hash TEXT PRIMARY KEY,
                    payload BLOB,
                    created_at INTEGER
                )",
            )
            .expect("create messages table");
        let payload = r#"{"version":"1.1","sender":"abc","iris":[],"timestamp":100}"#;
        archive_conn
            .execute(
                "INSERT INTO messages (hash, payload, created_at) VALUES (?1, ?2, ?3)",
                params!["hash_a", payload.as_bytes(), 1000i64],
            )
            .expect("insert message");
        drop(archive_conn);

        let progress_path = tempdir.path().join("gossip_state.db");
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            progress_path.to_str().expect("utf-8 path"),
        )));
        let skip_db_path = tempdir.path().join("feed_skip.db");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            skip_db_path.to_str().expect("utf-8 path"),
        )));
        let cache_path = tempdir.path().join("feed_cache.db");
        let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(
            cache_path.to_str().expect("utf-8 path"),
        )));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let client = Arc::new(create_async_client());
        let config = Arc::new(CrawlConfig::dry_run(
            "stophammer-crawler/test",
            Duration::from_secs(1),
        ));
        let sem = Arc::new(Semaphore::new(1));
        let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(1500)));
        let follow_sem = Arc::new(Semaphore::new(1));
        let high_water = ArchiveCursor {
            created_at: 1000,
            hash: "hash_a".to_string(),
        };

        let counters = replay_from_archive(
            archive_path.to_str().expect("utf-8 path"),
            None,
            0,
            &high_water,
            &dedup,
            &client,
            &config,
            &sem,
            &host_throttle,
            &follow_sem,
            1,
            &progress,
            &skip_db,
            &cache,
            false,
            None,
            true,
            None,
        )
        .await;

        assert_eq!(counters.notifications_seen, 1);
        assert_eq!(counters.notifications_accepted, 1);
        assert_eq!(counters.urls_seen, 0);
    }

    /// ADR 0062 §8 (`stophammer` repository): the listener stores each
    /// payload as a BLOB. The reconciliation read the payload as text, so
    /// each row failed and was dropped with no log line, and the cursor never
    /// moved. It must read a BLOB row and move the cursor past it.
    #[tokio::test]
    async fn reconciliation_reads_blob_payload_rows_and_moves_the_cursor() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let archive_path = tempdir.path().join("archive.db");
        let archive_conn = Connection::open(&archive_path).expect("open archive");
        archive_conn
            .execute_batch(
                "CREATE TABLE messages (
                    hash TEXT PRIMARY KEY,
                    payload BLOB,
                    created_at INTEGER
                )",
            )
            .expect("create messages table");
        let payload = r#"{"version":"1.1","sender":"abc","iris":[],"timestamp":100}"#;
        for (hash, created_at) in [("hash_a", 1000i64), ("hash_b", 1001i64)] {
            archive_conn
                .execute(
                    "INSERT INTO messages (hash, payload, created_at) VALUES (?1, ?2, ?3)",
                    params![hash, payload.as_bytes(), created_at],
                )
                .expect("insert message");
        }
        drop(archive_conn);

        let progress_path = tempdir.path().join("gossip_state.db");
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            progress_path.to_str().expect("utf-8 path"),
        )));
        progress.lock().unwrap().set_archive_cursor(&ArchiveCursor {
            created_at: 1000,
            hash: "hash_a".to_string(),
        });
        let skip_db_path = tempdir.path().join("feed_skip.db");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            skip_db_path.to_str().expect("utf-8 path"),
        )));
        let cache_path = tempdir.path().join("feed_cache.db");
        let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(
            cache_path.to_str().expect("utf-8 path"),
        )));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let client = Arc::new(create_async_client());
        let config = Arc::new(CrawlConfig::dry_run(
            "stophammer-crawler/test",
            Duration::from_secs(1),
        ));
        let sem = Arc::new(Semaphore::new(1));
        let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(1500)));
        let follow_sem = Arc::new(Semaphore::new(1));

        let rows = reconcile_archive_batch(
            archive_path.to_str().expect("utf-8 path"),
            &dedup,
            &client,
            &config,
            &sem,
            &host_throttle,
            &follow_sem,
            &progress,
            &skip_db,
            &cache,
            false,
            None,
            true,
            None,
        )
        .await;

        assert_eq!(rows, 1, "the BLOB row after the cursor must be read");
        let cursor = progress
            .lock()
            .unwrap()
            .get_archive_cursor()
            .expect("a cursor");
        assert_eq!(
            (cursor.created_at, cursor.hash.as_str()),
            (1001, "hash_b"),
            "the cursor must move past the BLOB row"
        );
    }

    #[test]
    fn gossip_state_migration_preserves_existing_db() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");

        // Create a legacy-style DB with only gossip_progress
        let conn = Connection::open(&db_path).expect("open");
        conn.execute_batch(
            "CREATE TABLE gossip_progress (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        )
        .expect("create legacy table");
        conn.execute(
            "INSERT INTO gossip_progress (key, value) VALUES ('last_seen_timestamp', '1700000000')",
            [],
        )
        .expect("insert legacy cursor");
        drop(conn);

        // Opening with ProgressStore should add feed_memory table without breaking
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));
        assert_eq!(store.get_last_timestamp(), Some(1_700_000_000));

        let count: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM gossip_feed_memory", [], |row| {
                row.get(0)
            })
            .expect("feed memory table should be created");
        assert_eq!(count, 0);
    }

    fn make_report(
        outcome_label: &str,
        reason: Option<&str>,
        http_status: Option<u16>,
        medium: Option<&str>,
        guid: Option<&str>,
    ) -> CrawlReport {
        use crate::crawl::CrawlOutcome;
        let outcome = match outcome_label {
            "accepted" => CrawlOutcome::Accepted {
                warnings: Vec::new(),
            },
            "rejected" => CrawlOutcome::Rejected {
                reason: reason.unwrap_or("unknown").to_string(),
                warnings: Vec::new(),
            },
            "no_change" => CrawlOutcome::NoChange,
            "fetch_error" => CrawlOutcome::FetchError {
                reason: reason.unwrap_or("timeout").to_string(),
                retryable: true,
                retry_after_secs: None,
            },
            _ => CrawlOutcome::ParseError(reason.unwrap_or("bad xml").to_string()),
        };
        CrawlReport {
            outcome,
            fetch_http_status: http_status,
            raw_medium: medium.map(ToString::to_string),
            parsed_feed_guid: guid.map(ToString::to_string),
            final_url: None,
            content_sha256: None,
            raw_xml: None,
            parsed_feed: None,
            redirects: Vec::new(),
            wasted_200: false,
            report_again: None,
        }
    }

    /// Gives a publisher feed whose one remote item names a music feed at
    /// `url`. [`a_follow_fetch_does_not_collect_follow_urls`] uses this feed
    /// to prove one fact: [`record_follow_outcome`] itself never reads
    /// `url` out of the report. It plays no part in reaching a further
    /// level. (A level-2 fetch of `url` can still happen, but only through
    /// `run_follow_fetch`'s own read of the report, task 010b.)
    fn feed_with_music_remote_item(url: &str) -> IngestFeedData {
        IngestFeedData {
            feed_guid: "publisher-guid".to_string(),
            title: "Publisher Feed".to_string(),
            description: None,
            image_url: None,
            itunes_image_url: None,
            rss_image_url: None,
            language: None,
            explicit: false,
            itunes_type: None,
            raw_medium: Some("publisher".to_string()),
            author_name: None,
            owner_name: None,
            pub_date: None,
            last_build_date: None,
            new_feed_url: None,
            locked: None,
            locked_owner: None,
            podroll: Vec::new(),
            remote_items: vec![IngestRemoteFeedRef {
                position: 0,
                medium: Some("music".to_string()),
                remote_feed_guid: "album-guid".to_string(),
                remote_feed_url: Some(url.to_string()),
                rel: None,
                item_guid: None,
                item_title: None,
                publisher_reference: false,
            }],
            persons: Vec::new(),
            entity_ids: Vec::new(),
            links: Vec::new(),
            blocks: Vec::new(),
            podcast_namespace: None,
            feed_payment_routes: Vec::new(),
            feed_value_blocks: Vec::new(),
            live_items: Vec::new(),
            tracks: Vec::new(),
        }
    }

    /// Gives a music feed whose one remote item names a publisher feed at
    /// `url`. A feed's own `raw_medium`, not its remote items, decides
    /// whether `FollowLevel::Publisher` gives anything (task 010b), so this
    /// feed's link must never count at that level.
    fn music_feed_with_publisher_remote_item(url: &str) -> IngestFeedData {
        IngestFeedData {
            feed_guid: "music-guid".to_string(),
            title: "Music Feed".to_string(),
            description: None,
            image_url: None,
            itunes_image_url: None,
            rss_image_url: None,
            language: None,
            explicit: false,
            itunes_type: None,
            raw_medium: Some("music".to_string()),
            author_name: None,
            owner_name: None,
            pub_date: None,
            last_build_date: None,
            new_feed_url: None,
            locked: None,
            locked_owner: None,
            podroll: Vec::new(),
            remote_items: vec![IngestRemoteFeedRef {
                position: 0,
                medium: Some("publisher".to_string()),
                remote_feed_guid: "publisher-guid".to_string(),
                remote_feed_url: Some(url.to_string()),
                rel: None,
                item_guid: None,
                item_title: None,
                publisher_reference: false,
            }],
            persons: Vec::new(),
            entity_ids: Vec::new(),
            links: Vec::new(),
            blocks: Vec::new(),
            podcast_namespace: None,
            feed_payment_routes: Vec::new(),
            feed_value_blocks: Vec::new(),
            live_items: Vec::new(),
            tracks: Vec::new(),
        }
    }

    #[test]
    fn a_level_1_publisher_feed_gives_its_music_links() {
        let mut report = make_report(
            "accepted",
            None,
            Some(200),
            Some("publisher"),
            Some("publisher-guid"),
        );
        report.parsed_feed = Some(feed_with_music_remote_item(
            "https://album.example/feed.xml",
        ));

        assert_eq!(
            report_follow_urls(&report, FollowLevel::Publisher),
            vec!["https://album.example/feed.xml".to_string()],
            "a level-1 fetch whose feed parses as a publisher feed must give its \
             medium=\"music\" links"
        );
    }

    #[test]
    fn a_level_1_music_feed_gives_no_link() {
        let mut report = make_report(
            "accepted",
            None,
            Some(200),
            Some("music"),
            Some("music-guid"),
        );
        report.parsed_feed = Some(music_feed_with_publisher_remote_item(
            "https://publisher.example/feed.xml",
        ));

        assert_eq!(
            report_follow_urls(&report, FollowLevel::Publisher),
            Vec::<String>::new(),
            "a level-1 fetch whose feed does not parse as a publisher feed must give no link"
        );
    }

    #[test]
    fn a_level_2_fetch_gives_no_link() {
        let mut report = make_report(
            "accepted",
            None,
            Some(200),
            Some("publisher"),
            Some("publisher-guid"),
        );
        report.parsed_feed = Some(feed_with_music_remote_item(
            "https://album.example/feed.xml",
        ));

        assert_eq!(
            report_follow_urls(&report, FollowLevel::Listed),
            Vec::<String>::new(),
            "a level-2 fetch must give no link, even when its feed carries one, \
             so the walk stops at one further level (ADR 0049 §2 step 3)"
        );
    }

    #[test]
    fn a_rejected_notification_report_gives_no_follow_fetch() {
        let mut report = make_report(
            "rejected",
            Some("bad medium"),
            Some(200),
            Some("music"),
            None,
        );
        report.parsed_feed = Some(feed_with_music_remote_item(
            "https://third-level.example/feed.xml",
        ));

        assert!(
            report_follow_urls(&report, FollowLevel::Input).is_empty(),
            "a rejected report must give no follow URLs, so process_notification_urls \
             launches no follow fetch for it"
        );
    }

    #[test]
    fn a_follow_fetch_does_not_collect_follow_urls() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));

        let mut report = make_report(
            "accepted",
            None,
            Some(200),
            Some("publisher"),
            Some("publisher-guid"),
        );
        report.parsed_feed = Some(feed_with_music_remote_item(
            "https://second-level.example/feed.xml",
        ));

        // The stub report carries its own follow URLs, so this proves the
        // omission below is a choice, not a coincidence of empty data.
        assert!(
            !report_follow_urls(&report, FollowLevel::Publisher).is_empty(),
            "the stub report must itself carry a follow URL"
        );

        record_follow_outcome(
            "https://follow-fetch.example/feed.xml",
            &report,
            10,
            true,
            &skip_db,
            &progress,
        );

        let recorded_urls: i64 = progress
            .lock()
            .unwrap()
            .conn
            .query_row("SELECT COUNT(*) FROM gossip_feed_memory", [], |row| {
                row.get(0)
            })
            .expect("count feed memory rows");
        assert_eq!(
            recorded_urls, 1,
            "a follow fetch must record only the URL it fetched, never a second level"
        );
    }

    /// Proves a follow fetch cannot delay real-time notification crawls
    /// (ADR 0049 task 012).
    ///
    /// `run_follow_fetch` acquires its permit from `follow_sem` only. This
    /// test holds the one `follow_sem` permit, then spawns
    /// `run_follow_fetch` with that empty semaphore. `run_follow_fetch`
    /// blocks at its first line, `follow_sem.acquire()`. It does not call
    /// `crawl_feed_report`, and it does not touch the network.
    ///
    /// This test's `sem` stands in for the notification semaphore. The
    /// test checks that `sem` keeps all its permits, and that a new
    /// `try_acquire` on it succeeds, while the follow fetch waits. A
    /// version of `run_follow_fetch` written to use `sem` rather than
    /// `follow_sem` would not compile. A version that gave it the same
    /// `Semaphore` object as `sem` would not pass the `try_acquire` check
    /// below.
    #[tokio::test]
    async fn a_follow_fetch_never_blocks_the_notification_semaphore() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(
            tempdir
                .path()
                .join("feed_cache.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let client = Arc::new(create_async_client());
        let config = Arc::new(CrawlConfig::dry_run(
            "stophammer-crawler/test",
            Duration::from_secs(1),
        ));
        let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(0)));

        // Stands in for the notification semaphore. It must stay untouched.
        let sem = Arc::new(Semaphore::new(3));
        // The follow semaphore: its one permit is held for the whole test,
        // so `run_follow_fetch` can never get past its first line.
        let follow_sem = Arc::new(Semaphore::new(1));
        let held_follow_permit = Arc::clone(&follow_sem)
            .acquire_owned()
            .await
            .expect("acquire the only follow permit");
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let follow_launches = Arc::new(FollowQueueLimit::new(MAX_FOLLOW_QUEUE_URLS));

        let handle = tokio::spawn(run_follow_fetch(
            "https://example.com/follow.xml".to_string(),
            client,
            config,
            dedup,
            Arc::clone(&follow_sem),
            host_throttle,
            follow_launches,
            progress,
            skip_db,
            cache,
            false,
            None,
            true,
        ));

        // Give the spawned task every chance to run. It can only ever
        // block on `follow_sem.acquire()`, since that permit is held.
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }

        assert!(
            !handle.is_finished(),
            "a follow fetch with no follow permit available must still be waiting, not fetching"
        );
        assert_eq!(
            sem.available_permits(),
            3,
            "a follow fetch waiting on follow_sem must never touch the notification semaphore"
        );
        assert!(
            sem.try_acquire().is_ok(),
            "the notification semaphore must stay acquirable while a follow fetch waits on its own semaphore"
        );

        handle.abort();
        drop(held_follow_permit);
    }

    /// Proves `stophammer` ADR 0054 §3: a follow queue at its limit drops
    /// the next follow URL, and never spawns a fetch for it.
    ///
    /// The one `follow_sem` permit is held for the whole test, so a spawned
    /// [`run_follow_fetch`] can only ever block on `follow_sem.acquire()`,
    /// the same way [`a_follow_fetch_never_blocks_the_notification_semaphore`]
    /// keeps its own spawned fetch from reaching the network. This test
    /// never needs either follow URL to answer: [`spawn_follow_fetches`]
    /// admits or drops a URL before it spawns anything.
    #[tokio::test]
    async fn a_follow_queue_at_its_limit_drops_the_next_follow_url() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(
            tempdir
                .path()
                .join("feed_cache.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let client = Arc::new(create_async_client());
        let config = Arc::new(CrawlConfig::dry_run(
            "stophammer-crawler/test",
            Duration::from_secs(1),
        ));
        let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(0)));
        let follow_sem = Arc::new(Semaphore::new(1));
        let held_follow_permit = Arc::clone(&follow_sem)
            .acquire_owned()
            .await
            .expect("acquire the only follow permit");
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let follow_launches = Arc::new(FollowQueueLimit::new(1));

        spawn_follow_fetches(
            vec![
                "https://one.example/feed.xml".to_string(),
                "https://two.example/feed.xml".to_string(),
            ],
            FollowLevel::Publisher,
            &client,
            &config,
            &dedup,
            &follow_sem,
            &host_throttle,
            &follow_launches,
            &progress,
            &skip_db,
            &cache,
            false,
            None,
            true,
        )
        .await;

        assert_eq!(
            follow_launches.admitted(),
            1,
            "a follow queue limit of 1 must admit only the first URL"
        );
        assert_eq!(
            follow_launches.dropped(),
            1,
            "a follow queue limit of 1 must drop the second URL"
        );

        drop(held_follow_permit);
    }

    #[tokio::test]
    async fn a_deduped_follow_url_is_not_launched() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let url = "https://example.com/already-seen.xml";

        // The first pass over `url` marks it seen in the dedup store.
        assert!(dedup.lock().await.should_process(url));

        let should_launch =
            should_launch_follow_url(url, &dedup, &skip_db, &progress, false, None, true).await;

        assert!(
            !should_launch,
            "a follow URL the dedup store already saw must not be launched"
        );
    }

    /// Proves `stophammer` ADR 0062 guard 5: a podping for a URL that the
    /// skip list refuses gives no crawl, and opens no window, so a later
    /// podping is not merged into a window that never had a crawl.
    #[tokio::test]
    async fn a_skipped_podping_gives_no_crawl_and_opens_no_window() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let path = |name: &str| {
            tempdir
                .path()
                .join(name)
                .to_str()
                .expect("utf-8 path")
                .to_string()
        };
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            &path("feed_skip.db"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(&path(
            "gossip_state.db",
        ))));
        let cache: FeedCache = Arc::new(std::sync::Mutex::new(FeedCacheDb::open(&path(
            "feed_cache.db",
        ))));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let client = Arc::new(create_async_client());
        let config = Arc::new(CrawlConfig::dry_run(
            "stophammer-crawler/test",
            Duration::from_secs(1),
        ));
        let sem = Arc::new(Semaphore::new(1));
        let host_throttle = Arc::new(HostThrottle::new(Duration::from_millis(1500)));
        let follow_sem = Arc::new(Semaphore::new(1));
        let follow_launches = Arc::new(FollowQueueLimit::new(MAX_FOLLOW_QUEUE_URLS));
        let url = "https://example.com/known-podcast.xml";

        let prior_report = make_report("accepted", None, Some(200), Some("podcast"), None);
        skip_db
            .lock()
            .unwrap()
            .record_outcome(url, &prior_report, "gossip");

        let notification = GossipNotification {
            version: "1.0".to_string(),
            sender: "test".to_string(),
            medium: None,
            reason: Some("update".to_string()),
            iris: Some(vec![url.to_string()]),
            signature: None,
            sig_status: None,
            timestamp: None,
        };
        let mut counters = GossipCounters::default();
        for _ in 0..2 {
            process_notification_urls(
                &notification,
                &mut counters,
                &dedup,
                &client,
                &config,
                &sem,
                &host_throttle,
                &follow_sem,
                &follow_launches,
                &progress,
                &skip_db,
                &cache,
                true,
                None,
                true,
                None,
            )
            .await;
        }

        assert_eq!(
            counters.urls_launched, 0,
            "ADR 0062: a skipped URL is not crawled"
        );
        assert_eq!(
            counters.urls_dedup_skipped, 0,
            "ADR 0062: a skipped podping is not merged into a window"
        );
        assert_eq!(
            dedup
                .lock()
                .await
                .pings
                .on_ping(url, false, std::time::Instant::now()),
            PingDecision::CrawlNow,
            "ADR 0062 guard 5: the skipped podpings opened no window"
        );
    }

    #[tokio::test]
    async fn a_skip_db_refused_follow_url_is_not_launched() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let url = "https://example.com/known-podcast.xml";

        // A prior crawl (of any mode) recorded this URL as a non-music feed.
        let prior_report = make_report("accepted", None, Some(200), Some("podcast"), None);
        skip_db
            .lock()
            .unwrap()
            .record_outcome(url, &prior_report, "gossip");

        let should_launch =
            should_launch_follow_url(url, &dedup, &skip_db, &progress, true, None, true).await;

        assert!(
            !should_launch,
            "a follow URL the shared skip database refuses must not be launched"
        );
    }

    #[tokio::test]
    async fn a_progress_store_refused_follow_url_is_not_launched() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let skip_db = Arc::new(std::sync::Mutex::new(crate::feed_skip::FeedSkipDb::open(
            tempdir
                .path()
                .join("feed_skip.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let progress = Arc::new(std::sync::Mutex::new(ProgressStore::open(
            tempdir
                .path()
                .join("gossip_state.db")
                .to_str()
                .expect("utf-8 path"),
        )));
        let dedup = Arc::new(Mutex::new(Dedup::new()));
        let url = "https://example.com/rejected-medium.xml";

        // The gossip mode's own feed memory recorded a medium-gate rejection.
        let prior_report = make_report(
            "rejected",
            Some("[medium_music] medium is absent"),
            Some(200),
            None,
            None,
        );
        progress
            .lock()
            .unwrap()
            .upsert_feed_memory(url, &prior_report, 100);

        let should_launch =
            should_launch_follow_url(url, &dedup, &skip_db, &progress, true, None, true).await;

        assert!(
            !should_launch,
            "a follow URL the progress store's feed memory refuses must not be launched"
        );
    }

    #[test]
    fn upsert_feed_memory_stores_and_updates() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("music"), Some("guid-1"));
        store.upsert_feed_memory("https://example.com/feed.xml", &report, 150);

        // Verify stored values
        let (outcome, medium, count): (String, Option<String>, i64) = store
            .conn
            .query_row(
                "SELECT fetch_outcome, raw_medium, attempt_count FROM gossip_feed_memory WHERE feed_url = ?1",
                params!["https://example.com/feed.xml"],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("row should exist");
        assert_eq!(outcome, "accepted");
        assert_eq!(medium.as_deref(), Some("music"));
        assert_eq!(count, 1);

        // Second upsert increments attempt_count
        let report2 = make_report(
            "rejected",
            Some("[medium_music] not music"),
            Some(200),
            Some("podcast"),
            None,
        );
        store.upsert_feed_memory("https://example.com/feed.xml", &report2, 200);

        let (outcome, medium, count): (String, Option<String>, i64) = store
            .conn
            .query_row(
                "SELECT fetch_outcome, raw_medium, attempt_count FROM gossip_feed_memory WHERE feed_url = ?1",
                params!["https://example.com/feed.xml"],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("row should exist");
        assert_eq!(outcome, "rejected");
        assert_eq!(medium.as_deref(), Some("podcast"));
        assert_eq!(count, 2);
    }

    #[test]
    fn should_skip_non_music_medium() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("podcast"), None);
        store.upsert_feed_memory("https://example.com/podcast.xml", &report, 100);

        let skip = store.should_skip_feed("https://example.com/podcast.xml", None);
        assert!(skip.is_some());
        assert!(skip.unwrap().contains("non-music medium"));
    }

    #[test]
    fn should_skip_medium_gate_rejection() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report(
            "rejected",
            Some("[medium_music] medium is absent"),
            Some(200),
            None,
            None,
        );
        store.upsert_feed_memory("https://example.com/no-medium.xml", &report, 100);

        let skip = store.should_skip_feed("https://example.com/no-medium.xml", None);
        assert!(skip.is_some());
        assert!(skip.unwrap().contains("medium-gate rejection"));
    }

    /// `stophammer` ADR 0101 §4 and ADR 0057 §3, operator choice 2026-11-26:
    /// a publisher feed that the medium gate refused gets the next podping.
    /// Its next body can carry a block that retires the record.
    #[test]
    fn should_not_skip_publisher_medium_gate_rejection() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report(
            "rejected",
            Some("[medium_music] publisher feed has no remoteItem with medium='music' or 'musicL'"),
            Some(200),
            Some("publisher"),
            Some("guid-label"),
        );
        store.upsert_feed_memory("https://example.com/label.xml", &report, 100);

        assert_eq!(
            store.should_skip_feed("https://example.com/label.xml", None),
            None,
            "a refused publisher feed must get the next podping"
        );
    }

    #[test]
    fn should_not_skip_music_feed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("music"), Some("guid-1"));
        store.upsert_feed_memory("https://example.com/music.xml", &report, 100);

        assert!(
            store
                .should_skip_feed("https://example.com/music.xml", None)
                .is_none()
        );
    }

    #[test]
    fn should_not_skip_publisher_feed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report(
            "accepted",
            None,
            Some(200),
            Some("publisher"),
            Some("guid-2"),
        );
        store.upsert_feed_memory("https://example.com/pub.xml", &report, 100);

        assert!(
            store
                .should_skip_feed("https://example.com/pub.xml", None)
                .is_none()
        );
    }

    #[test]
    fn should_not_skip_musicl_feed() {
        // `stophammer` ADR 0060 §5: `musicL` is a medium of the index.
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("musicL"), Some("guid-3"));
        store.upsert_feed_memory("https://example.com/list.xml", &report, 100);

        assert!(
            store
                .should_skip_feed("https://example.com/list.xml", None)
                .is_none()
        );
    }

    #[test]
    fn should_not_skip_music_feed_with_any_letter_case() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("MUSIC"), Some("guid-4"));
        store.upsert_feed_memory("https://example.com/upper.xml", &report, 100);

        assert!(
            store
                .should_skip_feed("https://example.com/upper.xml", None)
                .is_none()
        );
    }

    #[test]
    fn should_not_skip_fetch_errors() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report(
            "fetch_error",
            Some("http 404 Not Found"),
            Some(404),
            None,
            None,
        );
        store.upsert_feed_memory("https://example.com/gone.xml", &report, 100);

        assert!(
            store
                .should_skip_feed("https://example.com/gone.xml", None)
                .is_none()
        );
    }

    #[test]
    fn should_not_skip_unknown_feed() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        // Feed not in memory at all
        assert!(
            store
                .should_skip_feed("https://example.com/new.xml", None)
                .is_none()
        );
    }

    #[test]
    fn skip_ttl_expires_old_decisions() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let db_path = tempdir.path().join("gossip_state.db");
        let store = ProgressStore::open(db_path.to_str().expect("utf-8 path"));

        let report = make_report("accepted", None, Some(200), Some("podcast"), None);
        store.upsert_feed_memory("https://example.com/old.xml", &report, 100);

        // Manually backdate last_attempted_at to 60 days ago
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let old_ts =
            i64::try_from(now_secs).expect("current timestamp should fit i64") - (60 * 86_400);
        store
            .conn
            .execute(
                "UPDATE gossip_feed_memory SET last_attempted_at = ?1 WHERE feed_url = ?2",
                params![old_ts, "https://example.com/old.xml"],
            )
            .expect("backdate");

        // Without TTL: still skipped
        assert!(
            store
                .should_skip_feed("https://example.com/old.xml", None)
                .is_some()
        );

        // With 30-day TTL: expired, should re-evaluate
        assert!(
            store
                .should_skip_feed("https://example.com/old.xml", Some(30))
                .is_none()
        );

        // With 90-day TTL: not yet expired, still skipped
        assert!(
            store
                .should_skip_feed("https://example.com/old.xml", Some(90))
                .is_some()
        );
    }

    #[test]
    fn high_water_mark_returns_newest_row() {
        let conn = create_test_archive(&[
            ("hash_a", "{}", 1000),
            ("hash_b", "{}", 2000),
            ("hash_c", "{}", 1500),
        ]);
        let hw = get_archive_high_water_mark(&conn).expect("should find max");
        assert_eq!(hw.created_at, 2000);
        assert_eq!(hw.hash, "hash_b");
    }

    #[test]
    fn high_water_mark_tiebreaks_by_hash_desc() {
        let conn = create_test_archive(&[
            ("aaa", "{}", 1000),
            ("zzz", "{}", 1000),
            ("mmm", "{}", 1000),
        ]);
        let hw = get_archive_high_water_mark(&conn).expect("should find max");
        assert_eq!(hw.created_at, 1000);
        assert_eq!(hw.hash, "zzz");
    }

    #[test]
    fn oldest_and_newest_created_at_give_the_limits_of_the_archive() {
        let conn = create_test_archive(&[
            ("hash_a", "{}", 2000),
            ("hash_b", "{}", 1000),
            ("hash_c", "{}", 1500),
        ]);
        assert_eq!(get_archive_oldest_created_at(&conn), Ok(Some(1000)));
        assert_eq!(get_archive_newest_created_at(&conn), Ok(Some(2000)));

        let empty = create_test_archive(&[]);
        assert_eq!(get_archive_oldest_created_at(&empty), Ok(None));
        assert_eq!(get_archive_newest_created_at(&empty), Ok(None));
        assert!(get_archive_high_water_mark(&empty).is_none());
    }

    /// Gives the steps of the query plan of `sql`. Each parameter is NULL,
    /// because the plan does not depend on the values.
    fn query_plan(conn: &Connection, sql: &str) -> Vec<String> {
        let mut stmt = conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("prepare the plan");
        stmt.query_map(
            rusqlite::params_from_iter(vec![rusqlite::types::Null; stmt.parameter_count()]),
            |row| row.get(3),
        )
        .expect("query the plan")
        .collect::<Result<_, _>>()
        .expect("read the plan")
    }

    #[test]
    fn archive_queries_use_the_listener_index() {
        let conn = create_test_archive(&[]);
        let queries = [
            ARCHIVE_OLDEST_CREATED_AT_SQL,
            ARCHIVE_NEWEST_CREATED_AT_SQL,
            ARCHIVE_HIGH_WATER_SQL,
            ARCHIVE_LEGACY_CURSOR_SQL,
            ARCHIVE_REPLAY_AFTER_CURSOR_SQL,
            ARCHIVE_REPLAY_SINCE_SQL,
            ARCHIVE_RECONCILIATION_SQL,
        ];
        for sql in queries {
            let plan = query_plan(&conn, sql);
            assert!(
                plan.iter().any(|step| step.starts_with("SEARCH messages"))
                    && !plan.iter().any(|step| step.starts_with("SCAN")),
                "this query reads the full podping archive. Give it a limit on \
                 `created_at`, which the listener indexes.\n{sql}\n{plan:#?}"
            );
        }

        // `LIMIT 1` stops this scan at its first row.
        let plan = query_plan(&conn, ARCHIVE_HAS_ROWS_SQL);
        assert!(
            plan.iter()
                .filter(|step| step.starts_with("SCAN messages"))
                .all(|step| step.contains("INDEX")),
            "{plan:#?}"
        );

        // A query that is not in this list gets no plan check.
        let (code, _) = include_str!("gossip.rs")
            .split_once("\nmod tests {")
            .expect("the test module is in this file");
        let listed: usize = queries
            .iter()
            .chain([&ARCHIVE_HAS_ROWS_SQL])
            .map(|sql| sql.matches("FROM messages").count())
            .sum();
        assert_eq!(
            code.matches("FROM messages").count(),
            listed,
            "put each archive query in an `ARCHIVE_*_SQL` constant and in the list of this test"
        );
    }

    #[test]
    fn continuity_check_accepts_valid_cursor() {
        let conn = create_test_archive(&[("hash_a", "{}", 1000), ("hash_b", "{}", 2000)]);
        let cursor = ArchiveCursor {
            created_at: 1000,
            hash: "hash_a".to_string(),
        };
        assert!(check_archive_continuity(&conn, &cursor).is_ok());
    }

    #[test]
    fn continuity_check_accepts_cursor_between_rows() {
        let conn = create_test_archive(&[("hash_a", "{}", 1000), ("hash_b", "{}", 2000)]);
        let cursor = ArchiveCursor {
            created_at: 1500,
            hash: "hash_x".to_string(),
        };
        assert!(check_archive_continuity(&conn, &cursor).is_ok());
    }

    #[test]
    fn continuity_check_rejects_stale_cursor() {
        let conn = create_test_archive(&[("hash_a", "{}", 1000), ("hash_b", "{}", 2000)]);
        let cursor = ArchiveCursor {
            created_at: 500,
            hash: "old".to_string(),
        };
        let result = check_archive_continuity(&conn, &cursor);
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("archive gap"));
    }

    #[test]
    fn a_publisher_reference_follow_reads_no_skip() {
        assert!(!super::follow_reads_skip(FollowLevel::Publisher, true));
        assert!(super::follow_reads_skip(FollowLevel::Listed, true));
        assert!(!super::follow_reads_skip(FollowLevel::Listed, false));
    }
}
