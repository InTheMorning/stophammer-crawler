use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, params};

use crate::crawl::CrawlReport;
use crate::node_mediums::NodeMediums;

fn unix_now() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before epoch")
            .as_secs(),
    )
    .unwrap_or(i64::MAX)
}

/// Shared cross-mode database that records feed outcomes so gossip, import,
/// and batch modes can skip feeds already known to be irrelevant (non-music).
pub struct FeedSkipDb {
    conn: Connection,
}

type SkipLookupRow = (Option<i64>, String, Option<String>, Option<String>, i64);

/// Days that a failure which repeats stops the fetch of its URL (ADR 0030
/// §A failure that repeats waits, `stophammer` repository). After this age,
/// one fetch tries the URL again.
pub const REPEATED_FAILURE_SKIP_DAYS: i64 = 7;

/// Days that a refusal `[publisher] publisher_not_named`, or a refusal of a
/// feed with no medium, stops the fetch of its URL (`stophammer` ADR 0110
/// §9.4). After this age, one fetch tries the URL again.
pub const PRIOR_REFUSAL_RETRY_DAYS: i64 = 30;

/// Gives the skip reason when `outcome` and `reason` are a failure that the
/// same body gives again at each fetch: a parse error, or a node `413`
/// (`stophammer` ADR 0110 §9.8). The caller has already checked that the
/// fetch gave `200`.
fn repeated_failure(outcome: &str, reason: Option<&str>) -> Option<String> {
    if is_retire_pending(reason) {
        return None;
    }
    match outcome {
        "parse_error" => Some(format!("prior parse error: {}", reason.unwrap_or_default())),
        "ingest_error" if reason.is_some_and(|r| r.starts_with("ingest http 413")) => {
            Some("prior node 413".to_string())
        }
        _ => None,
    }
}

/// Gives the skip reason for a prior refusal, or `None` (`stophammer`
/// ADR 0110 §9.4).
///
/// - A refusal for a medium of an `open` group causes no skip.
/// - A refusal for a medium of no `open` group causes a skip.
/// - `[publisher] publisher_not_named`, or a refusal of a feed with no
///   medium, causes a skip until `age_secs` is more than
///   [`PRIOR_REFUSAL_RETRY_DAYS`].
/// - No skip applies while the last answer has `retire_pending=true`.
///
/// A publisher feed with another refusal is not skipped. It can pass now,
/// because it can list only playlists (`stophammer` ADR 0101 §4), or because
/// it now carries a block that retires its record (`stophammer` ADR 0057 §3).
/// A person feed with a refusal is not skipped (`stophammer` ADR 0130 §6).
/// The shared skip list and the gossip feed memory both use this rule.
pub(crate) fn prior_medium_gate_skip(
    outcome: &str,
    reason: Option<&str>,
    medium: Option<&str>,
    groups: &NodeMediums,
    age_secs: i64,
) -> Option<String> {
    let retry_due = age_secs > PRIOR_REFUSAL_RETRY_DAYS * 86_400;
    let reason = reason?;
    if outcome != "rejected" && outcome != "skipped_known_irrelevant" {
        return None;
    }
    if reason.contains("retire_pending=true") {
        return None;
    }
    if reason == "[publisher] publisher_not_named" {
        return (!retry_due).then(|| format!("prior refusal: {reason}"));
    }
    if medium.is_some_and(|value| {
        matches!(
            stophammer_parser::medium_group::classify(Some(value)),
            stophammer_parser::medium_group::MediumClass::Publisher
                | stophammer_parser::medium_group::MediumClass::Person
        )
    }) {
        return None;
    }
    let medium_gate = reason.starts_with("[medium_music]") || reason.starts_with("[medium_group]");
    if !medium_gate {
        return None;
    }
    let Some(medium) = medium else {
        return (!retry_due).then(|| format!("prior medium-gate rejection: {reason}"));
    };
    if groups.is_open_medium(medium) {
        return None;
    }
    Some(format!("prior medium-gate rejection: {reason}"))
}

/// The skip reason of a body with a channel and no `podcast:medium` that
/// does not parse (`stophammer` ADR 0074 §3b).
pub(crate) const UNPARSED_NO_MEDIUM_SKIP_REASON: &str =
    "no podcast:medium in a body that does not parse";

/// Gives `true` for a medium that the crawler selects.
/// The crawler selects `publisher`, `person`, and each medium of an open group
/// (`stophammer` ADR 0110 §9.2 and ADR 0130 §6). Letter case has no effect.
/// A node with no `mediums` field gives `music`, `musicL`, `publisher` and `person`.
pub(crate) fn is_index_medium(raw_medium: &str, groups: &NodeMediums) -> bool {
    groups.selects_medium(raw_medium)
}

/// Gives `true` when a recorded outcome is a parse error for a channel with
/// no `<title>` or no `podcast:guid`, and with no `podcast:medium`
/// (`stophammer` ADR 0074 §3b). The medium gate of the node refuses a feed
/// with no medium, so the crawler skips such a body with no time limit. The
/// shared skip list and the import memory both use this rule. The caller
/// checks that the fetch gave `200`.
/// True when a kept reason tells that the node waits for a second answer
/// (`stophammer` ADR 0110 §10.5 and ADR 0121 §4).
pub(crate) fn is_retire_pending(reason: Option<&str>) -> bool {
    reason.is_some_and(|value| value.contains("retire_pending=true"))
}

pub(crate) fn is_unparsed_channel_without_medium(
    outcome: &str,
    reason: Option<&str>,
    raw_medium: Option<&str>,
) -> bool {
    outcome == "parse_error"
        && raw_medium.is_none()
        && reason.is_some_and(|r| {
            r.starts_with("missing podcast:guid") || r.starts_with("missing <title> element")
        })
}

impl FeedSkipDb {
    /// Open (or create) the shared skip database at `path`.
    /// Uses WAL journal mode and a 5-second busy timeout for safe concurrent
    /// access from multiple crawler processes.
    pub fn open(path: &str) -> Self {
        if let Some(parent) = std::path::Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).unwrap_or_else(|e| {
                panic!(
                    "failed to create feed skip DB directory {}: {e}",
                    parent.display()
                )
            });
        }

        let conn = Connection::open(path).expect("failed to open feed skip DB");
        conn.pragma_update(None, "journal_mode", "WAL")
            .expect("failed to set WAL journal mode on feed skip DB");
        conn.busy_timeout(Duration::from_secs(5))
            .expect("failed to set busy timeout on feed skip DB");
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS feed_outcomes (
                feed_url          TEXT PRIMARY KEY,
                fetch_http_status INTEGER,
                raw_medium        TEXT,
                fetch_outcome     TEXT NOT NULL,
                outcome_reason    TEXT,
                parsed_feed_guid  TEXT,
                source_mode       TEXT NOT NULL,
                first_seen_at     INTEGER NOT NULL,
                last_seen_at      INTEGER NOT NULL,
                seen_count        INTEGER NOT NULL DEFAULT 1
            )",
        )
        .expect("failed to create feed_outcomes table");

        Self { conn }
    }

    /// Check if a feed URL is known to be irrelevant (non-music, non-publisher),
    /// or gave a failure that repeats less than
    /// [`REPEATED_FAILURE_SKIP_DAYS`] ago.
    /// Returns `Some(reason)` if the feed should be skipped, `None` to proceed.
    /// When `ttl_days` is set, entries older than that are ignored (re-evaluated).
    #[cfg(test)]
    pub fn should_skip(&self, feed_url: &str, ttl_days: Option<u64>) -> Option<String> {
        self.should_skip_for_groups(feed_url, ttl_days, &NodeMediums::default_node())
    }

    /// This method uses the node groups to select feeds that the crawler skips.
    pub(crate) fn should_skip_for_groups(
        &self,
        feed_url: &str,
        ttl_days: Option<u64>,
        groups: &NodeMediums,
    ) -> Option<String> {
        let row: Option<SkipLookupRow> = self
            .conn
            .query_row(
                "SELECT fetch_http_status, fetch_outcome, outcome_reason, raw_medium, last_seen_at
                 FROM feed_outcomes WHERE feed_url = ?1",
                params![feed_url],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .ok();

        let (http_status, outcome, reason, medium, last_seen_at) = row?;

        // `stophammer` ADR 0121 §4: no skip applies while the node waits for
        // a second report of a body that does not parse.
        if is_retire_pending(reason.as_deref()) {
            return None;
        }

        if let Some(ttl) = ttl_days {
            let ttl_secs = i64::try_from(ttl.saturating_mul(86_400)).unwrap_or(i64::MAX);
            if unix_now().saturating_sub(last_seen_at) > ttl_secs {
                return None;
            }
        }

        // HTTP 200 with a medium outside the index (`stophammer` ADR 0060 §5)
        if http_status == Some(200)
            && let Some(ref m) = medium
            && !is_index_medium(m, groups)
            && !reason
                .as_deref()
                .is_some_and(|value| value.starts_with("ingest http 413"))
        {
            return Some(format!("known non-music medium: {m}"));
        }

        if let Some(skip) = prior_medium_gate_skip(
            &outcome,
            reason.as_deref(),
            medium.as_deref(),
            groups,
            unix_now().saturating_sub(last_seen_at),
        ) {
            return Some(skip);
        }

        // ADR 0074 §3b: a channel with no title or no GUID, and with no
        // medium, skips with no time limit.
        if http_status == Some(200)
            && is_unparsed_channel_without_medium(&outcome, reason.as_deref(), medium.as_deref())
        {
            return Some(UNPARSED_NO_MEDIUM_SKIP_REASON.to_string());
        }

        // A failure that repeats waits for REPEATED_FAILURE_SKIP_DAYS
        if http_status == Some(200)
            && unix_now().saturating_sub(last_seen_at) <= REPEATED_FAILURE_SKIP_DAYS * 86_400
            && let Some(skip) = repeated_failure(&outcome, reason.as_deref())
        {
            return Some(skip);
        }

        None
    }

    /// Record a crawl outcome into the shared skip DB.
    ///
    /// Only records outcomes where the feed was successfully fetched (HTTP 200)
    /// and parsed, giving us reliable medium information. Transient errors
    /// (timeouts, 5xx, DNS failures) are not recorded.
    pub fn record_outcome(&self, feed_url: &str, report: &CrawlReport, source_mode: &str) {
        let dominated_by_fetch_error = report.fetch_http_status.is_none()
            || report.fetch_http_status.is_some_and(|s| s != 200);

        // Medium-gate rejections always have http_status 200 (the fetch
        // succeeded, but the ingest server rejected the feed's medium).
        // Anything without a 200 fetch is a transient failure we should not
        // remember as a skip signal.
        if dominated_by_fetch_error {
            return;
        }

        let now = unix_now();
        let http_status = report.fetch_http_status.map(i64::from);
        let label = report.outcome.label();
        let reason = report.kept_reason();

        if let Err(e) = self.conn.execute(
            "INSERT INTO feed_outcomes (
                feed_url, fetch_http_status, raw_medium, fetch_outcome,
                outcome_reason, parsed_feed_guid, source_mode,
                first_seen_at, last_seen_at, seen_count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?8, 1)
            ON CONFLICT(feed_url) DO UPDATE SET
                fetch_http_status = excluded.fetch_http_status,
                raw_medium = excluded.raw_medium,
                fetch_outcome = excluded.fetch_outcome,
                outcome_reason = excluded.outcome_reason,
                parsed_feed_guid = excluded.parsed_feed_guid,
                source_mode = excluded.source_mode,
                last_seen_at = excluded.last_seen_at,
                seen_count = seen_count + 1",
            params![
                feed_url,
                http_status,
                report.raw_medium.as_deref(),
                label,
                reason,
                report.parsed_feed_guid.as_deref(),
                source_mode,
                now,
            ],
        ) {
            eprintln!("feed_skip: WARNING: failed to record outcome for {feed_url}: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crawl::{CrawlOutcome, CrawlReport};

    fn temp_db() -> String {
        let dir = tempfile::tempdir().expect("tmpdir");
        // Leak so the dir survives the test
        let path = dir.path().join("feed_skip.db");
        let s = path.to_str().unwrap().to_string();
        std::mem::forget(dir);
        s
    }

    fn report_with(
        outcome: CrawlOutcome,
        http_status: Option<u16>,
        medium: Option<&str>,
        guid: Option<&str>,
    ) -> CrawlReport {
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

    #[test]
    fn open_creates_schema() {
        let db = FeedSkipDb::open(&temp_db());
        let count: i64 = db
            .conn
            .query_row("SELECT COUNT(*) FROM feed_outcomes", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn unknown_url_returns_none() {
        let db = FeedSkipDb::open(&temp_db());
        assert_eq!(db.should_skip("https://example.com/feed.xml", None), None);
    }

    #[test]
    fn skips_non_music_medium() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Rejected {
                reason: "[medium_music] medium is absent".into(),
                warnings: vec![],
            },
            Some(200),
            Some("podcast"),
            None,
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");

        let reason = db
            .should_skip("https://example.com/feed.xml", None)
            .expect("should skip");
        assert!(reason.contains("known non-music medium: podcast"));
    }

    #[test]
    fn skips_medium_gate_rejection() {
        let db = FeedSkipDb::open(&temp_db());
        // A feed where raw_medium was absent — no medium field, but the server
        // rejected it with [medium_music].
        let report = report_with(
            CrawlOutcome::Rejected {
                reason: "[medium_music] medium is absent".into(),
                warnings: vec![],
            },
            Some(200),
            None,
            None,
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");

        let reason = db
            .should_skip("https://example.com/feed.xml", None)
            .expect("should skip");
        assert!(reason.contains("prior medium-gate rejection"));
    }

    #[test]
    fn does_not_skip_person_after_refusal() {
        let directory = tempfile::tempdir().expect("create test directory");
        let db = FeedSkipDb::open(directory.path().join("skip.db").to_str().unwrap());
        let url = "https://person.example/feed.xml";
        for medium in ["person", " Person ", "PERSON"] {
            for reason in [
                "[person] person_not_named",
                "[medium_music] unknown medium",
                "[medium_group] unknown medium",
            ] {
                let report = report_with(
                    CrawlOutcome::Rejected {
                        reason: reason.into(),
                        warnings: vec![],
                    },
                    Some(200),
                    Some(medium),
                    None,
                );
                db.record_outcome(url, &report, "test");
                assert_eq!(db.should_skip(url, None), None);
                for outcome in ["rejected", "skipped_known_irrelevant"] {
                    assert_eq!(
                        prior_medium_gate_skip(
                            outcome,
                            Some(reason),
                            Some(medium),
                            &NodeMediums::default_node(),
                            0,
                        ),
                        None
                    );
                }
            }
        }
    }

    #[test]
    fn does_not_skip_publisher_after_medium_music_rejection() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Rejected {
                reason: "[medium_music] publisher feed has no remoteItem with medium='music'"
                    .into(),
                warnings: vec![],
            },
            Some(200),
            Some("publisher"),
            None,
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");

        assert_eq!(
            db.should_skip("https://example.com/feed.xml", None),
            None,
            "a publisher can list a playlist after this rejection (stophammer ADR 0101 §4)"
        );
    }

    #[test]
    fn skips_prior_skipped_known_irrelevant_medium_gate_rows() {
        let db = FeedSkipDb::open(&temp_db());
        db.conn
            .execute(
                "INSERT INTO feed_outcomes (
                    feed_url, fetch_http_status, raw_medium, fetch_outcome,
                    outcome_reason, parsed_feed_guid, source_mode,
                    first_seen_at, last_seen_at, seen_count
                ) VALUES (?1, 200, NULL, 'skipped_known_irrelevant', ?2, NULL, 'import', ?3, ?3, 2)",
                params![
                    "https://example.com/feed.xml",
                    "[medium_music] podcast:medium absent — must be 'music', 'publisher', or 'musicL'",
                    unix_now()
                ],
            )
            .expect("seed prior skipped row");

        let reason = db
            .should_skip("https://example.com/feed.xml", None)
            .expect("should skip");
        assert!(reason.contains("prior medium-gate rejection"));
    }

    #[test]
    fn does_not_skip_music() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Accepted { warnings: vec![] },
            Some(200),
            Some("music"),
            Some("guid-1"),
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");
        assert_eq!(db.should_skip("https://example.com/feed.xml", None), None);
    }

    #[test]
    fn does_not_skip_publisher() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Accepted { warnings: vec![] },
            Some(200),
            Some("publisher"),
            Some("guid-1"),
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");
        assert_eq!(db.should_skip("https://example.com/feed.xml", None), None);
    }

    #[test]
    fn does_not_skip_musicl() {
        // `stophammer` ADR 0060 §5: `musicL` is a medium of the index.
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Accepted { warnings: vec![] },
            Some(200),
            Some("musicL"),
            Some("guid-1"),
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");
        assert_eq!(db.should_skip("https://example.com/feed.xml", None), None);
    }

    #[test]
    fn does_not_record_fetch_errors() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::FetchError {
                reason: "http 503 Service Unavailable".into(),
                retryable: true,
                retry_after_secs: None,
            },
            Some(503),
            None,
            None,
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");

        let count: i64 = db
            .conn
            .query_row("SELECT COUNT(*) FROM feed_outcomes", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn ttl_expires_old_decisions() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Rejected {
                reason: "[medium_music] medium is absent".into(),
                warnings: vec![],
            },
            Some(200),
            Some("podcast"),
            None,
        );
        db.record_outcome("https://example.com/feed.xml", &report, "test");

        // Backdate last_seen_at to 10 days ago
        db.conn
            .execute(
                "UPDATE feed_outcomes SET last_seen_at = ?1 WHERE feed_url = ?2",
                params![unix_now() - 10 * 86_400, "https://example.com/feed.xml"],
            )
            .unwrap();

        // TTL of 7 days — should expire
        assert_eq!(
            db.should_skip("https://example.com/feed.xml", Some(7)),
            None,
        );

        // TTL of 30 days — should still skip
        assert!(
            db.should_skip("https://example.com/feed.xml", Some(30))
                .is_some()
        );
    }

    #[test]
    fn increments_seen_count() {
        let db = FeedSkipDb::open(&temp_db());
        let report = report_with(
            CrawlOutcome::Accepted { warnings: vec![] },
            Some(200),
            Some("music"),
            Some("guid-1"),
        );
        db.record_outcome("https://example.com/feed.xml", &report, "gossip");
        db.record_outcome("https://example.com/feed.xml", &report, "import");

        let (count, mode): (i64, String) = db
            .conn
            .query_row(
                "SELECT seen_count, source_mode FROM feed_outcomes WHERE feed_url = ?1",
                params!["https://example.com/feed.xml"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(count, 2);
        assert_eq!(mode, "import"); // last writer wins
    }

    #[test]
    fn a_node_with_no_groups_selects_music() {
        let groups = NodeMediums::default_node();
        for medium in ["music", "musicL", "publisher", "person"] {
            assert!(
                is_index_medium(medium, &groups),
                "{medium} must be selected"
            );
        }
        assert!(!is_index_medium("podcast", &groups));
    }

    #[test]
    fn the_selection_follows_the_groups() {
        use stophammer_parser::medium_group::{Admission, NodeMedium};
        let groups = NodeMediums::from_entries(vec![
            NodeMedium {
                group: "music".into(),
                admission: Admission::Open,
            },
            NodeMedium {
                group: "podcast".into(),
                admission: Admission::Open,
            },
        ]);
        assert!(is_index_medium("podcast", &groups));
        let list = NodeMediums::from_entries(vec![NodeMedium {
            group: "podcast".into(),
            admission: Admission::List,
        }]);
        assert!(!is_index_medium("podcast", &list));
    }

    #[test]
    fn medium_check_is_case_insensitive() {
        let db = FeedSkipDb::open(&temp_db());
        for medium in &["Music", "MUSIC", "music"] {
            let report = report_with(
                CrawlOutcome::Accepted { warnings: vec![] },
                Some(200),
                Some(medium),
                None,
            );
            let url = format!("https://example.com/{medium}.xml");
            db.record_outcome(&url, &report, "test");
            assert_eq!(db.should_skip(&url, None), None, "should not skip {medium}");
        }
    }

    fn backdate(db: &FeedSkipDb, url: &str, days: i64) {
        db.conn
            .execute(
                "UPDATE feed_outcomes SET last_seen_at = ?1 WHERE feed_url = ?2",
                params![unix_now() - days * 86_400, url],
            )
            .unwrap();
    }

    fn node_413() -> CrawlOutcome {
        CrawlOutcome::IngestError {
            reason: "ingest http 413 Payload Too Large: length limit exceeded".into(),
            retryable: false,
            retry_after_secs: None,
        }
    }

    #[test]
    fn parse_error_skips_for_seven_days() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/feed.xml";
        let report = report_with(
            CrawlOutcome::ParseError("undefined entity".into()),
            Some(200),
            None,
            None,
        );
        db.record_outcome(url, &report, "gossip");

        let reason = db.should_skip(url, None).expect("a new parse error skips");
        assert!(reason.contains("prior parse error"), "reason was {reason}");

        backdate(&db, url, 6);
        assert!(db.should_skip(url, None).is_some(), "6 days still skips");

        backdate(&db, url, 8);
        assert_eq!(db.should_skip(url, None), None, "8 days fetches again");
    }

    #[test]
    fn a_413_skips_each_feed() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/big.xml";
        db.record_outcome(
            url,
            &report_with(node_413(), Some(200), Some("podcast"), None),
            "gossip",
        );

        let reason = db.should_skip(url, None).expect("a new 413 skips");
        assert!(reason.contains("413"), "reason was {reason}");

        backdate(&db, url, 8);
        assert_eq!(db.should_skip(url, None), None, "8 days fetches again");
    }

    #[test]
    fn the_prior_refusal_skips() {
        use stophammer_parser::medium_group::{Admission, NodeMedium};
        let groups = NodeMediums::from_entries(vec![NodeMedium {
            group: "music".into(),
            admission: Admission::Open,
        }]);
        let new = 0;
        let old = (PRIOR_REFUSAL_RETRY_DAYS + 1) * 86_400;
        let skip = |reason: &str, medium: Option<&str>, age: i64| {
            prior_medium_gate_skip("rejected", Some(reason), medium, &groups, age)
        };

        assert_eq!(
            skip("[medium_group] closed", Some("music"), new),
            None,
            "a refusal for a medium of an open group causes no skip"
        );
        assert!(
            skip("[medium_music] closed", Some("podcast"), old).is_some(),
            "a refusal for a medium of no open group skips with no time limit"
        );
        assert!(
            skip("[medium_group] closed", Some("podcast"), new).is_some(),
            "the prefix [medium_group] reads as [medium_music]"
        );
        assert!(skip("[publisher] publisher_not_named", Some("publisher"), new).is_some());
        assert_eq!(
            skip("[publisher] publisher_not_named", Some("publisher"), old),
            None,
            "publisher_not_named skips for 30 days only"
        );
        assert!(skip("[medium_group] absent", None, new).is_some());
        assert_eq!(
            skip("[medium_group] absent", None, old),
            None,
            "a refusal of a feed with no medium skips for 30 days only"
        );
        assert_eq!(
            skip(
                "[medium_group] closed [retire_pending=true]",
                Some("podcast"),
                new
            ),
            None,
            "a pending retirement must not add a feed skip"
        );
    }

    #[test]
    fn node_413_with_a_medium_skips_for_seven_days() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/big-music.xml";
        db.record_outcome(
            url,
            &report_with(node_413(), Some(200), Some("music"), None),
            "gossip",
        );
        assert!(
            db.should_skip(url, None).is_some(),
            "the 413 must skip a feed with a medium"
        );
    }

    /// The report of a body that does not parse (ADR 0074 §3a): a parse
    /// error after a `200`, with the `raw_medium` of the failure.
    fn unparsed_report(reason: &str, medium: Option<&str>) -> CrawlReport {
        report_with(
            CrawlOutcome::ParseError(reason.into()),
            Some(200),
            medium,
            None,
        )
    }

    /// ADR 0074 §3b, row 1: no GUID, medium `podcast`.
    #[test]
    fn feed_skip_no_guid_with_podcast_medium_skips_as_non_music() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/podcast.xml";
        db.record_outcome(
            url,
            &unparsed_report("missing podcast:guid", Some("podcast")),
            "test",
        );
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some("known non-music medium: podcast"),
            "a podcast body with no GUID must skip as a non-music medium"
        );
    }

    /// ADR 0074 §3b, row 2: no GUID, no medium.
    #[test]
    fn feed_skip_no_guid_with_no_medium_skips_with_no_time_limit() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/no-medium.xml";
        db.record_outcome(url, &unparsed_report("missing podcast:guid", None), "test");
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some(UNPARSED_NO_MEDIUM_SKIP_REASON),
        );
        backdate(&db, url, 30);
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some(UNPARSED_NO_MEDIUM_SKIP_REASON),
            "the skip of a body with no medium has no time limit"
        );
    }

    #[test]
    fn adr0121_pending_answer_gets_no_medium_skip() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/now-a-podcast.xml";
        let mut report = unparsed_report("missing podcast:guid", Some("podcast"));
        report.report_again = Some(crate::crawl::NOT_A_FEED_PENDING_REASON);
        db.record_outcome(url, &report, "gossip");
        assert_eq!(
            db.should_skip(url, None),
            None,
            "stophammer ADR 0121 fix: a retire_pending answer must not get a medium skip"
        );
    }

    #[test]
    fn adr0121_pending_answer_is_not_a_repeated_failure() {
        assert_eq!(
            repeated_failure(
                "parse_error",
                Some("source_not_a_feed [retire_pending=true]")
            ),
            None,
            "stophammer ADR 0121 fix: a parse error with retire_pending=true must not skip"
        );
        assert!(
            repeated_failure("parse_error", Some("missing podcast:guid")).is_some(),
            "stophammer ADR 0121 fix: a parse error with no pending answer keeps its skip"
        );
    }

    #[test]
    fn adr0121_pending_parse_error_does_not_skip_the_next_fetch() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/no-medium.xml";
        let mut report = unparsed_report("missing podcast:guid", None);
        report.report_again = Some(crate::crawl::NOT_A_FEED_PENDING_REASON);
        db.record_outcome(url, &report, "gossip");
        assert_eq!(
            db.should_skip(url, None),
            None,
            "stophammer ADR 0121 fix: retire_pending parse error must not skip a fetch"
        );
    }

    /// ADR 0074 §3b, row 3: no title, no medium.
    #[test]
    fn feed_skip_no_title_with_no_medium_skips_with_no_time_limit() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/no-title.xml";
        db.record_outcome(
            url,
            &unparsed_report("missing <title> element", None),
            "test",
        );
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some(UNPARSED_NO_MEDIUM_SKIP_REASON),
        );
    }

    /// ADR 0074 §3b, row 4: no GUID, medium `music`, seen now.
    #[test]
    fn feed_skip_no_guid_with_music_medium_seen_now_skips_as_a_parse_error() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/music.xml";
        db.record_outcome(
            url,
            &unparsed_report("missing podcast:guid", Some("music")),
            "test",
        );
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some("prior parse error: missing podcast:guid"),
        );
    }

    /// ADR 0074 §3b, row 5: no GUID, medium `music`, seen 8 days ago.
    #[test]
    fn feed_skip_no_guid_with_music_medium_seen_8_days_ago_does_not_skip() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/music.xml";
        db.record_outcome(
            url,
            &unparsed_report("missing podcast:guid", Some("music")),
            "test",
        );
        backdate(&db, url, 8);
        assert_eq!(
            db.should_skip(url, None),
            None,
            "a music feed that adds its GUID is fetched again after 7 days"
        );
    }

    /// ADR 0074 §3b, the `musicL` case (ADR 0060 §5): no GUID, medium
    /// `musicL`. `musicL` is a medium of the index, so the parse error keeps
    /// the 7-day rule, not the no-time-limit rule of a body with no medium.
    #[test]
    fn feed_skip_no_guid_with_musicl_medium_keeps_the_seven_day_rule() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/musicl.xml";
        db.record_outcome(
            url,
            &unparsed_report("missing podcast:guid", Some("musicL")),
            "test",
        );
        assert_eq!(
            db.should_skip(url, None).as_deref(),
            Some("prior parse error: missing podcast:guid"),
            "a musicL body with no GUID skips as a parse error, seen now"
        );

        backdate(&db, url, 8);
        assert_eq!(
            db.should_skip(url, None),
            None,
            "a musicL feed that adds its GUID is fetched again after 7 days"
        );
    }

    #[test]
    fn unparsed_channel_rule_needs_a_parse_error_with_no_medium() {
        assert!(is_unparsed_channel_without_medium(
            "parse_error",
            Some("missing podcast:guid"),
            None
        ));
        assert!(is_unparsed_channel_without_medium(
            "parse_error",
            Some("missing <title> element"),
            None
        ));
        assert!(
            !is_unparsed_channel_without_medium(
                "parse_error",
                Some("missing podcast:guid"),
                Some("music")
            ),
            "a body with a medium is not this rule"
        );
        assert!(
            !is_unparsed_channel_without_medium("parse_error", Some("malformed XML: x"), None),
            "malformed XML keeps the 7-day rule"
        );
        assert!(
            !is_unparsed_channel_without_medium(
                "parse_error",
                Some("missing <channel> element"),
                None
            ),
            "a body with no channel keeps the 7-day rule"
        );
        assert!(!is_unparsed_channel_without_medium(
            "rejected",
            Some("missing podcast:guid"),
            None
        ));
    }

    #[test]
    fn other_ingest_errors_do_not_skip() {
        let db = FeedSkipDb::open(&temp_db());
        let url = "https://example.com/feed.xml";
        let report = report_with(
            CrawlOutcome::IngestError {
                reason: "ingest http 429 Too Many Requests".into(),
                retryable: true,
                retry_after_secs: None,
            },
            Some(200),
            None,
            None,
        );
        db.record_outcome(url, &report, "import");
        assert_eq!(db.should_skip(url, None), None, "a 429 is never skipped");
    }
}
