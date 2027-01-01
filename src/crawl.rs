use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::header::{
    ACCEPT, ETAG, HeaderMap, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, LOCATION, RETRY_AFTER,
};
use sha2::{Digest, Sha256};
use stophammer_parser::medium_group::{self, MediumGroup};
use stophammer_parser::profile;
use stophammer_parser::types::IngestFeedData;

use crate::chapters::{ChaptersReader, EpisodeTitles};
use crate::feed_cache::{CachedFeed, FeedCacheDb, FetchedFeed, unix_now};
use crate::fetch_guard;

const HTTP_ERROR_PREVIEW_LIMIT: usize = 160;

/// The `User-Agent` value of each request, when no other value is set. Some
/// hosts refuse a request with no `User-Agent`: `files.catbox.moe` resets the
/// connection, and `hogstory.net` gives `403`.
pub const DEFAULT_USER_AGENT: &str = concat!(
    "stophammer-crawler/",
    env!("CARGO_PKG_VERSION"),
    " (+https://musicindex.org)"
);

/// Shared fetch cache handle (ADR 0050 §1, `stophammer` repository).
///
/// A mode opens one `FeedCacheDb` and shares this handle with every task
/// that fetches a feed. Each use of the store takes the lock for one call
/// only, and releases it before any `.await`.
pub type FeedCache = Arc<Mutex<FeedCacheDb>>;

/// Configuration shared by all crawl modes.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is an independent, unrelated switch on one part of the fetch or ingest \
              pipeline (force reingest, revalidation, private-target tests, gone reporting); no \
              two ever change together, so an enum would not share a variant"
)]
pub struct CrawlConfig {
    pub crawl_token: String,
    pub ingest_url: String,
    pub user_agent: String,
    pub fetch_timeout: Duration,
    pub ingest_timeout: Duration,
    /// When true, the ingest server skips the content-hash dedup check.
    pub force_reingest: bool,
    /// When true, the crawler sends a conditional GET for a URL the cache
    /// already holds (ADR 0050 §2 and §5, `stophammer` repository). A pass
    /// with `--no-revalidate` sets this to `false`.
    pub revalidate: bool,
    /// When true, the redirect loop skips the address check of ADR 0054 §1
    /// (`stophammer` repository). The check runs before each request.
    /// Production code must always keep this `false`. A test that fetches
    /// a local stub server sets it to `true`. The resolver does not run
    /// for an IP literal. Without this switch, the loop would reject the
    /// stub's own loopback address.
    pub allow_private_targets: bool,
    /// When true, a `404` or `410` from the requested URL, with no redirect
    /// before it, posts one gone report (ADR 0067 §1), and an unparseable
    /// `200` body posts one report (ADR 0121 §1), to the node.
    /// The `feed`, `refresh` and `gossip` modes
    /// set this. `import` and `ndjson` leave it `false`, because they fetch
    /// feeds the index does not hold.
    pub report_gone: bool,
    /// Groups that gossip and import may discover without an existing node record.
    pub discover_groups: Option<Vec<MediumGroup>>,
    /// Reads the chapters files before a submission (`stophammer` ADR 0136
    /// §1). `None` by default. The `feed`, `refresh`, `podcastindex` and
    /// `gossip` modes set it.
    chapters: Option<ChaptersReader>,
    /// Dedicated HTTP client for ingest POSTs, built with connection pooling
    /// disabled so stale keep-alive sockets never cause spurious failures.
    ingest_client: reqwest::Client,
}

impl CrawlConfig {
    pub fn from_env_with_force(force_reingest: bool) -> Self {
        let ingest_timeout = Duration::from_secs(10);
        Self {
            crawl_token: std::env::var("CRAWL_TOKEN").expect("CRAWL_TOKEN is required"),
            ingest_url: std::env::var("INGEST_URL")
                .unwrap_or_else(|_| "http://localhost:8008/ingest/feed".to_string()),
            user_agent: DEFAULT_USER_AGENT.to_string(),
            fetch_timeout: Duration::from_secs(20),
            ingest_timeout,
            force_reingest,
            revalidate: true,
            allow_private_targets: false,
            report_gone: false,
            discover_groups: None,
            chapters: None,
            ingest_client: Self::build_ingest_client(ingest_timeout),
        }
    }

    /// Placeholder config for dry-run modes that skip the ingest POST.
    pub fn dry_run(user_agent: &str, fetch_timeout: Duration) -> Self {
        let ingest_timeout = Duration::from_secs(10);
        Self {
            crawl_token: String::new(),
            ingest_url: String::new(),
            user_agent: user_agent.to_string(),
            fetch_timeout,
            ingest_timeout,
            force_reingest: false,
            revalidate: true,
            allow_private_targets: false,
            report_gone: false,
            discover_groups: None,
            chapters: None,
            ingest_client: Self::build_ingest_client(ingest_timeout),
        }
    }

    /// Change whether the crawler sends a conditional GET (ADR 0050 §5,
    /// `stophammer` repository).
    #[must_use]
    pub fn with_revalidate(mut self, revalidate: bool) -> Self {
        self.revalidate = revalidate;
        self
    }

    /// Change whether a gone answer posts a report to the node (ADR 0067
    /// §1, `stophammer` repository).
    #[must_use]
    pub fn with_report_gone(mut self, report_gone: bool) -> Self {
        self.report_gone = report_gone;
        self
    }

    /// Enable the discovery check for the given groups.
    #[must_use]
    pub fn with_discover_groups(mut self, groups: Vec<MediumGroup>) -> Self {
        self.discover_groups = Some(groups);
        self
    }

    /// Read the chapters files before each submission of a feed body, and
    /// send the chapter titles (`stophammer` ADR 0136 §1 and §4).
    #[must_use]
    pub(crate) fn with_chapters_reader(mut self, reader: ChaptersReader) -> Self {
        self.chapters = Some(reader);
        self
    }

    fn build_ingest_client(timeout: Duration) -> reqwest::Client {
        reqwest::Client::builder()
            .user_agent(DEFAULT_USER_AGENT)
            .pool_max_idle_per_host(0)
            .connect_timeout(timeout)
            .build()
            .expect("failed to build ingest HTTP client")
    }
}

/// Outcome of a single feed crawl attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CrawlOutcome {
    Accepted {
        warnings: Vec<String>,
    },
    Rejected {
        reason: String,
        warnings: Vec<String>,
    },
    NoChange,
    FetchError {
        reason: String,
        retryable: bool,
        retry_after_secs: Option<u64>,
    },
    ParseError(String),
    IngestError {
        reason: String,
        retryable: bool,
        retry_after_secs: Option<u64>,
    },
}

impl std::fmt::Display for CrawlOutcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Accepted { warnings } => {
                write!(f, "accepted")?;
                for w in warnings {
                    write!(f, " [{w}]")?;
                }
                Ok(())
            }
            Self::Rejected { reason, warnings } => {
                write!(f, "rejected: {reason}")?;
                for w in warnings {
                    write!(f, " [{w}]")?;
                }
                Ok(())
            }
            Self::NoChange => write!(f, "no_change"),
            Self::FetchError { reason, .. } => write!(f, "fetch_error: {reason}"),
            Self::ParseError(e) => write!(f, "parse_error: {e}"),
            Self::IngestError { reason, .. } => write!(f, "ingest_error: {reason}"),
        }
    }
}

impl CrawlOutcome {
    /// Returns `true` when the rejection was caused by `[medium_music]`,
    /// i.e. the feed's `podcast:medium` is not `"music"`.
    #[must_use]
    pub fn is_medium_rejection(&self) -> bool {
        matches!(self, Self::Rejected { reason, .. } if reason.starts_with("[medium_music]"))
    }

    /// Returns `true` when the cache must keep no row for this outcome.
    ///
    /// A medium rejection: the shared skip list stops the next fetch, so the
    /// body is never used again. An ingest answer of `413`: the node refuses
    /// a request body over its limit, and it refuses the same body each time,
    /// so a kept body only fails again. Both are mostly large podcast feeds,
    /// and one such body can hold tens of MiB.
    #[must_use]
    pub fn keeps_no_cache_row(&self) -> bool {
        self.is_medium_rejection()
            || matches!(self, Self::IngestError { reason, .. } if reason.starts_with("ingest http 413"))
    }

    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::FetchError {
                retryable: true,
                ..
            } | Self::IngestError {
                retryable: true,
                ..
            }
        )
    }

    #[must_use]
    pub fn retry_delay(&self, attempt: u32) -> Option<Duration> {
        if !self.is_retryable() {
            return None;
        }

        let retry_after_secs = match self {
            Self::FetchError {
                retry_after_secs, ..
            }
            | Self::IngestError {
                retry_after_secs, ..
            } => *retry_after_secs,
            _ => None,
        };

        Some(retry_after_secs.map_or_else(
            || Duration::from_secs(1_u64 << (attempt.saturating_sub(1))),
            Duration::from_secs,
        ))
    }

    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Self::Accepted { .. } => "accepted",
            Self::Rejected { reason, .. } if reason == "not_discovered" => "not_discovered",
            Self::Rejected { .. } => "rejected",
            Self::NoChange => "no_change",
            Self::FetchError { .. } => "fetch_error",
            Self::ParseError(_) => "parse_error",
            Self::IngestError { .. } => "ingest_error",
        }
    }

    #[must_use]
    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Rejected { reason, .. }
            | Self::FetchError { reason, .. }
            | Self::ParseError(reason)
            | Self::IngestError { reason, .. } => Some(reason.as_str()),
            Self::Accepted { .. } | Self::NoChange => None,
        }
    }
}

/// One redirect hop of a feed fetch (`stophammer` ADR 0052 §2).
///
/// `url` is the URL that answered with the redirect. `status` is its HTTP
/// status.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RedirectHop {
    pub url: String,
    pub status: u16,
}

/// The redirect statuses this crawler follows itself (`stophammer` ADR 0052
/// §2). Each feed fetch client turns its own redirect policy off, so the
/// crawler can put a conditional header on every hop.
const REDIRECT_STATUSES: [u16; 5] = [301, 302, 303, 307, 308];

/// The most redirect hops one fetch follows (`stophammer` ADR 0052 §2). This
/// is the limit `reqwest`'s own default redirect policy used before this
/// change.
const MAX_REDIRECT_HOPS: usize = 10;

/// The most bytes a decoded feed body may hold (`stophammer` ADR 0054 §2).
pub const MAX_FEED_BODY_BYTES: usize = 16 * 1024 * 1024;

/// A body read that [`read_capped_body`] stopped (`stophammer` ADR 0054 §2).
pub(crate) enum BodyReadError {
    /// The body passed the limit of the read. Not retryable. A later
    /// attempt would meet the same body.
    TooLarge,
    /// The read itself failed, the same way a plain `resp.bytes()` call
    /// could fail before this change.
    Fetch(reqwest::Error),
}

impl BodyReadError {
    pub(crate) fn reason(&self) -> String {
        match self {
            Self::TooLarge => "body_too_large".to_string(),
            Self::Fetch(e) => e.to_string(),
        }
    }

    fn retryable(&self) -> bool {
        !matches!(self, Self::TooLarge)
    }
}

/// Reads `resp`'s body, and stops as soon as it would pass `max_bytes`. A
/// feed uses [`MAX_FEED_BODY_BYTES`] (`stophammer` ADR 0054 §2), and a
/// chapters file uses a smaller limit (`stophammer` ADR 0136 §1).
///
/// A `Content-Length` header over the limit fails before the first chunk.
/// Past that check, this reads the body one chunk at a time, so a large
/// body never sits in one single allocation the size of the whole transfer
/// before the size check runs. The limit applies after decompression: a
/// chunk from `resp.chunk()` is already decoded.
pub(crate) async fn read_capped_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, BodyReadError> {
    if let Some(declared_len) = resp.content_length() {
        let max_len = u64::try_from(max_bytes).unwrap_or(u64::MAX);
        if declared_len > max_len {
            return Err(BodyReadError::TooLarge);
        }
    }

    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(BodyReadError::Fetch)? {
        if body.len() + chunk.len() > max_bytes {
            return Err(BodyReadError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// One failed attempt of [`fetch_following_redirects`]. It holds a reason,
/// and whether the crawler should retry the fetch later. A rejection of
/// ADR 0054 §1 (`stophammer` repository) is never retryable. A later
/// attempt would see the same address.
pub(crate) struct FetchLoopError {
    pub(crate) reason: String,
    retryable: bool,
}

impl FetchLoopError {
    fn retryable(reason: String) -> Self {
        Self {
            reason,
            retryable: true,
        }
    }

    fn not_public(reason: String) -> Self {
        Self {
            reason,
            retryable: false,
        }
    }
}

/// Sends a request, and follows each redirect answer to its `Location`
/// header (`stophammer` ADR 0052 §2).
///
/// `build_request` builds the request for one URL. The helper calls it
/// again for each hop, with that hop's URL. A caller puts the same headers
/// on every request this way, for example the conditional headers of ADR
/// 0050.
///
/// Before each request, this checks the target against ADR 0054 §1
/// (`stophammer` repository). It rejects a target that is not public,
/// unless `allow_private_targets` is `true`. The client's own resolver can
/// also reject a target. This function finds that rejection in the error
/// chain of the failed request.
///
/// Gives the last response, and the hops in order. `url` on a hop is the
/// URL that answered with the redirect. A relative `Location` resolves
/// against the current URL. A redirect answer with no `Location` header, or
/// with one that does not parse, stops the chain there: that answer becomes
/// the last response. More than 10 hops gives a fetch error, the same limit
/// `reqwest`'s own default policy gave before this change.
pub(crate) async fn fetch_following_redirects(
    start_url: &str,
    allow_private_targets: bool,
    build_request: impl Fn(&str) -> reqwest::RequestBuilder,
) -> Result<(reqwest::Response, Vec<RedirectHop>), FetchLoopError> {
    let mut current_url = start_url.to_string();
    let mut hops = Vec::new();

    loop {
        if !allow_private_targets {
            let target = reqwest::Url::parse(&current_url)
                .map_err(|e| FetchLoopError::retryable(format!("invalid URL: {e}")))?;
            fetch_guard::check_target(&target).map_err(FetchLoopError::not_public)?;
        }

        let resp = match build_request(&current_url).send().await {
            Ok(resp) => resp,
            Err(e) => {
                return Err(match fetch_guard::non_public_rejection(&e) {
                    Some(reason) => FetchLoopError::not_public(reason),
                    None => FetchLoopError::retryable(e.to_string()),
                });
            }
        };

        let status = resp.status().as_u16();
        if !REDIRECT_STATUSES.contains(&status) {
            return Ok((resp, hops));
        }

        if hops.len() >= MAX_REDIRECT_HOPS {
            return Err(FetchLoopError::retryable(format!(
                "too many redirects (more than {MAX_REDIRECT_HOPS} hops)"
            )));
        }

        let Some(location) = header_str(resp.headers(), LOCATION) else {
            return Ok((resp, hops));
        };
        let Ok(next_url) = reqwest::Url::parse(&current_url).and_then(|base| base.join(&location))
        else {
            return Ok((resp, hops));
        };

        hops.push(RedirectHop {
            url: current_url,
            status,
        });
        current_url = next_url.to_string();
    }
}

/// Importer-facing details preserved from the shared crawl pipeline.
#[derive(Debug, Clone, PartialEq)]
pub struct CrawlReport {
    pub outcome: CrawlOutcome,
    pub fetch_http_status: Option<u16>,
    pub raw_medium: Option<String>,
    pub parsed_feed_guid: Option<String>,
    pub final_url: Option<String>,
    pub content_sha256: Option<String>,
    pub raw_xml: Option<String>,
    pub parsed_feed: Option<IngestFeedData>,
    /// The redirect hops of the fetch that produced this report
    /// (`stophammer` ADR 0052 §2). Empty when the fetch had no redirect, or
    /// when the report did not come from a live fetch.
    pub redirects: Vec<RedirectHop>,
    /// `true` when this report is a wasted `200` (`stophammer` ADR 0072 §6,
    /// which amends ADR 0050 §6): a conditional request got back a `200`
    /// whose body hashes the same as the cached row. `false` by default,
    /// and on every report that is not a live `200` fetch.
    pub wasted_200: bool,
    /// The node reason to keep when the crawler must send the report of a
    /// body that does not parse again at the next fetch (`stophammer`
    /// ADR 0121 §4): the node answered `retire_pending: true`, or the post
    /// got no valid answer. `None` for each other report.
    pub(crate) report_again: Option<&'static str>,
}

impl CrawlReport {
    /// The answer label to keep in the fetch cache and the skip tables.
    /// A report to send again keeps `rejected` (`stophammer` ADR 0121 §4).
    pub(crate) fn kept_label(&self) -> &str {
        if self.report_again.is_some() {
            "rejected"
        } else {
            self.outcome.label()
        }
    }

    /// The answer reason to keep in the fetch cache and the skip tables.
    /// A report to send again keeps a reason with `retire_pending=true`, so
    /// the next fetch sends it and no skip applies (`stophammer` ADR 0121 §4).
    pub(crate) fn kept_reason(&self) -> Option<&str> {
        self.report_again.or_else(|| self.outcome.reason())
    }

    #[must_use]
    pub fn is_retryable(&self) -> bool {
        self.outcome.is_retryable()
    }
}

#[derive(serde::Deserialize)]
struct IngestResponse {
    #[serde(default)]
    accepted: bool,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    warnings: Option<Vec<String>>,
    #[serde(default)]
    retire_pending: Option<bool>,
}

/// A feed body that the parser does not accept (`stophammer` ADR 0074 §3a).
///
/// `reason` is the `Display` text of the parser error. It names the missing
/// element, or the XML fault. `raw_medium` is the `podcast:medium` of the
/// channel, when the parser found a channel with a medium.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParseFailure {
    reason: String,
    raw_medium: Option<String>,
}

/// Parse a feed body with the stophammer profile (`stophammer` ADR 0074 §3).
///
/// The crawler gives no fallback GUID. A body with no `<channel>`, no
/// `<title>` or no `podcast:guid` is a failure, as malformed XML is. The
/// caller sends an ADR 0121 report when its mode enables `report_gone`.
fn parse_feed_xml(xml: &str) -> Result<IngestFeedData, ParseFailure> {
    profile::stophammer().parse(xml).map_err(|e| ParseFailure {
        reason: e.to_string(),
        raw_medium: e.raw_medium().map(ToOwned::to_owned),
    })
}

/// Build the report of a body that does not parse (`stophammer` ADR 0074
/// §3a). The report carries the `raw_medium` of the failure, so each skip
/// store records it.
fn parse_failure_report(
    failure: ParseFailure,
    fetch_http_status: u16,
    final_url: String,
    content_sha256: String,
    raw_xml: String,
    redirects: Vec<RedirectHop>,
) -> CrawlReport {
    let mut report = build_crawl_report(
        CrawlOutcome::ParseError(failure.reason),
        Some(fetch_http_status),
        None,
        Some(final_url),
        Some(content_sha256),
        Some(raw_xml),
        redirects,
    );
    report.raw_medium = failure.raw_medium;
    report
}

fn is_retryable_http_status(status: u16) -> bool {
    status == 408 || status == 425 || status == 429 || (500..=599).contains(&status)
}

fn is_retryable_ingest_status(status: reqwest::StatusCode) -> bool {
    matches!(
        status,
        reqwest::StatusCode::REQUEST_TIMEOUT
            | reqwest::StatusCode::TOO_EARLY
            | reqwest::StatusCode::TOO_MANY_REQUESTS
            | reqwest::StatusCode::BAD_GATEWAY
            | reqwest::StatusCode::SERVICE_UNAVAILABLE
            | reqwest::StatusCode::GATEWAY_TIMEOUT
    )
}

fn body_preview(body: &[u8]) -> String {
    let preview = String::from_utf8_lossy(body)
        .chars()
        .map(|ch| if ch.is_whitespace() { ' ' } else { ch })
        .collect::<String>();
    let preview = preview.split_whitespace().collect::<Vec<_>>().join(" ");
    if preview.chars().count() <= HTTP_ERROR_PREVIEW_LIMIT {
        return preview;
    }

    preview
        .chars()
        .take(HTTP_ERROR_PREVIEW_LIMIT)
        .collect::<String>()
        + "..."
}

fn describe_http_status(status: u16) -> String {
    reqwest::StatusCode::from_u16(status)
        .ok()
        .and_then(|code| code.canonical_reason().map(str::to_string))
        .unwrap_or_else(|| "Unknown Status".to_string())
}

fn format_http_fetch_error(status: u16, headers: &HeaderMap, body: &[u8]) -> String {
    let mut parts = vec![format!("http {status} {}", describe_http_status(status))];
    if let Some(retry_after) = headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
    {
        parts.push(format!("retry-after={retry_after}"));
    }
    let preview = body_preview(body);
    if !preview.is_empty() {
        parts.push(format!("body=\"{preview}\""));
    }
    parts.join(" ")
}

fn parse_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| {
            value.parse::<u64>().ok().or_else(|| {
                chrono::DateTime::parse_from_rfc2822(value)
                    .ok()
                    .map(|date| {
                        u64::try_from(
                            date.signed_duration_since(chrono::Utc::now())
                                .num_seconds()
                                .max(0),
                        )
                        .unwrap_or_default()
                    })
            })
        })
}

fn normalize_rejection_reason(
    reason: Option<String>,
    ingest_status: reqwest::StatusCode,
    resp_body: &str,
) -> String {
    reason
        .map(|reason| reason.trim().to_string())
        .filter(|reason| !reason.is_empty())
        .unwrap_or_else(|| {
            format!("empty ingest rejection reason (http {ingest_status}, response={resp_body})")
        })
}

fn format_ingest_http_error(status: reqwest::StatusCode, resp_body: &str) -> String {
    format!(
        "ingest http {status} {} response={resp_body}",
        status.canonical_reason().unwrap_or("Unknown Status")
    )
}

fn build_crawl_report(
    outcome: CrawlOutcome,
    fetch_http_status: Option<u16>,
    feed_data: Option<&IngestFeedData>,
    final_url: Option<String>,
    content_sha256: Option<String>,
    raw_xml: Option<String>,
    redirects: Vec<RedirectHop>,
) -> CrawlReport {
    CrawlReport {
        outcome,
        fetch_http_status,
        raw_medium: feed_data.and_then(|data| data.raw_medium.clone()),
        parsed_feed_guid: feed_data.map(|data| data.feed_guid.clone()),
        final_url,
        content_sha256,
        raw_xml,
        parsed_feed: feed_data.cloned(),
        redirects,
        // ADR 0072 §6: this constructor never sees the cached row, so it
        // cannot tell a wasted `200`. `crawl_feed_report` sets the field
        // itself, on the one report that can be one.
        wasted_200: false,
        report_again: None,
    }
}

/// Attempts of one POST to the node while the node answers `429`, or while
/// it does not accept a connection. Eight attempts wait about two minutes in
/// all, which covers a restart of the node.
const NODE_RATE_LIMIT_ATTEMPTS: u32 = 8;

/// The longest wait before a POST is sent again after a `429`.
const NODE_RATE_LIMIT_MAX_WAIT_SECS: u64 = 60;

/// Gives the wait before attempt `attempt + 1` after a `429` from the node,
/// or after a refused connection. A `Retry-After` header sets it. With no
/// header, the wait is 1, 2, 4, 8, 16, 32 and 60 seconds.
fn node_rate_limit_wait(retry_after_secs: Option<u64>, attempt: u32) -> Duration {
    let secs = retry_after_secs.unwrap_or(1_u64 << attempt.saturating_sub(1).min(16));
    Duration::from_secs(secs.min(NODE_RATE_LIMIT_MAX_WAIT_SECS))
}

/// POSTs `payload` to the ingest URL of the node. A `429` from the node, or
/// a connection that the node does not accept, sends the same POST again, at
/// most [`NODE_RATE_LIMIT_ATTEMPTS`] times in all. The rate limit of the node
/// is per address, and each crawler of a host shares one address, so a fast
/// pass gets `429` and must wait. A restart of the node refuses each
/// connection for some seconds. A POST that was not sent again records the
/// feed as an ingest error, and the feed is then missed until its next crawl
/// (`stophammer` ADR 0062 §8). Gives the last answer.
async fn send_to_node(
    payload: &serde_json::Value,
    config: &CrawlConfig,
) -> Result<reqwest::Response, reqwest::Error> {
    let mut attempt = 1;
    loop {
        let resp = match config
            .ingest_client
            .post(&config.ingest_url)
            .json(payload)
            .timeout(config.ingest_timeout)
            .send()
            .await
        {
            Ok(resp) => resp,
            Err(e) if e.is_connect() && attempt < NODE_RATE_LIMIT_ATTEMPTS => {
                let wait = node_rate_limit_wait(None, attempt);
                eprintln!(
                    "  ingest: the node refused the connection, attempt {attempt}/{NODE_RATE_LIMIT_ATTEMPTS}, waiting {wait:?}: {e}"
                );
                tokio::time::sleep(wait).await;
                attempt += 1;
                continue;
            }
            Err(e) => return Err(e),
        };
        if resp.status() != reqwest::StatusCode::TOO_MANY_REQUESTS
            || attempt >= NODE_RATE_LIMIT_ATTEMPTS
        {
            return Ok(resp);
        }
        let wait = node_rate_limit_wait(parse_retry_after_secs(resp.headers()), attempt);
        eprintln!(
            "  ingest: the node answered 429, attempt {attempt}/{NODE_RATE_LIMIT_ATTEMPTS}, waiting {wait:?}"
        );
        tokio::time::sleep(wait).await;
        attempt += 1;
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is one separate part of the ingest request"
)]
async fn post_ingest_payload(
    canonical_url: &str,
    source_url: &str,
    http_status: u16,
    content_hash: &str,
    feed_data: &IngestFeedData,
    config: &CrawlConfig,
    redirects: &[RedirectHop],
    chapter_titles: &[EpisodeTitles],
) -> CrawlOutcome {
    let mut payload = serde_json::json!({
        "canonical_url": canonical_url,
        "source_url": source_url,
        "crawl_token": config.crawl_token,
        "http_status": http_status,
        "content_hash": content_hash,
        "feed_data": feed_data,
        "redirects": redirects,
    });
    // `stophammer` ADR 0112 §2: the ingest body carries no
    // `podcast_namespace`. The node does not read it, and it makes a long
    // podcast body larger.
    if let Some(feed_data) = payload
        .get_mut("feed_data")
        .and_then(serde_json::Value::as_object_mut)
    {
        feed_data.remove("podcast_namespace");
    }
    if config.force_reingest {
        payload["force_reingest"] = serde_json::json!(true);
    }
    // `stophammer` ADR 0136 §4: the field is outside `feed_data`.
    if !chapter_titles.is_empty() {
        payload["chapter_titles"] = serde_json::json!(chapter_titles);
    }

    let mut sent = send_to_node(&payload, config).await;
    // `stophammer` ADR 0136 §4: the titles can make the request too large.
    // The status decides, because the body of this answer can fail to
    // arrive.
    if sent
        .as_ref()
        .is_ok_and(|response| response.status() == reqwest::StatusCode::PAYLOAD_TOO_LARGE)
        && payload
            .as_object_mut()
            .is_some_and(|fields| fields.remove("chapter_titles").is_some())
    {
        eprintln!(
            "  chapters: {}: the node answered 413; send again without chapter titles",
            feed_data.feed_guid
        );
        sent = send_to_node(&payload, config).await;
    }

    let ingest_resp = match sent {
        Ok(r) => r,
        Err(e) => {
            return CrawlOutcome::IngestError {
                reason: e.to_string(),
                retryable: true,
                retry_after_secs: None,
            };
        }
    };

    let ingest_status = ingest_resp.status();
    let ingest_headers = ingest_resp.headers().clone();
    let resp_body = match ingest_resp.text().await {
        Ok(t) => t,
        Err(e) => {
            return CrawlOutcome::IngestError {
                reason: e.to_string(),
                retryable: true,
                retry_after_secs: None,
            };
        }
    };

    if !ingest_status.is_success() {
        return CrawlOutcome::IngestError {
            reason: format_ingest_http_error(ingest_status, &resp_body),
            retryable: is_retryable_ingest_status(ingest_status),
            retry_after_secs: parse_retry_after_secs(&ingest_headers),
        };
    }

    let parsed: IngestResponse = match serde_json::from_str(&resp_body) {
        Ok(r) => r,
        Err(_) => {
            return CrawlOutcome::IngestError {
                reason: format!("ingest http {ingest_status} non-JSON response: {resp_body}"),
                retryable: false,
                retry_after_secs: None,
            };
        }
    };

    let warnings = parsed.warnings.unwrap_or_default();

    if parsed.accepted {
        CrawlOutcome::Accepted { warnings }
    } else {
        let reason = normalize_rejection_reason(parsed.reason, ingest_status, &resp_body);
        if reason == "no_change" {
            CrawlOutcome::NoChange
        } else {
            let reason = if parsed.retire_pending == Some(true) {
                format!("{reason} [retire_pending=true]")
            } else {
                reason
            };
            CrawlOutcome::Rejected { reason, warnings }
        }
    }
}

/// Build the ingest JSON for a gone report (ADR 0067 §1, `stophammer`
/// repository).
///
/// The requested URL fills both `canonical_url` and `source_url`. There is
/// no parsed body, so `feed_data` stays `null` and `content_hash` stays
/// empty. `force_reingest` stays `false`, whatever the run's own force
/// flag, because a gone report never resubmits a body. `redirects` stays
/// empty, because a gone report only follows a fetch that took no redirect
/// hop.
fn build_gone_report_payload(url: &str, http_status: u16, crawl_token: &str) -> serde_json::Value {
    serde_json::json!({
        "canonical_url": url,
        "source_url": url,
        "crawl_token": crawl_token,
        "http_status": http_status,
        "content_hash": "",
        "feed_data": null,
        "force_reingest": false,
        "redirects": [],
    })
}

/// The kept reason after the node answered `retire_pending: true` to a
/// report of a body that does not parse (`stophammer` ADR 0121 §4).
pub(crate) const NOT_A_FEED_PENDING_REASON: &str = "source_not_a_feed [retire_pending=true]";

/// The kept reason after a report of a body that does not parse got no valid
/// node answer. The next fetch sends the report again (`stophammer` ADR 0121 §4).
pub(crate) const NOT_A_FEED_REPORT_FAILED_REASON: &str =
    "not_a_feed_report_failed [retire_pending=true]";

/// Builds the report of a `200` body that the parser refuses
/// (`stophammer` ADR 0121 §1).
fn build_not_a_feed_report_payload(
    source_url: &str,
    canonical_url: &str,
    http_status: u16,
    content_hash: &str,
    parse_error: &str,
    redirects: &[RedirectHop],
    crawl_token: &str,
) -> serde_json::Value {
    serde_json::json!({
        "canonical_url": canonical_url,
        "source_url": source_url,
        "crawl_token": crawl_token,
        "http_status": http_status,
        "content_hash": content_hash,
        "feed_data": null,
        "force_reingest": false,
        "redirects": redirects,
        "parse_error": parse_error,
    })
}

/// Posts one report of a `200` body that the parser refuses (`stophammer`
/// ADR 0121 §1). Returns the node answer, or `None` when the post fails or
/// the answer is not valid. A failure logs a warning.
async fn post_not_a_feed_report(
    source_url: &str,
    canonical_url: &str,
    http_status: u16,
    content_hash: &str,
    parse_error: &str,
    redirects: &[RedirectHop],
    config: &CrawlConfig,
) -> Option<IngestResponse> {
    let payload = build_not_a_feed_report_payload(
        source_url,
        canonical_url,
        http_status,
        content_hash,
        parse_error,
        redirects,
        &config.crawl_token,
    );
    let response = match send_to_node(&payload, config).await {
        Ok(response) => response,
        Err(error) => {
            eprintln!("  not_a_feed_report: WARNING: post failed for {source_url}: {error}");
            return None;
        }
    };
    let status = response.status();
    let body = match response.text().await {
        Ok(body) => body,
        Err(error) => {
            eprintln!(
                "  not_a_feed_report: WARNING: could not read node answer for {source_url}: {error}"
            );
            return None;
        }
    };
    if !status.is_success() {
        eprintln!(
            "  not_a_feed_report: WARNING: node answered {status} for {source_url}: {}",
            body_preview(body.as_bytes())
        );
        return None;
    }
    match serde_json::from_str(&body) {
        Ok(answer) => Some(answer),
        Err(error) => {
            eprintln!(
                "  not_a_feed_report: WARNING: non-JSON node answer for {source_url}: {error}"
            );
            None
        }
    }
}

/// Post one gone report to the node for a `404` or `410` from the requested
/// URL, with no redirect before it (ADR 0067 §1, `stophammer` repository).
///
/// Uses the same client, token, timeout and ingest URL as
/// [`post_ingest_payload`]. Never changes the caller's `FetchError`
/// outcome: a failed post, a non-JSON answer, or an ingest-side HTTP error
/// only logs a warning. A parsed answer is logged with its reason, for
/// example `source_gone_observed` or `source_gone`. The crate logs with
/// `eprintln!`, as each mode does.
async fn post_gone_report(url: &str, http_status: u16, config: &CrawlConfig) {
    let payload = build_gone_report_payload(url, http_status, &config.crawl_token);

    let resp = match send_to_node(&payload, config).await {
        Ok(resp) => resp,
        Err(e) => {
            eprintln!("  gone_report: WARNING: post failed for {url} (http {http_status}): {e}");
            return;
        }
    };

    let ingest_status = resp.status();
    let resp_body = match resp.text().await {
        Ok(body) => body,
        Err(e) => {
            eprintln!("  gone_report: WARNING: could not read the node answer for {url}: {e}");
            return;
        }
    };

    if !ingest_status.is_success() {
        eprintln!(
            "  gone_report: WARNING: the node answered {ingest_status} for {url}: {}",
            body_preview(resp_body.as_bytes())
        );
        return;
    }

    match serde_json::from_str::<IngestResponse>(&resp_body) {
        Ok(parsed) => {
            let reason = parsed.reason.as_deref().unwrap_or("");
            eprintln!("  gone_report: http {http_status} {url} -> {reason}");
        }
        Err(e) => {
            eprintln!("  gone_report: WARNING: non-JSON node answer for {url}: {e}");
        }
    }
}

/// Parse cached XML and POST it to `/ingest/feed`. Never panics.
pub async fn ingest_cached_feed_report(
    source_url: &str,
    canonical_url: &str,
    http_status: u16,
    raw_xml: &str,
    content_hash: Option<&str>,
    config: &CrawlConfig,
    redirects: &[RedirectHop],
) -> CrawlReport {
    let content_hash = content_hash.map_or_else(
        || hex::encode(Sha256::digest(raw_xml.as_bytes())),
        ToOwned::to_owned,
    );

    let feed_data = match parse_feed_xml(raw_xml) {
        Ok(data) => data,
        Err(failure) => {
            let mut report = parse_failure_report(
                failure,
                http_status,
                canonical_url.to_string(),
                content_hash.clone(),
                raw_xml.to_string(),
                redirects.to_vec(),
            );
            if config.report_gone
                && http_status == 200
                && let Some(reason) = report.outcome.reason()
            {
                let answer = post_not_a_feed_report(
                    source_url,
                    canonical_url,
                    http_status,
                    &content_hash,
                    reason,
                    redirects,
                    config,
                )
                .await;
                report.report_again = match answer {
                    Some(answer) if answer.retire_pending == Some(true) => {
                        Some(NOT_A_FEED_PENDING_REASON)
                    }
                    Some(_) => None,
                    None => Some(NOT_A_FEED_REPORT_FAILED_REASON),
                };
            }
            return report;
        }
    };

    if let Some(groups) = &config.discover_groups
        && let Some(medium) = feed_data.raw_medium.as_deref()
        && let medium_group::MediumClass::Group(group) = medium_group::classify(Some(medium))
        && !groups.contains(&group)
        && !node_holds_feed(config, group, &feed_data.feed_guid).await
    {
        return build_crawl_report(
            CrawlOutcome::Rejected {
                reason: "not_discovered".to_string(),
                warnings: Vec::new(),
            },
            Some(http_status),
            Some(&feed_data),
            Some(canonical_url.to_string()),
            Some(content_hash),
            Some(raw_xml.to_string()),
            redirects.to_vec(),
        );
    }

    // `stophammer` ADR 0136 §1: only a body that goes to the node gets reads.
    let chapter_titles = match &config.chapters {
        Some(reader) => reader.read(&feed_data, config, unix_now()).await,
        None => Vec::new(),
    };

    let outcome = post_ingest_payload(
        canonical_url,
        source_url,
        http_status,
        &content_hash,
        &feed_data,
        config,
        redirects,
        &chapter_titles,
    )
    .await;

    build_crawl_report(
        outcome,
        Some(http_status),
        Some(&feed_data),
        Some(canonical_url.to_string()),
        Some(content_hash),
        Some(raw_xml.to_string()),
        redirects.to_vec(),
    )
}

async fn node_holds_feed(config: &CrawlConfig, group: MediumGroup, guid: &str) -> bool {
    let Ok(mut url) = reqwest::Url::parse(&config.ingest_url) else {
        return false;
    };
    url.set_path("/");
    url.set_query(None);
    url.set_fragment(None);
    if let Ok(mut segments) = url.path_segments_mut() {
        segments.pop_if_empty();
        if group != MediumGroup::Music {
            segments.push(group.name());
        }
        segments.push("v1").push("feeds").push(guid);
    } else {
        return false;
    }
    config
        .ingest_client
        .get(url)
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .is_ok_and(|response| response.status() == reqwest::StatusCode::OK)
}

/// Parse cached XML and POST it to `/ingest/feed`. Never panics.
pub async fn ingest_cached_feed(
    source_url: &str,
    canonical_url: &str,
    http_status: u16,
    raw_xml: &str,
    content_hash: Option<&str>,
    config: &CrawlConfig,
    redirects: &[RedirectHop],
) -> CrawlOutcome {
    ingest_cached_feed_report(
        source_url,
        canonical_url,
        http_status,
        raw_xml,
        content_hash,
        config,
        redirects,
    )
    .await
    .outcome
}

/// The action to take after a fetch response (ADR 0050 §3, `stophammer`
/// repository).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchAction {
    /// A `200` body. Parse it, POST it, and cache it.
    IngestFresh,
    /// A `304` this crawl must still submit: a forced pass, or a row whose
    /// last node answer does not prove the node holds the content.
    IngestKept,
    /// A `304` the node has already seen and answered. No POST.
    SkipIngest,
    /// Any other status. As today: a retryable or a final fetch error.
    FetchError,
}

/// Decide what a fetch response means, from ADR 0050 §3 (`stophammer`
/// repository). A pure function: it reads no clock and no store.
fn plan_after_response(status: u16, cached: Option<&CachedFeed>, force: bool) -> FetchAction {
    if status == 200 {
        return FetchAction::IngestFresh;
    }
    if status != 304 {
        return FetchAction::FetchError;
    }

    // A `304` is an answer to a conditional request only. `cached` is the
    // row whose validators this request sent. With no such row, the `304`
    // is a server fault (ADR 0050 §3, amended on 2026-10-02).
    let Some(cached) = cached else {
        return FetchAction::FetchError;
    };

    if force {
        return FetchAction::IngestKept;
    }

    if cached.node_answer.as_deref() == Some("rejected")
        && (matches!(
            cached.node_reason.as_deref(),
            Some("[publisher] publisher_not_named" | "[person] person_not_named")
        ) || cached
            .node_reason
            .as_deref()
            .is_some_and(|reason| reason.contains("retire_pending=true")))
    {
        return FetchAction::IngestKept;
    }

    match cached.node_answer.as_deref() {
        Some("accepted" | "no_change" | "rejected" | "parse_error") => FetchAction::SkipIngest,
        // A null answer, or `ingest_error`, means the node does not yet
        // hold this content. Submit the kept body so it does.
        None | Some(_) => FetchAction::IngestKept,
    }
}

/// Returns `true` when the fetch followed at least one redirect, and each
/// hop was a permanent redirect, `301` or `308` (`stophammer` ADR 0052 §2).
/// This is the redirect chain with which the node moves a record. A `302`,
/// `303` or `307` hop gives `false`.
fn followed_permanent_redirect(redirects: &[RedirectHop]) -> bool {
    !redirects.is_empty() && redirects.iter().all(|hop| matches!(hop.status, 301 | 308))
}

/// The final URL that the fetch cache keeps for a `200` (`stophammer` ADR
/// 0117 §3).
///
/// The cache keeps `canonical_url` when each hop is `301` or `308`, or when
/// the fetch followed no redirect. After a `302`, `303` or `307` hop it keeps
/// `url`. The target of a temporary redirect can be a signed URL that
/// expires, and a later `304` or an `ndjson` replay sends the kept URL with
/// no hops.
fn kept_final_url<'a>(url: &'a str, canonical_url: &'a str, redirects: &[RedirectHop]) -> &'a str {
    if redirects.iter().all(|hop| matches!(hop.status, 301 | 308)) {
        canonical_url
    } else {
        url
    }
}

/// The rejection reasons that mean the node holds no content for this URL
/// under its own source URL, or that an operator decision on the URL may
/// change with no changed body (`stophammer` ADR 0051 §5, ADR 0053 §1). The
/// crawler must not cache one of these as the node's answer, so a later
/// `304` submits the kept body again and the new decision takes effect.
const UNCACHED_NODE_REASONS: [&str; 6] = [
    "source_conflict",
    "record_conflict",
    "blocked",
    "stale_submission",
    "[publisher] publisher_not_named",
    "[person] person_not_named",
];

/// Returns `true` when `outcome` is a rejection for one of the reasons in
/// `UNCACHED_NODE_REASONS` (`stophammer` ADR 0051 §5, ADR 0053 §1).
#[must_use]
fn is_uncached_node_answer(outcome: &CrawlOutcome) -> bool {
    matches!(
        outcome,
        CrawlOutcome::Rejected { reason, .. }
            if UNCACHED_NODE_REASONS.iter().any(|uncached| {
                reason == uncached || reason.starts_with(&format!("{uncached} "))
            })
    )
}

/// Read one header's value as owned text, when it is present and valid
/// UTF-8.
pub(crate) fn header_str(headers: &HeaderMap, name: reqwest::header::HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

/// Read the cached row for `url`, if a cache is given (ADR 0050 §2,
/// `stophammer` repository). A poisoned lock counts as no row. It does not
/// panic the crawl.
fn read_cached_row(cache: Option<&FeedCache>, url: &str) -> Option<CachedFeed> {
    let cache = cache?;
    match cache.lock() {
        Ok(guard) => guard.get(url),
        Err(e) => {
            eprintln!("crawl: WARNING: feed cache lock poisoned; treating {url} as uncached: {e}");
            None
        }
    }
}

/// Write a fresh cache row, then record the node's answer for it. Skips the
/// answer when `outcome` is one of `UNCACHED_NODE_REASONS` (`stophammer` ADR
/// 0051 §5, ADR 0053 §1): the row then keeps a null answer, so a later `304`
/// submits the kept body again. Each step takes its own lock, and neither is
/// held across an `.await` (ADR 0050 §2, `stophammer` repository). A
/// poisoned lock skips that one write. It does not panic the crawl.
fn write_cache_row(
    cache: &FeedCache,
    url: &str,
    entry: &FetchedFeed<'_>,
    report: &CrawlReport,
    at: i64,
) {
    // A medium rejection or an ingest answer of 413 keeps no row. See
    // `CrawlOutcome::keeps_no_cache_row`.
    if report.outcome.keeps_no_cache_row() {
        remove_cache_row(cache, url);
        return;
    }
    match cache.lock() {
        Ok(guard) => guard.put(url, entry),
        Err(e) => {
            eprintln!(
                "crawl: WARNING: feed cache lock poisoned; skipped writing cache row for {url}: {e}"
            );
        }
    }
    if is_uncached_node_answer(&report.outcome) {
        return;
    }
    match cache.lock() {
        Ok(guard) => guard.record_node_answer(url, report.kept_label(), report.kept_reason(), at),
        Err(e) => {
            eprintln!(
                "crawl: WARNING: feed cache lock poisoned; skipped recording node answer for {url}: {e}"
            );
        }
    }
}

/// Delete the cached row for `url`. A poisoned lock skips the delete. It does
/// not panic the crawl.
fn remove_cache_row(cache: &FeedCache, url: &str) {
    match cache.lock() {
        Ok(guard) => guard.remove(url),
        Err(e) => {
            eprintln!(
                "crawl: WARNING: feed cache lock poisoned; skipped removing cache row for {url}: {e}"
            );
        }
    }
}

/// Parse, POST, and cache a freshly fetched `200` body (ADR 0050 §3,
/// `stophammer` repository).
async fn ingest_fresh_and_cache(
    url: &str,
    final_url: Option<String>,
    headers: &HeaderMap,
    body: &[u8],
    config: &CrawlConfig,
    cache: Option<&FeedCache>,
    redirects: &[RedirectHop],
) -> CrawlReport {
    let hash = hex::encode(Sha256::digest(body));
    let xml = String::from_utf8_lossy(body);
    let canonical_url = final_url.as_deref().unwrap_or(url);

    let report = ingest_cached_feed_report(
        url,
        canonical_url,
        200,
        &xml,
        Some(&hash),
        config,
        redirects,
    )
    .await;

    if let Some(cache) = cache {
        let etag = header_str(headers, ETAG);
        let last_modified = header_str(headers, LAST_MODIFIED);
        let fetched_at = unix_now();
        let entry = FetchedFeed {
            final_url: kept_final_url(url, canonical_url, redirects),
            etag: etag.as_deref(),
            last_modified: last_modified.as_deref(),
            content_sha256: &hash,
            body: &xml,
            fetched_at,
        };
        write_cache_row(cache, url, &entry, &report, fetched_at);
    }

    report
}

/// Submit the kept body for a `304` that must still reach the node (ADR
/// 0050 §3, `stophammer` repository): a forced pass, a row whose last
/// answer does not prove the node holds this content, or a fetch that
/// followed a permanent redirect.
///
/// When this fetch followed a redirect, the canonical URL is the URL at
/// the end of the chain, `final_url`, as for a `200`. The node needs that
/// URL to move the record (ADR 0052 §2). With no redirect, the canonical
/// URL is the final URL of the kept row.
async fn ingest_kept_body(
    url: &str,
    final_url: Option<&str>,
    cached: &CachedFeed,
    config: &CrawlConfig,
    cache: Option<&FeedCache>,
    redirects: &[RedirectHop],
) -> CrawlReport {
    let canonical_url = match final_url {
        Some(end) if !redirects.is_empty() => end,
        _ => cached.final_url.as_str(),
    };
    let mut report = ingest_cached_feed_report(
        url,
        canonical_url,
        200,
        &cached.body,
        Some(&cached.content_sha256),
        config,
        redirects,
    )
    .await;
    // The node saw an ingest, but the crawler's own fetch answered `304`.
    report.fetch_http_status = Some(304);

    if let Some(cache) = cache {
        // ADR 0051 §5, ADR 0053 §1 (`stophammer` repository): an uncached
        // node answer clears the earlier answer, so a later `304` submits
        // this kept body again.
        let at = unix_now();
        match cache.lock() {
            Ok(guard) if report.outcome.keeps_no_cache_row() => guard.remove(url),
            Ok(guard) if is_uncached_node_answer(&report.outcome) => guard.clear_node_answer(url),
            Ok(guard) => {
                guard.record_node_answer(url, report.kept_label(), report.kept_reason(), at);
            }
            Err(e) => {
                eprintln!(
                    "crawl: WARNING: feed cache lock poisoned; skipped recording node answer for {url}: {e}"
                );
            }
        }
    }

    report
}

/// Build a `NoChange` report from the kept body, with no ingest POST (ADR
/// 0050 §3, `stophammer` repository). The node has already answered for
/// this content.
fn skip_ingest_with_kept_body(cached: &CachedFeed) -> CrawlReport {
    let feed_data = match parse_feed_xml(&cached.body) {
        Ok(data) => data,
        Err(failure) => {
            return parse_failure_report(
                failure,
                304,
                cached.final_url.clone(),
                cached.content_sha256.clone(),
                cached.body.clone(),
                Vec::new(),
            );
        }
    };

    build_crawl_report(
        CrawlOutcome::NoChange,
        Some(304),
        Some(&feed_data),
        Some(cached.final_url.clone()),
        Some(cached.content_sha256.clone()),
        Some(cached.body.clone()),
        Vec::new(),
    )
}

/// Content types a feed request accepts, most preferred first (`stophammer`
/// ADR 0072 §2). The `reqwest` client decodes `gzip` and `br` on its own,
/// through the crate features; this header only states the feed types.
const FEED_ACCEPT: &str =
    "application/rss+xml, application/atom+xml, application/xml;q=0.9, text/xml;q=0.9, */*;q=0.8";

/// Suffixes a server adds to a compressed body's `ETag` (`stophammer` ADR
/// 0072 §5). An Apache server with `mod_deflate` adds one of these to the
/// `ETag` it sends for a compressed body, but keeps the plain `ETag` for an
/// uncompressed body of the same content.
const ETAG_COMPRESSION_SUFFIXES: &[&str] = &["-gzip", "-br"];

/// Builds the `If-None-Match` value for a stored `ETag` (`stophammer` ADR
/// 0072 §5, which amends ADR 0050 §2). When the tag ends with a compression
/// suffix before its closing quote, this sends a list of the stored tag and
/// the same tag with the suffix removed. A server with `mod_deflate` sends a
/// `-gzip` tag for a compressed body but matches only the plain tag, so the
/// list lets the crawler match either server's own `ETag`. The stored value
/// never changes; only the request carries the extra tag.
pub(crate) fn if_none_match_value(etag: &str) -> String {
    let trimmed = etag.trim();

    // A weak validator's `W/` prefix is not part of the quoted tag. Split it
    // off here, so it can be put back on both tags below.
    let (weak_prefix, quoted) = trimmed
        .strip_prefix("W/")
        .map_or(("", trimmed), |rest| ("W/", rest));

    // A suffix can only be found before a closing quote. A tag with no
    // quotes, or an empty tag, carries no suffix to strip.
    let Some(inner) = quoted.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
        return trimmed.to_string();
    };

    for suffix in ETAG_COMPRESSION_SUFFIXES {
        if let Some(base) = inner.strip_suffix(suffix) {
            // An empty base tag is not a useful second value. Keep the
            // stored tag unchanged, as the "Constraints" table requires.
            if base.is_empty() {
                continue;
            }
            return format!("{trimmed}, {weak_prefix}\"{base}\"");
        }
    }

    trimmed.to_string()
}

/// Builds one hop's request (`stophammer` ADR 0052 §2). Adds the
/// conditional headers of ADR 0050 when `row` is given.
fn build_hop_request(
    client: &reqwest::Client,
    hop_url: &str,
    config: &CrawlConfig,
    row: Option<&CachedFeed>,
) -> reqwest::RequestBuilder {
    let mut request = client
        .get(hop_url)
        .header("User-Agent", &config.user_agent)
        .header(ACCEPT, FEED_ACCEPT)
        .timeout(config.fetch_timeout);
    let Some(row) = row else {
        return request;
    };
    if let Some(etag) = &row.etag {
        request = request.header(IF_NONE_MATCH, if_none_match_value(etag));
    }
    if let Some(last_modified) = &row.last_modified {
        request = request.header(IF_MODIFIED_SINCE, last_modified.as_str());
    }
    request
}

/// Fetch → SHA-256 → parse → POST. Never panics.
///
/// With `cache: None`, this behaves exactly as it did before ADR 0050
/// (`stophammer` repository). With a cache, it sends a conditional GET for
/// a URL the cache already holds, and follows `plan_after_response` for
/// the answer.
pub async fn crawl_feed_report(
    client: &reqwest::Client,
    url: &str,
    config: &CrawlConfig,
    cache: Option<&FeedCache>,
) -> CrawlReport {
    // Read the cached row before the request, and release the lock right
    // away. No lock is held across an `.await` (ADR 0050 §2, `stophammer`
    // repository).
    let cached = read_cached_row(cache, url);
    let send_conditional = config.revalidate && cached.is_some();
    let conditional_row = send_conditional.then(|| {
        cached
            .as_ref()
            .expect("send_conditional is true only when a cached row exists")
    });

    // 1. Fetch, following each redirect hop by hand (`stophammer` ADR 0052
    // §2). The conditional headers of ADR 0050 go on every hop, since
    // `build_hop_request` runs again for each one.
    let build_request = |hop_url: &str| build_hop_request(client, hop_url, config, conditional_row);

    let (resp, redirects) =
        match fetch_following_redirects(url, config.allow_private_targets, build_request).await {
            Ok(pair) => pair,
            Err(err) => {
                return build_crawl_report(
                    CrawlOutcome::FetchError {
                        reason: err.reason,
                        retryable: err.retryable,
                        retry_after_secs: None,
                    },
                    None,
                    None,
                    None,
                    None,
                    None,
                    Vec::new(),
                );
            }
        };

    let status = resp.status().as_u16();
    let final_url = Some(resp.url().to_string());
    let headers = resp.headers().clone();

    let body = match read_capped_body(resp, MAX_FEED_BODY_BYTES).await {
        Ok(b) => b,
        Err(e) => {
            return build_crawl_report(
                CrawlOutcome::FetchError {
                    reason: e.reason(),
                    retryable: e.retryable(),
                    retry_after_secs: None,
                },
                Some(status),
                None,
                final_url,
                None,
                None,
                redirects,
            );
        }
    };

    // ADR 0050 §3, amended on 2026-11-13: a `304` after a permanent
    // redirect submits the kept body, so the node sees the hops and moves
    // the record (ADR 0052 §2).
    let action = match plan_after_response(status, conditional_row, config.force_reingest) {
        FetchAction::SkipIngest if followed_permanent_redirect(&redirects) => {
            FetchAction::IngestKept
        }
        action => action,
    };

    match action {
        FetchAction::IngestFresh => {
            let mut report =
                ingest_fresh_and_cache(url, final_url, &headers, &body, config, cache, &redirects)
                    .await;
            // ADR 0072 §6 (`stophammer` repository): a `200` to a
            // conditional request, with a body that hashes the same as the
            // cached row, wasted its transfer. `conditional_row` is the row
            // the request carried, and `report.content_sha256` is the hash
            // of the body this fetch just read.
            report.wasted_200 = conditional_row.is_some_and(|row| {
                report.content_sha256.as_deref() == Some(row.content_sha256.as_str())
            });
            report
        }
        FetchAction::IngestKept => {
            let row = cached
                .as_ref()
                .expect("plan_after_response gives IngestKept only with a cached row");
            ingest_kept_body(url, final_url.as_deref(), row, config, cache, &redirects).await
        }
        FetchAction::SkipIngest => {
            let row = cached
                .as_ref()
                .expect("plan_after_response gives SkipIngest only with a cached row");
            skip_ingest_with_kept_body(row)
        }
        FetchAction::FetchError => {
            if config.report_gone && matches!(status, 404 | 410) && redirects.is_empty() {
                post_gone_report(url, status, config).await;
            }
            build_crawl_report(
                CrawlOutcome::FetchError {
                    reason: format_http_fetch_error(status, &headers, &body),
                    retryable: is_retryable_http_status(status),
                    retry_after_secs: parse_retry_after_secs(&headers),
                },
                Some(status),
                None,
                final_url,
                None,
                None,
                redirects,
            )
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::{
        CachedFeed, CrawlConfig, CrawlOutcome, FeedCache, FetchAction, MAX_FEED_BODY_BYTES,
        NODE_RATE_LIMIT_ATTEMPTS, NODE_RATE_LIMIT_MAX_WAIT_SECS, RedirectHop, body_preview,
        build_crawl_report, crawl_feed_report, fetch_following_redirects, format_http_fetch_error,
        format_ingest_http_error, if_none_match_value, is_retryable_http_status,
        is_retryable_ingest_status, is_uncached_node_answer, node_holds_feed, node_rate_limit_wait,
        normalize_rejection_reason, parse_feed_xml, parse_retry_after_secs, plan_after_response,
        post_ingest_payload,
    };
    use crate::feed_cache::{FeedCacheDb, FetchedFeed};
    use reqwest::StatusCode;
    use reqwest::header::{HeaderMap, HeaderValue, RETRY_AFTER};
    use sha2::Digest;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use stophammer_parser::medium_group::MediumGroup;
    use stophammer_parser::types::IngestFeedData;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::{TcpListener, TcpStream};

    /// `stophammer` ADR 0117 §3: the cache keeps the source URL after a
    /// temporary hop, and the target after permanent hops only.
    #[test]
    fn the_cache_keeps_the_source_url_after_a_temporary_hop() {
        let hop = |status| RedirectHop {
            url: "https://band.example/feed.xml".to_string(),
            status,
        };
        let src = "https://band.example/feed.xml";
        let target = "https://bucket.example/feed.xml?X-Amz-Signature=x";
        assert_eq!(super::kept_final_url(src, target, &[hop(302)]), src);
        assert_eq!(super::kept_final_url(src, target, &[hop(303)]), src);
        assert_eq!(super::kept_final_url(src, target, &[hop(307)]), src);
        assert_eq!(
            super::kept_final_url(src, target, &[hop(301), hop(302)]),
            src
        );
        assert_eq!(
            super::kept_final_url(src, target, &[hop(301), hop(308)]),
            target
        );
        assert_eq!(super::kept_final_url(src, src, &[]), src);
    }

    fn sample_feed_data() -> IngestFeedData {
        IngestFeedData {
            feed_guid: "feed-guid".to_string(),
            title: "Feed".to_string(),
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
            date_warnings: Vec::new(),
            last_build_date: None,
            new_feed_url: None,
            locked: None,
            locked_owner: None,
            podroll: Vec::new(),
            remote_items_without_feed_guid: 0,
            remote_items: Vec::new(),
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
    fn parse_feed_xml_preserves_publisher_feed_level_people_and_rss_artwork() {
        let xml = r#"<?xml version="1.0"?>
        <rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
          <channel>
            <title>Publisher Feed</title>
            <podcast:guid>publisher-feed-guid</podcast:guid>
            <podcast:medium>publisher</podcast:medium>
            <image>
              <url>https://img.example.com/publisher-rss.jpg</url>
            </image>
            <podcast:person role="artist" group="music" href="https://example.com/artist" img="https://img.example.com/artist.jpg">Publisher Artist</podcast:person>
            <podcast:remoteItem medium="music" feedGuid="music-feed-guid" feedUrl="https://example.com/music.xml"/>
          </channel>
        </rss>"#;

        let parsed = parse_feed_xml(xml).expect("publisher feed should parse");

        assert_eq!(parsed.raw_medium.as_deref(), Some("publisher"));
        assert_eq!(
            parsed.image_url.as_deref(),
            Some("https://img.example.com/publisher-rss.jpg")
        );
        assert_eq!(parsed.persons.len(), 1);
        assert_eq!(parsed.persons[0].name, "Publisher Artist");
        assert_eq!(
            parsed.persons[0].img.as_deref(),
            Some("https://img.example.com/artist.jpg")
        );
        assert_eq!(parsed.remote_items.len(), 1);
    }

    #[test]
    fn parse_feed_xml_preserves_a_person_credit_list() {
        let xml = r#"<rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
          <channel>
            <title>Person Feed</title>
            <podcast:guid>person-feed-guid</podcast:guid>
            <podcast:medium>person</podcast:medium>
            <podcast:remoteItem feedGuid="work-guid" feedUrl="https://work.example/feed.xml"
              itemGuid="song-guid" medium="music" rel="contributor" role="guitar" group="music"/>
          </channel>
        </rss>"#;
        let parsed = parse_feed_xml(xml).expect("person feed must parse");
        assert_eq!(parsed.raw_medium.as_deref(), Some("person"));
        assert!(parsed.tracks.is_empty());
        assert_eq!(parsed.remote_items.len(), 1);
        let credit = &parsed.remote_items[0];
        assert_eq!(credit.remote_feed_guid, "work-guid");
        assert_eq!(
            credit.remote_feed_url.as_deref(),
            Some("https://work.example/feed.xml")
        );
        assert_eq!(credit.item_guid.as_deref(), Some("song-guid"));
        assert_eq!(credit.medium.as_deref(), Some("music"));
        assert_eq!(credit.rel.as_deref(), Some("contributor"));
        assert_eq!(credit.role.as_deref(), Some("guitar"));
        assert_eq!(credit.group_name.as_deref(), Some("music"));
        assert!(crate::follow::follow_urls(&parsed, "https://person.example/feed.xml").is_empty());
    }

    #[test]
    fn a_person_not_named_refusal_sends_the_kept_body_again() {
        let mut cached = cached_with_answer(Some("rejected"));
        cached.node_reason = Some("[person] person_not_named".to_string());
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::IngestKept
        );
        assert!(is_uncached_node_answer(&CrawlOutcome::Rejected {
            reason: "[person] person_not_named".to_string(),
            warnings: Vec::new(),
        }));
    }

    #[test]
    fn retryable_statuses_cover_429_and_5xx() {
        assert!(is_retryable_http_status(429));
        assert!(is_retryable_http_status(503));
        assert!(!is_retryable_http_status(404));
    }

    #[test]
    fn ingest_retries_429_but_not_internal_server_errors() {
        assert!(is_retryable_ingest_status(StatusCode::TOO_MANY_REQUESTS));
        assert!(is_retryable_ingest_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!is_retryable_ingest_status(
            StatusCode::INTERNAL_SERVER_ERROR
        ));
    }

    #[test]
    fn fetch_outcome_reports_retryability() {
        let outcome = CrawlOutcome::FetchError {
            reason: "http 429 Too Many Requests".to_string(),
            retryable: true,
            retry_after_secs: Some(30),
        };

        assert!(outcome.is_retryable());
        assert_eq!(outcome.retry_delay(1), Some(Duration::from_secs(30)));
    }

    #[test]
    fn ingest_outcome_reports_retryability() {
        let outcome = CrawlOutcome::IngestError {
            reason: "ingest http 429 Too Many Requests".to_string(),
            retryable: true,
            retry_after_secs: None,
        };

        assert!(outcome.is_retryable());
        assert_eq!(outcome.retry_delay(2), Some(Duration::from_secs(2)));
    }

    #[test]
    fn http_error_message_includes_retry_after_and_body_preview() {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("60"));
        let message = format_http_fetch_error(429, &headers, b"Too Many Requests");

        assert!(message.contains("http 429"));
        assert!(message.contains("retry-after=60"));
        assert!(message.contains("Too Many Requests"));
    }

    #[test]
    fn body_preview_collapses_whitespace() {
        assert_eq!(body_preview(b"Too   Many\nRequests"), "Too Many Requests");
    }

    #[test]
    fn empty_rejection_reason_falls_back_to_response_context() {
        let reason = normalize_rejection_reason(None, StatusCode::OK, "{\"accepted\":false}");

        assert!(reason.contains("empty ingest rejection reason"));
        assert!(reason.contains("{\"accepted\":false}"));
    }

    #[test]
    fn ingest_http_error_includes_status_and_body() {
        let reason = format_ingest_http_error(
            StatusCode::TOO_MANY_REQUESTS,
            "{\"error\":\"rate limit exceeded\"}",
        );

        assert!(reason.contains("429"));
        assert!(reason.contains("rate limit exceeded"));
    }

    #[test]
    fn crawl_report_keeps_fetch_status_for_fetch_errors() {
        let report = build_crawl_report(
            CrawlOutcome::FetchError {
                reason: "http 404 Not Found".to_string(),
                retryable: false,
                retry_after_secs: None,
            },
            Some(404),
            None,
            None,
            None,
            None,
            Vec::new(),
        );

        assert_eq!(report.fetch_http_status, Some(404));
        assert_eq!(report.raw_medium, None);
        assert_eq!(report.parsed_feed_guid, None);
        assert_eq!(report.outcome.label(), "fetch_error");
    }

    #[test]
    fn crawl_report_keeps_parsed_medium_and_guid() {
        let feed_data = sample_feed_data();
        let report = build_crawl_report(
            CrawlOutcome::Accepted {
                warnings: Vec::new(),
            },
            Some(200),
            Some(&feed_data),
            Some("https://example.com/feed.xml".to_string()),
            Some("abc123".to_string()),
            Some("<rss/>".to_string()),
            Vec::new(),
        );

        assert_eq!(report.fetch_http_status, Some(200));
        assert_eq!(report.raw_medium.as_deref(), Some("music"));
        assert_eq!(report.parsed_feed_guid.as_deref(), Some("feed-guid"));
        assert_eq!(
            report.final_url.as_deref(),
            Some("https://example.com/feed.xml")
        );
        assert_eq!(report.content_sha256.as_deref(), Some("abc123"));
        assert_eq!(report.raw_xml.as_deref(), Some("<rss/>"));
    }

    #[test]
    fn crawl_report_parse_error_keeps_fetch_status() {
        let report = build_crawl_report(
            CrawlOutcome::ParseError("invalid xml".to_string()),
            Some(200),
            None,
            Some("https://example.com/feed.xml".to_string()),
            Some("abc123".to_string()),
            Some("<rss/>".to_string()),
            Vec::new(),
        );

        assert_eq!(report.fetch_http_status, Some(200));
        assert_eq!(report.raw_medium, None);
        assert_eq!(report.outcome.reason(), Some("invalid xml"));
    }

    // ---- `plan_after_response`: one test for each ADR 0050 §3 rule ----

    fn cached_with_answer(node_answer: Option<&str>) -> CachedFeed {
        CachedFeed {
            url: "https://example.com/feed.xml".to_string(),
            final_url: "https://example.com/feed.xml".to_string(),
            etag: Some("\"v1\"".to_string()),
            last_modified: None,
            content_sha256: "deadbeef".to_string(),
            body: "<rss/>".to_string(),
            fetched_at: 0,
            node_answer: node_answer.map(ToOwned::to_owned),
            node_reason: None,
            answered_at: None,
        }
    }

    #[test]
    fn plan_after_response_200_is_always_ingest_fresh() {
        assert_eq!(
            plan_after_response(200, None, false),
            FetchAction::IngestFresh
        );
        let cached = cached_with_answer(Some("accepted"));
        assert_eq!(
            plan_after_response(200, Some(&cached), true),
            FetchAction::IngestFresh,
            "a 200 body is always fresh, even with a cached row and force set"
        );
    }

    #[test]
    fn plan_after_response_304_with_force_ingests_kept_body() {
        let cached = cached_with_answer(Some("accepted"));
        assert_eq!(
            plan_after_response(304, Some(&cached), true),
            FetchAction::IngestKept,
            "a force pass must submit the kept body on a 304"
        );
    }

    #[test]
    fn plan_after_response_304_no_force_accepted_skips_ingest() {
        let cached = cached_with_answer(Some("accepted"));
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::SkipIngest
        );
    }

    #[test]
    fn plan_after_response_304_no_force_no_change_skips_ingest() {
        let cached = cached_with_answer(Some("no_change"));
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::SkipIngest
        );
    }

    #[test]
    fn plan_after_response_304_no_force_rejected_skips_ingest() {
        let cached = cached_with_answer(Some("rejected"));
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::SkipIngest
        );
    }

    #[test]
    fn a_pending_retire_sends_the_body_again() {
        let mut cached = cached_with_answer(Some("rejected"));
        cached.node_reason = Some("[medium_group] closed [retire_pending=true]".to_string());
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::IngestKept
        );
        cached.node_reason = Some("[publisher] publisher_not_named".to_string());
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::IngestKept
        );
    }

    #[test]
    fn plan_after_response_304_no_force_parse_error_skips_ingest() {
        let cached = cached_with_answer(Some("parse_error"));
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::SkipIngest
        );
    }

    #[test]
    fn plan_after_response_304_no_force_null_answer_ingests_kept_body() {
        let cached = cached_with_answer(None);
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::IngestKept,
            "a null node answer means the node may not hold this content yet"
        );
    }

    #[test]
    fn plan_after_response_304_no_force_ingest_error_ingests_kept_body() {
        let cached = cached_with_answer(Some("ingest_error"));
        assert_eq!(
            plan_after_response(304, Some(&cached), false),
            FetchAction::IngestKept,
            "an ingest_error answer means the node does not hold this content"
        );
    }

    #[test]
    fn plan_after_response_304_to_an_unconditional_request_is_a_fetch_error() {
        assert_eq!(
            plan_after_response(304, None, false),
            FetchAction::FetchError,
            "ADR 0050 §3: a 304 with no conditional row is a server fault"
        );
        assert_eq!(
            plan_after_response(304, None, true),
            FetchAction::FetchError,
            "a force pass cannot trust a 304 to an unconditional request"
        );
    }

    #[test]
    fn plan_after_response_other_status_is_fetch_error() {
        assert_eq!(
            plan_after_response(429, None, false),
            FetchAction::FetchError
        );
        let cached = cached_with_answer(Some("accepted"));
        assert_eq!(
            plan_after_response(500, Some(&cached), false),
            FetchAction::FetchError
        );
    }

    #[test]
    fn keeps_no_cache_row_is_true_for_a_medium_rejection_and_a_413_only() {
        let medium = CrawlOutcome::Rejected {
            reason: "[medium_music] absent".to_string(),
            warnings: Vec::new(),
        };
        let too_large = CrawlOutcome::IngestError {
            reason: "ingest http 413 Payload Too Large Payload Too Large response=".to_string(),
            retryable: false,
            retry_after_secs: None,
        };
        let server_error = CrawlOutcome::IngestError {
            reason: "ingest http 500 Internal Server Error response=".to_string(),
            retryable: true,
            retry_after_secs: None,
        };
        let payment = CrawlOutcome::Rejected {
            reason: "[v4v_payment] no payment route".to_string(),
            warnings: Vec::new(),
        };
        assert!(
            medium.keeps_no_cache_row(),
            "a medium rejection keeps no row"
        );
        assert!(too_large.keeps_no_cache_row(), "a 413 keeps no row");
        assert!(!server_error.keeps_no_cache_row(), "a 500 keeps its row");
        assert!(
            !payment.keeps_no_cache_row(),
            "an ordinary rejection keeps its row"
        );
    }

    // ---- `is_uncached_node_answer` (`stophammer` ADR 0051 §5, ADR 0053 §1) ----

    #[test]
    fn is_uncached_node_answer_is_true_for_each_of_the_four_reasons() {
        for reason in [
            "source_conflict",
            "record_conflict",
            "blocked",
            "stale_submission",
        ] {
            let outcome = CrawlOutcome::Rejected {
                reason: reason.to_string(),
                warnings: Vec::new(),
            };
            assert!(
                is_uncached_node_answer(&outcome),
                "{reason} must not be cached as the node's answer under ADR 0051 §5 / ADR 0053 §1"
            );
        }
    }

    #[test]
    fn is_uncached_node_answer_is_false_for_a_non_matching_reason_or_outcome() {
        for reason in [
            "[medium_music] absent",
            "source_conflict_extra",
            "blocked_extra",
        ] {
            let outcome = CrawlOutcome::Rejected {
                reason: reason.to_string(),
                warnings: Vec::new(),
            };
            assert!(
                !is_uncached_node_answer(&outcome),
                "{reason} must be cached as an ordinary node answer"
            );
        }

        assert!(
            !is_uncached_node_answer(&CrawlOutcome::Accepted {
                warnings: Vec::new()
            }),
            "an accepted outcome always caches a node answer"
        );
    }

    // ---- stub-server tests for `crawl_feed_report` ----
    //
    // Each stub is a plain TCP listener on `127.0.0.1`. It reads one
    // request head (and body, for a POST), then writes back a fixed
    // HTTP/1.1 response with `Content-Length` and `Connection: close`. No
    // test sends a request to an external host.

    /// One HTTP/1.1 request, captured from a stub connection.
    pub(crate) struct StubRequest {
        pub(crate) method: String,
        pub(crate) path: String,
        pub(crate) body: Vec<u8>,
        headers: HashMap<String, String>,
    }

    impl StubRequest {
        /// Read one header's value, by a case-insensitive name.
        pub(crate) fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .get(&name.to_ascii_lowercase())
                .map(String::as_str)
        }
    }

    /// Read one HTTP/1.1 request head and body from `stream`.
    pub(crate) async fn read_stub_request(stream: &mut TcpStream) -> StubRequest {
        let mut reader = BufReader::new(stream);

        let mut request_line = String::new();
        reader
            .read_line(&mut request_line)
            .await
            .expect("read stub request line");
        let mut words = request_line.split_whitespace();
        let method = words.next().unwrap_or_default().to_string();
        let path = words.next().unwrap_or_default().to_string();

        let mut headers = HashMap::new();
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .await
                .expect("read stub header line");
            let line = line.trim_end_matches(['\r', '\n']);
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':') {
                headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
            }
        }

        let content_length: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = vec![0_u8; content_length];
        if content_length > 0 {
            reader
                .read_exact(&mut body)
                .await
                .expect("read stub request body");
        }

        StubRequest {
            method,
            path,
            body,
            headers,
        }
    }

    /// Build a fixed HTTP/1.1 response, with `Content-Length` and
    /// `Connection: close` set from `body`.
    pub(crate) fn stub_response(
        status_line: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) -> Vec<u8> {
        use std::fmt::Write as _;

        let mut head = format!("{status_line}\r\n");
        for (name, value) in extra_headers {
            let _ = writeln!(head, "{name}: {value}\r");
        }
        let _ = writeln!(head, "content-length: {}\r", body.len());
        head.push_str("connection: close\r\n\r\n");
        let mut out = head.into_bytes();
        out.extend_from_slice(body);
        out
    }

    /// Start a stub HTTP/1.1 server, on `127.0.0.1`, for exactly one
    /// request. It answers with `response`, then gives the captured
    /// request back through the returned handle.
    pub(crate) async fn spawn_stub(
        response: Vec<u8>,
    ) -> (String, tokio::task::JoinHandle<StubRequest>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr");
        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept stub connection");
            let request = read_stub_request(&mut stream).await;
            stream
                .write_all(&response)
                .await
                .expect("write stub response");
            let _ = stream.shutdown().await;
            request
        });
        (format!("127.0.0.1:{}", addr.port()), handle)
    }

    /// Start a stub HTTP/1.1 server, on `127.0.0.1`, for exactly
    /// `responses.len()` requests, in order. Each request, in turn, gets
    /// the matching answer from `responses`. Gives back the captured
    /// requests, in the order they arrived.
    ///
    /// A test that follows a redirect on the same host uses this, since
    /// the crawler sends each hop of a chain as its own request, and
    /// [`spawn_stub`] answers only one.
    async fn spawn_multi_stub(
        responses: Vec<Vec<u8>>,
    ) -> (String, tokio::task::JoinHandle<Vec<StubRequest>>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr");
        let handle = tokio::spawn(async move {
            let mut requests = Vec::new();
            for response in responses {
                let (mut stream, _) = listener.accept().await.expect("accept stub connection");
                let request = read_stub_request(&mut stream).await;
                stream
                    .write_all(&response)
                    .await
                    .expect("write stub response");
                let _ = stream.shutdown().await;
                requests.push(request);
            }
            requests
        });
        (format!("127.0.0.1:{}", addr.port()), handle)
    }

    /// Start a stub ingest server, on `127.0.0.1`, that accepts any number
    /// of requests and counts them. Each request gets an `accepted` answer.
    /// A test of `stophammer` ADR 0074 §3a reads the count to prove that a
    /// body that does not parse sends no ingest. The counter goes up before
    /// the answer, so a caller that awaits its ingest sees the count.
    pub(crate) async fn spawn_counting_ingest_stub() -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr");
        let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&count);
        let response = stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        );
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = read_stub_request(&mut stream).await;
                let _ = stream.write_all(&response).await;
                let _ = stream.shutdown().await;
            }
        });
        (format!("127.0.0.1:{}", addr.port()), count, handle)
    }

    /// A fetch client with no redirect policy of its own (`stophammer` ADR
    /// 0052 §2), the same as every feed fetch client in production. A test
    /// that answers a redirect needs this, or `reqwest` follows the
    /// redirect itself, and the crawler never sees the hop.
    fn no_redirect_client() -> reqwest::Client {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("failed to build stub-test HTTP client")
    }

    /// A fresh, empty fetch-cache database, at a temporary path that
    /// outlives the test.
    fn test_cache() -> FeedCache {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("feed_cache.db");
        let path = path.to_str().expect("path is valid UTF-8").to_string();
        // Leak so the directory survives the test.
        std::mem::forget(dir);
        Arc::new(Mutex::new(FeedCacheDb::open(&path)))
    }

    /// A `CrawlConfig` for a stub test. Never reads the environment.
    ///
    /// Every stub server in this module runs on a loopback address (ADR
    /// 0054 §1, `stophammer` repository). Production code must never turn
    /// off the address check. This helper turns it off here, for tests
    /// that fetch such a stub. One test turns the check back on, to test
    /// the check itself. See
    /// `a_private_target_fails_before_any_request_reaches_it`.
    pub(crate) fn test_config(ingest_url: String) -> CrawlConfig {
        let mut config =
            CrawlConfig::dry_run("stophammer-crawler-test/1.0", Duration::from_secs(5));
        config.ingest_url = ingest_url;
        config.allow_private_targets = true;
        config
    }

    #[tokio::test]
    async fn discovery_query_sends_only_for_node_status_200() {
        for (status, expected) in [
            ("200 OK", true),
            ("404 Not Found", false),
            ("500 Internal Server Error", false),
        ] {
            let (node_addr, node_handle) =
                spawn_stub(stub_response(&format!("HTTP/1.1 {status}"), &[], b"{}")).await;
            let config = test_config(format!("http://{node_addr}/ingest/feed"));
            assert_eq!(
                node_holds_feed(&config, MediumGroup::Podcast, "test-guid").await,
                expected
            );
            node_handle.await.expect("node stub task");
        }
    }

    #[tokio::test]
    async fn discovery_query_does_not_send_when_node_gives_no_answer() {
        let (node_addr, node_handle) = spawn_stub(Vec::new()).await;
        let config = test_config(format!("http://{node_addr}/ingest/feed"));
        assert!(!node_holds_feed(&config, MediumGroup::Podcast, "test-guid").await);
        node_handle.await.expect("node stub task");
    }

    /// A minimal `podcast` body for the discovery tests (ADR 0114 §6).
    const PODCAST_BODY: &str = r#"<rss xmlns:podcast="https://podcastindex.org/namespace/1.0"><channel><title>Show</title><podcast:guid>show-guid</podcast:guid><podcast:medium>podcast</podcast:medium></channel></rss>"#;

    /// ADR 0114 §6.1: with the default `DISCOVER_GROUPS`, a `podcast` body
    /// that the node does not hold gets `not_discovered` and no POST.
    #[tokio::test]
    async fn discovery_check_sends_no_podcast_that_the_node_does_not_hold() {
        let (addr, handle) =
            spawn_multi_stub(vec![stub_response("HTTP/1.1 404 Not Found", &[], b"{}")]).await;
        let config = test_config(format!("http://{addr}/ingest/feed"))
            .with_discover_groups(vec![MediumGroup::Music]);
        let report = super::ingest_cached_feed_report(
            "https://example.com/show.xml",
            "https://example.com/show.xml",
            200,
            PODCAST_BODY,
            None,
            &config,
            &[],
        )
        .await;
        assert_eq!(report.outcome.label(), "not_discovered");
        let requests = handle.await.expect("stub task");
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, vec!["GET"]);
    }

    /// ADR 0114 §6.1: a `podcast` body that the node holds goes to the node.
    #[tokio::test]
    async fn discovery_check_sends_a_podcast_that_the_node_holds() {
        let (addr, handle) = spawn_multi_stub(vec![
            stub_response("HTTP/1.1 200 OK", &[], b"{}"),
            stub_response("HTTP/1.1 200 OK", &[], br#"{"accepted":true}"#),
        ])
        .await;
        let config = test_config(format!("http://{addr}/ingest/feed"))
            .with_discover_groups(vec![MediumGroup::Music]);
        let report = super::ingest_cached_feed_report(
            "https://example.com/show.xml",
            "https://example.com/show.xml",
            200,
            PODCAST_BODY,
            None,
            &config,
            &[],
        )
        .await;
        assert_eq!(report.outcome.label(), "accepted");
        let requests = handle.await.expect("stub task");
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, vec!["GET", "POST"]);
    }

    /// ADR 0114 §6.1: a `music` body goes to the node with no GUID request.
    #[tokio::test]
    async fn discovery_check_sends_a_music_body_with_no_guid_request() {
        let (addr, handle) = spawn_multi_stub(vec![stub_response(
            "HTTP/1.1 200 OK",
            &[],
            br#"{"accepted":true}"#,
        )])
        .await;
        let config = test_config(format!("http://{addr}/ingest/feed"))
            .with_discover_groups(vec![MediumGroup::Music]);
        let report = super::ingest_cached_feed_report(
            "https://example.com/album.xml",
            "https://example.com/album.xml",
            200,
            KEPT_BODY,
            None,
            &config,
            &[],
        )
        .await;
        assert_eq!(report.outcome.label(), "accepted");
        let requests = handle.await.expect("stub task");
        let methods: Vec<&str> = requests.iter().map(|r| r.method.as_str()).collect();
        assert_eq!(methods, vec!["POST"]);
    }

    /// A minimal feed that `parse_feed_xml` turns into `Some(..)`.
    const KEPT_BODY: &str = r#"<?xml version="1.0"?>
<rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>Cached Feed</title>
    <podcast:guid>cached-feed-guid</podcast:guid>
    <podcast:medium>music</podcast:medium>
  </channel>
</rss>"#;

    /// A minimal fresh body that `parse_feed_xml` accepts. It differs from
    /// [`KEPT_BODY`], so its hash differs from the hash of a seeded row.
    /// `stophammer` ADR 0074 §3a: a body with no `podcast:guid` sends no
    /// ingest, so each test that expects a POST uses a body with a GUID.
    const FRESH_BODY: &str = r#"<rss xmlns:podcast="https://podcastindex.org/namespace/1.0"><channel><title>Feed</title><podcast:guid>fresh-feed-guid</podcast:guid></channel></rss>"#;

    fn kept_body_hash() -> String {
        hex::encode(sha2::Sha256::digest(KEPT_BODY.as_bytes()))
    }

    /// Seed a cache row for `url`, with the kept body and its hash. Also
    /// record `node_answer`, when one is given.
    fn seed_cached_row(cache: &FeedCache, url: &str, node_answer: Option<&str>) {
        seed_cached_row_with_etag(cache, url, "\"v1\"", node_answer);
    }

    /// Seed a cache row for `url`, with the kept body, its hash and a chosen
    /// `etag`. Also record `node_answer`, when one is given. A test of ADR
    /// 0072 §5 (`stophammer` repository) uses this to store a stored `ETag`
    /// with a compression suffix.
    fn seed_cached_row_with_etag(
        cache: &FeedCache,
        url: &str,
        etag: &str,
        node_answer: Option<&str>,
    ) {
        let db = cache.lock().expect("cache lock");
        db.put(
            url,
            &FetchedFeed {
                final_url: url,
                etag: Some(etag),
                last_modified: None,
                content_sha256: &kept_body_hash(),
                body: KEPT_BODY,
                fetched_at: 0,
            },
        );
        if let Some(node_answer) = node_answer {
            db.record_node_answer(url, node_answer, None, 0);
        }
    }

    /// Proves ADR 0050 §3 (`stophammer` repository), the `200` row: a `200`
    /// still parses and POSTs the body, and now also writes the cache row
    /// with the response's `ETag`, the body hash, and the node's answer.
    #[tokio::test]
    async fn stub_200_caches_the_row_and_posts_the_ingest() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let feed_request = feed_handle.await.expect("feed stub task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");

        assert_eq!(feed_request.method, "GET");
        assert_eq!(
            ingest_request.method, "POST",
            "a 200 fetch must still POST the ingest, as before ADR 0050"
        );
        assert_eq!(
            report.outcome,
            CrawlOutcome::Accepted {
                warnings: Vec::new()
            }
        );
        assert_eq!(report.fetch_http_status, Some(200));

        let expected_hash = hex::encode(sha2::Sha256::digest(body));
        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 200 fetch must write a cache row");
        assert_eq!(cached.etag.as_deref(), Some("\"v1\""));
        assert_eq!(cached.content_sha256, expected_hash);
        assert_eq!(
            cached.node_answer.as_deref(),
            Some("accepted"),
            "the row must carry the node's answer to the fresh submission"
        );
    }

    #[tokio::test]
    async fn the_ingest_body_has_no_podcast_namespace() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], FRESH_BODY.as_bytes())).await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let _report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");
        let payload: serde_json::Value =
            serde_json::from_slice(&ingest_request.body).expect("parse ingest body as json");

        assert!(payload["feed_data"].get("podcast_namespace").is_none());
    }

    /// Proves `stophammer` ADR 0051 §5, the `200` node-conflict row: the row
    /// is still written for the fresh body, but the crawler does not cache
    /// `source_conflict` as the node's answer. The row keeps a null answer,
    /// so a later `304` submits the kept body again.
    #[tokio::test]
    async fn stub_200_with_a_source_conflict_leaves_the_row_with_no_node_answer() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_conflict"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "source_conflict".to_string(),
                warnings: Vec::new(),
            },
            "the run summary must still report the rejection and its reason"
        );

        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 200 fetch must still write a cache row");
        assert_eq!(
            cached.node_answer, None,
            "ADR 0051 §5: a node conflict must leave no cached node answer"
        );
    }

    /// Proves `stophammer` ADR 0053 §1, the `200` blocked row: the row is
    /// still written for the fresh body, but the crawler does not cache
    /// `blocked` as the node's answer. The row keeps a null answer, so an
    /// unblock takes effect on the next `304` with no changed body.
    #[tokio::test]
    async fn stub_200_with_a_blocked_answer_leaves_the_row_with_no_node_answer() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"blocked"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "blocked".to_string(),
                warnings: Vec::new(),
            },
            "the run summary must still report the rejection and its reason"
        );

        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 200 fetch must still write a cache row");
        assert_eq!(
            cached.node_answer, None,
            "ADR 0053 §1: a blocked answer must leave no cached node answer"
        );
    }

    /// Proves `stophammer` ADR 0051 §5 does not change an ordinary
    /// rejection: the node answer is still cached as `rejected`, so a `304`
    /// after it still skips the ingest (see
    /// `plan_after_response_304_no_force_rejected_skips_ingest`).
    #[tokio::test]
    async fn stub_200_with_an_ordinary_rejection_still_caches_the_node_answer() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"[v4v_payment] no payment route"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "[v4v_payment] no payment route".to_string(),
                warnings: Vec::new(),
            }
        );

        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 200 fetch must still write a cache row");
        assert_eq!(
            cached.node_answer.as_deref(),
            Some("rejected"),
            "an ordinary rejection is not a node conflict, so it is still cached"
        );
    }

    /// A medium rejection keeps no cache row. The shared skip list stops the
    /// next fetch of the feed, so the body is never used again.
    #[tokio::test]
    async fn stub_200_with_a_medium_rejection_keeps_no_cache_row() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"[medium_music] absent"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "[medium_music] absent".to_string(),
                warnings: Vec::new(),
            }
        );

        assert!(
            cache.lock().expect("cache lock").get(&feed_url).is_none(),
            "a medium rejection must keep no cache row: the skip list stops the next fetch"
        );
    }

    /// Proves ADR 0050 §3 (`stophammer` repository), the `304` normal row:
    /// the crawler sends the stored `ETag`, and a `304` from a row the node
    /// already answered sends no ingest.
    #[tokio::test]
    async fn stub_304_normal_skips_ingest_and_reports_no_change() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let client = reqwest::Client::new();
        // No ingest stub: a SkipIngest report must send no POST.
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let feed_request = feed_handle.await.expect("feed stub task");
        assert_eq!(
            feed_request.header("if-none-match"),
            Some("\"v1\""),
            "the request must carry the stored ETag"
        );

        assert_eq!(report.outcome, CrawlOutcome::NoChange);
        assert_eq!(report.fetch_http_status, Some(304));
        assert!(
            report.parsed_feed.is_some(),
            "a SkipIngest report must still carry the parsed feed"
        );
    }

    /// Proves ADR 0072 §5 (`stophammer` repository), the "Constraints" table:
    /// a stored `ETag` that ends with a compression suffix gives a list of
    /// the stored tag and its base tag.
    #[test]
    fn if_none_match_value_adds_the_base_tag_after_a_gzip_suffix() {
        assert_eq!(
            if_none_match_value("\"1288-63c94b87e7da9-gzip\""),
            "\"1288-63c94b87e7da9-gzip\", \"1288-63c94b87e7da9\""
        );
    }

    /// Proves the table row for a weak validator: the `W/` prefix stays on
    /// both tags.
    #[test]
    fn if_none_match_value_keeps_a_weak_prefix_on_both_tags() {
        assert_eq!(
            if_none_match_value("W/\"abc-br\""),
            "W/\"abc-br\", W/\"abc\""
        );
    }

    /// Proves the table row for a tag with no compression suffix: the
    /// stored value is unchanged.
    #[test]
    fn if_none_match_value_is_unchanged_with_no_suffix() {
        assert_eq!(if_none_match_value("\"abc\""), "\"abc\"");
    }

    /// Proves the table row for a suffix that is not at the end of the tag:
    /// the stored value is unchanged.
    #[test]
    fn if_none_match_value_is_unchanged_when_the_suffix_is_not_at_the_end() {
        assert_eq!(if_none_match_value("\"abc-gzip-x\""), "\"abc-gzip-x\"");
    }

    /// Proves the table row for a tag that is only the suffix: the base tag
    /// would be empty, so the stored value is unchanged.
    #[test]
    fn if_none_match_value_keeps_a_suffix_only_tag_because_the_base_is_empty() {
        assert_eq!(if_none_match_value("\"-gzip\""), "\"-gzip\"");
    }

    /// Proves the table row for a tag with no quotes: the stored value is
    /// unchanged, since no closing quote marks a suffix to strip.
    #[test]
    fn if_none_match_value_is_unchanged_with_no_quotes() {
        assert_eq!(if_none_match_value("abc-gzip"), "abc-gzip");
    }

    /// Proves the acceptance criterion of ADR 0072 §5 (`stophammer`
    /// repository): a cached row with a `-gzip` `ETag` sends the stored tag
    /// and its base tag, and a `304` leaves the stored value unchanged.
    #[tokio::test]
    async fn stub_304_with_a_gzip_etag_sends_the_base_tag_and_keeps_the_stored_value() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row_with_etag(&cache, &feed_url, "\"v1-gzip\"", Some("accepted"));

        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let feed_request = feed_handle.await.expect("feed stub task");
        assert_eq!(
            feed_request.header("if-none-match"),
            Some("\"v1-gzip\", \"v1\""),
            "the request must carry the stored ETag and its base tag"
        );

        assert_eq!(report.outcome, CrawlOutcome::NoChange);

        assert_eq!(
            cache
                .lock()
                .expect("cache lock")
                .get(&feed_url)
                .expect("cache row")
                .etag,
            Some("\"v1-gzip\"".to_string()),
            "a 304 must not change the stored ETag"
        );
    }

    /// Proves ADR 0050 §3 (`stophammer` repository), the `304` force row: a
    /// forced pass submits the kept body, with its kept hash, and updates
    /// the row's node answer.
    #[tokio::test]
    async fn stub_304_force_ingests_kept_body_and_updates_the_answer() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let mut config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        config.force_reingest = true;

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let ingest_request = ingest_handle.await.expect("ingest stub task");
        feed_handle.await.expect("feed stub task");

        assert_eq!(ingest_request.method, "POST");
        let ingest_body: serde_json::Value =
            serde_json::from_slice(&ingest_request.body).expect("ingest body is JSON");
        assert_eq!(
            ingest_body["content_hash"].as_str(),
            Some(kept_body_hash().as_str()),
            "a forced pass must submit the kept body's hash"
        );

        assert_eq!(report.fetch_http_status, Some(304));
        assert_eq!(
            report.outcome,
            CrawlOutcome::Accepted {
                warnings: Vec::new()
            }
        );

        let updated = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("row must still exist");
        assert_eq!(
            updated.node_answer.as_deref(),
            Some("accepted"),
            "the row's answer must be updated after the forced submission"
        );
    }

    /// Proves `stophammer` ADR 0051 §5, the `304` force node-conflict row: a
    /// forced pass that resubmits the kept body and gets a node conflict
    /// clears the row's earlier answer. A later normal `304` then submits the
    /// kept body again, after an operator decision.
    #[tokio::test]
    async fn stub_304_force_with_a_node_conflict_clears_the_earlier_answer() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"record_conflict"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let mut config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        config.force_reingest = true;

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        ingest_handle.await.expect("ingest stub task");
        feed_handle.await.expect("feed stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "record_conflict".to_string(),
                warnings: Vec::new(),
            },
            "the run summary must still report the rejection and its reason"
        );

        let updated = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("row must still exist");
        assert_eq!(
            updated.node_answer, None,
            "ADR 0051 §5: a node conflict must clear an earlier answer"
        );
    }

    /// Proves ADR 0050 §3 (`stophammer` repository), the `304` null-answer
    /// row: a row the node has never answered still needs an ingest.
    #[tokio::test]
    async fn stub_304_with_null_answer_ingests_the_kept_body() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        // No `record_node_answer` call: the row's answer stays null.
        seed_cached_row(&cache, &feed_url, None);

        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let ingest_request = ingest_handle.await.expect("ingest stub task");
        feed_handle.await.expect("feed stub task");

        assert_eq!(
            ingest_request.method, "POST",
            "a null node answer means the node may not hold this content yet"
        );
        assert_eq!(report.fetch_http_status, Some(304));
    }

    /// Proves ADR 0050 §3 (`stophammer` repository), the `429` row: any
    /// other status behaves as it did before ADR 0050, and writes no row.
    #[tokio::test]
    async fn stub_429_is_a_retryable_fetch_error_and_the_row_is_unchanged() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 429 Too Many Requests",
            &[],
            b"slow down",
        ))
        .await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        feed_handle.await.expect("feed stub task");

        match &report.outcome {
            CrawlOutcome::FetchError { retryable, .. } => {
                assert!(*retryable, "a 429 must be a retryable fetch error");
            }
            other => panic!("expected a retryable FetchError, got {other:?}"),
        }
        assert_eq!(report.fetch_http_status, Some(429));
        assert_eq!(
            cache.lock().expect("cache lock").get(&feed_url),
            None,
            "a non-200/304 status must not write a cache row"
        );
    }

    /// With no cache, a `304` stays a fetch error, as before ADR 0050
    /// (`stophammer` repository). The crawler sends no second GET: the stub
    /// accepts one connection, and a second one would fail and give a
    /// report with no status.
    #[tokio::test]
    async fn stub_304_with_no_cache_is_a_fetch_error_and_sends_one_request() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;
        let request = feed_handle.await.expect("feed stub task");

        assert!(
            !request.headers.contains_key("if-none-match"),
            "a request with no cache must carry no conditional header"
        );
        assert!(
            matches!(report.outcome, CrawlOutcome::FetchError { .. }),
            "a 304 to an unconditional request must be a FetchError, got {:?}",
            report.outcome
        );
        assert_eq!(
            report.fetch_http_status,
            Some(304),
            "the report must carry the status of the one request that was sent"
        );
    }

    /// Proves ADR 0050 §5 (`stophammer` repository): `revalidate = false`
    /// sends no conditional header, even when the cache holds a row.
    #[tokio::test]
    async fn stub_revalidate_false_sends_no_conditional_header() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let client = reqwest::Client::new();
        let mut config = test_config(String::new());
        config.revalidate = false;

        let _report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let feed_request = feed_handle.await.expect("feed stub task");
        assert_eq!(
            feed_request.header("if-none-match"),
            None,
            "revalidate = false must send no conditional header"
        );
    }

    /// ADR 0050 §3: a `304` to a request with no conditional header is a
    /// server fault. A `--no-revalidate` pass must not trust it against the
    /// kept row.
    #[tokio::test]
    async fn stub_304_in_a_no_revalidate_pass_is_a_fetch_error() {
        let (feed_addr, _feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, None);

        let client = reqwest::Client::new();
        let mut config = test_config(String::new());
        config.revalidate = false;

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        assert!(
            matches!(report.outcome, CrawlOutcome::FetchError { .. }),
            "expected a fetch error, got {}",
            report.outcome
        );
    }

    // ---- redirect hops (`stophammer` ADR 0052 §2) ----

    #[test]
    fn node_rate_limit_wait_doubles_and_obeys_retry_after() {
        assert_eq!(node_rate_limit_wait(None, 1), Duration::from_secs(1));
        assert_eq!(node_rate_limit_wait(None, 5), Duration::from_secs(16));
        assert_eq!(
            node_rate_limit_wait(None, 7),
            Duration::from_secs(NODE_RATE_LIMIT_MAX_WAIT_SECS),
            "the seventh wait is capped at 60 seconds"
        );
        assert_eq!(node_rate_limit_wait(Some(3), 1), Duration::from_secs(3));
        assert_eq!(
            node_rate_limit_wait(Some(3_600), 1),
            Duration::from_secs(NODE_RATE_LIMIT_MAX_WAIT_SECS),
            "a long Retry-After is capped"
        );
    }

    #[test]
    fn retry_after_accepts_seconds_and_http_dates() {
        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("5"));
        assert_eq!(parse_retry_after_secs(&headers), Some(5));

        let future = chrono::Utc::now() + chrono::Duration::seconds(60);
        let mut headers = HeaderMap::new();
        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_str(&future.to_rfc2822()).expect("valid Retry-After date"),
        );
        let seconds = parse_retry_after_secs(&headers).expect("date Retry-After parses");
        assert!((59..=60).contains(&seconds));

        let past = chrono::Utc::now() - chrono::Duration::seconds(60);
        let mut headers = HeaderMap::new();
        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_str(&past.to_rfc2822()).expect("valid past Retry-After date"),
        );
        assert_eq!(parse_retry_after_secs(&headers), Some(0));

        let mut headers = HeaderMap::new();
        headers.insert(RETRY_AFTER, HeaderValue::from_static("soon"));
        assert_eq!(parse_retry_after_secs(&headers), None);
    }

    /// A `429` from the node sends the same POST again, so a rate limit
    /// slows a pass and never drops a feed.
    #[tokio::test]
    async fn a_node_429_sends_the_ingest_again() {
        let limited = stub_response(
            "HTTP/1.1 429 Too Many Requests",
            &[("retry-after", "0"), ("content-type", "application/json")],
            br#"{"error":"rate limit exceeded"}"#,
        );
        let accepted = stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        );
        let (ingest_addr, ingest_handle) =
            spawn_multi_stub(vec![limited.clone(), limited, accepted]).await;
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let outcome = post_ingest_payload(
            "https://example.com/feed.xml",
            "https://example.com/feed.xml",
            200,
            "hash",
            &sample_feed_data(),
            &config,
            &[],
            &[],
        )
        .await;

        let requests = ingest_handle.await.expect("ingest stub task");
        assert_eq!(requests.len(), 3, "expected two 429 answers and one accept");
        assert!(
            matches!(outcome, CrawlOutcome::Accepted { .. }),
            "expected the third POST to be accepted, got {outcome}"
        );
    }

    /// ADR 0062 §8: a node that restarts refuses each connection for some
    /// seconds. The crawler sends the same POST again, and the feed is not
    /// missed.
    #[tokio::test]
    async fn a_refused_connection_to_the_node_sends_the_ingest_again() {
        // Take a free port, then close it, so the first POST is refused.
        let probe = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind probe listener");
        let addr = probe.local_addr().expect("probe local addr");
        drop(probe);

        let accepted = stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        );
        let node = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            let listener = TcpListener::bind(addr).await.expect("bind node listener");
            let (mut stream, _) = listener.accept().await.expect("accept node connection");
            let _ = read_stub_request(&mut stream).await;
            stream
                .write_all(&accepted)
                .await
                .expect("write node response");
            let _ = stream.shutdown().await;
        });
        let config = test_config(format!("http://{addr}/ingest/feed"));

        let outcome = post_ingest_payload(
            "https://example.com/feed.xml",
            "https://example.com/feed.xml",
            200,
            "hash",
            &sample_feed_data(),
            &config,
            &[],
            &[],
        )
        .await;

        node.await.expect("node stub task");
        assert!(
            matches!(outcome, CrawlOutcome::Accepted { .. }),
            "expected the POST after the restart to be accepted, got {outcome}"
        );
    }

    /// After the last attempt, a `429` stays a retryable ingest error.
    #[tokio::test]
    async fn a_node_429_on_each_attempt_is_a_retryable_ingest_error() {
        let limited = stub_response(
            "HTTP/1.1 429 Too Many Requests",
            &[("retry-after", "0"), ("content-type", "application/json")],
            br#"{"error":"rate limit exceeded"}"#,
        );
        let responses = vec![limited; NODE_RATE_LIMIT_ATTEMPTS as usize];
        let (ingest_addr, ingest_handle) = spawn_multi_stub(responses).await;
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let outcome = post_ingest_payload(
            "https://example.com/feed.xml",
            "https://example.com/feed.xml",
            200,
            "hash",
            &sample_feed_data(),
            &config,
            &[],
            &[],
        )
        .await;

        let requests = ingest_handle.await.expect("ingest stub task");
        assert_eq!(
            requests.len(),
            NODE_RATE_LIMIT_ATTEMPTS as usize,
            "expected each attempt to reach the node"
        );
        assert!(
            outcome.is_retryable(),
            "expected a retryable ingest error, got {outcome}"
        );
    }

    /// Builds an ingest stub that accepts one POST, for a test that fetches
    /// a redirect chain and does not check the ingest body.
    async fn spawn_accepting_ingest_stub() -> (String, tokio::task::JoinHandle<StubRequest>) {
        spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await
    }

    #[tokio::test]
    async fn a_redirect_to_a_second_url_gives_one_hop_and_that_url_as_the_final_url() {
        let body = FRESH_BODY.as_bytes();
        let (addr_b, handle_b) = spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &url_a, &config, None).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.redirects,
            vec![RedirectHop {
                url: url_a.clone(),
                status: 301,
            }],
            "the report must carry one hop, naming the URL that answered with the redirect"
        );
        assert_eq!(
            report.final_url.as_deref(),
            Some(url_b.as_str()),
            "the final URL must be the URL the redirect named"
        );
    }

    #[tokio::test]
    async fn a_302_then_a_301_gives_two_hops_in_order() {
        let body = FRESH_BODY.as_bytes();
        let (addr_c, handle_c) = spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let url_c = format!("http://{addr_c}/feed.xml");

        let (addr_b, handle_b) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &url_c)],
            b"",
        ))
        .await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 302 Found",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &url_a, &config, None).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");
        handle_c.await.expect("stub c task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.redirects,
            vec![
                RedirectHop {
                    url: url_a.clone(),
                    status: 302,
                },
                RedirectHop {
                    url: url_b.clone(),
                    status: 301,
                },
            ],
            "the hops must appear in the order the crawler followed them"
        );
        assert_eq!(report.final_url.as_deref(), Some(url_c.as_str()));
    }

    #[tokio::test]
    async fn a_relative_location_resolves_against_the_current_url() {
        let body = FRESH_BODY.as_bytes();
        let responses = vec![
            stub_response(
                "HTTP/1.1 301 Moved Permanently",
                &[("location", "/moved.xml")],
                b"",
            ),
            stub_response("HTTP/1.1 200 OK", &[], body),
        ];
        let (feed_addr, feed_handle) = spawn_multi_stub(responses).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");
        let expected_final_url = format!("http://{feed_addr}/moved.xml");

        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        let requests = feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            requests.len(),
            2,
            "a relative Location must be followed with one more request"
        );
        assert_eq!(
            report.final_url.as_deref(),
            Some(expected_final_url.as_str()),
            "a relative Location must resolve against the current URL"
        );
    }

    /// More than 10 redirect hops is a fetch error, the same limit
    /// `reqwest`'s own default policy gave before this change. The stub
    /// answers 11 redirects in a row, each pointing to itself by a relative
    /// `Location`, and never a `200`.
    #[tokio::test]
    async fn eleven_redirects_in_a_row_give_a_fetch_error() {
        let redirect = stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", "/loop")],
            b"",
        );
        let responses = (0..11).map(|_| redirect.clone()).collect();
        let (addr, handle) = spawn_multi_stub(responses).await;
        let url = format!("http://{addr}/start");

        let client = no_redirect_client();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &url, &config, None).await;

        let requests = handle.await.expect("stub task");

        assert_eq!(
            requests.len(),
            11,
            "the crawler must stop after the 11th redirect answer"
        );
        assert!(
            matches!(
                report.outcome,
                CrawlOutcome::FetchError {
                    retryable: true,
                    ..
                }
            ),
            "more than 10 redirect hops must be a retryable fetch error, got {:?}",
            report.outcome
        );
        assert!(
            report
                .outcome
                .reason()
                .is_some_and(|r| r.contains("too many redirects")),
            "the reason must name the redirect limit, got {:?}",
            report.outcome.reason()
        );
    }

    #[tokio::test]
    async fn a_301_then_a_304_puts_the_hop_in_the_ingest_payload() {
        let (addr_b, handle_b) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        seed_cached_row(&cache, &url_a, None);

        let _report = crawl_feed_report(&client, &url_a, &config, Some(&cache)).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");

        let payload: serde_json::Value =
            serde_json::from_slice(&ingest_request.body).expect("ingest payload must be JSON");
        assert_eq!(
            payload["redirects"],
            serde_json::json!([{"url": url_a, "status": 301}]),
            "the ingest payload must carry the hop of the conditional request that answered 304"
        );
    }

    /// Proves ADR 0050 §3, amended on 2026-11-13 (`stophammer` repository):
    /// a `304` after a `301` submits the kept body, even when the node has
    /// answered for the row. The POST carries the hop and the URL at the
    /// end of the chain, so the node can move the record (ADR 0052 §2).
    #[tokio::test]
    async fn a_301_then_a_304_with_a_node_answer_submits_the_kept_body_with_the_hop() {
        let (addr_b, handle_b) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        seed_cached_row(&cache, &url_a, Some("accepted"));

        let report = crawl_feed_report(&client, &url_a, &config, Some(&cache)).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");

        let payload: serde_json::Value =
            serde_json::from_slice(&ingest_request.body).expect("ingest payload must be JSON");
        assert_eq!(
            payload["redirects"],
            serde_json::json!([{"url": url_a, "status": 301}]),
            "a 304 after a permanent redirect must send the hop to the node"
        );
        assert_eq!(
            payload["canonical_url"], url_b,
            "the canonical URL must be the end of the redirect chain"
        );
        assert_eq!(payload["source_url"], url_a);
        assert_eq!(
            report.outcome,
            CrawlOutcome::Accepted {
                warnings: Vec::new()
            }
        );
    }

    /// Proves the limit of the 2026-11-13 amendment of ADR 0050 §3
    /// (`stophammer` repository): a `302` is not a permanent redirect, so a
    /// `304` after it sends no ingest when the node has answered for the row.
    #[tokio::test]
    async fn a_302_then_a_304_with_a_node_answer_sends_no_ingest() {
        let (addr_b, handle_b) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 302 Found",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (ingest_addr, ingest_count, _ingest_handle) = spawn_counting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        seed_cached_row(&cache, &url_a, Some("accepted"));

        let report = crawl_feed_report(&client, &url_a, &config, Some(&cache)).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");

        assert_eq!(report.outcome, CrawlOutcome::NoChange);
        assert_eq!(
            ingest_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a 304 after a 302 must send no ingest"
        );
    }

    #[tokio::test]
    async fn a_fetch_with_no_redirect_sends_an_empty_redirects_list() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;

        let client = no_redirect_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.redirects,
            Vec::new(),
            "a fetch with no redirect must report no hop"
        );

        let payload: serde_json::Value =
            serde_json::from_slice(&ingest_request.body).expect("ingest payload must be JSON");
        assert_eq!(
            payload["redirects"],
            serde_json::json!([]),
            "the ingest payload must send an empty redirects list when there was no redirect"
        );
    }

    // ---- stub-server tests for reports without a parsed feed ----

    #[tokio::test]
    async fn adr0121_reports_a_redirected_body_that_does_not_parse() {
        let (end_addr, end_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[],
            b"<html>not a feed</html>",
        ))
        .await;
        let end_url = format!("http://{end_addr}/home");
        let (start_addr, start_handle) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &end_url)],
            b"",
        ))
        .await;
        let source_url = format!("http://{start_addr}/feed.xml");
        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_not_a_feed","retire_pending":true}"#,
        ))
        .await;
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;
        let cache = test_cache();

        let report =
            crawl_feed_report(&no_redirect_client(), &source_url, &config, Some(&cache)).await;
        let _ = start_handle.await.expect("redirect stub");
        let _ = end_handle.await.expect("final body stub");
        let request = node_handle.await.expect("node stub");
        let payload: serde_json::Value =
            serde_json::from_slice(&request.body).expect("report JSON");
        assert_eq!(
            payload["source_url"], source_url,
            "stophammer ADR 0121 fix: report must retain the requested source URL"
        );
        assert_eq!(
            payload["canonical_url"], end_url,
            "stophammer ADR 0121 fix: report must name the final URL"
        );
        assert_eq!(
            payload["http_status"], 200,
            "stophammer ADR 0121 fix: report must retain the final status"
        );
        assert_eq!(
            payload["feed_data"],
            serde_json::Value::Null,
            "stophammer ADR 0121 fix: report must have no feed data"
        );
        assert!(
            payload["parse_error"].as_str().is_some(),
            "stophammer ADR 0121 fix: report must include the parser error"
        );
        assert_eq!(
            payload["redirects"].as_array().map(Vec::len),
            Some(1),
            "stophammer ADR 0121 fix: report must include the redirect hop"
        );
        assert!(
            matches!(report.outcome, CrawlOutcome::ParseError(_)),
            "stophammer ADR 0121 fix: crawl outcome must remain a parse error"
        );
        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&source_url)
            .expect("cached row");
        assert_eq!(
            cached.node_answer.as_deref(),
            Some("rejected"),
            "stophammer ADR 0121 fix: pending answer must be cached as rejected"
        );
        assert_eq!(
            cached.node_reason.as_deref(),
            Some("source_not_a_feed [retire_pending=true]"),
            "stophammer ADR 0121 fix: pending reason must reach the fetch cache"
        );
    }

    #[tokio::test]
    async fn adr0121_posts_the_report_again_after_a_304() {
        let body = b"<html>not a feed</html>";
        let (feed_addr, feed_handle) = spawn_multi_stub(vec![
            stub_response("HTTP/1.1 200 OK", &[("etag", "\"v1\"")], body),
            stub_response("HTTP/1.1 304 Not Modified", &[], b""),
        ])
        .await;
        let node_answer =
            br#"{"accepted":false,"reason":"source_not_a_feed","retire_pending":true}"#;
        let (node_addr, node_handle) = spawn_multi_stub(vec![
            stub_response(
                "HTTP/1.1 200 OK",
                &[("content-type", "application/json")],
                node_answer,
            ),
            stub_response(
                "HTTP/1.1 200 OK",
                &[("content-type", "application/json")],
                node_answer,
            ),
        ])
        .await;
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;
        let client = no_redirect_client();
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");
        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        assert!(matches!(report.outcome, CrawlOutcome::ParseError(_)));
        let next = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        let requests = feed_handle.await.expect("feed requests");
        let node_requests = node_handle.await.expect("two report requests");
        assert_eq!(
            node_requests.len(),
            2,
            "stophammer ADR 0121 fix: retire_pending must post again after 304"
        );
        assert_eq!(requests.len(), 2);
        assert!(
            matches!(next.outcome, CrawlOutcome::ParseError(_)),
            "stophammer ADR 0121 fix: 304 report keeps the parse error outcome"
        );
    }

    const ADR0121_PENDING_ANSWER: &[u8] =
        br#"{"accepted":false,"reason":"source_not_a_feed","retire_pending":true}"#;

    /// Crawls one URL whose server gives `feed`, with a node stub that
    /// answers `retire_pending: true`. Returns the report and the node
    /// request, or `None` when the crawler posted no request.
    async fn adr0121_crawl(
        feed: Vec<u8>,
        report_gone: bool,
    ) -> (super::CrawlReport, Option<StubRequest>) {
        let (feed_addr, feed_handle) = spawn_stub(feed).await;
        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            ADR0121_PENDING_ANSWER,
        ))
        .await;
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = report_gone;
        let url = format!("http://{feed_addr}/feed.xml");
        let report = crawl_feed_report(&no_redirect_client(), &url, &config, None).await;
        let _ = feed_handle.await.expect("feed stub");
        // The post ends before `crawl_feed_report` returns. A short wait
        // covers the time that the stub needs to end its task.
        let request = tokio::time::timeout(Duration::from_millis(500), node_handle)
            .await
            .ok()
            .map(|joined| joined.expect("node stub"));
        (report, request)
    }

    #[tokio::test]
    async fn adr0121_reports_xml_with_no_podcast_guid() {
        let body = b"<?xml version=\"1.0\"?><rss version=\"2.0\"><channel><title>No GUID</title></channel></rss>";
        let (report, request) =
            adr0121_crawl(stub_response("HTTP/1.1 200 OK", &[], body), true).await;
        let request = request.expect(
            "stophammer ADR 0121 fix: a 200 body with no podcast:guid must post one report",
        );
        let payload: serde_json::Value =
            serde_json::from_slice(&request.body).expect("report JSON");
        assert!(
            payload["parse_error"].as_str().is_some() && payload["feed_data"].is_null(),
            "stophammer ADR 0121 fix: the report must have parse_error and no feed_data"
        );
        assert!(
            report.report_again == Some(super::NOT_A_FEED_PENDING_REASON),
            "stophammer ADR 0121 fix: keep the retire_pending answer of the node"
        );
    }

    #[tokio::test]
    async fn adr0121_a_failed_post_sends_the_report_again_after_a_304() {
        let body = b"<html>not a feed</html>";
        let (feed_addr, feed_handle) = spawn_multi_stub(vec![
            stub_response("HTTP/1.1 200 OK", &[("etag", "\"v1\"")], body),
            stub_response("HTTP/1.1 304 Not Modified", &[], b""),
        ])
        .await;
        let (node_addr, node_handle) = spawn_multi_stub(vec![
            stub_response("HTTP/1.1 500 Internal Server Error", &[], b"node error"),
            stub_response(
                "HTTP/1.1 200 OK",
                &[("content-type", "application/json")],
                ADR0121_PENDING_ANSWER,
            ),
        ])
        .await;
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;
        let client = no_redirect_client();
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");
        let first = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        assert_eq!(
            first.report_again,
            Some(super::NOT_A_FEED_REPORT_FAILED_REASON),
            "stophammer ADR 0121 fix: a failed post must keep a reason that sends the report again"
        );
        let next = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        let _ = feed_handle.await.expect("feed requests");
        let node_requests = node_handle.await.expect("two report requests");
        assert_eq!(
            node_requests.len(),
            2,
            "stophammer ADR 0121 fix: a 304 after a failed post must post the report again"
        );
        assert_eq!(
            next.report_again,
            Some(super::NOT_A_FEED_PENDING_REASON),
            "stophammer ADR 0121 fix: keep the retire_pending answer of the second post"
        );
    }

    #[tokio::test]
    async fn adr0121_posts_no_report_when_report_gone_is_false() {
        let (report, request) = adr0121_crawl(
            stub_response("HTTP/1.1 200 OK", &[], b"<html>not a feed</html>"),
            false,
        )
        .await;
        assert!(
            request.is_none() && report.report_again.is_none(),
            "stophammer ADR 0121 fix: import and ndjson modes must post no report"
        );
    }

    #[tokio::test]
    async fn adr0121_posts_no_report_for_a_500() {
        let (report, request) = adr0121_crawl(
            stub_response(
                "HTTP/1.1 500 Internal Server Error",
                &[],
                b"<html>error</html>",
            ),
            true,
        )
        .await;
        assert!(
            request.is_none() && report.report_again.is_none(),
            "stophammer ADR 0121 fix: only a 2xx body that does not parse posts a report"
        );
    }

    // ---- stub-server tests for the ADR 0067 gone report ----

    /// `stophammer` ADR 0067 §1: a `404` from the requested URL, with no
    /// redirect before it, and `report_gone` true, posts one gone report to
    /// the node. The report names the requested URL twice, carries the
    /// status, and has no parsed body.
    #[tokio::test]
    async fn a_404_with_report_gone_posts_one_gone_report_to_the_node() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 404 Not Found", &[], b"Not found")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_gone_observed"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        let node_request = node_handle.await.expect("node stub task");

        assert_eq!(
            node_request.method, "POST",
            "a gone report must be a POST to the node"
        );
        let payload: serde_json::Value =
            serde_json::from_slice(&node_request.body).expect("gone report payload must be JSON");
        assert_eq!(payload["canonical_url"], feed_url);
        assert_eq!(payload["source_url"], feed_url);
        assert_eq!(payload["http_status"], 404);
        assert_eq!(payload["feed_data"], serde_json::Value::Null);
        assert_eq!(payload["content_hash"], "");
        assert_eq!(payload["force_reingest"], false);
        assert_eq!(payload["redirects"], serde_json::json!([]));

        assert!(
            matches!(&report.outcome, CrawlOutcome::FetchError { .. }),
            "a gone answer must still be reported as a fetch error, got {:?}",
            report.outcome
        );
        assert_eq!(report.fetch_http_status, Some(404));
    }

    /// `stophammer` ADR 0067 §1: a `410` counts as a gone answer too, the
    /// same as a `404`.
    #[tokio::test]
    async fn a_410_with_report_gone_posts_one_gone_report_to_the_node() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 410 Gone", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_gone_observed"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        let node_request = node_handle.await.expect("node stub task");

        let payload: serde_json::Value =
            serde_json::from_slice(&node_request.body).expect("gone report payload must be JSON");
        assert_eq!(payload["canonical_url"], feed_url);
        assert_eq!(payload["source_url"], feed_url);
        assert_eq!(payload["http_status"], 410);
        assert_eq!(payload["feed_data"], serde_json::Value::Null);

        assert!(
            matches!(&report.outcome, CrawlOutcome::FetchError { .. }),
            "a gone answer must still be reported as a fetch error, got {:?}",
            report.outcome
        );
        assert_eq!(report.fetch_http_status, Some(410));
    }

    /// `stophammer` ADR 0067 §1: a `404` that came after a redirect is not a
    /// gone answer. The node stub never receives a connection.
    #[tokio::test]
    async fn a_404_after_a_redirect_makes_no_gone_report() {
        let (addr_b, handle_b) =
            spawn_stub(stub_response("HTTP/1.1 404 Not Found", &[], b"")).await;
        let url_b = format!("http://{addr_b}/feed.xml");

        let (addr_a, handle_a) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", &url_b)],
            b"",
        ))
        .await;
        let url_a = format!("http://{addr_a}/feed.xml");

        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false}"#,
        ))
        .await;

        let client = no_redirect_client();
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;

        let report = crawl_feed_report(&client, &url_a, &config, None).await;

        handle_a.await.expect("stub a task");
        handle_b.await.expect("stub b task");

        assert!(
            tokio::time::timeout(Duration::from_millis(200), node_handle)
                .await
                .is_err(),
            "a 404 that came after a redirect must post no gone report"
        );
        assert_eq!(report.fetch_http_status, Some(404));
        assert!(matches!(&report.outcome, CrawlOutcome::FetchError { .. }));
    }

    /// `stophammer` ADR 0067 §1: only `404` and `410` are gone answers. A
    /// `500` posts no report, even with `report_gone` true.
    #[tokio::test]
    async fn a_500_with_report_gone_makes_no_gone_report() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 500 Internal Server Error",
            &[],
            b"",
        ))
        .await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let mut config = test_config(format!("http://{node_addr}/ingest/feed"));
        config.report_gone = true;

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");

        assert!(
            tokio::time::timeout(Duration::from_millis(200), node_handle)
                .await
                .is_err(),
            "a 500 must post no gone report"
        );
        assert_eq!(report.fetch_http_status, Some(500));
        assert!(matches!(&report.outcome, CrawlOutcome::FetchError { .. }));
    }

    /// `stophammer` ADR 0067 §1: with `report_gone` false, a `404` posts no
    /// report. This is the default, so `import` and `ndjson` send none.
    #[tokio::test]
    async fn a_404_with_report_gone_false_makes_no_gone_report() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 404 Not Found", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let (node_addr, node_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        // `test_config` leaves `report_gone` at its default, `false`.
        let config = test_config(format!("http://{node_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");

        assert!(
            tokio::time::timeout(Duration::from_millis(200), node_handle)
                .await
                .is_err(),
            "report_gone=false must post no gone report"
        );
        assert_eq!(report.fetch_http_status, Some(404));
        assert!(matches!(&report.outcome, CrawlOutcome::FetchError { .. }));
    }

    /// `stophammer` ADR 0054 §1: the loop rejects a private target before
    /// it sends the request. The stub answers `301` to itself. A guard
    /// that ran only after a response would still see a hit. This test
    /// proves the guard runs first. The stub never receives a connection.
    #[tokio::test]
    async fn a_private_target_fails_before_any_request_reaches_it() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", "/")],
            b"",
        ))
        .await;
        let feed_url = format!("http://{feed_addr}/");

        let client = reqwest::Client::new();
        let mut config = test_config(String::new());
        config.allow_private_targets = false;

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        assert!(
            tokio::time::timeout(Duration::from_millis(200), feed_handle)
                .await
                .is_err(),
            "the guard must reject the target before any connection reaches the stub"
        );
        assert!(
            matches!(
                &report.outcome,
                CrawlOutcome::FetchError {
                    reason,
                    retryable: false,
                    ..
                } if reason.starts_with("fetch_target_not_public")
            ),
            "a private target must be a non-retryable fetch_target_not_public error, got {:?}",
            report.outcome
        );
    }

    /// `stophammer` ADR 0054 §1 and §5: the fetch applies the rule to each
    /// redirect hop. The first URL is a public literal address, so it passes
    /// the guard. The request builder sends it to a stub that redirects to
    /// `127.0.0.1`. The guard must reject that hop before a second request.
    #[tokio::test]
    async fn a_public_url_that_redirects_to_loopback_is_rejected_at_the_hop() {
        let (stub_addr, stub_handle) = spawn_stub(stub_response(
            "HTTP/1.1 301 Moved Permanently",
            &[("location", "http://127.0.0.1:9/feed.xml")],
            b"",
        ))
        .await;
        let stub_url = format!("http://{stub_addr}/");
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("build client");

        let result = fetch_following_redirects("http://93.184.216.34/feed.xml", false, |_url| {
            client.get(&stub_url)
        })
        .await;

        stub_handle
            .await
            .expect("the stub received the first request");
        let err = result.expect_err("a hop to 127.0.0.1 must be rejected");
        assert!(
            !err.retryable,
            "ADR 0054 §1: a rejected hop is a final fetch error, got {:?}",
            err.reason
        );
    }

    // ---- body limit (`stophammer` ADR 0054 §2) ----

    /// A raw HTTP/1.1 response with no `Content-Length` header. The
    /// connection close is what tells the client the body has ended.
    fn stub_response_no_content_length(status_line: &str, body: &[u8]) -> Vec<u8> {
        let head = format!("{status_line}\r\nconnection: close\r\n\r\n");
        let mut out = head.into_bytes();
        out.extend_from_slice(body);
        out
    }

    /// A raw HTTP/1.1 response whose `Content-Length` header names
    /// `declared_len`, whatever the length of `body` really is. A test that
    /// proves the crawler stops at the header, before it reads the real
    /// body, needs this mismatch.
    fn stub_response_declared_length(
        status_line: &str,
        declared_len: usize,
        body: &[u8],
    ) -> Vec<u8> {
        use std::fmt::Write as _;

        let mut head = format!("{status_line}\r\n");
        let _ = writeln!(head, "content-length: {declared_len}\r");
        head.push_str("connection: close\r\n\r\n");
        let mut out = head.into_bytes();
        out.extend_from_slice(body);
        out
    }

    /// Proves `stophammer` ADR 0054 §2: a body of `MAX_FEED_BODY_BYTES` and
    /// one more byte, with no `Content-Length` header, is `body_too_large`,
    /// and the crawler writes no cache row for it.
    #[tokio::test]
    async fn a_body_over_the_limit_with_no_content_length_is_body_too_large() {
        let body = vec![b'a'; MAX_FEED_BODY_BYTES + 1];
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response_no_content_length("HTTP/1.1 200 OK", &body)).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        feed_handle.await.expect("feed stub task");

        assert!(
            matches!(
                &report.outcome,
                CrawlOutcome::FetchError {
                    reason,
                    retryable: false,
                    ..
                } if reason == "body_too_large"
            ),
            "a body over the limit with no Content-Length must be a non-retryable \
             body_too_large error, got {:?}",
            report.outcome
        );
        assert_eq!(
            cache.lock().expect("cache lock").get(&feed_url),
            None,
            "an oversized body must write no cache row"
        );
    }

    /// Proves `stophammer` ADR 0054 §2: a `Content-Length` over the limit
    /// fails before the first chunk. The stub declares 17 MiB and sends a
    /// few bytes, well short of that; the crawl still finishes at once,
    /// which it could not do if it were waiting to read a declared 17 MiB.
    #[tokio::test]
    async fn a_content_length_over_the_limit_fails_before_the_first_chunk() {
        let declared_len = 17 * 1024 * 1024;
        let (feed_addr, feed_handle) = spawn_stub(stub_response_declared_length(
            "HTTP/1.1 200 OK",
            declared_len,
            b"short",
        ))
        .await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = tokio::time::timeout(
            Duration::from_secs(5),
            crawl_feed_report(&client, &feed_url, &config, Some(&cache)),
        )
        .await
        .expect(
            "a Content-Length check must reject the body at once, not wait for the \
             declared length to arrive",
        );
        feed_handle.await.expect("feed stub task");

        assert!(
            matches!(
                &report.outcome,
                CrawlOutcome::FetchError {
                    reason,
                    retryable: false,
                    ..
                } if reason == "body_too_large"
            ),
            "a Content-Length over the limit must be a non-retryable body_too_large \
             error, got {:?}",
            report.outcome
        );
        assert_eq!(
            cache.lock().expect("cache lock").get(&feed_url),
            None,
            "an oversized body must write no cache row"
        );
    }

    /// Proves `stophammer` ADR 0054 §2: a body under the limit is accepted
    /// exactly as it was before the limit existed.
    #[tokio::test]
    async fn a_body_of_1_mib_is_accepted_as_before() {
        let padding = "a".repeat(1024 * 1024 - 300);
        let body = format!(
            "<rss xmlns:podcast=\"https://podcastindex.org/namespace/1.0\"><channel><title>Feed</title><podcast:guid>fresh-feed-guid</podcast:guid><description>{padding}</description></channel></rss>"
        );
        let body = body.into_bytes();
        assert!(
            body.len() <= 1024 * 1024,
            "the test body must stay at or under 1 MiB"
        );

        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], &body)).await;
        let (ingest_addr, ingest_handle) = spawn_accepting_ingest_stub().await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;
        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Accepted {
                warnings: Vec::new()
            },
            "a 1 MiB body must still be accepted, as it was before ADR 0054 §2"
        );
        let expected_hash = hex::encode(sha2::Sha256::digest(&body));
        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 1 MiB body must still write a cache row");
        assert_eq!(cached.content_sha256, expected_hash);
    }

    /// Proves ADR 0057 task 003: a feed with a `podcast:block` tag in the
    /// channel sends the tag in the ingest payload. The payload carries a
    /// `blocks` key with an array of block tags.
    #[tokio::test]
    async fn stub_200_with_podcast_block_sends_blocks_in_payload() {
        let body = br#"<?xml version="1.0"?>
<rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>Feed</title>
    <podcast:guid>test-feed-guid</podcast:guid>
    <podcast:block id="musicindex">yes</podcast:block>
  </channel>
</rss>"#;
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let _report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        let ingest_request = ingest_handle.await.expect("ingest stub task");

        let payload_str =
            String::from_utf8(ingest_request.body).expect("parse ingest body as utf8");
        let payload: serde_json::Value =
            serde_json::from_str(&payload_str).expect("parse ingest body as json");

        assert!(
            payload.get("feed_data").is_some(),
            "payload must have feed_data"
        );
        let feed_data = &payload["feed_data"];
        assert!(
            feed_data.get("blocks").is_some(),
            "feed_data must have blocks key"
        );
        let blocks = feed_data["blocks"]
            .as_array()
            .expect("blocks must be an array");
        assert_eq!(blocks.len(), 1, "feed must have one block tag");
        assert_eq!(blocks[0]["id"], "musicindex", "block id must be musicindex");
        assert_eq!(blocks[0]["value"], "yes", "block value must be yes");
    }

    /// Proves `stophammer` ADR 0057 task 003: a `source_blocked` rejection
    /// from the node is kept as the cached node answer, because the reason is
    /// not in `UNCACHED_NODE_REASONS`. A later `304` skips the ingest. When
    /// the publisher removes the tag, the body changes, the fetch gives `200`,
    /// and the crawler submits the new body.
    #[tokio::test]
    async fn stub_200_with_source_blocked_keeps_node_answer_in_cache() {
        let body = FRESH_BODY.as_bytes();
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_blocked"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "source_blocked".to_string(),
                warnings: Vec::new(),
            },
            "the run summary must report the rejection and its reason"
        );

        let cached = cache
            .lock()
            .expect("cache lock")
            .get(&feed_url)
            .expect("a 200 fetch must still write a cache row");
        assert_eq!(
            cached.node_answer.as_deref(),
            Some("rejected"),
            "a rejection must cache the label 'rejected'"
        );
        assert_eq!(
            cached.node_reason.as_deref(),
            Some("source_blocked"),
            "ADR 0057 task 003: source_blocked must be cached as the node reason"
        );
    }

    /// Proves ADR 0057 task 003: a feed with a `source_blocked` rejection from
    /// the node gives no follow URLs. The `report_follow_urls` function returns
    /// an empty list for any rejection, including `source_blocked`.
    #[tokio::test]
    async fn source_blocked_feed_gives_no_follow_urls() {
        let body = br#"<?xml version="1.0"?>
<rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>Feed</title>
    <podcast:guid>test-feed-guid</podcast:guid>
    <podcast:value type="lightning">
      <valueRecipient split="100" />
    </podcast:value>
  </channel>
</rss>"#;
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":false,"reason":"source_blocked"}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;

        feed_handle.await.expect("feed stub task");
        ingest_handle.await.expect("ingest stub task");

        assert_eq!(
            report.outcome,
            CrawlOutcome::Rejected {
                reason: "source_blocked".to_string(),
                warnings: Vec::new(),
            }
        );

        let follow_urls =
            crate::modes::batch::report_follow_urls(&report, crate::follow::FollowLevel::Input);
        assert!(
            follow_urls.is_empty(),
            "ADR 0057 task 003: a rejected feed must give no follow URLs"
        );
    }

    /// Proves ADR 0072 §1 and §2: a feed request from the production client
    /// advertises compression and feed content types.
    #[tokio::test]
    async fn claim_feed_request_advertises_compression_and_feed_types() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/rss+xml")],
            KEPT_BODY.as_bytes(),
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;
        let client = crate::modes::batch::build_feed_fetch_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let _report = crawl_feed_report(&client, &feed_url, &config, None).await;
        let request = feed_handle.await.expect("feed stub task");
        ingest_handle.abort();

        let encoding = request.header("accept-encoding").unwrap_or("");
        assert!(
            encoding.contains("gzip"),
            "accept-encoding sent: {encoding:?}"
        );
        let accept = request.header("accept").unwrap_or("");
        assert!(
            accept.contains("application/rss+xml"),
            "accept sent: {accept:?}"
        );
    }

    /// Proves ADR 0072 §1 and §4: a feed body that a host sends with
    /// `content-encoding: gzip` is decoded, parsed and accepted.
    #[tokio::test]
    async fn claim_gzip_encoded_feed_is_decoded_and_accepted() {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write as _;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(KEPT_BODY.as_bytes())
            .expect("gzip the body");
        let gzipped = encoder.finish().expect("finish gzip");

        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[
                ("content-type", "application/rss+xml"),
                ("content-encoding", "gzip"),
            ],
            &gzipped,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;
        let client = crate::modes::batch::build_feed_fetch_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;
        let _ = feed_handle.await;
        ingest_handle.abort();

        assert_eq!(
            report.outcome,
            CrawlOutcome::Accepted {
                warnings: Vec::new()
            },
            "a gzip feed must parse like the same feed sent plain"
        );
    }

    /// Proves ADR 0072 §4: a gzip-encoded transfer and a plain transfer of
    /// the same body give the same content hash. The hash is over the
    /// decoded body, so the wire form the host chose does not change it.
    #[tokio::test]
    async fn gzip_and_plain_feed_give_same_content_hash() {
        use flate2::{Compression, write::GzEncoder};
        use std::io::Write as _;
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(KEPT_BODY.as_bytes())
            .expect("gzip the body");
        let gzipped = encoder.finish().expect("finish gzip");

        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[
                ("content-type", "application/rss+xml"),
                ("content-encoding", "gzip"),
            ],
            &gzipped,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;
        let client = crate::modes::batch::build_feed_fetch_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;
        let _ = feed_handle.await;
        ingest_handle.abort();

        assert_eq!(
            report.content_sha256.as_deref(),
            Some(kept_body_hash().as_str()),
            "a gzip transfer must hash the same as the plain body it decodes to"
        );
    }

    /// Proves ADR 0072 §1 and §2: the gossip mode's feed-fetch client also
    /// sends `FEED_ACCEPT`, since the header is set per request in
    /// `build_hop_request`, not on one client's `default_headers`.
    #[tokio::test]
    async fn gossip_feed_client_also_sends_feed_accept() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/rss+xml")],
            KEPT_BODY.as_bytes(),
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;
        let client = crate::modes::gossip::create_async_client();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let _report = crawl_feed_report(&client, &feed_url, &config, None).await;
        let request = feed_handle.await.expect("feed stub task");
        ingest_handle.abort();

        let accept = request.header("accept").unwrap_or("");
        assert!(
            accept.contains("application/rss+xml"),
            "accept sent: {accept:?}"
        );
    }

    /// Proves ADR 0072 §6 (`stophammer` repository), the first "Acceptance
    /// Criteria" row: a conditional request that gets back a `200` with the
    /// same body hash as the cached row is a wasted `200`.
    #[tokio::test]
    async fn stub_200_with_the_cached_hash_is_a_wasted_200() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v2\"")],
            KEPT_BODY.as_bytes(),
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let feed_request = feed_handle.await.expect("feed stub task");
        ingest_handle.abort();

        assert_eq!(
            feed_request.header("if-none-match"),
            Some("\"v1\""),
            "the request must carry the stored ETag, so the answer came back to a conditional request"
        );
        assert!(
            report.wasted_200,
            "a 200 whose body hashes the same as the cached row must be a wasted 200"
        );
    }

    /// Proves ADR 0072 §6, the second "Acceptance Criteria" row: a `200`
    /// with a body that hashes differently from the cached row is not a
    /// wasted `200`.
    #[tokio::test]
    async fn stub_200_with_a_different_hash_is_not_a_wasted_200() {
        let different_body = br#"<?xml version="1.0"?>
<rss xmlns:podcast="https://podcastindex.org/namespace/1.0">
  <channel>
    <title>New Feed</title>
    <podcast:guid>new-feed-guid</podcast:guid>
    <podcast:medium>music</podcast:medium>
  </channel>
</rss>"#;
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v2\"")],
            different_body,
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let _ = feed_handle.await;
        ingest_handle.abort();

        assert!(
            !report.wasted_200,
            "a 200 whose body hashes differently from the cached row must not be a wasted 200"
        );
    }

    /// Proves ADR 0072 §6, the third "Acceptance Criteria" row: a `200`
    /// with no cached row is not a wasted `200`, because the request carried
    /// no conditional header to waste.
    #[tokio::test]
    async fn stub_200_with_no_cached_row_is_not_a_wasted_200() {
        let (feed_addr, feed_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("etag", "\"v1\"")],
            KEPT_BODY.as_bytes(),
        ))
        .await;
        let (ingest_addr, ingest_handle) = spawn_stub(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
        .await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let cache = test_cache();
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let _ = feed_handle.await;
        ingest_handle.abort();

        assert!(
            !report.wasted_200,
            "a 200 with no cached row must not be a wasted 200"
        );
    }

    /// Proves ADR 0072 §6, the fourth "Acceptance Criteria" row: a `304` is
    /// not a wasted `200`, whatever the cached row holds.
    #[tokio::test]
    async fn stub_304_is_not_a_wasted_200() {
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 304 Not Modified", &[], b"")).await;
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let cache = test_cache();
        seed_cached_row(&cache, &feed_url, Some("accepted"));

        let client = reqwest::Client::new();
        let config = test_config(String::new());

        let report = crawl_feed_report(&client, &feed_url, &config, Some(&cache)).await;

        let _ = feed_handle.await;

        assert!(!report.wasted_200, "a 304 must not be a wasted 200");
    }
    /// Proves `stophammer` ADR 0074 §3a: a music body with no `podcast:guid`
    /// is a parse error with its `raw_medium`, and sends no ingest.
    #[tokio::test]
    async fn stub_200_with_no_guid_is_a_parse_error_and_sends_no_ingest() {
        let body = br#"<rss xmlns:podcast="https://podcastindex.org/namespace/1.0"><channel><title>Feed</title><podcast:medium>music</podcast:medium></channel></rss>"#;
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let (ingest_addr, ingest_count, ingest_handle) = spawn_counting_ingest_stub().await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;
        feed_handle.await.expect("feed stub task");
        ingest_handle.abort();

        let CrawlOutcome::ParseError(reason) = &report.outcome else {
            panic!("expected a parse error, got {}", report.outcome);
        };
        assert!(
            reason.starts_with("missing podcast:guid"),
            "the reason must name the missing GUID, got {reason}"
        );
        assert_eq!(
            report.raw_medium.as_deref(),
            Some("music"),
            "the report must carry the medium of the failure"
        );
        assert_eq!(report.fetch_http_status, Some(200));
        assert_eq!(
            ingest_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a body with no GUID must send no ingest"
        );
    }

    /// Proves `stophammer` ADR 0074 §3a: a body with no `<channel>` is a
    /// parse error and sends no ingest.
    #[tokio::test]
    async fn stub_200_with_no_channel_is_a_parse_error_and_sends_no_ingest() {
        let body = b"<rss version=\"2.0\"></rss>";
        let (feed_addr, feed_handle) =
            spawn_stub(stub_response("HTTP/1.1 200 OK", &[], body)).await;
        let (ingest_addr, ingest_count, ingest_handle) = spawn_counting_ingest_stub().await;

        let client = reqwest::Client::new();
        let config = test_config(format!("http://{ingest_addr}/ingest/feed"));
        let feed_url = format!("http://{feed_addr}/feed.xml");

        let report = crawl_feed_report(&client, &feed_url, &config, None).await;
        feed_handle.await.expect("feed stub task");
        ingest_handle.abort();

        assert!(
            matches!(report.outcome, CrawlOutcome::ParseError(_)),
            "expected a parse error, got {}",
            report.outcome
        );
        assert_eq!(report.raw_medium, None);
        assert_eq!(
            ingest_count.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "a body with no channel must send no ingest"
        );
    }
}
