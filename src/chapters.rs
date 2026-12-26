//! Chapters file reads for the titles of remote splits (`stophammer`
//! ADR 0136).
//!
//! A remote value time split names a song only by its two GUIDs. The chapters
//! file of the episode frequently gives the title. [`ChaptersReader`] reads
//! those files before a submission, within the limits of ADR 0136 §2, and
//! gives the `chapter_titles` field of the ingest request.
//!
//! The parse of a file, the title rule and the plan of the requests use no
//! network and no clock.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use reqwest::header::{ACCEPT, ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED, USER_AGENT};
use stophammer_parser::types::{IngestFeedData, IngestTrackData, ValueTimeSplitForm};

use crate::crawl::{
    CrawlConfig, FeedCache, fetch_following_redirects, header_str, if_none_match_value,
    read_capped_body,
};
use crate::feed_cache::{ChaptersRow, FeedCacheDb};
use crate::modes::batch::build_feed_fetch_client;

/// The most bytes a decoded chapters file can hold (ADR 0136 §1).
const MAX_CHAPTERS_BODY_BYTES: usize = 1024 * 1024;

/// The most bytes of title text in one submission (ADR 0136 §4).
const MAX_TITLES_BYTES: usize = 1024 * 1024;

/// A title with more characters than this is no title (ADR 0136 §3).
const MAX_TITLE_CHARS: usize = 500;

/// The most distance between a chapter and a split that agree (ADR 0136 §3).
const TOLERANCE_MS: u64 = 1000;

/// A row that is younger than this needs no request (ADR 0136 §2).
const FRESH_SECS: i64 = 24 * 60 * 60;

/// The wait after a failed read (ADR 0136 §2).
const FAILURE_WAIT_SECS: i64 = 7 * 24 * 60 * 60;

/// The content types of a chapters request.
const CHAPTERS_ACCEPT: &str = "application/json+chapters, application/json;q=0.9, */*;q=0.8";

/// The limits of the reads of one submission (ADR 0136 §1 and §2).
///
/// A test gives smaller values, so that it does not wait.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChapterLimits {
    /// One limit around the redirects and the body of a file.
    pub(crate) file_timeout: Duration,
    /// The time for all files of one submission.
    pub(crate) submission_timeout: Duration,
    /// The time for all files of one submission of a forced pass.
    pub(crate) forced_submission_timeout: Duration,
    /// The wait between two files.
    pub(crate) file_pause: Duration,
    /// The most files of one submission. A forced pass has no such limit.
    pub(crate) max_files: usize,
}

impl Default for ChapterLimits {
    fn default() -> Self {
        Self {
            file_timeout: Duration::from_secs(10),
            submission_timeout: Duration::from_secs(30),
            forced_submission_timeout: Duration::from_mins(5),
            file_pause: Duration::from_millis(250),
            max_files: 20,
        }
    }
}

/// One chapter of a chapters file. The cache keeps a list of these as JSON.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct Chapter {
    start_ms: i64,
    title: String,
    /// `true` for a chapter with `"toc": false`.
    hidden: bool,
}

/// The title of one split, for the ingest request.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct SplitTitle {
    /// The index of the split in the `value_time_splits` list of the episode.
    position: usize,
    title: String,
}

/// One entry of `chapter_titles` (ADR 0136 §4).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct EpisodeTitles {
    track_guid: String,
    titles: Vec<SplitTitle>,
}

/// An item of the feed that the reader applies to (ADR 0136 §1).
struct Episode<'a> {
    track: &'a IngestTrackData,
    /// `None` when the item has no `chapters_url`.
    url: Option<&'a str>,
}

/// The URLs of one submission that need a request.
struct Plan<'a> {
    /// The URLs to read, in their sequence.
    read: Vec<&'a str>,
    /// The URLs that the limit of files leaves out.
    over_limit: Vec<&'a str>,
}

/// The counts of the reads of one submission, for the log line.
#[derive(Debug, Default)]
struct ReadCounts {
    read: usize,
    not_modified: usize,
    failed: usize,
}

impl ReadCounts {
    fn requests(&self) -> usize {
        self.read + self.not_modified + self.failed
    }
}

/// A read that gave a good answer.
enum FileAnswer {
    /// A `200` with a chapter list.
    Fresh {
        etag: Option<String>,
        last_modified: Option<String>,
        chapters_json: String,
    },
    /// A `304` to a conditional GET.
    NotModified,
}

/// A failed read. The reason holds no full URL.
struct FileFailure {
    reason: String,
    too_many_requests: bool,
}

impl FileFailure {
    fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
            too_many_requests: false,
        }
    }
}

/// Reads the chapters files of a submission (ADR 0136 §1 and §2).
///
/// A crawl mode turns the reader on with
/// [`CrawlConfig::with_chapters_reader`]. The `import` and `ndjson` modes do
/// not turn it on.
pub(crate) struct ChaptersReader {
    client: reqwest::Client,
    cache: FeedCache,
    limits: ChapterLimits,
}

impl ChaptersReader {
    /// Makes a reader that keeps its rows in `cache`.
    pub(crate) fn new(cache: FeedCache) -> Self {
        Self::with_limits(cache, ChapterLimits::default())
    }

    fn with_limits(cache: FeedCache, limits: ChapterLimits) -> Self {
        Self {
            client: build_feed_fetch_client(),
            cache,
            limits,
        }
    }

    /// Reads the chapters files that `feed_data` needs and gives the titles.
    ///
    /// `now` is the Unix time at the start of the reads. An episode that is
    /// not in the answer has no known chapters (ADR 0136 §4). A read that
    /// fails does not stop the submission.
    pub(crate) async fn read(
        &self,
        feed_data: &IngestFeedData,
        config: &CrawlConfig,
        now: i64,
    ) -> Vec<EpisodeTitles> {
        let started = Instant::now();
        let episodes = applicable_episodes(&feed_data.tracks);
        if episodes.is_empty() {
            return Vec::new();
        }
        let budget = if config.force_reingest {
            self.limits.forced_submission_timeout
        } else {
            self.limits.submission_timeout
        };
        let deadline = started + budget;
        let rows = self.rows(&episodes);
        let forced = config.force_reingest;
        let max_files = (!forced).then_some(self.limits.max_files);
        let plan = plan_requests(&episodes, &rows, now, max_files, forced);

        let mut counts = ReadCounts::default();
        let mut left_out: HashSet<&str> = plan.over_limit.into_iter().collect();
        left_out.extend(
            self.read_files(
                &plan.read,
                &rows,
                config,
                (started, deadline, now),
                &mut counts,
            )
            .await,
        );

        let after = now.saturating_add(elapsed_secs(started));
        let (entries, left_out_episodes) = self.entries(&episodes, &left_out, after);
        if counts.requests() > 0 || left_out_episodes > 0 {
            eprintln!(
                "  chapters: {}: read={} not_modified={} failed={} left_out={left_out_episodes}",
                feed_data.feed_guid, counts.read, counts.not_modified, counts.failed
            );
        }
        entries
    }

    /// Reads `urls` in their sequence, until the `deadline` of the
    /// submission. Gives the URLs that a limit left out.
    async fn read_files<'a>(
        &self,
        urls: &[&'a str],
        rows: &HashMap<&str, ChaptersRow>,
        config: &CrawlConfig,
        (started, deadline, now): (Instant, Instant, i64),
        counts: &mut ReadCounts,
    ) -> Vec<&'a str> {
        let mut blocked_hosts = HashSet::new();
        let mut left_out = Vec::new();

        for (index, &url) in urls.iter().enumerate() {
            let host = host_of(url);
            if blocked_hosts.contains(&host) {
                left_out.push(url);
                continue;
            }
            // No pause starts when it would end at or after the deadline.
            let pause = if counts.requests() > 0 {
                self.limits.file_pause
            } else {
                Duration::ZERO
            };
            if Instant::now() + pause >= deadline {
                left_out.extend_from_slice(&urls[index..]);
                break;
            }
            tokio::time::sleep(pause).await;
            let remaining = deadline.saturating_duration_since(Instant::now());
            let limit = self.limits.file_timeout.min(remaining);
            let fetch = self.fetch_file(url, rows.get(url), config);
            let answer = match tokio::time::timeout(limit, fetch).await {
                Ok(answer) => answer,
                // The limit of the submission cut the read before the file
                // had its full time. This is not a failure of the file.
                Err(_) if limit < self.limits.file_timeout => {
                    left_out.extend_from_slice(&urls[index..]);
                    break;
                }
                Err(_) => Err(FileFailure::new("time limit")),
            };
            let at = now.saturating_add(elapsed_secs(started));
            if let Err(failure) = &answer {
                eprintln!(
                    "  chapters: WARNING: read failed for host {host}: {}",
                    failure.reason
                );
                if failure.too_many_requests {
                    blocked_hosts.insert(host);
                }
            }
            self.keep(url, answer, at, counts);
        }
        left_out
    }

    /// Sends the request for one file and reads its answer.
    async fn fetch_file(
        &self,
        url: &str,
        row: Option<&ChaptersRow>,
        config: &CrawlConfig,
    ) -> Result<FileAnswer, FileFailure> {
        // A `304` is of use only when the row holds a list that decodes.
        let kept = row
            .filter(|row| config.revalidate && row.has_list && self.kept_chapters(url).is_some());
        let etag = kept.and_then(|row| row.etag.as_deref());
        let last_modified = kept.and_then(|row| row.last_modified.as_deref());
        let conditional = etag.is_some() || last_modified.is_some();

        let build_request = |hop_url: &str| {
            let mut request = self
                .client
                .get(hop_url)
                .header(USER_AGENT, &config.user_agent)
                .header(ACCEPT, CHAPTERS_ACCEPT);
            if let Some(etag) = etag {
                request = request.header(IF_NONE_MATCH, if_none_match_value(etag));
            }
            if let Some(last_modified) = last_modified {
                request = request.header(IF_MODIFIED_SINCE, last_modified);
            }
            request
        };

        let (response, _redirects) =
            fetch_following_redirects(url, config.allow_private_targets, build_request)
                .await
                .map_err(|e| FileFailure::new(without_url(&e.reason)))?;

        match response.status().as_u16() {
            200 => {}
            304 if conditional => return Ok(FileAnswer::NotModified),
            status => {
                return Err(FileFailure {
                    reason: format!("http {status}"),
                    too_many_requests: status == 429,
                });
            }
        }

        let etag = header_str(response.headers(), ETAG);
        let last_modified = header_str(response.headers(), LAST_MODIFIED);
        let body = read_capped_body(response, MAX_CHAPTERS_BODY_BYTES)
            .await
            .map_err(|e| FileFailure::new(without_url(&e.reason())))?;
        let chapters =
            parse_chapters(&body).ok_or_else(|| FileFailure::new("not a chapters file"))?;
        let chapters_json = serde_json::to_string(&chapters)
            .map_err(|e| FileFailure::new(format!("chapter list: {e}")))?;

        Ok(FileAnswer::Fresh {
            etag,
            last_modified,
            chapters_json,
        })
    }

    /// Runs `action` on the cache. A poisoned lock gives `None`, so the row
    /// counts as absent. It does not panic the crawl.
    fn with_cache<T>(&self, action: impl FnOnce(&FeedCacheDb) -> T) -> Option<T> {
        match self.cache.lock() {
            Ok(cache) => Some(action(&cache)),
            Err(e) => {
                eprintln!("  chapters: WARNING: feed cache lock poisoned; no chapters row: {e}");
                None
            }
        }
    }

    /// Reads and decodes the kept list of one URL.
    fn kept_chapters(&self, url: &str) -> Option<Vec<Chapter>> {
        let json = self.with_cache(|cache| cache.get_chapters_list(url))??;
        serde_json::from_str(&json).ok()
    }

    /// Writes the answer of one read to the cache.
    fn keep(
        &self,
        url: &str,
        answer: Result<FileAnswer, FileFailure>,
        at: i64,
        counts: &mut ReadCounts,
    ) {
        match &answer {
            Ok(FileAnswer::Fresh { .. }) => counts.read += 1,
            Ok(FileAnswer::NotModified) => counts.not_modified += 1,
            Err(_) => counts.failed += 1,
        }
        self.with_cache(|cache| match answer {
            Ok(FileAnswer::Fresh {
                etag,
                last_modified,
                chapters_json,
            }) => cache.put_chapters(
                url,
                etag.as_deref(),
                last_modified.as_deref(),
                &chapters_json,
                at,
            ),
            Ok(FileAnswer::NotModified) => cache.touch_chapters(url, at),
            Err(_) => cache.fail_chapters(url, at),
        });
    }

    /// Reads the rows of the chapters URLs of `episodes`, without the lists.
    fn rows<'a>(&self, episodes: &[Episode<'a>]) -> HashMap<&'a str, ChaptersRow> {
        self.with_cache(|cache| {
            episodes
                .iter()
                .filter_map(|episode| episode.url)
                .filter_map(|url| Some((url, cache.get_chapters(url)?)))
                .collect()
        })
        .unwrap_or_default()
    }

    /// Builds `chapter_titles` from the rows after the reads. Gives also the
    /// count of the episodes that a limit left out.
    fn entries(
        &self,
        episodes: &[Episode<'_>],
        left_out: &HashSet<&str>,
        after: i64,
    ) -> (Vec<EpisodeTitles>, usize) {
        let rows = self.rows(episodes);
        let mut entries = Vec::new();
        let mut allowance = MAX_TITLES_BYTES;
        let mut not_listed = 0;
        // One list is in memory at a time.
        for episode in episodes {
            let chapters = match episode.url {
                None => Vec::new(),
                Some(url) => {
                    // A list that is older than 24 hours can remove a title
                    // that a different crawler sent (ADR 0136 §2).
                    let list = rows
                        .get(url)
                        .filter(|row| row.has_list && is_fresh(row, after))
                        .and_then(|_| self.kept_chapters(url));
                    let Some(list) = list else {
                        not_listed += usize::from(left_out.contains(url));
                        continue;
                    };
                    list
                }
            };
            match episode_titles(episode.track, &chapters, allowance) {
                Some((entry, size)) => {
                    allowance -= size;
                    entries.push(entry);
                }
                None => not_listed += 1,
            }
        }

        (entries, not_listed)
    }
}

/// Parses a chapters file (ADR 0136 §1). Gives `None` for a body that is not
/// a JSON object with the list `chapters`.
fn parse_chapters(body: &[u8]) -> Option<Vec<Chapter>> {
    let file: serde_json::Value = serde_json::from_slice(body).ok()?;
    let entries = file.as_object()?.get("chapters")?.as_array()?;

    Some(
        entries
            .iter()
            .filter_map(|entry| {
                let start = start_secs(entry.get("startTime")?)?;
                let title = entry.get("title")?.as_str()?.trim();
                (start.is_finite() && !title.is_empty()).then(|| Chapter {
                    start_ms: to_ms(start),
                    title: title.to_string(),
                    hidden: entry.get("toc") == Some(&serde_json::Value::Bool(false)),
                })
            })
            .collect(),
    )
}

/// Reads a start time. Some files give the number as text (ADR 0136 §1).
fn start_secs(value: &serde_json::Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())
}

/// Changes a time in seconds to full milliseconds.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the cast saturates, and no real time of a podcast is near the limit of i64"
)]
fn to_ms(secs: f64) -> i64 {
    (secs * 1000.0).round() as i64
}

/// Selects the title of the split that starts at `start_secs` (ADR 0136 §3).
fn select_title(chapters: &[Chapter], start_secs: f64) -> Option<&str> {
    let start_ms = to_ms(start_secs);
    // `false` sorts before `true`, so a visible chapter comes before a
    // hidden one. `min_by_key` gives the first of two equal keys.
    let nearest = chapters
        .iter()
        .filter(|chapter| chapter.start_ms.abs_diff(start_ms) <= TOLERANCE_MS)
        .min_by_key(|chapter| (chapter.hidden, chapter.start_ms.abs_diff(start_ms)))?;

    (nearest.title.chars().count() <= MAX_TITLE_CHARS).then_some(nearest.title.as_str())
}

/// Gives the items that have a remote split, in feed order (ADR 0136 §1).
///
/// The node keeps the last item of a repeated track GUID, so only that item
/// counts. An item with a chapters file of a different type than JSON is not
/// in the list, because its chapters stay unknown.
fn applicable_episodes(tracks: &[IngestTrackData]) -> Vec<Episode<'_>> {
    let last_items: HashMap<&str, usize> = tracks
        .iter()
        .enumerate()
        .map(|(index, track)| (track.track_guid.as_str(), index))
        .collect();

    tracks
        .iter()
        .enumerate()
        .filter(|(index, track)| last_items.get(track.track_guid.as_str()) == Some(index))
        .filter(|(_, track)| {
            track
                .value_time_splits
                .iter()
                .any(|split| split.form == ValueTimeSplitForm::Remote)
        })
        .filter_map(|(_, track)| {
            let url = track.chapters_url.as_deref();
            let is_json = track
                .chapters_type
                .as_deref()
                .is_none_or(|kind| kind.to_ascii_lowercase().contains("json"));
            (url.is_none() || is_json).then_some(Episode { track, url })
        })
        .collect()
}

/// Gives the URLs that need a request, in their sequence (ADR 0136 §2).
///
/// URLs with no row come first, then the URLs of the newest episodes. Two
/// episodes with one URL give one request. `max_files` is `None` for no
/// limit.
fn plan_requests<'a>(
    episodes: &[Episode<'a>],
    rows: &HashMap<&str, ChaptersRow>,
    now: i64,
    max_files: Option<usize>,
    ignore_failures: bool,
) -> Plan<'a> {
    let mut urls: Vec<(&'a str, Option<i64>)> = Vec::new();
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for episode in episodes {
        let Some(url) = episode.url else {
            continue;
        };
        let pub_date = episode.track.pub_date;
        if let Some(&index) = seen.get(url) {
            urls[index].1 = urls[index].1.max(pub_date);
        } else {
            seen.insert(url, urls.len());
            urls.push((url, pub_date));
        }
    }

    urls.retain(|(url, _)| {
        rows.get(url).is_none_or(|row| {
            let waits = !ignore_failures
                && row
                    .failed_at
                    .is_some_and(|at| now.saturating_sub(at) < FAILURE_WAIT_SECS);
            !is_fresh(row, now) && !waits
        })
    });
    urls.sort_by_key(|&(url, pub_date)| (rows.contains_key(url), Reverse(pub_date)));

    let mut read: Vec<&'a str> = urls.into_iter().map(|(url, _)| url).collect();
    let over_limit = max_files
        .filter(|&max| max < read.len())
        .map_or_else(Vec::new, |max| read.split_off(max));

    Plan { read, over_limit }
}

/// Gives the entry of one episode and the bytes of its titles. A split with
/// no title is not in the entry.
///
/// Gives `None` when the titles have more than `allowance` bytes (ADR 0136
/// §4). It copies no title after that point.
fn episode_titles(
    track: &IngestTrackData,
    chapters: &[Chapter],
    allowance: usize,
) -> Option<(EpisodeTitles, usize)> {
    let mut size = 0;
    let mut titles = Vec::new();
    for (position, split) in track.value_time_splits.iter().enumerate() {
        if split.form != ValueTimeSplitForm::Remote {
            continue;
        }
        let Some(title) = select_title(chapters, split.start_time_secs) else {
            continue;
        };
        size += title.len();
        if size > allowance {
            return None;
        }
        titles.push(SplitTitle {
            position,
            title: title.to_string(),
        });
    }

    let entry = EpisodeTitles {
        track_guid: track.track_guid.clone(),
        titles,
    };
    Some((entry, size))
}

/// Gives `true` when the row has a good read of less than 24 hours before `at`.
fn is_fresh(row: &ChaptersRow, at: i64) -> bool {
    row.fetched_at
        .is_some_and(|fetched| at.saturating_sub(fetched) < FRESH_SECS)
}

/// Gives the host of a chapters URL, for the `429` rule and the log.
fn host_of(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|url| url.host_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| "(no host)".to_string())
}

/// Removes the URL that `reqwest` puts at the end of an error text.
fn without_url(reason: &str) -> String {
    reason
        .split_once(" for url (")
        .map_or(reason, |(text, _)| text)
        .to_string()
}

fn elapsed_secs(started: Instant) -> i64 {
    i64::try_from(started.elapsed().as_secs()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fmt::Write as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;
    use crate::crawl::tests::{StubRequest, read_stub_request, stub_response, test_config};
    use crate::crawl::{CrawlOutcome, ingest_cached_feed_report};
    use crate::feed_cache::FeedCacheDb;

    const NOW: i64 = 1_800_000_000;
    const HOUR: i64 = 60 * 60;
    const DAY: i64 = 24 * HOUR;
    const FEED_URL: &str = "https://example.com/feed.xml";

    // ---- stub server ----

    /// What the stub server does with one request.
    enum Answer {
        Reply(Vec<u8>),
        Delayed(Duration, Vec<u8>),
        /// Send these bytes, then keep the connection open.
        Endless(Vec<u8>),
    }

    struct Stub {
        base: String,
        requests: Arc<Mutex<Vec<StubRequest>>>,
    }

    impl Stub {
        fn url(&self, path: &str) -> String {
            format!("{}{path}", self.base)
        }

        /// The paths of the chapters requests, in the order they arrived.
        fn gets(&self) -> Vec<String> {
            self.requests
                .lock()
                .expect("requests lock")
                .iter()
                .filter(|request| request.method == "GET")
                .map(|request| request.path.clone())
                .collect()
        }

        /// One header of the request at `index`.
        fn header(&self, index: usize, name: &str) -> Option<String> {
            self.requests.lock().expect("requests lock")[index]
                .header(name)
                .map(ToOwned::to_owned)
        }

        /// The JSON bodies of the ingest requests.
        fn posts(&self) -> Vec<serde_json::Value> {
            self.requests
                .lock()
                .expect("requests lock")
                .iter()
                .filter(|request| request.method == "POST")
                .map(|request| serde_json::from_slice(&request.body).expect("JSON body"))
                .collect()
        }
    }

    async fn spawn_router(route: impl Fn(&StubRequest) -> Answer + Send + Sync + 'static) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind stub listener");
        let addr = listener.local_addr().expect("stub local addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let route = Arc::new(route);
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.expect("accept stub connection");
                let seen = Arc::clone(&seen);
                let route = Arc::clone(&route);
                tokio::spawn(async move {
                    let request = read_stub_request(&mut stream).await;
                    let answer = route(&request);
                    seen.lock().expect("requests lock").push(request);
                    match answer {
                        Answer::Reply(response) => {
                            let _ = stream.write_all(&response).await;
                        }
                        Answer::Delayed(delay, response) => {
                            tokio::time::sleep(delay).await;
                            let _ = stream.write_all(&response).await;
                        }
                        Answer::Endless(start) => {
                            let _ = stream.write_all(&start).await;
                            std::future::pending::<()>().await;
                        }
                    }
                    let _ = stream.shutdown().await;
                });
            }
        });
        Stub {
            base: format!("http://127.0.0.1:{}", addr.port()),
            requests,
        }
    }

    fn accepted() -> Answer {
        Answer::Reply(stub_response(
            "HTTP/1.1 200 OK",
            &[("content-type", "application/json")],
            br#"{"accepted":true}"#,
        ))
    }

    /// A chapters file with one chapter at each given time.
    fn chapters_body(chapters: &[(f64, &str)]) -> Vec<u8> {
        let chapters: Vec<_> = chapters
            .iter()
            .map(|(start, title)| serde_json::json!({"startTime": start, "title": title}))
            .collect();
        serde_json::to_vec(&serde_json::json!({"version": "1.2.0", "chapters": chapters}))
            .expect("serialize chapters")
    }

    fn ok_file(chapters: &[(f64, &str)]) -> Answer {
        Answer::Reply(stub_response(
            "HTTP/1.1 200 OK",
            &[],
            &chapters_body(chapters),
        ))
    }

    fn status(line: &str) -> Answer {
        Answer::Reply(stub_response(line, &[], b""))
    }

    // ---- feed builders ----

    fn remote(start: &str) -> String {
        format!(
            r#"<podcast:valueTimeSplit startTime="{start}" duration="60" remotePercentage="95">
                 <podcast:remoteItem feedGuid="11111111-1111-1111-1111-111111111111" itemGuid="song-{start}"/>
               </podcast:valueTimeSplit>"#
        )
    }

    fn local(start: &str) -> String {
        format!(
            r#"<podcast:valueTimeSplit startTime="{start}" duration="60">
                 <podcast:valueRecipient type="node" address="02aa" split="100" name="guest"/>
               </podcast:valueTimeSplit>"#
        )
    }

    /// One item. `day` is the day of the month of its `pubDate`.
    fn item(guid: &str, day: u32, chapters_url: Option<&str>, splits: &[String]) -> String {
        let chapters = chapters_url.map_or_else(String::new, |url| {
            format!(r#"<podcast:chapters url="{url}" type="application/json+chapters"/>"#)
        });
        format!(
            r#"<item><title>{guid}</title><guid>{guid}</guid>
               <pubDate>{day:02} Jan 2026 00:00:00 GMT</pubDate>
               <enclosure url="https://example.com/{guid}.mp3" type="audio/mpeg" length="1"/>
               {chapters}
               <podcast:value type="lightning" method="keysend">
                 <podcast:valueRecipient type="node" address="02bb" split="100" name="host"/>
                 {}
               </podcast:value></item>"#,
            splits.concat()
        )
    }

    fn feed_xml(items: &[String]) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
            <rss version="2.0" xmlns:podcast="https://podcastindex.org/namespace/1.0">
              <channel><title>Show</title><link>https://example.com</link>
                <description>Show</description>
                <podcast:guid>ac746d09-7c3b-5bcd-b28a-f12d6456ca8f</podcast:guid>
                <podcast:medium>podcast</podcast:medium>
                {}
              </channel></rss>"#,
            items.concat()
        )
    }

    fn feed_data(items: &[String]) -> IngestFeedData {
        stophammer_parser::profile::stophammer()
            .parse(&feed_xml(items))
            .expect("the test feed must parse")
    }

    /// Items with one remote split at 10 s each. The first one is the newest.
    fn numbered_items(urls: &[String]) -> Vec<String> {
        urls.iter()
            .enumerate()
            .map(|(index, url)| {
                let day = u32::try_from(20 - index).expect("small index");
                item(&format!("ep{index}"), day, Some(url), &[remote("10")])
            })
            .collect()
    }

    // ---- reader helpers ----

    fn temp_cache() -> (tempfile::TempDir, FeedCache) {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("feed_cache.db");
        let cache = FeedCacheDb::open(path.to_str().expect("UTF-8 path"));
        (dir, Arc::new(Mutex::new(cache)))
    }

    fn fast_limits() -> ChapterLimits {
        ChapterLimits {
            file_pause: Duration::ZERO,
            ..ChapterLimits::default()
        }
    }

    fn reader(cache: &FeedCache, limits: ChapterLimits) -> ChaptersReader {
        ChaptersReader::with_limits(Arc::clone(cache), limits)
    }

    fn row(cache: &FeedCache, url: &str) -> ChaptersRow {
        cache
            .lock()
            .expect("cache lock")
            .get_chapters(url)
            .expect("a chapters row")
    }

    fn put_row(cache: &FeedCache, url: &str, chapters: &[(f64, &str)], fetched_at: i64) {
        let list = parse_chapters(&chapters_body(chapters)).expect("chapters");
        let json = serde_json::to_string(&list).expect("chapter JSON");
        cache
            .lock()
            .expect("cache lock")
            .put_chapters(url, None, None, &json, fetched_at);
    }

    fn entry(guid: &str, titles: &[(usize, &str)]) -> EpisodeTitles {
        EpisodeTitles {
            track_guid: guid.to_string(),
            titles: titles
                .iter()
                .map(|&(position, title)| SplitTitle {
                    position,
                    title: title.to_string(),
                })
                .collect(),
        }
    }

    /// Submits a feed with the reader on, and gives the result.
    async fn submit(
        stub: &Stub,
        cache: &FeedCache,
        limits: ChapterLimits,
        xml: &str,
        change: impl FnOnce(&mut CrawlConfig),
    ) -> CrawlOutcome {
        let mut config =
            test_config(stub.url("/ingest/feed")).with_chapters_reader(reader(cache, limits));
        change(&mut config);
        ingest_cached_feed_report(FEED_URL, FEED_URL, 200, xml, None, &config, &[])
            .await
            .outcome
    }

    /// The `track_guid` values of `chapter_titles` in one ingest body.
    fn listed(body: &serde_json::Value) -> Vec<String> {
        body["chapter_titles"]
            .as_array()
            .map_or_else(Vec::new, |entries| {
                entries
                    .iter()
                    .map(|e| e["track_guid"].as_str().expect("guid").to_string())
                    .collect()
            })
    }

    // ---- test 1: parse ----

    #[test]
    fn parse_keeps_the_entries_with_a_time_and_a_title() {
        let body = br#"{"chapters":[
            {"startTime": 2.5, "title": "  A  "},
            {"startTime": 3},
            {"startTime": " 4.25 ", "title": "text time"},
            {"startTime": "0:04", "title": "clock"},
            {"startTime": "", "title": "empty"},
            {"startTime": "NaN", "title": "not a number"},
            {"startTime": "inf", "title": "infinite"},
            {"startTime": null, "title": "null"},
            {"startTime": 5, "title": "   "},
            {"startTime": 6, "title": "hidden", "toc": false},
            {"startTime": 7, "title": "shown", "toc": true}
        ]}"#;
        let chapter = |start_ms, title: &str, hidden| Chapter {
            start_ms,
            title: title.to_string(),
            hidden,
        };

        assert_eq!(
            parse_chapters(body),
            Some(vec![
                chapter(2500, "A", false),
                chapter(4250, "text time", false),
                chapter(6000, "hidden", true),
                chapter(7000, "shown", false),
            ])
        );
    }

    #[test]
    fn parse_refuses_a_body_that_is_not_a_chapters_object() {
        assert_eq!(parse_chapters(br#"{"chapters":[],}"#), None);
        assert_eq!(parse_chapters(br#"{"chapters":{}}"#), None);
        assert_eq!(parse_chapters(br"[]"), None);
        assert_eq!(parse_chapters(b"<html></html>"), None);
    }

    // ---- test 2: select ----

    fn chapter_list(chapters: &[(i64, &str, bool)]) -> Vec<Chapter> {
        chapters
            .iter()
            .map(|&(start_ms, title, hidden)| Chapter {
                start_ms,
                title: title.to_string(),
                hidden,
            })
            .collect()
    }

    #[test]
    fn select_takes_a_chapter_within_one_second() {
        let chapters = chapter_list(&[(10_000, "A", false)]);
        assert_eq!(select_title(&chapters, 10.0), Some("A"));
        assert_eq!(select_title(&chapters, 11.0), Some("A"));
        assert_eq!(select_title(&chapters, 9.0), Some("A"));
        assert_eq!(select_title(&chapters, 11.01), None);
        assert_eq!(select_title(&chapters, 8.99), None);
    }

    #[test]
    fn select_takes_the_first_of_two_equal_distances() {
        let chapters = chapter_list(&[(10_500, "later", false), (9_500, "earlier", false)]);
        assert_eq!(select_title(&chapters, 10.0), Some("later"));
    }

    #[test]
    fn select_takes_a_visible_chapter_before_a_nearer_hidden_one() {
        let chapters = chapter_list(&[(10_000, "show", true), (10_900, "song", false)]);
        assert_eq!(select_title(&chapters, 10.0), Some("song"));

        let chapters = chapter_list(&[(10_000, "show", true)]);
        assert_eq!(select_title(&chapters, 10.0), Some("show"));
    }

    // ---- test 3: plan ----

    fn rows_of(rows: &[(&'static str, i64, Option<i64>)]) -> HashMap<&'static str, ChaptersRow> {
        rows.iter()
            .map(|&(url, fetched_at, failed_at)| {
                let row = ChaptersRow {
                    etag: None,
                    last_modified: None,
                    has_list: true,
                    fetched_at: Some(fetched_at),
                    failed_at,
                };
                (url, row)
            })
            .collect()
    }

    #[test]
    fn plan_puts_new_urls_first_and_skips_fresh_and_failed_rows() {
        // The feed order of the new URLs is `a`, `b`, `c`. The publication
        // order is `c`, `a` (by the shared episode), `b`.
        let data = feed_data(&[
            item("old-row", 5, Some("https://a/old-row"), &[remote("10")]),
            item("fresh", 8, Some("https://a/fresh"), &[remote("10")]),
            item("failed", 7, Some("https://a/failed"), &[remote("10")]),
            item("a", 1, Some("https://a/a"), &[remote("10")]),
            item("b", 2, Some("https://a/b"), &[remote("10")]),
            item("c", 4, Some("https://a/c"), &[remote("10")]),
            item("shared", 3, Some("https://a/a"), &[remote("10")]),
        ]);
        let episodes = applicable_episodes(&data.tracks);
        let rows = rows_of(&[
            ("https://a/old-row", NOW - 2 * DAY, None),
            ("https://a/fresh", NOW - 23 * HOUR, None),
            ("https://a/failed", NOW - 30 * DAY, Some(NOW - 6 * DAY)),
        ]);

        let plan = plan_requests(&episodes, &rows, NOW, Some(20), false);
        assert_eq!(
            plan.read,
            [
                "https://a/c",
                "https://a/a",
                "https://a/b",
                "https://a/old-row"
            ]
        );

        let forced = plan_requests(&episodes, &rows, NOW, None, true);
        assert_eq!(
            forced.read,
            [
                "https://a/c",
                "https://a/a",
                "https://a/b",
                "https://a/failed",
                "https://a/old-row"
            ]
        );
    }

    #[test]
    fn plan_reads_at_most_20_files_and_a_forced_pass_reads_all() {
        let urls: Vec<String> = (0..25).map(|n| format!("https://a/{n}")).collect();
        let items: Vec<String> = urls
            .iter()
            .map(|url| item(url, 1, Some(url), &[remote("10")]))
            .collect();
        let data = feed_data(&items);
        let episodes = applicable_episodes(&data.tracks);
        let max_files = ChapterLimits::default().max_files;

        let plan = plan_requests(&episodes, &HashMap::new(), NOW, Some(max_files), false);
        assert_eq!((plan.read.len(), plan.over_limit.len()), (20, 5));

        let forced = plan_requests(&episodes, &HashMap::new(), NOW, None, true);
        assert_eq!((forced.read.len(), forced.over_limit.len()), (25, 0));
    }

    // ---- test 4: conditional GET ----

    #[tokio::test]
    async fn an_old_row_gets_a_conditional_get_and_a_304_keeps_the_list() {
        const MODIFIED: &str = "Mon, 05 Jan 2026 00:00:00 GMT";
        let count = AtomicUsize::new(0);
        // One `200`, then `304` for each subsequent request.
        let stub = spawn_router(move |_| {
            if count.fetch_add(1, Ordering::SeqCst) == 0 {
                Answer::Reply(stub_response(
                    "HTTP/1.1 200 OK",
                    &[("etag", "\"v1\""), ("last-modified", MODIFIED)],
                    &chapters_body(&[(10.0, "Song")]),
                ))
            } else {
                status("HTTP/1.1 304 Not Modified")
            }
        })
        .await;
        let (_dir, cache) = temp_cache();
        let url = stub.url("/c.json");
        let data = feed_data(&[item("ep", 1, Some(&url), &[remote("10")])]);
        let config = test_config(stub.url("/ingest/feed"));
        let reader = reader(&cache, fast_limits());
        let expected = [entry("ep", &[(0, "Song")])];

        assert_eq!(reader.read(&data, &config, NOW).await, expected);
        assert_eq!(reader.read(&data, &config, NOW + 25 * HOUR).await, expected);

        assert_eq!(stub.gets().len(), 2);
        assert_eq!(stub.header(0, "if-none-match"), None);
        assert_eq!(stub.header(0, "if-modified-since"), None);
        assert_eq!(stub.header(1, "if-none-match").as_deref(), Some("\"v1\""));
        assert_eq!(
            stub.header(1, "if-modified-since").as_deref(),
            Some(MODIFIED)
        );
        // Only the `304` can give this time, and it is not a failure.
        assert_eq!(row(&cache, &url).fetched_at, Some(NOW + 25 * HOUR));
        assert_eq!(row(&cache, &url).failed_at, None);
    }

    #[tokio::test]
    async fn a_304_to_a_request_with_no_validators_is_a_failure() {
        let stub = spawn_router(|_| status("HTTP/1.1 304 Not Modified")).await;
        let (_dir, cache) = temp_cache();
        let url = stub.url("/c.json");
        let data = feed_data(&[item("ep", 1, Some(&url), &[remote("10")])]);
        let config = test_config(stub.url("/ingest/feed"));

        let titles = reader(&cache, fast_limits())
            .read(&data, &config, NOW)
            .await;

        assert!(titles.is_empty());
        assert_eq!(row(&cache, &url).failed_at, Some(NOW));
    }

    // ---- test 5: failed files ----

    /// Submits a feed with one episode, and checks that the POST occurs with
    /// no entry and that the row holds the failure.
    async fn assert_a_bad_file_does_not_stop_the_post(
        file_timeout: Duration,
        answer: fn() -> Answer,
    ) {
        let stub = spawn_router(move |request| {
            if request.method == "POST" {
                accepted()
            } else {
                answer()
            }
        })
        .await;
        let (_dir, cache) = temp_cache();
        let url = stub.url("/c.json");
        let xml = feed_xml(&[item("ep", 1, Some(&url), &[remote("10")])]);
        let limits = ChapterLimits {
            file_timeout,
            ..fast_limits()
        };

        let outcome = submit(&stub, &cache, limits, &xml, |_| {}).await;

        assert!(matches!(outcome, CrawlOutcome::Accepted { .. }));
        let posts = stub.posts();
        assert_eq!(posts.len(), 1);
        assert_eq!(listed(&posts[0]), Vec::<String>::new());
        assert!(row(&cache, &url).failed_at.is_some());
    }

    #[tokio::test]
    async fn a_404_file_does_not_stop_the_post() {
        assert_a_bad_file_does_not_stop_the_post(Duration::from_secs(10), || {
            status("HTTP/1.1 404 Not Found")
        })
        .await;
    }

    /// A valid chapters file that white space makes `len` bytes long.
    fn padded_file(len: usize) -> Vec<u8> {
        let mut body = chapters_body(&[(10.0, "Song")]);
        body.resize(len, b' ');
        body
    }

    fn with_length(len: usize) -> Answer {
        Answer::Reply(stub_response("HTTP/1.1 200 OK", &[], &padded_file(len)))
    }

    fn with_no_length(len: usize) -> Answer {
        let mut response = b"HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n".to_vec();
        response.extend(padded_file(len));
        Answer::Reply(response)
    }

    #[tokio::test]
    async fn a_file_over_1_mib_does_not_stop_the_post() {
        let limit = Duration::from_secs(10);
        assert_a_bad_file_does_not_stop_the_post(limit, || {
            with_length(MAX_CHAPTERS_BODY_BYTES + 1)
        })
        .await;
        assert_a_bad_file_does_not_stop_the_post(limit, || {
            with_no_length(MAX_CHAPTERS_BODY_BYTES + 1)
        })
        .await;
    }

    #[tokio::test]
    async fn a_file_of_exactly_1_mib_is_read() {
        for answer in [with_length, with_no_length] {
            let stub = spawn_router(move |_| answer(MAX_CHAPTERS_BODY_BYTES)).await;
            let (_dir, cache) = temp_cache();
            let data = feed_data(&[item("ep", 1, Some(&stub.url("/c.json")), &[remote("10")])]);
            let config = test_config(stub.url("/ingest/feed"));

            let titles = reader(&cache, fast_limits())
                .read(&data, &config, NOW)
                .await;

            assert_eq!(titles, [entry("ep", &[(0, "Song")])]);
        }
    }

    #[tokio::test]
    async fn a_file_that_does_not_end_does_not_stop_the_post() {
        assert_a_bad_file_does_not_stop_the_post(Duration::from_millis(300), || {
            Answer::Endless(b"HTTP/1.1 200 OK\r\nconnection: close\r\n\r\n{\"chapters\":[".to_vec())
        })
        .await;
    }

    // ---- test 6: 429 ----

    #[tokio::test]
    async fn after_a_429_the_host_gets_no_more_requests() {
        let stub = spawn_router(|_| status("HTTP/1.1 429 Too Many Requests")).await;
        let (_dir, cache) = temp_cache();
        let urls = [stub.url("/1.json"), stub.url("/2.json")];
        let data = feed_data(&numbered_items(&urls));
        let config = test_config(stub.url("/ingest/feed"));

        let titles = reader(&cache, fast_limits())
            .read(&data, &config, NOW)
            .await;

        assert!(titles.is_empty());
        assert_eq!(stub.gets(), ["/1.json"]);
        assert!(
            cache
                .lock()
                .expect("cache lock")
                .get_chapters(&urls[1])
                .is_none()
        );
    }

    // ---- test 7: the age of a list ----

    #[tokio::test]
    async fn a_failure_after_an_old_good_read_gives_no_entry() {
        let stub = spawn_router(|_| status("HTTP/1.1 500 Internal Server Error")).await;
        let (_dir, cache) = temp_cache();
        let old = stub.url("/old.json");
        let young = stub.url("/young.json");
        put_row(&cache, &old, &[(10.0, "Old")], NOW - 25 * HOUR);
        put_row(&cache, &young, &[(10.0, "Young")], NOW - 23 * HOUR);
        let data = feed_data(&numbered_items(&[old.clone(), young]));
        let config = test_config(stub.url("/ingest/feed"));

        let titles = reader(&cache, fast_limits())
            .read(&data, &config, NOW)
            .await;

        assert_eq!(titles, [entry("ep1", &[(0, "Young")])]);
        assert_eq!(stub.gets(), ["/old.json"]);
        assert_eq!(row(&cache, &old).fetched_at, Some(NOW - 25 * HOUR));
        assert_eq!(row(&cache, &old).failed_at, Some(NOW));
    }

    // ---- test 8: episodes with no file ----

    #[tokio::test]
    async fn a_remote_split_with_no_chapters_url_gives_an_entry_with_no_titles() {
        let (_dir, cache) = temp_cache();
        let data = feed_data(&[
            item("no-url", 2, None, &[remote("10")]),
            item("local-only", 1, None, &[local("10")]),
        ]);
        let config = test_config("http://127.0.0.1:9/ingest/feed".to_string());

        let titles = reader(&cache, fast_limits())
            .read(&data, &config, NOW)
            .await;

        assert_eq!(titles, [entry("no-url", &[])]);
    }

    #[test]
    fn a_chapters_type_that_is_not_json_leaves_the_episode_out() {
        let mut data = feed_data(&[
            item("vtt", 1, Some("https://a/1"), &[remote("10")]),
            item("upper", 1, Some("https://a/2"), &[remote("10")]),
            item("none", 1, Some("https://a/3"), &[remote("10")]),
        ]);
        data.tracks[0].chapters_type = Some("text/vtt".to_string());
        data.tracks[1].chapters_type = Some("Application/JSON".to_string());
        data.tracks[2].chapters_type = None;

        let guids: Vec<&str> = applicable_episodes(&data.tracks)
            .iter()
            .map(|episode| episode.track.track_guid.as_str())
            .collect();

        assert_eq!(guids, ["upper", "none"]);
    }

    // ---- test 9: 413 ----

    fn too_large_with_titles(request: &StubRequest) -> Answer {
        if request.method != "POST" {
            return ok_file(&[(10.0, "Song")]);
        }
        let body: serde_json::Value = serde_json::from_slice(&request.body).expect("JSON body");
        if body.get("chapter_titles").is_some() {
            status("HTTP/1.1 413 Payload Too Large")
        } else {
            accepted()
        }
    }

    #[tokio::test]
    async fn a_413_gives_a_second_post_with_no_titles() {
        let stub = spawn_router(too_large_with_titles).await;
        let (_dir, cache) = temp_cache();
        let xml = feed_xml(&[item("ep", 1, Some(&stub.url("/c.json")), &[remote("10")])]);

        let outcome = submit(&stub, &cache, fast_limits(), &xml, |_| {}).await;

        assert!(matches!(outcome, CrawlOutcome::Accepted { .. }));
        let posts = stub.posts();
        assert_eq!(posts.len(), 2);
        assert_eq!(listed(&posts[0]), ["ep"]);
        assert!(posts[1].get("chapter_titles").is_none());
        assert_eq!(posts[0]["feed_data"], posts[1]["feed_data"]);
    }

    #[tokio::test]
    async fn a_413_with_a_cut_body_gives_a_second_post() {
        let stub = spawn_router(|request| match too_large_with_titles(request) {
            // The declared length is longer than the body that arrives.
            Answer::Reply(response) if response.starts_with(b"HTTP/1.1 413") => Answer::Reply(
                b"HTTP/1.1 413 Payload Too Large\r\ncontent-length: 1000\r\n\
                  connection: close\r\n\r\nshort"
                    .to_vec(),
            ),
            answer => answer,
        })
        .await;
        let (_dir, cache) = temp_cache();
        let xml = feed_xml(&[item("ep", 1, Some(&stub.url("/c.json")), &[remote("10")])]);

        let outcome = submit(&stub, &cache, fast_limits(), &xml, |_| {}).await;

        assert!(
            matches!(outcome, CrawlOutcome::Accepted { .. }),
            "{outcome}"
        );
        let posts = stub.posts();
        assert_eq!(posts.len(), 2);
        assert!(posts[1].get("chapter_titles").is_none());
    }

    #[tokio::test]
    async fn a_413_with_no_titles_stays_the_result() {
        let stub = spawn_router(|_| status("HTTP/1.1 413 Payload Too Large")).await;
        let (_dir, cache) = temp_cache();
        let xml = feed_xml(&[item("ep", 1, None, &[local("10")])]);

        let outcome = submit(&stub, &cache, fast_limits(), &xml, |_| {}).await;

        assert!(
            outcome
                .reason()
                .is_some_and(|reason| reason.starts_with("ingest http 413"))
        );
        assert_eq!(stub.posts().len(), 1);
    }

    // ---- test 10: import and ndjson ----

    /// The behavior tests of `import` and `ndjson` are in their modules.
    /// This test reads the setup of each mode.
    #[test]
    fn only_the_four_modes_turn_the_reader_on() {
        for (path, source) in [
            ("modes/import.rs", include_str!("modes/import.rs")),
            ("modes/ndjson.rs", include_str!("modes/ndjson.rs")),
        ] {
            assert!(
                !source.contains("with_chapters_reader"),
                "ADR 0136 §1: {path} must read no chapters file. Remove with_chapters_reader."
            );
        }
        // `feed`, `refresh` and `podcastindex` use the setup of `batch.rs`.
        for (path, source) in [
            ("modes/batch.rs", include_str!("modes/batch.rs")),
            ("modes/gossip.rs", include_str!("modes/gossip.rs")),
        ] {
            assert!(
                source.contains("with_chapters_reader"),
                "ADR 0136 §1: {path} must read the chapters files. Call with_chapters_reader."
            );
        }
    }

    // ---- test 11: private address ----

    #[tokio::test]
    async fn a_private_chapters_url_gets_no_request() {
        let stub = spawn_router(|_| accepted()).await;
        let (_dir, cache) = temp_cache();
        let literal = stub.url("/literal.json");
        let name = stub.url("/name.json").replace("127.0.0.1", "localhost");
        let xml = feed_xml(&numbered_items(&[literal.clone(), name.clone()]));

        submit(&stub, &cache, fast_limits(), &xml, |config| {
            config.allow_private_targets = false;
        })
        .await;

        assert_eq!(stub.gets(), Vec::<String>::new());
        assert_eq!(listed(&stub.posts()[0]), Vec::<String>::new());
        assert!(row(&cache, &literal).failed_at.is_some());
        assert!(row(&cache, &name).failed_at.is_some());
    }

    // ---- test 12: milliseconds ----

    #[test]
    fn a_split_at_2_2_and_a_chapter_at_1_2_agree() {
        let chapters = parse_chapters(&chapters_body(&[(1.2, "A")])).expect("chapters");
        assert_eq!(select_title(&chapters, 2.2), Some("A"));
    }

    // ---- test 13: the size limits ----

    #[test]
    fn a_title_of_501_characters_is_no_title() {
        let at_limit = "é".repeat(MAX_TITLE_CHARS);
        let over = "é".repeat(MAX_TITLE_CHARS + 1);
        let chapters = chapter_list(&[(10_000, &at_limit, false)]);
        assert_eq!(select_title(&chapters, 10.0), Some(at_limit.as_str()));

        // No other chapter takes the place of the long one.
        let chapters = chapter_list(&[(10_000, &over, false), (10_500, "B", false)]);
        assert_eq!(select_title(&chapters, 10.0), None);
    }

    #[tokio::test]
    async fn an_episode_above_1_mib_of_titles_is_left_out() {
        // 500 characters of 4 bytes each, on 300 splits: 600,000 bytes for
        // one episode.
        let title = "\u{1D11E}".repeat(MAX_TITLE_CHARS);
        let starts: Vec<u32> = (1..=300).map(|n| n * 10).collect();
        let chapters: Vec<(f64, &str)> = starts
            .iter()
            .map(|&start| (f64::from(start), title.as_str()))
            .collect();
        let file = chapters_body(&chapters);
        assert!(file.len() < MAX_CHAPTERS_BODY_BYTES);
        let stub = spawn_router(move |request| {
            if request.method == "POST" {
                accepted()
            } else {
                Answer::Reply(stub_response("HTTP/1.1 200 OK", &[], &file))
            }
        })
        .await;
        let (_dir, cache) = temp_cache();
        let url = stub.url("/c.json");
        let many: Vec<String> = starts
            .iter()
            .map(|start| remote(&start.to_string()))
            .collect();
        let xml = feed_xml(&[
            item("first", 3, Some(&url), &many),
            item("second", 2, Some(&url), &many),
            item("third", 1, Some(&url), &[remote("10")]),
        ]);

        submit(&stub, &cache, fast_limits(), &xml, |_| {}).await;

        let post = &stub.posts()[0];
        // The third episode is smaller, and it still fits.
        assert_eq!(listed(post), ["first", "third"]);
        let titles = post["chapter_titles"][0]["titles"]
            .as_array()
            .expect("titles");
        assert_eq!(titles.len(), 300);
    }

    // ---- a poisoned cache lock ----

    #[tokio::test]
    async fn a_poisoned_cache_lock_does_not_stop_the_post() {
        let stub = spawn_router(|request| {
            if request.method == "POST" {
                accepted()
            } else {
                ok_file(&[(10.0, "Song")])
            }
        })
        .await;
        let (_dir, cache) = temp_cache();
        let held = Arc::clone(&cache);
        let panicked = std::thread::spawn(move || {
            let _guard = held.lock().expect("cache lock");
            panic!("poison the cache lock for this test");
        })
        .join();
        assert!(panicked.is_err());
        let xml = feed_xml(&[item("ep", 1, Some(&stub.url("/c.json")), &[remote("10")])]);

        let outcome = submit(&stub, &cache, fast_limits(), &xml, |_| {}).await;

        assert!(matches!(outcome, CrawlOutcome::Accepted { .. }));
        assert_eq!(listed(&stub.posts()[0]), Vec::<String>::new());
    }

    // ---- test 14: the time limit of a submission ----

    async fn assert_the_submission_limit_stops_the_reads(forced: bool) {
        let stub = spawn_router(|request| match (request.method.as_str(), &*request.path) {
            ("POST", _) => accepted(),
            (_, "/1.json") => ok_file(&[(10.0, "Song")]),
            _ => Answer::Delayed(Duration::from_secs(30), Vec::new()),
        })
        .await;
        let (_dir, cache) = temp_cache();
        let urls = [
            stub.url("/1.json"),
            stub.url("/2.json"),
            stub.url("/3.json"),
        ];
        let xml = feed_xml(&numbered_items(&urls));
        let short = Duration::from_millis(500);
        let long = Duration::from_mins(1);
        let limits = ChapterLimits {
            submission_timeout: if forced { long } else { short },
            forced_submission_timeout: if forced { short } else { long },
            ..fast_limits()
        };
        let started = Instant::now();

        let outcome = submit(&stub, &cache, limits, &xml, |config| {
            config.force_reingest = forced;
        })
        .await;

        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(matches!(outcome, CrawlOutcome::Accepted { .. }));
        assert_eq!(listed(&stub.posts()[0]), ["ep0"]);
        assert_eq!(stub.gets(), ["/1.json", "/2.json"]);
        // A read that this limit cuts is not a failure of the file.
        let cache = cache.lock().expect("cache lock");
        assert!(cache.get_chapters(&urls[1]).is_none());
    }

    #[tokio::test]
    async fn the_time_limit_of_a_submission_stops_the_reads() {
        assert_the_submission_limit_stops_the_reads(false).await;
    }

    #[tokio::test]
    async fn the_time_limit_of_a_forced_pass_stops_the_reads() {
        assert_the_submission_limit_stops_the_reads(true).await;
    }

    #[tokio::test]
    async fn no_pause_starts_when_it_would_pass_the_deadline() {
        let stub = spawn_router(|_| ok_file(&[(10.0, "Song")])).await;
        let (_dir, cache) = temp_cache();
        let urls = [stub.url("/1.json"), stub.url("/2.json")];
        let data = feed_data(&numbered_items(&urls));
        let config = test_config(stub.url("/ingest/feed"));
        let limits = ChapterLimits {
            submission_timeout: Duration::from_secs(2),
            file_pause: Duration::from_secs(30),
            ..ChapterLimits::default()
        };
        let reader = reader(&cache, limits);
        let started = Instant::now();

        let titles = reader.read(&data, &config, NOW).await;

        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(titles, [entry("ep0", &[(0, "Song")])]);
        assert_eq!(stub.gets(), ["/1.json"]);
    }

    // ---- test 15: slow redirects ----

    #[tokio::test]
    async fn slow_redirects_stop_at_the_one_time_limit_of_the_file() {
        // Each hop answers after 200 ms. The full chain needs 1.8 s.
        let stub = spawn_router(|request| {
            let hop: u32 = request.path.trim_start_matches('/').parse().expect("hop");
            let mut head = String::new();
            let response = if hop < 8 {
                let _ = write!(head, "/{}", hop + 1);
                stub_response("HTTP/1.1 302 Found", &[("location", &head)], b"")
            } else {
                stub_response("HTTP/1.1 200 OK", &[], &chapters_body(&[(10.0, "Song")]))
            };
            Answer::Delayed(Duration::from_millis(200), response)
        })
        .await;
        let (_dir, cache) = temp_cache();
        let url = stub.url("/0");
        let data = feed_data(&[item("ep", 1, Some(&url), &[remote("10")])]);
        let config = test_config(stub.url("/ingest/feed"));
        let file_timeout = Duration::from_millis(600);
        let limits = ChapterLimits {
            file_timeout,
            ..fast_limits()
        };
        let reader = reader(&cache, limits);
        let started = Instant::now();

        let titles = reader.read(&data, &config, NOW).await;

        let elapsed = started.elapsed();
        assert!(elapsed >= file_timeout, "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(1400), "{elapsed:?}");
        assert!(titles.is_empty());
        let hops = stub.gets().len();
        assert!((2..8).contains(&hops), "{hops} requests");
        assert!(row(&cache, &url).failed_at.is_some());
    }

    // ---- test 16: repeated track GUID ----

    #[tokio::test]
    async fn a_repeated_track_guid_gives_one_entry_for_the_last_item() {
        let (_dir, cache) = temp_cache();
        let first = "https://a/first";
        let last = "https://a/last";
        put_row(&cache, first, &[(10.0, "First")], NOW);
        put_row(&cache, last, &[(20.0, "Last")], NOW);
        let data = feed_data(&[
            item("ep", 2, Some(first), &[remote("10")]),
            item("ep", 1, Some(last), &[local("5"), remote("20")]),
        ]);
        let config = test_config("http://127.0.0.1:9/ingest/feed".to_string());

        let titles = reader(&cache, fast_limits())
            .read(&data, &config, NOW)
            .await;

        // The position counts the local split also.
        assert_eq!(titles, [entry("ep", &[(1, "Last")])]);
    }
}
