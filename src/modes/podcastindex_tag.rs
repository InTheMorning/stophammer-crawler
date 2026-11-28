//! The mode `podcastindex-tag`: read each page of one `PodcastIndex` tag list
//! and write its rows as NDJSON.
//!
//! The mode sends one request at a time and waits between the requests. It
//! stops at the first error, also at a `429`, and it writes the rows that it
//! has. It fetches no feed and sends nothing to the node.

use std::collections::HashSet;
use std::future::Future;
use std::io::Write;
use std::time::Duration;

use serde_json::json;

use crate::crawl::DEFAULT_USER_AGENT;
use crate::podcastindex_api::{Credentials, TagListPage, TagListRow, fetch_tag_page};

/// The options of one run.
pub struct TagOptions {
    /// The base URL of the `PodcastIndex` API.
    pub api_base: String,
    /// The tag parameter name, for example `podcast-valueTimeSplit`.
    pub tag: String,
    /// The `max` value of each request, from 1 to 5000.
    pub max: u32,
    /// The `start_at` value of the first request.
    pub start_at: i64,
    /// The NDJSON output file.
    pub output: String,
    /// The wait between two requests, in milliseconds.
    pub page_delay_ms: u64,
    /// The largest number of requests in one run.
    pub max_requests: usize,
}

/// The result of one run.
#[derive(Debug, PartialEq, Eq)]
pub struct TagListResult {
    /// The rows of all pages, in the sequence of the pages.
    pub rows: Vec<TagListRow>,
    /// The number of requests that the run sent.
    pub requests: usize,
    /// The number of pages that had one row or more.
    pub pages_with_rows: usize,
    /// The `total` value of the first page, when the API gave one.
    pub api_total: Option<i64>,
    /// The error that stopped the run. `None` when a page with no rows ended
    /// the run. The rows before the error stay in `rows`.
    pub stop_error: Option<String>,
}

/// Give the `start_at` value of the next request after a page with rows.
///
/// The value is `nextStartAt` when it is larger than `start_at`. Otherwise
/// it is the largest feed ID of the page plus 1, because `PodcastIndex` can
/// give a `nextStartAt` that does not increase. `None` when neither value is
/// larger than `start_at`.
fn next_start(start_at: i64, next_start_at: Option<i64>, rows: &[TagListRow]) -> Option<i64> {
    if let Some(next) = next_start_at.filter(|next| *next > start_at) {
        return Some(next);
    }
    rows.iter()
        .map(|row| row.id.saturating_add(1))
        .max()
        .filter(|next| *next > start_at)
}

/// Read each page from `first_start_at` until a page has no rows.
///
/// The run stops with an error after the first failed request, when no next
/// `start_at` is larger than the last one, or after `max_requests` requests.
/// The result keeps the rows of each page before the error.
pub async fn collect_tag_list<F, Fut>(
    mut fetch_page: F,
    first_start_at: i64,
    page_delay: Duration,
    max_requests: usize,
) -> TagListResult
where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = Result<TagListPage, String>>,
{
    let mut result = TagListResult {
        rows: Vec::new(),
        requests: 0,
        pages_with_rows: 0,
        api_total: None,
        stop_error: None,
    };
    let mut start_at = first_start_at;
    loop {
        if result.requests == max_requests {
            result.stop_error = Some(format!("stopped after {max_requests} requests"));
            return result;
        }
        if result.requests > 0 && !page_delay.is_zero() {
            tokio::time::sleep(page_delay).await;
        }
        let page = fetch_page(start_at).await;
        result.requests += 1;
        let page = match page {
            Ok(page) => page,
            Err(e) => {
                result.stop_error = Some(format!("page at start_at={start_at}: {e}"));
                return result;
            }
        };
        if result.requests == 1 {
            result.api_total = page.total;
        }
        if page.rows.is_empty() {
            return result;
        }
        result.pages_with_rows += 1;
        let next = next_start(start_at, page.next_start_at, &page.rows);
        let api_next = page
            .next_start_at
            .map_or_else(|| "none".to_string(), |n| n.to_string());
        result.rows.extend(page.rows);
        let Some(next) = next else {
            result.stop_error = Some(format!(
                "no next start_at is larger than {start_at} (nextStartAt {api_next})"
            ));
            return result;
        };
        if page.next_start_at != Some(next) {
            eprintln!(
                "podcastindex-tag: nextStartAt {api_next} after start_at={start_at}; \
                 the next request uses start_at={next}, the largest feed ID plus 1"
            );
        }
        start_at = next;
    }
}

fn fail(err: &str) -> ! {
    eprintln!("podcastindex-tag: {err}");
    std::process::exit(1);
}

/// Run the mode `podcastindex-tag`.
pub async fn run(options: TagOptions) {
    let credentials = Credentials::from_env().unwrap_or_else(|err| fail(&err));
    let client = reqwest::Client::builder()
        .user_agent(DEFAULT_USER_AGENT)
        .timeout(Duration::from_secs(120))
        .build()
        .expect("failed to build podcastindex HTTP client");

    let fetch_page = |start_at: i64| {
        let client = &client;
        let credentials = &credentials;
        let options = &options;
        async move {
            eprintln!("podcastindex-tag: request start_at={start_at}");
            fetch_tag_page(
                client,
                &options.api_base,
                credentials,
                DEFAULT_USER_AGENT,
                &options.tag,
                start_at,
                options.max,
            )
            .await
        }
    };
    let result = collect_tag_list(
        fetch_page,
        options.start_at,
        Duration::from_millis(options.page_delay_ms),
        options.max_requests,
    )
    .await;

    // Write the rows also when an error stopped the run.
    let mut file = std::io::BufWriter::new(
        std::fs::File::create(&options.output)
            .unwrap_or_else(|e| fail(&format!("cannot create {}: {e}", options.output))),
    );
    for row in &result.rows {
        let line = json!({
            "id": row.id,
            "title": row.title,
            "url": row.url,
            "podcastGuid": row.podcast_guid,
        });
        writeln!(file, "{line}").unwrap_or_else(|e| fail(&format!("write failed: {e}")));
    }
    file.flush()
        .unwrap_or_else(|e| fail(&format!("write failed: {e}")));

    let unique: HashSet<i64> = result.rows.iter().map(|row| row.id).collect();
    println!("tag: {}", options.tag);
    println!("requests: {}", result.requests);
    println!("pages with feeds: {}", result.pages_with_rows);
    println!("feeds: {}", result.rows.len());
    println!("distinct feed ids: {}", unique.len());
    match result.api_total {
        Some(total) => println!("api total: {total}"),
        None => println!("api total: not given"),
    }
    println!("output: {}", options.output);
    if let Some(err) = &result.stop_error {
        println!("complete: no");
        fail(err);
    }
    println!("complete: yes");
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    fn row(id: i64) -> TagListRow {
        TagListRow {
            id,
            title: None,
            url: format!("https://example.com/{id}"),
            podcast_guid: None,
        }
    }

    fn page(ids: &[i64], next: Option<i64>, total: Option<i64>) -> TagListPage {
        TagListPage {
            rows: ids.iter().copied().map(row).collect(),
            next_start_at: next,
            total,
        }
    }

    /// Give the pages in sequence, and keep each `start_at` value.
    async fn run_pages(
        pages: Vec<Result<TagListPage, String>>,
        max_requests: usize,
    ) -> (TagListResult, Vec<i64>) {
        let pages = RefCell::new(pages.into_iter());
        let seen = RefCell::new(Vec::new());
        let result = collect_tag_list(
            |start_at| {
                seen.borrow_mut().push(start_at);
                let next = pages.borrow_mut().next().expect("a page for each request");
                async move { next }
            },
            1,
            Duration::ZERO,
            max_requests,
        )
        .await;
        (result, seen.into_inner())
    }

    #[tokio::test]
    async fn reads_until_a_page_has_no_rows() {
        let (result, seen) = run_pages(
            vec![
                Ok(page(&[1, 2], Some(3), Some(3))),
                Ok(page(&[3], Some(4), Some(3))),
                Ok(page(&[], None, Some(3))),
            ],
            10,
        )
        .await;
        assert_eq!(result.stop_error, None);
        assert_eq!(
            seen,
            vec![1, 3, 4],
            "each start_at is the prior nextStartAt"
        );
        assert_eq!(result.requests, 3);
        assert_eq!(result.pages_with_rows, 2);
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.api_total, Some(3));
    }

    /// `PodcastIndex` gave `nextStartAt=1` and `total=null` for `start_at=1`
    /// on 2026-11-28, with 612 feeds from ID 150842 to ID 8125803.
    #[tokio::test]
    async fn a_next_start_equal_to_start_at_continues_after_the_largest_id() {
        let (result, seen) = run_pages(
            vec![
                Ok(page(&[150_842, 8_125_803, 400_000], Some(1), None)),
                Ok(page(&[], Some(8_125_804), None)),
            ],
            10,
        )
        .await;
        assert_eq!(result.stop_error, None, "an empty page ends the run");
        assert_eq!(seen, vec![1, 8_125_804], "the largest feed ID plus 1");
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.api_total, None, "total=null does not stop the run");
    }

    #[tokio::test]
    async fn the_first_request_uses_the_given_start() {
        let seen = RefCell::new(Vec::new());
        let result = collect_tag_list(
            |start_at| {
                seen.borrow_mut().push(start_at);
                async { Ok(page(&[], Some(1), None)) }
            },
            8_125_804,
            Duration::ZERO,
            10,
        )
        .await;
        assert_eq!(result.stop_error, None);
        assert_eq!(result.requests, 1);
        assert!(result.rows.is_empty());
        assert_eq!(seen.into_inner(), vec![8_125_804]);
    }

    #[tokio::test]
    async fn a_missing_next_start_continues_after_the_largest_id() {
        let (result, seen) = run_pages(
            vec![Ok(page(&[4, 9], None, None)), Ok(page(&[], None, None))],
            10,
        )
        .await;
        assert_eq!(result.stop_error, None);
        assert_eq!(seen, vec![1, 10]);
    }

    #[test]
    fn next_start_is_none_when_no_value_is_larger() {
        assert_eq!(next_start(10, Some(5), &[row(3)]), None);
        assert_eq!(next_start(10, None, &[]), None);
        assert_eq!(next_start(10, Some(12), &[row(30)]), Some(12));
    }

    #[tokio::test]
    async fn the_first_error_stops_the_run_and_keeps_the_rows() {
        let (result, seen) = run_pages(
            vec![
                Ok(page(&[1], Some(2), None)),
                Err("tag list status 429: slow down".to_string()),
            ],
            10,
        )
        .await;
        let error = result.stop_error.expect("a 429 stops the run");
        assert!(error.contains("start_at=2"), "got: {error}");
        assert!(error.contains("429"), "got: {error}");
        assert_eq!(seen, vec![1, 2], "no request after the error");
        assert_eq!(result.requests, 2, "the failed request counts");
        assert_eq!(result.rows.len(), 1, "the rows before the error stay");
    }

    #[tokio::test]
    async fn the_request_limit_stops_the_run_and_keeps_the_rows() {
        let (result, _) = run_pages(
            vec![Ok(page(&[1], Some(2), None)), Ok(page(&[2], Some(3), None))],
            2,
        )
        .await;
        let error = result.stop_error.expect("the limit stops the run");
        assert!(error.contains("after 2 requests"), "got: {error}");
        assert_eq!(result.rows.len(), 2);
    }
}
