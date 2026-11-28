//! The mode `podcastindex-tag`: read each page of one `PodcastIndex` tag list
//! and write its rows as NDJSON.
//!
//! The mode sends one request at a time and waits between the requests. It
//! stops at the first error, also at a `429`. It fetches no feed and sends
//! nothing to the node.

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
}

/// Read each page from `start_at=1` until a page has no rows.
///
/// A page with rows and no `nextStartAt` also ends the run. The run stops with
/// an error when `nextStartAt` does not increase, or after `max_requests`
/// requests.
///
/// # Errors
///
/// Returns the error text of the first failed request, or of a stop.
pub async fn collect_tag_list<F, Fut>(
    mut fetch_page: F,
    page_delay: Duration,
    max_requests: usize,
) -> Result<TagListResult, String>
where
    F: FnMut(i64) -> Fut,
    Fut: Future<Output = Result<TagListPage, String>>,
{
    let mut result = TagListResult {
        rows: Vec::new(),
        requests: 0,
        pages_with_rows: 0,
        api_total: None,
    };
    let mut start_at = 1_i64;
    loop {
        if result.requests == max_requests {
            return Err(format!("stopped after {max_requests} requests"));
        }
        if result.requests > 0 && !page_delay.is_zero() {
            tokio::time::sleep(page_delay).await;
        }
        let page = fetch_page(start_at)
            .await
            .map_err(|e| format!("page at start_at={start_at}: {e}"))?;
        result.requests += 1;
        if result.requests == 1 {
            result.api_total = page.total;
        }
        if page.rows.is_empty() {
            return Ok(result);
        }
        result.pages_with_rows += 1;
        result.rows.extend(page.rows);
        match page.next_start_at {
            None => return Ok(result),
            Some(next) if next <= start_at => {
                return Err(format!(
                    "nextStartAt {next} does not increase after start_at={start_at}"
                ));
            }
            Some(next) => start_at = next,
        }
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
        Duration::from_millis(options.page_delay_ms),
        options.max_requests,
    )
    .await
    .unwrap_or_else(|err| fail(&err));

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

    fn page(ids: &[i64], next: Option<i64>) -> TagListPage {
        TagListPage {
            rows: ids.iter().copied().map(row).collect(),
            next_start_at: next,
            total: Some(3),
        }
    }

    /// Give the pages in sequence, and keep each `start_at` value.
    async fn run_pages(
        pages: Vec<Result<TagListPage, String>>,
        max_requests: usize,
    ) -> (Result<TagListResult, String>, Vec<i64>) {
        let pages = RefCell::new(pages.into_iter());
        let seen = RefCell::new(Vec::new());
        let result = collect_tag_list(
            |start_at| {
                seen.borrow_mut().push(start_at);
                let next = pages.borrow_mut().next().expect("a page for each request");
                async move { next }
            },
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
                Ok(page(&[1, 2], Some(3))),
                Ok(page(&[3], Some(4))),
                Ok(page(&[], None)),
            ],
            10,
        )
        .await;
        let result = result.expect("the run ends");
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

    #[tokio::test]
    async fn a_page_with_no_next_start_ends_the_run() {
        let (result, seen) = run_pages(vec![Ok(page(&[1], None))], 10).await;
        assert_eq!(seen, vec![1]);
        assert_eq!(result.expect("the run ends").rows.len(), 1);
    }

    #[tokio::test]
    async fn a_next_start_that_does_not_increase_stops_the_run() {
        let (result, _) =
            run_pages(vec![Ok(page(&[5], Some(7))), Ok(page(&[7], Some(7)))], 10).await;
        let error = result.expect_err("no progress");
        assert!(error.contains("does not increase"), "got: {error}");
    }

    #[tokio::test]
    async fn the_first_error_stops_the_run_with_its_start() {
        let (result, seen) = run_pages(
            vec![
                Ok(page(&[1], Some(2))),
                Err("tag list status 429: slow down".to_string()),
            ],
            10,
        )
        .await;
        let error = result.expect_err("a 429 stops the run");
        assert!(error.contains("start_at=2"), "got: {error}");
        assert!(error.contains("429"), "got: {error}");
        assert_eq!(seen, vec![1, 2], "no request after the error");
    }

    #[tokio::test]
    async fn the_request_limit_stops_the_run() {
        let (result, _) =
            run_pages(vec![Ok(page(&[1], Some(2))), Ok(page(&[2], Some(3)))], 2).await;
        let error = result.expect_err("the limit stops the run");
        assert!(error.contains("after 2 requests"), "got: {error}");
    }
}
