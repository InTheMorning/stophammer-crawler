pub mod batch;
pub mod gossip;
pub mod import;
pub mod ndjson;
pub mod podcastindex;
pub mod podcastindex_tag;
pub mod refresh;

/// Return the steps of `EXPLAIN QUERY PLAN` for a query. Each parameter is
/// `NULL`, because the plan does not depend on the values.
#[cfg(test)]
fn query_plan(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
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
