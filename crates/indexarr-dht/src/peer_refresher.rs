use std::sync::Arc;

use sqlx::{PgPool, Row};
use tokio_util::sync::CancellationToken;

use crate::engine::DhtEngine;

/// Periodically picks stale torrents from the DB and queries the DHT for live
/// peers, writing the discovered peer count back. Refreshes hashes that have
/// empty tracker lists first (they can't be reached via announcer) and then
/// those with the oldest `announced_at`.
pub async fn run_peer_refresher(
    pool: PgPool,
    engine: Arc<DhtEngine>,
    cancel: CancellationToken,
    batch_size: usize,
    interval_secs: u64,
) {
    tracing::info!(
        batch = batch_size,
        interval = interval_secs,
        "peer refresher started"
    );

    // Give the DHT routing table time to populate before the first scan.
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let batch: Vec<String> = sqlx::query(
            "SELECT info_hash FROM torrents \
             WHERE resolved_at IS NOT NULL AND no_peers IS NOT TRUE \
             ORDER BY \
               CASE WHEN trackers IS NULL OR jsonb_typeof(trackers) != 'array' OR jsonb_array_length(trackers) = 0 THEN 0 ELSE 1 END ASC, \
               scraped_at ASC NULLS FIRST, \
               announced_at ASC NULLS FIRST \
             LIMIT $1",
        )
        .bind(batch_size as i64)
        .fetch_all(&pool)
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| r.get("info_hash"))
        .collect();

        if batch.is_empty() {
            tokio::time::sleep(std::time::Duration::from_secs(interval_secs)).await;
            continue;
        }

        tracing::debug!(count = batch.len(), "peer refresher: querying DHT");
        let discovered = engine.discover_peers(&batch).await;
        let (ordered_hashes, peer_counts) = ordered_refresh_arrays(batch, &discovered);
        let updated = peer_counts.iter().filter(|&&count| count > 0).count();

        let _ = sqlx::query(
            "UPDATE torrents AS t SET \
               scraped_at = NOW(), \
               peer_count = CASE WHEN u.peers > 0 THEN GREATEST(t.peer_count, u.peers) ELSE t.peer_count END, \
               announced_at = CASE WHEN u.peers > 0 THEN NOW() ELSE t.announced_at END \
             FROM UNNEST($1::text[], $2::int4[]) AS u(info_hash, peers) \
             WHERE t.info_hash = u.info_hash",
        )
        .bind(&ordered_hashes)
        .bind(&peer_counts)
        .execute(&pool)
        .await;

        tracing::info!(
            batch = ordered_hashes.len(),
            found = discovered.len(),
            updated,
            "peer refresher: cycle complete"
        );

        tokio::time::sleep(std::time::Duration::from_secs(interval_secs)).await;
    }

    tracing::info!("peer refresher stopped");
}

fn ordered_refresh_arrays(
    mut batch: Vec<String>,
    discovered: &dashmap::DashMap<String, Vec<std::net::SocketAddr>>,
) -> (Vec<String>, Vec<i32>) {
    batch.sort();
    batch.dedup();
    let counts = batch
        .iter()
        .map(|hash| {
            discovered
                .get(hash)
                .map(|entry| entry.value().len() as i32)
                .unwrap_or(0)
        })
        .collect();
    (batch, counts)
}

#[cfg(test)]
mod tests {
    use super::ordered_refresh_arrays;

    #[test]
    fn ordered_refresh_arrays_sorts_dedups_and_aligns_counts() {
        let discovered = dashmap::DashMap::new();
        discovered.insert(
            "bbbb".to_string(),
            vec!["198.51.100.1:6881".parse().unwrap()],
        );
        discovered.insert(
            "aaaa".to_string(),
            vec![
                "198.51.100.2:6881".parse().unwrap(),
                "198.51.100.3:6881".parse().unwrap(),
            ],
        );

        let (hashes, counts) = ordered_refresh_arrays(
            vec![
                "cccc".to_string(),
                "aaaa".to_string(),
                "bbbb".to_string(),
                "aaaa".to_string(),
            ],
            &discovered,
        );
        assert_eq!(hashes, vec!["aaaa", "bbbb", "cccc"]);
        assert_eq!(counts, vec![2, 1, 0]);
    }
}
