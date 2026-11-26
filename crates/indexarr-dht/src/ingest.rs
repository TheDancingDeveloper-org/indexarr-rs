use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Instant;

use sqlx::{PgPool, Row};
use tokio_util::sync::CancellationToken;

use crate::{DhtSharedState, DiscoveredHash};

const BATCH_SIZE: usize = 500;
const FLUSH_INTERVAL_SECS: u64 = 5;
const STATS_INTERVAL_SECS: u64 = 60;

/// Background worker that drains the hash queue and inserts into the database.
pub async fn run_hash_ingest(pool: PgPool, shared: Arc<DhtSharedState>, cancel: CancellationToken) {
    tracing::info!("hash ingest worker started");

    let mut pending: Vec<DiscoveredHash> = Vec::with_capacity(BATCH_SIZE);
    let mut last_flush = Instant::now();
    let mut last_stats = Instant::now();
    let mut total_inserted = 0u64;
    let mut total_updated = 0u64;
    let mut consecutive_errors = 0u32;

    loop {
        if cancel.is_cancelled() {
            // Final flush
            if !pending.is_empty() {
                let (ins, upd) = flush_batch(&pool, &pending).await;
                total_inserted += ins;
                total_updated += upd;
            }
            break;
        }

        // Drain queue
        let drained = shared.drain_hashes(BATCH_SIZE);
        pending.extend(drained);

        // Flush when batch is full or interval elapsed
        let should_flush = pending.len() >= BATCH_SIZE
            || (last_flush.elapsed().as_secs() >= FLUSH_INTERVAL_SECS && !pending.is_empty());

        if should_flush {
            let (ins, upd) = flush_batch(&pool, &pending).await;
            if ins + upd > 0 {
                total_inserted += ins;
                total_updated += upd;
                consecutive_errors = 0;
            }
            pending.clear();
            last_flush = Instant::now();
        }

        // Periodic stats
        if last_stats.elapsed().as_secs() >= STATS_INTERVAL_SECS {
            tracing::info!(
                inserted = total_inserted,
                updated = total_updated,
                queue = shared.hash_queue.lock().len(),
                cache = shared.peer_cache.len(),
                "ingest stats"
            );
            last_stats = Instant::now();
        }

        // Circuit breaker on DB errors
        if consecutive_errors > 20 {
            tracing::warn!("ingest circuit breaker — sleeping 60s");
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            consecutive_errors = 0;
            continue;
        }

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    tracing::info!(total_inserted, total_updated, "hash ingest worker stopped");
}

fn coalesce_batch(hashes: &[DiscoveredHash]) -> (Vec<String>, Vec<String>, Vec<i32>) {
    let mut grouped: BTreeMap<&str, (&str, i32)> = BTreeMap::new();
    for hash in hashes {
        if hash.info_hash.len() != 40 {
            continue;
        }
        grouped
            .entry(hash.info_hash.as_str())
            .and_modify(|(src, count)| {
                if hash.source == "announce" {
                    *src = "announce";
                }
                *count = count.saturating_add(1);
            })
            .or_insert((hash.source.as_str(), 1));
    }

    let mut info_hashes = Vec::with_capacity(grouped.len());
    let mut sources = Vec::with_capacity(grouped.len());
    let mut counts = Vec::with_capacity(grouped.len());
    for (hash, (src, count)) in grouped {
        info_hashes.push(hash.to_string());
        sources.push(src.to_string());
        counts.push(count);
    }
    (info_hashes, sources, counts)
}

/// Flush a batch of discovered hashes to the database in a single round-trip.
async fn flush_batch(pool: &PgPool, hashes: &[DiscoveredHash]) -> (u64, u64) {
    let (info_hashes, sources, counts) = coalesce_batch(hashes);
    if info_hashes.is_empty() {
        return (0, 0);
    }

    let rows = match sqlx::query(
        "INSERT INTO torrents (info_hash, source, discovered_at, observations) \
         SELECT hash, src, NOW(), obs \
         FROM UNNEST($1::text[], $2::text[], $3::int4[]) AS u(hash, src, obs) \
         ON CONFLICT (info_hash) DO UPDATE SET \
           observations = torrents.observations + EXCLUDED.observations, \
           source = CASE \
             WHEN EXCLUDED.source = 'announce' THEN 'announce' \
             ELSE torrents.source \
           END, \
           no_peers = CASE \
             WHEN EXCLUDED.source = 'announce' AND torrents.resolved_at IS NULL THEN FALSE \
             ELSE torrents.no_peers \
           END, \
           resolve_attempts = CASE \
             WHEN EXCLUDED.source = 'announce' AND torrents.resolved_at IS NULL AND torrents.no_peers IS TRUE THEN 0 \
             ELSE torrents.resolve_attempts \
           END, \
           retry_after = CASE \
             WHEN EXCLUDED.source = 'announce' AND torrents.resolved_at IS NULL AND torrents.no_peers IS TRUE THEN NULL \
             ELSE torrents.retry_after \
           END \
         RETURNING (xmax = 0) AS is_new",
    )
    .bind(&info_hashes)
    .bind(&sources)
    .bind(&counts)
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            tracing::debug!(error = %e, batch = info_hashes.len(), "failed to upsert hash batch");
            return (0, 0);
        }
    };

    let mut inserted = 0u64;
    let mut updated = 0u64;
    for row in rows {
        if row.get::<bool, _>("is_new") {
            inserted += 1;
        } else {
            updated += 1;
        }
    }

    (inserted, updated)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(info_hash: &str, source: &str) -> DiscoveredHash {
        DiscoveredHash {
            info_hash: info_hash.to_string(),
            peer_ip: None,
            peer_port: None,
            source: source.to_string(),
        }
    }

    #[test]
    fn coalesce_batch_dedups_and_promotes_announce() {
        let h1 = "0123456789abcdef0123456789abcdef01234567";
        let h2 = "fedcba9876543210fedcba9876543210fedcba98";
        let batch = vec![
            mk(h1, "bep51"),
            mk("short", "bep51"),
            mk(h1, "announce"),
            mk(h2, "bep51"),
            mk(h1, "bep51"),
        ];

        let (hashes, sources, counts) = coalesce_batch(&batch);
        assert_eq!(hashes, vec![h1, h2]);
        assert_eq!(sources, vec!["announce", "bep51"]);
        assert_eq!(counts, vec![3, 1]);
    }
}
