use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bencode::{ByteBufOwned, from_bytes};
use indexarr_resolver_v2::{
    DEFAULT_MAX_CONCURRENT_PEERS, FetchConfig, FetchPeersError, MAX_METADATA_SIZE,
    PeerFailureSummary, fetch_from_peers,
};
use librtbit_core::hash_id::Id20;
use librtbit_core::torrent_metainfo::TorrentMetaV1Info;
use sqlx::{PgPool, Row};
use tokio_util::sync::CancellationToken;

use crate::DhtSharedState;
use crate::engine::DhtEngine;
use crate::tracker_announce::{BatchScrapeResult, SharedTrackerDiscovery};

/// Metadata resolver — fetches torrent metadata via BEP 9 and runs content pipeline.
pub struct MetadataResolver {
    pool: PgPool,
    shared: Arc<DhtSharedState>,
    engine: Arc<DhtEngine>,
    workers: usize,
    timeout_secs: u64,
    max_attempts: u32,
    save_files_threshold: u32,
    cancel: CancellationToken,
    /// Stable peer_id shared with `TrackerDiscovery` so trackers and peers see
    /// the same identity from this resolver instance.
    peer_id: Id20,
    /// Tracker-driven peer discovery (HTTP + UDP popular public trackers).
    tracker_discovery: SharedTrackerDiscovery,
}

#[derive(Debug, Clone)]
struct ResolveJob {
    info_hash: String,
    source: String,
    attempt: i32,
}

const NEW_BEP51_NUMERATOR: usize = 1;
const NEW_BEP51_DENOMINATOR: usize = 2;
const PRIORITY_UPLOAD_NUMERATOR: usize = 1;
const PRIORITY_UPLOAD_DENOMINATOR: usize = 4;
const TRACKER_DISCOVERY_TIMEOUT: Duration = Duration::from_millis(1500);
const BATCH_SCRAPE_TIMEOUT: Duration = Duration::from_millis(900);
const MAX_CLAIM_BATCH: usize = 128;
const MAX_PEERS_PER_HASH: usize = 12;
const SKIP_TRACKER_FALLBACK_DHT_PEERS: usize = 8;
const BAD_PEER_MAX_ENTRIES: usize = 16_384;
const BAD_PEER_TTL: Duration = Duration::from_secs(600);
const BAD_PEER_THRESHOLD: u8 = 3;
const OUTAGE_MIN_BATCH_SIZE: usize = 16;
const OUTAGE_TRACKER_PROBE_COUNT: usize = 8;
const OUTAGE_INITIAL_BACKOFF_SECS: u64 = 2;
const OUTAGE_BACKOFF_BASE_SECS: u64 = 10;
const OUTAGE_BACKOFF_MAX_SECS: u64 = 30;
const MAX_CONSECUTIVE_OUTAGE_RELEASES: u32 = 5;

fn claim_batch_limit(workers: usize) -> usize {
    workers.clamp(1, MAX_CLAIM_BATCH)
}

fn is_suspected_network_outage(batch_len: usize, discovered_hashes: usize) -> bool {
    batch_len >= OUTAGE_MIN_BATCH_SIZE && discovered_hashes == 0
}

/// A batch only counts as an outage when UDP trackers were actually queried and
/// none answered, DHT found nothing, and we have not already released the batch
/// stream too many times in a row. Without queried trackers (none configured,
/// HTTP-only) or after the cap, dead hashes must consume `resolve_attempts` so
/// they reach `max_attempts` instead of being retried forever.
fn should_release_as_outage(
    batch_len: usize,
    discovered_hashes: usize,
    scrape: &BatchScrapeResult,
    consecutive_outages: u32,
) -> bool {
    is_suspected_network_outage(batch_len, discovered_hashes)
        && scrape.queried_trackers > 0
        && scrape.responding_trackers == 0
        && consecutive_outages < MAX_CONSECUTIVE_OUTAGE_RELEASES
}

fn outage_backoff_secs(consecutive_outages: u32) -> u64 {
    match consecutive_outages {
        0 | 1 => OUTAGE_INITIAL_BACKOFF_SECS,
        2 => OUTAGE_BACKOFF_BASE_SECS,
        3 => OUTAGE_BACKOFF_BASE_SECS * 2,
        _ => OUTAGE_BACKOFF_MAX_SECS,
    }
}

type FetchSuccess = (
    ResolvedMeta,
    Vec<SocketAddr>,
    Vec<String>,
    PeerFailureSummary,
);

/// Bounded in-memory negative cache for `IP:port` peers that repeatedly fail
/// TCP connect or time out, pushing them behind fresh peers in Wave 1.
#[derive(Default)]
struct BadPeerCache {
    entries: dashmap::DashMap<SocketAddr, (u8, Instant)>,
}

impl BadPeerCache {
    fn record_failures(&self, addrs: &[SocketAddr]) {
        if addrs.is_empty() {
            return;
        }
        if self.entries.len() >= BAD_PEER_MAX_ENTRIES {
            self.entries
                .retain(|_, (_, ts)| ts.elapsed() < BAD_PEER_TTL);
            if self.entries.len() >= BAD_PEER_MAX_ENTRIES {
                self.entries.clear();
            }
        }
        let now = Instant::now();
        for &addr in addrs {
            self.entries
                .entry(addr)
                .and_modify(|(count, ts)| {
                    if ts.elapsed() >= BAD_PEER_TTL {
                        *count = 1;
                    } else {
                        *count = count.saturating_add(1);
                    }
                    *ts = now;
                })
                .or_insert((1, now));
        }
    }

    fn record_success(&self, addr: SocketAddr) {
        self.entries.remove(&addr);
    }

    fn prioritize_and_cap(&self, peers: &[SocketAddr]) -> Vec<SocketAddr> {
        if peers.is_empty() {
            return Vec::new();
        }
        let mut fresh = Vec::with_capacity(peers.len().min(MAX_PEERS_PER_HASH));
        let mut bad = Vec::new();
        for &addr in peers {
            let is_bad = self.entries.get(&addr).is_some_and(|e| {
                e.value().1.elapsed() < BAD_PEER_TTL && e.value().0 >= BAD_PEER_THRESHOLD
            });
            if is_bad {
                bad.push(addr);
            } else {
                fresh.push(addr);
            }
        }
        if fresh.len() >= 4 {
            fresh.truncate(MAX_PEERS_PER_HASH);
            return fresh;
        }
        let needed = 4usize.saturating_sub(fresh.len());
        fresh.extend(bad.into_iter().take(needed));
        fresh
    }
}

impl MetadataResolver {
    #[expect(
        clippy::too_many_arguments,
        reason = "constructor wires all resolver runtime dependencies"
    )]
    pub fn new(
        pool: PgPool,
        shared: Arc<DhtSharedState>,
        engine: Arc<DhtEngine>,
        workers: usize,
        timeout_secs: u64,
        save_files_threshold: u32,
        cancel: CancellationToken,
        peer_id: Id20,
        tracker_discovery: SharedTrackerDiscovery,
    ) -> Self {
        Self {
            pool,
            shared,
            engine,
            workers,
            timeout_secs,
            max_attempts: 3,
            save_files_threshold,
            cancel,
            peer_id,
            tracker_discovery,
        }
    }

    /// Cap failed resolution attempts before marking an unresolved hash as
    /// `no_peers` (dead). Passing `0` disables the cap and retries indefinitely.
    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Main resolver loop.
    pub async fn run(&self) {
        tracing::info!(workers = self.workers, "metadata resolver started");

        // Wait for DHT routing tables to populate
        loop {
            if self.cancel.is_cancelled() {
                return;
            }
            let stats = self.engine.stats();
            if stats.total_routing_nodes >= 20 {
                tracing::info!(
                    nodes = stats.total_routing_nodes,
                    "routing table ready, starting resolver"
                );
                break;
            }
            tracing::debug!(
                nodes = stats.total_routing_nodes,
                "waiting for routing table..."
            );
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }

        let initial_resolved: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM torrents WHERE resolved_at IS NOT NULL")
                .fetch_one(&self.pool)
                .await
                .unwrap_or(0);
        let resolved_total = Arc::new(AtomicU64::new(initial_resolved.max(0) as u64));
        let mut last_stats = Instant::now();
        let mut last_event_prune = Instant::now();
        let semaphore = Arc::new(tokio::sync::Semaphore::new(self.workers));
        let bad_peers = Arc::new(BadPeerCache::default());

        let (batch_tx, mut batch_rx) = tokio::sync::mpsc::channel(2);
        let producer_pool = self.pool.clone();
        let producer_engine = self.engine.clone();
        let producer_shared = self.shared.clone();
        let producer_tracker = self.tracker_discovery.clone();
        let producer_cancel = self.cancel.clone();
        let claim_limit = claim_batch_limit(self.workers);
        let producer_handle = tokio::spawn(async move {
            let mut consecutive_outages = 0u32;
            loop {
                if producer_cancel.is_cancelled() {
                    break;
                }
                let batch = claim_unresolved_batch(&producer_pool, claim_limit).await;
                if batch.is_empty() {
                    tokio::select! {
                        () = producer_cancel.cancelled() => break,
                        () = tokio::time::sleep(Duration::from_secs(10)) => continue,
                    }
                }
                let hash_strings: Vec<String> =
                    batch.iter().map(|job| job.info_hash.clone()).collect();
                let dht_hashes: Vec<String> = batch
                    .iter()
                    .filter(|job| job.attempt <= 1 || job.source != "bep51")
                    .map(|job| job.info_hash.clone())
                    .collect();
                let scrape_ids: Vec<Id20> = hash_strings
                    .iter()
                    .filter_map(|h| Id20::from_str(h).ok())
                    .collect();
                let (discovered, scrape) = tokio::select! {
                    () = producer_cancel.cancelled() => break,
                    res = async {
                        tokio::join!(
                            discover_and_merge_peers(
                                &producer_engine,
                                &producer_shared,
                                &dht_hashes,
                                &hash_strings,
                            ),
                            producer_tracker.batch_scrape(&scrape_ids, BATCH_SCRAPE_TIMEOUT),
                        )
                    } => res,
                };
                if should_release_as_outage(
                    batch.len(),
                    discovered.len(),
                    &scrape,
                    consecutive_outages,
                ) {
                    let probed_trackers = tokio::select! {
                        () = producer_cancel.cancelled() => break,
                        probed = probe_tracker_peers(
                            &producer_tracker,
                            &hash_strings,
                            &discovered,
                            OUTAGE_TRACKER_PROBE_COUNT,
                        ) => probed,
                    };
                    if is_suspected_network_outage(batch.len(), discovered.len()) {
                        consecutive_outages = consecutive_outages.saturating_add(1);
                        let backoff = outage_backoff_secs(consecutive_outages);
                        release_claimed_batch(&producer_pool, &hash_strings, backoff as i64).await;
                        tracing::warn!(
                            batch_size = batch.len(),
                            probed_trackers,
                            consecutive_outages,
                            backoff_secs = backoff,
                            "DHT and tracker probe returned zero peers for entire batch; released claims without marking no_peers (suspected network/VPN outage)"
                        );
                        tokio::select! {
                            () = producer_cancel.cancelled() => break,
                            () = tokio::time::sleep(Duration::from_secs(backoff)) => continue,
                        }
                    }
                }
                consecutive_outages = 0;
                tokio::select! {
                    () = producer_cancel.cancelled() => break,
                    sent = batch_tx.send((batch, discovered, scrape)) => {
                        if sent.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        loop {
            let (batch, discovered, scrape) = tokio::select! {
                () = self.cancel.cancelled() => break,
                next = batch_rx.recv() => match next {
                    Some(item) => item,
                    None => break,
                }
            };
            let scrape = Arc::new(scrape);

            // Resolve EVERY hash in the batch — even those with no DHT/cache
            // peers. The spawn task announces against the tracker list and
            // can rescue hashes that DHT couldn't find peers for.
            for job in batch {
                if self.cancel.is_cancelled() {
                    break;
                }
                let hash = job.info_hash.clone();
                let peers: Vec<SocketAddr> = discovered
                    .get(&hash)
                    .map(|e| e.value().clone())
                    .unwrap_or_default();
                let skip_tracker_if_no_dht = Id20::from_str(&hash).ok().is_some_and(|id| {
                    scrape.is_confirmed_zero_swarm(&id)
                        || (job.attempt >= 2
                            && job.source == "bep51"
                            && scrape.is_confirmed_zero_seeders(&id))
                });

                let permit = tokio::select! {
                    () = self.cancel.cancelled() => break,
                    res = semaphore.clone().acquire_owned() => match res {
                        Ok(p) => p,
                        Err(_) => break,
                    }
                };

                let pool = self.pool.clone();
                let timeout = self.timeout_secs;
                let max_attempts = self.max_attempts;
                let threshold = self.save_files_threshold;
                let resolved_total = resolved_total.clone();
                let cancel = self.cancel.clone();
                let peer_id = self.peer_id;
                let tracker_discovery = self.tracker_discovery.clone();
                let shared = self.shared.clone();
                let bad_peers = bad_peers.clone();

                tokio::spawn(async move {
                    let _permit = permit;
                    if cancel.is_cancelled() {
                        return;
                    }

                    let started = Instant::now();

                    match resolve_with_tracker_fallback(
                        &hash,
                        &peers,
                        timeout,
                        peer_id,
                        &tracker_discovery,
                        &bad_peers,
                        skip_tracker_if_no_dht,
                    )
                    .await
                    {
                        Ok((
                            (meta, harvested_peers, harvested_trackers, prior_failures),
                            peer_count,
                        )) => {
                            // Free peers from the winning peer's ut_pex messages —
                            // fold them into shared.peer_cache for the next batch.
                            let cached = if !harvested_peers.is_empty() {
                                shared.cache_peers(&hash, harvested_peers.iter().copied())
                            } else {
                                0
                            };
                            tracing::info!(
                                hash = %hash,
                                source = %job.source,
                                attempt = job.attempt,
                                peers = peer_count,
                                size = meta.size,
                                files = meta.files.len(),
                                pex = harvested_peers.len(),
                                pex_cached = cached,
                                lt_tex = harvested_trackers.len(),
                                "BEP 9 fetch ok"
                            );
                            if let Err(error) =
                                process_resolved(&pool, &hash, &meta, threshold).await
                            {
                                let retry_at = schedule_retry(&pool, &job).await;
                                record_attempt(
                                    &pool,
                                    &job,
                                    peer_count,
                                    false,
                                    PeerFailureSummary {
                                        total: 1,
                                        other: 1,
                                        ..Default::default()
                                    },
                                    started.elapsed(),
                                    Some(&error.to_string()),
                                )
                                .await;
                                tracing::warn!(
                                    hash = %hash,
                                    source = %job.source,
                                    attempt = job.attempt,
                                    retry_at = ?retry_at,
                                    error = %error,
                                    "failed to store metadata"
                                );
                                return;
                            }
                            resolved_total.fetch_add(1, Ordering::Relaxed);
                            record_attempt(
                                &pool,
                                &job,
                                peer_count,
                                true,
                                prior_failures,
                                started.elapsed(),
                                None,
                            )
                            .await;
                            if !harvested_trackers.is_empty() {
                                let _ = merge_trackers(&pool, &hash, &harvested_trackers)
                                    .await
                                    .map_err(|e| tracing::warn!(hash = %hash, error = %e, "failed to merge lt_tex trackers"));
                            }
                        }
                        Err((e, peer_count)) => {
                            let err_msg = e.last.to_string();
                            let (marked_dead, retry_at) = record_failed_attempt(
                                &pool,
                                &job,
                                peer_count,
                                max_attempts,
                                e.summary,
                                started.elapsed(),
                                &err_msg,
                            )
                            .await;
                            tracing::info!(
                                hash = %hash,
                                source = %job.source,
                                attempt = job.attempt,
                                peers = peer_count,
                                connect_fail = e.summary.connect,
                                no_bep10 = e.summary.no_bep10,
                                timeout_fail = e.summary.timeout,
                                other_fail = e.summary.other,
                                marked_dead,
                                retry_at = ?retry_at,
                                error = %e,
                                "BEP 9 fetch failed"
                            );
                        }
                    }
                });
            }

            // Stats
            if last_stats.elapsed().as_secs() >= 30 {
                tracing::info!(
                    total_resolved = resolved_total.load(Ordering::Relaxed),
                    "resolver stats"
                );
                last_stats = Instant::now();
            }
            if last_event_prune.elapsed().as_secs() >= 1800 {
                let _ = sqlx::query(
                    "DELETE FROM resolver_attempt_events \
                     WHERE created_at < NOW() - INTERVAL '24 hours'",
                )
                .execute(&self.pool)
                .await;
                last_event_prune = Instant::now();
            }
        }

        producer_handle.abort();
        tracing::info!("metadata resolver stopped");
    }
}

/// Claim a fair batch of resolver work across live BEP 51, priority upload, and retry lanes.
async fn claim_unresolved_batch(pool: &PgPool, limit: usize) -> Vec<ResolveJob> {
    let (bep51_limit, upload_limit, general_limit) = fair_lane_limits(limit);
    sqlx::query(
            "WITH \
             new_bep51 AS ( \
               SELECT info_hash FROM torrents \
               WHERE resolved_at IS NULL AND no_peers IS NOT TRUE AND source = 'bep51' \
                 AND resolve_attempts = 0 \
                 AND (retry_after IS NULL OR retry_after <= NOW()) \
               ORDER BY observations DESC, discovered_at DESC \
               FOR UPDATE SKIP LOCKED LIMIT $1 \
             ), \
             priority_upload AS ( \
               SELECT info_hash FROM torrents \
               WHERE resolved_at IS NULL AND source = 'upload' AND priority IS TRUE \
                 AND (retry_after IS NULL OR retry_after <= NOW()) \
               ORDER BY resolve_attempts ASC, observations DESC, discovered_at DESC \
               FOR UPDATE SKIP LOCKED LIMIT $2 \
             ), \
             general AS ( \
               SELECT info_hash FROM torrents \
               WHERE resolved_at IS NULL AND no_peers IS NOT TRUE AND source != 'upload' \
                 AND (source != 'bep51' OR resolve_attempts > 0) \
                 AND (retry_after IS NULL OR retry_after <= NOW()) \
               ORDER BY CASE WHEN source = 'announce' THEN 0 ELSE 1 END, \
                        resolve_attempts DESC, observations DESC, discovered_at DESC \
               FOR UPDATE SKIP LOCKED LIMIT $3 \
             ), \
             overflow AS ( \
               SELECT info_hash FROM torrents \
               WHERE resolved_at IS NULL AND no_peers IS NOT TRUE AND source != 'upload' \
                 AND (retry_after IS NULL OR retry_after <= NOW()) \
                 AND info_hash NOT IN (SELECT info_hash FROM new_bep51) \
                 AND info_hash NOT IN (SELECT info_hash FROM general) \
               ORDER BY resolve_attempts ASC, observations DESC, discovered_at DESC \
               FOR UPDATE SKIP LOCKED \
               LIMIT GREATEST(0, $4 - (SELECT COUNT(*) FROM new_bep51) \
                                      - (SELECT COUNT(*) FROM priority_upload) \
                                      - (SELECT COUNT(*) FROM general)) \
             ), \
             selected AS ( \
               SELECT info_hash, 0 AS lane FROM new_bep51 \
               UNION ALL SELECT info_hash, 1 AS lane FROM priority_upload \
               UNION ALL SELECT info_hash, 2 AS lane FROM general \
               UNION ALL SELECT info_hash, 3 AS lane FROM overflow \
             ), \
             ranked AS ( \
               SELECT info_hash, lane, row_number() OVER (PARTITION BY lane ORDER BY info_hash) AS lane_row \
               FROM selected \
             ), \
             claimed AS ( \
               UPDATE torrents t \
               SET resolve_attempts = t.resolve_attempts + 1, \
                   retry_after = NOW() + INTERVAL '10 minutes' \
               FROM (SELECT info_hash, lane, lane_row FROM ranked ORDER BY info_hash ASC) r \
               WHERE t.info_hash = r.info_hash \
               RETURNING t.info_hash, t.source, t.resolve_attempts, r.lane, r.lane_row \
             ) \
             SELECT info_hash, source, resolve_attempts \
             FROM claimed ORDER BY lane_row, lane LIMIT $4",
        )
        .bind(bep51_limit as i64)
        .bind(upload_limit as i64)
        .bind(general_limit as i64)
        .bind(limit as i64)
        .fetch_all(pool)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|row| ResolveJob {
            info_hash: row.get("info_hash"),
            source: row.get("source"),
            attempt: row.get("resolve_attempts"),
        })
        .collect()
}

async fn discover_and_merge_peers(
    engine: &DhtEngine,
    shared: &DhtSharedState,
    dht_hashes: &[String],
    all_hashes: &[String],
) -> dashmap::DashMap<String, Vec<SocketAddr>> {
    let discovered = engine.discover_peers(dht_hashes).await;

    for hash in all_hashes {
        let cached = shared.get_peers(hash);
        if cached.is_empty() {
            continue;
        }
        let cached_addrs: Vec<SocketAddr> = cached
            .iter()
            .filter_map(|(ip, port)| format!("{ip}:{port}").parse().ok())
            .collect();
        if cached_addrs.is_empty() {
            continue;
        }
        match discovered.get_mut(hash) {
            Some(mut existing) => {
                let mut seen: std::collections::HashSet<SocketAddr> =
                    existing.iter().copied().collect();
                for addr in cached_addrs {
                    if seen.insert(addr) {
                        existing.push(addr);
                    }
                }
            }
            None => {
                discovered.insert(hash.clone(), cached_addrs);
            }
        }
    }

    discovered
}

/// Probe up to `limit` hashes against configured public trackers when DHT +
/// cache returned zero peers for an entire batch, short-circuiting as soon as
/// any hash yields peers so healthy-network batches aren't falsely stalled.
async fn probe_tracker_peers(
    tracker_discovery: &SharedTrackerDiscovery,
    hash_strings: &[String],
    discovered: &dashmap::DashMap<String, Vec<SocketAddr>>,
    limit: usize,
) -> usize {
    use futures::stream::{self, StreamExt as FuturesStreamExt};

    if !tracker_discovery.has_trackers() || limit == 0 {
        return 0;
    }

    let targets: Vec<(String, Id20)> = hash_strings
        .iter()
        .filter_map(|hash| Id20::from_str(hash).ok().map(|id20| (hash.clone(), id20)))
        .take(limit)
        .collect();
    let probe_count = targets.len();
    if probe_count == 0 {
        return 0;
    }

    let mut stream = stream::iter(targets.into_iter().map(|(hash, id20)| async move {
        let peers = tracker_discovery
            .discover_peers(id20, TRACKER_DISCOVERY_TIMEOUT)
            .await;
        (hash, peers)
    }))
    .buffer_unordered(probe_count);

    while let Some((hash, peers)) = stream.next().await {
        if !peers.is_empty() {
            discovered.insert(hash, peers);
            break;
        }
    }

    probe_count
}

/// Release a claimed batch without consuming retry budget when a network/VPN outage is suspected.
async fn release_claimed_batch(pool: &PgPool, info_hashes: &[String], backoff_secs: i64) {
    if info_hashes.is_empty() {
        return;
    }
    let _ = sqlx::query(
        "UPDATE torrents \
         SET resolve_attempts = GREATEST(0, resolve_attempts - 1), \
             retry_after = NOW() + ($2 * INTERVAL '1 second') \
         WHERE info_hash = ANY($1) AND resolved_at IS NULL",
    )
    .bind(info_hashes)
    .bind(backoff_secs)
    .execute(pool)
    .await;
}

fn fair_lane_limits(limit: usize) -> (usize, usize, usize) {
    if limit == 0 {
        return (0, 0, 0);
    }
    let bep51 = (limit * NEW_BEP51_NUMERATOR / NEW_BEP51_DENOMINATOR).max(1);
    let uploads = (limit * PRIORITY_UPLOAD_NUMERATOR / PRIORITY_UPLOAD_DENOMINATOR).max(1);
    let general = limit.saturating_sub(bep51 + uploads);
    (bep51, uploads, general)
}

async fn record_attempt(
    pool: &PgPool,
    job: &ResolveJob,
    candidate_peers: usize,
    success: bool,
    failures: PeerFailureSummary,
    duration: Duration,
    last_error: Option<&str>,
) {
    let sanitized_error = last_error.map(|s| s.replace('\0', ""));
    let _ = sqlx::query(
        "INSERT INTO resolver_attempt_events \
         (info_hash, source, attempt, success, candidate_peers, connect_fail, \
          no_bep10, timeout_fail, other_fail, duration_ms, last_error) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
    )
    .bind(&job.info_hash)
    .bind(&job.source)
    .bind(job.attempt)
    .bind(success)
    .bind(candidate_peers as i32)
    .bind(failures.connect as i32)
    .bind(failures.no_bep10 as i32)
    .bind(failures.timeout as i32)
    .bind(failures.other as i32)
    .bind(duration.as_millis() as i64)
    .bind(sanitized_error.as_deref())
    .execute(pool)
    .await;
}

/// Replace the claim lease with the actual exponential retry time after an
/// attempt finishes. Until this runs, the 10-minute lease prevents another
/// resolver loop (or process) from claiming the same in-flight hash.
async fn schedule_retry(pool: &PgPool, job: &ResolveJob) -> Option<chrono::DateTime<chrono::Utc>> {
    sqlx::query_scalar(
        "UPDATE torrents \
         SET retry_after = NOW() + ($2 * INTERVAL '1 second') \
         WHERE info_hash = $1 AND resolved_at IS NULL \
         RETURNING retry_after",
    )
    .bind(&job.info_hash)
    .bind(retry_delay_secs(job.attempt))
    .fetch_optional(pool)
    .await
    .ok()
    .flatten()
}

fn should_mark_no_peers(
    source: &str,
    attempt: i32,
    max_attempts: u32,
    candidate_peers: usize,
    failures: PeerFailureSummary,
) -> bool {
    if max_attempts == 0 {
        return false;
    }
    if attempt >= max_attempts as i32 {
        return true;
    }
    if source == "bep51" {
        if candidate_peers == 0 {
            return true;
        }
        if attempt >= 2 && !failures.any_tcp_connected() {
            return true;
        }
    }
    false
}

async fn record_failed_attempt(
    pool: &PgPool,
    job: &ResolveJob,
    candidate_peers: usize,
    max_attempts: u32,
    failures: PeerFailureSummary,
    duration: Duration,
    last_error: &str,
) -> (bool, Option<chrono::DateTime<chrono::Utc>>) {
    let mark_dead = should_mark_no_peers(
        &job.source,
        job.attempt,
        max_attempts,
        candidate_peers,
        failures,
    );
    let delay_secs = retry_delay_secs(job.attempt);
    let sanitized_error = last_error.replace('\0', "");
    let retry_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "WITH updated AS ( \
           UPDATE torrents \
           SET no_peers = CASE WHEN $2 THEN TRUE ELSE no_peers END, \
               retry_after = CASE WHEN $2 THEN NULL ELSE NOW() + ($3 * INTERVAL '1 second') END \
           WHERE info_hash = $1 AND resolved_at IS NULL \
           RETURNING retry_after \
         ), logged AS ( \
           INSERT INTO resolver_attempt_events \
             (info_hash, source, attempt, success, candidate_peers, connect_fail, \
              no_bep10, timeout_fail, other_fail, duration_ms, last_error) \
           VALUES ($1, $4, $5, FALSE, $6, $7, $8, $9, $10, $11, $12) \
         ) \
         SELECT retry_after FROM updated",
    )
    .bind(&job.info_hash)
    .bind(mark_dead)
    .bind(delay_secs)
    .bind(&job.source)
    .bind(job.attempt)
    .bind(candidate_peers as i32)
    .bind(failures.connect as i32)
    .bind(failures.no_bep10 as i32)
    .bind(failures.timeout as i32)
    .bind(failures.other as i32)
    .bind(duration.as_millis() as i64)
    .bind(&sanitized_error)
    .fetch_optional(pool)
    .await
    .ok()
    .flatten();

    (mark_dead, retry_at)
}

fn retry_delay_secs(attempt: i32) -> i32 {
    let exponent = (attempt - 1).clamp(0, 12) as u32;
    30_i32.saturating_mul(2_i32.pow(exponent)).min(86_400)
}

/// Resolved metadata from a peer.
#[derive(Debug)]
struct ResolvedMeta {
    name: String,
    size: i64,
    files: Vec<FileEntry>,
    is_private: bool,
    piece_length: Option<i32>,
    piece_count: Option<i32>,
    seed_count: i32,
    peer_count: i32,
}

#[derive(Debug)]
struct FileEntry {
    path: String,
    size: i64,
}

async fn resolve_with_tracker_fallback(
    hash: &str,
    initial_peers: &[SocketAddr],
    timeout_secs: u64,
    peer_id: Id20,
    tracker_discovery: &SharedTrackerDiscovery,
    bad_peers: &BadPeerCache,
    confirmed_zero_swarm: bool,
) -> Result<(FetchSuccess, usize), (FetchPeersError, usize)> {
    let prioritized_initial = bad_peers.prioritize_and_cap(initial_peers);
    if !prioritized_initial.is_empty() {
        match fetch_metadata(hash, &prioritized_initial, timeout_secs, peer_id, bad_peers).await {
            Ok(ok) => Ok((ok, prioritized_initial.len())),
            Err(initial_err) => {
                if prioritized_initial.len() >= SKIP_TRACKER_FALLBACK_DHT_PEERS {
                    return Err((initial_err, prioritized_initial.len()));
                }
                let Ok(id20) = Id20::from_str(hash) else {
                    return Err((initial_err, prioritized_initial.len()));
                };
                let tracker_peers = tracker_discovery
                    .discover_peers(id20, TRACKER_DISCOVERY_TIMEOUT)
                    .await;
                let seen: std::collections::HashSet<SocketAddr> =
                    prioritized_initial.iter().copied().collect();
                let extra_candidates: Vec<SocketAddr> = tracker_peers
                    .into_iter()
                    .filter(|addr| !seen.contains(addr))
                    .collect();
                let extra_peers = bad_peers.prioritize_and_cap(&extra_candidates);
                if extra_peers.is_empty() {
                    return Err((initial_err, prioritized_initial.len()));
                }
                let total_peers = prioritized_initial.len() + extra_peers.len();
                match fetch_metadata(hash, &extra_peers, timeout_secs, peer_id, bad_peers).await {
                    Ok((meta, hp, ht, mut prior)) => {
                        prior.merge(initial_err.summary);
                        Ok(((meta, hp, ht, prior), total_peers))
                    }
                    Err(mut tracker_err) => {
                        tracker_err.summary.merge(initial_err.summary);
                        Err((tracker_err, total_peers))
                    }
                }
            }
        }
    } else if confirmed_zero_swarm {
        Err((
            fetch_error(
                std::io::ErrorKind::AddrNotAvailable,
                format!("no peers available for {hash} (confirmed zero swarm via batch scrape)"),
            ),
            0,
        ))
    } else {
        let tracker_peers = if let Ok(id20) = Id20::from_str(hash) {
            tracker_discovery
                .discover_peers(id20, TRACKER_DISCOVERY_TIMEOUT)
                .await
        } else {
            Vec::new()
        };
        let prioritized_tracker = bad_peers.prioritize_and_cap(&tracker_peers);
        let total_peers = prioritized_tracker.len();
        fetch_metadata(hash, &prioritized_tracker, timeout_secs, peer_id, bad_peers)
            .await
            .map(|ok| (ok, total_peers))
            .map_err(|err| (err, total_peers))
    }
}

/// Fetch metadata for an info_hash from a list of candidate peers via BEP 9.
///
/// Returns `(meta, harvested_peers, harvested_trackers)`.
async fn fetch_metadata(
    info_hash: &str,
    peers: &[SocketAddr],
    timeout_secs: u64,
    peer_id: Id20,
    bad_peers: &BadPeerCache,
) -> Result<
    (
        ResolvedMeta,
        Vec<SocketAddr>,
        Vec<String>,
        PeerFailureSummary,
    ),
    FetchPeersError,
> {
    if peers.is_empty() {
        return Err(fetch_error(
            std::io::ErrorKind::AddrNotAvailable,
            format!("no peers available for {info_hash}"),
        ));
    }

    let id = Id20::from_str(info_hash).map_err(|e| {
        fetch_error(
            std::io::ErrorKind::InvalidInput,
            format!("invalid info_hash: {e}"),
        )
    })?;
    let timeout = Duration::from_secs(timeout_secs.max(1));
    let cfg = FetchConfig {
        connect_timeout: indexarr_resolver_v2::DEFAULT_CONNECT_TIMEOUT.min(timeout),
        handshake_timeout: indexarr_resolver_v2::DEFAULT_HANDSHAKE_TIMEOUT.min(timeout),
        timeout,
        max_metadata_size: MAX_METADATA_SIZE,
    };

    let fetched =
        match fetch_from_peers(id, peers, peer_id, cfg, DEFAULT_MAX_CONCURRENT_PEERS).await {
            Ok(fetched) => {
                bad_peers.record_failures(&fetched.failed_peers);
                if let Some(winner) = fetched.winning_peer {
                    bad_peers.record_success(winner);
                }
                fetched
            }
            Err(err) => {
                bad_peers.record_failures(&err.failed_peers);
                return Err(err);
            }
        };

    let meta = parse_info_dict(&fetched.bytes).map_err(|e| FetchPeersError {
        last: indexarr_resolver_v2::ResolverError::Connect(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("info dict parse failed after BEP 9 fetch: {e}"),
        )),
        summary: PeerFailureSummary {
            total: 1,
            other: 1,
            ..Default::default()
        },
        failed_peers: Vec::new(),
    })?;
    Ok((
        meta,
        fetched.harvested_peers,
        fetched.harvested_trackers,
        fetched.prior_peer_failures,
    ))
}

fn fetch_error(kind: std::io::ErrorKind, message: String) -> FetchPeersError {
    FetchPeersError {
        last: indexarr_resolver_v2::ResolverError::Connect(std::io::Error::new(kind, message)),
        summary: PeerFailureSummary::default(),
        failed_peers: Vec::new(),
    }
}

/// Merge tracker URLs harvested via BEP 28 (lt_tex) into the DB for
/// `info_hash`. De-duplication is handled in SQL — we append only URLs not
/// already present in the existing JSONB array.
async fn merge_trackers(
    pool: &PgPool,
    info_hash: &str,
    trackers: &[String],
) -> Result<(), sqlx::Error> {
    let json = serde_json::to_value(trackers).unwrap_or(serde_json::Value::Array(vec![]));
    sqlx::query(
        "UPDATE torrents \
         SET trackers = ( \
           SELECT jsonb_agg(DISTINCT t) \
           FROM jsonb_array_elements( \
             COALESCE(trackers, '[]'::jsonb) || $2::jsonb \
           ) AS t \
         ) \
         WHERE info_hash = $1",
    )
    .bind(info_hash)
    .bind(&json)
    .execute(pool)
    .await?;
    Ok(())
}

/// Strip embedded NUL bytes (`0x00`) that PostgreSQL rejects in UTF-8 TEXT columns.
fn sanitize_pg_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).replace('\0', "")
}

/// Parse a bencoded `info` dict into the resolver's `ResolvedMeta` shape.
fn parse_info_dict(bytes: &[u8]) -> Result<ResolvedMeta, String> {
    let info: TorrentMetaV1Info<ByteBufOwned> =
        from_bytes(bytes).map_err(|e| format!("bencode decode: {e}"))?;

    let name = info
        .name
        .as_ref()
        .map(|b| sanitize_pg_text(b.as_ref()))
        .unwrap_or_default();

    let mut files: Vec<FileEntry> = Vec::new();
    let mut total_size: i64 = 0;

    if let Some(file_list) = &info.files {
        // Multi-file torrent.
        for f in file_list {
            let path = f
                .path
                .iter()
                .map(|seg| sanitize_pg_text(seg.as_ref()))
                .collect::<Vec<_>>()
                .join("/");
            let size = f.length as i64;
            total_size = total_size.saturating_add(size);
            files.push(FileEntry { path, size });
        }
    } else if let Some(length) = info.length {
        // Single-file torrent.
        total_size = length as i64;
        files.push(FileEntry {
            path: name.clone(),
            size: total_size,
        });
    }

    let piece_count = info.pieces.as_ref().map(|p| (p.as_ref().len() / 20) as i32);
    let piece_length = i32::try_from(info.piece_length).ok();

    Ok(ResolvedMeta {
        name,
        size: total_size,
        files,
        is_private: info.private,
        piece_length,
        piece_count,
        // BEP 9 doesn't carry seed/peer counts — left at 0 here. Caller's
        // SQL update uses GREATEST(seed_count, $5) so existing values from the
        // tracker scraper are preserved.
        seed_count: 0,
        peer_count: 0,
    })
}

/// Process resolved metadata — store in DB and run content pipeline.
async fn process_resolved(
    pool: &PgPool,
    info_hash: &str,
    meta: &ResolvedMeta,
    save_files_threshold: u32,
) -> Result<(), sqlx::Error> {
    // Parse and classify
    let parsed = indexarr_parser::parse(&meta.name);
    let file_infos: Vec<indexarr_classifier::FileInfo> = meta
        .files
        .iter()
        .map(|f| indexarr_classifier::FileInfo {
            path: f.path.clone(),
            size: f.size,
            extension: f.path.rsplit('.').next().map(|s| s.to_string()),
        })
        .collect();

    let classification = indexarr_classifier::classify(&parsed, &file_infos, &meta.name);
    let quality_score = indexarr_classifier::compute_quality_score(&parsed);
    let mut tx = pool.begin().await?;

    // Update torrent record
    sqlx::query(
        "UPDATE torrents SET \
           name = $2, size = $3, resolved_at = NOW(), private = $4, \
           seed_count = GREATEST(seed_count, $5), peer_count = GREATEST(peer_count, $6), \
           no_peers = FALSE, priority = FALSE, \
           piece_length = $7, piece_count = $8 \
         WHERE info_hash = $1",
    )
    .bind(info_hash)
    .bind(&meta.name)
    .bind(meta.size)
    .bind(meta.is_private)
    .bind(meta.seed_count)
    .bind(meta.peer_count)
    .bind(meta.piece_length)
    .bind(meta.piece_count)
    .execute(&mut *tx)
    .await?;

    // Store files (if under threshold)
    if meta.files.len() <= save_files_threshold as usize {
        for file in &meta.files {
            let ext = file_extension(&file.path);
            sqlx::query(
                "INSERT INTO torrent_files (info_hash, path, size, extension) VALUES ($1, $2, $3, $4)"
            )
            .bind(info_hash)
            .bind(&file.path)
            .bind(file.size)
            .bind(&ext)
            .execute(&mut *tx)
            .await?;
        }
    }

    // Store content classification
    sqlx::query(
        "INSERT INTO torrent_content (info_hash, content_type, title, year, season, episode, \
         \"group\", language, resolution, codec, video_source, modifier, is_3d, hdr, \
         audio_codec, audio_channels, edition, bit_depth, network, quality_score, \
         is_dubbed, is_complete, is_remastered, is_scene, is_proper, is_repack, \
         platform, has_subtitles, is_anime, music_format, classified_at, classifier_version) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, \
                 $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, NOW(), '0.1.0') \
         ON CONFLICT (info_hash) DO UPDATE SET \
           content_type = EXCLUDED.content_type, title = EXCLUDED.title, year = EXCLUDED.year, \
           quality_score = EXCLUDED.quality_score, classified_at = NOW()"
    )
    .bind(info_hash)
    .bind(&classification.content_type)
    .bind(&parsed.title)
    .bind(parsed.year)
    .bind(parsed.season)
    .bind(parsed.episode)
    .bind(&parsed.group)
    .bind(parsed.languages.first().map(|s| s.as_str()))
    .bind(&parsed.resolution)
    .bind(&parsed.codec)
    .bind(&parsed.video_source)
    .bind(&parsed.modifier)
    .bind(parsed.is_3d)
    .bind(parsed.hdr.first().map(|s| s.as_str()))
    .bind(parsed.audio_codecs.first().map(|s| s.as_str()))
    .bind(&parsed.audio_channels)
    .bind(&parsed.edition)
    .bind(&parsed.bit_depth)
    .bind(&parsed.network)
    .bind(quality_score)
    .bind(parsed.is_dubbed)
    .bind(parsed.is_complete)
    .bind(parsed.is_remastered)
    .bind(parsed.is_scene)
    .bind(parsed.is_proper)
    .bind(parsed.is_repack)
    .bind(classification.platform.or(parsed.platform.clone()))
    .bind(classification.has_subtitles || parsed.has_subtitles)
    .bind(classification.is_anime)
    .bind(&classification.music_format)
    .execute(&mut *tx)
    .await?;

    // Store tags
    for tag in &classification.tags {
        sqlx::query(
            "INSERT INTO torrent_tags (info_hash, tag, source) VALUES ($1, $2, 'classifier') \
             ON CONFLICT (info_hash, tag) DO NOTHING",
        )
        .bind(info_hash)
        .bind(tag)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    tracing::debug!(
        hash = %info_hash,
        name = %meta.name,
        content_type = %classification.content_type,
        quality = quality_score,
        "resolved torrent"
    );

    Ok(())
}

fn file_extension(path: &str) -> Option<String> {
    let file_name = path.rsplit(['/', '\\']).next()?;
    let (_, extension) = file_name.rsplit_once('.')?;
    (!extension.is_empty()).then(|| extension.to_lowercase())
}

#[cfg(test)]
mod tests {
    use super::{
        BadPeerCache, MAX_PEERS_PER_HASH, claim_batch_limit, fair_lane_limits, file_extension,
        is_suspected_network_outage, outage_backoff_secs, should_release_as_outage, retry_delay_secs, sanitize_pg_text,
        should_mark_no_peers,
    };
    use std::net::SocketAddr;

    #[test]
    fn bad_peer_cache_deprioritizes_bad_peers_caps_and_forgives_success() {
        let cache = BadPeerCache::default();
        let bad: SocketAddr = "198.51.100.1:6881".parse().unwrap();
        for _ in 0..3 {
            cache.record_failures(&[bad]);
        }

        let mut peers = vec![bad];
        for i in 10..26 {
            peers.push(format!("198.51.100.{i}:6881").parse().unwrap());
        }
        let filtered = cache.prioritize_and_cap(&peers);
        assert_eq!(filtered.len(), MAX_PEERS_PER_HASH);
        assert!(!filtered.contains(&bad));

        // When fewer than 4 fresh peers exist, bad peers still backfill up to 4.
        let fresh: SocketAddr = "198.51.100.2:6881".parse().unwrap();
        assert_eq!(cache.prioritize_and_cap(&[bad, fresh]), vec![fresh, bad]);

        // Winning peer is forgiven immediately.
        cache.record_success(bad);
        assert_eq!(cache.prioritize_and_cap(&[bad, fresh]), vec![bad, fresh]);
    }

    #[test]
    fn claim_batch_limit_clamps_to_max_batch() {
        assert_eq!(claim_batch_limit(0), 1);
        assert_eq!(claim_batch_limit(32), 32);
        assert_eq!(claim_batch_limit(128), 128);
        assert_eq!(claim_batch_limit(512), 128);
    }

    #[test]
    fn all_dead_batch_without_udp_trackers_is_not_an_outage() {
        // No UDP trackers queried: scrape is default (0 queried, 0 responding).
        let none = crate::tracker_announce::BatchScrapeResult::default();
        assert!(!should_release_as_outage(128, 0, &none, 0));
        // Trackers queried but silent: genuine suspected outage...
        let silent = crate::tracker_announce::BatchScrapeResult {
            queried_trackers: 3,
            ..Default::default()
        };
        assert!(should_release_as_outage(128, 0, &silent, 0));
        // ...but releases are capped so attempts are eventually consumed.
        assert!(!should_release_as_outage(
            128,
            0,
            &silent,
            super::MAX_CONSECUTIVE_OUTAGE_RELEASES
        ));
    }

    #[test]
    fn outage_circuit_breaker_triggers_only_on_full_empty_batches() {
        assert!(!is_suspected_network_outage(15, 0));
        assert!(is_suspected_network_outage(16, 0));
        assert!(is_suspected_network_outage(128, 0));
        assert!(!is_suspected_network_outage(128, 1));
        assert_eq!(outage_backoff_secs(1), 2);
        assert_eq!(outage_backoff_secs(2), 10);
        assert_eq!(outage_backoff_secs(3), 20);
        assert_eq!(outage_backoff_secs(4), 30);
        assert_eq!(outage_backoff_secs(10), 30);
    }

    #[test]
    fn fair_scheduler_reserves_live_and_upload_lanes() {
        assert_eq!(fair_lane_limits(40), (20, 10, 10));
    }

    #[test]
    fn fair_scheduler_handles_small_and_empty_batches() {
        assert_eq!(fair_lane_limits(0), (0, 0, 0));
        assert_eq!(fair_lane_limits(1), (1, 1, 0));
        assert_eq!(fair_lane_limits(2), (1, 1, 0));
    }

    #[test]
    fn sanitize_pg_text_strips_embedded_nul_bytes() {
        assert_eq!(
            sanitize_pg_text(b"Movie\x00.2026\x00.mkv"),
            "Movie.2026.mkv"
        );
        assert_eq!(
            sanitize_pg_text("Valid UTF-8 日本語".as_bytes()),
            "Valid UTF-8 日本語"
        );
    }

    #[test]
    fn dead_torrent_cutoff_marks_peerless_bep51_and_exhausted_attempts() {
        use indexarr_resolver_v2::PeerFailureSummary;

        let unreachable = PeerFailureSummary {
            total: 4,
            connect: 4,
            ..Default::default()
        };
        let timed_out_after_connect = PeerFailureSummary {
            total: 4,
            connect: 2,
            timeout: 2,
            ..Default::default()
        };

        // Passive BEP 51 sample with zero peers from DHT, cache, and trackers dies on attempt 1.
        assert!(should_mark_no_peers(
            "bep51",
            1,
            3,
            0,
            PeerFailureSummary::default()
        ));
        // Passive BEP 51 sample with only TCP-unreachable peers retries once, then retires on attempt 2.
        assert!(!should_mark_no_peers("bep51", 1, 3, 4, unreachable));
        assert!(should_mark_no_peers("bep51", 2, 3, 4, unreachable));
        // Passive BEP 51 sample where a peer accepted TCP gets through max_attempts.
        assert!(!should_mark_no_peers(
            "bep51",
            1,
            3,
            4,
            timed_out_after_connect
        ));
        assert!(!should_mark_no_peers(
            "bep51",
            2,
            3,
            4,
            timed_out_after_connect
        ));
        assert!(should_mark_no_peers(
            "bep51",
            3,
            3,
            4,
            timed_out_after_connect
        ));
        // Active announces/uploads get full max_attempts even if peers were empty or unreachable.
        assert!(!should_mark_no_peers(
            "announce",
            1,
            3,
            0,
            PeerFailureSummary::default()
        ));
        assert!(!should_mark_no_peers("announce", 2, 3, 4, unreachable));
        assert!(!should_mark_no_peers(
            "upload",
            2,
            3,
            0,
            PeerFailureSummary::default()
        ));
        assert!(should_mark_no_peers(
            "announce",
            3,
            3,
            0,
            PeerFailureSummary::default()
        ));
        // max_attempts = 0 disables dead-marking.
        assert!(!should_mark_no_peers(
            "bep51",
            1,
            0,
            0,
            PeerFailureSummary::default()
        ));
        assert!(!should_mark_no_peers("bep51", 10, 0, 5, unreachable));
    }

    #[test]
    fn retry_backoff_starts_after_completion_and_caps_at_one_day() {
        assert_eq!(retry_delay_secs(1), 30);
        assert_eq!(retry_delay_secs(7), 1_920);
        assert_eq!(retry_delay_secs(13), 86_400);
        assert_eq!(retry_delay_secs(100), 86_400);
    }

    #[test]
    fn file_extensions_require_a_real_suffix() {
        assert_eq!(file_extension("folder/video.MKV").as_deref(), Some("mkv"));
        assert_eq!(
            file_extension(r"folder\\archive.tar.gz").as_deref(),
            Some("gz")
        );
        assert_eq!(file_extension("README"), None);
        assert_eq!(file_extension("folder.with.dots/README"), None);
        assert_eq!(file_extension("trailing."), None);
    }
}
