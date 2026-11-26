use std::sync::{Arc, OnceLock};
use std::time::Instant;

use axum::Router;
use axum::extract::{Query, State};
use axum::response::Json;
use axum::routing::get;
use chrono::{Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::state::AppState;

// --- Stats ---

#[derive(Debug, Clone, Serialize)]
pub struct SourceCount {
    source: String,
    count: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ResolverSourceStats {
    source: String,
    attempts: i64,
    successes: i64,
    failures: i64,
    success_rate: f64,
    candidate_peers: i64,
    connect_fail: i64,
    no_bep10: i64,
    timeout_fail: i64,
    other_fail: i64,
    average_duration_ms: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContentTypeCount {
    content_type: String,
    count: i64,
}

static STATS_CACHE: OnceLock<tokio::sync::RwLock<Option<(Instant, StatsResponse)>>> =
    OnceLock::new();
const STATS_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Debug, Clone, Serialize)]
pub struct StatsResponse {
    total: i64,
    resolved: i64,
    unresolved: i64,
    pending: i64,
    dead: i64,
    no_peers: i64,
    private: i64,
    with_nfo: i64,
    announced_count: i64,
    pending_announce_count: i64,
    by_source: Vec<SourceCount>,
    resolver_last_hour_by_source: Vec<ResolverSourceStats>,
    by_content_type: Vec<ContentTypeCount>,
}

async fn get_stats(
    State(state): State<Arc<AppState>>,
) -> Result<Json<StatsResponse>, (axum::http::StatusCode, String)> {
    let cache = STATS_CACHE.get_or_init(|| tokio::sync::RwLock::new(None));
    {
        let guard = cache.read().await;
        if let Some((captured_at, cached)) = guard.as_ref()
            && captured_at.elapsed() < STATS_CACHE_TTL
        {
            return Ok(Json(cached.clone()));
        }
    }

    let pool = &state.pool;

    let counts = sqlx::query(
        "SELECT \
           COUNT(*) AS total, \
           COUNT(*) FILTER (WHERE resolved_at IS NOT NULL) AS resolved, \
           COUNT(*) FILTER (WHERE no_peers IS TRUE) AS no_peers, \
           COUNT(*) FILTER (WHERE resolved_at IS NULL AND no_peers IS TRUE) AS dead, \
           COUNT(*) FILTER (WHERE private IS TRUE) AS private, \
           COUNT(*) FILTER (WHERE nfo IS NOT NULL) AS with_nfo, \
           COUNT(*) FILTER (WHERE announced_at IS NOT NULL) AS announced_count, \
           COUNT(*) FILTER (WHERE announced_at IS NULL AND name IS NOT NULL AND no_peers IS NOT TRUE) AS pending_announce_count \
         FROM torrents",
    )
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    let total: i64 = counts.get("total");
    let resolved: i64 = counts.get("resolved");
    let no_peers: i64 = counts.get("no_peers");
    let dead: i64 = counts.get("dead");
    let private: i64 = counts.get("private");
    let with_nfo: i64 = counts.get("with_nfo");
    let announced_count: i64 = counts.get("announced_count");
    let pending_announce_count: i64 = counts.get("pending_announce_count");

    let src_rows = sqlx::query(
        "SELECT source, COUNT(*) as cnt FROM torrents GROUP BY source ORDER BY cnt DESC",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let by_source: Vec<SourceCount> = src_rows
        .iter()
        .map(|r| SourceCount {
            source: r.get("source"),
            count: r.get("cnt"),
        })
        .collect();

    let resolver_rows = sqlx::query(
        "SELECT source, COUNT(*) AS attempts, \
                COUNT(*) FILTER (WHERE success) AS successes, \
                COALESCE(SUM(candidate_peers), 0) AS candidate_peers, \
                COALESCE(SUM(connect_fail), 0) AS connect_fail, \
                COALESCE(SUM(no_bep10), 0) AS no_bep10, \
                COALESCE(SUM(timeout_fail), 0) AS timeout_fail, \
                COALESCE(SUM(other_fail), 0) AS other_fail, \
                COALESCE(AVG(duration_ms), 0)::DOUBLE PRECISION AS average_duration_ms \
         FROM resolver_attempt_events \
         WHERE created_at >= NOW() - INTERVAL '1 hour' \
         GROUP BY source ORDER BY attempts DESC",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let resolver_last_hour_by_source = resolver_rows.iter().map(resolver_source_stats).collect();

    let ct_rows = sqlx::query("SELECT content_type, COUNT(*) as cnt FROM torrent_content WHERE content_type IS NOT NULL GROUP BY content_type ORDER BY cnt DESC")
        .fetch_all(pool).await.map_err(db_err)?;
    let by_content_type: Vec<ContentTypeCount> = ct_rows
        .iter()
        .map(|r| ContentTypeCount {
            content_type: r.get("content_type"),
            count: r.get("cnt"),
        })
        .collect();

    let unresolved = total - resolved;
    let pending = unresolved - dead;

    let resp = StatsResponse {
        total,
        resolved,
        unresolved,
        pending,
        dead,
        no_peers,
        private,
        with_nfo,
        announced_count,
        pending_announce_count,
        by_source,
        resolver_last_hour_by_source,
        by_content_type,
    };
    {
        let mut guard = cache.write().await;
        *guard = Some((Instant::now(), resp.clone()));
    }
    Ok(Json(resp))
}

// --- Trending ---

#[derive(Debug, Deserialize)]
pub struct TrendingParams {
    #[serde(default = "default_hours")]
    hours: i64,
    #[serde(default = "default_trend_limit")]
    limit: i64,
}

fn default_hours() -> i64 {
    12
}
fn default_trend_limit() -> i64 {
    10
}

#[derive(Debug, Serialize)]
pub struct TrendingItem {
    info_hash: String,
    name: String,
    size: i64,
    content_type: Option<String>,
    seed_count: i32,
    peer_count: i32,
    resolved_at: Option<String>,
}

async fn get_trending(
    State(state): State<Arc<AppState>>,
    Query(params): Query<TrendingParams>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let cutoff = Utc::now() - Duration::hours(params.hours.clamp(1, 168));
    let rows = sqlx::query(
        "SELECT t.info_hash, t.name, t.size, t.seed_count, t.peer_count, t.resolved_at, c.content_type \
         FROM torrents t LEFT JOIN torrent_content c ON t.info_hash = c.info_hash \
         WHERE t.resolved_at IS NOT NULL AND t.resolved_at >= $1 \
         ORDER BY t.seed_count DESC LIMIT $2"
    )
    .bind(cutoff)
    .bind(params.limit.clamp(1, 50))
    .fetch_all(&state.pool)
    .await
    .map_err(db_err)?;

    let items: Vec<TrendingItem> = rows
        .iter()
        .map(|r| TrendingItem {
            info_hash: r.get("info_hash"),
            name: r.get::<Option<String>, _>("name").unwrap_or_default(),
            size: r.get::<Option<i64>, _>("size").unwrap_or(0),
            content_type: r.get("content_type"),
            seed_count: r.get::<Option<i32>, _>("seed_count").unwrap_or(0),
            peer_count: r.get::<Option<i32>, _>("peer_count").unwrap_or(0),
            resolved_at: r
                .get::<Option<chrono::DateTime<Utc>>, _>("resolved_at")
                .map(|d| d.to_rfc3339()),
        })
        .collect();

    Ok(Json(serde_json::json!({ "results": items })))
}

// --- Recent comments ---

async fn get_recent_comments(
    State(state): State<Arc<AppState>>,
    Query(params): Query<LimitParam>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let limit = params.limit.unwrap_or(20).clamp(1, 100);
    let rows = sqlx::query(
        "SELECT c.id, c.info_hash, t.name AS torrent_name, c.nickname, c.body, c.created_at \
         FROM torrent_comments c JOIN torrents t ON t.info_hash = c.info_hash \
         WHERE c.deleted = FALSE ORDER BY c.created_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .map_err(db_err)?;

    let comments: Vec<serde_json::Value> = rows
        .iter()
        .map(|r| {
            let body: String = r.get("body");
            let body_trimmed = if body.len() > 200 {
                format!("{}...", &body[..200])
            } else {
                body
            };
            serde_json::json!({
                "id": r.get::<i32, _>("id"),
                "info_hash": r.get::<String, _>("info_hash"),
                "torrent_name": r.get::<Option<String>, _>("torrent_name"),
                "nickname": r.get::<String, _>("nickname"),
                "body": body_trimmed,
                "created_at": r.get::<chrono::DateTime<Utc>, _>("created_at").to_rfc3339(),
            })
        })
        .collect();

    Ok(Json(serde_json::json!({ "comments": comments })))
}

// --- DHT status ---

async fn get_dht_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let pool = &state.pool;
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrents")
        .fetch_one(pool)
        .await
        .map_err(db_err)?;
    let resolved: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM torrents WHERE resolved_at IS NOT NULL")
            .fetch_one(pool)
            .await
            .map_err(db_err)?;
    let resolver_rows = sqlx::query(
        "SELECT source, COUNT(*) AS attempts, \
                COUNT(*) FILTER (WHERE success) AS successes, \
                COALESCE(SUM(candidate_peers), 0) AS candidate_peers, \
                COALESCE(SUM(connect_fail), 0) AS connect_fail, \
                COALESCE(SUM(no_bep10), 0) AS no_bep10, \
                COALESCE(SUM(timeout_fail), 0) AS timeout_fail, \
                COALESCE(SUM(other_fail), 0) AS other_fail, \
                COALESCE(AVG(duration_ms), 0)::DOUBLE PRECISION AS average_duration_ms \
         FROM resolver_attempt_events \
         WHERE created_at >= NOW() - INTERVAL '1 hour' \
         GROUP BY source ORDER BY attempts DESC",
    )
    .fetch_all(pool)
    .await
    .map_err(db_err)?;
    let resolver_last_hour_by_source: Vec<ResolverSourceStats> =
        resolver_rows.iter().map(resolver_source_stats).collect();

    let dht_running = state.settings.workers.iter().any(|w| w == "dht_crawler");

    Ok(Json(serde_json::json!({
        "dht_running": dht_running,
        "instances": if dht_running { state.settings.dht_instances } else { 0 },
        "routing_table_nodes": 0,
        "routing_table_good": 0,
        "hash_queue_size": 0,
        "total_hashes": total,
        "resolved": resolved,
        "unresolved": total - resolved,
        "resolve_rate": if total > 0 { resolved as f64 / total as f64 } else { 0.0 },
        "resolver_last_hour_by_source": resolver_last_hour_by_source,
        "sync_enabled": state.settings.sync_enabled,
        "sync_sequence": 0,
        "sync_peers": state.settings.sync_peers.len(),
    })))
}

fn resolver_source_stats(row: &sqlx::postgres::PgRow) -> ResolverSourceStats {
    let attempts: i64 = row.get("attempts");
    let successes: i64 = row.get("successes");
    ResolverSourceStats {
        source: row.get("source"),
        attempts,
        successes,
        failures: attempts - successes,
        success_rate: if attempts > 0 {
            successes as f64 / attempts as f64
        } else {
            0.0
        },
        candidate_peers: row.get("candidate_peers"),
        connect_fail: row.get("connect_fail"),
        no_bep10: row.get("no_bep10"),
        timeout_fail: row.get("timeout_fail"),
        other_fail: row.get("other_fail"),
        average_duration_ms: row.get("average_duration_ms"),
    }
}

// --- Recent resolved ---

async fn get_recent(
    State(state): State<Arc<AppState>>,
    Query(params): Query<LimitParam>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let limit = params.limit.unwrap_or(50).clamp(1, 100);
    // "Recently Indexed" = anything we have metadata for. Don't gate on
    // announced_at / seed_count: those represent tracker-validation state,
    // not indexing state, and would hide imports / freshly-resolved torrents
    // until the announcer finishes its rounds.
    let rows = sqlx::query(
        "SELECT t.info_hash, t.name, t.size, t.seed_count, t.peer_count, t.resolved_at, t.source, t.trackers, \
         c.content_type, c.resolution \
         FROM torrents t LEFT JOIN torrent_content c ON t.info_hash = c.info_hash \
         WHERE t.resolved_at IS NOT NULL \
         ORDER BY t.resolved_at DESC LIMIT $1"
    )
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .map_err(db_err)?;

    let items: Vec<serde_json::Value> = rows.iter().map(|r| serde_json::json!({
        "info_hash": r.get::<String, _>("info_hash"),
        "name": r.get::<Option<String>, _>("name"),
        "size": r.get::<Option<i64>, _>("size"),
        "content_type": r.get::<Option<String>, _>("content_type"),
        "resolution": r.get::<Option<String>, _>("resolution"),
        "seed_count": r.get::<i32, _>("seed_count"),
        "peer_count": r.get::<i32, _>("peer_count"),
        "resolved_at": r.get::<Option<chrono::DateTime<Utc>>, _>("resolved_at").map(|d| d.to_rfc3339()),
        "source": r.get::<String, _>("source"),
        "trackers": r.get::<Option<serde_json::Value>, _>("trackers"),
    })).collect();

    Ok(Json(serde_json::json!({ "results": items })))
}

// --- Recently announced ---

async fn get_recently_announced(
    State(state): State<Arc<AppState>>,
    Query(params): Query<LimitParam>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let limit = params.limit.unwrap_or(50).clamp(1, 100);
    let rows = sqlx::query(
        "SELECT t.info_hash, t.name, t.size, t.seed_count, t.peer_count, t.announced_at, t.source, \
         c.content_type, c.resolution \
         FROM torrents t LEFT JOIN torrent_content c ON t.info_hash = c.info_hash \
         WHERE t.announced_at IS NOT NULL \
         ORDER BY t.announced_at DESC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(&state.pool)
    .await
    .map_err(db_err)?;

    let items: Vec<serde_json::Value> = rows.iter().map(|r| serde_json::json!({
        "info_hash": r.get::<String, _>("info_hash"),
        "name": r.get::<Option<String>, _>("name"),
        "size": r.get::<Option<i64>, _>("size"),
        "content_type": r.get::<Option<String>, _>("content_type"),
        "resolution": r.get::<Option<String>, _>("resolution"),
        "seed_count": r.get::<i32, _>("seed_count"),
        "peer_count": r.get::<i32, _>("peer_count"),
        "announced_at": r.get::<Option<chrono::DateTime<Utc>>, _>("announced_at").map(|d| d.to_rfc3339()),
        "source": r.get::<String, _>("source"),
    })).collect();

    Ok(Json(serde_json::json!({ "results": items })))
}

// --- Scraper status ---

async fn get_scraper_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let rows = sqlx::query(
        "SELECT source, COUNT(*) as cnt FROM torrents WHERE source LIKE 'api:%' OR source LIKE 'web:%' OR source = 'upload' \
         GROUP BY source ORDER BY cnt DESC"
    )
    .fetch_all(&state.pool)
    .await
    .map_err(db_err)?;

    let source_counts: Vec<serde_json::Value> = rows
        .iter()
        .map(|r| {
            serde_json::json!({
                "source": r.get::<String, _>("source"),
                "count": r.get::<i64, _>("cnt"),
            })
        })
        .collect();

    Ok(Json(serde_json::json!({
        "running": false,
        "enabled": false,
        "source_counts": source_counts,
    })))
}

// --- Announcer status ---

async fn get_announcer_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, String)> {
    let pool = &state.pool;
    let announced_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM torrents WHERE announced_at IS NOT NULL")
            .fetch_one(pool)
            .await
            .map_err(db_err)?;
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM torrents WHERE announced_at IS NULL AND name IS NOT NULL AND no_peers IS NOT TRUE"
    ).fetch_one(pool).await.map_err(db_err)?;

    // Recency windows for the UI's Worker Status panel.
    let validated_24h: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM torrents WHERE announced_at > NOW() - INTERVAL '24 hours'",
    )
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    let validated_7d: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM torrents WHERE announced_at > NOW() - INTERVAL '7 days'",
    )
    .fetch_one(pool)
    .await
    .map_err(db_err)?;
    let oldest_validation: Option<chrono::DateTime<Utc>> =
        sqlx::query_scalar("SELECT MIN(announced_at) FROM torrents WHERE announced_at IS NOT NULL")
            .fetch_one(pool)
            .await
            .map_err(db_err)?;

    let uptime_seconds = state.started_at.elapsed().as_secs() as i64;

    // Session announces: torrents whose announced_at falls within this process's
    // lifetime. Approximate but DB-only; avoids threading a live counter through.
    let session_cutoff = Utc::now() - chrono::Duration::seconds(uptime_seconds);
    let total_announced_session: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM torrents WHERE announced_at >= $1")
            .bind(session_cutoff)
            .fetch_one(pool)
            .await
            .map_err(db_err)?;

    let running =
        state.settings.workers.iter().any(|w| w == "announcer") && state.settings.announcer_enabled;

    Ok(Json(serde_json::json!({
        "running": running,
        "enabled": state.settings.announcer_enabled,
        "pool_size": state.settings.announcer_pool_size,
        "pool_active": 0,
        "pool_settled": 0,
        "announced_count": announced_count,
        "pending_announce_count": pending,
        "validated_24h": validated_24h,
        "validated_7d": validated_7d,
        "oldest_validation": oldest_validation.map(|d| d.to_rfc3339()),
        "uptime_seconds": uptime_seconds,
        "total_announced_session": total_announced_session,
    })))
}

// --- Helpers ---

#[derive(Debug, Deserialize)]
pub struct LimitParam {
    limit: Option<i64>,
}

fn db_err(e: sqlx::Error) -> (axum::http::StatusCode, String) {
    tracing::error!(error = %e, "database error");
    (axum::http::StatusCode::INTERNAL_SERVER_ERROR, e.to_string())
}

pub fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/stats", get(get_stats))
        .route("/trending", get(get_trending))
        .route("/comments/recent", get(get_recent_comments))
        .route("/dht/status", get(get_dht_status))
        .route("/recent", get(get_recent))
        .route("/announced/recent", get(get_recently_announced))
        .route("/scraper/status", get(get_scraper_status))
        .route("/announcer/status", get(get_announcer_status))
}
