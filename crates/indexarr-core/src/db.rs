use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::config::Settings;

/// Scale PostgreSQL pool capacity with resolver concurrency while keeping connections bounded.
pub fn pool_max_connections(resolve_workers: u32) -> u32 {
    (resolve_workers / 6).clamp(30, 80)
}

/// Initialize the PostgreSQL connection pool and run migrations.
pub async fn init_db(settings: &Settings) -> Result<PgPool, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(pool_max_connections(settings.resolve_workers))
        .min_connections(2)
        .acquire_timeout(std::time::Duration::from_secs(15))
        .connect(&settings.effective_db_url())
        .await?;

    run_migrations(&pool).await?;

    Ok(pool)
}

async fn is_data_migration_applied(pool: &PgPool, name: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM schema_data_migrations WHERE name = $1)")
        .bind(name)
        .fetch_one(pool)
        .await
}

async fn mark_data_migration_applied(pool: &PgPool, name: &str) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO schema_data_migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
    )
    .bind(name)
    .execute(pool)
    .await?;
    Ok(())
}

async fn run_migrations(pool: &PgPool) -> Result<(), sqlx::Error> {
    // Create tables
    sqlx::raw_sql(SCHEMA_SQL).execute(pool).await?;

    // Classifier output is extensible and must not make an otherwise valid
    // metadata fetch fail merely because a label outgrows an early schema
    // estimate. TEXT also makes upgrades safe for existing installations.
    sqlx::raw_sql(
        "ALTER TABLE torrent_files ALTER COLUMN extension TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN hdr TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN audio_codec TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN audio_channels TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN edition TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN bit_depth TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN network TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN platform TYPE TEXT; \
         ALTER TABLE torrent_content ALTER COLUMN music_format TYPE TEXT;",
    )
    .execute(pool)
    .await?;

    // A pre-0.3 resolver could mark locally fetched metadata as resolved
    // before every file and classification row had been stored. Requeue only
    // locally resolved sources that are missing classification; synced and
    // imported historical rows intentionally may not have local content data.
    const MIGRATION_REQUEUE_INCOMPLETE: &str = "requeue_incomplete_local_resolutions_v1";
    if !is_data_migration_applied(pool, MIGRATION_REQUEUE_INCOMPLETE).await? {
        let mut incomplete: Vec<String> = sqlx::query_scalar(
            "SELECT t.info_hash FROM torrents t \
             WHERE t.source IN ('bep51', 'upload') \
               AND t.resolved_at IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM torrent_content c WHERE c.info_hash = t.info_hash)",
        )
        .fetch_all(pool)
        .await?;
        incomplete.sort();
        incomplete.dedup();
        if !incomplete.is_empty() {
            for chunk in incomplete.chunks(10_000) {
                sqlx::query(
                    "WITH removed_files AS ( \
                         DELETE FROM torrent_files f \
                         USING UNNEST($1::text[]) AS u(info_hash) \
                         WHERE f.info_hash = u.info_hash \
                     ) \
                     UPDATE torrents t SET resolved_at = NULL, retry_after = NULL, priority = TRUE \
                     FROM UNNEST($1::text[]) AS u(info_hash) \
                     WHERE t.info_hash = u.info_hash",
                )
                .bind(chunk)
                .execute(pool)
                .await?;
            }
            tracing::info!(
                rows = incomplete.len(),
                "requeued incomplete local metadata resolutions"
            );
        }
        mark_data_migration_applied(pool, MIGRATION_REQUEUE_INCOMPLETE).await?;
    }

    // Versions before the issue #3 fix inserted random get_peers lookup
    // targets as if they were observed info-hashes. The get_peers source was
    // exclusive to that broken crawler path, so unresolved rows from it are
    // not valid discoveries and only cause guaranteed BEP 9 failures.
    const MIGRATION_REMOVE_GET_PEERS: &str = "remove_invalid_get_peers_targets_v1";
    if !is_data_migration_applied(pool, MIGRATION_REMOVE_GET_PEERS).await? {
        let removed =
            sqlx::query("DELETE FROM torrents WHERE source = 'get_peers' AND resolved_at IS NULL")
                .execute(pool)
                .await?
                .rows_affected();
        if removed > 0 {
            tracing::info!(rows = removed, "removed invalid random get_peers targets");
        }
        mark_data_migration_applied(pool, MIGRATION_REMOVE_GET_PEERS).await?;
    }

    // Set up full-text search trigger (PostgreSQL only)
    sqlx::raw_sql(SEARCH_VECTOR_TRIGGER_SQL)
        .execute(pool)
        .await?;

    // Sync deltas previously stored JSON `null` (`'null'::jsonb`) in `trackers`,
    // which causes `jsonb_array_length(trackers)` to fail with "cannot get array
    // length of a scalar". Normalize those rows to SQL NULL.
    const MIGRATION_NORMALIZE_TRACKERS: &str = "normalize_non_array_jsonb_trackers_v1";
    if !is_data_migration_applied(pool, MIGRATION_NORMALIZE_TRACKERS).await? {
        let normalized_trackers = sqlx::query(
            "UPDATE torrents SET trackers = NULL \
             WHERE trackers IS NOT NULL AND jsonb_typeof(trackers) != 'array'",
        )
        .execute(pool)
        .await?
        .rows_affected();
        if normalized_trackers > 0 {
            tracing::info!(
                rows = normalized_trackers,
                "normalized non-array jsonb trackers to NULL"
            );
        }
        mark_data_migration_applied(pool, MIGRATION_NORMALIZE_TRACKERS).await?;
    }

    // Mark historical peerless BEP 51 samples as `no_peers` so the resolver
    // stops churning on dead swarms and can drain the active queue.
    const MIGRATION_MARK_PEERLESS_BEP51: &str = "mark_historical_peerless_bep51_no_peers_v1";
    if !is_data_migration_applied(pool, MIGRATION_MARK_PEERLESS_BEP51).await? {
        let marked_dead = sqlx::query(
            "UPDATE torrents t \
             SET no_peers = TRUE, retry_after = NULL \
             WHERE t.resolved_at IS NULL \
               AND t.no_peers IS NOT TRUE \
               AND t.source = 'bep51' \
               AND EXISTS ( \
                   SELECT 1 FROM resolver_attempt_events e \
                   WHERE e.info_hash = t.info_hash \
                     AND NOT e.success \
                     AND e.candidate_peers = 0 \
               )",
        )
        .execute(pool)
        .await?
        .rows_affected();
        if marked_dead > 0 {
            tracing::info!(
                rows = marked_dead,
                "marked peerless unresolved bep51 hashes as no_peers"
            );
        }
        mark_data_migration_applied(pool, MIGRATION_MARK_PEERLESS_BEP51).await?;
    }

    sqlx::raw_sql(
        "DROP INDEX IF EXISTS idx_torrents_claim_retry_lane; \
         DROP INDEX IF EXISTS idx_torrents_sync_export; \
         DROP INDEX IF EXISTS idx_torrents_unresolved; \
         DROP INDEX IF EXISTS idx_torrents_unannounced;",
    )
    .execute(pool)
    .await?;

    // Backfill any rows missing search_vector
    const MIGRATION_BACKFILL_SEARCH_VECTOR: &str = "backfill_torrents_search_vector_v1";
    if !is_data_migration_applied(pool, MIGRATION_BACKFILL_SEARCH_VECTOR).await? {
        let result = sqlx::raw_sql(BACKFILL_SEARCH_VECTOR_SQL)
            .execute(pool)
            .await?;
        if result.rows_affected() > 0 {
            tracing::info!(
                rows = result.rows_affected(),
                "backfilled search_vector for existing torrents"
            );
        }
        mark_data_migration_applied(pool, MIGRATION_BACKFILL_SEARCH_VECTOR).await?;
    }

    Ok(())
}

const SCHEMA_SQL: &str = r#"
-- Torrents
CREATE TABLE IF NOT EXISTS torrents (
    info_hash       VARCHAR(40) PRIMARY KEY,
    name            TEXT,
    size            BIGINT,
    piece_length    INTEGER,
    piece_count     INTEGER,
    private         BOOLEAN NOT NULL DEFAULT FALSE,
    source          VARCHAR(20) NOT NULL DEFAULT 'sample',
    discovered_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ,
    resolve_attempts INTEGER NOT NULL DEFAULT 0,
    no_peers        BOOLEAN NOT NULL DEFAULT FALSE,
    announce_miss   INTEGER NOT NULL DEFAULT 0,
    retry_after     TIMESTAMPTZ,
    observations    INTEGER NOT NULL DEFAULT 1,
    priority        BOOLEAN NOT NULL DEFAULT FALSE,
    seed_count      INTEGER NOT NULL DEFAULT 0,
    peer_count      INTEGER NOT NULL DEFAULT 0,
    scraped_at      TIMESTAMPTZ,
    trackers        JSONB,
    announced_at    TIMESTAMPTZ,
    nfo             TEXT,
    search_vector   TSVECTOR,
    epoch           INTEGER NOT NULL DEFAULT 1,
    contributor_id  VARCHAR(20),
    sync_sequence   BIGINT
);

CREATE INDEX IF NOT EXISTS idx_torrents_discovered ON torrents (discovered_at);
CREATE INDEX IF NOT EXISTS idx_torrents_resolved ON torrents (resolved_at);
CREATE INDEX IF NOT EXISTS idx_torrents_source ON torrents (source);
CREATE INDEX IF NOT EXISTS idx_torrents_search ON torrents USING gin (search_vector);
CREATE INDEX IF NOT EXISTS idx_torrents_sync_sequence ON torrents (sync_sequence);
CREATE INDEX IF NOT EXISTS idx_torrents_seed_count ON torrents (seed_count DESC) WHERE seed_count > 0;
CREATE INDEX IF NOT EXISTS idx_torrents_peer_count ON torrents (peer_count DESC) WHERE peer_count > 0;
CREATE INDEX IF NOT EXISTS idx_torrents_size ON torrents (size) WHERE size IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_torrents_private ON torrents (private) WHERE private IS TRUE;
CREATE INDEX IF NOT EXISTS idx_torrents_no_peers ON torrents (no_peers) WHERE no_peers IS TRUE;
CREATE INDEX IF NOT EXISTS idx_torrents_claim_new_bep51 ON torrents (observations DESC, discovered_at DESC) WHERE resolved_at IS NULL AND no_peers IS NOT TRUE AND source = 'bep51' AND resolve_attempts = 0;
CREATE INDEX IF NOT EXISTS idx_torrents_claim_active ON torrents (resolve_attempts ASC, observations DESC, discovered_at DESC) WHERE resolved_at IS NULL AND no_peers IS NOT TRUE;
CREATE INDEX IF NOT EXISTS idx_torrents_claim_retry_desc ON torrents ((CASE WHEN source = 'announce' THEN 0 ELSE 1 END) ASC, resolve_attempts DESC, observations DESC, discovered_at DESC) WHERE resolved_at IS NULL AND no_peers IS NOT TRUE AND source != 'upload' AND (source != 'bep51' OR resolve_attempts > 0);
CREATE INDEX IF NOT EXISTS idx_torrents_announced_at ON torrents (announced_at DESC) WHERE announced_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_torrents_announcer_candidates ON torrents (announced_at ASC NULLS FIRST) WHERE name IS NOT NULL AND no_peers IS NOT TRUE;
CREATE INDEX IF NOT EXISTS idx_torrents_sync_export_ready ON torrents (resolved_at ASC) WHERE resolved_at IS NOT NULL AND seed_count >= 1 AND sync_sequence IS NULL AND name IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_torrents_peer_refresh_queue ON torrents ((CASE WHEN trackers IS NULL OR jsonb_typeof(trackers) != 'array' OR jsonb_array_length(trackers) = 0 THEN 0 ELSE 1 END) ASC, scraped_at ASC NULLS FIRST, announced_at ASC NULLS FIRST) WHERE resolved_at IS NOT NULL AND no_peers IS NOT TRUE;

-- Resolver attempt telemetry. Retained for 24 hours by the resolver worker.
CREATE TABLE IF NOT EXISTS resolver_attempt_events (
    id              BIGSERIAL PRIMARY KEY,
    info_hash       VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    source          VARCHAR(20) NOT NULL,
    attempt         INTEGER NOT NULL,
    success         BOOLEAN NOT NULL,
    candidate_peers INTEGER NOT NULL DEFAULT 0,
    connect_fail    INTEGER NOT NULL DEFAULT 0,
    no_bep10        INTEGER NOT NULL DEFAULT 0,
    timeout_fail    INTEGER NOT NULL DEFAULT 0,
    other_fail      INTEGER NOT NULL DEFAULT 0,
    duration_ms     BIGINT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_resolver_events_created ON resolver_attempt_events (created_at);
CREATE INDEX IF NOT EXISTS idx_resolver_events_source_created ON resolver_attempt_events (source, created_at);

-- Torrent files
CREATE TABLE IF NOT EXISTS torrent_files (
    id          SERIAL PRIMARY KEY,
    info_hash   VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    path        TEXT NOT NULL,
    size        BIGINT NOT NULL,
    extension   TEXT
);

CREATE INDEX IF NOT EXISTS idx_files_info_hash ON torrent_files (info_hash);
CREATE INDEX IF NOT EXISTS idx_files_extension ON torrent_files (extension);

-- Torrent content (parsed metadata)
CREATE TABLE IF NOT EXISTS torrent_content (
    info_hash           VARCHAR(40) PRIMARY KEY REFERENCES torrents(info_hash) ON DELETE CASCADE,
    content_type        TEXT,
    title               TEXT,
    year                INTEGER,
    season              INTEGER,
    episode             INTEGER,
    episode_title       TEXT,
    "group"             VARCHAR(100),
    language            VARCHAR(50),
    resolution          TEXT,
    codec               TEXT,
    video_source        TEXT,
    modifier            TEXT,
    is_3d               BOOLEAN NOT NULL DEFAULT FALSE,
    hdr                 TEXT,
    audio_codec         TEXT,
    audio_channels      TEXT,
    edition             TEXT,
    bit_depth           TEXT,
    network             TEXT,
    quality_score       INTEGER,
    is_dubbed           BOOLEAN NOT NULL DEFAULT FALSE,
    is_complete         BOOLEAN NOT NULL DEFAULT FALSE,
    is_remastered       BOOLEAN NOT NULL DEFAULT FALSE,
    is_scene            BOOLEAN NOT NULL DEFAULT FALSE,
    is_proper           BOOLEAN NOT NULL DEFAULT FALSE,
    is_repack           BOOLEAN NOT NULL DEFAULT FALSE,
    platform            TEXT,
    has_subtitles       BOOLEAN NOT NULL DEFAULT FALSE,
    is_anime            BOOLEAN NOT NULL DEFAULT FALSE,
    music_format        TEXT,
    tmdb_id             INTEGER,
    imdb_id             VARCHAR(20),
    tmdb_data           JSONB,
    classified_at       TIMESTAMPTZ,
    classifier_version  VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_content_type ON torrent_content (content_type);
CREATE INDEX IF NOT EXISTS idx_content_title ON torrent_content (title);
CREATE INDEX IF NOT EXISTS idx_content_year ON torrent_content (year);
CREATE INDEX IF NOT EXISTS idx_content_resolution ON torrent_content (resolution);
CREATE INDEX IF NOT EXISTS idx_content_codec ON torrent_content (codec);
CREATE INDEX IF NOT EXISTS idx_content_source ON torrent_content (video_source);
CREATE INDEX IF NOT EXISTS idx_content_tmdb ON torrent_content (tmdb_id);
CREATE INDEX IF NOT EXISTS idx_content_imdb ON torrent_content (imdb_id);
CREATE INDEX IF NOT EXISTS idx_content_season_episode ON torrent_content (season, episode);
CREATE INDEX IF NOT EXISTS idx_content_platform ON torrent_content (platform);
CREATE INDEX IF NOT EXISTS idx_content_audio_codec ON torrent_content (audio_codec);
CREATE INDEX IF NOT EXISTS idx_content_language ON torrent_content (language);
CREATE INDEX IF NOT EXISTS idx_content_quality_score ON torrent_content (quality_score);
CREATE INDEX IF NOT EXISTS idx_content_network ON torrent_content (network);
CREATE INDEX IF NOT EXISTS idx_content_edition ON torrent_content (edition);

-- Tags
CREATE TABLE IF NOT EXISTS torrent_tags (
    id          SERIAL PRIMARY KEY,
    info_hash   VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    tag         VARCHAR(100) NOT NULL,
    source      VARCHAR(20) NOT NULL DEFAULT 'classifier'
);

CREATE INDEX IF NOT EXISTS idx_tags_info_hash ON torrent_tags (info_hash);
CREATE INDEX IF NOT EXISTS idx_tags_tag ON torrent_tags (tag);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tags_unique ON torrent_tags (info_hash, tag);

-- TMDB cache
CREATE TABLE IF NOT EXISTS tmdb_cache (
    id          SERIAL PRIMARY KEY,
    tmdb_id     INTEGER NOT NULL,
    media_type  VARCHAR(10) NOT NULL,
    data        JSONB NOT NULL,
    fetched_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tmdb_cache_lookup ON tmdb_cache (tmdb_id, media_type);

-- Sync state
CREATE TABLE IF NOT EXISTS sync_state (
    id              SERIAL PRIMARY KEY,
    peer_id         VARCHAR(64) NOT NULL UNIQUE,
    last_sync_at    TIMESTAMPTZ,
    last_sequence   BIGINT NOT NULL DEFAULT 0,
    peer_url        TEXT,
    first_seen      TIMESTAMPTZ,
    fail_count      INTEGER NOT NULL DEFAULT 0,
    reputation      DOUBLE PRECISION NOT NULL DEFAULT 100.0,
    source          VARCHAR(20) NOT NULL DEFAULT 'dht'
);

CREATE INDEX IF NOT EXISTS idx_sync_state_source ON sync_state (source);
CREATE INDEX IF NOT EXISTS idx_sync_state_health ON sync_state (fail_count, last_sync_at);

-- Content bans
CREATE TABLE IF NOT EXISTS content_bans (
    id          SERIAL PRIMARY KEY,
    pattern     TEXT NOT NULL,
    ban_type    VARCHAR(20) NOT NULL,
    reason      TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    active      BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE INDEX IF NOT EXISTS idx_content_ban_active ON content_bans (active) WHERE active IS TRUE;

-- Comments
CREATE TABLE IF NOT EXISTS torrent_comments (
    id          SERIAL PRIMARY KEY,
    info_hash   VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    parent_id   INTEGER REFERENCES torrent_comments(id) ON DELETE CASCADE,
    nickname    VARCHAR(50) NOT NULL DEFAULT 'Anonymous',
    body        TEXT NOT NULL,
    fingerprint VARCHAR(64) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    edited_at   TIMESTAMPTZ,
    deleted     BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS idx_comments_info_hash ON torrent_comments (info_hash);
CREATE INDEX IF NOT EXISTS idx_comments_parent ON torrent_comments (parent_id);
CREATE INDEX IF NOT EXISTS idx_comments_created ON torrent_comments (created_at);
CREATE INDEX IF NOT EXISTS idx_comments_fingerprint ON torrent_comments (fingerprint);

-- Votes
CREATE TABLE IF NOT EXISTS torrent_votes (
    id          SERIAL PRIMARY KEY,
    info_hash   VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    fingerprint VARCHAR(64) NOT NULL,
    value       INTEGER NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_votes_info_hash ON torrent_votes (info_hash);
CREATE UNIQUE INDEX IF NOT EXISTS idx_votes_unique ON torrent_votes (info_hash, fingerprint);

-- Nuke suggestions
CREATE TABLE IF NOT EXISTS nuke_suggestions (
    id          SERIAL PRIMARY KEY,
    info_hash   VARCHAR(40) NOT NULL REFERENCES torrents(info_hash) ON DELETE CASCADE,
    fingerprint VARCHAR(64) NOT NULL,
    reason      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reviewed    BOOLEAN NOT NULL DEFAULT FALSE,
    reviewed_at TIMESTAMPTZ,
    outcome     VARCHAR(20)
);

CREATE INDEX IF NOT EXISTS idx_nuke_info_hash ON nuke_suggestions (info_hash);
CREATE UNIQUE INDEX IF NOT EXISTS idx_nuke_unique_per_ip ON nuke_suggestions (info_hash, fingerprint);
CREATE INDEX IF NOT EXISTS idx_nuke_reviewed ON nuke_suggestions (reviewed) WHERE reviewed IS FALSE;

-- Peer records (DHT-style: signed DeviceId → address announcements for rsSync)
CREATE TABLE IF NOT EXISTS peer_records (
    device_id   VARCHAR(64) PRIMARY KEY,
    addresses   JSONB NOT NULL,
    expiry      TIMESTAMPTZ NOT NULL,
    public_key  VARCHAR(100) NOT NULL,
    signature   VARCHAR(200) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_peer_records_expiry ON peer_records (expiry);

-- One-time data migrations executed on startup
CREATE TABLE IF NOT EXISTS schema_data_migrations (
    name        VARCHAR(100) PRIMARY KEY,
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
"#;

const SEARCH_VECTOR_TRIGGER_SQL: &str = r#"
DO $$
BEGIN
    CREATE OR REPLACE FUNCTION torrents_search_vector_update() RETURNS trigger AS $func$
    BEGIN
        NEW.search_vector := to_tsvector('english', coalesce(NEW.name, ''));
        RETURN NEW;
    END;
    $func$ LANGUAGE plpgsql;

    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger WHERE tgname = 'trg_torrents_search_vector'
    ) THEN
        CREATE TRIGGER trg_torrents_search_vector
            BEFORE INSERT OR UPDATE OF name ON torrents
            FOR EACH ROW
            EXECUTE FUNCTION torrents_search_vector_update();
    END IF;
END;
$$;
"#;

const BACKFILL_SEARCH_VECTOR_SQL: &str = r#"
UPDATE torrents
SET search_vector = to_tsvector('english', coalesce(name, ''))
WHERE search_vector IS NULL AND name IS NOT NULL;
"#;

#[cfg(test)]
mod tests {
    use super::pool_max_connections;

    #[test]
    fn pool_max_connections_scales_with_workers_within_bounds() {
        assert_eq!(pool_max_connections(20), 30);
        assert_eq!(pool_max_connections(128), 30);
        assert_eq!(pool_max_connections(384), 64);
        assert_eq!(pool_max_connections(1000), 80);
    }
}
