# Indexarr v0.3.3

## Summary

Indexarr v0.3.3 delivers major DHT/BEP 9 resolver throughput and PostgreSQL
stability improvements, uplifts the Rust toolchain to 1.100.1 (MSRV 1.100),
and resolves all open Rust and UI security advisories.

## DHT, Resolver & Database Stability

- Try DHT peers before falling back to trackers, bound TCP connect and tracker
  waits, and cap unreachable BEP 51 retries.
- Track one-time startup data migrations in `schema_data_migrations` so
  backfills no longer re-run on every restart.
- Order batch updates by `info_hash`, batch peer-refresher writes, eliminate
  background full-table scans, and un-starve retries.
- Strip embedded NUL bytes from torrent names, file paths, and error strings
  before persisting to PostgreSQL.
- Mark dead/peerless torrents as `no_peers`, cap claim batch size, cache stats
  in `AppState`, reuse the TLS client, and rotate logs.
- Close idle sync connections, survive fd exhaustion, ignore self/local sync
  peers, and reject placeholder torrent names in merge and export.

## Toolchain & Security

- Uplifted Rust toolchain to `1.100.1` with declared `rust-version = "1.100"`
  floor across the workspace; replaced `once_cell::sync::Lazy` with
  `std::sync::LazyLock` and cleaned up Cargo 1.100 manifest warnings.
- Updated `rustls` to `0.23.48` and migrated `indexarr-xmpp` to `tokio-xmpp`
  `6.0.0` (`hickory-resolver` / `hickory-proto` `0.26.4`), resolving all 6
  Dependabot alerts.
- Bumped vulnerable UI npm dependencies (`vite`, `vue`, `postcss`, `nanoid`,
  `source-map-js`) to clear `npm audit`.

## Windows Installer

- Default the Windows service to sync-only mode while preserving existing
  worker settings on upgrade.

## Validation

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets --locked -- -D warnings`
- `cargo test --workspace --locked`
- `cargo test --workspace --doc --locked`
- `bash ci/migration-policy.sh`
