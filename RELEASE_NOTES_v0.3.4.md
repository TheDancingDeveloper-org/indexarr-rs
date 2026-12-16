# Indexarr v0.3.4

## Summary

Indexarr v0.3.4 raises BEP 9 resolver throughput and adds outage detection that no longer misfires on dead batches. See [CHANGELOG.md](CHANGELOG.md) for details.


### Changed

- Resolver: separate BEP 3/10 handshake and piece-idle timeouts, piece and batch
  pipelining (batch size raised to 128), a fast connect timeout, a bad-peer
  cache, and batched BEP 15 UDP tracker scrapes to raise metadata throughput.
- Resolver and DHT: an outage circuit breaker verified with a tracker probe,
  cached UDP tracker DNS, smoother `discover_peers` bursts and a softer initial
  outage backoff.
- Default resolver concurrency and peer timeout raised to keep up with BEP 51
  discovery on a default four-instance setup.
- CI: Cargo and UI jobs run on the `rust-unpriv` runners and light policy jobs
  on `ci-small`; the release-assets workflow no longer uses `sudo`.

### Fixed

- Resolver: a batch where every hash is dead is no longer treated as a network
  outage unless UDP trackers were actually queried, so dead hashes still count
  their resolve attempts.
- Windows installer: the service runs sync-only by default. It no longer starts
  the DHT crawler, resolver, or announcer on the machine's public address
  (`--all` dropped from the service command line; the worker set comes from
  `INDEXARR_WORKERS` in `.env`, defaulting to `http_server,sync`). An existing
  `INDEXARR_WORKERS` line is kept on upgrade, so an opted-in crawl setting
  survives reinstalls. Originally PR #14.
