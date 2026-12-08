//! Tracker-driven peer discovery — announces against a curated list of
//! popular public BitTorrent trackers (HTTP + UDP) to harvest peer
//! addresses for a given info_hash.
//!
//! Used by `MetadataResolver` as a complement to DHT-based peer discovery:
//! many DHT-discovered peers are stale or don't carry metadata, but
//! tracker-discovered peers are typically active seeders/leechers more
//! likely to share the info dict.
//!
//! Layered on `librtbit-tracker-comms::TrackerComms::start`, which returns
//! a stream of peer `SocketAddr`s and handles HTTP/UDP transport, retries,
//! and per-tracker `interval` honoring internally.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use librtbit_core::hash_id::Id20;
use tokio_util::sync::CancellationToken;
use tracker_comms::{TorrentStatsProvider, TrackerComms, TrackerCommsStats, UdpTrackerClient};
use url::Url;

/// Curated public-tracker list — the most reliable open trackers as of
/// 2026-04. Subset of ngosang/trackerslist's "best" tier; UDP first because
/// they're cheaper (no TCP handshake) and most public trackers are UDP-only
/// these days.
///
/// Override at runtime via [`TrackerDiscovery::with_trackers`] if you want
/// to add private trackers or trim the list.
pub const POPULAR_PUBLIC_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://exodus.desync.com:6969/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://tracker.openbittorrent.com:6969/announce",
    "udp://tracker.dler.org:6969/announce",
    "udp://opentracker.i2p.rocks:6969/announce",
    "udp://explodie.org:6969/announce",
    "http://tracker.openbittorrent.com:80/announce",
];

/// "I have nothing, am downloading nothing" — the announce stats we send.
/// We're an indexer, not a participant, so we always advertise zero.
struct ZeroStats;
impl TorrentStatsProvider for ZeroStats {
    fn get(&self) -> TrackerCommsStats {
        TrackerCommsStats::default()
    }
}

const QUIESCENCE_AFTER_FIRST_PEER: Duration = Duration::from_millis(350);
const MAX_DISCOVERED_PEERS: usize = 32;
const UDP_DNS_CACHE_TTL: Duration = Duration::from_secs(15 * 60);
const UDP_DNS_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

async fn collect_bounded_peers<S>(
    mut stream: S,
    timeout: Duration,
    quiescence: Duration,
    max_peers: usize,
) -> Vec<SocketAddr>
where
    S: futures::Stream<Item = SocketAddr> + Unpin,
{
    let mut peers: HashSet<SocketAddr> = HashSet::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let wait_until = if peers.is_empty() {
            deadline
        } else {
            (tokio::time::Instant::now() + quiescence).min(deadline)
        };
        match tokio::time::timeout_at(wait_until, stream.next()).await {
            Ok(Some(addr)) => {
                if addr.port() == 0 || addr.ip().is_unspecified() {
                    continue;
                }
                peers.insert(addr);
                if peers.len() >= max_peers {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    peers.into_iter().collect()
}

/// Process-wide tracker discovery client. Holds a single `UdpTrackerClient`
/// (one UDP socket, shared across all info_hashes) and a single
/// `reqwest::Client` for HTTP trackers.
pub struct TrackerDiscovery {
    udp_client: UdpTrackerClient,
    reqwest_client: reqwest::Client,
    peer_id: Id20,
    /// Port we advertise to trackers. Trackers refuse `port=0`, so this
    /// must be set to something non-zero — using our DHT base port is fine
    /// (it's the address we'd want peers to connect to anyway, not that
    /// peers ever do for an indexer).
    announce_port: u16,
    trackers: HashSet<Url>,
    resolved_cache: tokio::sync::RwLock<Option<(std::time::Instant, HashSet<Url>)>>,
}

impl TrackerDiscovery {
    pub async fn new(
        cancel: CancellationToken,
        peer_id: Id20,
        announce_port: u16,
    ) -> anyhow::Result<Self> {
        let udp_client = UdpTrackerClient::new(cancel, None).await?;
        let reqwest_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        let trackers = POPULAR_PUBLIC_TRACKERS
            .iter()
            .filter_map(|s| Url::parse(s).ok())
            .collect();
        Ok(Self {
            udp_client,
            reqwest_client,
            peer_id,
            announce_port,
            trackers,
            resolved_cache: tokio::sync::RwLock::new(None),
        })
    }

    /// Replace the default tracker list. Pass an empty iterator to disable
    /// tracker discovery (the resolver falls back to DHT-only).
    pub fn with_trackers<I, S>(&mut self, trackers: I)
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.trackers = trackers
            .into_iter()
            .filter_map(|s| Url::parse(s.as_ref()).ok())
            .collect();
        *self.resolved_cache.get_mut() = None;
    }

    /// Return whether at least one tracker URL is configured.
    pub fn has_trackers(&self) -> bool {
        !self.trackers.is_empty()
    }

    async fn resolved_trackers(&self) -> HashSet<Url> {
        {
            let guard = self.resolved_cache.read().await;
            if let Some((cached_at, cached)) = guard.as_ref()
                && cached_at.elapsed() < UDP_DNS_CACHE_TTL
            {
                return cached.clone();
            }
        }

        let mut guard = self.resolved_cache.write().await;
        if let Some((cached_at, cached)) = guard.as_ref()
            && cached_at.elapsed() < UDP_DNS_CACHE_TTL
        {
            return cached.clone();
        }

        let resolved: HashSet<Url> =
            futures::future::join_all(self.trackers.iter().map(resolve_udp_tracker_url))
                .await
                .into_iter()
                .collect();
        let has_udp_domain = self
            .trackers
            .iter()
            .any(|u| u.scheme() == "udp" && matches!(u.host(), Some(url::Host::Domain(_))));
        let has_udp_ip = resolved.iter().any(|u| {
            u.scheme() == "udp" && matches!(u.host(), Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)))
        });
        if !has_udp_domain || has_udp_ip {
            *guard = Some((std::time::Instant::now(), resolved.clone()));
        }
        resolved
    }

    /// Announce against every configured tracker for `info_hash`, collect
    /// peer addresses for up to `timeout` (exiting early once initial peers
    /// arrive and the stream goes quiescent), and return the deduped set.
    ///
    /// `TrackerComms::start` returns a long-lived stream that re-announces
    /// at each tracker's stated interval. Polling with a short quiescence
    /// window captures fast UDP tracker replies without waiting out the
    /// full deadline, then drops the stream to cancel cleanly.
    pub async fn discover_peers(&self, info_hash: Id20, timeout: Duration) -> Vec<SocketAddr> {
        if self.trackers.is_empty() {
            return Vec::new();
        }

        let trackers = self.resolved_trackers().await;
        let stream = TrackerComms::start(
            info_hash,
            self.peer_id,
            trackers,
            Box::new(ZeroStats),
            None, // honor the tracker's stated interval (we drop stream before reannounce)
            self.announce_port,
            self.reqwest_client.clone(),
            Some(self.udp_client.clone()),
            None, // per-tracker status registry is not needed for one-shot discovery
        );
        let Some(stream) = stream else {
            return Vec::new();
        };

        collect_bounded_peers(
            stream,
            timeout,
            QUIESCENCE_AFTER_FIRST_PEER,
            MAX_DISCOVERED_PEERS,
        )
        .await
    }
}

/// Resolve `udp://` tracker hostnames once per cache TTL so `TrackerComms`
/// receives IP-literal URLs and does not flood DNS on every info-hash announce.
async fn resolve_udp_tracker_url(url: &Url) -> Url {
    if url.scheme() != "udp" {
        return url.clone();
    }
    let Some(url::Host::Domain(domain)) = url.host() else {
        return url.clone();
    };
    let port = url.port().unwrap_or(80);
    let Ok(Ok(addrs)) = tokio::time::timeout(
        UDP_DNS_LOOKUP_TIMEOUT,
        tokio::net::lookup_host((domain, port)),
    )
    .await
    else {
        return url.clone();
    };
    let mut v4 = None;
    let mut v6 = None;
    for addr in addrs {
        match (v4, v6, addr.ip()) {
            (None, _, std::net::IpAddr::V4(ip)) => v4 = Some(std::net::IpAddr::V4(ip)),
            (_, None, std::net::IpAddr::V6(ip)) => v6 = Some(std::net::IpAddr::V6(ip)),
            _ => {}
        }
    }
    let Some(ip) = v4.or(v6) else {
        return url.clone();
    };
    let mut resolved = url.clone();
    if resolved.set_ip_host(ip).is_err() {
        return url.clone();
    }
    resolved
}

/// Convenience alias — most consumers want a shared instance behind `Arc`.
pub type SharedTrackerDiscovery = Arc<TrackerDiscovery>;

#[cfg(test)]
mod tests {
    use super::{collect_bounded_peers, resolve_udp_tracker_url};
    use futures::StreamExt;
    use futures::stream;
    use std::net::SocketAddr;
    use std::time::{Duration, Instant};
    use url::Url;

    #[tokio::test]
    async fn returns_after_quiescence_instead_of_waiting_full_timeout() {
        let valid_a: SocketAddr = "203.0.113.10:51413".parse().unwrap();
        let valid_b: SocketAddr = "203.0.113.11:6881".parse().unwrap();
        let unspec: SocketAddr = "0.0.0.0:6881".parse().unwrap();
        let zero_port: SocketAddr = "203.0.113.12:0".parse().unwrap();

        let peer_stream =
            stream::iter([unspec, valid_a, zero_port, valid_b, valid_a]).chain(stream::pending());

        let started = Instant::now();
        let peers = collect_bounded_peers(
            peer_stream,
            Duration::from_secs(5),
            Duration::from_millis(30),
            32,
        )
        .await;
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_millis(500),
            "expected early exit after quiescence, took {elapsed:?}"
        );
        assert_eq!(peers.len(), 2);
        assert!(peers.contains(&valid_a));
        assert!(peers.contains(&valid_b));
    }

    #[tokio::test]
    async fn empty_pending_stream_honors_overall_timeout() {
        let started = Instant::now();
        let peers = collect_bounded_peers(
            stream::pending::<SocketAddr>(),
            Duration::from_millis(40),
            Duration::from_millis(10),
            32,
        )
        .await;
        assert!(peers.is_empty());
        assert!(started.elapsed() >= Duration::from_millis(30));
    }

    #[tokio::test]
    async fn resolve_udp_tracker_url_keeps_http_and_ip_urls_unchanged() {
        let http_url = Url::parse("http://tracker.openbittorrent.com:80/announce").unwrap();
        assert_eq!(resolve_udp_tracker_url(&http_url).await, http_url);

        let ip_url = Url::parse("udp://198.51.100.10:6969/announce").unwrap();
        assert_eq!(resolve_udp_tracker_url(&ip_url).await, ip_url);
    }

    #[tokio::test]
    async fn resolve_udp_tracker_url_rewrites_localhost_udp_to_ip() {
        let local_url = Url::parse("udp://localhost:6969/announce").unwrap();
        let resolved = resolve_udp_tracker_url(&local_url).await;
        assert_eq!(resolved.scheme(), "udp");
        assert_eq!(resolved.port(), Some(6969));
        assert_eq!(resolved.path(), "/announce");
        assert!(matches!(
            resolved.host(),
            Some(url::Host::Ipv4(_) | url::Host::Ipv6(_))
        ));
    }
}
