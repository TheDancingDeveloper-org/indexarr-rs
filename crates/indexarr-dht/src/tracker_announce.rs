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

use std::collections::{HashMap, HashSet};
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
const BEP15_PROTOCOL_ID: i64 = 0x417_2710_1980;
const BEP15_CONN_TTL: Duration = Duration::from_secs(50);
const BEP15_MAX_SCRAPE_HASHES: usize = 74;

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
    scrape_conns: tokio::sync::RwLock<HashMap<SocketAddr, (std::time::Instant, i64)>>,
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
            scrape_conns: tokio::sync::RwLock::new(HashMap::new()),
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
        self.scrape_conns.get_mut().clear();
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
                .flatten()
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
            return resolved;
        }
        self.trackers.clone()
    }

    async fn resolved_udp_addrs(&self) -> Vec<SocketAddr> {
        self.resolved_trackers()
            .await
            .into_iter()
            .filter(|u| u.scheme() == "udp")
            .filter_map(|u| {
                let port = u.port()?;
                match u.host()? {
                    url::Host::Ipv4(ip) => Some(SocketAddr::from((ip, port))),
                    url::Host::Ipv6(ip) => Some(SocketAddr::from((ip, port))),
                    url::Host::Domain(_) => None,
                }
            })
            .collect()
    }

    /// Batch-scrape info-hashes in chunks of up to 74 per BEP 15 UDP packet
    /// across all resolved trackers, returning aggregate `(seeders, leechers)`.
    pub async fn batch_scrape(&self, info_hashes: &[Id20], timeout: Duration) -> BatchScrapeResult {
        if self.trackers.is_empty() || info_hashes.is_empty() {
            return BatchScrapeResult::default();
        }
        let addrs = self.resolved_udp_addrs().await;
        if addrs.is_empty() {
            return BatchScrapeResult::default();
        }
        let queried_trackers = addrs.len();

        let futs = addrs.into_iter().flat_map(|addr| {
            info_hashes
                .chunks(BEP15_MAX_SCRAPE_HASHES)
                .map(move |chunk| async move {
                    self.scrape_single_tracker(addr, chunk, timeout)
                        .await
                        .map(|res| (addr, chunk, res))
                })
        });
        let results = futures::future::join_all(futs).await;

        let mut responding_addrs = HashSet::new();
        let mut summary = BatchScrapeResult {
            queried_trackers,
            ..BatchScrapeResult::default()
        };
        for (addr, chunk, res) in results.into_iter().flatten() {
            responding_addrs.insert(addr);
            for (i, (seeders, leechers)) in res.into_iter().enumerate() {
                let entry = summary.counts.entry(chunk[i]).or_insert((0, 0));
                entry.0 = entry.0.saturating_add(seeders);
                entry.1 = entry.1.saturating_add(leechers);
            }
        }
        summary.responding_trackers = responding_addrs.len();
        summary
    }

    async fn scrape_single_tracker(
        &self,
        addr: SocketAddr,
        hashes: &[Id20],
        timeout: Duration,
    ) -> Option<Vec<(u32, u32)>> {
        tokio::time::timeout(timeout, async {
            let bind_addr = if addr.is_ipv6() {
                "[::]:0"
            } else {
                "0.0.0.0:0"
            };
            let sock = tokio::net::UdpSocket::bind(bind_addr).await.ok()?;
            sock.connect(addr).await.ok()?;

            let cached_conn = {
                let guard = self.scrape_conns.read().await;
                guard
                    .get(&addr)
                    .and_then(|(ts, cid)| (ts.elapsed() < BEP15_CONN_TTL).then_some(*cid))
            };

            let conn_id = match cached_conn {
                Some(cid) => cid,
                None => {
                    let cid = bep15_connect(&sock).await?;
                    self.scrape_conns
                        .write()
                        .await
                        .insert(addr, (std::time::Instant::now(), cid));
                    cid
                }
            };

            let tid: u32 = rand::random();
            let req = encode_bep15_scrape_request(conn_id, tid, hashes);
            sock.send(&req).await.ok()?;
            let mut buf = vec![0u8; 8 + hashes.len() * 12 + 64];
            let n = sock.recv(&mut buf).await.ok()?;
            parse_bep15_scrape_response(&buf[..n], tid, hashes.len())
        })
        .await
        .ok()
        .flatten()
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

/// Aggregate BEP 15 UDP scrape counts across all responding trackers for a batch.
#[derive(Debug, Default, Clone)]
pub struct BatchScrapeResult {
    /// UDP trackers actually queried; 0 means no scrape was attempted.
    pub queried_trackers: usize,
    pub responding_trackers: usize,
    pub counts: HashMap<Id20, (u32, u32)>,
}

impl BatchScrapeResult {
    /// Returns true when at least two trackers responded and every responding
    /// tracker reported zero seeders and zero leechers for `id`.
    pub fn is_confirmed_zero_swarm(&self, id: &Id20) -> bool {
        self.responding_trackers >= 2 && matches!(self.counts.get(id), Some(&(0, 0)))
    }

    /// Returns true when at least two trackers responded and every responding
    /// tracker reported zero seeders for `id` (even if leechers exist).
    pub fn is_confirmed_zero_seeders(&self, id: &Id20) -> bool {
        self.responding_trackers >= 2 && matches!(self.counts.get(id), Some(&(0, _)))
    }
}

async fn bep15_connect(sock: &tokio::net::UdpSocket) -> Option<i64> {
    let tid: u32 = rand::random();
    let mut req = [0u8; 16];
    req[0..8].copy_from_slice(&BEP15_PROTOCOL_ID.to_be_bytes());
    req[8..12].copy_from_slice(&0u32.to_be_bytes());
    req[12..16].copy_from_slice(&tid.to_be_bytes());
    sock.send(&req).await.ok()?;
    let mut resp = [0u8; 32];
    let n = sock.recv(&mut resp).await.ok()?;
    if n < 16 {
        return None;
    }
    let action = u32::from_be_bytes(resp[0..4].try_into().ok()?);
    let rtid = u32::from_be_bytes(resp[4..8].try_into().ok()?);
    if action != 0 || rtid != tid {
        return None;
    }
    Some(i64::from_be_bytes(resp[8..16].try_into().ok()?))
}

fn encode_bep15_scrape_request(conn_id: i64, tid: u32, hashes: &[Id20]) -> Vec<u8> {
    let mut req = Vec::with_capacity(16 + hashes.len() * 20);
    req.extend_from_slice(&conn_id.to_be_bytes());
    req.extend_from_slice(&2u32.to_be_bytes());
    req.extend_from_slice(&tid.to_be_bytes());
    for h in hashes {
        req.extend_from_slice(&h.0);
    }
    req
}

fn parse_bep15_scrape_response(
    resp: &[u8],
    expected_tid: u32,
    count: usize,
) -> Option<Vec<(u32, u32)>> {
    if resp.len() < 8 {
        return None;
    }
    let action = u32::from_be_bytes(resp[0..4].try_into().ok()?);
    let rtid = u32::from_be_bytes(resp[4..8].try_into().ok()?);
    if action != 2 || rtid != expected_tid {
        return None;
    }
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 12;
        if off + 12 > resp.len() {
            break;
        }
        let seeders = u32::from_be_bytes(resp[off..off + 4].try_into().ok()?);
        let leechers = u32::from_be_bytes(resp[off + 8..off + 12].try_into().ok()?);
        out.push((seeders, leechers));
    }
    Some(out)
}

/// Resolve `udp://` tracker hostnames once per cache TTL so `TrackerComms`
/// receives IP-literal URLs and does not flood DNS on every info-hash announce.
/// Dead domains that fail DNS return `None` so they are dropped until cache
/// expiry rather than re-triggering NXDOMAIN/timeout floods on every query.
async fn resolve_udp_tracker_url(url: &Url) -> Option<Url> {
    if url.scheme() != "udp" {
        return Some(url.clone());
    }
    let Some(url::Host::Domain(domain)) = url.host() else {
        return Some(url.clone());
    };
    let port = url.port().unwrap_or(80);
    let Ok(Ok(addrs)) = tokio::time::timeout(
        UDP_DNS_LOOKUP_TIMEOUT,
        tokio::net::lookup_host((domain, port)),
    )
    .await
    else {
        return None;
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
    let ip = v4.or(v6)?;
    let mut resolved = url.clone();
    if resolved.set_ip_host(ip).is_err() {
        return None;
    }
    Some(resolved)
}

/// Convenience alias — most consumers want a shared instance behind `Arc`.
pub type SharedTrackerDiscovery = Arc<TrackerDiscovery>;

#[cfg(test)]
mod tests {
    use super::{
        BatchScrapeResult, collect_bounded_peers, encode_bep15_scrape_request,
        parse_bep15_scrape_response, resolve_udp_tracker_url,
    };
    use futures::StreamExt;
    use futures::stream;
    use librtbit_core::hash_id::Id20;
    use std::collections::HashMap;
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
        assert_eq!(resolve_udp_tracker_url(&http_url).await, Some(http_url));

        let ip_url = Url::parse("udp://198.51.100.10:6969/announce").unwrap();
        assert_eq!(resolve_udp_tracker_url(&ip_url).await, Some(ip_url));
    }

    #[tokio::test]
    async fn resolve_udp_tracker_url_rewrites_localhost_udp_to_ip() {
        let local_url = Url::parse("udp://localhost:6969/announce").unwrap();
        let resolved = resolve_udp_tracker_url(&local_url).await.unwrap();
        assert_eq!(resolved.scheme(), "udp");
        assert_eq!(resolved.port(), Some(6969));
        assert_eq!(resolved.path(), "/announce");
        assert!(matches!(
            resolved.host(),
            Some(url::Host::Ipv4(_) | url::Host::Ipv6(_))
        ));
    }

    #[test]
    fn bep15_scrape_encode_decode_and_zero_swarm_check() {
        let h1 = Id20::new([0x11; 20]);
        let h2 = Id20::new([0x22; 20]);
        let req = encode_bep15_scrape_request(12345, 99, &[h1, h2]);
        assert_eq!(req.len(), 16 + 40);
        assert_eq!(i64::from_be_bytes(req[0..8].try_into().unwrap()), 12345);
        assert_eq!(u32::from_be_bytes(req[8..12].try_into().unwrap()), 2);
        assert_eq!(u32::from_be_bytes(req[12..16].try_into().unwrap()), 99);

        let mut resp = Vec::new();
        resp.extend_from_slice(&2u32.to_be_bytes());
        resp.extend_from_slice(&99u32.to_be_bytes());
        resp.extend_from_slice(&0u32.to_be_bytes()); // h1 seeders
        resp.extend_from_slice(&5u32.to_be_bytes()); // h1 completed
        resp.extend_from_slice(&0u32.to_be_bytes()); // h1 leechers
        resp.extend_from_slice(&3u32.to_be_bytes()); // h2 seeders
        resp.extend_from_slice(&10u32.to_be_bytes());
        resp.extend_from_slice(&2u32.to_be_bytes()); // h2 leechers
        let parsed = parse_bep15_scrape_response(&resp, 99, 2).unwrap();
        assert_eq!(parsed, vec![(0, 0), (3, 2)]);

        let mut counts = HashMap::new();
        counts.insert(h1, (0, 0));
        counts.insert(h2, (3, 2));
        let single_tracker = BatchScrapeResult {
            queried_trackers: 1,
            responding_trackers: 1,
            counts: counts.clone(),
        };
        assert!(!single_tracker.is_confirmed_zero_swarm(&h1));

        let multi_tracker = BatchScrapeResult {
            queried_trackers: 2,
            responding_trackers: 2,
            counts,
        };
        assert!(multi_tracker.is_confirmed_zero_swarm(&h1));
        assert!(multi_tracker.is_confirmed_zero_seeders(&h1));
        assert!(!multi_tracker.is_confirmed_zero_swarm(&h2));
        assert!(!multi_tracker.is_confirmed_zero_seeders(&h2));

        let leech_only = Id20::new([0x33; 20]);
        let mut counts2 = HashMap::new();
        counts2.insert(leech_only, (0, 4));
        let leech_res = BatchScrapeResult {
            queried_trackers: 2,
            responding_trackers: 2,
            counts: counts2,
        };
        assert!(!leech_res.is_confirmed_zero_swarm(&leech_only));
        assert!(leech_res.is_confirmed_zero_seeders(&leech_only));
    }
}
