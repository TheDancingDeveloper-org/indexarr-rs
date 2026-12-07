//! XMPP/Jabber channel — MUC-based peer discovery for indexarr.
//!
//! Mirrors the Python implementation in
//! `Indexarr/indexarr/sync/channels/xmpp.py`:
//!
//! - Joins a well-known MUC room.
//! - Node nicks follow `{contributor_id}|{external_http_url}`.
//! - Each new MUC occupant is validated with `GET /api/v1/sync/manifest`
//!   and, if responsive, inserted into the shared `PeerTable` with
//!   `source = "xmpp"`.
//!
//! We go through `tokio-xmpp` directly (rather than the higher-level
//! `xmpp` crate) because `xmpp` 0.6.0 drops non-self presence stanzas
//! and we need them to see who else is in the MUC.
//!
//! Auth uses XEP-0077 in-band registration on first run (derives JID +
//! password deterministically from the contributor id). Accounts that
//! already exist are reused.

mod plaintext;
mod register;

use std::collections::HashSet;
use std::net::IpAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use futures::stream::StreamExt;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use indexarr_core::config::Settings;
use indexarr_identity::ContributorIdentity;
use indexarr_sync::discovery::PeerTable;

use tokio_xmpp::AsyncClient as XmppClient;
use tokio_xmpp::AsyncConfig;
use tokio_xmpp::Event as XmppEvent;
use tokio_xmpp::minidom;
use tokio_xmpp::parsers::jid::{BareJid, Jid};
use tokio_xmpp::parsers::muc::Muc;
use tokio_xmpp::parsers::presence::{Presence, Type as PresenceType};
use url::Url;

use crate::plaintext::PlaintextConnector;

pub struct XmppChannel {
    settings: Settings,
    identity: Arc<tokio::sync::RwLock<ContributorIdentity>>,
    peer_table: Arc<RwLock<PeerTable>>,
    http: reqwest::Client,
}

impl XmppChannel {
    pub fn new(
        settings: Settings,
        identity: Arc<tokio::sync::RwLock<ContributorIdentity>>,
        peer_table: Arc<RwLock<PeerTable>>,
    ) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .danger_accept_invalid_certs(!settings.sync_verify_tls)
            .build()
            .unwrap_or_default();
        Self {
            settings,
            identity,
            peer_table,
            http,
        }
    }

    /// Run the channel until the cancellation token fires.
    ///
    /// `tokio-xmpp`'s `AsyncClient` already handles reconnect internally
    /// when `set_reconnect(true)` is set, but we still wrap it in an
    /// outer loop so a fatal stream error (e.g. auth failure after a
    /// credential change) gets backed off rather than spun.
    pub async fn run(self, cancel: CancellationToken) {
        if !self.settings.xmpp_enabled {
            tracing::debug!("xmpp channel disabled");
            return;
        }

        let mut backoff = Duration::from_secs(5);
        let max_backoff = Duration::from_mins(5);

        loop {
            if cancel.is_cancelled() {
                break;
            }

            match self.run_once(cancel.clone()).await {
                Ok(()) => break, // clean shutdown
                Err(e) => tracing::warn!(error = %e, "xmpp channel error; backing off"),
            }

            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = cancel.cancelled() => break,
            }
            backoff = std::cmp::min(backoff * 2, max_backoff);
        }

        tracing::info!("xmpp channel stopped");
    }

    async fn run_once(&self, cancel: CancellationToken) -> Result<(), String> {
        // 1. Derive credentials from contributor id (same scheme as Python).
        let contributor_id = {
            let id = self.identity.read().await;
            match id.contributor_id() {
                Some(c) => c.to_string(),
                None => return Err("identity not initialized".to_string()),
            }
        };

        let (jid_str, password, muc_room, external_url) =
            self.build_credentials(&contributor_id).await?;

        tracing::info!(jid = %jid_str, room = %muc_room, "xmpp: connecting");

        // 2. XEP-0077 in-band registration (no-op if the account exists).
        register::register_account(&jid_str, &password, &self.settings.xmpp_server).await;

        // 3. Connect and drive the event loop.
        let jid = BareJid::from_str(&jid_str).map_err(|e| format!("invalid JID: {e}"))?;
        let room: BareJid =
            BareJid::from_str(&muc_room).map_err(|e| format!("invalid MUC room: {e}"))?;
        let nick = format!("{contributor_id}|{external_url}");

        // INDEXARR_XMPP_SERVER set → trusted internal Prosody, plaintext OK.
        // Empty → public XMPP, fall back to SRV lookup w/ STARTTLS.
        //
        // We need plaintext for our internal Prosody because tokio-xmpp's
        // STARTTLS connector errors out unless the server advertises
        // `<starttls>` in stream features, and our self-hosted Prosody
        // serves c2s without TLS.
        if self.settings.xmpp_server.is_empty() {
            let mut client = XmppClient::new(jid, password);
            client.set_reconnect(true);
            return self.drive(cancel, client, room, nick).await;
        }

        let (h, p) = match self.settings.xmpp_server.rsplit_once(':') {
            Some((h, p)) => (h.to_string(), p.parse::<u16>().unwrap_or(5222)),
            None => (self.settings.xmpp_server.clone(), 5222),
        };
        let connector = PlaintextConnector { host: h, port: p };

        let mut client = XmppClient::<PlaintextConnector>::new_with_config(AsyncConfig {
            jid: jid.into(),
            password,
            server: connector,
        });
        client.set_reconnect(true);

        self.drive(cancel, client, room, nick).await
    }

    /// Pump events from a connected client, joining the MUC on `Online`
    /// and routing presence stanzas to `handle_presence`. Generic over
    /// the underlying server connector (STARTTLS or plaintext).
    async fn drive<C>(
        &self,
        cancel: CancellationToken,
        mut client: XmppClient<C>,
        room: BareJid,
        nick: String,
    ) -> Result<(), String>
    where
        C: tokio_xmpp::connect::ServerConnector,
    {
        let mut seen: HashSet<String> = HashSet::new();

        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    let _ = client.send_end().await;
                    return Ok(());
                }
                next = client.next() => {
                    let Some(event) = next else {
                        return Err("xmpp stream ended".to_string());
                    };
                    match event {
                        XmppEvent::Online { ref bound_jid, .. } => {
                            tracing::info!(jid = %bound_jid, room = %room, nick = %nick, "xmpp: online, joining MUC");
                            let room_with_nick = format!("{room}/{nick}");
                            let to: Jid = match Jid::from_str(&room_with_nick) {
                                Ok(j) => j,
                                Err(e) => return Err(format!("bad room/nick: {e}")),
                            };
                            let mut presence = Presence::new(PresenceType::None).with_to(to);
                            presence.add_payload(Muc::new());
                            let stanza: minidom::Element = presence.into();
                            if let Err(e) = client.send_stanza(stanza).await {
                                return Err(format!("muc join send_stanza: {e}"));
                            }
                        }
                        XmppEvent::Disconnected(err) => {
                            // tokio-xmpp will internally retry when reconnect
                            // is enabled, but log the cause so SASL/auth
                            // failures aren't silent.
                            tracing::warn!(error = %err, "xmpp: disconnected");
                        }
                        XmppEvent::Stanza(element) => {
                            if element.name() == "presence"
                                && let Err(e) = self.handle_presence(&element, &room, &nick, &mut seen).await
                            {
                                tracing::debug!(error = %e, "xmpp: presence handle error");
                            }
                        }
                    }
                }
            }
        }
    }

    /// A MUC presence stanza has `from = room@server/nick`. Extract the
    /// resource part as the occupant nick, parse it, and if it's new,
    /// validate the advertised HTTP URL and insert into PeerTable.
    async fn handle_presence(
        &self,
        element: &minidom::Element,
        room: &BareJid,
        our_nick: &str,
        seen: &mut HashSet<String>,
    ) -> Result<(), String> {
        // Try the strongly-typed parse first for correctness (ignores
        // failures — e.g. type="error" is still a valid XML presence
        // but may have unexpected payloads).
        let presence = match Presence::try_from(element.clone()) {
            Ok(p) => p,
            Err(_) => return Ok(()),
        };

        // Ignore our own self-presence and "unavailable" notifications.
        if !matches!(presence.type_, PresenceType::None) {
            return Ok(());
        }

        let from_jid = match presence.from {
            Some(j) => j,
            None => return Ok(()),
        };
        let from = match from_jid.try_into_full() {
            Ok(f) => f,
            Err(_) => return Ok(()), // bare JID; not a MUC occupant presence
        };

        if from.to_bare() != *room {
            return Ok(());
        }

        let nick_part = from.resource().as_str().to_string();
        if nick_part == our_nick {
            return Ok(());
        }
        if !seen.insert(nick_part.clone()) {
            return Ok(());
        }

        let (contributor_id, url) = match parse_nick(&nick_part) {
            Some(v) => v,
            None => {
                tracing::debug!(nick = %nick_part, "xmpp: unparseable nick, skipping");
                return Ok(());
            }
        };

        // Ghost session guard: don't peer with other sessions of ourselves.
        let our_contributor = our_nick.split('|').next().unwrap_or("");
        if contributor_id == our_contributor {
            return Ok(());
        }

        if !self.validate_peer(&contributor_id, &url).await {
            tracing::info!(peer = %contributor_id, url = %url, "xmpp: peer failed validation");
            return Ok(());
        }

        let mut pt = self.peer_table.write().await;
        pt.add_peer(&contributor_id, &url, "xmpp");
        tracing::info!(peer = %contributor_id, url = %url, "xmpp: discovered peer");
        Ok(())
    }

    async fn validate_peer(&self, expected_contributor_id: &str, url: &str) -> bool {
        if !is_advertisable_url(url) {
            return false;
        }
        let manifest_url = format!("{}/api/v1/sync/manifest", url.trim_end_matches('/'));
        let Ok(response) = self.http.get(&manifest_url).send().await else {
            return false;
        };
        if !response.status().is_success() {
            return false;
        }
        response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|manifest| {
                manifest
                    .get("contributor_id")
                    .and_then(serde_json::Value::as_str)
                    .map(|actual| actual == expected_contributor_id)
            })
            .unwrap_or(false)
    }

    /// Build JID, password, MUC room JID, and the HTTP URL to advertise.
    async fn build_credentials(
        &self,
        contributor_id: &str,
    ) -> Result<(String, String, String, String), String> {
        let muc_room = if self.settings.xmpp_muc_room.is_empty() {
            "indexarr-sync@conference.indexarr.net".to_string()
        } else {
            self.settings.xmpp_muc_room.clone()
        };

        // MUC JIDs look like `room@conference.example.com` or
        // `room@muc.example.com`. Strip the `room@` and the leading
        // component (`conference.` / `muc.` / etc.) to get the bare
        // server domain that c2s/s2s should use.
        let domain = muc_room
            .split_once('@')
            .map(|(_, server)| {
                server
                    .split_once('.')
                    .map(|(_, rest)| rest.to_string())
                    .unwrap_or_else(|| server.to_string())
            })
            .unwrap_or_else(|| "indexarr.net".to_string());

        let jid = if self.settings.xmpp_jid.is_empty() {
            format!("{}@{}", contributor_id.to_lowercase(), domain)
        } else {
            self.settings.xmpp_jid.clone()
        };

        let password = if self.settings.xmpp_password.is_empty() {
            contributor_id.to_string()
        } else {
            self.settings.xmpp_password.clone()
        };

        let external_url = if self.settings.sync_external_url.is_empty() {
            self.discover_external_url().await?
        } else {
            self.settings
                .sync_external_url
                .trim_end_matches('/')
                .to_string()
        };
        if !is_advertisable_url(&external_url) {
            return Err(format!(
                "INDEXARR_SYNC_EXTERNAL_URL is not a publicly advertisable HTTP(S) URL: {external_url}"
            ));
        }

        Ok((jid, password, muc_room, external_url))
    }

    async fn discover_external_url(&self) -> Result<String, String> {
        let scheme = self.settings.sync_external_scheme.to_ascii_lowercase();
        if !matches!(scheme.as_str(), "http" | "https") {
            return Err(format!(
                "INDEXARR_SYNC_EXTERNAL_SCHEME must be http or https, got {scheme}"
            ));
        }

        for bootstrap in &self.settings.sync_peers {
            let endpoint = format!(
                "{}/api/v1/sync/observed-address",
                bootstrap.trim_end_matches('/')
            );
            let response = match self.http.get(&endpoint).send().await {
                Ok(response) if response.status().is_success() => response,
                Ok(response) => {
                    tracing::debug!(%bootstrap, status = %response.status(), "external address discovery failed");
                    continue;
                }
                Err(error) => {
                    tracing::debug!(%bootstrap, %error, "external address discovery failed");
                    continue;
                }
            };

            let body = match response.json::<serde_json::Value>().await {
                Ok(body) => body,
                Err(error) => {
                    tracing::debug!(%bootstrap, %error, "invalid external address response");
                    continue;
                }
            };
            let observed = body
                .get("ip")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let ip = match observed.parse::<IpAddr>() {
                Ok(ip) if is_public_ip(ip) => ip,
                _ => {
                    tracing::debug!(%bootstrap, ip = %observed, "bootstrap returned non-public address");
                    continue;
                }
            };

            let host = match ip {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            };
            let external_port = effective_external_port(
                self.settings.sync_external_port,
                self.settings.sync_api_port,
                self.settings.port,
            );
            let external_url = format!("{scheme}://{host}:{external_port}");
            tracing::info!(%bootstrap, %external_url, "xmpp: discovered external sync URL");
            return Ok(external_url);
        }

        Err("could not discover a public address from any INDEXARR_SYNC_PEERS bootstrap; set INDEXARR_SYNC_EXTERNAL_URL explicitly".to_string())
    }
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_documentation()
                || ip.is_unspecified()
                || ip.is_multicast())
        }
        IpAddr::V6(ip) => {
            !(ip.is_loopback()
                || ip.is_unspecified()
                || ip.is_multicast()
                || ip.is_unique_local()
                || ip.is_unicast_link_local())
        }
    }
}

fn effective_external_port(configured: u16, sync_api_port: u16, http_port: u16) -> u16 {
    if configured != 0 {
        configured
    } else if sync_api_port != 0 {
        sync_api_port
    } else {
        http_port
    }
}

fn is_advertisable_url(value: &str) -> bool {
    let Ok(url) = Url::parse(value) else {
        return false;
    };
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return false;
    }
    match url.host() {
        Some(url::Host::Ipv4(ip)) => is_public_ip(IpAddr::V4(ip)),
        Some(url::Host::Ipv6(ip)) => is_public_ip(IpAddr::V6(ip)),
        Some(url::Host::Domain(domain)) => !domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

/// Split a MUC nick `"<contributor_id>|<url>"` into `(contributor_id, url)`.
fn parse_nick(nick: &str) -> Option<(String, String)> {
    let (cid, url) = nick.split_once('|')?;
    let cid = cid.trim();
    let url = url.trim().trim_end_matches('/');
    if cid.is_empty() || url.is_empty() {
        return None;
    }
    Some((cid.to_string(), url.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{effective_external_port, is_advertisable_url, is_public_ip, parse_nick};

    #[test]
    fn parses_valid_nick() {
        let (c, u) = parse_nick("TN-abcd1234|http://example.com:8080/").unwrap();
        assert_eq!(c, "TN-abcd1234");
        assert_eq!(u, "http://example.com:8080");
    }

    #[test]
    fn rejects_no_separator() {
        assert!(parse_nick("TN-abcd1234").is_none());
    }

    #[test]
    fn rejects_empty_halves() {
        assert!(parse_nick("|http://x").is_none());
        assert!(parse_nick("TN-x|").is_none());
    }

    #[test]
    fn rejects_non_public_ip_addresses() {
        for ip in [
            "0.0.0.0",
            "127.0.0.1",
            "10.0.0.1",
            "192.168.1.2",
            "::",
            "::1",
        ] {
            assert!(!is_public_ip(ip.parse().unwrap()), "accepted {ip}");
        }
        assert!(is_public_ip("8.8.8.8".parse().unwrap()));
    }

    #[test]
    fn rejects_unadvertisable_urls() {
        for url in [
            "http://0.0.0.0:8080",
            "http://127.0.0.1:8080",
            "http://192.168.1.2:8080",
            "http://localhost:8080",
            "ftp://example.com/file",
        ] {
            assert!(!is_advertisable_url(url), "accepted {url}");
        }
        assert!(is_advertisable_url("https://bootstrap.indexarr.net"));
        assert!(is_advertisable_url("http://8.8.8.8:8080"));
    }

    #[test]
    fn external_port_prefers_override_then_sync_listener_then_http() {
        assert_eq!(effective_external_port(9443, 50000, 8080), 9443);
        assert_eq!(effective_external_port(0, 50000, 8080), 50000);
        assert_eq!(effective_external_port(0, 0, 8080), 8080);
    }
}
