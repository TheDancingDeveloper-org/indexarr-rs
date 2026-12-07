use clap::Parser;
use tokio_util::sync::CancellationToken;

use indexarr_core::config::{DbBackend, Settings};
use indexarr_core::db;
use indexarr_identity::ContributorIdentity;
use indexarr_web::state::AppState;

#[derive(Parser)]
#[command(name = "indexarr", about = "Decentralized torrent indexing", version)]
struct Cli {
    /// Run all workers
    #[arg(long)]
    all: bool,

    /// Comma-separated list of workers to run
    #[arg(long)]
    workers: Option<String>,

    /// HTTP listen address
    #[arg(long)]
    host: Option<String>,

    /// HTTP listen port
    #[arg(long)]
    port: Option<u16>,

    /// Enable debug mode
    #[arg(long)]
    debug: bool,

    /// Database backend (postgresql or sqlite)
    #[arg(long, value_enum)]
    db_backend: Option<DbBackend>,

    /// Database URL
    #[arg(long)]
    db_url: Option<String>,

    /// Internal: run under the Windows Service Control Manager.
    #[arg(long, hide = true)]
    service: bool,

    /// Open the Indexarr web interface in the default browser after startup.
    #[arg(long)]
    open_browser: bool,
}

fn crawler_requested(workers: &[String]) -> bool {
    workers
        .iter()
        .any(|worker| worker == "dht_crawler" || worker == "bep51_sampler")
}

#[cfg(not(windows))]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    run().await
}

#[cfg(windows)]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    if std::env::args().any(|arg| arg == "--service") {
        windows_service::service_dispatcher::start("Indexarr", ffi_service_main)?;
        return Ok(());
    }

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run())
}

#[cfg(windows)]
windows_service::define_windows_service!(ffi_service_main, service_main);

#[cfg(windows)]
fn service_main(_arguments: Vec<std::ffi::OsString>) {
    ffi_service_main_impl();
}

#[cfg(windows)]
fn ffi_service_main_impl() {
    use windows_service::service::{
        ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus,
        ServiceType,
    };
    use windows_service::service_control_handler::{self, ServiceControlHandlerResult};

    let status_handle = match service_control_handler::register("Indexarr", move |event| {
        match event {
            ServiceControl::Stop | ServiceControl::Shutdown => {
                // run() owns the async worker cancellation token. Exiting here
                // is safe because SCM only sends Stop after the service is ready,
                // and avoids leaving a child process behind on Windows.
                std::process::exit(0);
            }
            _ => ServiceControlHandlerResult::NoError,
        }
    }) {
        Ok(handle) => handle,
        Err(error) => {
            eprintln!("failed to register Indexarr service handler: {error}");
            return;
        }
    };

    let _ = status_handle.set_service_status(ServiceStatus {
        service_type: ServiceType::OWN_PROCESS,
        current_state: ServiceState::Running,
        controls_accepted: ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN,
        exit_code: ServiceExitCode::Win32(0),
        checkpoint: 0,
        wait_hint: std::time::Duration::default(),
        process_id: None,
    });

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("failed to create Tokio runtime: {error}");
            return;
        }
    };
    if let Err(error) = runtime.block_on(run()) {
        eprintln!("Indexarr service stopped: {error}");
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Load .env if present
    let _ = dotenvy::dotenv();
    // Explorer and SCM do not reliably set the process working directory.
    // Load the installer-generated configuration beside the executable too.
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let _ = dotenvy::from_path(dir.join(".env"));
    }

    let cli = Cli::parse();
    // A direct Explorer launch should behave like a desktop app: start the
    // configured workers and open the local web UI. Service launches pass
    // --service and must remain headless.
    #[cfg(windows)]
    let open_browser = cli.open_browser || !cli.service;

    // Load settings from env, then apply CLI overrides
    let mut settings = Settings::from_env();
    if let Some(host) = cli.host {
        settings.host = host;
    }
    if let Some(port) = cli.port {
        settings.port = port;
    }
    if cli.debug {
        settings.debug = true;
    }
    if let Some(backend) = cli.db_backend {
        settings.db_backend = backend;
    }
    if let Some(url) = cli.db_url {
        settings.db_url = url;
    }

    // Set up log capture + tracing
    let log_capture = indexarr_web::log_capture::LogCapture::new(5000);
    let log_layer = indexarr_web::log_capture::LogCaptureLayer::new(log_capture.clone());

    let filter = if settings.debug { "debug" } else { "info" };
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    // Always write logs to data/indexarr.log with a 10 MiB rotation cap so disk stays bounded
    let data_dir = std::path::PathBuf::from(&settings.data_dir);
    let _ = std::fs::create_dir_all(&data_dir);
    let file_layer = RotatingFileWriter::open(data_dir.join("indexarr.log"), 10 * 1024 * 1024)
        .ok()
        .map(|w| {
            tracing_subscriber::fmt::layer()
                .with_writer(std::sync::Mutex::new(w))
                .with_ansi(false)
        });

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(filter)),
        )
        .with(tracing_subscriber::fmt::layer())
        .with(log_layer)
        .with(file_layer)
        .init();

    // Initialize contributor identity
    let mut identity = ContributorIdentity::new(&settings.data_dir);

    if !settings.contributor_recovery_key.is_empty() {
        match identity.restore_from_recovery_key(&settings.contributor_recovery_key) {
            Ok(()) => {
                identity.acknowledge_onboarding();
                tracing::info!(
                    id = identity.contributor_id().unwrap_or("?"),
                    "restored identity from env"
                );
            }
            Err(e) => {
                tracing::warn!(error = %e, "failed to restore identity from env");
                let (is_new, recovery_key) = identity.load_or_generate()?;
                log_identity(&identity, is_new, recovery_key.as_deref());
            }
        }
    } else {
        let (is_new, recovery_key) = identity.load_or_generate()?;
        log_identity(&identity, is_new, recovery_key.as_deref());
    }

    // Determine workers
    let workers: Vec<String> = if cli.all {
        vec![
            "http_server",
            "dht_crawler",
            "resolver",
            "announcer",
            "sync",
            "peer_refresher",
        ]
        .into_iter()
        .map(String::from)
        .collect()
    } else if let Some(ref w) = cli.workers {
        w.split(',').map(|s| s.trim().to_string()).collect()
    } else {
        settings.workers.clone()
    };

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        workers = workers.join(", "),
        "Indexarr starting workers"
    );

    // Reflect the actually-resolved worker list back into settings so HTTP
    // handlers (e.g. /api/v1/dht/status, /announcer/status) can report which
    // workers are scheduled on this node. Without this they stay on the
    // env-derived value, which is empty for `--all` invocations.
    settings.workers = workers.clone();

    // Initialize database
    let pool = db::init_db(&settings).await?;
    tracing::info!("database initialized");

    // Build shared state
    let host = settings.host.clone();
    let port = settings.port;
    let sync_api_port = settings.sync_api_port;
    let state = AppState::new(pool, settings, identity, log_capture);

    // Cancellation token for graceful shutdown
    let cancel = CancellationToken::new();

    // Handle SIGINT/SIGTERM
    let cancel_signal = cancel.clone();
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            let ctrl_c = tokio::signal::ctrl_c();
            let mut sigterm =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("failed to listen for SIGTERM");
            tokio::select! {
                _ = ctrl_c => {}
                _ = sigterm.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await.ok();
        }
        tracing::info!("shutdown signal received");
        cancel_signal.cancel();
    });

    // Mark app ready once DB is confirmed reachable
    let state_ready = state.clone();
    tokio::spawn(async move {
        // DB is already connected at this point, mark ready
        state_ready.set_ready();
        tracing::info!("all systems ready");
    });

    // Start workers
    let mut handles = Vec::new();

    if workers.iter().any(|w| w == "http_server") {
        let http_state = state.clone();
        let http_cancel = cancel.clone();
        let http_host = host.clone();
        handles.push(tokio::spawn(async move {
            if let Err(e) =
                indexarr_web::run_server(http_state, &http_host, port, http_cancel).await
            {
                tracing::error!(error = %e, "HTTP server error");
            }
        }));

        if sync_api_port != 0 && sync_api_port != port {
            let state = state.clone();
            let cancel = cancel.clone();
            let host = host.clone();
            handles.push(tokio::spawn(async move {
                if let Err(e) =
                    indexarr_web::run_sync_server(state, &host, sync_api_port, cancel).await
                {
                    tracing::error!(error = %e, port = sync_api_port, "public sync API error");
                }
            }));
        }
    }

    #[cfg(windows)]
    if open_browser && !cli.service && workers.iter().any(|w| w == "http_server") {
        tokio::spawn(async move {
            open_browser_when_ready(port).await;
        });
    }

    // DHT crawler + resolver + peer refresher + BEP 51 sampler all share
    // the DHT engine / shared state.
    let needs_dht = workers.iter().any(|w| {
        w == "dht_crawler" || w == "resolver" || w == "peer_refresher" || w == "bep51_sampler"
    });
    let _dht_engine = if needs_dht {
        let dht_shared = indexarr_dht::DhtSharedState::new();
        let dht_instances = state.settings.dht_instances;
        let dht_base_port = state.settings.dht_base_port;

        match indexarr_dht::engine::DhtEngine::new(
            dht_instances,
            dht_base_port,
            dht_shared.clone(),
            cancel.clone(),
        )
        .await
        {
            Ok(engine) => {
                let engine = std::sync::Arc::new(engine);

                // Start hash ingest worker
                let ingest_pool = state.pool.clone();
                let ingest_shared = dht_shared.clone();
                let ingest_cancel = cancel.clone();
                handles.push(tokio::spawn(async move {
                    indexarr_dht::ingest::run_hash_ingest(
                        ingest_pool,
                        ingest_shared,
                        ingest_cancel,
                    )
                    .await;
                }));

                // Start resolver
                if workers.iter().any(|w| w == "resolver") {
                    // Shared peer_id between BEP 9 fetches and tracker announces
                    // — both want a stable identity per resolver instance.
                    let resolver_peer_id = indexarr_dht::random_peer_id();
                    // UDP bind failure here is unrecoverable — we'd be running
                    // without any tracker discovery, so just fail loudly at startup.
                    let tracker_announce_port = if state.settings.dht_announce_port != 0 {
                        state.settings.dht_announce_port
                    } else {
                        state.settings.dht_base_port
                    };
                    let tracker_discovery = std::sync::Arc::new(
                        indexarr_dht::tracker_announce::TrackerDiscovery::new(
                            cancel.clone(),
                            resolver_peer_id,
                            tracker_announce_port,
                        )
                        .await
                        .expect(
                            "TrackerDiscovery: failed to bind UDP socket for tracker announces",
                        ),
                    );

                    let resolver = indexarr_dht::resolver::MetadataResolver::new(
                        state.pool.clone(),
                        dht_shared.clone(),
                        engine.clone(),
                        state.settings.resolve_workers as usize,
                        state.settings.resolve_timeout as u64,
                        state.settings.save_files_threshold,
                        cancel.clone(),
                        resolver_peer_id,
                        tracker_discovery,
                    )
                    .with_max_attempts(state.settings.resolve_max_attempts);
                    handles.push(tokio::spawn(async move {
                        resolver.run().await;
                    }));
                }

                // Peer-count refresher — queries DHT for peer counts on
                // stale or trackerless torrents.
                if workers.iter().any(|w| w == "peer_refresher") {
                    let refresh_pool = state.pool.clone();
                    let refresh_engine = engine.clone();
                    let refresh_cancel = cancel.clone();
                    let interval = state.settings.peer_refresh_interval;
                    let batch = state.settings.peer_refresh_batch as usize;
                    handles.push(tokio::spawn(async move {
                        indexarr_dht::peer_refresher::run_peer_refresher(
                            refresh_pool,
                            refresh_engine,
                            refresh_cancel,
                            batch,
                            interval,
                        )
                        .await;
                    }));
                }

                // The crawler discovers real hashes with BEP 51. Keep
                // `bep51_sampler` as a backwards-compatible worker alias.
                // `get_peers` is only valid for peer lookup of a known hash;
                // random get_peers targets must never be stored as torrents.
                let crawl_requested = crawler_requested(&workers);
                if crawl_requested && state.settings.dht_enable_bep51 {
                    let bep51_shared = dht_shared.clone();
                    let bep51_engine = engine.clone();
                    let bep51_cancel = cancel.clone();
                    handles.push(tokio::spawn(async move {
                        indexarr_dht::bep51_sampler::run_bep51_sampler(
                            bep51_shared,
                            bep51_engine,
                            bep51_cancel,
                        )
                        .await;
                    }));
                } else if crawl_requested {
                    tracing::warn!(
                        "DHT crawler disabled because INDEXARR_DHT_ENABLE_BEP51 is false"
                    );
                }

                Some(engine)
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to start DHT engine");
                None
            }
        }
    } else {
        None
    };

    // Announcer worker
    if workers.iter().any(|w| w == "announcer") && state.settings.announcer_enabled {
        let pool = state.pool.clone();
        let config = indexarr_announcer::AnnouncerConfig::from_settings(&state.settings);
        let cancel = cancel.clone();
        handles.push(tokio::spawn(async move {
            let mut announcer = indexarr_announcer::TorrentAnnouncer::new(pool, config);
            announcer.run(cancel).await;
        }));
    }

    // Sync worker
    if workers.iter().any(|w| w == "sync") && state.settings.sync_enabled {
        let sync_config = indexarr_sync::manager::SyncConfig::from_settings(&state.settings);
        let identity = std::sync::Arc::new(tokio::sync::RwLock::new(
            indexarr_identity::ContributorIdentity::new(&state.settings.data_dir),
        ));
        {
            let mut id = identity.write().await;
            let _ = id.load_or_generate();
        }

        let ban_list =
            std::sync::Arc::new(tokio::sync::RwLock::new(indexarr_identity::BanList::new(
                &state.settings.swarm_maintainer_pubkey,
                &state.settings.data_dir,
            )));
        {
            ban_list.write().await.load();
        }

        let manager = indexarr_sync::manager::SyncManager::new(
            state.pool.clone(),
            sync_config,
            identity.clone(),
            ban_list,
        );

        // XMPP peer-discovery channel — shares peer_table with SyncManager
        // so nicks observed in the MUC land alongside HTTP-PEX peers.
        if state.settings.xmpp_enabled {
            let peer_table = manager.peer_table_handle();
            let xmpp_settings = state.settings.clone();
            let xmpp_identity = identity.clone();
            let xmpp_cancel = cancel.clone();
            handles.push(tokio::spawn(async move {
                indexarr_xmpp::XmppChannel::new(xmpp_settings, xmpp_identity, peer_table)
                    .run(xmpp_cancel)
                    .await;
            }));
        }

        let cancel = cancel.clone();
        handles.push(tokio::spawn(async move {
            manager.run(cancel).await;
        }));
    }

    for w in &workers {
        match w.as_str() {
            "http_server" | "dht_crawler" | "resolver" | "announcer" | "sync"
            | "peer_refresher" | "bep51_sampler" => {}
            other => tracing::warn!(worker = other, "unknown worker"),
        }
    }

    if handles.is_empty() {
        tracing::error!("no workers to run — use --all or --workers <list>");
        return Ok(());
    }

    // Wait for all workers
    cancel.cancelled().await;
    tracing::info!("shutting down...");

    for handle in handles {
        let _ = handle.await;
    }

    tracing::info!("shutdown complete");
    Ok(())
}

#[cfg(windows)]
async fn open_browser_when_ready(port: u16) {
    let url = format!("http://127.0.0.1:{port}/");
    let client = reqwest::Client::new();
    for _ in 0..120 {
        if client
            .get(format!("http://127.0.0.1:{port}/health"))
            .send()
            .await
            .is_ok()
        {
            let _ = std::process::Command::new("cmd")
                .args(["/C", "start", "", &url])
                .spawn();
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

fn log_identity(identity: &ContributorIdentity, is_new: bool, recovery_key: Option<&str>) {
    if is_new {
        tracing::info!(
            id = identity.contributor_id().unwrap_or("?"),
            "new contributor identity generated"
        );
        if let Some(key) = recovery_key {
            tracing::info!(recovery_key = key, "save your recovery key!");
        }
    } else {
        tracing::info!(
            id = identity.contributor_id().unwrap_or("?"),
            "loaded contributor identity"
        );
    }
}

struct RotatingFileWriter {
    path: std::path::PathBuf,
    backup_path: std::path::PathBuf,
    max_bytes: u64,
    written: u64,
    file: std::fs::File,
}

impl RotatingFileWriter {
    fn open(path: std::path::PathBuf, max_bytes: u64) -> std::io::Result<Self> {
        let mut backup_os = path.as_os_str().to_os_string();
        backup_os.push(".1");
        let backup_path = std::path::PathBuf::from(backup_os);

        if let Ok(meta) = std::fs::metadata(&path)
            && meta.len() >= max_bytes
        {
            let _ = std::fs::rename(&path, &backup_path);
        }

        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)?;
        let written = file.metadata().map(|m| m.len()).unwrap_or(0);

        Ok(Self {
            path,
            backup_path,
            max_bytes,
            written,
            file,
        })
    }

    fn rotate(&mut self) -> std::io::Result<()> {
        let _ = std::fs::rename(&self.path, &self.backup_path);
        self.file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)?;
        self.written = 0;
        Ok(())
    }
}

impl std::io::Write for RotatingFileWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.written >= self.max_bytes {
            self.rotate()?;
        }
        let n = self.file.write(buf)?;
        self.written = self.written.saturating_add(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::{RotatingFileWriter, crawler_requested};
    use std::io::Write;

    #[test]
    fn dht_crawler_uses_the_bep51_discovery_path() {
        assert!(crawler_requested(&["dht_crawler".to_string()]));
    }

    #[test]
    fn legacy_bep51_worker_name_remains_supported() {
        assert!(crawler_requested(&["bep51_sampler".to_string()]));
    }

    #[test]
    fn rotating_log_writer_caps_file_size() {
        let dir = std::env::temp_dir().join(format!("indexarr-log-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let log_path = dir.join("indexarr.log");

        let mut writer = RotatingFileWriter::open(log_path.clone(), 16).unwrap();
        writer.write_all(b"0123456789abcdef").unwrap();
        writer.write_all(b"next").unwrap();
        writer.flush().unwrap();

        assert_eq!(std::fs::read(&log_path).unwrap(), b"next");
        assert_eq!(
            std::fs::read(dir.join("indexarr.log.1")).unwrap(),
            b"0123456789abcdef"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
