//! Local Hyperliquid public market-data WS hub (`hl-hub`).
//!
//! Multiplexes `l2Book`/`bbo` subscriptions from local `entropy-arb-rs` processes over `<= 2`
//! upstream HL WebSocket connections so 20+ engines stay safely under HL's 15-connection/IP cap.

use clap::Parser;
use entropy_arb_rs::config::HL_WS_URL;
use entropy_arb_rs::feeds::default_connector;
use entropy_arb_rs::feeds::hl_hub::{BoundHub, HubConfig};
use entropy_arb_rs::logfmt::{self, Level, Sink};
use entropy_arb_rs::sync::Event;
use std::process::ExitCode;
use std::rc::Rc;

#[derive(Debug, Clone, Parser)]
#[command(
    name = "hl-hub",
    about = "Local Hyperliquid WebSocket feed multiplexer (<= 2 upstream sockets for N local engines)."
)]
struct Cli {
    /// Local listen address (default: 127.0.0.1:8787).
    #[arg(long, default_value = "127.0.0.1:8787")]
    listen: String,
    /// Upstream Hyperliquid WebSocket URL.
    #[arg(long, default_value = HL_WS_URL)]
    upstream_url: String,
    /// Number of upstream HL WebSocket sockets (1..=4, default 2).
    #[arg(long, default_value_t = 2)]
    upstream_sockets: usize,
    /// Upstream app-ping interval (seconds).
    #[arg(long, default_value_t = 5.0)]
    ping_sec: f64,
    /// Reconnect upstream shard if no book data arrives for this many seconds (0 = disabled).
    #[arg(long, default_value_t = 60.0)]
    data_timeout_sec: f64,
    /// Periodic status log interval in seconds (0 = disabled).
    #[arg(long, default_value_t = 60.0)]
    status_interval_sec: f64,
    /// Close affected downstream clients when their upstream shard disconnects so engines reconnect explicitly.
    #[arg(long)]
    close_clients_on_upstream_disconnect: bool,
    /// Log level (DEBUG, INFO, WARNING, ERROR).
    #[arg(long, default_value = "INFO")]
    log_level: String,
}

fn spawn_signal_handlers(stop: &Rc<Event>) {
    use tokio::signal::unix::{signal, SignalKind};
    for kind in [SignalKind::interrupt(), SignalKind::terminate()] {
        let Ok(mut s) = signal(kind) else {
            continue;
        };
        let stop_c = Rc::clone(stop);
        tokio::task::spawn_local(async move {
            if s.recv().await.is_some() {
                stop_c.set();
            }
        });
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if !(1..=4).contains(&cli.upstream_sockets) {
        logfmt::print_stderr("config error: --upstream-sockets must be in 1..=4");
        return ExitCode::from(2);
    }
    if !(cli.upstream_url.starts_with("ws://") || cli.upstream_url.starts_with("wss://")) {
        logfmt::print_stderr(&format!(
            "config error: --upstream-url must start with ws:// or wss://, got {:?}",
            cli.upstream_url
        ));
        return ExitCode::from(2);
    }
    if let Err(e) = logfmt::init(Sink::Stderr, Level::from_config(&cli.log_level)) {
        logfmt::print_stderr(&format!("startup error: cannot initialize logging: {e}"));
        return ExitCode::from(1);
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            logfmt::print_stderr(&format!("startup error: {e}"));
            return ExitCode::from(1);
        }
    };
    let cfg = HubConfig {
        upstream_url: cli.upstream_url,
        upstream_sockets: cli.upstream_sockets,
        ping_sec: cli.ping_sec,
        data_timeout_sec: cli.data_timeout_sec,
        status_interval_sec: cli.status_interval_sec,
        close_clients_on_upstream_disconnect: cli.close_clients_on_upstream_disconnect,
    };
    let local = tokio::task::LocalSet::new();
    let res: Result<(), String> = local.block_on(&rt, async move {
        let hub = BoundHub::bind(&cli.listen, cfg, default_connector())
            .await
            .map_err(|e| format!("bind {} failed: {e}", cli.listen))?;
        let stop = Event::new();
        spawn_signal_handlers(&stop);
        hub.run(stop).await;
        Ok(())
    });
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            logfmt::print_stderr(&format!("startup error: {e}"));
            ExitCode::from(1)
        }
    }
}
