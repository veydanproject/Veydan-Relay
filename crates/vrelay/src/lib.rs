// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! vrelay: the program (spec/design.md, 4). `vrelay serve` is [`Serve`]:
//! the sockets of vrelay-net with a handler that runs every frame through
//! vrelay-policy, answers questions from the store (vrelay-store) and the
//! memories of the relay (presence, ephemeral events), hands events to the
//! queue (vrelay-bus) and the live ones to the subscriptions of the index
//! (vrelay-subs). `vrelay write` is vrelay-writer. The binary reaches the
//! store of Cassandra and the bus of NATS only; [`Serve::bind`] takes any
//! `Store` and `Bus`, so the tests run it on the ones in memory.
//!
//! Beside them, the statistics endpoint (spec/stats.md, `stats`): its own
//! loopback socket (`STATS_LISTEN`), the numbers of the users with the key
//! of the network, the load of the process.

use std::net::SocketAddr;
use std::sync::Arc;

use tokio::task::JoinHandle;
use tracing::{info, warn};
use vrelay_bus::{Bus, RelayName};
use vrelay_config::Live;
use vrelay_net::{Handle, Options, PlainLimits, Server, Snapshot};
use vrelay_policy::api::Api;
use vrelay_store::Store;

pub mod access;
mod answer;
mod catchup;
pub mod metrics;
mod reads;
pub mod recent;
mod relay;
mod shares;
pub mod stats;
mod tasks;
pub mod transfer;
mod web;

pub use relay::{Front, Relay};
pub use tasks::log_metrics;
pub use web::Web;

/// `vrelay serve`, bound and not yet running.
pub struct Serve {
    server: Server<Front, Web>,
    relay: Arc<Relay>,
    tasks: Vec<JoinHandle<()>>,
    /// The writer of last seen: it runs on through the stop, until the
    /// queue is written (`STATS_STOP_MS`).
    seen_writer: Option<JoinHandle<()>>,
    stats_addr: Option<SocketAddr>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The limits of the plain listener of the endpoint, from `STATS_*`.
pub fn stats_limits(c: &vrelay_config::Config) -> PlainLimits {
    PlainLimits {
        at_once: c.stats.max_requests,
        max_head_bytes: c.stats.max_head_bytes,
        max_body_bytes: c.stats.max_body_bytes,
        read_chunk: c.net.read_buffer_bytes,
        request_time: c.stats.request_secs,
        max_connections: c.stats.max_connections,
        accept_retry: c.net.accept_retry_ms,
        token: c.stats.token.as_ref().map(|t| t.expose().into()),
    }
}

/// The listener of the endpoint on `STATS_LISTEN`, if one is set; an
/// address that cannot be bound is told and leaves the process without it.
pub async fn bind_stats(c: &vrelay_config::Config) -> Option<tokio::net::TcpListener> {
    let addr = c.stats.listen?;
    if c.stats.token.is_none() {
        tracing::warn!(%addr, "no VRELAY_STATS_TOKEN_FILE: the statistics endpoint refuses every request (401) until it has one");
    }
    match vrelay_net::bind_plain(addr).await {
        Ok(l) => Some(l),
        Err(e) => {
            warn!("the statistics endpoint is off: {e}");
            None
        }
    }
}

/// The words of this process for `/stats/v1/node`; the name of the
/// cluster asked of the store once.
pub async fn node_info(c: &vrelay_config::Config, store: &dyn Store, node: String) -> stats::NodeInfo {
    let cluster = match store.cluster_name().await {
        Ok(name) => name,
        Err(e) => {
            warn!("the name of the cluster was not read: {e}");
            None
        }
    };
    stats::NodeInfo {
        version: env!("CARGO_PKG_VERSION").into(),
        started_at: std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs()),
        region: c.region.name.clone(),
        datacenter: c.store.local_dc.clone(),
        cluster,
        node,
    }
}

impl Serve {
    /// Hears the writers' answers and the live bus, binds the sockets of
    /// the settings and starts the tasks beside the connections.
    pub async fn bind(live: Arc<Live>, store: Arc<dyn Store>, bus: Arc<dyn Bus>) -> anyhow::Result<Serve> {
        Self::bind_clocked(live, store, bus, stats::system_clock()).await
    }

    /// [`Serve::bind`] with the clock of the statistics given (a test's).
    pub async fn bind_clocked(live: Arc<Live>, store: Arc<dyn Store>, bus: Arc<dyn Bus>, clock: stats::Clock) -> anyhow::Result<Serve> {
        let c = live.get();
        let mut name = [0u8; 8];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut name).map_err(|_| anyhow::anyhow!("no random"))?;
        // The subject of this relay's answers: one token, unique.
        let me = RelayName(format!("r{}", hex(&name)).into());
        let acks = bus.acks(&me).await?;
        let live_events = bus.live().await?;
        let api = Api::new(&c).map_err(|e| anyhow::anyhow!(e))?;
        // The statistics: with an endpoint, the load; with the key too, the users.
        let (listener, node) = match (bind_stats(&c).await, c.stats.node_name(vrelay_net::host_name())) {
            (Some(l), Ok(node)) => (Some(l), node),
            (Some(_), Err(e)) => {
                warn!("the statistics endpoint is off: {e}");
                (None, String::new())
            }
            (None, _) => (None, String::new()),
        };
        let (users, window) = match &listener {
            None => (None, None),
            Some(_) => {
                let window = Some(Arc::new(stats::Window::new(c.stats.stored_window_secs)));
                let users = c.stats.key.as_ref().and_then(|k| stats::key_bytes(k.expose())).map(|key| {
                    Arc::new(stats::Users::new(key, node.clone(), clock.clone(), stats::Settings::from_config(&c)))
                });
                (users, window)
            }
        };
        let (relay, rx) = Relay::new(live.clone(), me, store.clone(), bus, users.clone(), window.clone());
        let web = Web::new(relay.clone(), api);
        let opts = Options { software: "vrelay".into(), version: env!("CARGO_PKG_VERSION").into() };
        let server = Server::bind(live, Arc::new(Front(relay.clone())), Arc::new(web), opts).await?;
        let net = server.handle();
        let mut tasks = vec![
            tokio::spawn(tasks::acks(relay.clone(), rx.acks, acks)),
            tokio::spawn(tasks::fan_out(relay.clone(), live_events)),
            tokio::spawn(tasks::listen(relay.clone())),
            tokio::spawn(catchup::gaps(relay.clone())),
            tokio::spawn(tasks::answers_lost(relay.clone())),
            tokio::spawn(tasks::presence_stream(relay.clone())),
            tokio::spawn(tasks::timers(relay.clone(), net.clone())),
            tokio::spawn(tasks::settings(relay.clone())),
        ];
        // The beat of this region, where there are others (spec/cluster.md 2.6).
        if relay.regions_on {
            tasks.push(tokio::spawn(catchup::beats(relay.clone())));
        }
        let mut seen_writer = None;
        let mut stats_addr = None;
        if let (Some(listener), Some(window)) = (listener, window) {
            stats_addr = listener.local_addr().ok();
            if let Some(u) = &users {
                // What this node wrote of today before a restart, read first.
                u.tick(&*store, &relay.counters).await;
                tasks.push(tokio::spawn(u.clone().ticks(relay.clone())));
                tasks.push(tokio::spawn(u.clone().sweeps(relay.clone())));
                seen_writer = Some(tokio::spawn(u.clone().write_seen(relay.clone())));
            }
            let info = node_info(&c, &*store, node).await;
            let endpoint = stats::ServeEndpoint { relay: relay.clone(), net, users: users.clone(), window, info, clock };
            tasks.push(tokio::spawn(vrelay_net::serve_plain(listener, Arc::new(endpoint), stats_limits(&c), stats::refuse)));
            info!(addr = ?stats_addr, users = users.is_some(), "the statistics endpoint listens{}", if users.is_some() { "" } else { " (no key of the network: no numbers of the users)" });
        }
        Ok(Serve { server, relay, tasks, seen_writer, stats_addr })
    }

    /// The addresses of the WebSockets, as bound.
    pub fn ws_addrs(&self) -> Vec<SocketAddr> {
        self.server.ws_addrs()
    }

    /// The address of the plain HTTP side, as bound.
    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.server.http_addr()
    }

    /// The address of the statistics endpoint, as bound.
    pub fn stats_addr(&self) -> Option<SocketAddr> {
        self.stats_addr
    }

    /// The counting of the users, when it is on.
    pub fn stats(&self) -> Option<stats::StatsHandle> {
        self.relay.users.clone().map(|users| stats::StatsHandle { users, relay: self.relay.clone() })
    }

    /// The counters, the reload of TLS, the stop.
    pub fn handle(&self) -> Handle {
        self.server.handle()
    }

    pub fn relay(&self) -> Arc<Relay> {
        self.relay.clone()
    }

    /// Serves until `shutdown`; the counters of the sockets at the end.
    /// The sketches of today are written at the stop, and the last seen of
    /// the connections it closed, within `STATS_STOP_MS`.
    pub async fn run(self, shutdown: impl std::future::Future<Output = ()> + Send) -> Snapshot {
        let snap = self.server.run(shutdown).await;
        for t in self.tasks {
            t.abort();
        }
        if let Some(users) = &self.relay.users {
            // Its store calls too, within `STATS_STOP_MS` (a review: with
            // the store stalled they ran past the stop time of the unit).
            let most = self.relay.live.get().stats.stop_ms;
            if tokio::time::timeout(most, users.stop(&*self.relay.store, &self.relay.counters)).await.is_err() {
                tracing::warn!("the last seen were not all written within STATS_STOP_MS");
            }
        }
        if let Some(t) = self.seen_writer {
            t.abort();
        }
        snap
    }
}
