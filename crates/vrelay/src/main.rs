// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `vrelay`: the relay of the Veydan network.
//!
//! - `serve`: the connections of the clients (lib.rs).
//! - `write`: the writer, from the queue to the store.
//! - `migrate`: the keyspace and tables of Cassandra, the stream and
//!   consumers of NATS; the same call again changes nothing.
//! - `import`, `export`: the events of strfry into the store, and back
//!   (transfer.rs).
//! - `access`: the members and the invites of a team or a channel
//!   (access.rs), in place of vguard's command line.
//! - `config check|print|doc`, `mode`, `probe`: for the operator.
//!
//! The settings come from the environment and the env file only
//! (spec/config.md). Exit codes: 0 done, 1 failed, 2 the settings do not
//! read.

/// musl's allocator, which a static build would use, costs the relay a third
/// of its CPU and stalls under many threads (measured in a load test).
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, Subcommand};
use futures_util::{SinkExt, StreamExt};
use tokio::signal::unix::{signal, Signal, SignalKind};
use tracing::{error, info, warn};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{reload, Registry};
use vrelay::Serve;
use vrelay_bus::nats::NatsBus;
use vrelay_bus::{Bus, Settings as BusSettings};
use vrelay_config::{Config, Live, LogFormat, LogLevel, Mode};
use vrelay_store::cassandra::{CassandraStore, Options as StoreOptions};
use vrelay_store::Store;

#[derive(Parser)]
#[command(name = "vrelay", version, about = "The relay of the Veydan network")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Hold the connections of the clients.
    Serve,
    /// Take the events from the queue and store them.
    Write,
    /// Make the tables of Cassandra and the stream of NATS (idempotent).
    Migrate,
    /// The settings.
    Config {
        #[command(subcommand)]
        what: ConfigCmd,
    },
    /// Print the access mode (`access mode`).
    Mode,
    /// The members and the invites of a team or a channel, on their files
    /// (the running relay reads the members again within
    /// VRELAY_POLICY_REREAD_SECS, or at once on SIGHUP).
    Access {
        #[command(subcommand)]
        what: vrelay::access::AccessCmd,
    },
    /// Ask the local listener a question until its EOSE: 0 when answered.
    Probe,
    /// Pour events into the store: JSON lines, one event a line (what
    /// `strfry export` writes). The deletions are applied after every other
    /// event. 1 when any event was not stored.
    Import {
        /// The file; `-` for the standard input.
        file: String,
        /// Take the ids and signatures as they are, unchecked.
        #[arg(long)]
        trust: bool,
        /// Tell the queue (NATS) nothing of the events the deletions remove.
        #[arg(long)]
        no_bus: bool,
    },
    /// Write every stored event to the standard output, one JSON a line
    /// (what `strfry import` reads).
    Export {
        /// Only events of `created_at` at or after this (unix seconds).
        #[arg(long)]
        since: Option<u64>,
        /// Only events of `created_at` at or before this (unix seconds).
        #[arg(long)]
        until: Option<u64>,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    /// Read them and tell every problem: of what `--mode` reads (`serve`,
    /// `write`, `migrate`, `import`: import and export, `access`: access and
    /// mode), or of every section.
    Check {
        #[arg(long, default_value = "all", value_parser = ["all", "serve", "write", "migrate", "import", "access"])]
        mode: String,
    },
    /// The values in effect and where each came from.
    Print {
        #[arg(long, default_value = "all", value_parser = ["all", "serve", "write", "migrate", "import", "access"])]
        mode: String,
    },
    /// The reference (spec/config.md), or with --example the env file.
    Doc {
        #[arg(long)]
        example: bool,
    },
}

const EXIT_SETTINGS: u8 = 2;

fn load(mode: Mode) -> Result<Config, ExitCode> {
    Config::load_for(mode).map_err(|p| {
        for line in p.lines() {
            eprintln!("vrelay: {line}");
        }
        ExitCode::from(EXIT_SETTINGS)
    })
}

type LevelHandle = reload::Handle<LevelFilter, Registry>;

fn level(l: LogLevel) -> LevelFilter {
    match l {
        LogLevel::Error => LevelFilter::ERROR,
        LogLevel::Warn => LevelFilter::WARN,
        LogLevel::Info => LevelFilter::INFO,
        LogLevel::Debug => LevelFilter::DEBUG,
        LogLevel::Trace => LevelFilter::TRACE,
    }
}

/// The log of the settings; the level can be changed by a reload.
fn logging(c: &Config) -> LevelHandle {
    let (filter, handle) = reload::Layer::new(level(c.log.level));
    let registry = tracing_subscriber::registry().with(filter);
    let tty = std::io::IsTerminal::is_terminal(&std::io::stderr());
    let layer = tracing_subscriber::fmt::layer().with_writer(std::io::stderr).with_ansi(tty);
    match c.log.format {
        LogFormat::Text => registry.with(layer).init(),
        LogFormat::Json => registry.with(layer.json()).init(),
    }
    handle
}

fn main() -> ExitCode {
    // Before any TLS: the provider every rustls of the process takes
    // unless told otherwise (vrelay-net's own TLS names it itself).
    vrelay_net::install_crypto_provider();
    let cli = Cli::parse();
    // Each mode checks the settings it reads, and no other.
    let mode = match &cli.cmd {
        Cmd::Serve | Cmd::Probe => Mode::Serve,
        Cmd::Mode | Cmd::Access { .. } => Mode::Access,
        Cmd::Write => Mode::Write,
        Cmd::Migrate => Mode::Migrate,
        Cmd::Import { .. } | Cmd::Export { .. } => Mode::Import,
        Cmd::Config { what: ConfigCmd::Check { mode } | ConfigCmd::Print { mode } } => Mode::parse(mode).unwrap_or_default(),
        Cmd::Config { what: ConfigCmd::Doc { .. } } => Mode::All,
    };
    let config = match load(mode) {
        Ok(c) => c,
        Err(code) => return code,
    };
    match cli.cmd {
        Cmd::Config { what } => return config_cmd(&config, what),
        Cmd::Mode => return vrelay::access::run(&config, vrelay::access::AccessCmd::Mode),
        Cmd::Access { what } => return vrelay::access::run(&config, what),
        _ => {}
    }
    let levels = logging(&config);
    let rt = match tokio::runtime::Builder::new_multi_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("vrelay: the runtime: {e}");
            return ExitCode::FAILURE;
        }
    };
    let done = rt.block_on(async move {
        match cli.cmd {
            // The handler of SIGHUP at once: one that comes while the store
            // and the bus are waited for must not end the process (the
            // default of the signal).
            Cmd::Serve => serve(config, levels, signal(SignalKind::hangup()).context("SIGHUP")?).await,
            Cmd::Write => write(config, levels, signal(SignalKind::hangup()).context("SIGHUP")?).await,
            Cmd::Migrate => migrate(&config, MIGRATE).await,
            Cmd::Probe => probe(&config).await,
            Cmd::Import { file, trust, no_bus } => import(&config, file, trust, no_bus).await,
            Cmd::Export { since, until } => export(&config, since, until).await,
            Cmd::Config { .. } | Cmd::Mode | Cmd::Access { .. } => Ok(()),
        }
    });
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

fn config_cmd(c: &Config, what: ConfigCmd) -> ExitCode {
    match what {
        ConfigCmd::Check { mode } => {
            let (file, found) = c.env_file();
            let what = if mode == "all" { "every section".to_string() } else { format!("what `vrelay {mode}` reads") };
            println!("vrelay: the settings read, {what} (env file {}: {})", file.display(), if found { "read" } else { "not there" });
        }
        ConfigCmd::Print { .. } => print!("{}", c.print()),
        ConfigCmd::Doc { example } => {
            let d = vrelay_config::docs();
            print!("{}", if example { d.env_example } else { d.reference });
        }
    }
    ExitCode::SUCCESS
}

/// SIGTERM or SIGINT.
async fn stop_signal() {
    let (Ok(mut term), Ok(mut int)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else {
        return std::future::pending().await;
    };
    tokio::select! {
        _ = term.recv() => info!("SIGTERM: stopping"),
        _ = int.recv() => info!("SIGINT: stopping"),
    }
}

/// The modes as the inbox of NATS names them (`BUS_INBOX_PREFIX`): the
/// replies to each come where only its user of NATS may read.
/// A `migrate` at the start of `serve` or `write`
/// is of that mode, with its user.
const SERVE: &str = "serve";
const WRITE: &str = "write";
const MIGRATE: &str = "migrate";
const IMPORT: &str = "import";

async fn migrate(c: &Config, mode: &str) -> anyhow::Result<()> {
    CassandraStore::migrate(c).await.context("the tables of Cassandra")?;
    info!(keyspace = %c.store.keyspace, "the tables of Cassandra are there");
    let bus = NatsBus::connect(BusSettings::from_config(c).of_mode(mode)).await.context("NATS")?;
    bus.setup().await.context("the streams of NATS")?;
    info!(stream = %c.bus.stream, streams = c.bus.streams, parts = c.bus.partitions, window = c.bus.window, "the streams of NATS and their consumers are there");
    Ok(())
}

/// The store and the bus, waited for until both answer.
async fn open(c: &Config, mode: &str) -> anyhow::Result<(Arc<dyn Store>, Arc<NatsBus>)> {
    let wait = c.store.connect_timeout_ms;
    let store = loop {
        match CassandraStore::open(c, StoreOptions::from_config(c)).await {
            Ok(s) => match s.ready().await {
                Ok(()) => break s,
                Err(e) => warn!("the store is not ready: {e}"),
            },
            Err(e @ vrelay_store::StoreError::Settings(_)) => return Err(anyhow::anyhow!(e)),
            Err(e) => warn!("the store is not reached: {e}"),
        }
        tokio::time::sleep(wait).await;
    };
    let bus = loop {
        match NatsBus::connect(BusSettings::from_config(c).of_mode(mode)).await {
            Ok(b) => match b.ready().await {
                Ok(()) => break b,
                Err(e) => warn!("the bus is not ready: {e}"),
            },
            Err(e) => warn!("the bus is not reached: {e}"),
        }
        tokio::time::sleep(c.bus.connect_timeout_ms).await;
    };
    Ok((Arc::new(store), Arc::new(bus)))
}

/// The settings read again: what changed to the log, the level of the log
/// taken. A setting that does not read changes nothing. `write` takes the
/// section of the log alone: its writer and bus are made once (a review:
/// every setting of it was logged "taken").
fn reread(live: &Live, levels: &LevelHandle, write: bool) {
    match live.reload() {
        Ok(changes) => {
            let changes = if write { changes.only(|p| p.section == vrelay_config::Log::NAME) } else { changes };
            for line in changes.lines() {
                info!("{line}");
            }
            let _ = levels.modify(|f| *f = level(live.get().log.level));
        }
        Err(p) => warn!("the settings do not read, nothing taken: {p}"),
    }
}

/// The SIGHUPs that come while the store and the bus are waited for: the
/// settings read again. Once tokio holds a signal it keeps its handler for
/// the life of the process, so the receiver made after this one is aborted
/// misses at most a SIGHUP of that moment, and none ends the process.
fn early_hups(mut hup: Signal, live: Arc<Live>, levels: LevelHandle, write: bool) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        while hup.recv().await.is_some() {
            info!("SIGHUP: the settings read again");
            reread(&live, &levels, write);
        }
    })
}

async fn serve(config: Config, levels: LevelHandle, hup: Signal) -> anyhow::Result<()> {
    let live = Arc::new(Live::new(config));
    let early = early_hups(hup, live.clone(), levels.clone(), false);
    let config = live.get();
    if config.admin.serve_migrates {
        migrate(&config, SERVE).await?;
    }
    let (store, bus) = open(&config, SERVE).await?;
    early.abort();
    let mut hup = signal(SignalKind::hangup()).context("SIGHUP")?;
    let serve = Serve::bind(live.clone(), store, bus).await?;
    info!(ws = ?serve.ws_addrs(), http = ?serve.http_addr(), stats = ?serve.stats_addr(), version = env!("CARGO_PKG_VERSION"), "vrelay serve: listening");
    let (relay, net) = (serve.relay(), serve.handle());
    let hup = tokio::spawn(async move {
        while hup.recv().await.is_some() {
            info!("SIGHUP: the settings, the lists and the certificate read again");
            reread(&live, &levels, false);
            let r = relay.clone();
            let _ = tokio::task::spawn_blocking(move || r.refresh_lists()).await;
            match net.reload_tls() {
                Ok(true) => info!("tls: read again"),
                Ok(false) => {}
                Err(e) => warn!("tls: {e}; the certificate before stays"),
            }
        }
    });
    let relay = serve.relay();
    let net = serve.handle();
    let snap = serve.run(stop_signal()).await;
    hup.abort();
    vrelay::log_metrics(&relay, &net);
    info!("vrelay serve: stopped ({})", snap.line());
    Ok(())
}

/// `vrelay write`. A SIGHUP reads the settings again and logs what changed,
/// as in `serve`; of them the writer takes the section of the log, the
/// rest at a restart (each told so).
async fn write(config: Config, levels: LevelHandle, hup: Signal) -> anyhow::Result<()> {
    let live = Arc::new(Live::new(config));
    let hups = early_hups(hup, live.clone(), levels, true);
    let config = live.get();
    if config.admin.write_migrates {
        migrate(&config, WRITE).await?;
    }
    let (store, bus) = open(&config, WRITE).await?;
    let bus: Arc<dyn Bus> = bus;
    let w = Arc::new(vrelay_writer::Writer::new(vrelay_writer::Settings::from_config(&config), store.clone(), bus.clone()));
    // The load of this process on its own loopback socket.
    let stats = match (vrelay::bind_stats(&config).await, config.stats.node_name(vrelay_net::host_name())) {
        (Some(listener), Ok(node)) => {
            let info = vrelay::node_info(&config, &*store, node).await;
            info!(addr = ?listener.local_addr().ok(), "the statistics endpoint listens (/stats/v1/node)");
            let endpoint = vrelay::stats::WriteEndpoint::new(w.clone(), info, vrelay::stats::system_clock());
            Some(tokio::spawn(vrelay_net::serve_plain(listener, Arc::new(endpoint), vrelay::stats_limits(&config), vrelay::stats::refuse)))
        }
        (Some(_), Err(e)) => {
            warn!("the statistics endpoint is off: {e}");
            None
        }
        (None, _) => None,
    };
    info!(parts = config.bus.partitions, window = config.bus.window, concurrency = config.write.concurrency, "vrelay write: taking the queue");
    let every = config.admin.metrics_secs;
    let watch = w.clone();
    let metrics = tokio::spawn(async move {
        if every.is_zero() {
            return;
        }
        loop {
            tokio::time::sleep(every).await;
            info!(target: "vrelay::metrics", "{:?}", watch.snapshot());
        }
    });
    w.run(stop_signal()).await.context("the writer")?;
    // What its last jobs answered and gave back goes before the process
    // ends (`WRITE_STOP_FLUSH_MS`).
    match tokio::time::timeout(config.write.stop_flush_ms, bus.finish()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => warn!("vrelay write: the last answers may be lost: {e}"),
        Err(_) => warn!("vrelay write: the last answers did not go out in WRITE_STOP_FLUSH_MS"),
    }
    metrics.abort();
    if let Some(t) = stats {
        t.abort();
    }
    hups.abort();
    info!("vrelay write: stopped {:?}", w.snapshot());
    Ok(())
}

/// The store for a run of an operator: asked once, an error at once
/// (`migrate` first when its tables are not there).
async fn store_once(c: &Config) -> anyhow::Result<Arc<dyn Store>> {
    let store = CassandraStore::open(c, StoreOptions::from_config(c)).await.context("the store")?;
    store.ready().await.context("the store (run `vrelay migrate` first?)")?;
    Ok(Arc::new(store))
}

/// `vrelay import`: the summary on the standard output; an error when any
/// event was not stored.
async fn import(c: &Config, file: String, trust: bool, no_bus: bool) -> anyhow::Result<()> {
    use vrelay::transfer::{self, ImportSettings, Input};
    let store = store_once(c).await?;
    let bus: Option<Arc<dyn Bus>> = if no_bus {
        warn!("import --no-bus: the queue is not told of the events the deletions remove; a copy sent again after the switch would be stored again");
        None
    } else {
        let hint = "NATS (the queue must hear of the events the deletions remove; --no-bus to import without it)";
        let bus = NatsBus::connect(BusSettings::from_config(c).of_mode(IMPORT)).await.context(hint)?;
        bus.ready().await.context(hint)?;
        Some(Arc::new(bus))
    };
    let input = if file == "-" {
        Input::Stream(Box::new(tokio::io::BufReader::new(tokio::io::stdin())))
    } else {
        Input::File(file.clone().into())
    };
    info!(file = %file, trust, bus = bus.is_some(), concurrency = c.write.concurrency, "vrelay import: starting");
    let started = std::time::Instant::now();
    let sum = transfer::import(ImportSettings::from_config(c, trust), store, bus, input).await.with_context(|| format!("reading {file}"))?;
    let secs = started.elapsed().as_secs_f64();
    let rate = if secs > 0.0 { sum.read as f64 / secs } else { 0.0 };
    info!("vrelay import: done in {secs:.1} s, {rate:.0} events a second");
    println!("vrelay import: {}", sum.line());
    if sum.failed > 0 {
        anyhow::bail!("{} events were not stored", sum.failed);
    }
    Ok(())
}

/// `vrelay export`: the events on the standard output, the summary in the log.
async fn export(c: &Config, since: Option<u64>, until: Option<u64>) -> anyhow::Result<()> {
    use vrelay::transfer::{self, ExportSettings};
    let store = store_once(c).await?;
    let started = std::time::Instant::now();
    let mut out = tokio::io::BufWriter::new(tokio::io::stdout());
    let sum = transfer::export(&ExportSettings::from_config(c, since, until), &*store, &mut out).await?;
    info!("vrelay export: {} in {:.1} s", sum.line(), started.elapsed().as_secs_f64());
    Ok(())
}

/// What `vguard probe` did: `["REQ","vrelay-probe",{"kinds":[0],"limit":0}]`
/// to the first address of `NET_LISTEN` until its EOSE, within
/// `NET_HANDSHAKE_SECS`; the peer key if there is one (never held), else
/// the app key.
async fn probe(c: &Config) -> anyhow::Result<()> {
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message};
    if c.tls.mode != vrelay_config::TlsMode::Off {
        anyhow::bail!("probe: VRELAY_TLS_MODE=files; the probe speaks plain ws to the local listener only");
    }
    let addr = *c.net.listen.first().context("no address in VRELAY_NET_LISTEN")?;
    let wait: Duration = c.net.handshake_secs;
    let asked = async {
        let tcp = tokio::net::TcpStream::connect(addr).await.with_context(|| format!("{addr}"))?;
        // The key as the gate takes it now: by its header, else by its
        // query parameter (a review: with `GATE_KEY_HEADER` empty, which the
        // rules allow, the probe was refused 401 and the health check of the
        // kit failed). The gate compares the query as it comes, unescaped.
        let key = c.gate.peer_key.as_ref().or(c.gate.app_key.as_ref());
        let query = match key {
            Some(k) if c.gate.key_header.is_empty() && !c.gate.key_param.is_empty() => format!("?{}={}", c.gate.key_param, k.expose()),
            _ => String::new(),
        };
        let mut req = format!("ws://{addr}/{query}").into_client_request()?;
        if let Some(key) = key.filter(|_| !c.gate.key_header.is_empty()) {
            req.headers_mut().insert(tokio_tungstenite::tungstenite::http::HeaderName::from_bytes(c.gate.key_header.as_bytes())?, key.expose().parse()?);
        }
        let (mut ws, _) = tokio_tungstenite::client_async(req, tcp).await?;
        ws.send(Message::text(r#"["REQ","vrelay-probe",{"kinds":[0],"limit":0}]"#)).await?;
        while let Some(m) = ws.next().await {
            if let Message::Text(t) = m? {
                let v: serde_json::Value = serde_json::from_str(t.as_str()).unwrap_or_default();
                if v[1] == "vrelay-probe" {
                    let _ = ws.close(None).await;
                    return match v[0].as_str() {
                        Some("EOSE") => Ok(()),
                        _ => Err(anyhow::anyhow!("the relay answered {t}")),
                    };
                }
            }
        }
        Err(anyhow::anyhow!("the connection closed without an answer"))
    };
    match tokio::time::timeout(wait, asked).await {
        Ok(Ok(())) => {
            println!("vrelay on {addr}: answers");
            Ok(())
        }
        Ok(Err(e)) => Err(e.context(format!("vrelay on {addr}"))),
        Err(_) => anyhow::bail!("vrelay on {addr}: no answer in {} s", wait.as_secs()),
    }
}
