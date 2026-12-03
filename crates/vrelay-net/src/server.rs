// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The listeners and the way of a connection from the accept to its task.
//!
//! 1. accept: past `net.max_connections` the socket is closed at once,
//!    without a word (as vguard). An address not of a trusted proxy is
//!    counted at once when the limits of an address hold for peers too
//!    (`net.ip_limits_peers`, the default): its connections and its rate,
//!    closed without a word past them. Nothing else is done before.
//! 2. the PROXY header (from a trusted proxy), TLS, the head of the
//!    request, all within `net.handshake_secs`.
//! 3. the real-IP header (from a trusted proxy: 400 when it does not read);
//!    a path of [`crate::OPEN_PATHS`] goes to [`Http`] here, before the
//!    gate, once counted against its address as in 4.
//! 4. the gate: 401 without a key. Then the limits of the address, if not
//!    counted at 1 (behind a proxy; or for a client, when peers are
//!    exempt): 503 past them, as nginx's limit_req and limit_conn. No limit
//!    counts a trusted proxy's own address on loopback with no real-IP
//!    header (a program of this machine); IPv6 is counted by its prefix.
//!    The turns of new WebSockets are paced relay-wide, one address
//!    holding a few of them at most.
//! 5. a WebSocket (101, then [`crate::conn`]), the relay information
//!    document, or [`Http`].
//!
//! `net.http_listen` takes plain HTTP only: the same paths, no WebSocket.

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::BytesMut;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio::time::{timeout, timeout_at, Instant};
use vrelay_config::{Config, Live, TlsMode};

use crate::addr::{self, Proxy};
use crate::conn::{self, Tun};
use crate::frame;
use crate::gate;
use crate::handler::{End, Handler, Http, HttpReq, Peer, Role};
use crate::http::{self, Head, HeadError};
use crate::limits::{self, AddrRules, AddrTable, PaceRules, Pacer, Refusal, Slot, Who};
use crate::outbound::{Caps, Ending, Outbound};
use crate::stats::{self, Snapshot, Stats};
use crate::tls::{Prefixed, Tls};

/// What the relay information document says of the program.
#[derive(Clone, Debug)]
pub struct Options {
    pub software: String,
    pub version: String,
}

impl Default for Options {
    fn default() -> Self {
        Self { software: "vrelay".into(), version: env!("CARGO_PKG_VERSION").into() }
    }
}

/// The open WebSockets, by id: for the stop.
struct Registry {
    shards: Vec<Mutex<HashMap<u64, Outbound>>>,
}

impl Registry {
    fn new() -> Self {
        let n = std::thread::available_parallelism().map_or(1, |n| n.get());
        Self { shards: (0..n).map(|_| Mutex::new(HashMap::new())).collect() }
    }

    fn shard(&self, id: u64) -> std::sync::MutexGuard<'_, HashMap<u64, Outbound>> {
        let i = (id % self.shards.len() as u64) as usize;
        self.shards[i].lock().unwrap_or_else(|e| e.into_inner())
    }

    fn insert(&self, out: &Outbound) {
        self.shard(out.conn_id()).insert(out.conn_id(), out.clone());
    }

    fn remove(&self, id: u64) {
        self.shard(id).remove(&id);
    }

    fn end_all(&self, e: &Ending) {
        for s in &self.shards {
            let outs: Vec<Outbound> = s.lock().unwrap_or_else(|e| e.into_inner()).values().cloned().collect();
            for o in outs {
                o.end_with(e.clone());
            }
        }
    }
}

struct Inner<H, A> {
    live: Arc<Live>,
    handler: Arc<H>,
    http: Arc<A>,
    opts: Options,
    stats: Arc<Stats>,
    tls: Option<Arc<Tls>>,
    addrs: Arc<AddrTable>,
    /// The turns of new WebSockets of clients, relay-wide.
    upgrades: Pacer,
    reg: Registry,
    next_id: AtomicU64,
    stopping: AtomicBool,
    drained: Notify,
    stop: Arc<Notify>,
}

/// A handle of a running server: its counters, the reload of TLS, the stop.
#[derive(Clone)]
pub struct Handle {
    stats: Arc<Stats>,
    tls: Option<Arc<Tls>>,
    live: Arc<Live>,
    stop: Arc<Notify>,
}

impl Handle {
    /// The counters now.
    pub fn stats(&self) -> Snapshot {
        self.stats.snapshot()
    }

    /// Reads the certificate and the key again (SIGHUP). `Ok(false)`: TLS
    /// is off. An error leaves the pair before in use.
    pub fn reload_tls(&self) -> Result<bool, String> {
        match &self.tls {
            Some(t) => t.reload(&self.live.get(), true).map(|_| true),
            None => Ok(false),
        }
    }

    /// Stops the server as the future given to [`Server::run`] would.
    pub fn stop(&self) {
        self.stop.notify_one();
    }
}

/// The server, bound and not yet running.
pub struct Server<H: Handler, A: Http> {
    ws: Vec<TcpListener>,
    http_only: TcpListener,
    inner: Arc<Inner<H, A>>,
}

fn listen(addr: SocketAddr, backlog: u32) -> io::Result<TcpListener> {
    let s = if addr.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
    s.set_reuseaddr(true)?;
    if addr.is_ipv6() {
        crate::os::v6_only(&s)?;
    }
    s.bind(addr).map_err(|e| io::Error::new(e.kind(), format!("{addr}: {e}")))?;
    s.listen(backlog)
}

impl<H: Handler, A: Http> Server<H, A> {
    /// Binds `net.listen` (WebSockets and HTTP) and `net.http_listen`
    /// (HTTP), reads the TLS files, and raises the open-files limit.
    pub async fn bind(live: Arc<Live>, handler: Arc<H>, http: Arc<A>, opts: Options) -> io::Result<Self> {
        let c = live.get();
        if let Err(e) = crate::os::raise_nofile(c.net.max_connections) {
            tracing::warn!(error = %e, "the open-files limit is not known");
        }
        let tls = match c.tls.mode {
            TlsMode::Files => Some(Arc::new(Tls::new(&c).map_err(io::Error::other)?)),
            TlsMode::Off => None,
        };
        // The kernel cuts it to net.core.somaxconn.
        let backlog = u32::try_from(c.net.max_connections).unwrap_or(u32::MAX);
        let ws = c.net.listen.iter().map(|a| listen(*a, backlog)).collect::<io::Result<Vec<_>>>()?;
        let http_only = listen(c.net.http_listen, backlog)?;
        if gate::key_required(&c) && c.gate.app_key.is_none() {
            tracing::warn!("no app key, and a key is required: every connection will be refused");
        }
        let inner = Arc::new(Inner {
            live,
            handler,
            http,
            opts,
            stats: Arc::new(Stats::default()),
            tls,
            addrs: Arc::new(AddrTable::default()),
            upgrades: Pacer::new(),
            reg: Registry::new(),
            next_id: AtomicU64::new(0),
            stopping: AtomicBool::new(false),
            drained: Notify::new(),
            stop: Arc::new(Notify::new()),
        });
        Ok(Self { ws, http_only, inner })
    }

    /// The addresses of `net.listen`, as bound (a port 0 made real).
    pub fn ws_addrs(&self) -> Vec<SocketAddr> {
        self.ws.iter().filter_map(|l| l.local_addr().ok()).collect()
    }

    /// The address of `net.http_listen`, as bound.
    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_only.local_addr().ok()
    }

    pub fn handle(&self) -> Handle {
        let i = &self.inner;
        Handle { stats: i.stats.clone(), tls: i.tls.clone(), live: i.live.clone(), stop: i.stop.clone() }
    }

    /// Serves until `shutdown` (or [`Handle::stop`]); then stops taking
    /// connections, lets the handler finish what it owes them
    /// ([`Handler::stopping`]), closes every WebSocket with 1001 after what
    /// was queued for it, and waits for the sockets to end: all of it
    /// `net.shutdown_secs` at most. The counters at the end.
    pub async fn run(self, shutdown: impl std::future::Future<Output = ()> + Send) -> Snapshot {
        let inner = self.inner;
        let mut tasks: Vec<_> = self.ws.into_iter().map(|l| tokio::spawn(accept_loop(inner.clone(), l, true))).collect();
        tasks.push(tokio::spawn(accept_loop(inner.clone(), self.http_only, false)));
        if inner.tls.is_some() {
            tasks.push(tokio::spawn(watch_tls(inner.clone())));
        }
        tokio::select! {
            () = shutdown => {}
            () = inner.stop.notified() => {}
        }
        for t in &tasks {
            t.abort();
        }
        inner.stopping.store(true, Ordering::SeqCst);
        // One term for the whole stop (`NET_SHUTDOWN_SECS`): what the handler
        // owes the connections, then their ends, flushed.
        let until = tokio::time::Instant::now() + inner.live.get().net.shutdown_secs;
        if tokio::time::timeout_at(until, inner.handler.stopping(until)).await.is_err() {
            tracing::warn!("the handler did not finish what it owed the connections before the stop");
        }
        inner.reg.end_all(&Ending::Shutdown);
        let drained = async {
            loop {
                let n = inner.drained.notified();
                tokio::pin!(n);
                n.as_mut().enable();
                if inner.stats.open.load(Ordering::SeqCst) == 0 {
                    return;
                }
                n.await;
            }
        };
        if tokio::time::timeout_at(until, drained).await.is_err() {
            tracing::warn!(open = inner.stats.open.load(Ordering::SeqCst), "the stop did not wait for every connection");
        }
        for t in tasks {
            let _ = t.await;
        }
        inner.stats.snapshot()
    }
}

/// Reads the TLS files again on a reload of the settings and when a file
/// changed (looked at every `tls.reread_secs`).
async fn watch_tls<H: Handler, A: Http>(inner: Arc<Inner<H, A>>) {
    let Some(tls) = inner.tls.clone() else { return };
    let mut changes = inner.live.subscribe();
    loop {
        let every = inner.live.get().tls.reread_secs;
        tokio::select! {
            r = changes.changed() => if r.is_err() { return },
            () = tokio::time::sleep(every) => {}
        }
        match tls.reload(&inner.live.get(), false) {
            Ok(true) => tracing::info!("tls: a new certificate is in use"),
            Ok(false) => {}
            Err(e) => tracing::warn!("tls: {e}; the certificate before stays"),
        }
    }
}

fn count_refusal(s: &Stats, r: Refusal) {
    stats::inc(match r {
        Refusal::Connections => &s.refused_ip_connections,
        Refusal::Net => &s.refused_net_connections,
        Refusal::Rate => &s.refused_ip_rate,
        Refusal::Table => &s.refused_address_table,
    });
}

async fn accept_loop<H: Handler, A: Http>(inner: Arc<Inner<H, A>>, l: TcpListener, ws: bool) {
    loop {
        let (tcp, sa) = match l.accept().await {
            Ok(x) => x,
            Err(e) => {
                vrelay_config::rare!(warn, error = %e, "accept");
                tokio::time::sleep(inner.live.get().net.accept_retry_ms).await;
                continue;
            }
        };
        let c = inner.live.get();
        let st = &inner.stats;
        stats::inc(&st.accepted);
        if st.open.load(Ordering::Relaxed) as usize >= c.net.max_connections {
            stats::inc(&st.refused_max_connections);
            continue;
        }
        let trusted = addr::trusted(sa.ip(), &c.gate.trusted_proxies);
        let slot = if c.net.ip_limits_peers && !trusted {
            match inner.addrs.admit(sa.ip(), Instant::now(), AddrRules::of(&c)) {
                Ok(s) => Some(s),
                Err(r) => {
                    count_refusal(st, r);
                    continue;
                }
            }
        } else {
            None
        };
        stats::inc(&st.open);
        let open = Open(inner.clone());
        if inner.tls.is_some() {
            tokio::spawn(tls_conn(open, tcp, sa, slot, c, ws));
        } else {
            tokio::spawn(plain_conn(open, tcp, sa, slot, c, ws));
        }
    }
}

/// An open socket, counted until dropped.
struct Open<H, A>(Arc<Inner<H, A>>);

impl<H, A> Drop for Open<H, A> {
    fn drop(&mut self) {
        let left = self.0.stats.open.fetch_sub(1, Ordering::SeqCst) - 1;
        if left == 0 && self.0.stopping.load(Ordering::SeqCst) {
            self.0.drained.notify_waiters();
        }
    }
}

/// The longest head (`NET_MAX_HEAD_BYTES`).
fn head_limit(c: &Config) -> usize {
    c.net.max_head_bytes
}

/// What a connection carries from step to step.
struct Ctx {
    socket: SocketAddr,
    ip: IpAddr,
    slot: Option<Slot>,
    c: Arc<Config>,
    ws: bool,
    tls: bool,
    deadline: Instant,
}

/// The PROXY header from a trusted proxy, if on; the bytes after it stay
/// in `buf`.
async fn proxy_header(tcp: &mut TcpStream, buf: &mut BytesMut, ctx: &mut Ctx, st: &Stats) -> bool {
    if !(ctx.c.gate.proxy_protocol && addr::trusted(ctx.ip, &ctx.c.gate.trusted_proxies)) {
        return true;
    }
    let limit = head_limit(&ctx.c);
    let chunk = ctx.c.net.read_buffer_bytes;
    let read = async {
        loop {
            match addr::proxy_header(buf) {
                Ok(Proxy::Partial) => {}
                Ok(Proxy::Absent) => return true,
                Ok(Proxy::Header(n, src)) => {
                    let _ = buf.split_to(n);
                    if let Some(ip) = src {
                        ctx.ip = ip.to_canonical();
                    }
                    return true;
                }
                Err(why) => {
                    tracing::debug!(peer = %ctx.socket, "{why}");
                    return false;
                }
            }
            if buf.len() >= limit {
                return false;
            }
            buf.reserve(chunk);
            if !matches!(tcp.read_buf(buf).await, Ok(n) if n > 0) {
                return false;
            }
        }
    };
    match timeout_at(ctx.deadline, read).await {
        Ok(true) => true,
        Ok(false) => {
            stats::inc(&st.handshake_failed);
            false
        }
        Err(_) => {
            stats::inc(&st.handshake_timeout);
            false
        }
    }
}

fn ctx(socket: SocketAddr, slot: Option<Slot>, c: Arc<Config>, ws: bool, tls: bool) -> Ctx {
    let deadline = Instant::now() + c.net.handshake_secs;
    Ctx { socket, ip: socket.ip().to_canonical(), slot, c, ws, tls, deadline }
}

fn tune(tcp: &TcpStream, c: &Config) {
    let _ = tcp.set_nodelay(true);
    if c.net.tcp_keepalive {
        let _ = crate::os::keepalive(tcp);
    }
    if c.net.send_buffer_bytes > 0 {
        let _ = crate::os::send_buffer(tcp, c.net.send_buffer_bytes);
    }
}

async fn plain_conn<H: Handler, A: Http>(
    open: Open<H, A>,
    mut tcp: TcpStream,
    sa: SocketAddr,
    slot: Option<Slot>,
    c: Arc<Config>,
    ws: bool,
) {
    tune(&tcp, &c);
    let mut ctx = ctx(sa, slot, c, ws, false);
    let mut buf = BytesMut::new();
    if !proxy_header(&mut tcp, &mut buf, &mut ctx, &open.0.stats).await {
        return;
    }
    request(open, tcp, buf, ctx).await;
}

async fn tls_conn<H: Handler, A: Http>(open: Open<H, A>, mut tcp: TcpStream, sa: SocketAddr, slot: Option<Slot>, c: Arc<Config>, ws: bool) {
    tune(&tcp, &c);
    let mut ctx = ctx(sa, slot, c, ws, true);
    let mut buf = BytesMut::new();
    let inner = open.0.clone();
    if !proxy_header(&mut tcp, &mut buf, &mut ctx, &inner.stats).await {
        return;
    }
    let Some(tls) = inner.tls.clone() else { return };
    let stream = match timeout_at(ctx.deadline, tls.acceptor.accept(Prefixed::new(buf.freeze(), tcp))).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            tracing::debug!(peer = %ctx.socket, error = %e, "tls");
            stats::inc(&inner.stats.tls_failed);
            return;
        }
        Err(_) => {
            stats::inc(&inner.stats.handshake_timeout);
            return;
        }
    };
    drop((tls, inner));
    request(open, stream, BytesMut::new(), ctx).await;
}

/// Is a path answered before the gate.
pub(crate) fn is_open_path(path: &str) -> bool {
    crate::OPEN_PATHS.iter().any(|p| match p.strip_suffix('*') {
        Some(prefix) => path.starts_with(prefix),
        None => path == *p,
    })
}

async fn reply<S: AsyncWrite + Unpin>(s: &mut S, c: &Config, bytes: &[u8]) {
    let _ = timeout(c.net.handshake_secs, http::send(s, bytes)).await;
}

/// The head, the gate, the limits, and what the request asks for.
async fn request<H: Handler, A: Http, S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    open: Open<H, A>,
    mut s: S,
    mut buf: BytesMut,
    mut ctx: Ctx,
) {
    let inner = open.0.clone();
    if let Some((head, role)) = route(&inner, &mut s, &mut buf, &mut ctx).await {
        websocket(open, s, head, buf, ctx, role).await;
    }
}

/// Answers a plain request; gives back the head and the role of a
/// WebSocket.
async fn route<H: Handler, A: Http, S: AsyncRead + AsyncWrite + Unpin + Send>(
    inner: &Arc<Inner<H, A>>,
    s: &mut S,
    buf: &mut BytesMut,
    ctx: &mut Ctx,
) -> Option<(Head, Role)> {
    let st = &inner.stats;
    let c = ctx.c.clone();
    let head = match timeout_at(ctx.deadline, http::read_head(s, buf, head_limit(&c), c.net.read_buffer_bytes)).await {
        Ok(Ok(h)) => h,
        Ok(Err(HeadError::Status(status))) => {
            stats::inc(&st.handshake_failed);
            reply(s, &c, &http::bare(status)).await;
            return None;
        }
        Ok(Err(HeadError::Gone)) => {
            stats::inc(&st.handshake_failed);
            return None;
        }
        Err(_) => {
            stats::inc(&st.handshake_timeout);
            return None;
        }
    };
    // The real address, from a trusted proxy only; and whether the address
    // is one no limit counts (a proxy itself, a program of this machine).
    let Some(exempt) = real_address(&head, ctx, &c) else {
        stats::inc(&st.handshake_failed);
        reply(s, &c, &http::bare(http::BAD_REQUEST)).await;
        return None;
    };
    if is_open_path(&head.path) {
        // No key is asked here, but the limits of the address hold: each
        // request is a task and maybe a signature to check. `/_access` is
        // what nginx asks at each write of the media site: its requests at
        // once are counted, not its rate (nginx's zone of the media holds
        // that).
        let rate = !is_media_check(&head.path);
        if ctx.slot.is_none() && !exempt && !admit(inner, s, ctx, rate).await {
            return None;
        }
        exchange(inner, s, head, std::mem::take(buf), ctx, None).await;
        return None;
    }
    let key_header = (!c.gate.key_header.is_empty()).then(|| c.gate.key_header.to_ascii_lowercase());
    let Some(role) = gate::role(&c, head.query.as_deref(), key_header.as_deref().and_then(|h| head.header(h))) else {
        stats::inc(&st.refused_key);
        reply(s, &c, &http::bare(http::UNAUTHORIZED)).await;
        return None;
    };
    let exempt = exempt || (role == Role::Peer && !c.net.ip_limits_peers);
    if ctx.slot.is_none() && !exempt && !admit(inner, s, ctx, true).await {
        return None;
    }
    if ctx.ws && head.header("upgrade").is_some() {
        // A storm of reconnects is taken at the pace of `net.upgrades_per_sec`;
        // one whose turn is past the handshake time, or whose address holds
        // its share of the waiting turns, is told to come back.
        if role == Role::Client {
            let now = Instant::now();
            let who = (!exempt).then(|| Who::of(ctx.ip, &c));
            match inner.upgrades.turn(who, now, PaceRules::of(&c.net), ctx.deadline.saturating_duration_since(now)) {
                Ok(turn) if turn.wait.is_zero() => {}
                Ok(turn) => {
                    stats::inc(&st.upgrades_paced);
                    tokio::time::sleep(turn.wait).await;
                }
                Err(_) => {
                    stats::inc(&st.refused_busy);
                    reply(s, &c, &http::bare(http::UNAVAILABLE)).await;
                    return None;
                }
            }
        }
        return Some((head, role));
    }
    if http::wants_nip11(&head) && matches!(head.method.as_str(), "GET" | "HEAD") {
        stats::inc(&st.http);
        reply(s, &c, &http::nip11(&c, &inner.opts.software, &inner.opts.version)).await;
        return None;
    }
    if head.method == "OPTIONS" && head.header("access-control-request-method").is_some() {
        stats::inc(&st.http);
        reply(s, &c, &http::preflight()).await;
        return None;
    }
    exchange(inner, s, head, std::mem::take(buf), ctx, Some(role)).await;
    None
}

/// The address of a request from a trusted proxy, by its real-IP header
/// (`gate.real_ip_header`), into `ctx.ip`. Whether the address is one no
/// limit of an address counts; `None`: refused (400).
///
/// - The header reads: the client's address, counted as any (a trusted
///   one, a hub's, is not).
/// - The header is there and does not read: refused. Taken for the
///   proxy's own address it would pass every limit (a security
///   review); no proxy of ours sends such a header.
/// - No header at all: on loopback, a program of this machine (`vrelay
///   probe`, the checks of the kit and of the control centre, which connect to the
///   relay's own port), counted by nobody as before; a proxy elsewhere
///   (Cloudflare, a hub without its PROXY header) is counted as one
///   address with every limit, not let through them.
fn real_address(head: &Head, ctx: &mut Ctx, c: &Config) -> Option<bool> {
    if !addr::trusted(ctx.ip, &c.gate.trusted_proxies) {
        return Some(false);
    }
    let name = c.gate.real_ip_header.to_ascii_lowercase();
    match (!name.is_empty()).then(|| head.header(&name)).flatten() {
        Some(value) => {
            ctx.ip = addr::real_ip(value)?;
            Some(addr::trusted(ctx.ip, &c.gate.trusted_proxies))
        }
        None => Some(ctx.ip.is_loopback()),
    }
}

/// The path of the question of nginx's media site (`auth_request`).
fn is_media_check(path: &str) -> bool {
    path == "/_access" || path.starts_with("/_access/")
}

/// Counts the request against its address (its rate too, with `rate`);
/// false: refused (503, as nginx's limit_req and limit_conn), answered here.
async fn admit<H: Handler, A: Http, S: AsyncWrite + Unpin>(inner: &Arc<Inner<H, A>>, s: &mut S, ctx: &mut Ctx, rate: bool) -> bool {
    let (now, rules) = (Instant::now(), AddrRules::of(&ctx.c));
    let admitted = if rate { inner.addrs.admit(ctx.ip, now, rules) } else { inner.addrs.admit_held(ctx.ip, now, rules) };
    match admitted {
        Ok(slot) => {
            ctx.slot = Some(slot);
            true
        }
        Err(r) => {
            count_refusal(&inner.stats, r);
            reply(s, &ctx.c, &http::bare(http::UNAVAILABLE)).await;
            false
        }
    }
}

/// A plain request: its body, the handler's answer.
async fn exchange<H: Handler, A: Http, S: AsyncRead + AsyncWrite + Unpin + Send>(
    inner: &Arc<Inner<H, A>>,
    s: &mut S,
    head: Head,
    buf: BytesMut,
    ctx: &Ctx,
    role: Option<Role>,
) {
    let c = &ctx.c;
    let body = match timeout_at(ctx.deadline, http::read_body(s, &head, buf, c.access.api_body_bytes)).await {
        Ok(Ok(b)) => b,
        Ok(Err(HeadError::Status(status))) => {
            reply(s, c, &http::bare(status)).await;
            return;
        }
        Ok(Err(HeadError::Gone)) | Err(_) => return,
    };
    stats::inc(&inner.stats.http);
    let req = HttpReq::new(head, body, ctx.ip, limits::group(ctx.ip, limits::v6_bits(&c.net)), ctx.socket, role, ctx.tls);
    let resp = inner.http.http(req).await;
    reply(s, c, &http::response(resp.status, &resp.headers, &resp.body)).await;
}

/// The handshake of a WebSocket; then the connection in a task of its own,
/// so that the task of an open connection is as small as its own state
/// (the handshake's state is larger, and a task is as large as its
/// largest state).
async fn websocket<H: Handler, A: Http, S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
    open: Open<H, A>,
    mut s: S,
    head: Head,
    rest: BytesMut,
    ctx: Ctx,
    role: Role,
) {
    let inner = open.0.clone();
    let Some((peer, tun, out)) = upgrade(&inner, &mut s, head, &ctx, role).await else {
        stats::inc(&inner.stats.handshake_failed);
        return;
    };
    let slot = ctx.slot;
    tokio::spawn(async move {
        let st = &inner.stats;
        let id = out.conn_id();
        inner.reg.insert(&out);
        if inner.stopping.load(Ordering::SeqCst) {
            out.end_with(Ending::Shutdown);
        }
        stats::inc(&st.upgraded);
        let is_peer = peer.role == Role::Peer;
        if is_peer {
            stats::inc(&st.open_peers);
        }
        let end = conn::serve(s, rest, peer, &*inner.handler, out, tun, st.clone()).await;
        inner.reg.remove(id);
        if is_peer {
            stats::dec(&st.open_peers);
        }
        stats::inc(match end {
            End::Client(_) => &st.closed_client,
            End::Handler(_) => &st.closed_handler,
            End::Slow => &st.closed_slow,
            End::TooLarge => &st.closed_too_large,
            End::Protocol(_) => &st.closed_protocol,
            End::Idle => &st.closed_idle,
            End::Shutdown => &st.closed_shutdown,
            End::Io => &st.closed_io,
        });
        drop((slot, open));
    });
}

/// Checks the handshake and answers 101; what the connection needs.
async fn upgrade<H: Handler, A: Http, S: AsyncWrite + Unpin>(
    inner: &Arc<Inner<H, A>>,
    s: &mut S,
    head: Head,
    ctx: &Ctx,
    role: Role,
) -> Option<(Peer, Tun, Outbound)> {
    let c = &ctx.c;
    if !head.has_token("upgrade", "websocket") || !head.has_token("connection", "upgrade") || head.method != "GET" {
        reply(s, c, &http::bare(http::BAD_REQUEST)).await;
        return None;
    }
    if head.header("sec-websocket-version").map(str::trim) != Some("13") {
        let resp = http::response(http::UPGRADE_REQUIRED, &[("sec-websocket-version".into(), "13".into())], &[]);
        reply(s, c, &resp).await;
        return None;
    }
    let Some(key) = head.header("sec-websocket-key").filter(|k| frame::key_is_good(k)) else {
        reply(s, c, &http::bare(http::BAD_REQUEST)).await;
        return None;
    };
    let ok = http::switching(&frame::accept_key(key));
    let written = timeout_at(ctx.deadline, async {
        use tokio::io::AsyncWriteExt;
        s.write_all(&ok).await?;
        s.flush().await
    })
    .await;
    if !matches!(written, Ok(Ok(()))) {
        return None;
    }
    let conn_id = inner.next_id.fetch_add(1, Ordering::Relaxed) + 1;
    let peer = Peer { conn_id, addr: ctx.ip, socket: ctx.socket, role, tls: ctx.tls, host: head.header("host").map(str::to_string) };
    let caps = Caps { frames: c.net.client_queue_frames, live_bytes: c.net.client_queue_bytes, answer_bytes: c.net.client_queue_answer_bytes };
    Some((peer, Tun::of(c), Outbound::new(conn_id, caps, inner.stats.clone())))
}
