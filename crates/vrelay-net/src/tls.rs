// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! TLS of the client sockets (`tls.mode = files`): rustls with ring, the
//! hybrid post-quantum key exchange `X25519MLKEM768` first, the
//! certificate chain and the key from two PEM files.
//!
//! The pair is held behind a lock the resolver reads at every handshake, so
//! a renewed certificate is taken by the next connection and the open ones
//! keep theirs: read again on [`crate::Handle::reload_tls`], on a reload
//! of the settings, and when a file's mtime changes (looked at every
//! `tls.reread_secs`). A pair that does not read, or a key that is not
//! the certificate's, is refused and the pair before stays.

use std::io::{self, IoSlice};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::SystemTime;

use bytes::{Buf, Bytes};
use rustls::crypto::{aws_lc_rs, ring, CryptoProvider, SupportedKxGroup};
use rustls::CipherSuite;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_rustls::TlsAcceptor;
use vrelay_config::Config;

#[derive(Debug)]
struct Resolver {
    key: RwLock<Arc<CertifiedKey>>,
}

impl ResolvesServerCert for Resolver {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.key.read().unwrap_or_else(|e| e.into_inner()).clone())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Files {
    cert: PathBuf,
    key: PathBuf,
    cert_mtime: Option<SystemTime>,
    key_mtime: Option<SystemTime>,
}

impl Files {
    fn of(c: &Config) -> Option<Self> {
        let cert = c.tls.cert_file.clone()?;
        let key = c.tls.key_file.clone()?;
        let mtime = |p: &Path| std::fs::metadata(p).and_then(|m| m.modified()).ok();
        Some(Self { cert_mtime: mtime(&cert), key_mtime: mtime(&key), cert, key })
    }
}

/// TLS of the server: the acceptor and the pair in use.
pub(crate) struct Tls {
    pub acceptor: TlsAcceptor,
    resolver: Arc<Resolver>,
    provider: Arc<CryptoProvider>,
    files: Mutex<Files>,
}

fn load(files: &Files, provider: &CryptoProvider) -> Result<CertifiedKey, String> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&files.cert)
        .map_err(|e| format!("{}: {e}", files.cert.display()))?
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {e}", files.cert.display()))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate", files.cert.display()));
    }
    let der = PrivateKeyDer::from_pem_file(&files.key).map_err(|e| format!("{}: {e}", files.key.display()))?;
    let key = provider.key_provider.load_private_key(der).map_err(|e| format!("{}: {e}", files.key.display()))?;
    let ck = CertifiedKey::new(chain, key);
    ck.keys_match().map_err(|e| format!("{} and {}: {e}", files.cert.display(), files.key.display()))?;
    Ok(ck)
}

/// Whether the CPU does AES and the multiply of GCM in hardware, as ring
/// uses them. Without them ring's AES-GCM is a slow portable one, and
/// ChaCha20-Poly1305 costs a fraction of it.
pub fn aes_in_hardware() -> bool {
    #[cfg(target_arch = "x86_64")]
    {
        std::arch::is_x86_feature_detected!("aes") && std::arch::is_x86_feature_detected!("pclmulqdq")
    }
    #[cfg(target_arch = "aarch64")]
    {
        std::arch::is_aarch64_feature_detected!("aes") && std::arch::is_aarch64_feature_detected!("pmull")
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    {
        true
    }
}

/// The suites of ring, ChaCha20-Poly1305 first when the CPU has no AES (the
/// order otherwise kept); with AES, ring's own order.
///
/// The key exchange: the hybrid post-quantum `X25519MLKEM768` (aws-lc-rs's,
/// the one place ML-KEM exists in rustls), then ring's X25519, P-256 and
/// P-384, as `veydan_node::pin::provider` of the nodes and the clients of
/// the apps have them. A server picks the first group of the client's list
/// it has, whatever `ignore_client_order` says (that flag orders the
/// suites only): a client that offers the hybrid first (the apps, a
/// browser of today) gets it, one of ring alone X25519 as before, both in
/// one round trip. TLS 1.2 has no hybrid; its clients get X25519.
fn provider(aes: bool) -> CryptoProvider {
    let hybrid: &'static dyn SupportedKxGroup = aws_lc_rs::kx_group::X25519MLKEM768;
    let mut p = CryptoProvider {
        kx_groups: vec![hybrid, ring::kx_group::X25519, ring::kx_group::SECP256R1, ring::kx_group::SECP384R1],
        ..ring::default_provider()
    };
    if !aes {
        const CHACHA: [CipherSuite; 3] = [
            CipherSuite::TLS13_CHACHA20_POLY1305_SHA256,
            CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
            CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
        ];
        p.cipher_suites.sort_by_key(|s| !CHACHA.contains(&s.suite()));
    }
    p
}

/// Installs [`provider`] for this CPU as the default of the process, unless
/// one is installed already. rustls has two providers in this program (ring,
/// and aws-lc-rs for the hybrid), so a library that asks rustls for the
/// default (the client of NATS over TLS) would find none and stop: it is
/// installed first thing in `main`.
pub fn install_default() {
    if CryptoProvider::get_default().is_none() {
        let _ = provider(aes_in_hardware()).install_default();
    }
}

impl Tls {
    /// TLS from the files of `c`, the suites for this CPU.
    pub(crate) fn new(c: &Config) -> Result<Self, String> {
        let aes = aes_in_hardware();
        if aes {
            tracing::info!("tls: AES in the CPU: the client's order of the suites");
        } else {
            tracing::info!("tls: no AES in the CPU: ChaCha20-Poly1305 first, in the server's order");
        }
        Self::with_suites(c, aes)
    }

    /// TLS from the files of `c`; `aes` false puts ChaCha20-Poly1305 first
    /// and the server's order before the client's.
    pub(crate) fn with_suites(c: &Config, aes: bool) -> Result<Self, String> {
        let files = Files::of(c).ok_or("VRELAY_TLS_CERT_FILE and VRELAY_TLS_KEY_FILE are needed")?;
        let provider = Arc::new(provider(aes));
        let resolver = Arc::new(Resolver { key: RwLock::new(Arc::new(load(&files, &provider)?)) });
        let mut sc = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_no_client_auth()
            .with_cert_resolver(resolver.clone());
        sc.alpn_protocols = vec![b"http/1.1".to_vec()];
        sc.ignore_client_order = !aes;
        Ok(Self { acceptor: TlsAcceptor::from(Arc::new(sc)), resolver, provider, files: Mutex::new(files) })
    }

    /// Reads the pair again when its paths or mtimes changed, or always
    /// with `force`. `Ok(true)`: a new pair is in use.
    pub(crate) fn reload(&self, c: &Config, force: bool) -> Result<bool, String> {
        let now = Files::of(c).ok_or("VRELAY_TLS_CERT_FILE and VRELAY_TLS_KEY_FILE are needed")?;
        let mut files = self.files.lock().unwrap_or_else(|e| e.into_inner());
        if !force && *files == now {
            return Ok(false);
        }
        // Remembered even when it fails: the same broken pair is told once.
        *files = now.clone();
        let ck = load(&now, &self.provider)?;
        *self.resolver.key.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(ck);
        Ok(true)
    }
}

/// A stream with bytes already read in front of it: what came after a
/// PROXY header, for TLS to read first.
pub(crate) struct Prefixed<S> {
    prefix: Bytes,
    inner: S,
}

impl<S> Prefixed<S> {
    pub(crate) fn new(prefix: Bytes, inner: S) -> Self {
        Self { prefix, inner }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Prefixed<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if !self.prefix.is_empty() {
            let n = self.prefix.len().min(buf.remaining());
            buf.put_slice(&self.prefix[..n]);
            self.prefix.advance(n);
            if self.prefix.is_empty() {
                self.prefix = Bytes::new();
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Prefixed<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bufs: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::pki_types::ServerName;
    use tokio_rustls::TlsConnector;

    /// The suite a client of ring's defaults (AES-GCM first) gets from a
    /// server built for a CPU with or without AES; `tls12` limits the
    /// client to TLS 1.2.
    async fn negotiated(aes: bool, tls12: bool) -> CipherSuite {
        pair(aes, tls12, 0).await
    }

    /// A handshake as `negotiated` says, then `bytes` from the client to the
    /// server; the suite.
    async fn pair(aes: bool, tls12: bool, bytes: usize) -> CipherSuite {
        handshake(aes, tls12, bytes, ring::default_provider()).await.suite
    }

    /// What both ends of a handshake agreed on.
    struct Agreed {
        suite: CipherSuite,
        group: rustls::NamedGroup,
        retried: bool,
    }

    /// A handshake of a client of `client` (its suites and groups in their
    /// order) with a server built for a CPU with or without AES, then
    /// `bytes` from the client to the server.
    async fn handshake(aes: bool, tls12: bool, bytes: usize, client: CryptoProvider) -> Agreed {
        let ck = rcgen::generate_simple_self_signed(vec!["relay.test".to_string()]).unwrap();
        let d = std::env::temp_dir().join(format!("vrelay-tls-{}-{aes}-{tls12}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let (cert, key) = (d.join("cert.pem"), d.join("key.pem"));
        std::fs::write(&cert, ck.cert.pem()).unwrap();
        std::fs::write(&key, ck.signing_key.serialize_pem()).unwrap();
        let c = Config::load_from([
            ("VRELAY_ENV_FILE", "/nonexistent"),
            ("VRELAY_GATE_REQUIRE_KEY", "no"),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.test"),
            ("VRELAY_TLS_MODE", "files"),
            ("VRELAY_TLS_CERT_FILE", cert.to_str().unwrap()),
            ("VRELAY_TLS_KEY_FILE", key.to_str().unwrap()),
        ])
        .unwrap();
        let server = Tls::with_suites(&c, aes).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ck.cert.der().clone()).unwrap();
        let versions: &[&rustls::SupportedProtocolVersion] = if tls12 { &[&rustls::version::TLS12] } else { rustls::DEFAULT_VERSIONS };
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(client))
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let (a, b) = tokio::io::duplex(1 << 16);
        let name = ServerName::try_from("relay.test").unwrap();
        let (s, cl) = tokio::join!(server.acceptor.accept(a), TlsConnector::from(Arc::new(client)).connect(name, b));
        let (mut s, mut cl) = (s.unwrap(), cl.unwrap());
        if bytes > 0 {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let chunk = vec![7u8; 1 << 14];
            let send = async {
                let mut left = bytes;
                while left > 0 {
                    let n = left.min(chunk.len());
                    cl.write_all(&chunk[..n]).await.unwrap();
                    left -= n;
                }
                cl.flush().await.unwrap();
            };
            let recv = async {
                let mut buf = vec![0u8; 1 << 16];
                let mut got = 0;
                while got < bytes {
                    got += s.read(&mut buf).await.unwrap();
                }
            };
            tokio::join!(send, recv);
        }
        let (server, client) = (s.get_ref().1, cl.get_ref().1);
        let theirs = server.negotiated_cipher_suite().unwrap().suite();
        assert_eq!(client.negotiated_cipher_suite().unwrap().suite(), theirs);
        let group = server.negotiated_key_exchange_group().unwrap().name();
        assert_eq!(client.negotiated_key_exchange_group().unwrap().name(), group);
        let retried = server.handshake_kind() == Some(rustls::HandshakeKind::FullWithHelloRetryRequest);
        let _ = std::fs::remove_dir_all(&d);
        Agreed { suite: theirs, group, retried }
    }

    #[tokio::test]
    async fn a_client_that_offers_the_hybrid_first_gets_it_and_one_of_ring_alone_gets_x25519() {
        use rustls::NamedGroup;
        // Whatever the order of the suites (the server's own without AES).
        for aes in [true, false] {
            // As the apps and a browser of today: the hybrid first.
            let pq = handshake(aes, false, 0, provider(true)).await;
            assert_eq!((pq.group, pq.retried), (NamedGroup::X25519MLKEM768, false), "aes {aes}");
            // A client of ring alone: X25519, in one round trip.
            let old = handshake(aes, false, 0, ring::default_provider()).await;
            assert_eq!((old.group, old.retried), (NamedGroup::X25519, false), "aes {aes}");
            // TLS 1.2 has no hybrid.
            let tls12 = handshake(aes, true, 0, provider(true)).await;
            assert_eq!(tls12.group, NamedGroup::X25519, "aes {aes}");
        }
        // The suite is still chosen as before: ChaCha20 without AES.
        assert_eq!(handshake(false, false, 0, provider(true)).await.suite, CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
    }

    #[tokio::test]
    async fn without_aes_the_server_picks_chacha() {
        assert_eq!(negotiated(false, false).await, CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
        assert_eq!(negotiated(false, true).await, CipherSuite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256);
        // With AES the client's order: ring's client puts AES-256-GCM first.
        assert_eq!(negotiated(true, false).await, CipherSuite::TLS13_AES_256_GCM_SHA384);
    }

    /// What each order costs on this CPU, both ends in this process. Not a
    /// test: `cargo test --release -p vrelay-net --lib tls::tests::cost -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "a measurement"]
    async fn cost() {
        let mb = 256;
        for aes in [true, false] {
            let t = std::time::Instant::now();
            let suite = pair(aes, false, mb << 20).await;
            println!("{suite:?}: {mb} MB in {:.2} s, {:.0} MB/s (seal and open)", t.elapsed().as_secs_f64(), mb as f64 / t.elapsed().as_secs_f64());
        }
    }

    #[test]
    fn the_order_without_aes_keeps_every_suite() {
        let (with, without) = (provider(true), provider(false));
        assert_eq!(with.cipher_suites.len(), without.cipher_suites.len());
        assert_eq!(without.cipher_suites[0].suite(), CipherSuite::TLS13_CHACHA20_POLY1305_SHA256);
        let _ = aes_in_hardware();
    }

    #[test]
    fn a_library_that_asks_rustls_for_the_default_finds_the_hybrid_one() {
        // Two providers are compiled in: without the default installed,
        // `ClientConfig::builder()` (the client of NATS over TLS) panics.
        install_default();
        let default = CryptoProvider::get_default().expect("installed");
        assert_eq!(default.kx_groups[0].name(), rustls::NamedGroup::X25519MLKEM768);
        let _ = rustls::ClientConfig::builder().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
    }

    #[test]
    fn the_groups_are_the_hybrid_then_rings_own() {
        use rustls::NamedGroup;
        let ring = ring::default_provider();
        for p in [provider(true), provider(false)] {
            let groups: Vec<NamedGroup> = p.kx_groups.iter().map(|g| g.name()).collect();
            assert_eq!(groups, [NamedGroup::X25519MLKEM768, NamedGroup::X25519, NamedGroup::secp256r1, NamedGroup::secp384r1]);
            assert_eq!(groups[1..], ring.kx_groups.iter().map(|g| g.name()).collect::<Vec<_>>());
            assert_eq!(p.signature_verification_algorithms.supported_schemes(), ring.signature_verification_algorithms.supported_schemes());
        }
    }
}
