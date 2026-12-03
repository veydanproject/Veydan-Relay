// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! TLS done here: a certificate of the test, and its renewal while a
//! connection stays open.

mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{CertificateDer, ServerName};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;

fn cert() -> (String, String, CertificateDer<'static>) {
    let ck = rcgen::generate_simple_self_signed(vec!["relay.test".to_string()]).unwrap();
    (ck.cert.pem(), ck.signing_key.serialize_pem(), ck.cert.der().clone())
}

fn connector(trust: &CertificateDer<'static>) -> TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(trust.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let c = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    TlsConnector::from(Arc::new(c))
}

async fn wss(addr: SocketAddr, trust: &CertificateDer<'static>) -> Result<WebSocketStream<TlsStream<TcpStream>>, String> {
    let tcp = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
    let tls = connector(trust).connect(ServerName::try_from("relay.test").unwrap(), tcp).await.map_err(|e| e.to_string())?;
    let req = format!("wss://relay.test/?key={APP_KEY}").into_client_request().unwrap();
    tokio_tungstenite::client_async(req, tls).await.map(|(w, _)| w).map_err(|e| e.to_string())
}

async fn echo(w: &mut WebSocketStream<TlsStream<TcpStream>>, text: &str) -> String {
    w.send(Message::text(text)).await.unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), w.next()).await.unwrap().unwrap().unwrap() {
            Message::Text(t) if t.as_str() != "hello" => return t.to_string(),
            _ => {}
        }
    }
}

#[tokio::test]
async fn tls_with_a_certificate_and_its_reload() {
    let d = dir();
    let (cert_path, key_path) = (d.join("cert.pem"), d.join("key.pem"));
    let (pem1, key1, der1) = cert();
    std::fs::write(&cert_path, pem1).unwrap();
    std::fs::write(&key_path, key1).unwrap();
    let r = start(vars(&[
        ("VRELAY_TLS_MODE", "files"),
        ("VRELAY_TLS_CERT_FILE", cert_path.to_str().unwrap()),
        ("VRELAY_TLS_KEY_FILE", key_path.to_str().unwrap()),
    ]))
    .await;
    let mut old = wss(r.ws, &der1).await.unwrap();
    assert_eq!(echo(&mut old, "one").await, "one");

    // A renewed certificate: taken by the next connection.
    let (pem2, key2, der2) = cert();
    std::fs::write(&cert_path, pem2).unwrap();
    std::fs::write(&key_path, key2).unwrap();
    assert_eq!(r.handle.reload_tls(), Ok(true));
    let mut new = wss(r.ws, &der2).await.unwrap();
    assert_eq!(echo(&mut new, "two").await, "two");
    assert!(wss(r.ws, &der1).await.is_err(), "the old certificate is gone");
    assert_eq!(echo(&mut old, "still").await, "still", "the open connection keeps its own");

    // A pair that does not read is refused and the one before stays.
    std::fs::write(&key_path, "not a key").unwrap();
    assert!(r.handle.reload_tls().is_err());
    assert!(wss(r.ws, &der2).await.is_ok());

    // Plain bytes on a TLS socket: a failed handshake, nothing else.
    let (_s, status) = raw_ws(r.ws, b"", "").await;
    assert_eq!(status, 0);
    assert!(eventually(|| r.handle.stats().tls_failed >= 2).await);
    r.stop().await;
}
