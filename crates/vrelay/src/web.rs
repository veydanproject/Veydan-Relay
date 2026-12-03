// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The plain HTTP side: the access API of vrelay-policy (its files on a
//! blocking task) and `/manifest.json` from `INFO_MANIFEST_FILE`. The
//! relay information document (NIP-11) vrelay-net answers itself.

use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use vrelay_net::{Http, HttpReq, HttpResp};
use vrelay_policy::api::{self, Api, Request};
use vrelay_policy::files::FileAccess;

use crate::relay::Relay;

const NOT_FOUND: u16 = 404;
const OK: u16 = 200;
const INTERNAL: u16 = 500;
/// What a browser sees at the relay's address.
const PAGE: &str = "<!doctype html><title>Veydan relay</title><p>This is a relay of the Veydan network. Please use a Nostr client to connect.</p>\n";

pub struct Web {
    relay: Arc<Relay>,
    api: Arc<Api>,
    files: Arc<FileAccess>,
}

impl Web {
    pub fn new(relay: Arc<Relay>, api: Api) -> Web {
        let c = relay.live.get();
        let files = FileAccess::new(&c, relay.lists().members.clone());
        Web { relay, api: Arc::new(api), files: Arc::new(files) }
    }

    async fn manifest(&self) -> HttpResp {
        let Some(path) = self.relay.live.get().info.manifest_file.clone() else {
            return HttpResp::status(NOT_FOUND);
        };
        match tokio::fs::read(&path).await {
            Ok(body) => HttpResp::json(OK, body).with_header("cache-control", "no-cache"),
            Err(e) => {
                tracing::debug!(path = %path.display(), "the manifest: {e}");
                HttpResp::status(NOT_FOUND)
            }
        }
    }
}

fn is_api(path: &str) -> bool {
    path == api::MEDIA || path.starts_with(api::MEDIA) && path[api::MEDIA.len()..].starts_with('/') || path.starts_with(api::BASE)
}

impl Http for Web {
    async fn http(&self, req: HttpReq) -> HttpResp {
        if req.path == "/manifest.json" && matches!(req.method.as_str(), "GET" | "HEAD") {
            return self.manifest().await;
        }
        if req.path == "/" && req.method == "GET" {
            // A browser at the address, as strfry answered it: a page, not 404.
            return HttpResp { status: OK, headers: vec![("content-type".into(), "text/html".into())], body: PAGE.into() };
        }
        if !is_api(&req.path) {
            return HttpResp::status(NOT_FOUND);
        }
        let (relay, api, files) = (self.relay.clone(), self.api.clone(), self.files.clone());
        let done = tokio::task::spawn_blocking(move || {
            let target = req.target().into_owned();
            let r = Request {
                method: &req.method,
                path_and_query: &target,
                authorization: req.header("authorization"),
                body: &req.body,
                // The address as the limits count it: an IPv6 /64 is one.
                ip: req.counted_as,
            };
            let now = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
            let lists = relay.lists();
            api.handle(&r, &lists, &*files, now, Instant::now(), &mut || relay.random8())
        })
        .await;
        match done {
            Ok(resp) => match resp.json {
                Some(body) => HttpResp::json(resp.status, body),
                None => HttpResp::status(resp.status),
            },
            Err(e) => {
                vrelay_config::rare!(warn, "the access API failed: {e}");
                HttpResp::status(INTERNAL)
            }
        }
    }
}
