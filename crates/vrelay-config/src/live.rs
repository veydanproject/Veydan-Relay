// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The settings of a running program, as a reload changes them.
//!
//! A `tokio::sync::watch` of `Arc<Config>`: a reader takes the current
//! `Arc` (a short read lock and a count, no copy) when a connection opens
//! or a timer ticks, and a task that must act on a change (the log level,
//! the interval of the lists) awaits `changed()`. A hot path keeps the
//! `Arc` it took, so a frame costs nothing. arc-swap would make the read
//! a little cheaper but tells nobody of a change, and tokio is in every
//! crate of vrelay already.

use std::sync::Arc;

use tokio::sync::watch;

use crate::{Changes, Config, Problems};

/// The settings in effect, shared.
pub struct Live {
    tx: watch::Sender<Arc<Config>>,
}

impl Live {
    pub fn new(config: Config) -> Self {
        let (tx, _) = watch::channel(Arc::new(config));
        Self { tx }
    }

    /// The settings now.
    pub fn get(&self) -> Arc<Config> {
        self.tx.borrow().clone()
    }

    /// A receiver that sees every reload that took something.
    pub fn subscribe(&self) -> watch::Receiver<Arc<Config>> {
        self.tx.subscribe()
    }

    /// [`Config::reload`]; what it took is published to every receiver.
    pub fn reload(&self) -> Result<Changes, Problems> {
        let reload = self.get().reload()?;
        Ok(self.publish(reload))
    }

    /// [`Config::reload_from`], `vars` in place of the environment.
    pub fn reload_from<I, K, V>(&self, vars: I) -> Result<Changes, Problems>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let reload = self.get().reload_from(vars)?;
        Ok(self.publish(reload))
    }

    fn publish(&self, reload: crate::Reload) -> Changes {
        if !reload.changes.applied.is_empty() {
            self.tx.send_replace(Arc::new(reload.config));
        }
        reload.changes
    }
}
