// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The lists the policy reads: the keys denied on every server, the groups
//! closed on our relays (both laid by the agent of the server), the members of
//! a team or a channel, and its admins.
//!
//! The three files are read by `veydan-denied`, as vguard reads them: one
//! key (or id) a line, `#` for a comment, a file that does not read keeps
//! the list before. The caller looks at them every `POLICY_REREAD_SECS`
//! ([`Lists::refresh`]) and at once on SIGHUP; the admins come from the
//! settings ([`Lists::with_admins`] after a reload). A connection takes an
//! `Arc<Lists>` when it opens; a new value is swapped in for the next.

use std::collections::HashSet;
use std::sync::Arc;

use veydan_denied::{DeniedGroups, DeniedKeys, KeyList, Refreshed};
use vrelay_config::Config;
use vrelay_proto::Event;

/// What one look at the files did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refreshes {
    pub denied: Refreshed,
    pub groups: Refreshed,
    pub members: Refreshed,
}

/// The lists, shared by every connection.
#[derive(Clone)]
pub struct Lists {
    /// `POLICY_DENIED_KEYS_FILE` (spec/vguard.md, "Denied keys").
    pub denied: Arc<DeniedKeys>,
    /// `POLICY_DENIED_GROUPS_FILE` (spec/vguard.md, "Denied groups").
    pub groups: Arc<DeniedGroups>,
    /// `ACCESS_MEMBERS_FILE`.
    pub members: Arc<KeyList>,
    /// `ACCESS_ADMINS`, 64 lowercase hex.
    pub admins: HashSet<String>,
}

impl Lists {
    /// Nobody denied, no group closed, no member, no admin.
    pub fn none() -> Lists {
        Lists {
            denied: Arc::new(DeniedKeys::none()),
            groups: Arc::new(DeniedGroups::none()),
            members: Arc::new(KeyList::none()),
            admins: HashSet::new(),
        }
    }

    /// The files the settings name, read now; a missing file is an empty
    /// list until it is laid.
    pub fn load(c: &Config) -> Lists {
        let denied = c.policy.denied_keys_file.as_deref().map_or_else(DeniedKeys::none, DeniedKeys::from_file);
        let groups = c.policy.denied_groups_file.as_deref().map_or_else(DeniedGroups::none, DeniedGroups::groups_from_file);
        let members = c.access.members_file.as_deref().map_or_else(KeyList::none, KeyList::from_file);
        Lists { denied: Arc::new(denied), groups: Arc::new(groups), members: Arc::new(members), admins: HashSet::new() }.with_admins(c)
    }

    /// The same lists with the admins of `c`: what a reload swaps in.
    pub fn with_admins(&self, c: &Config) -> Lists {
        Lists { admins: c.access.admins.iter().map(|a| a.to_ascii_lowercase()).collect(), ..self.clone() }
    }

    /// Fixed lists (hex), for tests and tools.
    pub fn fixed(denied: &[&str], groups: &[&str], members: &[&str], admins: &[&str]) -> Lists {
        Lists {
            denied: Arc::new(DeniedKeys::of(denied)),
            groups: Arc::new(DeniedGroups::groups_of(groups)),
            members: Arc::new(KeyList::of(members)),
            admins: admins.iter().map(|a| a.to_ascii_lowercase()).collect(),
        }
    }

    /// One look at every file: what the timer and SIGHUP do.
    pub fn refresh(&self) -> Refreshes {
        Refreshes { denied: self.denied.refresh(), groups: self.groups.refresh(), members: self.members.refresh() }
    }

    pub fn is_admin(&self, key: &str) -> bool {
        if key.bytes().any(|b| b.is_ascii_uppercase()) {
            return self.admins.contains(&key.to_ascii_lowercase());
        }
        self.admins.contains(key)
    }

    /// A member or an admin.
    pub fn admits(&self, key: &str) -> bool {
        self.is_admin(key) || self.members.contains(key)
    }

    /// Whether anybody is denied or any group closed: nearly never, and
    /// then nothing is looked into.
    pub fn denying(&self) -> bool {
        !self.denied.is_empty() || !self.groups.is_empty()
    }

    /// Whether `e` carries an `h` of a closed group; any `h`, not the first
    /// alone (policy.rs:243-254).
    pub fn in_closed_group(&self, e: &Event) -> bool {
        !self.groups.is_empty() && e.values("h").any(|g| self.groups.contains(g))
    }

    /// Whether `e` may go to a client: never an event of a denied key or of
    /// a closed group, whatever asked for it (session.rs:197-210). A peer
    /// gets everything; call this for clients only.
    pub fn hands_out(&self, e: &Event) -> bool {
        if !self.denying() {
            return true;
        }
        !self.denied.contains(e.pubkey().hex().as_str()) && !self.in_closed_group(e)
    }
}

impl std::fmt::Debug for Lists {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lists")
            .field("denied", &self.denied.len())
            .field("groups", &self.groups.len())
            .field("members", &self.members.len())
            .field("admins", &self.admins.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admins_and_members_are_admitted() {
        let (m, a, g) = ("01".repeat(32), "02".repeat(32), "03".repeat(32));
        let lists = Lists::fixed(&[], &[], &[&m], &[&a.to_ascii_uppercase()]);
        assert!(lists.admits(&m) && lists.admits(&a) && !lists.admits(&g));
        assert!(lists.is_admin(&a) && lists.is_admin(&a.to_ascii_uppercase()) && !lists.is_admin(&m));
        assert!(!lists.denying());
        assert!(Lists::fixed(&[&g], &[], &[], &[]).denying() && Lists::fixed(&[], &["x"], &[], &[]).denying());
    }

    #[test]
    fn the_files_are_read_and_read_again() {
        let dir = std::env::temp_dir().join(format!("vrelay-policy-lists-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (keys, groups, members) = (dir.join("denied-keys.txt"), dir.join("denied-groups.txt"), dir.join("members.txt"));
        std::fs::write(&keys, format!("{}\n", "ab".repeat(32))).unwrap();
        let admin = "cd".repeat(32);
        let vars = [
            ("VRELAY_ENV_FILE", "/nonexistent/vrelay.env".to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.example.org".into()),
            ("VRELAY_GATE_REQUIRE_KEY", "no".into()),
            ("VRELAY_POLICY_DENIED_KEYS_FILE", keys.display().to_string()),
            ("VRELAY_POLICY_DENIED_GROUPS_FILE", groups.display().to_string()),
            ("VRELAY_ACCESS_MEMBERS_FILE", members.display().to_string()),
            ("VRELAY_ACCESS_ADMINS", admin.clone()),
        ];
        let c = Config::load_from(vars).unwrap();
        let lists = Lists::load(&c);
        assert!(lists.denied.contains(&"ab".repeat(32)) && lists.groups.is_empty() && lists.members.is_empty());
        assert!(lists.is_admin(&admin));
        std::fs::write(&groups, "g1\n").unwrap();
        std::fs::write(&members, format!("{}\n", "ef".repeat(32))).unwrap();
        let r = lists.refresh();
        assert_eq!((r.denied, r.groups, r.members), (Refreshed::Same, Refreshed::Loaded(1), Refreshed::Loaded(1)));
        assert!(lists.groups.contains("g1") && lists.admits(&"ef".repeat(32)));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
