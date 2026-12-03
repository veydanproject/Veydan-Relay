// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `vrelay-config`: every setting of vrelay, the one place of them.
//!
//! Each parameter is declared once, in the table of [`table`] (`table.rs`):
//! its variable, type and unit, default, range, whether a reload takes it,
//! whether it is a secret, what it does and where today's value comes
//! from. Everything else is made from that table:
//!
//! - [`Config::load`]: the typed, immutable [`Config`], from the default,
//!   then the env file (`VRELAY_ENV_FILE`, by default
//!   `/opt/vrelay/etc/vrelay.env`), then the environment, each stronger
//!   than the one before. Every problem is told at once ([`Problems`]).
//! - Secrets: a secret `X` is read only from the file named by `X_FILE`;
//!   `Debug` and [`Config::print`] never show it.
//! - [`Config::print`]: the values in effect, where each came from.
//! - [`docs`]: `spec/config.md` and `deploy/vrelay.env.example`.
//! - [`Config::reload`] and [`Live`]: the parameters marked `reload` are
//!   taken again; the others that changed are reported as needing a restart.
//!
//! The other crates take `&Config` (or a [`Live`]) and never read a
//! variable, nor write a number of their own for a time, a size or a limit
//! (`tests/literals.rs` looks for them).

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod docs;
mod live;
mod quiet;
mod rules;
pub mod served;
mod source;
pub mod table;
pub mod types;

pub use docs::{docs, Docs, EXAMPLE_PATH, REFERENCE_PATH};
pub use live::Live;
pub use quiet::Quiet;
pub use table::*;
pub use types::{AccessMode, Cidr, Consistency, HostPort, KeyRule, LogFormat, LogLevel, Secret, TlsMode};

/// The start of every variable of vrelay.
pub const PREFIX: &str = "VRELAY_";
/// The variable that names the env file; read from the environment only.
pub const ENV_FILE_VAR: &str = "VRELAY_ENV_FILE";
/// The env file when `VRELAY_ENV_FILE` is not set; a missing file is fine.
pub const DEFAULT_ENV_FILE: &str = "/opt/vrelay/etc/vrelay.env";
/// The variable that has the documents test write them anew (`=1`).
pub const BLESS_VAR: &str = "VRELAY_CONFIG_BLESS";
/// Variables of vrelay that are not parameters of the table.
pub const META_VARS: &[&str] = &[ENV_FILE_VAR, BLESS_VAR];

/// One parameter of the table.
#[derive(Debug)]
pub struct Param {
    /// The section, as in the variable: `NET`.
    pub section: &'static str,
    /// The field of the section's struct: `idle_secs`.
    pub field: &'static str,
    /// What the reference calls its type.
    pub type_name: fn() -> String,
    /// The unit at the end of the name, from the type: `_SECS`.
    pub suffix: &'static str,
    /// Read from the file named by `<NAME>_FILE` only.
    pub secret: bool,
    /// The default, as it would be written.
    pub default: &'static str,
    /// The range, in the unit of the name.
    pub range: Option<Bounds>,
    /// Taken again on reload.
    pub reload: bool,
    /// What it does: one or two lines.
    pub doc: &'static str,
    /// Where the default comes from in today's stack.
    pub origin: &'static str,
}

impl Param {
    /// The variable: `VRELAY_NET_IDLE_SECS`.
    pub fn env(&self) -> String {
        format!("{PREFIX}{}_{}", self.section, self.field.to_ascii_uppercase())
    }

    /// The variable an operator writes: the `_FILE` one for a secret.
    pub fn given_as(&self) -> String {
        if self.secret {
            format!("{}_FILE", self.env())
        } else {
            self.env()
        }
    }

    /// `net.idle_secs`.
    pub fn key(&self) -> String {
        format!("{}.{}", self.section.to_ascii_lowercase(), self.field)
    }

    /// The description on one line.
    pub fn doc_line(&self) -> String {
        self.doc.lines().map(str::trim).filter(|l| !l.is_empty()).collect::<Vec<_>>().join(" ")
    }
}

/// A range, both ends in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bounds {
    pub lo: u64,
    pub hi: u64,
}

impl Bounds {
    pub const fn new(lo: u64, hi: u64) -> Self {
        Self { lo, hi }
    }
}

/// A section of the table.
#[derive(Debug)]
pub struct Section {
    /// As in the variables: `NET`.
    pub name: &'static str,
    /// The field of [`Config`]: `net`.
    pub field: &'static str,
    pub doc: &'static str,
    pub params: &'static [Param],
}

/// Every parameter, section by section, in the order of the table.
pub fn params() -> impl Iterator<Item = &'static Param> {
    SECTIONS.iter().flat_map(|s| s.params.iter())
}

/// The parameter of a variable (`VRELAY_NET_IDLE_SECS`, or the `_FILE` of a
/// secret).
pub fn param(env: &str) -> Option<&'static Param> {
    params().find(|p| p.env() == env || p.given_as() == env)
}

pub(crate) fn find(params: &'static [Param], field: &str) -> &'static Param {
    params.iter().find(|p| p.field == field).expect("a field of the table")
}

fn index_of(p: &Param) -> usize {
    params().position(|q| q.section == p.section && q.field == p.field).expect("a parameter of the table")
}

/// Where a value came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// The table.
    Default,
    /// The env file. A variable of the environment that has the value the
    /// file had when the program started counts as the file's: systemd's
    /// EnvironmentFile and compose's env_file put the file there.
    File,
    /// The environment.
    Env,
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Source::Default => "default",
            Source::File => "file",
            Source::Env => "env",
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Origin {
    pub source: Source,
    /// The file a secret was read from.
    pub file: Option<PathBuf>,
}

impl Origin {
    pub const DEFAULT: Origin = Origin { source: Source::Default, file: None };
}

/// What a [`Config`] knows of how it was read.
#[derive(Clone)]
pub(crate) struct Meta {
    pub env_file: PathBuf,
    pub env_file_found: bool,
    /// The values of the env file when the program started (no secrets:
    /// those are never in it).
    pub start: Arc<BTreeMap<String, String>>,
    /// Per parameter, in the order of [`params`].
    pub origins: Vec<Origin>,
    /// What the program reads them for.
    pub mode: Mode,
}

/// What a program reads the settings for: only the sections it uses are
/// checked (a writer's env file needs no name of the relay, nor its keys).
/// A value of a section not used that does not read is left at its
/// default; a secret of one is not read at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Mode {
    /// Every section (`config check` without `--mode`, the tests).
    #[default]
    All,
    /// `vrelay serve`: every section.
    Serve,
    /// `vrelay write`: the store, the bus, the writer, the retention.
    Write,
    /// `vrelay migrate`: the store and the bus.
    Migrate,
    /// `vrelay import` and `vrelay export`: what the writer reads, the kinds
    /// kept in memory only (never imported) and the import's own.
    Import,
    /// `vrelay access` and `vrelay mode`: the access mode, the files of the
    /// members and the invites, the secret of the codes (no store, no bus, no
    /// key of the gate).
    Access,
}

impl Mode {
    /// The sections of the writer beside the log and the admin's.
    const WRITE: &'static [&'static str] = &["STORE", "BUS", "REGION", "WRITE", "RETENTION", "LIMITS", "PRESENCE", "ADMIN", "STATS", "LOG"];
    /// `migrate` makes the stream of the presence from its section.
    const MIGRATE: &'static [&'static str] = &["STORE", "BUS", "REGION", "LIMITS", "PRESENCE", "ADMIN", "LOG"];
    const IMPORT: &'static [&'static str] = &["STORE", "BUS", "REGION", "WRITE", "RETENTION", "LIMITS", "PRESENCE", "IMPORT", "ADMIN", "LOG"];
    const ACCESS: &'static [&'static str] = &["ACCESS"];

    /// Whether the mode reads the section `name` (`NET`, `STORE`, …).
    pub fn uses(self, name: &str) -> bool {
        match self {
            Mode::All | Mode::Serve => true,
            Mode::Write => Self::WRITE.contains(&name),
            Mode::Migrate => Self::MIGRATE.contains(&name),
            Mode::Import => Self::IMPORT.contains(&name),
            Mode::Access => Self::ACCESS.contains(&name),
        }
    }

    /// `serve`, `write`, `migrate`, `import`, `access`, `all`.
    pub fn parse(text: &str) -> Option<Mode> {
        match text {
            "all" => Some(Mode::All),
            "serve" => Some(Mode::Serve),
            "write" => Some(Mode::Write),
            "migrate" => Some(Mode::Migrate),
            "import" => Some(Mode::Import),
            "access" => Some(Mode::Access),
            _ => None,
        }
    }
}

impl Presence {
    /// Whether `PRESENCE_KINDS` may hold `kind`: addressable (the newest
    /// beat of each address kept) or ephemeral (kept as every ephemeral
    /// event is, for `PRESENCE_EPHEMERAL_SECS`).
    pub fn in_memory(kind: u16) -> bool {
        (20_000..30_000).contains(&kind) || (30_000..40_000).contains(&kind)
    }

    /// The kinds of `PRESENCE_KINDS` kept as presence, the newest of each
    /// address: the addressable ones, sorted. One reading for the memory,
    /// the policy and the import.
    pub fn addressable_kinds(&self) -> Vec<u16> {
        let mut k: Vec<u16> = self.kinds.iter().copied().filter(|k| (30_000..40_000).contains(k)).collect();
        k.sort_unstable();
        k.dedup();
        k
    }
}

/// The term of keeping of the kinds of `RETENTION_KINDS`: when the store
/// lets an event go, and so when the relay takes one no more. The authors
/// of a kind of `SUBS_GAP_BACKDATED_KINDS` date it back (NIP-59: up to
/// `SUBS_GAP_BACKDATED_SECS`), so its term counts from that much after its
/// `created_at`: `RETENTION_DAYS` are that many days of real time for a
/// gift wrap too, not two fewer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Term {
    /// `RETENTION_DAYS`; zero keeps for ever.
    pub keep: std::time::Duration,
    /// `RETENTION_KINDS`.
    pub kinds: Vec<u16>,
    /// `SUBS_GAP_BACKDATED_KINDS`.
    pub backdated_kinds: Vec<u16>,
    /// `SUBS_GAP_BACKDATED_SECS`.
    pub backdated: std::time::Duration,
}

impl Term {
    pub fn of(c: &Config) -> Term {
        Term {
            keep: c.retention.days,
            kinds: c.retention.kinds.clone(),
            backdated_kinds: c.subs.gap_backdated_kinds.clone(),
            backdated: c.subs.gap_backdated_secs,
        }
    }

    /// The unix second the term of an event of `kind` made at `created_at`
    /// ends, seen at `now`; `None` for a kind kept for ever. A `created_at`
    /// ahead of `now` counts as `now`, so a clock ahead of the relay's never
    /// stretches the term past `now` + `RETENTION_DAYS` (+ the allowance of
    /// a backdated kind).
    pub fn end(&self, kind: u16, created_at: u64, now: u64) -> Option<u64> {
        if self.keep.is_zero() || !self.kinds.contains(&kind) {
            return None;
        }
        let back = if self.backdated_kinds.contains(&kind) { self.backdated.as_secs() } else { 0 };
        Some(created_at.min(now).saturating_add(back).saturating_add(self.keep.as_secs()))
    }

    /// Whether the term of such an event has ended at `now`: the store would
    /// keep it no time at all.
    pub fn past(&self, kind: u16, created_at: u64, now: u64) -> bool {
        self.end(kind, created_at, now).is_some_and(|end| end <= now)
    }
}

impl Stats {
    /// The name of this process in the store: `VRELAY_STATS_NODE`, or `host`
    /// (the host name of the machine, lower case) when it is empty. An error
    /// when neither is a name of a node.
    pub fn node_name(&self, host: Option<String>) -> Result<String, String> {
        if !self.node.is_empty() {
            return Ok(self.node.clone());
        }
        let host = host.unwrap_or_default();
        if types::node_name_ok(&host) {
            Ok(host)
        } else {
            Err(format!(
                "VRELAY_STATS_NODE: empty, and the host name {host:?} is not a name of a node ([a-z0-9.-], at most {}); give one",
                types::MAX_NODE_NAME
            ))
        }
    }
}

impl Region {
    /// More than one region: `REGION_NAME` is given.
    pub fn is_on(&self) -> bool {
        !self.name.is_empty()
    }

    /// The other regions, each its name and the domain of its JetStream.
    pub fn peer_list(&self) -> Vec<(String, String)> {
        self.peers
            .iter()
            .map(|p| match p.split_once(':') {
                Some((name, domain)) => (name.trim().to_string(), domain.trim().to_string()),
                None => (p.trim().to_string(), p.trim().to_string()),
            })
            .collect()
    }

    /// `subject` of this region as region `to` names it: its one token
    /// that is this region's name made `to` (a wildcard `*` too); `None`
    /// when no token, or more than one, is the name.
    pub fn subject_of(&self, subject: &str, to: &str) -> Option<String> {
        let tokens: Vec<&str> = subject.split('.').collect();
        let mut at = tokens.iter().enumerate().filter(|(_, t)| **t == self.name).map(|(i, _)| i);
        let (Some(i), None) = (at.next(), at.next()) else { return None };
        let mut out: Vec<&str> = tokens;
        out[i] = to;
        Some(out.join("."))
    }

    /// A stream of this region as region `to` names it: its last part after
    /// `_`, this region's name in upper case, made `to`'s; `None` when it
    /// does not end so.
    pub fn stream_of(&self, stream: &str, to: &str) -> Option<String> {
        let stem = stream.strip_suffix(&self.name.to_ascii_uppercase())?.strip_suffix('_')?;
        (!stem.is_empty()).then(|| format!("{stem}_{}", to.to_ascii_uppercase()))
    }
}

/// Every problem of the settings, one line each.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{}", .0.join("\n"))]
pub struct Problems(pub Vec<String>);

impl Problems {
    pub fn lines(&self) -> &[String] {
        &self.0
    }
}

/// What a reload changed.
#[derive(Clone, Debug, Default)]
pub struct Changes {
    /// Changed and taken.
    pub applied: Vec<&'static Param>,
    /// Changed, but kept as they were until a restart.
    pub needs_restart: Vec<&'static Param>,
}

impl Changes {
    /// Of what was taken, those `keep` takes stay taken; the rest are told
    /// as taking a restart (a process that makes its parts once).
    pub fn only(mut self, keep: impl Fn(&Param) -> bool) -> Changes {
        let (taken, kept): (Vec<_>, Vec<_>) = self.applied.into_iter().partition(|p| keep(p));
        self.applied = taken;
        self.needs_restart.extend(kept);
        self
    }

    /// One line a parameter: for the log.
    pub fn lines(&self) -> Vec<String> {
        let taken = self.applied.iter().map(|p| format!("{}: taken", p.given_as()));
        let kept = self.needs_restart.iter().map(|p| format!("{}: changed, takes a restart", p.given_as()));
        taken.chain(kept).collect()
    }
}

/// The result of [`Config::reload`].
#[derive(Clone, Debug)]
pub struct Reload {
    /// The settings before, with the reloadable ones taken anew.
    pub config: Config,
    pub changes: Changes,
}

impl Config {
    /// The settings of this process: its environment and the env file.
    pub fn load() -> Result<Self, Problems> {
        Self::load_for(Mode::All)
    }

    /// The settings of this process, checked for what `mode` uses.
    pub fn load_for(mode: Mode) -> Result<Self, Problems> {
        let (env, problems) = source::process_env();
        Self::build(env, problems, None, mode)
    }

    /// [`Config::load_from`] for what `mode` uses.
    pub fn load_from_for<I, K, V>(mode: Mode, vars: I) -> Result<Self, Problems>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        Self::build(source::given_env(vars), Vec::new(), None, mode)
    }

    /// What the settings were read for.
    pub fn mode(&self) -> Mode {
        self.meta.mode
    }

    /// The settings with `vars` in place of the environment of the process
    /// (tests, tools); `VRELAY_ENV_FILE` among them names the file.
    pub fn load_from<I, K, V>(vars: I) -> Result<Self, Problems>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        Self::build(source::given_env(vars), Vec::new(), None, Mode::All)
    }

    /// Reads the env file and the environment again. The parameters marked
    /// `reload` are taken; any other that changed is listed in
    /// [`Changes::needs_restart`] and keeps its value. With a problem
    /// nothing is taken: the caller keeps `self`.
    pub fn reload(&self) -> Result<Reload, Problems> {
        let (env, problems) = source::process_env();
        self.reload_with(env, problems)
    }

    /// [`Config::reload`] with `vars` in place of the environment.
    pub fn reload_from<I, K, V>(&self, vars: I) -> Result<Reload, Problems>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        self.reload_with(source::given_env(vars), Vec::new())
    }

    fn reload_with(&self, env: BTreeMap<String, String>, problems: Vec<String>) -> Result<Reload, Problems> {
        let fresh = Self::build(env, problems, Some(self.meta.start.clone()), self.meta.mode)?;
        let mut config = self.clone();
        let mut changes = Changes::default();
        config.take_reloadable(&fresh, &mut changes);
        for p in &changes.applied {
            let i = index_of(p);
            config.meta.origins[i] = fresh.meta.origins[i].clone();
        }
        let mut problems = Vec::new();
        rules::check(&config, &mut problems);
        if !problems.is_empty() {
            problems.push("(the new values together with those kept until a restart; nothing taken)".into());
            return Err(Problems(problems));
        }
        quiet::set_every(config.log.quiet_secs);
        Ok(Reload { config, changes })
    }

    fn build(env: BTreeMap<String, String>, mut problems: Vec<String>, start: Option<Arc<BTreeMap<String, String>>>, mode: Mode) -> Result<Self, Problems> {
        let vars = source::Vars::gather(env, &mut problems);
        rules::unknown_names(&vars, &mut problems);
        let start = start.unwrap_or_else(|| Arc::new(vars.file_values()));
        let meta = Meta { env_file: vars.path.clone(), env_file_found: vars.found, start: start.clone(), origins: Vec::new(), mode };
        let mut reader = Reader::new(&vars, &start, mode);
        let config = Config::read_sections(&mut reader, meta);
        let (read_problems, origins) = reader.finish();
        problems.extend(read_problems);
        let Some(mut config) = config else {
            return Err(Problems(problems));
        };
        config.meta.origins = origins;
        rules::check(&config, &mut problems);
        if problems.is_empty() {
            quiet::set_every(config.log.quiet_secs);
            Ok(config)
        } else {
            Err(Problems(problems))
        }
    }

    /// Where the value of a variable came from.
    pub fn source(&self, env: &str) -> Option<Source> {
        let p = param(env)?;
        Some(self.meta.origins[index_of(p)].source)
    }

    /// The env file looked for, and whether it was there.
    pub fn env_file(&self) -> (&Path, bool) {
        (&self.meta.env_file, self.meta.env_file_found)
    }

    /// The values in effect, one variable a line, with where each came from
    /// and `R` for those a reload takes; a secret shows the file it was read
    /// from, never itself.
    pub fn print(&self) -> String {
        let values = self.show_values();
        let mut out = String::new();
        let found = if self.meta.env_file_found { "read" } else { "not there: defaults and the environment only" };
        let _ = writeln!(out, "# vrelay settings. Env file {}: {found}.", self.meta.env_file.display());
        let _ = writeln!(out, "# Each line: the value, where it came from (default, file, env), R if a reload takes it.");
        let mut section = "";
        for (i, p) in params().enumerate() {
            if p.section != section {
                section = p.section;
                let _ = writeln!(out, "\n# {section}");
            }
            let o = &self.meta.origins[i];
            let line = if p.secret {
                let file = o.file.as_ref().map(|f| f.display().to_string()).unwrap_or_default();
                let mark = if values[i].is_empty() { "" } else { "  (secret, not shown)" };
                format!("{}={file}{mark}", p.given_as())
            } else {
                format!("{}={}", p.env(), values[i])
            };
            let row = format!("{line:<60} {:<7} {}", o.source.to_string(), if p.reload { "R" } else { "" });
            let _ = writeln!(out, "{}", row.trim_end());
        }
        out
    }
}

impl Store {
    /// The copies of each datacenter the keyspace is to have, in the order
    /// written: `VRELAY_STORE_REPLICATION`, or, while it is empty,
    /// `VRELAY_STORE_LOCAL_DC` with `VRELAY_STORE_REPLICATION_FACTOR`
    /// copies (the rules refuse the two given apart).
    pub fn datacenters(&self) -> Vec<(String, usize)> {
        if self.replication.is_empty() {
            vec![(self.local_dc.clone(), self.replication_factor)]
        } else {
            self.replication.clone()
        }
    }

    /// The copies of this datacenter (0: it is not among them).
    pub fn local_copies(&self) -> usize {
        self.datacenters().iter().find(|(dc, _)| *dc == self.local_dc).map_or(0, |(_, n)| *n)
    }
}

pub(crate) use source::Reader;

#[cfg(test)]
mod tests;
