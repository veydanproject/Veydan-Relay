// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! `vrelay access …`: the members and the invites of a team or a channel,
//! on their files, as `vguard access …` kept them (Veydan-Guard,
//! crates/vguard/src/main.rs `access`), so a server needs no vguard for its
//! command line:
//!
//! - `vrelay access mode`: the access mode (`vrelay mode` too);
//! - `vrelay access members list|add <key>|remove <key>`, a key as an npub
//!   or 64 hex: one hex key a line, the key added or removed;
//! - `vrelay access invite [new] [--uses N] [--days D] [--label L]`: the
//!   code, one line (`vi1.<id>.<mac>`, the same key and format as vguard's);
//! - `vrelay access invite list`: `id`, uses left, expires at, made at
//!   (unix seconds), label, a tab between;
//! - `vrelay access invite revoke <id>`: `revoked <id>`.
//!
//! The files are those the relay reads (`ACCESS_MEMBERS_FILE`,
//! `ACCESS_INVITES_FILE`, `ACCESS_SECRET_FILE`), in vguard's formats. Every
//! change is made under `access.lock` beside the members file, the lock of
//! the access API and of vguard ([`FileAccess`]), and written as a new file
//! renamed over the old one; the new file keeps the owner and the mode of
//! the one it replaces. No path is opened through a link, the temporary
//! file has a name no one can guess and is made by this call alone, and
//! the command refuses root: it runs as the relay's user (`runuser -u
//! vrelay --`, as the kit calls it). The running relay reads the members again within
//! `POLICY_REREAD_SECS`, or at once on SIGHUP (`systemctl reload vrelay`),
//! and the invites at every request of the API.
//!
//! Exit codes, as vguard's: 0 done, 1 it did not work, 2 the settings do not
//! allow it (an open server, or settings that do not read).

use std::fs::{File, Metadata, Permissions};
use std::io::Write;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Args, Subcommand};
use vrelay_config::{AccessMode, Config};
use vrelay_policy::access::key_hex;
use vrelay_policy::api::AccessFiles;
use vrelay_policy::files::FileAccess;
use vrelay_policy::invites::{self, Invite, InviteKey, Rules};
use vrelay_policy::Lists;

/// The mode of a file made where none was before: the owner alone, as the
/// access API writes them.
const OWNER_ONLY: u32 = 0o600;
/// The bits of a mode that are the permissions.
const PERMISSIONS: u32 = 0o777;
const EXIT_SETTINGS: u8 = 2;

#[derive(Subcommand)]
pub enum AccessCmd {
    /// Print the access mode (open, team, channel).
    Mode,
    /// A new invite: its code on stdout, one line. `invite list`, `invite
    /// revoke <id>`: the invites.
    Invite(InviteCmd),
    /// The members: `list`, `add <npub|hex>`, `remove <npub|hex>`.
    Members {
        #[command(subcommand)]
        what: MembersCmd,
    },
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct InviteCmd {
    #[command(subcommand)]
    what: Option<InviteSub>,
    #[command(flatten)]
    new: NewInvite,
}

/// What a new invite is: vguard's flags and defaults.
#[derive(Args, Clone, Debug, Default)]
pub struct NewInvite {
    /// How many keys the code lets in (1 when not given).
    #[arg(long)]
    pub uses: Option<u32>,
    /// How many days it is good for (7 when not given).
    #[arg(long)]
    pub days: Option<u32>,
    /// A note for the admin: who it is for.
    #[arg(long, default_value = "")]
    pub label: String,
}

#[derive(Subcommand)]
enum InviteSub {
    /// A new invite (what `invite` alone does).
    New(NewInvite),
    /// One invite a line: id, uses left, expires at, made at (unix seconds), label; tab between.
    List,
    /// The code of the invite opens nothing more.
    Revoke { id: String },
}

#[derive(Subcommand)]
pub enum MembersCmd {
    /// One key a line, hex.
    List,
    /// Admit a key.
    Add { key: String },
    /// Take a key off the list.
    Remove { key: String },
}

/// Why a command did not run.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    /// The settings do not allow it (exit 2).
    Settings(String),
    /// It did not work (exit 1).
    Failed(String),
}

fn failed(e: impl Into<String>) -> Refused {
    Refused::Failed(e.into())
}

/// The access files of a server that is not open.
pub struct Files {
    access: FileAccess,
    members: PathBuf,
    invites: PathBuf,
    key: InviteKey,
    rules: Rules,
}

impl Files {
    /// The files the settings name; an open server has none.
    pub fn open(c: &Config) -> Result<Files, Refused> {
        let a = &c.access;
        if a.mode == AccessMode::Open {
            return Err(Refused::Settings(
                "this server is open (VRELAY_ACCESS_MODE=open): members and invites are for a team or a channel".into(),
            ));
        }
        let need = |what: &str| Refused::Settings(format!("{what} is not set"));
        let members = a.members_file.clone().ok_or_else(|| need("VRELAY_ACCESS_MEMBERS_FILE"))?;
        let invites = a.invites_file.clone().ok_or_else(|| need("VRELAY_ACCESS_INVITES_FILE"))?;
        let secret = a.secret.as_ref().ok_or_else(|| need("VRELAY_ACCESS_SECRET_FILE"))?;
        Ok(Files {
            access: FileAccess::new(c, Lists::none().members),
            members,
            invites,
            key: InviteKey::new(secret.expose().as_bytes()),
            rules: Rules::from_config(c),
        })
    }

    /// The members as the file has them, sorted (what the relay admits).
    pub fn members(&self) -> Vec<String> {
        self.access.members()
    }

    /// Admits `key` (npub or hex): its hex. A member already: nothing written.
    pub fn add_member(&self, key: &str) -> Result<String, Refused> {
        let key = key_of(key)?;
        let _lock = self.lock()?;
        let mut text = read(&self.members)?;
        if self.access.members().contains(&key) {
            return Ok(key);
        }
        // vguard appended the line; here the file with the line is written
        // anew, so a reader never sees half of it.
        if !text.is_empty() && !text.ends_with(b"\n") {
            text.push(b'\n');
        }
        text.extend_from_slice(format!("{key}\n").as_bytes());
        replace(&self.members, &text, &[&self.invites])?;
        Ok(key)
    }

    /// Takes `key` off the list: its hex. The file is written as vguard wrote
    /// it then: the keys left, sorted, one a line.
    pub fn remove_member(&self, key: &str) -> Result<String, Refused> {
        let key = key_of(key)?;
        let _lock = self.lock()?;
        read(&self.members)?;
        let members = self.access.members();
        if !members.contains(&key) {
            return Err(failed(format!("{key} is not a member")));
        }
        let mut rest: Vec<String> = members.into_iter().filter(|k| *k != key).collect();
        rest.sort_unstable();
        rest.dedup();
        let text: String = rest.iter().map(|k| format!("{k}\n")).collect();
        replace(&self.members, text.as_bytes(), &[&self.invites])?;
        Ok(key)
    }

    /// The invites as the file lists them.
    pub fn invites(&self) -> Result<Vec<Invite>, Refused> {
        self.parsed()
    }

    fn parsed(&self) -> Result<Vec<Invite>, Refused> {
        let text = self.access.invites().map_err(failed)?;
        invites::parse(text.as_deref()).map_err(|e| failed(format!("{}: {e}", self.invites.display())))
    }

    /// A new invite at `now`: its code and its entry. `random` gives the 8
    /// bytes of a try of its id.
    pub fn new_invite(&self, asked: &NewInvite, now: u64, random: impl FnMut() -> [u8; 8]) -> Result<(String, Invite), Refused> {
        let uses = asked.uses.unwrap_or(invites::NEW_DEFAULT.0);
        let days = asked.days.unwrap_or(invites::NEW_DEFAULT.1);
        invites::check_new(&self.rules, uses, days, &asked.label).map_err(failed)?;
        let _lock = self.lock()?;
        let mut list = self.parsed()?;
        let invite = invites::create(&mut list, &self.rules, uses, days, &asked.label, now, random).map_err(failed)?;
        replace(&self.invites, &invites::render(&list, now, self.rules.keep_secs), &[&self.members])?;
        Ok((self.key.code_of(&invite.id), invite))
    }

    /// Takes the invite `id` off the list; false when it was not listed.
    pub fn revoke(&self, id: &str, now: u64) -> Result<bool, Refused> {
        let _lock = self.lock()?;
        let mut list = self.parsed()?;
        if !invites::revoke(&mut list, id) {
            return Ok(false);
        }
        replace(&self.invites, &invites::render(&list, now, self.rules.keep_secs), &[&self.members])?;
        Ok(true)
    }

    /// `access.lock`, shared with the relay, never opened through a link.
    /// Made by this call (and only then: a file that was there, a link, a
    /// hard link, is never given another owner), it takes the owner of the
    /// access files, or the relay could not take it.
    fn lock(&self) -> Result<File, Refused> {
        let path = self.members.with_file_name("access.lock");
        let (made, file) = vrelay_policy::files::open_lock(&self.members).map_err(failed)?;
        if made {
            if let Some(like) = like(&path, &[&self.members, &self.invites]) {
                keep_owner(&file, &like).map_err(|e| failed(format!("{}: {e}", path.display())))?;
            }
        }
        Ok(file)
    }
}

fn key_of(s: &str) -> Result<String, Refused> {
    key_hex(s).ok_or_else(|| failed(format!("{s:?} is not an npub or a key of 64 hex")))
}

/// The bytes of `path`; none when there is no file. A link is refused.
fn read(path: &Path) -> Result<Vec<u8>, Refused> {
    match vrelay_policy::files::read_no_link(path) {
        Ok(b) => Ok(b),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(failed(format!("{}: {e}", path.display()))),
    }
}

/// The file whose owner and mode a new `path` takes: `path` itself, else
/// the first of `others` that is there; a link is not looked through.
fn like(path: &Path, others: &[&Path]) -> Option<Metadata> {
    std::iter::once(path).chain(others.iter().copied()).find_map(|p| std::fs::symlink_metadata(p).ok().filter(Metadata::is_file))
}

/// `file` given the owner and the group of `like`. Root may; anybody else
/// only when they are the same already, or for the group of a member of it.
fn keep_owner(file: &File, like: &Metadata) -> std::io::Result<()> {
    let now = file.metadata()?;
    if (now.uid(), now.gid()) == (like.uid(), like.gid()) {
        return Ok(());
    }
    if std::os::unix::fs::fchown(file, Some(like.uid()), Some(like.gid())).is_ok() {
        return Ok(());
    }
    if now.uid() == like.uid() && std::os::unix::fs::fchown(file, None, Some(like.gid())).is_ok() {
        return Ok(());
    }
    Err(std::io::Error::other(format!(
        "cannot give it the owner {}:{} the relay reads it as; run as root or as the user of the relay",
        like.uid(),
        like.gid()
    )))
}

/// `text` as the new `path`: a temporary file beside it of a name no one
/// can guess, made by this call (never one that was there, never through
/// a link), of the owner and the mode of the file it replaces (or of the
/// first of `others` there), renamed over it. A `path` that is a link is
/// refused. Nothing is changed when any step fails.
fn replace(path: &Path, text: &[u8], others: &[&Path]) -> Result<(), Refused> {
    if std::fs::symlink_metadata(path).is_ok_and(|m| !m.is_file()) {
        return Err(failed(format!("{} is not a file (a symbolic link?): refused", path.display())));
    }
    let like = like(path, others);
    let mode = like.as_ref().map_or(OWNER_ONLY, |m| m.mode() & PERMISSIONS);
    let tmp = vrelay_policy::files::temp_beside(path);
    let written = (|| {
        let mut f = vrelay_policy::files::create_new(&tmp, mode)?;
        // The mode whatever the umask.
        f.set_permissions(Permissions::from_mode(mode))?;
        if let Some(like) = &like {
            keep_owner(&f, like)?;
        }
        f.write_all(text)?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    written.map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        failed(format!("{}: {e}", path.display()))
    })
}

fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

/// What a command prints on stdout, one line each.
pub fn lines(c: &Config, cmd: AccessCmd, now: u64, random: impl FnMut() -> [u8; 8]) -> Result<Vec<String>, Refused> {
    match cmd {
        AccessCmd::Mode => Ok(vec![c.access.mode.as_str().to_string()]),
        AccessCmd::Invite(InviteCmd { what, new }) => {
            let files = Files::open(c)?;
            match what {
                None => Ok(vec![files.new_invite(&new, now, random)?.0]),
                Some(InviteSub::New(new)) => Ok(vec![files.new_invite(&new, now, random)?.0]),
                Some(InviteSub::List) => Ok(files
                    .invites()?
                    .into_iter()
                    .map(|i| format!("{}\t{}\t{}\t{}\t{}", i.id, i.uses_left, i.expires_at, i.created_at, i.label))
                    .collect()),
                Some(InviteSub::Revoke { id }) => match files.revoke(&id, now)? {
                    true => Ok(vec![format!("revoked {id}")]),
                    false => Err(failed(format!("no invite {id}"))),
                },
            }
        }
        AccessCmd::Members { what } => {
            let files = Files::open(c)?;
            match what {
                MembersCmd::List => Ok(files.members()),
                MembersCmd::Add { key } => Ok(vec![files.add_member(&key)?]),
                MembersCmd::Remove { key } => Ok(vec![files.remove_member(&key)?]),
            }
        }
    }
}

/// Why `vrelay access` does not run as `euid`: root writes in a folder the
/// relay's user may write (a link planted there gave that user any file of
/// the machine: a second security review). The one way is as that user.
pub fn refuse_root(euid: u32) -> Option<String> {
    (euid == 0).then(|| {
        "it does not run as root: the access files are in a folder the relay's user writes. Run it as that user: \
         runuser -u vrelay -- vrelay access … (the kit's veydan-server members, invite and mode do so)"
            .to_string()
    })
}

/// `vrelay access …`: the lines on stdout, a refusal on stderr.
pub fn run(c: &Config, cmd: AccessCmd) -> ExitCode {
    use ring::rand::SecureRandom;
    // SAFETY: geteuid has no precondition and cannot fail.
    if let Some(why) = refuse_root(unsafe { libc::geteuid() }) {
        eprintln!("vrelay: access: {why}");
        return ExitCode::FAILURE;
    }
    let rng = ring::rand::SystemRandom::new();
    let mut probe = [0u8; 8];
    if rng.fill(&mut probe).is_err() {
        eprintln!("vrelay: access: the random of the system failed");
        return ExitCode::FAILURE;
    }
    let random = || {
        let mut b = [0u8; 8];
        let _ = rng.fill(&mut b);
        b
    };
    match lines(c, cmd, unix_now(), random) {
        Ok(out) => {
            let mut stdout = std::io::stdout().lock();
            for l in out {
                if writeln!(stdout, "{l}").is_err() {
                    return ExitCode::FAILURE;
                }
            }
            ExitCode::SUCCESS
        }
        Err(Refused::Settings(e)) => {
            eprintln!("vrelay: access: {e}");
            ExitCode::from(EXIT_SETTINGS)
        }
        Err(Refused::Failed(e)) => {
            eprintln!("vrelay: access: {e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vrelay_config::Mode;

    /// What vguard 0.7.1 (Veydan-Guard) made with this secret, after
    /// `vguard access members add` of two keys, `vguard access
    /// invite --uses 3 --days 7 --label designers` and `… --uses 1 --days 30`.
    const SECRET: &str = "3f1c0a9e8b7d6c5f4e3d2c1b0a99887766554433221100ffeeddccbbaa998877\n";
    const G: &str = "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798";
    const G2: &str = "c6047f9441ed7d6d3045406e95c07cd85c778e4b8cef3ca7abac09b95c709ee5";
    const G3: &str = "f9308a019258c31049344f85f89d5229b531c845836f99b08601f113bce036f9";
    const CODES: [&str; 2] = ["vi1.ca00c5e3cb5ae55e.d6afbf024912706d", "vi1.5bbe22dd92497035.b393288532228a06"];
    const INVITES: &str = "[\n  {\n    \"id\": \"ca00c5e3cb5ae55e\",\n    \"label\": \"designers\",\n    \"uses_left\": 3,\n    \"expires_at\": 1795930835,\n    \"created_at\": 1795326035\n  },\n  {\n    \"id\": \"5bbe22dd92497035\",\n    \"label\": \"\",\n    \"uses_left\": 1,\n    \"expires_at\": 1797918035,\n    \"created_at\": 1795326035\n  }\n]\n";
    /// What `vguard access invite list` printed for them.
    const LISTED: [&str; 2] = ["ca00c5e3cb5ae55e\t3\t1795930835\t1795326035\tdesigners", "5bbe22dd92497035\t1\t1797918035\t1795326035\t"];
    const NOW: u64 = 1_795_326_100;

    fn dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vrelay-access-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// The files of vguard in `d`, and the settings that name them.
    fn vguard_files(d: &Path, mode: &str) -> Config {
        std::fs::write(d.join("access.key"), SECRET).unwrap();
        std::fs::write(d.join("members.txt"), format!("{G}\n{G2}\n")).unwrap();
        std::fs::write(d.join("invites.json"), INVITES).unwrap();
        let vars = [
            ("VRELAY_ENV_FILE", "/nonexistent/vrelay.env".to_string()),
            ("VRELAY_ACCESS_MODE", mode.into()),
            ("VRELAY_ACCESS_MEMBERS_FILE", d.join("members.txt").display().to_string()),
            ("VRELAY_ACCESS_INVITES_FILE", d.join("invites.json").display().to_string()),
            ("VRELAY_ACCESS_SECRET_FILE", d.join("access.key").display().to_string()),
            ("VRELAY_ACCESS_PUBLIC_URL", "https://relay.example.org".into()),
        ];
        Config::load_from_for(Mode::Access, vars).unwrap_or_else(|p| panic!("{p}"))
    }

    fn run_on(c: &Config, args: &[&str]) -> Result<Vec<String>, Refused> {
        use clap::Parser;
        #[derive(Parser)]
        struct Cli {
            #[command(subcommand)]
            cmd: AccessCmd,
        }
        let cli = Cli::try_parse_from(std::iter::once("access").chain(args.iter().copied())).unwrap_or_else(|e| panic!("{args:?}: {e}"));
        let mut n = 0u8;
        lines(c, cli.cmd, NOW, move || {
            n += 1;
            [n; 8]
        })
    }

    #[test]
    fn what_vguard_wrote_is_listed_as_vguard_listed_it() {
        let d = dir("vguard");
        let c = vguard_files(&d, "team");
        assert_eq!(run_on(&c, &["mode"]).unwrap(), ["team"]);
        assert_eq!(run_on(&c, &["members", "list"]).unwrap(), [G, G2]);
        assert_eq!(run_on(&c, &["invite", "list"]).unwrap(), LISTED);
        // The codes vguard made are this key's codes.
        let f = Files::open(&c).unwrap();
        for code in CODES {
            let id = f.key.id_of(code).unwrap_or_else(|| panic!("{code}"));
            assert_eq!(f.key.code_of(&id), code);
        }
        // Revoked: gone from the file, the other as vguard wrote it.
        assert_eq!(run_on(&c, &["invite", "revoke", "5bbe22dd92497035"]).unwrap(), ["revoked 5bbe22dd92497035"]);
        assert_eq!(run_on(&c, &["invite", "revoke", "5bbe22dd92497035"]), Err(failed("no invite 5bbe22dd92497035")));
        assert_eq!(run_on(&c, &["invite", "list"]).unwrap(), LISTED[..1]);
        let left = std::fs::read_to_string(d.join("invites.json")).unwrap();
        assert_eq!(left, INVITES.split("  },\n  {").next().unwrap().to_string() + "  }\n]\n");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_new_invite_is_a_code_of_vguards_format() {
        let d = dir("new");
        let c = vguard_files(&d, "channel");
        // vguard's way and the new word, with vguard's defaults.
        let code = run_on(&c, &["invite", "--uses", "2", "--days", "3", "--label", "for Anna"]).unwrap();
        let code2 = run_on(&c, &["invite", "new"]).unwrap();
        let f = Files::open(&c).unwrap();
        let list = f.invites().unwrap();
        assert_eq!(list.len(), 4);
        let (a, b) = (&list[2], &list[3]);
        assert_eq!((a.uses_left, a.expires_at, a.created_at, a.label.as_str()), (2, NOW + 3 * 86_400, NOW, "for Anna"));
        assert_eq!((b.uses_left, b.expires_at, b.label.as_str()), (1, NOW + 7 * 86_400, ""));
        for (code, i) in [(&code[0], a), (&code2[0], b)] {
            let mut parts = code.split('.');
            assert_eq!(parts.next(), Some("vi1"));
            assert_eq!(parts.next(), Some(i.id.as_str()));
            let mac = parts.next().unwrap();
            assert!(mac.len() == 16 && mac.bytes().all(|b| b.is_ascii_hexdigit()) && parts.next().is_none(), "{code}");
            assert_eq!(f.key.id_of(code).as_deref(), Some(i.id.as_str()));
        }
        // The first id tried is taken: another.
        assert_ne!(a.id, b.id);
        // The file is vguard's: what it wrote reads back byte for byte.
        let text = std::fs::read(d.join("invites.json")).unwrap();
        assert_eq!(invites::render(&invites::parse(Some(&text)).unwrap(), NOW, f.rules.keep_secs), text);
        assert!(String::from_utf8(text).unwrap().starts_with(&INVITES[..INVITES.len() - 3]));
        // The bounds of the API.
        assert_eq!(run_on(&c, &["invite", "--uses", "0"]), Err(failed("uses: 1 to 10000")));
        assert_eq!(run_on(&c, &["invite", "new", "--days", "366"]), Err(failed("days: 1 to 365")));
        assert_eq!(f.invites().unwrap().len(), 4, "nothing written");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn members_are_added_and_removed_as_vguard_did() {
        let d = dir("members");
        let c = vguard_files(&d, "team");
        let members = d.join("members.txt");
        // An npub, as hex; a member already: nothing written.
        let npub = nostr::prelude::ToBech32::to_bech32(&nostr::prelude::PublicKey::from_hex(G3).unwrap()).unwrap();
        assert!(npub.starts_with("npub1"), "{npub}");
        assert_eq!(run_on(&c, &["members", "add", &npub]).unwrap(), [G3]);
        assert_eq!(std::fs::read_to_string(&members).unwrap(), format!("{G}\n{G2}\n{G3}\n"), "appended, as vguard did");
        assert_eq!(run_on(&c, &["members", "add", G3]).unwrap(), [G3]);
        assert_eq!(std::fs::read_to_string(&members).unwrap().lines().count(), 3);
        // A comment stays on an add; a file without its last newline gets one.
        std::fs::write(&members, format!("# the team\n{G2}")).unwrap();
        run_on(&c, &["members", "add", G]).unwrap();
        assert_eq!(std::fs::read_to_string(&members).unwrap(), format!("# the team\n{G2}\n{G}\n"));
        assert_eq!(run_on(&c, &["members", "list"]).unwrap(), [G, G2]);
        // A removal writes the rest sorted, as vguard's.
        assert_eq!(run_on(&c, &["members", "remove", G2]).unwrap(), [G2]);
        assert_eq!(std::fs::read_to_string(&members).unwrap(), format!("{G}\n"));
        assert_eq!(run_on(&c, &["members", "remove", G2]), Err(failed(format!("{G2} is not a member"))));
        assert!(matches!(run_on(&c, &["members", "add", "nope"]), Err(Refused::Failed(e)) if e.contains("not an npub")));
        // No file yet: made.
        std::fs::remove_file(&members).unwrap();
        assert_eq!(run_on(&c, &["members", "list"]).unwrap(), Vec::<String>::new());
        run_on(&c, &["members", "add", G2]).unwrap();
        assert_eq!(std::fs::read_to_string(&members).unwrap(), format!("{G2}\n"));
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_new_file_keeps_the_mode_of_the_old() {
        let d = dir("modes");
        let c = vguard_files(&d, "team");
        let mode = |p: &str| std::fs::metadata(d.join(p)).unwrap().permissions().mode() & PERMISSIONS;
        // As the kit lays them: 0660, the group of the relay's.
        for f in ["members.txt", "invites.json"] {
            std::fs::set_permissions(d.join(f), Permissions::from_mode(0o660)).unwrap();
        }
        run_on(&c, &["members", "remove", G]).unwrap();
        run_on(&c, &["invite", "new"]).unwrap();
        assert_eq!((mode("members.txt"), mode("invites.json")), (0o660, 0o660));
        assert!(d.join("access.lock").exists(), "the lock of the API");
        // No invites yet: the file takes the mode of the members.
        std::fs::remove_file(d.join("invites.json")).unwrap();
        run_on(&c, &["invite", "new"]).unwrap();
        assert_eq!(mode("invites.json"), 0o660);
        assert_eq!(std::fs::read_dir(&d).unwrap().filter(|e| e.as_ref().unwrap().file_name().to_string_lossy().contains(".tmp.")).count(), 0, "no temporary left");
        // A file that cannot be read is not written over.
        std::fs::set_permissions(d.join("members.txt"), Permissions::from_mode(0o000)).unwrap();
        if std::fs::read(d.join("members.txt")).is_err() {
            assert!(matches!(run_on(&c, &["members", "add", G3]), Err(Refused::Failed(e)) if e.contains("members.txt")));
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// N5 of the second review, run as a plain user: a link planted at the
    /// temporary name (`members.tmp.<pid>`, known beforehand), at
    /// `access.lock` or at `members.txt` itself never leads the command to
    /// a file outside the folder; root is refused before anything.
    #[test]
    fn a_planted_link_leads_nowhere_and_root_is_refused() {
        let d = dir("links");
        let c = vguard_files(&d, "team");
        let outside = d.with_extension("outside");
        std::fs::write(&outside, "root:x:0:0\n").unwrap();
        let before = std::fs::metadata(&outside).unwrap();
        let untouched = || {
            let now = std::fs::metadata(&outside).unwrap();
            assert_eq!(std::fs::read_to_string(&outside).unwrap(), "root:x:0:0\n");
            assert_eq!((now.mode(), now.uid(), now.gid()), (before.mode(), before.uid(), before.gid()));
        };
        // The names of the versions before.
        std::os::unix::fs::symlink(&outside, d.join(format!("members.tmp.{}", std::process::id()))).unwrap();
        std::os::unix::fs::symlink(&outside, d.join(format!("invites.tmp.{}", std::process::id()))).unwrap();
        run_on(&c, &["members", "add", G3]).unwrap();
        run_on(&c, &["invite", "new"]).unwrap();
        untouched();
        assert!(std::fs::read_to_string(d.join("members.txt")).unwrap().contains(G3));
        // The lock a link.
        std::fs::remove_file(d.join("access.lock")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("access.lock")).unwrap();
        assert!(matches!(run_on(&c, &["members", "remove", G3]), Err(Refused::Failed(e)) if e.contains("symbolic link")));
        std::fs::remove_file(d.join("access.lock")).unwrap();
        // The members file a link: neither read nor replaced.
        std::fs::remove_file(d.join("members.txt")).unwrap();
        std::os::unix::fs::symlink(&outside, d.join("members.txt")).unwrap();
        assert!(matches!(run_on(&c, &["members", "add", G2]), Err(Refused::Failed(_))));
        assert!(std::fs::symlink_metadata(d.join("members.txt")).unwrap().file_type().is_symlink(), "left as it was");
        untouched();
        assert!(refuse_root(0).is_some_and(|w| w.contains("runuser -u vrelay")));
        assert_eq!(refuse_root(1000), None);
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_file(&outside);
    }

    #[test]
    fn an_open_server_has_no_members_nor_invites() {
        let d = dir("open");
        let c = vguard_files(&d, "open");
        assert_eq!(run_on(&c, &["mode"]).unwrap(), ["open"]);
        for args in [&["members", "list"][..], &["invite", "list"], &["invite", "--uses", "1"]] {
            assert!(matches!(run_on(&c, args), Err(Refused::Settings(e)) if e.contains("open")), "{args:?}");
        }
        let _ = std::fs::remove_dir_all(&d);
    }
}
