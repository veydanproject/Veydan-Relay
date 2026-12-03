// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The access files on the disk, as vguard kept them (access_lock.rs,
//! invites.rs:173-190, api.rs): the one place of this crate that touches
//! the disk, so that `members.txt`, `invites.json` and `access.lock` stay
//! what vguard and `vguard access` made and read.
//!
//! - `invites.json`: written by a temporary file beside it, of a name no
//!   one can guess (`invites.tmp.<16 hex>`), made by this call alone
//!   (`O_EXCL`, never through a link), mode 0600, renamed over it.
//! - `members.txt`: read, appended and written anew by veydan-denied.
//! - `access.lock` beside the members file: an exclusive lock across every
//!   read-modify-write, shared with the command line; never opened through
//!   a link.
//!
//! The folder is the relay's: another user that can write it could plant a
//! link where a file is looked for (a second security review). No path
//! here is opened through a link, and no temporary file is one that was
//! there before; `vrelay access` refuses root besides.
//!
//! Blocking and short: the net crate calls it from a blocking task.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use veydan_denied::KeyList;
use vrelay_config::Config;

use crate::api::AccessFiles;

/// The mode of the files written: the owner alone.
const OWNER_ONLY: u32 = 0o600;

/// What an open of a link gives (`O_NOFOLLOW`), in words.
fn no_link(path: &Path, e: std::io::Error) -> std::io::Error {
    if e.raw_os_error() == Some(libc::ELOOP) {
        return std::io::Error::other(format!("{} is a symbolic link: refused", path.display()));
    }
    e
}

/// A name beside `path` no one can guess: `<stem>.tmp.<16 hex>`.
pub fn temp_beside(path: &Path) -> PathBuf {
    use ring::rand::SecureRandom;
    let mut b = [0u8; 8];
    if ring::rand::SystemRandom::new().fill(&mut b).is_err() {
        // No random of the system: the time, still unknown beforehand to
        // the nanosecond, and O_EXCL refuses a name that is there.
        let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        b = (t as u64 ^ u64::from(std::process::id())).to_le_bytes();
    }
    let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
    path.with_extension(format!("tmp.{hex}"))
}

/// A new file at `path`, made by this call (`O_EXCL`: never one that was
/// there, never through a link), of `mode`.
pub fn create_new(path: &Path, mode: u32) -> std::io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|e| no_link(path, e))
}

/// The bytes of `path`, a file and not a link to one.
pub fn read_no_link(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut f = OpenOptions::new().read(true).custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC).open(path).map_err(|e| no_link(path, e))?;
    if !f.metadata()?.is_file() {
        return Err(std::io::Error::other(format!("{} is not a file", path.display())));
    }
    let mut out = Vec::new();
    f.read_to_end(&mut out)?;
    Ok(out)
}

/// `access.lock` beside `members`, opened (made when not there) without
/// following a link: whether this call made it, and the file.
pub fn open_lock(members: &Path) -> Result<(bool, File), String> {
    let path = members.with_file_name("access.lock");
    let shown = |e: std::io::Error| format!("{}: {e}", path.display());
    let open = |create: bool| {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(create)
            .mode(OWNER_ONLY)
            .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
            .open(&path)
            .map_err(|e| no_link(&path, e))
    };
    let (made, file) = match open(true) {
        Ok(f) => (true, f),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (false, open(false).map_err(shown)?),
        Err(e) => return Err(shown(e)),
    };
    if !file.metadata().map_err(shown)?.is_file() {
        return Err(format!("{} is not a file", path.display()));
    }
    file.lock().map_err(shown)?;
    Ok((made, file))
}

/// The files of `ACCESS_MEMBERS_FILE` and `ACCESS_INVITES_FILE`.
pub struct FileAccess {
    members_path: Option<PathBuf>,
    invites_path: Option<PathBuf>,
    /// The members every connection reads ([`crate::Lists::members`]),
    /// read again after a change.
    shared: Arc<KeyList>,
}

impl FileAccess {
    /// The files the settings name; `shared` is the members list of
    /// [`crate::Lists`].
    pub fn new(c: &Config, shared: Arc<KeyList>) -> FileAccess {
        FileAccess { members_path: c.access.members_file.clone(), invites_path: c.access.invites_file.clone(), shared }
    }

    fn members_path(&self) -> Result<&Path, String> {
        self.members_path.as_deref().ok_or_else(|| "VRELAY_ACCESS_MEMBERS_FILE is not set".into())
    }

    fn invites_path(&self) -> Result<&Path, String> {
        self.invites_path.as_deref().ok_or_else(|| "VRELAY_ACCESS_INVITES_FILE is not set".into())
    }

    fn fresh_members(&self) -> Result<KeyList, String> {
        Ok(KeyList::from_file(self.members_path()?))
    }
}

impl AccessFiles for FileAccess {
    type Lock = File;

    fn lock(&self) -> Result<File, String> {
        open_lock(self.members_path()?).map(|(_, f)| f)
    }

    fn invites(&self) -> Result<Option<Vec<u8>>, String> {
        let path = self.invites_path()?;
        match read_no_link(path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("{}: {e}", path.display())),
        }
    }

    fn save_invites(&self, text: &[u8]) -> Result<(), String> {
        let path = self.invites_path()?;
        let tmp = temp_beside(path);
        let written = (|| {
            let mut f = create_new(&tmp, OWNER_ONLY)?;
            f.write_all(text)?;
            f.sync_all()?;
            std::fs::rename(&tmp, path)
        })();
        written.map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            format!("{}: {e}", path.display())
        })
    }

    fn members(&self) -> Vec<String> {
        self.fresh_members().map(|m| m.items()).unwrap_or_default()
    }

    fn add_member(&self, key: &str) -> Result<(), String> {
        self.fresh_members()?.append(key).map_err(|e| e.to_string())
    }

    fn set_members(&self, keys: &[String]) -> Result<(), String> {
        self.fresh_members()?.write_all(keys.iter().map(String::as_str)).map_err(|e| e.to_string())
    }

    fn changed(&self) {
        self.shared.refresh();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_files_are_written_as_vguard_wrote_them() {
        let dir = std::env::temp_dir().join(format!("vrelay-policy-files-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let (members, invites) = (dir.join("members.txt"), dir.join("invites.json"));
        let vars = [
            ("VRELAY_ENV_FILE", "/nonexistent/vrelay.env".to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.example.org".into()),
            ("VRELAY_GATE_REQUIRE_KEY", "no".into()),
            ("VRELAY_ACCESS_MEMBERS_FILE", members.display().to_string()),
            ("VRELAY_ACCESS_INVITES_FILE", invites.display().to_string()),
        ];
        let c = Config::load_from(vars).unwrap();
        let shared = Arc::new(KeyList::from_file(&members));
        let f = FileAccess::new(&c, shared.clone());
        let lock = f.lock().unwrap();
        assert!(dir.join("access.lock").exists());
        assert_eq!(f.invites().unwrap(), None, "no file yet");
        f.save_invites(b"[]\n").unwrap();
        assert_eq!(f.invites().unwrap().as_deref(), Some(&b"[]\n"[..]));
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&invites).unwrap().permissions().mode() & 0o777, 0o600);
        let (a, b) = ("ab".repeat(32), "cd".repeat(32));
        f.add_member(&a).unwrap();
        f.add_member(&b).unwrap();
        assert_eq!(f.members(), [a.clone(), b.clone()]);
        assert!(!shared.contains(&a));
        f.changed();
        assert!(shared.contains(&a), "the shared list read again");
        f.set_members(std::slice::from_ref(&b)).unwrap();
        assert_eq!(std::fs::read_to_string(&members).unwrap(), format!("{b}\n"));
        drop(lock);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod links {
    use super::*;

    /// N5 of the second review: a user who can write the folder planted a
    /// link at `access.lock` or at the temporary name (`invites.tmp.<pid>`,
    /// known beforehand), and the file it named (`/etc/passwd`, run as
    /// root) was opened, truncated and written. Run here as a plain user:
    /// the file outside the folder is the same after.
    #[test]
    fn a_planted_link_is_never_followed() {
        let dir = std::env::temp_dir().join(format!("vrelay-policy-links-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("access")).unwrap();
        let outside = dir.join("passwd");
        std::fs::write(&outside, "root:x:0:0\n").unwrap();
        let (members, invites) = (dir.join("access/members.txt"), dir.join("access/invites.json"));
        let vars = [
            ("VRELAY_ENV_FILE", "/nonexistent/vrelay.env".to_string()),
            ("VRELAY_AUTH_RELAY_HOSTS", "relay.example.org".into()),
            ("VRELAY_GATE_REQUIRE_KEY", "no".into()),
            ("VRELAY_ACCESS_MEMBERS_FILE", members.display().to_string()),
            ("VRELAY_ACCESS_INVITES_FILE", invites.display().to_string()),
        ];
        let c = Config::load_from(vars).unwrap();
        let f = FileAccess::new(&c, Arc::new(KeyList::from_file(&members)));
        let lock = dir.join("access/access.lock");
        std::os::unix::fs::symlink(&outside, &lock).unwrap();
        assert!(f.lock().is_err_and(|e| e.contains("symbolic link")), "the lock is not taken through a link");
        std::fs::remove_file(&lock).unwrap();
        // The name the versions before used, planted.
        std::os::unix::fs::symlink(&outside, dir.join(format!("access/invites.tmp.{}", std::process::id()))).unwrap();
        let _lock = f.lock().unwrap();
        f.save_invites(b"[]\n").unwrap();
        assert_eq!(std::fs::read(&invites).unwrap(), b"[]\n");
        // invites.json itself a link: not read.
        std::fs::remove_file(&invites).unwrap();
        std::os::unix::fs::symlink(&outside, &invites).unwrap();
        assert!(f.invites().is_err_and(|e| e.contains("symbolic link")));
        // A temporary name taken: O_EXCL refuses it, never writes into it.
        let tmp = temp_beside(&invites);
        std::os::unix::fs::symlink(&outside, &tmp).unwrap();
        assert!(create_new(&tmp, OWNER_ONLY).is_err());
        assert_ne!(temp_beside(&invites), temp_beside(&invites), "no name is known beforehand");
        assert_eq!(std::fs::read_to_string(&outside).unwrap(), "root:x:0:0\n", "the file outside is untouched");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
