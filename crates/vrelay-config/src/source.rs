// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! Where the values come from: the environment and the env file, and the
//! reading of one parameter out of them.

use std::collections::BTreeMap;
use std::path::PathBuf;

use crate::types::Type;
use crate::{Mode, Origin, Param, Source, DEFAULT_ENV_FILE, ENV_FILE_VAR, PREFIX};

/// The `VRELAY_*` variables of the process; a value that is not UTF-8 is
/// a problem.
pub(crate) fn process_env() -> (BTreeMap<String, String>, Vec<String>) {
    let mut env = BTreeMap::new();
    let mut problems = Vec::new();
    for (k, v) in std::env::vars_os() {
        let Some(k) = k.to_str().filter(|k| k.starts_with(PREFIX)) else {
            continue;
        };
        match v.into_string() {
            Ok(v) => {
                env.insert(k.to_string(), v);
            }
            Err(_) => problems.push(format!("{k} (env): the value is not UTF-8")),
        }
    }
    (env, problems)
}

pub(crate) fn given_env<I, K, V>(vars: I) -> BTreeMap<String, String>
where
    I: IntoIterator<Item = (K, V)>,
    K: Into<String>,
    V: Into<String>,
{
    vars.into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .filter(|(k, _)| k.starts_with(PREFIX))
        .collect()
}

/// A variable of the env file.
pub(crate) struct Line {
    pub value: String,
    /// From 1.
    pub line: usize,
}

/// The variables of vrelay, from the environment and from the env file.
pub(crate) struct Vars {
    pub env: BTreeMap<String, String>,
    pub file: BTreeMap<String, Line>,
    pub path: PathBuf,
    pub found: bool,
}

impl Vars {
    /// The env file named by `VRELAY_ENV_FILE` (or the default) read beside
    /// `env`; its problems go to `problems`.
    pub fn gather(env: BTreeMap<String, String>, problems: &mut Vec<String>) -> Self {
        let path = PathBuf::from(env.get(ENV_FILE_VAR).map_or(DEFAULT_ENV_FILE, String::as_str));
        let (file, found) = match std::fs::read_to_string(&path) {
            Ok(text) => (parse_env_file(&text, &path.display().to_string(), problems), true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (BTreeMap::new(), false),
            Err(e) => {
                problems.push(format!("{ENV_FILE_VAR}={}: {e}", path.display()));
                (BTreeMap::new(), false)
            }
        };
        Self { env, file, path, found }
    }

    /// The values of the file, for the start snapshot.
    pub fn file_values(&self) -> BTreeMap<String, String> {
        self.file.iter().map(|(k, l)| (k.clone(), l.value.clone())).collect()
    }

    /// `env` or `file:line`.
    pub fn place(&self, name: &str, source: Source) -> String {
        match (source, self.file.get(name)) {
            (Source::File, Some(l)) => format!("{}:{}", self.path.display(), l.line),
            (source, _) => source.to_string(),
        }
    }
}

/// `KEY=value` lines; `#` starts a comment line; a value may be in `"` or
/// `'` (taken as it is inside, no escapes). Only `VRELAY_*` keys are kept:
/// the file may be shared with docker compose.
pub(crate) fn parse_env_file(text: &str, path: &str, problems: &mut Vec<String>) -> BTreeMap<String, Line> {
    let mut out: BTreeMap<String, Line> = BTreeMap::new();
    for (i, raw) in text.lines().enumerate() {
        let n = i + 1;
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            problems.push(format!("{path}:{n}: not KEY=value"));
            continue;
        };
        let k = k.trim();
        let key_ok = k.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
            && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !key_ok {
            problems.push(format!("{path}:{n}: {k:?} is not a name of a variable"));
            continue;
        }
        let v = v.trim();
        let value = match v.chars().next() {
            Some(q @ ('"' | '\'')) => match v[1..].strip_suffix(q) {
                Some(inner) if v.len() >= 2 => inner.to_string(),
                _ => {
                    problems.push(format!("{path}:{n}: {k}: the quote is not closed"));
                    continue;
                }
            },
            _ => {
                if v.contains(" #") {
                    problems.push(format!(
                        "{path}:{n}: {k}: a comment after a value (systemd and docker compose read it differently); put it on its own line"
                    ));
                    continue;
                }
                v.to_string()
            }
        };
        if !k.starts_with(PREFIX) {
            continue;
        }
        if let Some(before) = out.get(k) {
            problems.push(format!("{path}:{n}: {k} again (line {} before)", before.line));
            continue;
        }
        out.insert(k.to_string(), Line { value, line: n });
    }
    out
}

/// A value found for a name.
struct Found {
    value: String,
    source: Source,
    /// `env` or `file:line`, for a problem.
    place: String,
}

/// Reads the parameters one by one, keeping every problem and where each
/// value came from.
pub(crate) struct Reader<'a> {
    vars: &'a Vars,
    /// The file as it was at the start of the program.
    start: &'a BTreeMap<String, String>,
    problems: Vec<String>,
    origins: Vec<Origin>,
    mode: Mode,
}

impl<'a> Reader<'a> {
    pub fn new(vars: &'a Vars, start: &'a BTreeMap<String, String>, mode: Mode) -> Self {
        Self { vars, start, problems: Vec::new(), origins: Vec::new(), mode }
    }

    pub fn finish(self) -> (Vec<String>, Vec<Origin>) {
        (self.problems, self.origins)
    }

    /// The environment over the file; but a variable of the environment that
    /// has the file's value of the start came from the file (systemd's
    /// EnvironmentFile), so it follows the file now.
    fn lookup(&self, name: &str) -> Option<Found> {
        let from_file = || {
            self.vars.file.get(name).map(|l| Found { value: l.value.clone(), source: Source::File, place: self.vars.place(name, Source::File) })
        };
        match self.vars.env.get(name) {
            Some(v) if self.start.get(name) == Some(v) => from_file(),
            Some(v) => Some(Found { value: v.clone(), source: Source::Env, place: Source::Env.to_string() }),
            None => from_file(),
        }
    }

    /// The text of a secret: the file named by `<NAME>_FILE`. `None`: a
    /// problem, told.
    fn secret_text(&mut self, name: &str) -> Option<(String, Origin, String)> {
        let file_name = format!("{name}_FILE");
        let plain = self.lookup(name);
        let path = self.lookup(&file_name);
        if let Some(plain) = plain {
            self.problems.push(match path {
                Some(_) => format!("{name} and {file_name}: a secret given both as value and as file; keep {file_name} only"),
                None => format!(
                    "{name} ({}): a secret is never taken from a variable; write it to a file and name the file in {file_name}",
                    plain.place
                ),
            });
            return None;
        }
        let Some(found) = path.filter(|f| !f.value.trim().is_empty()) else {
            return Some((String::new(), Origin::DEFAULT, format!("{file_name} (default)")));
        };
        let label = format!("{file_name}={} ({})", found.value, found.place);
        let file = PathBuf::from(found.value.trim());
        if !file.is_absolute() {
            self.problems.push(format!("{label}: not an absolute path"));
            return None;
        }
        match std::fs::read_to_string(&file) {
            Ok(text) if text.trim().is_empty() => {
                self.problems.push(format!("{label}: the file is empty"));
                None
            }
            Ok(text) => Some((text, Origin { source: found.source, file: Some(file) }, label)),
            Err(e) => {
                self.problems.push(format!("{label}: {e}"));
                None
            }
        }
    }

    /// The value of `p`, or `None` with the problem told.
    pub fn get<T: Type>(&mut self, p: &'static Param) -> Option<T::Out> {
        if !self.mode.uses(p.section) {
            return self.unused::<T>(p);
        }
        self.used::<T>(p)
    }

    /// A parameter of a section the mode does not use: its value if it
    /// reads, else the default, and no problem; a secret is not read.
    fn unused<T: Type>(&mut self, p: &'static Param) -> Option<T::Out> {
        if p.secret {
            self.origins.push(Origin::DEFAULT);
            return T::parse("").ok();
        }
        let before = self.problems.len();
        let value = self.used::<T>(p);
        self.problems.truncate(before);
        value.or_else(|| T::parse(p.default).ok())
    }

    fn used<T: Type>(&mut self, p: &'static Param) -> Option<T::Out> {
        let name = p.env();
        let (text, origin, label) = if p.secret {
            match self.secret_text(&name) {
                Some(x) => x,
                None => {
                    self.origins.push(Origin::DEFAULT);
                    return None;
                }
            }
        } else {
            match self.lookup(&name) {
                Some(f) => {
                    let label = format!("{name}={} ({})", f.value, f.place);
                    (f.value, Origin { source: f.source, file: None }, label)
                }
                None => (p.default.to_string(), Origin::DEFAULT, format!("{name} (the default {:?}, a mistake of the table)", p.default)),
            }
        };
        self.origins.push(origin);
        let value = match T::parse(&text) {
            Ok(v) => v,
            Err(why) => {
                self.problems.push(format!("{label}: {why}"));
                return None;
            }
        };
        if let (Some(b), Some(m)) = (p.range, T::measure(&value)) {
            if m < b.lo || m > b.hi {
                self.problems.push(format!("{label}: out of range, {}..={} ({})", b.lo, b.hi, (p.type_name)()));
                return None;
            }
        }
        Some(value)
    }
}
