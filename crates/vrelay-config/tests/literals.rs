// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The guard of the rule: no number in the code for a time, a size or a
//! limit. Every such value is a parameter of vrelay-config; only
//! vrelay-config and vrelay-proto (the numbers of the protocol) hold them.
//!
//! It reads `crates/*/src/**/*.rs` of the other crates as text, with the
//! comments and strings blanked out, up to the first `#[cfg(test)]`, and
//! finds:
//!
//! - a time made of a literal: `Duration::from_secs(5)`, `from_millis(50)`,
//!   `Duration::new(1, 0)`;
//! - a constant, a static, a local or a field of a limit-ish name (`MAX_*`,
//!   `*_SECS`, `*_BYTES`, `TIMEOUT`, `QUEUE`, …, by its words split at `_`)
//!   given a number: `const MAX_HELD: usize = 32`, `let max_len = 64`;
//! - a number passed to a call of a limit-ish name: `mpsc::channel(256)`,
//!   `Vec::with_capacity(4096)`, `.read_buffer_size(4096)`, `.min(64)`.
//!
//! A plain 0 or 1 passes the last two (an empty start, a one-shot signal);
//! anything else is listed in `literal-allow.txt` with its reason.
//!
//! What it cannot see: a number given a plain name first (`let n = 300;
//! Duration::from_secs(n)`), arithmetic on settings (`idle * 2`), a number
//! in a macro's string or in a call of a neutral name (`foo(300)`), a test
//! module that is not the last thing of its file, values built in
//! `build.rs`, and every other spelling it was not told of. It is a net for
//! the usual slips, not a proof; review still reads the code.

use std::path::{Path, PathBuf};

/// The crates that may hold the numbers.
const EXEMPT: &[&str] = &["vrelay-config", "vrelay-proto"];
const ALLOW_FILE: &str = "literal-allow.txt";

/// Calls that make a time of a number.
const DURATION_CALLS: &[&str] = &[
    "from_secs",
    "from_millis",
    "from_micros",
    "from_nanos",
    "from_secs_f32",
    "from_secs_f64",
    "from_mins",
    "from_hours",
    "Duration::new",
];
/// Words of a name that holds a time, a size or a limit.
const LIMIT_WORDS: &[&str] = &[
    "MAX", "MIN", "LIMIT", "LIMITS", "SIZE", "BYTES", "LEN", "LENGTH", "TIMEOUT", "SECS", "SECONDS", "MS", "MILLIS", "INTERVAL",
    "WAIT", "QUEUE", "BUFFER", "CAP", "CAPACITY", "TTL", "BURST", "RATE", "AGE", "DAYS", "HOURS", "MINUTES", "PER", "PERIOD",
    "DELAY", "BACKOFF", "RETRIES", "WINDOW", "DEADLINE", "GRACE", "DEPTH", "EVERY", "KEEP", "MINUTE", "HOUR",
];
/// Words of a call whose number is a time, a size or a limit.
const CALL_WORDS: &[&str] = &[
    "size", "capacity", "limit", "timeout", "interval", "channel", "buffer", "ttl", "deadline", "backlog", "burst", "window",
    "sleep", "max", "min", "take", "chunks",
];
const NUMBER_TYPES: &[&str] = &[
    "usize", "isize", "u8", "u16", "u32", "u64", "u128", "i8", "i16", "i32", "i64", "i128", "f32", "f64", "Duration",
];

#[derive(Debug)]
struct Finding {
    path: String,
    line: usize,
    rule: &'static str,
    text: String,
}

fn ident_char(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// The source with comments and the insides of strings and chars blanked
/// out, line for line.
fn clean(src: &str) -> String {
    let c: Vec<char> = src.chars().collect();
    let blank = |ch: char| if ch == '\n' { '\n' } else { ' ' };
    let mut out = String::with_capacity(src.len());
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        let next = c.get(i + 1).copied();
        if ch == '/' && next == Some('/') {
            while i < c.len() && c[i] != '\n' {
                out.push(' ');
                i += 1;
            }
            continue;
        }
        if ch == '/' && next == Some('*') {
            let mut depth = 0usize;
            while i < c.len() {
                if c[i] == '/' && c.get(i + 1) == Some(&'*') {
                    depth += 1;
                    out.push_str("  ");
                    i += 2;
                } else if c[i] == '*' && c.get(i + 1) == Some(&'/') {
                    depth -= 1;
                    out.push_str("  ");
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    out.push(blank(c[i]));
                    i += 1;
                }
            }
            continue;
        }
        let starts_word = i == 0 || !ident_char(c[i - 1]) || (c[i - 1] == 'b' && (i < 2 || !ident_char(c[i - 2])));
        if ch == 'r' && starts_word && matches!(next, Some('"' | '#')) {
            let hashes = c[i + 1..].iter().take_while(|&&x| x == '#').count();
            if c.get(i + 1 + hashes) == Some(&'"') {
                out.push('r');
                out.extend(std::iter::repeat_n('#', hashes));
                out.push('"');
                i += 2 + hashes;
                while i < c.len() {
                    if c[i] == '"' && c[i + 1..].iter().take(hashes).filter(|&&x| x == '#').count() == hashes {
                        out.push('"');
                        out.extend(std::iter::repeat_n('#', hashes));
                        i += 1 + hashes;
                        break;
                    }
                    out.push(blank(c[i]));
                    i += 1;
                }
                continue;
            }
        }
        if ch == '"' {
            out.push('"');
            i += 1;
            while i < c.len() {
                match c[i] {
                    '\\' => {
                        out.push(' ');
                        if let Some(&e) = c.get(i + 1) {
                            out.push(blank(e));
                        }
                        i += 2;
                    }
                    '"' => {
                        out.push('"');
                        i += 1;
                        break;
                    }
                    x => {
                        out.push(blank(x));
                        i += 1;
                    }
                }
            }
            continue;
        }
        if ch == '\'' {
            if next == Some('\\') {
                out.push('\'');
                i += 1;
                while i < c.len() && c[i] != '\'' {
                    let skip = if c[i] == '\\' { 2 } else { 1 };
                    out.extend(std::iter::repeat_n(' ', skip));
                    i += skip;
                }
                out.push('\'');
                i += 1;
                continue;
            }
            if c.get(i + 2) == Some(&'\'') {
                out.push_str("' '");
                i += 3;
                continue;
            }
        }
        out.push(ch);
        i += 1;
    }
    out
}

fn has_limit_word(name: &str) -> bool {
    name.to_ascii_uppercase().split('_').any(|w| LIMIT_WORDS.contains(&w))
}

/// Whether `rest` starts with a number other than a plain 0 or 1.
fn significant_number(rest: &str) -> bool {
    let rest = rest.trim_start();
    if !rest.starts_with(|c: char| c.is_ascii_digit()) {
        return false;
    }
    let token: String = rest.chars().take_while(|&c| ident_char(c)).collect();
    let after = rest[token.len()..].trim_start();
    let digits: String = token.chars().take_while(|c| c.is_ascii_digit() || *c == '_').filter(|c| *c != '_').collect();
    let plain = matches!(digits.as_str(), "0" | "1") && token.chars().skip_while(|c| c.is_ascii_digit()).all(|c| c.is_ascii_alphanumeric());
    let ends = after.is_empty() || after.starts_with([',', ')', ';', ']', '}']);
    !(plain && ends)
}

/// The rule a cleaned line breaks, if any.
fn rule_of(line: &str) -> Option<&'static str> {
    for call in DURATION_CALLS {
        for (at, _) in line.match_indices(call) {
            if at > 0 && line[..at].ends_with(ident_char) {
                continue;
            }
            let rest = line[at + call.len()..].trim_start();
            if let Some(arg) = rest.strip_prefix('(') {
                if arg.trim_start().starts_with(|c: char| c.is_ascii_digit()) {
                    return Some("a time made of a number");
                }
            }
        }
    }
    let t = line.trim_start();
    let t = ["pub(crate) ", "pub(super) ", "pub "].iter().find_map(|p| t.strip_prefix(p)).unwrap_or(t);
    let decl = ["const ", "static mut ", "static "].iter().find_map(|p| t.strip_prefix(p));
    if let Some(d) = decl {
        if let Some((name, rest)) = d.split_once(':') {
            if let Some((ty, value)) = rest.split_once('=') {
                if has_limit_word(name.trim()) && NUMBER_TYPES.contains(&ty.trim()) && value.contains(|c: char| c.is_ascii_digit()) {
                    return Some("a limit as a constant");
                }
            }
        }
    }
    if let Some(d) = t.strip_prefix("let ") {
        let d = d.strip_prefix("mut ").unwrap_or(d);
        if let Some((lhs, value)) = d.split_once('=') {
            let name = lhs.split(':').next().unwrap_or("").trim();
            if !value.starts_with('=') && has_limit_word(name) && significant_number(value) {
                return Some("a limit as a local");
            }
        }
    }
    // `max_frame: 1024,` in a struct literal.
    for (at, _) in line.match_indices(':') {
        if line[at + 1..].starts_with(':') || (at > 0 && line[..at].ends_with(':')) {
            continue;
        }
        let name: String = line[..at].chars().rev().take_while(|&c| ident_char(c)).collect::<Vec<_>>().into_iter().rev().collect();
        if !name.is_empty() && has_limit_word(&name) && significant_number(&line[at + 1..]) {
            return Some("a limit as a field");
        }
    }
    for (at, _) in line.match_indices('(') {
        let name: String = line[..at].chars().rev().take_while(|&c| ident_char(c)).collect::<Vec<_>>().into_iter().rev().collect();
        let call = name.to_ascii_lowercase();
        if call.split('_').any(|w| CALL_WORDS.contains(&w)) && significant_number(&line[at + 1..]) {
            return Some("a size, a time or a limit passed as a number");
        }
    }
    None
}

/// What `src` (the file `path`) breaks.
fn scan(path: &str, src: &str) -> Vec<Finding> {
    let cleaned = clean(src);
    let mut found = Vec::new();
    for (i, (code, raw)) in cleaned.lines().zip(src.lines()).enumerate() {
        if code.trim_start().starts_with("#[cfg(test)]") {
            break;
        }
        if let Some(rule) = rule_of(code) {
            found.push(Finding { path: path.to_string(), line: i + 1, rule, text: raw.trim().to_string() });
        }
    }
    found
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = entries.filter_map(Result::ok).map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|e| e == "rs") {
            out.push(p);
        }
    }
}

struct Allow {
    path: String,
    piece: String,
    line: usize,
}

fn allow_list(text: &str) -> Result<Vec<Allow>, String> {
    let mut out = Vec::new();
    for (i, l) in text.lines().enumerate() {
        let l = l.trim();
        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = l.splitn(3, " | ").map(str::trim).collect();
        match parts.as_slice() {
            [path, piece, why] if !path.is_empty() && !piece.is_empty() && !why.is_empty() => {
                out.push(Allow { path: path.to_string(), piece: piece.to_string(), line: i + 1 })
            }
            _ => return Err(format!("{ALLOW_FILE}:{}: not `<path> | <piece of the line> | <why>`", i + 1)),
        }
    }
    Ok(out)
}

#[test]
fn no_number_for_a_time_a_size_or_a_limit_outside_the_config() {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates = here.parent().expect("crates/");
    let allow = allow_list(&std::fs::read_to_string(here.join(ALLOW_FILE)).expect("literal-allow.txt")).unwrap_or_else(|e| panic!("{e}"));
    let mut used = vec![false; allow.len()];
    let mut bad = Vec::new();
    let mut dirs: Vec<PathBuf> = std::fs::read_dir(crates).expect("crates/").filter_map(Result::ok).map(|e| e.path()).collect();
    dirs.sort();
    for dir in dirs.iter().filter(|d| d.is_dir()) {
        let name = dir.file_name().and_then(|n| n.to_str()).unwrap_or_default();
        if EXEMPT.contains(&name) {
            continue;
        }
        let mut files = Vec::new();
        rust_files(&dir.join("src"), &mut files);
        for f in files {
            let rel = f.strip_prefix(crates).unwrap_or(&f).to_string_lossy().replace('\\', "/");
            let src = std::fs::read_to_string(&f).unwrap_or_else(|e| panic!("{rel}: {e}"));
            for finding in scan(&rel, &src) {
                match allow.iter().position(|a| a.path == finding.path && finding.text.contains(&a.piece)) {
                    Some(i) => used[i] = true,
                    None => bad.push(finding),
                }
            }
        }
    }
    let mut lines: Vec<String> = bad.iter().map(|f| format!("crates/{}:{}: {}: {}", f.path, f.line, f.rule, f.text)).collect();
    for (a, used) in allow.iter().zip(&used) {
        if !used {
            lines.push(format!("{ALLOW_FILE}:{}: {} | {}: matches nothing any more; remove it", a.line, a.path, a.piece));
        }
    }
    assert!(
        lines.is_empty(),
        "\n{}\n\nA time, a size or a limit is a parameter of vrelay-config (crates/vrelay-config/src/table.rs), \
         taken from &Config. A number that is truly no setting goes to crates/vrelay-config/{ALLOW_FILE} \
         as `<path> | <piece of the line> | <why>`.",
        lines.join("\n")
    );
}

#[test]
fn the_guard_sees_what_it_should() {
    let src = r##"
use std::time::Duration;
pub const MAX_HELD: usize = 32;
const KIND_TEXT: u16 = 1;
pub(crate) const IDLE: Duration = Duration::from_secs(300);
static QUEUE_LEN: usize = 1 << 8;
fn f(c: &Config) {
    tokio::time::sleep(Duration::from_millis(50));
    let d = Duration::from_secs(c.net.idle_secs.as_secs());
    let (tx, rx) = mpsc::channel(256);
    let (tx, rx) = mpsc::channel(1);
    let mut v = Vec::with_capacity(4096);
    let w = Vec::with_capacity(0);
    let max_len = 64;
    let count = 1;
    let x = n.min(64);
    let s = "Duration::from_secs(5) in a string";
    // Duration::from_secs(5) in a comment
    let c = '"'; let y = Duration::from_secs(c.x);
    let cfg = WebSocketConfig { max_frame_size: 4096, ..Default::default() };
    let r = r#"from_millis(9) "quoted" "#; let z = 2;
    let t = Duration::new(1, 0);
    let ok = a.max_frame_bytes;
}
#[cfg(test)]
mod tests {
    const T: Duration = Duration::from_secs(1);
}
"##;
    let found: Vec<(usize, &str)> = scan("x/src/lib.rs", src).iter().map(|f| (f.line, f.rule)).collect();
    let lines: Vec<usize> = found.iter().map(|f| f.0).collect();
    assert_eq!(lines, [3, 5, 6, 8, 10, 12, 14, 16, 20, 22], "{found:?}");
    assert_eq!(found[0].1, "a limit as a constant");
    assert_eq!(found[3].1, "a time made of a number");
    assert!(scan("x", "").is_empty(), "an empty file");
    assert!(allow_list("# only comments\n\n").unwrap().is_empty());
    assert!(allow_list("a/src/x.rs | from_secs(1)\n").is_err(), "a reason is needed");
}
