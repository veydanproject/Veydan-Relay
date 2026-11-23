// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The reference and the example file, made from the table; the test
//! `tests/docs.rs` keeps the copies on disk the same.

use std::fmt::Write as _;

use crate::{Param, BLESS_VAR, DEFAULT_ENV_FILE, ENV_FILE_VAR, SECTIONS};

/// The reference, under `services/relay`.
pub const REFERENCE_PATH: &str = "spec/config.md";
/// The example env file, under `services/relay`.
pub const EXAMPLE_PATH: &str = "deploy/vrelay.env.example";

/// The two documents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Docs {
    /// `spec/config.md`.
    pub reference: String,
    /// `deploy/vrelay.env.example`.
    pub env_example: String,
}

/// Both documents, from the table.
pub fn docs() -> Docs {
    Docs { reference: reference(), env_example: env_example() }
}

fn cell(s: &str) -> String {
    s.replace('|', "\\|")
}

/// "Today: strfry maxEventSize." or "New, to be measured."
fn origin(p: &Param) -> String {
    match p.origin.strip_prefix("new") {
        Some(rest) => format!("New{rest}."),
        None => format!("Today: {}.", p.origin),
    }
}

fn range(p: &Param) -> String {
    p.range.map(|b| format!("{}–{}", b.lo, b.hi)).unwrap_or_default()
}

fn reference() -> String {
    let mut o = String::new();
    let _ = writeln!(o, "# vrelay: the settings\n");
    let _ = writeln!(o, "<!-- Made from crates/vrelay-config/src/table.rs; do not edit. \
        After a change of the table: `{BLESS_VAR}=1 cargo test -p vrelay-config --test docs`. -->\n");
    let _ = writeln!(o, "Every setting of `vrelay serve` and `vrelay write` is a variable `VRELAY_<SECTION>_<NAME>`, \
        its unit at the end of the name (`_SECS`, `_MS`, `_DAYS`, `_BYTES`, `_PER_MIN`, `_PER_SEC`). \
        Both modes read the same settings, from (each stronger than the one before):\n");
    let _ = writeln!(o, "1. the default of this table;");
    let _ = writeln!(o, "2. the env file, `{ENV_FILE_VAR}` (by default `{DEFAULT_ENV_FILE}`; a missing file is fine): \
        `KEY=value` lines, `#` comment lines, a value may be in quotes; other names than `VRELAY_*` are left alone;");
    let _ = writeln!(o, "3. the environment. A variable that has the value the file had when the program started counts as the file's \
        (systemd's `EnvironmentFile`, compose's `env_file`), so a reload follows the file.\n");
    let _ = writeln!(o, "Every problem is told at once, one line each: an unknown `VRELAY_*` name (with the nearest known one), \
        a value that does not read or is out of range, and the rules between settings. \
        A list is comma separated; an empty value is an empty list, or nothing where the type says \"or empty\".\n");
    let _ = writeln!(o, "A secret `X` is never taken from a variable: `X_FILE` names the file that holds it (trimmed, unless \
        the type says \"as written\"). It is never printed: the print of the settings in effect (`Config::print`) \
        shows its file, and for every value where it came from.\n");
    let _ = writeln!(o, "Reload (SIGHUP) reads the file and the environment again and takes the settings marked **yes**; \
        another that changed is logged as needing a restart and keeps its value. Where a value is fixed per connection, \
        a connection open already keeps what it started with.\n");
    for s in SECTIONS {
        let _ = writeln!(o, "## {}\n", s.name);
        let _ = writeln!(o, "{}\n", s.doc.lines().map(str::trim).filter(|l| !l.is_empty()).collect::<Vec<_>>().join(" "));
        let _ = writeln!(o, "| Variable | Type | Default | Range | Reload | Description |");
        let _ = writeln!(o, "|---|---|---|---|---|---|");
        for p in s.params {
            let default = if p.default.is_empty() { String::new() } else { format!("`{}`", p.default) };
            let _ = writeln!(
                o,
                "| `{}` | {} | {} | {} | {} | {} {} |",
                p.given_as(),
                cell(&(p.type_name)()),
                cell(&default),
                range(p),
                if p.reload { "yes" } else { "no" },
                cell(&p.doc_line()),
                cell(&origin(p)),
            );
        }
        let _ = writeln!(o);
    }
    o.truncate(o.trim_end().len());
    o.push('\n');
    o
}

fn env_example() -> String {
    let mut o = String::new();
    let _ = writeln!(o, "# The settings of vrelay (serve and write read the same file), every one at its");
    let _ = writeln!(o, "# default and commented out: uncomment what you change. A secret is a file:");
    let _ = writeln!(o, "# its _FILE variable names it. The reference is spec/config.md.");
    let _ = writeln!(o, "# Made from crates/vrelay-config/src/table.rs; do not edit. After a change of the table:");
    let _ = writeln!(o, "# {BLESS_VAR}=1 cargo test -p vrelay-config --test docs");
    for s in SECTIONS {
        let _ = writeln!(o, "\n# ---- {}", s.name);
        for l in s.doc.lines().map(str::trim).filter(|l| !l.is_empty()) {
            let _ = writeln!(o, "# {l}");
        }
        for p in s.params {
            let _ = writeln!(o);
            for l in p.doc.lines().map(str::trim).filter(|l| !l.is_empty()) {
                let _ = writeln!(o, "# {l}");
            }
            let range = p.range.map(|b| format!(", {}..={}", b.lo, b.hi)).unwrap_or_default();
            let mode = if p.reload { "reload" } else { "restart" };
            let _ = writeln!(o, "# {}{range}; {mode}. {}", (p.type_name)(), origin(p));
            let _ = writeln!(o, "#{}={}", p.given_as(), p.default);
        }
    }
    o
}
