// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The reference and the example file on disk are the table: a change of
//! the table without them fails here. `VRELAY_CONFIG_BLESS=1` writes them.

use std::path::Path;

use vrelay_config::{docs, BLESS_VAR, EXAMPLE_PATH, REFERENCE_PATH};

#[test]
fn the_documents_on_disk_are_the_table() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let docs = docs();
    let bless = std::env::var(BLESS_VAR).is_ok_and(|v| v == "1");
    let mut stale = Vec::new();
    for (rel, text) in [(REFERENCE_PATH, &docs.reference), (EXAMPLE_PATH, &docs.env_example)] {
        let path = root.join(rel);
        if bless {
            std::fs::write(&path, text).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            continue;
        }
        if std::fs::read_to_string(&path).ok().as_ref() != Some(text) {
            stale.push(rel);
        }
    }
    assert!(
        stale.is_empty(),
        "{} differ from the table (crates/vrelay-config/src/table.rs); write them anew: \
         {BLESS_VAR}=1 cargo test -p vrelay-config --test docs, and look at the diff",
        stale.join(" and ")
    );
}

#[test]
fn the_example_reads_as_the_defaults() {
    // Every line of the example uncommented is the default config.
    let text = docs().env_example;
    let dir = std::env::temp_dir().join(format!("vrelay-config-example-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let key = dir.join("app.key");
    std::fs::write(&key, "a-key").unwrap();
    let uncommented: String = text
        .lines()
        .filter_map(|l| l.strip_prefix("#VRELAY_"))
        .map(|l| format!("VRELAY_{l}\n"))
        .collect();
    let env_file = dir.join("vrelay.env");
    std::fs::write(&env_file, &uncommented).unwrap();
    let c = vrelay_config::Config::load_from([
        ("VRELAY_ENV_FILE", env_file.display().to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.example.org".to_string()),
        ("VRELAY_GATE_APP_KEY_FILE", key.display().to_string()),
    ])
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(c.net.max_frame_bytes, 262_144);
    let _ = std::fs::remove_dir_all(&dir);
}
