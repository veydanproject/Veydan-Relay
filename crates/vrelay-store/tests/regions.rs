// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! Two regions, one Cassandra cluster with a datacenter each
//! (spec/cluster.md 1, changes 1 to 4 of section 3), against a real cluster:
//!
//! ```text
//! VRELAY_TEST_REGIONS=eu=172.29.77.11:9042,us=172.29.77.12:9042 \
//! VRELAY_TEST_REGIONS_DOCKER=eu=vrs-cas-eu,us=vrs-cas-us \
//!   cargo test -p vrelay-store --test regions -- --nocapture
//! ```
//!
//! The first names a node of each datacenter (`eu`, `us`); the second the
//! containers of those nodes, which the test pauses to cut a region off
//! (`docker pause`) and asks with `nodetool`. Each run makes keyspaces of
//! its own and drops them after; the handoff of hints is turned off for the
//! cuts and on again at the end.

use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use vrelay_config::Config;
use vrelay_proto::{Event, Filter, FilterLimits};
use vrelay_store::cassandra::{CassandraStore, Options};
use vrelay_store::{Keep, Put, Queued, Store, StoreError};

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
}

fn now_us() -> i64 {
    i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros()).unwrap()
}

/// `a=x,b=y` as pairs.
fn pairs(text: &str) -> Vec<(String, String)> {
    text.split(',').filter_map(|p| p.split_once('=')).map(|(a, b)| (a.trim().to_string(), b.trim().to_string())).collect()
}

fn of<'a>(list: &'a [(String, String)], key: &str) -> &'a str {
    &list.iter().find(|(k, _)| k == key).unwrap_or_else(|| panic!("{key} not named")).1
}

fn config(node: &str, dc: &str, keyspace: &str, replication: &str) -> Result<Config, String> {
    Config::load_from([
        ("VRELAY_STORE_NODES", node.to_string()),
        ("VRELAY_STORE_LOCAL_DC", dc.to_string()),
        ("VRELAY_STORE_KEYSPACE", keyspace.to_string()),
        ("VRELAY_STORE_REPLICATION", replication.to_string()),
        ("VRELAY_STORE_REQUEST_TIMEOUT_MS", "20000".to_string()),
        ("VRELAY_GATE_REQUIRE_KEY", "no".to_string()),
        ("VRELAY_AUTH_RELAY_HOSTS", "relay.test".to_string()),
    ])
    .map_err(|p| p.to_string())
}

/// 64 hex of a seed.
fn hex(seed: u64) -> String {
    let mut x = seed;
    let mut out = String::new();
    for _ in 0..4 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = x;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        out.push_str(&format!("{:016x}", z ^ (z >> 31)));
    }
    out
}

fn event(id: &str, pk: &str, at: u64, kind: u16, tag: (&str, &str)) -> Event {
    let json = format!(
        r#"{{"id":"{id}","pubkey":"{pk}","created_at":{at},"kind":{kind},"tags":[["{}","{}"]],"content":"","sig":"{}"}}"#,
        tag.0,
        tag.1,
        "0".repeat(128)
    );
    Event::parse(&json).unwrap()
}

fn filter(text: &str) -> Filter {
    Filter::parse(text, &FilterLimits { max_tag_names: 3 }).unwrap()
}

fn ids(v: &[Event]) -> Vec<String> {
    v.iter().map(|e| e.id().to_hex()).collect()
}

fn docker(args: &[&str]) -> Result<String, String> {
    let out = Command::new("docker").args(args).output().map_err(|e| format!("docker {args:?}: {e}"))?;
    if !out.status.success() {
        return Err(format!("docker {args:?}: {}", String::from_utf8_lossy(&out.stderr)));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn raw(node: &str) -> scylla::client::session::Session {
    scylla::client::session_builder::SessionBuilder::new().known_node(node).build().await.unwrap()
}

/// The replication of a keyspace, without its class.
async fn replication(node: &str, ks: &str) -> Vec<(String, String)> {
    let s = raw(node).await;
    let res = s.query_unpaged("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = ?", (ks,)).await.unwrap();
    let rows = res.into_rows_result().unwrap();
    let mut out: Vec<(String, String)> = match rows.rows::<(std::collections::HashMap<String, String>,)>().unwrap().next() {
        Some(r) => r.unwrap().0.into_iter().filter(|(k, _)| k != "class").collect(),
        None => Vec::new(),
    };
    out.sort();
    out
}

/// The region of `container` cut off while `f` runs: paused, then a while
/// for what was sent to it to expire, then back.
async fn cut<F: std::future::Future<Output = T>, T>(container: &str, f: F) -> Result<T, String> {
    docker(&["pause", container])?;
    let out = f.await;
    // Past the write timeout of Cassandra (2 s): a mutation queued for the
    // paused node is dropped, not delivered when it is back.
    tokio::time::sleep(Duration::from_secs(4)).await;
    docker(&["unpause", container])?;
    Ok(out)
}

/// The query, tried until the store answers (a node back from a pause).
async fn settled<F, Fut>(mut f: F) -> Result<Vec<Event>, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<Vec<Event>, StoreError>>,
{
    let mut last = String::new();
    for _ in 0..60 {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(last)
}

#[tokio::test(flavor = "multi_thread")]
async fn two_regions() {
    let (Ok(nodes), Ok(boxes)) = (std::env::var("VRELAY_TEST_REGIONS"), std::env::var("VRELAY_TEST_REGIONS_DOCKER")) else {
        eprintln!("SKIPPED: VRELAY_TEST_REGIONS or VRELAY_TEST_REGIONS_DOCKER not set");
        return;
    };
    let (nodes, boxes) = (pairs(&nodes), pairs(&boxes));
    let (eu_node, us_node) = (of(&nodes, "eu").to_string(), of(&nodes, "us").to_string());
    let (eu_box, us_box) = (of(&boxes, "eu").to_string(), of(&boxes, "us").to_string());
    let run = now();
    let ks = format!("vrelay_regions_{run}");
    let both = "eu:1,us:1";
    for b in [&eu_box, &us_box] {
        docker(&["exec", b, "nodetool", "disablehandoff"]).unwrap();
    }
    // On a task of its own: a failed assertion still leaves the cluster as
    // it was (unpaused, hints on, the keyspaces dropped).
    let task = {
        let (eu_node, us_node, eu_box, us_box, ks) = (eu_node.clone(), us_node.clone(), eu_box.clone(), us_box.clone(), ks.clone());
        tokio::spawn(async move { cases(&eu_node, &us_node, &eu_box, &us_box, &ks, both, run).await })
    };
    let result = task.await.map_err(|e| e.to_string()).and_then(|r| r);
    for b in [&eu_box, &us_box] {
        let _ = docker(&["unpause", b]);
        let _ = docker(&["exec", b, "nodetool", "enablehandoff"]);
    }
    let s = raw(&eu_node).await;
    for k in [ks.clone(), format!("{ks}_eu"), format!("{ks}_ap")] {
        let _ = s.query_unpaged(format!("DROP KEYSPACE IF EXISTS {k}"), ()).await;
    }
    result.unwrap();
}

#[allow(clippy::too_many_arguments)]
async fn cases(eu_node: &str, us_node: &str, eu_box: &str, us_box: &str, ks: &str, both: &str, run: u64) -> Result<(), String> {
    let cfg_eu = config(eu_node, "eu", ks, both)?;
    let cfg_us = config(us_node, "us", ks, both)?;

    // Change 2: the keyspace with every datacenter of the setting.
    CassandraStore::migrate(&cfg_eu).await.map_err(|e| format!("migrate eu: {e}"))?;
    CassandraStore::migrate(&cfg_us).await.map_err(|e| format!("migrate us, the keyspace there: {e}"))?;
    let rep = replication(eu_node, ks).await;
    assert_eq!(rep, [("eu".to_string(), "1".to_string()), ("us".to_string(), "1".to_string())]);
    eprintln!("  the keyspace: {rep:?}");

    // Change 3: the default session holds pools in its datacenter only.
    let eu = CassandraStore::open(&cfg_eu, Options::from_config(&cfg_eu)).await.map_err(|e| format!("open eu: {e}"))?;
    let us = CassandraStore::open(&cfg_us, Options::from_config(&cfg_us)).await.map_err(|e| format!("open us: {e}"))?;
    assert_eq!(eu.pools().await, [("eu".to_string(), "eu".to_string())], "no pool to us by the default session");
    assert_eq!(us.pools().await, [("us".to_string(), "us".to_string())]);
    let t = now();
    let pk = hex(run ^ 1);
    let mailbox = hex(run ^ 2);
    let f = filter(&format!(r##"{{"kinds":[1059],"#p":["{mailbox}"]}}"##));
    let since = now_us();
    eu.query_arrived_in("us", &f, 500, t, since).await.map_err(|e| format!("the first read of us: {e}"))?;
    let pools = eu.pools().await;
    assert_eq!(pools, [("eu".to_string(), "eu".to_string()), ("us".to_string(), "us".to_string())], "a reader of us, its pools in us");
    eprintln!("  pools of eu's store after a read of us: {pools:?}");
    match eu.query_in("ap", &f, 500, t).await {
        Err(StoreError::Settings(e)) => assert!(e.contains("ap"), "{e}"),
        other => panic!("a datacenter not in the keyspace: {other:?}"),
    }

    // Change 3: what us took while eu was away is read in us.
    let wrap = event(&hex(run ^ 3), &hex(run ^ 4), t - 3600, 1059, ("p", &mailbox));
    let put = cut(eu_box, us.put_queued(&wrap, Keep::default(), Queued { first: true, at_us: now_us() })).await?;
    assert_eq!(put.map_err(|e| e.to_string())?, Put::Stored);
    let here = settled(|| eu.query_arrived(&f, 500, t, since)).await?;
    assert_eq!(ids(&here), Vec::<String>::new(), "eu's datacenter does not have it (no hints)");
    let there = settled(|| eu.query_arrived_in("us", &f, 500, t, since)).await?;
    assert_eq!(ids(&there), [wrap.id().to_hex()], "read in us");
    let there = settled(|| eu.query_in("us", &f, 500, t)).await?;
    assert_eq!(ids(&there), [wrap.id().to_hex()], "a stored answer read in us");
    assert_eq!(ids(&eu.query_in("eu", &f, 500, t).await.map_err(|e| e.to_string())?), Vec::<String>::new(), "eu: this datacenter");
    eprintln!("  the event taken in us during the cut: eu reads 0 here, 1 in us");

    // Change 4: two versions of an address put at once, each region not
    // seeing the other's, then the datacenters made one by a repair.
    let d = format!("regions-{run}");
    let v_old = event(&hex(run ^ 5), &pk, t - 20, 30078, ("d", &d));
    let v_new = event(&hex(run ^ 6), &pk, t - 10, 30078, ("d", &d));
    let p = cut(eu_box, us.put(&v_new, Keep::default())).await?.map_err(|e| e.to_string())?;
    assert_eq!(p, Put::Stored);
    settled(|| eu.query_in("eu", &f, 500, t)).await?;
    let p = cut(us_box, eu.put(&v_old, Keep::default())).await?.map_err(|e| e.to_string())?;
    assert_eq!(p, Put::Stored, "eu did not see the newer one");
    settled(|| us.query(&f, 500, t)).await?;
    docker(&["exec", eu_box, "nodetool", "repair", "--full", ks])?;
    let rows = {
        let s = raw(eu_node).await;
        let res = s
            .query_unpaged(format!("SELECT id FROM {ks}.addr_tag WHERE name = 'd' AND value = ? ALLOW FILTERING"), (d.as_str(),))
            .await
            .map_err(|e| e.to_string())?;
        res.into_rows_result().map_err(|e| e.to_string())?.rows_num()
    };
    assert_eq!(rows, 2, "both versions' rows are there after the repair: the case of spec/cluster.md 1.5");
    let by_d = filter(&format!(r##"{{"kinds":[30078],"#d":["{d}"]}}"##));
    let by_ids = filter(&format!(r#"{{"ids":["{}","{}"]}}"#, v_old.id().to_hex(), v_new.id().to_hex()));
    for (name, s) in [("eu", &eu), ("us", &us)] {
        assert_eq!(ids(&s.query(&by_d, 500, t).await.map_err(|e| e.to_string())?), [v_new.id().to_hex()], "{name}: #d gives the newest alone");
        assert_eq!(ids(&s.query(&by_ids, 500, t).await.map_err(|e| e.to_string())?), [v_new.id().to_hex()], "{name}: ids give the newest alone");
        let items = s.items(&by_d, 500, t).await.map_err(|e| e.to_string())?;
        assert_eq!(items.len(), 1, "{name}: NIP-77 too");
    }
    eprintln!("  two versions in addr_tag, one answered");

    // Change 2: a keyspace that differs is warned of and left; one without
    // a copy here is refused; a datacenter no node reports is left out.
    let ks_eu = format!("{ks}_eu");
    raw(eu_node)
        .await
        .query_unpaged(format!("CREATE KEYSPACE {ks_eu} WITH replication = {{'class': 'NetworkTopologyStrategy', 'eu': 1}}"), ())
        .await
        .map_err(|e| e.to_string())?;
    CassandraStore::migrate(&config(eu_node, "eu", &ks_eu, both)?).await.map_err(|e| format!("a keyspace that differs: {e}"))?;
    assert_eq!(replication(eu_node, &ks_eu).await, [("eu".to_string(), "1".to_string())], "never altered");
    match CassandraStore::migrate(&config(us_node, "us", &ks_eu, both)?).await {
        Err(StoreError::Settings(e)) => assert!(e.contains("no copy of") && e.contains("ALTER KEYSPACE"), "{e}"),
        other => return Err(format!("migrate without a copy here: {other:?}")),
    }
    match CassandraStore::open(&config(us_node, "us", &ks_eu, both)?, Options::default()).await {
        Err(StoreError::Settings(_)) => {}
        Err(e) => return Err(format!("open without a copy here: {e}")),
        Ok(_) => return Err("open without a copy here: opened".into()),
    }
    let ks_ap = format!("{ks}_ap");
    CassandraStore::migrate(&config(eu_node, "eu", &ks_ap, "eu:1,us:1,ap:1")?).await.map_err(|e| format!("a datacenter not there yet: {e}"))?;
    assert_eq!(replication(eu_node, &ks_ap).await, [("eu".to_string(), "1".to_string()), ("us".to_string(), "1".to_string())]);
    eprintln!("  keyspaces: a difference left as it is, no copy here refused, ap left for later");
    Ok(())
}
