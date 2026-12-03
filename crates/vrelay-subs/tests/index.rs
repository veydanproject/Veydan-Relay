// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The index against the plain matcher: random subscriptions, events and
//! changes, the keys that start and stop being heard, and the same with
//! real threads.

mod common;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};

use common::*;
use vrelay_proto::{LiveKey, PubKey};
use vrelay_subs::{ConnId, Index, Interest, Listened};

/// What the counts of the model say must have started and stopped.
fn expected(before: &BTreeMap<LiveKey, usize>, after: &BTreeMap<LiveKey, usize>) -> (BTreeSet<LiveKey>, BTreeSet<LiveKey>) {
    let on = after.keys().filter(|k| !before.contains_key(*k)).cloned().collect();
    let off = before.keys().filter(|k| !after.contains_key(*k)).cloned().collect();
    (on, off)
}

fn check_interest(i: &Interest, before: &BTreeMap<LiveKey, usize>, after: &BTreeMap<LiveKey, usize>, what: &str) {
    let (on, off) = expected(before, after);
    let got_on: BTreeSet<LiveKey> = i.listen.iter().cloned().collect();
    let got_off: BTreeSet<LiveKey> = i.unlisten.iter().cloned().collect();
    assert_eq!(got_on.len(), i.listen.len(), "{what}: a key twice in listen");
    assert_eq!(got_off.len(), i.unlisten.len(), "{what}: a key twice in unlisten");
    assert_eq!(got_on, on, "{what}: listen");
    assert_eq!(got_off, off, "{what}: unlisten");
}

fn check_events(index: &Index, model: &Model, rng: &mut Rng, n: usize) -> usize {
    let mut found = 0;
    for _ in 0..n {
        let e = random_event(rng);
        let got = index.matching(&e);
        let set: HashSet<_> = got.iter().cloned().collect();
        assert_eq!(set.len(), got.len(), "a subscription twice for {e:?}");
        let want = model.matching(&e);
        assert_eq!(sorted(got), want, "the matches of {e:?}");
        found += want.len();
    }
    found
}

#[test]
fn the_index_finds_what_the_plain_matcher_finds() {
    for (seed, shards) in [(1, 1), (2, 4), (3, 16), (4, 3)] {
        let mut rng = Rng::new(seed);
        let index = Index::new(shards);
        let mut model = Model::default();
        let mut found = 0;
        let mut transitions = 0;
        for step in 0..3000 {
            let before = model.counts();
            let c = ConnId(rng.below(8));
            let s = sub(rng.pick(&["a", "b", "c"]));
            let what;
            let i = match rng.below(10) {
                0..=5 => {
                    let fs: Vec<_> = (0..1 + rng.below(3)).map(|_| random_filter(&mut rng)).collect();
                    what = format!("step {step}: add {c:?} {s} {fs:?}");
                    model.add(c, s.clone(), fs.clone());
                    index.add(c, s, fs)
                }
                6..=8 => {
                    what = format!("step {step}: remove {c:?} {s}");
                    model.remove(c, &s);
                    index.remove(c, &s)
                }
                _ => {
                    what = format!("step {step}: remove_conn {c:?}");
                    model.remove_conn(c);
                    index.remove_conn(c)
                }
            };
            let after = model.counts();
            check_interest(&i, &before, &after, &what);
            transitions += i.listen.len() + i.unlisten.len();
            assert_eq!(index.len(), model.subs.len(), "{what}: the count");
            for k in after.keys().take(3) {
                assert!(index.listening(k), "{what}: {k:?} is listened on");
            }
            assert_eq!(index.key_count().0, after.len(), "{what}: keys held");
            found += check_events(&index, &model, &mut rng, 4);
        }
        assert!(found > 1000, "the cases find something: {found}");
        assert!(transitions > 1000, "the cases move keys: {transitions}");
        // Everything closed: nothing is held any more.
        for c in 0..8 {
            index.remove_conn(ConnId(c));
        }
        assert_eq!(index.len(), 0);
        assert_eq!(index.key_count(), (0, 0));
    }
}

#[test]
fn a_subscription_reached_by_two_keys_is_given_once() {
    let index = Index::new(4);
    let me = hex(1);
    let other = hex(2);
    // Two filters on two fields, and one filter on two values.
    let fs = vec![filter(&format!("{{\"#p\":[\"{me}\"]}}")), filter("{\"#h\":[\"g0\"]}")];
    index.add(ConnId(1), sub("a"), fs);
    index.add(ConnId(2), sub("a"), vec![filter(&format!("{{\"#p\":[\"{me}\",\"{other}\"]}}"))]);
    index.add(ConnId(3), sub("a"), vec![filter("{\"kinds\":[9]}")]);
    let e = event(&hex(9), &hex(5), 100, 9, &[tag("p", &me), tag("p", &other), tag("h", "g0"), tag("p", &me)]);
    let got = sorted(index.matching(&e));
    assert_eq!(got, [(ConnId(1), sub("a")), (ConnId(2), sub("a")), (ConnId(3), sub("a"))]);
}

#[test]
fn replacing_a_subscription_moves_its_keys() {
    let index = Index::new(2);
    let a = hex(1);
    let b = hex(2);
    let pa = LiveKey::P(PubKey::from_hex(&a).unwrap());
    let pb = LiveKey::P(PubKey::from_hex(&b).unwrap());
    let i = index.add(ConnId(1), sub("x"), vec![filter(&format!("{{\"#p\":[\"{a}\"]}}"))]);
    assert_eq!(i.listen, std::slice::from_ref(&pa));
    let i = index.add(ConnId(1), sub("x"), vec![filter(&format!("{{\"#p\":[\"{a}\",\"{b}\"]}}"))]);
    assert_eq!((i.listen, i.unlisten), (vec![pb.clone()], vec![]), "a key both have stays");
    let i = index.add(ConnId(1), sub("x"), vec![filter(&format!("{{\"#p\":[\"{b}\"]}}"))]);
    assert_eq!((i.listen, i.unlisten), (vec![], vec![pa.clone()]));
    assert_eq!(index.len(), 1);
    // A second listener of one key: no change for the bus either way.
    assert!(index.add(ConnId(2), sub("y"), vec![filter(&format!("{{\"#p\":[\"{b}\"]}}"))]).is_empty());
    assert!(index.remove(ConnId(1), &sub("x")).is_empty());
    assert_eq!(index.remove_conn(ConnId(2)).unlisten, [pb]);
    assert!(index.remove(ConnId(2), &sub("y")).is_empty(), "an unknown one is silent");
}

#[test]
fn live_matching_keeps_since_and_until_and_not_limit() {
    let index = Index::new(1);
    let me = hex(1);
    index.add(ConnId(1), sub("live"), vec![filter(&format!("{{\"kinds\":[1059],\"#p\":[\"{me}\"],\"since\":200,\"limit\":0}}"))]);
    let at = |t| event(&hex(t), &hex(2), t, 1059, &[tag("p", &me)]);
    assert!(index.matching(&at(199)).is_empty(), "before since");
    assert_eq!(index.matching(&at(200)).len(), 1, "since is inclusive; limit 0 does not stop the live ones");
    index.add(ConnId(2), sub("old"), vec![filter(&format!("{{\"#p\":[\"{me}\"],\"until\":150}}"))]);
    assert_eq!(index.matching(&at(150)).len(), 1, "until is inclusive");
    assert!(index.matching(&at(151)).is_empty());
}

#[test]
fn many_kinds_and_a_second_condition_are_checked_in_full() {
    let index = Index::new(2);
    let me = hex(1);
    index.add(ConnId(1), sub("k"), vec![filter(&format!("{{\"kinds\":[1,2,3,4,5],\"#p\":[\"{me}\"],\"until\":150}}"))]);
    index.add(ConnId(2), sub("d"), vec![filter(&format!("{{\"kinds\":[30315],\"authors\":[\"{me}\"],\"#d\":[\"veydan\"]}}"))]);
    let at = |kind, t, tags: &[Vec<String>]| event(&hex(t), &me, t, kind, tags);
    assert_eq!(index.matching(&at(5, 150, &[tag("p", &me)])), [(ConnId(1), sub("k"))]);
    assert!(index.matching(&at(6, 150, &[tag("p", &me)])).is_empty());
    assert!(index.matching(&at(5, 151, &[tag("p", &me)])).is_empty());
    assert_eq!(index.matching(&at(30315, 100, &[tag("d", "veydan")])), [(ConnId(2), sub("d"))]);
    assert!(index.matching(&at(30315, 100, &[tag("d", "focus")])).is_empty(), "found by the author, the d still holds");
}

#[test]
fn a_filter_without_a_key_hears_everything() {
    let index = Index::new(2);
    let i = index.add(ConnId(7), sub("peer"), vec![filter("{\"kinds\":[1059]}")]);
    assert!(i.is_empty(), "no key: the bus is not asked for one");
    assert_eq!(index.key_count(), (0, 1));
    let e = event(&hex(1), &hex(2), 100, 1059, &[tag("p", &hex(3))]);
    assert_eq!(index.matching(&e), [(ConnId(7), sub("peer"))]);
    let e = event(&hex(1), &hex(2), 100, 1, &[]);
    assert!(index.matching(&e).is_empty());
    index.remove_conn(ConnId(7));
    assert_eq!(index.key_count(), (0, 0));
}

#[test]
fn a_filter_that_matches_nothing_listens_on_nothing() {
    let index = Index::new(2);
    let i = index.add(ConnId(1), sub("a"), vec![filter("{\"#h\":[]}"), filter("{\"#h\":[\"g\"],\"since\":5,\"until\":4}")]);
    assert!(i.is_empty());
    assert_eq!(index.key_count(), (0, 0));
    assert_eq!(index.len(), 1, "still open: a CLOSE of it is not unknown");
}

/// Eight threads open and close while two match; the subscriptions that
/// stay open the whole time are found by every match, and at the end the
/// index and the settled interest are what the threads' models say.
#[test]
fn threads_change_it_while_others_match() {
    let index = Arc::new(Index::new(8));
    let me = hex(1);
    // Those that never close: a conn each of 1000..1010, #p [me].
    for c in 1000..1010 {
        index.add(ConnId(c), sub("always"), vec![filter(&format!("{{\"#p\":[\"{me}\"]}}"))]);
    }
    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel::<Vec<LiveKey>>();
    let settled = {
        let index = index.clone();
        std::thread::spawn(move || {
            let mut l = Listened::new();
            // The keys of the ten that stay, heard from the start.
            l.settle(&index, [LiveKey::P(PubKey::from_hex(&hex(1)).unwrap())]);
            while let Ok(keys) = rx.recv() {
                l.settle(&index, keys);
            }
            l
        })
    };
    let matched = Arc::new(AtomicUsize::new(0));
    let matchers: Vec<_> = (0..2)
        .map(|m| {
            let (index, stop, matched, me) = (index.clone(), stop.clone(), matched.clone(), me.clone());
            std::thread::spawn(move || {
                let mut rng = Rng::new(100 + m);
                while !stop.load(Ordering::Relaxed) {
                    let mut e = random_event(&mut rng);
                    if rng.chance(50) {
                        e = event(&hex(rng.below(IDS)), &hex(2), 100, 1059, &[tag("p", &me)]);
                    }
                    let got = index.matching(&e);
                    let set: HashSet<_> = got.iter().cloned().collect();
                    assert_eq!(set.len(), got.len(), "a subscription twice");
                    if e.kind() == 1059 && e.values("p").any(|p| p == me) {
                        let always = got.iter().filter(|(c, s)| c.0 >= 1000 && s.as_str() == "always").count();
                        assert_eq!(always, 10, "a subscription open all along was missed");
                    }
                    matched.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    let writers: Vec<_> = (0..8u64)
        .map(|w| {
            let (index, tx) = (index.clone(), tx.clone());
            std::thread::spawn(move || {
                let mut rng = Rng::new(w);
                let mut model = Model::default();
                for _ in 0..20_000 {
                    let c = ConnId(w * 100 + rng.below(20));
                    let s = sub(rng.pick(&["a", "b", "c"]));
                    let i = match rng.below(10) {
                        0..=5 => {
                            let fs: Vec<_> = (0..1 + rng.below(2)).map(|_| random_filter(&mut rng)).collect();
                            model.add(c, s.clone(), fs.clone());
                            index.add(c, s, fs)
                        }
                        6..=8 => {
                            model.remove(c, &s);
                            index.remove(c, &s)
                        }
                        _ => {
                            model.remove_conn(c);
                            index.remove_conn(c)
                        }
                    };
                    tx.send(i.changed().collect()).unwrap();
                }
                model
            })
        })
        .collect();
    drop(tx);
    let models: Vec<Model> = writers.into_iter().map(|t| t.join().unwrap()).collect();
    stop.store(true, Ordering::Relaxed);
    for m in matchers {
        m.join().unwrap();
    }
    let listened = settled.join().unwrap();
    assert!(matched.load(Ordering::Relaxed) > 100, "the matchers ran");
    let mut all = Model::default();
    for m in models {
        all.subs.extend(m.subs);
    }
    for c in 1000..1010 {
        all.add(ConnId(c), sub("always"), vec![filter(&format!("{{\"#p\":[\"{me}\"]}}"))]);
    }
    assert_eq!(index.len(), all.subs.len());
    let mut rng = Rng::new(99);
    check_events(&index, &all, &mut rng, 2000);
    // The bus hears exactly the keys someone listens on.
    let counts = all.counts();
    assert_eq!(listened.len(), counts.len(), "the settled interest");
    for k in counts.keys() {
        assert!(listened.hears(k), "{k:?} is heard");
    }
}
