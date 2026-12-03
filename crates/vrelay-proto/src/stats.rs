// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: AGPL-3.0-only
// Additional terms of the licence (its section 7): NOTICE.md

//! The words of the statistics endpoint: the keyed hash of
//! a key, the HyperLogLog sketch, the days and the periods, and the limits
//! of the contract, held to golden vectors (the relay
//! depends on no crate of the control centre).
//!
//! - The hash: `K_E = HMAC-SHA256(K, "vrelay-stats/1/epoch/<E>")`, then the
//!   first 8 bytes of `HMAC-SHA256(K_E, pubkey)`, big-endian.
//! - The sketch: precision 12, 4096 registers of one byte, encoded
//!   `[1, 12, register 0, …, register 4095]`.

use bitcoin_hashes::{sha256, Hash as _, HashEngine, HmacEngine};

/// The precision: the first 12 bits of a hash choose the register.
pub const PRECISION: u32 = 12;
/// How many registers a sketch has.
pub const REGISTERS: usize = 1 << PRECISION;
/// The largest value of a register: the 52 bits after the index all zero.
pub const MAX_RANK: u8 = (64 - PRECISION + 1) as u8;
/// The first byte of the encoding.
pub const FORMAT: u8 = 1;
/// The length of the encoding: format, precision, one byte a register.
pub const ENCODED_BYTES: usize = 2 + REGISTERS;
/// The length of a period of the derived key, in days.
pub const EPOCH_DAYS: u64 = 90;
/// The last days of a period in which a key is recorded under the next
/// period's key too: a window of 30 days is whole on the first day of the
/// next period.
pub const EPOCH_OVERLAP_DAYS: u64 = 31;
/// Seconds of a day.
pub const DAY_SECS: u64 = 86_400;
/// The most days apart of `from` and `to` of `/stats/v1/days`.
pub const MAX_DAYS_SPAN: u64 = 32;
/// The most keys one `/stats/v1/last-seen` asks.
pub const MAX_LAST_SEEN_KEYS: usize = 1000;
/// The text the key of a period is made of, before its number.
const EPOCH_LABEL: &str = "vrelay-stats/1/epoch/";

/// A HyperLogLog of [`REGISTERS`] registers.
#[derive(Clone, PartialEq, Eq)]
pub struct Sketch {
    registers: Box<[u8; REGISTERS]>,
}

impl Default for Sketch {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Sketch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let set = self.registers.iter().filter(|r| **r > 0).count();
        write!(f, "Sketch({set} of {REGISTERS} registers set)")
    }
}

/// What is wrong with the bytes of a sketch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SketchError {
    Length(usize),
    Format(u8),
    Precision(u8),
    Register { index: usize, value: u8 },
}

impl std::fmt::Display for SketchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SketchError::Length(n) => write!(f, "{n} bytes, not {ENCODED_BYTES}"),
            SketchError::Format(v) => write!(f, "format {v}, not {FORMAT}"),
            SketchError::Precision(v) => write!(f, "precision {v}, not {PRECISION}"),
            SketchError::Register { index, value } => write!(f, "register {index} is {value}, over {MAX_RANK}"),
        }
    }
}

impl std::error::Error for SketchError {}

impl Sketch {
    /// An empty sketch.
    pub fn new() -> Self {
        Self { registers: Box::new([0; REGISTERS]) }
    }

    /// Adds one hash: the top 12 bits are the register, the rank is the
    /// count of leading zeros of the other 52 bits plus one. Whether a
    /// register rose.
    pub fn insert_hash(&mut self, hash: u64) -> bool {
        let index = (hash >> (64 - PRECISION)) as usize;
        let rest = hash << PRECISION;
        let rank = (rest.leading_zeros() + 1).min(u32::from(MAX_RANK)) as u8;
        if self.registers[index] < rank {
            self.registers[index] = rank;
            return true;
        }
        false
    }

    /// The union with `other`: each register the larger of the two.
    /// Whether any register rose.
    pub fn merge(&mut self, other: &Sketch) -> bool {
        let mut rose = false;
        for (mine, theirs) in self.registers.iter_mut().zip(other.registers.iter()) {
            if *theirs > *mine {
                *mine = *theirs;
                rose = true;
            }
        }
        rose
    }

    /// The registers, in order.
    pub fn registers(&self) -> &[u8] {
        &self.registers[..]
    }

    /// Whether nothing was ever added.
    pub fn is_empty(&self) -> bool {
        self.registers.iter().all(|r| *r == 0)
    }

    /// `[FORMAT, PRECISION, register 0, …, register 4095]`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(ENCODED_BYTES);
        out.push(FORMAT);
        out.push(PRECISION as u8);
        out.extend_from_slice(&self.registers[..]);
        out
    }

    /// The sketch of its bytes; anything else is refused.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, SketchError> {
        if bytes.len() != ENCODED_BYTES {
            return Err(SketchError::Length(bytes.len()));
        }
        if bytes[0] != FORMAT {
            return Err(SketchError::Format(bytes[0]));
        }
        if u32::from(bytes[1]) != PRECISION {
            return Err(SketchError::Precision(bytes[1]));
        }
        if let Some((index, value)) = bytes[2..].iter().enumerate().find(|(_, v)| **v > MAX_RANK) {
            return Err(SketchError::Register { index, value: *value });
        }
        let mut s = Self::new();
        s.registers.copy_from_slice(&bytes[2..]);
        Ok(s)
    }

    /// The estimate of the number of distinct keys: the improved raw
    /// estimator of O. Ertl (2017), algorithm 6. The relay never needs it
    /// (the control centre estimates); it is here for the golden vectors and the tests.
    pub fn estimate(&self) -> f64 {
        let q = 64 - PRECISION as usize;
        let mut c = vec![0u32; q + 2];
        for r in self.registers.iter() {
            c[usize::from(*r)] += 1;
        }
        let m = REGISTERS as f64;
        if c[0] as usize == REGISTERS {
            return 0.0;
        }
        let mut z = m * tau(1.0 - f64::from(c[q + 1]) / m);
        for k in (1..=q).rev() {
            z = 0.5 * (z + f64::from(c[k]));
        }
        z += m * sigma(f64::from(c[0]) / m);
        m * m / (2.0 * std::f64::consts::LN_2 * z)
    }
}

fn sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut y = 1.0;
    let mut z = x;
    loop {
        x *= x;
        let before = z;
        z += x * y;
        y += y;
        if z == before {
            return z;
        }
    }
}

fn tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut y = 1.0;
    let mut z = 1.0 - x;
    loop {
        x = x.sqrt();
        let before = z;
        y *= 0.5;
        z -= (1.0 - x).powi(2) * y;
        if z == before {
            return z / 3.0;
        }
    }
}

/// The key of one period: HMAC-SHA256 under the key of the network of
/// `vrelay-stats/1/epoch/<epoch in decimal>`.
pub fn epoch_key(stats_key: &[u8], epoch: u64) -> [u8; 32] {
    let mut e = HmacEngine::<sha256::HashEngine>::new(stats_key);
    e.input(EPOCH_LABEL.as_bytes());
    e.input(epoch.to_string().as_bytes());
    e.finalize().to_byte_array()
}

/// The hasher of one period: the HMAC under its key, padded once and
/// copied for every key hashed.
#[derive(Clone)]
pub struct KeyHasher {
    epoch: u64,
    engine: HmacEngine<sha256::HashEngine>,
}

impl KeyHasher {
    /// The hasher of `epoch` under the key of the network.
    pub fn new(stats_key: &[u8], epoch: u64) -> KeyHasher {
        KeyHasher { epoch, engine: HmacEngine::new(&epoch_key(stats_key, epoch)) }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// The hash of a public key (its 32 bytes, not its hex): the first 8
    /// bytes of HMAC-SHA256 under the key of the period, big-endian.
    pub fn hash(&self, pubkey: &[u8; 32]) -> u64 {
        let mut e = self.engine.clone();
        e.input(pubkey);
        let tag = e.finalize().to_byte_array();
        let mut first = [0u8; 8];
        first.copy_from_slice(&tag[..8]);
        u64::from_be_bytes(first)
    }
}

/// The hash of `pubkey` under the key of a period (`epoch_key`).
pub fn key_hash(epoch_key: &[u8; 32], pubkey: &[u8; 32]) -> u64 {
    let mut e = HmacEngine::<sha256::HashEngine>::new(epoch_key);
    e.input(pubkey);
    let tag = e.finalize().to_byte_array();
    let mut first = [0u8; 8];
    first.copy_from_slice(&tag[..8]);
    u64::from_be_bytes(first)
}

/// The day (days since 1970-01-01, UTC) of a unix time.
pub fn day_of(unix: u64) -> u64 {
    unix / DAY_SECS
}

/// The period of a day.
pub fn epoch_of_day(day: u64) -> u64 {
    day / EPOCH_DAYS
}

/// The periods a key of `day` is recorded under: its own, and the next
/// one in the last [`EPOCH_OVERLAP_DAYS`] days of its own.
pub fn epochs_of_day(day: u64) -> Vec<u64> {
    let epoch = epoch_of_day(day);
    let next_starts = (epoch + 1) * EPOCH_DAYS;
    if day + EPOCH_OVERLAP_DAYS >= next_starts {
        vec![epoch, epoch + 1]
    } else {
        vec![epoch]
    }
}

/// `YYYY-MM-DD` of a day.
pub fn date_of(day: u64) -> String {
    // The civil date of a count of days (H. Hinnant's algorithm).
    let z = i64::try_from(day).unwrap_or(i64::MAX / 2) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}-{m:02}-{d:02}")
}

/// The day of `YYYY-MM-DD`, from 1970 on; anything else is `None`.
pub fn parse_date(text: &str) -> Option<u64> {
    let b = text.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' || !text.bytes().enumerate().all(|(i, c)| i == 4 || i == 7 || c.is_ascii_digit()) {
        return None;
    }
    let y: i64 = text[..4].parse().ok()?;
    let m: i64 = text[5..7].parse().ok()?;
    let d: i64 = text[8..].parse().ok()?;
    if !(1..=12).contains(&m) || d < 1 {
        return None;
    }
    let y2 = if m <= 2 { y - 1 } else { y };
    let era = y2.div_euclid(400);
    let yoe = y2 - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let day = u64::try_from(days).ok()?;
    (date_of(day) == text).then_some(day)
}

/// Whether `s` is a public key as the endpoint takes it: 64 lower-case hex.
pub fn is_key_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;


    /// splitmix64: the hashes of the golden vector of the estimator.
    fn splitmix64(seed: u64) -> u64 {
        let mut z = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        hex(sha256::Hash::hash(bytes).as_byte_array())
    }

    /// The golden vectors.
    #[test]
    fn the_golden_vectors_of_stats_md() {
        let stats_key: Vec<u8> = (0u8..32).collect();
        let day = parse_date("2026-11-22").unwrap();
        assert_eq!(day, 20_779);
        assert_eq!(epoch_of_day(day), 230);
        assert_eq!(day - 230 * EPOCH_DAYS, 79, "day 79 of the period");
        assert_eq!(epochs_of_day(day), vec![230, 231]);
        assert_eq!(hex(&epoch_key(&stats_key, 230)), "bffcc463d4118de85c5851874c0a95d9f137f1a020c286ce56e0c596b198afd9");
        assert_eq!(hex(&epoch_key(&stats_key, 231)), "afffbc6654fc76374d881c76720738c9bb6f98200a728580f66965bb521f2649");
        let k = epoch_key(&stats_key, 230);
        let hasher = KeyHasher::new(&stats_key, 230);
        let rows: [([u8; 32], &str, usize, u8); 3] =
            [([0x01; 32], "534544313a5f779a", 1332, 2), ([0x02; 32], "5418e60c50d2c1db", 1345, 1), ([0xff; 32], "47b4751fc0e02eb0", 1147, 2)];
        let mut s = Sketch::new();
        for (pk, hash, index, rank) in rows {
            let h = key_hash(&k, &pk);
            assert_eq!(hasher.hash(&pk), h, "the copied engine hashes as a new one");
            assert_eq!(format!("{h:016x}"), hash);
            assert_eq!((h >> 52) as usize, index);
            let mut one = Sketch::new();
            one.insert_hash(h);
            assert_eq!(one.registers()[index], rank);
            s.insert_hash(h);
        }
        let set: Vec<(usize, u8)> = s.registers().iter().enumerate().filter(|(_, r)| **r > 0).map(|(i, r)| (i, *r)).collect();
        assert_eq!(set, [(1147, 2), (1332, 2), (1345, 1)]);
        let bytes = s.to_bytes();
        assert_eq!(sha256_hex(&bytes), "913bc055cad17b76d0766bedf21d3bee58abd3a3dd3877f14eed0a2586115e16");
        assert!((s.estimate() - 3.0011).abs() < 1e-4, "{}", s.estimate());
        assert_eq!(format!("{:016x}", splitmix64(1)), "910a2dec89025cc1");
        let mut big = Sketch::new();
        for i in 1..=100_000 {
            big.insert_hash(splitmix64(i));
        }
        assert_eq!(sha256_hex(&big.to_bytes()), "3f56f66d2069cae91b8c4da573b4fbdb925cbf0b278480455dfa07b1ad6b145f");
        assert!((big.estimate() - 101_770.397_469).abs() < 1e-6, "{}", big.estimate());
    }

    #[test]
    fn the_layout_and_what_is_no_sketch() {
        let mut s = Sketch::new();
        assert!(s.is_empty() && s.estimate() == 0.0);
        assert!(s.insert_hash(0xabc8_0000_0000_0000));
        assert!(!s.insert_hash(0xabc8_0000_0000_0000), "the same hash again raises nothing");
        let bytes = s.to_bytes();
        assert_eq!((bytes.len(), &bytes[..2], bytes[2 + 0xabc]), (ENCODED_BYTES, &[1u8, 12][..], 1));
        s.insert_hash(0);
        assert_eq!(s.registers()[0], MAX_RANK);
        assert_eq!(MAX_RANK, 53);
        assert_eq!(Sketch::from_bytes(&s.to_bytes()).unwrap(), s);
        assert_eq!(Sketch::from_bytes(&bytes[..10]), Err(SketchError::Length(10)));
        let mut bad = bytes.clone();
        bad[0] = 2;
        assert_eq!(Sketch::from_bytes(&bad), Err(SketchError::Format(2)));
        let mut bad = bytes.clone();
        bad[1] = 14;
        assert_eq!(Sketch::from_bytes(&bad), Err(SketchError::Precision(14)));
        let mut bad = bytes;
        bad[2 + 7] = 54;
        assert_eq!(Sketch::from_bytes(&bad), Err(SketchError::Register { index: 7, value: 54 }));
        // The merge keeps a key seen twice once.
        let (mut a, mut b) = (Sketch::new(), Sketch::new());
        for i in 0..1000 {
            a.insert_hash(splitmix64(i));
            b.insert_hash(splitmix64(i + 500));
        }
        let mut u = a.clone();
        assert!(u.merge(&b));
        assert!(!u.merge(&b), "merging again changes nothing");
        assert!((u.estimate() - 1500.0).abs() < 1500.0 * 0.05, "{}", u.estimate());
    }

    #[test]
    fn dates_and_periods() {
        assert_eq!(date_of(0), "1970-01-01");
        assert_eq!(date_of(20_779), "2026-11-22");
        for day in [0u64, 59, 60, 365, 11_016, 20_414, 20_779, 30_000] {
            assert_eq!(parse_date(&date_of(day)), Some(day));
        }
        for bad in ["2026-02-30", "2026-13-01", "2026-1-01", "26-11-22", "2026/11/22", "1969-12-31", "", "2026-11-22 "] {
            assert_eq!(parse_date(bad), None, "{bad}");
        }
        let start = 231 * EPOCH_DAYS;
        assert_eq!(epochs_of_day(start - 32), vec![230]);
        assert_eq!(epochs_of_day(start - 31), vec![230, 231]);
        assert_eq!(epochs_of_day(start - 1), vec![230, 231]);
        assert_eq!(epochs_of_day(start), vec![231]);
        assert!(is_key_hex(&"ab".repeat(32)) && !is_key_hex(&"AB".repeat(32)) && !is_key_hex("ab"));
    }
}
