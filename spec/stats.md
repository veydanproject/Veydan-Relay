# The numbers of users: the statistics endpoint of `vrelay serve`

What a relay tells the agent of its server about who uses the network, so
that the control centre of the network can show:

1. users online now (distinct keys) and connections now;
2. distinct users active in the last day, 7 days and 30 days;
3. for each account the control centre already has, when its key was last
   connected.

The control centre must never receive a list of the keys that are online or
active. A relay therefore gives numbers and sketches (HyperLogLog) for 1 and
2, and for 3 only an answer about the keys it was asked about.

A client connects to every relay of the network at once (eu and us), so a
sum over relays counts it twice. A sketch is merged, not summed: a key seen
on two relays sets the same register to the same value, and the merge keeps
it once. Connections are summed: they are sockets, not people.

The relay's side is in `crates/vrelay/src/stats/`, the sketch and the hash
in `crates/vrelay-proto/src/stats.rs`, the tables in
`crates/vrelay-store/src/cassandra/stats.rs`, the listener in
`crates/vrelay-net/src/plain.rs`, the tests in `crates/vrelay/tests/stats.rs`.
This file is the contract: any tool that reads the endpoint is built
against it.

## 1. The listener

| Setting | Form | Default | What it is |
|---|---|---|---|
| `VRELAY_STATS_LISTEN` | socket address, or empty | `127.0.0.1:7783` | where the endpoint listens. Empty: off, and nothing of this file is done (a connection costs one branch). An address that is not loopback, or one of `NET_LISTEN` and `NET_HTTP_LISTEN`, stops the start (config error). An address that cannot be bound (in use) is told in the log and the process runs on without the endpoint. Never behind nginx: `NET_HTTP_LISTEN` is reached by nginx for the access API, so the endpoint has a socket of its own. |
| `VRELAY_STATS_KEY_FILE` | path | none | the key of the network (section 2): 64 hex characters, one line, the file 0600 of the vrelay user; read once at the start. Not given: nothing about a user is counted, kept or written: `/now` gives the counts of the moment (a walk of the connections) with `online: null` and `"reason": "no_key"`, `/days` and `/last-seen` are `503 no_key`, no row is written. Given but not readable, or not 64 hex: the start stops (config error). |
| `VRELAY_STATS_TOKEN_FILE` | path | none | the token every request carries, `Authorization: Bearer <token>`: at least 32 characters on one line, no space (`openssl rand -hex 32`), in a file the relay and the agent of the server read and no other user; read once at the start. Not given: every request is `401 unauthorized` (told in the log at the start). Shorter, or with a space: the start stops (config error). |
| `VRELAY_STATS_NODE` | text, `[a-z0-9.-]{1,64}` | the host name | the name of this process in the store (section 7). Two processes of one cluster must not share it. Empty and a host name that is no such name: the endpoint is off, told in the log. |
| `VRELAY_STATS_FLUSH_SECS` | seconds, 10–600 | `60` | how often the sketches of today are written to the store. |
| `VRELAY_STATS_DAY_KEEP_DAYS` | days, 35–400 | `40` | the TTL of a stored day sketch. (The name ends with its unit, as every setting's.) |
| `VRELAY_STATS_LAST_SEEN_EVERY_SECS` | seconds, 300–86400 | `1800` | how often a key still connected is written again (section 8). |
| `VRELAY_STATS_LAST_SEEN_WRITES_PER_SEC` | 1–100000 | `500` | the most writes of last seen a second, per process. |
| `VRELAY_STATS_LAST_SEEN_KEEP_DAYS` | days, 30–3650 | `400` | the TTL of a last seen. |
| `VRELAY_STATS_LAST_SEEN_SWEEP_SECS` | seconds, 1–3600 | `60` | the sweep of section 8. |
| `VRELAY_STATS_LAST_SEEN_QUEUE` | 1–10000000 | `100000` | the writes of last seen waiting; past it the oldest is dropped. |
| `VRELAY_STATS_LAST_SEEN_CONCURRENCY` | 1–1024 | `16` | the writes of last seen in flight at once. |
| `VRELAY_STATS_LAST_SEEN_READ_KEYS` | 1–1000 | `100` | the keys of one `IN (…)` of a read of last seen. |
| `VRELAY_STATS_SHARDS` | 1–65536 | `64` | the shards of the map of the keys connected, a lock each. |
| `VRELAY_STATS_MAX_REQUESTS` | 1–256 | `4` | the requests answered at once. |
| `VRELAY_STATS_MAX_BODY_BYTES` | bytes | `131072` | the largest body (128 KiB). |
| `VRELAY_STATS_MAX_HEAD_BYTES` | bytes | `8192` | the longest head. |
| `VRELAY_STATS_REQUEST_SECS` | seconds, 1–300 | `5` | a request is read and answered within this, or closed. |
| `VRELAY_STATS_STORED_WINDOW_SECS` | seconds, 1–3600 | `60` | the window of `stored_p50_ms`, `stored_p95_ms` (section 12). |
| `VRELAY_STATS_STOP_MS` | milliseconds, 0–60000 | `1000` | at a clean stop, how long the writes of last seen still queued are written. |

Plain HTTP/1.1, the same parser as `NET_HTTP_LISTEN` (`read_head`,
`read_body` of vrelay-net, on a listener of its own: `plain.rs`), one
request a connection, `connection: close`. Every answer is
`content-type: application/json`, UTF-8. At most `STATS_MAX_REQUESTS` (4)
requests at a time; one more is answered `429 busy` at once, its request
read first (so the answer is not lost to a reset), and the connection read
to its end after any refusal. A request body over `STATS_MAX_BODY_BYTES`
(128 KiB), or a head over `STATS_MAX_HEAD_BYTES`, is `413 too_large`. The
only caller is the agent of the server on the same host. Loopback is not
the boundary alone: the other services of the machine (the media, the push
server, a call node, nginx's workers) and a browser on it reach it too, and
the endpoint tells the last seen of any key and forgets anyone's rows. So,
before any path is looked at, in this order: a request with an `Origin` or a
`Sec-Fetch-*` header (a page of a browser, whatever it sends) is
`403 forbidden`; one without the token, or with another, is
`401 unauthorized` (compared in constant time); a `POST` whose
`content-type` is not `application/json` is `415 unsupported_media_type`
(a form or a `no-cors` fetch cannot send one without a preflight). At most
`STATS_MAX_CONNECTIONS` (16) sockets are held at once; one more is
closed unread, and a failed accept (no file descriptors left) waits
`NET_ACCEPT_RETRY_MS` before the next. On a server of the kit the ports are
also closed to every user but root, vrelay and the agent by an owner match of
the firewall (security.md 3).

The server kit (Veydan-Server) sets `VRELAY_STATS_LISTEN=127.0.0.1:7783`
and `VRELAY_STATS_KEY_FILE` from a new mesh secret `MESH_STATS_KEY` of
`server.conf`, the same on every relay of the network, made once with
`head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'`. Its token is
`/opt/vrelay/stats/token`, 64 hex made once (`openssl rand -hex 32`), 0640
`root:vrelay-stats` in a folder 0750 of the same; the users vrelay and vagent
are in the group `vrelay-stats`, and `VRELAY_STATS_TOKEN_FILE` names it in
`vrelay.env` and `vrelay-write.env`. The agent reads it at each use
(`[relay_stats] token_file`) and sends it to 7783 and 7784 alone, never to
NATS. The compose of `deploy/` makes `/secrets/stats-token` (0400 of the
relay's user, 65532) for serve and write alone. The audit of the kit
allows 7783 on loopback (security.md, S-P5).

## 2. The key of the network and its periods

- `K`: the 32 bytes of `VRELAY_STATS_KEY_FILE`. Every relay of the network
  holds the same `K`, so their sketches merge. The control centre never
  holds it, nor the agent of the server, nor any page: with `K` and a
  sketch one could test whether a given public key is in it (section 10).
- Days: `D = floor(unix_time / 86400)`, a UTC date. Dates are written
  `YYYY-MM-DD`.
- Periods: `E = floor(D / 90)`. The key of a period:
  `K_E = HMAC-SHA256(key = K, message = "vrelay-stats/1/epoch/" + decimal(E))`
  (ASCII, no padding of the number, e.g. `vrelay-stats/1/epoch/230`).
- The hash of a public key `pk` (its 32 raw bytes, not its hex):
  `h = first 8 bytes of HMAC-SHA256(key = K_E, message = pk)`, read as a
  big-endian `u64`.
- Rotation: `K_E` changes every 90 days by itself. A sketch of one period
  never merges with one of another: the same key falls elsewhere. So that
  a window of 30 days is whole on the first day of a period, a relay
  records every key of day `D` under `E(D)` and, when
  `D + 31 >= 90 * (E(D) + 1)` (the last 31 days of the period), under
  `E(D) + 1` too. On those days it keeps two sketches of today.
- `K` itself is changed only by hand (a leak): every relay at once. The
  7- and 30-day numbers of a reader are then short for up to 30 days.

## 3. The sketch

- Precision `p = 12`: `m = 4096` registers, one byte each.
- Adding a hash `h`: `index = h >> 52`; `w = h << 12`;
  `rank = min(leading_zeros(w) + 1, 53)`; `register[index] = max(register[index], rank)`.
  A register is 0 (empty) to 53.
- Merging two sketches: register by register, the larger value.
- Bytes: `[0x01 (format), 0x0c (precision), register 0, …, register 4095]`,
  4098 bytes. Base64: RFC 4648 §4, standard alphabet, padded: 5464
  characters. A reader refuses another length, format or precision, and a
  register over 53.
- The estimate (the reader's, the relay never needs one): the improved raw
  estimator of O. Ertl, "New cardinality estimation algorithms for
  HyperLogLog sketches" (2017), algorithm 6, with `q = 52`: from the counts
  `C[k]` of registers of value `k`,
  `z = m·τ(1 − C[53]/m)`; for `k = 52 … 1`: `z = (z + C[k]) / 2`;
  `z += m·σ(C[0]/m)`; `estimate = m² / (2·ln 2 · z)`; 0 when every register
  is 0. No table of bias, no switch to linear counting: it is unbiased from
  1 to billions.
- The error: about 1.04/√m = **1.6 %** relative standard error (three
  standard errors: 4.9 %). Below a few thousand keys it is as linear
  counting, a few keys off at most.

## 4. What is counted

- **A key** is a public key that signed in with NIP-42 on a connection
  (`AUTH` accepted). A connection signs in one key at most: the policy
  refuses a second (`AUTH_OTHER_KEY`, vrelay-policy `auth.rs`), and the
  same key again on the same connection counts once. A connection without
  a sign-in counts in `connections` only.
- **Online now**: the keys with an open signed-in connection at the moment
  of the request.
- **Active on day D**: the keys that had a signed-in connection open at any
  moment of D. A key is added to today's sketch when it signs in; at 00:00
  UTC, and at the start of the process, every key with an open signed-in
  connection is added to the sketch of the new day.
- A reader takes the windows as merges of days: 1 day is today (UTC, since
  00:00), 7 days is today and the 6 before, 30 days today and the 29 before.

## 5. `GET /stats/v1/now`

```json
{"v": 1, "now": 1795339800, "date": "2026-11-22", "epoch": 230,
 "connections": 1234, "signed_in": 1100, "keys": 950,
 "online": "AQwAAA…(5464 characters)"}
```

- `connections`: open WebSocket connections of this process.
- `signed_in`: of them, those with at least one key signed in.
- `keys`: distinct keys signed in on this process, exact.
- `online`: the sketch of those keys under `K_E` of today's period; `null`
  without `K` (then also `"reason": "no_key"`, and `signed_in` and `keys`
  are counted by a walk of the connections). On the 31 days of overlap
  the sketch is of `E(today)`, not of the next period.
- Cost: the hashes of a key under the periods of today are made once, at
  its sign-in (two HMACs, about 0.1 µs each), and kept beside it; the
  answer walks the map of the keys connected (about 2.4 ms at 200 000
  keys, on a blocking thread), with no HMAC but at the turn of a period.
  It is not kept.

This path also tells a caller whether the relay has the endpoint: a
refused connection or a 404 is "unsupported" (strfry, an older vrelay).

## 6. `GET /stats/v1/days?from=<date>&to=<date>[&epoch=<n>]`

```json
{"v": 1, "now": 1795339800, "epoch": 230,
 "days": [{"date": "2026-11-21", "sketch": "AQwAAA…", "final": true},
          {"date": "2026-11-22", "sketch": "AQwAAA…", "final": false}]}
```

- `from ≤ to ≤ today`, `to − from ≤ 32` days; `epoch` defaults to that of
  today. Otherwise, or a parameter given twice or not of these three,
  `400 bad_request`.
- A day this process has no sketch of (in that period) is left out.
- `final`: the date is before today and this process holds nothing of it
  that is not written: it will not change. A day that ended is held in
  memory until its last write, the first tick after 00:00 UTC (the tick
  runs at midnight by the clock, and at least every `FLUSH_SECS`), and is
  not final until then. (A day whose last flush was lost to a crash is
  final too: nobody writes it again.) A reader asks again for a day not final.
- Today, and a day that ended still held, come from memory; the other days
  from the store (section 7), this process's rows only (its
  `VRELAY_STATS_NODE`). The store fails: `503 store_unavailable`.
- Without `K`: `503 no_key`.

## 7. Where the day sketches live

The relay has no state of its own (design.md): the sketches are in
Cassandra, in the relay's keyspace, made by `vrelay migrate`:

```sql
CREATE TABLE stats_day (
    node       text,       -- VRELAY_STATS_NODE
    epoch      int,
    day        date,
    sketch     blob,       -- the 4098 bytes of section 3
    updated_at timestamp,
    PRIMARY KEY ((node, epoch), day)
) WITH CLUSTERING ORDER BY (day ASC)
  AND compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'L4'}
  AND default_time_to_live = 3456000;   -- 40 days, VRELAY_STATS_DAY_KEEP_DAYS at the migrate
```

Both tables are made by `vrelay migrate` (`CREATE TABLE IF NOT EXISTS`, the
version of the schema stays 2: a relay without them serves as before), and
their statements are prepared at their first use, so a relay whose
keyspace has not had that migrate runs, and its statistics fail (`503
store_unavailable`, `stats_flush_failed`) until it has. Every write gives
its TTL (`USING TTL`, the setting of now); the default of the table is the
setting's at the migrate.

- In memory: the sketch of today under each period of today (one, two on
  the days of overlap). Each is written whole (`INSERT … USING TTL`, one
  row of 4 KB) every `FLUSH_SECS` when it changed, at 00:00 UTC for the day
  that ends, and at a clean stop.
- At the start, and before its first write: each sketch is read from the
  store (this node's row) and merged into memory, tried again at each tick
  while the store fails (nothing is written over a row not read), so a
  restart loses nothing but what came after the last flush of a crash (at
  most `FLUSH_SECS` of new keys; a key still connected after the restart is
  added again when it signs in again).
- The turn of the day (the tick at 00:00 UTC by the clock): the sketches
  of the day that ends wait for their last write; the new day's get every
  key connected, from the hashes kept beside each key (made anew only when
  the periods of the new day differ: the first day of a period and the
  first of its last 31).
- A row a node, never shared: two processes writing one row would
  overwrite each other's registers (CQL has no merge). A reader merges the
  nodes (each answers on its own server).
- Consistency `LOCAL_QUORUM`, as every statement of the relay (cluster.md).
- Cost per node: at most 2 writes of 4 KB a minute; 40 days × at most 2
  periods × 4 KB = about 330 KB, times the replication factor.

## 8. `POST /stats/v1/last-seen`

```json
{"keys": ["<64 hex>", "<64 hex>"]}
```

answered

```json
{"v": 1, "now": 1795339800,
 "seen": {"<64 hex>": 1795339800, "<64 hex>": null},
 "online": ["<64 hex>"]}
```

- 1 to 1000 keys, lower-case hex, no repeats; anything else `400
  bad_request`. Only the keys asked are answered; there is no way to list.
- `seen[k]`: `now` when `k` is connected to this process now; otherwise
  the later of the time stored for `k` (any relay of the cluster wrote it)
  and the time this process queued for it (a close whose write is still in
  the queue), or `null` when there is none (never seen, or past its TTL).
- `online`: the keys asked that are connected to this process now.
- The store fails: `503 store_unavailable`, nothing partial.
- Without `K`: `503 no_key` (nothing about a user is kept).

Where it lives, shared by every relay of the cluster:

```sql
CREATE TABLE stats_last_seen (
    pubkey  blob PRIMARY KEY,   -- 32 bytes
    seen_at timestamp
) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'L4'}
  AND default_time_to_live = 34560000;  -- 400 days, VRELAY_STATS_LAST_SEEN_KEEP_DAYS at the migrate
```

When a relay writes it (`INSERT … USING TTL ? AND TIMESTAMP <seen_at in µs>`,
so that the newest time wins whatever the order the writes arrive in):

- for a key this process never wrote: when one of its connections has
  lived `STATS_LAST_SEEN_FIRST_SECS` (300) and asked or wrote something
  (at that moment, at its close or by the sweep), within
  `STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN` (30) new keys a minute of its
  address (one past it waits for a later sweep): a sign-in that does
  nothing else, or asks once and goes, adds no row (0: at the sign-in, as
  before);
- when a key this process wrote before signs in, unless it wrote that key in the last
  `LAST_SEEN_EVERY_SECS`;
- when the last connection of a key on this process closes (the exact time
  of going offline);
- once every `LAST_SEEN_EVERY_SECS` for a key still connected (a sweep each
  `LAST_SEEN_SWEEP_SECS` writes the keys whose last write is older: the
  writes spread as the sign-ins did), so that a crash leaves a time at most
  that old.

A map in memory (`STATS_SHARDS` shards, a lock each) holds, for each key
here, its connections, when it was last queued and its hashes (section 5).
A key whose last connection closed stays in it, offline, until that write
is `LAST_SEEN_EVERY_SECS` old (the sweep forgets it then): so a key that
comes back within that is not written again at its sign-in, as the rule
above says. No write is made in line with a connection: every write (a
sign-in's, a close's, a sweep's) goes to one queue of at most
`LAST_SEEN_QUEUE` (100 000; a key once, its later time; beyond it the
oldest write of a new key dropped first, counted `last_seen_dropped`;
every step in constant time), written by one task at most
`LAST_SEEN_WRITES_PER_SEC` a second, `LAST_SEEN_CONCURRENCY` at once. A
sweep queues at most what that rate writes until the next sweep, less what
the queue holds; the keys over it wait for the next sweep (counted
`last_seen_deferred`). A write the store refuses is counted
(`last_seen_failed`) and not tried again: the next sweep writes a key still
connected. The bound: with 1 000 000 keys connected to one process and the
defaults, about 560 writes a second of about 60 bytes; each client is on
every relay, so a network of two regions writes twice that. At a clean
stop the queue is written for `STATS_STOP_MS` after the connections closed.

Reads: `SELECT pubkey, seen_at FROM stats_last_seen WHERE pubkey IN ?` in
parts of `LAST_SEEN_READ_KEYS` (100); a caller asks a few keys at a
time, those of the accounts a person looks at. The keys connected
here are answered from memory and not asked.

Two regions: the table is one of the keyspace, so each datacenter holds a
copy (`STORE_REPLICATION`, `eu:1,us:1`). Every statement is coordinated in
this datacenter at the store's consistency (`STORE_WRITE_CONSISTENCY`,
`STORE_READ_CONSISTENCY`: `LOCAL_QUORUM`), never `QUORUM` or
`EACH_QUORUM`: a cut between the regions must not fail a read or a write.
A read sees what this datacenter's relays wrote (each client is on every
relay, so the local relay wrote its keys itself) and what the other
region's writes have brought here by replication and hints; after a cut a
key connected only to the other region shows that region's time when its
copy arrives. `USING TIMESTAMP` makes the two copies agree on the latest
time whatever the order they meet.

### `POST /stats/v1/forget`

```json
{"keys": ["<64 hex>"]}
```

answered `{"v": 1, "forgotten": <n>}`.

- 1 to `STATS_LAST_SEEN_READ_KEYS` (100) keys, as for `last-seen`; else
  `400 bad_request`. Without `K`: `503 no_key`; the store fails: `503
  store_unavailable`.
- `DELETE FROM stats_last_seen USING TIMESTAMP <now in µs> WHERE pubkey IN ?`
  at `LOCAL_QUORUM`, whatever `STORE_WRITE_CONSISTENCY` says: its tombstone
  is newer than every write before it (each carries the time it tells as
  its own), so a write still in flight that tells an earlier time is lost,
  and a later sign-in is written again. The other datacenter gets the
  tombstone by replication.
- The keys leave this process's map and queue; a key connected now stays
  connected (its next write comes with the sweep: it is online).
- The agent of the server calls it on every relay of the network when an
  account is purged; a relay of another region not reached gets the
  tombstone by replication all the same.

A full queue (`LAST_SEEN_QUEUE`) drops the oldest write of a key this
process never wrote before, and with none queued it does not queue a new
one: the keys seen before keep their place against a flood of throwaway
sign-ins (`last_seen_dropped`; `last_seen_skipped` counts the keys that
signed in and left before `STATS_LAST_SEEN_FIRST_SECS` or without doing
anything).

## 9. Errors

Every status of 400 or more carries `{"error": "<word>", "message": "<text>"}`:

| Status | `error` | When |
|---|---|---|
| 400 | `bad_request` | a parameter or body not of this contract, a head that does not read |
| 401 | `unauthorized` | no `Authorization: Bearer <token>`, another token, or no `STATS_TOKEN_FILE` set |
| 403 | `forbidden` | a request with an `Origin` or a `Sec-Fetch-*` header (a browser) |
| 404 | `not_found` | another path |
| 405 | `method_not_allowed` | another method on a known path |
| 413 | `too_large` | a body over `STATS_MAX_BODY_BYTES` (128 KiB), a head over `STATS_MAX_HEAD_BYTES` |
| 415 | `unsupported_media_type` | a `POST` whose `content-type` is not `application/json` |
| 429 | `busy` | more than `STATS_MAX_REQUESTS` (4) requests at once |
| 503 | `no_key` | a sketch asked without `K` |
| 503 | `store_unavailable` | Cassandra did not answer (or its tables of section 7 are not there yet) |
| 503 | `internal` | the count of `/now` failed on its thread (never seen) |

`"v": 1` is in every answer; a field may be added without a new version, a
reader skips what it does not know. A change of meaning is `/stats/v2/`.

## 10. The privacy boundary

- No public key, and no hash of one, leaves the relay except as registers
  of a sketch. The registers are under `K_E`, a key the readers of the
  endpoint do not have: they cannot tell whether a given key is in a sketch.
  (With `K` one could only rule keys out, weakly; that is why `K` stays on
  the relays.)
- The last seen answers only keys asked, on loopback, to the agent of the
  server, at most `STATS_LAST_SEEN_READ_KEYS` a request; the control centre
  asks only the accounts a person opened, and the agent logs each such read.
- New data the relay keeps: for every key that stays
  `STATS_LAST_SEEN_FIRST_SECS` and asks or writes something, readers who never
  publish included, the time it was last connected, for 400 days. This is
  metadata the old stack did not keep. A purge of an account removes it:
  `POST /stats/v1/forget` (section 8) deletes the row of each key in
  `stats_last_seen` (a tombstone that reaches every datacenter) and drops
  the key from the process's map and its queue of writes. The agent of the
  server calls it on every relay of the network.
- The day sketches hold no key and live 40 days.

## 11. Golden vectors

The contract of the hash and the sketch; the relay's tests (vrelay-proto
`stats.rs`) give the same, and so must any reader's code.

- `K` = the bytes `00 01 02 … 1f`. The date 2026-11-22 is day 20779,
  period 230, day 79 of it: in the overlap, so it is recorded under 230 and
  231.
- `K_230` = `bffcc463d4118de85c5851874c0a95d9f137f1a020c286ce56e0c596b198afd9`
- `K_231` = `afffbc6654fc76374d881c76720738c9bb6f98200a728580f66965bb521f2649`
- Under `K_230`:

  | `pk` (32 bytes) | `h` | index | rank |
  |---|---|---|---|
  | `01` × 32 | `534544313a5f779a` | 1332 | 2 |
  | `02` × 32 | `5418e60c50d2c1db` | 1345 | 1 |
  | `ff` × 32 | `47b4751fc0e02eb0` | 1147 | 2 |

- The sketch of those three: registers 1147 = 2, 1332 = 2, 1345 = 1, the
  rest 0; SHA-256 of its 4098 bytes
  `913bc055cad17b76d0766bedf21d3bee58abd3a3dd3877f14eed0a2586115e16`; its
  base64 begins `AQwAAAAA`; estimate 3.0011.
- The estimator: the sketch of the hashes `splitmix64(1) … splitmix64(100000)`
  (the hashes themselves, no HMAC), where
  `splitmix64(s)`: `z = s + 0x9e3779b97f4a7c15; z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9; z = (z ^ (z >> 27)) * 0x94d049bb133111eb; z ^ (z >> 31)`
  (wrapping 64-bit), `splitmix64(1) = 910a2dec89025cc1`. SHA-256 of its
  bytes `3f56f66d2069cae91b8c4da573b4fbdb925cbf0b278480455dfa07b1ad6b145f`,
  estimate 101770.397469 (± 1e-6).

## 12. `GET /stats/v1/node`: the load of the process

The numbers of one process for the admin's view of the cluster. Both
modes answer it: `vrelay serve` on its `VRELAY_STATS_LISTEN`
(127.0.0.1:7783 in the kit), and `vrelay write`, which gets the same setting
and a listener with this one path (127.0.0.1:7784 in the kit; another path
is `404 not_found`). The load is answered with or without the key of the
network. No key of a user: numbers and names.

The shape: a top-level number is a gauge, a number of `since_start` a
counter counted from the start of the process, a text a label. A reader
makes the rates from the counters' increments (a restart of the process is
a reset, not a fall). `null` is "not measured" and left out.

`serve`:

```json
{"v": 1, "mode": "serve", "version": "0.2.0", "started_at": 1795300000, "now": 1795339800,
 "region": "eu", "datacenter": "eu", "cluster": "veydan", "node": "eu-2",
 "connections": 1500, "peers": 2, "connections_max": 20000,
 "signed_in": 1200, "subscriptions": 4100, "region_gaps_open": 0,
 "stored_p50_ms": null, "stored_p95_ms": null,
 "since_start": {"accepted": 0, "upgraded": 0, "refused_max_connections": 0, "frames_in": 0,
   "frames_out": 0, "bytes_in": 0, "bytes_out": 0, "closed_slow": 0, "reqs": 0, "submitted": 0,
   "ok_stored": 0, "ok_duplicate": 0, "ok_refused": 0, "ok_late": 0, "ok_unanswered": 0,
   "submit_failed": 0, "stored_sent": 0, "live_events": 0, "live_frames": 0, "gaps": 0,
   "reconnects": 0, "resubscribed": 0,
   "region_gaps_opened": 0, "region_gaps_closed": 0, "region_rounds_failed": 0,
   "read_busy": 0, "closed_busy": 0}}
```

| Field | Source |
|---|---|
| `region` | `VRELAY_REGION_NAME`; `null` for one region (empty) |
| `datacenter` | `VRELAY_STORE_LOCAL_DC` |
| `cluster` | `cluster_name` of `system.local`, read once at the start with the relay's role (every role reads `system.local`; no grant); `null` when it was not read |
| `node` | `VRELAY_STATS_NODE` |
| `connections` | `open` − `open_peers` of vrelay-net `Stats` (existing) |
| `peers` | `open_peers` (existing) |
| `connections_max` | `VRELAY_NET_MAX_CONNECTIONS` (existing setting) |
| `signed_in` | as in `/stats/v1/now` (the map of the keys, or a walk of the connections without `K`) |
| `subscriptions` | `Index::len` of vrelay-subs (its `subs`: the getter was there) |
| `region_gaps_open` | `region_gaps_opened` − `region_gaps_closed` of `metrics::Counters` (existing) |
| `stored_p50_ms`, `stored_p95_ms` | a histogram of the time from an `EVENT` taken (handed to the queue) to the writers' "stored" answer (`ok_stored`), over the last `STATS_STORED_WINDOW_SECS` (60 s): a slot a second, eight buckets an octave of milliseconds, so a value is told within about 9 %; `null` when nothing was stored in the window |
| `last_seen_queue` | the writes of last seen waiting (section 8); `null` without `K` |
| `since_start.accepted`, `upgraded`, `refused_max_connections`, `frames_in`, `frames_out`, `bytes_in`, `bytes_out`, `closed_slow` | vrelay-net `Stats` (existing, same names) |
| `since_start.http`, `closed_idle`, `closed_client`, `handshake_failed`, `handshake_timeout` | vrelay-net `Stats` too (added) |
| `since_start.reqs`, `submitted`, `ok_*` (`ok_stored`, `ok_duplicate`, `ok_older`, `ok_refused`, `ok_late`, `ok_unanswered`, `ok_seen`, `ok_checked`), `submit_failed`, `stored_sent`, `live_events`, `live_frames`, `gaps`, `reconnects`, `resubscribed`, `region_gaps_opened`, `region_gaps_closed`, `region_rounds_failed`, `read_busy`, `closed_busy` | `metrics::Counters` of `serve` (same names) |
| `since_start.stats_requests`, `stats_flushes`, `stats_flush_failed`, `last_seen_written`, `last_seen_deferred`, `last_seen_dropped`, `last_seen_failed` | `metrics::Counters` of `serve`: the endpoint itself |

`write`:

```json
{"v": 1, "mode": "write", "version": "0.2.0", "started_at": 1795300000, "now": 1795339800,
 "region": "eu", "datacenter": "eu", "cluster": "veydan", "node": "eu-2",
 "pending": 17, "waited_ms": 4,
 "since_start": {"stored": 0, "duplicate": 0, "older": 0, "refused": 0, "retried": 0,
   "poisoned": 0, "store_calls": 0, "store_nanos": 0, "bus_calls": 0, "bus_nanos": 0}}
```

| Field | Source |
|---|---|
| `pending` | the sum of `pending` of the writer's `PartCounters` (existing) |
| `waited_ms` | the largest `waited_ms` of them (existing) |
| `since_start.*` | the writer's `Snapshot` (same names; `store_nanos`, `bus_nanos` of its `store_time`, `bus_time`) |

## 13. The store and the bus, for the agent of the server

The agent of the server runs without root, holds no password of Cassandra
or NATS, and is not in the group docker. The server kit gives it two more
sources on loopback:

**NATS.** Its monitoring port, `127.0.0.1:8222`, on loopback only
(security.md S-P15), has no login; on a server of the kit an owner match of
the firewall lets only root, vrelay, the bus's user and the agent reach it
(security.md 3). The agent reads
`GET /jsz?accounts=true&streams=true&consumers=true` and `GET /leafz` each
minute: the bytes and messages of JetStream, the pending of the consumers of
the streams whose name begins `VRELAY_WRITE` (the write queue, every region
and part), and the leaf links. The kit keeps 8222 on loopback.

**Cassandra.** Its numbers need nodetool (JMX), which answers only on the
loopback inside its container. The kit writes them for the agent, as root:

- a timer `veydan-store-health.timer` (every 60 s) runs
  `docker exec <cassandra> nodetool info`, `status`, `compactionstats` and
  `listpendinghints` (JMX on 127.0.0.1 in the container, no password,
  security.md 1; no role of CQL, never the superuser) and writes
  `/run/veydan/store-health.json`, 0644, through a rename:

```json
{"v": 1, "at": 1795339800,
 "cassandra": {"status": "up", "state": "normal", "datacenter": "eu", "cluster": "veydan",
               "load_bytes": 123456789, "pending_compactions": 2, "pending_hints": 0,
               "nodes": {"up": 3, "down": 0, "joining": 0, "leaving": 0}}}
```

  `status`: `up` or `down` of this node (`info`: gossip and native
  transport active); `state`: `normal`, `joining`, `leaving` or `moving`;
  `load_bytes`: `Load` of `info`; `pending_compactions`: `pending tasks` of
  `compactionstats`; `pending_hints`: the sum of `Total hints` of
  `listpendinghints` (0 when none); `nodes`: the counts of `UN`, `D?`,
  `UJ`, `UL` lines of `status`, every datacenter. Cassandra down: `"status":
  "down"` and what it can. A reader treats a file older than 5 minutes as
  stale.

## 14. Where it is built

The relay: the settings of section 1 in vrelay-config (spec/config.md), the
listener of `serve` (sections 5, 6, 8, 12) and of `write` (section 12), the
hash and the sketch with the vectors of section 11 as a test, the counting
of section 4, `stats_day` and `stats_last_seen` in `vrelay migrate`, the
flush, the load at start and the write at a clean stop of section 7, the
writes of last seen of section 8, and the counters of `metrics.rs`. The
relay's role holds `SELECT` and `MODIFY` on the whole keyspace
(deploy/cluster/cassandra/init.sh, security.md 4), so the new tables need
no new grant.

The server kit: `MESH_STATS_KEY` and the key file, `VRELAY_STATS_LISTEN`
of `serve` (`127.0.0.1:7783`) and of `write` (`127.0.0.1:7784`), both in the
audit's loopback list, NATS monitoring on `127.0.0.1:8222`, and the timer
and the file of section 13.
