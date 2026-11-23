# VRelay: how it is made

One program without state of its own, two modes, two systems beside it.

```
clients (WebSocket)
   │
vrelay serve × N      connections, sign-in, the policy, subscriptions
   │ write                        ▲ "stored" and the live events
   ▼                              │
NATS JetStream        the write queue, K parts by the key of the receiver
   │
vrelay write × M      checks what needs the store, stores, tells
   │                              │
   ▼                              └─> NATS (plain subjects): to the relays
Cassandra × nodes     the mailboxes and the history
   ▲
   └── a relay reads the history itself
```

A user's own server is the same thing with one of each (deploy/compose.yaml).
There is no other store and no other bus; the stores and buses in memory are
behind the feature `memory`, named only in dev-dependencies, so the binary
never holds them.

Every limit, time and address named here is a parameter of spec/config.md.

## 1. The way of an event

1. `serve` reads the frame and checks what needs no store: the form, the
   limits, the id and the signature, the window of `created_at`, the policy
   (the role, the mode of access, the denied lists, a guest's rate).
   A refusal is answered here.
2. An **ephemeral** event (kinds 20000–29999) and the kinds of `PRESENCE`
   (30315) go straight to the live subjects, are answered `OK true`, and are
   never queued. The last 30315 of a key and a `d` is kept in the memory of
   the relay that took it until its `expiration` (`Presence` of
   vrelay-subs), and for every relay of the network in a stream of NATS in
   memory (`PRESENCE_SHARED`, "Presence shared" below); one not newer than
   the one kept is answered as the store would (`duplicate:` or
   `replaced:`). An ephemeral event is kept in a memory of its own on the
   relay that took it for `PRESENCE_EPHEMERAL_SECS` (300) from when it came,
   by each of its live keys, so a REQ within that time gets it as strfry's
   did (the recorded reference); a relay that did not take it does not
   have it (strfry's stores were one per server too).
3. Any other event is published to the queue, part
   `hash(routing key) mod K`, with the name of the relay that took it. The
   routing key: the first `p` of a wrap (1059), the `h` of a group's or a
   channel's event, else the author. One mailbox is always one part; the
   parts spread the queue over its streams and the writers, and keep no
   order (section 3, "No order").
4. `write` takes it, beside the other jobs of its part and of the others;
   a kind 5 first waits until the jobs queued before it in its part are
   done, then tells the queue the regular events it deletes, then deletes
   them; stores it (a regular event on its first delivery without asking
   the store anything; a replaceable or addressable one asks `latest`
   whether a newer one of its key is there, and again after its write);
   publishes it to the live subjects; tells the taking relay `stored` (or
   `duplicate`, older, or a refusal with its words); acknowledges the
   queue. A crash before the acknowledgement gives the event to another
   writer, and a write is the same write twice.
   (`write` lives through a SIGHUP as `serve` does: the settings are read
   again and what changed is logged; it takes the section of the log, the
   rest at a restart, and says so. At a stop, after its jobs end, the
   answers and acknowledgements of its last jobs and the jobs it gives back
   go out within `WRITE_STOP_FLUSH_MS`.)
5. `serve` answers the client `OK` when `stored` comes, or at once when the
   queue answers the submit itself (`duplicate:`, `deleted: …`). A submit
   the queue cannot take for a moment (no leader of its stream, no stream
   found, no answer within `BUS_SUBMIT_TRY_MS`, the connection lost) is
   tried again, the same id, within `BUS_STORED_TIMEOUT_MS`; only then
   `OK false "error: …"`, and at once when `BUS_SUBMIT_WAITING` events wait
   for the queue already. An event the queue took is never answered
   `error:`: its `OK` comes when its writer's word comes, however late; at
   `BUS_STORED_TIMEOUT_MS` it is answered `OK true` without the word when
   its own live copy came back to its connection (a writer publishes after
   the store, so it is stored: a word lost with a connection of NATS); after
   `BUS_QUEUED_WAIT_SECS` it is waited for no more (section 5). The store's
   `Deleted` (an address up to its time, its author deleted; an id, on a
   delivery again) is the writer's refusal `deleted: user requested
   deletion`, as strfry's. An `OK` goes out before the live copy of the
   same event to the connection that sent it (the old stack's order): the
   relay holds that copy until the `OK` is out, as the writer's word and
   the live event come by two ways of NATS that keep no order between them.

So "accepted" always means "can be read", and a live subscriber never sees an
event the store has not.

### Who decides "duplicate" and "deleted"

One rule each, so that the first delivery of a regular event, the bulk of
the traffic (gift wraps, group messages), costs the store no read:

- **The queue decides "seen just now"**: the same id within
  `BUS_DEDUP_WINDOW_SECS` is one job (JetStream's window of `Nats-Msg-Id`);
  `submit` tells the relay `Duplicate`. The relay answers `duplicate:` only
  when the store holds the event (one read by its id; resends are rare): a
  job of it this relay waits for answers the resend with the same word, and
  else the event may be on its way or refused by its writer, whose word
  will not come again (a review: such a resend was `duplicate:`, true, and
  a refused event never stored), so the resend waits `BUS_STORED_TIMEOUT_MS`
  and is `error:` (sent again), or `replaced:` when a newer version of its
  address is stored (the `Older` of its writer). Past the window it is a
  new job. The fake bus of the tests keeps the same window.
- **The queue decides "deleted by `e`"** for regular events: the writer of a
  kind 5 tells the queue each regular event the deletion will remove
  (`Bus::gone`: an empty message on the gone subject of the id in every
  stream of the queue, with the rest of the event's life as its `Nats-TTL`)
  before the store removes it. Every submit expects that subject of its own
  stream empty, so JetStream refuses the id from then on, within the window
  of duplicates and after it, and `serve` answers `deleted: user requested
  deletion`. JetStream checks this before its window, so a resend a second
  after the deletion is refused too. Every stream, because the routing key
  of the deletion and of its target can differ (a wrap's first `p`, a
  group's `h`), and a copy of the target may come to any part.
- **The store decides the rest**: a replaceable or addressable version
  is judged by `latest` (`Older`; `Deleted` up to the time of a deletion
  by `a`, or of the current version deleted by `e`; `Duplicate` when it is
  the version kept), which that put reads anyway; a delivery again (a
  writer died with the job) reads the row of `event` (`Duplicate`, so the
  live copy is published again; `Deleted`).
- **The writer** passes the delivery and the time the queue took the
  event (`Store::put_queued`): the first delivery of a regular event is
  written without a look, its rows at that time. A deletion is written at
  the clock of its writer plus `STORE_DELETE_MARGIN_MS`; so a copy that
  the queue took before it was told (a resend in flight at the deletion)
  is written, if after the deletion, at an earlier time and loses to its
  tombstones: the event stays deleted. Answered `OK true` and published,
  that copy is the order "sent, then deleted", which it was.

What this changed (before, every put read `event` first):

- A copy of a stored regular event sent again later than the window is
  written again (the same rows) and answered `OK true ""`, and published
  live once more; it was `duplicate: have this event` and not published.
  A client keeps events by id (as after a gap of the live bus).
- A copy sent again within the window of an event whose first job was
  refused (an older replaceable, an address deleted by `a`) is answered
  `duplicate:`, as before.
- The deleted ids live in the streams of the queue: a stream removed by
  hand and made anew forgets them, and a copy of such an event sent after
  that is stored again. The streams are made by `migrate`; a change of
  `BUS_STREAMS` copies every deleted id into the streams it makes before
  it removes the streams of the settings before (section 3).
- Needs NATS 2.11 or later (`Nats-TTL`, the expected sequence of another
  subject); measured on 2.15.3.

### Presence shared

A relay hears only the live keys its own subscriptions listen on, so the
last beat of a user (30315, every 30 s, `expiration` 80 s) was known only to
the relay that took it: a subscriber on another relay had nothing until the
next beat, up to 30 s, where the old stack answered at once from its store.
A beat is not written to Cassandra: at a million users online that was the
old stack's biggest load (≈ 66 000 writes a second).

So every beat a relay takes and keeps is also published, plainly, to
`<PRESENCE_SUBJECT_PREFIX>.<pubkey>.<kind>.<d>`, the subject of a stream of
NATS in memory (`PRESENCE_STREAM`): one message a subject (the last of each
address), each with the rest of the beat's life as its `Nats-TTL`,
`PRESENCE_STREAM_MAX_BYTES` with the oldest dropped, `PRESENCE_STREAM_REPLICAS`
copies (1: a beat lost with a server is renewed in 30 s), read by direct
get. It goes before the `OK`. A question of presence by `authors` (the
app's `kinds [30315], authors [...], #d ["veydan"]`) asks the stream for
all its authors at once (one batched direct get, `multi_last`, NATS 2.11)
within `PRESENCE_LOOKUP_MS`, puts what comes into the relay's own memory
(the newer of two wins, NIP-01) and answers from it; no answer in time, or
NATS away, and the relay answers from its own memory alone. A beat heard
live is put into the memory too. `migrate` makes the stream; it lives in
memory, so `serve` makes it again when a restart of NATS lost it
(`Bus::keep_presence`, at the start and after each reconnect).

Weighed, measured (vrelay-bus `tests/bench.rs`, `presence_costs`, NATS
2.15.3 in docker, a beat of the app 432 B; the same at
10 000, 50 000 and 200 000 users kept, within 10 %):

| | NATS's CPU |
|---|---|
| the live publish every beat costs anyway | 1.3–1.6 µs a beat |
| kept in the stream, a plain publish | 4.6–4.8 µs a beat (+3.3) |
| kept, JetStream's word awaited | 9.8–11.3 µs a beat |
| a question of 500 contacts / of 50 | 4.3 ms / 0.5 ms (≈ 8.6 µs a contact; 3.3 ms / 0.7 ms) |
| every relay hears every beat (one more listener) | +1.1–1.4 µs a beat a relay, and 0.46 µs to read one in the relay |

- **The stream (chosen).** At 66 000 beats a second: 0.22 of a core of
  NATS more, 570 B a user in memory (≈ 0.6 GB at a million online, R1),
  whatever the number of relays. A question costs by its contacts: 1 700
  connections a second asking 60 contacts each ≈ 0.9 of a core. The plain
  publish is a third of the price of one with the word awaited; a lost beat
  is renewed by the next.
- **Every relay hears every beat** (a subscription of all presence): 0.09
  of a core of NATS a relay at 66 000 a second, and each relay reads 28 MB
  a second and holds every user online (≈ 1 GB at a million). Questions
  cost nothing, but the cost grows with the relays, and the memory and the
  traffic of each are those of the whole network.
- **A relay asks its peers on a miss** (request and reply): not built. It
  costs a question at every relay, and a miss (most contacts are offline)
  waits out the deadline before the `EOSE`, as no relay can say "nobody has
  it".

Not done: a question still asks the stream when this relay already heard
every beat of an author (listening since before the question); a relay
could skip those authors (it needs to know that it has listened without a
gap since its last lookup). The ephemeral kinds stay in the memory of the
relay that took them (as strfry's did, one per server): keeping them in the
stream would cost a message a key of each event for `PRESENCE_EPHEMERAL_SECS`.

## 2. Questions and the tables that answer them

A relay answers a REQ from the store itself (stored events, then `EOSE`), and
from then on from the live subjects.

Keyspace `vrelay`. `bucket` is `created_at` in days divided by
`STORE_BUCKET_DAYS`. Every row carries the whole event as its JSON text (but
the index rows of one event past `STORE_INDEX_BODY_BYTES` of it, read by the
id: below) and
is written with a TTL when the event has an `expiration` or its kind a term
of keeping (`RETENTION_*`).

| Table | Key | Serves |
|---|---|---|
| `event` | `(id)` | `ids`; the duplicate check of a delivery again; NIP-09 |
| `by_tag` | `((name, value, bucket), created_at DESC, id)` + `kind`, `pubkey` | every filter with a tag: `#p` (mailboxes, key notes), `#h` (groups, channels), `#d`, `#e`, `#c`, `#s` |
| `tag_buckets` | `((name, value), bucket DESC)` | which buckets of a tag hold anything: a page "earlier" jumps over empty days |
| `by_author` | `((pubkey, bucket), created_at DESC, id)` + `kind` | regular events by `authors` |
| `author_buckets` | `((pubkey), bucket DESC)` | the same for authors |
| `latest` | `((pubkey), kind, d)` | replaceable and addressable: profiles (0), inbox relays (10050), relations and link codes (30078), cards (30390), heartbeats (30391) |

What the build changed from this table (vrelay-store, `cassandra/schema.rs`,
says why): `by_tag` and `by_author` have a `shard` in the partition key (a
hot key spread over more partitions, `STORE_SHARD_ROWS`, off by default;
the bucket's mark records how many); the index rows of replaceable and
addressable events are in a table of their own, `addr_tag`, levelled, so
the deletes of replaced versions compact away; `by_author` holds regular
events only; the marks (`tag_buckets`, `author_buckets`) have `until` in
the key, the bucket after which they may go; index rows carry `expires`
(NIP-77 reads no text); `latest` keeps the version as one cell `v` and
`deleted_upto`, the write time up to which an address is deleted; `event`
keeps a deleted event as a mark (`json` null, `deleted`), so it is
`Deleted`, not stored again, when it comes back on a delivery again.

The rows of a regular event are written at the time the queue took it,
a deletion's at the clock of its writer plus `STORE_DELETE_MARGIN_MS`
(section 1, "Who decides"). A writer writes the mark of a bucket once per
key, bucket, `until` and shards (`STORE_MARKS_REMEMBERED` of them in its
memory), not with every event: the same mark again is the same row.

The statements of one put, in the steady state (vrelay-store
`tests/bench.rs`, the table "shape"; R a read, W a write):

| Event | Before | Now |
|---|---|---|
| gift wrap, one `p` (a message, a receipt) | 1 R + 3 W | 2 W |
| group message (`h`), a fresh key each | 1 R + 5 W | 2 W (no `by_author` row nor its mark: a one-time key, `NOT_BY_AUTHOR`) |
| profile (0) replacing the one before | 2 R + 3 W | 2 R + 3 W (the read of `latest` after its write: "Two versions at once" below) |
| addressable (30078, `d`) replacing the one before | 3 R + 6 W | 3 R + 5 W |
| kind 5 by `e` (rare) | per target: its row read, the shards of each key read, the rows dropped, the mark; then its own put with a read | the same per target, and 1 R more and one message to the queue; its own put without the read |

- A filter with several tags is read by one of them (the order of choice:
  `p`, `e`, `d`, `h`, `c`, `s`; a tag with one value before a tag with many)
  and the rest is checked on the rows. A filter with `authors` and a
  replaceable or addressable kind is read from `latest`, one partition per
  author, `STORE_POINT_READS` at once.
- Only those six tags are indexed (vrelay-config `served`), and of one event
  at most `LIMITS_MAX_INDEXED_TAGS` (64) of their values, the first in its
  order: the same that are published live and looked up in the index of the
  subscriptions. A tag of another name never leads a read (a filter of it
  alone is a peer's: compat.md 5); a filter with `authors` and such a tag is
  read by `by_author` and checked on the rows. The rows of an event written
  before keep their other tags, read by nothing.
- The text of an event is written into its index rows while their sum stays
  within `STORE_INDEX_BODY_BYTES` (1 MiB: the seven rows of a post of a
  channel of the largest size fit; a wrap has one row); the rows past it are
  bare and a read finds the text by the id. Measured (vrelay-store
  `tests/bench.rs`, `index_bodies`, one node of Cassandra 5.0.9 in docker,
  20 600 wraps of 1.5 KB of text that does not compress): a mailbox read of
  the newest 50 of 600 is 1.7 ms p50 and 2.2 ms p95 with the text, 14.7 and
  23.1 ms bare (52 statements); of 500, 3.1 and 3.8 ms against 115 and 166
  ms (502 statements: the text read row by row); on disk `by_tag` is 1 637
  bytes an event with the text and 97 bare, `event` 1 751 either way: the
  text twice is 3.4 KB a wrap against 1.8 KB. The default keeps it (one
  partition read a mailbox); 0 writes every index row bare. Every reader
  takes both forms. A walk stops at `STORE_MAX_ROWS_SCANNED` rows.
- Kinds signed by a key used once (gift wraps, the events of groups, the
  content of channels: `NOT_BY_AUTHOR`) have no row in `by_author` nor its
  mark: no question names such a key.
- `latest` is written `USING TIMESTAMP`: `created_at` in microseconds plus a
  number made of the first bits of the id turned over, so the newer wins and,
  at one second, the lower id (NIP-01), with no read before the write. The
  tag rows of the event it replaces are deleted by the writer. The rows of
  a version (its tags, its `event`) are written at that same stamp and
  removed at the later of the writer's clock and the stamp, so a removal
  wins whichever writer writes when.
- **Two versions at once.** The jobs of a part are taken side by side
  (section 3), so two versions of one address can be put at the same
  moment, each having read the one before them in `latest`: `latest` keeps
  the newer, but each would remove only the version it read, and the older
  one's tag rows would stay (found: a `#d` question gave every version;
  vrelay-store `tests/contract.rs`, `versions_at_once`, real Cassandra, two
  writers, six versions at once, 30 rounds). So `latest` has `seen`, the
  versions written and not removed (id → stamp), added in the same write as
  `v`, and a put reads `latest` again after its write: named there is
  another, newer version, or the address deleted up to its time, and it
  removes its own rows (`Older`, `Deleted`, not published); it is the one
  kept, and it removes every older version in `seen`. Of two puts, the one
  whose write ends later reads after both: if it is the newer it finds the
  older in `seen`, if it is the older it finds the newer in `v`. An entry
  leaves `seen` only with a put that has removed its rows (the version read
  before goes before the write of the one after it). A writer that dies
  midway leaves its entry; the job comes again, and its first read finds
  it: replaced or deleted meanwhile, it removes its own rows; kept, the
  older ones it may have left. A deletion by `a`
  (or of the current version by `e`) reads `seen` after its tombstone and
  removes every version up to its time. Schema 2 (`ALTER TABLE latest ADD
  seen`, by `migrate`); the cost is the one read more.
- `limit` and `until` walk the buckets of `tag_buckets` from the newest down
  and stop at the limit. `LIMITS_MAX_FILTER_LIMIT` (500) bounds every walk.
- NIP-77 reads `(created_at, id)` of the same walk, up to
  `LIMITS_NEG_MAX_EVENTS`.
- A filter with no tag, no `ids` and no `authors` is for a peer and is served
  live only.
- A shape of filter the tables do not serve: `CLOSED "unsupported: …"`.

The shapes of spec/compat.md, section 5, and their table:

| The client asks | Table |
|---|---|
| `kinds [1059,21059], #p [me], since` (live, catch-up, "earlier") | `by_tag` p |
| `kinds [1059], #p [key]` (key notes), `ids [...]` (welcomes, a push) | `by_tag` p, `event` |
| `kinds [9,20009], #h [...]`; history `kinds [9], #h [g], until, limit` | `by_tag` h |
| channels: `kinds [139x], #h` (+ `#c`, `#s`, `#e`) | `by_tag` h, the rest on the rows |
| `kinds [0], authors [≤500]`, `kinds [10050], authors`, `kinds [3], authors [me]` | `latest` |
| `kinds [30078], authors [me], #d [...]`; `kinds [30078], #d [code]` | `latest`; `by_tag` d |
| `kinds [30390], #d`, `kinds [30391], #d` | `by_tag` d |
| `kinds [30315], authors [...], #d ["veydan"]` | the memory of the relay, and the presence every relay keeps (section 1, "Presence shared") |
| `kinds [21059], #p`, `kinds [20009, 21390], #h` (within 300 s) | the memory of the relay |
| VPush: `kinds [1059], #p [≤500]`, `kinds [9], #h [≤500]` | `by_tag`, a partition per value in parallel |

A filter whose kinds all live in memory is not asked of the store; one that
can give both is answered from both, merged newest first. A question of
several filters is answered filter by filter, each newest first, an event
once (strfry's order, the recorded `queries.order`). The answers of one
connection go out in the order of its questions: the store is asked at
once, the answer waits for the one before it.

## 3. The subjects of NATS

The prefixes are settings (`BUS_QUEUE_PREFIX`, `BUS_ACK_PREFIX`,
`BUS_LIVE_PREFIX`); a free value is made a token as vrelay-bus
`subject.rs` says.

| Subject | What | Kind |
|---|---|---|
| `vrelay.write.<part>`; of many streams `vrelay.write.s<n>.<part>` | an event to store (the taking relay's name in a header, the id as `Nats-Msg-Id`, `Nats-TTL` `BUS_STREAM_MAX_AGE_SECS`, and the gone subject of its id in its stream expected empty) | JetStream stream `VRELAY_WRITE`, or `VRELAY_WRITE_<n>` of `BUS_STREAMS` (part `p` in stream `p mod BUS_STREAMS`), work queue, `BUS_STREAM_REPLICAS` copies, file, `BUS_STREAM_MAX_BYTES` for the whole queue (each stream its share), duplicates within `BUS_DEDUP_WINDOW_SECS` one job; no age of its own, each message has its TTL |
| `vrelay.write.gone.<id>`; of many streams `vrelay.write.gone.<n>.<id>` | an id its author deleted, empty, for the rest of the event's life, in every stream | each stream; no consumer takes it |
| `vrelay.ack.<relay>` | `stored` / `duplicate` / older / refused, by the id of the event; one or more a message, one a line | plain |
| `vrelay.live.<o>.<pubkey>.<id>.<key>.<first>` | a live event, once by each key of its tags (`p<pubkey>`, `h<token>`, `t<name><token>`; `-` when it has none), `<first>` 1 on the first of them and 0 on the rest; `<o>` who published it: `e` a stored event (`vrelay write`, after its put), `x` one that is only live (`vrelay serve`: an ephemeral kind, a presence beat). NATS lets each user publish its own token alone (security.md 4.2) | plain |
| `vrelay.presence.<pubkey>.<kind>.<d>` | the last presence beat of an address a relay took (`PRESENCE_SUBJECT_PREFIX`), with the rest of its life as its `Nats-TTL` | JetStream stream `VRELAY_PRESENCE` (`PRESENCE_STREAM`), memory, one message a subject, oldest dropped past `PRESENCE_STREAM_MAX_BYTES`, direct get; no consumer (section 1, "Presence shared") |

A relay subscribes, for a key of a tag, to `vrelay.live.*.*.*.<key>.*`;
for an author to `vrelay.live.*.<pubkey>.*.*.1`; for an id to
`vrelay.live.*.*.<id>.*.1`; for everything (a peer's filter of no key) to
`vrelay.live.*.*.*.*.1`: both tokens of `<o>`, and the id and the signature
of whatever comes are checked once an id before it is handed on
(security.md 4.2). So an event costs one publish per key of its tags
(a gift wrap, a receipt, a presence beat: one), where it cost two more for
its author and its id, and whoever listens on its author, its id or
everything hears it once (vrelay-bus `tests/subjects.rs` checks, on random
events and filters, that a filter that matches an event hears it as
`Filter::listen` says, and that each key hears its events once and no
other). Every `serve` and `write` of a network must be of one version: the
subjects of the version before were `vrelay.live.e.…` from both publishers, and
before that `vrelay.live.p.<pubkey>`,
`vrelay.live.a.<pubkey>`, `vrelay.live.id.<id>`, … .

Each part has its durable pull consumer `vrelay_write_<part>` with
`max_ack_pending = BUS_WINDOW`: the server gives up to that many jobs of a
part at once, to whichever writers pull it, and one more for each one
acknowledged. A writer handles every job in its hands side by side, as
many puts at once over all its parts as the limit of the store gives
(between `WRITE_CONCURRENCY_FLOOR` and `WRITE_CONCURRENCY`, section 5), and any number of `vrelay write`
may pull one part: a job is in one writer's hands at a time. Each job is
acknowledged on its own (a work queue refuses `AckAll`, error 10098), by a
plain publish to its reply subject, no answer awaited. A writer's answers
and acknowledgements go by one task of it: what came meanwhile goes
together, the answers to one relay in one message, then the
acknowledgements, so the queue never forgets a job whose answer is not
out. A writer that dies gives its jobs back after `BUS_ACK_WAIT_MS`; a job
dropped by a living one comes again at once (`-NAK`). A job held long (the
store down, a deletion waiting for its part, a job waiting for a place of
the concurrency) is told to JetStream as in progress by one timer of the
writer, not by a task of the job. Kept rather than a long ack wait and a
`-NAK` with a delay: a long wait would hold a dead writer's whole window
for that long, and every `-NAK` is a delivery, so an outage of the store
would poison its jobs after `BUS_MAX_DELIVER` of them.

### No order

The jobs of a part are not handled in their order: within a window they
are handled side by side, by one writer or several, and a job given back
comes again after later ones. An earlier version had one job in flight a
part (`max_ack_pending` 1), so that a part kept its order whatever the
number of writers; that was the wall of a load test (two relays, a free
database, no process busy: ≈ 6 000 events a second, and more parts made it
worse). The order was dropped on purpose; what it was for, and why it is
not needed:

- A regular event is immutable and keyed by `(created_at, id)`: the order
  of the writes does not matter. A stored event that comes again is the
  same rows again.
- A replaceable or addressable version: `latest` is written `USING
  TIMESTAMP` of the event's own `created_at` and id, so the newest by the
  event's time wins whatever the order of the writes. Two versions put at
  once could leave the older one's tag rows (each removed only the version
  it read before it): found and closed by `seen` and the read after the
  write (section 2, "Two versions at once"; vrelay-store
  `tests/contract.rs`, `versions_at_once`, which fails without it).
- A deletion and its target in one part: with one job a part in flight the
  target, sent first, was stored before the deletion looked for it. Side by
  side the deletion could look first, find nothing, and the target would
  stay. So a kind 5 waits, without a place of the concurrency, until every
  job of its part queued before it is done (`Bus::settled`: a work queue
  keeps a message until it is acknowledged, so the first message of the
  part's subject at or after the deletion means none is left before it;
  vrelay-writer `tests/writer.rs`, `a_deletion_waits_for_the_event_before_it_in_its_part`).
  It waits at most `BUS_ACK_WAIT_MS` × (`BUS_MAX_DELIVER` + 1), then goes
  on and logs it. A copy of the target queued after the deletion was told
  to the queue is refused (`gone`), and one queued before it but written
  after loses to the deletion's tombstones (`STORE_DELETE_MARGIN_MS`,
  section 1), as before.
- A deletion and its target in different parts: a group message is routed
  by its `h`, the kind 5 that deletes it by its author, so the two were
  handled side by side, the deletion found nothing and the event stayed
  (vrelay-writer `tests/writer.rs`,
  `a_deletion_in_another_part_than_its_target_still_deletes_it`, which
  fails without this). Now a kind 5 that does not find every id it names
  (`Store::deletes`) waits again, without a place, until every job of every
  part queued before it is done (`Bus::settled_everywhere`: of a part of
  its own stream by the place in the stream; of another stream, which has
  a sequence and maybe a leader of its own, by the time the queue took
  them, up to `BUS_CLOCK_SKEW_MS` after it), and looks again. Only then
  does it tell the queue and delete. A deletion that finds its targets at
  once, the usual one (the target was stored long before), waits for no
  other part; one that names an id never stored here, or another's, waits
  for the parts once (a few milliseconds when the queue is drained). The
  same bound, `settle_most`, then it goes on. What stays as before: an
  event the queue took after its own deletion (sent after it) is stored;
  the app deletes what it sent and had its `OK` for.
- Live delivery: a subscriber may get two events of one key a few
  milliseconds out of the order they were sent. The old stack gave no
  order either (strfry wrote with three threads), and the clients order by
  the event's own time. The differential run against the stack it replaces
  gives the same as before.
- The `OK` to the sender is per event, as it was.

### Parts, window, streams: measured

vrelay-writer `tests/bench.rs`, `submit_then_drain` (NATS 2.15.3 and
Cassandra 5.0.9 in docker, 16 cores shared with other work; two runs each,
within 12 % of each other): 40 000
gift wraps submitted, then drained by one writer, `WRITE_CONCURRENCY` 256;
events a second, and µs of NATS's CPU an event while draining.

| parts × window | no-op store | Cassandra |
|---|---|---|
| 1 × 1 | 5 100/s, 123 µs | 1 100/s, 212 µs |
| 4 × 1 | 14 200/s, 86 µs | 3 500/s, 207 µs |
| 16 × 1 | 29 700/s, 81 µs | 9 000/s, 165 µs |
| 64 × 1 (the code before: 28 600/s, 89 µs) | 25 600/s, 109 µs | 14 500/s, 142 µs |
| 1 × 64 | 62 500/s, 22 µs | 20 100/s, 51 µs |
| 1 × 256 | 84 900/s, 21 µs | 30 300/s, 38 µs |
| 4 × 64 | 53 600/s, 43 µs | 29 600/s, 51 µs |
| 4 × 128 | | 33 200/s, 44 µs |
| 4 × 256 | 50 700/s, 44 µs | 30 300/s, 48 µs |
| 16 × 64 | 40 100/s, 56 µs | 27 700/s, 62 µs |
| 64 × 64 | 24 800/s, 91 µs | 18 000/s, 110 µs |
| 64 × 256 | 34 000/s, 66 µs | 21 000/s, 89 µs |

- A pull consumer costs NATS by the event, not only standing: the same
  events over more parts are smaller batches and more pull requests. Four
  parts are as fast into Cassandra as one with a larger window, and leave
  room for four streams:
  `BUS_PARTITIONS` 4.
- The window: 64 to 256 drain alike into Cassandra (the store is the limit
  then): `BUS_WINDOW` 128.
- `WRITE_CONCURRENCY` 64 drained 24 600/s (4 × 64 and 4 × 128), 256 drained
  31 000 to 33 000/s: 256.
- Streams, 4 parts × 64: one stream 53 600/s and 43 µs (no-op store), two
  92 700/s and 32 µs, four 99 700/s and 29 µs; into Cassandra 31 000, 34 500
  and 35 000/s. A stream is one loop of the server: more streams help even
  on one server. `BUS_STREAMS` stays 1 until measured on a cluster of three
  (each stream is a Raft group of its own there).
- Two writers on the same four parts (concurrency 128 each): 47 000/s
  (no-op), 30 000/s (Cassandra): they share the parts, none is idle.

The whole relay on the same machine (two `serve` fronts of one store, one
`write`, a load generator with the app's traffic sped up:
`dm_per_hour` 1200, groups, receipts, presence; every client starting at
once, then 90 s held; a keyspace of its own a run). Before: the commit
before this change (64 parts, one in flight each, `WRITE_CONCURRENCY` 64);
after: the defaults above.

| clients | before | after |
|---|---|---|
| 3 000 (6 100 events stored a second) | held; OK p95 80–300 ms (a 5 s interval of 1 s once) | held; OK p95 17–60 ms (450 ms in the first interval) |
| 4 000 | broke in 30 s: OK p95 3.7 s, the queue behind | (5 000 and 6 000 held) |
| 5 000 (9 200 a second) | broke in 25 s, both runs | held, both runs; OK p95 35–100 ms, 1.4 s at worst |
| 6 000 (10 700 a second) | | held; OK p95 rising to 3 s at its end |
| 7 000 | | broke in 40 s: 12 of the 16 cores busy, the rest other work's |

CPU seconds per 1 000 events stored, at 3 000 clients (two runs each, within
4 % of each other): `serve` 0.23 + 0.23 both; `write` 0.14 both; NATS 0.27
before, 0.21 after (−21 %); Cassandra 0.47 both. At 5 000 clients (after):
`serve` 0.19 + 0.19, `write` 0.09, NATS 0.13, Cassandra 0.31. On that
machine the next wall after the queue is its CPU: with clients added 500
at a time (30 s each) both versions broke near the same size, the code
before at 8 000 clients in both runs, the code after at 7 500 and 7 000
(a load average of 16 to 22 at the end, other work with it; the after one
step earlier both times, within what that machine can tell): the queue is
no more the first to give here.


### Several streams

`BUS_STREAMS` splits the parts over that many streams, part `p` in stream
`p mod BUS_STREAMS`, each with its own leader in a cluster. One stream is
`BUS_STREAM` on `vrelay.write.*` and `vrelay.write.gone.*`, as before;
many are `BUS_STREAM_<n>` on `vrelay.write.s<n>.*` and
`vrelay.write.gone.<n>.*`, so the subjects of the two layouts never
overlap and streams of new settings can be made beside the old ones.

- A deleted id is told to every stream, and a submit checks the gone
  subject of its own stream: the routing key of a kind 5 and of its target
  can differ (a wrap's first `p`, a group's `h`, the author), and a copy of
  the target may come back to any part. A kind 5 is rare; the cost is one
  empty message a stream a deleted id.
- `migrate` with a changed `BUS_STREAMS` or `BUS_PARTITIONS`: the subject
  of a part depends on both. First it looks for jobs queued on a subject
  the new settings give no consumer in that stream; while there are any it
  refuses, with their count (stop every `serve`, let the writers of the
  settings before drain the queue, migrate again). A part that stays in its
  stream keeps its jobs (more parts on one stream, say). A stream the
  settings make anew while others are there is marked `vrelay_gone:
  copying` in its metadata, gets a copy of every deleted id of the streams
  before (with what is left of its term), then is marked `complete`; a
  `migrate` stopped midway copies again. Only then is a stream of the
  settings before removed, and only when it holds no job. The consumers of
  parts a stream holds no more are removed.
- `serve` and `write` of a network must have the same `BUS_STREAMS` and
  `BUS_PARTITIONS`: a `serve` of the settings before submits to subjects
  no stream has once its stream is removed (its events are refused
  `error:`, the app sends them again).

A relay subscribes to the subjects its open subscriptions need and counts the
subscriptions behind each: the first asks NATS, the last lets go. One event
comes to a relay once whatever number of its clients wait for it; the relay
hands it to each of them. So a channel of a million readers is one event to
each relay, and the relays do the rest.

The live subscriptions of a relay are on a connection of its own (vrelay-bus
`live.rs`, the plain protocol of NATS: `SUB`, `UNSUB`, `MSG`, `PING`), read
by one task: a key costs its subject and a number, 0.2 KB, where a
subscription of the client of NATS cost 5.2 KB (its own channel; vrelay-bus
`tests/bench.rs`, 100 000 keys: 514 MB → 32 MB). `listen` returns when the
server has the subscriptions; after `unlisten` nothing of the key is handed
on. The connection is made again with every subscription when lost (a
ping every `BUS_PING_SECS`, one unanswered by the next is a loss), and that
is a gap. A server that asks TLS is heard through the client of NATS, a
subscription a key, as before.

In `serve`, `Index::add` answers an `Interest` (the keys whose count went
from 0 to 1, or 1 to 0); one task owns `Listened`, settles every interest
against the index (two connections changing one key at once can answer in
either order) and tells the bus `listen`/`unlisten`, and `listen_all` while
a peer's subscription of no key is open.

### After a gap

A relay that lost its live connection to NATS, or dropped live events
because it was slower than the bus, has a gap (`Gaps`, with the time it
began: the last the lost connection was heard from, or the drop). Only
that connection's loss is a gap: the queue, the writers' answers and the
live events a relay publishes itself go by the client of NATS, whose loss
costs submits tried again and answers lost (section 1, step 5), not live
events (when the server asks TLS the live side is that client, and its
loss is a gap). Every open subscription then catches up (vrelay
`catchup.rs`), so that a client sees nothing of the gap but late events:

- it is asked of the store for what came since the gap began, less
  `SUBS_GAP_MARGIN_SECS` and the age of the oldest event of this relay
  still waiting for its writer (an event in a backlog is published late):
  `Store::query_arrived`, by the write time of the rows, which for a
  regular event is the time the queue took it. So a gift wrap dated two
  days back that came during the gap is found, and none of the old ones;
  by `created_at` the read goes back as far as the kind is dated back
  (`SUBS_GAP_BACKDATED_KINDS`, `SUBS_GAP_BACKDATED_SECS`), never before the
  filter's `since`; the filter's `limit` (for the stored answer, NIP-01)
  does not apply. On Cassandra the walk reads the index rows without their
  text, with `WRITETIME`, and the bodies of the few kept by id; a version of
  an address is written at its own stamp, so for it this is `created_at`;
- what this relay heard live is not sent (the ids of the last
  `SUBS_GAP_HEARD_MAX` live events; a subscription had each of them), nor
  an event twice; the rest go as EVENT frames of the subscription by the
  waiting way of the answers, read a page at a time in the room of the
  stored answers (section 5), at most `SUBS_GAP_MAX_EVENTS` a subscription
  over its filters; a client that reads slower than `SUBS_CATCHUP_SEND_MS`
  a frame and `NET_DRAIN_PER_MIB_SECS` a MiB is closed `1008 too slow`
  rather than waited for;
- `SUBS_GAP_QUERIES` questions at once, `SUBS_GAP_QUERIES_PER_SEC` a
  second, through the turns of the stored answers (section 5), one
  subscription of a connection after the other; a subscription asked anew
  or closed meanwhile is skipped, and one whose stored answer was asked
  after the gap began has it all;
- a subscription opened within the margin before the gap may get an event
  of its stored answer once more (the client keeps events by id).

With more than one region, a cut of the link between them is a gap of the
other region (no beat of it heard): caught up the same way, but from that
region's datacenter, and the stored answers of a while after are merged
with it (spec/cluster.md 2.6).

Measured (vrelay `tests/failures.rs`, the code before against this one): a
client of 21 subscriptions, 30 stored events each, and a queue of 16
frames, 63 events missed during a gap. Before: closed as slow, none of the
63 had come. After: open, the 63 each once, nothing it had.

## 4. The crates and what one gives another

Each crate is one area of ownership. What crosses a border:

```rust
// vrelay-proto: the words of the protocol. No I/O.
pub struct Event { /* id, pubkey, created_at, kind, tags, content, sig, json */ }
pub struct Filter { /* ids, authors, kinds, tags, since, until, limit */ }
pub enum ClientMsg { Event(Event), Req{..}, Close(..), Auth(Event), Count{..}, NegOpen{..}, NegMsg{..}, NegClose(..) }
pub enum RelayMsg  { Event{..}, Eose(..), Ok{..}, Closed{..}, Notice(..), Auth(..), Count{..}, NegMsg{..}, NegErr{..} }
pub enum Class { Regular, Replaceable, Addressable, Ephemeral }

// vrelay-store: what the relay and the writer ask of the store.
#[async_trait] pub trait Store: Send + Sync {
    async fn put(&self, e: &Event, keep: Keep) -> Result<Put, StoreError>;      // Put::{Stored, Duplicate, Older}
    async fn delete(&self, by: &Event) -> Result<u32, StoreError>;               // NIP-09
    async fn query(&self, f: &Filter, cap: usize) -> Result<Vec<Event>, StoreError>; // newest first
    async fn items(&self, f: &Filter, cap: usize) -> Result<Vec<(u64, EventId)>, StoreError>; // NIP-77
    async fn scan(&self, cursor: Option<Vec<u8>>, page: usize) -> Result<Scan, StoreError>; // export
    async fn ready(&self) -> Result<(), StoreError>;
}

// vrelay-bus: the queue and the live subjects.
#[async_trait] pub trait Bus: Send + Sync {
    async fn submit(&self, e: &Event, from: RelayName) -> Result<(), BusError>;  // to the queue
    fn acks(&self, me: RelayName) -> BoxStream<Ack>;                              // stored / duplicate / refused
    async fn publish_live(&self, e: &Event) -> Result<(), BusError>;             // ephemeral, presence, and the writer after a put
    async fn interest(&self, keys: &[LiveKey], on: bool) -> Result<(), BusError>;
    fn live(&self) -> BoxStream<Arc<Event>>;
    fn jobs(&self, part: Part) -> BoxStream<Job>;                                 // the writer's side; Job::ack(), Job::answer(..)
}

// vrelay-policy: pure decisions, the words of the answers. No I/O.
pub fn read(session: &Session, q: &Question, lists: &Lists) -> Verdict;         // Pass(filters) | Hold | Refuse(text) | Answer(frames)
pub fn write(session: &Session, e: &Event, lists: &Lists) -> Verdict;
pub fn auth(session: &mut Session, e: &Event, hosts: &[String], now: u64) -> Verdict;

// vrelay-subs: who of this relay's connections waits for an event.
pub struct Index; // add(conn, sub_id, filters) -> Vec<LiveKey>, remove(..) -> Vec<LiveKey>, matches(&Event) -> impl Iterator<(Conn, SubId)>
```

The traits as built differ in detail (each crate's `lib.rs` is the truth):
`Store::query`/`items` take `now`; `Put` has `Deleted`; the store has
`put_queued` (the writer's put, with the delivery and the time of the
queue) and `deletes` (the regular events a kind 5 removes); the bus is
`submit` (it answers `Queued`, `Duplicate` or `Deleted`), `gone`, `acks`,
`publish_live`, `listen`/`unlisten`/`listen_all`, `live`, `gaps`, `jobs`,
`settled`, `settled_everywhere`, `remember`/`recall` (the presence every
relay keeps), `ready`; the store has a limit of calls at once (`Limiter`); the policy is one call, `judge`, that reads a frame and returns an
`Action`; vrelay-neg holds one open sync (`Sync`).

`vrelay-net` owns the sockets and a task per connection and knows nothing
of Nostr beyond the frames: the crate `vrelay` plugs into its `Handler`
and `Http`, and calls the policy, the store, the bus and the index; only
it knows Cassandra and NATS are there. `vrelay-writer` is the loop of
section 1, step 4. `vrelay-config` gives all of them their numbers.
`vrelay` joins them: `serve`, `write`, `migrate`, `config`, `probe`, `mode`,
`access` (the members and invites of a team or a channel, on their files),
`import` and `export` (the events of strfry in and out, through the
writer's put: README, "Moving from strfry and back").
`migrate` makes the tables and the
stream; `write` runs it at its start (`ADMIN_WRITE_MIGRATES`, on), `serve`
does not (`ADMIN_SERVE_MIGRATES`, off: many relays starting at once would
race on the schema of Cassandra) and waits until the store and the bus
answer.

## 5. When a part fails

What a client sees, and for how long. The client is the app (nostr-sdk
0.45): it waits 10 s for an `OK`, sends again what was not refused for
good (`blocked:`, `invalid:`, `restricted:`, `pow:`, `mute:`) at 5, 15, 30,
60, 120 s for an hour, reconnects 10 ± 3 s after a close of any code and
asks every subscription again, and forgets a subscription closed `error:`
(or `unsupported:`, `invalid:`, …) until it reconnects; only
`rate-limited:` and `auth-required:` are asked again, and only at a
reconnect. So a relay that cannot serve a subscription closes the
connection, never the subscription.

The rules beside the failures:

- **The turns of the store.** A stored answer (REQ, COUNT, NEG-OPEN, a
  catch-up) reads the store in its turn: as many at once for the relay as
  the limit of the store gives (below; between `SUBS_READ_CONCURRENCY_FLOOR`
  and `SUBS_READ_CONCURRENCY`), `SUBS_READS_PER_CONN` of them for one
  connection and `SUBS_READS_PER_ADDR` for one address (the heavy ones
  `SUBS_HEAVY_READS_PER_ADDR`), the queues in the order asked (vrelay
  `reads.rs`); every read of one question counts against one budget of the
  store (`STORE_MAX_STATEMENTS`, `STORE_MAX_ROWS_SCANNED`,
  `STORE_MAX_READ_BYTES`, vrelay-store `budget.rs`), and its events are read
  a page at a time, each page's bytes reserved first in the room of the
  answers, of its connection, address and net (`SUBS_ANSWER_*`, vrelay
  `answer.rs`, `shares.rs`). A sync with no turn in time is answered
  `NEG-ERR` (the app asks by a REQ). A read the store did not answer is
  asked again (`SUBS_READ_TRIES`, from `SUBS_READ_RETRY_FIRST_MS`); one that
  waited `SUBS_READ_WAIT_MS` for its turn, or failed every try, closes its
  connection `1013 try again later`. The longest reasonable wait for an EOSE
  is that: 20 s, two reconnects of the app; strfry, before, queued the
  questions to its threads and never failed them (its store was the local
  disk), and nginx took a reconnect storm at 10 a second an address.
- **An `OK` waits for no stored answer.** The answers of a connection's
  questions (stored events, `EOSE`, `CLOSED`, `COUNT`) keep the order of the
  questions; an `OK` (of an EVENT, of an AUTH) goes out at once, as the
  `OK` of a stored event always did (its writer's word comes when it
  comes). A connection is not read while a frame is handled, and a new
  client sends its REQs, its AUTH and its beats at once: when the beat's
  `OK` waited for the turns of its REQs, every frame after it did too, and
  in a load test a ramp put the publish-OK p95 at seconds while
  a steady state of the same count was fine. Its own live copy still comes
  after its `OK`.
- **Held behind a slow answer, never closed for it.** The live events of a
  subscription whose stored answer waits for its turn are held, up to
  `NET_CLIENT_QUEUE_FRAMES` and `NET_CLIENT_QUEUE_BYTES`, and sent after its
  `EOSE` as a part of the
  answer. Past that the rest are not held (`live_overflow`), and after the
  answer the store and the memories are asked again for what came since
  the question was asked, as a catch-up after a gap asks it (section 3),
  each event once, `SUBS_ANSWER_MAX_EVENTS` at most over every round
  (`live_reasked`, `live_resent`). Before, the connection
  was closed `1008` as too slow, though it had been sent nothing to read:
  in load tests the warm-ups closed a few dozen clients so; a cold ramp of
  400 clients a second, 49–80 of them.
- **The limit of the store.** The writer's puts and the relay's stored
  reads in flight follow what the store does (vrelay-store `limit.rs`, one
  mechanism for both): an additive-increase, multiplicative-decrease limit,
  as TCP's window. A call the store did not answer (not reached, its
  request timeout, a broken connection) or answered later than
  `STORE_LIMIT_LATENCY_MS` (500) cuts the limit to `STORE_LIMIT_KEEP_PERCENT`
  (50) of it, at most once a round: only a call begun after the last cut
  cuts again, so the hundreds of calls one stall times out together cut
  once, and the next cut waits for calls made at the lower limit. A round of
  calls answered in time adds `STORE_LIMIT_STEP` (1). The floor is
  `WRITE_CONCURRENCY_FLOOR` / `SUBS_READ_CONCURRENCY_FLOOR` (16), the
  ceiling and the start `WRITE_CONCURRENCY` / `SUBS_READ_CONCURRENCY`. A
  write that failed gives its place back while it waits to try again, and
  waits for a place again, so a cut holds back the tries as well as new
  jobs; a job waiting for a place is in the writer's hands and keeps its
  heartbeat (section 3). Before, in a load test, a Cassandra that slowed (a
  long pause of its collector, a stalled disk) was given the same 256 puts
  until every request passed `STORE_REQUEST_TIMEOUT_MS`, the driver marked
  its connections broken, and a stall became minutes of retries. Measured
  (vrelay-writer `tests/writer.rs`,
  `the_writer_gives_a_stalled_store_room_and_climbs_back`: a store that
  answers in 10 ms, stalls 1.6 s with every call failing at a timeout of
  150 ms, recovers; 64 places, floor 4): fixed, 64 calls at once all
  through the stall and 576 timeouts; adaptive, 4 at once in its second
  half and 148 timeouts, back at 64 by itself and as fast as before (5 571
  stored a second after, 5 624 before); nothing lost, nothing twice. The
  reads (vrelay `tests/failures.rs`,
  `the_reads_follow_a_store_that_takes_fewer_than_the_turns`: 800 stored
  answers at once on a store that times out past 64 at once, turns 256):
  every one answered and none closed, where a fixed 256 closed connections
  `1013` (reads that failed every try). The limit and why it is there are
  in the writer's counters (`limit`, `limit_reason`, `limit_cuts`,
  `limit_lowest`, `in_flight`) and the relay's line (`read_limit`, …). A
  question slow by its own size (a NEG-OPEN of a million items) counts as
  a slow answer too; the limit climbs back after it.
- **The turns of new connections.** `NET_UPGRADES_PER_SEC` new WebSockets of
  clients a second for the relay, `NET_UPGRADE_BURST` at once above it; a
  new one waits for its turn within the handshake time, else HTTP 503 (the
  app comes back in 10 s). Peers are not counted.
- **An event the queue took is never answered `error:`** (section 1, step
  5): its `OK` comes with its writer's word, however late; when the
  connection of the answers comes back after a loss, the events that wait
  are looked for in the store and answered then (`ok_checked`); one whose
  own live copy came back is answered at `BUS_STORED_TIMEOUT_MS`
  (`ok_seen`). The old stack answered after its own write to its disk,
  late under load and never false. A client that gave up meanwhile sends
  again and waits for the same word ("Who decides", above).
- **A warning that repeats** (one an event, one a connection) is written
  once with its details and then once a `LOG_QUIET_SECS` with how many more
  came (`vrelay_config::rare!`).

The failures, measured on one machine (one Cassandra node, three NATS
servers in a cluster with the stream in three copies, one `serve` on one
of them and one `write` on all three, a load generator with 1 500 clients
sending a message every 3 s, the failures of an earlier load test 40 s
apart; "before" is the code before these rules; the numbers are counts in
the 5 s ticks of the generator):

| What fails | Before | Now |
|---|---|---|
| The NATS server the relay is on (restarted, 1 s) | 1 239 connections closed as slow (`closed_slow`), the clients back in 20 s; every open subscription asked again at once (12 206); 3 977 `OK` lost with the connections; DMs of meanwhile late by up to 4 min | no connection closed, no error; the subscriptions catch up in 9 s, 77 000 events missed live sent once each, nothing twice; DMs of the gap late by 7–11 s (p95 of those ticks). The gap was 5 s for a restart of 1 s: the live connection waited `BUS_CONNECT_TIMEOUT_MS` before it dialled again (and every new subscription put that off); it now dials at once, then after `BUS_RECONNECT_FIRST_MS` doubled (not measured on the whole set-up) |
| The leader of the stream (killed, 16 s) | 10 757 `OK false "error: not stored, try again"` in 10 s | no error; `OK`s late by up to 6.4 s (p95 of a tick) while the new leader is elected; a real cluster of three: 2 150 errors of 32 000 before, none of 28 759 now (vrelay `tests/failures.rs`, `a_leader_change_of_a_cluster_of_three_answers_no_error`) |
| The writer (stopped 30 s) | every stored event `OK false "error: not stored in time"` at 5 s, 33 000 of them, all stored after | no error; each `OK` comes when the writer is back and its event is stored (p95 29 s); the backlog drains in about 15 s at up to four times the incoming rate (one Cassandra node here; three at RF 3 in a load test had a fifth of headroom), new events behind it; nothing is delivered live while no writer stores |
| A relay (`serve` stopped 10 s) | 621 subscriptions `CLOSED "error: …"` in the storm of the reconnect, dead for the rest of the run (≈ 900 DMs a tick not delivered, to the end) | no `CLOSED`; 8 852 reads waited for their turn; all 1 500 clients back and served 10 s after the start, nothing missing after |
| A Cassandra node of three | (a load test: no error, retries of the writer, p95 blips of 2–3 s) | the same, and a node that stalls (a pause of its collector) is outrun by a second request after `STORE_SPECULATIVE_MS` (section "Three copies" below); a store that stalls as a whole is given fewer requests until it answers ("The limit of the store") |
| Warnings in the log | 17 537 lines in the run (one an event refused) | 14 lines |

What a client sees, in short:

- **A Cassandra node** (one of three, `local_quorum`): nothing but late
  answers; a write the node did not confirm is retried by the writer, a read
  by the turns of the store, a request to a node that stalls is sent to the
  next after `STORE_SPECULATIVE_MS`. Two of three down: writes wait in the
  queue (late `OK`s, as a writer stopped), reads close their connection
  `1013` after their tries.
- **The stream leader**: `OK`s late by the election (seconds); `error:` only
  if no leader within `BUS_STORED_TIMEOUT_MS` (8 s).
- **The NATS server a relay is on**: nothing closed; live events of the gap
  late by the reconnect and the catch-up (seconds; `SUBS_GAP_QUERIES_PER_SEC`
  spreads 10 000 subscriptions over 10 s); `OK`s of the gap late; presence
  and typing of the gap lost (kept in memory only, as before).
- **The writer** (every one of them): `OK`s and live delivery late by the
  outage and the drain; no error, nothing lost (the queue holds
  `BUS_STREAM_MAX_BYTES`, its streams together; past it new events are
  refused `error:` at once).
- **A relay**: its clients reconnect (10 ± 3 s) to it or another; a storm
  is admitted at the pace of the store; nothing closed as a subscription.

### Three copies

With RF 3 and `local_quorum` a write waits for two of three replicas, so one
slow replica costs nothing; the stalls of 1–2 s of a load test (no error)
are the coordinator itself stalling (a token-aware request goes to a
replica, which coordinates). The settings for a cluster: token-aware and
datacenter-aware with no failover to another datacenter (as before),
every statement idempotent (as before), the driver's default retries
(another node on an overloaded or broken one), and speculative execution
after `STORE_SPECULATIVE_MS` (200) to `STORE_SPECULATIVE_MAX` (1) more
nodes. A `STORE_LOCAL_DC` no node reports stops the start, with the
datacenters the cluster does report (the default is `dc1`, the compose
stack's; Cassandra's own is `datacenter1`). Measured (vrelay-store
`tests/stall.rs`, three nodes in docker, RF 3, one node
paused 2 s twice while 64 writers put gift wraps one after another):
without speculative execution every writer stood still on the paused node
within a second, no put finished for a whole second, and 128 puts failed
at the request timeout (2 s; the writer tries them again); with it (200 ms)
the slowest put took 410 ms, none failed, and the puts of those seconds
fell to a twentieth (each waited 200 ms for its second request). The
latency-aware choice of the driver, which would stop asking the slow node
first, is not used (it needs the driver's metrics); not measured under
load.

## 6. What is not decided here

The client library of Cassandra is chosen: the scylla driver (`scylla`,
THIRD-PARTY-LICENSES.md). Still to be measured on a cluster:

- The connections to each node (`STORE_POOL_PER_NODE`, 2).
- The copies of a stream and `BUS_STREAMS` on a cluster of three (section 3,
  "Parts, window, streams: measured", is one server).
- VPush as a reader of the queue instead of a peer on a WebSocket: later;
  until then a peer's question is served as section 2 says.
- Several networks of one server each that sync with one another (strfry's
  router and negentropy between relays): not in the first version.
