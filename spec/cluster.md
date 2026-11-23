# VRelay across regions

How the stack of spec/design.md runs on more than one server and in more
than one region. Decided here; the files are in `deploy/cluster/`, the
hardening in spec/security.md.

The start: two servers of 8 GB, `eu-1` and `us-1`. Each runs the whole stack:
`vrelay serve`, `vrelay write`, NATS, Cassandra. Later a region gets more
servers ("nodes": capacity of that region), and more regions come.

What it must do:

1. An event written in one region is stored in both.
2. It reaches a live subscriber in the other region at once.
3. A region that was down catches up by itself.
4. A write never waits for the ocean.

The short answer:

- **Cassandra**: one cluster, one datacenter a region, `NetworkTopologyStrategy`
  with a replication factor per datacenter. Every statement of vrelay is
  `LOCAL_QUORUM`. Cassandra copies every write to the other region by itself,
  without the client waiting; hints and repair bring back a region that missed
  writes.
- **NATS**: one cluster a region, each its own JetStream domain, the regions
  joined by a leaf node link. The queue, the presence stream and the outbox of
  deletions live in their region. Live events (plain subjects) cross the link
  where a subscriber asks for them. Nothing of JetStream needs the other region
  to answer.
- **vrelay**: the region in the names of its JetStream subjects (settings
  only), and seven changes of code (section 3) for what crosses regions:
  deletions, presence, the catch-up after a cut of the link, the reads of the
  other datacenter, the keyspace.

Every claim taken from a documentation page carries its link. "Inference" marks
what we concluded and did not find written; section 4 turns each such point
into a test on two servers.

## 0. Names and addresses

| | `eu` | `us` |
|---|---|---|
| Cassandra datacenter (`dc=` of cassandra-rackdc.properties, `VRELAY_STORE_LOCAL_DC`) | `eu` | `us` |
| Cassandra rack | `r1` | `r1` |
| NATS cluster name, JetStream domain | `eu` | `us` |
| WireGuard subnet of the region | `10.77.1.0/24` | `10.77.2.0/24` |
| first server | `eu-1`, `10.77.1.1` | `us-1`, `10.77.2.1` |
| next servers | `eu-2` `10.77.1.2`, `eu-3` `10.77.1.3` | `us-2`, `us-3` likewise |

The names of datacenters are case-sensitive
([cassandra-rackdc.properties](https://cassandra.apache.org/doc/5.0/cassandra/managing/configuration/cass_rackdc_file.html):
"The value is case-sensitive"). Every internal port listens on the WireGuard
address of its server only (spec/security.md). One rack a region: a rack is a
failure domain, and with racks fewer than the replication factor NTS places
replicas unevenly; when a region's nodes sit in real separate failure domains
(different hosts of a provider, different zones), each gets a rack of its own
and there are at least as many racks as copies.

## 1. Cassandra

### 1.1 One cluster, a datacenter a region

All servers form one Cassandra cluster `veydan`. Each region is a datacenter,
named by `GossipingPropertyFileSnitch` from `cassandra-rackdc.properties`. That
snitch is "your go-to snitch for production use"; the default is
`SimpleSnitch`, which knows no datacenters
([snitch](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/snitch.html)).
The official image writes `dc=` and `rack=` from `CASSANDRA_DC` and
`CASSANDRA_RACK`, and only with that snitch
([docker hub](https://hub.docker.com/_/cassandra),
[docker-entrypoint.sh](https://github.com/docker-library/cassandra/blob/master/docker-entrypoint.sh)).

The keyspace of vrelay:

```sql
-- the start, one node a region (made with 'eu' alone on server 1, 'us' added
-- by ALTER when server 2 has joined: 1.8)
CREATE KEYSPACE vrelay WITH replication =
  {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1} AND durable_writes = true;
-- later, three nodes a region
ALTER KEYSPACE vrelay WITH replication =
  {'class': 'NetworkTopologyStrategy', 'eu': 3, 'us': 3};
```

A replication factor per datacenter is the syntax of NTS
([ddl](https://cassandra.apache.org/doc/5.0/cassandra/developing/cql/ddl.html):
"`'DC1' : 1, 'DC2' : 3`"). So each region holds every row; with one node a
region, each node holds all data.

Seeds: one a datacenter now (`10.77.1.1,10.77.2.1`), two a datacenter from
three nodes on ("pick two (or more) nodes per data center as seed nodes",
[FAQ](https://cassandra.apache.org/doc/5.0/cassandra/overview/faq/index.html)).
The same list on every node. `listen_address`, `broadcast_address`,
`rpc_address`, `broadcast_rpc_address` are the WireGuard address of the node,
never `0.0.0.0` (the FAQ warns against it for `listen_address`); the image sets
them from `CASSANDRA_LISTEN_ADDRESS`, `CASSANDRA_BROADCAST_ADDRESS`,
`CASSANDRA_RPC_ADDRESS`, `CASSANDRA_BROADCAST_RPC_ADDRESS`, and the seeds from
`CASSANDRA_SEEDS` (the entrypoint above). Its default `rpc_address` is
`0.0.0.0` and its `listen_address` the first address of the container: both are
set explicitly in `deploy/cluster/`.

### 1.2 Consistency of every statement

LOCAL_QUORUM is "a majority of the replicas in the local datacenter (whichever
datacenter the coordinator is in)"; EACH_QUORUM "a majority of the replicas in
each datacenter"; LOCAL_ONE "only a single replica must respond"
([dynamo](https://cassandra.apache.org/doc/5.0/cassandra/architecture/dynamo.html)).
A write is still "always sent to all replicas, regardless of consistency level"
(same page): the other region gets it, and the client does not wait for it.
That is requirement 4 for the store.

| Statement | Consistency | Why |
|---|---|---|
| every write of a put (`event`, `by_tag`, `addr_tag`, `by_author`, the marks, `latest`), every delete and tombstone of NIP-09 | `LOCAL_QUORUM` | waits for this region only; with RF 3 it is the half of read-your-writes the writer relies on |
| the read of `latest` before and after a put ("Two versions at once", design.md 2), the read of `event` on a delivery again, `Store::deletes` | `LOCAL_QUORUM` | must see what this region confirmed (R + W > RF: 2 + 2 > 3) |
| the stored answers of a REQ, COUNT, NEG-OPEN, and the catch-up after a gap of this relay | `LOCAL_QUORUM` | a client that wrote and then reads sees its write; with RF 1 a region it is the same as `LOCAL_ONE` |
| the catch-up after a cut of the link to another region (section 2.6) | `LOCAL_QUORUM` coordinated **in that region's datacenter** | the events taken there during the cut may not be in this datacenter yet |
| never | `ONE`, `TWO`, `THREE`, `QUORUM`, `ALL`, `EACH_QUORUM`, `ANY` | each either waits for the ocean or may be answered by a replica of the other region |

With one node a region, `LOCAL_QUORUM` is that node. When it is down the
region's writers retry and the queue holds the events (`BUS_STREAM_MAX_AGE_SECS`,
`BUS_STREAM_MAX_BYTES`); the reads close their connections `1013` after their
tries (design.md 5). There is no failover of a request to the other datacenter:
the driver is datacenter-aware with `permit_dc_failover(false)` today
(vrelay-store `cassandra/mod.rs`, `CassandraStore::session`), and that stays.
Clients of that region go to the other one (the app knows it). With three nodes
a region, one node down changes nothing (design.md 5, "Three copies").

`LOCAL_ONE` for the stored answers would save a replica's work at RF 3 and
lose read-your-writes; not taken until a load test shows the reads are the limit.

### 1.3 Hints, repair, and a region that was down

**Hints.** A coordinator keeps a hint for a replica that does not answer,
`max_hint_window` long (default `3h`, "the maximum amount of time a dead host
will have hints generated"); past it the replica stays "permanently out of sync
until either read-repair or full/incremental anti-entropy repair"
([cassandra.yaml](https://cassandra.apache.org/doc/5.0/cassandra/managing/configuration/cass_yaml_file.html),
[hints](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/hints.html)).
Hints go to replicas of other datacenters too unless that datacenter is in
`hinted_handoff_disabled_datacenters` (cassandra.yaml; inference from the
blacklist, no page says it outright). Cross-datacenter handoff "tends to be
slower", so raise `max_hints_delivery_threads` for multi-DC (hints page;
default 2, throttle `hinted_handoff_throttle` 1024 KiB/s per thread,
cassandra.yaml).

Ours (`deploy/cluster/cassandra/overrides.yaml`):

| Setting | Value | Why |
|---|---|---|
| `max_hint_window` | `24h` | a cut of the ocean link, or a region down, of up to a day heals by hints alone, without a repair |
| `max_hints_size_per_host` | `16GiB` (by the disk) | a day of the other region's writes, bounded; past it a repair heals |
| `max_hints_delivery_threads` | `4` | the hints page's advice for multi-DC |
| `hinted_handoff_throttle` | `4096KiB` | 4 threads × 4 MiB/s: a day of today's traffic drains in minutes (to be measured, test T7) |
| `internode_compression` | `dc` (the default) | "traffic between different datacenters is compressed" |

**Repair, routine.** "Incremental repairs are the default repair type"; the page
suggests "an incremental repair every 1-3 days, and a full repair every 1-3
weeks", or full repairs only every 5 days; and with the default `gc_grace_seconds`
of 10 days, "repairing every node in your cluster at least once every 7 days"
prevents deleted data from coming back
([repair](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/repair.html)).
Incremental repair "won't try to repair" data it marked repaired, so full
repairs are needed anyway (same page).

Ours: a **full repair of the primary ranges, every node, once a week**, the
nodes one after another, by a systemd timer of the host:

```sh
nodetool repair --full -pr vrelay        # every node; eu-1 on Monday, us-1 on Thursday, ...
nodetool repair --full -pr system_auth   # same timer
```

`-pr` repairs "only the first range returned by the partitioner"
([nodetool repair](https://cassandra.apache.org/doc/5.0/cassandra/managing/tools/nodetool/repair.html)),
so every node must run it; together they cover the ring. Full only, no
incremental: one kind of repair, no repaired/unrepaired split to reason about,
and the TWCS tables, whose old windows are never rewritten, cost a full repair
little (inference; T8 measures the time of one). Cassandra 5.0.8 and later has
an automatic repair scheduler, turned on by a JVM property that "is
non-reversible"
([auto repair](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/auto_repair.html)):
not now; a timer we can stop. To be weighed again after T8.

**Repair, after an outage.**

| Outage of a region's node (or of the link) | What to do |
|---|---|
| shorter than `max_hint_window` (24 h) | nothing: hints replay when gossip sees the node again. Check `nodetool listpendinghints` on the nodes of the other region until empty (T7). |
| longer than 24 h, shorter than `gc_grace_seconds` (10 days) | before its `vrelay serve` takes clients: `nodetool repair --full vrelay` on each node of the returning region (no `-pr`: all its ranges, against the other region). "You MUST run repair" is the rule for a node down past the hint window ([topology changes](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/topo_changes.html)). |
| longer than 10 days | the node must not rejoin with its data: a node "down or disconnected for longer than `gc_grace_seconds`" brings deleted data back ([tombstones](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/compaction/tombstones.html)). Wipe its data and bring it back as a new node (1.8, "Replace a node"), or, for a region of one node, as a new datacenter (1.8, "Add a region"). |

The writers of a returning region may start at once: they write the queue of
their region, which was held. Its `serve` waits for the row above (the
installer's check, `deploy/cluster/README.md`), because until the hints or the
repair are in, a stored answer of that region misses what the other region
took meanwhile.

### 1.4 gc_grace, tombstones, TTL

From vrelay-store `cassandra/schema.rs`: `event`, `by_tag`, `by_author`,
`latest` have `gc_grace_seconds` 864 000 (10 days, the default); the marks
`tag_buckets`, `author_buckets` 3 600 (they expire by TTL and are never
deleted). TTLs: the kinds of `RETENTION_KINDS` live `RETENTION_DAYS` (90), and
an event with `expiration` its own term.

- An expired TTL is a tombstone like any other
  ([tombstones](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/compaction/tombstones.html)),
  but every replica expires the cell by itself, so a node that was away does not
  bring an expired row back (inference: a replica that never got the write has
  nothing to bring). The marks' gc_grace of an hour is safe for that reason.
- The deletes of NIP-09 and of replaced versions are real tombstones: the weekly
  repair (7 days < 10) and the rule "away longer than 10 days: wipe" cover them.
- TWCS: read repair can "pull old data into the current memtable", the advice
  is frequent repairs, and to avoid `USING TIMESTAMP`
  ([TWCS](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/compaction/twcs.html)).
  vrelay writes a regular event `USING TIMESTAMP` of the time the queue took it
  and a deletion at its writer's clock plus `STORE_DELETE_MARGIN_MS`: both near
  now, so the rows land in the current window. The window is the bucket of the
  indexes (`STORE_MAILBOX_BUCKET_DAYS`, 1 day): 90 windows for 90 days, more
  than the page's "approximately 20-30 windows". Not changed here (a bucket
  change does not find the old partitions, config.md); to be measured.
- `read_repair` stays `BLOCKING`, the default
  ([read repair](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/read_repair.html)).
  A `LOCAL_QUORUM` read contacts and repairs replicas of its own datacenter
  only (inference: it reads only those).

### 1.5 Both regions write at once

Cassandra resolves a cell by "last write wins" on its write timestamp, from the
client or the coordinator
([dynamo](https://cassandra.apache.org/doc/5.0/cassandra/architecture/dynamo.html),
[dml](https://cassandra.apache.org/doc/5.0/cassandra/developing/cql/dml.html));
at one timestamp "deletes win, then the lexically larger value"
([FAQ](https://cassandra.apache.org/doc/5.0/cassandra/overview/faq/index.html)).
What that does to each table when `eu` and `us` take events of one key at the
same moment, each writer reading only its own datacenter:

- **Regular events** (gift wraps, group messages): immutable, keyed by
  `(created_at, id)`. The same event taken by both regions (the app sent it
  twice) is the same rows twice. Each region's queue keeps its own window of
  duplicates (`Nats-Msg-Id`), so it is stored and published live once a region;
  the relay drops the second live copy by id (`BUS_LIVE_DEDUP_MS`).
- **`latest`** (replaceable, addressable): written `USING TIMESTAMP` of the
  event's own `created_at` and id (design.md 2), so the newer version wins in
  both datacenters whichever arrives last: the stamp does not depend on any
  clock. `deleted_upto` keeps the larger time. `seen` is a map: entries of both
  regions merge.
- **What is left behind.** "Two versions at once" relies on the read of
  `latest` after the write seeing the other put. Across regions it does not:
  `eu` puts v1 and reads v1, `us` puts v2 and reads v2, then each datacenter
  receives the other. `latest.v` ends v2 everywhere, but v1's `addr_tag` rows
  and `event` row stay until the next version of that address is put (which
  finds v1 in `seen` and removes it). So a `#d` question can be answered v1 and
  v2. Fix (section 3, change 4): the read keeps the newest version of each
  address, as NIP-01 asks of a relay. The live subscribers got both, each in
  its region; clients keep the newest.
- **NIP-09 by `e`.** A kind 5 is handled by the writer of the region that took
  it, against its own datacenter. Its target may have been taken by the other
  region and not be here yet, and then nothing of it is deleted here: the index
  rows carry the whole event, so the target stays visible. And the deleted id
  is told to the gone subjects of this region's queue only, so a resend of the
  target to the other region is stored again. Fix (section 3, change 6): every
  kind 5 is handled in every region, and every id a region found and deleted is
  told to every region's queue, both through the outbox of deletions (2.5).
- **NIP-09 by `a`.** `deleted_upto` replicates and the larger wins, so the
  address is deleted everywhere; the versions the other region put before it
  are removed by that region's handling of the same kind 5 (change 6), which
  reads its own `seen`.
- **Clocks.** The rows of a regular event carry the time of its region's NATS;
  a deletion carries its writer's clock plus `STORE_DELETE_MARGIN_MS` (60 s).
  So a copy taken in `us` before a deletion in `eu` loses to the tombstones only
  while the clocks of the two regions differ by less than the margin.

### 1.6 Clocks: a hard requirement

The docs ask to "make sure a proper time synchronization process is running
such as NTP"
([dynamo](https://cassandra.apache.org/doc/5.0/cassandra/architecture/dynamo.html)).
For us the clocks decide which of a deletion and a late copy wins
(`STORE_DELETE_MARGIN_MS`, 60 s), and how a deletion waits for jobs of another
stream (`BUS_CLOCK_SKEW_MS`, 500 ms).

- Every server runs **chrony** (Debian's default `systemd-timesyncd`
  "implements SNTP only",
  [timesyncd](https://manpages.debian.org/trixie/systemd-timesyncd/systemd-timesyncd.service.8.en.html)),
  with `makestep 0.1 3` (a step only in the first three updates,
  [chrony.conf](https://chrony-project.org/doc/4.6/chrony.conf.html)) and the
  same pool of servers in every region.
- The audit (`deploy/cluster/audit.sh`) reads `chronyc tracking`: an offset
  above 50 ms is a warning, above 500 ms a failure; at a failure the writers of
  that server are stopped by the operator until the clock is back (a writer
  with a wrong clock writes wrong tombstones).

### 1.7 The system keyspaces

`system_auth` is `SimpleStrategy` with RF 1 by default; "best practice is to
configure a replication factor of 3 to 5 per-DC", with NTS
([security](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/security.html)).
`SimpleStrategy` ignores datacenters, so the one copy of the roles could sit in
the other region and every login would cross the ocean. The logins are read at
`auth_read_consistency_level: LOCAL_QUORUM`, and role changes written at
`auth_write_consistency_level: EACH_QUORUM` (cassandra.yaml): a role cannot be
changed while a region is away, which is fine.

```sql
ALTER KEYSPACE system_auth        WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1};
ALTER KEYSPACE system_distributed WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1};
ALTER KEYSPACE system_traces      WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1};
-- three nodes a region: 3 each; then
--   nodetool repair --full system_auth   (on every node)
```

The defaults of `system_distributed` and `system_traces` are not in the 5.0
docs we read; they are set to NTS anyway, as a datacenter-blind strategy is wrong
for both. The docs do not say a repair is needed after raising a factor;
Cassandra copies no existing data by an `ALTER` (inference, from how
replication works), so the new replicas get it by `nodetool repair --full` or,
for a new datacenter, `nodetool rebuild` (1.8).

### 1.8 Adding and removing

The steps the installer follows. `<dc>` is a datacenter, `<src>` the one data is
streamed from.

**Server 2 of the start (`us-1`) is "add a region".** The Apache 5.0 docs have no
procedure for a new datacenter; the steps are those of the DataStax page for
Apache Cassandra
([add a datacenter](https://docs.datastax.com/en/cassandra-oss/2.2/cassandra/operations/opsAddDCToCluster.html))
with the 5.0 commands
([rebuild](https://cassandra.apache.org/doc/5.0/cassandra/managing/tools/nodetool/rebuild.html)):

1. Every keyspace that holds data uses NTS (vrelay and the system keyspaces of
   1.7 already do).
2. On every new node: `auto_bootstrap: false` (a hidden setting, "useful for a
   new DC",
   [topology changes](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/topo_changes.html)),
   `CASSANDRA_DC=<dc>`, the same cluster name and seeds. Start the nodes one
   by one; `nodetool status` shows the new datacenter, its nodes `UN` with no
   data.
3. On any node: add the datacenter to every keyspace, e.g.
   `ALTER KEYSPACE vrelay WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1};`
   and the same for `system_auth`, `system_distributed`, `system_traces`. NTS
   refuses a datacenter that no node reports yet ("Unrecognized strategy
   option {us} passed to NetworkTopologyStrategy", Cassandra 5.0.9 in
   docker; hence the order: nodes first, then `ALTER`,
   and the first region's keyspace made with its own datacenter only).
4. On every new node: `nodetool rebuild -- <src>`. Name the source: without it
   the DataStax page warns the rebuild "will appear to rebuild successfully, but
   will not contain any data". Rebuild streams at
   `inter_dc_stream_throughput_outbound` (24 MiB/s by default, cassandra.yaml).
5. Remove `auto_bootstrap: false` from the new nodes' settings (a later restart
   or replacement must bootstrap normally).
6. `nodetool status vrelay` on both sides: every node `UN`, the ownership of
   each datacenter 100 % with RF 1, or 300 % over three nodes with RF 3.
7. Only then start the region's `vrelay` (section 2, and `deploy/cluster/README.md`).

**A node in an existing region (capacity).**

1. New node, `auto_bootstrap` at its default (true), same seeds, same
   `CASSANDRA_DC`. It streams its ranges from the region's replicas.
2. Wait for `UN`. One node joining at a time.
3. "Run `nodetool cleanup` on the nodes that lost ranges to the joining node"
   (topology changes page).
4. At three nodes: raise the factor of that datacenter to 3 for `vrelay` and
   the system keyspaces, then `nodetool repair --full vrelay` and
   `nodetool repair --full system_auth` on each node of that datacenter; then
   `VRELAY_BUS_STREAM_REPLICAS=3` and the queue's streams to three copies
   (2.7). Seeds: add a second seed of the region to the list on every node.

**Replace a dead node.** Start the replacement with
`-Dcassandra.replace_address_first_boot=<dead node address>` (topology changes
page); it takes the dead node's ranges.

**Remove a node.** A live node: `nodetool decommission` on it (it streams its
data away). A dead one: `nodetool removenode <host id>` from another node (the
remaining replicas stream). `nodetool assassinate` only "as a last resort if you
cannot removenode"
([assassinate](https://cassandra.apache.org/doc/5.0/cassandra/managing/tools/nodetool/assassinate.html)).
Before a datacenter goes below its factor, lower the factor first.

**Remove a region.**

1. Clients away from it (DNS, the manifest), its `vrelay` stopped.
2. Its datacenter out of every keyspace (`ALTER KEYSPACE ... ` without it).
3. `nodetool decommission` on each of its nodes (no ranges are left, nothing
   streams).
4. Its NATS leaf link removed (2.7), its WireGuard peers removed.

### 1.9 Across the ocean

Each event crosses the ocean as Cassandra's copy of each row of its put: two
rows for a gift wrap, four or five for others (design.md 2), each with the whole
event. `internode_compression: dc` compresses them. Whether a write goes to the
other datacenter once and is forwarded there to its replicas is not in the docs
we read; at RF 1 a region there is one replica anyway. Plus, for live delivery,
one NATS copy of the event a region that has a subscriber for one of its keys
(2.4). So at today's sizes (a gift wrap of 1–2 KB) about 3 to 5 KB cross each way
an event. To be measured (T9).

## 2. NATS

### 2.1 The choice: a cluster and a JetStream domain a region, joined by a leaf node link

Three ways were weighed.

**One cluster stretched over the regions** (routes across the ocean): rejected.
"Don't grow a cluster across regions"; a full mesh "assumes the members are close
together"
([super-clusters](https://docs.nats.io/learn/topologies/super-clusters)).

**A cluster a region joined by gateways (a super-cluster)**: the native shape for
core NATS across regions, and rejected for us because of JetStream. One
JetStream meta group spans every JetStream server of every cluster (the official
[super-cluster example](https://examples.nats.io/examples/topologies/supercluster-arbiter/cli)
shows one meta group of six servers over two clusters), and it needs a majority
("run an odd number of servers so a majority can always form",
[JetStream clustering](https://docs.nats.io/running-a-nats-service/configuration/clustering/jetstream_clustering)).
Without a meta leader the server answers `$JS.API.INFO`, STREAM.CREATE, UPDATE,
NAMES, LIST and CONSUMER.CREATE with "cluster not available"; STREAM.INFO and
CONSUMER.INFO are answered by the stream's own leader
([jetstream_api.go](https://github.com/nats-io/nats-server/blob/main/server/jetstream_api.go)).
With two regions a cut of the ocean leaves no majority on at least one side,
and on both with equal sides (1 + 1 now, 3 + 3 later). Then every `vrelay
migrate` (each writer runs it at its start, `ADMIN_WRITE_MIGRATES`) fails, and
so does every change of a consumer, until the ocean is back. An arbiter server
in a third place would fix the count, at the cost of a third place and of meta
changes that wait for the ocean. Requirements 3 and 4 say no.

**A cluster a region, each its own JetStream domain, joined by a leaf node
link: chosen.** A domain has a meta group of its own; "independent JetStream
islands are also supported", and the API of another domain is reached under
`$JS.<domain>.API.>`
([JetStream on leaf nodes](https://docs.nats.io/running-a-nats-service/configuration/leafnodes/jetstream_leafnodes)).
Plain subjects cross the link both ways where the other side has interest: a
leaf link "carries only subjects that have interest on the other side"
([leaf nodes](https://docs.nats.io/running-a-nats-service/configuration/leafnodes)).
And "traffic on `$JS.API.>` is also suppressed", so each server's clients use
the JetStream of their own region (JetStream on leaf nodes, as above). So:

- a write is taken, queued, written and answered within its region; the link is
  never on its way (requirement 4);
- a region that was cut keeps working, and the queues, consumers, presence and
  deletions of each region need nothing of the other (requirement 3 for NATS;
  what was missed is caught up by section 2.6);
- live events cross the link by interest (requirement 2).

The cost: leaf links form trees, and a loop is detected and the link closed
([leaf node protocol](https://docs.nats.io/reference/protocols/leafnode)). With
two regions there is one link and nothing to choose. With three or more, the
regions hang on one hub region (the one with the shortest paths to the others),
and live traffic between two spokes goes through the hub. Decide again at the
third region: a super-cluster of three clusters then has a majority that
survives the loss of one region, and the subjects of 2.2 fit both shapes.

The hub of the start is `eu` (it accepts the link on 7422); `us` connects to it.
With three servers a region, every server of `us` has the link, to the list of
`eu`'s servers.

### 2.2 Where each stream lives, and its subjects

A domain's streams have names of their own, but "if the same subject is
subscribed to by different streams in the same account in different domains",
while the leaf link is up "each stream will store the message" (JetStream on
leaf nodes). So every JetStream subject carries its region; only the live
subjects are shared. With today's settings this is configuration only:

| Setting | `eu` | `us` |
|---|---|---|
| `VRELAY_BUS_QUEUE_PREFIX` | `vrelay.eu.write` | `vrelay.us.write` |
| `VRELAY_BUS_ACK_PREFIX` | `vrelay.eu.ack` | `vrelay.us.ack` |
| `VRELAY_BUS_STREAM` | `VRELAY_WRITE_EU` | `VRELAY_WRITE_US` |
| `VRELAY_BUS_CONSUMER` | `vrelay_write` | `vrelay_write` |
| `VRELAY_PRESENCE_SUBJECT_PREFIX` | `vrelay.eu.presence` | `vrelay.us.presence` |
| `VRELAY_PRESENCE_STREAM` | `VRELAY_PRESENCE_EU` | `VRELAY_PRESENCE_US` |
| `VRELAY_BUS_LIVE_PREFIX` | `vrelay.live` | `vrelay.live` (the same: that is how live events cross) |
| `VRELAY_STORE_LOCAL_DC` | `eu` | `us` |

The stream names carry the region too, though domains would allow the same
name: no name has to change if the regions ever become one super-cluster (one
namespace), and an operator never mistakes one for the other.

The streams of a region (`<R>` its name, `<r>` in lower case):

| Stream | Subjects | Kind | Copies (1 server / 3 servers) |
|---|---|---|---|
| `VRELAY_WRITE_<R>` | `vrelay.<r>.write.*`, `vrelay.<r>.write.gone.*` | work queue, file (design.md 3) | 1 / 3 |
| `VRELAY_PRESENCE_<R>` | `vrelay.<r>.presence.>`, plus a source of every other region's presence stream (change 5) | limits, memory, one message a subject (design.md 1) | 1 / 1 (a lost beat is renewed in 30 s) |
| `VRELAY_OUT_<R>` (new, change 6) | `vrelay.<r>.out.del` (each kind 5 this region took), `vrelay.<r>.out.gone.<id>` (each id this region deleted) | limits, file, `max_age` 14 days, each gone notice its own TTL | 1 / 3 |
| `VRELAY_IN_<R>` (new, change 6) | none of its own: a source of `VRELAY_OUT_<X>` of every other region `<X>` through `$JS.<x>.API` | limits, file, `max_age` 14 days, one durable pull consumer of the writers | 1 / 3 |

`max_age` of the outbox is longer than the longest outage after which a region
may still rejoin with its data (10 days, 1.3), so a region that comes back finds
every deletion it missed. A source over a link that was down recovers by itself
("the recovery interval in case of a disconnect is 10-20s",
[source and mirror](https://docs.nats.io/nats-concepts/jetstream/source_and_mirror)).
A stream in another domain is reached with the `external` block (same page).

Tried with NATS 2.15.3 in docker (two servers,
domains `eu` and `us`, the leaf link and the users of `deploy/cluster/nats/`,
the deny lists in place): `VRELAY_IN_US` sourcing `VRELAY_OUT_EU` through
`$JS.eu.API`, same account, no `deliver` prefix, got each message with its
subject and its `Nats-TTL` header, and a gone notice of 30 s expired there
too; with `us` stopped 25 s while `eu` took three more, all three were there
20 s after its start. The presence streams sourcing each other: a `multi_last`
of `vrelay.*.presence.<pubkey>.30315.veydan` to `VRELAY_PRESENCE_EU` answered
the beat of each region; a source made before its origin existed attached
within 20 s. A live event published in `eu` reached a subscriber in `us`; a
publish of `us`'s `serve` to `vrelay.eu.write.0`, and of `eu`'s `serve` to a
gone subject, were refused (`Permissions Violation`). Not tried: load, a cut of
hours, three servers a region on both sides (T3, T11, T12 of section 4).
`VRELAY_IN_<R>` is a limits stream with one durable consumer, not the work queue
itself: the docs we found do not say whether a work-queue stream may be the
destination of sources (they say it may be the origin, "supported since version
2.14", same page), so the design does not depend on it.

### 2.3 The write queue, per region

Unchanged within a region (design.md 1, 3). The relays of a region submit only to
their region's queue, and its writers drain only it. The queue's duplicate window
and its gone marks are of that region: an event sent to both regions is two jobs
(1.5), and a deleted id reaches the other region's gone subjects through the
outbox (2.5).

### 2.4 A live event to the other region

A writer of `eu` stores an event in `eu`'s datacenter, then publishes it on
`vrelay.live.e.<pubkey>.<id>.<key>.<first>` (design.md 3: `e` a stored event). A relay of
`us` whose clients wait for one of its keys subscribes to that subject on its own
NATS; that interest crosses the leaf link, so the message crosses once, whatever
the number of `us`'s relays and clients that want it, and none crosses where
nobody in `us` listens (leaf nodes page, as above).

- The subscriptions of every relay of the other region are known across the
  link: 0.2 KB a key in the relay (design.md 3); the leaf link carries one
  interest a subject (a key), whatever the relays that share it.
- A peer's subscription of everything (`listen_all`, VPush) in one region pulls
  every event of the other across the link.
- In `us`, a live event of `eu` can arrive before Cassandra's copy of it reaches
  `us`'s datacenter: "a live subscriber never sees an event the store has not"
  (design.md 1) holds within a region, not across. A client that asks `ids` of
  it in that instant gets nothing; it has the event already. Measured as the
  replication lag (T9).

### 2.5 Deletions across regions (the outbox)

What 1.5 needs, by NATS's own sources:

1. The writer of `<r>` that handled a kind 5 it took (as today) publishes it to
   `vrelay.<r>.out.del`, and each id it found and deleted to
   `vrelay.<r>.out.gone.<id>` with the rest of the event's life as `Nats-TTL`;
   both before it acknowledges the job (a crash before is a delivery again, the
   same messages again, `Nats-Msg-Id` the id).
2. `VRELAY_IN_<x>` of every other region sources `VRELAY_OUT_<R>`. While the
   link is down the messages wait in the outbox; after it they come by
   themselves.
3. The writers of `<x>` pull `VRELAY_IN_<x>`:
   - a kind 5 of another region: wait until every job of every part of this
     region's queue taken before it came is done (`Bus::settled_everywhere`,
     by the time it came), run `Store::deletes` against this datacenter, delete
     what it finds, tell this region's gone subjects, store the kind 5 (the
     same rows), publish nothing live (its own region did) and answer no relay;
     then publish to its own outbox the ids it found (step 1, gone notices only:
     the kind 5 is not sent on again, so nothing loops);
   - a gone notice: `Bus::gone` of that id in this region's streams.

So every region deletes the target wherever it was taken, and refuses a resend
of it from then on. What stays open, as within a region: an event taken in `<x>`
after the deletion but before its notice came (a resend during a cut) is
stored, and loses to the deletion's tombstones only if written within
`STORE_DELETE_MARGIN_MS` of it; then the notice comes and the next resend is
refused. The app deletes what it sent and had its `OK` for (design.md 3), so a
resend after the deletion comes from a client that did not see the deletion
succeed.

### 2.6 A cut of the link, and its end

Core messages are "fire-and-forget" and held "only in memory"
([what is NATS](https://docs.nats.io/nats-concepts/what-is-nats)); a gateway
with no connection sends nothing
([gateway.go](https://github.com/nats-io/nats-server/blob/main/server/gateway.go),
`sendMsgToGatewaysVia`); we found no buffer of a leaf link either, and none is
assumed. A cut leaf link is dialled again by itself (`reconnect`, the interval
of the remote,
[leaf node config](https://docs.nats.io/running-a-nats-service/configuration/leafnodes/leafnode_conf)),
and on connect a server sends its current subscriptions ("Snapshot the current
subscriptions", [leafnode.go](https://github.com/nats-io/nats-server/blob/main/server/leafnode.go)):
the interest comes back with the link.

During the cut:

| What | `eu` and `us`, each |
|---|---|
| writes, `OK`s, queue, store | unchanged; Cassandra keeps hints for the other datacenter (1.3) |
| live events of its own region | unchanged |
| live events of the other region | lost: neither the link nor the relay holds them |
| presence of the other region | what the stream had, until each beat's TTL; no new beats |
| deletions of the other region | wait in its outbox |

The relay does not see this today: its own connection to its NATS stays up, so
there is no `Gaps` and no catch-up (design.md 3, "After a gap"), and the events
missed live are never sent to the subscriber. And at the end, the store of this
region may not have them yet: hints are replayed after gossip sees the other
side again, and cross-datacenter handoff "tends to be slower" (1.3).

So (change 7):

- **The beat of a region.** Every `serve` of `<r>` publishes an empty message on
  `vrelay.region.<r>` every `REGION_BEAT_MS` (1 000). Every `serve` listens on
  `vrelay.region.*` on its live connection. No beat of a region `<x>` for
  `REGION_SILENCE_MS` (3 000): a gap of `<x>`, begun at the last beat heard. It
  measures the real way an event comes (the other region's NATS, the link, this
  region's NATS), whichever shape the link has, and needs no permission of the
  system account.
- **The first beat after it** is the end of the gap: every open subscription
  catches up as after a gap of the relay's own (vrelay `catchup.rs`: the turns,
  the pace, what was heard live not sent again), for what arrived since the gap
  began less `SUBS_GAP_MARGIN_SECS`, but read from `<x>`'s datacenter
  (`LOCAL_QUORUM` coordinated there, 1.2): it holds every event `<x>` took,
  whether or not its copy has reached this datacenter yet. If `<x>`'s
  datacenter cannot be read (its Cassandra is what was down), the catch-up is
  tried again on the next beat, up to `SUBS_GAP_TRIES`; the events it would
  have found come into this datacenter by hints or repair and are read by the
  next question of the client.
- **For a while after**, `REGION_SETTLE_SECS` (600), a stored answer whose
  window reaches into the gap is also read from `<x>`'s datacenter and merged,
  so a client that reconnects then does not miss what the hints have not
  brought yet. 600 s is a guess at the replay of a short cut; T7 measures it.

A cut of the link costs the live subscribers of each side the other side's
events of the gap, late by the gap and the catch-up; nothing is lost.

**As built** (vrelay-bus `regions.rs`, vrelay `catchup.rs`, `relay.rs`).
Where it differs from the lines above, this is what runs:

- The beat's text is the age in ms of the oldest event of that relay still
  waiting for its writer (empty is 0). A relay keeps the most its peer's
  beats told around a gap and widens the catch-up's margin by it: an event
  of a region whose writers were behind is published live late by that much,
  so it may have been lost though it was queued before the last beat heard.
- A relay subscribes `<REGION_BEAT_PREFIX>.<peer>` for each peer of
  `REGION_PEERS` (inside the `vrelay.region.*` the users allow), not the
  wildcard: its own region's beats are not heard, an unknown region's not
  judged.
- Every `serve` beats, none of the writers: a region is silent only when no
  relay of it is heard, so one relay restarted or slow is no gap (a
  region of several relays does not flap); a beat measures the path live
  events take, and the users of `serve` already have the subjects.
- While a relay's own live connection is lost, the silence is its own (a gap
  of the live bus, caught up from this datacenter): no gap of a region opens
  until `REGION_SILENCE_MS` after it is back, and one that opens then still
  begins at the last beat heard. A peer never heard since the start is a gap
  from the start once the silence passed (a relay started during a cut).
- **Breaks shorter than the silence.** Silence is not the only sign that live
  events were lost: a restart of the NATS of `us` (down about 0.5 s, the
  a test of two regions under 400 clients) answered every publish `OK true` and
  lost 26 direct messages and 1 687 group deliveries in `eu`. The link was
  down for less than `REGION_SILENCE_MS`, so `eu` judged no gap; what `us`
  published around the restart was dropped with the leaf interest, and
  nothing replays plain subjects. So a beat also names who beats, in the
  header `Vrelay-Beat: <sender> <epoch> <seq>`: the sender a name drawn at the
  start of the `serve` (16 hex digits at most), the epoch the session of its
  client of NATS (one more at each reconnect), the seq the number of its beat.
  For a sender heard before, a beat whose seq is not the next is a **jump**
  (beats were lost on the way: the link, or the interest across it), from
  the last beat of it heard to this one; a beat of another epoch is an
  **epoch** (its NATS or its path to it failed and what was in flight there
  is lost; the beats its client held meanwhile come late and whole), from
  the last beat of it heard less `REGION_SILENCE_MS` (the connection was lost
  no earlier, or the silence had told it). One beat lost is a jump. A sender
  heard first proves nothing lost (a relay started; the path is proven by the
  others of its region). A sender not heard for the silence while others of
  its region are is forgotten, no catch-up: a `serve` publishes live only what
  no catch-up finds (ephemeral events, presence), the writers of its region
  publish the stored ones on the path its peers prove, and a connection of
  it lost comes back within the silence as an epoch. At most
  `REGION_MAX_SENDERS` (256) senders a peer are kept, the one heard longest
  ago forgotten first. While a gap of
  the region is open, no break is judged (the gap holds it), and its senders
  are known anew from the beat that closes it.
- **This relay's own reconnect** is a break of every peer too (**own**): what
  the other regions published while its live connection was lost did not
  reach it either, and this datacenter may not have their copies yet. The
  window is from the last moment the connection was heard. The catch-up of
  the live bus that runs first (from this datacenter) and the catch-up of a
  peer of the same window (whose datacenter holds the copies of this
  region's events too) share what they sent each subscription (below), so
  neither sends an event twice.
- **What a catch-up sent is a fact of a subscription, not of an event.** Every
  catch-up (of the live bus, of a region, their trailing passes) keeps the
  ids it sent each subscription (connection, subscription, id) while any
  catch-up waits or runs, and leaves out of a subscription what one of them
  sent it; the set is let go when none waits. The ids heard live stay one set
  for the relay (a live event goes to every subscription that takes it).
  Before, the build that made an own reconnect a break kept what the catch-up
  of the live bus sent among the ids heard: an event sent one subscription
  was then left out for every other (measured in memory: a subscription whose
  catch-up of the live bus stopped at `SUBS_GAP_MAX_EVENTS` never had the
  event another had had). A catch-up of a region had done the same since it
  was made, for what a round sent.
- **The trailing pass** (a test of two regions, a restart of the NATS of `us` under 400
  clients, on the build of the breaks: both catch-ups ran and finished, and
  763 group deliveries were still never sent). A round reads the store once.
  What the clients published around the restart is taken by the queue then,
  stored by the writers only when the queue is back (seconds of backlog), and
  published live while the subscriptions are not held again: on the restarted
  side the relay resubscribes later than it reconnects, across the link the
  interest of the other region comes back later than the beats. Such an event
  is stored after the round read its key and published live where nobody
  hears it: no catch-up had a reason to read it again. So each catch-up has a
  trailing pass: the same window read once more, whose upper bound is honest:
  - of the live bus: once the live subscriptions are held by the server again
    (`Gaps::resubscribed`: the live side sends a PING after its SUBs and
    tells it at the PONG; the client of NATS, after a flush). What was
    published before is stored before, and the pass reads after; what is
    published after is heard. A gap of dropped events has none (nothing was
    unheard after it);
  - of a region: once this relay's subscriptions are held again, a beat of
    that region came after the first pass (the path is open), and its writers
    are done with what its relays took until the first pass ended (each beat
    tells the age of the oldest event its relay waits for: `RegionGap::clear_ms`,
    the least over its senders of the beat's time less that age), then
    `REGION_CATCHUP_TRAIL_MS` (2 s) more, for the interest of this relay to
    reach that region's NATS (the beats prove the path the other way). It runs
    anyway `REGION_CATCHUP_RETRY_MAX_MS` after the first pass.
  A new gap or break of the region before it runs takes it in (a catch-up
  again, with its own trailing pass after). A pass sends only what no
  catch-up sent that subscription. Counters: `gap_trailing`,
  `gap_trailing_sent`, `region_trailing`, `region_trailing_sent` (in
  `gap_sent`, `region_sent` too). In memory, with the writer 300 ms behind,
  the relay of `us` resubscribed 600 ms after its reconnect and the interest
  of `eu` back 900 ms after the beats: 40 of 40 group deliveries and 4 of 4
  wraps lost before, all by both sides' trailing passes and each once after.
  The cost is a second read of the window by each catch-up (its keys again,
  at `SUBS_GAP_QUERIES_PER_SEC`).
- **The catch-up of the live bus is the relay's own duty, asked by key.**
  A test of two regions, a restart of the NATS of `us` on the build of the trailing
  pass: 5 wraps and 546 group deliveries came after the clients' 60 s, the
  local round having taken 67.4 s (30 s before). It asked the store once a
  subscription, through the turns of the clients: a turn of the connection,
  then of its address (`SUBS_READS_PER_ADDR`, 8), then the relay's; the 200
  clients of that relay shared one address, so their catch-up went eight
  reads at a time, and the trailing pass read it all again. Now it asks as
  the catch-up of a region does: every filter of every subscription split
  into one question a key it listens on, the same question of many
  subscriptions (the members of a group) asked once, and what it gives goes
  to the subscriptions that asked it alone, each judged by its own filters
  and by what the relay hands out (a gift wrap to its `#p`). A
  subscription opened during the window asks its own question from its
  opening less the margin (what came before was its stored answer). Its
  reads are out of the turns of the clients: a place of the relay's limit
  of the store (`SUBS_READ_CONCURRENCY`, adaptive) each, at most
  `SUBS_GAP_QUERIES` in flight and `SUBS_GAP_QUERIES_PER_SEC`, each page
  within `SUBS_READ_DEADLINE_MS` and each question one question of the store
  with its own budget (`STORE_MAX_*`). A question that fails is left where it
  stopped and the others go on; the next round asks the questions left,
  each from its cursor, as a region's does (`REGION_CATCHUP_RETRY_*`,
  `REGION_CATCHUP_TRIES`). In memory, 100 members of 4 groups and 4 with
  their wraps, behind one address, the store 20 ms a read: 208 reads, 290 ms
  before (a read a subscription and pass, eight at a time); 16 reads (8 keys,
  2 passes), 34 ms after (`gap_pages` counts the pages read).
- **The trailing pass reads the whole window again**, each key once: its
  window is by arrival, and the arrival of a row is when the queue took its
  event, not when the writer stored it (an event taken at the restart and
  stored seconds later arrived at the restart), so a mark of the arrivals
  read by the first pass would leave out exactly what it is for.
- **What a review of the catch-up found, mended.** A REQ asked while the live
  side was lost, its answer still running at the reconnect, was left to its
  answer, which had read the store during the gap: the first pass leaves no
  subscription to its answer, the trailing pass only those asked after the
  subscriptions were held again. What a catch-up, a stored answer and a
  second look send a subscription while catch-ups are under way is kept
  once for all of them (`Caught`, by connection and subscription, let go
  when a REQ asks the id anew), so an answer in flight and the catch-up of
  its reconnect send an event once. Of two gaps told while the task was busy, only
  the latest was caught up (`Gaps::from_ms` is the latest): the bus keeps the
  beginnings of the latest gaps (`Gaps::recent_gaps`) and the catch-up starts
  from the earliest told since it last looked. A question that failed was
  dropped in silence: it is asked again from where it stopped, and a
  catch-up given up closes the connections of the subscriptions that asked
  what it could not read `1013 try again later`
  (`catchup_given_up_closed`), as a stored answer that cannot be read does.
  A page that comes back empty while the store tells more is never the end
  of a question (`catchup_empty_pages`): asked again up to three times, then
  left for the next round from there. The newest version of an address is
  sent once over every page of a question. The read by arrival bounds
  `created_at` only to bound the partitions it walks: every kind is read
  `SUBS_GAP_LATE_SECS` (5 min) before the window by `created_at` (an app's
  outbox sends late with the first `created_at`), the kinds dated back
  (`SUBS_GAP_BACKDATED_KINDS`) `SUBS_GAP_BACKDATED_SECS`. Nothing but the ids
  heard live is left out for every subscription.
- The counters of the live connection: `reconnects`, `resubscribed` (on the
  line of the counters and in `/stats/v1/node`).
- A break is one line of the log and asks a catch-up of that region from its
  datacenter, as the end of a gap does, from the break's beginning less the
  margin and the backlog told. A jump sets the settle of the stored answers
  too (a blip of the link may have held the copies of the datacenters); an
  epoch or an own reconnect is a NATS's, and does not. The breaks are told in
  `Gaps::regions` (`breaks`, `jumps`, `epochs`, `own`, and the latest 32 with
  their windows: a reader busy with a round misses none). Counters:
  `region_breaks_jump`, `region_breaks_epoch`, `region_breaks_own`,
  `region_catchups` (catch-ups begun by a gap or a break),
  `region_catchups_joined` (joined to one that waited), and as before
  `region_rounds`, `region_sent`.
- **A link that flaps.** One catch-up waits a region: a new gap or break joins
  it (its window widened; every question asked again from its newest event
  without what it sent) and puts it off `REGION_CATCHUP_DELAY_MS` again, but
  never past `REGION_CATCHUP_COALESCE_MAX_MS` (5 s) from when it began to wait:
  twenty blips in a few seconds are one round (measured in memory: 20 jumps, 1
  catch-up, 19 joined, 1 round, 20 events sent, each once), and a link that
  never stops flapping is caught up every 5 s, not never. A round reads only
  what arrived in its window (`query_arrived_in`, from the window's beginning
  less the margin up to the read), one question a key of the open
  subscriptions: its cost is the number of keys, at `SUBS_GAP_QUERIES_PER_SEC`,
  not the history of a subscription.
- **Compatibility.** The text of a beat is the backlog as before: a relay of
  the build before reads a beat of this one as it did (it looks at no header),
  so for it only the silence tells a gap; a beat of the build before (no
  header, or one that does not read) is judged by the silence alone here. A
  rolling upgrade loses nothing that the build before did not, and nothing
  panics.
- **A writer's own connection.** A writer publishes a stored event live until
  its client takes it (`publish_live` is retried while it fails); the client
  holds what it takes while the connection is lost and sends it after, so
  what is lost is what was on the wire or in the server when the connection
  broke. A restart of a region's NATS breaks the connections of its `serve`s
  too: their epochs tell the peers, and their own reconnect catches up their
  own subscriptions. A writer whose connection alone broke (a NATS that cut a
  slow writer, a blip of its host) is seen by nobody: what it had on the wire
  is lost live in every region until a client asks again. Not mended here.
  Neither can a writer hold its live publishes after its own reconnect until
  the interest of the subscribers is back: it cannot know the interest of
  other regions. The trailing passes of the readers are the cover.
- A relay hears its own region's beats too (`<REGION_BEAT_PREFIX>.<REGION_NAME>`,
  through its own NATS only). None of them for `REGION_SILENCE_MS` is a stall
  of its own (its NATS, its live connection, the process): no gap of a peer
  is judged until they are heard again, then each peer has the whole silence
  again (`region_quiet` counts such spells). What the peers sent meanwhile is
  late, not lost; a lost connection is a gap of the live bus.
- The beat is published within `REGION_BEAT_MS` whatever the writers'
  answers do: the backlog it tells is asked of the task of the answers for at
  most a beat (the last one told when it does not answer), the publish
  waits at most a beat.
- The presence stream of a region sources each peer's presence stream only
  under that peer's own subjects (`vrelay.<peer>.presence.>`): a stream holds
  what it sourced too, and two regions that took each other's whole stream
  sent every beat round for ever (measured on a two-region test: 4 700 messages a
  second and 2.7 MB/s each way over the leaf link with no client, NATS of
  `us` at 125 % of a core; under load the beats of a region came seconds
  late, false gaps opened every 10 s, Cassandra dropped cross-node mutations
  "whose timeout expired before reaching the network"). `vrelay migrate`
  updates a stream made before.
- The catch-up of a region gap begins `REGION_CATCHUP_DELAY_MS` after the
  first beat (what was late with the beats is heard first and not sent
  again). It asks question by question: every filter of every subscription
  opened before the round began (those opened during the gap too: their
  stored answer was read in this datacenter, which may lack what the other
  region took) is split into one question a key it listens on, from the gap's
  beginning less `SUBS_GAP_MARGIN_SECS` and the backlog its beats told; the
  same question of many subscriptions (the members of a group) is asked once,
  and what it gives goes, as a live event goes, to every subscription of the
  round whose filter takes it (the index of the live side). A question reads
  up to `REGION_CATCHUP_MAX_EVENTS`, not up to `LIMITS_MAX_FILTER_LIMIT`
  (that limit cut the catch-up of a busy group at 500 and lost the rest:
  a two-region test, 16 000 deliveries); a subscription gets at most that many
  (`region_capped` counts a question or a subscription that reached it). A
  subscription opened after the round began has the merged stored answer
  (the settle is set before the round). The catch-up after a gap of the live
  bus reads each filter up to `SUBS_GAP_MAX_EVENTS` (`gap_capped`).
- Each question of that round is asked once: the first that fails ends it,
  and it is tried again after `REGION_CATCHUP_RETRY_FIRST_MS`, doubled up to
  `REGION_CATCHUP_RETRY_MAX_MS`, `REGION_CATCHUP_TRIES` rounds in all (not on
  the next beat, not `SUBS_GAP_TRIES`: a Cassandra restarted takes a minute,
  and the beats come back with the link, not with the datacenter), without
  the questions it finished. No round is tried while a gap of that region is
  open again: its datacenter is not reached across the cut, and the close
  asks again. No client is closed for it; each round is one line of the log,
  each gap one line opened and one closed. A datacenter the keyspace keeps no
  copy in is given up at once (`config check` refuses `STORE_REPLICATION`
  without a peer's datacenter, named as the peer).
- The reader of another datacenter is a session whose contact points are
  that datacenter's own nodes (as this datacenter's session knows them),
  then `STORE_NODES`; after a read that failed, a reader that holds no
  connection to a node of that datacenter is let go and made anew by the
  next question. A reader made during a cut, whose control connection
  could only reach a node its filter refuses, answered "The node has been
  disabled by a host filter" after the link was back.
- What every catch-up sent each subscription is kept while any catch-up
  waits or runs (above, "a fact of a subscription"), so a try after a wider
  window (a gap that ended while the catch-up waited: every question asked
  again), a catch-up of the live bus and one of a region whose windows
  overlap, and the trailing passes send nothing twice. No catch-up adds to
  the ids heard live.
- **The second look.** A REQ that makes a relay listen to a key it did not
  hear before reaches the NATS of the other regions half a round trip later
  than its own; an event one of them took in that time is heard by nobody
  here, and its copy may not have reached this datacenter when the stored
  answer was read (the same half round trip). With other regions such a
  subscription is asked of this datacenter again `REGION_SECOND_LOOK_MS`
  after its answer, for what came since its question, and what neither the
  answer nor the live side gave it is sent (an event heard live before the
  subscription was in the index did not reach it and is sent;
  `second_looks`, `second_look_sent`). One region has no second look: there
  the window is the time from the stored read to the subscription at its
  NATS, not measured.
- The merge of `REGION_SETTLE_SECS` is of the stored answers of REQ, from the
  end of the gap: each filter asked in the other datacenter for what came
  there since the gap began (the rest this datacenter has), newest first, an
  event once, the newest version of an address, at most the filter's limit.
  It is read after this datacenter's answer, out of its turns, at most
  `SUBS_GAP_QUERIES` such reads at once: whole answers read across the ocean
  inside the turns starved every stored answer when the clients reconnected
  within the settle (a two-region test: the stored reads cut to 16 at once, answers
  waited 20 s, 1 800 connections closed `1013`). COUNT and NEG-OPEN are not
  merged. A second look waits `REGION_CATCHUP_DELAY_MS` before it sends, so
  an event stored here a moment before is heard live first.
  A datacenter that does not answer leaves this one's answer, and is not
  asked for `REGION_CATCHUP_RETRY_FIRST_MS` (no question waits for it twice
  in a row).

What stays open:

- The unavoidable window: an event the other region stored and published
  live just before the cut may be on the link when it is cut. Its rows are
  written at the time its queue took it, before it was published, and the
  last beat heard came after everything published before it (one connection
  carries both, in order): so it was queued after the last beat heard less
  the time from its queue to its publish. `SUBS_GAP_MARGIN_SECS` (5 s) covers
  that path and the skew of the clocks of the regions (NTP: milliseconds,
  1.6), and the backlog the beats told covers writers that were behind.
- An event a catch-up sent a subscription and whose live copy comes after
  (the client of a writer held it while its connection was lost, and its
  connection came back after the relay's: the stand, a restart of NATS
  under 400 clients, 43 group events twice) is not sent again: the live side
  leaves out what a catch-up sent that subscription (`live_caught`), for as
  long as catch-ups are under way and `SUBS_GAP_CAUGHT_KEEP_SECS` (60 s)
  after. A copy that comes later still is sent twice (the client keeps
  events by id).
- A cut longer than `SUBS_GAP_HEARD_MAX` live events of this region: the
  catch-up may send again events of this region the hints already brought to
  the other datacenter. Longer than `REGION_CATCHUP_MAX_EVENTS` events of one
  subscription: the older are left to its next question. The catch-up reads
  the store, not the streams, so the bounds of the queue do not limit it;
  `RETENTION_DAYS` does. Longer than `max_hint_window` (24 h): the other
  datacenter is read anyway, but the merge ends after `REGION_SETTLE_SECS`
  while this datacenter still lacks the rows until a repair (1.3: `serve` of
  that region waits for it).

A region whose whole stack was down comes back with empty relays: its clients
reconnect and ask everything; the store gate of 1.3 keeps its `serve` closed
until its datacenter has what it missed.

### 2.7 Copies: one server a region now, three later

| | 1 server a region | 3 servers a region |
|---|---|---|
| NATS of a region | one server, JetStream standalone, no `cluster` block | three servers, routes on 6222 within the region |
| `BUS_STREAM_REPLICAS` (queue), `VRELAY_OUT_<R>`, `VRELAY_IN_<R>` | 1 | 3 |
| `PRESENCE_STREAM_REPLICAS` | 1 | 1 |
| `BUS_STREAMS` | 1 | 1 until measured on three (design.md 6) |
| the leaf link | `us-1` → `eu-1` | every `us-n` → `eu-1`, `eu-2`, `eu-3` |

**Growing a region's NATS from one server to three is not adding a cluster
block.** Tried with NATS 2.15.3 in docker (`deploy/cluster/nats/` rendered
for `eu-1`..`eu-3`):

- a cluster block with JetStream and no other server is refused at the start
  ("JetStream cluster requires configured routes or solicited leafnode for the
  system account"), and a route to the server itself counts as a second peer
  (`cluster_size` 2, no meta leader): there is no cluster of one;
- a standalone server with streams, restarted with routes to two new servers,
  restored its streams from disk, another server became the meta leader with an
  empty state, and the streams were **removed from the disk** of the first:
  gone, also after a restart as standalone again.

So the region grows by backup and restore, which kept everything in the same
trial (the job, the gone mark that still refused its id, the consumer; three
copies after):

1. Stop the region's `serve` (its clients go to the other region), let its
   writers drain the queue, stop them.
2. On the standalone server, as `migrate`:
   `nats stream backup VRELAY_WRITE_<R> <dir>`, the same for `VRELAY_OUT_<R>`
   and `VRELAY_IN_<R>` (the presence stream is renewed in 30 s and is made anew
   by `migrate`, or by `serve` when it finds it missing).
3. Stop NATS, empty its store, render the configuration of each of the three
   servers with its routes (`NATS_ROUTES`), start the three.
4. `nats stream restore <dir> --replicas 3` for each (the `migrate` user needs
   `$JS.SNAPSHOT.>`, spec/security.md 4.2; a restore that failed leaves an
   empty stream: `nats stream rm` it first).
5. `VRELAY_BUS_STREAM_REPLICAS=3`, `vrelay migrate`, start the writers, then
   `serve`.

The outage of the region is the drain and the restore, minutes; the other
region serves meanwhile.

## 3. Code changes vrelay needs

All eight are made (change 7 as 2.6 "As built" says). The sizes were the estimate before, tests apart.

| # | What | Where | Lines |
|---|---|---|---|
| 1 | **Replication per datacenter.** `VRELAY_STORE_REPLICATION` (`eu:1,us:1`) instead of `STORE_REPLICATION_FACTOR` (kept as the factor of `STORE_LOCAL_DC` when the new one is empty); `config check` refuses a consistency other than `local_quorum`/`local_one` when it names more than one datacenter. | vrelay-config `table.rs`, `lib.rs` (and the regenerated config.md, vrelay.env.example) | 60 |
| 2 | **The keyspace.** `CREATE KEYSPACE` with every datacenter of the setting. When the keyspace exists, read its replication from `system_schema.keyspaces`; refuse to start when it lacks `STORE_LOCAL_DC`, warn when it differs from the setting, and print the `ALTER KEYSPACE` and the repair it needs; never alter it (a change of a factor wants a repair or a rebuild, 1.8). | vrelay-store `cassandra/schema.rs`, `statements`, `run` | 60 |
| 3 | **Reads of another datacenter.** A second execution profile (or session) whose load balancing prefers `<x>`'s datacenter, `LOCAL_QUORUM`; `Store::query_arrived_in(dc, …)` and the same for a stored answer, used by change 7. And a host filter so the default session keeps no connections to other datacenters. | vrelay-store `cassandra/mod.rs`, `CassandraStore::session`, `Stmts`; the trait in `lib.rs`; the memory store | 120 |
| 4 | **The newest version of an address.** A stored answer from `addr_tag` (and the `ids` of replaceable and addressable kinds) keeps the newest of each `(pubkey, kind, d)` (1.5). | vrelay-store `cassandra/walk.rs` / `mod.rs`, the query of `addr_tag` | 30 |
| 5 | **Presence of every region.** `VRELAY_PRESENCE_<R>` sources the presence stream of every other region (`external`, `$JS.<x>.API`); `recall` asks `multi_last` of `vrelay.*.presence.<pubkey>.<kind>.<d>` (wildcards are allowed, up to 1 024 subjects, [ADR-31](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-31.md)), the newest of each address kept as now. Settings: `REGION_NAME`, `REGION_PEERS` (the other regions' names and domains). | vrelay-bus `nats.rs`, `presence_config`, `recall`, `last_of`; `subject.rs`, `presence_of`; vrelay-config | 70 |
| 6 | **The outbox of deletions** (2.5). `VRELAY_OUT_<R>` and `VRELAY_IN_<R>` made by `setup`; `Bus::tell_out(kind5, found ids)`; `Bus::remote_jobs()` (the consumer of `IN`, jobs as `jobs` gives); a job knows it is of another region. The writer: after a kind 5 of its own, `tell_out` before the acknowledgement; a remote kind 5 goes through `deletion` with `settled_everywhere` by the time it came, stores without `publish` and without an answer, and tells out the ids it found; a remote gone notice is `Bus::gone`. | vrelay-bus `nats.rs` (`setup`, a `remote_pump` beside `job_pump`), `lib.rs` (the trait, `JobInfo`), `memory.rs`; vrelay-writer `lib.rs`, `Writer::run`, `deletion`, `handle`, `put_event` | 280 |
| 7 | **The gap of a region** (2.6). `serve` publishes `vrelay.region.<r>` every `REGION_BEAT_MS` and listens on `vrelay.region.*` on the live connection; `Gaps` gains the gaps of other regions (`region`, `from_ms`); `catchup.rs` runs a round for a region's gap against that region's datacenter (change 3), tries again on the next beat; the reads within `REGION_SETTLE_SECS` also ask that datacenter and merge. Settings `REGION_BEAT_MS`, `REGION_SILENCE_MS`, `REGION_SETTLE_SECS`, `SUBS_GAP_TRIES` (built: `REGION_BEAT_PREFIX`, `REGION_CATCHUP_TRIES`, `REGION_CATCHUP_RETRY_FIRST_MS`, `REGION_CATCHUP_RETRY_MAX_MS`, `REGION_CATCHUP_MAX_EVENTS` in place of `SUBS_GAP_TRIES`, a wait doubled in place of the next beat; after a cut on a two-region test: the own region's beats as the measure of the relay's own path, the presence sources filtered, `REGION_CATCHUP_DELAY_MS`, the catch-up question by question, no round while the gap is open, the reader of another datacenter made anew, `REGION_SECOND_LOOK_MS`, `SUBS_GAP_MAX_EVENTS`; 2.6). | vrelay-bus `live.rs`, `lib.rs` (`Gaps`); vrelay `catchup.rs` (`gaps`, `round`), `reads.rs`, `relay.rs`; vrelay-config | 200 |
| 8 | **An inbox prefix per mode** (`_INBOX.vrelay.serve`, `_INBOX.vrelay.write`), so the permission of a `serve` user does not read the replies of a writer (spec/security.md 4). | vrelay-bus `nats.rs`, `NatsBus::connect` (`custom_inbox_prefix`) | 10 |

What ran **before the changes, with settings only**: one cluster of Cassandra over both
regions (the keyspace made by hand, 1.8, before `migrate`), a queue per region,
live delivery across the link. What was missing until them: deletions
across regions (6), presence of the other region (5), the catch-up after a cut
(7, which needs 3), the newest version of an address (4), and the keyspace and
its check made by `migrate` (1, 2).

## 4. What the documentation did not settle: tests on two servers

Two servers as the start (one an `eu` location, one a `us` location, 8 GB), the
files of `deploy/cluster/`, a load generator against both. Each test
has its criterion; a fail changes this design before production.

| # | Test | Pass |
|---|---|---|
| T1 | **The link is off the path of a write.** Load on both regions; drop the leaf link and the WireGuard of the ocean (`wg set wg0 peer <other> remove` on one side) for 5 min. | no `OK false`, `OK` p95 of each region within 20 % of the minute before; no error in `vrelay write`; `nodetool status` shows the other datacenter `DN` and writes go on. |
| T2 | **JetStream of a region without the other.** During the cut of T1: restart `nats` and then `vrelay write` (which runs `migrate`) in `us`. | both start; `migrate` succeeds; the queue drains. (Domains: no meta group crosses the ocean.) |
| T3 | **Live across, and its cost.** A subscriber in `us` on a key, events sent to `eu`; 10 000 such keys. | each event arrives once; latency p95 under RTT + 50 ms; the leaf link carries one copy an event (`/leafz` counters of both sides). |
| T4 | **Caught up after a cut.** As T1, subscribers in `us` on keys of events sent to `eu` during the cut (needs change 7). | after the link is back, every event of the cut reaches each subscriber once, within `REGION_SILENCE_MS` + the catch-up's pace; none twice; no connection closed. Without change 7: the count lost, as the baseline. |
| T5 | **Deletions across** (needs change 6). An event taken in `us`; its kind 5 sent to `eu` 0 ms, 50 ms, 1 s after; then the event sent again to `us`, at 1 s and at 2 min. Also during a cut. | the event is gone from both datacenters (`event`, `by_tag`, `by_author`) in every case; the resend at 2 min is refused `deleted:` in `us`; during a cut, the same within 20 s of the link's return. |
| T6 | **Two versions at once across regions.** The same address, versions put in `eu` and `us` within 10 ms, 1 000 rounds (needs change 4 for the read). | `latest` holds the newer in both datacenters every round; a `#d` question returns one version, the newer. |
| T7 | **Hints.** Cut 10 min, 1 h, 6 h under load. Measure `nodetool listpendinghints` on both sides until empty, and the count of a sample of `us`'s events in `eu`'s datacenter at `LOCAL_QUORUM`. | every row present after the hints; time to drain under `REGION_SETTLE_SECS` for 10 min and 1 h (else raise it, or the throttle); no hint dropped (`max_hints_size_per_host` not reached). |
| T8 | **Repair.** `nodetool repair --full -pr vrelay` on a server holding a week of the test's traffic. | ends within 2 h; the `OK` p95 during it within 50 % of before; no TWCS window rewritten (`sstablemetadata` min/max timestamps of the windows). |
| T9 | **Replication lag and bytes.** Events in `eu`, read in `us`'s datacenter by id at `LOCAL_ONE` in a loop. Bytes over WireGuard (`wg show transfer`) per event. | lag p99 under 1 s at the test's load; bytes an event within 2× section 1.9's estimate. |
| T10 | **A region grows.** NATS: the backup and restore of 2.7 on the two servers, with load on the other region. Cassandra: two nodes join `eu`, factor 3, repair. | no job lost, gone marks still refuse their ids (both seen in docker, 2.7); the region's outage under 10 min; `nodetool status` 300 % for `eu`; the relay of `eu` serves throughout the Cassandra part. |
| T11 | **Sources across domains** (needs changes 5, 6) at the test's load and over a cut of 1 h and of 6 h. | each message once, with its subject and headers (seen in docker for seconds, 2.2); the source resumes by itself; the lag back to 0 within a minute of the link's return. |
| T12 | **Leaf permissions.** The deny lists of `deploy/cluster/nats/` on the link. | a publish in `us` to `vrelay.eu.write.0` does not reach `eu`'s queue; live events, region beats, sources and the domain API cross; `nats server report connections` shows no other traffic. |
| T13 | **Least privilege of Cassandra.** `serve` and `write` as the role `vrelay` with `SELECT, MODIFY` on keyspace `vrelay` only; `migrate` as the admin role. | `serve`, `write` start and run the load of T1. (In docker, `cassandra/init.sh` on 5.0.9 run as uid 999 with no capabilities: `vrelay` reads `system.local` and `system_schema`, a `CREATE TABLE` is refused "Unauthorized", `cassandra`/`cassandra` refused; vrelay itself not run.) |
| T14 | **Least privilege of NATS.** The users of `deploy/cluster/nats/` for `serve`, `write`, `migrate`, with vrelay itself (async-nats, its own live connection), not the `nats` tool. | the load of T1, a `migrate`, a gap and its catch-up run with no `Permissions Violation` in the NATS log. (With the `nats` tool in docker: a `serve` publish to the queue stored, a pull and an ack as `write` passed with acks on `$JS.ACK.<stream>.<consumer>.…`, [ADR-15](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-15.md)'s first form; a `serve` publish to a gone subject refused.) |
| T15 | **A region's Cassandra down, the app.** Stop `eu`'s Cassandra 2 min. | `eu`'s writes wait in its queue and are stored after; its reads close `1013`; the app moves to `us` (or not: then the app needs a change, not the relay). |
| T16 | **Clock.** Step `us`'s clock 2 s ahead, then 70 s ahead, with a deletion every second. | at 2 s nothing comes back; at 70 s the audit fails, and the test shows the resurrection the margin guards (as a measure, not a pass). |

Each result goes into this file, as design.md does.
