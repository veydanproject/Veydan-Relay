# VRelay: the settings of Cassandra, NATS and the host

The values we run Cassandra 5.0.9 and NATS 2.15.3 with, for two machines:

- **(A)** the all-in-one server of the start: 8 vCPU, 16 GB, one SSD or NVMe,
  everything on it (vrelay serve and write, NATS, Cassandra in Docker, nginx,
  the media, the push server, a call node). One such server a region, two
  regions (`eu`, `us`), RF 1 a datacenter.
- **(B)** a dedicated node of the database and of NATS: 16 cores, 64 GB, NVMe.
  Three a region, RF 3.

Each row gives the value, the reason in one line, the source, and how to see
in production that it is right. "Inference" marks what we concluded and did
not find written; "not verified" what we could not check. Section 8 says
which file holds each value and what was tried; section 9 the tests that
load tests still owe.

What was read for this, beside the docs linked in the rows: the files of the
official image `cassandra:5.0.9-trixie` itself (`/etc/cassandra/cassandra.yaml`,
`cassandra_latest.yaml`, `jvm-server.options`, `jvm17-server.options`,
`cassandra-env.sh`, `/opt/cassandra/NEWS.txt`, the same as
[NEWS.txt of 5.0.9](https://github.com/apache/cassandra/blob/cassandra-5.0.9/NEWS.txt)),
and what the nodes said when started with these settings
(docker, memory limited; section 8, "Tried").

## 0. The short answer

1. Cassandra: a new cluster starts with the formats of 5.0
   (`storage_compatibility_mode: NONE`, BTI sstables, trie memtables off the
   heap). There is no way back to 4.x files after, and BTI cannot be turned on
   in the 4.x mode: decide it before the first data.
2. The heap of a shared box is a fifth of the machine (3 GB of 16), not the
   4.x rule of half the machine; the direct memory is given (the image counts it from
   the host, not the container); the container holds the page cache of its
   own files too, so its limit counts it.
3. The commit log syncs every second, and a write is held only when no sync
   has ended for 10 s. A node whose machine crashed (not the process) may
   miss its last second: it is repaired from the other region before its
   relay serves (5.1). Group commit is the target once the disks of the
   provider show a fast fsync (9, E1): on a slow virtual disk it cut writes to a
   tenth.
4. NATS syncs every second (not every two minutes), lets a dead client go in
   a minute, takes 512 KB at most a message, 1 024 connections; the queue
   holds 4 GiB.
5. The relay is protected on the shared box: it gets twice the CPU weight
   of the others, a memory ceiling, and the OOM killer takes it before the
   store.
6. Disk is the wall at a million users, not memory or CPU: each event is
   stored twice (its row and its index row, both with the whole text). At
   100 events a user a day a datacenter needs about 41 TB for 90 days, 16 TB
   for 30 (5.6).

## 1. Cassandra: the JVM

| Setting | (A) 16 GB, shared | (B) 64 GB, dedicated | Why | Source | How to see it |
|---|---|---|---|---|---|
| JDK | 17 (Temurin 17.0.21.1 in the image) | the same | the image runs 17; 5.0.5 made it "Full support for Java 17, it is not experimental anymore" | `java -version` in the image; NEWS.txt 5.0.5 | `docker exec … java -version` |
| Collector | G1, the image's `jvm17-server.options` as they are (`MaxGCPauseMillis=300`, `G1NewSizePercent=50`, `InitiatingHeapOccupancyPercent=70`) | G1, the same | the file shipped with 5.0 sets G1; generational ZGC needs JDK 21, which 5.0 does not run; ZGC of JDK 17 has one generation and needs heap headroom we do not have on (A) (inference); no 5.0 page recommends another | `jvm17-server.options` of the image | `nodetool gcstats` (Max GC Elapsed); `gc.log` "Pause Young" lines |
| Heap | 3 072 MB: a fifth of the machine, 1.5–4 GB | 16 GB (a quarter, at most 16 GB) | the memtables live off the heap (2.2) and BTI keeps no key cache, so the heap holds only the work in flight; what is left goes to the page cache and the other programs. 5.0's own `cassandra-env.sh` would take half the machine (`min(half, 31 744 MB)` with G1): too much beside the relay | `cassandra-env.sh` of the image (`calculate_heap_sizes`) | heap after a young GC under 60 % (gc.log `->NNNM(`); `nodetool info` "Heap Memory" |
| `MAX_DIRECT_MEMORY_SIZE` | heap / 2 = 1 536 MB, given | 8 GB | the image sets `-XX:MaxDirectMemorySize` to a quarter of `free -m`, which in a container is the host's memory, not the limit: 4 GB on (A) whatever the container | `cassandra-env.sh` (`CALCULATED_MAX_DIRECT_MEMORY_SIZE`) | `nodetool gcstats` "Direct Memory Bytes"; the command line in `/proc/<pid>/cmdline` |
| Container memory | 8 000 MB = heap + direct + memtables off heap (heap/4) + 1 GB of the JVM's own + 1.6 GB of page cache | machine − NATS − 3 GB (≈ 53 GB) | the kernel charges the pages of Cassandra's files to its cgroup: the limit is also what it may cache. Measured: a node with a 1 GB heap took 1.9 GB of anonymous memory idle, so "the JVM's own" is about 0.9 GB beside the heap; the bloom filters and compression metadata grow with the data (5.6) | `memory.stat` of the container (measured: anon 1.90 GB, file 79 MB) | `docker stats`; `memory.stat` anon under 85 % of the limit; no `oom_kill` in `memory.events` |
| `-XX:+AlwaysPreTouch` | the image's own | the same | it is already in `jvm-server.options` of 5.0; a copy in `JVM_EXTRA_OPTS` only repeats it. The 3 s first pause of a load test was the untouched heap and the cold JIT; the warm-up stays | `jvm-server.options` of the image | the first `Pause Young` of a fresh node under 200 ms |
| GC log | the image's: `gc=info,heap*=trace,age*=debug,safepoint=info,promotion*=trace`, 10 files of 10 MB in `/var/log/cassandra` | the same | an `-Xlog:gc:file=…` in `JVM_EXTRA_OPTS` comes after the image's and names the same file; the image's has the safepoints and the heap, which a pause needs | `cassandra-env.sh` (it adds its own `-Xlog:gc` only when none is in the options file; `JVM_EXTRA_OPTS` is added last) | `gc.log` has `safepoint` lines |
| Heap dump | on, one file at most: `-XX:HeapDumpPath=/var/log/cassandra/cassandra.hprof` | the same | the image names each dump by time and pid: a node that dies of OOM again and again (restart policy) writes 3 GB each time onto the disk of the data. The JVM writes no dump over an existing file | `cassandra-env.sh` (`-XX:HeapDumpPath=…cassandra-<time>-pid<pid>.hprof`, `-XX:OnOutOfMemoryError=kill -9 %p`) | a `cassandra.hprof` in the log folder is an alarm; move it away |
| How options are given | `MAX_HEAP_SIZE`, `MAX_DIRECT_MEMORY_SIZE` and `JVM_EXTRA_OPTS` in the environment (read by `cassandra-env.sh`, `JVM_EXTRA_OPTS` appended last, so a flag there wins over the files); the `jvm*-server.options` files only by replacing them | the same | the root is read-only and the config is copied to `/tmp/conf` at each start (the entrypoint of the kit's mesh): an options file of ours would be one more mount; nothing needs it now | `cassandra-env.sh`, `cassandra.in.sh` (reads `jvm-server.options` and `jvm17-server.options`) | `tr '\0' '\n' < /proc/<pid>/cmdline` |

The rule of the server kit: below 32 GB the heap is MemTotal / 5 rounded
down to 256 MB, between 1 536 and 4 096; above, a quarter, at most 16 GB.
Direct memory half the heap. NATS a sixteenth of the machine (1–4 GB), an
eighth (at most 8 GB) above 32 GB. The container of Cassandra below 32 GB:
heap × 1.75 + 1 024 + MemTotal / 10 (at most 2 048); above, all but NATS and
3 GB. A machine where Cassandra and NATS leave less than 2 GB is refused.
Results: 8 GB → heap 1 536, container 4 492, NATS 1 024; 16 GB → 3 072,
7 999, 1 024; 64 GB → 15 872, 53 191, 8 037.

## 2. Cassandra: cassandra.yaml

Every value below is a top-level key of `deploy/cluster/cassandra/overrides.yaml`
(the server kit carries the same file), put over the image's file at each
start. Values are for (A); (B) where it differs. Names and units are those
of 5.0.9 (the node printed every one in
its "Node configuration" line).

### 2.1 Formats (only for a new cluster)

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `storage_compatibility_mode` | `NONE` | `NONE` | needed for BTI; the expiry limit moves from 2038 to 2106; no 4.x node will ever join. One way only: "Now mixed 2038 and 2106 nodes are no longer possible" | NEWS.txt of 5.0.9 (top); `cassandra_latest.yaml` sets `NONE` | the start line `storage_compatibility_mode=NONE`; sstable names `da-…` |
| `sstable: {selected_format: bti}` | yes | yes | "better lookup efficiency and size … removes the index summary … does not require key caching … efficiently search in partitions spanning thousands or millions of rows" (our mailboxes and groups) | NEWS.txt 5.0 "New features"; `cassandra_latest.yaml` | files `*-bti-Partitions.db` in the data folder |
| `uuid_sstable_identifiers_enabled` | `true` | `true` | file names unique across nodes and time: a backup by file name never overwrites (5.4) | `cassandra_latest.yaml` | names like `da-3h5q_0ozu_…` |
| `memtable_allocation_type` | `offheap_objects` | `offheap_objects` | the cells of the memtables off the heap: less G1 work, a smaller heap | `cassandra_latest.yaml`; the yaml's own text | `nodetool info` "Off Heap Memory"; GC pauses |
| memtable class | `memtable = 'trie'` on every table (`vrelay migrate`, vrelay-store `cassandra/schema.rs`) | the same | "significantly reduces garbage collection load … can reliably handle higher write throughput"; "worse when … most of the writes access a very small number of partitions": ours spread over mailboxes | `cassandra.yaml` 5.0.9, the `memtable` section | `system_schema.tables` column `memtable` |

Tried: BTI with `storage_compatibility_mode: CASSANDRA_4` refuses to start:
"Selected sstable format 'bti' is not available when in storage compatibility
mode 'CASSANDRA_4'". A cluster started in the 4.x mode reaches `NONE` by two
rolling restarts (`UPGRADING`, then `NONE`, NEWS.txt), and its old files turn
BTI only when compacted (or `nodetool upgradesstables -a`): possible later, but
two restarts and a rewrite of every file. The trie memtable is a table option,
changed online by `ALTER TABLE … WITH memtable = 'trie'` (tried).

The expiry limit itself does not bind us today: `rows_of` in
`cassandra/mod.rs` stores an event whose end of life is past 2038 without a
TTL (kept for ever). Tried in the 4.x mode: a TTL ending past 2038 is refused
"exceeds maximum supported expiration date of 2038-01-19". With `NONE` that
check of the code could move to 2106 (not changed here).

### 2.2 Memtables and caches

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `memtable_heap_space`, `memtable_offheap_space` | default: a quarter of the heap each (768 MB) | default (4 GB each) | enough for flushes of tens of MB; more is fewer, larger flushes, which TWCS does not need | yaml: "If omitted, Cassandra will set both to 1/4 the size of the heap" | `MemtablePool.BlockedOnAllocation` 0 (JMX); `nodetool tpstats` MemtableFlushWriter pending 0 |
| `memtable_flush_writers` | default (2 for one data folder) | default | "Two is generally enough to flush on a fast disk" | yaml | as above |
| `key_cache_size` | `0MiB` | `0MiB` | "only relevant to SSTable formats that use key cache, e.g. BIG" | yaml | `nodetool info` "Key Cache" capacity 0 |
| `row_cache_size` | `0MiB` (default) | `0MiB` | no hot rows: every read is of a mailbox page | yaml | — |
| `file_cache_size` (chunk cache) | `256MiB` | `1024MiB` | off-heap, uncompressed chunks of the files read lately; the page cache keeps the compressed ones; default "the smaller of 1/4 of heap or 512MB" | yaml | `nodetool info` "Chunk Cache" hit rate over 50 % |
| `networking_cache_size` | default (1/16 of the heap, at most 128 MB) | default | — | yaml | — |
| `disk_access_mode` | default `mmap_index_only` | default | the index files mapped, the data read through the chunk cache; no change | the start line | `vm.max_map_count` (4) |

### 2.3 The commit log, and what a crash loses

The promise (design.md 1): a client's `OK` comes after the store confirmed
the write at `LOCAL_QUORUM`. With RF 1 a datacenter that is one node.

| Mode | What an OK means | A crash of Cassandra or its container | A crash of the machine (kernel, power, a reset of the VM) |
|---|---|---|---|
| `periodic`, 10 s (the image) | in the memtable and the commit log's pages | nothing lost: the pages are the kernel's | up to 10 s of OK'd writes lost on that node |
| `periodic`, 1 s, lag block 10 s (ours) | the same | nothing lost | up to 1 s lost on that node (up to 10 s while its disk stalls) |
| `group`, window w | on disk | nothing lost | nothing lost |
| `batch` | on disk, a sync a write | nothing | nothing |

What was lost on one node is in the other region: each write goes to the
replica of every datacenter at once, and the other region's copy is not
waited for but is sent (cluster.md 1.2). Hints do not bring it back (the
node that lost it was the coordinator). So a node whose machine went down
uncleanly runs `nodetool repair --full vrelay` against the other region
before its relay takes clients (5.1). Inference: the window of a loss in
both regions is the 82 ms of the ocean plus the second.

Measured (cassandra-stress write, 128 threads, one node of
1 GB heap; its disk is a virtual disk of WSL with a slow fsync):

| Mode | Writes a second | Mean | p99 |
|---|---|---|---|
| `periodic` 10 s | 29 300 | 4.3 ms | 72 ms |
| `periodic` 1 s, lag block 10 s | 28 000 | 4.4 ms | 74 ms |
| `group` 10 ms | 3 100 | 40.5 ms | 45 ms |

Serial writes from cqlsh under `group` 10 ms took 10 ms each. Group commit is
as fast as the disk's fsync: a tenth here, near periodic on an NVMe that
syncs in a millisecond (inference). In a load test a virtual disk stalled a sync
for 14 s: under `group` every write waits that long; under ours writes go on
until no sync has ended for 10 s.

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `commitlog_sync` | `periodic` | `periodic`, then `group` after E1 | above | yaml: "periodic … where writes may be acked immediately"; "group mode will wait up to commitlog_sync_group_window between flushes" | — |
| `commitlog_sync_period` | `1000ms` | `1000ms` | a loss of a second at most; a sync a second costs nothing measurable (above) | yaml | the WARN "Out of N commit log syncs over the past …s with average duration of …ms, N have exceeded the configured commit interval" must not repeat |
| `periodic_commitlog_sync_lag_block` | `10000ms` | `10000ms` | its default is 1.5 × the period (1.5 s): a 2 s stall of a virtual disk would hold every write | yaml: "the number of milliseconds to block writes while waiting for a slow disk flush" | the same WARN; `CommitLog.WaitingOnCommit` (JMX) |
| `group` (later) | `commitlog_sync_group_window: 5ms` and `commitlog_sync_period: 0ms` | the same | tried: `group` with the image's `commitlog_sync_period` refuses to start ("Group sync specified, but commitlog_sync_period found"); the override file can only replace a line, so the period is set to 0 | the start error, 5.0.9 | — |
| `commitlog_segment_size` | `32MiB` (default) | default | "almost always fine"; the largest mutation is half of it (16 MiB), above our 128 KiB events | yaml | — |
| `commitlog_total_space` | `2048MiB` | `8192MiB` (default) | on (A) the commit log shares the disk with everything: 2 GB of it, flushed sooner | yaml: "the smaller of 8192, and 1/4 of the total space of the commitlog volume" | `du -sh /opt/vrelay/data/cassandra/commitlog` |
| commit log on its own disk | no (one disk) | yes, when the node has two NVMe | on (A) the commit log, the sstables, NATS and the logs share one device: a compaction or a NATS sync competes with the commit log's sync (the 14 s of a load test). `trickle_fsync` spreads the sstable writes | inference; production page has nothing on it | iowait; the sync WARN above |
| `trickle_fsync` | `true` (10 MiB) | `true` | an sstable written in 10 MiB syncs, not one burst at its end that stalls the commit log | `cassandra_latest.yaml` sets it | — |

### 2.4 Compaction

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `concurrent_compactors` | `2` | `4` | the yaml's default is "the smaller of (number of disks, number of cores), with a minimum of 2"; on (A) two cores of eight at most for compaction, so the relay keeps its own | yaml | `nodetool compactionstats` pending under 20 |
| `compaction_throughput` | `64MiB/s` (default) | `256MiB/s` | at 5 000 events a second (a load test) Cassandra writes 17 MB/s; tiers and windows write each byte about four to six times: 64 MiB/s keeps up on average, a peak waits (inference) | yaml | pending compactions; `nodetool getcompactionthroughput` |
| Strategy, `event`, `by_tag`, `by_author` | TWCS, window = `max(bucket, ⌈RETENTION_DAYS / 30⌉ days)`: 3 days at 90, 1 day at 30 | the same | most rows die by TTL in the order they came: a window whose rows have all expired is dropped as a file. The 5.0 page asks for "approximately 20-30 windows" and gives 90 days with 3-day windows; 1-day windows gave 90 | [TWCS](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/compaction/twcs.html) | `nodetool tablestats` SSTable count ≈ windows + 4; `sstableexpiredblockers` |
| Strategy, `latest`, `addr_tag`, marks, `stats_*` | UCS `L4` (levelled), as now | the same | written again and again, read by partition; "UCS can accomplish the same compaction as TWCS" but its tiers mix old and new, so the TTL'd bulk stays on TWCS | [UCS](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/compaction/ucs.html) | sstables a read (`nodetool tablehistograms` "SSTables") under 4 |
| `unsafe_aggressive_sstable_expiration` | off | off | "can lead to data loss or deleted data re-appearing": NIP-09 tombstones live in the same tables | TWCS page | — |
| `unchecked_tombstone_compaction`, `tombstone_threshold`, `tombstone_compaction_interval` | defaults (false, 0.2, 1 day) | defaults | a window holding forever-kept events beside TTL'd ones is rewritten once alone when a fifth of it has expired; enough (inference) | TWCS page | the size of old windows falls after their TTL + 10 days |

A window is changed online (`ALTER TABLE … WITH compaction = {…,
'compaction_window_size': '4320'}`): larger windows merge neighbours, smaller
ones leave the old files as they are ("TWCS can not split existing
SSTables"). Not hard to change.

What TWCS leaves behind (inference, from how TWCS picks files): a replaceable
version whose `event` row was written one window and removed in a later one
leaves both the row and its tombstone for ever, as no compaction ever takes
the two windows together. Bounded by the versions replaced across a window
(a profile edited, a relation rewritten days later), not by the
heartbeats of 30391, which are replaced within minutes, inside one window. A
table of its own on UCS for those rows (as `addr_tag` is for their index rows)
removes it; `latest` holds the text of every current version, so such a table
can be filled later from it: not urgent.

`gc_grace_seconds` stays as cluster.md 1.4 has it: 10 days on the tables with
deletions (weekly repair, 7 < 10), an hour on the marks. Its cost: an expired
row stays 10 days past its TTL (TWCS drops a window only when its newest
expiry is older than `gc_grace_seconds`; inference from the meaning of
`gc_grace`): 11 % more disk at 90 days, 33 % at 30. Not lowered: the same
tables hold NIP-09 tombstones, and RF 1 a datacenter has no other copy in the
region to fix one that was missed.

### 2.5 Compression on disk

| Setting | (A), (B) | Why | Source | How to see it |
|---|---|---|---|---|
| `event`, `by_tag`, `by_author`, the rest | LZ4, 16 KiB chunks (default) | the text of a gift wrap is base64 of ciphertext: measured ratio 0.91 on random hex here; Zstd cannot do much better on such text (inference); the compression metadata costs 8 bytes a chunk off the heap: 0.5 GB a TB at 16 KiB, 2 GB at 4 KiB | [production](https://cassandra.apache.org/doc/5.0/cassandra/getting-started/production.html): "LZ4Compressor is the default and recommended … 16KB starting with Cassandra 4.0"; measured: 4 552 bytes of metadata for 8.5 MB | `nodetool tablestats` "SSTable Compression Ratio", "Compression metadata off heap memory used" |
| `latest` | LZ4, 4 KiB chunks (`vrelay migrate`, vrelay-store `cassandra/schema.rs`) | point reads of one row of 1–4 KB; a small table | the same page: "a compression chunk length that is too large can lead to significant overhead when reading small records" | `nodetool tablehistograms vrelay latest` read latency |
| `crc_check_chance` | `1.0` (default) | one copy in the region: a bad block must be seen | — | `nodetool tablestats` |

### 2.6 Threads, requests, timeouts

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `concurrent_writes` | `32` (default) | `128` | "(8 * number_of_cores) is a good rule of thumb"; on (A) Cassandra has four or so of the eight | yaml | `nodetool tpstats` MutationStage pending 0, blocked 0 |
| `concurrent_reads` | `32` (default) | `64` | "16 × drives"; NVMe takes more | yaml | ReadStage pending |
| `concurrent_counter_writes` | default | default | no counters | — | — |
| `native_transport_max_threads` | `128` (default) | `128` | the relay bounds its own calls (256 reads + 256 writes at most, the adaptive limit) | yaml | Native-Transport-Requests blocked 0 |
| `native_transport_max_request_data_in_flight`, `…_per_ip` | default (a tenth / a fortieth of the heap) | default | the bounds of bytes in flight; ours stay under them (256 puts of 2–5 KB) | the start line prints them (not in the 5.0.9 yaml's text; not verified in a doc) | — |
| `native_transport_timeout` | `12s` (default) | default | a request queued that long is dropped; lowering it under the relay's 2 s would also cut the DDL of `migrate` (not verified how it applies to schema statements) | the start line | — |
| `write_request_timeout` | `1500ms` (default 2000) | `1500ms` | under the relay's `STORE_REQUEST_TIMEOUT_MS` (2 000): the node answers "timeout" before the driver gives up, and stops working for a request no one waits for; above the longest healthy write with a G1 pause (300 ms target) and the limiter's 500 ms | yaml: "How long the coordinator should wait for writes to complete" | `nodetool proxyhistograms` write p99 far under it; WriteTimeout count in the writer's log |
| `read_request_timeout` | `1500ms` (default 5000) | `1500ms` | the same rule: 5 s let the node read for 3 s after the relay had retried | yaml | `proxyhistograms` read p99 |
| `range_request_timeout` | `10000ms` (default) | default | only `vrelay export` scans | yaml | — |
| `internode_timeout` | `true` | `true` | a replica counts the timeout from the coordinator's start, not its own receipt (needs synced clocks, which cluster.md 1.6 makes a rule) | yaml (`# internode_timeout: true`) | — |

The rule for the timeouts: relay `STORE_SPECULATIVE_MS` (200) < relay
`STORE_LIMIT_LATENCY_MS` (500) < Cassandra read/write timeout (1 500) <
relay `STORE_REQUEST_TIMEOUT_MS` (2 000). A server timeout longer than the
driver's does work for nobody under overload; one shorter than a GC pause
plus a healthy answer turns a pause into errors.

### 2.7 Tombstones, batches, guardrails

| Setting | (A), (B) | Why | Source | How to see it |
|---|---|---|---|---|
| `tombstone_warn_threshold`, `…_failure_threshold` | `1000`, `100000` (defaults) | a read of `latest` for an address replaced every 5 minutes (the keeper's 30391) passes up to 2 880 tombstones of `seen` in 10 days: it warns, as it should; nothing of ours comes near 100 000 (inference from the statements) | yaml | the WARN "Read N live rows and M tombstone cells"; `nodetool tablestats` "Maximum tombstones per slice" |
| `batch_size_*` | defaults | the code writes no batch (cassandra/mod.rs, its first lines) | — | — |
| `read_thresholds_enabled` | `true`; `coordinator_read_size_warn_threshold: 16MiB`, `local_read_size_warn_threshold: 8MiB` | a page of 500 events of 128 KiB at most is 64 MB: a warning names a reader of large events | yaml (5.0) | WARN lines of the reads |
| `partition_size_warn_threshold` | `100MiB` | a hot mailbox or group a day; then `STORE_SHARD_ROWS` (3.1) | NEWS.txt 5.0 "New Guardrails" | WARN at compaction |
| `partition_tombstones_warn_threshold` | `10000` | names the partitions of replaced versions | the same | WARN at compaction |
| `column_value_size_warn_threshold`, `…_fail_threshold` | `256KiB`, `1MiB` | an event is 128 KiB at most: a larger value is our bug, refused | the same | the writer logs the refusal |
| `items_per_collection_warn_threshold` | `200` | `seen` holds the versions not yet removed: a few | yaml | WARN |
| `partition_keys_in_select_warn_threshold`, `…_fail_threshold` | `200`, `1000` | `IN` of last seen asks 100 keys (stats.md 8) | yaml | — |
| `page_size_warn_threshold` | `5000` | our pages are 500 | yaml | — |
| `data_disk_usage_percentage_warn_threshold`, `…_fail_threshold` | `60`, `90` | 60 % is the headroom compaction and a repair need (5.6); at 90 % writes are refused before the disk fills (Cassandra stops at a full disk, `disk_failure_policy`) | yaml | WARN; the disk number of the agent of the server |

The guardrails "are only applied to regular user queries, and superusers and
internal queries are excluded" (NEWS.txt): `vrelay migrate` runs as the
superuser and is not held by them; `serve` and `write` run as
`vrelay`, which is. A soft limit is a client warning and a log line, a hard
one aborts the query; those checked at compaction only log.

### 2.8 Hints, streaming, the ocean

cluster.md 1.3 set the hints; checked against the 5.0.9 yaml: the names and
units are right (`max_hint_window: 24h`, `max_hints_size_per_host: 16384MiB`,
`max_hints_delivery_threads: 4`, `hinted_handoff_throttle: 4096KiB`).
The throttle is per thread and "reduced proportionally to the number of nodes
in the cluster" (two nodes: the full rate; three: half): 16 MiB/s at the
start, less later.

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `hints_compression` | LZ4 | LZ4 | a day of the other region's writes is many GB; "If omitted, hints files will be written uncompressed" | yaml | `du` of `hints/` |
| `auto_hints_cleanup_enabled` | `true` | `true` | removes the hints of a node removed from the cluster | yaml | — |
| `max_hints_size_per_host` | `16384MiB` | `65536MiB` | a cut of a day at the start; at a million users a day of hints is far more (5.6): past the cap a repair heals | yaml | `nodetool listpendinghints` (the store-health file has it) |
| `inter_dc_stream_throughput_outbound`, `entire_sstable_inter_dc_stream_throughput_outbound` | `24MiB/s` (defaults) | `64MiB/s` | a rebuild over the ocean shares the uplink of the users on (A); 1 TB takes 12 h at 24, 4.5 h at 64 | yaml | `nodetool netstats` |
| `stream_entire_sstables` | `true` (default) | `true` | zero-copy streaming | yaml | — |
| `internode_compression` | `dc` (default) | `dc` | "traffic between different datacenters is compressed" | yaml | `wg show` bytes an event (T9) |
| `inter_dc_tcp_nodelay` | `false` (default) | `false` | no write waits for the ocean (`LOCAL_QUORUM`): fewer, fuller packets | yaml | — |
| `internode_tcp_user_timeout`, `internode_streaming_tcp_user_timeout` | `30s`, `300s` (defaults) | defaults | a dead link is found without keepalive | yaml | — |
| `num_tokens` | `16` (as the kit) | `16` | the production page: 16 is "Not recommended for clusters over 50 nodes", 8 "~10 % variance"; we stay well under 50. Fixed for the life of a node | [production](https://cassandra.apache.org/doc/5.0/cassandra/getting-started/production.html) | `nodetool status` ownership even |
| `allocate_tokens_for_local_replication_factor` | `3` (the yaml's default) | `3` | tokens placed for the RF the region will have | yaml 5.0.9 | — |
| Snitch, racks | `GossipingPropertyFileSnitch`, rack `r1` | one rack a failure domain (`r1`, `r2`, `r3` when the three nodes sit on different hosts of a provider) | "Correctly configuring or changing racks after a cluster has been provisioned is an unsupported process": a node keeps its rack for life; a new node may bring a new rack | production page | `nodetool status` |

### 2.9 Disks, snapshots, logs, encryption

| Setting | (A), (B) | Why | Source | How to see it |
|---|---|---|---|---|
| `disk_failure_policy` | `stop` (default) | the node stops gossip and CQL, its health check fails, the relay's limiter holds the writes in the queue | yaml | the health file `status: down` |
| `commit_failure_policy` | `stop` (default) | the same | yaml | — |
| `auto_snapshot` | `true` (default), `auto_snapshot_ttl: 30d` | a dropped or truncated table can come back; the snapshot goes by itself after 30 days | yaml: "The STRONGLY advised default of true" | `nodetool listsnapshots` |
| `incremental_backups` | `false` (default) | backups are snapshots (5.4) | — | — |
| `snapshot_before_compaction` | `false` (default) | — | — | — |
| audit log | off for now | the override file takes one line a key; `audit_logging_options` is a block of the image's yaml, so a one-line value cannot replace it. Later: DDL, DCL and AUTH only (the entrypoint must learn to replace a block) | yaml | — |
| full query log | off (default) | — | — | — |
| `transparent_data_encryption_options` | off (default); LUKS under `/opt/vrelay/data`, as security.md 11 says | Apache's TDE covers "commitlog, hints" only, not the sstables: confirmed | yaml: "only the following file types are supported … commitlog, hints" | — |

## 3. Cassandra: the schema

### 3.1 The partitions at a million users

Per row on disk about 1.7 KB (the 3.4 KB an event of a load test is its row in
`event` and one in `by_tag`). Partition sizes a day bucket (inference from the
statements and the traffic of the app):

| Table, key | What grows it | At a million users | Risk | Decision |
|---|---|---|---|---|
| `event (id)` | one event a partition | 1–4 KB | none; but the most partitions: its bloom filter is the largest off-heap cost (5.6) | keep `bloom_filter_fp_chance` 0.01: a read by id checks every window |
| `by_tag (p, pubkey, day)` | a mailbox: wraps, receipts | 200 events a day ≈ 340 KB; a recipient of 60 000 a day (a bot, a support account) ≈ 100 MB | the hot recipient | the guardrail warns at 100 MB; `STORE_SHARD_ROWS` 50 000 to be tried in a load test (E9); it can be turned on later, as the marks record the shards |
| `by_tag (h, group, day)` | a group of 50 000: its messages, not its receipts | 10 000 messages a day ≈ 17 MB; 60 000 ≈ 100 MB | a very busy channel | the same |
| `by_tag (e, id, day)` | reactions and replies to one post | a post of 100 000 reactions ≈ 170 MB in a day | a viral post | the same |
| `addr_tag (d, community, day)` | the keeper's 30391 every 5 minutes: 288 rows and 287 deletes a day | small; 287 tombstones a read | none | as is |
| `by_author (pubkey, day)` | group messages, each by a fresh key: a partition a message, and a mark in `author_buckets` | billions of one-row partitions | bloom memory, two writes a group message for an index nobody asks (inference: no client asks `authors` of a one-time key) | `bloom_filter_fp_chance` 0.1 on both (`vrelay migrate`, vrelay-store `cassandra/schema.rs`); proposal for the code: skip `by_author` and its mark for kinds signed by one-time keys (a NIP-01 question by `authors` of such a kind would then find nothing) |
| `tag_buckets`, `author_buckets` | a row a key a day it was used | 365 rows a year a key | none | as is |
| `latest (pubkey)` | a row a kind and `d`; `seen` | a user's profile, relations, link codes: KB to a few MB | `seen` tombstones on an address replaced often (2.7) | as is |
| `stats_last_seen (pubkey)` | one row, written again every 30 min while connected | 1 M rows, 560 writes a second | overwritten cells until compaction (UCS) | as is |
| `stats_day` | a row a node a day | tiny | — | — |

### 3.2 Table options

| Option | Decision | Why | Change later |
|---|---|---|---|
| `default_time_to_live` | 0 everywhere, as now | every write gives its TTL (`USING TTL ?`); `USING TTL 0` means "none" and would override a table default anyway (tried: TTL 0 read back as null on a TWCS table, and no warning to a non-superuser) | online |
| `bloom_filter_fp_chance` | 0.01 (`event`, `by_tag`, `latest`, `tag_buckets`, `addr_tag`), 0.1 (`by_author`, `author_buckets`) | bits a key ≈ 9.6 at 0.01, 4.8 at 0.1; measured 1.25 bytes a partition at 0.01 (5 008 bytes for 4 002) | online; new files only |
| `read_repair` | `'NONE'` on the TWCS tables, `'BLOCKING'` on the rest (`vrelay migrate`, vrelay-store `cassandra/schema.rs`) | a read repair writes old rows into today's window ("read requests for old data cause read repairs that pull old data into the current memtable", TWCS page). With RF 1 a datacenter and `LOCAL_QUORUM` a read meets one replica and repairs nothing anyway; it matters at RF 3. `latest` keeps `BLOCKING`: its read after write needs monotonic quorum reads. cluster.md 1.4 said `BLOCKING` everywhere; this replaces it for three tables | online |
| `speculative_retry` | `99p` (default) | at RF 1 a datacenter there is no second local replica; at RF 3 the driver speculates first (`STORE_SPECULATIVE_MS`) | online |
| `caching` | default | BTI uses no key cache; no row cache | online |
| `memtable` | `'trie'` | 2.1 | online |
| `compression` | 2.5 | | online; new files |
| `gc_grace_seconds` | as cluster.md 1.4 | 2.4 | online, but a lower value needs the repair cadence first |

The ALTERs for a keyspace made already (online, each takes effect for new
files; the window change merges neighbours over the next days):

```sql
ALTER TABLE vrelay.event     WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'MINUTES', 'compaction_window_size': '4320'} AND read_repair = 'NONE' AND memtable = 'trie';
ALTER TABLE vrelay.by_tag    WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'MINUTES', 'compaction_window_size': '4320'} AND read_repair = 'NONE' AND memtable = 'trie';
ALTER TABLE vrelay.by_author WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'MINUTES', 'compaction_window_size': '4320'} AND read_repair = 'NONE' AND memtable = 'trie' AND bloom_filter_fp_chance = 0.1;
ALTER TABLE vrelay.author_buckets WITH memtable = 'trie' AND bloom_filter_fp_chance = 0.1;
ALTER TABLE vrelay.latest    WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4};
ALTER TABLE vrelay.addr_tag  WITH memtable = 'trie';
ALTER TABLE vrelay.tag_buckets WITH memtable = 'trie';
ALTER TABLE vrelay.stats_day WITH memtable = 'trie';
ALTER TABLE vrelay.stats_last_seen WITH memtable = 'trie';
```

(4320 minutes is the 3-day window of 90 days; 1440 at 30 days.)

### 3.3 What must be decided before the first production data

1. `storage_compatibility_mode: NONE` and BTI (2.1): later costs two rolling
   restarts and a rewrite of every file.
2. `num_tokens` 16 and the rack of each node (2.8): fixed for a node's life.
3. `STORE_MAILBOX_BUCKET_DAYS` 1 (config.md: "a change does not find the old
   partitions").
4. **The text twice.** Every index row carries the whole event, so a gift
   wrap is stored twice and a group message three or four times; this
   doubles the disk of a million users (5.6). The other way, index rows
   without the text and a read of `event` by id for each, costs a random read
   an event through every TWCS window (the bloom filters) for every mailbox
   page. Changing it later means writing every index again. A decision for
   the operators, with E10 under load; this document keeps the text (the reads
   of mailboxes are the hot path).
5. The keyspace's replication and the region names (cluster.md 0, 1.1).

Everything else here is an ALTER, a rolling restart or a reload.

### 3.4 The driver (scylla 1.10 against Cassandra 5.0)

| Setting | Decision | Why | Source | How to see it |
|---|---|---|---|---|
| The driver | as is | "Although optimized for Scylla, the driver is also compatible with Apache Cassandra" | [rust driver](https://rust-driver.docs.scylladb.com/stable/) | the log says "No sharding information received": expected on Cassandra |
| Load balancing | `DefaultPolicy`, token-aware, this datacenter, no failover (as now) | cluster.md 1.2 | `cassandra/mod.rs` `session_in` | token-aware on Cassandra: not verified in a doc; check at RF 3: `nodetool proxyhistograms` coordinator counts equal per node |
| Pool | `STORE_POOL_PER_NODE` 2 (as now) | a CQL connection takes 32 768 streams; two keep one stuck connection from stopping all | — | E8 at RF 3 |
| Prepared statements, idempotent, page 500 | as now | every statement prepared, idempotent (`set_is_idempotent(true)`), the guardrail warns at 5 000 | `cassandra/mod.rs` `Stmts::prepare` | — |
| Speculative execution | `STORE_SPECULATIVE_MS` 200 (as now) | useless at RF 1 a datacenter (one node in the plan), harmless; at RF 3 it outruns a paused node (design.md 5) | — | — |
| Compression on the wire | none (as now) for this datacenter; proposal: LZ4 for the reader of another datacenter only (its answers cross the ocean) | loopback and the region's own network cost nothing; not verified that the session builder's LZ4 works with Cassandra 5.0 | — | `wg show` bytes during a catch-up |

## 4. Cassandra: the host and Docker

| Setting | Where | (A), (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `vm.max_map_count = 1048575` | host, `/etc/sysctl.d/90-vrelay.conf` (the server kit) | both | the index files are mapped | [DataStax, recommended settings](https://docs.datastax.com/en/cassandra-oss/3.x/cassandra/install/installRecommendSettings.html) | `sysctl vm.max_map_count` |
| Swap | `vm.swappiness = 1` on the host; `memswap_limit` = `mem_limit` for Cassandra and NATS (the kit's compose) | both | "Failure to disable swap entirely can severely lower performance"; the box runs other things, so swap stays for them but never takes the JVM | the same page; the node's own start check: "Is swap disabled? : false" | `SigarLibrary` WARN at the start; `vmstat` si/so 0 |
| `vm.zone_reclaim_mode = 0` | host | both | NUMA machines | the same page | — |
| Transparent huge pages | `enabled madvise`, `defrag never` by `vrelay-host-tuning.service` (the server kit) | both | "echo never > …/transparent_hugepage/defrag" | the same page | `cat /sys/kernel/mm/transparent_hugepage/defrag` |
| Readahead | 8 KB on the disk of `/opt/vrelay/data` (the same unit) | both | Cassandra 5.0.9 warns at its start: "It is recommended to set this value to 8KB (or lower) on SSDs" (a test host had 8 192 KB); the Apache production page gives 4 KB for SSD as a start | the node's start WARN; [production](https://cassandra.apache.org/doc/5.0/cassandra/getting-started/production.html) | that WARN gone; `blockdev --getra` |
| I/O scheduler | `none` (the kernel's default for NVMe and virtio) | both | "deadline or noop" | DataStax page | `cat /sys/block/*/queue/scheduler` |
| File and process limits | `nofile 100000`, `memlock -1`, `nproc 32768` in the kit's compose | both | "nofile 100000", "nproc 32768", "memlock unlimited" | DataStax page; the node's start check "nproc limit adequate? : true" | the start check line |
| TCP keepalive | `net.ipv4.tcp_keepalive_time = 60`, `intvl 10`, `probes 6` (host) | both | a peer gone without a word (a provider's NAT, WireGuard) is found in two minutes on sockets that ask keepalive; the WireGuard tunnel itself keeps its UDP alive (`PersistentKeepalive`) | not verified in a Cassandra doc (inference) | — |
| TCP buffers | `rmem_max`, `wmem_max` 16 MB, `tcp_rmem`, `tcp_wmem` up to 16 MB (host) | both | one stream across 82 ms needs a window of RTT × rate | DataStax page (the same numbers) | rebuild rate in `nodetool netstats` |
| Time | chrony (cluster.md 1.6) | both | — | — | `chronyc tracking` |
| Networking | the host's network (the kit's mesh) | both | no NAT, no docker-proxy between the relay and its store. The kit's single-server layout publishes 9042 on 127.0.0.1 through docker's userland proxy, a copy of every byte (inference); the start is the mesh, so it is not changed here | — | — |
| Overlay | none for the data: bind mounts of `/opt/vrelay/data` | both | the overlay is only the read-only root | — | — |
| Data folder | `/opt/vrelay/data/cassandra` on the host disk; on (B) its own NVMe mounted there, ext4 or XFS | both | — | — | — |
| OOM | `oom_score_adj: -500` Cassandra, `-300` NATS (the kit's compose); the relay `OOMScoreAdjust=300`, the writer `200` (the kit's units) | (A) | the limits of the containers keep each in its box; a global OOM (the programs outside containers) takes the relay, which comes back in seconds, before the store, which replays its commit log | inference | `journalctl -k | grep -i oom` |
| `nodetool` for the health file | `docker exec … nodetool` as root of the host, JMX on the container's loopback (as now) | both | no password, no port | the kit's store-health timer (stats.md 13) | the health file every minute |

## 5. Cassandra: operations

### 5.1 Repair

- **RF 1 a datacenter** (the start): each range has two replicas, one a
  region. `nodetool repair --full -pr vrelay` on each node in its turn
  compares the two and streams what one lacks. It is the only thing that
  heals what hints did not: a hint past 24 h or 16 GiB, and the second of a
  machine that crashed (2.3). The weekly timer of cluster.md stays.
- **After an unclean stop of a machine** (the kernel's log of the previous boot
  ends without a shutdown; `journalctl -b -1 -n 5`): `nodetool repair --full
  vrelay` (all ranges, not `-pr`) on that node before its `vrelay serve`
  starts. Proposal for the kit: a unit at boot that sees the boot before
  ended without a shutdown and holds `vrelay serve` until that repair has
  run; not built.
- **Incremental repair** ("the default repair type" of 5.0, the repair page as
  cluster.md cites it): not now. A full repair reads every file of the node;
  while a node holds under 500 GB that is an hour or two (T8). Past that,
  incremental every day and full every four weeks (the page's "an
  incremental repair every 1-3 days, and a full repair every 1-3 weeks"),
  decided with T8's numbers.
- The auto repair scheduler of 5.0.8 stays off (cluster.md 1.3: the JVM
  property "is non-reversible", NEWS.txt 5.0.8).

### 5.2 After a change of the cluster

`nodetool cleanup vrelay` on each node of a datacenter that gained a node,
one node at a time (cluster.md 1.8). A cleanup rewrites every file: it needs
the free space of its largest table's largest file.

### 5.3 Snapshots and backup

Tooling: `nodetool snapshot` and `rclone`, not Medusa (fewer moving parts;
Medusa's support of 5.0 not verified).

- Daily: `nodetool snapshot -t d$(date +%F) vrelay`, then
  `rclone copy --immutable` of each `snapshots/d<date>` folder to object
  storage, then `nodetool clearsnapshot -t d<date-7> vrelay`. With
  `uuid_sstable_identifiers_enabled` a file name never repeats, so the copy
  sends only files that are new since yesterday: the old TWCS windows are
  never rewritten (inference: the daily upload is about a window's new data).
- The schema with it: `cqlsh -e 'DESCRIBE KEYSPACE vrelay'`.
- What it is for: our own bug that deletes, a lost region. The other region
  is the live copy.
- The drill, monthly: a container of the same image, the files of one table
  copied into its data folder, `nodetool import vrelay event <dir>`, a count of
  a known mailbox. Pass: the count matches the source at the snapshot's
  time.

### 5.4 The ten numbers to watch

| # | Number | Where | Warn | Alarm |
|---|---|---|---|---|
| 1 | pending compactions | `nodetool compactionstats` (the health file has it) | > 20 for 30 min | > 100 |
| 2 | dropped messages by type (MUTATION, READ, HINT, *_RSP) | `nodetool tpstats` "Message type / Dropped" | any in 5 min | > 100 in 5 min |
| 3 | blocked stages (MutationStage, ReadStage, Native-Transport-Requests, MemtableFlushWriter) | `nodetool tpstats` "Blocked" | any | sustained 1 min |
| 4 | p99 local write and read latency, `event`, `by_tag`, `latest` | `nodetool tablehistograms vrelay <t>` | write > 20 ms, read > 50 ms | write > 200 ms, read > 500 ms (the relay's limiter cuts at 500) |
| 5 | coordinator p99 | `nodetool proxyhistograms` | > 100 ms | > 1 000 ms |
| 6 | GC: the longest pause, heap after GC | `nodetool gcstats`; `gc.log` | pause > 500 ms; heap after young GC > 60 % | pause > 1 500 ms (the request timeout); > 80 % |
| 7 | tombstones a read | `nodetool tablestats` "Maximum tombstones per slice"; WARN lines | > 1 000 | > 10 000 |
| 8 | pending hints | `nodetool listpendinghints` (health file) | > 0 for 1 h | growing for 6 h |
| 9 | disk of the data | `df /opt/vrelay/data` | > 60 % | > 75 % |
| 10 | memory of the container | `docker stats`, `memory.stat` anon / limit | > 85 % | an `oom_kill` in `memory.events` |

And the commit log WARN of 2.3 (any).

Free disk each strategy needs (inference from how they compact): TWCS the
size of one window (it is merged into one file when it closes) plus 10 %;
UCS levelled with shards of 1 GiB a few GB; a full repair's streams and
a cleanup the largest file. Hence the warning at 60 %.

### 5.5 Disk by the number

Per event per datacenter (RF 1): 3.4 KB (measured in a load test). Days on disk: the term
of keeping, 10 days of `gc_grace_seconds`, two windows (the one not dropped
yet, the one being merged). Overhead of compaction and snapshots: 15 %
(inference).

```
disk of a datacenter = events a day × 3.4 KB × (RETENTION_DAYS + 10 + 2 × window) × 1.15 × RF
disk to buy           = that / 0.6        (the 60 % line)
```

A million users who each cause 100 stored events a day (a DM is two wraps,
its receipts more; an assumption, to be replaced by a measured count):

| | 90 days (window 3) | 30 days (window 1) |
|---|---|---|
| a datacenter, RF 1 | 340 GB a day × 106 × 1.15 ≈ 41 TB | × 42 × 1.15 ≈ 16 TB |
| a datacenter, RF 3 | ≈ 124 TB | ≈ 49 TB |
| nodes of 2 TB of data each (B), RF 3 | ≈ 62 | ≈ 25 |

Profiles and relations kept for ever are small beside it (`latest`: KB a
user). At 50 events a user a day halve it; at 200 double it. A node of 2 TB
of data: bloom filters ≈ 1.2 bytes × its partitions (~1 GB), compression
metadata 0.5 GB a TB (1 GB): within (B)'s off-heap room. Repair and a rebuild
over the ocean take a night for 2 TB at 64 MiB/s.

## 6. NATS

### 6.1 The server

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `max_payload` | `512KB` (default 1 MB) | `512KB` | the largest message is an event of 128 KiB and its headers (the stream's `max_msg_size` is 132 096); the writer's batched answers stay under the server's `max_payload` by themselves (`outbox_task`); "It is not recommended to use values over 8MB" | [resource management](https://docs.nats.io/running-a-nats-service/configuration/resource_management) | an error `maximum payload exceeded` in a log |
| `max_connections` | `1024` (default 64K) | `4096` | only vrelay (a few connections a process), the kit's `nats` and the leaf links connect | [configuration](https://docs.nats.io/running-a-nats-service/configuration) | `/varz` `connections` |
| `max_subscriptions` (a connection) | `0` (unlimited, default) | `0` | the relay's live connection holds every key its clients listen on, and the leaf link the interest of the other region: a cap there cuts the relay itself | the same page: "per client and leafnode accounts connection" | `/connz?subs=1` subscriptions of the live connection |
| `max_pending` | `64MB` (default) | default | a relay slower than the bus is closed as slow and catches up from the store (design.md 3) | the same | `/varz` `slow_consumers` |
| `write_deadline` | `10s` (default) | default | — | the same | — |
| `ping_interval`, `ping_max` | `20s`, `3` (defaults 2 min, 2) | the same | a relay that died without a word holds its subscriptions until found: a minute, not four to six, of live traffic sent into a dead socket. The relay pings every 10 s itself (`BUS_PING_SECS`) | the same | `/connz` `last_activity` |
| `max_control_line` | `4KB` (default) | default | our longest subject is a gone subject of 90 bytes | the same | — |
| Accounts | VRELAY and SYS (as now) | the same | per-account `max_connections`, `max_subscriptions`, `max_payload` exist under `accounts.<name>.limits` (reloadable) | [account limits](https://docs.nats.io/reference/config/accounts/limits/) | the syntax not tried here |

The finding of a client that could make millions of subscriptions: the
guard belongs in the relay, not in NATS. A connection may hold 200
subscriptions of 200 filters, each with hundreds of `authors` or tag values;
each distinct key is a subscription of the relay's live connection (0.2 KB in
the relay, and a subscription in NATS and across the leaf link). A cap in
NATS would cut the live connection of every client of that relay. Built in
the relay: `SUBS_MAX_KEYS_PER_SUB` (5 000) and `SUBS_MAX_KEYS_PER_CONN` (40 000 distinct live
keys a connection, `CLOSED "error: too many keys …"` past it) and `SUBS_MAX_KEYS`, the total
of keys a relay. As a backstop, the account limit `max_subscriptions` of
VRELAY at ten times the count a load test measures (E11).

### 6.2 JetStream

| Setting | (A) | (B) | Why | Source | How to see it |
|---|---|---|---|---|---|
| `sync_interval` | `"1s"` (default `2m`) | `"1s"` | what an OS crash loses: the jobs queued (each still waits for Cassandra before its `OK`, so the app sends it again), but also the gone marks and the outbox of deletions, which have no other copy. Measured here: 250–276 k messages a second of 1.5 KB with `1s`, 265–272 k with `2m`; `always` timed out the publishers ("ack timeout") on this disk | [JetStream config](https://docs.nats.io/reference/config/jetstream): "If a value `always` is used, a explicit sync will occur on every write … degrade the max throughput" | `/jsz` `config.sync_interval`; NATS CPU an event (E7) |
| `max_memory_store` | `512M` (as now; 512 × 10⁶ bytes: NATS counts M as a million, the server reported 244 MiB for "256M") | `2G` | the presence stream reserves its `PRESENCE_STREAM_MAX_BYTES` (128 MiB): about 0.8 KB a user online of the network; a region at a million online needs 1.2 GB | design.md 1; `/jsz` `reserved_memory` 134 217 728 after `migrate` (measured) | `/jsz` `memory` / `reserved_memory` |
| `max_file_store` | `20G` (as now) | `100G` | above the reservations: the queue (`BUS_STREAM_MAX_BYTES`), the outbox and the inbox (256 MiB each): 1.5 GiB reserved after `migrate` here | `/jsz` `reserved_storage` 1 610 612 736 | `/jsz` `storage` |
| GOMEMLIMIT, container | 4/5 of the container: 819 MiB of 1 024 MB (the kit) | 6.4 GiB of 8 GB | "it will try to use all host memory, not the resource limits set for the container, unless you specify GOMEMLIMIT" | [sizing and resources](https://docs.nats.io/running-a-nats-service/environment) (from a search summary; the page not read whole) | `/varz` `mem` under GOMEMLIMIT |
| `GOGC` | default | default | GOMEMLIMIT already bounds it | — | — |
| The store's folder | `/opt/vrelay/data/nats` on the host disk (as now) | its own disk with the commit log of Cassandra, not with its data (inference) | — | — | — |
| Compression of the file store | none | none | the queue lives milliseconds | — | — |

### 6.3 The streams and consumers (in nats.rs)

| What | Now | Decision | Why |
|---|---|---|---|
| Queue: work queue, file, discard `new`, no age, each message its `Nats-TTL` | as built | keep | a full queue refuses, never drops what it took |
| `BUS_STREAM_MAX_BYTES` | 1 GiB (the default) | 4 GiB (the kit) | at 5 000 events a second (a load test) of ~2 KB, 1 GiB is 100 s of a writer outage, 4 GiB seven minutes |
| Gone marks with `Nats-TTL: never` | an event kept for ever and deleted left a mark for ever in every stream of the queue | built: such a mark has a term, `BUS_GONE_KEEP_DAYS` (400) | measured 227 bytes a mark: 4.7 M marks fill 1 GiB, and a full queue refuses every event (discard `new`); with 4 GiB, 19 M. Watch: `nats stream info VRELAY_WRITE_EU` `num_subjects` minus the jobs |
| `duplicate_window` | 120 s (`BUS_DEDUP_WINDOW_SECS`) | keep | NATS keeps the ids of the window in memory: 600 k ids at 5 000 a second (inference: tens of MB) |
| `allow_msg_ttl`, `max_msgs_per_subject` | as built | keep | — |
| Consumers: explicit ack, `ack_wait` 10 s, `max_deliver` 6, `max_ack_pending` 128, no backoff, the writer's progress beat | as built | keep | a slow Cassandra is told by `+WPI`, not by a long wait (design.md 3) |
| Inactivity of consumers | durable, none | keep | — |
| Presence: memory, R1, one a subject, discard old | as built | keep | — |

### 6.4 The leaf link over the ocean

| Setting | Value | Why | Source | How to see it |
|---|---|---|---|---|
| Compression | default (`s2_auto` since 2.10.0) | it picks its level by the RTT (82 ms: the strongest) | [v2.10.0 notes](https://github.com/nats-io/nats-server/releases/tag/v2.10.0) (from a search summary, not read whole); [leafnode config](https://docs.nats.io/running-a-nats-service/configuration/leafnodes/leafnode_conf) | `/leafz` `compression` |
| TLS | none: WireGuard carries it (security.md 6) | — | — | — |
| Reconnect | the default of the remote | a cut link is dialled again by itself (cluster.md 2.6) | leafnode config: "Interval in seconds at which reconnect attempts … are made" | `/leafz` |
| Pings | the server's `ping_interval` (20 s) | it covers "clients, leaf nodes and routes" | configuration page | `/leafz` `rtt` |
| `write_deadline` of the leaf | `10s` (default) | — | leafnode config | — |

### 6.5 Three servers a region

- R3 for the queue, the outbox and the inbox (cluster.md 2.7); the presence
  stays R1.
- `sync_interval` stays 1 s: R3 covers one machine, the second covers the
  region losing power.
- A publish waits for two of three: an RTT inside the region more; a load test
  measured 2.5 × the CPU of NATS at R3.
- Before maintenance of a server: `nats stream cluster step-down VRELAY_WRITE_<R>`
  and the same for the consumers' leaders, so the election happens while the
  old leader still answers.
- Placement: `server_tags` of each server's host and `unique_tag` of
  JetStream, so the three copies never sit on one host
  ([JetStream config](https://docs.nats.io/reference/config/jetstream): "a tag
  prefix as a constraint for placement").

### 6.6 The numbers to watch

| Number | Where | Warn | Alarm |
|---|---|---|---|
| jobs waiting (`num_pending` of the consumers) | `/jsz?consumers=true` | > 10 s of traffic | growing for 1 min |
| `num_ack_pending` at `max_ack_pending` | the same | sustained 1 min (the window is the wall) | — |
| `num_redelivered` | the same | rising | > 1 % of the jobs |
| JetStream memory and storage against reserved | `/jsz` | > 80 % | > 95 % |
| API errors | `/jsz` `api.errors` | rising | — |
| slow consumers | `/varz` `slow_consumers` | any | rising every minute |
| the relay's live connection | `/connz?subs=1&sort=pending` | `pending_bytes` > 16 MB | — |
| the leaf link | `/leafz` | `rtt` > 2 × the normal | no link for 10 s |
| memory | `/varz` `mem` | > GOMEMLIMIT | container OOM |
| health | `/healthz?js-enabled-only=true` | — | not ok |

## 7. The two on one 16 GB box

### 7.1 Memory

MemTotal of a 16 GB machine is about 15 990 MB.

| Who | MB | How counted |
|---|---|---|
| The system: kernel, sshd, journald, chrony, WireGuard, the docker daemon | 700 | inference |
| nginx: TLS, 8 000 WebSockets proxied | 300 | inference (buffers a connection) |
| The media server | 500 | not measured |
| The push server | 250 | not measured |
| A call node | 750 | not measured |
| Cassandra, its container | 8 000 | heap 3 072, direct up to 1 536, memtables off heap 768, the JVM's own ~900 (measured idle), its page cache ~1 600 (1) |
| NATS, its container | 1 024 | GOMEMLIMIT 819 MiB; presence 128 MiB reserved |
| vrelay write | 300 | `MemoryMax=1G` |
| vrelay serve, without its clients | 150 | |
| **Sum** | **11 974** | |
| Left: page cache of the rest (NATS's files, binaries) and the relay's clients | ~4 000 | |

The relay's clients at 42 KB each: 3 GB (its `MemoryMax`) hold about 69 000;
the 4 GB left about 95 000. **Memory allows about 60 000 clients** with 1 GB
kept free. **The CPU allows far fewer** (inference): at a load test's traffic
(a message every 3 s a client) 1 000 clients took 1.6 cores (relay 0.4,
writer 0.3, NATS 0.3, Cassandra 0.6); of eight, nginx, the media, the calls
and the system leave about 6.5, so **about 4 000 clients a server**, less
because each node also applies the other region's writes (each datacenter
holds every event). At the app's real traffic the count is higher, by how
much a load test must say (E2).

### 7.2 CPU

- No `cpuset`: pinning Cassandra to some cores leaves them idle while the
  relay waits for others, and a GC or a compaction on its cores still
  slows the relay through the shared disk and caches (inference).
- Weights: systemd gives every service and every container 100
  (`cpu.weight` of a container started without `cpu_shares`: 100, as
  read). Ours: `CPUWeight=200` for `vrelay serve`, 100 for the
  writer, Cassandra and NATS (the kit's units). Under contention the relay gets
  twice the share of any one of them; idle cores go to whoever wants them.
- Compaction is bounded by its own settings (two compactors, 64 MiB/s), not
  by the weights; Java's thread priorities do nothing without root (the
  container has no capability; inference).

### 7.3 Disk

One device carries the commit log, the sstables and their compactions, NATS's
store and every log. A load test saw a sync of the commit log stall 14 s at
62 % iowait. What holds it: the commit log syncs a second and writes block
only after 10 s without a sync (2.3), `trickle_fsync` spreads the sstables'
writes, two compactors at 64 MiB/s, NATS syncs a second (small, often, not
two minutes at once). When the disk stalls anyway, the relay's limiter gives
Cassandra fewer calls and the queue holds the events: `OK`s come late, none
fails (design.md 5). E6 measures it.

## 8. Where each value is set

The settings of cassandra.yaml have one source:
`deploy/cluster/cassandra/overrides.yaml` of the relay. The server kit
(Veydan-Server) carries the same file word for word for the servers of its
mesh, and a test of the kit keeps the two equal. The rest is in the kit's
compose, units and host files, and in `vrelay migrate`. Most important first.

| # | What | Where | On a running node |
|---|---|---|---|
| 1 | `storage_compatibility_mode: NONE`, BTI, trie memtables, `offheap_objects` | the overrides; `memtable = 'trie'` by `vrelay migrate` | new clusters only; an existing one by `UPGRADING`, then `NONE` (two rolling restarts) |
| 2 | heap 3 072, direct 1 536, container 8 000 with its page cache counted | the kit's memory rule (1) and its compose | a restart of the container |
| 3 | commit log `periodic` 1 s, held after 10 s; repair after a crash of the machine | the overrides | a rolling restart |
| 4 | NATS: sync 1 s, pings 20 s × 3, 1 024 connections, 512 KB | the NATS configuration of the kit and of `deploy/cluster/nats/` | a restart of NATS (seconds; the relay retries). A SIGHUP reload of these keys is not tried |
| 5 | `CPUWeight` 200/100, `MemoryMax` 3G/1G, OOM order relay, writer, NATS, Cassandra | the kit's units and compose | a restart of the units and the containers |
| 6 | sysctls, THP, readahead 8 KB | the kit's host files and `vrelay-host-tuning.service` | live (readahead at once; THP for new memory: Cassandra at its next restart) |
| 7 | read and write timeouts 1.5 s, under the relay's 2 s | the overrides | a rolling restart (or live: `nodetool settimeout read 1500`, `write 1500`) |
| 8 | TWCS windows of three days at 90; no read repair on the TWCS tables; bloom 0.1 for the author index; 4 KiB chunks for `latest` | `vrelay migrate` (a new keyspace; an existing one by the ALTERs of 3.2) | online ALTER |
| 9 | a queue of 4 GiB | the kit's settings of vrelay (`BUS_STREAM_MAX_BYTES`) | `vrelay migrate` updates the stream |
| 10 | key cache 0, chunk cache 256 MB, two compactors, LZ4 hints, the guardrails of 2.7, `auto_snapshot_ttl` 30 d | the overrides | a rolling restart |
| 11 | the image's GC log; one heap dump, a fixed name | the kit's compose (`JVM_EXTRA_OPTS` holds the heap dump path only) | a restart of the container |
| 12 | `nproc 32768`, no swap for Cassandra and NATS | the kit's compose | a restart of the container |

The relay's own compose files (`deploy/compose.yaml`, `deploy/cluster/compose.yaml`)
still pass `-XX:+AlwaysPreTouch` and a GC log of their own in
`JVM_EXTRA_OPTS` (row 11 is the kit's). The single-server layout
(`deploy/compose.yaml`) does not read the overrides: its entrypoint turns on
the logins alone, the rest is the image's cassandra.yaml.

**Tried** (Cassandra 5.0.9-trixie with 3 GB of memory, a 1 GB heap and
512 MB of direct memory; NATS 2.15.3 with 1 GB; in docker):

- Cassandra with the overrides through the kit's entrypoint, as uid 999,
  read-only root, no capability, `no-new-privileges`, the ulimits and OOM
  score of the kit's compose: it started, and its configuration line showed
  every value (BTI, `NONE`, trie available, `offheap_objects`, periodic 1 s
  with lag block 10 s, the timeouts, the guardrails, LZ4 hints).
- `vrelay migrate` against it and against NATS with the settings of row 4:
  the keyspace, the tables, the four streams and five consumers made.
- 4 000 gift wraps of our schema (8 000 rows of `event` and `by_tag`, TTL 90
  days) written, read back by id and by mailbox, flushed: BTI files, ratio
  0.91, bloom and compression metadata as in 2.5 and 3.2.
- The CREATEs of the table options (as `tables()` gives them at 90 days)
  run by hand: accepted; a row written and read in each.
- Writes of TTL 0 into a TWCS table as a role that is not a superuser (no
  warning); a TTL of 20 years in the 4.x mode (refused) and in `NONE`
  (taken); BTI in the 4.x mode (refused); `group` commit with the image's
  period (refused).
- The writes of 2.3 and the NATS syncs of 6.2.

Not tried: the kit's install as a whole, its units on a real systemd host
(verified with `systemd-analyze verify` only), two datacenters, RF 3.

## 9. What load tests must decide

Each on two servers of (A) unless named, under a load generator with the
app's traffic.

| # | Test | Command | Pass |
|---|---|---|---|
| E1 | fsync of the production disk; group commit | `fio --name=f --filename=/opt/vrelay/data/fio.tmp --size=256m --bs=4k --rw=write --ioengine=sync --fdatasync=1 --runtime=60 --time_based`; then a run of 3 000 clients with `commitlog_sync: group`, `commitlog_sync_group_window: 5ms`, `commitlog_sync_period: 0ms` | fdatasync p99 < 2 ms, and with group the `OK` p95 within 20 % of periodic: then group on every node (no loss on a crash) |
| E2 | heap and GC at load | 4 000 clients for 30 min on a node sized by the kit's rule (1); `gc.log` | longest pause < 300 ms, heap after a young GC < 60 %; the client count where a node's CPU reaches 85 % (the real per-server number of 7.1) |
| E3 | the container's memory | the same run; `cat /sys/fs/cgroup/system.slice/docker-<id>.scope/memory.stat` every minute | anon < 85 % of the limit, no `oom_kill`, chunk cache hit > 50 % |
| E4 | the windows | a week of traffic, `nodetool tablestats` SSTable count and `sstableexpiredblockers vrelay event` | windows ≈ term / 3 + 4 files; no blocker of an expired window |
| E5 | compaction keeps up | the peak of the run; `nodetool compactionstats` | pending < 20 within 10 min of the peak's end |
| E6 | a stalled disk | `echo "<maj:min> wbps=1048576 rbps=1048576" > io.max` of Cassandra's cgroup for 14 s at 3 000 clients | no `OK false`, `OK` p95 back within 30 s, no dropped MUTATION |
| E7 | NATS's sync of a second | 3 000 clients, `sync_interval` 1s against 2m | NATS CPU an event within 5 % |
| E8 | the driver at RF 3 | three nodes, `STORE_POOL_PER_NODE` 2 and 4 | `nodetool proxyhistograms` coordinator requests within 10 % per node (token-aware); the faster pool kept |
| E9 | a hot mailbox and a busy group | one key receiving 100 000 events in a day, `STORE_SHARD_ROWS` 0 and 50 000 | without: the partition warning at 100 MB and its read p99; with: no warning, read p99 < 50 ms |
| E10 | the text in the index rows | a copy of `by_tag` without `json` and a read of `event` by id for each row, the same mailbox pages | if the page p99 stays < 2 × today's: the operators may take half the disk |
| E11 | subscriptions | 4 000 clients, `/connz?subs=1` of the live connections, `/varz` `mem` | the count of keys a client and NATS's memory a subscription: the numbers for `SUBS_MAX_KEYS_PER_CONN` and the account's `max_subscriptions` |
| E12 | repair time | `time nodetool repair --full -pr vrelay` on a week of a load test's traffic (T8) | under 2 h; extrapolated past 500 GB a node: switch to incremental (5.1) |
| E13 | the weights | a major compaction of `event` (`nodetool compact vrelay event`) during 3 000 clients | relay `OK` p95 within 50 % of before |
| E14 | the crash of a machine | `echo b > /proc/sysrq-trigger` on one node during load (a test server only), then the repair of 5.1 | the events `OK`'d in its last second are in its datacenter after the repair |
