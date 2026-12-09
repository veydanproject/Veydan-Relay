# Changelog

Versions of VRelay are its own and do not follow the app. Tags are
`v<version>`.

## 0.1.2

TLS in `VRELAY_TLS_MODE=files` agrees on the hybrid post-quantum key
exchange `X25519MLKEM768` with a client that offers it first (the apps, a
browser of today); a client without it gets X25519 as before, in one round
trip. The order of the cipher suites by the AES of the CPU is kept. Behind
nginx (`tls.mode` other than `files`) nothing changes.

The program installs its crypto provider (ring, the hybrid first) as the
default of the process at the start, for the libraries that ask for one
(the client of NATS over TLS). The binary builds `aws-lc-sys` (a C library)
from now on, for the hybrid only.

The post-quantum key of an account (kind 10390, replaceable) is kept and
read as its inbox relay list (10050): a guest of a `channel` server may
write its own and no other's (`ACCESS_GUEST_KINDS` is
`0,10002,10050,10390,1059,1390,21390` by default; a server that sets the
list keeps its own), and anybody who may read another's 10050 reads its
10390. `LIMITS_MAX_FILTER_PRODUCT` is 12000 by default (was 10000): a
list of 4 000 authors or tag values (`LIMITS_MAX_FILTER_AUTHORS`,
`LIMITS_MAX_FILTER_TAG_VALUES`) by three kinds passes. The app asks the
keys by filters of their own (`kinds [10390]`, 500 authors each), so its
largest filter stays the messages of every group of a server (`#h` by
three kinds); a client that asks the profiles, inbox relays and keys of
4 000 people in one filter is served as well.

Built on nostr 0.45.10 (was 0.45.7, withdrawn by its authors), the version
every part of Veydan is on. Nothing the relay does changed.

## 0.1.1

The documents of the relay say how to run it, and no more: the README is
shorter, the reference of the settings and the example file give each
setting without where its default came from, and the comments no longer
point at design papers. Beside the term of keeping below, nothing the
relay does changed.

The licence: VRelay is free and open-source software under the GNU Affero General Public License, version 3 (`AGPL-3.0-only`), like every part of Veydan since this version. `LICENSE` is the text, `NOTICE.md` holds the copyright, the additional terms (the name and the logos stay with Veydan Project) and the commercial licence. The versions before this one stay under the PolyForm Perimeter License 1.0.1.

The term of keeping, as the apps meet it.

- A gift wrap is kept as long as the setting says in real time: its author
  dates it back by up to two days (NIP-59), so for the kinds of
  `SUBS_GAP_BACKDATED_KINDS` (1059) the term of `RETENTION_DAYS` counts
  from `SUBS_GAP_BACKDATED_SECS` after `created_at`. With 7 days a wrap
  lived between five and seven days before; now seven at least. A
  `created_at` ahead of the relay's clock no longer stretches a term.
- An event of a kind of `RETENTION_KINDS` whose term ended before it came
  is refused, `OK false "invalid: older than this relay keeps"`, where it
  was taken `OK true` and kept a second: an app that sends what it held
  through days offline now learns that it did not arrive. Every other kind
  is taken whatever its age, as before.
- The journal of a group (kind 1009) is no longer indexed by its author:
  it is signed by a key used once and read by `#h`, as the messages of a
  group are. Its rows written before stay.

## 0.1.0 — the relay of the Veydan network

The first release. VRelay is the relay of the Veydan network, compatible
with Nostr: one program, `vrelay`, in place of the relay site of nginx,
vguard and strfry, with its router and its timers.

- Compatible with the apps already installed, VPush and the checks of the
  control centre: the connection, the gate of the app key and the peer key,
  sign-in (NIP-42), the read and write policy of vguard, the answers of
  strfry, NIP-11 and NIP-77 sync.
- Two modes and no state of its own: `vrelay serve` holds the connections
  of the clients and hands every event to a queue in NATS JetStream;
  `vrelay write` stores the events in Apache Cassandra and hands them to
  the subscribers. `vrelay migrate` makes the tables and the streams.
- Regions: each its own NATS and its own datacenter of Cassandra, joined
  by a leaf link. Live events, presence and deletions cross; after a cut
  of the link each relay catches up what it missed.
- Access modes as vguard has them: `open`, `team` and `channel`, on
  vguard's files and formats, with the access API and `vrelay access` for
  the members and the invites.
- `vrelay import` and `vrelay export`: the events of strfry into the store
  before the switch, and back into strfry for a rollback (JSON lines).
- The image `rookbeam/vrelay` (amd64 and arm64, a static program as the
  user 65532), and a relay of one's own with `docker compose up -d`:
  serve, write, NATS with a user for each mode, Cassandra with a role of
  its own, and Caddy for TLS (README, "Run with Docker"). A static Linux
  binary and systemd units for a server without Docker.
- Bounds on what one client can cost: the size of a frame and its time,
  the lists of a filter, the live keys and the stored answers of a
  connection, the syncs, the tags indexed of an event, rates of events of
  a connection and of a key, new connections per address and in all, and
  the turns of the store.
- The statistics endpoint on a loopback socket of its own:
  with the key of the network, the users online and active by day as
  sketches under a keyed hash; without it nothing about a user is kept.
- Every setting is an environment variable, checked at the start with a
  reason for each problem (spec/config.md, `vrelay config check`).
