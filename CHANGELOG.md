# Changelog

Versions of VRelay are its own and do not follow the app. Tags are
`v<version>`.

## 0.1.0 — the relay of the Veydan network

The first release. VRelay is the relay of the Veydan network, compatible
with Nostr: one program, `vrelay`, in place of the relay site of nginx,
vguard and strfry, with its router and its timers.

- Compatible with the apps already installed, VPush and the checks of the
  control centre: the connection, the gate of the app key and the peer key,
  sign-in (NIP-42), the read and write policy of vguard, the answers of
  strfry, NIP-11 and NIP-77 sync (spec/compat.md).
- Two modes and no state of its own: `vrelay serve` holds the connections
  of the clients and hands every event to a queue in NATS JetStream;
  `vrelay write` stores the events in Apache Cassandra and hands them to
  the subscribers. `vrelay migrate` makes the tables and the streams.
- Regions: each its own NATS and its own datacenter of Cassandra, joined
  by a leaf link. Live events, presence and deletions cross; after a cut
  of the link each relay catches up what it missed (spec/cluster.md).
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
  the turns of the store (spec/security.md).
- The statistics endpoint on a loopback socket of its own (spec/stats.md):
  with the key of the network, the users online and active by day as
  sketches under a keyed hash; without it nothing about a user is kept.
- Every setting is an environment variable, checked at the start with a
  reason for each problem (spec/config.md, `vrelay config check`).
