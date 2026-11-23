# VRelay: the hardening of the stack

What every server of spec/cluster.md must be, as a checklist. The installer
makes it so (`deploy/cluster/README.md`); `deploy/cluster/audit.sh` checks it.
Each item has an id (`S-…`) that the audit prints.

Claims from documentation carry their link; "inference" marks our own
conclusion.

## 1. The model

- A server is single-tenant: only our stack and the operators' logins. A local
  user is as good as root for Cassandra (its JMX is open to local connections
  without a password, 3) and for NATS (its monitoring has no authentication, 3).
- The internet sees three things on a server: the relay's TLS port (443), SSH,
  and WireGuard's UDP port, the last only from our other servers.
- Everything between servers goes through WireGuard (6). Every internal port
  listens on the WireGuard address or on loopback, never on the public one.
- Each program has its own user in Cassandra and in NATS, with the least it
  needs (4, 5). No program has an administrator's password.

## 2. The ports

| Port | What | Listens on | Who may reach it | Id |
|---|---|---|---|---|
| 443/tcp | the relay's WebSockets and NIP-11, TLS by the kit's nginx → `127.0.0.1:7778`, `127.0.0.1:7779` | public | everyone | S-P1 |
| 80/tcp | ACME of the certificate only, redirect | public | everyone | S-P2 |
| 22/tcp | SSH | public | the operators' addresses; keys only | S-P3 |
| 51820/udp | WireGuard | public | the public addresses of our other servers | S-P4 |
| 7778, 7779/tcp | `vrelay serve`: WebSockets, HTTP (`NET_LISTEN`, `NET_HTTP_LISTEN`) | `127.0.0.1` | nginx of this server | S-P5 |
| 7783, 7784/tcp | the statistics endpoint of `vrelay serve` and of `vrelay write` (`STATS_LISTEN`, spec/stats.md): plain HTTP, a bearer token (`STATS_TOKEN_FILE`; none set: every request 401), a request of a browser (`Origin`, `Sec-Fetch-*`) 403, a body not JSON 415; the config refuses an address off loopback | `127.0.0.1` | the agent of this server (and the owner match of 3) | S-P5 |
| `/run/vrelay` | nothing: no control socket is made in this version (`ADMIN_CONTROL_DIR` is reserved for one; a review found the text describing sockets no code opens) | none | nobody | S-P6 |
| 9042/tcp | Cassandra CQL (`native_transport_port`) | WireGuard address | the WireGuard subnet `10.77.0.0/16` (a relay reads the other datacenter after a cut, cluster.md 2.6) | S-P7 |
| 7000/tcp | Cassandra between nodes (`storage_port`; TLS, when on, uses it too) | WireGuard address | `10.77.0.0/16` | S-P8 |
| 7001/tcp | Cassandra's legacy TLS port: opened only with `legacy_ssl_storage_port_enabled`, off by default ([cassandra.yaml](https://cassandra.apache.org/doc/5.0/cassandra/managing/configuration/cass_yaml_file.html)) | none | nobody | S-P9 |
| 7199/tcp | Cassandra JMX (nodetool) | `127.0.0.1`: "the default settings for Cassandra make JMX accessible only from localhost" ([security](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/security.html)) | this server | S-P10 |
| 4222/tcp | NATS clients | WireGuard address | the servers of this region (`10.77.<n>.0/24`) | S-P11 |
| 6222/tcp | NATS routes within a region | WireGuard address | the servers of this region | S-P12 |
| 7422/tcp | NATS leaf link, on the hub region only (cluster.md 2.1) | WireGuard address | the servers of the other regions | S-P13 |
| 7222/tcp | NATS gateways: not used (cluster.md 2.1) | none | nobody | S-P14 |
| 8222/tcp | NATS monitoring | `127.0.0.1` | this server. "nats-server does not have authentication/authorization for the monitoring endpoint" and by default "binds to every interface" ([monitoring](https://docs.nats.io/running-a-nats-service/nats_admin/monitoring)) | S-P15 |

The audit compares `ss -ltnup` with this table: any other listening socket on a
non-loopback, non-WireGuard address fails (S-P0).

## 3. The firewall, and Docker

**Docker bypasses ufw.** Published ports get "diverted before it goes through
the ufw firewall settings", "effectively ignoring your firewall configuration"
([packet filtering](https://docs.docker.com/engine/network/packet-filtering-firewalls/)).
And "publishing container ports is insecure by default": without an address
"the Docker daemon publishes ports to all host addresses"
([port publishing](https://docs.docker.com/engine/network/port-publishing/)).

**Decision: host networking for the cluster stack** (`network_mode: host` in
`deploy/cluster/compose.yaml`). With it "no rules are created" by Docker
(packet filtering page) and the container "doesn't require network address
translation" ([host driver](https://docs.docker.com/engine/network/drivers/host/)):
each program binds the address it is told (2), and the host's own firewall
applies to it as to any process (inference: no DNAT, so the packets go through
the INPUT chain). It is also what Cassandra and NATS need anyway to bind the
WireGuard address and to advertise it to their peers. (S-F1: no container of the
stack has published ports; `docker ps --format '{{.Ports}}'` empty.)

**If a bridge network is used anyway** (the single-server compose): every
published port names its address (`127.0.0.1:` or the WireGuard address), and
the chain `DOCKER-USER`, "processed before rules in the `DOCKER-FORWARD` and
`DOCKER` chains", filters the rest; it sees packets after DNAT, so match the
original destination with conntrack
([iptables](https://docs.docker.com/engine/network/firewall-iptables/)):

```sh
iptables -I DOCKER-USER -i eth0 -j DROP                                       # nothing from outside into containers ...
iptables -I DOCKER-USER -i eth0 -p tcp -m conntrack --ctorigdstport 443 -j ACCEPT   # ... but what we publish
iptables -I DOCKER-USER -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
```

Docker 29's nftables backend is experimental and has "no `DOCKER-USER` chain"
([nftables](https://docs.docker.com/engine/network/firewall-nftables/)): stay on
the iptables backend, or on host networking (S-F2: `docker info` shows the
iptables backend, or no published port).

**ufw** (the grammar of
[ufw(8)](https://manpages.debian.org/trixie/ufw/ufw.8.en.html)), the rules of
`deploy/cluster/firewall.sh`:

```sh
ufw default deny incoming
ufw default allow outgoing
ufw allow 443/tcp
ufw allow 80/tcp
ufw allow from <operator address> to any port 22 proto tcp
ufw allow from <other server's public address> to any port 51820 proto udp   # each other server
ufw allow in on wg0 from 10.77.0.0/16 to any port 7000 proto tcp
ufw allow in on wg0 from 10.77.0.0/16 to any port 9042 proto tcp
ufw allow in on wg0 from 10.77.<n>.0/24 to any port 4222 proto tcp           # this region
ufw allow in on wg0 from 10.77.<n>.0/24 to any port 6222 proto tcp           # this region
ufw allow in on wg0 from 10.77.0.0/16 to any port 7422 proto tcp             # the hub region only
ufw enable
```

(S-F3: `ufw status verbose` holds exactly these.)

**Loopback is no boundary between the users of one host.** The other
services of a server (the media, the push server, a call node, nginx's
workers) reach `127.0.0.1` too, and with host networking the container's
loopback is the host's: JMX (7199, `LOCAL_JMX=yes`, no password), NATS
monitoring (8222, no login), NATS and Cassandra clients, and the statistics
(7783, 7784) were open to each of them (a second security review). The kit
holds them by an owner match of nftables (`meta skuid`) on the loopback
output, before Docker's NAT, on the SYN of a new connection
(`templates/vrelay-local-lock.sh`; `deploy/cluster/firewall.sh` the same by
number):

| Port | Who may connect |
|---|---|
| 7000, 7199 | root, the store's user (vrelay-db: `docker exec … nodetool` runs as it) |
| 9042 | root, vrelay, the store's user |
| 4222 | root, vrelay, the bus's user (vrelay-bus) |
| 6222, 7422 | root, the bus's user |
| 8222 | root, vrelay, the bus's user, the agent (vagent) |
| 7783, 7784 | root, vrelay, the agent |

A user that is not there is left out; the rules are made again at the end of
every run of the kit. (S-F4: the table is in place, every rule of it, and
`veydan-server audit` says so; the token file is 0640 root:vrelay-stats.) The
statistics endpoint asks its token besides (stats.md 1): a process of an
allowed user without the group reads nothing about a user.

## 4. NATS

### 4.1 Accounts

Two accounts, set in the configuration file (no operator mode: one file a
server, made by the installer; operator mode "removes that file" and needs a
resolver pushed "after every account change",
[operator mode](https://docs.nats.io/learn/security/operator-mode) — more parts
than two servers need):

- `RELAY`, with JetStream (`jetstream: enabled`; with accounts JetStream is
  opt-in per account,
  [accounts](https://docs.nats.io/learn/security/accounts-and-multitenancy)),
  holds every subject of vrelay.
- `SYS`, the system account (`system_account: SYS`; the default system account
  is `$SYS` and has no users,
  [system account example](https://examples.nats.io/examples/auth/sys-account/cli)),
  with one user `sys` for `nats server report` and `nats server check`.

No `no_auth_user`: a client without credentials is refused (S-N1). Passwords in
the file are bcrypt hashes ("supports bcrypted passwords", made by
`nats server passwd`,
[authorization](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/authorization));
the programs read the clear password from their secret file
(`BUS_PASSWORD_FILE`) (S-N2).

### 4.2 The permissions

Derived from the subjects of design.md 3 with the region names of cluster.md 2.2
(`<r>` the region in lower case, `<R>` upper case; `BUS_STREAMS` 1). An allow
list denies everything else, `$JS.API.>` included, and "in case of overlap
`deny` has priority" (authorization page). A refused request shows as
"`context deadline exceeded` rather than a permission error"
([authorization](https://docs.nats.io/learn/security/authorization)): the NATS
log's `Permissions Violation` lines are the place to look (T14 of cluster.md).

The JetStream API subjects are those of
[jetstream_api.go](https://github.com/nats-io/nats-server/blob/main/server/jetstream_api.go).

**`serve`** (`vrelay serve`):

| | Allow | Deny | For |
|---|---|---|---|
| publish | `vrelay.<r>.write.>` | `vrelay.<r>.write.gone.>` | submit to the queue (design.md 1, step 3); only a writer tells a deleted id |
| publish | `vrelay.live.x.>` | | ephemeral events and presence beats, live: the token `x`, an event that is only live (design.md 3). Never `vrelay.live.e.>`: a holder of serve's credential cannot say an event is stored |
| publish | `vrelay.<r>.presence.>` | | the beats kept for every relay (`Bus::remember`) |
| publish | `vrelay.region.<r>` | | the beat of the region (cluster.md 3, change 7) |
| publish | `$JS.API.STREAM.INFO.VRELAY_WRITE_<R>` | | `Bus::ready` |
| publish | `$JS.API.DIRECT.GET.VRELAY_PRESENCE_<R>`, `$JS.API.DIRECT.GET.VRELAY_PRESENCE_<R>.>` | | a question of presence (`multi_last`) |
| publish | `$JS.API.STREAM.INFO.VRELAY_PRESENCE_<R>`, `$JS.API.STREAM.CREATE.VRELAY_PRESENCE_<R>` | | the presence stream lives in memory: after a restart of NATS, `Bus::keep_presence` makes it again (this one stream; no other stream can be made or deleted) |
| subscribe | `vrelay.live.>` | | the live events |
| subscribe | `vrelay.<r>.ack.*` | | the writers' answers to this relay |
| subscribe | `vrelay.region.*` | | the beats of the regions |
| subscribe | `_INBOX.>` (`_INBOX.vrelay.serve.>` after change 8) | | the replies of JetStream |

**`write`** (`vrelay write`, with `ADMIN_WRITE_MIGRATES=false`: the streams are
made by `migrate`, below):

| | Allow | For |
|---|---|---|
| publish | `vrelay.<r>.write.gone.>` | `Bus::gone` |
| publish | `vrelay.live.e.>` | the live copy after the store: the token `e` (design.md 3), the writer's alone |
| publish | `vrelay.<r>.ack.*` | the answers to the relays |
| publish | `vrelay.<r>.out.>` | the outbox of deletions (change 6) |
| publish | `$JS.API.STREAM.INFO.VRELAY_WRITE_<R>`, `$JS.API.STREAM.INFO.VRELAY_IN_<R>`, `$JS.API.STREAM.NAMES`, `$JS.API.STREAM.LIST` | `jobs`, `ready`, the names of the queue's streams |
| publish | `$JS.API.STREAM.MSG.GET.VRELAY_WRITE_<R>` | `settled`, `settled_everywhere` (the first message of a part) |
| publish | `$JS.API.CONSUMER.INFO.VRELAY_WRITE_<R>.*`, `$JS.API.CONSUMER.MSG.NEXT.VRELAY_WRITE_<R>.*`, the same two for `VRELAY_IN_<R>` | pulling the jobs |
| publish | `$JS.ACK.VRELAY_WRITE_<R>.>`, `$JS.ACK.VRELAY_IN_<R>.>` | acknowledgements, `-NAK`, `+WPI`, `+TERM` (bodies of [ADR-15](https://github.com/nats-io/nats-architecture-and-design/blob/main/adr/ADR-15.md)). ADR-15 names two forms, `$JS.ACK.<stream>.<consumer>.…` and `$JS.ACK.<domain>.<account hash>.<stream>.…`; NATS 2.15.3 with a domain sent the first (measured in docker: `$JS.ACK.VRELAY_WRITE_EU.vrelay_write_0.1.2.2.<ts>.0`). A later server that sends the second form shows as a `Publish Violation` of `write` (T14). |
| subscribe | `_INBOX.>` (`_INBOX.vrelay.write.>` after change 8) | the jobs pulled and the replies |

**Nothing that comes over the bus is believed.** The permissions above
bound who may publish where, not what: a holder of serve's credential (the
internet-facing process), a NATS or anyone on its path may put any bytes on
the subjects they reach. So the writer checks the id and the signature of
every job before it looks for or writes anything (a kind 5 of another
region's outbox too; its author is the author of each target, as before) and
refuses one that is false `invalid: …` (`forged` of its counters); `serve`
checks the id and the signature of every live event and of every presence
beat it reads back, once an id (a forged copy that comes first does not
hide the true one), before anything is handed to a client. Measured: 27 µs
an event (0.46 of them the id), 0.14 of a core at 5 000 events a second.
The live reader of `serve` (its own NATS protocol, `crate::live`) takes
every byte of NATS as hostile: a line at most 64 KiB, a message at most the
largest event and its headers (longer is dropped unheld), every length
checked. `keep_presence` uses an existing presence stream only when it is
as `migrate` makes it: one with a republish, a mirror, other sources,
subjects or storage is told loudly and not used (NATS cannot hold a
`STREAM.CREATE` to one config: the look is the guard). Left: a gone notice
of another region's outbox is an id with no proof, and the id a submit
names for the window of duplicates is the publisher's word (10, Planned).

**`migrate`** (the one-shot `vrelay migrate` of the installer, and the operator's
`nats` tool): publish `$JS.API.>`, `$JS.SNAPSHOT.>` (the chunks of `nats stream
restore`: refused without it), `vrelay.<r>.write.gone.>` (it copies
the deleted ids into a new stream, design.md 3); subscribe `_INBOX.>`. Its password
is not on the server after the installer ran, or only readable by root (7).

**The leaf link** (cluster.md 2.1). On the hub, `leafnodes.authorization.users`
holds one user a spoke region (`leaf_us`), bound to the account `RELAY` ("the
accepting server will bind the leafnode connection to the account",
[leaf node config](https://docs.nats.io/running-a-nats-service/configuration/leafnodes/leafnode_conf)).
On the spoke, the remote is bound to the local `RELAY` and denies both ways the
subjects that must stay in their region: `deny_imports` ("subscriptions to those
subjects will not be propagated to the hub") and `deny_exports` ("will not be
propagated into the leaf node"), same page:

```
vrelay.*.write.>    vrelay.*.ack.>    vrelay.*.out.>    vrelay.*.presence.>    $JS.API.>
```

What crosses then: `vrelay.live.>`, `vrelay.region.*`, the domain-prefixed API
`$JS.<domain>.API.>` and the replies and deliveries of the sources (cluster.md
2.2). A deny list, not an allow list, because the internal subjects of a source
(its deliveries, flow control) are not documented as a list (inference); T12 of
cluster.md checks that nothing else crosses. `$JS.API.>` is suppressed on the
link by the server anyway with domains ("traffic on `$JS.API.>` is also
suppressed",
[JetStream on leaf nodes](https://docs.nats.io/running-a-nats-service/configuration/leafnodes/jetstream_leafnodes));
the deny is the belt.

**Routes** (within a region, 6222): `cluster.authorization { user, password }`
and the same in each route's URL (the
[cluster config](https://docs.nats.io/running-a-nats-service/configuration/clustering/cluster_config)).
"Cluster connections always have `verify` enabled" when TLS is on
([TLS](https://docs.nats.io/running-a-nats-service/configuration/securing_nats/tls)):
TLS of routes and of the leaf link is the step of 6 if WireGuard is ever not
enough.

## 5. Cassandra

- `authenticator: PasswordAuthenticator`, `authorizer: CassandraAuthorizer`,
  `role_manager: CassandraRoleManager` (the defaults are `AllowAll…`,
  [cassandra.yaml](https://cassandra.apache.org/doc/5.0/cassandra/managing/configuration/cass_yaml_file.html))
  (S-C1).
- **The default superuser.** "`cqlsh -u cassandra -p cassandra`"; "create another
  superuser and disable the default one": `CREATE ROLE ... SUPERUSER = true AND
  LOGIN = true`, then `ALTER ROLE cassandra WITH SUPERUSER = false AND LOGIN =
  false`
  ([security](https://cassandra.apache.org/doc/5.0/cassandra/managing/operating/security.html)).
  We also give it a random password. A login as `cassandra`/`cassandra` fails
  (S-C2).
- **Roles** (`deploy/cluster/cassandra/init.sh`):

  ```sql
  CREATE ROLE admin  WITH SUPERUSER = true  AND LOGIN = true AND PASSWORD = '<admin>';   -- the operator, migrate
  CREATE ROLE vrelay WITH SUPERUSER = false AND LOGIN = true AND PASSWORD = '<vrelay>';  -- serve and write
  GRANT SELECT ON KEYSPACE vrelay TO vrelay;
  GRANT MODIFY ON KEYSPACE vrelay TO vrelay;
  ```

  `serve` and `write` log in as `vrelay`: they read and write rows and cannot
  drop or alter anything. `migrate` runs as `admin`, by the installer, once a
  version (the single-server compose gives its one role `SUPERUSER` and lets the
  writer migrate: not on a cluster). That `SELECT` and `MODIFY` are all
  `serve` and `write` need (they read `system.local`, `system.peers`,
  `system_schema` too, which every role can read: inference) is T13 of
  cluster.md (S-C3).
- `system_auth` with NTS, a copy in every datacenter (cluster.md 1.7) (S-C4).
- `user_defined_functions_enabled: false`, `materialized_views_enabled: false`
  (the image's defaults; checked, S-C5).
- JMX on loopback (`LOCAL_JMX=yes`, the default of `cassandra-env.sh`); "by
  default, local-only connections are not subject to authentication"
  (security page): any local user can run `nodetool`, hence the single tenant of 1
  (S-C6).
- **Encryption between nodes and to clients: off, by decision (6).**
  `server_encryption_options.internode_encryption: none`,
  `client_encryption_options.enabled: false`; WireGuard carries both.

## 6. WireGuard between servers, and why not mutual TLS first

**Decision: WireGuard between every pair of servers, with the programs'
own authentication inside it (5, 4); no TLS of Cassandra or NATS for now.**

WireGuard is `Noise_IKpsk2_25519_ChaChaPoly_BLAKE2s`: Curve25519 for the key
exchange, ChaCha20-Poly1305 for the packets
([protocol](https://www.wireguard.com/protocol/)). Each peer is known by its
static public key, so the tunnel is mutually authenticated, and a packet from
anything else is dropped before it reaches a program.

Why first, and enough for now:

- **Nothing internal faces the internet.** With TLS, 7000, 9042, 6222 and 7422
  would listen on public addresses behind certificates; with WireGuard they
  listen on `10.77.x.x` only, and the one public port (51820/udp) answers
  nobody without a key. A bug in Cassandra's or NATS's TLS or authentication is
  out of reach from the internet.
- **One mechanism for all.** Cassandra internode TLS needs a keystore and a
  truststore on every node and a restart to rotate them; NATS needs its own
  certificates for routes, leaf links and clients. WireGuard is one key a server,
  one line a peer.
- **The same identity either way.** A server's TLS key would sit on the same
  disk as its WireGuard key: a compromised server is inside both (8).
- **What TLS would add**, and when to add it: identity per program, not per
  server (a NATS route that only a NATS process can open). Add mutual TLS of the
  routes, the leaf link and Cassandra's internode (`internode_encryption: all`,
  `require_client_auth: true`, cassandra.yaml) when a server of the network is
  not ours alone (a volunteer's), or when servers of one region share a network
  we do not control without WireGuard.

The settings (`deploy/cluster/wireguard/wg0.conf.example`): a full mesh, one
`[Peer]` a server with its `PublicKey`, `AllowedIPs` its `/32`, `Endpoint`, and a
`PresharedKey` per pair (`wg genpsk`, "mixed into the public key cryptography",
protocol page), `PersistentKeepalive = 25`
([quick start](https://www.wireguard.com/quickstart/)); started by
`wg-quick@wg0`. The MTU is left to wg-quick, which takes the route's MTU less
80 ([wg-quick](https://git.zx2c4.com/wireguard-tools/tree/src/wg-quick/linux.bash)).
(S-W1: `wg show` has every peer with a handshake under 3 min; S-W2: the private
key file is mode 0600, root.)

## 7. Secrets

- Never in git, never in an environment variable or the command line of a
  program that keeps running (a one-shot of the installer that sets a password
  by `cqlsh -p`, inside its own container, is the one exception, as the
  single-server compose's `cassandra-init` does). The programs take each secret
  from a file (`*_FILE`, config.md: "A secret `X` is
  never taken from a variable"); NATS and Cassandra hold hashes only.
- One directory, `/opt/veydan/secrets`, mode 0700 root, with a folder for each
  reader: `admin/` (root: the clear passwords, the installer's), `vrelay/`
  (the uid of the vrelay image), `nats/` (uid 1000: the rendered
  configuration). Each file 0400, owned by the uid that reads it; each
  container mounts its own folder only (S-S1). 32 random letters and digits
  (`deploy/cluster/README.md`, step 4), no quoting problem in CQL, URLs or the
  NATS file.
- The files: `cassandra-admin`, `cassandra-vrelay`, `nats-serve`,
  `nats-write`, `nats-migrate`, `nats-sys`, `nats-route`, `nats-leaf-<region>`,
  `app-key`, `peer-key`, `access.key` (team and channel modes). The rendered
  `nats-server.conf` holds bcrypt hashes and, on a spoke, the leaf password in
  its URL: it lives beside them, mode 0400 (S-S2).
- The admin passwords (`cassandra-admin`, `nats-migrate`) are needed only to
  install and to migrate: the installer may delete them after and keep them in
  the operator's password manager (S-S3, a warning when present).
- Rotation: the store and bus passwords are read at the start only (`Reload:
  no`, config.md). So a rotation is: `ALTER ROLE` (Cassandra), or a second user
  with the new password beside the old one in the NATS file and
  `nats-server --signal reload`; the new secret file; a restart of `serve` and
  `write` one server at a time; then the old password or user removed.

## 8. Containers

In `deploy/cluster/compose.yaml`:

| | `vrelay` (serve, write, migrate) | `cassandra` | `nats` |
|---|---|---|---|
| `user` | a non-root uid | `999:999`: the image then skips its `chown` and `gosu` step ([docker-entrypoint.sh](https://github.com/docker-library/cassandra/blob/master/docker-entrypoint.sh): it does them only when `id -u` is 0) | `1000:1000` (the image runs as root by default) |
| `read_only` | yes, `tmpfs` for `/run/vrelay` | no: the entrypoint writes `/etc/cassandra/*.yaml` at each start | yes, the store on its volume |
| `cap_drop` | `ALL` | `ALL` | `ALL` |
| `security_opt` | `no-new-privileges:true` | `no-new-privileges:true` | `no-new-privileges:true` |
| `pids_limit` | 512 | 4096 | 512 |
| `mem_limit` | yes | yes | yes |

The options are those of the
[compose spec](https://docs.docker.com/reference/compose-file/container-spec).
None of the three needs a capability: the ports are above 1024 (TLS on 443 is
nginx's on the host) and no one changes user inside. Seen in docker:
Cassandra 5.0.9 as `999:999`, `cap_drop ALL`, `no-new-privileges`,
`memlock -1`, came up `UN` with the overrides applied; NATS 2.15.3 as a
non-root uid with JetStream and the leaf link ran. vrelay's image
(`rookbeam/vrelay`, `deploy/Dockerfile`) is the static program on `scratch`,
uid 65532, no shell. Images pinned by tag and digest; logs bounded (the compose's
`x-logging`). (S-D1: `docker inspect` shows these for each container.)

## 9. What one compromise gives

| Compromised | What the attacker gets | What limits it |
|---|---|---|
| **The app key** (`GATE_APP_KEY`) | Nothing more than any user: it is in every copy of the app, so it is public. A client connection. | the per-address limits and the policy (10); events must be signed by their author; NIP-42 for what needs a key. Treat it as public. |
| **The peer key** (`GATE_PEER_KEY`) | A peer's connection: reads everything, including the filters of no key (`listen_all`), without NIP-42; is not counted in the turns of new connections. Gift wraps stay encrypted, but who writes to whom (`#p`), group traffic (`#h`) and their times are readable, live and stored. | it is a secret of the servers and VPush only; rotate it on all relays and VPush at once; `NET_IP_LIMITS_PEERS` keeps the per-address limits on peers. |
| **One relay host** (root) | Everything on it: the secrets of 7, the WireGuard key (so the whole internal network), the data of its Cassandra node (with RF 1 a region: all data). With the Cassandra admin password it can drop the keyspace in every region at once (schema changes replicate), and with `vrelay`'s it can delete rows everywhere. It can publish on the bus whatever its NATS users may, but no forged event reaches a client or the store: `serve` checks the id and the signature of every live event and presence beat, the writer of every job (4.2). It cannot sign events as a user. | delete the admin passwords after install (S-S3); the roles of 5 (a compromised `vrelay` process, not root, cannot drop); backups outside the cluster (11); WireGuard peers can be removed from the others to cut it off. Inference: a forged live event is refused by clients, a deleted keyspace is not. |
| **The link between regions** (a network on the path) | Encrypted UDP: who talks to whom and how much; it can drop packets, which is a cut (cluster.md 2.6: hints, catch-up, nothing lost). Without WireGuard it would read and change every row of Cassandra's internode traffic. | WireGuard (6); the PSK per pair. |
| **A NATS user's password** (from a host) | That user's subjects of 4.2, from inside WireGuard only (4222 is not public). A `serve` user can submit events and publish what is only live (`vrelay.live.x.>`), read live events and answers; what it submits or publishes forged is refused by the writer and dropped by every `serve` (4.2); it can hold the id of an event it learnt first for the window of duplicates (10, Planned). | WireGuard; rotation (7); the checks of 4.2. |

## 10. Denial of service

What vrelay already has (config.md):

- Connections: `NET_MAX_CONNECTIONS`, `NET_IP_MAX_CONNECTIONS`,
  `NET_IP_CONNECTS_PER_SEC`, `NET_IP_CONNECT_BURST`, `NET_UPGRADES_PER_SEC`,
  `NET_UPGRADE_BURST`, `NET_IP_UPGRADES_WAITING`, `NET_IP6_PREFIX_BITS`,
  `NET_IP6_NET_MAX_CONNECTIONS` (2 000) and `NET_IP6_NET_UPGRADES_WAITING`
  (200), the caps of an IPv6 net (a prefix of `SUBS_NET_PREFIX_BITS`, the
  /48 of the shares below) over every address in it: the /64s of one site
  cannot take every connection or every waiting turn (1 000 /64s of one /48
  at 20 connections each held all 20 000 before; now ten such prefixes are
  needed, each visible as `refused_net_connections`); IPv4 has no wider
  tier, the address is its own net; an honest address inside a flooded /48
  is refused with it, the price of the tier; peers and trusted proxies are
  exempt as from the caps of an address,
  `NET_HANDSHAKE_SECS` (the PROXY header, TLS, the head and the body of a
  request, together), `NET_IDLE_SECS`, `NET_MAX_HEAD_BYTES`,
  `NET_IP_LIMITS_PEERS`. The table of addresses forgets the one quiet the
  longest when full (a queue, no walk); the paths before the gate are
  counted as a connection is (`/_access`, the media site's question, by
  its requests at once only); a trusted proxy's real-IP header that does not
  read is refused, and a trusted proxy that is not on loopback and names no
  client is counted as one address.
- Frames and queues: `NET_MAX_FRAME_BYTES`, `NET_FRAME_SECS`,
  `NET_READ_BUFFER_BYTES`, `NET_CLIENT_QUEUE_FRAMES`,
  `NET_CLIENT_QUEUE_BYTES`, `NET_CLIENT_QUEUE_ANSWER_BYTES` (the answers queued
  for a client that does not read wait past these bytes),
  `NET_DRAIN_PER_MIB_SECS` (what is queued for a client is written within
  that time a MiB written meanwhile, or the connection is closed `1008 too
  slow`: a byte read now and then keeps no connection; 300 s, 3.5 KB/s, below a
  phone on EDGE, about 5 KB/s, in its first sync: 120 s, 8.7 KB/s, closed it), `AUTH_MAX_HELD_FRAMES`, `AUTH_MAX_HELD_BYTES`,
  `AUTH_MAX_CHALLENGES`, `AUTH_WAIT_MS`. A frame not whole holds about the
  bytes that came (its buffer at most doubles a read); no extension
  (permessage-deflate) is agreed, a frame with a reserved bit is closed
  1002.
- Events and questions: `LIMITS_MAX_EVENT_BYTES` (an EVENT or AUTH frame
  longer than it and `LIMITS_FRAME_OVERHEAD_BYTES` is refused unread),
  `LIMITS_MAX_TAGS`, `LIMITS_MAX_TAG_VALUE_BYTES`, `LIMITS_MAX_SUBS`,
  `LIMITS_MAX_FILTERS`, `LIMITS_MAX_FILTER_LIMIT`, `LIMITS_MAX_FILTER_TAGS`,
  `LIMITS_MAX_FILTER_IDS`, `LIMITS_MAX_FILTER_AUTHORS`,
  `LIMITS_MAX_FILTER_KINDS`, `LIMITS_MAX_FILTER_TAG_VALUES`,
  `LIMITS_MAX_FILTER_PRODUCT`, `LIMITS_MAX_COUNT_LIMIT`,
  `LIMITS_MAX_SYNC_EVENTS`, `LIMITS_REJECT_NEWER_SECS`,
  `LIMITS_REJECT_OLDER_SECS`, `LIMITS_EPHEMERAL_MAX_AGE_SECS`. Reading costs
  the frame's length: a key twice is found by a hash set, the depth of JSON
  is serde_json's 128, the live keys of an event are kept once by a sort
  (vrelay-proto `tests/dos.rs`, `tests/bench.rs`: the worst frame of 256 KiB
  is read in 5 ms, it was 0.5 s). The rates of the events
  (`LIMITS_*EVENTS*`, `LIMITS_*EVENT_*_BYTES`) are looked at before the id
  and the signature of an EVENT are checked, and the events of its
  connection and of its address are spent then: an event refused for its
  signature has spent them, so a flood of bad signatures is refused
  `rate-limited: slow down` unchecked past the burst
  (`rate_limited_unchecked`), not checked at tens of microseconds each.
- Access: `ACCESS_GUEST_EVENTS_PER_MIN`, `ACCESS_JOINS_PER_MIN`,
  `ACCESS_API_AUTH_PER_MIN`, `ACCESS_API_BODY_BYTES`,
  `ACCESS_API_MAX_ADDRESSES`, `ACCESS_API_MAX_REMEMBERED`,
  `ACCESS_API_MAX_HEADER_BYTES`; `POLICY_DENIED_KEYS_FILE`,
  `POLICY_DENIED_GROUPS_FILE`. The rate of an address of the access API
  (`ACCESS_API_AUTH_PER_MIN`) is taken before the NIP-98 signature is
  checked, the rate of its key after: a request that fails the check
  spends its turn.
- The back: `BUS_SUBMIT_WAITING`, `BUS_STREAM_MAX_BYTES`,
  `BUS_GONE_KEEP_DAYS`, `SUBS_READ_CONCURRENCY`, `SUBS_READS_PER_CONN`,
  `SUBS_READS_PER_ADDR`, `SUBS_READ_WAIT_MS`, `SUBS_READ_DEADLINE_MS`,
  `SUBS_READ_TRIES`, `SUBS_HEAVY_READS`, `SUBS_HEAVY_READS_PER_ADDR`,
  `SUBS_HEAVY_IDS`, `SUBS_ANSWERS_PER_CONN`, `SUBS_ANSWER_BYTES` and its
  shares (`SUBS_ANSWER_CONN_BYTES`, `_ADDR_BYTES`, `_NET_BYTES`,
  `SUBS_NET_PREFIX_BITS`), `SUBS_ANSWER_PAGE_BYTES`, `SUBS_ANSWER_SMALL_*`,
  `SUBS_ANSWER_MAX_EVENTS`, `SUBS_ANSWER_STUCK_MS`, `SUBS_ANSWER_STUCK_BYTES`,
  `NET_SEND_BUFFER_BYTES`, `SUBS_CATCHUP_SEND_MS`,
  `STORE_LIMIT_*` (a cut needs `STORE_LIMIT_LATE_CALLERS` callers late in
  one round), `STORE_POINT_READS`, `STORE_MAX_ROWS_SCANNED`,
  `STORE_MAX_STATEMENTS`, `STORE_MAX_READ_BYTES`,
  `STORE_MAX_SYNC_ROWS_SCANNED`, `STORE_INDEX_BODY_BYTES`, `WRITE_CONCURRENCY`, `PRESENCE_MAX_ENTRIES`,
  `PRESENCE_STREAM_MAX_BYTES`, `SUBS_GAP_QUERIES_PER_SEC`,
  `REGION_CATCHUP_MAX_QUESTIONS`.
- The bounds of serve and the store that two independent reviews asked for
  (each played by `crates/vrelay/tests/abuse.rs` against the relay in one
  process, bounded by the counters of the fakes and, for memory, by the
  bytes of the heap of the process). Every budget of the process has a
  share of a connection and of an address (an IPv4 address, an IPv6 prefix
  of `NET_IP6_PREFIX_BITS`; for the keys and the answers also of a prefix
  of `SUBS_NET_PREFIX_BITS`): the connections of an attacker fill their
  share, not the process.
  - The presence of the network: a question looks up at most
    `PRESENCE_RECALL_MAX_SUBJECTS` addresses (authors × kinds × `d`; past
    them this relay's memory answers it, `presence_recall_broad`), one of
    the `PRESENCE_RECALLS` lookups of the process and of the
    `SUBS_READS_PER_CONN` of its connection, each waited for within
    `PRESENCE_LOOKUP_MS`; its parts are taken out of the list, not
    copied, `PRESENCE_RECALL_PARALLEL` at once.
  - The live keys: `SUBS_MAX_KEYS_PER_SUB` a subscription,
    `SUBS_MAX_KEYS_PER_CONN` a connection of a client
    (`SUBS_MAX_KEYS_PER_CONN_UNSIGNED` before its sign-in),
    `SUBS_MAX_KEYS_PER_ADDR` and `SUBS_MAX_KEYS_PER_NET` its address and net
    (`CLOSED "error: too many keys …"`), `SUBS_MAX_KEYS` the process (past
    it the connection is closed `1013`); the keys a connection and its
    address add a minute (`SUBS_KEY_CHURN_*`, `SUBS_ADDR_KEY_CHURN_PER_MIN`):
    past them the REQ waits, nothing is refused. The keys changed wait for
    the bus as a set bounded by `SUBS_MAX_KEYS_PER_NET`; past it what the
    bus hears is set by a walk of the index, so a slow NATS grows nothing.
    A filter of a kind of presence (`PRESENCE_KINDS`) by `#d` names its
    authors (`restricted: presence is given by authors`). Only the tags a
    question may name a key by (`#p`, `#h`, `#d`, `#e`, `#c`, `#s`) are
    listened on, published live and indexed,
    and of one event at most `LIMITS_MAX_INDEXED_TAGS` of their values (the
    event is stored whole and found by its id and its author); a filter of
    kinds alone, or of another tag alone, is a peer's (`restricted:`), and
    one of them that asks nothing stored (`limit 0`, the probe's) has its
    `EOSE` and listens on nothing.
  - The store: of the index rows of an event, those past
    `STORE_INDEX_BODY_BYTES` of its text are written without it and read
    by its id; a deletion removes every row the event could have under any
    `LIMITS_MAX_INDEXED_TAGS` and by its author whatever its kind, so
    lowering the cap leaves nothing served; one question (every filter,
    page and try) sends at most `STORE_MAX_STATEMENTS` statements and reads
    `STORE_MAX_READ_BYTES` of text (past them `unsupported: …`) and
    `STORE_MAX_ROWS_SCANNED` rows (it stops with what it found); the items
    of a sync stop at `STORE_MAX_SYNC_ROWS_SCANNED` with `NEG-ERR`, never a
    part of them; the point reads of a question (`ids`, `latest` of
    authors) keep the newest that fit its page and have no more in flight
    than the page holds of the largest event, `STORE_POINT_READS` at most;
    the rows a walk of many keys holds stay about twice a page.
  - The turns of the store: every try of a stored answer within
    `SUBS_READ_DEADLINE_MS`, `SUBS_READ_TRIES` tries; a connection's turns,
    then its address's (`SUBS_READS_PER_ADDR`, `SUBS_HEAVY_READS_PER_ADDR`:
    the connections of one address queue behind each other), then the
    relay's; a sync that finds no turn in time is answered `NEG-ERR` (the
    app asks by a REQ), not its connection closed; a sync's items, a peer's COUNT and a REQ of
    more than `SUBS_HEAVY_IDS` ids take one of the `SUBS_HEAVY_READS` turns
    and none of the usual ones; one caller's slow calls do not cut the
    limit of everybody; the reads of another datacenter in the settle of a
    region take a turn of their connection too.
  - COUNT is a peer's (`CLOSED "restricted: COUNT is answered for peers
    only"`, spec/compat.md 10); a connection of a client holds at most
    `LIMITS_MAX_SYNCS` syncs and `LIMITS_MAX_SYNC_ITEMS_PER_CONN` items, the
    process `LIMITS_MAX_SYNC_ITEMS` (`NEG-ERR "blocked: too many query
    results"`: the app asks by a REQ).
  - A stored answer is read a page at a time, each page's bytes reserved
    in `SUBS_ANSWER_BYTES` before it is read and given back as its events
    are queued (the first page small: `SUBS_ANSWER_SMALL_BYTES`, read past a
    full process, `SUBS_ANSWER_SMALL_AT_ONCE` at once; the next
    `SUBS_ANSWER_PAGE_BYTES`), within the shares of its connection, address
    and net; an answer waiting for the one before it reads ahead only a page
    that leaves one of every share free. The net tier (`SUBS_ANSWER_NET_BYTES`,
    `SUBS_MAX_KEYS_PER_NET`, `NET_IP6_NET_*`) is IPv6's: an IPv4 address is its
    own net, its share the address's alone (before, the share of the answers
    of an IPv4 address was the smaller of both, so its own setting did
    nothing past the net's). When a share is full the answer waits for room,
    the answers of one address in one queue in the order they came, for as
    long as its connection is open (the REQ stays pending, no `1013`: that
    is for a store that cannot answer, and a reconnect asks everything
    again); one that waits past `SUBS_READ_WAIT_MS` is counted
    (`answer_bytes_busy`). Only a holder that reads nothing is closed for
    another (`1008 too slow`, the one that holds the most of them): an
    answer of it has waited `SUBS_ANSWER_STUCK_MS` (15 s) for room in its
    queue while its socket took fewer than `SUBS_ANSWER_STUCK_BYTES`
    (16 KiB, 1.1 KB/s). A slow reader is the drain's alone (`NET_DRAIN_PER_MIB_SECS`).
    Before (a test of two regions): frames waiting and a
    socket that took less than the floor of the drain in one window of 3 s
    made a holder stuck; at a burst frames wait for every client, and a
    socket of an honest reader takes nothing for seconds while the link of
    its address is busy with the others or TCP waits on a full window, so
    800 clients behind one address were closed 20 a second for one another
    (76 came up) and came back to ask again. An attacker of one address
    holds its share (`SUBS_ANSWER_ADDR_BYTES`, 64 MiB, a quarter of the
    process) for `SUBS_ANSWER_STUCK_MS` and a sixteenth of it, then each of
    its connections that holds room is closed. An event
    goes once a question, whatever filter gives it; the same filter twice in
    a REQ is asked once; a question sends `SUBS_ANSWER_MAX_EVENTS` at most,
    and what is asked again after it (a spill, the second look) as much. The
    catch-ups (of the live bus and of a region) read a page at a time in the
    same room (a region's in a quarter of it), each frame within
    `SUBS_CATCHUP_SEND_MS` and the time its bytes give a reader, past it the
    client closed `1008 too slow`, never waited for by the others. A
    connection's answers in flight are `SUBS_ANSWERS_PER_CONN` (its frames
    wait for one to end).
  - Events of a client: `LIMITS_EVENTS_PER_MIN` and `LIMITS_EVENTS_BURST`
    a connection signed in, `LIMITS_ANON_EVENTS_*` one not signed in,
    `LIMITS_KEY_EVENTS_*` a key over its connections to this process (kept
    after its last connection until full again),
    `LIMITS_EVENT_RATE_BYTES` and `LIMITS_EVENT_BURST_BYTES` the bytes of a
    connection, `LIMITS_ADDR_EVENTS_*` and `LIMITS_ADDR_EVENT_*_BYTES` every
    connection of an address (kept likewise: a new connection or a
    throwaway key starts from what the address has left); `OK false
    "rate-limited: slow down"`; a peer has none.
  - A team's member removed has its subscriptions closed `restricted: not
    a member of this server` at the next look at the lists.
  - Last seen: a key never written by the process is written when one of
    its connections has lived `STATS_LAST_SEEN_FIRST_SECS` and asked or
    wrote something, within `STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN` of its
    address; the queue holds a key once, each step in constant time, and
    when full drops a new key's write first; `POST /stats/v1/forget`
    deletes keys (spec/stats.md 8).
  - A round of the catch-up of a region asks at most
    `REGION_CATCHUP_MAX_QUESTIONS` of the other datacenter, its tasks made
    as its turns let them run.
  - The shares, in numbers at the defaults (the process 256 MiB of
    answers, 5 M keys): a connection 4 MiB and 40 000 keys (20 000 before
    its sign-in); an address 16 MiB and 80 000 keys; an IPv6 /48 48 MiB and
    400 000 keys. 50 addresses at their share hold 4 M keys (of 5 M) and
    would hold 800 MiB of answers (of 256): past the room the connection
    holding the most and not reading is closed, so an honest answer still
    reads its page.

Planned (each a change of its own):

- Planned: a rate of REQs a connection; today the answers in flight, the
  live keys and the open subscriptions bound what a connection asks.
- Planned: a ceiling of the inflow to one recipient, sized from the busiest
  legitimate mailboxes; today the rates of the writers' connections and keys
  and the limits of an address bound it.
- Planned: a stream of their own, with its own bytes, for the gone marks of
  the queue; today `BUS_GONE_KEEP_DAYS` and `BUS_STREAM_MAX_BYTES` bound them
  with the jobs.
- Planned: a bound of the partitions a peer's question reads, sized from
  VPush; a client's question is bounded by its live keys.
- Planned: `LIMITS_MAX_FILTER_PRODUCT` to count every kind of
  `PRESENCE_KINDS` for a filter of authors without kinds; today
  `PRESENCE_RECALL_MAX_SUBJECTS` bounds its lookup.
- Planned: a refused frame read once by the policy.
- Planned: a rate of AUTH attempts a connection, taken before the check of
  the signature; today the frames of a connection are judged one at a time,
  an AUTH one check of a signature (tens of microseconds), so the reading
  of the connection and the caps of connections of an address and of a net
  bound them; `AUTH_MAX_CHALLENGES` bounds the challenges kept, not the
  tries.
- Planned: one NOTICE for binary frames a connection, not one a frame.
- Planned: the live copy of an event published with its text once, not
  once a key; today `LIMITS_MAX_INDEXED_TAGS` bounds the copies.
- Planned: the pages the store's driver holds for a walk sized by bytes,
  not by rows; today `SUBS_READ_CONCURRENCY` and the rows of a page bound
  them.
- Planned: the keys listened on carried to NATS by shards of their hashes,
  not a subscription each; today `SUBS_MAX_KEYS` and its shares bound them.
- Planned: a round of the catch-up of the live bus that waits for no slow
  reader; today a frame waits `SUBS_CATCHUP_SEND_MS` and the time its bytes
  give, then the reader is closed.
- Planned: the turns of the store taken in turn by address, not in the
  order asked; today a share an address bounds the queue before others.
- Planned: a bound of the waiting turns of each address that shrinks as the
  pacer fills; today `NET_IP_UPGRADES_WAITING` is its share and
  `NET_IP6_NET_UPGRADES_WAITING` the share of its IPv6 net.
- Planned: connections that never sign in and hold no subscription closed
  first, after a setting of seconds, when the relay is near
  `NET_MAX_CONNECTIONS` (peers apart); today `NET_IDLE_SECS` and the limits
  of an address bound them.
- Planned: the budgets of the access API kept by the grouping of the
  limits of an address (a /64), and their table forgotten in turn as the
  table of connections is, not by a walk of it; today each address is its
  own and a full table (`ACCESS_API_MAX_ADDRESSES`) is walked.
- Planned: a gone notice of another region carried with the kind 5 that
  made it, so a writer checks it as it checks the kind 5; today an id of an
  outbox is believed, and only a writer of a region may publish there.
- Planned: the id of the window of duplicates of the queue bound to the
  event's text; today a holder of serve's credential who learns an event
  first can hold its id for `BUS_DEDUP_WINDOW_SECS` (the event is refused
  as forged, and the true one waits out the window).
- Planned: the leaf links of the regions bound by user to the live
  subjects of their writers and relays (`e` and `x` each from its own);
  today a leaf user may publish either, and the id and the signature of
  what comes are checked.
- The app key is public, so the gate stops no flood; floods below the
  per-address limits from many addresses (L3/L4 and HTTP) are for the
  provider's filter in front.
- Planned: a bound of the bytes between regions; today the limits of each
  region bound what Cassandra and the leaf link copy to the other.

## 11. Data at rest

- Cassandra: transparent data encryption covers "commitlog, hints" only, off by
  default (cassandra.yaml, `transparent_data_encryption_options`); sstables are
  plain. NATS: JetStream can encrypt its files (`cipher`, `key`), and the docs
  say file system encryption "is normally recommended" instead
  ([encryption at rest](https://docs.nats.io/running-a-nats-service/nats_admin/jetstream_admin/encryption_at_rest)).
- **Decision: the data volumes on LUKS** (dm-crypt) where the provider allows a
  volume of our own, key entered at boot or held by the provider's KMS; else
  plain, and said so. What the disks hold: gift wraps encrypted end to end
  (NIP-59), group messages encrypted by the app, and in clear the metadata (the
  `p` and `h` tags, times, profiles, relations' public parts). A disk thrown
  away by a provider is the threat; LUKS answers it (S-R1, a warning when the
  data volume is not on dm-crypt).
- Backups: `nodetool snapshot vrelay` weekly, copied off the cluster encrypted
  (age or restic) to storage the servers can write but not delete; a dropped
  keyspace replicates to every region, a backup does not (9) (S-R2).

## 12. The checklist the audit runs

`deploy/cluster/audit.sh` prints each id with `ok`, `warn` or `FAIL`:

| Id | Check |
|---|---|
| S-P0 | no listening socket outside table 2 on a public address |
| S-P5, S-P10, S-P15 | 7778, 7779, 7783, 7784, 7199, 8222 on loopback only |
| S-P7, S-P8, S-P11, S-P12, S-P13 | 9042, 7000, 4222, 6222, 7422 on the WireGuard address only |
| S-P9, S-P14 | nothing on 7001, 7222 |
| S-F1 | no published port of a container of the stack |
| S-F3 | ufw active, default deny incoming |
| S-W1, S-W2 | every peer's handshake fresh; key file 0600 |
| S-T1 | `chronyc tracking`: offset < 50 ms (warn), < 500 ms (else FAIL) |
| S-C1, S-C2 | authenticator and authorizer set; `cassandra`/`cassandra` refused |
| S-C4 | `system_auth` uses NTS with every datacenter |
| S-C5 | UDFs and materialized views off |
| S-N1 | NATS refuses a connection without credentials |
| S-S1, S-S2, S-S3 | secrets directory 0700, files 0400; admin secrets absent (warn) |
| S-D1 | each container: non-root, `no-new-privileges`, no capabilities |
| S-R1 | data volume on dm-crypt (warn) |
