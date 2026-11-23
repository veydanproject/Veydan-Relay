# The relay across regions: bring-up

The files of one server of the cluster of spec/cluster.md, hardened as
spec/security.md says. The start: `eu-1` (server 1, the first region, hub of
the leaf link) and `us-1` (server 2, a new region joining it). Debian 13, 8 GB,
Docker with compose. Every command runs as root on the server named in its
step, from this folder.

| File | What |
|---|---|
| `cluster-env.example` | the settings of one server; copy to `cluster.env` (ignored by git), no secret in it |
| `compose.yaml` | Cassandra, NATS, `vrelay serve`, `vrelay write`, the one-shots `cassandra-init` and `vrelay-migrate`; host network, nothing published |
| `cassandra/overrides.yaml`, `cassandra/entrypoint.sh` | the settings of cassandra.yaml (logins, hints, the formats of 5.0, the commit log, timeouts, guardrails: spec/tuning.md 2), put in at each start; the server kit carries the same file |
| `cassandra/init.sh` | roles `admin` and `vrelay`, the system keyspaces on NTS, the keyspace `vrelay`; first server only |
| `nats/nats-server.conf.tmpl`, `nats/render.sh` | the NATS server of a region: domain, accounts, users and their permissions, the leaf link |
| `wireguard/wg0.conf.example` | the tunnel between servers |
| `firewall.sh` | ufw, and the local lock: the ports of the store, the bus and the statistics for their users alone (nftables, `veydan-local-lock.service`) |
| `audit.sh` | the checks of spec/security.md 12 |
| `systemd/vrelay-repair.*` | the weekly repair |

What runs with this vrelay: the store over both regions, a queue per region,
live events, deletions and presence across regions, and the catch-up after a
cut (spec/cluster.md 3). The image is `rookbeam/vrelay` at an exact version
(`VRELAY_TAG`). `storage_compatibility_mode: NONE` of the overrides is for a
new cluster: its files cannot be read by Cassandra 4 again (spec/tuning.md 2.1).

## Server 1: `eu-1`

**1. The base.**

```sh
apt install -y docker.io docker-compose-plugin wireguard chrony ufw
systemctl disable --now systemd-timesyncd; systemctl enable --now chrony
```

Check: `chronyc tracking` shows `Leap status : Normal` and a system time within
a few ms.

**2. WireGuard** (`wireguard/wg0.conf.example`): keys, the peer `us-1` already
listed (its handshake waits until server 2 is up).

```sh
umask 077; wg genkey | tee /etc/wireguard/private.key | wg pubkey > /etc/wireguard/public.key
wg genpsk > /etc/wireguard/psk-us-1         # give it to us-1 by a safe way, with public.key
cp wireguard/wg0.conf.example /etc/wireguard/wg0.conf   # then fill its <...>
systemctl enable --now wg-quick@wg0
```

Check: `ip -br addr show wg0` shows `10.77.1.1/16`.

**3. Settings and firewall.**

```sh
cp cluster-env.example cluster.env     # REGION=eu, NODE=eu-1, WG_IP=10.77.1.1, LEAF_ROLE=hub, LEAF_SPOKES=us,
                                       # CASSANDRA_INIT_DCS=eu:1, the vrelay image and host names
./firewall.sh cluster.env "<operator address>" "<public address of us-1>"
```

Check: `ufw status verbose` as spec/security.md 3.

**4. Secrets and data folders.** Each container reads only its own folder.

```sh
S=/opt/veydan/secrets; D=/opt/veydan/data
install -d -m 0700 -o root $S $S/admin
gen() { head -c 512 /dev/urandom | tr -dc 'A-Za-z0-9' | head -c 32; }
for f in cassandra-admin cassandra-vrelay nats-serve nats-write nats-migrate nats-sys nats-route nats-leaf-us; do
  [ -s $S/admin/$f ] || { gen > $S/admin/$f; chmod 0400 $S/admin/$f; }
done
# vrelay's own copies (owned by the uid of its image, VRELAY_UID)
install -d -m 0700 -o 65532 -g 65532 $S/vrelay
for f in cassandra-vrelay nats-serve nats-write; do install -m 0400 -o 65532 -g 65532 $S/admin/$f $S/vrelay/$f; done
# app-key and peer-key: the network's own (MESH_APP_KEY, MESH_PEER_KEY), not new ones
install -m 0400 -o 65532 -g 65532 /dev/stdin $S/vrelay/app-key  < <(printf '%s' '<the app key>')
install -m 0400 -o 65532 -g 65532 /dev/stdin $S/vrelay/peer-key < <(printf '%s' '<the peer key>')
install -d -m 0700 -o 999 -g 999 $D/cassandra $D/cassandra-log
install -d -m 0700 -o 1000 -g 1000 $D/nats
```

`nats-leaf-us` is the password of `us`'s leaf link: the same file goes to
`us-1` (step 4 there). Check: `./audit.sh cluster.env` shows S-S1 and S-S2 ok
(S-S3 warns: the admin secrets are on the server until step 11).

**5. NATS.**

```sh
./nats/render.sh cluster.env
docker compose --env-file cluster.env up -d nats
```

Check: `curl -s 'http://127.0.0.1:8222/healthz?js-enabled-only=true'` is
`{"status":"ok"}`; `curl -s 127.0.0.1:8222/jsz | grep domain` shows `eu`;
`ss -ltn` shows 4222 on `10.77.1.1` and 7422 on `10.77.1.1`, 8222 on
`127.0.0.1`, nothing on 6222 (one server: no cluster block).

**6. Cassandra.**

```sh
docker compose --env-file cluster.env up -d cassandra
```

Check (2 min): `docker exec vr-cassandra nodetool status` shows `Datacenter: eu`,
one node `UN` at `10.77.1.1`, rack `r1`; `ss -ltn` shows 7000 and 9042 on
`10.77.1.1`, 7199 on `127.0.0.1`.

**7. Roles and keyspaces.**

```sh
docker compose --env-file cluster.env --profile init run --rm cassandra-init
```

Check: its last lines list `system_auth`, `system_distributed`,
`system_traces` and `vrelay` on `NetworkTopologyStrategy` with `'eu': '1'`;
`cassandra/cassandra` refused (it checks that itself).

**8. The tables and streams of vrelay.**

```sh
docker compose --env-file cluster.env --profile migrate run --rm vrelay-migrate
```

Check: `NATS_PASSWORD=$(cat $S/admin/nats-migrate) docker run --rm --network host
-e NATS_PASSWORD natsio/nats-box:0.20.2 nats -s nats://10.77.1.1:4222 --user migrate
stream ls` lists `VRELAY_WRITE_EU` and `VRELAY_PRESENCE_EU` (the password goes
by the environment, not the command line; the `nats` commands below the same
way, with the user named).

**9. The relay.**

```sh
docker compose --env-file cluster.env --profile relay up -d
```

The kit's nginx terminates TLS on 443 and passes to `127.0.0.1:7778` (WebSockets)
and `127.0.0.1:7779` (NIP-11), as today. Check: `curl -s -H 'Accept:
application/nostr+json' https://<relay host>/` answers NIP-11; an event sent by
a client is answered `OK true` and read back.

**10. The weekly repair** (Monday for `eu-1`):

```sh
cp systemd/vrelay-repair.service systemd/vrelay-repair.timer /etc/systemd/system/
systemctl daemon-reload && systemctl enable --now vrelay-repair.timer
```

**11. Audit, and the admin secrets away.** `./audit.sh cluster.env`: every line
`ok` but S-W1 (no handshake with `us-1` yet), S-S3 and maybe S-R1. Keep
`cassandra-admin` and `nats-migrate` in the operator's password manager, and
remove them from `$S/admin` when server 2 is done (they are needed again for a
`migrate` of a new version).

## Server 2: `us-1` (a new region)

Steps 1 to 4 as on server 1, with `REGION=us`, `REGION_UPPER=US`, `NODE=us-1`,
`WG_IP=10.77.2.1`, `REGION_SUBNET=10.77.2.0/24`, `LEAF_ROLE=spoke`,
`LEAF_HUB_IPS=10.77.1.1`, `LEAF_HUB_REGION=eu`, **`CASSANDRA_AUTO_BOOTSTRAP=false`**;
its WireGuard peer is `eu-1` with the same PSK; `firewall.sh` with `eu-1`'s
public address. The secrets: the same `cassandra-admin`, `cassandra-vrelay`
and `nats-leaf-us` as `eu-1` (one cluster, one leaf user), new ones for the
rest (each region's NATS has its own users).

Check after step 2: `wg show wg0` on both servers shows a handshake;
`ping -c3 10.77.1.1` from `us-1`. After step 3: `./audit.sh cluster.env` S-F3 ok.

**5. NATS, the leaf link.**

```sh
./nats/render.sh cluster.env
docker compose --env-file cluster.env up -d nats
```

Check: in `docker logs vr-nats`, `Leafnode connection created for account:
RELAY` and `JetStream using domains: local "us", remote "eu"`; on `eu-1`,
`curl -s 127.0.0.1:8222/leafz` lists one leaf, account `RELAY`. A live event
crosses: on `us-1`, `nats --user serve sub 'vrelay.live.>'`; on `eu-1`,
`nats --user write pub vrelay.live.e.test.test.test.1 x`: it arrives on `us-1`.

**6. Cassandra, joining as a new datacenter.**

```sh
docker compose --env-file cluster.env up -d cassandra
```

Check: on either server, `nodetool status` shows `Datacenter: eu` and
`Datacenter: us`, both nodes `UN`; `us-1` owns nothing yet for `vrelay`
(`nodetool status vrelay`).

**7. The keyspaces get a copy in `us`** (on `eu-1`, as admin; the init is not
run again):

```sh
P=$(cat $S/admin/cassandra-admin)
for ks in vrelay system_auth system_distributed system_traces; do
  docker exec vr-cassandra cqlsh 10.77.1.1 -u admin -p "$P" -e \
    "ALTER KEYSPACE $ks WITH replication = {'class': 'NetworkTopologyStrategy', 'eu': 1, 'us': 1}"
done
```

**8. The data streams into `us`** (on `us-1`; name the source datacenter):

```sh
docker exec vr-cassandra nodetool rebuild -- eu
```

Check: `nodetool netstats` until no stream is left; `nodetool status vrelay`
shows each node owning 100 %. Then set `CASSANDRA_AUTO_BOOTSTRAP=true` in
`us-1`'s `cluster.env` (it is read at the next start; the node has its data
now).

**9. vrelay of `us`.** Steps 8, 9, 10 of server 1 on `us-1` (`migrate` makes
`VRELAY_WRITE_US` and `VRELAY_PRESENCE_US` in the domain `us`; its repair day is
Thursday).

Checks across:

- An event sent to `eu`'s relay: on `us-1`,
  `cqlsh 10.77.2.1 -u vrelay ... -e "CONSISTENCY LOCAL_ONE; SELECT id FROM vrelay.event WHERE id = 0x<id>"`
  finds it within a second.
- A client subscribed on `us`'s relay gets an event sent to `eu`'s, at once.
- `./audit.sh cluster.env` on both servers: every line `ok` (S-S3 and S-R1 may
  warn).

## Later

- **A region down, a link cut, coming back**: spec/cluster.md 1.3 (hints, the
  repair after more than 24 h, never back with its data after more than 10
  days) and 2.6.
- **A second and third server in a region**: Cassandra as spec/cluster.md 1.8;
  NATS by backup and restore, spec/cluster.md 2.7 (adding a cluster block to a
  standalone server lost its streams in a trial).
- **A third region**: spec/cluster.md 1.8 and 2.1 (the leaf links form a tree:
  decide the hub, or a super-cluster, then).
