#!/usr/bin/env bash
# The audit of one server of the cluster (spec/security.md 12): reads, changes
# nothing. Prints each check as `ok`, `warn` or `FAIL` with its id; exits 1
# when anything failed.
#   sudo ./audit.sh cluster.env
set -uo pipefail

env_file=${1:?usage: audit.sh <cluster.env>}
declare -A cfg
while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in '' | '#'*) continue ;; esac
  cfg[${line%%=*}]=${line#*=}
done <"$env_file"
wg_ip=${cfg[WG_IP]:?WG_IP}
secrets=${cfg[SECRETS]:-/opt/veydan/secrets}
data=${cfg[DATA]:-/opt/veydan/data}
# Pinned by tag and digest, as nats/render.sh; NATS_BOX_IMAGE names another.
box=${NATS_BOX_IMAGE:-natsio/nats-box:0.20.2@sha256:5162fca0f56ebe6f78e612e1ded143ce978e088393476033020e6251358dba6f}

failed=0
ok() { printf 'ok    %-6s %s\n' "$1" "$2"; }
warn() { printf 'warn  %-6s %s\n' "$1" "$2"; }
fail() { printf 'FAIL  %-6s %s\n' "$1" "$2"; failed=1; }

# ---- ports (S-P*) -------------------------------------------------------------
# local address and port of every listening socket, tcp and udp
mapfile -t socks < <(ss -H -ltnu | awk '{print $1, $5}')
is_loop() { case "$1" in 127.* | '[::1]' | ::1) return 0 ;; *) return 1 ;; esac; }
# udp 68 and 546: the DHCP clients of the provider network
public_ok=" tcp:443 tcp:80 tcp:22 udp:51820 udp:68 udp:546 "
loop_only=" 7199 8222 7778 7779 "
wg_only=" 7000 9042 4222 6222 7422 "
p0=ok
for s in "${socks[@]}"; do
  proto=${s%% *}
  addr=${s#* }
  port=${addr##*:}
  host=${addr%:*}
  host=${host%%%*}
  if [[ "$loop_only" == *" $port "* ]] && ! is_loop "$host"; then fail S-P5 "$port listens on $host, must be loopback only"; p0=bad; fi
  if [[ "$wg_only" == *" $port "* ]] && [ "$host" != "$wg_ip" ]; then fail S-P7 "$port listens on $host, must be $wg_ip only"; p0=bad; fi
  case "$port" in 7001 | 7222) fail S-P9 "$port listens ($host): it must not"; p0=bad ;; esac
  if ! is_loop "$host" && [ "$host" != "$wg_ip" ] && [[ "$public_ok" != *" $proto:$port "* ]]; then
    fail S-P0 "$proto $addr listens on a public address and is not in the table"; p0=bad
  fi
done
[ "$p0" = ok ] && ok S-P0 "listening sockets as spec/security.md 2"

# ---- firewall, docker (S-F*) --------------------------------------------------
if ufw status verbose 2>/dev/null | grep -q 'Status: active' && ufw status verbose | grep -q 'deny (incoming)'; then
  ok S-F3 "ufw active, default deny incoming"
else
  fail S-F3 "ufw not active or not deny incoming"
fi
# The local lock of firewall.sh: JMX, the page of NATS, the statistics, CQL
# and NATS for their users alone (an owner match on the loopback).
lock=$(nft list table inet veydan_local 2>/dev/null || true)
f4=ok
for p in '{ 7000, 7199 }' 9042 4222 '{ 6222, 7422 }' 8222 '{ 7783, 7784 }'; do
  grep -qF "tcp dport $p meta skuid != {" <<<"$lock" || f4="no rule for $p"
done
if [ "$f4" = ok ] && grep -q 'hook output' <<<"$lock"; then ok S-F4 "the local lock (nft table inet veydan_local) in place"
else fail S-F4 "the local lock is not in place ($f4): sudo ./firewall.sh again, or systemctl restart veydan-local-lock"; fi
mapfile -t ctrs < <(docker ps --format '{{.Names}}' | grep -E '^vr-' || true)
[ "${#ctrs[@]}" -gt 0 ] || warn S-F1 "no container vr-* running"
for c in "${ctrs[@]}"; do
  ports=$(docker inspect -f '{{json .HostConfig.PortBindings}}' "$c")
  mode=$(docker inspect -f '{{.HostConfig.NetworkMode}}' "$c")
  if [ "$mode" = host ] && { [ "$ports" = "{}" ] || [ "$ports" = "null" ]; }; then ok S-F1 "$c: host network, no published port"
  else fail S-F1 "$c: network $mode, published $ports"; fi
  user=$(docker inspect -f '{{.Config.User}}' "$c")
  sec=$(docker inspect -f '{{json .HostConfig.SecurityOpt}}' "$c")
  caps=$(docker inspect -f '{{json .HostConfig.CapDrop}}' "$c")
  if [ -n "$user" ] && [ "${user%%:*}" != 0 ] && [ "${user%%:*}" != root ] && [[ "$sec" == *no-new-privileges* ]] && [[ "$caps" == *ALL* ]]; then
    ok S-D1 "$c: user $user, no-new-privileges, no capabilities"
  else
    fail S-D1 "$c: user '$user', security_opt $sec, cap_drop $caps"
  fi
done

# ---- WireGuard (S-W*) ---------------------------------------------------------
now=$(date +%s)
if out=$(wg show wg0 latest-handshakes 2>/dev/null) && [ -n "$out" ]; then
  while read -r key ts; do
    age=$((now - ts))
    if [ "$ts" -eq 0 ]; then fail S-W1 "peer ${key:0:8}…: no handshake ever"
    elif [ "$age" -gt 180 ]; then fail S-W1 "peer ${key:0:8}…: last handshake ${age}s ago"
    else ok S-W1 "peer ${key:0:8}…: handshake ${age}s ago"; fi
  done <<<"$out"
else
  fail S-W1 "wg0 is not up or has no peer"
fi
for f in /etc/wireguard/private.key /etc/wireguard/wg0.conf; do
  [ -e "$f" ] || continue
  m=$(stat -c '%a %U' "$f")
  [ "$m" = "600 root" ] && ok S-W2 "$f $m" || fail S-W2 "$f is $m, must be 600 root"
done

# ---- clock (S-T1) -------------------------------------------------------------
if t=$(chronyc tracking 2>/dev/null | awk -F: '/^System time/ {print $2}'); [ -n "$t" ]; then
  off=$(awk '{print $1}' <<<"$t")
  ms=$(awk -v o="$off" 'BEGIN { o = o < 0 ? -o : o; printf "%d", o * 1000 }')
  if [ "$ms" -ge 500 ]; then fail S-T1 "clock off by ${ms} ms (stop this server's writers)"
  elif [ "$ms" -ge 50 ]; then warn S-T1 "clock off by ${ms} ms"
  else ok S-T1 "clock off by ${ms} ms"; fi
else
  fail S-T1 "chrony is not running (systemd-timesyncd is SNTP only: spec/cluster.md 1.6)"
fi

# ---- Cassandra (S-C*) ---------------------------------------------------------
if docker inspect vr-cassandra >/dev/null 2>&1; then
  yaml=$(docker exec vr-cassandra cat /etc/cassandra/cassandra.yaml)
  grep -qx 'authenticator: PasswordAuthenticator' <<<"$yaml" && grep -qx 'authorizer: CassandraAuthorizer' <<<"$yaml" \
    && ok S-C1 "PasswordAuthenticator, CassandraAuthorizer" || fail S-C1 "authenticator or authorizer not set"
  grep -qx 'user_defined_functions_enabled: false' <<<"$yaml" && grep -qx 'materialized_views_enabled: false' <<<"$yaml" \
    && ok S-C5 "UDFs and materialized views off" || fail S-C5 "UDFs or materialized views on"
  if docker exec vr-cassandra cqlsh "$wg_ip" -u cassandra -p cassandra -e 'SELECT now() FROM system.local' >/dev/null 2>&1; then
    fail S-C2 "cassandra/cassandra logs in"
  else
    ok S-C2 "cassandra/cassandra refused"
  fi
  pw_file=$secrets/vrelay/cassandra-vrelay
  if [ -r "$pw_file" ]; then
    dcs=$(docker exec vr-cassandra nodetool status 2>/dev/null | awk '/^Datacenter:/ {print $2}')
    # the password goes to cqlsh inside the container, not on this host's command line
    repl=$(docker exec -i vr-cassandra sh -c 'read -r p; cqlsh "$0" -u vrelay -p "$p" -e "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '"'"'system_auth'"'"'" 2>/dev/null' "$wg_ip" <"$pw_file")
    c4=ok
    grep -q NetworkTopologyStrategy <<<"$repl" || { fail S-C4 "system_auth is not on NetworkTopologyStrategy"; c4=bad; }
    for dc in $dcs; do grep -q "'$dc'" <<<"$repl" || { fail S-C4 "system_auth has no copy in datacenter $dc"; c4=bad; }; done
    [ "$c4" = ok ] && ok S-C4 "system_auth in every datacenter ($(echo $dcs))"
  else
    warn S-C4 "no $pw_file to read the keyspaces with"
  fi
else
  warn S-C1 "no container vr-cassandra"
fi

# ---- NATS (S-N1) --------------------------------------------------------------
if out=$(docker run --rm --network host "$box" nats -s "nats://$wg_ip:4222" rtt 2>&1); then
  fail S-N1 "NATS answers a client without credentials"
elif grep -qi 'authorization' <<<"$out"; then
  ok S-N1 "NATS refuses a client without credentials"
else
  warn S-N1 "NATS not reached at $wg_ip:4222: $(head -c 120 <<<"$out")"
fi

# ---- secrets (S-S*) -----------------------------------------------------------
if [ -d "$secrets" ]; then
  m=$(stat -c '%a %U' "$secrets")
  [ "$m" = "700 root" ] && ok S-S1 "$secrets $m" || fail S-S1 "$secrets is $m, must be 700 root"
  bad=$(find "$secrets" -type f ! -perm 0400 -printf '%m %p\n')
  [ -z "$bad" ] && ok S-S2 "every secret file 0400" || fail S-S2 "not 0400: $(tr '\n' ' ' <<<"$bad")"
  for f in cassandra-admin nats-migrate; do
    [ -e "$secrets/admin/$f" ] && warn S-S3 "$secrets/admin/$f is on the server (keep it with the operator)"
  done
else
  fail S-S1 "no $secrets"
fi

# ---- data at rest (S-R1) ------------------------------------------------------
if [ -d "$data" ]; then
  src=$(findmnt -no SOURCE --target "$data")
  if lsblk -s -no TYPE "$src" 2>/dev/null | grep -qx crypt; then ok S-R1 "$data on dm-crypt ($src)"
  else warn S-R1 "$data on $src, not dm-crypt (spec/security.md 11)"; fi
fi

exit "$failed"
