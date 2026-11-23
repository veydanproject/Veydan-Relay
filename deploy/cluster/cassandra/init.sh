#!/usr/bin/env bash
# One-shot job (compose service `cassandra-init`, profile `init`), run once on
# the first server of the first region (README, server 1, step 8). Safe to run
# again: it only checks what is there.
#
#   1. cassandra/cassandra still logs in: create the role `admin` (superuser,
#      the operator and `vrelay migrate`), then make `cassandra` unable to log
#      in, with a random password (spec/security.md 5).
#   2. As admin: the role `vrelay` (serve and write) with the password of its
#      file, SELECT and MODIFY on the keyspace vrelay and nothing else.
#   3. The system keyspaces still on SimpleStrategy: NetworkTopologyStrategy
#      with CASSANDRA_INIT_DCS (spec/cluster.md 1.7). Never changed again here:
#      a region is added by ALTER (README, server 2).
#   4. The keyspace vrelay, made here (not by migrate) so that it has the
#      replication of every datacenter (spec/cluster.md 1.1).
#
# The passwords are given to cqlsh on its command line, inside this short-lived
# container only, as the single-server compose's cassandra-init does.
set -euo pipefail

host=${CASSANDRA_HOST:?CASSANDRA_HOST}
dcs=${CASSANDRA_INIT_DCS:?CASSANDRA_INIT_DCS}
wait_s=${CASSANDRA_INIT_WAIT:-300}
admin_pass=$(cat /secrets/admin/cassandra-admin)
vrelay_pass=$(cat /secrets/admin/cassandra-vrelay)

cql() { cqlsh "$host" 9042 --request-timeout=60 "$@"; }
ping_as() { cql -u "$1" -p "$2" -e 'SELECT release_version FROM system.local' >/dev/null 2>&1; }
as_admin() { cql -u admin -p "$admin_pass" "$@"; }

# 'eu': 1, 'us': 1 from eu:1,us:1
replication="{'class': 'NetworkTopologyStrategy'"
IFS=, read -r -a pairs <<<"$dcs"
for p in "${pairs[@]}"; do
  dc=${p%%:*}
  n=${p#*:}
  case "$dc$n" in *[!a-zA-Z0-9_-]*) echo "CASSANDRA_INIT_DCS: bad entry $p" >&2; exit 1 ;; esac
  replication+=", '$dc': $n"
done
replication+="}"

deadline=$((SECONDS + wait_s))
mode=
while [ -z "$mode" ]; do
  if ping_as admin "$admin_pass"; then mode=ready
  elif ping_as cassandra cassandra; then mode=first
  elif [ "$SECONDS" -ge "$deadline" ]; then echo "no login works after ${wait_s}s" >&2; exit 1
  else sleep 3; fi
done

if [ "$mode" = first ]; then
  echo "first start: creating role admin"
  cql -u cassandra -p cassandra -e "CREATE ROLE IF NOT EXISTS admin WITH PASSWORD = '$admin_pass' AND SUPERUSER = true AND LOGIN = true"
  junk=$(head -c 256 /dev/urandom | tr -dc 'A-Za-z0-9' | head -c 40)
  as_admin -e "ALTER ROLE cassandra WITH LOGIN = false AND SUPERUSER = false AND PASSWORD = '$junk'"
fi

for ks in system_auth system_distributed system_traces; do
  current=$(as_admin -e "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '$ks'")
  if grep -q SimpleStrategy <<<"$current"; then
    echo "$ks: SimpleStrategy -> $replication"
    as_admin -e "ALTER KEYSPACE $ks WITH replication = $replication"
  else
    echo "$ks: left as it is: $(grep -o "{.*}" <<<"$current" || true)"
  fi
done

as_admin -e "CREATE KEYSPACE IF NOT EXISTS vrelay WITH replication = $replication AND durable_writes = true"
as_admin -e "CREATE ROLE IF NOT EXISTS vrelay WITH PASSWORD = '$vrelay_pass' AND SUPERUSER = false AND LOGIN = true"
# The role was there with another password (a new secret file): set it. 5.0
# refuses a second change of a password within 5 s ("can only be changed every
# 5000ms", seen with 5.0.9), so only when the login fails, and after a wait.
if ! ping_as vrelay "$vrelay_pass"; then
  sleep 6
  as_admin -e "ALTER ROLE vrelay WITH PASSWORD = '$vrelay_pass'"
fi
as_admin -e "GRANT SELECT ON KEYSPACE vrelay TO vrelay"
as_admin -e "GRANT MODIFY ON KEYSPACE vrelay TO vrelay"

if ping_as cassandra cassandra; then echo "the default superuser still logs in" >&2; exit 1; fi
ping_as vrelay "$vrelay_pass"
echo "cassandra: roles admin and vrelay ok; keyspaces:"
as_admin -e "SELECT keyspace_name, replication FROM system_schema.keyspaces"
