#!/usr/bin/env bash
# Entrypoint wrapper of the cassandra service of the cluster: puts the settings
# of overrides.yaml into cassandra.yaml, sets auto_bootstrap, then hands over to
# the image's own entrypoint (which writes the addresses, seeds, snitch,
# cluster name, tokens and cassandra-rackdc.properties from CASSANDRA_*).
# Idempotent: the same on every start. Runs as the image's user cassandra
# (compose `user: 999:999`); /etc/cassandra is writable by it in the image.
set -euo pipefail

conf=${CASSANDRA_CONF:-/etc/cassandra}/cassandra.yaml
overrides=${CASSANDRA_OVERRIDES:-/vd/overrides.yaml}

# One `key: value` a line; the first line of that key, commented or not, is
# replaced; a key the file lacks is added at its end.
set_key() {
  local key=$1 value=$2
  if grep -qE "^(# )?${key}:" "$conf"; then
    sed -i -E "0,/^(# )?${key}:.*/s||${key}: ${value}|" "$conf"
  else
    printf '%s: %s\n' "$key" "$value" >>"$conf"
  fi
}

while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in '' | '#'*) continue ;; esac
  key=${line%%:*}
  value=${line#*:}
  value=${value# }
  case "$key" in *[!a-z0-9_]* | '') echo "overrides.yaml: not a top-level key: $line" >&2; exit 1 ;; esac
  set_key "$key" "$value"
done <"$overrides"

# auto_bootstrap is a hidden setting: false only while a new region is added
# (spec/cluster.md 1.8); else the line is removed and the default (true) holds.
case "${CASSANDRA_AUTO_BOOTSTRAP:-true}" in
  false) set_key auto_bootstrap false ;;
  true) sed -i -E '/^auto_bootstrap:/d' "$conf" ;;
  *) echo "CASSANDRA_AUTO_BOOTSTRAP must be true or false" >&2; exit 1 ;;
esac

exec docker-entrypoint.sh "$@"
