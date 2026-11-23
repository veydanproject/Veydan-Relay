#!/usr/bin/env bash
# Renders nats-server.conf.tmpl for this server (README, step 6):
#   sudo ./nats/render.sh cluster.env
# Reads the settings of cluster.env and the clear passwords of
# ${SECRETS}/admin, writes ${SECRETS}/nats/nats-server.conf, mode 0400, owned by
# the uid of the nats container (1000), in a folder of root (0750, its group). The bcrypt hashes are made by the nats
# tool of the nats-box image, the password given in its environment, not on a
# command line. Run again after any change of a password or of the routes; then
# `docker compose ... restart nats` (or `nats-server --signal reload`).
set -euo pipefail
shopt -u patsub_replacement 2>/dev/null || true

env_file=${1:?usage: render.sh <cluster.env>}
here=$(cd "$(dirname "$0")" && pwd)
tmpl=$here/nats-server.conf.tmpl
nats_uid=${NATS_UID:-1000}
# Pinned by tag and digest; NATS_BOX_IMAGE names another.
box=${NATS_BOX_IMAGE:-natsio/nats-box:0.20.2@sha256:5162fca0f56ebe6f78e612e1ded143ce978e088393476033020e6251358dba6f}

# KEY=value lines, not sourced (values such as <placeholders> are not shell).
declare -A cfg
while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in '' | '#'*) continue ;; esac
  cfg[${line%%=*}]=${line#*=}
done <"$env_file"
need() { [ -n "${cfg[$1]:-}" ] || { echo "$env_file: $1 is empty" >&2; exit 1; }; printf '%s' "${cfg[$1]}"; }

region=$(need REGION)
REGION=$(need REGION_UPPER)
secrets=$(need SECRETS)
admin=$secrets/admin
pw() {
  local f=$admin/$1
  [ -s "$f" ] || { echo "missing secret $f (README, step 4)" >&2; exit 1; }
  local p
  p=$(tr -d '\n' <"$f")
  [ "${#p}" -ge 16 ] || { echo "$f: shorter than 16 characters" >&2; exit 1; }
  printf '%s' "$p"
}
hash() {
  local p h
  p=$(pw "$1")
  h=$(PASSWORD=$p docker run --rm -e PASSWORD "$box" nats server passwd </dev/null | tr -d '\r\n')
  case "$h" in '$2'?'$'*) printf '%s' "$h" ;; *) echo "no bcrypt hash for $1" >&2; exit 1 ;; esac
}

declare -A v
v[NODE]=$(need NODE)
v[WG_IP]=$(need WG_IP)
v[NATS_JS_MAX_MEMORY]=$(need NATS_JS_MAX_MEMORY)
v[NATS_JS_MAX_FILE]=$(need NATS_JS_MAX_FILE)
v[r]=$region
v[R]=$REGION
v[SERVE_HASH]=$(hash nats-serve)
v[WRITE_HASH]=$(hash nats-write)
v[MIGRATE_HASH]=$(hash nats-migrate)
v[SYS_HASH]=$(hash nats-sys)

# The cluster of the region: only with other servers of it. A cluster block
# with JetStream and no route is refused ("JetStream cluster requires
# configured routes or solicited leafnode for the system account", NATS
# 2.15.3), and a route to itself counts as a second peer (no meta leader):
# both tried. So one server a region is a standalone JetStream.
routes=""
IFS=, read -r -a peers <<<"${cfg[NATS_ROUTES]:-}"
for ip in "${peers[@]}"; do
  [ -n "$ip" ] || continue
  [ "$ip" != "${v[WG_IP]}" ] || { echo "NATS_ROUTES must not name this server" >&2; exit 1; }
  routes+="    \"nats-route://route:$(pw nats-route)@$ip:6222\""$'\n'
done
if [ -n "$routes" ]; then
  v[CLUSTER_BLOCK]="# The cluster of the region (cluster.md 2.7).
cluster {
  name: \"$region\"
  listen: \"${v[WG_IP]}:6222\"
  authorization {
    user: route
    password: \"$(hash nats-route)\"
  }
  routes: [
${routes%$'\n'}
  ]
}"
else
  v[CLUSTER_BLOCK]="# One server in this region: JetStream standalone, no cluster block (cluster.md 2.7)."
fi

deny='[ "vrelay.*.write.>", "vrelay.*.ack.>", "vrelay.*.out.>", "vrelay.*.presence.>", "$JS.API.>" ]'
case "$(need LEAF_ROLE)" in
  hub)
    users=""
    IFS=, read -r -a spokes <<<"$(need LEAF_SPOKES)"
    for s in "${spokes[@]}"; do
      users+="      { user: leaf_$s, password: \"$(hash "nats-leaf-$s")\", account: RELAY }"$'\n'
    done
    v[LEAF_BLOCK]="# The hub of the leaf links (cluster.md 2.1): the other regions connect here.
leafnodes {
  listen: \"${v[WG_IP]}:7422\"
  authorization {
    users: [
${users%$'\n'}
    ]
  }
}"
    ;;
  spoke)
    urls=""
    IFS=, read -r -a hubs <<<"$(need LEAF_HUB_IPS)"
    for ip in "${hubs[@]}"; do
      urls+="\"nats-leaf://leaf_$region:$(pw "nats-leaf-$region")@$ip:7422\", "
    done
    v[LEAF_BLOCK]="# The leaf link to the hub region (cluster.md 2.1), bound to the account RELAY,
# the subjects that stay in their region denied both ways (security.md 4.2).
leafnodes {
  remotes: [
    {
      urls: [ ${urls%, } ]
      account: RELAY
      deny_imports: $deny
      deny_exports: $deny
    }
  ]
}"
    ;;
  *) echo "LEAF_ROLE must be hub or spoke" >&2; exit 1 ;;
esac

out=$(<"$tmpl")
for k in "${!v[@]}"; do
  out=${out//@$k@/${v[$k]}}
done
if grep -q '@[A-Za-z_]*@' <<<"$out"; then
  echo "unfilled placeholders: $(grep -o '@[A-Za-z_]*@' <<<"$out" | sort -u | tr '\n' ' ')" >&2
  exit 1
fi

# The folder is root's (read by the group of the nats container): root writes
# in no folder of another user, where a link put there would take its write
# elsewhere; a new file of a name nobody knows is renamed over the old one.
install -d -m 0750 -o root -g "$nats_uid" "$secrets/nats"
dest=$secrets/nats/nats-server.conf
umask 077
tmp=$(mktemp "$secrets/nats/.nats-server.conf.XXXXXX")
printf '%s\n' "$out" >"$tmp"
chown "$nats_uid:$nats_uid" "$tmp"
chmod 0400 "$tmp"
mv -fT "$tmp" "$dest"
echo "written $dest"
