#!/usr/bin/env bash
# The firewall of one server of the cluster (spec/security.md 3), with ufw:
#   sudo ./firewall.sh cluster.env "<operator address>[,...]" "<public address of each other server>[,...]"
# Safe to run again (ufw keeps one copy of a rule). It denies every incoming
# connection but those of spec/security.md 2. Docker adds no rule of its own
# for this stack: every container is on the host's network, none publishes a
# port (compose.yaml). Then the local lock: the ports of the store, the bus
# and the statistics for the users that need them alone (nftables, below).
set -euo pipefail

env_file=${1:?usage: firewall.sh <cluster.env> <operator addresses> <other servers public addresses>}
operators=${2:?operator addresses, comma separated}
peers=${3:?public addresses of the other servers, comma separated}

declare -A cfg
while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in '' | '#'*) continue ;; esac
  cfg[${line%%=*}]=${line#*=}
done <"$env_file"
region_net=${cfg[REGION_SUBNET]:?REGION_SUBNET}
wg_net=${cfg[WG_NET]:?WG_NET}
role=${cfg[LEAF_ROLE]:?LEAF_ROLE}

ufw default deny incoming
ufw default allow outgoing
ufw default deny routed

# Public: the relay (nginx: TLS, and ACME on 80).
ufw allow 443/tcp comment 'relay (nginx, TLS)'
ufw allow 80/tcp comment 'ACME'

IFS=, read -r -a ops <<<"$operators"
for a in "${ops[@]}"; do ufw allow from "$a" to any port 22 proto tcp comment 'ssh, operator'; done

IFS=, read -r -a ps <<<"$peers"
for a in "${ps[@]}"; do ufw allow from "$a" to any port 51820 proto udp comment 'wireguard, our servers'; done

# Inside WireGuard only (every internal port listens on the wg0 address).
ufw allow in on wg0 from "$wg_net" to any port 7000 proto tcp comment 'cassandra internode'
ufw allow in on wg0 from "$wg_net" to any port 9042 proto tcp comment 'cassandra cql'
ufw allow in on wg0 from "$region_net" to any port 4222 proto tcp comment 'nats clients, this region'
ufw allow in on wg0 from "$region_net" to any port 6222 proto tcp comment 'nats routes, this region'
if [ "$role" = hub ]; then
  ufw allow in on wg0 from "$wg_net" to any port 7422 proto tcp comment 'nats leaf links of the other regions'
fi

ufw --force enable
ufw status verbose

# The local lock (spec/security.md 3): every container is on the host's
# network, so JMX (7199, no password), the page of NATS (8222) and the
# statistics of vrelay (7783, 7784) listen on the host's own loopback, and
# CQL and NATS on its wg0 address, which a local process reaches on the
# loopback too. Only the users that need them may open them (the owner of
# the socket, nftables meta skuid): root; 999 Cassandra (its nodetool, its
# one-shots); 1000 NATS (its health check); vrelay (VRELAY_UID); vagent, the
# agent of the server, when it is there. Kept in /etc/veydan and put at
# every boot by veydan-local-lock.service, before docker.
command -v nft >/dev/null || { echo "firewall.sh: no nft (apt-get install nftables)" >&2; exit 1; }
vr=${cfg[VRELAY_UID]:-65532}
[[ "$vr" =~ ^[0-9]+$ ]] || { echo "VRELAY_UID: a number" >&2; exit 1; }
agent=$(id -u vagent 2>/dev/null || true)
set_of() { printf '%s\n' "$@" | sort -nu | paste -sd, - | sed 's/,/, /g'; }
install -d -m 0755 /etc/veydan
cat >/etc/veydan/local-lock.nft <<EOF
# Made by firewall.sh (services/relay/deploy/cluster); made anew when it runs.
table inet veydan_local
delete table inet veydan_local
table inet veydan_local {
	chain out {
		type filter hook output priority -150; policy accept;
		oifname != "lo" return
		tcp flags & (syn | ack) != syn return
		tcp dport { 7000, 7199 } meta skuid != { $(set_of 0 999) } counter reject with tcp reset
		tcp dport 9042 meta skuid != { $(set_of 0 999 "$vr") } counter reject with tcp reset
		tcp dport 4222 meta skuid != { $(set_of 0 1000 "$vr") } counter reject with tcp reset
		tcp dport { 6222, 7422 } meta skuid != { $(set_of 0 1000) } counter reject with tcp reset
		tcp dport 8222 meta skuid != { $(set_of 0 1000 "$vr" ${agent:+"$agent"}) } counter reject with tcp reset
		tcp dport { 7783, 7784 } meta skuid != { $(set_of 0 "$vr" ${agent:+"$agent"}) } counter reject with tcp reset
	}
}
EOF
cat >/etc/systemd/system/veydan-local-lock.service <<'EOF'
[Unit]
# Made by firewall.sh (services/relay/deploy/cluster): the local ports of the
# store, the bus and the statistics for their users alone.
Description=veydan: the local lock of the ports of the relay (nftables)
DefaultDependencies=no
After=local-fs.target
Before=network-pre.target docker.service
Wants=network-pre.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/nft -f /etc/veydan/local-lock.nft

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable veydan-local-lock.service
systemctl restart veydan-local-lock.service
nft list table inet veydan_local
