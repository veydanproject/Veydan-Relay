# vrelay: the settings

<!-- Made from crates/vrelay-config/src/table.rs; do not edit. After a change of the table: `VRELAY_CONFIG_BLESS=1 cargo test -p vrelay-config --test docs`. -->

Every setting of `vrelay serve` and `vrelay write` is a variable `VRELAY_<SECTION>_<NAME>`, its unit at the end of the name (`_SECS`, `_MS`, `_DAYS`, `_BYTES`, `_PER_MIN`, `_PER_SEC`). Both modes read the same settings, from (each stronger than the one before):

1. the default of this table;
2. the env file, `VRELAY_ENV_FILE` (by default `/opt/vrelay/etc/vrelay.env`; a missing file is fine): `KEY=value` lines, `#` comment lines, a value may be in quotes; other names than `VRELAY_*` are left alone;
3. the environment. A variable that has the value the file had when the program started counts as the file's (systemd's `EnvironmentFile`, compose's `env_file`), so a reload follows the file.

Every problem is told at once, one line each: an unknown `VRELAY_*` name (with the nearest known one), a value that does not read or is out of range, and the rules between settings. A list is comma separated; an empty value is an empty list, or nothing where the type says "or empty".

A secret `X` is never taken from a variable: `X_FILE` names the file that holds it (trimmed, unless the type says "as written"). It is never printed: the print of the settings in effect (`Config::print`) shows its file, and for every value where it came from.

Reload (SIGHUP) reads the file and the environment again and takes the settings marked **yes**; another that changed is logged as needing a restart and keeps its value. Where a value is fixed per connection, a connection open already keeps what it started with.

## NET

The sockets: the WebSockets of the clients, the HTTP side, and the limits of a connection and of an address. nginx, vguard and strfry held these before.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_NET_LISTEN` | socket address, comma separated | `127.0.0.1:7778` |  | no | Where the WebSockets of the clients are taken. Behind a proxy a loopback address; with TLS of its own (`VRELAY_TLS_MODE=files`) the public one, e.g. `0.0.0.0:443,[::]:443`. Today: vguard listen (nginx in front on 443). |
| `VRELAY_NET_HTTP_LISTEN` | socket address | `127.0.0.1:7779` |  | no | The HTTP side: NIP-11 and the access API of team and channel servers. Today: vguard access.listen_http of the kit. |
| `VRELAY_NET_HANDSHAKE_SECS` | seconds | `10` | 1–300 | yes | The WebSocket handshake of a new connection. Today: vguard limits.handshake_secs. |
| `VRELAY_NET_IDLE_SECS` | seconds | `300` | 1–86400 | yes | No frame either way for this long closes the connection. Today: nginx proxy_read_timeout 300s, vguard limits.idle_secs. |
| `VRELAY_NET_FRAME_SECS` | seconds | `60` | 1–86400 | yes | A frame (or a message in fragments) begun is whole within this, or the connection is closed `1008 too slow`: every byte keeps a connection from being idle, so a frame sent a byte at a time would hold its buffer for ever. Its buffer grows with what came, never at once to the length its head announces. New: a frame sent a byte at a time holds no connection for long; a frame of 256 KiB at 4.4 KB/s, a slow 2G link. |
| `VRELAY_NET_DRAIN_PER_MIB_SECS` | seconds | `300` | 1–86400 | yes | Frames queued for a client and not written are given this long for each MiB written meanwhile, and this long to begin with: a client that reads slower is closed `1008 too slow`. A byte read now and then keeps no connection, as any progress did against `NET_IDLE_SECS`. The same least rate marks a connection that does not read when the room of the answers is full (`SUBS_ANSWER_STUCK_MS`). New: 3.5 KB/s, below a phone on EDGE (about 5 KB/s) doing its first sync; 120 (8.7 KB/s) closed it; a client that reads 1 byte a second held its answers for ever. |
| `VRELAY_NET_PING_SECS` | seconds | `55` | 1–86400 | yes | A ping goes to a quiet client this often; below the idle time, so a live client is never closed as idle. Today: strfry autoPingSeconds. |
| `VRELAY_NET_MAX_FRAME_BYTES` | bytes | `262144` | 1024–16777216 | yes | The largest frame either way: the event and its wrapping. Today: strfry maxWebsocketPayloadSize, vguard limits.max_frame. |
| `VRELAY_NET_READ_BUFFER_BYTES` | bytes | `4096` | 512–1048576 | yes | What a WebSocket reads at a time; a larger frame still passes, the buffer grows for it. Small, as it is taken for every connection. Today: vguard READ_BUFFER (measured in a load test). |
| `VRELAY_NET_CLIENT_QUEUE_FRAMES` | number | `256` | 1–65536 | yes | Frames waiting to go to one client; a client slower than this is closed rather than the memory of the relay filled. Today: vguard TO_CLIENT_QUEUE. |
| `VRELAY_NET_CLIENT_QUEUE_BYTES` | bytes | `1048576` | 1024–1073741824 | yes | The bytes of the live frames waiting for one client; past them the client is closed as too slow, as past the frames above. One frame larger than this alone still goes. New: four largest frames. |
| `VRELAY_NET_CLIENT_QUEUE_ANSWER_BYTES` | bytes | `1048576` | 1024–1073741824 | yes | The bytes of the answers waiting for one client (stored events, `EOSE`, `OK`): past them the next answer waits for room, and with it the reading of that client, as past the frames above; the connection is not closed. One answer larger than this alone still goes. A client that does not read holds no more than this. New: four largest frames; the frames alone let 256 answers of 256 KiB, 64 MiB, wait for one client. |
| `VRELAY_NET_MAX_HEAD_BYTES` | bytes | `32768` | 1024–1048576 | yes | The longest head of an HTTP request (the handshake of a WebSocket, a request of the access API with its Authorization). Today: nginx large_client_header_buffers 4 8k. |
| `VRELAY_NET_MAX_CONNECTIONS` | number | `20000` | 1–10000000 | yes | Connections at once; more are closed at once. Today: vguard limits.max_connections. |
| `VRELAY_NET_IP_MAX_CONNECTIONS` | number | `20` | 1–1000000 | yes | Connections at once from one address. Today: nginx limit_conn veydan_conn 20. |
| `VRELAY_NET_IP_CONNECTS_PER_SEC` | number per second | `10` | 1–1000000 | yes | New connections a second from one address. Today: nginx limit_req zone=veydan_relay rate=10r/s. |
| `VRELAY_NET_IP_CONNECT_BURST` | number | `20` | 0–1000000 | yes | New connections from one address taken at once above the rate. Today: nginx limit_req burst=20 nodelay. |
| `VRELAY_NET_IP_LIMITS_PEERS` | true or false | `true` |  | yes | Whether the limits of an address apply to peers (connections with the peer key) too. Today: nginx, whose limits of location / apply to every connection. |
| `VRELAY_NET_IP6_PREFIX_BITS` | number | `64` | 1–128 | yes | The bits of an IPv6 address that make one address for every limit of an address (connections, their rate, the turns of new WebSockets, the access API): one host holds a /64 and as many addresses in it as it likes. 128: each address on its own. IPv4 is counted by the whole address. New: a /64 is what a provider gives one host or one line (RFC 6177); nginx counted each address. |
| `VRELAY_NET_IP6_NET_MAX_CONNECTIONS` | number | `2000` | 1–10000000 | yes | Connections at once from one IPv6 net (a prefix of `SUBS_NET_PREFIX_BITS`, a /48), every address in it together; more are refused as past `NET_IP_MAX_CONNECTIONS` (503). Not lower: a mobile operator may give /64s to many devices out of one /48. IPv4 has no such tier: the address is its own net. New: a tenth of NET_MAX_CONNECTIONS, so ten such prefixes are needed to fill the relay, each visible; 1 000 /64s of one /48 × 20 took every connection before. |
| `VRELAY_NET_TCP_KEEPALIVE` | true or false | `false` |  | no | TCP keepalive on the client sockets. Today: strfry enableTcpKeepalive. |
| `VRELAY_NET_SEND_BUFFER_BYTES` | bytes | `0` | 0–1073741824 | yes | The send buffer of a client socket (`SO_SNDBUF`, the kernel doubles it); 0: the system's, which grows up to `net.ipv4.tcp_wmem` (4 MiB a socket). What the kernel holds is out of the relay's sight: a smaller buffer keeps what waits for a client in its queue, where the drain and the room of the answers judge it, and bounds the kernel's memory. New: the system's; the kernel shrinks every buffer to its least under the pressure of tcp_mem, as in a load test of 4 700 connections. |
| `VRELAY_NET_ACCEPT_RETRY_MS` | milliseconds | `50` | 1–10000 | yes | A failed accept (no file descriptors left) waits this long before the next. Today: vguard, the pause after a failed accept. |
| `VRELAY_NET_CLOSE_WAIT_MS` | milliseconds | `2000` | 0–60000 | yes | How long the close of a connection waits for the other side. Today: vguard, 2 s for the close of either side. |
| `VRELAY_NET_SHUTDOWN_SECS` | seconds | `8` | 0–600 | yes | How long a stop waits, all of it together: for the events the queue took to have their OKs (no new one is taken meanwhile), then for the connections to end after what was queued for them. With `STATS_STOP_MS` below TimeoutStopSec (10 s) of vrelay.service. New, to be measured. |
| `VRELAY_NET_UPGRADES_PER_SEC` | number per second | `500` | 1–10000000 | yes | New WebSockets of clients a second, over all addresses: past the burst a new one waits for its turn within the handshake time, then is refused 503 (the app tries again). Spreads a storm of reconnects (a restart) at the pace the store can answer their questions. Peers are not counted. New: measured in a load test, 1 500 clients back in 5 s overran the store; 20 000 clients come back in 40 s. |
| `VRELAY_NET_UPGRADE_BURST` | number | `500` | 0–10000000 | yes | New WebSockets taken at once above that rate. New. |
| `VRELAY_NET_IP_UPGRADES_WAITING` | number | `20` | 1–1000000 | yes | The new WebSockets of one address (one prefix of IPv6) waiting for their turn at once; one more that would wait is refused 503, so a few addresses at their own rate cannot take every turn of the relay and leave the reconnects of the others past the handshake time. New: a few addresses cannot take all the turns; the connections an address may hold at once. |
| `VRELAY_NET_IP6_NET_UPGRADES_WAITING` | number | `200` | 1–1000000 | yes | The same for one IPv6 net (a prefix of `SUBS_NET_PREFIX_BITS`), every address in it together. IPv4 has no such tier. New: ten times NET_IP_UPGRADES_WAITING; the /64s of one /48 cannot take every turn. |

## TLS

TLS of the client sockets. Off by default: a proxy in front does it, as nginx today. On a CPU without AES (no AES-NI) the server puts ChaCha20-Poly1305 first and picks by its own order; with AES, by the client's. The log of the start says which.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_TLS_MODE` | one of off, files | `off` |  | no | `off`: plain sockets behind a proxy; `files`: vrelay does TLS with the two files below. Today: nginx does TLS. |
| `VRELAY_TLS_CERT_FILE` | absolute path, or empty |  |  | yes | The certificate chain, PEM; read again on reload (a renewed certificate). Today: nginx ssl_certificate. |
| `VRELAY_TLS_KEY_FILE` | absolute path, or empty |  |  | yes | The private key, PEM; read again on reload. Today: nginx ssl_certificate_key. |
| `VRELAY_TLS_REREAD_SECS` | seconds | `60` | 1–86400 | yes | How often the two files are looked at for a change (a renewed certificate is taken without a reload). New (certbot renews the files in place). |

## GATE

The gate: the keys a connection carries, and where the real address of a client comes from.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_GATE_APP_KEY_FILE` | file of a secret (trimmed) |  |  | yes | The app key: what the app sends as `?key=` or the header. Today: MESH_APP_KEY of the kit (nginx 10-keys.conf). |
| `VRELAY_GATE_PEER_KEY_FILE` | file of a secret (trimmed) |  |  | yes | The key of the peers: the other relays of the mesh and VPush; a peer reads everything. Today: MESH_PEER_KEY of the kit (nginx 10-keys.conf). |
| `VRELAY_GATE_REQUIRE_KEY` | one of auto, yes, no | `auto` |  | yes | Whether a connection needs one of the keys: `auto` is yes, but no on a channel server (`VRELAY_ACCESS_MODE=channel`), where the access rules decide who writes. Today: nginx $veydan_relay_gate. |
| `VRELAY_GATE_KEY_PARAM` | text | `key` |  | yes | The query parameter of the key. Today: nginx relay.conf, the app. |
| `VRELAY_GATE_KEY_HEADER` | text | `x-api-key` |  | yes | The header of the key (any case). Today: nginx relay.conf. |
| `VRELAY_GATE_TRUSTED_PROXIES` | network (CIDR), comma separated | `127.0.0.1/32,::1/128` |  | yes | Proxies whose header of the real address (and PROXY protocol) is believed. Today: vguard, which believes the headers from the same host only. |
| `VRELAY_GATE_PROXY_PROTOCOL` | true or false | `false` |  | no | A PROXY protocol header (v1 or v2) before every connection, from a trusted proxy. New. |
| `VRELAY_GATE_REAL_IP_HEADER` | text | `x-real-ip` |  | yes | The header a trusted proxy names the client's address in; empty: the address of the socket. Today: strfry realIpHeader, vguard REAL_IP_HEADER. |

## LIMITS

What one event, one subscription and one connection may be.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_LIMITS_MAX_EVENT_BYTES` | bytes | `131072` | 256–16777216 | no | The largest event: a chat message with a media descriptor. Today: strfry events.maxEventSize. |
| `VRELAY_LIMITS_FRAME_OVERHEAD_BYTES` | bytes | `1024` | 0–1048576 | no | Room for the wrapping of an event in a frame (`["EVENT", <id>, …]`): a frame must hold the largest event and this. New. |
| `VRELAY_LIMITS_MAX_TAGS` | number | `2000` | 1–1000000 | yes | Tags of one event. Today: strfry events.maxNumTags. |
| `VRELAY_LIMITS_MAX_TAG_VALUE_BYTES` | bytes | `1024` | 1–1048576 | yes | The longest value of a tag. Today: strfry events.maxTagValSize. |
| `VRELAY_LIMITS_MAX_SUBS` | number | `200` | 1–100000 | yes | Open subscriptions (REQ, and apart NEG-OPEN) of one connection. Today: strfry maxSubsPerConnection, vguard limits.max_subs. |
| `VRELAY_LIMITS_MAX_FILTERS` | number | `200` | 1–100000 | yes | Filters in one REQ or COUNT. Today: strfry maxReqFilterSize, vguard limits.max_filters. |
| `VRELAY_LIMITS_MAX_FILTER_LIMIT` | number | `500` | 1–1000000 | no | The largest `limit` of a filter; a larger one is cut to it. Today: strfry maxFilterLimit. |
| `VRELAY_LIMITS_MAX_FILTER_TAGS` | number | `3` | 1–52 | yes | Tag names in one filter (`#p`, `#h`, …); more: `invalid: too many tags in filter`. Today: strfry, its filter of at most 3 tags. |
| `VRELAY_LIMITS_MAX_FILTER_IDS` | number | `1000` | 1–1000000 | yes | The longest `ids` of one filter; a longer one is refused whole, `invalid: at most … values of ids in one filter`, never cut (a cut filter answers another question). So are the lists below. New (strfry and vguard had none, the frame bounded a list): the app asks the welcomes of its groups by ids, at most 200 (Veydan-Space: GROUPS_MAX of the messenger), the communities at most 256 heads (MAX_HEADS of the communities). |
| `VRELAY_LIMITS_MAX_FILTER_AUTHORS` | number | `4000` | 1–1000000 | yes | The longest `authors` of one filter. New: the app asks the profiles and the presence of all its contacts in one filter, not cut, the differential run against the old stack 1 000; a frame of 256 KiB holds 3 900 keys at most, so the frame is the bound. |
| `VRELAY_LIMITS_MAX_FILTER_KINDS` | number | `64` | 1–65536 | yes | The longest `kinds` of one filter. New: the app asks 2 kinds at most, the differential run against the old stack 3. |
| `VRELAY_LIMITS_MAX_FILTER_TAG_VALUES` | number | `4000` | 1–1000000 | yes | The most values of one tag (`#p`, `#h`, `#d`, …) of one filter. New: VPush asks 500 a chunk, the app every group of a server in one `#h`, not cut, 16 `#d` of its relations; 3 900 group ids of 64 hex fill a frame. |
| `VRELAY_LIMITS_MAX_FILTER_PRODUCT` | number | `10000` | 1–1000000000 | yes | The lengths of all the lists of one filter multiplied (ids, authors, kinds and the values of each tag): what a filter can expand to where its lists are crossed (the presence of the network is looked up by author × kind × `d`); more: `invalid: at most … combinations …`. New: the lists of one filter multiply; the app's largest is every group of a server × 2 kinds (#h with 9 and 20009). |
| `VRELAY_LIMITS_MAX_COUNT_LIMIT` | number | `1000000` | 1–1000000000 | yes | The most events a COUNT counts. Today: strfry maxFilterLimitCount. |
| `VRELAY_LIMITS_MAX_SUB_ID_BYTES` | bytes | `64` | 1–1024 | yes | The longest subscription id (NIP-01: 64). Today: NIP-01; vguard took 256. |
| `VRELAY_LIMITS_MAX_SYNC_EVENTS` | number | `1000000` | 1–1000000000 | yes | The most events of one negentropy sync (NIP-77). Today: strfry negentropy.maxSyncEvents. |
| `VRELAY_LIMITS_MAX_SYNCS` | number | `16` | 1–100000 | yes | Open syncs (NEG-OPEN) of one connection of a client; one more is `NEG-ERR "error: too many syncs on this connection"`. A peer's are bounded by `LIMITS_MAX_SUBS`. New: the app runs its syncs one after another, its outbox 8 at once. |
| `VRELAY_LIMITS_MAX_SYNC_ITEMS_PER_CONN` | number | `2000000` | 1–1000000000 | yes | The items (an id and a time each, 40 bytes) the open syncs of one connection hold together; a sync that would pass it is answered `NEG-ERR "blocked: too many query results"`, and the app asks by a REQ instead. New: two syncs of LIMITS_MAX_SYNC_EVENTS; the app's largest is a whole mailbox or every group, no cap of its own. |
| `VRELAY_LIMITS_MAX_SYNC_ITEMS` | number | `20000000` | 1–1000000000 | yes | The items the open syncs of every connection of this process hold together (about 40 bytes each); past it a new sync is answered so. New: about 800 MB. |
| `VRELAY_LIMITS_MAX_INDEXED_TAGS` | number | `64` | 1–100000 | no | Of one event, the distinct values of the tags the contract asks by (`#p`, `#h`, `#d`, `#e`, `#c`, `#s`; spec/compat.md 5) that are indexed and published live, the first in its order. The event is stored whole all the same and found by its id and its author; the tags of other names are never indexed. New: each indexed value of an event is a publish and an index row; the app's events carry at most 6 such values, an operation of a group an `e` a parent. |
| `VRELAY_LIMITS_EVENTS_PER_MIN` | number per minute | `600` | 1–10000000 | yes | Events a minute one connection of a client signed in may write (open mode; a peer has no limit): refilled evenly, up to `LIMITS_EVENTS_BURST` at once; one over is `OK false "rate-limited: slow down"`, which the app sends again after 5, 15, 30 … seconds. New: the app's outbox sends up to 100 due events a pass, 8 at once, an active user 30 to 50 a minute. |
| `VRELAY_LIMITS_EVENTS_BURST` | number | `600` | 1–10000000 | yes | Events one such connection may write at once. New: the announcement of a presence key is one wrap a contact at once. |
| `VRELAY_LIMITS_ANON_EVENTS_PER_MIN` | number per minute | `20` | 1–10000000 | yes | The same for a connection not signed in (open mode). New: those that write unsigned are the checks of the control centre, one event a connection. |
| `VRELAY_LIMITS_ANON_EVENTS_BURST` | number | `20` | 1–10000000 | yes | Events such a connection may write at once. New: a connection not signed in is a cheap one; 60 at once from every new connection of an address was 600 a second. |
| `VRELAY_LIMITS_KEY_EVENTS_PER_MIN` | number per minute | `1200` | 1–10000000 | yes | Events a minute of one signed-in key, every connection of it to this process together (the devices of one user), up to `LIMITS_KEY_EVENTS_BURST` at once. New: twice a connection's. |
| `VRELAY_LIMITS_KEY_EVENTS_BURST` | number | `1200` | 1–10000000 | yes | Events one key may write at once. New. |
| `VRELAY_LIMITS_ADDR_EVENTS_PER_MIN` | number per minute | `2400` | 1–10000000 | yes | Events a minute of every connection of a client from one address (an IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`), signed in or not, up to `LIMITS_ADDR_EVENTS_BURST` at once: what a new connection or a throwaway key adds is taken from it, so connecting again starts from what the address has left. New: twenty users behind one address (NET_IP_MAX_CONNECTIONS), each 30 to 50 a minute, and one announcement of a presence key at once. |
| `VRELAY_LIMITS_ADDR_EVENTS_BURST` | number | `4000` | 1–10000000 | yes | Events one address may write at once. New: the announcement of a presence key to 3 900 contacts passes at once. |
| `VRELAY_LIMITS_ADDR_EVENT_RATE_BYTES` | bytes | `33554432` | 1024–17179869184 | yes | The bytes of events of one address a minute, refilled evenly, up to `LIMITS_ADDR_EVENT_BURST_BYTES` at once. New: eight connections at LIMITS_EVENT_RATE_BYTES. |
| `VRELAY_LIMITS_ADDR_EVENT_BURST_BYTES` | bytes | `33554432` | 1024–17179869184 | yes | The bytes one address may write at once. New. |
| `VRELAY_LIMITS_EVENT_RATE_BYTES` | bytes | `4194304` | 1024–17179869184 | yes | The bytes of events one connection of a client may write a minute, refilled evenly, up to `LIMITS_EVENT_BURST_BYTES` at once. New: twenty photos (two wraps of 40 KB each) and the 16 pages of the relations (1.4 MB) a minute. |
| `VRELAY_LIMITS_EVENT_BURST_BYTES` | bytes | `8388608` | 1024–17179869184 | yes | The bytes one connection may write at once. New. |
| `VRELAY_LIMITS_REJECT_NEWER_SECS` | seconds | `900` | 0–31536000 | yes | An event dated further ahead than this is refused. Today: strfry rejectEventsNewerThanSeconds. |
| `VRELAY_LIMITS_REJECT_OLDER_SECS` | seconds | `94608000` | 0–3153600000 | yes | An event dated further back than this is refused (3 years: gift wraps are dated up to two days back). Today: strfry rejectEventsOlderThanSeconds. |
| `VRELAY_LIMITS_EPHEMERAL_MAX_AGE_SECS` | seconds | `60` | 0–86400 | yes | An ephemeral event (kinds 20000–29999) older than this is refused. Today: strfry rejectEphemeralEventsOlderThanSeconds. |

## AUTH

Signing in (NIP-42), and the questions that wait for it.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_AUTH_RELAY_HOSTS` | host name, comma separated |  |  | yes | The names the relay answers under: the `relay` tag of an AUTH must name one, or a relay elsewhere could pass on our challenge. Needed. Today: vguard relay_hosts (strfry serviceUrl and the aliases). |
| `VRELAY_AUTH_CHALLENGE_AT_OPEN` | true or false | `true` |  | yes | A client gets its challenge as the connection opens (`true`), or, as the old stack did, only with its first question that needs the sign-in, after `VRELAY_AUTH_CHALLENGE_WAIT_MS` (`false`). New (spec/compat.md 3); false is vguard's way. |
| `VRELAY_AUTH_CLOCK_SKEW_SECS` | seconds | `259200` | 1–31536000 | yes | How far the `created_at` of an AUTH may be from now (3 days: the clock of many a phone is off by hours). Today: vguard limits.auth_skew_secs. |
| `VRELAY_AUTH_CHALLENGE_WAIT_MS` | milliseconds | `2000` | 0–60000 | yes | How long a question that needs a signed-in key waits before the relay sends a challenge. Today: vguard limits.challenge_wait_ms. |
| `VRELAY_AUTH_WAIT_MS` | milliseconds | `5000` | 0–60000 | yes | How long such a question waits for the AUTH once a challenge is out; 0: it is refused at once. Today: vguard limits.auth_wait_ms. |
| `VRELAY_AUTH_MAX_HELD_FRAMES` | number | `32` | 1–4096 | yes | Frames of a client held while a question waits for its AUTH. Today: vguard MAX_HELD. |
| `VRELAY_AUTH_MAX_HELD_BYTES` | bytes | `1048576` | 1024–67108864 | yes | The bytes of those frames; at least one largest frame. Today: vguard MAX_HELD_BYTES. |
| `VRELAY_AUTH_MAX_CHALLENGES` | number | `4` | 1–64 | yes | Challenges kept per connection. Today: vguard MAX_CHALLENGES. |

## POLICY

The lists laid by the agent of the server: keys denied on every server of the network, groups closed on our relays.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_POLICY_DENIED_KEYS_FILE` | absolute path, or empty |  |  | no | The denied keys, one a line. Empty, or no file: nobody is denied. Today: vguard denied_keys_file. |
| `VRELAY_POLICY_DENIED_GROUPS_FILE` | absolute path, or empty |  |  | no | The closed groups, one id a line. Empty, or no file: none is closed. Today: vguard denied_groups_file. |
| `VRELAY_POLICY_REREAD_SECS` | seconds | `60` | 1–86400 | yes | How often the files (and the members of `ACCESS`) are looked at for a change of their mtime. Today: veydan-denied RELOAD_EVERY. |

## ACCESS

Who may use the relay: the access modes of vguard (open, team, channel), its members, admins and invites.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_ACCESS_MODE` | one of open, team, channel | `open` |  | no | `open`: anybody with the app key; `team`: the members only; `channel`: members write, guests read and write a few kinds. Today: vguard access.mode (ACCESS_MODE of the kit). |
| `VRELAY_ACCESS_MEMBERS_FILE` | absolute path, or empty |  |  | no | The members, one key a line (64 hex, `#` comments). Needed unless open. Today: vguard access.members_file. |
| `VRELAY_ACCESS_ADMINS` | npub or 64 hex, comma separated |  |  | yes | Always admitted; may call the admin endpoints. Today: vguard access.admins. |
| `VRELAY_ACCESS_INVITES_FILE` | absolute path, or empty |  |  | no | The invites, JSON. Needed unless open. Today: vguard access.invites_file. |
| `VRELAY_ACCESS_SECRET_FILE` | file of a secret (as written) |  |  | no | At least 32 bytes of random: the HMAC key of the invite codes, its bytes as written so that codes made by vguard stay good. Needed unless open. Today: vguard access.secret_file (the kit's etc/access.key). |
| `VRELAY_ACCESS_PUBLIC_URL` | https URL, or empty |  |  | no | The address NIP-98 requests are signed for, without a trailing slash: `https://relay.example.org`. Needed unless open. Today: vguard access.public_url. |
| `VRELAY_ACCESS_GUEST_KINDS` | event kind, comma separated | `0,10002,10050,1059,1390,21390` |  | yes | What a guest of a channel may write; empty: nothing (a read-only server). Today: vguard DEFAULT_GUEST_KINDS. |
| `VRELAY_ACCESS_GUEST_EVENTS_PER_MIN` | number per minute | `30` | 1–1000000 | yes | The events a guest of a channel may write a minute, per connection. Today: vguard access.guest_events_per_minute. |
| `VRELAY_ACCESS_JOINS_PER_MIN` | number per minute | `10` | 1–1000000 | no | Joins by invite a minute from one address. Today: vguard JOINS_PER_MINUTE. |
| `VRELAY_ACCESS_API_AUTH_PER_MIN` | number per minute | `60` | 1–1000000 | no | Signed requests of the access API a minute, per address and per key. Today: vguard AUTH_PER_MINUTE. |
| `VRELAY_ACCESS_API_BODY_BYTES` | bytes | `16384` | 256–1048576 | no | The largest body of a request of the access API. Today: vguard MAX_BODY. |
| `VRELAY_ACCESS_API_MAX_ADDRESSES` | number | `100000` | 1–100000000 | no | Addresses and keys counted at once by those rates; past this many a request waits for room. Today: vguard MAX_ADDRESSES. |
| `VRELAY_ACCESS_API_CLOCK_SKEW_SECS` | seconds | `60` | 1–3600 | no | How far the clock of a NIP-98 request may be off, either way. Today: vguard nip98 WINDOW_SECS. |
| `VRELAY_ACCESS_API_MAX_REMEMBERED` | number | `100000` | 1–100000000 | no | Used NIP-98 events remembered at once (no replay); past this many a request is refused. Today: vguard nip98 MAX_REMEMBERED. |
| `VRELAY_ACCESS_API_MAX_HEADER_BYTES` | bytes | `16384` | 256–1048576 | no | The longest Authorization header of the access API. Today: vguard nip98 MAX_HEADER. |
| `VRELAY_ACCESS_INVITE_KEEP_DAYS` | days | `30` | 0–3650 | no | An expired invite stays listed this long. Today: vguard KEEP_EXPIRED_SECS. |
| `VRELAY_ACCESS_INVITE_MAX_USES` | number | `10000` | 1–100000000 | no | The most uses an admin may give one invite. Today: vguard invites MAX_USES. |
| `VRELAY_ACCESS_INVITE_MAX_DAYS` | days | `365` | 1–36500 | no | The longest life an admin may give one invite. Today: vguard invites MAX_DAYS. |
| `VRELAY_ACCESS_INVITE_MAX_LABEL_CHARS` | number | `100` | 1–10000 | no | The longest label of an invite, in characters. Today: vguard invites MAX_LABEL. |

## STORE

Apache Cassandra: where the events are kept. The defaults are for one node on the same host.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_STORE_NODES` | host:port, comma separated | `127.0.0.1:9042` |  | no | The nodes first contacted; the driver finds the others. New. |
| `VRELAY_STORE_KEYSPACE` | identifier | `vrelay` |  | no | The keyspace of vrelay. New. |
| `VRELAY_STORE_REPLICATION_FACTOR` | number | `1` | 1–15 | no | Copies of each row in this datacenter (`VRELAY_STORE_LOCAL_DC`) when the keyspace is made (3 on a cluster of three), while `VRELAY_STORE_REPLICATION` is empty; given with it, the two must agree. New. |
| `VRELAY_STORE_REPLICATION` | datacenter:copies, comma separated |  |  | no | Copies of each row a datacenter, every datacenter of the cluster: `eu:1,us:1` (spec/cluster.md 1.1). Empty: this datacenter alone, `VRELAY_STORE_REPLICATION_FACTOR` copies. `migrate` makes the keyspace so and, when it is there, compares it and prints the `ALTER KEYSPACE` a difference needs; it never alters it. New: spec/cluster.md 1.1, one datacenter a region. |
| `VRELAY_STORE_WRITE_CONSISTENCY` | one of any, one, two, three, quorum, all, local_quorum, each_quorum, local_one | `local_quorum` |  | no | The consistency of writes: the OK of an event waits for it. New, to be measured. |
| `VRELAY_STORE_READ_CONSISTENCY` | one of any, one, two, three, quorum, all, local_quorum, each_quorum, local_one | `local_quorum` |  | no | The consistency of reads; with writes at local_quorum, a read sees what was confirmed. New, to be measured. |
| `VRELAY_STORE_LOCAL_DC` | text | `dc1` |  | no | The name of this datacenter, as the nodes report it; a name no node reports stops the start, with the names they do. Today: the compose stack and the load tests (CASSANDRA_DC=dc1); Cassandra's own default is datacenter1. |
| `VRELAY_STORE_USERNAME` | text |  |  | no | The user; empty: no password authentication. New. |
| `VRELAY_STORE_PASSWORD_FILE` | file of a secret (trimmed) |  |  | no | The password of the user. New. |
| `VRELAY_STORE_REQUEST_TIMEOUT_MS` | milliseconds | `2000` | 1–600000 | no | One request to Cassandra. New, to be measured. |
| `VRELAY_STORE_CONNECT_TIMEOUT_MS` | milliseconds | `5000` | 1–600000 | no | The connection to a node. New, to be measured. |
| `VRELAY_STORE_POOL_PER_NODE` | number | `2` | 1–64 | no | Connections to each node. New, to be measured. |
| `VRELAY_STORE_SPECULATIVE_MS` | milliseconds | `200` | 0–600000 | no | A request not answered in this is sent to the next node of its plan as well, and the first answer is taken (every statement of vrelay is idempotent); 0: never. Below the stalls of one slow node (a pause of its collector), above the usual answer at three copies. New: a load test at RF 3 had p95 stalls of 1-2 s with no error. |
| `VRELAY_STORE_SPECULATIVE_MAX` | number | `1` | 1–8 | no | How many more nodes a request may be sent to that way. New. |
| `VRELAY_STORE_MAILBOX_BUCKET_DAYS` | days | `1` | 1–30 | no | The span of time one partition of a mailbox holds. Fixed once events are written: a change does not find the old partitions. New, to be measured. |
| `VRELAY_STORE_PAGE_SIZE` | number | `500` | 1–100000 | no | Rows a page of a read brings. New, to be measured (strfry maxFilterLimit). |
| `VRELAY_STORE_SHARD_ROWS` | number | `0` | 0–1000000000 | no | Rows of one key in one bucket before a writer spreads the key over twice as many partitions (a hot mailbox or channel); 0: never. New, off until measured. |
| `VRELAY_STORE_MAX_SHARDS` | number | `16` | 1–1024 | no | The most partitions one key and bucket is spread over. New, to be measured. |
| `VRELAY_STORE_COUNTED_KEYS` | number | `100000` | 1–100000000 | no | Keys a writer counts the rows of at once; past it the counts start again (a hot key is soon counted up again). New, to be measured. |
| `VRELAY_STORE_MARKS_REMEMBERED` | number | `200000` | 1–100000000 | no | Marks of the buckets of a key a writer remembers having written, so that it writes each once and not with every event; past it the older half is forgotten (and written again when it comes back). New; vrelay-store tests/bench.rs: one statement a put less. |
| `VRELAY_STORE_DELETE_MARGIN_MS` | milliseconds | `60000` | 1–86400000 | no | How far after the clock of the writer a deletion (NIP-09) is written, so that a copy of the deleted event that the queue took before it (by the clock of NATS) stays deleted when it is written after it: above the skew of the clocks of the servers. New. |
| `VRELAY_STORE_LIMIT_LATENCY_MS` | milliseconds | `500` | 1–600000 | no | The writer's puts and the relay's stored reads in flight at once follow the store (vrelay-store `limit.rs`): a call slower than this cuts their limit as a call the store did not answer does. Far above a healthy answer (milliseconds), below the request timeout. New: in a load test a stalled node was hammered at the full concurrency until every request passed 2 s. |
| `VRELAY_STORE_LIMIT_STEP` | number | `1` | 1–65536 | no | What that limit grows by in a round of calls answered in time (a round: as many calls as the limit), back up to the concurrency. New: additive increase, as TCP's. |
| `VRELAY_STORE_LIMIT_KEEP_PERCENT` | number | `50` | 1–99 | no | The share of the limit kept at a cut, once a round: the store did not answer a call, or answered later than the latency above. New: multiplicative decrease, as TCP's. |
| `VRELAY_STORE_LIMIT_LATE_CALLERS` | number | `4` | 1–65536 | no | A cut of that limit needs this many late or unanswered calls in one round from different callers (the connections of the stored answers; every call of the writer is one of its own): one client's slow question does not cut the turns of everybody. New: one slow caller does not cut the limit of all. |
| `VRELAY_STORE_INDEX_BODY_BYTES` | bytes | `1048576` | 0–1073741824 | no | Of the index rows of one event, those past this many bytes of its text written into them carry no text, and a read finds it by the id (`event`). The rows of the app's events all carry it: a wrap has one row, a post of a channel seven. New: seven rows of the largest event (128 KB) fit. |
| `VRELAY_STORE_MAX_ROWS_SCANNED` | number | `50000` | 1–1000000000 | no | Rows the walks of one question read, every filter, page and try together, before it stops with what it found (a filter whose other conditions few rows meet). New: a hundred times the largest answer. |
| `VRELAY_STORE_MAX_STATEMENTS` | number | `30000` | 100–100000000 | no | Statements one question (a REQ, a COUNT, a catch-up, the items of a sync) sends, every filter, page and try together; past it the question is refused `unsupported: …` (the walks of many keys over many empty days cost a statement each). New: the app's largest, every group of a server (3 900 #h) over two kinds and the buckets of a month, is about 12 000. |
| `VRELAY_STORE_MAX_READ_BYTES` | bytes | `134217728` | 1048576–1099511627776 | no | The bytes of text the walks of one question read, as above. New: twice the largest answer of one filter (500 events of 128 KB). |
| `VRELAY_STORE_MAX_SYNC_ROWS_SCANNED` | number | `2000000` | 1–1000000000 | no | Rows the walk of the items of one sync (NEG-OPEN) reads; past it the sync is refused `NEG-ERR`, never answered with a part of its items (the app asks by a REQ then). New: twice LIMITS_MAX_SYNC_EVENTS. |
| `VRELAY_STORE_POINT_READS` | number | `64` | 1–65536 | no | Point reads (ids, the replaceable events of authors) of one question in flight at once. New: the point reads of one REQ are bounded. |

## BUS

NATS JetStream: the write queue from `serve` to `write`, and the live bus of new events.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_BUS_SERVERS` | URL, comma separated | `nats://127.0.0.1:4222` |  | no | The servers first contacted. New. |
| `VRELAY_BUS_CREDENTIALS_FILE` | file of a secret (trimmed) |  |  | no | The credentials (a .creds file of NATS); empty: none. New. |
| `VRELAY_BUS_USERNAME` | text |  |  | no | The user of NATS when it asks a name and a password; empty: none. New. |
| `VRELAY_BUS_PASSWORD_FILE` | file of a secret (trimmed) |  |  | no | The password of that user. New. |
| `VRELAY_BUS_CONNECT_TIMEOUT_MS` | milliseconds | `5000` | 1–600000 | no | The connection to a server. New, to be measured. |
| `VRELAY_BUS_RECONNECT_FIRST_MS` | milliseconds | `100` | 1–600000 | no | The live connection of `serve` lost: the first wait before it is made again (at once the first time), doubled up to the connect timeout. New: a NATS restarted is back in a second; the live side waited 5 s. |
| `VRELAY_BUS_PARTITIONS` | number | `4` | 1–4096 | no | The partitions of the write queue: events of one key go to one. They spread the queue over the streams and the writers; they keep no order. `migrate` refuses a change that would strand the jobs queued in a part. Today: measured (vrelay-writer tests/bench.rs, submit_then_drain, spec/design.md 3): into one Cassandra 4 parts drained 30 000 events a second where 64 drained 18 000, at less than half the CPU of NATS. |
| `VRELAY_BUS_WINDOW` | number | `128` | 1–65536 | no | Jobs of one part handed out at once, to every writer together; each is acknowledged on its own. Today: measured (spec/design.md 3): 1 was the wall of a load test, 64 to 256 drain alike with Cassandra. |
| `VRELAY_BUS_STREAMS` | number | `1` | 1–64 | no | The streams the parts are split over (part `n` in stream `n mod streams`), each with its own leader; 1: one stream named as below, more: `<stream>_<n>`. `migrate` refuses a change while jobs are queued. New; 2 or 4 cost NATS less even on one server (spec/design.md 3). |
| `VRELAY_BUS_STREAM` | identifier | `VRELAY_WRITE` |  | no | The stream of the write queue. New. |
| `VRELAY_BUS_QUEUE_PREFIX` | NATS subject | `vrelay.write` |  | no | The subjects of the write queue: `<prefix>.<partition>`. New. |
| `VRELAY_BUS_CONSUMER` | identifier | `vrelay_write` |  | no | The durable consumer of `write`. New. |
| `VRELAY_BUS_LIVE_PREFIX` | NATS subject | `vrelay.live` |  | no | The subjects of the live bus. New. |
| `VRELAY_BUS_ACK_PREFIX` | NATS subject | `vrelay.ack` |  | no | The subjects of the writers' answers to a relay: `<prefix>.<relay>`. New. |
| `VRELAY_BUS_INBOX_PREFIX` | NATS subject | `_INBOX.vrelay` |  | no | The replies of NATS to a program (JetStream's words, the jobs pulled, a lookup of presence) come to `<prefix>.<mode>.…` (`serve`, `write`, `migrate`, `import`), so a user of NATS may be let read the replies of its own mode only (spec/security.md 4.2). New: spec/cluster.md 3, change 8; the client's own was _INBOX. |
| `VRELAY_BUS_LIVE_QUEUE_EVENTS` | number | `65536` | 1–10000000 | no | Live events and answers waiting for a relay slower than the bus; past them a live event is lost, counted, and the open subscriptions are asked of the store again. New, to be measured. |
| `VRELAY_BUS_LIVE_DEDUP_MS` | milliseconds | `5000` | 1–600000 | no | How long the id of a live event is remembered, so that its copies under its other keys are dropped (they come back to back). New: the longest an event is in flight (VRELAY_BUS_STORED_TIMEOUT_MS). |
| `VRELAY_BUS_PING_SECS` | seconds | `10` | 1–3600 | no | The connections to NATS send a ping this often; one not answered by the next makes the connection anew (a server gone without a word is found within two of these). Today: the client of NATS pings every 60 s; 10 s, so a dead server costs live delivery seconds, not minutes. |
| `VRELAY_BUS_DEDUP_WINDOW_SECS` | seconds | `120` | 1–86400 | no | The same event submitted twice within this is one job of the queue. Today: JetStream's default duplicate window. |
| `VRELAY_BUS_GONE_KEEP_DAYS` | days | `400` | 1–36500 | no | The longest a mark of a deleted event lives in the queue (an event kept for ever had one for ever: about 227 bytes each, and a queue full of them refuses every event); past it a copy of the event sent again would be stored again. New: spec/tuning.md (gone marks with Nats-TTL never); the app sends an event again for an hour. |
| `VRELAY_BUS_STREAM_REPLICAS` | number | `1` | 1–5 | no | Copies of the stream (1 to 5; 3 on a cluster of three). New. |
| `VRELAY_BUS_STREAM_MAX_AGE_SECS` | seconds | `86400` | 60–31536000 | no | An event not written by then leaves the queue. New, to be measured. |
| `VRELAY_BUS_STREAM_MAX_BYTES` | bytes | `1073741824` | 1048576–1125899906842624 | no | The most bytes the queue holds, all its streams together (each of the `BUS_STREAMS` holds its share); past it a new event is refused. New, to be measured; the total of all streams (four streams had asked NATS for four times this, and migrate failed with insufficient storage resources). |
| `VRELAY_BUS_ACK_WAIT_MS` | milliseconds | `10000` | 100–3600000 | no | How long `write` has to confirm an event before it is delivered again. Today: a job delivered as the leader of its consumer changed (a NATS of three restarted) came again only after this: ~2 000 events 30 s late (measured). |
| `VRELAY_BUS_MAX_DELIVER` | number | `5` | 1–1000 | no | The most deliveries of one event to `write`. New, to be measured. |
| `VRELAY_BUS_CLOCK_SKEW_MS` | milliseconds | `500` | 0–60000 | no | How far the clocks of the servers of NATS may differ. A deletion whose targets are not all stored waits for the jobs queued before it in every part; of a part in another stream (another leader, another clock) by the time of the queue, up to this after it. New: NTP keeps the servers of a cluster within milliseconds. |
| `VRELAY_BUS_STORED_TIMEOUT_MS` | milliseconds | `8000` | 100–60000 | no | How long `serve` tries to hand an event to the queue (again and again while the queue is not there: a new leader of its stream, a lost connection) before it answers `OK false "error: …"`. An event the queue took is never answered so: it waits for its writer's word. Today: the app waits 10 s for an OK; a new leader of a stream took 10 s in a load test. |
| `VRELAY_BUS_SUBMIT_RETRY_FIRST_MS` | milliseconds | `50` | 1–60000 | yes | The first wait before a submit is tried again; doubled each time up to the one below, within the time above. New: a leader of a stream is elected in seconds (measured: 10 s). |
| `VRELAY_BUS_SUBMIT_RETRY_MAX_MS` | milliseconds | `1000` | 1–60000 | yes | The longest wait between two tries of a submit. New. |
| `VRELAY_BUS_SUBMIT_TRY_MS` | milliseconds | `2000` | 1–60000 | yes | How long one try of a submit waits for the queue's word before the next (the same id: the queue keeps one job). New: on a cluster of three a submit to a killed leader waited out the whole time. |
| `VRELAY_BUS_SUBMIT_WAITING` | number | `20000` | 1–10000000 | yes | Events of one `serve` being handed to the queue at once (tries included); past it a new one is answered `OK false "error: …"` at once, so a queue away for long costs no memory. New: ten seconds of 1 500 clients of a load test. |
| `VRELAY_BUS_QUEUED_WAIT_SECS` | seconds | `120` | 1–86400 | yes | How long an event the queue took waits for its writer's word (a writer behind, or its word lost with a connection): answered when the word comes, however late, and forgotten without an answer after this (a resend is then a new job). New: the window of duplicates (VRELAY_BUS_DEDUP_WINDOW_SECS). |

## PRESENCE

Presence and focus: events kept in memory only, never stored.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_PRESENCE_KINDS` | event kind, comma separated | `30315,21059,20009,21390` |  | no | The kinds kept in memory only. Today: the app's presence and focus (strfry kept the ephemeral ones 300 s). |
| `VRELAY_PRESENCE_LIFETIME_SECS` | seconds | `300` | 1–86400 | no | How long such an event lives. Today: strfry ephemeralEventsLifetimeSeconds. |
| `VRELAY_PRESENCE_MAX_ENTRIES` | number | `1000000` | 1–1000000000 | no | The most of them held at once; the oldest go first. New, to be measured. |
| `VRELAY_PRESENCE_EPHEMERAL_SECS` | seconds | `300` | 0–86400 | no | How long an ephemeral event (kinds 20000–29999) can still be asked for after it came; 0: live only. Today: strfry ephemeralEventsLifetimeSeconds (the old stack kept them queryable). |
| `VRELAY_PRESENCE_SHARDS` | number | `256` | 1–65536 | no | The shards of those memories, each behind a lock of its own. New, to be measured. |
| `VRELAY_PRESENCE_SHARED` | true or false | `true` |  | no | Every relay of the network answers the last presence beat of a key at once, whichever relay took it: each beat taken is also kept in a stream of NATS in memory, the last of each address, and a question of presence by `authors` asks it (one request for all its authors). Off: each relay knows the beats it took. New: the old stack answered from its store; spec/design.md 1, "Presence shared". |
| `VRELAY_PRESENCE_STREAM` | identifier | `VRELAY_PRESENCE` |  | no | The stream of NATS that keeps them (in memory). New. |
| `VRELAY_PRESENCE_SUBJECT_PREFIX` | NATS subject | `vrelay.presence` |  | no | Its subjects: `<prefix>.<pubkey>.<kind>.<d>`. New. |
| `VRELAY_PRESENCE_STREAM_REPLICAS` | number | `1` | 1–5 | no | Its copies (1 to 5): a beat lost with a server comes again in 30 s. New: presence is renewed every 30 s. |
| `VRELAY_PRESENCE_STREAM_MAX_BYTES` | bytes | `134217728` | 1048576–1099511627776 | no | The most bytes it holds; past them the oldest beats go. About 0.8 KB a user online (the beat and NATS's own). New: within the compose's NATS_JS_MAX_MEMORY (256M); 1.2 GB for a million users online. |
| `VRELAY_PRESENCE_LOOKUP_MS` | milliseconds | `200` | 1–60000 | no | How long a question waits for it; past it the relay answers from its own memory. New: a lookup is a millisecond on one server. |
| `VRELAY_PRESENCE_LOOKUP_SUBJECTS` | number | `1024` | 1–1000000 | no | The most subjects one lookup may match, every region's together; a question of more is asked in parts of that many at once. Today: NATS's own bound of a multi_last: 1 100 matched were refused 413 Too Many Results (2.15.3). |
| `VRELAY_PRESENCE_RECALL_MAX_SUBJECTS` | number | `4000` | 1–1000000 | yes | The most addresses (authors × kinds × `d`) one question may look up there; a question of more is answered from this relay's memory alone (`presence_recall_broad`). New: the app asks its contacts (at most LIMITS_MAX_FILTER_AUTHORS) × 1 kind × 1 d. |
| `VRELAY_PRESENCE_RECALL_PARALLEL` | number | `4` | 1–1024 | no | The parts of one such lookup asked at once. New. |
| `VRELAY_PRESENCE_RECALLS` | number | `64` | 1–65536 | no | Lookups of the presence of the network in flight at once, this process; one more waits up to `PRESENCE_LOOKUP_MS`, then the relay answers from its own memory. New: a lookup of 500 contacts is 4 ms of NATS (spec/design.md 1). |

## REGION

The regions of a network of more than one (spec/cluster.md): each its own NATS, a JetStream domain, joined by a leaf link, and its own datacenter of Cassandra. The presence stream of a region sources the others', and the deletions of each reach the others by an outbox. An empty name is one region, as before: nothing of this is made.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_REGION_NAME` | text |  |  | no | The name of this region, lower-case letters and digits, a letter first (`eu`). Then every name of its JetStream holds it, set for this region (spec/cluster.md 2.2): `BUS_QUEUE_PREFIX`, `BUS_ACK_PREFIX`, `PRESENCE_SUBJECT_PREFIX` and `REGION_OUT_PREFIX` as one of their tokens (`vrelay.eu.write`), `BUS_STREAM`, `PRESENCE_STREAM`, `REGION_OUT_STREAM` and `REGION_IN_STREAM` as their last part after `_`, in upper case (`VRELAY_WRITE_EU`); those of another region are the same with its name. Empty: one region. New: spec/cluster.md 0 and 2.2. |
| `VRELAY_REGION_PEERS` | text, comma separated |  |  | no | The other regions, `<name>` or `<name>:<domain>` (the JetStream domain of its NATS; its name when not given): their presence streams and their outboxes are sourced through `$JS.<domain>.API`. New: spec/cluster.md 2.2, changes 5 and 6. |
| `VRELAY_REGION_OUT_STREAM` | identifier | `VRELAY_OUT` |  | no | The outbox of this region's deletions, a stream in file: each kind 5 its writers took, on `<REGION_OUT_PREFIX>.del`, and each id they deleted, on `<REGION_OUT_PREFIX>.gone.<id>` with the rest of its life. Every other region sources it. New: spec/cluster.md 2.2. |
| `VRELAY_REGION_OUT_PREFIX` | NATS subject | `vrelay.out` |  | no | The subjects of that outbox. New: spec/cluster.md 2.2. |
| `VRELAY_REGION_IN_STREAM` | identifier | `VRELAY_IN` |  | no | The inbox of this region: the outboxes of the other regions, sourced; its writers take what comes there. New: spec/cluster.md 2.2. |
| `VRELAY_REGION_IN_CONSUMER` | identifier | `vrelay_in` |  | no | The durable consumer of the inbox, shared by the writers. New. |
| `VRELAY_REGION_MAX_AGE_SECS` | seconds | `1209600` | 86400–31536000 | no | How long the outbox and the inbox keep a deletion: longer than the longest a region may be away and come back with its data. Today: spec/cluster.md 2.2: 14 days, above the 10 days of gc_grace_seconds. |
| `VRELAY_REGION_STREAM_MAX_BYTES` | bytes | `268435456` | 1048576–1125899906842624 | no | The most bytes each of the outbox and the inbox holds. A full outbox refuses (the deletion is tried again); a full inbox drops its oldest. New: a kind 5 is rare, a gone notice is its id. |
| `VRELAY_REGION_BEAT_PREFIX` | NATS subject | `vrelay.region` |  | no | The beat of a region (spec/cluster.md 2.6): every `serve` publishes one on `<prefix>.<REGION_NAME>` and hears those of the peers on its live connection. A region not heard for `REGION_SILENCE_MS` is a gap of that region: its live events do not reach this one. The datacenter of Cassandra of a peer is its name. Today: spec/cluster.md 2.6; the users of deploy/cluster/nats allow it. |
| `VRELAY_REGION_BEAT_MS` | milliseconds | `1000` | 10–60000 | no | How often each `serve` publishes the beat. Today: spec/cluster.md 2.6. |
| `VRELAY_REGION_SILENCE_MS` | milliseconds | `3000` | 20–600000 | no | No beat of a peer for this long opens a gap of that region, begun at the last beat heard; its first beat after closes it, and every open subscription catches up from that region's datacenter. At least twice `REGION_BEAT_MS`. Today: spec/cluster.md 2.6: three beats. |
| `VRELAY_REGION_MAX_SENDERS` | number | `256` | 1–100000 | no | The senders of beats of one peer region a relay keeps, to see a beat of one of them lost (spec/cluster.md 2.6); past it the one heard longest ago is forgotten. New: far more serves than a region runs; a holder of the credential of serve beating under new names holds no more memory. |
| `VRELAY_REGION_SETTLE_SECS` | seconds | `600` | 0–86400 | yes | For this long after a gap of a region closed, a stored answer (REQ) whose window reaches into the gap is also asked in that region's datacenter and merged: the copies of what it took during the gap may not be here yet (hints are still being replayed). 0: never. Today: spec/cluster.md 2.6: a guess at the replay of a short cut, test T7 measures it. |
| `VRELAY_REGION_CATCHUP_TRIES` | number | `12` | 1–1000 | yes | Rounds of the catch-up after a gap of a region, while that region's datacenter cannot be read (its Cassandra was what was down); past them it is given up, and what it would have found comes here by hints or repair. New: with the waits below, six minutes. |
| `VRELAY_REGION_CATCHUP_RETRY_FIRST_MS` | milliseconds | `1000` | 1–600000 | yes | The first wait before such a round is tried again; doubled each time up to the one below. New: spec/cluster.md 2.6 said the next beat. |
| `VRELAY_REGION_CATCHUP_RETRY_MAX_MS` | milliseconds | `60000` | 1–3600000 | yes | The longest wait between two rounds. New: a Cassandra restarted is back in a minute. |
| `VRELAY_REGION_CATCHUP_RETRY_EARLY_SECS` | seconds | `300` | 0–86400 | yes | For this long from the first round of a catch-up, the wait between two rounds is at most `REGION_CATCHUP_RETRY_EARLY_MAX_MS` (the clients wait for what the cut kept from them), and the catch-up is not given up; after it the waits double up to `REGION_CATCHUP_RETRY_MAX_MS`. New: a load test: rounds that waited 16, 32, 60 s after a heal left the members of the groups without the events of the cut for minutes. |
| `VRELAY_REGION_CATCHUP_RETRY_EARLY_MAX_MS` | milliseconds | `5000` | 1–600000 | yes | The longest wait between two rounds within `REGION_CATCHUP_RETRY_EARLY_SECS`. A round that read anything is tried again after `REGION_CATCHUP_RETRY_FIRST_MS`. New: a load test after a cut of 3 minutes. |
| `VRELAY_REGION_CATCHUP_READ_DEADLINE_MS` | milliseconds | `30000` | 100–600000 | yes | One read of a page in the other region's datacenter for the catch-up of its gap is given up past this; the question goes on from where it stopped in the next round. Out of the turns of this datacenter (`SUBS_READ_*`): a read across the ocean is slow by its round trips, not by this store's load. New: a load test: pages of the other datacenter after a heal took more than SUBS_READ_DEADLINE_MS (5 s) and every round died. |
| `VRELAY_REGION_READ_TIMEOUT_MS` | milliseconds | `10000` | 1–600000 | no | One request to a node of the other region's datacenter (a page of the catch-up of its gap is several). `STORE_REQUEST_TIMEOUT_MS` is of this datacenter: across the ocean, to a store that takes the writes held during the gap, a request outlives it. New: two load tests after a cut of 3 minutes: a page of the other datacenter failed on the 2 s of STORE_REQUEST_TIMEOUT_MS and its round was made again. |
| `VRELAY_REGION_CATCHUP_ROUND_FAILS` | number | `32` | 1–1000000 | yes | Questions of a round that fail one after another, no page read between them, after which the round stops (that datacenter does not answer now); a question that fails alone does not stop the others. New: half of SUBS_GAP_QUERIES. |
| `VRELAY_REGION_CATCHUP_MAX_EVENTS` | number | `5000` | 1–10000000 | yes | The most events the catch-up of a region gap sends one subscription (the newest); a cut longer than that is left to the next question of the client. Each filter is read up to this, not up to `LIMITS_MAX_FILTER_LIMIT` (that is for stored answers). New: a cut of minutes of one busy channel; measured: a member of a group of 50 had 2 600 events of the other region in a cut of 3 minutes. |
| `VRELAY_REGION_CATCHUP_MAX_QUESTIONS` | number | `200000` | 1–100000000 | yes | The most questions (a live key each) one round of the catch-up of a region asks of its datacenter; past it the rest are left to the next questions of the clients (`region_capped`). New: the reads a cut asks of the other datacenter are bounded; 200 s at SUBS_GAP_QUERIES_PER_SEC. |
| `VRELAY_REGION_CATCHUP_DELAY_MS` | milliseconds | `1000` | 0–600000 | yes | The wait from the first beat after a gap to its catch-up: the live events that were late with the beats (a slow link, not a cut) come first, are heard, and are not sent again. New: measured: the false gaps before a cut sent 970 events twice. |
| `VRELAY_REGION_CATCHUP_TRAIL_MS` | milliseconds | `2000` | 0–600000 | yes | The trailing pass of a catch-up of a region (the same window read again, for what its writers stored after the first read and published live before the interest was back) runs this long after this relay's live subscriptions are held again, a beat of that region came after the first pass and its writers told they are done with what its relays took before it ended: for this relay's interest to cross the link. It runs anyway `REGION_CATCHUP_RETRY_MAX_MS` after the first pass. New: a test of two regions, a restart of a NATS: the interest of the other region came back about a second after the link. |
| `VRELAY_REGION_CATCHUP_COALESCE_MAX_MS` | milliseconds | `5000` | 0–600000 | yes | A catch-up of a region that waits for its round is put off by each new gap or break of that region (`REGION_CATCHUP_DELAY_MS` again), at most this long from when it began to wait: a link that flaps is caught up in one round every so often, not one a blip, and not never. New: twenty breaks of the link in 10 s are a few rounds, and a link that never stops flapping is still caught up. |
| `VRELAY_REGION_SECOND_LOOK_MS` | milliseconds | `1500` | 0–600000 | yes | A REQ that makes this relay listen to a key it did not hear before is asked of this datacenter again this long after its answer, and what came since its question that neither the answer nor the live side gave is sent: the interest reaches the other regions half a round trip later, and an event one of them took meanwhile is heard by nobody here and may not have been copied here when the answer was read. Above the round trip and the copy of a row across. 0: never. New: an RTT of 82 ms between the regions of a load test, its writers' p95 under a second. |
| `VRELAY_REGION_SECOND_LOOKS` | number | `256` | 1–65536 | no | The second looks that read the store at once, over every connection: past it a look waits for a place (each waits its `REGION_SECOND_LOOK_MS` first holding no place of its connection). New: as SUBS_READ_CONCURRENCY; a review: each held one of the eight answers of its connection. |

## SUBS

The open subscriptions of one `serve`.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_SUBS_SHARDS` | number | `1024` | 1–65536 | no | The shards of the index of the subscriptions, each behind a lock of its own. Today: measured: vrelay-subs tests/bench.rs, 661 000 changes a second at 1024. |
| `VRELAY_SUBS_GAP_QUERIES` | number | `64` | 1–65536 | no | Questions to the store at once when the open subscriptions catch up after a gap of the live bus. New, to be measured. |
| `VRELAY_SUBS_GAP_QUERIES_PER_SEC` | number per second | `1000` | 1–10000000 | yes | Those questions a second, so a catch-up is spread over time. New: 12 000 subscriptions of a load test in 12 s. |
| `VRELAY_SUBS_GAP_MARGIN_SECS` | seconds | `5` | 1–86400 | yes | How far before a gap a catch-up looks, by the time the queue took an event (by `created_at` where the store keeps no such time): the skew of the clocks and the time of an event between the queue and the live bus. The age of the oldest event of this relay still waiting for its writer's word is added. New: the skew of NTP clocks and the path queue, writer, live bus are milliseconds; a backlog is added as measured. |
| `VRELAY_SUBS_GAP_BACKDATED_KINDS` | event kind, comma separated | `1059` |  | yes | Kinds whose authors date them back: a catch-up reads them that much further back by `created_at`, and keeps those the queue took since the gap. Today: NIP-59 (gift wraps). |
| `VRELAY_SUBS_GAP_BACKDATED_SECS` | seconds | `172800` | 0–31536000 | yes | How far back those kinds are dated. Today: NIP-59: up to two days. |
| `VRELAY_SUBS_GAP_CAUGHT_KEEP_SECS` | seconds | `60` | 0–3600 | yes | What the catch-ups (and the stored answers and second looks then) sent each subscription is kept this long after the last catch-up, so a live copy that comes later (held by the client of a writer whose connection came back after the relay's) is not sent again. New: a restart of NATS under 400 clients: 43 group events sent twice, the catch-up's and the late live copy. |
| `VRELAY_SUBS_GAP_LATE_SECS` | seconds | `300` | 0–86400 | yes | How far back by `created_at` a catch-up reads every other kind (it keeps what the queue took since the gap): an event an app sends late with its first `created_at` (its outbox after an outage). New: a review: a group message resent late with its first created_at was missed by a catch-up that read from the gap's beginning by created_at; five minutes of rows a question. |
| `VRELAY_SUBS_GAP_HEARD_MAX` | number | `1000000` | 1–100000000 | yes | Ids of the live events heard lately, remembered so that a catch-up does not send again what a subscription had; past it the oldest go. New: about 30 MB at most; 7 minutes of 1 500 clients of a load test. |
| `VRELAY_SUBS_GAP_MAX_EVENTS` | number | `5000` | 1–10000000 | yes | The most events a catch-up after a gap of the live bus sends one subscription, each filter read up to this (the newest); not `LIMITS_MAX_FILTER_LIMIT`, which is for stored answers. New: a catch-up cut at 500 lost the older events of a busy group (measured). |
| `VRELAY_SUBS_READ_CONCURRENCY` | number | `256` | 1–65536 | no | Stored answers (REQ, COUNT, NEG-OPEN, a catch-up) read from the store at once, per relay. More wait for their turn, one connection after another: a question that waits is no failure. New: the reconnect storm of a load test, 12 000 questions at once, overran the store's 2 s. |
| `VRELAY_SUBS_READ_CONCURRENCY_FLOOR` | number | `16` | 1–65536 | no | The fewest stored answers read at once when the store is slow or does not answer (`STORE_LIMIT_*`); the limit moves between this and the concurrency above. New. |
| `VRELAY_SUBS_READS_PER_CONN` | number | `4` | 1–65536 | yes | Of them, at once for one connection: so one with 60 subscriptions does not hold the others back. New. |
| `VRELAY_SUBS_READS_PER_ADDR` | number | `8` | 1–65536 | yes | Of them, at once for every connection of one address (and the heavy ones apart, below): the many connections of one address queue behind each other, not before the other addresses. New: twice a connection's; 128 connections × 4 reads took the 256 turns. |
| `VRELAY_SUBS_HEAVY_READS_PER_ADDR` | number | `2` | 1–65536 | yes | The heavy reads at once of every connection of one address. New: 20 connections of syncs on costly walks kept every heavy turn. |
| `VRELAY_SUBS_NET_PREFIX_BITS` | number | `48` | 1–128 | yes | The bits of an IPv6 address that make its net, the wider tier of the shares of an address (the keys, the bytes of the answers) and of the limits of the sockets (`NET_IP6_NET_*`): one site holds a /48 (RFC 6177) and as many /64 in it as it likes. New: a /48 is what a provider gives a site. |
| `VRELAY_SUBS_READ_WAIT_MS` | milliseconds | `20000` | 1–600000 | yes | A stored answer that waits this long for its turn of the store, or for room of the answers, is counted (`read_waited`, `answer_bytes_busy`) and waits on as long as its connection is open: the turns are a queue (a capacity test of a restart: a close `1013` here made every client come back and ask again, and the relay never caught up). A sync, and a read of the relay's own (a catch-up), is given up past it (`NEG-ERR`, the app asks by a REQ). New: the app reconnects in 10 ± 3 s. |
| `VRELAY_SUBS_READ_TRIES` | number | `3` | 1–100 | yes | Tries of a stored answer whose read failed (the store not reached, a request timeout) before the connection is closed that way. New: two slow reads in a row are survived; 4 × 10 s let one question hold a turn 40 s. |
| `VRELAY_SUBS_READ_RETRY_FIRST_MS` | milliseconds | `200` | 1–60000 | yes | The first wait before a read is tried again; doubled each time. New. |
| `VRELAY_SUBS_READ_DEADLINE_MS` | milliseconds | `5000` | 1–600000 | yes | One try of a stored answer is given up past this (counted as a try the store did not answer): no question holds a turn for long. New: a load test saw 2 s timeouts of the store under stress; two and a half times that, three tries within SUBS_READ_WAIT_MS. |
| `VRELAY_SUBS_HEAVY_READS` | number | `8` | 1–65536 | no | The heavy questions (a sync's items, a peer's COUNT, a REQ of more than `SUBS_HEAVY_IDS` ids) read at once, this process, apart from the turns above: they never hold the turns of the usual questions. New: heavy reads have their own turns. |
| `VRELAY_SUBS_HEAVY_IDS` | number | `200` | 1–1000000 | yes | A filter of more ids than this is a heavy question. New: the app asks at most 200 (the welcomes of its groups), nostr-sdk 100 a sync. |
| `VRELAY_SUBS_ANSWERS_PER_CONN` | number | `8` | 1–65536 | yes | Stored answers (REQ, COUNT, a second look) of one connection in flight at once; one more waits for one of them to end, and the connection is not read meanwhile. An answer holds no memory while it waits for the one before it (`SUBS_ANSWER_BYTES*`). New: the app sends 10 to 20 REQs at connect, answered one after another in their order; eight read ahead, the rest wait as frames. |
| `VRELAY_SUBS_ANSWERS_LIVE` | number | `4096` | 1–1000000 | no | The stored answers made at once in the process (reading, holding room or sending): one waits for a place among them after its connection's, so a connection waits for one at a time and the connections take turns; until then a REQ costs its filters and a small task, not the answer. New: a capacity test of a restart: 131 000 answers made at once, 5.75 KB each, 756 MB; 4 096 hold more than the room and the turns serve at once. |
| `VRELAY_SUBS_ANSWER_BYTES` | bytes | `268435456` | 1048576–1099511627776 | no | The bytes of the events of stored answers read and not yet queued to their connections, every connection together, reserved before a page is read (`SUBS_ANSWER_PAGE_BYTES`) and given back as its events are queued. When it or a share of it is full an answer waits for room, the answers of one address in the order they came, as long as its connection is open; a holder that reads nothing (`SUBS_ANSWER_STUCK_MS`) is closed `1008 too slow` for it. New: the stored answers of all connections in flight are bounded. |
| `VRELAY_SUBS_ANSWER_CONN_BYTES` | bytes | `4194304` | 65536–1099511627776 | yes | Of them, what one connection may hold. New: four pages, one a read of SUBS_READS_PER_CONN; a client that does not read held 2 GB with 32 answers of 64 MB. |
| `VRELAY_SUBS_ANSWER_ADDR_BYTES` | bytes | `67108864` | 65536–1099511627776 | yes | Of them, what every connection of one address (an IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`) may hold together. An IPv4 address has no wider tier: this is its whole share. New: a quarter of SUBS_ANSWER_BYTES, so four addresses at it leave the others room; 64 catch-ups behind one CGNAT at a page each at once (16 MiB let 16, and its holders were closed 20 a second for one another). |
| `VRELAY_SUBS_ANSWER_NET_BYTES` | bytes | `134217728` | 65536–1099511627776 | yes | Of them, what one IPv6 prefix of `SUBS_NET_PREFIX_BITS` may hold (at least `SUBS_ANSWER_ADDR_BYTES`); IPv4 has no such tier. New: twice an address, half of SUBS_ANSWER_BYTES: the /64s of one /48 cannot take the room of every other. |
| `VRELAY_SUBS_ANSWER_PAGE_BYTES` | bytes | `1048576` | 65536–1073741824 | yes | The bytes reserved before one page of an answer is read: the page holds at most this much text (one event at least). New: 500 events of the app (about 2 KB) in one page, eight of the largest. |
| `VRELAY_SUBS_ANSWER_SMALL_BYTES` | bytes | `131072` | 0–1073741824 | yes | A page that may hold at most this (one event of a `limit` 1) is read without waiting for the room of the process, its connection's and address's share still counted: an empty or small answer never waits behind the room of others. New: one largest event. |
| `VRELAY_SUBS_ANSWER_SMALL_AT_ONCE` | number | `256` | 1–65536 | yes | Such small pages read at once, the process. New: SUBS_READ_CONCURRENCY; 32 MiB at most. |
| `VRELAY_SUBS_ANSWER_AHEAD_PERCENT` | number | `50` | 0–100 | yes | Of every share of the room (a connection's, an address's, a net's, the process's) and of the small pages, the percent pages read ahead of their answer's turn may hold, a page of each left at least; the rest is for the answers whose turn it is, which alone send and give room back. 0: nothing is read ahead. New: a capacity test of a restart: pages read ahead took all the room and every small page, one page was left to 19 000 answers in turn and none finished. |
| `VRELAY_SUBS_HELD_BYTES` | bytes | `134217728` | 1048576–1099511627776 | yes | The live frames held behind the stored answers on their way, the process: past it a subscription's are not held, and its answer asks the store again after its `EOSE` for what came meanwhile (`live_overflow`); each is also within `NET_CLIENT_QUEUE_*`. New: a capacity test of a restart: 170 000 answers waiting, each holding the live frames of its subscription, took serve past its MemoryMax. |
| `VRELAY_SUBS_ANSWER_MAX_EVENTS` | number | `5000` | 1–10000000 | yes | The most events one stored answer sends, every filter together (each filter has its `limit` too); the same for what is asked again after the answer (a spill, the second look). New: ten times the largest filter; the app sends one filter a REQ. |
| `VRELAY_SUBS_ANSWER_STUCK_MS` | milliseconds | `15000` | 1000–600000 | yes | A holder of room of the answers is taken for one that does not read, and closed `1008 too slow` for another that needs the room, when an answer of it has waited this long for room in the queue to its client while its socket took fewer than `SUBS_ANSWER_STUCK_BYTES`; looked at every sixteenth of it. A slow reader is the drain's (`NET_DRAIN_PER_MIB_SECS`), never this. New: minutes of a slow reader are the drain's; this frees room early from one that reads nothing at all; 3 s of one window closed honest readers behind one address 20 a second in a test of two regions (a busy link, a busy relay, a loss on the way look the same for seconds); the app reconnects in 10 ± 3 s. |
| `VRELAY_SUBS_ANSWER_STUCK_BYTES` | bytes | `16384` | 1–1073741824 | yes | What a socket may take in `SUBS_ANSWER_STUCK_MS` and still be one that reads nothing (a byte now and then is no reading). New: 1.1 KB/s over 15 s, a third of the floor of the drain; a phone on EDGE (5 KB/s) takes 75 KB. |
| `VRELAY_SUBS_CATCHUP_SEND_MS` | milliseconds | `2000` | 1–600000 | yes | A frame of a catch-up (of the live bus or of a region) waits this long for room to its client, and `NET_DRAIN_PER_MIB_SECS` more for each MiB of it; past it the client is closed `1008 too slow`, never waited for by the subscriptions after it. New: one subscriber that did not read held a question of a catch-up of a region and every subscription after it. |
| `VRELAY_SUBS_MAX_KEYS_PER_SUB` | number | `5000` | 1–100000000 | yes | Live keys (a key, a group, a tag value, an author, an id) one subscription of a client listens on; more: `CLOSED "error: too many keys in one question"`. New: one filter has at most LIMITS_MAX_FILTER_AUTHORS or LIMITS_MAX_FILTER_TAG_VALUES. |
| `VRELAY_SUBS_MAX_KEYS_PER_CONN` | number | `40000` | 1–100000000 | yes | Live keys the subscriptions of one connection of a client listen on together; a REQ past it: `CLOSED "error: too many keys on this connection"`. A peer (VPush watches up to 500 a subscription) has no such limit. New: the app listens on its contacts three times (profiles, inbox relays, presence) and its groups, each up to the 3 900 keys a frame holds: 15 600, and seven keys a channel followed. |
| `VRELAY_SUBS_MAX_KEYS_PER_CONN_UNSIGNED` | number | `20000` | 1–100000000 | yes | The same for a connection not signed in. New: the app's REQs that need no sign-in may come before its AUTH: 15 600 at most. |
| `VRELAY_SUBS_MAX_KEYS_PER_ADDR` | number | `80000` | 1–1000000000 | yes | Live keys of every connection of a client from one address (an IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`) together; a REQ past it: `CLOSED "error: too many keys from this address"`. New: NET_IP_MAX_CONNECTIONS (20) of 4 000 keys, or five of the largest app; 50 addresses at it hold 4 M of SUBS_MAX_KEYS. |
| `VRELAY_SUBS_MAX_KEYS_PER_NET` | number | `400000` | 1–1000000000 | yes | The same for one IPv6 prefix of `SUBS_NET_PREFIX_BITS`. New: five addresses at their share; twelve such prefixes hold SUBS_MAX_KEYS. |
| `VRELAY_SUBS_KEY_CHURN_PER_MIN` | number per minute | `60000` | 1–1000000000 | yes | Live keys a connection of a client may add a minute (a REQ, a replacement), refilled evenly up to `SUBS_KEY_CHURN_BURST`: a REQ past it waits (and the connection's frames with it), never refused. New: a REQ of 4 000 values sent again in a loop was 10 000 changes of NATS a frame. |
| `VRELAY_SUBS_KEY_CHURN_BURST` | number | `40000` | 1–1000000000 | yes | The keys a connection may add at once: the app at connect. New: SUBS_MAX_KEYS_PER_CONN. |
| `VRELAY_SUBS_ADDR_KEY_CHURN_PER_MIN` | number per minute | `160000` | 1–1000000000 | yes | Live keys every connection of one address may add a minute, and at once: what a new connection adds is taken from it. New: twice SUBS_MAX_KEYS_PER_ADDR; the reconnect of twenty phones behind one address at once. |
| `VRELAY_SUBS_MAX_KEYS` | number | `5000000` | 1–1000000000 | yes | Distinct live keys this process listens on (a NATS subscription each); a REQ that would add keys past it closes its connection `1013 try again later`. New, to be measured in a load test. |

## WRITE

The writer, `vrelay write`.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_WRITE_CONCURRENCY` | number | `256` | 1–65536 | no | Jobs of the queue in hand at once, over all its parts. Today: measured (spec/design.md 3): 256 drained a quarter faster than 64 into one Cassandra. |
| `VRELAY_WRITE_CONCURRENCY_FLOOR` | number | `16` | 1–65536 | no | The fewest jobs the writer keeps in flight when the store is slow or does not answer: the limit of the store (`STORE_LIMIT_*`) moves between this and the concurrency above. New: room for the store to recover, and the drain of a part still going. |
| `VRELAY_WRITE_RETRY_FIRST_MS` | milliseconds | `50` | 1–60000 | no | The first wait after a failure of the store or the bus; doubled each time up to the one below. New, to be measured. |
| `VRELAY_WRITE_RETRY_MAX_MS` | milliseconds | `5000` | 1–600000 | no | The longest wait between two tries. New, to be measured. |
| `VRELAY_WRITE_STOP_FLUSH_MS` | milliseconds | `2000` | 1–60000 | no | At a stop, after its jobs ended: the most the answers and acknowledgements of the last jobs, and the jobs given back, take to go out. Within the stop time of the unit (`TimeoutStopSec=10`) with the jobs' own store calls (`STORE_REQUEST_TIMEOUT_MS`). New: a review; at every stop they were lost and the jobs came back after BUS_ACK_WAIT_MS. |

## IMPORT

`vrelay import` (a file of `strfry export`) and `vrelay export`. The puts of an import take the writer's limit of the store (`WRITE_CONCURRENCY`, `WRITE_CONCURRENCY_FLOOR`, `STORE_LIMIT_*`), its waits (`WRITE_RETRY_*`) and its tries (`BUS_MAX_DELIVER`).

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_IMPORT_PROGRESS_EVERY` | number | `100000` | 1–1000000000 | no | A line of progress to the log every this many events read (import) or written (export). New. |

## RETENTION

How long the messages are kept.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_RETENTION_DAYS` | days | `90` | 0–36500 | no | Days the kinds below are kept; 0: for ever; else at least 7 (a phone off for a week must not miss its messages). Today: RELAY_RETENTION_DAYS of the kit (run.sh). |
| `VRELAY_RETENTION_KINDS` | event kind, comma separated | `1059,9` |  | no | The kinds it applies to: gift wraps and group events. Today: the kit's retention.sh. |

## INFO

The relay information document (NIP-11).

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_INFO_NAME` | text |  |  | yes | The name of the relay. Today: strfry relay.info.name (RELAY_NAME of the kit). |
| `VRELAY_INFO_DESCRIPTION` | text |  |  | yes | What it is. Today: strfry relay.info.description. |
| `VRELAY_INFO_PUBKEY` | npub or 64 hex, or empty |  |  | yes | The key of its admin. Today: strfry relay.info.pubkey. |
| `VRELAY_INFO_CONTACT` | text |  |  | yes | How to reach the admin. Today: strfry relay.info.contact. |
| `VRELAY_INFO_MANIFEST_FILE` | absolute path, or empty |  |  | yes | The manifest of the network, answered at `/manifest.json` as it is; empty or no file: 404. Today: nginx location = /manifest.json of the kit. |

## ADMIN

The control socket and the counters.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_ADMIN_CONTROL_DIR` | absolute path | `/run/vrelay` |  | no | Reserved: the directory of control sockets to come (`<dir>/serve.sock`, `<dir>/write.sock`); no code of this version opens one. New. |
| `VRELAY_ADMIN_METRICS_SECS` | seconds | `300` | 0–86400 | yes | How often the counters go to the log; 0: never. Today: vguard log.metrics_secs. |
| `VRELAY_ADMIN_SERVE_MIGRATES` | true or false | `false` |  | no | `vrelay serve` makes the tables and the stream at its start when they are missing. Off: many relays starting at once would race on the schema of Cassandra; `serve` waits for them instead. New. |
| `VRELAY_ADMIN_WRITE_MIGRATES` | true or false | `true` |  | no | `vrelay write` makes them at its start: one writer brings up a new server with no step of its own. New. |

## STATS

The statistics endpoint (spec/stats.md): numbers and sketches of the users for the agent of this server, on a loopback socket of its own. `vrelay serve` answers every path; `vrelay write` the load of its process alone (`/stats/v1/node`), on its own address (the kit gives it `127.0.0.1:7784`). Without the key of the network nothing about a user is kept or written: the endpoint tells the load and the counts of the moment, no sketch, no last seen.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_STATS_LISTEN` | socket address, or empty | `127.0.0.1:7783` |  | no | Where the endpoint listens, a loopback address; empty: no endpoint, and nothing of this section is done. Never behind nginx: plain HTTP, no token, the boundary is the loopback. An address that cannot be bound is told in the log and the relay runs on without it. New: spec/stats.md 1 (the default of the agent of the server). |
| `VRELAY_STATS_KEY_FILE` | file of a key of 64 hex |  |  | no | The key of the network: 64 hex on one line, the same on every relay of the network, in a file 0600 of the vrelay user (`MESH_STATS_KEY` of the kit). Without it nothing about a user is counted or kept: no sketch, no last seen (503 `no_key`). New: spec/stats.md 2. |
| `VRELAY_STATS_TOKEN_FILE` | file of a secret (trimmed) |  |  | no | The token every request of the endpoint carries (`Authorization: Bearer <token>`), at least 32 characters on one line, in a file the relay and the agent of the server read and no other user (the kit: 0640 root:vrelay-stats). Not set: every request is refused 401. Requests a browser sends (`Origin`, `Sec-Fetch-*`) are refused whatever they carry. New: a second security review, the endpoint was open to every local user and to a page in a browser of the host. |
| `VRELAY_STATS_NODE` | name of a node ([a-z0-9.-], at most 64), or empty |  |  | no | The name of this process in the store: `[a-z0-9.-]`, at most 64; empty: the host name. Two processes of one cluster must not share it: each writes its own rows of the days. New: spec/stats.md 7. |
| `VRELAY_STATS_FLUSH_SECS` | seconds | `60` | 10–600 | no | How often the sketches of today are written to the store when they changed. New: spec/stats.md 7. |
| `VRELAY_STATS_DAY_KEEP_DAYS` | days | `40` | 35–400 | no | How long a stored sketch of a day lives (its TTL): above the 30 days the control centre merges, with room for a late read. New: spec/stats.md 7. |
| `VRELAY_STATS_LAST_SEEN_EVERY_SECS` | seconds | `1800` | 300–86400 | no | A key still connected is written again this often (a crash leaves a time at most this old); a key that comes back within it is not written at its sign-in. New: spec/stats.md 8. |
| `VRELAY_STATS_LAST_SEEN_FIRST_SECS` | seconds | `300` | 0–3600 | no | A key this process never wrote is written only when one of its connections has lived this long or asked or wrote something past its sign-in: a sign-in that does nothing else adds no row. New: throwaway sign-ins are not written at the full rate of the writes; the app stays connected for minutes. |
| `VRELAY_STATS_LAST_SEEN_NEW_PER_ADDR_PER_MIN` | number per minute | `30` | 1–1000000 | no | Keys never written before that one address (an IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`) may have written a minute; one past it is not written and waits for a later sweep. New: a new user is a rare event of an address; throwaway keys were 43 M rows a day. |
| `VRELAY_STATS_LAST_SEEN_WRITES_PER_SEC` | number per second | `500` | 1–100000 | no | The most writes of last seen a second, this process. New: spec/stats.md 8, about 560 a second at a million keys. |
| `VRELAY_STATS_LAST_SEEN_KEEP_DAYS` | days | `400` | 30–3650 | no | How long a stored last seen lives (its TTL). New: spec/stats.md 8; the accounts of the cloud show it for a yearly subscription (the rows of throwaway keys are bounded at the write: STATS_LAST_SEEN_FIRST_SECS, _NEW_PER_ADDR_PER_MIN). |
| `VRELAY_STATS_LAST_SEEN_SWEEP_SECS` | seconds | `60` | 1–3600 | no | How often the keys still connected are looked at for the write above; the writes over the limit of a second wait for the next look. New: spec/stats.md 8, a sweep each minute. |
| `VRELAY_STATS_LAST_SEEN_QUEUE` | number | `100000` | 1–10000000 | no | Writes of last seen waiting for their turn; past it the oldest is dropped (counted `last_seen_dropped`). New: spec/stats.md 8. |
| `VRELAY_STATS_LAST_SEEN_CONCURRENCY` | number | `16` | 1–1024 | no | Writes of last seen in flight at once. New, to be measured. |
| `VRELAY_STATS_LAST_SEEN_READ_KEYS` | number | `100` | 1–1000 | no | Keys asked of the store in one read of last seen (`IN (…)`). New: spec/stats.md 8, parts of 100. |
| `VRELAY_STATS_SHARDS` | number | `64` | 1–65536 | no | The shards of the map of the keys connected, each behind a lock of its own. New, to be measured. |
| `VRELAY_STATS_MAX_REQUESTS` | number | `4` | 1–256 | no | Requests answered at once; one more is answered 429 `busy`. New: spec/stats.md 1. |
| `VRELAY_STATS_MAX_CONNECTIONS` | number | `16` | 1–65536 | no | Sockets of the endpoint held at once, read or waiting; one more is closed unread. New: a second security review, a flood of sockets of a local user held the endpoint. |
| `VRELAY_STATS_MAX_BODY_BYTES` | bytes | `131072` | 1024–1048576 | no | The largest body of a request; larger is 413 `too_large`. New: spec/stats.md 1, 128 KiB. |
| `VRELAY_STATS_MAX_HEAD_BYTES` | bytes | `8192` | 1024–1048576 | no | The longest head of a request. New: a request of the agent of the server is a few lines. |
| `VRELAY_STATS_REQUEST_SECS` | seconds | `5` | 1–300 | no | A request (its head and body) is read within this, or the connection is closed. New: the agent of the server waits 5 s for an answer. |
| `VRELAY_STATS_STORED_WINDOW_SECS` | seconds | `60` | 1–3600 | no | The window of `stored_p50_ms` and `stored_p95_ms` of `/stats/v1/node`: the time from an EVENT taken to its writer's stored answer, over this many last seconds. New: spec/stats.md 12. |
| `VRELAY_STATS_STOP_MS` | milliseconds | `1000` | 0–60000 | no | At a clean stop the writes of last seen still waiting are written for this long at most (after the connections have closed). New: within TimeoutStopSec with NET_SHUTDOWN_SECS. |

## LOG

The log.

| Variable | Type | Default | Range | Reload | Description |
|---|---|---|---|---|---|
| `VRELAY_LOG_LEVEL` | one of error, warn, info, debug, trace | `info` |  | yes | The least level written. Today: vguard log.level. |
| `VRELAY_LOG_FORMAT` | one of text, json | `text` |  | no | `text` for the journal, `json` for a collector. New. |
| `VRELAY_LOG_QUIET_SECS` | seconds | `10` | 1–86400 | yes | A warning that comes again and again (one an event, one a connection) is written at most once in this: the first with its details, then how many more came. New: measured: 12 895 lines in 9 s for one cause. |
