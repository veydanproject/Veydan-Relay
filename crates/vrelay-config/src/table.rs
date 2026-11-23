// SPDX-FileCopyrightText: 2026 Veydan Project
// SPDX-License-Identifier: LicenseRef-PolyForm-Perimeter-1.0.1

//! The table: every parameter of vrelay, once.
//!
//! A parameter is a few lines:
//!
//! ```text
//! /// What it does, for the reference and the example file.
//! idle_secs: Secs = "300", [1 ..= 86_400], reload, "where today's value comes from";
//! ```
//!
//! - the field (its name carries the unit; the variable is
//!   `VRELAY_<SECTION>_<FIELD>`, so `VRELAY_NET_IDLE_SECS`);
//! - the type ([`crate::types`]), the default as it would be written, the
//!   range in the unit of the name (`[]`: none);
//! - `reload` (taken again on reload) or `restart`;
//! - the origin of the default in today's stack (nginx, strfry, vguard,
//!   the kit), or "new, to be measured".
//!
//! The struct of each section, the list of [`Param`], the reading, the
//! comparing on reload and the documents are all made from it.

use std::fmt;

use crate::source::Reader;
use crate::types::*;
use crate::{Changes, Meta, Param, Section};

/// The bounds of a range: `[lo ..= hi]` or none.
macro_rules! bounds {
    () => {
        None
    };
    ($lo:literal, $hi:expr) => {
        Some($crate::Bounds::new($lo, $hi))
    };
}

/// `reload` or `restart`.
macro_rules! mode {
    (reload) => {
        true
    };
    (restart) => {
        false
    };
}

macro_rules! table {
    ($(
        $(#[doc = $sdoc:literal])+
        section $sfield:ident: $Sec:ident = $sname:literal {
            $(
                $(#[doc = $doc:literal])+
                $field:ident: $ty:ty = $default:literal, [$($lo:literal ..= $hi:expr)?], $mode:ident, $origin:literal;
            )+
        }
    )+) => {
        $(
            $(#[doc = $sdoc])+
            #[derive(Clone, Debug, PartialEq)]
            pub struct $Sec {
                $(
                    $(#[doc = $doc])+
                    pub $field: <$ty as Type>::Out,
                )+
            }

            impl $Sec {
                /// The name of the section in the variables.
                pub const NAME: &'static str = $sname;
                /// The parameters of the section, in the order of the table.
                pub const PARAMS: &'static [Param] = &[$(
                    Param {
                        section: $sname,
                        field: stringify!($field),
                        type_name: <$ty as Type>::name,
                        suffix: <$ty as Type>::SUFFIX,
                        secret: <$ty as Type>::SECRET,
                        default: $default,
                        range: bounds!($($lo, $hi)?),
                        reload: mode!($mode),
                        doc: concat!($($doc, "\n"),+),
                        origin: $origin,
                    },
                )+];

                fn read(r: &mut Reader<'_>) -> Option<Self> {
                    $(let $field = r.get::<$ty>(crate::find(Self::PARAMS, stringify!($field)));)+
                    Some(Self { $($field: $field?,)+ })
                }

                fn show(&self, out: &mut Vec<String>) {
                    $(out.push(<$ty as Type>::show(&self.$field));)+
                }

                fn take(&mut self, new: &Self, changes: &mut Changes) {
                    $(
                        if self.$field != new.$field {
                            let p = crate::find(Self::PARAMS, stringify!($field));
                            if p.reload {
                                self.$field = new.$field.clone();
                                changes.applied.push(p);
                            } else {
                                changes.needs_restart.push(p);
                            }
                        }
                    )+
                }
            }
        )+

        /// Every setting of vrelay, by section; read once, immutable, taken
        /// by reference. Built by [`Config::load`].
        #[derive(Clone)]
        pub struct Config {
            $(
                $(#[doc = $sdoc])+
                pub $sfield: $Sec,
            )+
            pub(crate) meta: Meta,
        }

        /// The sections, in the order of the table.
        pub static SECTIONS: &[Section] = &[$(
            Section {
                name: $sname,
                field: stringify!($sfield),
                doc: concat!($($sdoc, "\n"),+),
                params: $Sec::PARAMS,
            },
        )+];

        impl Config {
            pub(crate) fn read_sections(r: &mut Reader<'_>, meta: Meta) -> Option<Self> {
                $(let $sfield = $Sec::read(r);)+
                Some(Self { $($sfield: $sfield?,)+ meta })
            }

            /// The text of every value, in the order of [`crate::params`].
            pub(crate) fn show_values(&self) -> Vec<String> {
                let mut out = Vec::new();
                $(self.$sfield.show(&mut out);)+
                out
            }

            pub(crate) fn take_reloadable(&mut self, new: &Self, changes: &mut Changes) {
                $(self.$sfield.take(&new.$sfield, changes);)+
            }
        }

        impl PartialEq for Config {
            fn eq(&self, other: &Self) -> bool {
                true $(&& self.$sfield == other.$sfield)+
            }
        }

        impl fmt::Debug for Config {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct("Config")
                    $(.field(stringify!($sfield), &self.$sfield))+
                    .finish()
            }
        }
    };
}

table! {
    /// The sockets: the WebSockets of the clients, the HTTP side, and the
    /// limits of a connection and of an address. nginx, vguard and strfry
    /// held these before.
    section net: Net = "NET" {
        /// Where the WebSockets of the clients are taken. Behind a proxy a
        /// loopback address; with TLS of its own (`VRELAY_TLS_MODE=files`) the
        /// public one, e.g. `0.0.0.0:443,[::]:443`.
        listen: List<Addr> = "127.0.0.1:7778", [], restart, "vguard listen (nginx in front on 443)";
        /// The HTTP side: NIP-11 and the access API of team and channel servers.
        http_listen: Addr = "127.0.0.1:7779", [], restart, "vguard access.listen_http of the kit";
        /// The WebSocket handshake of a new connection.
        handshake_secs: Secs = "10", [1 ..= 300], reload, "vguard limits.handshake_secs";
        /// No frame either way for this long closes the connection.
        idle_secs: Secs = "300", [1 ..= 86_400], reload, "nginx proxy_read_timeout 300s, vguard limits.idle_secs";
        /// A frame (or a message in fragments) begun is whole within this, or
        /// the connection is closed `1008 too slow`: every byte keeps a
        /// connection from being idle, so a frame sent a byte at a time would
        /// hold its buffer for ever. Its buffer grows with what came, never
        /// at once to the length its head announces.
        frame_secs: Secs = "60", [1 ..= 86_400], reload, "new: a frame sent a byte at a time holds no connection for long; a frame of 256 KiB at 4.4 KB/s, a slow 2G link";
        /// Frames queued for a client and not written are given this long
        /// for each MiB written meanwhile, and this long to begin with: a
        /// client that reads slower is closed `1008 too slow`. A byte read
        /// now and then keeps no connection, as any progress did against
        /// `NET_IDLE_SECS`. The same least rate marks a connection that does
        /// not read when the room of the answers is full
        /// (`SUBS_ANSWER_STUCK_MS`).
        drain_per_mib_secs: Secs = "300", [1 ..= 86_400], reload, "new: 3.5 KB/s, below a phone on EDGE (about 5 KB/s) doing its first sync; 120 (8.7 KB/s) closed it; a client that reads 1 byte a second held its answers for ever";
        /// A ping goes to a quiet client this often; below the idle time, so a
        /// live client is never closed as idle.
        ping_secs: Secs = "55", [1 ..= 86_400], reload, "strfry autoPingSeconds";
        /// The largest frame either way: the event and its wrapping.
        max_frame_bytes: Bytes = "262144", [1024 ..= 16 << 20], reload, "strfry maxWebsocketPayloadSize, vguard limits.max_frame";
        /// What a WebSocket reads at a time; a larger frame still passes, the
        /// buffer grows for it. Small, as it is taken for every connection.
        read_buffer_bytes: Bytes = "4096", [512 ..= 1 << 20], reload, "vguard READ_BUFFER (measured in a load test)";
        /// Frames waiting to go to one client; a client slower than this is
        /// closed rather than the memory of the relay filled.
        client_queue_frames: Count = "256", [1 ..= 65_536], reload, "vguard TO_CLIENT_QUEUE";
        /// The bytes of the live frames waiting for one client; past them the
        /// client is closed as too slow, as past the frames above. One frame
        /// larger than this alone still goes.
        client_queue_bytes: Bytes = "1048576", [1024 ..= 1 << 30], reload, "new: four largest frames";
        /// The bytes of the answers waiting for one client (stored events,
        /// `EOSE`, `OK`): past them the next answer waits for room, and with
        /// it the reading of that client, as past the frames above; the
        /// connection is not closed. One answer larger than this alone still
        /// goes. A client that does not read holds no more than this.
        client_queue_answer_bytes: Bytes = "1048576", [1024 ..= 1 << 30], reload, "new: four largest frames; the frames alone let 256 answers of 256 KiB, 64 MiB, wait for one client";
        /// The longest head of an HTTP request (the handshake of a WebSocket,
        /// a request of the access API with its Authorization).
        max_head_bytes: Bytes = "32768", [1024 ..= 1 << 20], reload, "nginx large_client_header_buffers 4 8k";
        /// Connections at once; more are closed at once.
        max_connections: Count = "20000", [1 ..= 10_000_000], reload, "vguard limits.max_connections";
        /// Connections at once from one address.
        ip_max_connections: Count = "20", [1 ..= 1_000_000], reload, "nginx limit_conn veydan_conn 20";
        /// New connections a second from one address.
        ip_connects_per_sec: PerSec = "10", [1 ..= 1_000_000], reload, "nginx limit_req zone=veydan_relay rate=10r/s";
        /// New connections from one address taken at once above the rate.
        ip_connect_burst: Count = "20", [0 ..= 1_000_000], reload, "nginx limit_req burst=20 nodelay";
        /// Whether the limits of an address apply to peers (connections with
        /// the peer key) too.
        ip_limits_peers: Flag = "true", [], reload, "nginx, whose limits of location / apply to every connection";
        /// The bits of an IPv6 address that make one address for every limit
        /// of an address (connections, their rate, the turns of new
        /// WebSockets, the access API): one host holds a /64 and as many
        /// addresses in it as it likes. 128: each address on its own. IPv4
        /// is counted by the whole address.
        ip6_prefix_bits: Count = "64", [1 ..= 128], reload, "new: a /64 is what a provider gives one host or one line (RFC 6177); nginx counted each address";
        /// Connections at once from one IPv6 net (a prefix of
        /// `SUBS_NET_PREFIX_BITS`, a /48), every address in it together;
        /// more are refused as past `NET_IP_MAX_CONNECTIONS` (503). Not
        /// lower: a mobile operator may give /64s to many devices out of one
        /// /48. IPv4 has no such tier: the address is its own net.
        ip6_net_max_connections: Count = "2000", [1 ..= 10_000_000], reload, "new: a tenth of NET_MAX_CONNECTIONS, so ten such prefixes are needed to fill the relay, each visible; 1 000 /64s of one /48 × 20 took every connection before";
        /// TCP keepalive on the client sockets.
        tcp_keepalive: Flag = "false", [], restart, "strfry enableTcpKeepalive";
        /// The send buffer of a client socket (`SO_SNDBUF`, the kernel doubles
        /// it); 0: the system's, which grows up to `net.ipv4.tcp_wmem` (4 MiB a
        /// socket). What the kernel holds is out of the relay's sight: a smaller
        /// buffer keeps what waits for a client in its queue, where the drain and
        /// the room of the answers judge it, and bounds the kernel's memory.
        send_buffer_bytes: Bytes = "0", [0 ..= 1 << 30], reload, "new: the system's; the kernel shrinks every buffer to its least under the pressure of tcp_mem, as in a load test of 4 700 connections";
        /// A failed accept (no file descriptors left) waits this long before the next.
        accept_retry_ms: Millis = "50", [1 ..= 10_000], reload, "vguard, the pause after a failed accept";
        /// How long the close of a connection waits for the other side.
        close_wait_ms: Millis = "2000", [0 ..= 60_000], reload, "vguard, 2 s for the close of either side";
        /// How long a stop waits, all of it together: for the events the queue
        /// took to have their OKs (no new one is taken meanwhile), then for
        /// the connections to end after what was queued for them. With
        /// `STATS_STOP_MS` below TimeoutStopSec (10 s) of vrelay.service.
        shutdown_secs: Secs = "8", [0 ..= 600], reload, "new, to be measured";
        /// New WebSockets of clients a second, over all addresses: past the
        /// burst a new one waits for its turn within the handshake time, then
        /// is refused 503 (the app tries again). Spreads a storm of reconnects
        /// (a restart) at the pace the store can answer their questions.
        /// Peers are not counted.
        upgrades_per_sec: PerSec = "500", [1 ..= 10_000_000], reload, "new: measured in a load test, 1 500 clients back in 5 s overran the store; 20 000 clients come back in 40 s";
        /// New WebSockets taken at once above that rate.
        upgrade_burst: Count = "500", [0 ..= 10_000_000], reload, "new";
        /// The new WebSockets of one address (one prefix of IPv6) waiting for
        /// their turn at once; one more that would wait is refused 503, so a
        /// few addresses at their own rate cannot take every turn of the
        /// relay and leave the reconnects of the others past the handshake
        /// time.
        ip_upgrades_waiting: Count = "20", [1 ..= 1_000_000], reload, "new: a few addresses cannot take all the turns; the connections an address may hold at once";
        /// The same for one IPv6 net (a prefix of `SUBS_NET_PREFIX_BITS`),
        /// every address in it together. IPv4 has no such tier.
        ip6_net_upgrades_waiting: Count = "200", [1 ..= 1_000_000], reload, "new: ten times NET_IP_UPGRADES_WAITING; the /64s of one /48 cannot take every turn";
    }

    /// TLS of the client sockets. Off by default: a proxy in front does it, as
    /// nginx today. On a CPU without AES (no AES-NI) the server puts
    /// ChaCha20-Poly1305 first and picks by its own order; with AES, by the
    /// client's. The log of the start says which.
    section tls: Tls = "TLS" {
        /// `off`: plain sockets behind a proxy; `files`: vrelay does TLS with
        /// the two files below.
        mode: TlsMode = "off", [], restart, "nginx does TLS";
        /// The certificate chain, PEM; read again on reload (a renewed certificate).
        cert_file: Opt<Path> = "", [], reload, "nginx ssl_certificate";
        /// The private key, PEM; read again on reload.
        key_file: Opt<Path> = "", [], reload, "nginx ssl_certificate_key";
        /// How often the two files are looked at for a change (a renewed
        /// certificate is taken without a reload).
        reread_secs: Secs = "60", [1 ..= 86_400], reload, "new (certbot renews the files in place)";
    }

    /// The gate: the keys a connection carries, and where the real address of
    /// a client comes from.
    section gate: Gate = "GATE" {
        /// The app key: what the app sends as `?key=` or the header.
        app_key: SecretFile = "", [], reload, "MESH_APP_KEY of the kit (nginx 10-keys.conf)";
        /// The key of the peers: the other relays of the mesh and VPush; a
        /// peer reads everything.
        peer_key: SecretFile = "", [], reload, "MESH_PEER_KEY of the kit (nginx 10-keys.conf)";
        /// Whether a connection needs one of the keys: `auto` is yes, but no on
        /// a channel server (`VRELAY_ACCESS_MODE=channel`), where the access
        /// rules decide who writes.
        require_key: KeyRule = "auto", [], reload, "nginx $veydan_relay_gate";
        /// The query parameter of the key.
        key_param: Text = "key", [], reload, "nginx relay.conf, the app";
        /// The header of the key (any case).
        key_header: Text = "x-api-key", [], reload, "nginx relay.conf";
        /// Proxies whose header of the real address (and PROXY protocol) is believed.
        trusted_proxies: List<Cidr> = "127.0.0.1/32,::1/128", [], reload, "vguard, which believes the headers from the same host only";
        /// A PROXY protocol header (v1 or v2) before every connection, from a
        /// trusted proxy.
        proxy_protocol: Flag = "false", [], restart, "new";
        /// The header a trusted proxy names the client's address in; empty: the
        /// address of the socket.
        real_ip_header: Text = "x-real-ip", [], reload, "strfry realIpHeader, vguard REAL_IP_HEADER";
    }

    /// What one event, one subscription and one connection may be.
    section limits: Limits = "LIMITS" {
        /// The largest event: a chat message with a media descriptor.
        max_event_bytes: Bytes = "131072", [256 ..= 16 << 20], restart, "strfry events.maxEventSize";
        /// Room for the wrapping of an event in a frame (`["EVENT", <id>, …]`):
        /// a frame must hold the largest event and this.
        frame_overhead_bytes: Bytes = "1024", [0 ..= 1 << 20], restart, "new";
        /// Tags of one event.
        max_tags: Count = "2000", [1 ..= 1_000_000], reload, "strfry events.maxNumTags";
        /// The longest value of a tag.
        max_tag_value_bytes: Bytes = "1024", [1 ..= 1 << 20], reload, "strfry events.maxTagValSize";
        /// Open subscriptions (REQ, and apart NEG-OPEN) of one connection.
        max_subs: Count = "200", [1 ..= 100_000], reload, "strfry maxSubsPerConnection, vguard limits.max_subs";
        /// Filters in one REQ or COUNT.
        max_filters: Count = "200", [1 ..= 100_000], reload, "strfry maxReqFilterSize, vguard limits.max_filters";
        /// The largest `limit` of a filter; a larger one is cut to it.
        max_filter_limit: Count = "500", [1 ..= 1_000_000], restart, "strfry maxFilterLimit";
        /// Tag names in one filter (`#p`, `#h`, …); more: `invalid: too many
        /// tags in filter`.
        max_filter_tags: Count = "3", [1 ..= 52], reload, "strfry, its filter of at most 3 tags";
        /// The longest `ids` of one filter; a longer one is refused whole,
        /// `invalid: at most … values of ids in one filter`, never cut (a cut
        /// filter answers another question). So are the lists below.
        max_filter_ids: Count = "1000", [1 ..= 1_000_000], reload, "new (strfry and vguard had none, the frame bounded a list): the app asks the welcomes of its groups by ids, at most 200 (Veydan-Space: GROUPS_MAX of the messenger), the communities at most 256 heads (MAX_HEADS of the communities)";
        /// The longest `authors` of one filter.
        max_filter_authors: Count = "4000", [1 ..= 1_000_000], reload, "new: the app asks the profiles and the presence of all its contacts in one filter, not cut, the differential run against the old stack 1 000; a frame of 256 KiB holds 3 900 keys at most, so the frame is the bound";
        /// The longest `kinds` of one filter.
        max_filter_kinds: Count = "64", [1 ..= 65_536], reload, "new: the app asks 2 kinds at most, the differential run against the old stack 3";
        /// The most values of one tag (`#p`, `#h`, `#d`, …) of one filter.
        max_filter_tag_values: Count = "4000", [1 ..= 1_000_000], reload, "new: VPush asks 500 a chunk, the app every group of a server in one `#h`, not cut, 16 `#d` of its relations; 3 900 group ids of 64 hex fill a frame";
        /// The lengths of all the lists of one filter multiplied (ids,
        /// authors, kinds and the values of each tag): what a filter can expand
        /// to where its lists are crossed (the presence of the network is
        /// looked up by author × kind × `d`); more: `invalid: at most …
        /// combinations …`.
        max_filter_product: Count = "10000", [1 ..= 1_000_000_000], reload, "new: the lists of one filter multiply; the app's largest is every group of a server × 2 kinds (#h with 9 and 20009)";
        /// The most events a COUNT counts.
        max_count_limit: Count = "1000000", [1 ..= 1_000_000_000], reload, "strfry maxFilterLimitCount";
        /// The longest subscription id (NIP-01: 64).
        max_sub_id_bytes: Bytes = "64", [1 ..= 1024], reload, "NIP-01; vguard took 256";
        /// The most events of one negentropy sync (NIP-77).
        max_sync_events: Count = "1000000", [1 ..= 1_000_000_000], reload, "strfry negentropy.maxSyncEvents";
        /// Open syncs (NEG-OPEN) of one connection of a client; one more is
        /// `NEG-ERR "error: too many syncs on this connection"`. A peer's are
        /// bounded by `LIMITS_MAX_SUBS`.
        max_syncs: Count = "16", [1 ..= 100_000], reload, "new: the app runs its syncs one after another, its outbox 8 at once";
        /// The items (an id and a time each, 40 bytes) the open syncs of one
        /// connection hold together; a sync that would pass it is answered
        /// `NEG-ERR "blocked: too many query results"`, and the app asks by a
        /// REQ instead.
        max_sync_items_per_conn: Count = "2000000", [1 ..= 1_000_000_000], reload, "new: two syncs of LIMITS_MAX_SYNC_EVENTS; the app's largest is a whole mailbox or every group, no cap of its own";
        /// The items the open syncs of every connection of this process hold
        /// together (about 40 bytes each); past it a new sync is answered so.
        max_sync_items: Count = "20000000", [1 ..= 1_000_000_000], reload, "new: about 800 MB";
        /// Of one event, the distinct values of the tags the contract asks by
        /// (`#p`, `#h`, `#d`, `#e`, `#c`, `#s`; spec/compat.md 5) that are
        /// indexed and published live, the first in its order. The event is
        /// stored whole all the same and found by its id and its author; the
        /// tags of other names are never indexed.
        max_indexed_tags: Count = "64", [1 ..= 100_000], restart, "new: each indexed value of an event is a publish and an index row; the app's events carry at most 6 such values, an operation of a group an `e` a parent";
        /// Events a minute one connection of a client signed in may write
        /// (open mode; a peer has no limit): refilled evenly, up to
        /// `LIMITS_EVENTS_BURST` at once; one over is `OK false
        /// "rate-limited: slow down"`, which the app sends again after 5, 15,
        /// 30 … seconds.
        events_per_min: PerMin = "600", [1 ..= 10_000_000], reload, "new: the app's outbox sends up to 100 due events a pass, 8 at once, an active user 30 to 50 a minute";
        /// Events one such connection may write at once.
        events_burst: Count = "600", [1 ..= 10_000_000], reload, "new: the announcement of a presence key is one wrap a contact at once";
        /// The same for a connection not signed in (open mode).
        anon_events_per_min: PerMin = "20", [1 ..= 10_000_000], reload, "new: those that write unsigned are the checks of the control centre, one event a connection";
        /// Events such a connection may write at once.
        anon_events_burst: Count = "20", [1 ..= 10_000_000], reload, "new: a connection not signed in is a cheap one; 60 at once from every new connection of an address was 600 a second";
        /// Events a minute of one signed-in key, every connection of it to
        /// this process together (the devices of one user), up to
        /// `LIMITS_KEY_EVENTS_BURST` at once.
        key_events_per_min: PerMin = "1200", [1 ..= 10_000_000], reload, "new: twice a connection's";
        /// Events one key may write at once.
        key_events_burst: Count = "1200", [1 ..= 10_000_000], reload, "new";
        /// Events a minute of every connection of a client from one address
        /// (an IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`),
        /// signed in or not, up to `LIMITS_ADDR_EVENTS_BURST` at once: what
        /// a new connection or a throwaway key adds is taken from it, so
        /// connecting again starts from what the address has left.
        addr_events_per_min: PerMin = "2400", [1 ..= 10_000_000], reload, "new: twenty users behind one address (NET_IP_MAX_CONNECTIONS), each 30 to 50 a minute, and one announcement of a presence key at once";
        /// Events one address may write at once.
        addr_events_burst: Count = "4000", [1 ..= 10_000_000], reload, "new: the announcement of a presence key to 3 900 contacts passes at once";
        /// The bytes of events of one address a minute, refilled evenly, up
        /// to `LIMITS_ADDR_EVENT_BURST_BYTES` at once.
        addr_event_rate_bytes: Bytes = "33554432", [1024 ..= 1 << 34], reload, "new: eight connections at LIMITS_EVENT_RATE_BYTES";
        /// The bytes one address may write at once.
        addr_event_burst_bytes: Bytes = "33554432", [1024 ..= 1 << 34], reload, "new";
        /// The bytes of events one connection of a client may write a minute,
        /// refilled evenly, up to `LIMITS_EVENT_BURST_BYTES` at once.
        event_rate_bytes: Bytes = "4194304", [1024 ..= 1 << 34], reload, "new: twenty photos (two wraps of 40 KB each) and the 16 pages of the relations (1.4 MB) a minute";
        /// The bytes one connection may write at once.
        event_burst_bytes: Bytes = "8388608", [1024 ..= 1 << 34], reload, "new";
        /// An event dated further ahead than this is refused.
        reject_newer_secs: Secs = "900", [0 ..= 31_536_000], reload, "strfry rejectEventsNewerThanSeconds";
        /// An event dated further back than this is refused (3 years: gift
        /// wraps are dated up to two days back).
        reject_older_secs: Secs = "94608000", [0 ..= 3_153_600_000], reload, "strfry rejectEventsOlderThanSeconds";
        /// An ephemeral event (kinds 20000–29999) older than this is refused.
        ephemeral_max_age_secs: Secs = "60", [0 ..= 86_400], reload, "strfry rejectEphemeralEventsOlderThanSeconds";
    }

    /// Signing in (NIP-42), and the questions that wait for it.
    section auth: Auth = "AUTH" {
        /// The names the relay answers under: the `relay` tag of an AUTH must
        /// name one, or a relay elsewhere could pass on our challenge. Needed.
        relay_hosts: List<Host> = "", [], reload, "vguard relay_hosts (strfry serviceUrl and the aliases)";
        /// A client gets its challenge as the connection opens (`true`), or, as
        /// the old stack did, only with its first question that needs the
        /// sign-in, after `VRELAY_AUTH_CHALLENGE_WAIT_MS` (`false`).
        challenge_at_open: Flag = "true", [], reload, "new (spec/compat.md 3); false is vguard's way";
        /// How far the `created_at` of an AUTH may be from now (3 days: the
        /// clock of many a phone is off by hours).
        clock_skew_secs: Secs = "259200", [1 ..= 31_536_000], reload, "vguard limits.auth_skew_secs";
        /// How long a question that needs a signed-in key waits before the
        /// relay sends a challenge.
        challenge_wait_ms: Millis = "2000", [0 ..= 60_000], reload, "vguard limits.challenge_wait_ms";
        /// How long such a question waits for the AUTH once a challenge is
        /// out; 0: it is refused at once.
        wait_ms: Millis = "5000", [0 ..= 60_000], reload, "vguard limits.auth_wait_ms";
        /// Frames of a client held while a question waits for its AUTH.
        max_held_frames: Count = "32", [1 ..= 4096], reload, "vguard MAX_HELD";
        /// The bytes of those frames; at least one largest frame.
        max_held_bytes: Bytes = "1048576", [1024 ..= 64 << 20], reload, "vguard MAX_HELD_BYTES";
        /// Challenges kept per connection.
        max_challenges: Count = "4", [1 ..= 64], reload, "vguard MAX_CHALLENGES";
    }

    /// The lists laid by the agent of the server: keys denied on every server of
    /// the network, groups closed on our relays.
    section policy: Policy = "POLICY" {
        /// The denied keys, one a line. Empty, or no file: nobody is denied.
        denied_keys_file: Opt<Path> = "", [], restart, "vguard denied_keys_file";
        /// The closed groups, one id a line. Empty, or no file: none is closed.
        denied_groups_file: Opt<Path> = "", [], restart, "vguard denied_groups_file";
        /// How often the files (and the members of `ACCESS`) are looked at for
        /// a change of their mtime.
        reread_secs: Secs = "60", [1 ..= 86_400], reload, "veydan-denied RELOAD_EVERY";
    }

    /// Who may use the relay: the access modes of vguard (open, team,
    /// channel), its members, admins and invites.
    section access: Access = "ACCESS" {
        /// `open`: anybody with the app key; `team`: the members only;
        /// `channel`: members write, guests read and write a few kinds.
        mode: AccessMode = "open", [], restart, "vguard access.mode (ACCESS_MODE of the kit)";
        /// The members, one key a line (64 hex, `#` comments). Needed unless open.
        members_file: Opt<Path> = "", [], restart, "vguard access.members_file";
        /// Always admitted; may call the admin endpoints.
        admins: List<PubKey> = "", [], reload, "vguard access.admins";
        /// The invites, JSON. Needed unless open.
        invites_file: Opt<Path> = "", [], restart, "vguard access.invites_file";
        /// At least 32 bytes of random: the HMAC key of the invite codes, its
        /// bytes as written so that codes made by vguard stay good. Needed
        /// unless open.
        secret: RawSecretFile = "", [], restart, "vguard access.secret_file (the kit's etc/access.key)";
        /// The address NIP-98 requests are signed for, without a trailing slash:
        /// `https://relay.example.org`. Needed unless open.
        public_url: Opt<BaseUrl> = "", [], restart, "vguard access.public_url";
        /// What a guest of a channel may write; empty: nothing (a read-only server).
        guest_kinds: List<EventKind> = "0,10002,10050,1059,1390,21390", [], reload, "vguard DEFAULT_GUEST_KINDS";
        /// The events a guest of a channel may write a minute, per connection.
        guest_events_per_min: PerMin = "30", [1 ..= 1_000_000], reload, "vguard access.guest_events_per_minute";
        /// Joins by invite a minute from one address.
        joins_per_min: PerMin = "10", [1 ..= 1_000_000], restart, "vguard JOINS_PER_MINUTE";
        /// Signed requests of the access API a minute, per address and per key.
        api_auth_per_min: PerMin = "60", [1 ..= 1_000_000], restart, "vguard AUTH_PER_MINUTE";
        /// The largest body of a request of the access API.
        api_body_bytes: Bytes = "16384", [256 ..= 1 << 20], restart, "vguard MAX_BODY";
        /// Addresses and keys counted at once by those rates; past this many a
        /// request waits for room.
        api_max_addresses: Count = "100000", [1 ..= 100_000_000], restart, "vguard MAX_ADDRESSES";
        /// How far the clock of a NIP-98 request may be off, either way.
        api_clock_skew_secs: Secs = "60", [1 ..= 3600], restart, "vguard nip98 WINDOW_SECS";
        /// Used NIP-98 events remembered at once (no replay); past this many a
        /// request is refused.
        api_max_remembered: Count = "100000", [1 ..= 100_000_000], restart, "vguard nip98 MAX_REMEMBERED";
        /// The longest Authorization header of the access API.
        api_max_header_bytes: Bytes = "16384", [256 ..= 1 << 20], restart, "vguard nip98 MAX_HEADER";
        /// An expired invite stays listed this long.
        invite_keep_days: Days = "30", [0 ..= 3650], restart, "vguard KEEP_EXPIRED_SECS";
        /// The most uses an admin may give one invite.
        invite_max_uses: Count = "10000", [1 ..= 100_000_000], restart, "vguard invites MAX_USES";
        /// The longest life an admin may give one invite.
        invite_max_days: Days = "365", [1 ..= 36_500], restart, "vguard invites MAX_DAYS";
        /// The longest label of an invite, in characters.
        invite_max_label_chars: Count = "100", [1 ..= 10_000], restart, "vguard invites MAX_LABEL";
    }

    /// Apache Cassandra: where the events are kept. The defaults are for one
    /// node on the same host.
    section store: Store = "STORE" {
        /// The nodes first contacted; the driver finds the others.
        nodes: List<HostPort> = "127.0.0.1:9042", [], restart, "new";
        /// The keyspace of vrelay.
        keyspace: Ident = "vrelay", [], restart, "new";
        /// Copies of each row in this datacenter (`VRELAY_STORE_LOCAL_DC`)
        /// when the keyspace is made (3 on a cluster of three), while
        /// `VRELAY_STORE_REPLICATION` is empty; given with it, the two must
        /// agree.
        replication_factor: Count = "1", [1 ..= 15], restart, "new";
        /// Copies of each row a datacenter, every datacenter of the cluster:
        /// `eu:1,us:1` (spec/cluster.md 1.1). Empty: this datacenter alone,
        /// `VRELAY_STORE_REPLICATION_FACTOR` copies. `migrate` makes the
        /// keyspace so and, when it is there, compares it and prints the
        /// `ALTER KEYSPACE` a difference needs; it never alters it.
        replication: DcFactors = "", [], restart, "new: spec/cluster.md 1.1, one datacenter a region";
        /// The consistency of writes: the OK of an event waits for it.
        write_consistency: Consistency = "local_quorum", [], restart, "new, to be measured";
        /// The consistency of reads; with writes at local_quorum, a read sees
        /// what was confirmed.
        read_consistency: Consistency = "local_quorum", [], restart, "new, to be measured";
        /// The name of this datacenter, as the nodes report it; a name no node
        /// reports stops the start, with the names they do.
        local_dc: Text = "dc1", [], restart, "the compose stack and the load tests (CASSANDRA_DC=dc1); Cassandra's own default is datacenter1";
        /// The user; empty: no password authentication.
        username: Text = "", [], restart, "new";
        /// The password of the user.
        password: SecretFile = "", [], restart, "new";
        /// One request to Cassandra.
        request_timeout_ms: Millis = "2000", [1 ..= 600_000], restart, "new, to be measured";
        /// The connection to a node.
        connect_timeout_ms: Millis = "5000", [1 ..= 600_000], restart, "new, to be measured";
        /// Connections to each node.
        pool_per_node: Count = "2", [1 ..= 64], restart, "new, to be measured";
        /// A request not answered in this is sent to the next node of its plan
        /// as well, and the first answer is taken (every statement of vrelay
        /// is idempotent); 0: never. Below the stalls of one slow node (a pause
        /// of its collector), above the usual answer at three copies.
        speculative_ms: Millis = "200", [0 ..= 600_000], restart, "new: a load test at RF 3 had p95 stalls of 1-2 s with no error";
        /// How many more nodes a request may be sent to that way.
        speculative_max: Count = "1", [1 ..= 8], restart, "new";
        /// The span of time one partition of a mailbox holds. Fixed once
        /// events are written: a change does not find the old partitions.
        mailbox_bucket_days: Days = "1", [1 ..= 30], restart, "new, to be measured";
        /// Rows a page of a read brings.
        page_size: Count = "500", [1 ..= 100_000], restart, "new, to be measured (strfry maxFilterLimit)";
        /// Rows of one key in one bucket before a writer spreads the key over
        /// twice as many partitions (a hot mailbox or channel); 0: never.
        shard_rows: Count = "0", [0 ..= 1_000_000_000], restart, "new, off until measured";
        /// The most partitions one key and bucket is spread over.
        max_shards: Count = "16", [1 ..= 1024], restart, "new, to be measured";
        /// Keys a writer counts the rows of at once; past it the counts start
        /// again (a hot key is soon counted up again).
        counted_keys: Count = "100000", [1 ..= 100_000_000], restart, "new, to be measured";
        /// Marks of the buckets of a key a writer remembers having written, so
        /// that it writes each once and not with every event; past it the
        /// older half is forgotten (and written again when it comes back).
        marks_remembered: Count = "200000", [1 ..= 100_000_000], restart, "new; vrelay-store tests/bench.rs: one statement a put less";
        /// How far after the clock of the writer a deletion (NIP-09) is
        /// written, so that a copy of the deleted event that the queue took
        /// before it (by the clock of NATS) stays deleted when it is written
        /// after it: above the skew of the clocks of the servers.
        delete_margin_ms: Millis = "60000", [1 ..= 86_400_000], restart, "new";
        /// The writer's puts and the relay's stored reads in flight at once
        /// follow the store (vrelay-store `limit.rs`): a call slower than
        /// this cuts their limit as a call the store did not answer does.
        /// Far above a healthy answer (milliseconds), below the request
        /// timeout.
        limit_latency_ms: Millis = "500", [1 ..= 600_000], restart, "new: in a load test a stalled node was hammered at the full concurrency until every request passed 2 s";
        /// What that limit grows by in a round of calls answered in time (a
        /// round: as many calls as the limit), back up to the concurrency.
        limit_step: Count = "1", [1 ..= 65_536], restart, "new: additive increase, as TCP's";
        /// The share of the limit kept at a cut, once a round: the store did
        /// not answer a call, or answered later than the latency above.
        limit_keep_percent: Count = "50", [1 ..= 99], restart, "new: multiplicative decrease, as TCP's";
        /// A cut of that limit needs this many late or unanswered calls in
        /// one round from different callers (the connections of the stored
        /// answers; every call of the writer is one of its own): one
        /// client's slow question does not cut the turns of everybody.
        limit_late_callers: Count = "4", [1 ..= 65_536], restart, "new: one slow caller does not cut the limit of all";
        /// Of the index rows of one event, those past this many bytes of its
        /// text written into them carry no text, and a read finds it by the id
        /// (`event`). The rows of the app's events all carry it: a wrap has
        /// one row, a post of a channel seven.
        index_body_bytes: Bytes = "1048576", [0 ..= 1 << 30], restart, "new: seven rows of the largest event (128 KB) fit";
        /// Rows the walks of one question read, every filter, page and try
        /// together, before it stops with what it found (a filter whose
        /// other conditions few rows meet).
        max_rows_scanned: Count = "50000", [1 ..= 1_000_000_000], restart, "new: a hundred times the largest answer";
        /// Statements one question (a REQ, a COUNT, a catch-up, the items of
        /// a sync) sends, every filter, page and try together; past it the
        /// question is refused `unsupported: …` (the walks of many keys over
        /// many empty days cost a statement each).
        max_statements: Count = "30000", [100 ..= 100_000_000], restart, "new: the app's largest, every group of a server (3 900 #h) over two kinds and the buckets of a month, is about 12 000";
        /// The bytes of text the walks of one question read, as above.
        max_read_bytes: Bytes = "134217728", [1_048_576 ..= 1 << 40], restart, "new: twice the largest answer of one filter (500 events of 128 KB)";
        /// Rows the walk of the items of one sync (NEG-OPEN) reads; past it
        /// the sync is refused `NEG-ERR`, never answered with a part of its
        /// items (the app asks by a REQ then).
        max_sync_rows_scanned: Count = "2000000", [1 ..= 1_000_000_000], restart, "new: twice LIMITS_MAX_SYNC_EVENTS";
        /// Point reads (ids, the replaceable events of authors) of one
        /// question in flight at once.
        point_reads: Count = "64", [1 ..= 65_536], restart, "new: the point reads of one REQ are bounded";
    }

    /// NATS JetStream: the write queue from `serve` to `write`, and the live
    /// bus of new events.
    section bus: Bus = "BUS" {
        /// The servers first contacted.
        servers: List<Url> = "nats://127.0.0.1:4222", [], restart, "new";
        /// The credentials (a .creds file of NATS); empty: none.
        credentials: SecretFile = "", [], restart, "new";
        /// The user of NATS when it asks a name and a password; empty: none.
        username: Text = "", [], restart, "new";
        /// The password of that user.
        password: SecretFile = "", [], restart, "new";
        /// The connection to a server.
        connect_timeout_ms: Millis = "5000", [1 ..= 600_000], restart, "new, to be measured";
        /// The live connection of `serve` lost: the first wait before it is made
        /// again (at once the first time), doubled up to the connect timeout.
        reconnect_first_ms: Millis = "100", [1 ..= 600_000], restart, "new: a NATS restarted is back in a second; the live side waited 5 s";
        /// The partitions of the write queue: events of one key go to one.
        /// They spread the queue over the streams and the writers; they keep
        /// no order. `migrate` refuses a change that would strand the jobs
        /// queued in a part.
        partitions: Count = "4", [1 ..= 4096], restart, "measured (vrelay-writer tests/bench.rs, submit_then_drain, spec/design.md 3): into one Cassandra 4 parts drained 30 000 events a second where 64 drained 18 000, at less than half the CPU of NATS";
        /// Jobs of one part handed out at once, to every writer together; each
        /// is acknowledged on its own.
        window: Count = "128", [1 ..= 65_536], restart, "measured (spec/design.md 3): 1 was the wall of a load test, 64 to 256 drain alike with Cassandra";
        /// The streams the parts are split over (part `n` in stream
        /// `n mod streams`), each with its own leader; 1: one stream named
        /// as below, more: `<stream>_<n>`. `migrate` refuses a change while
        /// jobs are queued.
        streams: Count = "1", [1 ..= 64], restart, "new; 2 or 4 cost NATS less even on one server (spec/design.md 3)";
        /// The stream of the write queue.
        stream: Ident = "VRELAY_WRITE", [], restart, "new";
        /// The subjects of the write queue: `<prefix>.<partition>`.
        queue_prefix: Subject = "vrelay.write", [], restart, "new";
        /// The durable consumer of `write`.
        consumer: Ident = "vrelay_write", [], restart, "new";
        /// The subjects of the live bus.
        live_prefix: Subject = "vrelay.live", [], restart, "new";
        /// The subjects of the writers' answers to a relay: `<prefix>.<relay>`.
        ack_prefix: Subject = "vrelay.ack", [], restart, "new";
        /// The replies of NATS to a program (JetStream's words, the jobs
        /// pulled, a lookup of presence) come to `<prefix>.<mode>.…`
        /// (`serve`, `write`, `migrate`, `import`), so a user of NATS may be
        /// let read the replies of its own mode only (spec/security.md 4.2).
        inbox_prefix: Subject = "_INBOX.vrelay", [], restart, "new: spec/cluster.md 3, change 8; the client's own was _INBOX";
        /// Live events and answers waiting for a relay slower than the bus; past
        /// them a live event is lost, counted, and the open subscriptions are
        /// asked of the store again.
        live_queue_events: Count = "65536", [1 ..= 10_000_000], restart, "new, to be measured";
        /// How long the id of a live event is remembered, so that its copies
        /// under its other keys are dropped (they come back to back).
        live_dedup_ms: Millis = "5000", [1 ..= 600_000], restart, "new: the longest an event is in flight (VRELAY_BUS_STORED_TIMEOUT_MS)";
        /// The connections to NATS send a ping this often; one not answered by
        /// the next makes the connection anew (a server gone without a word
        /// is found within two of these).
        ping_secs: Secs = "10", [1 ..= 3600], restart, "the client of NATS pings every 60 s; 10 s, so a dead server costs live delivery seconds, not minutes";
        /// The same event submitted twice within this is one job of the queue.
        dedup_window_secs: Secs = "120", [1 ..= 86_400], restart, "JetStream's default duplicate window";
        /// The longest a mark of a deleted event lives in the queue (an event
        /// kept for ever had one for ever: about 227 bytes each, and a queue
        /// full of them refuses every event); past it a copy of the event sent
        /// again would be stored again.
        gone_keep_days: Days = "400", [1 ..= 36_500], restart, "new: spec/tuning.md (gone marks with Nats-TTL never); the app sends an event again for an hour";
        /// Copies of the stream (1 to 5; 3 on a cluster of three).
        stream_replicas: Count = "1", [1 ..= 5], restart, "new";
        /// An event not written by then leaves the queue.
        stream_max_age_secs: Secs = "86400", [60 ..= 31_536_000], restart, "new, to be measured";
        /// The most bytes the queue holds, all its streams together (each of
        /// the `BUS_STREAMS` holds its share); past it a new event is refused.
        stream_max_bytes: Bytes64 = "1073741824", [1_048_576 ..= 1 << 50], restart, "new, to be measured; the total of all streams (four streams had asked NATS for four times this, and migrate failed with insufficient storage resources)";
        /// How long `write` has to confirm an event before it is delivered again.
        ack_wait_ms: Millis = "10000", [100 ..= 3_600_000], restart, "a job delivered as the leader of its consumer changed (a NATS of three restarted) came again only after this: ~2 000 events 30 s late (measured)";
        /// The most deliveries of one event to `write`.
        max_deliver: Count = "5", [1 ..= 1000], restart, "new, to be measured";
        /// How far the clocks of the servers of NATS may differ. A deletion
        /// whose targets are not all stored waits for the jobs queued before
        /// it in every part; of a part in another stream (another leader,
        /// another clock) by the time of the queue, up to this after it.
        clock_skew_ms: Millis = "500", [0 ..= 60_000], restart, "new: NTP keeps the servers of a cluster within milliseconds";
        /// How long `serve` tries to hand an event to the queue (again and
        /// again while the queue is not there: a new leader of its stream, a
        /// lost connection) before it answers `OK false "error: …"`. An event
        /// the queue took is never answered so: it waits for its writer's word.
        stored_timeout_ms: Millis = "8000", [100 ..= 60_000], restart, "the app waits 10 s for an OK; a new leader of a stream took 10 s in a load test";
        /// The first wait before a submit is tried again; doubled each time up
        /// to the one below, within the time above.
        submit_retry_first_ms: Millis = "50", [1 ..= 60_000], reload, "new: a leader of a stream is elected in seconds (measured: 10 s)";
        /// The longest wait between two tries of a submit.
        submit_retry_max_ms: Millis = "1000", [1 ..= 60_000], reload, "new";
        /// How long one try of a submit waits for the queue's word before the
        /// next (the same id: the queue keeps one job).
        submit_try_ms: Millis = "2000", [1 ..= 60_000], reload, "new: on a cluster of three a submit to a killed leader waited out the whole time";
        /// Events of one `serve` being handed to the queue at once (tries
        /// included); past it a new one is answered `OK false "error: …"` at
        /// once, so a queue away for long costs no memory.
        submit_waiting: Count = "20000", [1 ..= 10_000_000], reload, "new: ten seconds of 1 500 clients of a load test";
        /// How long an event the queue took waits for its writer's word (a
        /// writer behind, or its word lost with a connection): answered when
        /// the word comes, however late, and forgotten without an answer
        /// after this (a resend is then a new job).
        queued_wait_secs: Secs = "120", [1 ..= 86_400], reload, "new: the window of duplicates (VRELAY_BUS_DEDUP_WINDOW_SECS)";
    }

    /// Presence and focus: events kept in memory only, never stored.
    section presence: Presence = "PRESENCE" {
        /// The kinds kept in memory only.
        kinds: List<EventKind> = "30315,21059,20009,21390", [], restart, "the app's presence and focus (strfry kept the ephemeral ones 300 s)";
        /// How long such an event lives.
        lifetime_secs: Secs = "300", [1 ..= 86_400], restart, "strfry ephemeralEventsLifetimeSeconds";
        /// The most of them held at once; the oldest go first.
        max_entries: Count = "1000000", [1 ..= 1_000_000_000], restart, "new, to be measured";
        /// How long an ephemeral event (kinds 20000–29999) can still be asked
        /// for after it came; 0: live only.
        ephemeral_secs: Secs = "300", [0 ..= 86_400], restart, "strfry ephemeralEventsLifetimeSeconds (the old stack kept them queryable)";
        /// The shards of those memories, each behind a lock of its own.
        shards: Count = "256", [1 ..= 65_536], restart, "new, to be measured";
        /// Every relay of the network answers the last presence beat of a
        /// key at once, whichever relay took it: each beat taken is also
        /// kept in a stream of NATS in memory, the last of each address,
        /// and a question of presence by `authors` asks it (one request for
        /// all its authors). Off: each relay knows the beats it took.
        shared: Flag = "true", [], restart, "new: the old stack answered from its store; spec/design.md 1, \"Presence shared\"";
        /// The stream of NATS that keeps them (in memory).
        stream: Ident = "VRELAY_PRESENCE", [], restart, "new";
        /// Its subjects: `<prefix>.<pubkey>.<kind>.<d>`.
        subject_prefix: Subject = "vrelay.presence", [], restart, "new";
        /// Its copies (1 to 5): a beat lost with a server comes again in 30 s.
        stream_replicas: Count = "1", [1 ..= 5], restart, "new: presence is renewed every 30 s";
        /// The most bytes it holds; past them the oldest beats go. About
        /// 0.8 KB a user online (the beat and NATS's own).
        stream_max_bytes: Bytes64 = "134217728", [1_048_576 ..= 1 << 40], restart, "new: within the compose's NATS_JS_MAX_MEMORY (256M); 1.2 GB for a million users online";
        /// How long a question waits for it; past it the relay answers from
        /// its own memory.
        lookup_ms: Millis = "200", [1 ..= 60_000], restart, "new: a lookup is a millisecond on one server";
        /// The most subjects one lookup may match, every region's together;
        /// a question of more is asked in parts of that many at once.
        lookup_subjects: Count = "1024", [1 ..= 1_000_000], restart, "NATS's own bound of a multi_last: 1 100 matched were refused 413 Too Many Results (2.15.3)";
        /// The most addresses (authors × kinds × `d`) one question may look up
        /// there; a question of more is answered from this relay's memory
        /// alone (`presence_recall_broad`).
        recall_max_subjects: Count = "4000", [1 ..= 1_000_000], reload, "new: the app asks its contacts (at most LIMITS_MAX_FILTER_AUTHORS) × 1 kind × 1 d";
        /// The parts of one such lookup asked at once.
        recall_parallel: Count = "4", [1 ..= 1024], restart, "new";
        /// Lookups of the presence of the network in flight at once, this
        /// process; one more waits up to `PRESENCE_LOOKUP_MS`, then the
        /// relay answers from its own memory.
        recalls: Count = "64", [1 ..= 65_536], restart, "new: a lookup of 500 contacts is 4 ms of NATS (spec/design.md 1)";
    }

    /// The regions of a network of more than one (spec/cluster.md): each its
    /// own NATS, a JetStream domain, joined by a leaf link, and its own
    /// datacenter of Cassandra. The presence stream of a region sources the
    /// others', and the deletions of each reach the others by an outbox.
    /// An empty name is one region, as before: nothing of this is made.
    section region: Region = "REGION" {
        /// The name of this region, lower-case letters and digits, a letter
        /// first (`eu`). Then every name of its JetStream holds it, set for
        /// this region (spec/cluster.md 2.2): `BUS_QUEUE_PREFIX`,
        /// `BUS_ACK_PREFIX`, `PRESENCE_SUBJECT_PREFIX` and `REGION_OUT_PREFIX`
        /// as one of their tokens (`vrelay.eu.write`), `BUS_STREAM`,
        /// `PRESENCE_STREAM`, `REGION_OUT_STREAM` and `REGION_IN_STREAM`
        /// as their last part after `_`, in upper case (`VRELAY_WRITE_EU`);
        /// those of another region are the same with its name. Empty: one
        /// region.
        name: Text = "", [], restart, "new: spec/cluster.md 0 and 2.2";
        /// The other regions, `<name>` or `<name>:<domain>` (the JetStream
        /// domain of its NATS; its name when not given): their presence
        /// streams and their outboxes are sourced through `$JS.<domain>.API`.
        peers: List<Text> = "", [], restart, "new: spec/cluster.md 2.2, changes 5 and 6";
        /// The outbox of this region's deletions, a stream in file: each
        /// kind 5 its writers took, on `<REGION_OUT_PREFIX>.del`, and each id
        /// they deleted, on `<REGION_OUT_PREFIX>.gone.<id>` with the rest of
        /// its life. Every other region sources it.
        out_stream: Ident = "VRELAY_OUT", [], restart, "new: spec/cluster.md 2.2";
        /// The subjects of that outbox.
        out_prefix: Subject = "vrelay.out", [], restart, "new: spec/cluster.md 2.2";
        /// The inbox of this region: the outboxes of the other regions,
        /// sourced; its writers take what comes there.
        in_stream: Ident = "VRELAY_IN", [], restart, "new: spec/cluster.md 2.2";
        /// The durable consumer of the inbox, shared by the writers.
        in_consumer: Ident = "vrelay_in", [], restart, "new";
        /// How long the outbox and the inbox keep a deletion: longer than the
        /// longest a region may be away and come back with its data.
        max_age_secs: Secs = "1209600", [86_400 ..= 31_536_000], restart, "spec/cluster.md 2.2: 14 days, above the 10 days of gc_grace_seconds";
        /// The most bytes each of the outbox and the inbox holds. A full
        /// outbox refuses (the deletion is tried again); a full inbox drops
        /// its oldest.
        stream_max_bytes: Bytes64 = "268435456", [1_048_576 ..= 1 << 50], restart, "new: a kind 5 is rare, a gone notice is its id";
        /// The beat of a region (spec/cluster.md 2.6): every `serve` publishes
        /// one on `<prefix>.<REGION_NAME>` and hears those of the peers on its
        /// live connection. A region not heard for `REGION_SILENCE_MS` is a
        /// gap of that region: its live events do not reach this one. The
        /// datacenter of Cassandra of a peer is its name.
        beat_prefix: Subject = "vrelay.region", [], restart, "spec/cluster.md 2.6; the users of deploy/cluster/nats allow it";
        /// How often each `serve` publishes the beat.
        beat_ms: Millis = "1000", [10 ..= 60_000], restart, "spec/cluster.md 2.6";
        /// No beat of a peer for this long opens a gap of that region, begun
        /// at the last beat heard; its first beat after closes it, and every
        /// open subscription catches up from that region's datacenter. At
        /// least twice `REGION_BEAT_MS`.
        silence_ms: Millis = "3000", [20 ..= 600_000], restart, "spec/cluster.md 2.6: three beats";
        /// The senders of beats of one peer region a relay keeps, to see a
        /// beat of one of them lost (spec/cluster.md 2.6); past it the one
        /// heard longest ago is forgotten.
        max_senders: Count = "256", [1 ..= 100_000], restart, "new: far more serves than a region runs; a holder of the credential of serve beating under new names holds no more memory";
        /// For this long after a gap of a region closed, a stored answer
        /// (REQ) whose window reaches into the gap is also asked in that
        /// region's datacenter and merged: the copies of what it took during
        /// the gap may not be here yet (hints are still being replayed). 0:
        /// never.
        settle_secs: Secs = "600", [0 ..= 86_400], reload, "spec/cluster.md 2.6: a guess at the replay of a short cut, test T7 measures it";
        /// Rounds of the catch-up after a gap of a region, while that
        /// region's datacenter cannot be read (its Cassandra was what was
        /// down); past them it is given up, and what it would have found
        /// comes here by hints or repair.
        catchup_tries: Count = "12", [1 ..= 1000], reload, "new: with the waits below, six minutes";
        /// The first wait before such a round is tried again; doubled each
        /// time up to the one below.
        catchup_retry_first_ms: Millis = "1000", [1 ..= 600_000], reload, "new: spec/cluster.md 2.6 said the next beat";
        /// The longest wait between two rounds.
        catchup_retry_max_ms: Millis = "60000", [1 ..= 3_600_000], reload, "new: a Cassandra restarted is back in a minute";
        /// For this long from the first round of a catch-up, the wait
        /// between two rounds is at most `REGION_CATCHUP_RETRY_EARLY_MAX_MS`
        /// (the clients wait for what the cut kept from them), and the
        /// catch-up is not given up; after it the waits double up to
        /// `REGION_CATCHUP_RETRY_MAX_MS`.
        catchup_retry_early_secs: Secs = "300", [0 ..= 86_400], reload, "new: a load test: rounds that waited 16, 32, 60 s after a heal left the members of the groups without the events of the cut for minutes";
        /// The longest wait between two rounds within
        /// `REGION_CATCHUP_RETRY_EARLY_SECS`. A round that read anything is
        /// tried again after `REGION_CATCHUP_RETRY_FIRST_MS`.
        catchup_retry_early_max_ms: Millis = "5000", [1 ..= 600_000], reload, "new: a load test after a cut of 3 minutes";
        /// One read of a page in the other region's datacenter for the
        /// catch-up of its gap is given up past this; the question goes on
        /// from where it stopped in the next round. Out of the turns of this
        /// datacenter (`SUBS_READ_*`): a read across the ocean is slow by its
        /// round trips, not by this store's load.
        catchup_read_deadline_ms: Millis = "30000", [100 ..= 600_000], reload, "new: a load test: pages of the other datacenter after a heal took more than SUBS_READ_DEADLINE_MS (5 s) and every round died";
        /// One request to a node of the other region's datacenter (a page of
        /// the catch-up of its gap is several). `STORE_REQUEST_TIMEOUT_MS` is
        /// of this datacenter: across the ocean, to a store that takes the
        /// writes held during the gap, a request outlives it.
        read_timeout_ms: Millis = "10000", [1 ..= 600_000], restart, "new: two load tests after a cut of 3 minutes: a page of the other datacenter failed on the 2 s of STORE_REQUEST_TIMEOUT_MS and its round was made again";
        /// Questions of a round that fail one after another, no page read
        /// between them, after which the round stops (that datacenter does
        /// not answer now); a question that fails alone does not stop the
        /// others.
        catchup_round_fails: Count = "32", [1 ..= 1_000_000], reload, "new: half of SUBS_GAP_QUERIES";
        /// The most events the catch-up of a region gap sends one
        /// subscription (the newest); a cut longer than that is left to the
        /// next question of the client. Each filter is read up to this, not
        /// up to `LIMITS_MAX_FILTER_LIMIT` (that is for stored answers).
        catchup_max_events: Count = "5000", [1 ..= 10_000_000], reload, "new: a cut of minutes of one busy channel; measured: a member of a group of 50 had 2 600 events of the other region in a cut of 3 minutes";
        /// The most questions (a live key each) one round of the catch-up of a
        /// region asks of its datacenter; past it the rest are left to the
        /// next questions of the clients (`region_capped`).
        catchup_max_questions: Count = "200000", [1 ..= 100_000_000], reload, "new: the reads a cut asks of the other datacenter are bounded; 200 s at SUBS_GAP_QUERIES_PER_SEC";
        /// The wait from the first beat after a gap to its catch-up: the live
        /// events that were late with the beats (a slow link, not a cut) come
        /// first, are heard, and are not sent again.
        catchup_delay_ms: Millis = "1000", [0 ..= 600_000], reload, "new: measured: the false gaps before a cut sent 970 events twice";
        /// The trailing pass of a catch-up of a region (the same window read
        /// again, for what its writers stored after the first read and
        /// published live before the interest was back) runs this long after
        /// this relay's live subscriptions are held again, a beat of that
        /// region came after the first pass and its writers told they are
        /// done with what its relays took before it ended: for this relay's
        /// interest to cross the link. It runs anyway
        /// `REGION_CATCHUP_RETRY_MAX_MS` after the first pass.
        catchup_trail_ms: Millis = "2000", [0 ..= 600_000], reload, "new: a test of two regions, a restart of a NATS: the interest of the other region came back about a second after the link";
        /// A catch-up of a region that waits for its round is put off by each
        /// new gap or break of that region (`REGION_CATCHUP_DELAY_MS` again),
        /// at most this long from when it began to wait: a link that flaps is
        /// caught up in one round every so often, not one a blip, and not never.
        catchup_coalesce_max_ms: Millis = "5000", [0 ..= 600_000], reload, "new: twenty breaks of the link in 10 s are a few rounds, and a link that never stops flapping is still caught up";
        /// A REQ that makes this relay listen to a key it did not hear
        /// before is asked of this datacenter again this long after its
        /// answer, and what came since its question that neither the
        /// answer nor the live side gave is sent: the interest reaches the
        /// other regions half a round trip later, and an event one of them
        /// took meanwhile is heard by nobody here and may not have been
        /// copied here when the answer was read. Above the round trip and
        /// the copy of a row across. 0: never.
        second_look_ms: Millis = "1500", [0 ..= 600_000], reload, "new: an RTT of 82 ms between the regions of a load test, its writers' p95 under a second";
        /// The second looks that read the store at once, over every
        /// connection: past it a look waits for a place (each waits its
        /// `REGION_SECOND_LOOK_MS` first holding no place of its connection).
        second_looks: Count = "256", [1 ..= 65_536], restart, "new: as SUBS_READ_CONCURRENCY; a review: each held one of the eight answers of its connection";
    }

    /// The open subscriptions of one `serve`.
    section subs: Subs = "SUBS" {
        /// The shards of the index of the subscriptions, each behind a lock of
        /// its own.
        shards: Count = "1024", [1 ..= 65_536], restart, "measured: vrelay-subs tests/bench.rs, 661 000 changes a second at 1024";
        /// Questions to the store at once when the open subscriptions catch up
        /// after a gap of the live bus.
        gap_queries: Count = "64", [1 ..= 65_536], restart, "new, to be measured";
        /// Those questions a second, so a catch-up is spread over time.
        gap_queries_per_sec: PerSec = "1000", [1 ..= 10_000_000], reload, "new: 12 000 subscriptions of a load test in 12 s";
        /// How far before a gap a catch-up looks, by the time the queue took an
        /// event (by `created_at` where the store keeps no such time): the
        /// skew of the clocks and the time of an event between the queue and
        /// the live bus. The age of the oldest event of this relay still
        /// waiting for its writer's word is added.
        gap_margin_secs: Secs = "5", [1 ..= 86_400], reload, "new: the skew of NTP clocks and the path queue, writer, live bus are milliseconds; a backlog is added as measured";
        /// Kinds whose authors date them back: a catch-up reads them that much
        /// further back by `created_at`, and keeps those the queue took since
        /// the gap.
        gap_backdated_kinds: List<EventKind> = "1059", [], reload, "NIP-59 (gift wraps)";
        /// How far back those kinds are dated.
        gap_backdated_secs: Secs = "172800", [0 ..= 31_536_000], reload, "NIP-59: up to two days";
        /// What the catch-ups (and the stored answers and second looks then)
        /// sent each subscription is kept this long after the last catch-up,
        /// so a live copy that comes later (held by the client of a writer
        /// whose connection came back after the relay's) is not sent again.
        gap_caught_keep_secs: Secs = "60", [0 ..= 3_600], reload, "new: a restart of NATS under 400 clients: 43 group events sent twice, the catch-up's and the late live copy";
        /// How far back by `created_at` a catch-up reads every other kind
        /// (it keeps what the queue took since the gap): an event an app sends
        /// late with its first `created_at` (its outbox after an outage).
        gap_late_secs: Secs = "300", [0 ..= 86_400], reload, "new: a review: a group message resent late with its first created_at was missed by a catch-up that read from the gap's beginning by created_at; five minutes of rows a question";
        /// Ids of the live events heard lately, remembered so that a catch-up
        /// does not send again what a subscription had; past it the oldest go.
        gap_heard_max: Count = "1000000", [1 ..= 100_000_000], reload, "new: about 30 MB at most; 7 minutes of 1 500 clients of a load test";
        /// The most events a catch-up after a gap of the live bus sends one
        /// subscription, each filter read up to this (the newest); not
        /// `LIMITS_MAX_FILTER_LIMIT`, which is for stored answers.
        gap_max_events: Count = "5000", [1 ..= 10_000_000], reload, "new: a catch-up cut at 500 lost the older events of a busy group (measured)";
        /// Stored answers (REQ, COUNT, NEG-OPEN, a catch-up) read from the store
        /// at once, per relay. More wait for their turn, one connection after
        /// another: a question that waits is no failure.
        read_concurrency: Count = "256", [1 ..= 65_536], restart, "new: the reconnect storm of a load test, 12 000 questions at once, overran the store's 2 s";
        /// The fewest stored answers read at once when the store is slow or
        /// does not answer (`STORE_LIMIT_*`); the limit moves between this
        /// and the concurrency above.
        read_concurrency_floor: Count = "16", [1 ..= 65_536], restart, "new";
        /// Of them, at once for one connection: so one with 60 subscriptions
        /// does not hold the others back.
        reads_per_conn: Count = "4", [1 ..= 65_536], reload, "new";
        /// Of them, at once for every connection of one address (and the
        /// heavy ones apart, below): the many connections of one address
        /// queue behind each other, not before the other addresses.
        reads_per_addr: Count = "8", [1 ..= 65_536], reload, "new: twice a connection's; 128 connections × 4 reads took the 256 turns";
        /// The heavy reads at once of every connection of one address.
        heavy_reads_per_addr: Count = "2", [1 ..= 65_536], reload, "new: 20 connections of syncs on costly walks kept every heavy turn";
        /// The bits of an IPv6 address that make its net, the wider tier of
        /// the shares of an address (the keys, the bytes of the answers) and
        /// of the limits of the sockets (`NET_IP6_NET_*`): one site holds a
        /// /48 (RFC 6177) and as many /64 in it as it likes.
        net_prefix_bits: Count = "48", [1 ..= 128], reload, "new: a /48 is what a provider gives a site";
        /// A stored answer that waits this long for its turn of the store, or
        /// for room of the answers, is counted (`read_waited`,
        /// `answer_bytes_busy`) and waits on as long as its connection is open:
        /// the turns are a queue (a capacity test of a restart: a close `1013`
        /// here made every client come back and ask again, and the relay never
        /// caught up). A sync, and a read of the relay's own (a catch-up), is
        /// given up past it (`NEG-ERR`, the app asks by a REQ).
        read_wait_ms: Millis = "20000", [1 ..= 600_000], reload, "new: the app reconnects in 10 ± 3 s";
        /// Tries of a stored answer whose read failed (the store not reached,
        /// a request timeout) before the connection is closed that way.
        read_tries: Count = "3", [1 ..= 100], reload, "new: two slow reads in a row are survived; 4 × 10 s let one question hold a turn 40 s";
        /// The first wait before a read is tried again; doubled each time.
        read_retry_first_ms: Millis = "200", [1 ..= 60_000], reload, "new";
        /// One try of a stored answer is given up past this (counted as a
        /// try the store did not answer): no question holds a turn for long.
        read_deadline_ms: Millis = "5000", [1 ..= 600_000], reload, "new: a load test saw 2 s timeouts of the store under stress; two and a half times that, three tries within SUBS_READ_WAIT_MS";
        /// The heavy questions (a sync's items, a peer's COUNT, a REQ of more
        /// than `SUBS_HEAVY_IDS` ids) read at once, this process, apart from
        /// the turns above: they never hold the turns of the usual questions.
        heavy_reads: Count = "8", [1 ..= 65_536], restart, "new: heavy reads have their own turns";
        /// A filter of more ids than this is a heavy question.
        heavy_ids: Count = "200", [1 ..= 1_000_000], reload, "new: the app asks at most 200 (the welcomes of its groups), nostr-sdk 100 a sync";
        /// Stored answers (REQ, COUNT, a second look) of one connection in
        /// flight at once; one more waits for one of them to end, and the
        /// connection is not read meanwhile. An answer holds no memory while
        /// it waits for the one before it (`SUBS_ANSWER_BYTES*`).
        answers_per_conn: Count = "8", [1 ..= 65_536], reload, "new: the app sends 10 to 20 REQs at connect, answered one after another in their order; eight read ahead, the rest wait as frames";
        /// The stored answers made at once in the process (reading, holding
        /// room or sending): one waits for a place among them after its
        /// connection's, so a connection waits for one at a time and the
        /// connections take turns; until then a REQ costs its filters and a
        /// small task, not the answer.
        answers_live: Count = "4096", [1 ..= 1_000_000], restart, "new: a capacity test of a restart: 131 000 answers made at once, 5.75 KB each, 756 MB; 4 096 hold more than the room and the turns serve at once";
        /// The bytes of the events of stored answers read and not yet queued
        /// to their connections, every connection together, reserved before
        /// a page is read (`SUBS_ANSWER_PAGE_BYTES`) and given back as its
        /// events are queued. When it or a share of it is full an answer
        /// waits for room, the answers of one address in the order they came,
        /// as long as its connection is open; a holder that reads nothing
        /// (`SUBS_ANSWER_STUCK_MS`) is closed `1008 too slow` for it.
        answer_bytes: Bytes = "268435456", [1_048_576 ..= 1 << 40], restart, "new: the stored answers of all connections in flight are bounded";
        /// Of them, what one connection may hold.
        answer_conn_bytes: Bytes = "4194304", [65_536 ..= 1 << 40], reload, "new: four pages, one a read of SUBS_READS_PER_CONN; a client that does not read held 2 GB with 32 answers of 64 MB";
        /// Of them, what every connection of one address (an IPv4 address,
        /// an IPv6 prefix of `NET_IP6_PREFIX_BITS`) may hold together. An
        /// IPv4 address has no wider tier: this is its whole share.
        answer_addr_bytes: Bytes = "67108864", [65_536 ..= 1 << 40], reload, "new: a quarter of SUBS_ANSWER_BYTES, so four addresses at it leave the others room; 64 catch-ups behind one CGNAT at a page each at once (16 MiB let 16, and its holders were closed 20 a second for one another)";
        /// Of them, what one IPv6 prefix of `SUBS_NET_PREFIX_BITS` may hold
        /// (at least `SUBS_ANSWER_ADDR_BYTES`); IPv4 has no such tier.
        answer_net_bytes: Bytes = "134217728", [65_536 ..= 1 << 40], reload, "new: twice an address, half of SUBS_ANSWER_BYTES: the /64s of one /48 cannot take the room of every other";
        /// The bytes reserved before one page of an answer is read: the
        /// page holds at most this much text (one event at least).
        answer_page_bytes: Bytes = "1048576", [65_536 ..= 1 << 30], reload, "new: 500 events of the app (about 2 KB) in one page, eight of the largest";
        /// A page that may hold at most this (one event of a `limit` 1) is
        /// read without waiting for the room of the process, its
        /// connection's and address's share still counted: an empty or
        /// small answer never waits behind the room of others.
        answer_small_bytes: Bytes = "131072", [0 ..= 1 << 30], reload, "new: one largest event";
        /// Such small pages read at once, the process.
        answer_small_at_once: Count = "256", [1 ..= 65_536], reload, "new: SUBS_READ_CONCURRENCY; 32 MiB at most";
        /// Of every share of the room (a connection's, an address's, a net's,
        /// the process's) and of the small pages, the percent pages read ahead
        /// of their answer's turn may hold, a page of each left at least; the
        /// rest is for the answers whose turn it is, which alone send and give
        /// room back. 0: nothing is read ahead.
        answer_ahead_percent: Count = "50", [0 ..= 100], reload, "new: a capacity test of a restart: pages read ahead took all the room and every small page, one page was left to 19 000 answers in turn and none finished";
        /// The live frames held behind the stored answers on their way, the
        /// process: past it a subscription's are not held, and its answer asks
        /// the store again after its `EOSE` for what came meanwhile
        /// (`live_overflow`); each is also within `NET_CLIENT_QUEUE_*`.
        held_bytes: Bytes = "134217728", [1_048_576 ..= 1 << 40], reload, "new: a capacity test of a restart: 170 000 answers waiting, each holding the live frames of its subscription, took serve past its MemoryMax";
        /// The most events one stored answer sends, every filter together
        /// (each filter has its `limit` too); the same for what is asked
        /// again after the answer (a spill, the second look).
        answer_max_events: Count = "5000", [1 ..= 10_000_000], reload, "new: ten times the largest filter; the app sends one filter a REQ";
        /// A holder of room of the answers is taken for one that does not
        /// read, and closed `1008 too slow` for another that needs the room,
        /// when an answer of it has waited this long for room in the queue to
        /// its client while its socket took fewer than
        /// `SUBS_ANSWER_STUCK_BYTES`; looked at every sixteenth of it. A slow
        /// reader is the drain's (`NET_DRAIN_PER_MIB_SECS`), never this.
        answer_stuck_ms: Millis = "15000", [1_000 ..= 600_000], reload, "new: minutes of a slow reader are the drain's; this frees room early from one that reads nothing at all; 3 s of one window closed honest readers behind one address 20 a second in a test of two regions (a busy link, a busy relay, a loss on the way look the same for seconds); the app reconnects in 10 ± 3 s";
        /// What a socket may take in `SUBS_ANSWER_STUCK_MS` and still be one
        /// that reads nothing (a byte now and then is no reading).
        answer_stuck_bytes: Bytes = "16384", [1 ..= 1 << 30], reload, "new: 1.1 KB/s over 15 s, a third of the floor of the drain; a phone on EDGE (5 KB/s) takes 75 KB";
        /// A frame of a catch-up (of the live bus or of a region) waits this
        /// long for room to its client, and `NET_DRAIN_PER_MIB_SECS` more for
        /// each MiB of it; past it the client is closed `1008 too slow`,
        /// never waited for by the subscriptions after it.
        catchup_send_ms: Millis = "2000", [1 ..= 600_000], reload, "new: one subscriber that did not read held a question of a catch-up of a region and every subscription after it";
        /// Live keys (a key, a group, a tag value, an author, an id) one
        /// subscription of a client listens on; more: `CLOSED "error: too
        /// many keys in one question"`.
        max_keys_per_sub: Count = "5000", [1 ..= 100_000_000], reload, "new: one filter has at most LIMITS_MAX_FILTER_AUTHORS or LIMITS_MAX_FILTER_TAG_VALUES";
        /// Live keys the subscriptions of one connection of a client listen on
        /// together; a REQ past it: `CLOSED "error: too many keys on this
        /// connection"`. A peer (VPush watches up to 500 a subscription) has
        /// no such limit.
        max_keys_per_conn: Count = "40000", [1 ..= 100_000_000], reload, "new: the app listens on its contacts three times (profiles, inbox relays, presence) and its groups, each up to the 3 900 keys a frame holds: 15 600, and seven keys a channel followed";
        /// The same for a connection not signed in.
        max_keys_per_conn_unsigned: Count = "20000", [1 ..= 100_000_000], reload, "new: the app's REQs that need no sign-in may come before its AUTH: 15 600 at most";
        /// Live keys of every connection of a client from one address (an
        /// IPv4 address, an IPv6 prefix of `NET_IP6_PREFIX_BITS`) together;
        /// a REQ past it: `CLOSED "error: too many keys from this address"`.
        max_keys_per_addr: Count = "80000", [1 ..= 1_000_000_000], reload, "new: NET_IP_MAX_CONNECTIONS (20) of 4 000 keys, or five of the largest app; 50 addresses at it hold 4 M of SUBS_MAX_KEYS";
        /// The same for one IPv6 prefix of `SUBS_NET_PREFIX_BITS`.
        max_keys_per_net: Count = "400000", [1 ..= 1_000_000_000], reload, "new: five addresses at their share; twelve such prefixes hold SUBS_MAX_KEYS";
        /// Live keys a connection of a client may add a minute (a REQ, a
        /// replacement), refilled evenly up to `SUBS_KEY_CHURN_BURST`: a REQ
        /// past it waits (and the connection's frames with it), never
        /// refused.
        key_churn_per_min: PerMin = "60000", [1 ..= 1_000_000_000], reload, "new: a REQ of 4 000 values sent again in a loop was 10 000 changes of NATS a frame";
        /// The keys a connection may add at once: the app at connect.
        key_churn_burst: Count = "40000", [1 ..= 1_000_000_000], reload, "new: SUBS_MAX_KEYS_PER_CONN";
        /// Live keys every connection of one address may add a minute, and
        /// at once: what a new connection adds is taken from it.
        addr_key_churn_per_min: PerMin = "160000", [1 ..= 1_000_000_000], reload, "new: twice SUBS_MAX_KEYS_PER_ADDR; the reconnect of twenty phones behind one address at once";
        /// Distinct live keys this process listens on (a NATS subscription
        /// each); a REQ that would add keys past it closes its connection
        /// `1013 try again later`.
        max_keys: Count = "5000000", [1 ..= 1_000_000_000], reload, "new, to be measured in a load test";
    }

    /// The writer, `vrelay write`.
    section write: Write = "WRITE" {
        /// Jobs of the queue in hand at once, over all its parts.
        concurrency: Count = "256", [1 ..= 65_536], restart, "measured (spec/design.md 3): 256 drained a quarter faster than 64 into one Cassandra";
        /// The fewest jobs the writer keeps in flight when the store is slow
        /// or does not answer: the limit of the store (`STORE_LIMIT_*`) moves
        /// between this and the concurrency above.
        concurrency_floor: Count = "16", [1 ..= 65_536], restart, "new: room for the store to recover, and the drain of a part still going";
        /// The first wait after a failure of the store or the bus; doubled each
        /// time up to the one below.
        retry_first_ms: Millis = "50", [1 ..= 60_000], restart, "new, to be measured";
        /// The longest wait between two tries.
        retry_max_ms: Millis = "5000", [1 ..= 600_000], restart, "new, to be measured";
        /// At a stop, after its jobs ended: the most the answers and
        /// acknowledgements of the last jobs, and the jobs given back, take
        /// to go out. Within the stop time of the unit (`TimeoutStopSec=10`)
        /// with the jobs' own store calls (`STORE_REQUEST_TIMEOUT_MS`).
        stop_flush_ms: Millis = "2000", [1 ..= 60_000], restart, "new: a review; at every stop they were lost and the jobs came back after BUS_ACK_WAIT_MS";
    }

    /// `vrelay import` (a file of `strfry export`) and `vrelay export`. The
    /// puts of an import take the writer's limit of the store
    /// (`WRITE_CONCURRENCY`, `WRITE_CONCURRENCY_FLOOR`, `STORE_LIMIT_*`), its
    /// waits (`WRITE_RETRY_*`) and its tries (`BUS_MAX_DELIVER`).
    section import: Import = "IMPORT" {
        /// A line of progress to the log every this many events read (import)
        /// or written (export).
        progress_every: Count = "100000", [1 ..= 1_000_000_000], restart, "new";
    }

    /// How long the messages are kept.
    section retention: Retention = "RETENTION" {
        /// Days the kinds below are kept; 0: for ever; else at least 7 (a phone
        /// off for a week must not miss its messages).
        days: Days = "90", [0 ..= 36_500], restart, "RELAY_RETENTION_DAYS of the kit (run.sh)";
        /// The kinds it applies to: gift wraps and group events.
        kinds: List<EventKind> = "1059,9", [], restart, "the kit's retention.sh";
    }

    /// The relay information document (NIP-11).
    section info: Info = "INFO" {
        /// The name of the relay.
        name: Text = "", [], reload, "strfry relay.info.name (RELAY_NAME of the kit)";
        /// What it is.
        description: Text = "", [], reload, "strfry relay.info.description";
        /// The key of its admin.
        pubkey: Opt<PubKey> = "", [], reload, "strfry relay.info.pubkey";
        /// How to reach the admin.
        contact: Text = "", [], reload, "strfry relay.info.contact";
        /// The manifest of the network, answered at `/manifest.json` as it is;
        /// empty or no file: 404.
        manifest_file: Opt<Path> = "", [], reload, "nginx location = /manifest.json of the kit";
    }

    /// The control socket and the counters.
    section admin: Admin = "ADMIN" {
        /// Reserved: the directory of control sockets to come
        /// (`<dir>/serve.sock`, `<dir>/write.sock`); no code of this version
        /// opens one.
        control_dir: Path = "/run/vrelay", [], restart, "new";
        /// How often the counters go to the log; 0: never.
        metrics_secs: Secs = "300", [0 ..= 86_400], reload, "vguard log.metrics_secs";
        /// `vrelay serve` makes the tables and the stream at its start when they
        /// are missing. Off: many relays starting at once would race on the
        /// schema of Cassandra; `serve` waits for them instead.
        serve_migrates: Flag = "false", [], restart, "new";
        /// `vrelay write` makes them at its start: one writer brings up a new
        /// server with no step of its own.
        write_migrates: Flag = "true", [], restart, "new";
    }

    /// The statistics endpoint (spec/stats.md): numbers and sketches of the
    /// users for the agent of this server, on a loopback socket of its own.
    /// `vrelay serve` answers every path; `vrelay write` the load of its
    /// process alone (`/stats/v1/node`), on its own address (the kit gives
    /// it `127.0.0.1:7784`). Without the key of the network nothing about a
    /// user is kept or written: the endpoint tells the load and the counts of
    /// the moment, no sketch, no last seen.
    section stats: Stats = "STATS" {
        /// Where the endpoint listens, a loopback address; empty: no
        /// endpoint, and nothing of this section is done. Never behind nginx:
        /// plain HTTP, no token, the boundary is the loopback. An address
        /// that cannot be bound is told in the log and the relay runs on
        /// without it.
        listen: Opt<Addr> = "127.0.0.1:7783", [], restart, "new: spec/stats.md 1 (the default of the agent of the server)";
        /// The key of the network: 64 hex on one line, the same on every
        /// relay of the network, in a file 0600 of the vrelay user
        /// (`MESH_STATS_KEY` of the kit). Without it nothing about a user is
        /// counted or kept: no sketch, no last seen (503 `no_key`).
        key: HexKeyFile = "", [], restart, "new: spec/stats.md 2";
        /// The token every request of the endpoint carries (`Authorization:
        /// Bearer <token>`), at least 32 characters on one line, in a file the
        /// relay and the agent of the server read and no other user (the
        /// kit: 0640 root:vrelay-stats). Not set: every request is refused
        /// 401. Requests a browser sends (`Origin`, `Sec-Fetch-*`) are
        /// refused whatever they carry.
        token: SecretFile = "", [], restart, "new: a second security review, the endpoint was open to every local user and to a page in a browser of the host";
        /// The name of this process in the store: `[a-z0-9.-]`, at most 64;
        /// empty: the host name. Two processes of one cluster must not share
        /// it: each writes its own rows of the days.
        node: NodeName = "", [], restart, "new: spec/stats.md 7";
        /// How often the sketches of today are written to the store when they
        /// changed.
        flush_secs: Secs = "60", [10 ..= 600], restart, "new: spec/stats.md 7";
        /// How long a stored sketch of a day lives (its TTL): above the 30
        /// days the control centre merges, with room for a late read.
        day_keep_days: Days = "40", [35 ..= 400], restart, "new: spec/stats.md 7";
        /// A key still connected is written again this often (a crash leaves
        /// a time at most this old); a key that comes back within it is not
        /// written at its sign-in.
        last_seen_every_secs: Secs = "1800", [300 ..= 86_400], restart, "new: spec/stats.md 8";
        /// A key this process never wrote is written only when one of its
        /// connections has lived this long or asked or wrote something past
        /// its sign-in: a sign-in that does nothing else adds no row.
        last_seen_first_secs: Secs = "300", [0 ..= 3600], restart, "new: throwaway sign-ins are not written at the full rate of the writes; the app stays connected for minutes";
        /// Keys never written before that one address (an IPv4 address, an
        /// IPv6 prefix of `NET_IP6_PREFIX_BITS`) may have written a minute;
        /// one past it is not written and waits for a later sweep.
        last_seen_new_per_addr_per_min: PerMin = "30", [1 ..= 1_000_000], restart, "new: a new user is a rare event of an address; throwaway keys were 43 M rows a day";
        /// The most writes of last seen a second, this process.
        last_seen_writes_per_sec: PerSec = "500", [1 ..= 100_000], restart, "new: spec/stats.md 8, about 560 a second at a million keys";
        /// How long a stored last seen lives (its TTL).
        last_seen_keep_days: Days = "400", [30 ..= 3650], restart, "new: spec/stats.md 8; the accounts of the cloud show it for a yearly subscription (the rows of throwaway keys are bounded at the write: STATS_LAST_SEEN_FIRST_SECS, _NEW_PER_ADDR_PER_MIN)";
        /// How often the keys still connected are looked at for the write
        /// above; the writes over the limit of a second wait for the next
        /// look.
        last_seen_sweep_secs: Secs = "60", [1 ..= 3600], restart, "new: spec/stats.md 8, a sweep each minute";
        /// Writes of last seen waiting for their turn; past it the oldest is
        /// dropped (counted `last_seen_dropped`).
        last_seen_queue: Count = "100000", [1 ..= 10_000_000], restart, "new: spec/stats.md 8";
        /// Writes of last seen in flight at once.
        last_seen_concurrency: Count = "16", [1 ..= 1024], restart, "new, to be measured";
        /// Keys asked of the store in one read of last seen (`IN (…)`).
        last_seen_read_keys: Count = "100", [1 ..= 1000], restart, "new: spec/stats.md 8, parts of 100";
        /// The shards of the map of the keys connected, each behind a lock of
        /// its own.
        shards: Count = "64", [1 ..= 65_536], restart, "new, to be measured";
        /// Requests answered at once; one more is answered 429 `busy`.
        max_requests: Count = "4", [1 ..= 256], restart, "new: spec/stats.md 1";
        /// Sockets of the endpoint held at once, read or waiting; one more is
        /// closed unread.
        max_connections: Count = "16", [1 ..= 65_536], restart, "new: a second security review, a flood of sockets of a local user held the endpoint";
        /// The largest body of a request; larger is 413 `too_large`.
        max_body_bytes: Bytes = "131072", [1024 ..= 1 << 20], restart, "new: spec/stats.md 1, 128 KiB";
        /// The longest head of a request.
        max_head_bytes: Bytes = "8192", [1024 ..= 1 << 20], restart, "new: a request of the agent of the server is a few lines";
        /// A request (its head and body) is read within this, or the
        /// connection is closed.
        request_secs: Secs = "5", [1 ..= 300], restart, "new: the agent of the server waits 5 s for an answer";
        /// The window of `stored_p50_ms` and `stored_p95_ms` of
        /// `/stats/v1/node`: the time from an EVENT taken to its writer's
        /// stored answer, over this many last seconds.
        stored_window_secs: Secs = "60", [1 ..= 3600], restart, "new: spec/stats.md 12";
        /// At a clean stop the writes of last seen still waiting are written
        /// for this long at most (after the connections have closed).
        stop_ms: Millis = "1000", [0 ..= 60_000], restart, "new: within TimeoutStopSec with NET_SHUTDOWN_SECS";
    }

    /// The log.
    section log: Log = "LOG" {
        /// The least level written.
        level: LogLevel = "info", [], reload, "vguard log.level";
        /// `text` for the journal, `json` for a collector.
        format: LogFormat = "text", [], restart, "new";
        /// A warning that comes again and again (one an event, one a
        /// connection) is written at most once in this: the first with its
        /// details, then how many more came.
        quiet_secs: Secs = "10", [1 ..= 86_400], reload, "new: measured: 12 895 lines in 9 s for one cause";
    }
}
