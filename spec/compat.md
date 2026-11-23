# VRelay: the contract of compatibility

What VRelay must do exactly as the stack it replaces (nginx's relay site →
vguard 0.7.1 → strfry 1.1.3) does, because the apps already installed, VPush
and the checks of the control centre rely on it. Taken from the code of the
clients and of vguard. The differential run against the stack it replaces is
the judge: a behaviour that is not written here and that the run finds is
added here, not argued with.

Every number below is a default of `vrelay-config` (spec/config.md), not a
constant of the code.

## 1. The connection

- Address: `wss://<host>/?key=<key>`; the key also as the header `X-API-Key`.
  The app key gives the role *client*, the peer key the role *peer*; no key or
  another key: the handshake is refused with HTTP 401. In the access mode
  *channel* no key is asked. The query never reaches a log.
- A request without `Upgrade` behind the same gate answers the NIP-11 document
  (`Accept: application/nostr+json`): name, description, pubkey of the admin,
  `supported_nips`, `software`, `version`, `limitation`.
- The paths `/.well-known/veydan-access/v1/{info,join,me,members,invites}` and
  `/manifest.json` are answered before the gate (section 9).
- No permessage-deflate: no client asks for it.
- The relay pings every 55 s; a ping of the client is answered with a pong of
  the same payload (nostr-sdk sends a nonce and reconnects without its echo;
  the app sends `veydan-alive?`). A connection idle for 300 s is closed.
- A frame over 262 144 bytes: close 1009 `frame too large`. A binary frame of
  a client: `NOTICE "invalid: binary frames are not taken"`. A frame (or a
  message in fragments) begun and not whole within 60 s: close 1008 `too
  slow` (new; any byte keeps a connection from being idle). Frames queued
  for a client and not written within 300 s, and 300 s more for each MiB
  written meanwhile (3.5 KB/s; it was 120 s, 8.7 KB/s, which closed a phone on EDGE in its first sync): close 1008 `too slow` (new; a client that
  read a byte now and then held its answers for ever). So is a connection
  that holds the most of the room of the stored answers and does not read
  it when another needs that room, judged by the same 3.5 KB/s of what its socket took (section 5).
- The address of the client: the socket's, or the header of a trusted proxy
  (Cloudflare's ranges, our hubs by PROXY protocol). The limits per address
  never count a hub's or a peer's address as one client. A trusted proxy's
  header that does not read: HTTP 400; a trusted proxy elsewhere that names
  no client is counted as one address; a connection from loopback with no
  header (`vrelay probe`, the checks) is counted by no limit. An IPv6
  address is counted by its /64 (new); every /64 of one IPv6 /48 together
  holds at most 2 000 connections and 200 waiting turns of new WebSockets
  (new): one more is refused HTTP 503 as past the limit of an address, an
  honest address of a flooded /48 with it; IPv4 has no such tier. Peers and
  trusted proxies are exempt as from the limits of an address.
- The paths before the gate (section 9) count against the limits of their
  address as a WebSocket does: past them HTTP 503 (new). `/_access`, which
  nginx asks at each write of the media site, by its requests at once
  only, not by the rate: an upload must not spend the client's connections.

## 2. Messages

Client → relay: `EVENT`, `REQ`, `CLOSE`, `AUTH`, `COUNT`, `NEG-OPEN`,
`NEG-MSG`, `NEG-CLOSE`. Relay → client: `EVENT`, `EOSE`, `OK`, `CLOSED`,
`NOTICE`, `AUTH`, `COUNT`, `NEG-MSG`, `NEG-ERR`.

- Not an array with a string first, or a key twice in one JSON object:
  `NOTICE "invalid: …"`.
- A subscription id is 1..64 bytes. A REQ with an id that is open replaces it.
  A CLOSE of an unknown id is silent.

### OK

| Case | Answer |
|---|---|
| stored | `OK true ""` |
| the relay has it already | `OK true "duplicate: …"`: **true**, or the app sends again for an hour |
| id or signature wrong, too big, too many tags, a timestamp out of the window | `OK false "invalid: …"` |
| a frame longer than the largest event and its wrapping (131 072 + 1 024 bytes): not parsed (new) | `OK false "invalid: event too large: <bytes>"` when `id` is its first key (every client writes it so), else `NOTICE` with the same words |
| the key or the group is denied | `OK false "blocked: key denied"` / `"blocked: group denied"` |
| the mode of access refuses | `OK false "restricted: …"`, `"auth-required: …"`, `"rate-limited: slow down"` (section 9) |
| a client writes faster than its rate (new; every mode, a peer never): its connection, signed in or not, its key over its connections, its address over every connection of it, its bytes (`LIMITS_*EVENTS*`, `LIMITS_EVENT_*_BYTES`, `LIMITS_ADDR_*`; 600 at once and 600 a minute a connection signed in, 1 200 a key, 20 a connection not signed in, 4 000 at once and 2 400 a minute an address, 8 MiB at once and 4 MiB a minute a connection, 32 MiB an address; the bucket of a key and of an address outlives their connections until it is full again; looked at before the id and the signature are checked, so an event refused for its signature has spent one event of its connection and of its address) | `OK false "rate-limited: slow down"`; the app sends again after 5, 15, 30 … s |
| the queue not there for `BUS_STORED_TIMEOUT_MS` (no leader of its stream, no NATS), or too many waiting for it | `OK false "error: …"`; the app sends again, and the write is the same write |
| taken by the queue, its writer behind | no error: `OK true` when it is stored, however late (spec/design.md, 1 and 5); the app's own resend meanwhile waits for the same word (new: it was `duplicate:` at once) |
| sent again within the window of the queue (`BUS_DEDUP_WINDOW_SECS`, 120 s) when this relay waits for no job of it (its writer refused it, or another relay took it) | looked for in the store: there, `OK true "duplicate: …"`; a newer version of its address there, `OK false "replaced: …"`; else the word of that job is waited for `BUS_STORED_TIMEOUT_MS`, then `OK false "error: not stored in time, try again"` (new: it was `duplicate:`, true, and a refused event was never stored); past the window it is a new job |
| `serve` stopping | no new event is taken (`OK false "error: …"`, the app sends it again); the events in the queue get their OKs, within `NET_SHUTDOWN_SECS`, before the connections close 1001 (new) |

The app gives a message up after three answers that begin with `blocked:`,
`invalid:`, `restricted:`, `pow:` or `mute:`; anything else it sends again
(5, 15, 30, 60, 120 s, for an hour). After `auth-required:` it waits 10 s for
its sign-in and sends once more: a challenge must have been sent.

### CLOSED

- `auth-required:` – the app signs in and asks again.
- `restricted:` – the app shows "no access".
- `rate-limited:` – **never on a live subscription**: nostr-sdk marks it
  closed and does not ask again until it reconnects.
- `error: too many subscriptions on this connection` over 200 open; for a
  sync `NEG-ERR "error: too many syncs on this connection"`.
- `invalid: a question needs a filter`, `invalid: at most 200 filters in one
  question`.
- `error: too many keys in one question` (a client's subscription that
  listens on more than 5 000 live keys) and `error: too many keys on this
  connection` (its subscriptions together past 40 000), new: the app listens
  on its contacts three times and its groups, up to the 3 900 keys a frame
  holds each (20 000 before the connection signs in). `error: too many keys
  from this address` (new): the connections of one address (an IPv4
  address, an IPv6 /64) past 80 000 together, of one IPv6 /48 past 400 000.
  A REQ that adds keys faster than 60 000 a minute a connection (40 000 at
  once) or 160 000 an address waits, nothing refused. Past the keys of the
  process (5 000 000) the connection is closed `1013 try again later`.
- `restricted: COUNT is answered for peers only` (new, section 10).
- `restricted: a filter of kinds alone (no ids, authors, #p, #h, #d, #e, #c
  or #s) is for peers` (new, section 5); `NEG-ERR` with the same words.
- `restricted: presence is given by authors` (new): a filter that can give
  kind 30315 by `#d` with no `authors` (the `d` of presence is a name every
  user shares; the app asks by its contacts). A `#d` of another kind (a
  link code of 30078) passes.
- A sync past the items of its connection (2 000 000) or of the process:
  `NEG-ERR "blocked: too many query results"` (strfry's words of a sync too
  large), and the app asks by a REQ; more than 16 open on a connection:
  `NEG-ERR "error: too many syncs on this connection"`. A sync whose walk
  passes 2 000 000 rows: `NEG-ERR "unsupported: …"`, never a part of its
  items; one with no turn of the store in time: `NEG-ERR "error: the relay
  is busy, ask again later"` (new: its connection was closed `1013`). The
  app asks by a REQ either way.
- `invalid: at most 4000 values of authors in one filter` (of `ids`,
  `kinds`, `#p` …) and `invalid: at most 10000 combinations of ids, authors,
  kinds and tag values in one filter`: a list over its limit (section 5),
  the question refused whole (new); `NEG-ERR` with the same words for a
  sync.
- A stored answer that waits for its turn of the store waits as long as its
  connection is open: the REQ stays pending, no `1013` (new: past
  `SUBS_READ_WAIT_MS`, 20 s, its connection was closed `1013`; after a
  restart under 20 000 clients each close was a client that came back and
  asked everything again, and the relay never caught up).
- A store that cannot answer a stored answer (every try failed) closes the
  **connection** `1013 try again later`, never
  the subscription with `error:`: nostr-sdk removes a subscription closed
  `error:` and asks it again only at a reconnect, so it would stay dead on a
  live connection; a closed connection comes back in 10 ± 3 s and asks all.
  A shape the tables do not serve is `CLOSED "unsupported: …"` as before;
  so is a question that would cost the store more than 30 000 statements or
  128 MiB of text, every filter and try together (new; the app's largest,
  every group of a server, is about 12 000). A try is given up at 5 s, three
  tries (were 10 s, four).
- A stored answer that finds no room of the answers (`SUBS_ANSWER_BYTES` or
  the share of its connection, address or IPv6 net) waits for it, the
  answers of one address in the order they came, and goes on as the ones
  before it give it back: the REQ stays pending, the connection open, no
  `1013` (new: it was closed `1013` after `SUBS_READ_WAIT_MS`, and
  a holder that the relay judged slow in one window of 3 s was closed
  `1008 too slow` for it; 800 clients behind one address came back to ask
  everything again). Only a connection that reads nothing (an answer of it
  waited 15 s for room in its queue while its socket took less than 16 KiB)
  is closed `1008 too slow` for another.

### NOTICE

Kept rare: the checks of the control centre fail a probe on any NOTICE, and
its direct-message sender counts a NOTICE before its OK as a failure.

## 3. Signing in (NIP-42)

- The clients sign in only when the relay sends `["AUTH", <challenge>]`.
  VRelay sends one on every connection of a client at once (16 random bytes,
  hex); up to 4 challenges of a connection are remembered, each good once.
- The AUTH is kind 22242, id and signature right, `created_at` within 3 days
  of now, a `challenge` tag of this connection, a `relay` tag whose scheme is
  ws or wss and whose host is one of the relay's names (the path and the
  query, which holds the app key, are not compared). Refusals:
  `OK false "invalid: <why>"` with vguard's words (`an AUTH is of kind 22242`,
  `the id or the signature does not check`, `created_at is too far from now`,
  `no challenge tag`, `not the challenge of this connection`, `no relay tag`,
  `the relay tag names another relay`).
- A denied key: `OK false "restricted: key denied"`. A second key on one
  connection: `OK false "restricted: this connection is signed in with another
  key"`.
- **The wait.** A question that needs the sign-in and comes before it is held
  up to 5 s, with every frame after it, in order (at most 32 frames, 1 MiB);
  the AUTH alone goes ahead. Then the held frames are answered as if they had
  come after it. A connection waits once. Without this a new device's
  NEG-OPEN is refused, it falls back to a REQ and gets 500 events of its
  history.
- A peer does not sign in and reads everything.

## 4. Who reads what

Every filter of a question must pass; the strongest refusal answers.

- Full `ids` (64 hex, lowercase): passes.
- A filter that can give kind 1059 or 21059 (or names no kinds) must have a
  `#p` whose every value is the signed-in key: else `restricted: gift wraps
  (kind 1059, 21059, or no kinds) are given by #p of the key you signed in
  with` / `auth-required: gift wraps are given to the key that signed in` /
  `restricted: gift wraps are given to their own key only`.
- A filter that can give kind 9 or 20009 must have a `#h` with no empty value:
  else `restricted: events of groups (kind 9, 20009, or no kinds) are given by
  #h`.
- Denied authors and closed groups are taken out of the filters; a question
  left with nothing is answered `EOSE` (a COUNT with 0) at once; a NEG-OPEN of
  closed groups only: `NEG-ERR "restricted: group denied"`. Events of denied
  keys and closed groups are never handed out.

## 5. Questions

- One filter per REQ is what every client sends; up to 200 are taken, the
  same filter twice asked once (new), and an event goes once in a REQ
  whatever filter gives it; a REQ sends at most 5 000 stored events, every
  filter together (new: 200 filters of 500 each were 100 000).
- A connection has 8 stored answers in flight (were 32); the next REQ waits
  for one to end, refused never, and the frames after it are read and
  answered meanwhile (new: they waited behind it, and a connection whose
  socket ended meanwhile was not seen to end). A connection that ends, for
  any reason, ends its answers at once and gives back what they held. A REQ
  that asks nothing stored (`limit 0` in every filter) has its `EOSE` at once,
  before the stored answers of its connection still on their way (new). Pages
  read ahead of their answer's turn hold at most half of every share of the
  room (`SUBS_ANSWER_AHEAD_PERCENT`), the rest is for the answers whose turn it
  is (new: after a restart they took it all and no answer finished). An answer's place
  ends with its `EOSE` (new: the second look after it holds none). Its
  answers go out in the order asked, each read a page at a time within the
  room of its connection (4 MiB), its address (64 MiB; an IPv6 /48 128 MiB)
  and the process (256 MiB).
- A REQ that replaces an open id stops the answer of the one before (new):
  no event of the old filter and no second `EOSE` come under the id after
  it.
- Tags asked: `#p`, `#h`, `#d`, `#e`, `#c`, `#s`. Several tags in one filter
  are ANDed; several values of one tag are ORed.
- The lists of one filter (new; the old stack had none but the frame): at
  most 1 000 `ids`, 4 000 `authors`, 64 `kinds`, 4 000 values of one tag (a
  frame of 256 KiB holds 3 900 keys of 64 hex: the frame is the bound),
  and 10 000 for their lengths multiplied. A filter over one is refused
  whole, never cut. The largest the clients send: `ids` 200
  (welcomes) and 256 (heads of a community), `authors` every contact of the
  app in one filter (profiles, inbox relays, presence: not chunked), 1 000 in
  the differential run, `#h` every group of a server in one filter (not chunked),
  500 of VPush, `#p` 500 of VPush, `#d` 16, kinds 3; two lists crossed:
  every group of a server × the 2 kinds of a group (9, 20009).
- With `limit`: the newest N, `created_at` descending (ties by id); `until`
  and `since` inclusive; `limit 0`: nothing stored, the live ones only. No
  more than 500 stored events per filter whatever the `limit` says.
- After the stored events `EOSE`, then the live ones.
- The shapes the clients send, each of which must be fast: section 2 of
  spec/design.md lists them with the table that serves each.
- A shape with no key at all (kinds alone, or a tag of another name alone:
  `#t`) is for a peer only: a client's is `CLOSED "restricted: a filter of
  kinds alone …"`, but one that asks nothing stored (`limit 0`, the probe's
  `{"kinds":[0],"limit":0}`) is answered `EOSE` and listens on nothing.
- Only those six tags are indexed and published live (new): a tag of
  another name is checked on the rows of a filter that names a key (the
  recorded `{"kinds":[1],"authors":[…],"#t":[…]}`), and of one event at
  most 64 values of the six are indexed (the first in its order; the event
  is stored whole and found by its id and its author all the same). A
  live subscription matches an event on all its tags: one past those 64 can
  come live (by its author, say) to a subscription whose REQ would not find
  it stored. Accepted: the apps tag an event a few times.

## 6. Events

- Limits: 131 072 bytes, 2 000 tags, 1 024 bytes a tag value; `created_at` no
  more than 900 s ahead and no more than 3 years back; an ephemeral one no
  older than 60 s.
- Regular: stored once. Replaceable (0, 3, 10000–19999): the newest of a key
  and a kind stays. Addressable (30000–39999): the newest of a key, a kind and
  a `d`. At equal `created_at` the lower id stays (NIP-01). An older one that
  comes later is answered as strfry answers it (pinned by the recorded
  answers of the old stack).
- Ephemeral (20000–29999): handed to the live subscribers, never stored.
- NIP-09: kind 5 deletes the events its `e` tags name when their author is the
  author of the kind 5; a stranger's is stored and deletes nothing.
- NIP-40: an event past its `expiration` is refused, and a stored one is no
  more handed out once past it.
- Kinds 1059 and 9 are kept 90 days (the server's setting; 0: for ever). One
  that is older than that when it comes is answered `OK true` and goes at
  once (its term is spent); `vrelay import` leaves it out.
- A replaceable or addressable version older than one that expired
  (NIP-40) is `OK false "replaced: …"` (new; strfry until its cleaner ran):
  the expired one is handed out no more, and what is older stays out.
- Kinds 30315 (presence, focus), 21059, 20009 and 21390 live in memory and on
  the bus only; a late subscriber gets the last 30315 of each key it asks,
  until its `expiration`, exactly as if it were stored, on whichever relay
  of the network it asks (spec/design.md, 1, "Presence shared").

## 7. NIP-77

`NEG-OPEN` is of four parts (`invalid: NEG-OPEN is ["NEG-OPEN", <id>,
<filter>, <message>]` otherwise); the filter passes section 4 and waits for
the sign-in as a REQ does. Frames of a client up to 60 000 bytes, of the relay
up to the frame limit. `NEG-ERR` or 4 s of silence make the app fall back to a
REQ: a sync must answer within that.

## 8. Peers: VPush and the checks

- VPush connects with the peer key, does not sign in, and asks `kinds [1059],
  #p [≤500]` and `kinds [9], #h [≤500]` with `since` and no `limit`, a
  subscription per chunk, all of them closed and asked again every hour. It
  wants `EOSE` for each.
- The checks of the control centre: `kinds [30078], #d [...], limit 0` until `EOSE`; an event
  of kind 30078 with an `expiration` written to one relay is read by `ids` on
  another within 20 s.
- `vguard probe` (now `vrelay probe`): `["REQ","…",{"kinds":[0],"limit":0}]`
  until `EOSE`.

## 9. The modes of access

open, team, channel; members, admins, invites, guests and the HTTP API are
those of Veydan-Guard, spec/vguard.md, "Access modes" and "The access API",
word for word: the same paths, bodies, error names, limits (10 joins a minute
per address, 60 requests a minute per address and key, 16 KiB a body), the
same codes of invites (`vi1.<id>.<mac>`), the same files (`members.txt`,
`invites.json`), the same texts. An address of IPv6 is counted by its /64 in
those limits too; before them, a request counts against the limits of its
address as a connection does (section 1), and nginx's zone of the relay
limits these paths as well (10 a second, a burst of 20: never below the
API's own):

- `auth-required: this server is for its members`
- `restricted: not a member of this server; ask its admin for an invite`
- `restricted: not a member of this server`
- `auth-required: sign in to write on this server`
- `restricted: on this server only its authors write`
- `restricted: a guest writes to the authors of this server only`
- `restricted: a guest writes its own profile and relay lists only`
- `rate-limited: slow down` (30 events a minute of a guest, per connection)

## 10. What is not kept

- The limit of 20 connections per address for the users of a hub and of one
  carrier: the address of a hub's client is known now.
- strfry's router and timers: the relays of one network share one store.
- The texts of strfry's own notices about negentropy the app looks for when a
  relay does not know NIP-77: VRelay knows it.
- COUNT for clients, search, NIP-70, proof of work: no client uses them. COUNT
  is answered for a peer; a client's is `CLOSED "restricted: COUNT is
  answered for peers only"` (the recorded `count.*` cases differ there by
  design).
