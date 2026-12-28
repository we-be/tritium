# Changelog

Every release since the first, one line each. Release notes on GitHub are auto-generated
compare links, so this is the readable index of what a version actually changed — check it
before bisecting a behaviour change, and add a line when you tag.

Dates are tag dates. `gh release list --repo we-be/tritium` is the authoritative list;
`https://github.com/we-be/tritium/compare/vA...vB` shows any range in full.

## v0.18.x — the hub relays (2026-09-08)

- **v0.18.0** — **Relay through the hub.** A node marks what it sends the hub with
  `RELAY n addr…`, the peers it could not deliver to itself (held, or never reachable);
  the hub applies the write and sends the plain command on from its own pools. Nothing
  relays twice, stamps settle duplicates, and a hub older than this is sent plain writes,
  so the hub rolls first. Also a Prometheus text endpoint behind `METRICS_ADDRESS`
  (off by default, no auth — bind it to loopback or a private interface).
- **v0.18.1** — **Homebrew.** Every release attaches its own `tritium.rb` (version and
  checksums filled in by `make formula`), and the tap `we-be/homebrew-tritium` copies the
  latest one, so `brew install we-be/tritium/tritium` installs the current release.
- **v0.18.2** — **Code quality.** One flags package behind every tool: `-config` fills
  `-user` as well, a flag given wins, then the file, then the environment, and
  `tritium-load` and `tritium-monitor` read `$TRITIUM_PASSWORD` and reach a TLS node like
  the others. `OptionsFromEnv` dials a TLS node with a public certificate over TLS. The
  embedded store dispatches through a command table (`DEL` and `EXISTS` want a key, as a
  real server does), `STORE_MAX_MEMORY=64MB` reads, and the long functions in
  `tritium-msg`, `config` and `load` are split. No wire change; nothing to roll.
- **v0.18.3** — **`tritium-cli prefixes`**, the keyspace census: every node's keys by
  prefix and type, two SCAN walks per node. Increment 1 of the trust program
  (`docs/trust-plan.md`). CLI only; nothing to roll.
- **v0.18.4** — **Surfaces.** `SURFACE_<name>=<rights>` names a rights set in the
  `USER_` grammar, and a credential holds it as `@<name>` in place of inline clauses,
  or beside them; a surface names key prefixes, never another surface, so a name is
  one hop from the keys. Increment 2 of the trust program (`docs/trust-plan.md`).
  No behaviour change; nothing to roll.
- **v0.18.5** — **The policy in one place.** A connection speaks as a principal — `default`,
  `peer`, or a `USER_` held to its rights — and the command table says of every command
  whether it is a node's alone and what it does to which keys; one gate reads both. The
  separate peer-only list and the ACL's own command tables are gone. Increment 3 of the
  trust program. Same answers to every command; rolled to the fleet to prove it.
- **v0.18.6** — **Peers are principals.** `PEER_<name>=<password>:<rights>` is a node held to
  the keys its rights name: it authenticates by name, may replicate or forward a write only
  for those keys, and may relay nothing; `TRITIUM.NODES` still answers it, since a node
  joins through the view. The built-in `peer` is unchanged. Increment 4 of the trust
  program, the first with a behaviour: off until a `PEER_` line exists, so nothing rolled.
- **v0.18.7** — **A scoped peer is sent only its surface.** The other half of v0.18.6: a
  `PEER_<name>` says where it is on the connection it authenticated on, and from then on
  every key this node hands that address is checked against the same rights — the fan-out
  (a write outside them is not sent, a `DEL` naming keys on both sides is cut down to the
  ones it may hold), the resync that follows an attach, and the repair that replays what a
  held peer missed. A key it may not hold is not a key it missed, so nothing withheld is
  ever held or replayed, and the fleet's own event log stops at the surface.
  `tritium_peer_writes_withheld_total{peer=…}` counts what each peer did not get in full.
  Increment 5 of the trust program; off until a `PEER_` line exists, so nothing rolled.
  Also the fix that made this release urgent: `peers()` had swept every `PEER_` key through
  the v0.18.6 credential grammar, so the settings `PEER_ALLOW` and `PEER_PASSWORD` parsed as
  peers and **no peering node would start on v0.18.6** (`PEER_ALLOW: "…" is not r, w or rw`).
  Reserved names are skipped; upgrade straight past v0.18.6.
- **v0.18.8** (2026-10-08) — **A line is bounded.** A simple string, an error, an integer
  or the length header a bulk string or array declares is cut off past 64 KiB, the way a
  bulk length already was. Nothing bounded it before, so a connection that never sent the
  line's `\r\n` was buffered on the heap for as long as it kept typing, where
  `STORE_MAX_MEMORY` never sees it, and an unauthenticated one had the whole auth window to
  spend a node's memory: on a node with an internet port, anyone's. Roll it. The release
  also carries what had waited on main since v0.18.7:
  - **A scoped peer owns nothing.** A `PEER_<name>` is granted weight 0 whatever weight it
    gossips, so no write is forwarded to a guest that may not even hold the key;
    `tritium_peer_weight{peer=…}` publishes the grant. Also a nil dereference waiting since
    v0.18.0: `newCluster` started its loops before `s.cluster` held the cluster, so the
    first attach's fan-out could read it nil. The loops start after the assignment now.
  - **A scoped peer is never waited on.** A replica held to rights is fed from a queue from
    the moment it attaches, so a guest's bad link cannot slow a fleet write (unscoped SET
    p50 unchanged, 233µs → 222µs).
  - **A resync reads only the surface it is copying**: one `SCAN MATCH` per right instead of
    a walk of the whole keyspace filtered afterwards.
  - **A replica with no room is held, not written off.** A fan-out answered `-OOM` holds the
    replica like a transport failure, and a repair that OOMs keeps its keys for the next
    tick, where before a full node diverged from the fleet for good while SET answered OK.
  - **A turned-down initiation is kept** (`pkg/messenger`): when both sides open a session
    at once, the losing hello is remembered, so a replay of it dies on the ratchet instead
    of replacing the live session and stranding every message after it.
  The trust-program items are off until a `PEER_` line exists.
- **v0.18.9** (2026-11-16) — **A replica whose clock is behind is held, not written off.**
  A peer refuses a stamped write that runs past its own clock, and the sender used to log
  that refusal and drop it: no hold, no repair, the client's SET already answered OK, the
  replica diverged on that key for good. A node that boots without a real-time clock (the
  Pi Zero `make dist` builds for) took no stamped write until NTP set it and nothing healed
  the gap. The refusal now holds the replica and the repair lands the keys once the clocks
  agree. Roll it.
- **v0.18.10** (2026-11-22) — **A write made after a peer was detached reaches it when it
  returns.** Only a peer held at the moment of its detach kept a backlog, so every write
  made once it read as down reached nobody for it; back as the same incarnation (a laptop
  asleep, a link cut past 15 s) it was only gap-filled with NX, and on an external store,
  which keeps no stamps, an older value it still held stayed until the key's next write
  (#2). A detached peer's backlog now keeps noting writes until it spills at 10 000 keys,
  past which its return is a full overwriting copy. Roll it.
- **v0.18.11** (2026-12-04) — **One command can no longer end a node.** `ZRANGEBYSCORE …
  LIMIT -1 n` sliced with the negative offset inside the embedded store, whose goroutines
  sit outside the session's recover, so any signed-in client could take the process down.
  A negative offset is now an empty page, and a store connection recovers a panic so a
  command's bug costs that connection only. Also three Redis/Valkey answers the store got
  wrong: a SCAN MATCH pattern ending in `\` matches a literal `\` (#3), an option with no
  value is `ERR syntax error` (#4), and NaN is refused as a ZADD score or a range bound
  (#5). Roll it.
- **v0.18.12** (2026-12-07) — **Two ways to lose a key, closed.** A TTL of 9223372037
  seconds or more wrapped a `time.Duration` into the past, so `SET … EX`, `SETEX` or
  `EXPIRE` with it deleted the key at once (#8); and `ZREMRANGEBYSCORE` on a string key
  deleted the string (#12) — the sorted-set commands now answer `WRONGTYPE` there, as
  Valkey does. Also: `PX` is kept in milliseconds instead of rounded up to whole seconds
  (#10; a sub-second TTL replicates as `SET … PX`, which any node takes), and the rest of
  what the qwen-box hunt found unlike Valkey 9.2.1 — expiry error wording (#9), score
  formatting in `WITHSCORES` (#11), hex and out-of-range scores, SCAN TYPE/COUNT,
  SELECT, HELLO and `CLIENT SETNAME ""`, and EXPIRE's combined options (#13). A peer
  older than this refuses a replicated `EXPIRE` with two options until it rolls. Roll it.
- **v0.18.13** (2026-12-08) — **Commands are read in a third of the time.** `ReadCommand`
  parses a command straight into its strings instead of through the general reply
  decoder: a 5-argument `SET` costs 6 allocations and 96 B instead of 24 and 408, and
  reading 100 takes 21 µs instead of 58 (#14). It accepts and refuses exactly what the old
  path did — the old parser is the tests' reference. No wire change; rolling is optional.
- **v0.18.14** (2026-12-09) — **The memory limit holds when a write evicts its own key.**
  A `SET` overwriting the soonest-expiring key, or a `ZADD` to that set, could evict the
  key to make room and then charge the whole new entry, answering `+OK` with the store
  over `STORE_MAX_MEMORY` (#18). Such a write now answers OOM when it does not fit. No
  wire change.
- **v0.18.15** (2026-12-10) — **A rewritten TTL key no longer piles up heap items.** Each
  write with a TTL left the key's earlier expiry item in the heap until its time came, so
  a key rewritten once a second with a day's TTL held 86,400 items, uncounted by
  `STORE_MAX_MEMORY` (#19). The heap is compacted once it doubles; a TTL rewrite is also
  5-20% faster and allocates half the bytes. No wire change.
- **v0.18.16** (2026-12-14) — **A refused stamped write no longer blocks its own replay.**
  A `STAMPED` SET the embedded store refused (OOM, NX on a key that exists, a bad option)
  still marked the key's old value with the write's stamp, so when a full replica was
  held and repaired, the replay of that same write read as superseded and the replica
  kept the old value for good. Only a write that lands takes its stamp now. Also: a node's
  `Stop` (a reload, a shutdown) could wait forever on a connection accepted while it ran,
  such as a peer's pooled one; it now closes it. No wire change.
- **v0.18.17** (2026-12-21) — **A delete made during a reload stays deleted.** A node that
  restarts on the store it kept (an external store, as on a reload) met its peers as a
  newcomer and filled their gaps from its own copy, so a key a peer deleted while it was
  away was written back to that peer and from there to every node. Such a node now leaves
  a peer that started before it alone the first time it meets it, and that peer
  overwrites it as before. The embedded store was not affected: its tombstones refuse the
  older copy. No wire change.
- **v0.18.18** (2026-12-28) — **A mass expiry no longer stalls the store.** The embedded
  store's once-a-second sweep removed every expired key in one hold of its lock, so
  300,000 keys expiring together kept every client waiting 108 ms. It now takes 1,024 at
  a time and lets clients in between: the same wait is under 1 ms (#21). No wire change.

## v0.17.x — ownership weights and forwarding (2026-09-08)

- **v0.17.8** — a forwarded write costs one round trip: the owner answers with what it sent.
- **v0.17.7** — every connection's TCP keepalive is its own, spread over 30–60 s. The fleet's
  ~30 connections probing in step had been a 184-packet/10 ms burst against the cloud node's
  packet-rate allowance.
- **v0.17.5 / v0.17.6** — `tritium-msg status`: every session, last used, messages each way,
  unread waiting — and it does not take the state lock (every other verb does, and the
  bridge's `serve` holds it).
- **v0.17.4** — server/replica/memstore split by concern; forward-refusal step.
- **v0.17.3** — `tritium-cli where KEY`: every node's copy, with type, TTL and digest.
- **v0.17.2** — `CLIENT LIST`.
- **v0.17.1** — gossip stats.
- **v0.17.0** — **ELECTRONEGATIVITY.** Each node competes for a key with as many rendezvous
  points as its weight; **weight 0 never owns a key and is never leader**, which is what makes
  a cloud hub a pure replica rather than an owner by luck. Rides the gossip record; **absent
  reads as 1**, so a half-rolled fleet stays consistent. Also `Store` → `internal/replica`.

## v0.16.x — the WAN link learns to stay up (2026-09-08)

- **v0.16.4** — pooled gossip; `info`. **The end of a real liveness bug:** through v0.16.1 the
  machines wrote the hub off **38 times in six hours**. After 0.16.4, rate-limit drops and
  retransmits are zero and the LAN SET p50 went 30 ms → 7 ms. If plane latency ever regresses,
  check the version before anything else.
- **v0.16.3** — AUTH sent down a link as it is handed over; spares had been dying every 10 s on
  the spoke's auth deadline.
- **v0.16.2** — dead links dropped at once; dial-phase telemetry.
- **v0.16.1** — gossip liveness: a peer not heard from since the last round is dialled too, and
  a linked peer is never dialled by anyone else.
- **v0.16.0** — links are queue-fed, so no write waits on the WAN.

## v0.12 – v0.15 — the store, then the hardening (2026-09-07 → 09-08)

- **v0.15.0** — store TLS, per-command deadline, distinct peer password.
- **v0.14.3** — parser limits (512 MiB bulk, 2²⁰ array, depth 32).
- **v0.14.2** — `GET` on a zset is `WRONGTYPE`.
- **v0.14.1** — arm build fix.
- **v0.14.0** — security sweep and review: the threat model, invite procedure and lost-machine
  playbook in `docs/security-review.md`.
- **v0.13.0 / v0.13.1** — write stamps (hybrid clock, `STAMPED <n>`, 24 h tombstones, later
  write wins across a partition); benchmarks.
- **v0.12.0** — embedded store, `SCAN`, devices and groups, the event log, cloud peering with
  ACLs, key ownership.

## v0.1 – v0.11 — the first two days (2026-09-05 → 09-06)

- **v0.6 – v0.11.1** — resync on attach, replication via the peer's node, chaos and partition
  tests, held replicas, sync pipelining, the async knob, parked backlogs.
- **v0.1 – v0.5** — the RESP front end, client-side sealing, TLS, the peer credential, seed
  rejoin, `ask`/`serve`, the Double Ratchet, encrypted headers.

## Conventions

Zero dependencies is core to the project, so a release never adds one. `pkg/tritium` and the
six view types in `pkg/storage` are a contract (see `CONTRIBUTING.md`); everything under
`internal/` moves freely and needs no changelog line unless behaviour changed.

Rolling the fleet: bazzite → Air → cloud, waiting for replicas to come back between nodes. After
tagging, bump the pin in mubs `scripts/install-tritium.sh` and `scripts/provision-valence.sh`.
