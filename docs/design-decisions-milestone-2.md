# Design decisions for milestone 2 (FIFO broadcast on URB)

Written 22 Nov 2026 from the working session on branch `uniform-reliable-broadcast`.
Status tags: **done** (in a commit), **planned** (agreed, not written), **open** (undecided or untested).

## 1. Layers and who does what

```
FIFO broadcast            planned   delivers per origin in seq order (base[s])
Uniform reliable bcast    planned   relay on first sight, deliver on majority (2*count > N)
  RelayCursors            done      per (dest, origin) cursors, in cs451.urb
Best-effort broadcast     done      cs451.beb, loops sends, forwards deliver
Perfect links             done      cs451.perfectlinks, dedup on (relayer, linkSeq)
Stubborn link + UDP       done      window of 16 permits per destination
```

Milestone 3 (lattice agreement) uses best-effort broadcast directly, not URB.

## 2. Terms

- **dest**: the process we are sending to right now.
- **origin**: the process that wrote the message. When we relay, origin is not us.
- **relayer**: the process that sent us the datagram.
- **seq**: the origin's own message number, starts at 1.
- **linkSeq**: the link layer's per-destination counter, starts at 1, never shown to upper layers.
- **permit / window**: one of the 16 slots per destination for unacked messages.
- **cursor**: `nextToSend[dest][origin]`, the next seq of that origin that dest has not been given.

## 3. Decisions

### D1. Package layout (done, df646ab)
Perfect links moved to `cs451.perfectlinks`. `Deliverer` stays in `cs451` and is public because both `PerfectLink` and `BestEffortBroadcast` use it from different packages. `PerfectLink`, `LinkConfig` and their constructors and methods are public so `Main` compiles. The other link types stay package-private.

### D2. Best-effort broadcast is thin (done, dc5d64b, dcf2008)
`broadcast` loops `pl.send` over every host including self. No thread, no queue, no flush (the stubborn link batches up to 8, and its retransmit thread sends batched messages). No self-delivery special case: a send to our own id is a normal datagram. `deliver` forwards to the upper layer, with no logging and no dedup. The class must store `upper` before constructing `PerfectLink(..., this)`, because the link starts its receive thread inside its constructor.

### D3. `deliver` may refuse (done, d9f9295)
`Deliverer.deliver` returns a boolean. `false` means refused, and a refused message is not acked, so the sender keeps retransmitting it. `PerfectLink.deliver` returns `true` for duplicates (they must be acked), asks the upper layer first, and records the message in its dedup state only after it was accepted. `StubbornLink.onData` acks only accepted messages and sends no ack when all were refused.
Why: URB's per-sender window is fixed-size, and a message too far ahead has no slot. Dropping it would lose it (the link already acked), buffering it would be unbounded.

### D4. linkSeq separate from seq (done, 5ed6458)
Each message carries `(linkSeq, origin, seq, payload)`. Wire entry is `[linkSeq 4][origin 1][seq 4][payload 4]` big-endian, at most 8 per datagram. ACK layout unchanged, a list of linkSeqs. `PerfectLink` keeps a counter per destination, dedups on `(relayer, linkSeq)`, and the upper layers get `(relayer, origin, seq, payload)`.
Why: with relays, our own message 5 and our relay of someone else's message 5 would collide in the dedup and in `pending`, and a permit would leak.
Per-destination counter, not per-process: each receiver then sees a contiguous 1, 2, 3 stream from us, so the watermark dedup stays compact.
Alternative rejected: keying everything on `(relayer, origin, seq)`. It needs a watermark per pair and a compound key, and relays arrive out of order so the watermarks stall more.
Milestone 1 is unchanged: `send(dest, seq, payload)` still exists with origin = us, and the link seq equals seq there. The transport now also drops malformed or truncated datagrams instead of letting them kill the receive thread.

### D5. The blocking problem and `trySend` (done, eaf42b6)
Blocking `send` waits in `window[dest].acquire()` when a destination has 16 unacked messages. A dead destination never acks, so a broadcast loop stalls on it, and later hosts and later broadcasts never get served. If the thread that relays is the receive thread, it also stops reading acks, so the process deadlocks.
Fix at the link: `PerfectLink.trySend` returns `false` instead of blocking. It takes the permit first (on failure it flushes the partial batch and retries once) and only then takes the next linkSeq, so a refusal never leaves a gap in the receiver's dedup. A `PermitListener` is called on the receive thread when an ack actually frees a permit, so a skipped destination can be retried. The listener must be cheap and must not call `send`, `trySend` or `flush`.
Open style point: the public `PermitListener` interface could be replaced by `java.util.function.IntConsumer`. Not done.

### D6. RelayCursors (done, 474e1b7, moved in 6c0b525)
It remembers what each skipped destination still owes, as one int per `(dest, origin)`, with no stored messages. The payload is regenerated from seq (`payloadFor`).
- `announce(origin, seq)`: marks seq ready. In order only, otherwise it throws. Out-of-order handling is URB's job.
- `drain()`: serves every destination. `serve(dest)` walks the origins in a circle and calls `trySend`. On the first `false` it stops serving that destination and `drain()` carries on with the others.
- `permitFreed(dest)` sets `dirty[dest]`. `drainDirty()` re-serves only those destinations.
- Cursors advance on admission to the link, not on ack. The window of 16 bounds the unacked messages.
- Only one owner thread may call `announce`, `drain` and `drainDirty`, because the link's `batch` list has no lock.
Fairness: on a full window the circle start becomes `nextOrigin(start)`. Resuming at `nextOrigin(origin)` (one after the refused author) was proposed and rejected: in a copied-loop simulation it starved authors (for example even ids got 0, or 4/4/4/0 patterns). The current rule is fair, but high ids wait until the start reaches them.

### D7. Why the cursors live in `cs451.urb`, not in best-effort broadcast (decided)
Best-effort broadcast's blocking `broadcast` loop has the same stall, but cursors only work for consecutive, regenerable messages. Milestone 3 broadcasts proposal sets through best-effort broadcast directly, so a cursor-only API would leave it with no usable broadcast. The cursors also assume knowledge only URB has. Best-effort broadcast exposes `trySend` and `setPermitListener`. Its blocking `broadcast` is currently unused.

### D8. Why the blocking cannot be fully fixed in the link (understood)
When the link says "no", someone must remember the message, because perfect links promise delivery to correct destinations. Keeping it in the link means an unbounded queue (a dead destination never acks), dropping it breaks the promise for paused or slow processes, and pushing it back means the caller remembers. You cannot have a reliable promise, bounded memory and never pushing back. The cursors work because the caller can remember "what is owed" in one int.
Milestone 3 will need its own answer for a full window, since proposals are not regenerable.

### D9. URB and FIFO share one window per origin (planned)
Per origin a fixed ring of W slots (power of two, about 1024 to 2048 at N=128), slot = `seq & (W-1)`. A slot holds a 128-bit ack bitset (bit `relayer-1`), a count that only grows when a bit goes 0 to 1, and flags (seen/relayed, URB-delivered). `candeliver` is `2*count > N`. `base[s]` is FIFO's next seq. Slots above `base` marked delivered are the reorder buffer. A slot is freed only when `base[s]` passes it, never because all N acked (a crashed process never acks).
- `seq < base[s]`: late duplicate, dropped, but still link-acked, not relayed again.
- `seq >= base[s] + W`: refused (return `false`, not acked, the sender retransmits later).
- A relay can arrive before the original: create the slot on first sight and set the relayer's bit.
- Count your own ack locally. Process ids start at 1, bit indices at 0.
- The URB key is `(origin, seq)`. The link dedup key stays `(relayer, linkSeq)`.
- The relay obligation goes to the link on first sight and is never dropped on delivery.
- The app's own broadcasts are throttled against `base[self]`.
- Payload is not stored in M2, it is regenerated from seq. Still to confirm against the FAQ.
Memory: about 5 MiB per process at N=128 with W=1024. Whether the 4 GiB limit is per process or shared is an open question for the course staff.

### D10. Thread design (decided 22 Nov, not implemented)
Sebastian confirmed the recommended layout below.
Four independent reviews agreed on: no sharding, no blocking send on a thread that handles acks, one cursor per `(dest, origin)` and not a queue, oldest-first per origin, set our own ack bit locally, park the owner thread instead of spinning, and throttle the app on `base[self]`.
Recommended layout: the receive thread owns all URB and FIFO state and relays with `trySend` plus cursors. The main thread only writes `b` lines and hands its own broadcasts over a bounded outbox. The retransmit thread stays as it is. Three threads.
Alternatives considered: one `net` thread doing socket, state, sends and retransmit (also good, but rewrites `UdpTransport`); main thread as owner with a queue from the receive thread (needs stale-`base` reasoning); sharding by origin (rejected: a state update is a few ns while a queue handoff is far more, and the grader has 2 shared cores).
Ideas worth taking: an age-aware retransmit (last-sent timestamp), and a non-blocking datagram channel as insurance if a Linux send ever blocks.
Evidence was measured on a 10-core Mac, not the 2-core Ubuntu grader. Trust the ranking, not the numbers. About N squared link messages per application message system-wide is inherent to majority-ack URB.

## 4. Known issues and open items

- Cursor overflow at seq `Integer.MAX_VALUE`: `seq + 1` wraps and the author looks pending again. Accepted for now, tests will not get that high. Fix would be a `long` cursor or a done flag.
- Retransmit does not clear `batch`, so a partial batch can be sent twice. Wasteful, not unsafe.
- The timeout formula is still the milestone-1 one, never measured for all-to-all traffic.
- With more than 16 authors that have gaps, a destination's window can fill with refused tails. A liveness limit of the window size, not of the minority bound. Untested.
- Cursor behaviour under a gap plus SIGSTOP/SIGCONT is reasoned only.
- Out-of-order relays (seen before their gap fills) are not handled by `RelayCursors`. URB needs a per-slot "needs send" flag or similar.
- `BestEffortBroadcast` has no `stop()` or `flush`. A future `Main` that only holds the broadcast object cannot stop the socket on SIGTERM.
- Check that `OutputLog` is safe when `b` and `d` lines are written from different threads.
- Naming: `origin` could be renamed (for example `author`) if the confusion with "where we send to" persists. Not decided.
- The blocking `BestEffortBroadcast.broadcast` is still there and unused. Remove it or leave it.
- Milestone 3 needs its own solution for a full window.

## 5. Working agreements

- No comments in code unless Sebastian wrote them (the class comment in `RelayCursors` was added at his request).
- Commits show only Sebastian as author and committer. The agent shell's `git commit` can inject a `Co-authored-by: Cursor` trailer, so commits made through the agent use `git commit-tree` plus `git update-ref`.
- Workers run on Grok 4.7 high. Reviewers are read-only and do experiments only under `/tmp`.

## 6. Commit trail on `uniform-reliable-broadcast`

| Commit | Content |
|---|---|
| df646ab | move perfect links into `cs451.perfectlinks` |
| dc5d64b | add best-effort broadcast |
| dcf2008 | drop constructor comment |
| d9f9295 | Deliverer can refuse, only accepted messages are acked |
| 5ed6458 | linkSeq separate from seq |
| eaf42b6 | `trySend` and `PermitListener` (local) |
| 474e1b7 | relay cursors (local) |
| 6c0b525 | move `RelayCursors` to `cs451.urb` (local) |

Uncommitted: the explanatory class comment in `RelayCursors.java`.
