# Design decisions for milestone 2 (FIFO broadcast on URB)

First written 22 Nov 2026, rewritten 30 Nov 2026 after the switch from `RelayCursors` to a send queue.
Branch: `uniform-reliable-broadcast`. The earlier cursor-based design is kept for reference on branch `RelayCursors`.
Status tags: **done** (in a commit), **planned** (agreed, not written), **open** (undecided or untested), **superseded** (replaced, kept for the reasoning).

## 1. Layers and who does what

```
Application (Main)        planned   broadcast loop, writes "b" and "d" lines
FifoDeliverer             done      callback interface, URB -> application: deliver(origin, seq)
FIFO + URB (one class)    done      cs451.urb.UniformReliableBroadcast, not yet tested end to end
Best-effort broadcast     done      cs451.beb, loops sends, forwards deliver
Perfect links             done      cs451.perfectlinks, dedup on (relayer, linkSeq)
Stubborn link + UDP       done      window of 16 permits and a FIFO queue per destination
```

Stack in words: FIFO-URB -> BEB -> perfect links -> stubborn link -> UDP.
FIFO and URB are one class on purpose (D9). Milestone 3 (lattice agreement) uses best-effort broadcast directly, not URB.

## 2. Terms

- **dest**: the process we are sending to right now.
- **origin**: the process that wrote the message. When we relay, origin is not us.
- **relayer**: the process that sent us the datagram.
- **seq**: the origin's own message number, starts at 1. It is also the FIFO sequence number (book Algorithm 3.12: `lsn` / `sn`).
- **linkSeq**: the link layer's per-destination counter, starts at 1, never shown to upper layers.
- **permit / window**: one of the 16 slots per destination for unacked messages.
- **queue**: per destination FIFO of messages that did not get a permit yet.
- **base[o]**: next seq of origin `o` that may be delivered (book: `next[s]`).
- **ack set**: for one `(origin, seq)`, the set of processes whose copy of the message reached us. A relayed copy is the URB ack; there is no separate ack message. This is different from the link ack (a type-1 packet saying "received linkSeq N").

## 3. Decisions

### D1. Package layout (done, df646ab)
Perfect links moved to `cs451.perfectlinks`. `Deliverer` stays in `cs451` and is public because both `PerfectLink` and `BestEffortBroadcast` use it from different packages. `PerfectLink`, `LinkConfig` and their constructors and methods are public so `Main` compiles. The other link types stay package-private.

### D2. Best-effort broadcast is thin (done, dc5d64b, dcf2008)
`broadcast` loops `pl.send` over every host including self. No thread, no queue, no flush (the stubborn link batches up to 8, and its retransmit thread sends batched messages). No self-delivery special case: a send to our own id is a normal datagram. `deliver` forwards to the upper layer, with no logging and no dedup. The class must store `upper` before constructing `PerfectLink(..., this)`, because the link starts its receive thread inside its constructor.
`broadcast` no longer declares `throws InterruptedException` since sends never block (D5).

### D3. `deliver` may refuse (done, d9f9295)
`Deliverer.deliver` returns a boolean. `false` means refused, and a refused message is not acked, so the sender keeps retransmitting it. `PerfectLink.deliver` returns `true` for duplicates (they must be acked), asks the upper layer first, and records the message in its dedup state only after it was accepted. `StubbornLink.onData` acks only accepted messages and sends no ack when all were refused.
Why: the URB window per origin is bounded, and a message too far ahead has no entry. Dropping it would lose it (the link already acked), buffering it would be unbounded. The only way to say "not now" is to not ack, and the link is the layer that acks, so the link has to ask the upper layer first.
Open: if the receiver ever stored everything, this change could be dropped and `deliver` could return `void` again, at the price of unbounded receiver memory.

### D4. linkSeq separate from seq (done, 5ed6458)
Each message carries `(linkSeq, origin, seq, payload)`. Wire entry is `[linkSeq 4][origin 1][seq 4][payload 4]` big-endian, at most 8 per datagram. ACK layout unchanged, a list of linkSeqs. `PerfectLink` keeps a counter per destination, dedups on `(relayer, linkSeq)`, and the upper layers get `(relayer, origin, seq, payload)`.
Why: with relays, our own message 5 and our relay of someone else's message 5 would collide in the dedup and in `pending`, and a permit would leak.
Per-destination counter, not per-process: each receiver then sees a contiguous 1, 2, 3 stream from us, so the watermark dedup stays compact.
Alternative rejected: keying everything on `(relayer, origin, seq)`. It needs a watermark per pair and a compound key, and relays arrive out of order so the watermarks stall more.
Milestone 1 is unchanged: `send(dest, seq, payload)` still exists with origin = us, and the link seq equals seq there. The transport also drops malformed or truncated datagrams instead of letting them kill the receive thread.

### D5. Never block on a full window: per-destination queue (done, 4fd1a2e)
Problem: the old `send` waited in `window[dest].acquire()` when a destination had 16 unacked messages. A dead destination never acks, so a broadcast loop stalled on it and later hosts never got served. If the thread that relays is the receive thread, it also stops reading acks and deadlocks.
Decision (taken after a TA reported that simply storing the messages was enough): `StubbornLink` keeps an `ArrayDeque<Message>` and a lock per destination.
- `send`: under the destination's lock, if the queue is empty and `tryAcquire` succeeds, admit the message as before (into `pending` before it hits the wire, then into `batch`). Otherwise append to the queue. A non-empty queue is never bypassed, so order is kept.
- When a message is queued because no permit is free and the queue was empty, the partial batch is flushed first (batched messages hold permits). This is a latency optimisation, not required for correctness, because the retransmit thread sends everything in `pending`.
- `onAck`: release the permits of the acked linkSeqs, then drain the queue under the lock and flush.
- `linkSeq` is still assigned in `PerfectLink.send` in call order, so a live receiver still sees a contiguous stream.
- The retransmit thread reads `pending` without the lock, as before. The `Semaphore` is kept.
- `PerfectLink.send` and `BestEffortBroadcast.broadcast` lost their `throws InterruptedException`.
Consequence accepted: the queue is unbounded. A dead or paused destination's queue grows with everything sent to it. Our own broadcasts are throttled by URB (D9), so a live destination's queue stays small. Milestone 1 style runs with a huge `m` and a producer faster than the network would let the queue grow; not measured.
Rejected alternative: caller-side cursors, see D6. A compact primitive-array chunk queue (about 9 bytes per entry instead of about 40) is the planned optimisation if memory ever matters.

### D6. RelayCursors and trySend (superseded, kept on branch `RelayCursors`)
The first answer to D5 was `PerfectLink.trySend` (non-blocking, returns `false`), a `PermitListener` callback when an ack frees a permit, and `cs451.urb.RelayCursors`: one int `nextToSend[dest][origin]` per pair, payload regenerated from seq, round-robin over origins, skipping destinations whose window is full.
Why it was dropped: it only works for consecutive, regenerable messages, requires relays to be announced strictly in order per origin (out-of-order relays needed a second mechanism), needs a single owner thread, and adds a third structure next to the window and the slots. Storing the messages is simpler and also works when payloads cannot be regenerated.
Research summary (open-source and literature, 30 Nov): a per-destination cursor is what Raft (`nextIndex`), JGroups unicast credits and Totem do, so the cursor design was sound. A per-slot "sent-to" set was rejected because a crashed process never gets its bit and the slot could never be freed. Relaying out-of-order messages immediately with a retry flag was rejected because far-ahead messages take link permits and are refused by the receiver.
Commits there: eaf42b6 (`trySend`, `PermitListener`), 474e1b7, 6c0b525 (cursors), d2fd0f1 (notes).

### D7. Why the problem could not be solved purely in the link (understood)
When the link says "no", someone must remember the message, because perfect links promise delivery to correct destinations. Keeping it in the link means an unbounded queue (a dead destination never acks), dropping it breaks the promise for paused or slow processes, and pushing it back means the caller remembers. You cannot have a reliable promise, bounded memory and never pushing back. D5 chooses the unbounded queue and bounds the producer instead.

### D8. FIFO callback upward: `FifoDeliverer` (done, c3c93f4)
`cs451.urb.FifoDeliverer` has one method `void deliver(int origin, int seq)`. `Main` will implement it to write the `d` line.
Why an interface: `OutputLog` is package-private in `cs451`, so the `cs451.urb` package cannot call it, and URB should not know how a delivery is recorded.
Why not reuse `Deliverer`: it has `(relayer, origin, seq, payload)` and returns a boolean because lower layers can refuse. At the top there is no relayer, no payload (milestone 2 output lines have none) and nothing to refuse, so reuse would mean filler arguments. Reusing it remains an acceptable shortcut if one file fewer is wanted.

### D9. FIFO and URB in one class, one map per origin (done, c3c93f4)
Class: `cs451.urb.UniformReliableBroadcast implements Deliverer`, built on top of `BestEffortBroadcast`.
State per origin `o`: `HashMap<Integer, BitSet>` from seq to the ack set (bit index = process id), and `int[] base`, starting at 1. `WINDOW = 1024`.
- `deliver(relayer, origin, seq, payload)` (receive thread, never blocks): `seq < base[origin]` returns `true` (late duplicate, link acks it, nothing else); `seq - base[origin] >= WINDOW` returns `false` (refused, not acked, sender retries); otherwise `accept` and return `true`. The subtraction form avoids int overflow near `Integer.MAX_VALUE`.
- `accept`: if no entry exists for `(origin, seq)` this is first sight: create the `BitSet`, set our own bit, relay once with `beb.broadcast(origin, seq, payload)`. An existing entry means "already relayed", so there is no relayed flag. Then set the relayer's bit and run `deliverInOrder(origin)`.
- `deliverInOrder` (book Algorithm 3.12): while the entry at `base[origin]` exists and has a majority (`2 * cardinality > n`), remove the entry, increment `base[origin]`, call `upper.deliver(origin, seq)`. If anything advanced, `notifyAll()`. Entries above a gap keep their bits and wait.
- Entry removal and `base++` happen together under the lock, so a late copy lands in `seq < base` and is acked without a second relay. The relay obligation is therefore never lost: base only advances past messages for which an entry, and so a relay, existed.
- A relay can arrive before the original from the origin: the entry is created on first sight either way.
- Our own bit is set locally. The datagram we send to ourselves comes back later with `relayer == myId`, and setting the same bit twice does nothing.
- `broadcast(seq, payload)` (main thread) waits on the URB monitor while `seq - base[myId] >= WINDOW`, then runs `accept(myId, myId, ...)`. So URB, not `Main`, throttles our own broadcasts. `Main` can keep the plain loop `seq++; log.sent(seq); urb.broadcast(seq, seq)`.
- The constructor holds the lock for its whole body and creates `BestEffortBroadcast` last, because the receive thread starts inside the BEB/link constructors and may call `deliver` before `beb` is assigned.
Why one class: the window rule uses `base`, FIFO owns `base`, and the entries URB uses to count relays are the same entries FIFO delivers from. Splitting would need accessors in both directions. FIFO itself is one small loop. A later split is mechanical: move `deliverInOrder` and add a callback.
Earlier plan, replaced: a ring of 1024 slots per origin with two longs for a 128-bit ack bitset, a count, and RELAYED / URB_DELIVERED flags, slot = `seq & (W-1)`, cleared when `base` passed. It saved memory (about 21 bytes per slot, about 3 MiB at N=128) but needed slot clearing before a blocked broadcast resumed. Dropped for simplicity; the window rule bounds the map to at most 1024 live entries per origin either way, and the ring can come back as an optimisation.
Payload is not stored: output lines have no payload, and the payload is available in every datagram at relay time.

### D10. Thread design (decided 30 Nov, replaces the outbox plan)
Three threads of ours (limit 8): main, receive, retransmit.
- Main thread: for each seq, `log.sent(seq)` first (a crash must never leave a `d` without its `b`), then `urb.broadcast(seq, seq)`, which may wait inside URB.
- Receive thread: reads datagrams, runs `PerfectLink.deliver -> BestEffortBroadcast.deliver -> URB.deliver` under the URB lock, writes the `d` lines through the `FifoDeliverer` callback, and processes acks (`onAck` frees permits and drains the destination's queue).
- Retransmit thread: takes no locks, resends what is in `pending`.
- One lock (the URB monitor) covers all URB and FIFO state. The link has one lock per destination. Lock order: URB lock first, then a link lock. The link never calls up into URB while holding its own lock.
- The receive thread never blocks: `deliver` has no waits and sends only enqueue. Only the main thread waits, and only for window space (`wait` releases the lock).
- `OutputLog` is synchronized, so `b` (main) and `d` (receive) lines may be written from different threads.
Replaced: the 22 Nov plan (receive thread owns all state, main thread hands broadcasts over a bounded outbox, cursors for non-blocking sends). With non-blocking sends and one lock this is simpler. Alternatives that stay rejected: sharding by origin (a handoff costs more than a state update, and the grader has 2 shared cores), one `net` thread doing everything (needs a rewrite of `UdpTransport`).

### D11. Where deliveries are logged (decided)
Delivery is a local event: every process delivers every message to its own application. The `d origin seq` line is written on the receive thread when the FIFO loop calls the callback, including our own messages (`d myId seq`). `b` is the broadcast event and is written before `urb.broadcast`; an extra `b` for a message that never left is allowed for a crashed process, a `d` without `b` is not.

## 4. Known issues and open items

- `Main` is not wired to `UniformReliableBroadcast` yet: it needs the milestone 2 config (`m` only), the broadcast loop and a `FifoDeliverer` that calls `OutputLog.delivered`.
- Nothing has been run end to end. Only the slot and FIFO logic was checked in isolation with throwaway localhost tests that were deleted afterwards.
- Tooling in progress: `tools/validate_fifo.py` and `tools/run_fifo_stress.sh`, modelled on the perfect-links ones. `stress.py fifo` only generates the config and crash-tests the processes, it has no checker of its own.
- The send queue is unbounded. A dead destination's queue grows for the whole run (accepted, D5). Only our own broadcasts are throttled.
- An entry for a message that never reaches a majority (for example a crashed origin's last message) stays in the map and holds `base` at that seq. Later messages from that origin are not delivered. That is inherent to FIFO plus majority, but the window then fills and blocks that origin's own broadcast.
- The FIFO callback runs under the URB lock. A callback that blocks or throws stalls the receive thread or leaves a waiting `broadcast` asleep. A log line is safe.
- The URB lock is held while relaying to every host. Sends only enqueue, so this is short, but at N=128 it is 128 enqueues per first sight.
- `notifyAll` fires only when `base` moves. A majority above a gap wakes nobody.
- The timeout formula is still the milestone 1 one, never measured for all-to-all traffic.
- Retransmit does not clear `batch`, so a partial batch can be sent twice. Wasteful, not unsafe.
- `BestEffortBroadcast` has no `stop()` or `flush`. A `Main` that only holds the URB object cannot stop the socket on SIGTERM; `Main.handleSignal` needs a way to stop the link.
- Whether the 4 GiB limit is per process or shared is an open question for the course staff. The entries (one `BitSet` plus a map entry per in-flight message, at most 1024 per origin) are small compared with the old ring estimate of about 5 MiB at N=128, W=1024, but they have not been measured.
- Milestone 3 needs its own solution for a full window, with messages that are not regenerable. The queue in D5 already stores real messages, so it may carry over.
- The blocking `PerfectLink.send` and its semaphore wait are gone, so the Milestone 1 sender no longer slows down when the network is slow. Memory for very large `m` in milestone 1 style runs is unmeasured.

## 5. Working agreements

- No comments in code unless Sebastian wrote them.
- Commits show only Sebastian as author and committer. The agent shell's `git commit` can inject a `Co-authored-by: Cursor` trailer, so commits made through the agent use `git commit-tree` plus `git update-ref`. Sebastian has committed the latest changes himself.
- Workers run on Grok 4.7. Reviewers are read-only and do experiments only under `/tmp`.
- Never `git reset --hard` or switch branches with uncommitted changes without checking first. A reset on 30 Nov wiped one uncommitted line in `Main.java`; it was restored from the editor history.

## 6. Commit trail on `uniform-reliable-broadcast`

| Commit | Content |
|---|---|
| df646ab | move perfect links into `cs451.perfectlinks` |
| dc5d64b | add best-effort broadcast |
| dcf2008 | drop constructor comment |
| d9f9295 | Deliverer can refuse, only accepted messages are acked |
| 5ed6458 | linkSeq separate from seq |
| 4fd1a2e | per-destination send queue in the stubborn link |
| c3c93f4 | FIFO URB, `FifoDeliverer`, not tested yet |

Branch `RelayCursors` (archive of D6): eaf42b6, 474e1b7, 6c0b525, d2fd0f1 on top of 5ed6458.
