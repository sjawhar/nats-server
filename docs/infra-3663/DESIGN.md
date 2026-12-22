# nats-server fork release .4: the stream apply loop stops waiting for a consumer leader's lock

Author: FixNatsDeleteWalk2.DesignDrain4b (INFRA-3663 NATS lane). Revision 9, written 2026-12-22.
Revision 1 was finished by 09:37:41Z and revision 2 by 10:52:46Z (clocks read at those points).
Revision 2 answered PlanReview4's CHANGES verdict (`local://review-design4.md`), and the review then
approved C2 and D2. Revision 3 corrects 5.2 (the catch-up interleaving, and the replicas of session
consumers) and crosstab.py's docstring, and marks fix B (section 9) not in .4. Revision 4 (section 10)
replaces D2 part (b) after the .4 rig measured it: its lock-free path almost never ran, so removals now
clear pre-acks under a leaf lock of their own (`preAckMu`) and never take the stream lock. Revision 5
(section 11) reads the r5 runs. It replaces criterion 3, corrects revision 4's pre-ack attribution,
and decides the next changes: N1 (an acknowledgement of a removed message asks no consumer) and W2
(the interest walk reads the store in bounded spans), plus a sampler fix. Read-only work: no
repository file edited, nothing pushed, no Job started. Revision 6 (section 12) reads run 6: N1 and
W2 did what they were built for, and the gate now fails on the stream's lock being held for seconds
while the container sits at its memory limit. It decides the rig's memory sizing, A3 (an applied
acknowledgement hands the stream a queue), and the counters and rules that decide the last
inference. Revision 7 (section 13) reads runs 8 and 9: the interest walk's per-consumer floor
search, added in rev7b, costs O(consumers × stream) per pass and stalled every server in run 9. It
decides rev7d: one union probe of the subject index per pass, gated by that index's size, a scan
whose end moves only as far as a floor still needs, and a per-pass block and read budget whose
floors are proven, so a pass is bounded and every floor converges on its own target. Revision 8
(section 14) reads run 11b: PF fixed five followers of six, and the gate now fails on the leaders'
publish latency, where A3's ack drain holds the stream lock for 27-44% of each drain window and
sometimes across a store call. It decides S1 (no store call inside the drain's hold, and a
time-sliced hold that yields) and S2 (a deeper read-ahead, started from the entries already
committed) for the one follower whose reads stay cold.
Revision 9 (section 13.10) reads run 13: the cursor converges, but the walk's own reads stall the
apply loop wherever the cursor sits in a cold region, so it decides rev7g — one cold block per
read, and a token bucket that holds the walk to a share of the store lock, with rule 13's sweep
bound restated in time.

Code references: `9e6ca93e` is release .3 (tag release-v2.15-2026-12-21.1), the base of .4.
`229fef14` is C1 on top of upstream v2.15.4. Lines from goroutine dumps and STACK samples are lines of
the rig build `9dc552cd` (release .3 + C1 + counters); for consumer.go below line 7240 those are the
same as 9e6ca93e. Sources were read with `git -C /home/sami/src/nats-server show <rev>:<path>`; copies
are in `src9e6/`, `src229/`, `src9dc/`, `src9e6t/` (tests) in this directory.

What revision 2 changes, against the review:

- Blocker 1: D2 now also stops `applyMsgDeleteResult` taking the stream lock (`mset.raftNode()`'s
  RLock) on every applied delete (5.1). It adds red test D2-b, a writer holding a follower's stream
  lock (5.4), and a counter of every stream-lock wait on the apply goroutine, with the STACK
  classifier extended and checked against a control (1.1, 6). The D2 estimate is redone with the RLock
  counted (5.3).
- Blocker 2: C2 gets a fifth drain point at the top of `processNextMsgRequest`, with white-box test
  C2-c (an immediate 404, not a 408) (2.4, 2.6).
- Non-blocking notes, each taken: the commit rate at which C2 alone stops keeping up (4.1); the cold
  regime without the cache-expiry reason, and what .4 does if the rig shows it (4.2); the
  compactWithFloor, preAckSeqs and locked-path counters (6); processCatchupMsg and the full pre-ack
  call-site list (5.2); the drain's early return on a closed consumer (2.4); both term reasons in
  criterion 3 (6); the two wording fixes (2.6).
- New section 9: fix B, the write head's cache kept strongly held. It is independent of C2 and D2.
  Not in .4: placement CONSUMER, see the lane plan.

## 0. Decision

Ship these changes in .4, in this order, each red test first.

1. **C2: a consumer leader takes the stream's removals from a queue, under its own lock.**
   `decStreamPending` (consumer.go:7243-7272 at 9e6ca93e; 7211-7247 at 229fef14) keeps C1's
   leader check and then only pushes `{seq, subj}` onto a per-consumer `ipQueue`. The consumer
   accounts for the queued removals under its own lock at five places:
   - the top of `getNextMsg`;
   - a new case in `processInboundAcks`;
   - the top of `processNextMsgRequest`;
   - `infoWithSnapAndReply`, before `checkNumPending`;
   - `streamNumPending`, before it recalculates.

   The stream's apply loop never takes `o.mu` on the per-removal path again. This is the change that
   decides nats-0. In gate8, in the 46 s before nats-0's first quorum pause, 15 of 18 apply samples
   waited for `clickhouse-notifications`' lock. The counters put 79-83% of apply time outside the
   store lock hold, block loads and the stream-lock wait.
2. **D2: applying a delete takes no stream lock unless there are pre-acks to clear.** Two parts,
   which only work together:
   - (a) `applyMsgDeleteResult` (jetstream_cluster.go:6156-6165 at 9e6ca93e; inline at 6014-6017 at
     229fef14) is given the raft node `applyStreamEntries` already has (5768). It asks
     `n.Leader()` only when it must answer a client, so it no longer calls `mset.raftNode()`, whose
     RLock waits behind every queued `ackMsg` writer.
   - (b) `removeMsgs`, `deleteMsg` and `eraseMsg` (stream.go:3315-3348, 3294-3309, 3351-3366 at
     9e6ca93e) take `mset.mu` only when an atomic count of `preAcks` entries is above 0. **Replaced
     in revision 4 (section 10):** the .4 rig found that count above 0 for the whole drain on every
     server, so removals now clear pre-acks under a leaf lock `preAckMu` and never take `mset.mu`.

   This adds margin on nats-0. It is the main limit of the stream leader: nats-1 spent 66-79% of its
   apply time in this wait. nats-1's own backlog (29,414-49,861 entries from 05:41:56 to 05:42:56) is
   the window in which all 210 publishes failed (05:42:01.5-05:42:58.2).
3. **B: the write head block's cache is installed and kept strongly held** (section 9). **Not in
   .4: placement CONSUMER, see the lane plan.** It is independent of C2 and D2. Section 9 keeps the
   design as it stood when that decision was made.

C1, W1 and D1 stay as decided. R2 stays dropped: the store-lock wait it targets was 0 of 18 samples
before the first pause and 12 of 118 delete-apply samples overall. Compaction off the removal path
(C3) has a crash-safe design (section 3). It is not needed for nats-0 and not in .4.

Estimate (section 4):

| | nats-0 apply capacity, P1 regime | needs a committed rate below |
|---|---:|---:|
| C2 alone | 4,900-9,700 entries/s | 4,900/s (lower bound) |
| C2 + D2 | 5,700-13,800 entries/s | 5,700/s (lower bound) |

For comparison, P1's commit rate was 3,957-4,382 entries/s. D2 alone gives about 2,580/s, C3 alone
about 2,650/s and R2 alone about 2,450/s, so none of them keeps up on its own.

## 1. Evidence

### 1.1 Where nats-0's lagging apply time went (question 1)

Sources: `/tmp/g8log.d0qE1p/nats-0.log` (150 INFRA3663-STACK samples of goroutine 677, the stream's
apply goroutine. A sample is taken every 2 s while commit − applied > 20,000, `apLagSample`,
infra3663_scratch.go). Per-10 s counters come from INFRA3663-APPLY lines (same log) and INFRA3663-D1
lines (`/mnt/durable/.../g8held-nats-0.cl.log`). Scripts in this directory: `classify_samples.py`,
`class_stacks.py` (every distinct stack per class), `crosstab.py`, `windows.py`, `apply_table.py`,
`apply_budget.py`. Outputs: `samples-nats-0.txt` (each sample's class), `stacks-by-class-nats-0.txt`,
`crosstab-nats-0.txt`, `phases-nats-0.txt`, `budget-nats-0.txt`, `apply-nats-{0,1,2}.txt`,
`budget-nats-1.txt`, `samples-nats-1.txt`, `crosstab-nats-1.txt`; the classifier control
`control-classifier.log` and its output `control-classifier.out`.

Classes (first matching rule, from the sample's frames):

- consumer-lock: any frame `(*consumer).decStreamPending`. 69 of them wait in `sync.(*RWMutex).Lock`;
  4 are in `Unlock`/`Semrelease`, the hand-off a contended mutex pays.
- compaction: `(*msgBlock).compactWithFloor` and everything under it (rename, write, open, the
  block read it does itself, closeFDs).
- fs.mu-wait: `sync.runtime_SemacquireRWMutex < (*RWMutex).Lock < (*fileStore).RemoveMsgs` or
  `< removeMsgFromBlock`. The apply loop holds the writer slot and waits for readers of the store
  lock to leave.
- mset.mu-wait: a `sync.(*RWMutex).Lock` or `.RLock` frame among the first six. The first frame that
  is neither runtime nor package sync is one of the stream's lock takers on the apply path:
  `(*stream).removeMsgs` (stream.go:3337), `deleteMsg`, `eraseMsg`, `raftNode` (reached from
  `applyMsgDeleteResult` on every delete), `stateSnapshot` (reached from `doSnapshot` on the apply
  goroutine), `processJetStreamMsgWithBatch` or `processSnapshotDeletes`. Revision 1 matched only
  `Lock < removeMsgs`. Control (`control-classifier.log`, five synthetic samples):
  `RLock < raftNode < applyMsgDeleteResult`, `Lock < removeMsgs` and `RLock < stateSnapshot` land in
  mset.mu-wait; `Lock < (*fileStore).RemoveMsgs` lands in fs.mu-wait; `RLock < (*consumer).needAck`
  lands in other. Rerunning the extended rule on gate8 leaves every count below unchanged: no gate8
  sample waits in `raftNode` or `stateSnapshot`.
- block-load: `loadBlock`/`indexCacheBuf` outside compaction (loadBlocksForRemove, and in the
  snapshot path removeMsgsInRange / NumPendingMulti).
- other: everything else. That is JSON decoding of delete entries (`decodeMsgDelete`, 4), TTL header
  scan (2), avl insert (2), subject tree delete (1), clearAllPreAcks (1), snapshot bookkeeping, and
  similar.

The regime is "snapshot" when the stack runs under `(*stream).processSnapshot` (the catch-up after a
pause) and "delete-apply" otherwise.

| cause | delete-apply | snapshot | all 150 | before the 1st pause (≤05:38:52) |
|---|---:|---:|---:|---:|
| consumer-lock (decStreamPending) | 63 | 10 | **73** | **15 of 18** |
| block-load (own disk/cache reads) | 18 | 9 | 27 | 0 |
| compaction (inline) | 11 | 5 | 16 | 2 |
| fs.mu-wait (store write lock) | 12 | 3 | 15 | 0 |
| mset.mu-wait (stream lock) | 4 | 0 | 4 | 1 |
| other | 10 | 5 | 15 | 0 |
| total | 118 | 32 | 150 | 18 |

By phase (delete-apply samples, with snapshot samples counted apart). I name the phases P1-P8 so
they are not confused with change W1:

| phase | time (Z) | n | consumer-lock | block-load | compaction | fs.mu | mset.mu | other | snapshot |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| P1 lag grows to 1st pause | 05:38:06-05:38:52 | 18 | 15 | 0 | 2 | 0 | 1 | 0 | 0 |
| P2 1st pause, catch-up | 05:38:53-05:39:36 | 23 | 16 | 1 | 2 | 1 | 1 | 2 | 0 |
| P3 snapshot install | 05:39:37-05:41:04 | 15 | 0 | 0 | 0 | 0 | 0 | 0 | 15 |
| P4 lag grows to 2nd pause | 05:41:05-05:41:27 | 12 | 8 | 1 | 0 | 2 | 0 | 1 | 0 |
| P5 2nd pause, catch-up | 05:41:28-05:42:06 | 23 | 9 | 2 | 2 | 4 | 1 | 5 | 0 |
| P6 lag grows to 3rd pause | 05:42:07-05:42:21 | 7 | 1 | 2 | 3 | 0 | 0 | 0 | 1 |
| P7 3rd pause, catch-up | 05:42:22-05:43:16 | 28 | 14 | 4 | 0 | 4 | 0 | 1 | 5 |
| P8 drain over, catch-up | 05:43:17-05:44:36 | 24 | 0 | 8 | 2 | 1 | 1 | 1 | 11 |

The counters agree with the samples. The table below comes from `budget-nats-0.txt`: busy, deltime
and muwait are from APPLY, hold and warm from the nearest D1 line, and remainder = busy − hold − warm
− muwait − msgtime. The remainder is the storage callbacks (decStreamPending), the wait for the
store's write lock, and other CPU. D1 and APPLY lines are 2-8 s apart, so single rows can be off by a
few tenths.

| phase | entries applied/s | committed/s | busy s/10 s | hold | warm | muwait | remainder (share) |
|---|---:|---:|---:|---:|---:|---:|---:|
| P1-P2 (05:38:16-05:39:26) | 2,028-2,661 | 3,957-4,382 (P1) | 9.95-10.0 | 0.91-1.16 | 0.02-0.21 | 0.60-0.84 | 7.9-8.3 (79-83%) |
| P4-P7 (05:41:21-05:42:56) | 1,042-1,976 | 3,735-4,000 (P4) | 8.7-10.0 | 0.49-1.07 | 1.75-2.83 | 0.35-0.46 | 4.9-6.5 (56-66%) |
| P8 05:43:46 (consumers idle) | 4,223 | 69 | 9.97 | 2.35 | 7.34 | 0.00 | 0.27 (3%) |

Answer to question 1: in the delete-apply regime, the consumer leader's lock in `decStreamPending`
takes 53% of lagging apply time overall (63/118) and 83% in P1 (15/18; counters 79-83%). Block loads
take 15%, inline compaction 9% (6 of the 16 compaction samples are `os.Rename`, 4 are the temp-file
write and 1 is the open, all inside `writeAtomicallyWithTemp`; 4 are its own block read), the store
write lock 10%, the stream lock 3% (the muwait counter says 6-8%), and other 8%. Three corrections
to the coordinator's readings:

- 73 samples are in decStreamPending (69 wait and 4 hand off), and 10 of the 73 come from the
  snapshot path (`SyncDeleted` → `storeUpdates`), not from applying delete entries.
- Compaction has 16 samples, not about 10.
- There are 15 fs.mu-wait samples and 4 mset.mu-wait samples that the reading did not count.

### 1.2 Whose lock, held by what (goroutine dumps)

`/tmp/g8log.d0qE1p/dumps-0/stall-{3899,3900,3937,4093,4147}.txt`. In every dump where the apply
goroutine is in `decStreamPending` (3899, 3900, 3937, 4147), it waits on the same consumer,
`0x2e2d4837a308`, which is `clickhouse-notifications`. That is the consumer the drain acknowledges:
num_pending was 5,498,528 at drain_begin and 0 at drain_end (`g8held-analysis.json`
consumer_readings).

| dump | apply goroutine 677 | holder of clickhouse-notifications' `o.mu` | other waiters |
|---|---|---|---|
| 3899 | waits in decStreamPending (build consumer.go:7251) from `RemoveMsgs` cb (filestore.go:6556) | goroutine 27905 `loopAndGatherMsgs` (5629) → `getNextMsg` (5214) → `LoadNextMsgMulti` (10220) → `checkSkipFirstBlockMulti` (3807) → `stree.IntersectGSL`, running | 27908 `loopAndForwardProposals.func1` (3103), 27871 `monitorConsumer` → `applyConsumerMsgOp` (jetstream_cluster.go:9357) |
| 3900 | waits in decStreamPending | in hand-off: 27906 `processInboundAcks` → `processAckMsgLocked` unlocking (4026→3881) and 27905 unlocking at 5767 | 27908, 27871 |
| 3937 | runnable in decStreamPending's lockSlow | 27905 `getNextMsg` → `LoadNextMsgMulti` (10202) → `firstMatchingMulti` (3256) → `cacheLookupEx` → `msgFromBufEx` → highwayhash, running | 27908, 27871 |
| 4093 | reading its own block: `loadBlockForRemove` → `loadBlock` (8 MiB read, 0x7ffc38 bytes) | 27905 reading an 8 MiB block (0x7ff113 bytes) inside `LoadNextMsgMulti` → `firstMatchingMulti` (3234) → `loadMsgsWithLock`, while it holds `o.mu` and `fs.mu.RLock` | 27908; 27871 in `needAck` RLock |
| 4147 | waits in decStreamPending | in hand-off: 27905 itself waits at 5600 | 27908 |

So the coordinator's "3 of 4" is better stated as 4 of 4 waits on this lock. In 2 of the 4 the holder
is caught in `getNextMsg`'s store read, and in the other 2 the lock is between owners. In every dump
it is a convoy: up to four goroutines queue for one consumer lock. They are the delivery loop, the
ack loop, the replicated-ack apply (`applyConsumerMsgOp` takes `o.mu` for every applied ack,
jetstream_cluster.go:9326-9335 at 9e6ca93e) and the proposal loop, plus the stream's apply loop. Go
hands a starving mutex over in FIFO order, so each removal waits behind every queued holder. At
7,600-9,600 removals/s and about 8 s of waiting per 10 s (P1), that comes to about 85-105 µs per removal.

### 1.3 The other two servers, and the publish failures

- nats-2 peaked at 9,700 entries of apply backlog at 05:41:19 (`apply-nats-2.txt`; the coordinator's
  6,558 comes from another instrument).
- nats-1 led the stream. It has no consumer-lock samples (C1 works there, and it does not lead
  clickhouse-notifications). Its samples (34, taken 05:41:56-05:43:03 only, when its lag was over
  20,000) are compaction 14, mset.mu-wait 12, other 7 and block-load 1 (`crosstab-nats-1.txt`).
  Its muwait counter is 6.6-7.6 s per 10 s from 05:38:16 on, and 9.76 s in the interval ending
  05:41:56 (`budget-nats-1.txt`). It kept up at 3,500-4,700 entries/s until 05:41:50. Then one apply
  batch took 4.42 s (`maxbusy`, 05:41:56 line), and five `$JS.API.STREAM.INFO` handlers took
  3.5-4.3 s at 05:41:50 (nats-1 cl.log). After that it stayed 29,414-49,861 entries behind until
  05:43:06.
- `driver.jsonl`: all 210 failed publishes are in one stretch, 05:42:01.473-05:42:58.230. That is
  exactly the stretch in which nats-1's backlog was over 29,000. None failed during nats-0's first
  pause (05:38:52-05:39:31). A stream leader acknowledges a publish when it applies the entry, so a
  leader backlog delays every publish acknowledgement.
- [INFERENCE] The 4-s stall on nats-1 falls between nats-0's second pause (05:41:27) and nats-0's
  catch-up completing (05:42:08, on both servers). It fits a stream snapshot built for nats-0 under
  `mset.mu.RLock` (`stateSnapshot`, jetstream_cluster.go:13681-13685), which blocks the writers.
  `removeMsgs` takes the stream lock as a writer. I did not confirm this; section 6 adds the counter
  that would.

So gate8's outage looks like this chain: nats-0's pause leads to a catch-up, which stalls the
leader's stream lock for about 4 s. The leader's delete apply needs that lock once per delete run
(the `removeMsgs` Lock) and once per delete (the `raftNode` RLock in `applyMsgDeleteResult`), and was
already lock-bound, so it never caught up while acknowledgements kept arriving. C2 removes the first
link (no pause). D2, with both parts (a) and (b), removes the leader's need for the stream lock on
deletes. Publish entries on the leader still take the stream lock (`processJetStreamMsgWithBatch`,
stream.go:6676), so a 4-s reader stall still delays the publishes inside it. With D2 the delete
backlog that piles up behind it clears in about a second instead of a minute (5.3).

## 2. The consumer-leader lock (question 2)

### 2.1 Why `getNextMsg` holds `o.mu` across the store read

`getNextMsg` is documented "Lock should be held" (consumer.go:5119-5233 at 229fef14, 5122-5233 at
9e6ca93e). It reads and changes consumer state around the read, and that state must not change
under it:

- `o.rsm` (pending resets) at 5126.
- The redelivery queue and `o.rdc`, and `o.pending` in the max-deliveries path, at 5130-5170.
- `o.maxp` against `len(o.pending)` at 5173.
- The skip list `o.lss` at 5179-5200.
- `o.filters`/`o.subjf` (a consumer update changes them).
- `o.sseq`, which it advances from the read's result at 5223-5231.

`loopAndGatherMsgs` then uses the same hold to build the ack reply (with `o.numPending()`), pick the
waiting request, and `deliverMsg` (which adds to `o.pending`, advances `o.dseq` and decrements
`o.npc`) before it unlocks at 5767. Releasing the lock for the read would need every one of these
re-checked after it is taken again. That is a redesign of delivery atomicity, not an upstream-sized
change. Inside `LoadNextMsgMulti` the time goes to the subject-tree intersection
(`checkSkipFirstBlockMulti`), message hashing in `cacheLookupEx`, and 8 MiB block reads, all under
`fs.mu.RLock` (filestore.go:10124-10125 at 9e6ca93e). So the narrowest place to cut is the other
side: the stream must not need this lock.

### 2.2 What `decStreamPending` does under the lock

At 229fef14 (7219-7246), on the consumer leader:

1. `npc--` if the removed message was still undelivered and matches (`sseq >= o.sseq && isFilteredMatch`).
2. If it was pending, terminate the delivery. This already runs later, in a naked goroutine:
   `go o.processTerm(...)`, with the upstream comment "TODO(dlc) - We should do this with ipq vs
   naked go routines".
3. Otherwise, drop its redelivery count and replicate that (`updateAcks(0, sseq, ...)`).

In this drain every removal comes after clickhouse-notifications acknowledged the message: ack →
consumer raft → `mset.ackMsg` on the stream leader → delete proposal → apply. So by then the message
is not pending, it is below `o.sseq`, and its `rdc` entry is gone (the ack deletes it,
consumer.go:3942). Each of the ~9,000 calls per second took the lock to do nothing.

### 2.3 Options weighed

| | change | cost | pending / redelivery / num-pending | verdict |
|---|---|---|---|---|
| (i) queue | push `{seq, subj}` to a per-consumer `ipQueue`; the consumer drains it under its own lock (sites below) | one `ipQueue` per consumer (the pattern of `ackMsgs`, `nextMsgReqs`); a push is one uncontended queue mutex and an append; a drain is one `o.mu` hold per batch; `getNextMsg` adds one `pop()` per call | stays exact for every reader that reports or acts on the state (they drain first, under the same hold); others already tolerate a removed message (below) | **chosen** |
| (ii) TryLock, else queue | `o.mu.TryLock()`; on failure push to the queue | needs all of (i) plus a second path; in a convoy TryLock mostly fails; Go's doc: "correct uses of TryLock are rare" | same as (i), but in two orders | rejected: (i) with more code |
| (iii) atomic floor | skip the lock when `seq <= asflr`, read from an atomic mirror of `o.asflr` | a mirror kept at every write of `asflr`: consumer.go:3088, 3577, 3977, 4010, 4047, 4049, 4052, 6007, 6414, 6513, 6670, 6829, 6865 at 9e6ca93e; resets move it backwards, so a stale-high mirror skips a needed term | breaks if any writer is missed; covers only in-order acks; acked-but-above-floor and pending removals still take the lock | rejected: more risk, partial coverage |
| (iv) batch per run | take `o.mu` once per RemoveMsgs run per consumer | cuts acquisitions 3.6× (3.6 removals per run in gate8) | unchanged | rejected: still in the convoy; P1 estimate about 5,700/s, and it degrades with holder time; (i)'s drain is already batched |

### 2.4 C2 in detail (file:line at 9e6ca93e; 229fef14 in brackets)

consumer.go:

1. Type, near `jsAckMsg`:
   ```go
   // streamRemoval is a message the stream removed, for the consumer's leader to account for under
   // its own lock (decStreamPending).
   type streamRemoval struct {
   	seq  uint64
   	subj string
   }
   ```
2. Field next to `ackMsgs` at 557 [556]: `removals *ipQueue[streamRemoval]`.
3. Create it next to `ackMsgs` at 1442 [1441]:
   `o.removals = newIPQueue[streamRemoval](s, fmt.Sprintf("[ACC:%s] consumer '%s' on stream '%s' removals", accName, o.name, cfg.Name))`.
4. `setLeader` teardown, next to `o.ackMsgs.drain()` at 1781 [1780]: `o.removals.drain()`. Losing
   leadership clears `pending`, `rdc` and `npc` (1749-1756), and a new leader reads them from its store
   and recalculates (1833-1839), so queued removals are moot either way.
5. `stopWithFlags`, next to `o.ackMsgs.unregister()` at 7017 [7014]: `o.removals.unregister()`.
6. `decStreamPending` 7243-7272 [7211-7247]: keep C1's `if !o.leader.Load() { return }`, then
   `o.removals.push(streamRemoval{sseq, subj})`. Nothing else.
7. New method, holding the old body:
   ```go
   // processStreamRemovalsLocked accounts for the messages the stream removed since the last call:
   // num pending, the pending deliveries (terminated) and the redelivery counts.
   // Lock should be held.
   func (o *consumer) processStreamRemovalsLocked() {
   	rms := o.removals.pop()
   	if rms == nil {
   		return
   	}
   	defer o.removals.recycle(&rms)
   	// A stopped consumer keeps o.leader set (stopWithFlags, 6919-7020), and processInboundAcks can
   	// still pick this case after qch closes, so check closed too.
   	if o.closed || o.mset == nil || !o.isLeader() {
   		return
   	}
   	for _, rm := range rms {
   		// Update our cached num pending only if we think deliverMsg has not done so.
   		if rm.seq >= o.sseq && o.isFilteredMatch(rm.subj) {
   			o.npc--
   		}
   		if p, ok := o.pending[rm.seq]; ok {
   			// The message is gone from the stream, so scope the term to this sequence only.
   			o.processTermLocked(rm.seq, p.Sequence, o.deliveryCount(rm.seq), ackTermUnackedLimitsReason, _EMPTY_, false, true)
   		} else if _, ok := o.rdc[rm.seq]; ok {
   			delete(o.rdc, rm.seq)
   			// Pass 0 as the delivered sequence to only remove the redelivered state.
   			o.updateAcks(0, rm.seq, _EMPTY_, false)
   		}
   	}
   }
   ```
   `processTermLocked(..., needLock=false, explicit=true)` under the lock is what `getNextMsg`
   already does for the same case, a message removed while pending (5155-5167 [5163-5164]). The
   difference from today's `go o.processTerm(..., needLock=true)` is that a non-clustered
   interest/workqueue consumer no longer calls `mset.ackMsg` in place for a message that is already
   gone. That call ends in `seq < FirstSeq` or a `RemoveMsg` that finds nothing, so it was a no-op.
   For clustered consumers `ackInPlace` was false already (3923).
8. Drain sites, each `o.processStreamRemovalsLocked()` under `o.mu`:
   - `getNextMsg`, right after the `o.mset == nil` check at 5124 [5121]. This keeps num-pending as
     exact as today: the delivery loop cannot pass a queued removed sequence before counting it
     (test C2-b).
   - `processInboundAcks` select at 5465 [5462], a new case:
     `case <-o.removals.ch: o.mu.Lock(); o.processStreamRemovalsLocked(); o.mu.Unlock()`. This covers
     an idle consumer (no deliveries, no info requests). Do not call `suppressDeletion` here; a
     removal is not client activity.
   - `infoWithSnapAndReply` before `checkNumPending` at 3712 [3709]: NumPending, NumAckPending and
     NumRedelivered stay exact for callers that read info right after a delete.
   - `streamNumPending` at 5919 [5916], after its non-leader early return and before
     `calculateNumPending`. Removals queued before a recalculation are applied first, so the
     recalculation does not count them a second time. This drain can run on the caller's goroutine,
     which can be the apply loop, in three paths:
     - the batch path: `storeUpdates` with `md < -1`, stream.go:5740-5750 (purges and block purges);
     - the post-catch-up recalculation, jetstream_cluster.go:14247-14248;
     - leader election, consumer.go:1839.

     Each of these already takes `o.mu` once per consumer per event. None is the per-removal path
     that gate8 measured.
   - `processNextMsgRequest`, right after its `mset == nil` check at 4800-4803 [4797-4800]. Its NoWait
     branch (4883-4902 [4880-4899]) decides from `o.numPending() + len(o.rdq)`:
     - 404 "No Messages" when that count is 0;
     - 408 "Requests Pending" when the count is below the waiting requests' batch total;
     - otherwise it queues the request.

     Without this drain, a stale count turns an immediate 404 into a later 404 (from
     `processWaiting(eos)` at 5274-5283, after the delivery loop's own drain), or into a 408 when
     the stale count is below the batch total. The 408 case is a wrong status, not only a late one,
     so the drain goes here. It costs one `pop()` per pull request, on the `processInboundNextMsgReqs`
     goroutine (test C2-c).

Lock order: the `ipQueue`'s mutex is a leaf. `o.ackMsgs.drain()` already takes it under `o.mu`
(1781), and the push runs under `mset.clsMu.RLock` (stream.go:5729), or also `mset.mu` in
`processSnapshotDeletes`. No new edge, so no locksordering.txt change. No new mutex type.

### 2.5 Correctness argument for C2

C2 changes no decision about which messages the stream keeps. Removal is decided by `mset.ackMsg` →
`noInterest` → `checkForInterestWithSubject` → `needAck` (stream.go:9831-9917, consumer.go:4061-4126)
and by limits. C2 only delays the leader's bookkeeping for a message the stream already removed.

- **No message that lost its last interest is kept, and none still wanted is removed.** A stale
  `pending`/`rdc` entry for removed X can make `needAck(X)` true only for X itself, which is gone. No
  other message's `needAck` reads X's entries. Terms are scoped to X (`explicit=true`), so a delayed
  term cannot move an ack floor across other messages.
- **Pending.** Every reader of `o.pending` in consumer.go at 9e6ca93e (all `len(o.pending)` and
  `o.pending[...]` sites), and what each one sees for a removed X before the drain:
  - `getNextMsg`: the max-ack-pending check (5176) and redelivery both come after its drain.
    Redelivery already handles a removed pending message with `processTermLocked` (5155-5167).
  - `checkPending` (6309-6415): may queue X for redelivery, and then `getNextMsg` handles it as above.
  - `processAckMsgLocked` (3930-4011): a client ack of X before the drain deletes it, the same as
    today if the ack beats the term goroutine.
  - `nextWaiting`'s MinAckPending check (4604) and `needFlowControl` (6070): both run in
    `loopAndGatherMsgs` after `getNextMsg`, so after its drain.
  - Info: drains first.
  - `checkAckFloor` (5350-5402): periodic. If it runs before the drain, it terminates a removed
    pending message below FirstSeq with `ackTermLimitsReason` (5378, 5400). The drain then finds
    nothing. Criterion 3 in section 6 counts both reasons.
  - The end-of-burst flow-control sends in `loopAndGatherMsgs` (5812, 5823): these can run in a hold
    that skipped `getNextMsg` (paused, inactive push, or no waiting request; 5612-5626). A stale
    pending X can then cause one extra flow-control message on an `AckFlowControl` push consumer.
    Today this happens too, until the term goroutine runs. The client answers it; nothing is lost.
  - Reset, purge and state maintenance (3056-3084, 6525-6546, 6828-6866): these rewrite `pending`
    wholesale. A stale X is dropped with the rest, or terminated later by the drain.

  The term's advisory is sent once. Whichever path finds X in `pending` first terminates it, and the
  other finds nothing.
- **Redelivery.** `rdc` is only changed on the leader, under its lock (unchanged). `needAck`'s
  rule "keep a message that reached max deliveries" (4119-4123) concerns X itself, which is gone.
- **Num pending.** Every reader of `npc` (`o.npc` and `o.numPending()` in consumer.go and
  jetstream_cluster.go at 9e6ca93e) reads it after a drain in the same hold, or resets it:
  - the ack reply's count (5662) and the priority-group MinPending check (4603), in
    `loopAndGatherMsgs` after `getNextMsg`;
  - the NoWait decision in `processNextMsgRequest` (4884, the fifth drain);
  - info through `checkNumPending` (3712, 5868-5884);
  - `checkNumPendingOnEOF` (5897-5907), after `getNextMsg`;
  - every recalculation through `streamNumPending` (1839, 2806, 3048, jetstream_cluster.go:9432 and
    14248, stream.go:5746), which drains first.

  The race of "store removes X, recalculation runs, callback decrements again" exists today (the
  callback runs after `fs.mu` is released). With the drain in `streamNumPending` it gets no wider.
  The race of "the delivery loop passes X before the callback" is narrower than today, because
  gate8's convoy kept today's window open for milliseconds.
- **Leadership and stop.** Push happens only after C1's `o.leader.Load()` check. The drain re-checks
  `isLeader()`, `o.closed` and `o.mset`, so a stopped consumer (which keeps `o.leader` set) sends no
  updates or advisories. The teardown drain discards whatever a step-down leaves behind, and a new
  leader's `streamNumPending` drains anything pushed between teardown and recalculation.

### 2.6 Red tests for C2 (fail on 229fef14 and on 9e6ca93e+C1, pass with C2)

**C2-a**, in jetstream_cluster_3_test.go, modelled on C1's red test (934fb870):

```go
// A stream follower that leads a consumer applies the stream's deletes without waiting for that
// consumer's lock, and the consumer accounts for them once it has its lock again.
func TestJetStreamClusterDeleteDoesNotWaitForAConsumerLeader(t *testing.T) {
	c := createJetStreamClusterExplicit(t, "R3S", 3)
	defer c.shutdown()
	nc, js := jsClientConnect(t, c.randomServer())
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
	require_NoError(t, err)
	_, err = js.AddConsumer("TEST", &nats.ConsumerConfig{Durable: "C", AckPolicy: nats.AckExplicitPolicy})
	require_NoError(t, err)
	for range 10 {
		_, err = js.Publish("foo", nil)
		require_NoError(t, err)
	}
	c.waitOnAllCurrent()

	// The consumer's leader must be a stream follower.
	cl := c.consumerLeader(globalAccountName, "TEST", "C")
	for c.streamLeader(globalAccountName, "TEST") == cl {
		_, err = nc.Request(fmt.Sprintf(JSApiStreamLeaderStepDownT, "TEST"), nil, time.Second)
		require_NoError(t, err)
		c.waitOnStreamLeader(globalAccountName, "TEST")
	}
	mset, err := cl.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	o := mset.lookupConsumer("C")
	require_NotNil(t, o)
	require_True(t, o.isLeader())

	// Messages 1 and 2 are delivered and left unacknowledged.
	sub, err := js.PullSubscribe("foo", "C")
	require_NoError(t, err)
	msgs, err := sub.Fetch(2)
	require_NoError(t, err)
	require_Len(t, len(msgs), 2)

	o.mu.Lock()
	unlock := sync.OnceFunc(o.mu.Unlock)
	defer unlock()
	require_NoError(t, js.DeleteMsg("TEST", 1)) // pending
	require_NoError(t, js.DeleteMsg("TEST", 5)) // not delivered yet
	checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
		var state StreamState
		mset.store.FastState(&state)
		if state.Msgs != 8 {
			return fmt.Errorf("the consumer leader's server holds %d messages, want 8", state.Msgs)
		}
		return nil
	})
	unlock()

	// Without a consumer info request, the leader's acknowledgement loop terminates delivery 1.
	checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
		o.mu.RLock()
		_, pending := o.pending[1]
		o.mu.RUnlock()
		if pending {
			return errors.New("message 1 is still pending")
		}
		return nil
	})
	ci, err := js.ConsumerInfo("TEST", "C")
	require_NoError(t, err)
	require_Equal(t, ci.NumAckPending, 1) // message 2
	require_Equal(t, ci.NumPending, 7)    // 3, 4, 6..10
}
```

Red reason: on both bases the follower's apply blocks in `decStreamPending` → `o.mu.Lock()` (C1 does
not return early on a leader). The callback runs after the store releases its lock
(filestore.go:6514-6519 at 9e6ca93e), so message 1 is already gone. The first `checkFor` therefore
fails with "holds 9 messages". The production change that makes it fail is removing the queue push,
i.e. taking `o.mu` in `decStreamPending`. The second half passes on the bases too. It guards the
accounting, including the path that drains in `processInboundAcks`. With C2 the test holds the
consumer lock only until the follower has applied both deletes (milliseconds). That keeps negligible
the chance that a periodic snapshot on the follower takes the same lock inside the window.

**C2-b**, white-box, in jetstream_consumer_test.go. It checks that a removal is counted before the
delivery loop passes it:

```go
func TestJetStreamConsumerCountsARemovalBeforeDeliveringPastIt(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc, js := jsClientConnect(t, s)
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo", "bar"}})
	require_NoError(t, err)
	for _, subj := range []string{"foo", "foo", "foo", "bar", "bar", "foo"} { // foo at 1, 2, 3, 6
		_, err = js.Publish(subj, nil)
		require_NoError(t, err)
	}
	_, err = js.AddConsumer("TEST", &nats.ConsumerConfig{Durable: "C", FilterSubject: "foo", AckPolicy: nats.AckExplicitPolicy})
	require_NoError(t, err)
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	o := mset.lookupConsumer("C")
	require_NotNil(t, o)

	o.mu.Lock()
	unlock := sync.OnceFunc(o.mu.Unlock)
	defer unlock()
	require_Equal(t, o.npc, int64(4))

	errCh := make(chan error, 1)
	go func() {
		_, err := mset.removeMsg(2)
		errCh <- err
	}()
	// With C2 the removal returns at once; without it, it waits for the lock this test holds.
	select {
	case err := <-errCh:
		require_NoError(t, err)
		errCh <- nil
	case <-time.After(time.Second):
	}
	// Step as the delivery loop does: message 1, then past the removed 2 to message 3.
	for _, want := range []uint64{1, 3} {
		pmsg, dc, err := o.getNextMsg()
		require_NoError(t, err)
		require_Equal(t, pmsg.seq, want)
		require_Equal(t, dc, 1)
		pmsg.returnToPool()
	}
	unlock()
	require_NoError(t, <-errCh)

	o.mu.RLock()
	npc := o.npc
	o.mu.RUnlock()
	// The test skips the delivery loop's own decrement, so only the removal of 2 is counted.
	require_Equal(t, npc, int64(3))
}
```

Red reason: on the bases, `decStreamPending` runs after the unlock, with `o.sseq` already 4, so 2 is
never counted and `npc` stays 4. This is the bug gate8's convoy exposed: an undelivered removed
message stays in num pending. `checkNumPending`'s clamp (consumer.go:5868-5883) hides it only when
the stream holds no other subjects. With C2, the test waits for the removal to return before the
first `getNextMsg`, so the first call's drain counts message 2 while `o.sseq` is 1. The outcome is
the same either way.

**C2-c**, white-box, in jetstream_consumer_test.go. It checks the fifth drain point. Its red
reference is C2 without the drain in `processNextMsgRequest`. It does not compile on the bases,
which have no removal queue.

```go
// A NoWait pull request is decided after the consumer has accounted for the stream's queued
// removals, so a request for a filter with nothing left gets 404, not 408.
func TestJetStreamConsumerNoWaitCountsQueuedRemovals(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc, js := jsClientConnect(t, s)
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}})
	require_NoError(t, err)
	_, err = js.Publish("foo", nil)
	require_NoError(t, err)
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	// Paused, so the delivery loop never reaches getNextMsg and its drain.
	until := time.Now().Add(time.Hour)
	o, err := mset.addConsumer(&ConsumerConfig{Durable: "C", FilterSubject: "foo", AckPolicy: AckExplicit, PauseUntil: &until})
	require_NoError(t, err)

	// A waiting request for 5 messages gives the NoWait check a batch total.
	natsSubSync(t, nc, "long")
	natsFlush(t, nc)
	o.processNextMsgRequest("long", []byte(`{"batch":5,"expires":60000000000}`), nil)

	// Message 1 is removed and its removal queued, as decStreamPending queues it, before any drain.
	// The store callback is set aside so the removal is not queued twice, and the queue is filled
	// without its signal so the acknowledgement loop does not drain it first.
	fs := mset.store.(*fileStore)
	fs.mu.Lock()
	scb := fs.scb
	fs.scb = nil
	fs.mu.Unlock()
	_, err = fs.RemoveMsg(1)
	require_NoError(t, err)
	fs.mu.Lock()
	fs.scb = scb
	fs.mu.Unlock()
	o.removals.Lock()
	o.removals.elts = append(o.removals.elts, streamRemoval{seq: 1, subj: "foo"})
	o.removals.Unlock()

	sub := natsSubSync(t, nc, "nowait")
	natsFlush(t, nc)
	o.processNextMsgRequest("nowait", []byte(`{"batch":1,"no_wait":true}`), nil)
	msg, err := sub.NextMsg(2 * time.Second)
	require_NoError(t, err)
	require_Equal(t, msg.Header.Get("Status"), "404")
}
```

Red reason: without the fifth drain, `npc` is still 1. The NoWait branch compares 1 with the waiting
batch total of 5 (`processWaiting(false)`, 4893-4894) and answers 408 "Requests Pending". With the
drain, `npc` is 0 and the answer is 404 at once. The test is deterministic:
- the paused delivery loop never calls `getNextMsg` (5612-5616);
- the acknowledgement loop gets no signal;
- no info request is made.

So the drain in `processNextMsgRequest` is the only one that can run.

Targeted existing tests the builder runs after C2 (not the whole package; the box is loaded):
`-run 'TestJetStreamClusterDeleteDoesNotWaitForAConsumer|TestJetStreamConsumer.*(Pending|Delete|Term|MaxDeliver|Redeliver|NoWait|Pull)|TestJetStreamCluster.*(Interest|AckFloor|NumPending)|TestNoRace.*Interest'`,
through the build cluster as the lane rules require.

## 3. Inline compaction (question 3)

Yes, it can leave the removal path without changing crash-safe on-disk state.

- A removal is durable without compaction. Every removal not made through limits, interest removals
  included (`RemoveMsgs` → `removeMsgLocked(seq, false, false, ...)`, filestore.go:6504 at 9e6ca93e),
  writes a tombstone to the last block first (6660-6679) and marks the stream state dirty for
  index.db (6735).
- The inline compaction (6772-6782 [229fef14: 6630-6638], upstream's "TODO(dlc) - This should not be
  inline, should kick the sync routine") only rewrites a non-last block without its deleted records.
  It goes through `writeAtomicallyWithTemp` (15326-15359): temp file, then rename. Until the rename,
  the block on disk is in the state every uncompacted block is in: blocks under `compactMinimum`
  (2 MiB, 393), blocks that fail `shouldCompactInline` (6882), and the last block. Recovery already
  handles that state.
- **Where it moves.** `syncBlocks` (8639) already compacts every non-last block that passes
  `shouldCompactSync` (6890: `bytes*2 < rbytes && !noCompact`). Every block that passes
  `shouldCompactInline` also passes it, because a removal clears `noCompact` (6732). `syncBlocks`
  compacts under `fs.mu.RLock` + `mb.mu` (8732-8745), not the write lock, so loads go on. The change
  is to delete the inline call. Optionally, kick the sync timer when a removal sees
  `shouldCompactInline`, to bound the delay before disk is reclaimed. Without the kick, compaction
  comes at most `SyncInterval` later (2 min default), and blocks a drain empties in that time are
  removed whole instead of rewritten 2-3 times.
- **Red test** (filestore_test.go):
  1. Use a 4 MiB block and `SyncInterval: time.Hour`. Store 128 64-KiB messages. Remove interior
     sequences 2-40 of the first block.
  2. Assert `fblk.rbytes` is unchanged and `shouldCompactSync()` is true. This fails on both bases,
     where inline compaction already shrank it.
  3. `fs.syncBlocks()`, then assert `rbytes` shrank.
  4. `fs.Stop()`, remove index.db, reopen. Assert the message count is 89 and that `LoadMsg` of each
     removed sequence returns `ErrStoreMsgNotFound`.
- **Cost.** Upstream tests assert inline compaction and would change expectation: filestore_test.go
  :9570 `TestFileStoreMsgBlockShouldCompact` ("Should have tripped compaction already", 9596-9597),
  :9606 `TestFileStoreInlineCompactionSync`, and possibly others in `-run 'TestFileStore.*Compact'`.
  Each would be a ledger entry. While `syncBlocks` compacts a block under `fs.mu.RLock`, the apply's
  `fs.mu.Lock` still waits for it. Read amplification also grows: uncompacted blocks are re-read at
  full size until the sync.
- **Why not in .4.** nats-0 compaction is 2 of 18 samples in P1 and 11 of 118 delete-apply samples;
  C2 is enough for nats-0. On nats-1 compaction is 14 of 34 samples. If the post-.4 run shows the
  leader's `cmptime` (section 6) dominating once D2 has removed its stream-lock wait, C3 is the next
  change.

## 4. Which change alone would have kept nats-0 under 100,000 (question 4)

Inputs: P1-P2 per 10 s, busy ≈ 9.98 s for about 23,500 entries. The delete-apply samples of P1+P2
(41) split as consumer-lock 31 (76%), compaction 4, mset.mu 2, other 2, fs.mu 1, block-load 1.
Counters: hold 0.91-1.16 s, warm 0.02-0.21 s, muwait 0.60-0.84 s.

| change alone | apply time removed in P1-P2 | est. capacity, entries/s | vs commit 3,957-4,382/s | risk |
|---|---|---:|---|---|
| **C2** queue | up to ≈7.6 s of 10 (76%), part of it returns as store-lock wait (4.1) | 4,900-9,700 | **keeps up below 4,900/s committed (4.1)** | moderate: consumer bookkeeping waits for the next drain (bounded); touches setLeader lifecycle; upstream TODO points this way |
| D2 (a)+(b) | 0.6-0.8 s (7%) | ≈2,580 | falls behind | low: one atomic counter, one passed parameter, identical behaviour |
| C3 compaction to syncBlocks | ≤1.0 s (≤10%, within hold) | ≈2,650 | falls behind | moderate-high: disk reclaim timing, upstream test churn |
| R2-narrow (consumer reads outside fs.mu) | ≈0.25 s (1 of 41) | ≈2,450 | falls behind | high: store-wide locking |

Rank by effect: C2 ≫ C3 ≈ D2 > R2. Rank by risk: D2 < C2 < C3 < R2. Only C2 alone clears the
commit rate, and it would have prevented the first pause at 05:38:52 (P1 is 15/18 consumer-lock).

### 4.1 The commit rate at which C2 alone stops keeping up

The 7.6 s C2 removes does not all disappear. In dumps 3899, 3937 and 4093 the holder of
clickhouse-notifications' `o.mu` is inside `LoadNextMsgMulti`, which holds `fs.mu.RLock`
(filestore.go:10124-10125). After C2, the apply's next `fs.mu.Lock` in `RemoveMsgs` (6500) waits for
that same read instead.

Upper bound on what returns: one wait per run (23,500 runs per 10 s) of at most today's per-removal
wait (85-105 µs), which also included the convoy behind three other goroutines that the store lock
does not have. That gives about 2.1 s per 10 s. Remaining busy time per 10 s of P1 work:

| case | remaining busy per 10 s of P1 work | capacity | C2 alone keeps up while committed rate stays below |
|---|---:|---:|---:|
| none of the 7.6 s returns | 2.4 s | 9,700 entries/s | 9,700/s |
| 2.1 s returns as store-lock wait | 4.5 s | 5,200 entries/s | 5,200/s |
| every remaining cost doubles | 4.8 s | 4,900 entries/s | 4,900/s |

So C2 alone stops keeping up once the committed delete-entry rate goes above about 4,900-5,200 per
second. That is 12-19% above P1's 10-s peak of 4,382/s, and C2 may itself raise the commit rate (4.3).
With D2 as well (muwait 0.6-0.84 s removed), the lower bound rises to about 5,700/s and the upper to
about 13,800/s.

The rig run measures the terms directly:
- capacity = applied entries ÷ busy seconds (APPLY `batches` ÷ `busy`), against the 10-s peak of
  dCommit/s on each follower;
- `lockwait` (new, section 6), against the 2.1-s bound above.

Pass margin: capacity at least 1.3 × peak dCommit/s on every follower.

### 4.2 The colder regime, and what .4 does if the rig shows it

After the first pause and snapshot install (P4-P7), block loads cost 1.75-2.83 s per 10 s. There, C2
alone gives an estimated 3,000-3,400 entries/s against 3,735-4,000 committed, which would not keep
up. In P8, with the consumers idle and nothing coupled, the same apply path did 4,223 entries/s, 74%
of it block loads.

Revision 1 blamed the 10-s block cache expiry. That was wrong: P1-P2 contradicts it. C-A was 33,887
(about 14 s behind) at 05:38:16 and 91,853 (about 40 s) at 05:38:56, past the 10-s expiry, yet warm
stayed at 0.02-0.21 s (`budget-nats-0.txt`).

What the numbers fit instead is a per-block first-touch reload:
- The apply always reaches a block more than 10 s after the consumer read it, so it reloads each
  block once. Its consecutive runs then reuse that block: about 700 deletes per 8-MiB block (7.5 KB
  mean message; 3.6M deletes out of the 5.5M drained).
- The D1 counter's `coldloads` (one per run, about 20,000 per 10 s) are mostly cheap revivals of the
  run before's weak cache.
- P1 is about 115 blocks per 10 s at 0.2-1.8 ms each: an 8-MiB read served from the page cache.
- P4-P7 is about 70-80 blocks per 10 s at 22-40 ms each: an 8-MiB read from disk at 200-360 MB/s.
  The cgroup's disk read rate was about 240 MB/s then, shared with the consumer's own reads.

[INFERENCE] So the cold regime is page-cache misses on first touch. Two candidates remain:
- The snapshot install in P3 read across the stream: `SyncDeleted` and `NumPendingMulti` for every
  consumer.
- The page cache shrank while anon memory grew for an unknown reason: cgroup file pages 20.5 GB at
  05:37:57, 17.7 GB at 05:41:04 and 15.8 GB at 05:43:05; anon 13.6 GB to 18.8 GB; the stream is
  48.6 GB.

The second can happen without a pause.

What .4 does if the rig shows the cold regime while the backlog is small (C-A under 20,000, read time
per block over about 10 ms):
- **In .4: nothing more in the fork.** The reload is needed because a removal reads the block to learn
  the message's subject and size (filestore.go:6615-6627, upstream's "TODO(dlc) - Figure out a way
  not to have to load it in"). Removing that read means keeping subject and size outside the data
  block, which is an upstream-scale change. Keeping the last removal block pinned would not help
  either: consecutive runs already reuse the block.
- **Measure the anon growth in the same run:** heap profiles from the profiling port at drain start,
  middle and end. It is what squeezes the page cache.
- **Put the memory decision to the coordinator:** the container's 32-GiB limit against a 48.6-GB
  stream, and whether the hub's production limit matches. That decision is for the coordinator and
  Sami, not a fork change.

C2 still lowers exposure: with the backlog small, the apply reaches each block seconds after the
consumer read it, while it is more likely to be in the page cache.

### 4.3 D2's second job, and C2's effect on the commit rate

nats-1's apply time was 66-79% muwait. With D2's two parts, nats-1 would apply about 11,000-20,000
entries/s instead of 3,500-4,700 (5.3).

C2 may raise the commit rate. Clickhouse-notifications stops handing its lock to the apply loop
about 9,000 times a second, so it delivers and acknowledges faster. Then a lock-bound leader is the
next server to fall behind, and that is the server whose backlog failed gate8's publishes.

## 5. D2 in detail

### 5.1 Part (a): applying a delete answers the client without the stream lock

jetstream_cluster.go at 9e6ca93e (229fef14 in brackets):

- `applyMsgDeleteResult` (6156-6193) takes `n RaftNode` as a new second parameter.
- It replaces 6161-6164 with `isLeader := isClientReq && !isRecovering && n != nil && n.Leader()`.
  The leader check is needed only to answer a client. An acknowledgement-driven delete
  (`md.Client == nil`) skips it entirely.
- Both callers, 6019 (erase) and 6040 (the removeMsgs loop), pass the `n` that `applyStreamEntries`
  receives (5768). [229fef14 has the same logic inline at 6011-6017; the same change applies.]
- `n.Leader()` is an atomic load (raft.go:2249-2255 at 229fef14). `mset.raftNode()` took
  `mset.mu.RLock()` (4208-4215). A Go RWMutex blocks a new reader while a writer waits, and
  `ackMsg` takes the write lock for every applied acknowledgement (stream.go:9840-9843): 150k-172k
  calls per 10 s on nats-0 and nats-1 (`ackmsg` column, `apply-nats-{0,1}.txt`).
- `n` is the raft node `monitorStream` passes in (4724). `monitorStream` reassigns it only from
  `mset.raftNode()` on a leader change (5061). It exits when the group is replaced or deleted
  (5669-5674), so while it applies, `n` is `mset.node`. A mismatch could only change whether a
  client gets a delete reply, never what is stored.
- The decode-error paths keep `mset.raftNode()` (5970, 6010, 6046). They run only on a corrupt entry.

### 5.2 Part (b): removals skip the stream lock when no pre-ack exists

stream.go at 9e6ca93e (229fef14 in brackets):

- Field next to `preAcks` at 651 [646]:
  ```go
  // preAckSeqs is len(preAcks), set under the write lock and read without it, so a removal with no
  // pre-ack registered need not take the stream's lock to clear one.
  preAckSeqs atomic.Int64
  ```
- After every mutation of `mset.preAcks` in its five helpers, set
  `mset.preAckSeqs.Store(int64(len(mset.preAcks)))`. The helpers are `clearAllPreAcks` 9766
  [9380], `clearAllPreAcksBelowFloor` 9772 [9386], `clearAllPreAcksInRange` 9783 [9397],
  `registerPreAck` 9801 [9415] and `clearPreAck` 9816 [9430]. These are the only writers. The map
  is created only in `registerPreAck` (9805-9806), and every other site calls the helpers:
  - jetstream_cluster.go:6002, 6222, 6275, 6296, 13896, 14524, 14546;
  - stream.go:3241, 3306, 3340, 3363, 7572, 9434, 9735, 9853, 9861;
  - consumer.go:7155.
- `deleteMsg` 3305-3307 [3298-3300], `eraseMsg` 3362-3364 [3316-3318], and `removeMsgs` 3337-3343
  (9e6ca93e only; D1) take `mset.mu` and call `clearAllPreAcks` only if
  `mset.preAckSeqs.Load() > 0`.

**Correctness.**
- An entry `preAcks[X]` is created only by `registerPreAck` in `ackMsg`, when `X > state.LastSeq`,
  under `mset.mu` (stream.go:9851-9858), i.e. before X is stored.
- On the ordinary path, X is stored under `mset.mu` (`processJetStreamMsgWithBatch` holds it for the
  whole message, 6676-6677). That path also clears X's pre-acks when all consumers acked (7570-7572).
  X is written under `fs.mu` inside that hold, and a remover finds X only by reading the store under
  `fs.mu` after that write.
- So registerPreAck's atomic store → `mset.mu` unlock/lock → `fs.mu` → the remover's load is a
  happens-before chain. If any pre-ack for X exists when X is removed, the remover sees a count ≥ 1
  and takes today's path. When the count is 0, `clearAllPreAcks(X)` would have deleted nothing. A
  count above 0 caused by other sequences also takes today's path.
- The catch-up path also keeps the chain. `processCatchupMsg` checks pre-acks under `mset.mu` and
  releases it before `StoreRawMsg` (jetstream_cluster.go:14543-14550, 14569). It takes `mset.mu`
  again at 14573-14574, before it returns. (The review cites 14560 for this; at 9e6ca93e the retake
  is at 14573.)
  - An `ackMsg` that reads `LastSeq < X` holds `mset.mu` from that read through its registration
    (stream.go:9841-9854).
  - Once `StoreRawMsg` has returned, `LastSeq ≥ X`. So that read, and the whole critical section,
    began before the retake at 14573, and the retake waits for it to end.
  - X's removal is applied later on the same goroutine: `processCatchupMsg` runs on the stream's
    apply goroutine, the one that applies removals.

  So the registration happens before the remover's atomic load, which sees a count of 1 or more
  and takes today's locked path. D2 leaves no stale `preAcks[X]` here, and no message is kept or
  lost.
- Pending, redelivery and num-pending are untouched: D2 is stream-side only.
- In a drain the fast path can stay off.
  - A pre-ack registered on a lagging replica stays until its message is removed.
    `processJetStreamMsgWithBatch` clears it only when no interest remains (7570-7572).
  - Replicated consumers that acknowledge fresh messages ahead of a lagging replica leave such
    pre-acks. Session consumers are among them: an interest stream refuses a consumer whose
    replicas differ from the stream's (consumer.go:776-784 at v2.15.4, the base of 229fef14), so
    on the R3 ENVOY_NOTIFICATIONS stream they are R3. Revision 2 called them R1 memory consumers,
    which is wrong.
  - So D2 part (b)'s fast path can stay off on a lagging replica for as long as replicated session
    consumers keep leaving pre-acks there.
  - Part (a) is unaffected: it never takes the stream lock on the delete path.
  - The `preAckSeqs` counter (section 6) measures this. Its value at each line, with the locked-path
    and fast-path removal counts, shows how often part (b) helped on each server.

### 5.3 The estimate, with the RLock counted

- **D2 without part (a) would make the leader slower.**
  - Today's per-run Lock wait on nats-1 is muwait ÷ delruns = 6.6-7.6 s ÷ 37,060-46,175 runs, about
    150-200 µs (`apply-nats-1.txt`, 05:38:16-05:39:36).
  - A reader that arrives while a writer holds or waits for the lock waits for that writer, roughly
    half to all of the Lock wait: 75-200 µs.
  - At 135,000-167,000 deletes per 10 s that is 10-33 s of RLock wait per 10 s, against 7 s of Lock
    wait today. So D2 with only part (b) would cap the leader at about 1,300-3,700 entries/s.
  - Today these RLocks follow the run's own Unlock within microseconds and rarely wait: nats-1's
    remainder is 0.24-1.0 s per 10 s (`budget-nats-1.txt`).
- **D2 with both parts.**
  - The delete path takes no stream lock. On the apply goroutine the stream lock is then taken by:
    - `doSnapshot`'s `stateSnapshot` RLock, once per 65,536 entries or 8 MiB of log (4785-4791,
      4502);
    - publish entries' Lock, about 80 per second (`msgtime` 0.03-0.16 s per 10 s on nats-1).
  - nats-1: applied ÷ (busy − muwait) = 37,000-46,000 ÷ 1.9-3.3 s, about 11,000-20,000 entries/s.
  - nats-0 with C2: 5,700-13,800 entries/s (4.1).
- **In a 4-s reader stall like 05:41:50.** Publish entries still wait (they take the Lock). The
  deletes queued behind them, about 16,000 entries at 4,000/s committed, clear in about 1-1.5 s at
  11,000-20,000/s, instead of the minute gate8 took.

### 5.4 Red tests

- **D2-a** `TestJetStreamRemoveMsgWithoutPreAcksTakesNoStreamLock` (jetstream_test.go): an R1 stream
  with 3 messages. The test holds `mset.mu.RLock()`, and `mset.removeMsg(1)` in a goroutine must
  return within 2 s. It fails on both bases (`deleteMsg` blocks at `mset.mu.Lock()`). It uses only
  existing API, so it compiles on 229fef14.
- **D2-b**, the review's test (b), in jetstream_cluster_3_test.go, in the C2-a pattern. It needs both
  parts:
  ```go
  // A stream follower applies deletes while another goroutine holds its stream lock as a writer,
  // as ackMsg does for every applied acknowledgement.
  func TestJetStreamClusterDeleteApplyTakesNoStreamLock(t *testing.T) {
  	c := createJetStreamClusterExplicit(t, "R3S", 3)
  	defer c.shutdown()
  	nc, js := jsClientConnect(t, c.randomServer())
  	defer nc.Close()

  	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Replicas: 3})
  	require_NoError(t, err)
  	for range 10 {
  		_, err = js.Publish("foo", nil)
  		require_NoError(t, err)
  	}
  	c.waitOnAllCurrent()

  	s := c.randomNonStreamLeader(globalAccountName, "TEST")
  	mset, err := s.globalAccount().lookupStream("TEST")
  	require_NoError(t, err)

  	mset.mu.Lock()
  	unlock := sync.OnceFunc(mset.mu.Unlock)
  	defer unlock()
  	require_NoError(t, js.DeleteMsg("TEST", 1))
  	require_NoError(t, js.DeleteMsg("TEST", 2))
  	checkFor(t, 2*time.Second, 10*time.Millisecond, func() error {
  		var state StreamState
  		mset.store.FastState(&state)
  		if state.Msgs != 8 {
  			return fmt.Errorf("the follower holds %d messages, want 8", state.Msgs)
  		}
  		return nil
  	})
  }
  ```
  Red reasons, each with the store already one message down (9 left):
  - 9e6ca93e+C1: `removeMsgs` blocks at `mset.mu.Lock()` after `RemoveMsgs` removed message 1.
  - 229fef14: `deleteMsg` blocks at `mset.mu.Lock()` after `RemoveMsg`.
  - D2 with part (b) only: `applyMsgDeleteResult` → `raftNode()` blocks at `RLock`.

  With both parts, nothing on the follower's delete path takes the stream lock:
  - `isolateMu`, the store lock, `clsMu` and `clMu` are separate locks;
  - no consumers exist;
  - no publishes run in the window.

  The window is milliseconds, so a periodic snapshot on the follower is unlikely to fall inside it.
- **D2-c** (9e6ca93e+C1 base): D2-a with `mset.removeMsgs([]uint64{1, 2})` (D1's path; does not
  exist on 229fef14).
- **D2-d guard** (passes before and after): an interest stream with two consumers.
  1. Register a pre-ack for consumer A on sequence 4 before publishing it
     (`mset.registerPreAckLock(oA, 4)`).
  2. Publish sequence 4. B still wants it, so the pre-ack stays.
  3. `mset.removeMsg(4)`.
  4. Assert `mset.preAcks` has no key 4 and `preAckSeqs` is 0. The counter assertion is added with
     the field.

## 6. What the rig run must measure

Build .4 (C1 + C2 + D2; fix B is not in .4) plus the scratch counters. Run the same
held shape, with limitsref2 as the reference.

Pass criteria. Each needs a control that could fail:

1. Every follower's max commit − applied stays under 100,000, with no "Quorum paused" line. The
   target is under 50,000 for margin, and capacity at least 1.3 × peak dCommit/s (4.1). The control
   that shows the drain really happened (so an empty drain cannot pass):
   - clickhouse-notifications goes from num_pending ≈ 5.5M to 0;
   - its ack floor reaches the last sequence;
   - the sum of `dels` over the drain is in the millions. In gate8 the stream leader applied
     3,608,954 deletes from 05:37:50 to 05:45:00, summed from `apply-nats-1.txt`.
2. Lost publishes: 0, as limitsref2. Longest failed stretch and worst publish latency against
   limitsref2.
3. Consumer accounting at drain_end: clickhouse-notifications NumPending 0, NumAckPending 0, floor =
   last sequence. No "ACK sequence ... past last stream sequence" warnings.
   - Count delivery-terminated advisories with either reason: `ackTermUnackedLimitsReason` (the
     drain's term) and `ackTermLimitsReason` (`checkAckFloor`'s term of a removed pending message
     below FirstSeq, consumer.go:5378 and 5400, when it runs before the drain).
   - Both should be 0 in an interest drain, because removals follow acks. Any non-zero count needs
     explaining.

Counters to add to the scratch build (per 10 s):

- **C2 queue**, for the stream's consumers on each server: pushes, drains by site (getNextMsg, ack
  loop, next-message request, info, recalculation), max batch length, max time a drain holds `o.mu`,
  and max queue length seen at a drain. This shows the queue stays small and the consumer is not
  starved.
- **In `RemoveMsgs`:**
  - time waiting for `fs.mu.Lock` (`lockwait`, separate from `hold`), against 4.1's 2.1-s bound;
  - time in the callback loop (`cbtime`, which should drop to microseconds with C2);
  - inside `hold`, the time and count of `compactWithFloor` (`cmptime`, `cmpn`). C3's go/no-go needs
    compaction apart from removal CPU.
- **In `loadBlockForRemove`:** revived weak caches against real reads, with read time per block.
  This separates warm from cold (4.2).
- **Stream-lock wait on the apply goroutine, all sites (replaces `muwait` as the D2 criterion):**
  - Time waiting at every stream-lock acquisition the apply goroutine makes:
    - `removeMsgs`, `deleteMsg` and `eraseMsg` Lock;
    - the delete-result leader check (a raftNode RLock if part (a) were missing; with it the counter
      counts `raftNode` calls from that path, which must stay 0);
    - `doSnapshot`'s `stateSnapshot` RLock, with its encode time apart;
    - `processJetStreamMsgWithBatch`'s Lock for publish entries;
    - `processSnapshotDeletes`.
  - Report each site and the sum `smuwait`. D2's criterion: the delete-path sites sum to about 0 on
    every server. The control is gate8: the same counter at the `removeMsgs` site read 0.6-0.84 s
    per 10 s on nats-0 and 6.6-9.8 s on nats-1.
  - In the STACK classifier, `RLock < raftNode` and `RLock < stateSnapshot` count as mset.mu-wait
    (1.1, checked against `control-classifier.log`).
- **Pre-acks:** the `preAckSeqs` value at each line, and how many removals took the locked path
  against the fast path (5.2).
- **APPLY lines as now:** busy, deltime, maxbusy, and `batches ÷ busy` as capacity.
- **On the stream leader:** the duration of each `stateSnapshot`/`SendSnapshot` encode, and of any
  `mset.mu` hold over 100 ms with its holder. This tests the [INFERENCE] in 1.3.
- **STACK samples as now,** plus the leader's apply goroutine whenever its lag is over 20,000.
- **Memory:** CG lines (anon, 13.6 GB → 18.8 GB during gate8's drain, cause unknown; file pages)
  and heap profiles at drain start, middle and end (4.2).
- **dCommit/s against gate8.** C2 and W1 can raise the delete commit rate, because the consumer
  delivers faster and the walk is allowed more often.

## 7. Rejected, and why

- (ii) TryLock with deferral, (iii) an atomic ack-floor fast path, and (iv) one lock per run: see
  2.3.
- Moving `getNextMsg`'s store read outside `o.mu`: a redesign of delivery atomicity (2.1).
- Skipping `decStreamPending` for interest-driven removals: whether a removal is interest-driven was
  decided on the stream leader from its replicas' state. Manual deletes and limits still need the
  bookkeeping.
- Accepting a late 404 instead of the fifth drain: the stale count can also turn a 404 into a 408,
  which is a wrong status, not only a late one (2.4).
- D2 with part (b) only: its per-delete `raftNode` RLock would wait behind every queued `ackMsg`
  writer, and the leader would get slower (5.3).
- R2 (all store reads outside the store lock): not the measured cause (0/18 in P1, 12/118 overall);
  stays dropped.
- C3 (compaction to syncBlocks) in .4: crash-safe (section 3) but not needed for nats-0, and it
  churns upstream tests. It is next if the leader's `cmptime` dominates after D2.
- Pinning the last removal block against cold reads: consecutive runs already reuse the block, and
  the cold cost is the first touch (4.2).
- A binary encoding for delete entries (`decodeMsgDelete` uses encoding/json, 4/150 samples on
  nats-0, 2/34 on nats-1): it changes the raft log format, which AGENTS.md rules out for upgrade
  safety.

## 8. Risks and open points for the builder (ledger seeds)

- C2 delays a removed pending message's term from "a goroutine soon after" to "the consumer's next
  drain". A drain happens at:
  - the next `getNextMsg`;
  - an ack-loop wake-up;
  - a next-message request;
  - an info request;
  - a recalculation.

  The delay is bounded by how long another goroutine holds `o.mu`, the same bound today's
  `decStreamPending` waited on.
- `getNextMsg` and `processNextMsgRequest` each gain one `ipQueue.pop()` per call: one uncontended
  mutex, about 20 ns. A cheaper `len(ch)` check is not safe. The signal can already have been
  consumed by `processInboundAcks`, while that loop waits for the lock the caller holds.
- The queue has no length limit, because dropping a removal would corrupt the counts. Growth is
  bounded by the removal rate times the longest `o.mu` hold. The queue counters in section 6 show it.
- C2-c and D2-d use white-box access (the store callback field, the queue's slice, the pre-ack map).
  C2-c sets the store callback aside for one removal, so the account usage misses that message's
  negative update; the test does not read usage.
- D2-c and C2's queue sites differ between 229fef14 (no D1) and 9e6ca93e. Build on the release .3
  tip plus C1, and run the red tests against that base as well as 229fef14 where they compile.
- Unknowns that the run decides:
  - whether the cold regime appears without a pause (read time per block);
  - what stalled nats-1's stream lock for about 4 s at 05:41:50;
  - the anon growth during the drain.

## 9. Fix B: the write head's cache is installed and kept strongly held

**Not in .4: placement CONSUMER, see the lane plan.** This section keeps the design as it stood when
that decision was made, mid-way through revision 3. Steps 3 and 7 (option b), the site table, B-c and
the per-site counters were written then. PlanReview4 has not reviewed them.

Independent of C2 and D2: it touches only filestore.go and server/elastic/elastic.go, and it can ship
or drop on its own. Source of the problem: `/tmp/weakwait.YGIEdc/NOTE.md` sections 2 and 4. Go
sources: go1.27.5, copies in `/tmp/weakwait.YGIEdc/go1.27.5/`.

### 9.1 When a write converts today, and a correction to the weak-wait note

How the elastic pointer behaves (server/elastic/elastic.go:20-60, stock and unchanged in the fork):
- `Value()` returns `strong` if it is set, else `weak.Value()`.
- `Strengthen()` sets `strong` from `weak.Value()` when `strong` is nil.
- `Set(ptr)` replaces `weak` and replaces `strong` only if `strong` was already set.
- `Weaken()` drops `strong`.

How the runtime parks:
- Only `weak.Value()` on a pointer made from a non-nil object calls `runtime_makeStrongFromWeak`,
  which parks while `work.strongFromWeak.block` is set (weak/pointer.go:85-90, mheap.go:2406-2420).
- `weak.Make` never parks (mheap.go:2401-2403, `getOrAddWeakHandle`).
- `Value()` on a pointer made from nil returns nil without the runtime call (pointer.go:86-87).

So a write converts exactly when the write head's `strong` is nil and its `weak` is live. At 9e6ca93e
that state comes from two ways, plus a third that ordinary flows do not reach.

1. **A cache is installed weak, and the first write strengthens it.**
   - `loadMsgsWithLock` installs with `ecache.Set` (filestore.go:9472), and so does
     `setupWriteCache` when it mints a cache (5316-5318). `Set` leaves `strong` nil.
   - The next write's `Strengthen()` (8126) calls `weak.Value()` and parks if a GC mark phase has
     set the block, even though `mb.cache` keeps the object alive.
   - This happens on the first write after every reload of a write head whose cache the idle timer
     cleared (`tryExpireCacheLocked` 7563-7625 → `clearCache` 7486-7512).
   - It also happens on the first write to every new block: a roll in `newMsgBlockForWrite`
     (5394-5408), or a raft WAL compaction that leaves a new head.
2. **A reader loads the write head and finishes with it.**
   - The load installs the cache weak, as in way 1. `finishedWithCache` (5329-5333) then nils
     `mb.cache` only.
   - The next write's `setupWriteCache` revives it with `Value()` (5300), which converts. Because
     `Value()` leaves `strong` nil, the following `Strengthen()` (8126) converts a second time.
   - A block that Truncate makes the head is a case of this way. `smb.truncate` loads at 7269 and
     7377 and finishes at 7272 (deferred) before 12027 makes smb the head. Raft WAL truncation
     after a leader change takes this path, and the rig restarts servers.
3. **The flush weakens the cache (9266-9272).** This is a correction to the weak-wait note's
   section 2. The path needs two things at once:
   - pending bytes, because 9179-9187 returns before it otherwise;
   - `mb.cache == nil` at entry (9170-9174).

   But `finishedWithCache` refuses to nil `mb.cache` while bytes are pending (5330, through
   `pendingWriteSizeLocked` 8258-8266), and every write sets `mb.cache` (`setupWriteCache`). So the
   "flusher revives, then weakens, then the next write strengthens" cycle is not reachable in
   ordinary flows. It needs `mb.mfd == nil` with pending bytes, where `pendingWriteSizeLocked`
   reports 0.

[INFERENCE] The 468 consumer-WAL writers parked in `Strengthen` in the weak-wait note's dump fit
way 1: WAL heads reloaded after the idle expiry, or new after a compaction. I did not check those
stores' histories.

### 9.2 The change (file:line at 9e6ca93e)

**The invariant.** On the write head, the elastic pointer is never weak-only. Either `strong` is
set (and is the weak pointer's referent), or `weak` is zero (made from nil). So `Value()` on the
head returns `strong`, or returns nil without the runtime call, and no path converts on the head.

1. elastic.go, two new methods:
   ```go
   // Hold makes ptr both the strong and the weak reference. Unlike Strengthen it never converts the
   // weak reference, which waits while a GC mark phase blocks it.
   func (e *Pointer[T]) Hold(ptr *T) {
   	if e == nil || (ptr != nil && e.strong == ptr) {
   		return
   	}
   	e.weak, e.strong = weak.Make(ptr), ptr
   }

   // WouldConvert reports whether Value would have to turn the weak reference into a strong one.
   // It reads the fields only, so it never makes that runtime call itself.
   func (e *Pointer[T]) WouldConvert() bool {
   	return e != nil && e.strong == nil && e.weak != (weak.Pointer[T]{})
   }
   ```
   - `weak.Make(nil)` returns the zero `weak.Pointer` (weak/pointer.go:68-77). Two weak pointers
     compare equal exactly when the pointers they were made from do (26-29). So `WouldConvert` is
     true exactly when `Value` would call `runtime_makeStrongFromWeak`.
   - `Hold`'s early return is safe because `strong` is always nil or the weak referent: `Set` and
     `Hold` set both, `Strengthen` takes `strong` from the referent, and `Weaken` clears it.
2. A msgBlock field next to `ecache` (259): `head bool // The store's write head. Protected by mb.mu.`
   Revision 2 made it atomic. Now setLmb (step 3) takes `mb.mu`, so every read and write of the flag
   is under `mb.mu`: steps 3, 4, 6 and 7, and the counters (9.7). A plain bool is enough.
3. A fileStore helper that takes the block's lock:
   ```go
   // setLmb makes mb the write head. The head holds its cache strongly while it has one, so neither
   // a write nor a read of it asks the runtime to turn a weak reference strong. The block that stops
   // being the head goes back to a weak hold.
   // Lock should be held, and no block's lock.
   func (fs *fileStore) setLmb(mb *msgBlock) {
   	if old := fs.lmb; old != nil && old != mb {
   		old.mu.Lock()
   		old.head = false
   		old.ecache.Weaken()
   		old.mu.Unlock()
   	}
   	fs.lmb = mb
   	if mb == nil {
   		return
   	}
   	mb.mu.Lock()
   	mb.head = true
   	if mb.cache != nil {
   		mb.ecache.Hold(mb.cache)
   	} else if mb.ecache.WouldConvert() {
   		// Only a weak reference is left, from a load made before this block was the head. Making
   		// it strong could wait for the GC, so drop it; the next use reads the block from disk.
   		mb.ecache.Set(nil)
   	}
   	mb.mu.Unlock()
   }
   ```
   It replaces all 10 assignments of `fs.lmb`. At every site the store lock is held, or the store
   is still starting and not yet shared, and no block lock is held. `fs.mu` → `mb.mu` is the order
   the store already uses, for example at 5361 and 11919.

   | site | function | becomes the head | block lock at the site | what setLmb does |
   |---|---|---|---|---|
   | 2833 | `recoverMsgs` (fs.mu from 2728) | the last recovered block, already the head through `addMsgBlock` | none (2836 takes its RLock after) | invariant already true: nothing |
   | 3050, 3052 | `expireMsgsOnRecover` (startup) | nil, or the same last block | none (the loop released each lock at 3013 and 3028) | nil: demotes; same block: nothing |
   | 11239, then 11246 (`addMsgBlock`) | `purge` | nil, then the same block re-added | none (`flushPendingMsgs` 11231 and `closeFDs` 11234 lock inside) | demotes, then promotes: holds the cache, or drops a weak-only one (one reload of a block just purged) |
   | 11624, 11626 | `compact` | nil, or the same last block | none (smb.mu released at 11596) | as 3052 |
   | 11693, split from `fs.blks, fs.lmb = nil, nil` | `reset` | nil | none (the loop released each lock, 11672-11681) | demotes |
   | 12027 | `Truncate` | smb, the truncated block | none (smb.mu released at 12020; tmb.mu taken after, 12028) | demotes tmb; promotes smb and drops the weak-only cache from `smb.truncate`'s loads (7269, 7377). This is blocker B1. |
   | 12095 | `addMsgBlock`, from `recoverMsgBlock` 1408 and 1436 (fs.mu held on entry, 1348), `recoverFullState` 2277 (fs.mu from 2076), the roll 5457, purge 11246 | the added block | none (recovery takes no block lock; the roll released lmb.mu at 5385 and mb.mu at 5408) | promotes; demotes the block before it |
   | 13346 | `stop` | nil | none (`closeAllMsgBlocks` 13331 has returned) | demotes |

   At recovery each `addMsgBlock` takes two block locks, for some 6,000 blocks on a 48.6-GB stream
   of 8-MiB blocks. That costs microseconds per block.
4. Install strong on the head. In `setupWriteCache`'s mint (5318) and in `loadMsgsWithLock` (9472):
   `if mb.head { mb.ecache.Hold(mb.cache) } else { mb.ecache.Set(mb.cache) }`. These are the only
   `Set` calls with a non-nil argument. The others (1618, 1661, 1667, 7509) pass nil.
5. In `writeMsgRecordLocked` (8126), `mb.ecache.Hold(mb.cache)` replaces `mb.ecache.Strengthen()`.
   After `setupWriteCache` (8118-8124), `mb.cache` is non-nil and is the cache this write uses.
   Not every path that assigns `mb.cache` updates the elastic pointer:
   - `indexCacheBuf` mints `&cache{}` at 8970-8971, and its `Set` comes later, at 9472;
   - `loadMsgsWithLock`'s `goto checkCache` after a rebuild (9463 → 9397) can return through
     `cacheAlreadyLoaded` without reaching 9472.

   `Hold(mb.cache)` makes that object both references, whichever path assigned it, without a
   runtime call. It also covers a block written while it is not marked.
6. In `flushPendingMsgsLocked` (9269-9272), weaken only if `!mb.head`.
7. The roll, `newMsgBlockForWrite`:
   - **New block: mark it before its cache is minted.** Insert `mb.head = true` after
     `mb.mu.Lock()` (5396) and before `setupWriteCache` (5397). The mint then uses `Hold` (step 4),
     so the new head never holds a weak-only cache, not even before setLmb at 5457 confirms it. If
     the roll fails between 5397 and 5457 (5398-5399, 5422-5428, 5437-5440, 5445-5448), the block is
     discarded and the flag on it has no effect.
   - **Old head.** Insert `lmb.finishedWithCache()` after the `if lmb.cache != nil { … }` block
     (5381-5384) and before `lmb.mu.Unlock()` (5385), outside that `if`.
     - When a reader had already nilled `lmb.cache`, the call is a no-op.
     - The flush at 5375 has written everything, so the call nils a cache that
       `tryExpireWriteCache` kept because it was loaded within CacheExpire.
     - The weaken does not depend on this call. setLmb at 5457 (through `addMsgBlock`) clears the
       old head's flag and weakens it, under `lmb.mu`.
     - If the roll fails before 5457, the old block stays `fs.lmb` and keeps its flag, which is
       right.

No new mutex. setLmb adds `fs.mu` → `mb.mu` acquisitions at the 10 sites, in the order the store
already uses. `Hold`, `Weaken` and `WouldConvert` run under `mb.mu`.

**Why the review's option (b), not (a).**
- **(a)** marks smb as the head before `smb.truncate`, in Truncate only. It makes the invariant true
  at 12027 and nowhere else. Every other place where a block becomes the head after a weak load
  would need its own pre-mark:
  - `recoverMsgBlock`, which can load the block (`populateGlobalPerSubjectInfo`, 1401-1407 and
    1425-1431) before `addMsgBlock` (1408, 1436);
  - the purge re-add (11246);
  - any assignment added later.

  A missed site fails silently: the next write converts, as stock does.
- **(b)** normalizes in the one function every assignment goes through, under the block's own lock.
  The invariant is true right after setLmb at all 10 sites, whatever the block's history, and steps
  4-7 keep it true until setLmb demotes the block.
- **Cost of (b).** When it drops a weak-only cache, the next use reads the block from disk. That is
  stock I/O, under the same locks a stock head takes after its idle expiry. It happens when a block
  loaded while not the head is promoted:
  - Truncate's smb, whose pages 7269 and 7377 have just read, so the reload comes from the page
    cache;
  - the purge re-add;
  - recovery, where usually nothing is cached yet.

  The rig counts the drops (9.7).
- **(a) on top of (b)** would save Truncate's one reload. That is not worth a second mechanism.

**A drop never discards unwritten bytes.**
- Writes reach only the head: stores, and tombstones through `fs.writeTombstone` → `lmb`.
- Every demotion follows a flush (the roll 5375; purge 11231) or removes the block (Truncate's tmb
  12029; reset; stop). A failed flush at 5375 returns before setLmb runs, so that block stays the
  head. A block that is not the head therefore has no unflushed bytes.
- setLmb drops only on a block that was not the head. At the sites where the head stays the same
  block (2833, 3052, 11626), the invariant already holds, `WouldConvert` is false, and nothing is
  dropped.

### 9.3 Every path that weakens, clears or revives the write head's cache, at 9e6ca93e

| path | lines | today | under B |
|---|---|---|---|
| `setLmb` (new) | the 10 sites in step 3 | `fs.lmb = …` | promotes under `mb.mu` (`Hold`, or drop a weak-only cache); demotes the old head under its lock (`Weaken`) |
| Truncate's new head | 7269, 7377 (loads), 7272 (finish), 12027 | loaded weak while not the head, `mb.cache` nilled; the next write's `setupWriteCache` converts at 5300 | setLmb drops the weak-only cache at 12027; the next write reloads without a conversion |
| recovery | `recoverMsgBlock` 1401-1407 and 1425-1431, then `addMsgBlock` 1408, 1436; `recoverFullState` 2277 | a cache left after `tryForceExpireCacheLocked` (1406, 1430) is weak-only | setLmb holds it if `mb.cache` is set, else drops it |
| `flushPendingMsgsLocked` revive | 9170-9174 | `Value()`; converts if `strong` nil and `weak` live | head: `strong` set, no runtime call |
| `flushPendingMsgsLocked` weaken | 9266-9272 | `Weaken()` when it revived the cache and it was read within CacheExpire (not reachable in ordinary flows, 9.1) | skipped on the head |
| `tryExpireCacheLocked` (timer `tryExpireCache` 7515, `tryForceExpireCache` 7521-7533) | 7563-7625 | revives with `Value()` (7566); keeps the cache while read or written within CacheExpire, else expires the buffer and calls `clearCache` | revive returns `strong`; expiry unchanged |
| `tryExpireWriteCache` | 7538-7560 | at a roll, expires the old head unless it was loaded within CacheExpire | unchanged; then step 7's `finishedWithCache` (outside the `if` at 5381-5384), and setLmb at 5457 weakens |
| `clearCache` (also `clearCacheAndOffset` 7479; `Set(nil)` in the encryption conversion 1617-1667) | 7486-7512 | revives with `Value()` (7501) only to recycle the buffer, then `Set(nil)` | head: revive returns `strong`; `Set(nil)` drops both references as today |
| `setupWriteCache` | 5294-5322 | revives with `Value()` (5300); else loads from disk or mints, then `Set` (weak only) | revive returns `strong` or nil without a runtime call; mint and load use `Hold` on the head |
| `loadMsgsWithLock` | 9381-9475 (`Set` at 9472) | installs the loaded cache weak | `Hold` on the head |
| `indexCacheBuf` mint, `goto checkCache` | 8970-8971, 9463 → 9397 | assign `mb.cache` without touching the elastic pointer | covered by step 5's `Hold(mb.cache)` on the next write |
| readers' revive: `cacheAlreadyLoaded` 9297-9306, `cacheLookup` 9617-9619, `indexCacheBuf` 8967-8969, `cacheSize` 10852-10855 | | `Value()`; converts if `strong` nil and `weak` live | head: `strong` or a zero `weak`, no runtime call |
| `finishedWithCache` (about 60 reader sites) | 5329-5333 | nils `mb.cache` when nothing is pending; never touches `ecache` | unchanged; the head's `strong` stays |
| `writeMsgRecordLocked` | 8118-8126 | `setupWriteCache`, then `Strengthen()` | `setupWriteCache`, then `Hold(mb.cache)` |
| the roll, `newMsgBlockForWrite` | 5354-5465 | flushes the old head (5375), closes its fds (5380), `tryExpireWriteCache` (5383); mints the new head weak (5394-5400) | the new block is marked before its mint (`Hold`); the old head gets `finishedWithCache` and setLmb's demotion |

### 9.4 When the old write head is weakened again

setLmb is the one place a block stops being the head, and it weakens the block there, under the
block's lock:
- at the roll (5457, after step 7's `finishedWithCache`);
- when Truncate replaces tmb (12027);
- at purge, reset and stop.

From then on it is a stock non-head block. It is weakly held while unused, revived by readers (who
can convert, as in stock), and cleared by its own idle timer.

Stock keeps an old head strong until its idle timer clears it: after a roll whose
`tryExpireWriteCache` kept a recently loaded cache, or whenever a reader had nilled `mb.cache`
before the roll, in which case 5381 skips the call. B holds less here. Revision 2 left the old head
strong at changes other than the roll; setLmb now weakens it at all of them.

### 9.5 The memory bound, and how the rig measures it

- B holds strongly at most one cache per store: the head's, while it exists. The idle timer still
  clears a head that is neither read nor written for CacheExpire (10 s default, filestore.go:341).
- Stock already holds a write-active head strongly almost all the time, because every write after a
  reload strengthens it. So B adds memory only for a head that is read but not written within the
  window: there B keeps strong what stock leaves weak for the GC. B also releases old heads at every
  demotion (9.4).
- A head cache's buffer is the smallest pool class that holds the head's bytes: 256 KiB, 1 MiB,
  4 MiB or 8 MiB (`getMsgBlockBuf`, 1169-1184). So it is at most max(256 KiB, block size).
- Block sizes. `dynBlkSize` (874-909) sets them when the store config sets none (424-426):
  - **Streams with MaxBytes.** It takes a quarter of MaxBytes plus one, rounded up to 100 bytes
    (876-880), then picks one of three sizes, never the quarter itself (881-887):
    - 32,000 bytes (`FileStoreMinBlkSize`, 395) if the quarter is at most that;
    - 8 MiB (`FileStoreMaxBlkSize` = `maxBlockSize` = `defaultLargeBlockSize`, 397 → 391 → 377) if
      it is at least that, i.e. MaxBytes of 32 MiB or more;
    - 4 MiB (`defaultMediumBlockSize`, 379) in between.

    Encrypted stores are capped at 2 MiB (888-891). ENVOY_NOTIFICATIONS uses interest retention
    with MaxBytes of about 44 GB (per the review), so it gets 8 MiB. Dump 4093's block reads of
    0x7ffc38 and 0x7ff113 bytes agree.
  - **Streams without MaxBytes:** limits retention 8 MiB (902-904); interest and workqueue 4 MiB
    (905-907); KV 4 MiB (stream.go:1640); encrypted 2 MiB (896-901).
  - **Raft WALs:** every stream and consumer raft WAL 4 MiB (jetstream_cluster.go:4139); the meta WAL
    1 MiB (jetstream_cluster.go:785, 1408).
- Raft compaction keeps WAL heads short: consumers snapshot every 1,024 entries or 64 KiB of log
  (jetstream_cluster.go:8556-8561), streams every 65,536 entries or 8 MiB (4384-4389). So WAL heads
  sit in the 256-KiB or 1-MiB class in practice.
- Per server the bound is Σ over stores active in the last 10 s of the head's buffer capacity:
  - for this rig's roughly 470 active consumer WALs (the weak-wait note's 468 writers): about
    118 MiB at 256 KiB each, 470 MiB at 1 MiB each, and 1.8 GiB in the worst case of a full 4-MiB
    head each;
  - plus one head per active stream store, at most 8 MiB each (8 MiB for ENVOY_NOTIFICATIONS).
- How the rig measures it:
  - A scratch registry of fileStores: register in `newFileStoreWithCreated`, drop in `Stop`.
  - Every 10 s, log per server: the number of stores; how many hold their head cache strongly; and
    Σ cap(head buffer), split stream / raft WAL / meta.
  - Read the head without calling `Value()`, through a scratch `elastic.Pointer.Strong()` accessor
    under `mb.mu`, so the measurement makes no conversion.
  - Also log the Go heap from runtime/metrics (`/memory/classes/heap/objects:bytes`) and the CG anon
    line.
  - B's cost is the difference against a build with B off in the same shape.

### 9.6 Red tests (filestore_test.go)

**B-a**: a write head's cache survives a GC after a reader loaded it. This is way 2, the one a write
reaches through `setupWriteCache`'s `Value()`.

```go
func TestFileStoreWriteHeadCacheSurvivesGCAfterARead(t *testing.T) {
	fs, err := newFileStore(FileStoreConfig{StoreDir: t.TempDir()}, StreamConfig{Name: "zzz", Subjects: []string{"foo"}, Storage: FileStorage})
	require_NoError(t, err)
	defer fs.Stop()
	for range 10 {
		_, _, err = fs.StoreMsg("foo", nil, []byte("hello"), 0)
		require_NoError(t, err)
	}
	// The head's cache expires while idle, as its timer does after CacheExpire.
	fs.mu.RLock()
	lmb := fs.lmb
	fs.mu.RUnlock()
	lmb.mu.Lock()
	lmb.clearCache()
	lmb.mu.Unlock()

	// A reader loads the head and finishes with it.
	_, err = fs.LoadMsg(5, nil)
	require_NoError(t, err)

	loads := fs.cacheLoads()
	runtime.GC()
	_, _, err = fs.StoreMsg("foo", nil, []byte("hello"), 0)
	require_NoError(t, err)
	// A cache held only weakly is gone after the GC, and the write reads the block from disk again.
	require_Equal(t, fs.cacheLoads(), loads)
}
```

Red reason on both bases:
- `LoadMsg` loads the cache weak (`Set`, 9472), and `finishedWithCache` (9483) leaves only the weak
  reference.
- `runtime.GC()` collects it. The buffer's cleanup holds the buffer, not the cache (1192-1209).
  The default `AsyncFlush: false` runs no flush goroutine.
- The write's `setupWriteCache` finds nothing and calls `loadMsgsWithLock`, so `cloads` goes up
  (9467).

With B the load holds the cache strongly, and the write needs no load.

Why it is not a copy of the code:
- It never reads the elastic pointer or the head flag.
- It drives the store's own paths (`StoreMsg`, `LoadMsg`) plus the idle expiry, runs a GC, and reads
  the store's own disk-load counter.
- It fails for any change that leaves the head's cache collectable between a read and a write,
  whichever path made it weak. That window is exactly where the next write must either convert or
  reload.

**B-b**: a rolled-over head's cache is released at the roll. This guards the memory bound.
1. Use a 64-KiB block. Store until the first block is nearly full.
2. Read a message from it (`LoadMsg`). That sets a recent load time and nils `mb.cache`.
3. Store until `fs.numMsgBlocks() == 2`.
4. `runtime.GC()`.
5. Assert `blk1.ecache.Value() == nil` under `blk1.mu`.

Red on both bases: stock leaves the old head's `strong` set after the roll, and only its idle timer
clears it later. Two cases:
- if a write followed the read, `tryExpireWriteCache` runs and keeps the recently loaded cache;
- if not, `mb.cache` is nil and the roll skips `tryExpireWriteCache` (5381).

With B, step 7's `finishedWithCache` nils `mb.cache`, setLmb at 5457 weakens the block, and the GC
collects the cache.

**B-c**: a block that Truncate makes the head holds no weak-only cache. This is blocker B1.

```go
// weakOnly reports whether the elastic pointer p points to holds its object only weakly, so that
// Value would ask the runtime to make it strong. It reads the fields and never calls Value.
func weakOnly(p any) bool {
	v := reflect.ValueOf(p).Elem()
	return v.FieldByName("strong").IsNil() && !v.FieldByName("weak").IsZero()
}

// A block that Truncate makes the write head holds its cache strongly or not at all, so the next
// write never has to turn a weak reference strong.
func TestFileStoreTruncatedWriteHeadHoldsNoWeakOnlyCache(t *testing.T) {
	fs, err := newFileStore(
		FileStoreConfig{StoreDir: t.TempDir(), BlockSize: 1024},
		StreamConfig{Name: "zzz", Subjects: []string{"foo"}, Storage: FileStorage})
	require_NoError(t, err)
	defer fs.Stop()
	msg := bytes.Repeat([]byte("Z"), 100)
	for range 30 {
		_, _, err = fs.StoreMsg("foo", nil, msg, 0)
		require_NoError(t, err)
	}
	require_True(t, fs.numMsgBlocks() > 2)

	fs.mu.RLock()
	smb := fs.blks[0]
	fs.mu.RUnlock()
	// The first block's cache expired while idle, so Truncate loads a new one.
	smb.mu.Lock()
	smb.clearCache()
	tseq := atomic.LoadUint64(&smb.last.seq) - 1
	smb.mu.Unlock()

	// Nothing was deleted, so Truncate writes no tombstones and the first block becomes the head.
	require_NoError(t, fs.Truncate(tseq))
	fs.mu.RLock()
	lmb := fs.lmb
	fs.mu.RUnlock()
	require_True(t, lmb == smb)

	smb.mu.RLock()
	weak := weakOnly(&smb.ecache)
	smb.mu.RUnlock()
	require_False(t, weak)

	// The next write lands on the truncated block.
	seq, _, err := fs.StoreMsg("foo", nil, msg, 0)
	require_NoError(t, err)
	require_Equal(t, seq, tseq+1)
}
```

Path through Truncate:
- With 100-byte payloads in 1,024-byte blocks there are about 7 messages per block, so 30 messages
  make 4-5 blocks.
- `tseq` is the second-to-last message of block 1. So `hasLsm` is true, `removeSmb` is false
  (11893), and 11898 writes no tombstone.
- No message was deleted, so the blocks removed at 11918-11944 and smb itself carry no tombstones
  (11925, 11950). `hasWrittenTombstones` is false (11962), and 12027 makes smb the head.

Red on stock (9e6ca93e, and 229fef14):
- `clearCache` leaves `strong` nil and `weak` zero (7508-7509).
- `prevMatching` (11859) and `smb.truncate` (7269, 7377) load with `Set` (9472). `Set` leaves
  `strong` nil, so `weak` is live.
- The deferred `finishedWithCache` (7272) nils `mb.cache`.
- 12027 is a plain assignment. `weakOnly` is true, and `require_False` fails.

Red on B without the fix (revision 2's flag-only setLmb): smb is not the head during those loads,
so step 4 uses `Set` and the outcome is the same.

Green with B (option b): setLmb at 12027 finds `mb.cache` nil and `WouldConvert` true, and calls
`Set(nil)`, which leaves `weak` zero. Option (a) would pass too, through `Hold`. The test checks
the property, not the mechanism.

Why it is not a copy of the code: the helper reads the two fields through reflect, not through
`WouldConvert`, which setLmb uses. `reflect.Value.IsNil` and `IsZero` may read unexported fields.
Only `Interface` and the setters refuse them. The helper therefore compiles and runs on stock.
Ledger seed: if upstream objects to reflect on another package's fields, switch the helper to
`WouldConvert()` once B lands. The test then no longer compiles on stock, and its red reference
becomes B without the setLmb fix.

Not observable in a unit test: the first write to a newly minted or reloaded head (way 1). The
object is alive through `mb.cache`, so a GC shows nothing. The only difference is the runtime call
inside `Strengthen`. Steps 4, 5 and 7 remove that call by construction, and the rig's conversion
counter (9.7) measures it.

### 9.7 Counters for the rig

- **Conversions, by site.**
  - A scratch counter set `conv[site][inWrite][head]` of atomic uint64s, logged every 10 s.
  - Before each `ecache.Value()` and `ecache.Strengthen()` call in filestore.go, under `mb.mu` as
    each already is, add:

    `if mb.ecache.WouldConvert() { conv[site][mb.inWrite][mb.head].Add(1) }`

    The sites:
    - 5300 `setupWriteCache`;
    - 7501 `clearCache`;
    - 7566 `tryExpireCacheLocked`;
    - 8126 `Strengthen`, in the B-off build only;
    - 8968 `indexCacheBuf`;
    - 9172 `flushPendingMsgsLocked`;
    - 9299 `cacheAlreadyLoaded`;
    - 9618 `cacheLookup`;
    - 10853 `cacheSize`.

    `WouldConvert` reads two fields and makes no runtime call, so the counter cannot itself park.
  - `mb.inWrite` is a scratch bool on msgBlock, protected by `mb.mu`. It is set at the top of
    `writeMsgRecordLocked` (8062) and cleared by a defer. It covers that function's
    `ensurePerSubjectInfoLoaded`, `setupWriteCache` and sync flush, all under `fs.mu` and `mb.mu`
    on the write path. Tombstones count too (`writeTombstone` → `writeMsgRecordLocked`).
  - `wconv` = Σ `conv[*][true][*]`; `rconv` = the rest.
  - The B-off control build carries the flag and a flag-only setLmb, so the head dimension is
    reported in both builds. It does not carry steps 4-7 or setLmb's `Hold` and drop.
  - Criterion with B, on every server:
    - `conv[site][true][*]` = 0 at every site: no conversion on the write path;
    - `conv[site][*][true]` = 0 at every site: no conversion on the head, read or write.

    A non-zero count names its site.
  - Control: the B-off build in the same shape must show `conv[5300 or 8126][true][*]` > 0.
    Otherwise the counter is blind and the run decides nothing. The weak-wait note's dump had 468
    writers parked in `Strengthen` (8126), so the control should fire.
- **setLmb outcomes, by site:** for each of the 10 sites, how many promotions held a cache, dropped a
  weak-only one, or found nothing to do, and how many demotions ran. Drops are option (b)'s cost.
  Each is followed by one cache load, visible in `cloads`.
- **Head memory:** 9.5.
- **GC:** `GODEBUG=gctrace=1` in the nats containers, for forced cycles and mark time, as the
  weak-wait note's section 4 proposes.
- **Stall dumps:** count goroutines in `[GC weak to strong wait]` by first nats frame, write path
  against read path. With B none should be on the write path.
- **Publish and KV-op stalls of 1 s or more inside a GC CPU bump** (the weak-wait note's detector):
  report the write-path ones (target 0) and the rest apart.

### 9.8 What B does not fix

- B removes the write path's park: 474 of the 495 waiters in the weak-wait note's dump. Those are
  the 468 WAL writes, the apply loop's `StoreRawMsg`, and the 5 snapshot-path tombstone writes,
  which go through `writeMsgRecordLocked`.
- It does not remove these:
  - **Readers that revive a weak cache of an older block** under `fs.mu.RLock`, for example
    `LoadNextMsgMulti` → `firstMatchingMulti` (10124-10125, 3234). They park in the window, and a
    writer then waits for them on `fs.mu`.
  - **The fork's interest-removal pre-load** (`loadBlockForRemove`, 6564-6590). It revives under
    `mb.mu` only, but it parks the apply goroutine.
  - **The limits removal** (1 waiter in the dump).
  - **The snapshot `Compact` → `clearCache` path** (20 waiters). `clearCache` revives only to
    recycle the buffer. A separate commit could read only the strong reference there, through a new
    `Strong()` accessor, and leave a weak-only buffer to its GC cleanup. That would remove these 20.
    It is not part of B.
- The root fix is the runtime change the weak-wait note calls fix A. Reporting it upstream needs
  Sami's approval, because it is outside contact.

## 10. Revision 4: D2 per sequence — removals clear pre-acks under a leaf lock of their own

Written 2026-12-21 (clock read 19:13:48Z when writing began), for the brief
`/tmp/natsfix.bnWI44/brief-d2seq.md`. Revised from 19:39:03Z after PlanReview4's round-3 review
(`local://review-design4.md`):
- B1: the test helpers keep norace_2's map-exists check (10.4 step 6).
- B2: stack sampling through the drain, an UNKNOWN floor, and the per-window budget (10.8, 10.9).
- N1-N6: option C called sound, option H (`clMu`), `preAcksOf`, row A computed alone, the leader's
  C-A, the decision rule, and the helper count.

Sources:
- the three rig reports `/tmp/natsfix.bnWI44/rig4-r4{base,gogc50,procs8}.txt`;
- the server logs `/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r4*-nats-{0,1,2}.cl.log`;
- the .4 candidate code `96bfefbf` (release .3 + C1 + C2 `c25db358` + D2 `42ba77e8`), copied to
  `src4/`;
- its counters `de44e1ab`, copied to `src4scratch/`.

stream.go lines are the same at `96bfefbf` and `42ba77e8` for every function named here. New
scripts in this directory:
- `r4_drain.py`: the per-10-s apply budget in the drain; outputs `r4-<run>-nats-N.txt`;
- `r4_preacks.py`: the pre-ack gauge; output `r4-preacks-summary.txt`;
- `r4_sim.py`: the estimate, with its control; outputs `r4-sim-*.txt` and `r4-sim-summary.txt`;
- `r4_lines.py`: a survey of the line types in a log.

### 10.1 What the .4 rig measured

| run, server | removals | runs | smu_rm (s) | pre-ack gauge: before / peak / largest fall in one window / after | C-A max | store lockwait (s) | compaction (s) |
|---|---:|---:|---:|---|---:|---:|---:|
| r4base nats-0 | 3,583,940 | 1,102,307 | 57.8 | 471 / 6,133 / 3,232 / 362 | 8,683 | 59.9 | 25.3 |
| r4base nats-1 | 3,583,940 | 1,102,307 | 187.2 | 9 / 11,632 / 10,378 / 696 | **90,900** | 20.1 | 30.8 |
| r4base nats-2 | 3,584,428 | 1,102,760 | 146.5 | 1,287 / 16,781 / 15,962 / 62 | 2,916 | 43.3 | 28.7 |
| r4gogc50 nats-0 | 3,329,430 | 1,029,746 | 163.5 | 32 / 9,613 / 9,427 / 2 | **99,781** | 29.1 | 31.3 |
| r4gogc50 nats-1 | 3,337,987 | 1,031,983 | 64.7 | 591 / 6,844 / 6,517 / 365 | 8,643 | 51.7 | 27.2 |
| r4gogc50 nats-2 | 3,337,358 | 1,031,489 | 76.6 | 323 / 10,232 / 9,685 / 2 | **92,651** | 76.8 | 32.2 |
| r4procs8 nats-0 | 3,463,427 | 1,181,259 | 198.1 | 3 / 11,600 / 10,286 / 319 | **99,431** | 39.9 | 37.2 |
| r4procs8 nats-1 | 3,610,620 | 1,222,413 | 76.9 | 563 / 7,763 / 7,419 / 375 | 11,343 | 78.0 | 28.3 |
| r4procs8 nats-2 | 3,609,963 | 1,221,845 | 182.8 | 768 / 13,232 / 12,156 / 1 | 17,436 | 14.6 | 29.5 |

Readings that matter for the design:

- **`preacks` in the reports is a gauge summed over about 90 lines.** It is `mset.preAckSeqs.Load()`
  at each 10-s line (infra3663_scratch.go:180), and the reports sum it over the window. The map itself
  held 3-1,287 sequences when the drain began, and rose steadily to 6,133-16,781. On the four servers
  whose backlog passed 90,000, the gauge peaked in the same window as the backlog or the next one, and
  its largest fall (3,232-15,962 on all nine) came 10-20 s after the backlog peak. On all nine that
  fall came at the end of the drain (14:35:06-14:35:52). It held 1-696 afterwards. So D2's count was
  above zero for the whole drain on every server, as 5.2 predicted (rm_fast 0 on 8 of 9; 3,284 on
  r4procs8 nats-2).
- **Where the entries come from.** Session consumers are R3, as revision 3 corrected in 5.2. They
  acknowledge fresh messages before a lagging replica has stored them, so that replica registers a
  pre-ack. clickhouse-notifications still wants those messages, so the entry stays until the drain
  reaches them, at the tail.
- **Only a small share of removals touch a pre-acked sequence.** That share is the sum of the gauge's
  falls: 5,880-16,741 sequences per server, 0.16-0.47% of removals. Most of them fall in the drain's
  last windows (the largest single fall is 3,232-15,962). The other 99.5% or more of removals took
  `mset.mu` for nothing.
- **In the windows that peak, removals wait for the stream lock almost all the time.**
  - r4base nats-1 at 14:34:50: smu_rm 9.08 s of 9.90 s busy.
  - r4gogc50 nats-0 at 14:35:04: 9.30 of 9.91.
  - r4gogc50 nats-2 at 14:35:10: 9.36 of 9.94.
  - r4procs8 nats-0 at 14:35:42: 9.20 of 9.92.

  Each lock acquisition waited 0.65-1.06 ms there, with 22,000-30,000 `ackMsg` calls a second taking
  the same lock as writers. The hold log shows single `ackMsg` holds of 170-193 ms (for example
  r4procs8 nats-0, 14:33:16-14:33:29, `site=ackMsg held=192.77ms`).
- **The next-largest cost of the apply loop is the store's write lock**, not the stream lock: D1's
  `lockwait`, 14.6-78.0 s per server. In r4procs8 nats-0 its longest single wait (192.70 ms, D1 line
  at 14:33:16) equals the longest `ackMsg` hold in the same seconds. [INFERENCE] Both wait for the same
  holder: a consumer that holds its own lock and the store's read lock across `LoadNextMsgMulti`.
  This design does not change that; 10.9 names the counter that decides it.

### 10.2 Decision

Replace D2 part (b) with **D2-seq: the pre-ack map gets its own leaf lock, `preAckMu`, and the removal
paths clear a removed message's pre-acks under that lock only. They never take `mset.mu`.** Part (a)
stays as it is.

This goes beyond the brief's minimum ("take `mset.mu` only when the removed sequence has a pre-ack"),
and the data says it should:
- The sequences that do have a pre-ack are removed exactly when the backlog peaks (10.1).
- At that moment each acquisition of `mset.mu` waits 0.65-1.06 ms.
- So a check that still locks for them leaves up to 10,000-13,000 locked runs at the worst moment
  (10.7).

### 10.3 Options weighed

| option | does a removal take `mset.mu`? | new lock | code and test churn | what correctness rests on | estimated drain residual (10.7) |
|---|---|---|---|---|---|
| **A. `preAckMu`, a leaf mutex for `preAcks`** (chosen) | never | yes, documented in locksordering.txt as a leaf | 8 pre-ack helpers plus a new `clearRemovedPreAcks`, the removal paths, and checkForInterestWithSubject's pre-ack read; tests that read `mset.preAcks` read it through two helpers | plain mutual exclusion on the map: no read or write without one lock | 0 s of stream-lock wait; replayed backlog 0 on 8 of 9 server-runs and 12,594 on r4procs8 nats-0 |
| B. a lock-free index of pre-acked sequences (`sync.Map` of keys), kept by the helpers under `mset.mu` | only for a pre-acked sequence | no | the 5 writing helpers and the removal; no test churn | D2's happens-before chain, now per sequence | 0.0-7.0 s per server; tail stress replays 47,000-83,000 on the four servers that peaked |
| C. `preAcks` itself as a `sync.Map` (outer keys lock-free, inner consumer sets under `mset.mu`) | never | no | every one of the 21 code sites and the value type; a separate length counter; the same test churn as A | sound: a removal only deletes outer keys, inner sets change only under `mset.mu`, and a registration into a detached inner set would need a registration for X after X's removal, which cannot happen (10.5) | as A |
| D. an atomic watermark (the lowest pre-acked sequence); lock only at or above it | when the sequence is at or above it | no | small | conservative check | unknown, and it can fall back to rm_fast 0: 1-1,287 entries survive outside the drain, and removals are not in order |
| E. guard `preAcks` with `isolateMu`, which a removal already holds | — | no | — | reverses the lock order: `ackMsg` holds `mset.mu`, and `isolateMu` must come first (locksordering.txt:57-62). Taking it first in `ackMsg` would serialize every acknowledgement with every write and every removal run | rejected |
| F. keep pre-acks in the store, under `fs.mu` | — | no | a store API change | the store knows nothing of consumers; every store would need it | rejected |
| G. an atomic pointer to an immutable copy, swapped on every change | never, for a miss | no | small | copy-on-write | rejected: one copy of up to 16,781 entries per registration or clear |
| H. reuse an existing leaf lock, `clMu` (locksordering.txt:45-50) | never | no | as A | mutual exclusion, as A | rejected: `clMu` is held across every leader publish proposal (jetstream_cluster.go:13791-13822, through `commitSingleMsg` at 13821) and the leader-change dedupe cleanup (6436-), so removals on the leader would wait behind publishes; `ddMu` nests under it |

Why A, and how far the new lock is essential (AGENTS.md: "absolutely essential", documented, with a
proof of order). Against every lock-based alternative (B, E, F, H) it is essential. Against C it is a
choice of clarity over churn:
- **B leaves the residue at the worst moment.** On the four servers that peaked, the pre-acked tail
  is removed 10-20 s after the backlog peak, while the per-acquisition wait is at the drain's longest.
  The residue also grows with the length of a drain, because the tail holds the fresh messages
  pre-acked during it (about 34 more every second on r4base nats-1, 14:29:30-14:35:00).
- **C reaches A's effect without any named mutex, and it is sound** (the review checked the split).
  A is chosen over C for smaller churn and one plain rule: "the map is read and written only under
  `preAckMu`". C rewrites every access and the value type, needs a second counter for `len`, and its
  safety rests on a split between lock-free outer keys and inner sets under `mset.mu`. C is the
  fallback if maintainers refuse A's lock.
- **No existing lock can take the job.**
  - `isolateMu` and `fs.mu` fail on lock order or layering (E, F).
  - `clMu`, the nearest leaf, is held across every leader publish proposal (H). Removals would then
    wait behind publishes on the leader, which is the wait D2 exists to remove.
- **A follows the precedent this file already documents.** `clsMu`, `clMu`, `ddMu` and
  `mset.batches.mu` each protect one piece of stream state, so that readers and writers need not take
  the stream lock (locksordering.txt:41-55). `preAckMu` is the same pattern, and it is a leaf.

### 10.4 The change (stream.go lines at 96bfefbf, the same at 42ba77e8)

1. **Field** (651-654). Replace `preAckSeqs atomic.Int64` and its comment with:
   ```go
   // preAckMu protects preAcks, so a replica that removes a message can clear the message's pre-acks
   // without the stream lock. It is a leaf: no other lock is taken while it is held.
   preAckMu sync.Mutex
   ```
   Mark `preAcks` (651) "Protected by preAckMu".
2. **The helpers take `preAckMu` themselves.** After this change there are 8 pre-ack helpers, plus
   the new `clearRemovedPreAcks` (step 3). The stream lock becomes optional for them; their callers
   keep it for their own reasons. Change each doc line "Write lock should be held" to "Takes
   preAckMu; the stream lock is optional".
   - `hasPreAck` (9743-9753) is replaced by `preAcksOf`. Its only caller is the `needs` closure of
     `checkForInterestWithSubject` (9698-9701), which runs once per candidate consumer: in the
     no-subject branch (9702-9711) that is every consumer, about 900 on this rig. Read the set once
     per check instead:
     ```go
     // preAcksOf returns the consumers that pre-acked seq, or nil. The set changes only under the
     // stream lock (registerPreAck, clearPreAck), so a caller that holds it may read the set after
     // preAckMu is released; a removal only drops the map's key, never the set's contents.
     // Takes preAckMu; the stream lock should be held.
     func (mset *stream) preAcksOf(seq uint64) map[*consumer]struct{} {
     	mset.preAckMu.Lock()
     	defer mset.preAckMu.Unlock()
     	return mset.preAcks[seq]
     }
     ```
     At the top of `checkForInterestWithSubject`: `pre := mset.preAcksOf(seq)`. In `needs`,
     `_, acked := pre[o]` replaces `mset.hasPreAck(o, seq)`. A nil `o` is never a key, because
     `registerPreAck` returns on it, so this matches `hasPreAck`'s `o == nil` case.
   - `hasAllPreAcks` (9757-9764): lock; `has := len(mset.preAcks[seq]) > 0`; unlock. Then, if `has`,
     return `mset.noInterestWithSubject(seq, subj, nil)`. This releases `preAckMu` before the interest
     check, which takes `clsMu` and consumer locks and calls `preAcksOf`.
   - `clearAllPreAcks` (9768-9771), `clearAllPreAcksBelowFloor` (9787-9794) and
     `clearAllPreAcksInRange` (9799-9806): lock, delete, unlock; drop the `preAckSeqs` stores.
   - `registerPreAck` (9818-9830): the `o == nil` return, then lock, insert, unlock.
   - `clearPreAck` (9834-9845): the `o == nil` return, then lock, delete, unlock.
   - `registerPreAckLock` (9809-9813) is unchanged: `mset.mu`, then `preAckMu` inside
     `registerPreAck`.
3. **Removal paths.**
   - `deleteMsg` (3308) and `eraseMsg` (3366): `mset.clearAllPreAcks(seq)`, which now takes only
     `preAckMu`.
   - `removeMsgs` (3338-3347): replace the `preAckSeqs` branch and its `mset.mu` hold with
     `mset.clearRemovedPreAcks(run, runResults)`, still under `isolateMu`:
     ```go
     // clearRemovedPreAcks clears the pre-acks of the messages a run of removals removed.
     // Takes preAckMu; the stream lock is not needed.
     func (mset *stream) clearRemovedPreAcks(seqs []uint64, results []removeResult) {
     	mset.preAckMu.Lock()
     	defer mset.preAckMu.Unlock()
     	if len(mset.preAcks) == 0 {
     		return
     	}
     	for i, r := range results {
     		if r.err == nil {
     			delete(mset.preAcks, seqs[i])
     		}
     	}
     }
     ```
   - Delete `clearAllPreAcksLock` (9773-9783) and `preAckSeqs`. Nothing else reads them; the rig
     counter that did is replaced (10.9).
4. **Callers unchanged.** Every other site keeps its call and its `mset.mu`:
   - stream.go:3244, 7573-7574, 9436, 9737, 9872, 9880, 9902, 9924 (9700 changes in step 2);
   - jetstream_cluster.go:6002, 6218, 6271, 6292, 13892, 14520, 14541-14542;
   - consumer.go:7172.
5. **locksordering.txt**, after the `isolateMu` paragraph (57-62):
   ```
   The "preAckMu" lock protects a stream's pre-acknowledgements (preAcks), so a replica that removes a
   message can clear the message's pre-acks without the stream lock. It is a leaf: no lock is acquired
   while holding it. The stream lock is optional when taking it.

       stream -> preAckMu
       isolateMu -> preAckMu
   ```
6. **Tests that read the map** read it under `preAckMu`, through two helpers in
   jetstream_helpers_test.go. Every assertion keeps its meaning, the map-exists check included:
   ```go
   // preAckState reports whether mset's pre-ack map exists, how many sequences it holds, and how
   // many consumers pre-acked seq.
   func preAckState(mset *stream, seq uint64) (exists bool, seqs, consumers int) {
   	mset.preAckMu.Lock()
   	defer mset.preAckMu.Unlock()
   	return mset.preAcks != nil, len(mset.preAcks), len(mset.preAcks[seq])
   }

   // preAcksDump formats mset's pre-ack map for a test log.
   func preAcksDump(mset *stream) string {
   	mset.preAckMu.Lock()
   	defer mset.preAckMu.Unlock()
   	return fmt.Sprintf("%+v", mset.preAcks)
   }
   ```
   Sites:
   - jetstream_cluster_1_test.go:10054-10057: `_, numPreAcks, numSeqPreAcks := preAckState(mset, seq)`
     replaces the read-locked block.
   - jetstream_test.go:30143-30146 and 30151-30154: `_, _, n := preAckState(mset, 4)`, then
     `require_True(t, n > 0)` and later `require_Equal(t, n, 0)`.
     - A key exists exactly when its set is non-empty: `registerPreAck` always adds a consumer, and
       `clearPreAck` deletes the key when the set empties. So this keeps `_, ok := mset.preAcks[4]`'s
       meaning.
     - Drop the two `preAckSeqs` asserts.
   - norace_1_test.go:7574-7575, the debug log:
     `if _, n, _ := preAckState(mset, 0); n > 0 { t.Logf("%v preAcks %s\n", s, preAcksDump(mset)) }`.
     This keeps the map's contents in the log.
   - norace_1_test.go:7865-7867 and 7973-7975: `_, numPreAcks, _ := preAckState(mset, 0)`.
   - norace_2_test.go:226-240:
     - `exists, _, _ := preAckState(mset, 0)` replaces `preAcks := mset.preAcks`, and
       `if !exists` keeps the "Expected to have preAcks by now" check (227-231);
     - `_, lp, _ := preAckState(mset, 0)` replaces the later `len(mset.preAcks)`.

     The map is created lazily by `registerPreAck` and never set back to nil, so "exists" keeps
     the old non-nil meaning. The checkFor iteration can satisfy both conditions, as before.

### 10.5 Correctness

- **The map is never read or written without `preAckMu`** (10.4 steps 2-3). So there is no data race,
  whichever other locks a caller holds.
- **A removal of X touches only `preAcks[X]`.** Every other access to that key falls in one of four
  cases:
  - *Registration* happens only while X > LastSeq (stream.go:9871-9872), so before X is stored. A
    removal finds X only after it is stored. On the ordinary path X is stored under `mset.mu`
    (`processJetStreamMsgWithBatch`). In catch-up, `processCatchupMsg` takes `mset.mu` again after
    `StoreRawMsg`, at jetstream_cluster.go:14573-14574. Catch-up and delete apply share one
    goroutine. So no registration for X comes after X's removal, and the removal leaves no stale
    entry (5.2's chain; now it decides only that, not safety).
  - *Store-time checks* of X (`hasAllPreAcks` at 7573 and 14541) happen before X is stored, in log
    order.
  - *An acknowledgement of X* that runs during X's removal (`ackMsg` → `clearPreAck(o, X)`, then the
    interest check of X) concerns a message that lost all interest; the leader proposed its delete
    for that reason. Whether it sees `preAcks[X]` before or after the removal clears it, its only
    possible action is to propose X's delete again. That is applied as not found, as it already is
    today when two acknowledgements race.
  - *Range clears* (purge, compact, snapshot, catch-up skips) delete keys idempotently with the
    removal.
- **No message that lost its last interest is kept, and none still wanted is removed.** The decision
  to remove is unchanged (`ackMsg` → `noInterest` → `needAck`). Pre-acks enter that decision only for
  their own sequence. A removal clears only the entry of a message already removed.
- **Pending, redelivery and num-pending** are not touched: D2-seq is stream-side only. C2 is
  unaffected.
- **The set `preAcksOf` returns is read after `preAckMu` is released.** That is safe for two reasons:
  - Its only writers, `registerPreAck` and `clearPreAck`, hold `mset.mu`, which the interest check's
    callers hold too (ackMsg 9889, store-time 7573, catch-up 14541, the walk at consumer.go:7203-7205
    at 96bfefbf).
  - A removal, or a range clear, only drops the map's key and never touches the set.
- **Lock order.** Proof that `preAckMu` adds no cycle:
  - Every critical section under it is map operations only. There are 8 helpers: `preAcksOf`,
    `hasAllPreAcks`, the three clears, `registerPreAck`, `clearPreAck`, and `registerPreAckLock`,
    which takes it through `registerPreAck`. Add `clearRemovedPreAcks`.
  - None calls a function that takes a lock, sends on a channel or touches the store.
    `hasAllPreAcks` releases it before `noInterestWithSubject`.
  - So no edge leaves `preAckMu`, and a lock with no outgoing edge cannot be on a cycle.
  - It is entered under `mset.mu` (every caller listed in 10.4 steps 2 and 4), under `isolateMu`
    (`removeMsgs`, `deleteMsg`, `eraseMsg`), or under nothing.

### 10.6 Red tests

Run each against `42ba77e8`, the D2 commit the brief names, and against `96bfefbf`. Each must fail
there for the reason given and pass with D2-seq.

**T1** (jetstream_test.go): pre-acks for other sequences must not make a removal wait. This is the
brief's red test.
```go
func TestJetStreamRemoveMsgWithOtherPreAcksTakesNoStreamLock(t *testing.T) {
	s := RunBasicJetStreamServer(t)
	defer s.Shutdown()
	nc, js := jsClientConnect(t, s)
	defer nc.Close()

	_, err := js.AddStream(&nats.StreamConfig{Name: "TEST", Subjects: []string{"foo"}, Retention: nats.InterestPolicy})
	require_NoError(t, err)
	mset, err := s.globalAccount().lookupStream("TEST")
	require_NoError(t, err)
	o, err := mset.addConsumer(&ConsumerConfig{Durable: "C", AckPolicy: AckExplicit})
	require_NoError(t, err)
	for range 3 {
		_, err = js.Publish("foo", nil)
		require_NoError(t, err)
	}
	// A pre-ack for a message the stream has not stored yet.
	mset.registerPreAckLock(o, 100)

	mset.mu.RLock()
	defer mset.mu.RUnlock()
	errCh := make(chan error, 1)
	go func() {
		_, err := mset.removeMsg(1)
		errCh <- err
	}()
	select {
	case err := <-errCh:
		require_NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("removing a message without a pre-ack waited for the stream lock")
	}
}
```
Red on 42ba77e8 and 96bfefbf: the count is 1, so `clearAllPreAcksLock` takes `mset.mu.Lock()` behind
the test's read lock. The production change that makes it fail is any lock of `mset.mu` on the
removal path.

**T2** (jetstream_test.go), `TestJetStreamRemoveMsgsWithOtherPreAcksTakesNoStreamLock`: T1 with
`mset.removeMsgs([]uint64{1, 2})`, asserting two results with `removed` true. This is D1's run path,
which delete apply uses (jetstream_cluster.go:6039). Red on both bases: `removeMsgs` takes `mset.mu`
at 3340.

**T3** (jetstream_test.go), `TestJetStreamRemoveMsgClearsItsPreAckWithoutStreamLock`. This is the test
that pins A over B.
1. Use consumers A and B.
2. `mset.registerPreAckLock(oA, 4)`, then publish message 4. B still wants it, so the entry stays.
3. Hold `mset.mu.RLock()`. `mset.removeMsg(4)` must return within 2 s.
4. Release, then `preAckState(mset, 4)` must report 0 sequences and 0 consumers for 4.

Red on both bases (the count is 1). It is also red on option B, which locks for a pre-acked
sequence.

**T4** (jetstream_cluster_3_test.go), `TestJetStreamClusterDeleteApplyWithPreAcksTakesNoStreamLock`:
the cluster form of T1 and T3.
1. Use an R3 interest stream, and an R3 durable created before 10 messages are published.
2. On a follower (`c.randomNonStreamLeader`), call `registerPreAckLock(o, 1000)` and
   `registerPreAckLock(o, 2)`, as `TestJetStreamClusterClearAllPreAcksOnRemoveMsg` registers for stored
   messages.
3. Hold the follower's `mset.mu.Lock()`. `js.DeleteMsg` 1 and 2.
4. The follower must hold 8 messages within 2 s.
5. After unlock, `preAckState(mset, 2)` must report 1 sequence (1000 remains) and 0 consumers for 2.

Red on both bases: the follower's `removeMsgs` blocks at `mset.mu.Lock()`.

**T5 guard** (jetstream_test.go, meaningful under `-race`), `TestJetStreamPreAcksRemovalRacesAcks`.
- One goroutine removes stored messages 1..500 in runs of 4 (`removeMsgs`).
- Another goroutine, at the same time, registers pre-acks for 1000..1499 with `registerPreAckLock`,
  clears every other one under `mset.mu` with `clearPreAck`, and runs the interest check through
  `preAcksOf`.
- At the end, `preAckState` reports exactly the 250 that were not cleared.

It passes on both bases, where removals take `mset.mu`. It fails under the race detector for any
future removal path that deletes from the map without `preAckMu`, for example a careless form of B
or D.

**Existing tests, kept and green:**
- `TestJetStreamRemoveMsgWithoutPreAcksTakesNoStreamLock`;
- `TestJetStreamRemoveMsgsWithoutPreAcksTakesNoStreamLock`;
- `TestJetStreamRemoveMsgClearsItsPreAck` (accessor change only, 10.4 step 6);
- `TestJetStreamClusterDeleteApplyTakesNoStreamLock`;
- `TestJetStreamClusterClearAllPreAcksOnRemoveMsg` (accessor change);
- `TestNoRaceJetStreamClusterDifferentRTTInterestBasedStreamPreAck` and the norace interest tests
  that read the map (accessor change);
- `-run 'PreAck|RemoveMsg|DeleteApply|Interest'` in the targeted run.

**Benchmark.** Add a `preacks=0|1` dimension to `BenchmarkJetStreamDeleteApplyWithAckWriters`
(jetstream_benchmark_test.go:2498). With 1, register one pre-ack for message `last+1000` before the
timer. On 42ba77e8, preacks=1 should fall back to the pre-D2 rates (3,806-5,588 deletes/s with 4 or
16 writers, the D2 commit message). With D2-seq, preacks=1 should match preacks=0.

### 10.7 Estimate of the drain effect

`r4_sim.py` replays each drain window by window, in raft indices: one delete run carries 2.9-3.3
deletes.
For each window:
1. It takes the apply loop's busy time, subtracts the stream-lock wait in removals, and adds back
   what each option still waits.
2. It divides the indices the loop applied by the result, which gives the indices it could apply
   per second.
3. It replays the backlog against the committed indices of that window.

**Control.** The same replay with nothing removed reproduces the measured peak on the four servers
that peaked:

| server | measured peak | control replay |
|---|---:|---:|
| r4base nats-1 | 90,900 | 84,525 |
| r4gogc50 nats-0 | 99,781 | 96,139 |
| r4gogc50 nats-2 | 92,651 | 88,845 |
| r4procs8 nats-0 | 99,431 | 97,356 |

So the replay can see the failure. It is blind to backlogs below about 10,000, which build and clear
inside one 10-s window (the other five servers: control 0-12,101 against 2,916-17,436 measured).

| | A (`preAckMu`) | B (index; lock on a hit) |
|---|---|---|
| smu_rm per server per drain (measured 57.8-198.1 s) | 0 (a `preAckMu` wait of microseconds instead) | 0.0-1.6 s if hits are spread as the gauge falls; 2.1-7.0 s with every applied publish counted as a hit |
| share of removal runs that lock | 0 | 0.07-1.09% (gauge falls), at most 5.8-7.2% |
| replayed backlog peak, all 9 server-runs | computed with no removal wait at all: 0 on 8 of 9; 12,594 on r4procs8 nats-0 (14:33:22, where 5.8 s of the window went to other costs, 2.65 s of them the store's write lock) | 0 on 8 of 9; 12,594-12,864 on r4procs8 nats-0 |
| stress: half the removed wait comes back elsewhere (most likely the store's write lock) | 51,401 / 79,355 / 50,417 / 74,318 on the four servers that peaked; 0-1,227 on the rest | same |
| stress: every pre-acked run lands in the two burst windows at the drain's worst wait (0.71-1.06 ms) | does not apply: no stream-lock wait on a hit | 47,104 / 82,947 / 61,130 / 59,379 on the four servers that peaked |

So, if the commit rate stays as measured:
- A removes all 58-198 s of `smu_rm`.
- The replayed backlog stays under 13,000 in every window, against the 90,900-99,781 that preceded
  the losses. It stays under 80,000 even if half the removed wait reappears at the store's lock.
- B also gets the expected case under 13,000, but its tail stress comes within 17,000 of the pause
  threshold.

Limits of the estimate:
- The commit rate is taken as measured. A faster follower does not raise it, since the leader and
  either follower make quorum.
- The other costs are taken per index as measured. If the store's write lock absorbs more, the
  half-wait stress is the bound shown.

### 10.8 What the next rig run must show

Pass criteria. Each has a control that can fail:

1. **No server's C-A reaches 50,000 in any window**, the stream leader's included: a leader backlog
   delays every publish acknowledgement, which is how gate8 lost publishes. Also, no "Quorum paused"
   line, and 0 lost publishes, as in limitsref2. Control that the drain happened:
   clickhouse-notifications goes from about 5.5M pending to 0, and the removals sum to about
   3.3-3.6M per server.
2. **Removals take no stream lock, checked on a sample set that is large enough.** With D2-seq the
   removal sites hold no `mset.mu` acquisition, so no timer can show a wait there. The check is
   therefore the apply goroutine's stacks, sampled every 2 s through every drain window (10.9).
   - Count the drain samples: those taken in a window with `dels` above 1,000 that contain the
     stream's apply goroutine. A 900-s drain gives about 450 per server.
   - With fewer than 100, print **UNKNOWN** for this criterion, and name the server and the windows
     that were not sampled.
   - Otherwise the criterion passes when no drain sample shows
     `sync.(*RWMutex).Lock < (*stream).removeMsgs`, `< (*stream).deleteMsg` or
     `< (*stream).eraseMsg`.
   - Control: the r4 runs show that frame in their samples (for example r4procs8 nats-0, sample=2
     and 4 at 14:33:24-29), so the classifier can find it.
   - The regression guard in code is T1-T4, not a counter.
3. **The pre-acked tail was exercised.** On each server, removals that found a pre-ack (`pam_hits`,
   10.9) sum to more than 1,000, mostly at the end of the drain. Without that, the run did not test
   the case that decided A over B. **Superseded by 11.3:** pre-acks are cleared by the interest check
   before a removal reaches them, so this rig cannot meet it. The replacement criterion is there.

**The primary readout is the per-window budget of the apply loop** (10.9), with its remainder.
Criteria 1-3 say whether the gate passed; the budget says what held the loop back in the windows
that matter.

**Decision rule for a peak between 50,000 and 100,000.** The half-wait stress allows this
(51,401-79,355 on the four servers that peaked). The gate then fails on criterion 1. Read the budget
of the windows in which the backlog grew, and pick the next change by its largest named term:
- **`lockwait` (the store's write lock)**: the next change targets the `fs.mu` read holder that the
  read-hold log names, for example a consumer's `LoadNextMsgMulti` held with `o.mu` and
  `fs.mu.RLock`, or `ackMsg`'s `SubjectForSeq`.
- **`cmptime`**: compaction off the removal path, C3 (section 3).
- **`smu_pub` or `smu_sdel`**: the stream-lock holder that the hold log names, most likely `ackMsg`,
  using 10.9's split of its hold.
- **The remainder above 30% of busy**: no code change until the STACK samples of those windows name
  it.

A peak at or above 100,000, or a "Quorum paused" line, is read the same way.

### 10.9 Counters for the next run

Replace `rm_locked`, `rm_fast`, `smu_rm` and `preacks=mset.preAckSeqs.Load()` (infra3663_scratch.go:61,
64, 170, 180; the removal sites in the de44e1ab diff of stream.go). With D2-seq `smu_rm` has no site
left to time: it would read 0 by construction, so it is removed, not kept as an alarm. The new
counters are these:

- **`pam_rm_n`, `pam_rm_wait`, `pam_rm_maxwait`:** acquisitions of `preAckMu` by removals and their
  wait. Time only when `TryLock` fails, so the uncontended path costs nothing.
- **`pam_hits`:** removed sequences that had a pre-ack; criterion 3's control.
- **`pam_ack_wait`, `pam_maxhold`:** `preAckMu` waits on the acknowledgement path (again only when
  `TryLock` fails), and its longest hold. The range clears iterate the whole map.
- **`preacks`:** `len(mset.preAcks)` read under `preAckMu` at each line. The report shows it as a
  gauge (max and last value), not a sum.
- **Stack sampling through the drain (criterion 2).**
  - Today `apLoop` samples only while commit − applied exceeds 20,000 (`apLagSample`,
    infra3663_scratch.go:31, 188-197), at most 150 times per process (32). A drain that keeps up is
    then never sampled.
  - Move sampling to its own goroutine with a 2-s ticker. It samples when the last APPLY window had
    `dels` above 1,000 (an atomic flag `apLoop` sets) or the lag exceeds 20,000.
  - Raise the cap to 600 per process: 450 for a 900-s drain, plus 150 for lag outside it.
  - Tag each sample with the window it fell in, so the report can count drain samples.
- **The per-window budget.** All terms are emitted on the APPLY line, for the same 10-s window and
  for the notification stream only. Today D1's counters are global and logged on their own 10-s timer
  (`rmLog`), so they need to move into `apLoop`'s window and be gated to the stream. With
  disjoint terms:

  `busy = isowait + warm + lockwait + (hold − cmptime) + cmptime + cbtime + pam_rm_wait + smu_dres + smu_sdel + (msgtime − smu_pub) + smu_pub + remainder`

  - Two terms nest inside others, so the formula subtracts them:
    - `cmptime` is timed inside `hold`: compaction runs under `fs.mu` in `removeMsgFromBlock`
      (counters-filestore.diff:117-131).
    - `smu_pub` is timed inside `msgtime`: the publish entry's stream-lock wait is inside
      `applyStreamMsgOp`.
  - `smu_snap` is left out: `doSnapshot` runs after `applyStreamEntries` returns, outside `busy`.
  - The remainder is everything no counter names: entry decoding, the removal's own CPU outside the
    store lock, purge entries and anything new.
  - Report the remainder for every window, with its share of busy. A limiter that no counter names
    shows up there.
- **Kept:** the apply loop's stream-lock waits by site (`smu_pub`, `smu_snap`, `smu_sdel`,
  `smu_dres`); D1's `coldloads`, `revived`, `reads`; C2Q; the hold and stall watch.
- **New, to name the next limiter (the store's write lock, 14.6-78.0 s; 10.1):**
  - Log each read hold of the stream's `fs.mu` over 50 ms with its site: `LoadNextMsgMulti`,
    `SubjectForSeq`, `loadBlockForRemove`, `NumPendingMulti`, others.
  - Split `ackMsg`'s `mset.mu` hold into time in `SubjectForSeq` and time waiting for consumer locks
    in `needAck`. The 170-193-ms `ackMsg` holds also delay publishes on the leader (`smu_pub`
    9.1-10.5 s per drain on the servers that led).

### 10.10 What D2-seq does not change

- **The store's write lock** (D1 `lockwait`, 14.6-78.0 s), **inline compaction** (25.3-37.2 s; C3,
  section 3) and **block loads** (984,832-1,178,599 cold loads, nearly all revived caches) are
  untouched. The half-wait stress shows the margin if one of them takes over.
- **Long `ackMsg` holds of `mset.mu`** stay. They no longer stall removals, but they still delay
  publishes and the other stream-lock users on the leader. 10.9's split decides whether that comes
  from the store read or from consumer locks.
- C1, C2, D1, W1 and D2 part (a) are unchanged.

## 11. Revision 5: what r5 says holds the apply loop back now

Written 2026-12-21; the clock read 23:15:34Z when writing began. It answers the brief
`/tmp/natsfix.bnWI44/brief-design5.md`. W2 was revised from 23:43:51Z after PlanReview4's review of
this section (`local://review-design4.md`):
- B1: W2-a's hook;
- B2: every read path bounded, with a full contract;
- B3: the test double;
- notes on N1's catch-up case, the per-pass raft node, the debug=1 parser, the stop-the-world
  histogram, and the controls of rules 6-8.

A second review closed B1-B3 and raised B4, the single-filter first-call skip. W2 was revised again
from 23:59:01Z: that skip is now the `psim` total test alone when `stop` is below the last sequence,
W2-a drops each block's per-subject state, and W2-c tests the skip directly.

A third review approved W2 (2026-12-22) with two non-blocking corrections, made at 00:03:16Z: option
(a)'s rejection reason was wrong, since a bounded search that misses writes no `fblk`, and the tests
now compute their block bound instead of assuming a messages-per-block count.

Sources:
- the r5 report `/tmp/hubcap-smoke.l80SA3/r5-report.out`;
- logs and analyses `/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r5{base,base2,procs8}-*`;
- the D2-seq build `7578020b`, copied to `src5/`;
- its counters `6d9aa8cc`, copied to `src5scratch/` (counter diff `src5scratch/counters.diff`).

Lines below are lines of `7578020b`, unless they name `6d9aa8cc` (the counted build) or
`229fef14`. New scripts in this directory, each with its output:

| script | output | what it does |
|---|---|---|
| `r5_totals.py` | `r5-totals.txt` | per-server drain totals: APPLY and D1 lines joined by window |
| `r5_samples.py` | `r5-samples.txt` | drain samples: the apply goroutine against the interest walk at the same instant |
| `r5_sim.py` | `r5-sim-*.txt`, `r5-sim-summary.txt` | the window replay of 10.7, with a control |

A "drain window" is an APPLY window with more than 1,000 deletes. All counts below are sums over
drain windows unless the line says otherwise.

### 11.1 Who led what in r5

The cause of each server's load depends on what it led. The last "new stream leader" and "new
consumer leader" lines before the drain, per server log:

| run (drain) | stream leader | clickhouse-notifications leader | hubcap-ids leader |
|---|---|---|---|
| r5base (22:13-22:27) | nats-1 (21:59:33) | nats-0 (21:14:08) | nats-1 (21:09:13) |
| r5base2 (22:14-22:29) | nats-0 (22:00:26) | nats-1 (22:00:26) | nats-2 (21:09:56) |
| r5procs8 (22:13-22:28) | nats-1 (21:59:56) | nats-1 (21:59:56) | nats-1 (21:09:20) |

The follower that peaked in r5base (nats-0, 72,116) leads clickhouse-notifications. So does the
highest follower in r5base2 (nats-1, 21,527). That is the same shape as gate8. In r5procs8 one server
led all three, and the other two were plain followers.

### 11.2 First: the stack sampler stopped the world about every 2 s

This qualifies every r5 number, so it comes before the questions.

**What the sampler does.** Revision 4 asked for stack samples through the drain (10.9).
- `apSample` takes them with `pprof.Lookup("goroutine").WriteTo(&buf, 2)` (6d9aa8cc
  infra3663_scratch.go:530-534), every `apSampleEvery` = 2 s (55).
- Debug level 2 writes every goroutine's stack through `runtime.Stack(buf, true)`, which stops the
  world for the whole dump. [INFERENCE from the Go runtime; not measured in r5.]
- Each server holds 1,427 consumers and about 455 client connections (varz `conns`), so a dump walks
  a very large number of goroutines. [INFERENCE: r5 logged no goroutine count.]

**The holds line up with the samples.** INFRA3663-HOLD and -FSHOLD log a hold of 50 ms or more.
During the drain, most of them end within 50 ms of a drain sample, far more than chance would give,
and those holds are much longer than the rest:

| run, server | holds ending within 50 ms of a sample | expected by chance | median length, aligned | median length, others |
|---|---:|---:|---:|---:|
| r5base nats-0 / 1 / 2 | 55% / 67% / 90% | 3.4-3.5% | 213 / 180 / 122 ms | 59 / 52 / 57 ms |
| r5base2 nats-0 / 1 / 2 | 73% / 48% / 77% | 4.9% | 187 / 202 / 131 ms | 54 / 55 / 56 ms |
| r5procs8 nats-0 / 1 / 2 | 91% / 74% / 93% | 5.0% | 131 / 222 / 116 ms | 83 / 54 / 58 ms |

"Chance" is 100 ms of window per sample, times the samples, over the drain span. The analysis is
inline in this session; its inputs are the HOLD, FSHOLD and SAMPLE lines.

So each sample stopped every goroutine for roughly 120-220 ms, which is 6-11% of wall time during
the drain. Consequences:
- Every wall-clock counter is inflated by that share: busy, warm, lockwait, am_hold.
- Most of the "about 200 ms every 2 s" ackMsg, processJetStreamMsg and LoadNextMsgMulti holds are
  that pause, not their own work. Example: r5base2 nats-0 from 22:20:55.5 to 22:21:17.6 has one hold
  at each 2-s step, twelve in all, of 136-252 ms.
- Every publish in flight during a dump waited up to about 0.2 s. That probably contributed to
  r5base2's late CI copies (publishes of 1,031-1,201 ms at 22:21:07 and 22:23:01, leader nats-0). I did not
  isolate it.
- Proportions between counters are roughly preserved, because the pause stops all of them alike.
  The replays in 11.5-11.7 keep it, so they err on the slow side.

**Fix for the next run (scratch only).**
- **Sample with `WriteTo(&buf, 1)`.** That is the goroutine profile collected concurrently (Go 1.19
  and later). [INFERENCE: the builder confirms in the scratch build that a debug=1 sample does not
  show in the stop-the-world metric below, where a debug=2 sample does.]
- **Rewrite the sample parser for the debug=1 format.** apSample's parser (6d9aa8cc
  infra3663_scratch.go:539-561) splits on goroutine headers with an id and a state, and tests idleness
  by `[select`. debug=1 has neither. The output is groups separated by blank lines:
  - an `N @ 0x… 0x…` line, where N goroutines share the stack;
  - a `# labels: {…}` line;
  - one `#\t0x…\tfunction+0x…\tfile:line` line per frame, innermost first.

  The parser keeps the groups whose labels name the stream with `type: stream`, takes the frames'
  function names, and counts N goroutines for the group. "Idle" becomes "the innermost frames are
  `runtime.gopark` under `runtime.selectgo`". `r5_samples.py` and `crosstab.py` key on the same
  frame names. The next analysis reads groups with counts instead of goroutine lines.
- **apHolders** (infra3663_scratch.go:476) also dumps at debug=2, up to 40 times per process. It moves
  to debug=1 too. It tells waiters by their innermost frames (`sync.runtime_Semacquire*`,
  `sync.runtime_SemacquireRWMutex*`) instead of the goroutine state, and is capped at 10 dumps per
  process.
- **Log each dump's `WriteTo` duration.** The analysis excludes the deliberate debug=2 window (below)
  and those dumps from the hold criteria.
- **Stop-the-world time per window.** `/sched/pauses/total/other:seconds` (runtime/metrics) is a
  `Float64Histogram` of single non-GC pauses. Per 10-s window, log:
  - the sum of (bucket midpoint × count change), using the lower bound for the last, unbounded
    bucket;
  - the count of pauses;
  - the highest bucket that changed.
- **Control:** one drain window sampled at debug=2 on purpose. Its stop-the-world sum must reach 5% of
  wall time or more (11.2 predicts 6-11%). Otherwise the metric is blind and rule 8 reads UNKNOWN.

### 11.3 Criterion 3: the counter is right, the criterion was not

**The counter counts what it says.** `pam_hits` is incremented in `clearRemovedPreAcks` when a
removed sequence still has a `preAcks` key (6d9aa8cc stream.go:9828-9830). `deleteMsg` and
`eraseMsg` count through `apClearRemovedPreAck` (6d9aa8cc infra3663_scratch.go:333-348).
`pam_rmo_*` was 0 everywhere, because no removal went through `deleteMsg` on the notification stream.
So `pam_hits` covers every removal path. It is not a scope error.

**Pre-acks are cleared before the removal reaches them.**
- When a server applies a consumer's acknowledgement, `ackMsg` runs the interest check:
  - `clearPreAck(o, seq)` at stream.go:9881;
  - then `noInterest`. When no consumer needs the message any more, the check ends in
    `mset.clearAllPreAcks(seq)` (9731).
- So the pre-acks of a message are gone once the last acknowledgement is applied on that server. The
  removal comes later: the leader proposes it only after applying those acks (9908-9935).
- A removal finds a pre-ack only if it overtakes the last acknowledgement's apply on that server, and
  only for a message that was acknowledged before it was stored there.
- The drain removes hour-old messages, which nobody acknowledged before they were stored. Their
  pre-acks never exist, so the drain cannot test the case.
- The pre-acked sequences in the gauge (peaks 396-18,624 per server) are fresh messages. Session
  consumers acknowledged them early, and clickhouse-notifications reaches them only at the drain's
  tail, by acknowledgement, in the interest check.
- The same clear sat in r4's code (96bfefbf stream.go:9737). It is not a C2 or D2-seq change, and
  not a rig change.
- Measured: `pam_hits` was 0-158 against 1.03-1.54 M removal runs per server (`pam_rm_n`).

**Two corrections to revision 4.**
- 10.1 attributed the gauge's falls (3,232-15,962 in one window) to removals. They are the interest
  check's clears when clickhouse-notifications' acknowledgements reached those sequences.
- The argument in 10.3 that option B "leaves the residue at the worst moment" rested on that
  attribution, so it is withdrawn. B would almost never have locked either.
- A stays: it is the simpler invariant, criterion 2 passes on all nine servers, and `preAckMu`
  cost almost nothing. Its waits totalled 5-337 ms per server per drain across `pam_rm_wait`,
  `pam_ack_wait` and `pam_rmo_wait`. The longest single waits (up to 211 ms, r5base nats-0) line up
  with sampler pauses.

**Replacement for criterion 3.** This rig cannot reach D2-seq's hard case: a removal of a
still-pre-acked sequence. Unit tests T3-T5 (10.6) carry it. The run's criterion becomes:

> `preAckMu` is never a wait: on every server, `pam_rm_wait + pam_ack_wait + pam_rmo_wait` below
> 1 s per drain, and no window's `pam_rm_maxwait` above 5 ms outside a sampler pause.

Control: r5's own numbers (5-337 ms) show the counters are live, since the TryLock-failure path
fired on every server.

### 11.4 `warm`: first-touch disk reads, by whichever path touches the block first

**What it times.**
- `warm` is the time in `loadBlocksForRemove` (filestore.go:6540-6561). That is before each run of
  removals takes the store's write lock (counter at 6d9aa8cc counters.diff:183-187).
- `loadBlocksForRemove` calls `loadBlockForRemove` (6564-6590) for the run's blocks:
  - `cacheNotLoaded` revives a weakly held cache (counted `revived`);
  - otherwise `loadMsgsWithLock` reads the 8-MiB block file (counted `reads`, with `readtime`;
    counters.diff:246-263).

**Nearly all of warm is disk reads** (`r5-totals.txt`):

| server | role | warm (s) | disk reads | read time (s) | per read | revived | am_subj (s) |
|---|---|---:|---:|---:|---:|---:|---:|
| r5base nats-0 | follower, clickhouse leader | 135.1 | 5,455 | 133.9 | 24.6 ms | 1,496,635 | 11.5 |
| r5base nats-1 | stream leader | 3.3 | 3 | 0.0 | — | 1,502,074 | 168.4 |
| r5base nats-2 | follower | 68.6 | 5,446 | 67.7 | 12.4 ms | 1,497,404 | 174.7 |
| r5base2 nats-0 | stream leader | 2.5 | 0 | 0 | — | 1,325,526 | 155.3 |
| r5base2 nats-1 | follower, clickhouse leader | 122.3 | 4,897 | 121.3 | 24.8 ms | 1,320,121 | 19.1 |
| r5base2 nats-2 | follower, hubcap-ids leader | 28.2 | 4,549 | 26.3 | 5.8 ms | 1,312,175 | 170.0 |
| r5procs8 nats-0 | follower | 119.2 | 3,924 | 118.5 | 30.2 ms | 1,030,664 | 7.7 |
| r5procs8 nats-1 | leader of all three | 2.0 | 4 | 0.0 | — | 1,034,070 | 21.8 |
| r5procs8 nats-2 | follower | 109.0 | 4,008 | 108.4 | 27.1 ms | 1,030,558 | 4.1 |

- Warm minus read time is 0.6-3.3 s per server for 1.0-1.5 M revivals, about 1-2 µs each. So the
  weak cache, and fix B (placement CONSUMER), have nothing to do with warm.
- 3,924-5,455 reads of 8 MiB on a follower is 33-46 GB: about one disk read per block of the drained
  range. The stream is 48.6 GB in 8-MiB blocks.
- Runs of 2.4-2.7 deletes (3.66 M deletes in 1.34-1.53 M runs) do not multiply the reads. Each run
  after the first in a block revives the cache the run before left.

**Why the leader reads nothing and the followers read everything.** Each block is read from disk
once per server, by whichever path touches it first after the page cache dropped it. Which path that
is depends on the server's role.
- **The stream leader.** Its `ackMsg` reads the subject (`SubjectForSeq` under the stream lock,
  `am_subj` 155-168 s on the base-run leaders) right before it proposes the removal. Its removal then
  finds the block in the cache. The leader pays the disk read in `ackMsg`, under `mset.mu`, not in
  `warm`.
- **A follower that leads clickhouse-notifications.** Its `ackMsg` finds blocks still warm from that
  consumer's delivery (`am_subj` 11.5-19.1 s). The removal comes only after hubcap-ids has also
  acknowledged, by which time the block has left both caches. So it pays 24.6-24.8 ms per read in
  `warm`.
- **A plain follower in the base runs.** Its `ackMsg` touches the block first (`am_subj` 170-175 s)
  and pays there. The removal often finds it in the page cache: 5.8-12.4 ms per read.
- **The r5procs8 followers.** Acknowledgements were applied after the removal (11.6), so `ackMsg`
  read no subject (`am_subj` 4.1-7.7 s), and the removal paid 27-30 ms per read.

**Options weighed.** PF and PF8 below are estimated with the `r5_sim.py` replay (11.7):

| option | effect on reads | verdict |
|---|---|---|
| a whole run per block load; removals ordered by block | none: reads are already about one per block, and deletes arrive in near-sequence order | rejected |
| hold a block's cache strong while removals are queued for it | none where it matters: the block went cold before its removal was committed, while the second broad consumer had not yet acknowledged; commit-to-apply is seconds | rejected |
| remove without reading the block (subject and size from an index) | removes warm | rejected: needs a per-message index on disk, an on-disk format change (AGENTS.md) |
| **PF: read ahead the next block** when a removal had to read one from disk. A goroutine reads block k+1's file into the page cache, holding no store lock and changing no store state | the next load becomes a page-cache read; estimated at 2 ms per read (PF) and 8 ms (PF8) | **ready, built on the trigger in 11.7** |

### 11.5 `lockwait`: the stream's interest walk holds the store's read lock across many blocks

**Whose read it is.** It is not a consumer's delivery scan. It is the stream's interest walk:
`walkInterestState` → `checkInterestFloors` → `store.LoadNextMsgMulti(union, seq, &smv)`
(stream.go:9275-9321, 9346-9477, call at 9393). `union` is the union of every walking consumer's
filters (9353-9375).

`r5_samples.py` cross-tabulates the drain samples. In those where the apply goroutine waited for the
store's write lock, this is how often the walk goroutine was inside `LoadNextMsgMulti` at the same
instant:

| run | nats-0 | nats-1 | nats-2 |
|---|---|---|---|
| r5base | 16 of 54 | 62 of 68 | 10 of 15 |
| r5base2 | 123 of 135 | 72 of 109 | 77 of 82 |
| r5procs8 | 9 of 18 | 69 of 80 | 0 of 7 |

- On 6 of 9 servers that is two thirds or more.
- The exception is r5base nats-0, where 29 of the 54 had no walk running. That server leads
  clickhouse-notifications. [INFERENCE] The holder there is that consumer's own delivery read
  (`getNextMsg` → `LoadNextMsgMulti`), which the sampler cannot see: it records stream-labelled
  goroutines only (6d9aa8cc infra3663_scratch.go:541).
- Walks ran most of the drain: 216-582 s of walk time per server in the base runs (`r5-totals.txt`).
- 99% of FSHOLD lines name the site `LoadNextMsgMulti` (r5 logs).

**Why one read is long.**
- `LoadNextMsgMulti` takes `fs.mu.RLock` once (filestore.go:10124-10125). It walks blocks from the
  start block until one has a message matching the sublist (10160-10194), loading each block it
  passes, from disk when cold.
- It skips ahead through the subject index only on the first call (10136-10158, when start ≤
  FirstSeq), and once after the first block misses (10180-10192). It skips only when the index says
  no block in between has a match.
- With about 1,400 session filters spread over the stream, the index rarely allows a skip. The next
  match can be many blocks away. One call then holds the lock for blocks × (read + scan).
- During the drains the holds were 50-560 ms. The longest, 2,877 ms on r5procs8 nats-1 at
  22:26:24-22:26:27, came after the drain stopped, on the stream leader.
- `checkInterestFloors` checks W1's lag test only between calls, and only every
  `interestWalkApplyCheckEvery` reads (9384). It cannot shorten one call.

**How a long read reaches publishes.** While a walk read holds `fs.mu.RLock`:
1. The apply loop's `RemoveMsgs` waits for the write lock (`lockwait`).
2. Because Go's RWMutex blocks new readers behind a waiting writer, `ackMsg`'s `SubjectForSeq` read
   then waits as well, while `ackMsg` holds `mset.mu`.
3. Publishes (`processJetStreamMsg`) wait for `mset.mu`.

r5base2 nats-0 at 22:20:55.52: FSHOLD `LoadNextMsgMulti` 205.6 ms, and in the same millisecond HOLD
`ackMsg` 205.7 ms with `subj=205.6ms`. r5procs8 nats-1 at 22:26:27.21: FSHOLD 2,877 ms with
`processJetStreamMsg` held 2,868 ms; seven publishes waited 1.2-2.8 s.

**Options weighed.**
- **W2, a bounded read for the walk (chosen, 11.7).** The walk asks the store for the next matching
  message up to a stop sequence, and the store gives up at the stop. The walk then resumes after the
  stop, with the lock released, and runs W1's lag test on every call. Each hold covers at most one
  span of sequences.
- **More use of the subject index.** Skip blocks whose per-block subject state has no match before
  loading them. This needs the per-block subject state of cold blocks, which is not kept in memory,
  so it reads the block anyway. It helps only for blocks already loaded, and does nothing for the
  cold reads that make the long holds. Rejected as the fix; it stays a possible later optimization.
- **Stopping the walk during a drain.** It still has to remove what only it finds (messages below
  floors after restarts). Rejected.

### 11.6 r5procs8: the drain stopped because a consumer group lost quorum

**The drain stopped; it did not slow.** Before it stopped, r5procs8 removed 2.61 M messages in 40
drain windows, about 6,500 a second. r5base managed about 4,600 a second. Then:
- **nats-0, 22:18:28.49:** `[WRN] RAFT [S1Nunr6R - C-R3F-MwYuC8pN] Quorum paused, falling behind:
  commit 213591 != applied 113589` (r5procs8-nats-0.cl.log:16495).
- **nats-2, 22:20:27.79:** the same group: `commit 255912 != applied 155911`
  (r5procs8-nats-2.cl.log:16144).
- **The group lost quorum.** Both followers of that consumer group had paused, so its leader nats-1
  had no quorum.
- **The drain client stopped receiving the backlog.** Its deliveries fell from 44,166 per 10 s
  (22:20:26) to 8,337 (22:20:36), then to the live rate of about 3,200 per 10 s, with p50 age 10 ms
  instead of about an hour (driver `delivery` events).
- **Deletes stopped on every server**: after the 22:20:29 window, none had more than 1,000.
- **At drain_end**, clickhouse-notifications had num_ack_pending 1,024, num_waiting 0 and
  num_pending 1,118,051 (`r5procs8-analysis.json`).
- [INFERENCE] The paused group is clickhouse-notifications: its acknowledgements stopped committing,
  so it sat at its 1,024 ack-pending limit.
- The brief's "No Quorum paused anywhere" missed these two consumer-group lines. The report's check
  needs a control on this run (11.7, criterion 2).

**Why the followers' consumer apply fell 100,000 behind: every acknowledgement asked all 1,427
consumers.**
- INFRA3663-HOLD logs each `ackMsg` hold of 50 ms or more with its split.
- On r5procs8 nats-0, 149 of 168 such holds have `needack_n=1427` and `subj` of 150-290 ns. On
  nats-2 it is 97 of 100. All others are 0-9.
- 1,427 is every consumer of the stream. The subject read failed at once. So these acknowledgements
  took the subject-less branch of `checkForInterestWithSubject`:
  - the subject read at stream.go:9696-9698 failed;
  - the loop over `mset.consumers` ran (9699-9705);
  - every filtered consumer's `needAck` read the subject again and got `ErrStoreMsgNotFound`
    (consumer.go:4082-4086);
  - no consumer needed the message.
- `SubjectForSeq` returns `ErrStoreMsgNotFound` for a deleted sequence (filestore.go:9885-9912).
  `ackMsg` reaches the check only for FirstSeq ≤ seq ≤ LastSeq (stream.go:9872, 9884). So the
  message had already been removed on that server when its acknowledgement was applied.
- needAck calls per `ackMsg`, per window, on these two followers:
  - nats-0: 447-1,181 from 22:15 (26.9 in its first drain minute);
  - nats-2: 570-1,206 from 22:14;
  - against 4.2-4.8 on nats-1.

  `am_hold` was 9.6-9.97 s per 10 s on both followers: `ackMsg` held the stream lock almost
  continuously.
- At about 254 ns per needAck (`am_needack` 259 s over 1.02 G calls on nats-0), one such ack costs
  about 360 µs. That caps each follower near 2,800 acknowledgements a second, against about 13,000
  needed (two broad consumers × 6,500 removals a second).

**Why GOMAXPROCS flips it.** It is a runaway with a trigger: the follower applying a consumer's
acknowledgement after it applied the message's removal.
- **In the base runs** the followers' stream apply lagged (C-A up to 72,116). Acknowledgements were
  applied first, the message was still stored, the subject read worked, and `csl.Match` narrowed the
  check to 4.4-18.2 consumers per ack.
- **In r5procs8** the followers' stream apply kept up (C-A at most 314). Removals were applied as soon
  as they committed, while the consumer group's apply on the same follower ran behind. [INFERENCE: 8
  Ps shared by about 1,400 consumer groups' raft and apply goroutines; r5 has no consumer-apply
  counter to show it.]
- From the first drain minute (needAck per ack 676 on nats-2 at 22:14:05), every late acknowledgement
  found its message gone. Each one costs about 100 times more, so the apply falls further behind,
  until it is 100,000 entries behind and pauses.
- **The "50 times" is the branch, not GOMAXPROCS.** It is 1,427 consumers per ack instead of 4-18. The
  report's 2.8-3.6 G calls include the 8 minutes after the stop, while the followers kept applying the
  paused group's backlog. The drain windows alone have 1.02 G (nats-0) and 1.51 G (nats-2).
- **It happens at a low rate in the base runs too:** 22 such holds on r5base2 nats-1, 3 on nats-2,
  2 on r5base nats-1.

**Upstream does it on every acknowledgement.** Upstream's `checkForInterestWithSubject` at 229fef14
loops over every consumer whether or not the subject reads. The fork's `csl.Match` narrowing
(9706-9729) only covers the case where the subject reads. So an acknowledgement for a removed message
costs O(consumers) in both.

### 11.7 Decision

**Order.** These go into the next build. Each is small, red test first, and independent of the
others.

1. **N1: an acknowledgement of a message the store no longer holds asks no consumer.** It caused the
   one hard failure: a drain that did not finish.
2. **W2: the interest walk reads the store in bounded spans.** It leads `lockwait` on 6 of 9 servers.
   It also breaks the chain that stalled publishes on the leader for up to 2.9 s.
3. **The sampler fix (11.2), scratch only.** Without it the next run's latencies cannot be read.
4. **PF (11.4)** is designed and built only if the next run triggers it: a growing window whose
   largest budget term is `warm` while a follower's C-A passes 25,000.

**Replay** (`r5_sim.py`, peak C-A per server). The replay keeps the sampler pauses, so it is
conservative there. W2 removes `lockwait × share` (the share is from the table in 11.5); PF and PF8
are as in 11.4.

W2 is optimistic: below W1's lag threshold (10,000 entries, stream.go:9219) the bounded walk still
holds the store's read lock for one span per call. That is up to two cold 8-MiB reads, about 50-60 ms
on these followers, so part of its share of `lockwait` stays. W2h models that pessimistically, by
removing only half the share. The control (nothing removed) comes back within 1,100-8,500 of the
measured peak:

| server | measured | control | W2 | W2h | PF | PF8 | W2 + PF | W2h + PF |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| r5base nats-0 | 72,116 | 63,624 | 29,318 | 40,837 | 225 | 5,897 | 0 | 0 |
| r5base nats-2 | 25,378 | 20,429 | 18,393 | 19,417 | 5,510 | 5,510 | 0 | 0 |
| r5base2 nats-1 | 21,527 | 20,443 | 10,265 | 16,088 | 0 | 6,605 | 0 | 0 |
| r5base2 nats-2 | 11,867 | 10,847 | 0 | 526 | 4,960 | 4,960 | 0 | 0 |
| r5procs8 nats-0 | 6,352 | 6,173 | 4,942 | 5,577 | 1,532 | 2,675 | 0 | 589 |
| the other four | 82-676 | 0-275 | 0 | 0 | 0-275 | 0-275 | 0 | 0 |

W2h keeps every server under 50,000, but r5base nats-0 then has only 18% margin. That is why PF has a
trigger in the pass rule rather than none.

The replay is blind to backlogs that build and clear inside one 10-s window, as in 10.7. N1 does not
show in it: it removes the r5procs8 failure mode itself, the consumer group's runaway apply, not
apply-loop time.

#### N1

**The change**, in `checkForInterestWithSubject` (stream.go:9696-9698):
```go
if subj == _EMPTY_ {
	var err error
	if subj, err = mset.store.SubjectForSeq(seq); err == ErrStoreMsgNotFound {
		// The store no longer holds the message, so no consumer can need it.
		mset.clearAllPreAcks(seq)
		return false
	}
}
```

**Correctness.**
- **On the `ackMsg` path the not-found answer is final.** There the subject-less call comes after
  `seq <= LastSeq` (9872) and `seq >= FirstSeq` (9884) were checked under `mset.mu`, so
  `ErrStoreMsgNotFound` means an interior deleted sequence (filestore.go:9907-9912). A sequence at or
  below LastSeq is never stored later, so the answer cannot change.
- **Catch-up skip entries reach the branch too, with the same outcome.**
  - `processCatchupMsg` passes a catch-up entry's subject to `hasAllPreAcks` (jetstream_cluster.go:14541).
    A skip entry has an empty subject, so when the sequence has pre-acks, the check (stream.go:9756)
    reads the subject of a sequence above LastSeq. `SubjectForSeq` returns `ErrStoreMsgNotFound` for
    it (filestore.go:9892-9912).
  - With N1 the sequence is "no interest": its pre-acks are cleared, and it is stored as a skip
    (14542-14544).
  - Today an unfiltered consumer's floor can answer "interest", and the entry is stored as the same
    skip, with its empty subject, while its pre-acks stay until a floor clear removes them.
  - So the stored result is the same, and N1 only clears stale pre-acks sooner.
- **Which messages are kept is unchanged.** A message that is not stored cannot be kept, and the
  check decides nothing about stored messages. The walk's loaded message, store time with a known
  subject, and consumer.go:7204 pass a subject, so they never reach the new branch.
- **Pending, redelivery and num-pending are untouched.** `needAck` only reads consumer state, and N1
  calls it less.
- **Pre-acks.** Clearing them is idempotent with the removal's own clear (`clearRemovedPreAcks`).
- **What `ackMsg` returns.**
  - Today the scan returns "no interest" whenever no consumer needs the message, which is every
    r5 case (`needack_n=1427`). `ackMsg` then returns true: R1 removes nothing found (9901), a
    follower returns at 9929, and a leader proposes a delete of the missing sequence. N1 keeps that
    outcome.
  - It differs only when an unfiltered consumer's floor is below the removed sequence. Today the scan
    stops there and `ackMsg` returns false; with N1 it returns true, and a leader proposes a no-op
    delete. That delete is applied as not found on every replica (`removeMsgs` result not removed;
    `applyMsgDeleteResult` answers no client because `md.Client` is nil).
  - Callers ignore the result (consumer.go:4035, jetstream_cluster.go:9388, stream.go:8826), or record
    it for a message already gone (stream.go:9433-9434, consumer.go:7648).
- **Upstream shape:** UPSTREAM-shaped. In upstream (229fef14) the same two lines go before its
  consumer loop.

**Red tests** (jetstream_test.go and jetstream_cluster_3_test.go):
- **N1-a, `TestJetStreamAckOfRemovedMessageAsksNoConsumer`:**
  1. Use an R1 interest stream on `foo`, and two durables A and B, both filtered on `foo`, with
     explicit acks.
  2. Publish three messages. `mset.removeMsg(2)`, so the sequence is interior: FirstSeq 1, LastSeq 3.
  3. `B.mu.Lock()`. In a goroutine, `mset.ackMsg(A, 2)`. It must return within 2 s, and it must
     return true.
  4. Unlock. The stream holds 2 messages.

  Red on 6d9aa8cc: the subject read fails, the loop reaches B's `needAck`, and that blocks at
  `o.mu.RLock` (consumer.go:4073). Both consumers are filtered, so neither can stop the loop before
  B. Map order does not matter. The production change that makes it fail is any `needAck` call for a
  message the store does not hold.
- **N1-b, `TestJetStreamClusterAckAppliedAfterRemovalAsksNoConsumer`:**
  1. Use an R3 interest stream with A and B as in N1-a.
  2. `js.DeleteMsg("TEST", 2)`, and wait until a follower (`c.randomNonStreamLeader`) holds 2
     messages.
  3. On that follower, lock B's replica and call `mset.ackMsg(A, 2)`. It must return within 2 s.

  This is the order r5procs8 hit. Red on 6d9aa8cc for the same reason as N1-a.
- **N1-c guard, `TestJetStreamAckOfStoredMessageStillChecksInterest`:** with message 2 still stored
  and B not yet acknowledging it, `ackMsg(A, 2)` returns false and the message stays. It passes
  before and after.
- **Existing tests:** `-run 'PreAck|Interest|AckMsg'`.

#### W2

**The store read.** Add to `StreamStore` (store.go:104, next to `LoadNextMsgMulti`):
```go
// LoadNextMsgMultiUpTo is LoadNextMsgMulti limited to sequences up to stop, so a caller can read a
// long range in spans and release the store's lock between them.
LoadNextMsgMultiUpTo(sl *gsl.SimpleSublist, start, stop uint64, smp *StoreMsg) (sm *StoreMsg, skip uint64, err error)
```

**Its contract.** `start` is first raised to FirstSeq, as today.

| case | result |
|---|---|
| `sl` is nil or matches the full wildcard | every stored message matches |
| `stop < start` | treated as `stop = start` |
| store empty, or `start > LastSeq` | `(nil, LastSeq, ErrStoreEOF)`, as today |
| a match `m` with `start <= m <= min(stop, LastSeq)` | `(sm, m, nil)` |
| no match, and `stop >= LastSeq` | `(nil, LastSeq, ErrStoreEOF)`: the unbounded read's answer at the end. The walk breaks with `reachedEnd`, as today (stream.go:9398-9400) |
| no match, and `stop < LastSeq` | `(nil, stop, ErrStoreMsgNotFound)`: the walk sets `seq = stop` (9395-9397) and continues (9401-9402), and the loop's `seq++` resumes at `stop + 1` |
| the subject index says nothing matches from here on (filestore.go:10148-10150, 10183-10185, 10224-10226, 10258-10260) | `ErrStoreEOF`, whatever `stop` is |
| the subject index skips the start past `stop` | the "no match" rows above |
| any other error | as today |

**fileStore** (B2: every path is bounded).
- **Helpers.** Move the bodies of `LoadNextMsgMulti` (filestore.go:10124-10197, from the
  `fs.mu.RLock()` on) and `LoadNextMsg` (10206-10272) into two unexported helpers, called with
  `fs.mu` held for reading. Each takes a `stop`:
  - `loadNextMsgMultiLocked(sl, start, stop, smp)`;
  - `loadNextMsgLocked(filter, wc, start, stop, sm)`.
- **Existing callers are unchanged.** `LoadNextMsgMulti` and `LoadNextMsg` keep their lock and their
  routing, and call the helpers with `stop = math.MaxUint64`. That covers consumer.go:5224, 7190 and
  7545 and every existing test.
- **`LoadNextMsgMultiUpTo`** does the `isClosed` check, takes `fs.mu.RLock()`, and routes as
  `LoadNextMsgMulti` does (10118-10123), but to the bounded helpers:
  - nil or full wildcard → `loadNextMsgLocked(_EMPTY_, false, start, stop, smp)`;
  - a single filter → `loadNextMsgLocked(filter, wc, start, stop, smp)`;
  - otherwise → `loadNextMsgMultiLocked(sl, start, stop, smp)`.
- **The bound, in both helper loops** (10161-10194 and 10234-10269):
  - before reading block `i`, if `atomic.LoadUint64(&mb.first.seq) > stop`, it is a bounded miss;
  - a match with `sm.seq > stop` is a bounded miss;
  - after a block-index skip (`checkSkipFirstBlock` at 10180-10192 and `checkSkipFirstBlockMulti` at
    10255-10267), a start past `stop` is a bounded miss. Neither skip loads a block: both read `psim`
    and `bim` only (3782-3795, 3799-3828, 3830-3847).

  A bounded miss returns the "no match" rows of the contract.
- **The first-call skip is bounded too (B4).** Both helpers keep a skip for `start <= FirstSeq`, and
  the two differ:
  - The **multi** skip (10136-10158) walks `psim` for the total and the lowest `fblk`, then reads
    that block's first sequence from `bim`. It loads no block, so it stays as it is.
  - The **single-filter** skip (10216-10231) calls `numFilteredPendingNoLast`, and that is unbounded:
    when `psi.fblk` is stale, `numFilteredPendingWithLast` calls `mb.filteredPending` on every block
    from `fblk + 1` to `lblk` (3968-3994), and each call loads the block's per-subject state when it
    is not resident (`ensurePerSubjectInfoLoaded`, 3577, 12568-12581), which reads the block
    (`generatePerSubjectInfo`, 12497-12503). A removal never refreshes `fblk` (`removePerSubject`,
    6387-6391), so a stale `fblk` is the normal state after a drain. This is the path W2-a takes.
  - **The change:** in `loadNextMsgLocked`, when `stop < fs.state.LastSeq`, replace that skip with the
    total test alone:
    ```go
    if start <= fs.state.FirstSeq {
    	if stop >= fs.state.LastSeq {
    		// Unbounded, as today: the lazy fblk search also refreshes a stale fblk.
    		var ss SimpleState
    		if err := fs.numFilteredPendingNoLast(filter, &ss); err != nil {
    			return nil, 0, err
    		}
    		if ss.Msgs == 0 {
    			return nil, fs.state.LastSeq, ErrStoreEOF
    		}
    		if ss.First > start {
    			start = ss.First
    		}
    	} else if fs.numFilteredTotalLocked(filter, wc) == 0 {
    		return nil, fs.state.LastSeq, ErrStoreEOF
    	}
    }
    ```
    `numFilteredTotalLocked` is the `psim` sum of `numFilteredPendingWithLast` (3921-3951) without its
    `fblk`/`lblk` use: `Match` for a wildcard, `Find` otherwise, adding `psi.total`. It loads no
    block.
  - **What a bounded call gives up.** Without the search it starts at `FirstSeq` instead of the
    filter's first match, so it reads the blocks of its own span. That is the bound W2 wants, and the
    `checkSkipFirstBlock` skip inside the loop still jumps whole blocks when `psim` allows. The next
    span's call has `start > FirstSeq` and takes no skip at all.
  - **The EOF row is kept**, because the total test is the same test as today's `ss.Msgs == 0`.
  - **Option (a) not chosen:** limiting the lazy search to blocks whose first sequence is at or below
    `stop` also bounds it, and it is safe. `updateFirstBlock` (4006-4029) runs only when the search
    found a match (3991-3993), with the block that holds it, and it only raises `fblk`, so a bounded
    search that misses writes nothing. (b) is chosen because it loads no block at all in the skip,
    where (a) still loads the blocks up to `stop`, and because it needs no new rule about which
    blocks a search may touch.

**memStore.** `memStore.LoadNextMsgMulti` (memstore.go:1979-2014) is one linear walk with no
single-filter routing and no first-call skip.
- `LoadNextMsgMultiUpTo` is the same walk with `lseq = min(stop, LastSeq)`, the "no match" rows of the
  contract, and nil or a full wildcard matching every message.
- `LoadNextMsgMulti` calls it with `stop = math.MaxUint64`.

**The walk** (stream.go).
1. At the top of `checkInterestFloors` (9346), read the raft node once per pass: `n := mset.raftNode()`.
   `raftNode()` takes `mset.mu` for reading (jetstream_cluster.go:4208-4215), which waits behind
   queued `ackMsg` writers, so it must not run once per span.
2. Change `interestWalkApplyLags()` (9232-9246) to `interestWalkApplyLags(n RaftNode) bool`.
   - It checks the test hook first, unchanged; then returns false for a nil `n`; then compares
     `n.Progress()` as today.
   - `interestWalkCanRun` (9208) passes `mset.raftNode()`, once per walk start.
   - [A node replaced during a pass can only end the pass early, or let it run to its end. The next
     pass reads the new node, and a stopped stream ends the pass at the `closed` check (9381).]
3. Replace 9384-9394 with:
   ```go
   if read++; yield && mset.interestWalkApplyLags(n) {
   	return ahead, true
   }
   sl := union
   if all {
   	sl = nil
   }
   stop := min(hi, seq+interestWalkSpan()-1)
   sm, nseq, err := store.LoadNextMsgMultiUpTo(sl, seq, stop, &smv)
   ```
   - `interestWalkReadSpan = 2048` replaces `interestWalkApplyCheckEvery`. That is about two 8-MiB
     blocks at this stream's 7.5 KB mean message.
   - `interestWalkSpan()` returns `testInterestWalkReadSpan` (a new `atomic.Uint64`, in the pattern of
     `testInterestWalkMaxApplyLag`, 9223-9224) when a test sets it, else `interestWalkReadSpan`.
   - `read` stays as a counter; the lag test now runs on every call.
4. Update the comments that name `interestWalkApplyCheckEvery` (9217, 9344).
   `TestJetStreamInterestWalkEndedByApplyBacklogDoesNotCompact` and
   `TestJetStreamInterestWalkAfterAnEndedPassRemovesEveryMessageWithoutInterest`
   (jetstream_consumer_test.go:15803, 15844) size their streams with it. They use
   `5 * interestWalkReadSpan` instead.
   - Their hook answers false on its first call and true afterwards (15812, 15852).
   - The first call is `interestWalkCanRun`, so with W2 the pass ends at its first read instead of its
     1,024th. Their assertions still hold: nothing compacted, check floors at 1, the request queued,
     and messages left.
5. **The test double (B3).** Add to `blockedInterestWalk` (jetstream_consumer_test.go:15543-15566):
   ```go
   func (s *blockedInterestWalk) LoadNextMsgMultiUpTo(filters *gsl.SimpleSublist, start, stop uint64, sm *StoreMsg) (*StoreMsg, uint64, error) {
   	s.wait()
   	return s.StreamStore.LoadNextMsgMultiUpTo(filters, start, stop, sm)
   }
   ```
   `TestJetStreamInterestCheckRequestsDuringWalk` (15880) waits on the walk's first store read
   (`require_ChanRead`). With W2 that read is `LoadNextMsgMultiUpTo`, which the embedded store would
   otherwise answer without holding.

**Correctness.**
- **No sequence is skipped.** A bounded miss has examined all of `[seq, stop]` under one read lock, so
  nothing in it matched. The walk resumes at `stop + 1`.
- **The end is still found.** When `stop >= LastSeq`, a miss is `ErrStoreEOF` with `skip = LastSeq`,
  as today, so `reachedEnd` and the `finish(ss.LastSeq + 1)` of floors (9460-9461) are unchanged.
- **Only lock release points change.** The walk already releases `fs.mu` between calls today. W2 adds
  release points at span boundaries. Messages removed or stored between spans are handled as they are
  between calls today: removed ones are not found, and new ones are above `hi`.
- **The set of decisions is unchanged.** `ackMsg` is called for the same wanted messages, and floors,
  `finish` and the compact are the same. The lag test runs more often, so a lagging apply ends a pass
  sooner. An ended pass finishes no floor and requeues itself (9287-9289), as today.
- **Pending, redelivery and num-pending are untouched.**
- **Upstream shape:** the store method is UPSTREAM-shaped, a bounded form of an existing read, on both
  stores. Its only caller is the fork's `checkInterestFloors`, so W2 ships in the fork.

**Red tests.**
- **W2-a, `TestJetStreamInterestWalkStoreReadIsBounded`** (jetstream_consumer_test.go, next to the
  walk tests):
  1. Use an R1 interest stream on file storage with `BlockSize` 1 KiB, so each block holds a handful
     of messages. The test does not depend on how many.
  2. Publish `rare` at seq 1, then 7,000 `big`, then `rare` at seq 7,002.
  3. Durable A is filtered on `rare`. It has been delivered both `rare` messages and has acknowledged
     seq 1, so the walk covers [2, 7,002] for A.
  4. Durable B is filtered on `big`, has been delivered nothing, and does not walk.
  5. Set `testInterestWalkReadSpan` to 70.
  6. Drop every block's cache **and its per-subject state**, under each block's lock:
     `mb.fss, mb.lsts = nil, 0` and `mb.clearCache()`. Without the `fss` drop the load count depends
     on what an earlier publish or lookup left resident, and the test is not deterministic. With it,
     every block the call touches, through the loop or through a skip, counts in `cacheLoads`.
  7. Set `testInterestWalkApplyLags` to answer **false on its first call and true after that** (B1).
  8. Call `mset.checkInterestFloors(&ss, true)` directly, so `interestWalkCanRun` does not use up the
     first answer.
  9. It must return `ended == true`, and `fs.cacheLoads()` must have grown by at most `blocksTo(71)`,
     where `blocksTo(stop)` counts the blocks whose first sequence is at or below `stop`, read from
     `fs.blks` under `fs.mu.RLock()`, plus 1 for the block that spans the bound. A fixed number such
     as 12 would assume a messages-per-block count that the record overhead decides, so the test
     computes it.

  The union is the single filter `rare`, so the read takes the single-filter path that B2 and B4
  bound. `rare`'s `fblk` is 1 and its first message was removed by A's acknowledgement in step 3, so
  `fblk` is stale (removals do not refresh it, 6387-6391). That is the state B4 is about.
  - **With W2:** call 1 tests the lag (false). Its first-call skip is the total test only, so it
    loads no block there, and the bounded read of [2, 71] loads only the blocks of that span. Call 2
    tests the lag (true) and ends the pass.
  - **On 6d9aa8cc:** the lag is tested only at the 1,024th read. Call 1 scans from block 1 to the
    block holding 7,002, about 1,000 loads. The loop then ends at `hi` with `ended == false`. Both
    assertions fail.
  - **On a W2 without the bound (step 3's lag test only):** call 1 (false) scans to 7,002 the same
    way, and the loop ends before a second lag test, so `ended == false` and about 1,000 loads. It
    fails.
  - **On a W2 that bounds only the multi path (B2):** `rare` goes to the unbounded `LoadNextMsg`, so
    about 1,000 loads. It fails.
  - **On a W2 that bounds the loop but keeps the single-filter first-call skip (B4):** the stale
    `fblk` sends `numFilteredPendingNoLast` through every block from 2 to the block holding 7,002,
    about 1,000 loads of per-subject state, before the bounded loop runs. `ended` is true, and the
    load count fails.
- **W2-b, `TestStoreLoadNextMsgMultiUpTo`** (store_test.go, run for file and memory storage, as
  `TestStoreMsgLoadNextMsgMulti` at store_test.go:61 is). Use the same messages, plus one `first`
  message at seq 1 instead of `rare`. Assert each row of the contract:
  - `(rare, 2, 100)` → `ErrStoreMsgNotFound`, skip 100;
  - `(rare, 2, 7002)` → seq 7,002;
  - `(rare|big as a two-filter sublist, 2, 100)` → seq 2;
  - `({rare, other} without big, 2, 100)` → not found, skip 100;
  - `(first, 2, 9000)` → `ErrStoreEOF`, skip LastSeq;
  - `(rare, 7003, 8000)` → `ErrStoreEOF`;
  - `(rare, 50, 40)` → as stop 50, not found, skip 50;
  - after removing 2-200, `(nil, 2, 100)` → not found, skip 100, and `(nil, 2, 300)` → seq 201.

  It does not compile on 6d9aa8cc, which has no such method. Red references: an implementation that
  returns the match past `stop` fails the first and seventh rows; one that bounds only the multi path
  fails the single-filter and nil rows.
- **W2-c, `TestFileStoreLoadNextMsgMultiUpToSkipLoadsNoBlock`** (filestore_test.go). This is B4's own
  test, where W2-a measures the walk.
  1. One file store, `BlockSize` 1 KiB, the messages of W2-a.
  2. `fs.RemoveMsg(1)`, so `rare`'s `fblk` is stale.
  3. Drop every block's cache and per-subject state, as in W2-a step 6.
  4. `LoadNextMsgMultiUpTo(rare, 2, 71, &smv)` returns `ErrStoreMsgNotFound` with skip 71, and
     `fs.cacheLoads()` has grown by at most `blocksTo(71)` (W2-a step 9).
  5. The same call with `stop` at or past LastSeq returns seq 7,002, which keeps the unbounded path's
     behaviour, including its `fblk` refresh.
- **Existing tests:**
  `-run 'InterestWalk|InterestCheck|CheckInterestState|InterestStream|LoadNextMsg'`. `InterestCheck`
  selects `TestJetStreamInterestCheckRequestsDuringWalk` (B3), and `LoadNextMsg` selects the store
  tests of both reads.

#### PF (built only on its trigger)

**The change.**
- In `loadBlockForRemove` (filestore.go:6564-6590), when `loadMsgsWithLock` read the block from disk,
  start one goroutine per store, at most one in flight. It opens block k+1's file and reads it into a
  discarded buffer, holding no store or block lock.
- It touches no `msgBlock` field, so the store's state is unchanged and only the OS page cache warms.
- On Linux it can be `unix.Fadvise(fd, 0, 0, FADV_WILLNEED)` instead. That is a Linux-only call, so
  the portable read is the default.

**Correctness:** read-only, outside every lock. **Cost:** one extra block read when removals are not
sequential. **Upstream shape:** fork patch; upstream interest unclear.

**Red test, `TestFileStoreRemovalReadsAheadNextBlock`:** remove one message from block 1 of a cold
store, then wait for the read-ahead (a test hook signals completion). The red reference is the
counter `rmReadAhead` staying 0. Page-cache state itself is not observable in a unit test, so the rig
measures the effect: read time per block.

#### Next run: counters and pass rule

**Counters**, added to 6d9aa8cc's set:
- **`am_gone`:** acknowledgements that found the message gone; **`am_scan_all`:** acknowledgements
  that looped over every consumer. With N1, `am_scan_all` is 0.
- **The FSHOLD site split by caller:** `LoadNextMsgMulti/walk` (from `checkInterestFloors`, now the
  `UpTo` read), `LoadNextMsgMulti/deliver` (from `getNextMsg`), and the rest as today. This also names
  the clickhouse leader's own delivery holds, which 11.5 could only infer.
- **The walk:** spans read per window, the longest span hold, and bounded misses.
- **The broad consumers' groups:** commit − applied of clickhouse-notifications' and hubcap-ids' raft
  groups on every server, every 10 s. The runaway shows here first.
- **The sampler (11.2):** debug=1 samples and holder dumps, each dump's `WriteTo` time, the
  stop-the-world histogram sum per window, and the one deliberate debug=2 window.
- **Kept:** `warm` with `reads` and `readtime`; `lockwait`; the budget terms; `pam_*`.

**Pass rule.** All must hold, and each check runs against r5 first as its control:
1. **The drain completes:** clickhouse-notifications at num_pending 0 at drain_end, and about 3.66 M
   removals per server. Control: r5procs8 fails it (1,118,051 pending).
2. **No "Quorum paused" WRN line in any raft group**, stream or consumer, on any server. Control: the
   checker must find r5procs8's two lines (nats-0:16495, nats-2:16144), which the r5 report missed.
3. **Every server's C-A stays under 50,000 in every window.** There are no lost publishes or CI copies,
   and the worst publish stays under the 1,000-ms bound. Control: r5base (72,116) and r5base2 (3
   late CI copies) fail it.
4. **Criterion 2 of 10.8** (no stream-lock frame in a removal; at least 100 drain samples, else
   UNKNOWN), counted over debug=1 groups.
5. **The new criterion 3 of 11.3:** `preAckMu` is never a wait.
6. **N1 took effect.**
   - Primary: `am_scan_all` = 0 on every server.
   - Secondary: needAck per `ackMsg` ≤ 50 in every window. r5's narrowed check took 4.4-18.2.
   - Control: r5procs8's `needack_n=1427` holds, and its 447-1,206 calls per ack.
7. **W2 took effect:** no `LoadNextMsgMulti/walk` hold over 100 ms outside the excluded dumps.
   - Control: run the checker over r5 with every `LoadNextMsgMulti` hold, since r5 has no caller
     split, and the ±50-ms sampler exclusion of 11.2.
   - It must fire on 7 of 9 servers. Drain holds over 100 ms outside the exclusion:

     | run | nats-0 | nats-1 | nats-2 |
     |---|---:|---:|---:|
     | r5base | 27 (max 212 ms) | 5 (max 335 ms) | 1 (100 ms) |
     | r5base2 | 9 (max 424 ms) | 40 (max 564 ms) | 3 (max 399 ms) |
     | r5procs8 | 0 | 10 (max 289 ms) | 0 |
8. **The sampler is not the load:** stop-the-world under 1% of wall time in every window but the
   deliberate debug=2 one.
   - Control: that window must reach 5% or more (11.2). r5 logged no stop-the-world metric, so r5
     cannot be this control.
   - If the control window stays under 5%, rule 8 reads UNKNOWN.

**When it fails:** 10.8's decision rule, extended. `warm` as the largest term of a growing window
triggers PF. A consumer-group commit − applied above 20,000 on any server means the runaway of 11.6
has another trigger than N1's case, and the next step is to profile that group's apply.

### 11.8 Considered and not chosen

- **Reading the subject before `ackMsg` takes `mset.mu`.** This moves its disk reads (`am_subj`
  155-175 s on the base-run leaders) out of the stream lock. The publish losses in r5 came from chains
  of the walk's read hold (W2) and the sampler's pauses (11.2), not from per-acknowledgement waits of
  milliseconds. Revisit if the next run's `smu_pub` on the leader stays above 5 s per drain with W2 in.
- **A faster `needAck` (no lock per consumer).** N1 removes the 1,427-consumer loop where it hurt, and
  the narrowed check costs 4-18 calls per acknowledgement.
- **Fix B.** It is unrelated to `warm`: revivals cost under 1 µs (11.4). Placement CONSUMER stands.
- **Compaction off the removal path (C3).** `cmptime` is 18.6-33.2 s per server, never the largest
  term in r5.

## 12. Revision 6: what run 6 says

Written 2026-12-22; the clock read 03:55:21Z when writing began. It answers the brief
`/tmp/natsfix.bnWI44/brief-design6.md`. Sources:
- the report `/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r6-report.out`, its controls
  `r6-controls.out`, and the checker `/tmp/hubcap-smoke.l80SA3/rig6_report.py`;
- the logs `r6{base,base2,procs8}-{nats-0,nats-1,nats-2,driver}.cl.log` and the analyses beside them,
  in the same directory;
- the build `6a8ee7a6` (release .3 + C1 + C2 + D2-seq + N1 `84783f72` + W2 `a771d5df`), with the
  run's counters `b5cb57c7`, copied to `src6scratch/`; the run used N1's first form `477330c0`;
- the stock limits-retention runs `limitsref` and `limitsref2` (2026-12-20) in the same directory.

Section 12 was revised from 04:31:35Z on 2026-12-22 after PlanReview4's CHANGES verdict
(`local://review-design4.md`): B1 (A3's queue is nil after a Limits → Interest switch, and one drain
batch would block the stream's loop), B2 (A3-a passed on the base, because the consumer store is
written before the closure blocks), and B3 (production runs the rig's memory shape, so a sizing
change is production's, and the stock references reached `memory.max` too). The non-blocking notes
are taken where they change what a builder does.

Lines in this section are lines of **`6a8ee7a6`** (`src6/`), the build the run used.
`src5/` (`7578020b`) is the same code for every function named here, but its stream.go lines are 29
lower from `ackMsg` on, so revision 5's stream.go lines do not carry into this section. New scripts
in this directory:

| script | output | what it does |
|---|---|---|
| `r6_drain.py` | `r6-drain-summary.txt` | per-server drain totals: apply budget, walk, consumer groups, roles |
| `r6_extract_stall.py` | `r6base2-stall-nats-{0,1,2}.txt` | unpacks the rig's stall dump out of the `RIG stall-gz` lines |
| `r6_stall_scan.py` | — | groups a dump's goroutines by state and stack |

**What N1 and W2 did.** Both took effect, on the brief's reading and on mine:
- rule 6 passes on all nine servers (`am_scan_all` 0; at most 4.91 needAck calls per check);
- rule 7's **drain** holds fell from r5's 27/5/1, 9/40/3, 0/10/0 to 1/0/0, 2/1/4, 0/0/0, longest
  138 ms (r6-report.out, rule 7 lines);
- rule 1 passes everywhere: 3.65 M removals per server and clickhouse-notifications at 0 pending;
- memory stayed under the 22,937 MiB line on all nine (highest 22,228 MiB, r6procs8 nats-1).

The gate still fails. The rest of this section is why, and what is next.

### 12.1 The runaway returns through the stream's lock, not through needAck

**What failed.** In r6base2, nats-0's clickhouse-notifications group logged
`C-R3F-1TH02ae4 Quorum paused, falling behind: commit 252954 != applied 152953` at 02:35:54
(r6base2-nats-0.cl.log:17278), and resumed at 02:38:04. `am_scan_all` was 0 on that server, so
11.6's trigger (an acknowledgement scanning all 1,427 consumers) was not it.

**The group's apply was starved, not slow in itself.** From the INFRA3663-GROUPS lines of
r6base2-nats-0:

| window | time | commit | applied | commit − applied |
|---|---|---:|---:|---:|
| 404 | 02:34:00 | 136,473 | 120,413 | 16,060 |
| 410 | 02:35:00 | 198,037 | 137,417 | 60,620 |
| 416 | 02:36:00 | 252,954 | 154,374 | **98,580** |
| 428 | 02:38:00 | 252,954 | 239,539 | 13,415 |

Commit ran at about 1,000 entries/s; the apply managed 200-320/s while the backlog grew, and
700-900/s once the pause had stopped the commits. `r6-drain-summary.txt` gives the same picture for
the other two servers of that run: nats-2 peaked at 47,986, and the group's **leader** nats-1 at 66.

**What the apply goroutine waits on.** The rig dumped all three servers at the pause (8,795, 10,350
and 6,709 goroutines; unpacked with `r6_extract_stall.py`). In `r6base2-stall-nats-0.txt`:
- the clickhouse group's apply goroutine is
  `sync.(*RWMutex).Lock < (*stream).ackMsg < applyConsumerMsgOpLocked.func2 < applyConsumerMsgOp <
  applyConsumerEntries < monitorConsumer.func5`: it waits for the stream's **write** lock;
- the stream's apply goroutine is
  `sync.(*RWMutex).Lock < (*fileStore).StoreRawMsg < (*stream).processJetStreamMsgWithBatch <
  processJetStreamMsg < applyStreamMsgOp < applyStreamEntries < monitorStream.func14`: it holds
  `mset.mu` and waits for the **store's** write lock;
- every other goroutine of that server is idle in a select, except 45 runnable raft leaders, three
  `tryExpireCache`, two `syncBlocks` (one inside `syncFile`'s `Fsync`) and one block read
  (`firstMatchingMulti < loadMsgsWithLock < loadBlock`, a reader holding `fs.mu.RLock`).

So the chain is: a store-lock holder → the stream's apply loop, which holds `mset.mu` across
`StoreRawMsg` → every replicated acknowledgement, because `applyConsumerMsgOp` ends in
`mset.ackMsg` (jetstream_cluster.go:9387-9392) and `ackMsg` takes `mset.mu.Lock()`
(stream.go:9890) → the group's raft backlog → the quorum pause.

**The stall watch measures that chain directly.** `apHoldLoop` (b5cb57c7
infra3663_scratch.go:639-671) tries the stream's lock every 20 ms and logs how long a run of holders
kept it. Per drain, windows holding a stall of 1 s or more, and the longest:

| run | nats-0 | nats-1 | nats-2 |
|---|---|---|---|
| r6base | 8 windows, 7.4 s | 19 windows, 2.0 s | 4 windows, 2.7 s |
| r6base2 | **31 windows, 13.3 s** | 0 windows, 1.0 s | **15 windows, 10.3 s** |
| r6procs8 | 14 windows, 1.6 s | 7 windows, 5.3 s | 2 windows, 5.6 s |

The two servers whose group fell behind (r6base2 nats-0 at 98,580 and nats-2 at 47,986) are the two
with repeated multi-second stalls. Where the server **leads** the group its apply keeps up
(r6procs8 nats-0: 14 such windows, backlog 71; r6base nats-1: 19 windows, backlog 53), because its
own proposals pace the entries it applies; a follower takes whatever the leader commits.

**What is different in r6base2.** Not the code, not GOMAXPROCS: the memory. The CG lines of
r6base2-nats-0 show `memory.current` at exactly 32.00 GiB (`memory.max`) from 02:33:35, with
`memory.events max` rising 500-1,400 per 5 s, anon growing 11.9 → 17.2 GB and file cache squeezed
21.6 → 14.6 GB. Before 02:33:30 the cgroup had slack (30.5-31.8 GiB), `max` events were 0, and the
group's backlog was flat. The stalls, the backlog and the pressure start in the same 10 s.

[INFERENCE] The holder the stream's apply loop waits for is a store-lock holder slowed by direct
reclaim: either a cold block read (the dump caught one) or `syncBlocks`' compaction, which holds
`fs.mu.RLock` across `compactWithFloor`'s rewrite and rename (filestore.go:8732-8745) and is not
instrumented. 12.5 names the counter that decides between them.

### 12.2 The change: an applied acknowledgement hands the stream a queue, as a removal does

**A3: `applyConsumerMsgOp` pushes the acknowledged sequences onto a per-stream queue; a stream
goroutine drains it and calls `ackMsg`.**

This is C2's shape, one layer up, and the stream already owns the queue: `mset.ackq`
(stream.go:590, created for every non-limits stream at 1084-1085), pushed by an AckNone consumer's
delivery (consumer.go:6046-6048) and drained in `internalLoop` with `mset.ackMsg(nil, seq)`
(8823-8828).

**The change.** Lines are `6a8ee7a6`'s.
1. stream.go:590: `ackq` carries the consumer as well:
   `ackq *ipQueue[consumerAck]`, with `type consumerAck struct { o *consumer; seq uint64 }`.
2. **The queue exists for every stream.** Today it is created only when the retention is not Limits
   (stream.go:1084-1085), and a stream created as Limits and updated to Interest keeps a nil queue
   (the update path at 3046-3068 creates none, and
   `TestJetStreamClusterPeriodicInterestCheckAfterSwitchToInterest` exercises it). After such a
   switch `processReplicatedAckLocked` returns the stream (jetstream_cluster.go:9543-9546), so a
   push would be a nil dereference on the consumer's apply goroutine. Drop the condition at 1084 and
   create the queue always; it is one `ipQueue` per stream. The push keeps the existing nil guard
   (consumer.go:6047) and falls back to a synchronous `mset.ackMsg` when the queue is nil, so a
   stream from an older path cannot panic.
3. **The drain gets its own goroutine**, not `internalLoop`. `internalLoop` also serves the leader's
   publishes (8794-8814), every delivery and ack reply through `outq`, and direct gets, and one
   `ackMsg` can wait seconds for `mset.mu` (12.1). The stream starts an `ackLoop` goroutine beside
   `internalLoop` and stops it with the stream; `internalLoop`'s `amch` case (8823-8828) moves there,
   so the existing AckNone pushes use the same drain.
4. **The drain is chunked.** `ackLoop` takes at most `ackDrainMax = 256` entries per wake with
   `popOne`, which re-signals the channel when the queue is not empty (ipqueue.go:235-244), then
   returns to its select. It never holds a batch of hundreds of thousands across one `mset.mu`
   acquisition, and a stop is seen between chunks.
5. jetstream_cluster.go:9387-9392: the `afterUnlock` closure pushes `consumerAck{o, sseq}` and one
   entry per `ackAllSeqs` sequence, instead of calling `mset.ackMsg` itself. It keeps the closure, so
   the consumer's lock is released first.
6. At stop the queue is unregistered (stream.go:9011) and whatever it holds is **dropped, not
   drained**: the interest those entries would have evaluated is recovered by the walk (below).
7. The walk's own `ackMsg` calls (stream.go:9445, consumer.go:7648) and the non-clustered in-place
   path (consumer.go:4034-4038) are unchanged: they are not raft apply goroutines.

**Correctness.**
- **The consumer's state is still durable before the entry is counted as applied.**
  `processReplicatedAckLocked` writes the ack to the consumer's store (jetstream_cluster.go:9527)
  before it returns. A3 defers only the stream-side interest evaluation.
- **No message still wanted is removed.** `ackMsg` and its interest check are unchanged; they run
  later, against state that only moves forward: a message is removed when no consumer needs it then,
  which is as true at drain time as at ack time.
- **No message that lost its last interest is kept.** Three paths reach it:
  - the drain evaluates the interest and, on the stream leader, proposes the delete
    (`ForwardProposal`, stream.go:9951-9964);
  - a message stored after its acks were queued is removed at store time, where
    `processJetStreamMsgWithBatch` asks `hasAllPreAcks` and proposes the delete (stream.go:7565-7573);
  - entries lost at a stop, a leader change or a crash are recovered by the interest walk, which
    re-reads every consumer's floor and acks what it finds (stream.go:9358-9489). That is not only
    the restart path: every replica of an interest stream walks on its own period, two minutes plus
    up to 30 s of jitter (stream.go:9120-9124; the periodic callers at
    jetstream_cluster.go:4653-4662 and 4892-4895), and a request walks at once unless a walk is
    already running, in which case it is queued and runs next (`requestInterestWalk`,
    stream.go:9138-9156), on `setLeader` (stream.go:1539), on a consumer's leader change, reset or
    snapshot (`checkStateForInterestStreamInBackground`, consumer.go:7620-7628), and at start-up.
- **Pending, redelivery and num-pending** are consumer-side and untouched.
- **Ordering.** Acks of one consumer keep their order in the queue; `ackMsg` is idempotent for a
  sequence already removed (it returns at `seq < FirstSeq`, stream.go:9913).
- **A stale entry is harmless.** An entry naming a consumer that has since stopped still evaluates
  the interest of the consumers that exist: `ackMsg` calls `noInterest(seq, nil)` (stream.go:9919),
  which asks the stream's current consumers and never dereferences the queued one.
- **Pre-acks.** An ack that arrives before the message is stored registers its pre-ack from the
  drain, so the window between the ack and the pre-ack grows. A message stored inside that window
  misses `hasAllPreAcks` and is removed by the drain's own `ackMsg` instead, or, if that entry is
  lost, by the next walk. [This is the one behaviour change; test A3-c pins it.]
- **Bound.** The queue's push rate is every replicated consumer ack applied on the server, not one
  group's. On r6base2 nats-0 the `ackmsg` rate was 32,800-35,200 per second before the stall, with
  `ackmsg_walk` 0 (INFRA3663-APPLY, 02:33:00-02:33:20), so a 13-s stall queues about 430,000 entries
  of 16 bytes, about 7 MB, and the catch-up at 3-10 µs per `ackMsg` takes 1.3-4.3 s. That is what A3
  accepts: interest evaluation lags the stall instead of raft stopping. 12.5 counts the depth, the
  chunk and the drain's wait for `mset.mu`.
- **Lock order.** `ackLoop` holds no lock when it calls `ackMsg`: `popOne` takes only the queue's own
  mutex, a leaf, and releases it before the call (ipqueue.go:226-256). `ackMsg` then keeps the orders
  it keeps today: `writeMu` → stream (locksordering.txt:73-78), stream → `preAckMu` (70), and
  stream → consumer through `needAck` (7). The consumer's apply goroutine pushes after `o.mu` is
  released (jetstream_cluster.go:9322-9330). No new edge and no new mutex type, so locksordering.txt
  does not change.
- **Cost: one goroutine and one registered queue per stream, limits retention included.** A
  goroutine parked in a select costs about 8 KiB of stack and nothing else; the queue is a mutex, a
  one-element channel and a nil slice. On this rig's 3 streams it is noise, and on a server with
  thousands of limits streams it is a few tens of MiB, which is why the alternative is named here:
  create the queue and the loop only for non-Limits streams **and** in the update path
  (stream.go:3046-3068) when a stream becomes Interest or WorkQueue, with the nil guard covering the
  moment in between. I chose the simpler form, one queue for every stream, because the update path
  then needs no new start-up of a goroutine on a live stream, and because the guard alone was the
  bug B1(a) found. The builder may take the narrow form if a memory review asks for it; both pass
  A3-d.
- **Placement: UPSTREAM.** It changes `applyConsumerMsgOp` and the stream's loop, with no fork-only
  dependency.

**Why not the alternatives.**
- *`ackMsg` under a read lock plus an `interestMu`*: a reader still waits behind the writer that the
  apply loop holds, so the stall is unchanged. Rejected.
- *Not holding `mset.mu` across `StoreRawMsg` in `processJetStreamMsgWithBatch`*: that lock orders
  sequence assignment with the store write. Changing it is an upstream redesign, and A3 removes the
  damage without it.
- *Raising raft's 100,000 pause threshold*: it hides the backlog instead of removing it, and the
  backlog is also what delays the drain's acknowledgements.

**Red tests** (they fail on `6a8ee7a6`):
- **A3-a, `TestJetStreamClusterAckApplyDoesNotWaitForTheStreamLock`** (jetstream_cluster_3_test.go):
  1. An R3 interest stream `TEST` on `foo`, one R3 durable `C` with explicit acks, 10 messages
     published and fetched.
  2. On a follower of the consumer's group (`c.randomNonConsumerLeader`), take `mset.mu.Lock()`.
  3. Acknowledge message 1. Wait until that follower's consumer store shows it:
     `o.store.BorrowState()`'s `AckFloor.Stream` is 1. **This first ack passes on the base too**,
     because `processReplicatedAckLocked` writes the store (jetstream_cluster.go:9527) before the
     closure that blocks in `ackMsg` (9387-9388) runs.
  4. Acknowledge message 2. Within 2 s the follower's floor must be 2. Then unlock.

  Red on 6a8ee7a6: the first entry's closure is still blocked in `mset.ackMsg`, so
  `applyConsumerEntries` never reaches the second entry and the floor stays at 1. The production
  change that makes it fail is any `mset.mu` acquisition on the ack-apply path.
- **A3-b, `TestJetStreamClusterAckApplyQueueRemovesTheMessage`**: the same stream with two durables;
  both acknowledge message 1; the stream holds 9 messages within 2 s on every replica. It passes
  before and after; it guards the drain actually running.
- **A3-c guard, `TestJetStreamClusterAckOfAnUnstoredMessageIsStillRemoved`** (clustered, white-box):
  1. An R3 interest stream on `foo` with one R3 durable `C`, and nothing published yet.
  2. Drive the **stream leader's** drain (`c.streamLeader`), and let `seq` be its next sequence.
  3. Make `C` on that server answer "no interest" for `seq`, which is what `needAck` reads there
     (consumer.go:4096-4110):
     - when `C` leads on that server, set the leader fields under `o.mu`: `o.sseq`, `o.dseq` and
       `o.asflr` past `seq`, with no `o.pending` entry for it;
     - otherwise write the consumer's store, which is what a replica reads:
       `o.store.UpdateDelivered(seq, seq, 1, time.Now().UnixNano())` then
       `o.store.UpdateAcks(seq, seq, true)`. Moving `C`'s leader to that server first and taking the
       first branch is the same test.
  4. Push `consumerAck{o, seq}` on that server's queue; `seq` is above the stream's last stored one.
  5. Publish the message, so that server stores it.
  6. Assert it is removed on every replica within 2 s.

  Steps 2 and 3 are what make the assertion right.
  - **The server must be the stream leader.** A follower's drain only registers a pre-ack
    (stream.go:9901-9906); its store-time check proposes nothing, because that needs `isClustered &&
    isLeader` (7565-7573), and the leader's own pre-ack map never sees a follower's entry
    (`hasAllPreAcks`, 9776-9782). On a follower the message is simply kept, and step 6 would fail a
    correct build.
  - **The state must be where `needAck` reads it.** On the consumer's leader that is `o.asflr`,
    `o.sseq` and `o.pending`; on any other server it is the consumer store's `AckFloor` and
    `Delivered` (consumer.go:4096-4110). Setting the leader fields on a server that does not lead
    the consumer changes nothing the check reads, and `needAck` then returns true for an undelivered
    sequence (4115-4122): the consumer still wants the message, and **keeping it is correct**.
  - Either order of steps 4 and 5 ends in the leader's proposal: the push first means the store-time
    `hasAllPreAcks` finds the pre-ack and proposes (7565-7573); the publish first means the drain's
    own `ackMsg` finds no interest and proposes (9961-9963). The test fixes one order for
    determinism.

  It has no red reference: it does not compile on 6a8ee7a6, which has no such queue, and the
  behaviour it pins is new. It is a guard on the one window A3 widens, and the production change
  that would break it is a drain that skips an entry whose sequence was not stored when it was
  queued.
- **A3-d, `TestJetStreamClusterAckQueueSurvivesARetentionSwitch`** (B1(a)): create an R3 **Limits**
  stream, update it to Interest, add a durable, publish and acknowledge one message. No panic, and
  the message is removed on every replica within 2 s. Red on 6a8ee7a6 + A3 without step 2: the push
  dereferences a nil queue on the consumer's apply goroutine, which crashes the server.
- **A3-e guard, `TestJetStreamClusterAckQueueDropsOnStop`**: queue acks, stop the stream, and assert
  no goroutine leak and no panic (run with `-race`).
- **Existing tests:**
  `-run 'AckMsg|Interest|PreAck|ConsumerAck|ClusterAck|RetentionChange|SwitchToInterest'`.

### 12.3 The 3-s holds, memory pressure, and what rule 7 should count

**The held-phase holds are the same mechanism, outside the drain.** r6base nats-0's 3,286-ms
`LoadNextMsgMulti` hold at 01:49:16 ends a `processJetStreamMsg` hold of 3.29 s, and its cgroup was
at 32.00 GiB with 1,000-1,200 `memory.events max` per 5 s through 01:48:40-01:50:00 (CG lines). The
store read is not slow because of the walk's span bound; it is slow because the page it needs is
behind direct reclaim. So the brief's reading is right: **a cold read waiting on reclaim.**

**Correction: production runs the rig's shape, and a sizing change is a production change.**
Revision 6's first draft said the hub's limits are not in the repositories. They are, in
theorem-labs/agent-infra at `0735af03`:
- `envoy-cluster/hub.go:47` sets `hubNatsMemory = "32Gi"` and `hub.go:49-50`
  `hubGoMemLimitPercent = 80`, so the component sets `GOMEMLIMIT` to 26,214 MiB: exactly the rig's
  two numbers;
- `hub.go:34` sets the stream's `MaxBytes` to 66,235 MiB, above the rig's 48.6 GB, with the comment
  that a stream grown toward it "needs a new measurement";
- `hub.go:40-41`: five CPUs, because "Autopilot's memory-per-CPU limit requires five CPUs; six do
  not fit beside the node's DaemonSets";
- `envoy-cluster/hubalerts.go:83-88` puts hub-memory-critical at 95% of that `GOMEMLIMIT`
  (24,903 MiB) and `hubalerts.go:79-81` hub-memory-high at 70% of the container (22,937 MiB, the
  line run 6 was judged against).

So the rig follows production, and **changing the sizing is a change to the hub, for its owner**, not
a rig setting. The two candidates of the first draft are both wrong as stated:
- `GOMEMLIMIT` 16 GiB is about 2 GiB above run 6's live heap after a GC (12,211-14,208 MiB, the
  third figure of the gctrace lines; `r6_mem.py`). A limit that close makes the runtime collect
  continuously, and it moves hub-memory-critical's line to 15,564 MiB, below heaps this run reached.
- `memory.max` 48 GiB does not fit the hub's shape: Autopilot's memory-per-CPU ratio would need
  more than the five CPUs `hub.go:40-41` says are available.

**The stock references reached the limit too, and lost nothing.** Measured with `r6_mem.py` over
the CG lines (a sample is a second):

| run, server | samples at `memory.max` | peak anon | lowest file cache while at the limit | peak max-events per sample |
|---|---:|---:|---:|---:|
| limitsref nats-0 / 1 / 2 | 695 / 221 / 1,382 | 13.07 / 10.79 / 9.81 GiB | 18.79 / 20.54 / 21.55 GiB | 5,065 / 2,770 / 3,945 |
| limitsref2 nats-0 / 1 / 2 | 460 / 455 / 1,340 | 13.05 / 10.33 / 10.45 GiB | 18.81 / 20.94 / 20.99 GiB | 2,275 / 4,502 / 4,001 |
| r6base nats-0 / 1 / 2 | 1,959 / 1,817 / 2,273 | 18.37 / 20.39 / 16.16 GiB | 14.06 / 12.23 / 17.63 GiB | 5,500 / 2,679 / 6,186 |
| r6base2 nats-0 / 1 / 2 | 2,043 / 2,096 / 2,266 | 19.48 / 19.55 / 16.74 GiB | 13.36 / 12.17 / 18.13 GiB | 4,366 / 5,420 / 3,148 |
| r6procs8 nats-0 / 1 / 2 | 1,763 / 1,800 / 2,131 | 21.07 / 21.71 / 16.91 GiB | 11.87 / 10.66 / 17.88 GiB | 5,015 / 5,360 / 6,754 |

Sitting at `memory.max` is therefore **not** the discriminator: every stock server did, and lost
nothing. What differs is how much the heap takes: stock peaks at 9.8-13.1 GiB of anonymous memory
and leaves 18.8-21.6 GiB of file cache, while run 6 peaks at 16.2-21.7 GiB and leaves 10.7-18.1 GiB.
The two servers that failed (r6base2 nats-0 and nats-2) are not the highest of run 6: r6procs8
nats-0 and nats-1 held more anonymous memory and left less cache, and neither paused. [INFERENCE] So
a large heap looks necessary and not sufficient, and the drain's own read and write load decides the
rest; the heap profiles and rule 9's measure are what would settle it.

**What makes interest retention's heap 3-9 GB larger.** Candidates, in the order I would test them:
- **Interior deletes.** Interest retention removes messages from the middle, so every block keeps an
  `avl.SequenceSet` of its deleted sequences (`mb.dmap`), and the drain made about 3.65 M of them per
  server. Limits retention removes from the front and keeps almost none.
- **Per-block subject state.** The walk and the removals load `mb.fss` for the blocks they touch, and
  an interest run touches the whole stream repeatedly.
- **The consumers' own state.** 1,426 consumers with pending and redelivery maps, and the ack queue
  A3 adds (7 MB at the measured worst, 12.2).
- **Raft.** The delete proposals the stream leader makes, about 43,000-97,000 per 10 s on r6base2
  nats-0, and the committed entries queued for each consumer group.

**The measurement the next run must take, before anyone resizes anything:** a heap profile
(`/debug/pprof/heap`) from each server at its anonymous-memory peak, and one from a stock arm at the
same point of its run. The difference names the holder. Only then is it a question of whether this is
a server fix (for example, dropping a cold block's `fss`, or compacting blocks whose `dmap` dominates)
or of the hub's sizing. **Neither is decided here.**

**Rule 7.** Keep measuring holds in every phase, but judge them apart:
- the **drain** holds decide the rule, as 11.7 intended;
- holds in other phases are reported, with the window's memory pressure beside them (the new rule 9
  measure, 12.5);
- a hold in a window that rule 9 fails is not counted against the server change, because rule 9
  fails that run for the memory instead.

### 12.4 Restart-phase losses, and the drain's 1,250-ms publish

**The stock references lost nothing, including the restart.** I replayed both limits-retention
drivers (`limitsref-driver.cl.log.gz`, `limitsref2-driver.cl.log.gz`): **0** failed publishes and 0
failed CI copies in any phase. limitsref's worst publish is 2,179 ms, in the held phase, at
12:22:13; limitsref2 has none over 1 s. So at those runs' rig tree, restart losses are not stock
behaviour, and run 6's 2-3 lost CI copies per run are not explained by the rig's restart alone.

The caveat the next run must close: both references ran on 2026-12-20 at the rig tree of that day,
not at run 6's `3e09792c`, and in a limits-retention shape whose restart is bounded differently.
**So rule 3 becomes two rules:**
- **3a (drain):** no lost publish or CI copy in the drain, and no drain publish over the 1,000-ms
  bound. This is the rule the gate turns on.
- **3b (restart):** the restart phase's losses are compared against a **stock arm of the same run**:
  the same rig tree, the same machine, stock nats-server v2.15.4. 3b fails only where the fork loses
  more than stock. Without that arm, 3b reads UNKNOWN.
  - The arm also differs in retention, because stock v2.15.4 has none of the fork's interest work:
    it is limits retention, as limitsref and limitsref2 were. So 3b compares the rig's restart under
    two different workloads, not the fork against itself, and it can only show that the restart
    phase loses nothing **in the rig's hands**. A fork-against-fork comparison would need the .3 tag
    on the same tree, which is a second arm the coordinator may or may not want to pay for.

**The drain's 1,250-ms publish (r6base2).** It is in the same minute as the runaway: the report puts
the worst drain publish at 1,232 ms and the CI copy at 1,250 ms, and r6base2 nats-0's drain window
402 (02:33:40) is where `msgtime − smu_pub` reaches 5.52 s of 9.86 s busy, with `lockwait` 3.29 s
(r6-report.out). That is the publish apply waiting for the store's write lock while holding the
stream lock: the same chain as 12.1, seen from the publisher's side. A3 does not fix it, because the
publish apply is the holder, not a waiter; what fixes it is whatever ends the seconds-long
store-lock wait, which 12.3's heap profiles and 12.5's two new store counters must name first.

### 12.5 Counters and the next run's rules

**Counters** to add to b5cb57c7's set:
- **The ack queue (A3):** pushes, drains, the depth at each line, the largest chunk, the drain's
  **wait** for `mset.mu` as well as its hold, and the oldest entry's age. The depth and the age bound
  how far interest evaluation lags; the wait is what 12.1 is about.
- **The publish path's store-lock wait:** time `fs.mu.Lock` inside `StoreRawMsg` on the apply loop,
  as D1 times it for removals. Run 6 could only infer it from `msgtime − smu_pub`.
- **`syncBlocks`' read hold:** an FSHOLD site for the `fs.mu.RLock` it holds across `compactWithFloor`
  (filestore.go:8732-8745), and one for its `flushPendingMsgsLocked`. This decides 12.1's
  [INFERENCE] between "a cold read" and "a compaction" as the holder.
- **Memory pressure, per window (rule 9's measure):** the cgroup's `memory.pressure` (PSI) `some`
  and `full` totals for memory, and from `memory.stat` the deltas of `workingset_refault_file`,
  `pgscan_direct` and `pgsteal_direct`. The CG line carries neither today; it must. Keep
  `memory.current`, `anon`, `file` and the `memory.events max` delta beside them, and add the Go
  live heap after the last GC.
- **A heap profile** at each server's anonymous-memory peak, and the same for the stock arm (12.3).
- **Kept:** the stall watch with its dumps, GROUPS for both broad consumers, the walk and deliver
  FSHOLD split, `warm`/`reads`/`readtime`, `pam_*`, the budget terms.

**Rule 8's control, as HubCapacityRun proposes.** Make the whole control window debug=2: the sampler
switches at a window boundary, not at its 10th sample, so all five samples of that window are
debug=2. At about 200 ms of `WriteTo` each (r6: 110-379 ms per dump) that is about 1 s of
stop-the-world in a 10-s window, so **the control window must reach 5% or more**; run 6's 1-2 dumps
reached only 1.0-2.1%, which is why rule 8 read UNKNOWN on all nine servers. If the all-debug=2
window still falls under 5%, rule 8 stays UNKNOWN and the sampler is not the instrument to trust.

**The next run's rules.** 1, 2, 4, 5, 6 as in 11.7; 3 split as in 12.4; 7 as in 12.3; 8 as above;
and two new rules:
- **9 (memory pressure, not occupancy):** in every judged window of the drain, held and restart
  phases, the cgroup's memory PSI `some` stays under 10% of the window and its direct-reclaim scans
  (`pgscan_direct`) stay under the line below. Sitting at `memory.max` is not a failure by itself:
  every stock server did (12.3).
  - **The line.** Take the highest per-window `pgscan_direct` of **a stock run other than the stock
    arm being judged**, one that carries no pressure window, over every server and phase, and set
    the line at **three times** it. The line must come from another run: a margin on the judged
    arm's own maximum can never be exceeded by that arm, so that half of the negative control would
    pass by construction. r6's stock references cannot set it either: they logged no `memory.stat`.
    So the first run that carries this rule reads it as UNKNOWN unless an earlier stock run has
    measured the line; the rig should take that measurement in the same batch.
  - **The positive control must be made, not borrowed.** Run 6 logged neither PSI nor
    `memory.stat`, so "it would have failed r6base2 nats-0 at 02:33:35-02:36:20" cannot be scored
    against that run, and a rule whose measure has never fired is not an instrument. The next run
    therefore holds one **deliberate pressure window**, specified so the builder guesses nothing:
    - **where:** on the **fork arm only**, never on the stock arm;
    - **when:** in the held phase, starting 5 minutes after it begins, so the drain and the restart
      are far from it;
    - **what:** the rig always runs **two** windows, because it cannot score PSI at run time and so
      cannot know whether the first one bit. The first sets `memory.high` to
      `memory.current − 2 GiB` for **60 s**, then restores it; the second, 5 minutes later in the
      same held phase, sets it to `memory.current − 8 GiB` for **60 s**, then restores it. The rig
      logs `pressure-window start` and `pressure-window end` for each, with both values;
    - **what must happen:** rule 9 fails **at least one** of the two windows on every fork server,
      and the report names which fired. A 2-GiB cut over mostly clean page cache may not lift PSI
      past the line; the 8-GiB window is there so one run settles it.
  - **Each window is excluded from everything else.** From a window's logged start to **120 s after
    its logged end** (a stated recovery time, long enough for the cgroup's reclaim and the Go heap
    to settle), no window counts for rules 1-8 or 10. Whatever happens inside is reported in its own
    paragraph of the report, as evidence about pressure, never as a verdict on the fork.
  - **The negative control** is the stock arm of the same run (rule 3b), judged over its own
    phases: it has no pressure window, and it must pass rule 9. That is what distinguishes pressure
    from mere occupancy.
  - **UNKNOWN** where `memory.pressure` or the `memory.stat` fields are missing from a window;
    UNKNOWN if neither deliberate window fails, because the measure is then not reading
    pressure; and UNKNOWN if the stock arm fails outside any pressure window, because the line is
    then measuring the rig's shape, not the fork's behaviour.
- **10 (consumer groups):** no consumer group's commit − applied passes 20,000 on any server. The
  GROUPS line reads only clickhouse-notifications and hubcap-ids, so the rule covers those two; a
  session consumer's group would need its own line.
  Control: r6base2 nats-0's 98,580 at 02:36:00 and nats-2's 47,986 at 02:36:20.

Rule 10 is the early warning that rule 2 is about to fail, and it is what A3 must move.

### 12.6 PF: keep the trigger, do not build it yet

PF's trigger fired once: r6base2 nats-1, window 437 at 02:39:30, `warm` 7.06 s of 9.89 s busy, with
C-A growing 2,051 → 34,601 (r6-report.out). That is under the 50,000 line, and it is on the server
whose run was at `memory.max`: a cold read that waits on reclaim is slow for the same reason the
3-s holds are, and a prefetch issued into a cgroup with no free pages buys nothing.

So: **keep PF's trigger, do not build PF.** Re-read it once rule 9 passes. If `warm` still leads a
growing window above 25,000 with no memory pressure in it, PF is the next change and 11.4 has its
design.

### 12.7 The decision

| | change | placement | why now |
|---|---|---|---|
| 1 | **A3**, the ack-apply queue (12.2), with the queue created for every stream, its own drain goroutine and chunked drains | UPSTREAM | One long stream-lock holder must not stop every consumer group's raft apply. It is the only change here that removes run 6's hard failure, and it holds whatever the memory does |
| 2 | **The counters and rules of 12.5**: the publish path's store-lock wait, `syncBlocks`' read hold, the ack queue's wait and depth, memory PSI and refaults, the heap profiles, rule 8's all-debug=2 control, rules 9 and 10, and rule 9's deliberate pressure window on the fork arm | CONSUMER (rig) | 12.1's last link is an inference without the first two, and rule 9 cannot be written against occupancy (12.3) |
| 3 | **A stock arm in the same run** (rule 3b, 12.4), with no pressure window of its own | CONSUMER (rig) | It is rule 9's negative control and the restart comparison, and run 6 had neither |
| — | **The hub's memory sizing** | PRODUCTION, for the hub's owner | agent-infra `hub.go:47,49-50` and `hubalerts.go:79-88` set the shape the rig copies. Nothing should move until the heap profiles name what holds 12-14 GiB, and the hub's own comment already says a larger stream "needs a new measurement" |
| — | PF | — | Keep the trigger (12.6) |

Order: A3, the counters and the stock arm go into one build and one run. A3's red tests are unit
tests, so they gate the build; the run then measures A3 against rules 2, 9 and 10 with the stock arm
beside it. The first draft of this section made the memory sizing decision 1; that was wrong, both
because it is production's to make and because the stock references show occupancy alone does not
explain the failure.

## 13. Revision 7: the interest walk's per-consumer floor search

Written 2026-12-22; the clock read 11:15:44Z when writing began. Sources: the run 8 and run 9
reports (`/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r8-report.out`, `r9-report.out`) and
the code at **`c6caeeb9`** (member `fix/interest-walk-bounded-reads`, rev7c), copied to `src7/`.
Every line in this section is a line of `c6caeeb9`.

### 13.1 What the two runs say

**Run 8 (rev7 v1) proved the walk's read bound.** Walk holds over 100 ms in the drain fell to 0-2
(max 167 ms), 46-51 M spans were read per server, and the leader's holds went to 0. The gate failed
on the followers' cold removal reads, which is PF's trigger, now built as PF for run 11. Nothing in
this section changes that.

**Run 9 (rev7b) stalled every server from the held phase on.** Per 10-s window each server read
only 120-230 walk spans, every one a miss at 92-107 ms, with the apply loop busy 10 s of every 10 s;
the leader's stream lock stalled for 2 m 37 s or more, and the drain never ran: rule 1 reads
"0 removed in the drain (want about 3,660,000)" on all three servers of r9base and r9base2, and 35,
36 and 42 removed in r9procs8. Rules 4, 5, 7 and 8 read UNKNOWN on nearly every server, because the
drain they measure never happened.

**The fault is the per-consumer floor search, not the span bound.** Rev7b replaced v1's conservative
final floor with `interestFloorFrom` (stream.go:9519-9543), reached from the default branch of the
finish loop (9492-9506). Each consumer the pass did not cover reads 2,048-sequence spans
(`interestWalkReadSpan`, 9229) from `max(asflr+1, fseq)` to the stream's last sequence. The rig's 873
session consumers filter `["notifications.agent.<id>", "notifications.agent.*.<id>"]`, so:
- their filters are a multi-filter sublist with a wildcard, and a bounded read of such a sublist is
  denied the subject index: `useIndex := stop >= fs.state.LastSeq || !sl.HasWildcards()`
  (filestore.go:10228), which rev7c narrowed from v1 so that an index walk could not cost more than
  the span it saves;
- so every span scans the blocks it covers (10261-10303). A span of 2,048 sequences is about 15 MB
  at this stream's mean message, so one or two 8-MiB blocks, cold: the 92-107 ms the run measured;
- a consumer that delivers nothing has `dflr == 0`, so `walks()` is false (consumer.go:7501-7503)
  and the pass skips it (stream.go:9394-9396). It reaches the default branch and scans the **whole
  stream**: about 2,700 spans for 5.5 M messages;
- a pass that ends early finishes no floor (9309-9314, and the `ended` returns at 9416-9432), so
  the next pass repeats every scan.

Per pass that is O(consumers × stream): about 873 × 2,700 ≈ 2.4 M spans, at 120-230 spans per 10 s.
No pass could finish, so no floor was ever written, so the compaction at 9336-9344 never ran and the
drain never started.

### 13.2 What a correct design must hold

1. **Per-pass work is bounded**, by something the stream's size and its consumer count do not
   multiply.
2. **Floors make monotone progress across passes.** The brief's rule, which this design rests on:
   *finishing a floor at the first unproven sequence when a search stops is safe, because the search
   starts above the ack floor and found no match below it.*
3. **Large-delete compaction still converges:** `min(chkflr)` must rise by a useful amount every
   pass, since that is what `Compact` is given (9343).
4. **Wildcard filters use the subject index only where its cost is bounded.** `stree.IntersectGSL`
   visits every subject a wildcard matches (filestore.go:3846, 10236), and it runs under the store's
   read lock.

### 13.3 Options

| | option | per-pass cost | convergence | why not |
|---|---|---|---|---|
| A | keep the per-consumer search, cap the reads per pass and resume next pass (monotone floors only) | bounded by the cap | 2.4 M spans ÷ the cap per pass; at 4,096 reads a pass and a pass every 2 min, about 19 h | meets 1 and 2, fails 3 |
| B | let bounded wildcard reads use the index again (v1) | one `IntersectGSL` per span per consumer | fast when it works | v1's own fault: the walk holds the store's read lock while walking the index |
| C | a per-consumer index probe, capped on matches | **unbounded**: `_intersectGSL` enters every child and tests every leaf, and calls the callback only on a match (stree.go:495-519), so a cap on matches caps nothing. 873-1,450 walks per pass, each over every subject under `notifications.agent.` | good where it answers | this was rev7d's first draft; the review's B1 |
| **D** | **one budgeted union probe per pass, attributed through `csl`; a scan whose end moves only as far as a floor still needs; and a per-pass block and read budget with proven floors** | one budgeted index walk plus one scan | one pass for this rig, a bounded prefix per pass for any stream | **chosen** |
| E | keep a per-consumer floor in the store (an index of first-match-above-X per filter) | cheap per pass | good | a new persistent index: not upstream-sized, and a format change |

D answers 13.2's four points with one walk, one scan and one budget, and needs no new on-disk
structure.

### 13.4 The change (rev7d)

**W3a, the store: one union probe per pass, gated by the index's size.** The probe must be bounded
in what it **visits**, not in what it matches, and it must be one walk for the pass, not one per
consumer.

1. **The store gains one method**, beside `LoadNextMsgMultiUpTo`:
   ```go
   // ProbeFirstSeqs appends, for each subject of the store's subject index that the sublist
   // matches, that subject and the first sequence of the first block holding it. It reads no
   // message block and calls nothing back, so its caller attributes the answers after the store's
   // lock is released. ok is false when the probe did not run: a nil or full-wildcard sublist,
   // which would say only that everything matches, or an index too large to walk.
   ProbeFirstSeqs(sl *gsl.SimpleSublist, out []SubjectSeq) (res []SubjectSeq, ok bool)
   ```
   It returns the answers instead of calling a callback, so the walk holds no caller's lock: the
   first draft attributed each subject through `csl.Match` under `clsMu` while `fs.mu.RLock` was
   held, which is a store → `clsMu` edge that locksordering.txt does not have.
2. **fileStore**, under `fs.mu.RLock`:
   - a nil or full-wildcard sublist returns `ok == false` and nothing else. It is not an answer
     that no subject matches; it is "ask the scan";
   - a sublist whose subjects are all literal uses `fs.psim.Find` per subject, one path each,
     whatever the index's size;
   - otherwise `fs.psim.Size() > interestProbeMaxSubjects` returns `ok == false` **before** walking,
     and else `stree.IntersectGSL(fs.psim, sl, …)` appends `fs.bim[psi.fblk]`'s first sequence for
     each matching subject.

   **The size gate is the bound, not a cap on the callback.** `_intersectGSL` enters every child and
   tests every leaf, taking the sublist's read lock per token (stree.go:495-531), and calls back
   only on a match, so a cap on matches caps nothing: for `notifications.agent.*.<id>` every subject
   under `notifications.agent.` is visited whatever the cap. The walk's cost is the size of the
   index it walks.
   **`interestProbeMaxSubjects` starts at `wcMaxSizeToCheck`, 64 KiB subjects** (10383), the
   read-path precedent for a wildcard index check. The first draft's 1,000,000 was
   `highCardinalityThreshold` (421-423), which bounds index.db writes, not a read's latency, and
   its "tens of milliseconds" had no source. Raising the gate needs a benchmark of a walk of that
   size against the store's read lock, with `StoreRawMsg` and `RemoveMsgs` waiting on it, since a
   pass can start whenever the apply lag drops below 10,000 (9213-9215).
   A stale `psi.fblk`, which removals leave (6391), errs low, which is safe: it is only a start.
   Guard `fs.bim[psi.fblk]` against nil, as `loadNextMsgMultiLocked` does (10249), and use
   `fs.state.FirstSeq` when it is.
3. **memStore:** the same signature over its own per-subject map, the same gate, `firstSeq` from its
   per-subject state.
4. **Not changed:** `loadNextMsgMultiLocked`'s `useIndex` gate (10228) stays as rev7c left it. The
   probe is a fact the pass holds, not an input to a store read; the first draft's "useIndex when
   the probe was exact" is dropped, since that function has no input for it and the union is never
   probed there.
5. **Not in rev7d:** a budgeted `IntersectGSLBudget` in stree, counting every child entered and leaf
   tested. It is the finer bound, and the follow-up if the 64 KiB gate refuses the probe often
   enough that the scans return. The counters in 13.7 say whether that happens.

**W3b, the walk: one probe for the floors that need it, one scan for every consumer.** In
`checkInterestFloors` (9371):
1. **Probe only the floors that do not walk and have filters of their own** (`!f.walks()`,
   consumer.go:7501-7503, and `f.subjects` non-empty with no full wildcard): a consumer with
   nothing delivered and a filter, which is run 9's case and the only one the probe answers
   cheaply. A broad filter such as `notifications.>` belongs to a walking consumer, so it never
   enters the probe's union; an unfiltered consumer is left out of the union as well, so one of
   them no longer turns the probe off for every other floor, and, not being probed, it can never be
   finished by it. Build that union and, if it is non-empty, probe once:
   `res, ok := store.ProbeFirstSeqs(union, buf)`.
2. **Attribute after the store's lock is gone**, and only when the probe ran. `f.probed` is set
   when `ok == true`, not when the floor joins the union, so a refused probe leaves every floor
   unprobed and the extension still covers it (W3c). For each `(subj, firstSeq)` in `res`, under
   `clsMu.RLock` and the consumer sublist, which holds every consumer of this server whatever its
   leadership (9561-9578):
   ```go
   mset.csl.Match(subj, func(o *consumer) {
       if f := byConsumer[o]; f != nil && f.probed {
           f.hasMatch = true
           f.probeStart = min(f.probeStart, firstSeq)
       }
   })
   ```
3. **Only a probed floor may be finished by the probe.** With `ok` true, a floor with `f.probed` and
   `hasMatch` false matches no stored subject: `f.finish(ss.LastSeq + 1)`, with no block read. That
   is run 9's 873 consumers. A floor that was not in the union, or any floor when `ok` is false,
   takes no such branch: the scan answers it. An unfiltered consumer, or one filtered on `>`, is
   never probed, so its undelivered messages cannot be finished away.
4. Every remaining floor joins the scan's union and `lo`, not only the ones `walks()` reports (the
   `continue` at 9394-9396 goes), so one scan serves them all.
5. `interestFloorFrom` (9519-9543) and its caller, the default branch at 9492-9506, are deleted.

**W3c, the walk: an end that moves only as far as a floor needs, and a budget.** In the scan loop
(9414-9476):
- **The end is not the last sequence.** The scan runs to `hi = max(dflr)` as today (9397). It goes
  past `hi` only while at least one floor is **unresolved**: `f.next == 0` and either `hasMatch` or
  no probe ran for it (`!f.probed`, W3b step 2). The extension starts at `max(hi+1, min(start))`,
  where a probed floor's start is its `probeStart` and an unprobed one's is its `fseq`, and it ends
  when the last unresolved floor has its first match. The first draft extended only for probed
  floors with `hasMatch`, so with the probe refused nothing extended and a non-walking floor
  finished at about `hi+1` every pass and never converged.
- **The extension reads the union of the unresolved floors only**, rebuilt whenever one resolves,
  not the whole pass union. Otherwise every read returns the next dense message of some other
  consumer (9422-9425) and proves one sequence, not a span.
- **When a floor resolves and the union is rebuilt, the scan moves to the lowest start of the
  floors still unresolved**, if that is above where it is. Without the move it would carry on from
  just after the resolved floor's match and read again what the others proved in an earlier pass:
  in W3-b the holder's start is 1, so every pass would re-read from sequence 2 and `empty`'s floor
  would never rise. No unresolved floor is skipped, because the move goes to the lowest start among
  them.
- The first draft's static `hi = ss.LastSeq` is withdrawn: no floor has `f.next` when a pass starts,
  so it made every pass read toward the end of the stream, every pass, on every replica.
- **The budget is in blocks and reads, not spans.** A read returns at most one message (9422-9425),
  so a dense union spends a read per message and a sparse one a read per span: neither counts the
  work. The pass stops at the first of `interestWalkPassBlocks` (default 512 block loads, about
  4 GiB cold) and `interestWalkPassReads` (default 262,144). Blocks come from the store's own load
  counter, which `StreamStore` gains as `BlocksLoaded() uint64`; memStore returns 0, since its reads
  load nothing, and its passes end on the read budget.
- **`proven` is the scan's position when it stops:** `ss.LastSeq + 1` when it reached the end of
  the stream, else the sequence it had reached, which is the start of the span it stopped before or
  the start it had just moved to. Every early end sets it the same way: the budget, the apply lag
  (9418-9420), the stream closing (9415-9417) and a failed read (9431-9432). A floor whose own
  start is above `proven` is finished at `proven` too, which `finish` ignores as it only raises
  (consumer.go:7589-7591).
- **The finish loop (9481-9508) finishes every floor**, early end or not: `f.retry != 0` →
  `finish(0)` as today; `f.next != 0` → `finish(f.next)`; otherwise `finish(proven)`.
- `walkInterestState` (9296) keeps the requeue but no longer returns before the compaction when a
  pass ended early (9309-9314): it compacts on the floors the pass proved. The
  `interestFloorsReset` guard (9339-9342) is unchanged.

### 13.5 Correctness

**No message a consumer still wants is removed.** `Compact` is given `min(chkflr)` over every
consumer (9323, 9343), so it is enough that each consumer's `chkflr` never passes a sequence that
consumer still needs. `finish` only raises it (consumer.go:7589-7591), and rev7d raises it to one of:
- `f.next`, the first sequence above the ack floor the scan found matching, pending or not
  (consumer.go:7541-7544): unchanged from today;
- `ss.LastSeq + 1` after a finished probe that attributed no subject to this consumer: no stored
  subject matches its filters, so no stored sequence does. A message stored after the probe has a
  sequence above the `ss.LastSeq` the pass read, so the floor stays at or below it;
- `proven`, the first sequence the scan did not read. Every sequence in `[chkflr, proven)` was read
  by this pass under the union sublist, and `csl.Match` (9439-9445) attributes a matching message to
  every consumer whose filters match it, so a sequence this consumer wanted would have set `f.next`
  and taken the branch above. This is 13.2's rule, and it is why a budget-ended pass may still
  compact. **On an early end the floor must not be raised above `proven`** (13.9, fault 1):
  `finish` as it stands raises it to `max(f.asflr+1, next)` (consumer.go:7575-7577), which would
  carry it past sequences the pass never read.

**No message that lost its last interest is kept forever.** Two paths, as before: the scan acks what
each consumer no longer needs (9450-9475), and the compaction removes the prefix below
`min(chkflr)`. Rev7d makes both reachable again, where rev7b left floors unwritten:
- every pass finishes every floor at what it proved, so a consumer's floor rises by what that pass
  read for it, and over passes it reaches its true value: the first stored match above its ack
  floor, or `ss.LastSeq + 1` when it has none;
- a pass that ends for the apply lag still leaves its request queued (9310-9312), so the next pass
  continues from the floors this one proved (`fseq = max(ss.FirstSeq, chkflr)`, consumer.go:7496).

**What convergence does not mean.** `min(chkflr)` is held by real interest: a consumer with unacked
matching messages holds its floor at its first one, by design, and in the held phase the two broad
consumers hold 5.5 M of them. So the first draft's "`min(chkflr)` rises by at least the budget each
pass" is false of a correct build, and it is withdrawn. What converges is each floor against **its
own** true value, which 13.7's rule measures. A retry floor (`finish(0)`, 9486-9487) holds a
consumer's floor where it is until the removal it is retrying succeeds, and so can hold the
compaction: that is the existing behaviour, and the counters report it.

**Pending, redelivery and num-pending** are consumer-side and untouched; rev7d changes which
sequences the walk reads and when it writes a floor, not what an ack does.

**The probe cannot answer wrongly.** A floor is finished at the end of the stream only when the walk
finished, so every node the union reaches was visited, and no matching subject was attributed to
that consumer. A budget-stopped probe gives nobody that answer: it costs a scan, never a wrong
floor.

**Upstream shape.** The probe is in the shape of the store's existing filtered-subject helpers
(`numFilteredTotalLocked`, 3960; `checkSkipFirstBlockMulti`, 3837). W3b and W3c are the fork's own
walk. All are upstream-sized.

### 13.6 Red tests

All fail on `c6caeeb9`.

- **W3-a, `TestJetStreamInterestWalkWithEmptyWildcardConsumersReadsFewSpans`**
  (jetstream_consumer_test.go, beside the other walk tests). This is run 9 in miniature.
  1. An R1 interest stream on `notifications.>` with `BlockSize` 1 KiB.
  2. **A holder durable** on the literal `notifications.other.1` that is never delivered and never
     acks, created **before** the messages. Without it an interest stream stores nothing: a publish
     with no interest is dropped (stream.go:7407-7428), and a broad durable that had acked
     everything would leave nothing stored either, so the base would read nothing and the test could
     not be red.
  3. Publish 4,000 messages on `notifications.other.1`. They stay stored, because the holder wants
     them.
  4. Add 50 durables filtered on `["notifications.agent.<i>", "notifications.agent.*.<i>"]`, which
     match nothing stored.
  5. **An unfiltered durable** with nothing delivered, so it has undelivered messages and no filter.
     It is left out of the probe's union (W3b step 1), so it cannot be finished by the probe, and it
     no longer turns the probe off for the 50.
  6. Wrap the stream's store in a counting `StreamStore` that counts `LoadNextMsgMultiUpTo` calls,
     in the pattern of `blockedInterestWalk` (jetstream_consumer_test.go:15543).
  7. Set `testInterestWalkReadSpan` to 64, so the stream is about 63 spans wide.
  8. Run one pass: `mset.checkInterestFloors(&ss, false)`.
  9. Assert the counter is **at most 10**; that each of the 50 has `chkflr == ss.LastSeq + 1`; that
     the holder's and the unfiltered durable's are 1, their first matching sequence; and that
     `walkInterestState` leaves all 4,000 messages stored. The last two are B1's guard: a probe that
     answered a nil union, or finished a floor that was not in its union, would take both floors to
     `ss.LastSeq + 1`, and the compaction would purge the stream.

  Red on c6caeeb9: each of the 50 scans the stream alone through `interestFloorFrom`, so the counter
  is about 50 × 63 ≈ 3,150. With the probe removed from rev7d but the rest kept, the 50 resolve in
  the extension at about 65 reads: one to reach sequence 1 and about 63 span misses. The bound of 10
  fails both, where the first draft's 200 failed neither. With the probe, the 50 cost no read and
  the two others about one each.
- **W3-b, `TestJetStreamInterestWalkEndedPassStillAdvancesAFloor`**: the convergence test, built so
  that a correct build can pass it.
  1. An R1 interest stream, a holder durable on `keep.1` as in W3-a, 4,000 messages published on
     `keep.1`, and one durable `empty` filtered on the **wildcard** `nomatch.*`, which matches
     nothing stored.
  2. Force the probe to refuse with `testInterestProbeMaxSubjects` set to 0, so `empty` must read.
     The filter must be a wildcard: a sublist of literal subjects is answered by `fs.psim.Find`
     whatever the gate (W3a item 2), so a literal `nomatch.1` would finish in pass 1 and the test
     would fail a correct build. This is the path a production index too large to walk takes.
  3. End every pass early with the existing `testInterestWalkApplyLags` hook (9246-9256): it answers
     false for the first four checks of a pass and true after that, so each pass reads four spans.
  4. Run at most **50 passes**. Assert `empty`'s `chkflr` rises by about `3 × span` each pass, that
     it reaches `ss.LastSeq + 1` within those passes (about 21 of them), and that the holder's stays
     at 1 throughout. The first of each pass's four reads goes to the holder, whose start is 1 and
     whose match is sequence 1; the scan then moves to the lowest start of the floors still
     unresolved, which is `empty`'s floor from the pass before, and its remaining three reads prove
     three spans. Without that move the scan would carry on from sequence 2 and re-read what
     `empty` proved last pass, so its floor would never rise; with the whole pass union instead of
     the unresolved one, each read would return the next dense `keep.1` message and prove one
     sequence, and the test would need about 1,000 passes.

  Red on c6caeeb9: a pass the hook ends finishes no floor (9309-9314 and the `ended` returns at
  9416-9432), so `empty`'s floor never moves and the 50 passes run out. It does **not** assert that
  `Compact` moves the first sequence: the holder wants every message, so `min(chkflr)` is 1 and a
  correct build compacts nothing (13.5).
- **W3-c guard, `TestJetStreamInterestWalkKeepsAnUndeliveredMatch`**: a durable whose filter matches
  a stored message it has not been delivered; run a pass ended before that sequence by the lag hook,
  then one that reaches it. Assert the message is never removed and `chkflr` never passes its
  sequence. It passes before and after; it is the guard on 13.5's first claim.
- **W3-d, `TestFileStoreProbeFirstSeqs`** (filestore_test.go), with the case this review's B1 names:
  1. Store messages on 2,000 subjects `a.<i>.c` and on 10 subjects `a.<i>.b`.
  2. `ProbeFirstSeqs` with the sublist `a.*.b` reports the 10 `a.*.b` subjects with their first
     sequences, and `fs.cacheLoads()` does not move: it reads no block. The 2,000 non-matching
     subjects are visited and reported for nothing, which is what the size gate, not a cap, must
     bound.
  3. With `interestProbeMaxSubjects` set to 100 (a test hook), the same call returns `ok == false`
     and appends nothing.
  4. A literal sublist is answered whatever the gate; a nil sublist and one holding `>` both return
     `ok == false`, which is B1's store-side guard.

  It does not compile on c6caeeb9. Add the memStore case to store_test.go, as
  `TestStoreLoadNextMsgMultiUpTo` is run for both.
- **Existing tests:** `-run 'InterestWalk|InterestCheck|CheckInterestState|InterestStream|LoadNextMsg|Compact'`.

### 13.7 Counters for the next run

On the stream, per 10-s window, and per pass in a PASS line:
- **reads and blocks:** reads the scan made, **blocks loaded** and **bytes read** by the walk (the
  budget's own measures), and the reads saved by the probe;
- **the probe:** calls, how many ran against how many the size gate refused, subjects reported,
  wall time, and consumers finished with no read;
- **passes:** started, and ended by the end of the stream, the block budget, the read budget, the
  apply lag or a read error; the wall time of each;
- **floors:** for each pass, **how many consumers are not yet at their target**, counted as the
  floors the pass finished at `proven` with `f.next == 0` and `proven < ss.LastSeq + 1`; and
  `min(chkflr)` as information;
- **retry floors:** how many consumers finished at 0 (9486-9487), since a retry floor holds a
  consumer's floor, and so the compaction, until the removal it retries succeeds;
- **compaction:** calls, and the first sequence before and after;
- **the walk's store holds**, kept from run 8's rule 7 measure, with the caller split.

Pass rules unchanged, with one addition, which replaces the first draft's `min(chkflr)` rule: in
the held phase and the drain, **the number of consumers not yet at their target reaches 0** within
⌈stream ÷ sequences proven per pass⌉ passes, and never rises except where a consumer is reset or
created. `min(chkflr)` is reported, not judged: it is held by real interest, and in the held phase
the two broad consumers hold 5.5 M messages below it.

**The control for this rule is W3-b's early passes**, where the count is above 0 and falls pass by
pass, and the same test on `c6caeeb9`, where it never falls. Run 9 is the symptom this rule is
named for, but it cannot be its control: it logged no such counter, and no floor was ever written.

### 13.8 Risks

- **The probe's size gate.** Too low and the rig's session filters go unanswered and scan; too high
  and one walk of a large index runs under the store's read lock while `StoreRawMsg` and
  `RemoveMsgs` wait on it. `interestProbeMaxSubjects` starts at `wcMaxSizeToCheck`, 64 KiB subjects
  (10383), and the counters (probes run against refused, wall time, subjects reported) say whether
  a benchmark should raise it or the budgeted intersect of W3a's item 5 should replace it.
- **The budget.** 512 blocks is about 4 GiB cold, a few seconds; 262,144 reads bounds a warm dense
  scan. Both are per pass, and the per-pass counters say how often each ends a pass.
- **The extension past `max(dflr)`** is read only while a floor still lacks its first match, and
  the probe gives it a start, so it is bounded by the distance from that start to the first match.
  W3-a's counter is what keeps that honest in CI.
- **A consumer whose filters match nothing and whose index is too large to walk** still scans, now
  with a budget and a floor that rises each pass (W3-b). It converges in
  ⌈stream ÷ proven per pass⌉ passes instead of never, **provided the next pass resumes where this
  one stopped** (13.9, fault 2).

### 13.9 Amendment: four faults two independent reviews found in rev7d

Written 2026-12-22 after `sol` and `thermonuclear-deep-review` read the built change. The design
text allowed all four; the builder is fixing the code, and this is what the text now says.

**1. `finish` must not raise a floor above `proven`.** `finish` raises the floor to
`max(f.asflr+1, next)` when no retry floor is set (consumer.go:7571-7577). After an early end with
`proven` at or below the ack floor, that carries the floor to `asflr + 1`, so the records between
`proven` and `asflr` are never re-checked: an acked-but-still-stored message there, the orphan the
re-ack exists to remove, stays for ever. **The contract:** a floor finished at a proven prefix is
finished at `min(proven, what finish would choose)`, never above `proven`. A retry floor
(`finish(0)`) is a sequence the pass already visited, so it is at or below `proven` and is
unaffected.

**2. A pass must resume where the one before it stopped.** `lo` is the lowest `fseq` over the
floors (9397), and a walked floor pinned at a pending message `P` keeps `chkflr == P`, so `lo`
stays at `P` every pass. With more than a budget's worth of messages stored in that consumer's
delivered window, every pass re-reads the same prefix and no floor above it ever rises: the
convergence of 13.5 and 13.8 is false as written. **The fix:** the stream keeps a resume cursor,
the position at which the last pass stopped, and a pass starts at
`max(lo, min(cursor, the lowest start of any floor not resolved below the cursor))`.

- **"Resolved below the cursor" is `chkflr < cursor` at the pass's start**, read with the rest of
  the floor's state, not `f.next != 0`: floors are rebuilt every pass with `next` and `retry` at 0
  (consumer.go:7443-7497), so `f.next` says nothing then.
- **A floor resolved below the cursor is not finished by that pass at all**, and its `chkflr`
  stays. Finishing it would be unsafe: a pass starting at `C` never sees a pending `P < C`, so
  `wants` would set its retry at the first delivered sequence at or above `C` (7552-7553), or the
  floor would finish at `proven >= C`; either raises `chkflr` past `P` (7589-7591), and
  `Compact(min(chkflr))` (9343) could then remove a message that consumer has not acked.
- **The cursor is dropped** when the pass reaches the end of the stream, when a consumer is reset
  (`chkgen`, 9350-9359), and when `ss.LastSeq < cursor`, which is a truncate or a reset of the
  stream. It is **not** dropped because the store's first sequence is below it, which is the normal
  state and would cancel the cursor every pass, nor because a consumer was created: the walk owes a
  new consumer nothing (9347-9349).
- **A guard test, W3-e, `TestJetStreamInterestWalkWithACursorKeepsAPendingMessage`:** a durable
  with a pending `P` low in the stream and a second consumer that drives the cursor above `P`; run
  two passes; `P` must still be stored and that durable's `chkflr` must stay at or below `P`.

**Two notes the review left open, decided.** First, a consumer's `chkflr` is **its ack floor + 1**,
not 0: nothing at or below a consumer's ack floor is wanted, and the walk owes a new consumer
nothing older (9347-9349). Second, **floors resolved below the cursor leave the extension's
unresolved set**: their `f.next` is 0 in a pass that starts above them, so the extension would
otherwise read for floors the pass will not finish, up to the budget where their filters are
sparse.

**What rev7f, as built, does differently from the paragraphs above.** Three of these correct this
section; three are its own fixes. A builder follows the code, and this is what the code does.

- **A budget-ended pass is requeued**, as a lag-ended one is (9309-9312). The paragraph above said
  it is not, and the figure of "about 12 periodic passes, 25-30 minutes" that followed from it is
  withdrawn: a budgeted pass is followed by the next pass at once, so a cycle is as long as the
  passes it takes, not as long as the periodic timer.
- **`chkflr` is set lazily, at the first `interestFloor` after a consumer is created, not at
  creation.** So a consumer created during a pass still carries 0 through that pass, which keeps
  `min(chkflr)` at 0 and holds **that pass's** compaction off (9336). It is one pass, not a cycle,
  because the next pass reads its floor and finds the ack floor + 1.
- **A record that stays unreadable stops the passes reaching the end of the stream.** Fault 3 ends
  such a pass with `proven` at the failing span's start, which is right, but the cursor then never
  wraps, so the floors held below it (13.9's K1) are never refreshed and the compaction stays at
  the lowest held floor. That is safe and it does not converge: the **`stuck_error` counter**
  (13.9's "three error-ended passes with a standing cursor") is what names it, and a run that
  shows it needs the record fixed, not the walk.
- **A bounded read never reports a match past its stop.** When the store's head moves past `stop`
  between the call and the block scan, the read returns the bounded miss of 13.4's contract, not
  the later message: a floor finished at a sequence the pass had not proven would pass its target.
- **A filter update resets the floor:** `chkflr = min(chkflr, asflr+1)`, `chkread = 0` and
  `chkgen++`. The new filters match messages the old ones did not, so the floor the old filters
  proved says nothing about them; the generation bump makes any pass in flight discard its result
  for that consumer (`f.gen != o.chkgen`, consumer.go:7582-7585), and the cursor drops on the reset
  (13.9's drop conditions).
- **A message `needAck` keeps below the ack floor holds the floor.** A consumer at `MaxDeliver`,
  or any other reason `needAck` answers true for a sequence at or below `asflr`, means that message
  is still wanted: the floor stays at it, instead of moving to `asflr + 1`. Without this the
  compaction could remove a message the consumer has not finished with.

**3. A bounded read must not report a record error as a miss.** A span read that fails for a reason
other than "nothing in this span matches" — a checksum or a record error from `firstMatching*` — is
returned to the walk, which ends the pass with `proven` at that span's start (9431-9432). Reported
as a miss it would let every floor advance past data the walk never read, which is fault 1's
failure by another route.

**4. The block budget must bound the work inside one read, not only between reads.** A single
bounded read may load every block from the span's start to its stop (10261-10303). The walk
therefore caps each read's `stop` by the budget it has left, through a new store method
`SeqAfterBlocks(start uint64, blocks int) uint64`: the first sequence of the block `blocks` ahead
of the one holding `start`, or `LastSeq + 1` when there is none. fileStore answers it from
`fs.blks`, the slice `selectMsgBlockWithIndex` indexes, not from `fs.bim`, which is keyed by block
id; memStore returns `LastSeq + 1`, since its reads load no block. Without the cap a pass with one
block left can still load hundreds.

**The corrected convergence claim.** With 1 and 2 in place: each pass proves a prefix starting
where the last one stopped, and finishes every floor at what it proved and no further, so each
floor reaches its target — its first stored match above its ack floor, or `ss.LastSeq + 1` when it
has none — within ⌈stream ÷ sequences proven per pass⌉ passes. Without 2 the claim holds only when
no floor is pinned below the budget's reach, which is not the production shape; without 1 a floor
can pass its target, which is worse than slow.

A floor left below the cursor is not finished until the cursor has reached the end of the stream
and dropped, so it converges within about **two** of those cycles, not one. That is the price of
K1's safety, and it is still bounded.

**The counter for it**, added to 13.7's list and to the convergence rule there: **the resume
cursor at the end of each pass, its advance since the pass before, and the reason each pass
ended** (end of stream, block budget, read budget, apply lag, close, read error) **and each drop**,
beside the count of consumers not yet at their target. The rule becomes: that count reaches 0
within ⌈stream ÷ sequences proven per pass⌉ passes, **and the cursor advances in every
budget-ended pass**. Only budget-ended passes are judged: a pass that ends at its first lag check
(9418-9420), on the stream closing, or on a read error before any read leaves the cursor standing
by design, and the drain ends passes on the lag by design (9211-9226); a drop moves the cursor
backwards on purpose. Those ends and drops are reported, not judged, and **a cursor standing
across three error-ended passes is flagged as a stuck record error** (fault 3's symptom).

### 13.10 Walk pacing, after run 13

Written 2026-12-22; the clock read 15:07:54Z when writing began. Source: run 13's report
`/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r13-report.out` (rev7e + PF); the line numbers
in brackets are that file's.

**The cursor works.** On every server and in both phases, every budget-ended pass advanced the
cursor — 40 of 40, 58 of 58, 55 of 55, 68 of 68, and so on — and `not_at_target` fell from 1,422-1,424
at a sweep's first pass to **0** at its last [125, 161, 197, 255, 291, 327, 404, 440, 476]. Rule 1
passes everywhere: 3.59-3.60 M removed and the broad consumer at 0 pending [115, 245, 394].

**The walk now stalls the apply loop.** In the held phase, on r13base's stream leader [750-757]:

| window | busy of 10 s | walk spans | longest store hold |
|---|---:|---:|---:|
| 13:44:58-13:46:08, nats-0 (leader) | 9.89-10.13 s | 109-159 | 144-180 ms |
| the same windows, nats-1 and nats-2 | 1.59-2.54 s | 124,251-153,540 | 57-69 ms |

The same build, the same minute: where the cursor sits in a cached region a span costs about 12 µs
and the walk reads 140,000 of them in under 2 s; where it sits in a cold one a span costs about
90 ms and 109 of them fill the window. In the drain all three servers are in the cold case
[794-802, 809-817, 824-832]: 132-143 spans a window, busy 8.5-10.0 s, holds of 85-160 ms.

**What it costs, and what it does not.** Rule 7 fails on every server, mostly on holds outside the
drain [163, 257, 293, 329, 406, 442, 478]; inside the drain seven of nine servers had 56, 38, 28,
4, 3, 2 and 1 holds over 100 ms, the longest 305 ms [251, 287, 323, 157, 400, 436, 472].
Rule 3a also fails on all three arms — worst publish 8,265 ms, 7,849 ms and 6,147 ms [92, 229,
359] — but **that is not the walk's to answer**: the publisher's wait for the store lock summed
108.90 s and 130.15 s across the drain, with the longest single wait 112 ms and 146 ms [223, 353],
so the walk adds waits of about 100 ms and does not explain the multi-second ones. The ack drain
held the **stream** lock for 32-45% of each drain window, which is section 14's S1. So **rule 3
judges S1**, and **rules 1, 2 and 4 judge W4**: the walk's own holds, the apply loop's lock frames,
and the removals the drain completes. The counter that keeps the two apart is the publisher's wait
**by holder** (14.5), which run 13 did not carry.

**The cause, and why run 12 was the opposite.** Each span read loads several cold 8 MiB blocks
under the store's read lock (13.9 fault 4 bounds the blocks *the budget allows*, not the blocks
*one read loads cold*), and 13.9's requeue puts a budget-ended pass straight back, so the walk
never rests: the cursor's own progress moves every pass into a colder region than the last. Run 12
(rev7d) had the mirror fault: it re-read one cached prefix, spans of 3 ms or less, no stall and no
progress. Pacing is what sits between them.

#### The change (rev7g)

**W4a: one read loads at most one cold block.** `LoadNextMsgMultiUpTo` gains a cold-block budget:
`LoadNextMsgMultiUpTo(sl, start, stop, maxCold int, smp)`, and the walk passes 1. `maxCold` of 0
means no bound, which is what every other caller passes.
- **The budget is counted inside `firstMatchingMulti` and the single-filter `firstMatching`**, not
  in the bounded loops above them: those two hold `mb.mu` and are where a block is actually read.
  **It counts distinct blocks, not loads.** Both functions load a block twice over — the
  per-subject state (`fss`, about 3203-3208) and the message cache (3259-3261) — and either load
  makes the block count as entered; a block this read has already entered is free for its second
  load, even when its cache expired in between (`cacheAlreadyLoaded`, 9356-9365). A revived weak
  cache is **not** a load: it costs no disk read (11.4).
  When the budget is spent and the next thing the function would do is load a block the read has
  **not** entered, it returns its own sentinel, `errColdBudget`, carrying that block's first
  sequence `b`, so `b > start` always. **It must not reuse
  `boundedMissLocked`** (filestore.go:10207-10212 at c6caeeb9): that returns `stop` as the skip,
  and `ErrStoreEOF` when `stop >= LastSeq`, and the walk takes both as proof (stream.go:9426-9428,
  9477-9491). A budget stop lies below `stop`, so either return would move a floor past sequences
  the read never examined, and `Compact(min(chkflr))` could remove a wanted message (13.9 fault 1
  by a new route).
- On the sentinel the bounded loop **stops** (it does not walk on to the next block, 10275-10302)
  and returns a miss whose skip is `b - 1`, never `stop`, and **never `ErrStoreEOF`**. The proven
  prefix is `b`: the read examined everything below it.
- **Invariant: a bounded read's skip is never below its `start`.** Every store return today keeps
  it (`stop = max(stop, start)`, 10224; `boundedMissLocked`, 10207-10212), and the walk's loop is
  written on it (stream.go:9414, 9422-9430): a skip below `seq` would advance the pass by one
  sequence while the sequence being read was never examined.
- W4-a asserts it: with the range ending at or past `LastSeq`, the read returns a miss, not EOF,
  and its skip is the second cold block's first sequence minus 1. Both assertions fail on a build
  that reuses `boundedMissLocked`. A second case has the block holding `start` need both loads
  (its cache expired after the `fss` load): exactly one cold block is counted and the skip is
  above `start`; it fails on a build that counts loads instead of blocks.
- The hold is then one cold read plus the scan of its block, not the several the run measured, and
  13.9 fault 4's `SeqAfterBlocks` cap stays as the bound on how far a read may range.

**W4b: the walk's store holds are paced by a token bucket.** The stream keeps `walkPace`, a bucket
of hold-time tokens: capacity `interestWalkDutyWindow × interestWalkDuty` (10 s × 10% = 1 s),
refilled at `interestWalkDuty` (0.1 s of tokens a second).
- **A hold is from the acquisition of `fs.mu` to its release**, measured inside the store call and
  reported by it. The **wait** for the lock is counted separately (`walk_lockwait`) and **not
  charged** to the bucket: a walk that waited behind the apply loop has taken nothing from it, and
  charging the wait would throttle the walk hardest exactly when it is already being starved.
- Before a read the walk waits until the bucket holds at least `interestWalkMinToken` (20 ms);
  after it, the read's measured hold is subtracted, so a 14 ms read is paid for by 126 ms of
  waiting.
- The **requeue of a budget-ended pass is removed**: the next pass starts when the bucket allows,
  which is the same rule applied between passes rather than a second mechanism.
- **A paced pass has a wall-clock bound.** `interestWalkPassWall` (30 s) is checked before each
  read and at every token wait; a pass that has spent that long, waiting included, ends there. A
  read already admitted runs to its end, including its wait for `fs.mu` (a Go mutex wait cannot be
  interrupted), so the bound is the wall plus one read and that read's lock wait. It ends like any
  other early end: the floors are finished at the proven prefix and **the cursor is left where the
  pass reached**, so a slow pass still hands its progress on (13.9 fault 2).
- **A request does not wait behind a paced pass.** A request from a consumer's reset or from
  `setLeader` (9138-9156) cancels the current wait: the waiting pass ends at its proven prefix, and
  the requested pass starts at once. It then pays for its reads like any other, so the longest a
  request waits is one token wait, at most 200 ms at the default duty.
- The bucket is per stream, not per pass, so the share holds across a pass boundary, which is what
  the immediate requeue broke.
- **A new bucket starts full** (1 s of hold time, the capacity), so a short pass after a start or a
  leadership change finishes at once, while the long-run share stays at the duty. A bucket that
  started with one read's worth delayed the start-up orphan pass about 30 ms a read (rev7j-c,
  ab7jc-dangle20).

**W4c: rule 13's sweep bound moves from passes to time** (13.7, 13.9). With pacing a sweep's
length is set by the duty share and the cost of a read, not by the budget per pass:

> sweep ≤ stream sequences ÷ (duty × sequences proven per second of hold)

The input is the cost of **one** cold block read, which run 11b measured with PF: **1-4 ms** on
five followers and **14.1 ms** on the cold one [11b 649-654]. Run 13's 85-180 ms is a multi-block
span and is not the figure to use. A block holds about 1,100 sequences at this stream's 7.5 KB mean
message, so a second of hold proves 78,000 (at 14.1 ms) to 275,000 (at 4 ms) sequences, and at a
10% duty a 6.5 M-sequence sweep takes about **4 minutes** in the good case and about **14 minutes**
in the worst one — against the 90 minutes the first draft computed from the span. In a warm region
a span costs 12 µs and a sweep is seconds. That is the number rule 13 judges, and 13.9's
"⌈stream ÷ sequences proven per pass⌉ passes" becomes this time bound, with the run's own measured
one-block cold cost as its input. The 25 ms per-read reading covers cold reads; a warm or revived
read takes microseconds.

**W4d: one read returns a batch** (run 15, BuildRev7d's analysis). In the dense part of the stream
a read returns one match and the pass advances one sequence, so a read proves about one sequence
and a second of hold proves about 10,000 (run 15), not W4c's 78,000-275,000. A read now fills up to
`interestWalkBatch` (64) matches within the same lock hold, the same span and the same one cold
block; `BoundedRead` carries the batch out. The walk attributes and acks them after the lock is
released, in sequence order.
- **What a batch proves:** a batch of N full matches proves up to its last match, not the span stop:
  the read never examined anything above it. A batch that ends short of N proves what a single read
  proves today: its span stop, or `b - 1` on a budget stop (F1), never EOF on a budget stop.
- **Messages that change between the read and the ack:** an ack of a message already removed is a
  no-op, and a message stored after the read is above the proven prefix, so the next read sees it.
- The per-read bound is unchanged: one span, at most one cold block, the extra work being reads of
  records already in that block's cache.
- Tests: a batch of exactly N stops its proof at its last match (fails if it proves to the span
  stop), a short batch proves to the span stop, and sequences per read rise in a dense stream.

**W4e: the orphan pass is paced like a state pass.** `walkForOrphanMsgs` (stream.go:10544) runs
`checkInterestFloors` with pacing off: no token wait, no cold budget, no wall bound, while its holds
still count in `walk_share`. It now passes `MaxCold` 1, charges its holds to the same bucket, has the
same wall bound, and waits for tokens like a state pass.

#### Correctness

**The floors logic does not change.** W4a adds one more way for a read to stop, and every stop is
already a proven prefix (13.4's contract, 13.9's fault 1 and 3): the floors a pass finishes, the
cursor it leaves, the held floors below it and the compaction it drives are the rules of 13.4,
13.5 and 13.9, unchanged. W4b changes **when** a read happens, never what it proves.

**No message a consumer still wants is removed:** nothing moves a floor past a sequence a pass did
not read, and a paced pass reads fewer sequences, not different ones.

**No message that lost its last interest is kept for ever:** the sweep bound above is the guarantee,
and it is finite for any duty above 0. The cost of pacing is that a message whose last interest
went away keeps its disk space for up to one sweep; in the drain the acks remove them anyway, and
the walk is the backstop for what the acks missed (13.5).

**Pending, redelivery and num-pending** are consumer-side and untouched.

#### Red tests

- **W4-a, `TestFileStoreLoadNextMsgMultiUpToStopsAfterOneColdBlock`** (filestore_test.go): a store
  of 20 blocks whose caches and per-subject state are all cleared; one read with `maxCold` 1 over a
  range spanning them; assert `fs.cacheLoads()` rose by exactly 1 and that the read returned a miss
  at the second cold block's first sequence. A second case revives a weak cache and asserts it does
  **not** count against the budget. Red on rev7e, which has no such parameter and loads every block
  the span covers; red too on a build that counts the budget in the bounded loop rather than in
  `firstMatchingMulti`, which would miss the per-subject load. Add the memStore case, where the
  parameter changes nothing.
- **W4-b, `TestJetStreamInterestWalkPacesItsStoreHolds`** (jetstream_consumer_test.go): wrap the
  store so each bounded read sleeps 20 ms, set the duty to 10% through a test hook, run the walk
  for 2 s of wall time, and assert the summed store-hold time is at most 200 ms plus one read, and
  that the walk made at least one read (it is paced, not stopped). Red on rev7e: with no bucket it
  holds for about 2 s. The test reads the member's own hold counter, and its red reference is the
  member with the duty hook set to 100%.
- **W4-c, `TestJetStreamInterestWalkStillConvergesWhenPaced`**: the W3-b setup with pacing on at
  10% and a small stream; assert the cursor advances in every pass and a sweep completes, so
  pacing slows the walk without stopping it. Its red reference is a build whose bucket never
  refills.
- **W4-d, `TestJetStreamInterestWalkRequestDoesNotWaitForAPacedPass`**: with the duty set so a read
  costs seconds of waiting, start a pass, then request one through `requestInterestWalk`
  (9138-9156); assert the requested pass starts within 500 ms and that the pass it cancelled left
  the cursor where it had reached. Its red reference is a build whose waiting read ignores the
  request, where the new pass waits the whole token time.
- **Existing tests:** `-run 'InterestWalk|InterestCheck|CheckInterestState|LoadNextMsg|Compact'`.

#### Counters, and run 15's rules

Counters, per 10-s window: the walk's **store-hold time and its share of the window**, with the
hold measured from the store lock's acquisition to its release and the **wait counted separately**
and not charged; holds by size (longest, and how many over 25, 50 and 100 ms); **cold blocks
loaded per read** (W4a's criterion: at most 1); spans read, and how many were misses; the bucket's
tokens at each window, the time the walk spent waiting for them, and the reads it refused to
start; passes by end reason, with the requeue gone and the wall-clock end named; requests that
cancelled a wait, and how long each waited; the sweep's wall time at each wrap; and **the
publisher's wait for each lock by holder** (14.5), which is what keeps W4's rules apart from S1's.

Run 15 passes this section when, on every server:
1. **rule 7 holds:** no walk store hold over 100 ms in any judged window, in any phase, against
   run 13's 144-180 ms in the held phase and 85-305 ms in the drain. The tighter reading, reported
   beside it: no hold over **25 ms**, which one cold block read (1-14.1 ms with PF) plus its scan
   should meet. **The hardest phase is `consumers`, not the drain:** run 13's holds outside the
   drain are 30-134 a server with the longest at 766-2,879 ms [163, 257, 329, 442], and most of
   them fall there, so a build judged only on its drain would pass while the fault stood;
2. **the walk's share** of each window's store-hold time is at most 15% (the 10% duty plus one
   read's slack), against run 13's 85-100% busy;
3. **progress is kept:** every budget-ended pass advances the cursor and `not_at_target` reaches 0
   at each wrap, as run 13 already shows; each sweep completes within **13.9 minutes** on this
   stream, rule 13(b) as judged in runs 16-18 (`stream ÷ (10% × 1,100 a block ÷ 14.1 ms)`), a fixed
   number that does not move with the run's own measurements (13.11 (d) expects about 10.4 minutes
   at the warm duty); and no pass runs longer than `interestWalkPassWall` plus one read and its lock
   wait.
4. **the removals are split:** run 13 removed 3.59-3.60 M of about 3,660,000 [157], and the report
   does not say which part the acks owe and which the walk. Run 15 reports the two apart — the
   removals a `mset.ackMsg` proposed against those a walk pass acked — so a shortfall names the
   path that owes it, instead of reading as the walk's slowness.

**Rule 3a is not in this list.** The walk's share of the publisher's wait is what rules 1 and 2
measure here; rule 3 judges section 14's S1, which held the stream lock for 32-45% of each drain
window in run 11b. If run 15 still loses publish latency with W4's rules passing, the holder
counter says whose it is.

The control for 1 and 2 is run 13 itself, whose counters show the holds and the busy share; for 3
it is run 12, where the walk made no progress at all.

### 13.11 rev7j-e: no cache revival and no block load under the store's lock, after run 16

Written 2026-12-22; the clock read 21:00:03Z when writing began. Source: run 16's report
`/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r16-report.out` and its server logs; line
numbers are rev7j-d (`08bdb8eb`) unless named.

**The cause of run 16's multi-second walk holds.** They are not GC assist. A block's cache is held
through an `elastic.Pointer`: strongly while in use or with pending writes, weakly after. A read takes
a weakly held cache back with `weak.Pointer.Value()`. In Go 1.27, `gcMarkDone` sets
`work.strongFromWeak.block` on its first try to end the mark (`runtime/mgc.go:1020`). It keeps the
flag through each retry (`goto top`, `mgc.go:1050`) and clears it only at mark termination
(`mgc.go:1137-1138`). A conversion in between parks in `gcParkStrongFromWeak`
(`runtime/mheap.go:2414-2476`) until the mark ends. Under the store's read lock the walk calls
`Value()` through `cacheAlreadyLoaded` (9417-9418, from `coldLoad` and `firstMatchingMulti`), in
`cacheLookupEx` (9737-9738) and in `tryExpireCacheLocked` (7684-7685). So one read that meets a
weakly held cache holds the lock for the rest of the mark. r16base nats-1's gc 132 shows a mark of
4,904 ms with 2.1 ms of assist, and a walk hold of 4.541 s follows it. A standalone repro at
GOMAXPROCS 2 measured revivals waiting up to 775 ms against marks of 654-781 ms; with no GC the
longest wait was 18 ms.

**The change.**
- **(a) Resident reads.** With `BoundedRead.Resident`, a read enters only blocks whose cache and
  subject index are held strongly. It never calls `Value()`, never reads a block in, and never
  expires a cache under the store's lock. Any other block ends the read before it, as a spent cold
  budget does (`coldBudgetMiss`): the read proves up to the sequence before that block, and the
  next read warms it. What a read proves is unchanged.
- **(b) Warm outside the lock.** Before each read, `WarmBlockFor` makes the read's first block
  resident holding no store lock. It copies the elastic pointer under the block's lock, calls
  `Value()` holding no lock, and puts the cache back only if the pointer did not change meanwhile.
  Otherwise it reads the block in under the block's lock only, into a buffer taken before the lock,
  after dropping a dead weak reference. The read carries a pin of that cache. A resident read
  takes the pinned cache back if another reader let it go, by comparing pointers, never by
  reviving it. If a resident read makes no progress because its block was let go again, the next
  read runs as before, under the lock, so no pass can stall.
- **(c) A batch read allocates nothing.** A batch match copies its subject into
  `BoundedRead.Subjects`, an arena the walk reserves before the read, beside `Batch`'s reserved
  capacity. It copies no body and clones nothing. A subject that does not fit ends the batch at the
  match before it, as a full batch: it proves only up to its last match, as W4d says.
- **(d) The warm's time is paid from a bucket of its own (rev7j-f).** rev7j-e paid it from the
  store-hold bucket's 10%, so that the walk read cold blocks in no faster than when it read them
  under the lock. Run 18 shows the cost. Each held-phase pass of 30 s read 110-115 blocks from disk
  (0.92-0.96 GB, 8.39 MB each), held the store lock for only 0.10-0.23 s, and waited 26.6-27.0 s for
  tokens. The 3.0 s a pass earns went to about 112 reads in at about 25 ms each, and the cursor
  advanced 83-86 k sequences, about 750 a block. Run 17 (rev7j-d) spent the same 3.0 s on the same
  104-119 cold loads under the lock and advanced 74-93 k. So rev7j-e moved the cost out of the lock
  without changing it, and a cold sweep of 6.5 M sequences took about 8,700 × 25 ms / 10% ≈ 36 min.
  Warms hold no store lock, so the store-lock duty has no reason to pay for them. rev7j-f gives the
  pace two buckets over the same 10 s window, both starting full. `hold` is store-lock time at
  `interestWalkDuty` (10%), charged `rb.Held`. `warm` is the time spent making blocks resident, a
  share of the disk's time, at `interestWalkWarmDuty` (35%), charged the warm's time. A read waits
  until both hold `interestWalkMinToken`. A walk unpaced (a hold duty of 1, set only by tests) is
  unpaced in both. At 35% a cold sweep takes 8,700 × 25 ms / 35% ≈ 10.4 min, and blocks of up to
  33 ms still fit within 13.9 min. The cost is disk reads: about 14 blocks a second, ≈ 117 MB/s per
  server, while the cursor is in a cold region, against 31 MB/s in run 18. Any change that meets the
  bound on this stream reads about 73 GB a sweep. Charging only the block-lock time would not help,
  because the read in runs under `mb.mu`. A byte-rate cap would not adapt to a slower disk. The
  per-read bound and W4.2 are unchanged: the walk's share of store-hold time stays about 1-2%. Test:
  `TestJetStreamInterestWalkPacesAColdStreamAtItsWarmDuty`. With a 20 ms warm and no hold, a pass
  over a cold stream must prove at least 30% ÷ 20 ms spans a second (red on rev7j-e, which proves
  10% ÷ 20 ms), and read in no more than the warm duty allows.
- **Rule 13(b)'s bound does not change.** A sweep must finish within 13.9 minutes on this stream,
  the bound runs 16-18 were judged by (`stream ÷ (10% × 1,100 a block ÷ 14.1 ms)`). A bound computed
  from the run's own read-in cost could not fail on a slow disk, so it is not the gate. The report
  prints it beside the gate as a diagnostic:
  > expected sweep = stream sequences ÷ sequences a cold block × one cold block's read-in time ÷ warm duty

  computed from the run's own PASS lines (sequences a block is `advance` over the blocks read in, a
  block's read-in time is the warm bucket's charge over those blocks). On run 18's figures (750 a
  block, 25 ms, 35%) it is about 10.4 min; at 10% it was about 36-39 min, the crawl runs 17 and 18
  showed.

**NumPending.** The member `fix/numpending-warms-outside-store-lock-v2.15` reads the counted blocks'
subject state outside `fs.mu`, but its count still checked and loaded caches under `fs.mu.RLock`. That
is the same revival, and r16base2 nats-0's 3,373 ms NumPending hold fits it. A new commit on that
member hides a weakly held cache while the count holds the block's lock (`hideWeakCache`,
`restoreWeakCache`). The block then reads as not in memory, and a load reads it from disk. The
reference is put back unless a cache the count read in replaced it. The warm-up takes a weakly held
cache back with no lock held. `elastic.Pointer` gains `Strong()`, which reports a strongly held
pointer without reviving a weak one.

**Red tests.** On rev7j-d (`9947ed26`), each of these fails 3 of 3 for its own reason:
- `TestFileStoreLoadNextMsgMultiUpToResidentRevivesNoCache`: a resident read stops before a block
  whose cache is weakly held but alive.
- `TestStoreLoadNextMsgMultiUpToBatchAllocatesNothing`: a 64-match file-store batch read allocated
  65 times. The memory store already allocated nothing.
- `TestJetStreamInterestWalkLoadsNoBlockUnderTheStoreLock`: the walk read 50 blocks in under the
  lock.
- `TestNoRaceJetStreamInterestWalkHoldsNoStoreLockThroughAMark`: a writer of the store waited
  267-281 ms against revivals of 271-291 ms.

The member's red test is `TestNoRaceFileStoreNumPendingRevivesNoCacheUnderTheStoreLock`, for both
counts. Both GC-mark tests skip on a machine whose revivals wait under 100 ms.

**What remains.** Stock code outside the walk and the count still revives under a block's lock. The
block's cache-expiry timer calls `tryExpireCacheLocked`, which calls `Value()` under `mb.mu`, and a
reader that holds `fs.mu.RLock` and waits for that `mb.mu` waits for the mark too. Run 18's holds by
site will show whether that path matters.

### 13.12 Gate amendments for run 20

Written 2026-12-22 after run 18's verdict (`r18-report.out`), with POLL's approval at 23:31Z. Run 20 is
judged by this text. Its verdict prints each amended rule's result under the old text beside the
result under the new text. Each amendment has a planted control in the judge's own tests, and the
control must fail the new text.

**W4.2, the walk's share (instrument fix).**
- Old: the W4 line added each pass's whole hold into the 10 s window in which the pass ended
  (counters-run18.patch:4857, 3968). A 30 s pass's hold could land in one window, which is how a
  line showed a 26.6 s token wait inside 10 s.
- New: each read's hold is added to the window in which the read happens. The bound is unchanged:
  at most 15% of each window's store-hold time.
- Planted control: a synthetic read whose hold exceeds 15% inside one 10 s window fails W4.2.

**W4.1, the walk's longest hold (instrument fix).**
- Old: every window counted, including the rig's own stop-the-world control windows. In those
  windows every holder of every lock stops at once (debug=2 goroutine dumps).
- New: a window the rig marks `control=true` in its STW line is reported beside W4.1, not judged
  by it. Every other window is judged as before: no walk store hold over 100 ms.
- Planted control: a 160 ms walk hold in a window not marked control fails W4.1.

**Rule 14.2, the ack drain's longest hold (instrument fix).**
- Old: every drain window counted, including the rig's own stop-the-world control windows.
- New: a hold inside a window the rig marks `control=true` in its STW line (debug=2 dumps) is
  reported beside 14.2, not judged by it. Every other window is judged as before: no drain hold of
  5 ms or more, and no hold that crosses a store call.
- Planted control: a 48 ms drain hold in a window not marked control fails 14.2.

**Rule 13(a), the cursor moves forward.**
- Old: every budget-ended pass advances the cursor, and the cursor never moves back except at a
  wrap.
- New: every budget-ended pass advances the cursor; a pass that moved back advances it if it ends
  past the point it moved back to. The cursor moves back only at a wrap, or once in a pass to
  exactly the lowest floor among the consumers that joined or were reset since the end of the
  previous pass, when that floor is behind the cursor at the move back. That floor is the floor
  the consumer had when it joined or its reset count rose, before the walk moved it. A consumer
  joined if it has a floor now and had none at the end of the previous pass; a consumer removed and
  created again since the end of the previous pass joined. It was reset if its reset count rose
  since the end of the previous pass. Every other move back fails. This includes a move back that
  lands anywhere other than that floor, a move back when no consumer joined or was reset, and a
  second move back in the same pass. Reading back to a joined or reset consumer's floor is the safe
  behaviour, because the alternative is to skip messages that consumer still wants. A consumer
  reset every pass can hold the cursor back, but not deletion, which its own floor already holds.
- The PASS line reports `rewind_to=`: the lowest such floor (as it was at the join or reset), or
  `none` when no consumer joined or was reset.
- Planted controls, each judged by the new text:
  - must fail: the cursor moves back with no wrap, no joined consumer and no reset;
  - must fail: a consumer joins with its floor at or ahead of the cursor at the move back, and the
    cursor moves back;
  - must fail: the cursor moves back past `rewind_to`;
  - must fail: the cursor moves back to a point short of `rewind_to`;
  - must fail: a second move back in the same pass;
  - must fail: a move back to 0 with `rewind_to=none`;
  - must pass: a consumer is reset, and the cursor reads back to exactly its floor before the reset;
  - must pass: a consumer joins and another leaves in one pass (no rise in the number of floors),
    and the cursor reads back to exactly the new consumer's floor.

**Rule 13(c), floors do not lose ground (instrument fix).**
- Old: no single rise in `not_at_target` of more than 5% of floors outside a refresh. The PASS
  counter counted a held floor twice: as held, and also as `at_next`, `at_proven` or
  `not_at_target` (counters-run18.patch:4780-4799). So held floors changing category as the cursor
  left a dense region read as rises.
- New: a held floor counts only as held. `not_at_target` counts only floors the walk still owes
  progress: not held, not done, with no match and no retry, and proven below the end. The rule
  text is otherwise unchanged.
- Planted control: a floor that is not held and makes no progress across passes still counts in
  `not_at_target`, and a rise of more than 5% of floors from such floors fails 13(c).

## 14. Revision 8: the ack drain's hold on the stream lock, and the one cold follower

Written 2026-12-22; the clock read 13:02:13Z when writing began. Source: run 11b's report
`/mnt/durable/sami/infra-3663-hubcapacity-2026-12-20/r11b-report.out`, read whole; the line numbers
in brackets are that file's. The build is rev7 v1 + PF (11.4) + A3 (12.2). rev7e (13.9) is being
built for run 13; it fixes the walk's holds and touches neither of this section's two faults.

### 14.1 What run 11b says

**PF worked, on five followers of six.** Removal block reads in the drain: r11bbase nats-1 and
nats-2 and r11bbase2's three at 1-4 ms per block, against run 8's 6-17.7 ms [649-653]. The sixth,
**r11bprocs8 nats-0, stayed at 14.1 ms per block** (5,085 disk reads in 71.7 s), and it is the one
server that paused quorum, twice, with a stream backlog of 188,855 [310-312, 654].

**The gate failed on publish latency, on the leaders.** Three of three arms lost no message, but
r11bbase held a publish 1,159 ms and a CI copy 1,242 ms, and r11bprocs8 2,219 and 2,240 ms
[81, 302]. r11bbase2 passed rule 3a and failed on memory: anon 23,880 and 23,492 MiB against the
22,937 MiB line [27-28].

**The ack drain is what holds the stream lock.** On every drain leader it held the lock for 27-44%
of the drain's 901 s, with queue depths in the millions [111, 145, 179, 218, 252, 286, 328, 362,
396]:

| run, leader | drain holds the stream lock | longest single hold | queue depth, oldest entry |
|---|---:|---:|---|
| r11bbase nats-0 | 400.4 s of 901 s (44%) | 257 ms | 2,821,744, 215.7 s |
| r11bbase nats-1 | 279.2 s (31%) | **3,617 ms** | 84,252, 4.1 s |
| r11bbase2 nats-0 | 391.2 s (43%) | 130 ms | 2,863,579, 198.3 s |
| r11bprocs8 nats-1 | 392.6 s (44%) | **2,082 ms** | 3,127,712, 201.7 s |

In the windows that held a publish over a second, the queue took 9,037-14,912 pushes a second and
drained 1,890-6,938 [84-90]: the drain cannot keep up, so it holds the lock almost continuously and
the queue grows to three million entries, 216 s old. The one slow window of r11bprocs8 is the
mirror image: 401 pushes a second against 18,892 drained, a 9.50 s hold in a 10 s window, and the
run's worst publish [307]. **r11bbase2 nats-1 failed rule 3c the same way**, at 71,786 at 12:38:49
[236, 886], with its blocks at 3.3 ms [653]: that window's removals jumped to 121,510 against the
12,000-14,000 of the windows before it [885-886]. [INFERENCE] That is the leader's queue catching
up — r11bprocs8's catch-up window drained 18,892 acks a second against 401 pushes [307] — and a
burst of delete proposals a follower cannot apply at that rate. So the queue's depth is not only a
symptom: the catch-up that empties it is itself a load on every follower.

**Two chains reach the publisher, and the counters name both.**
- *The long single hold.* r11bbase nats-1's 3,617 ms drain hold is the same window as its walk's
  3,613 ms store hold [687], and its publish waited 3,026 ms on the store lock [157]. The drain was
  inside `ackMsg`, waiting for the **store's read lock**, while holding the **stream lock**: store
  → stream → publisher. rev7e shortens the walk's hold; it does not stop the ack drain holding the
  stream lock across a store call, and any other long reader does the same again.
- *The continuous hold.* r11bbase nats-0 never holds longer than 257 ms, yet seven windows held a
  publish over a second [84-90], with the lock's longest stall (a run of holders) at 21.9 s [83].
  The apply goroutine's samples in those windows show it waiting for the **store's write lock** in
  `StoreRawMsg` (9 of 40) and `RemoveMsgs` (5 of 40), and for a mutex (18 of 40) [673-678]. So the
  publish path waits for the stream lock behind the drain, and the apply path waits for the store
  lock behind the removals: the two are serialized against each other for most of every window.

### 14.2 The decision

Three changes, the smallest set that can pass the gate, each with its own red tests. They are
independent: S1 is the leaders' publish latency (rule 3a), S2 is the one cold follower (rules 1, 2
and 3c on r11bprocs8 nats-0), S3 is the memory line, which r11bbase2 fails on its own.

**S1: one ack's hold on the stream lock is bounded, and the drain is fast enough to keep the queue
small.** Lines are `4a4ee16d`'s, the run's build (`src11b/`).

1. **Nothing inside the hold may wait for the store.** Today `ackMsgWait` takes `mset.mu.Lock()`
   (9991) and then calls `store.FastState` (10006) and `noInterest` → `needAck`, which takes each
   consumer's `o.mu.RLock()` (consumer.go:4073) and inside it may call `store.SubjectForSeq`
   (4085). Both are store calls under the stream lock, and the second is worse than it looks: a
   consumer holds its own `o.mu` across its store reads, which the run's dump shows waiting on the
   store's read lock [765-766], so one ack's hold can last as long as a consumer's block read.
   - The drain reads, **before** the hold and once per chunk, on its own goroutine and holding no
     stream lock: `FastState` for `FirstSeq`, and the chunk's subjects. The pre-read is itself a
     blocking store read — `SubjectForSeq` takes `fs.mu.RLock`, then `mb.mu`, and loads the block
     when its cache is gone (10082-10101), which is the follower's 14.1 ms read — and 256 of them
     run one after another, so it gets a **budget of 2 ms per wake**: what it has not read by then
     waits for the next wake, and the work it moved out of the hold is bounded rather than hidden.
     `SubjectForSeq` copies the subject (10098), so a chunk of them is safe to hold.
   - It records **three** states per sequence, because an empty subject is not "unknown" to the
     interest check: with a subject it asks only the consumers the sublist matches (9826-9837),
     with an empty one it asks **all 1,427** (9816-9825), and N1's own lookup answers a third way —
     a sequence at or below `LastSeq` that the store does not hold is **gone**: it clears the
     pre-acks and returns no interest (9801-9813).
     - *subject*: passed into the hold, which takes the sublist path;
     - *gone*: the drain clears that sequence's pre-acks and skips the ack, as 9801-9813 does, and
       never enters the hold;
     - *unknown* (the budget ran out, or the read failed): the hold runs with `_EMPTY_` and the
       check does its own lookup, as it does today.
   - Inside the hold, the drain takes each consumer's lock with **`TryRLock`**. On a failure it
     ends the slice, releases `mset.mu`, takes that consumer's `o.mu.RLock()` outside and releases
     it at once, then retries the ack from the start. `ackMsgWait` is idempotent: it re-reads the
     state, and a sequence already removed takes the `seq < FirstSeq` return (10021-10024). An ack
     is retried at most **twice**; the third failure puts it back at the end of the queue, so one
     busy consumer cannot make the drain spin on the same entry.
   - **All of this is the drain's path only.** A non-clustered consumer acks in place:
     `processAckMsgLocked` calls `mset.ackMsg` on the acking goroutine when `ackInPlace`
     (consumer.go:4026-4039), which keeps today's blocking `o.mu.RLock`. That path has no queue to
     slice and no publisher waiting behind a drain, so S1 leaves it as it is — and it is why the
     tests below must put their acks on the queue.
2. **The re-checks the hold makes are named.** `FirstSeq` only rises, so a sequence the store has
   passed yields a delete proposal that applies as not found — a no-op, which is what a racing
   second ack does today. For the other end the hold must **not** use the `FastState` read from
   before it: a stale `LastSeq` would register a pre-ack for a message stored meanwhile
   (10009-10014), after the store-time check (7565-7573) had already run, and the message would
   stay until a walk. The hold compares against **`mset.lseq`**, the leader's own last sequence,
   which is stream state under the lock it already holds and needs no store call.
3. **A time-sliced hold, and a bounded skip.** The drain works for at most `ackDrainSliceMax`
   (1 ms) per acquisition, releases, and calls `runtime.Gosched()`. It skips a slice while the
   stream's apply goroutine is waiting for the stream or the store lock (an atomic the apply loop
   sets around its waits), **but never for more than `ackDrainSkipMax` (5 ms) in any 10 ms**: the
   apply loop waits on a lock in 32 of 40 samples in the slow windows [673-678], so an unbounded
   skip would starve the drain and grow the queue that S1 exists to shrink.
4. **Throughput.** Rule 3's depth of 100,000 at the measured peak of 9,000-15,000 pushes a second
   [84-90] needs about **15,000 acks a second sustained**, against the 1,890-6,938 the slow windows
   managed. The arithmetic: the run held the lock 400.4 s for 5.86 M acks, 68 µs each. Points 1
   and 2 take the store calls out of that time: what is left is `csl.Match`, 4.9 `needAck` calls of
   in-memory state, and `ForwardProposal`. At even 30 µs an ack that is 33,000 a second of
   lock-held work, and with the 1 ms slice and the 5 ms skip bound the drain gets at least half of
   each window, so **over 15,000 a second** with the lock free for publishes the rest of the time.
   The 68 µs is **held time only** (400.4 s over 5.86 M acks), so the drain's ceiling is the
   pre-read plus the hold, both on the one goroutine: 14.5 reports acks a second against that
   ceiling, and the pre-read's own time beside it, so the next run shows which half binds. If the
   measured rate still falls short, the next lever is the evaluation under its own `ackMu` as a
   reader, which 14.5's counters decide.
5. **Interest evaluation keeps its serialization**, which is what the write lock gives it today
   ("Don't make this RLock(). We need to have only 1 running at a time to gauge interest across all
   consumers", 9990). S1 shortens the hold; it does not remove it.
6. **Followers test their cheap case first.** A follower only acts when `seq == state.FirstSeq`
   (10061); everything else ends at 10070. Testing that before the interest evaluation cuts the
   followers' 27-35% of held time to almost nothing, and it changes no outcome, because the
   evaluation's result is discarded on that path.

**Correctness.** The order of acks is unchanged: the drain takes them from the queue in order, one
evaluation at a time. No message a consumer still wants is removed: the interest check is the same
check, with the subject supplied instead of looked up, and the `TryRLock` retry re-runs it from the
start rather than skipping it. No message that lost its last interest is kept: the `lseq`
comparison closes the window the first draft left open, and a sequence below `FirstSeq` is already
gone. Pending, redelivery and num-pending are consumer-side and untouched. A3's contract stands:
the consumer's raft apply still never waits for the stream lock.

**S2: the read-ahead goes deeper than one block, and it covers the sequences the current entry
already names.**

PF (11.4) reads the next block when a removal had to read one from disk. On r11bprocs8 nats-0 it
started 5,070 read-aheads for 5,085 cold reads, was "busy" 15 times, spent 168.8 s and left the
reads at 14.1 ms [654]: one block ahead, one in flight, is not enough when the apply loop is
83,197 entries behind [727] and reads a block as fast as the prefetcher can.

1. **Depth.** Keep up to `rmReadAheadDepth` (4) reads in flight instead of PF's one, which its
   compare-and-swap limits to a single prefetch at a time.
2. **The source is the entry the apply loop already holds**, not the raft queue, which cannot be
   peeked. A committed delete entry carries a run of sequences (D1 applies them in runs), and
   `applyStreamEntries` decodes them before it calls `removeMsgs`. The removal path takes **that
   run's remaining sequences** — the ones after the one it is removing, capped at
   `rmReadAheadRuns` (64) — and asks the store for their blocks. Nothing is read beyond what the
   apply loop is already committed to removing, and the apply order is unchanged: only the page
   cache is warmed earlier.
3. **The store method is named**: `ReadAheadFor(seqs []uint64)`, which maps the sequences to blocks
   through `fs.blks` under the store's read lock, reads no message block, and starts at most
   `rmReadAheadDepth` file reads for the distinct blocks it has not already started. A memory
   store's implementation does nothing.
4. **A miss counter that can fail**: every cold read records whether a read-ahead for that block
   had been started and had finished. Started-but-unfinished is the 14.1 ms case.

**Correctness.** The read-ahead reads a file into the page cache and touches no store state, holds
no store or stream lock while reading, and is dropped when the store closes (PF's argument, 11.4).
It cannot change what is removed or when; at worst it reads a block nothing needs. Its cost is
bounded: the 4 reads in flight put 32 MiB in the **page cache**, the heap cost is their four
1-MiB pooled read buffers, and the 64 sequences cost a slice of 512 bytes.

**S3: the file store's block-buffer pools keep a bounded amount of memory.**

**First, a correction.** The first draft of 14.4 read the heap profiles' `init.func7`, `init.func9`
and `init.func10` as the dedupe. They are not. Resolved with
`go tool pprof -top -lines <profile>`, they are the **block-buffer pools of the file store**
(`blkPoolTiny`, `blkPoolSmall`, `blkPoolMedium`, `blkPoolBig`, filestore.go:1161-1184 at
`c6caeeb9`; the run's build reports them at filestore.go:1150, 1162 and 1168). On the two servers
that failed the memory line:

| server, in-use heap at the anon peak | block-buffer pools | dedupe (ids and entries) | ack queue |
|---|---:|---:|---:|
| r11bbase2 nats-0, 9.48 GB | **4.69 GB** (2.41 + 1.29 + 0.99) | 3.54 GB (2.50 + 1.04) | 0.14 GB |
| r11bbase2 nats-1, 12.37 GB | **7.16 GB** | 3.59 GB (2.54 + 1.05) | 0.00 GB |

The dedupe is real and second (its ids come through `checkMsgHeadersPreClusteredProposal`, and its
size is the stream's duplicate window times its publish rate, which the hub's stream config sets,
not the fork). The pools are first, and they are the fork's own churn: the drain's removals report
12,000-14,000 **cold loads** per 10 s window on each server [661-670], nearly all of them cache
revivals rather than disk reads, and each one that misses takes a buffer from a pool.

**Where the pools' bytes are held, and how much the line needs.** The allocation site is not the
holder: on r11bbase2 nats-0 the pools' 4.69 GB arrive through `compactWithFloor` (1,292 MB,
recycled when it returns), the consumers' `getNextMsg` (1,212 MB) and the walk (676 MB), so part
of it sits idle in a pool and part is a loaded block's cache. The gap to the line is smaller than
the first draft said: anon peaked at 23,880 and 23,492 MiB against 22,937, so **0.6-0.9 GiB** must
go, not 6-8 GB. Since anon tracks about twice the live heap (`heap_live 11.78 GiB, gc_goal
23.57 GiB`; `heap_live 9.48 GiB, gc_goal 18.96 GiB` [744, 863]), **300-450 MiB of live heap is the
whole requirement**, which a cap well below the measured gigabytes meets with room to spare.

**The change.** `getMsgBlockBuf` and `recycleMsgBlockBuf` (filestore.go:1187-1203 and below) keep
an `atomic.Int64` of pooled bytes per class: a recycle adds `cap(buf)` and a get subtracts it,
clamped at 0. **A recycle whose class is already at `blkPoolMaxBytes` drops the buffer instead of
putting it back.** Defaults, about one GC cycle's churn rather than the whole drain's: 16 MiB tiny,
32 MiB small, 64 MiB medium, 128 MiB big. `registerRecycle`'s cleanup (1210-1224) goes through the
same function, so a buffer the collector frees is counted and dropped the same way.

**Correctness.** A `sync.Pool` of block buffers is a cache of **empty** buffers: `getMsgBlockBuf`
returns them sliced to zero length (1190-1196) and every caller fills them from the file. Dropping
one loses no data and changes no store state; the next load allocates a fresh buffer, which is what
a pool miss already does, and what 1197-1201 does today for an oversized one. The only cost is
allocation and GC work, which is why the cap is generous rather than zero. The dedupe's guarantee
is untouched: S3 changes nothing on that path.

**The counter is an estimate, not an accounting.** A `sync.Pool` drops its victim cache at a GC
without telling anyone, so the counter reads high until the next get. It is reported as such, and
the rule judges the heap (14.5), not the counter. The error is one-sided — it over-reports what is
pooled — and the cost of a wrong drop is one allocation.

**What S3 does not decide.** 14.5's counter splits the pools' bytes into what sits idle in a pool
and what a loaded block holds. If a server is still over the line with the idle bytes at the cap,
the next lever is how many blocks are cached at once, not the pool; if the dedupe is what holds it,
that is the stream's duplicate window, a question for the hub's owner, as 12.3 says of memory.

### 14.3 Red tests

**How the three S1 tests put acks on the drain (D1).** An explicit ack on a **non-clustered**
consumer never reaches the queue: `processAckMsgLocked` calls `mset.ackMsg` itself when
`ackInPlace` (consumer.go:4026-4039), and the queue is pushed only by an AckNone delivery
(6056) and by A3's `applyConsumerMsgOp`. So "an R1 interest stream, queue N acks" would leave the
drain idle: no slice, no skip, and in S1-c an in-place `ackMsg` that blocks at B's lock on the
base **and** with S1, since S1 changes the drain's path only. Each test therefore **pushes onto
the stream's queue itself**: `mset.ackq.push(consumerAck{o, seq})`. `ackLoop` runs for every
stream, clustered or not (stream.go:8702), so this works on a single server and keeps the tests
out of a cluster. Where a test needs the consumer's own state moved as well, it lets the client
acks settle first and then pushes the same sequences again, which is a no-op for the consumer and
a full ack for the drain.

- **S1-a, `TestJetStreamAckDrainDoesNotHoldTheStreamLockOverAStoreCall`** (jetstream_test.go):
  wrap the stream's store so `FastState` blocks on a channel, in the pattern of
  `blockedInterestWalk` (jetstream_consumer_test.go:15543). Push 1,000 acks onto `mset.ackq`, let
  the drain run, and while `FastState` is blocked, assert a publish completes within 200 ms. Red
  on the run-11b build: `ackMsgWait` calls `FastState` under `mset.mu` (stream.go:9991, 10006), so
  the publish waits for the test to unblock the store, which reproduces r11bbase nats-1's
  3,617 ms hold.
- **S1-c, `TestJetStreamAckDrainDoesNotHoldTheStreamLockOverAConsumerLock`** (jetstream_test.go),
  B1's test. Its conditions are what make it reach `needAck` at all, since the check asks only the
  consumers the sublist matches and never the acking one (9785-9786, 9826-9837):
  1. An R1 interest stream on `foo`, on **the server that leads it**, so the ack takes the
     leader's path and not a follower's early return (10055-10070).
  2. Durables **A** and **B**, both filtered on `foo`, so B's filter matches what A acks, and B
     holds **no pre-ack** for those sequences, which would make the check skip it (9785-9786).
  3. Publish 100 messages; let A deliver and acknowledge them, and let those in-place acks settle;
     B acknowledges nothing.
  4. Take B's **write** lock (`o.mu.Lock()`) in the test, **push A's sequences onto `mset.ackq`**,
     and assert a publish completes within 200 ms. Then release.

  Red on the run-11b build: the drain's `needAck` blocks at B's `o.mu.RLock()` (consumer.go:4073)
  while it holds `mset.mu`, so the publish waits for the test to release B — the chain the run's
  dump shows at [765-766] — and the queue does not drain. With S1 the `TryRLock` fails, the drain
  ends the slice and releases the stream lock, and the publish goes through. Pushing is what makes
  the test discriminate: with client acks alone it would be red both ways.
- **S1-b, `TestJetStreamAckDrainKeepsDrainingWhileTheApplyLoopWaits`**, which replaces the first
  draft's test (that one was not red: the run-11b `ackLoop` already unlocks after every ack,
  stream.go:8877-8891, so an uncontended 256-entry chunk is not one hold). **The skip is part of
  the member under test**, so the reference is the member with its skip bound removed through a
  hook named for what it does, **`testAckDrainSkipUnbounded`** — not "`ackDrainSkipMax` at 0",
  which reads as "never skip" and would make the reference pass. Set the "apply loop is waiting"
  hook to report **true for ever**, push 100,000 acks onto `mset.ackq`, and assert both: the
  queue's own length falls by at least 20,000 within 2 s, and the member's skip counter reports at
  most 5 ms skipped in every 10 ms. With `testAckDrainSkipUnbounded` set, the depth does not move.
- **S2-a, `TestFileStoreRemovalReadAheadCoversTheRunsSequences`** (filestore_test.go), B4's test:
  a cold store of 20 blocks; a test hook holds every read-ahead until the test releases it; remove
  a run of sequences that **skips** blocks (one sequence in every second block), so that the next
  block is the wrong guess; assert at least 2 read-aheads are in flight at once and that the
  blocks they name are the run's blocks. Red on the run-11b build: PF's compare-and-swap allows
  one in flight and only guesses the next block, so the count is 1 and its block is not in the
  run. The first draft's sequential version was not red, because one-ahead finishes in time there.
- **S2-b guard, `TestFileStoreRemovalReadAheadChangesNothing`**: with the read-ahead forced off and
  on, the same removals leave the same state: message count, first and last sequence, and the same
  `LoadMsg` answers. It passes before and after.
- **S3-a, `TestFileStoreBlockBufferPoolCapFreesTheBuffers`** (filestore_test.go), B5's test, which
  measures the heap rather than the counter that the cap makes true by construction: load 50 big
  blocks so their caches are live, release them all, call `runtime.GC()` **once**, and read
  `/gc/heap/live:bytes` from runtime/metrics. On the run-11b build it reads about 400 MiB, because
  the pool's victim cache survives one cycle; with `blkPoolMaxBytes` for the big class set to two
  blocks it reads about 16 MiB. Assert under 64 MiB.
- **S3-b guard, `TestFileStoreBlockBufferPoolCapChangesNothing`**: the same store with the cap at
  the default and at zero gives the same message count, first and last sequence, and the same
  `LoadMsg` answers. It passes before and after; it is the guard on "a pool holds empty buffers".
- **Existing tests:** `-run 'AckMsg|AckQueue|Interest|RemoveMsgs|ReadAhead|FileStoreRemove|BlockBuffer|Recycle'`.

### 14.4 What this does not fix

- **The dedupe's size**, 3.5-3.6 GB on the two servers that failed the memory line. It is the
  stream's duplicate window times its publish rate, so it is the hub's stream config, not a fork
  defect; S3's counters report it beside the pools. The ack queue is not the holder either: its
  push holds 147 MB [463, 511]. A three-million-entry queue is a symptom of S1's fault. 12.3's
  rule stands: the heap profiles name the holder before anyone resizes anything.
- **The queue's depth itself.** A bounded queue would push back on the consumer's raft apply, which
  is what A3 exists to prevent (12.2). The depth stays a counter and a warning, and S1 is what
  makes it fall.
- **r11bprocs8 nats-0's quorum pauses** are a consequence of its cold reads: with 14.1 ms per block
  the apply loop cannot keep up, so the stream backlog reached 188,855 [312]. If S2 does not bring
  that server's per-block time to the other five's 1-4 ms, the next lever is the memory the page
  cache gets on an 8-CPU server, which is 12.3's question, not a fork change.

### 14.5 Counters and what run 14 must show

Counters, per 10-s window and per phase:
- **the ack drain:** holds (count, total, longest), **how many holds crossed a store call** (S1's
  criterion, which must be 0); **the pre-read**: its time per wake, how often its 2 ms budget ran
  out, and the three states it recorded (subject, gone, unknown), since an unknown is a
  1,427-consumer scan under the hold; **consumer-lock waits**: `TryRLock` failures, the time each
  waited outside the stream lock, the acks retried after one and the acks requeued after two;
  slices ended by the time bound, slices skipped because the apply goroutine was waiting and the
  skip time per 10 ms against its 5 ms bound; pushes and drains per second **against the ceiling
  of pre-read plus hold**, depth and oldest entry;
- **the publisher's wait for the stream lock, by holder** (the ack drain, the apply loop, the walk),
  which run 11b could only infer from the apply goroutine's samples [673-678];
- **the read-ahead:** started, finished before the removal needed the block, started but unfinished,
  not started, depth in flight, and the per-block read time by server;
- **the block-buffer pools (S3):** per class, the pooled-bytes estimate and the recycles dropped at
  the cap (both reported, not judged: the estimate reads high after a GC), and the bytes the loaded
  blocks hold (the sum of `cap(mb.cache.buf)` over the blocks whose cache is loaded);
- **the dedupe:** entries and the bytes they hold, per stream, so the report names it rather than
  leaving it to a profile;
- **kept:** everything run 11b's report carries, so the two tables of 14.1 can be read again.

Run 14 passes this section when, on every arm:
1. no drain publish or CI copy over 1,000 ms (rule 3a), and none over 500 ms on the leaders;
2. the ack drain's holds cross a store call **0** times and its longest single hold is under 5 ms;
   its share of each drain window is **reported, not judged** (run 11b's 27-44% is the figure to
   read it against), since a faster drain may legitimately hold the lock more often;
3. the queue's depth stays under 100,000 and its oldest entry under 10 s, against 2.8-3.1 M and
   198-216 s, which needs the **15,000 acks a second** of S1's point 4 at the measured peak of
   9,000-15,000 pushes;
4. every follower's removal reads average under 5 ms per block, against r11bprocs8 nats-0's
   14.1 ms, and the read-ahead's "started but unfinished" share is under 10%;
5. every server's anon peak stays under the 22,937 MiB line in every phase. The pooled bytes and
   the loaded blocks' bytes are reported beside the dedupe's, so the report names the heap's three
   holders, but **only the anon peak is judged**: the pool counter cannot fail, since the cap makes
   it true by construction;
6. no quorum pause and no stream backlog over 50,000 (rules 2 and 3c), which is the consequence the
   three changes are for.

The control for 2 and 3 is run 11b itself: its counters show the holds and the depth, so a build
that does not move them fails the same way. The control for 4 is r11bprocs8 nats-0, the one server
PF did not help. The control for 5 is run 11b's heap profiles: a build without the cap must show
the pools at gigabytes, which is what `go tool pprof -top -lines` reads out of them today.
