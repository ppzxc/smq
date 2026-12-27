---
name: verify-sqlite-lease
description: Model-check the SQLite storage's lease protocol (pull, promotion, settle, extend, dead-lettering, redrive, counts) with TLA+/TLC. Use when a change touches SqliteStorage pull/settle/extend/publish SQL, QueueCounters deltas, single active consumer rules, max deliveries, or ADR-0018/0019 behavior.
---

# Verify the SQLite lease protocol

`docs/verification/tla/SqliteLease.tla` models `SqliteStorage`'s stored state (ADR-0019) and its counters (ADR-0018). TLC explores every order of publish, pull, ACK, NACK, reject, redrive, extend and clock ticks within small bounds. Each step is one storage operation.

Operations that wait at the same time share one SQLite transaction and one commit (ADR-0028). A step is still atomic, so the model has no commit step:

- One thread at a time runs operations, one after another, on one connection (ADR-0012). A shared transaction is therefore a sequence of steps, in an order that TLC already explores.
- An operation that fails is rolled back to its savepoint, and its counter changes are dropped. The first operation has no savepoint, so its failure rolls back the transaction while it is still alone. In both cases the step never happened.
- If the shared transaction rolls back, none of its steps happened. No caller got a result or a lease token from it, so a later pull can use the same `lease_seq` value.
- Callers see results and counter changes only after COMMIT.

`GroupTransaction` and `TransactionExecutor` provide this isolation. `TransactionExecutorGroupTest` checks it, not TLC. If a change there breaks one of these four points, the model no longer describes the code.

## What it guarantees

Each invariant is a promise to users. If it breaks, users see the harm listed.

| Invariant | Promise | Harm if broken |
|---|---|---|
| `SingleActiveLease` | A single active consumer queue has at most one live lease. | Two consumers process the same queue at once, so the queue loses order. |
| `SingleActiveFifo` | A single active consumer pull never skips a lower id that can still be delivered. A delayed NACK blocks later messages. | Messages are delivered out of order. |
| `DeliveryBound` | `delivery_count` never exceeds `maxDeliveries`. | A poison message is redelivered past its limit. |
| `StaleLeaseRejected` | A settle or extend with an older delivery's token returns `STALE`. Lease tokens are never reused. | An old consumer ACKs a message that a newer consumer is still processing. |
| `CountersMatchStored` | `counts()` equals the stored state. Token means leased. No token with `available_at` means delayed. Everything else is ready. | `counts()` drifts until the file is reopened. |
| `NoMessageLost` | Every published message is in exactly one place: live in its queue, ACKed, or as one dead letter copy. A redriven message is live again. | A message disappears, or it is in a queue twice or in both queues. |

### Bounds and assumptions

The config files hold the bounds.

- `SqliteLeaseSac.cfg`: 3 messages, clock 0..3, lease 1, delays {0, 1}, chunk size {1, 2}, `maxDeliveries` 2, move cap 1, up to 3 lease tokens, no redrive. A run takes about 1–2 min.
- `SqliteLeaseSacRedrive.cfg`: the same, with 2 messages and 1 redrive. A run takes about 1 min. With 3 messages the run takes more than 9 minutes.
- `SqliteLeaseShared.cfg`: 2 messages, 1 redrive and no single active consumer. A run takes about 20 s. Without a redrive, 3 messages take more than 8 minutes.
- The model has one source queue with a dead letter queue. The dead letter queue is an ordinary queue without limits. It is pulled only when the config allows a redrive.
- Each settle covers one disposition. The code settles a whole list in one operation. Splitting the list only adds interleavings, so invariants still hold, but a counterexample may not be reachable in the code. If TLC reports one, check it against the real operation.

The model does not cover:

- `nextReadyAt`
- which operations share a commit
- `PullWaiter` and its wake-ups
- `MemoryStorage`
- crash durability
- `maxMessages`, which only refuses a publish
- schema upgrade
- snapshot
- declare, alter, delete and purge. The model's queue is never deleted, so the `q.name >= '$'` condition in the settle and extend SQL is always true in the model. `SqliteRemovalTest` checks it. After `alter` lowers `maxDeliveries`, a stored `delivery_count` can be above the new limit. The next pull moves that message to the dead letter queue and does not deliver it.
- the counters' commit-failure gap that ADR-0018 accepts

## Coverage and sync

Last confirmed in sync at commit **6706327**.

| Code (`src/main/java/io/github/ppzxc/smq/storage/sqlite/`) | Model operator |
|---|---|
| `SqliteStorage.publish` (insert + `tx.ready`/`tx.delayed`) | `Publish` |
| `SqliteQueues.SELECT_ACTIVE_LEASE`, `SqliteQueues.hasActiveLease` | `HasActiveLease` |
| `SqliteStorage.PROMOTE_EXPIRED_LEASES`, `PROMOTE_DUE_DELAYS`, `SqlitePull.promote` | `Promoted`, `PromotedDelays` |
| `SqliteStorage.SELECT_EXHAUSTED`, `SqlitePull.moveExhausted`, `DeadLetters.MAX_MOVES_PER_PULL` | `Exhausted`, `Moving`, `MoveCap`, the `mv`/`moved`/`c1` part of `Pull` |
| `SqliteStorage.SELECT_DELAY_BARRIER`, `SqlitePull.delayBarrier` | `Barrier` |
| `STORED_READY`, `PULLABLE_FROM_WHERE`, `SELECT_PULLABLE`, `SqlitePull.countPullable`, `leaseMessages`, `nextLeaseToken` | `StoredReady`, `Pullable`, the `picked`/`tok` part of `Pull` |
| `SqliteStorage.pull` (operation body) | `Pull` |
| `SqliteSettle.settleAck` | `Ack` |
| `SqliteSettle.settleNack` | `Nack` |
| `SqliteSettle.move` with `deadLetterQueue` | `Reject` |
| `SqliteSettle.move` with `originalQueue`, `DeadLetters.originalQueue` | `Redrive` |
| `extend` (UPDATE ... single active consumer clause) | `Extend` |
| `QueueCounters.Tx` deltas | `cnt`, `AddCnt`, `Counts` |

### Check whether the model needs another look

```sh
git diff --stat 6706327 -- \
  src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteStorage.java \
  src/main/java/io/github/ppzxc/smq/storage/sqlite/SqlitePull.java \
  src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteQueues.java \
  src/main/java/io/github/ppzxc/smq/storage/sqlite/SqliteSettle.java \
  src/main/java/io/github/ppzxc/smq/storage/sqlite/QueueCounters.java \
  src/main/java/io/github/ppzxc/smq/storage/DeadLetters.java \
  src/main/java/io/github/ppzxc/smq/storage/Disposition.java \
  src/main/java/io/github/ppzxc/smq/OutgoingMessage.java
```

This compares the sync commit with your working tree, so uncommitted edits show too. If the diff is empty, the model still describes the code. If it is not empty, read the diff against the table above. Move the sync commit in this file forward only after you confirm that the model describes the code at the new commit.

## Run

```sh
docs/verification/tla/check.sh          # all configs
docs/verification/tla/check.sh sac      # single active consumer only
docs/verification/tla/check.sh redrive  # single active consumer with a redrive
docs/verification/tla/check.sh shared   # shared queue only
```

The script downloads `tla2tools.jar` v1.7.4 once to `~/.cache/smq-tla/` and checks its sha256. It runs TLC on JDK 25 in a temp folder. A non-zero exit or `Invariant X is violated` means failure. `Model checking completed. No error has been found.` for every config means pass.

## When you change covered code

TLC checks the model, not the Java. A Java edit is invisible to TLC until you make the same edit in the model.

1. Make the same change in `SqliteLease.tla` as the operator from the table. Copy the SQL `WHERE` clause literally. Use `Gt`/`Le` for comparisons so that NULL stays FALSE. Apply counter deltas in the same action, as the code does inside the operation.
2. Run `docs/verification/tla/check.sh`.
3. If it passes, update the sync commit above once the change is committed.
4. If it fails, read the trace with the pstack `/statechart` skill. It shows the violation as the shortest path in plain words. Decide which case you have:
   - **Real bug.** The trace maps step by step to real calls, such as `pull(max=2)`, a clock tick, `extend(T1, id 2)`. Each step is one operation. Report it in code terms. Do not weaken the invariant.
   - **Modeling error.** A step does something the Java cannot do. Examples: NULL compared as a value, counter deltas applied outside the step, or a settle split that cannot happen. Fix the model, and cite the code line.
   - **Intended behavior change.** The promise itself changed, for example in a new ADR. Change the invariant with the user's approval and update the table above.

Never relax an invariant or bound only to make a run pass.

### Model mutations confirmed to fail

Each invariant has been seen to fail. Use these to check that the checker still bites after you edit the model.

| Mutation (code equivalent) | Fails |
|---|---|
| Extend without the single active consumer clause | `SingleActiveLease` (sac). Trace: a chunk of 2 expires, a pull re-leases one message, then a late extend revives the other. |
| Drop `delivery_count < ?` from `PULLABLE_FROM_WHERE` | `DeliveryBound` |
| Swap the `e.leased()` branch in `moveExhausted` | `CountersMatchStored` |
| `delayBarrier` always returns `Long.MAX_VALUE` | `SingleActiveFifo` (sac) |
| Ack/NACK/reject/redrive/extend `WHERE lease_token IS NOT NULL` instead of `= ?` | `StaleLeaseRejected` |
| `nextLeaseToken` reuses the previous value | `StaleLeaseRejected` |
| Reject inserts a dead letter row that does not reference its source | `NoMessageLost` |
| Redrive inserts a row that does not carry the dead letter's message | `NoMessageLost` |
