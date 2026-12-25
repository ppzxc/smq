---------------------------- MODULE SqliteLease ----------------------------
(***************************************************************************)
(* Model of the SQLite storage's stored-state lease protocol (ADR-0019,    *)
(* ADR-0018). One source queue "src" with a dead letter queue "dlq".       *)
(*                                                                         *)
(* Each action is one operation of SqliteStorage. Operations run one at a  *)
(* time on one connection (ADR-0012). Those that share a commit are        *)
(* isolated by savepoints and publish no result before it (ADR-0028).      *)
(* Stored columns mirror the `message` table; NULL is modeled as the      *)
(* sentinel NULL and every comparison with NULL is FALSE, as in SQL.       *)
(*                                                                         *)
(* Mapping to code: see the verify skill's coverage table                  *)
(* (.agents/skills/verify-sqlite-lease/SKILL.md).                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Msgs,           \* how many messages producers publish
    MaxTime,        \* clock bound
    Leases,         \* lease durations a pull or extend may ask for
    Delays,         \* delays a publish or NACK may ask for (0 = none)
    PullMax,        \* chunk sizes a pull may ask for
    MaxDeliveries,  \* QueueOptions.maxDeliveries (0 = none)
    MoveCap,        \* DeadLetters.MAX_MOVES_PER_PULL
    SAC,            \* QueueOptions.singleActiveConsumer
    MaxTokens       \* bound on the lease_seq counter

NULL == 0 - 1   \* stored SQL NULL; ids, times and tokens are >= 0
INF  == 1000    \* Long.MAX_VALUE barrier

Ids == 1..(2 * Msgs)   \* each message at most once in src and once in dlq
Queues == {"src", "dlq"}

VARIABLES
    now,        \* clock.instant()
    row,        \* message table: id -> stored columns
    nextId,     \* next AUTOINCREMENT id
    leaseSeq,   \* meta.lease_seq
    cnt,        \* QueueCounters: queue -> [ready, leased, delayed]
    published,  \* ghost: how many messages were published
    lastToken,  \* ghost: token of the latest delivery of each id
    fate,       \* ghost: "live" | "acked" | "dead" per published src id
    skipped,    \* ghost: lower ids the latest pull passed over (FIFO check)
    issued,     \* ghost: every lease token a pull has handed out
    stale       \* ghost: a settle or extend succeeded with an older delivery's token

vars == <<now, row, nextId, leaseSeq, cnt, published, lastToken, fate, skipped, issued, stale>>

Absent == [present |-> FALSE, q |-> "src", token |-> NULL, deadline |-> NULL,
           avail |-> NULL, dc |-> 0, origin |-> 0]

\* SQL comparisons: NULL compares FALSE.
Gt(a, b) == a # NULL /\ a > b
Le(a, b) == a # NULL /\ a <= b

RowsIn(rs, q) == {i \in Ids : rs[i].present /\ rs[i].q = q}
Rows(q) == RowsIn(row, q)
Limit == IF MaxDeliveries > 0 THEN MaxDeliveries ELSE INF

\* STORED_READY: lease_deadline IS NULL AND available_at IS NULL
StoredReady(r) == r.deadline = NULL /\ r.avail = NULL

Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(S) == CHOOSE x \in S : \A y \in S : x >= y
\* The k smallest ids of S (ORDER BY id LIMIT k).
FirstK(S, k) ==
    CHOOSE T \in SUBSET S :
        /\ Cardinality(T) = IF Cardinality(S) < k THEN Cardinality(S) ELSE k
        /\ \A t \in T, s \in S \ T : t < s

Counts(rs, q) ==
    [ready   |-> Cardinality({i \in Rows(q) : rs[i].token = NULL /\ rs[i].avail = NULL}),
     leased  |-> Cardinality({i \in Rows(q) : rs[i].token # NULL}),
     delayed |-> Cardinality({i \in Rows(q) : rs[i].token = NULL /\ rs[i].avail # NULL})]

AddCnt(c, q, dr, dl, dd) ==
    [c EXCEPT ![q] = [ready |-> @.ready + dr, leased |-> @.leased + dl,
                      delayed |-> @.delayed + dd]]

DueAt(d) == IF d = 0 THEN NULL ELSE now + d   \* OutgoingMessage.delay / Disposition.availableAt

Init ==
    /\ now = 0
    /\ row = [i \in Ids |-> Absent]
    /\ nextId = 1
    /\ leaseSeq = 0
    /\ cnt = [q \in Queues |-> [ready |-> 0, leased |-> 0, delayed |-> 0]]
    /\ published = 0
    /\ lastToken = [i \in Ids |-> NULL]
    /\ fate = [i \in Ids |-> "none"]
    /\ skipped = {}
    /\ issued = {}
    /\ stale = FALSE

----------------------------------------------------------------------------
(* SqliteStorage.publish *)
Publish(d) ==
    /\ published < Msgs
    /\ row' = [row EXCEPT ![nextId] = [Absent EXCEPT !.present = TRUE, !.avail = DueAt(d)]]
    /\ cnt' = IF d = 0 THEN AddCnt(cnt, "src", 1, 0, 0) ELSE AddCnt(cnt, "src", 0, 0, 1)
    /\ nextId' = nextId + 1
    /\ published' = published + 1
    /\ fate' = [fate EXCEPT ![nextId] = "live"]
    /\ UNCHANGED <<now, leaseSeq, lastToken, skipped, issued, stale>>

(* SqliteStorage.pull (the operation body) *)

\* SELECT_ACTIVE_LEASE
HasActiveLease == \E i \in Rows("src") : Gt(row[i].deadline, now)

\* promote(): PROMOTE_EXPIRED_LEASES then PROMOTE_DUE_DELAYS
Promoted ==
    [i \in Ids |->
        IF row[i].present /\ row[i].q = "src"
        THEN [row[i] EXCEPT
                !.deadline = IF Le(@, now) THEN NULL ELSE @,
                !.avail    = IF Le(@, now) THEN NULL ELSE @]
        ELSE row[i]]
PromotedDelays == Cardinality({i \in Rows("src") : Le(row[i].avail, now)})

\* SELECT_EXHAUSTED: stored ready, delivery_count > 0 AND >= limit,
\* ORDER BY delivery_count, id LIMIT cap
Exhausted(rs) ==
    {i \in Rows("src") : StoredReady(rs[i]) /\ rs[i].dc > 0 /\ rs[i].dc >= Limit}
Before(rs, a, b) == rs[a].dc < rs[b].dc \/ (rs[a].dc = rs[b].dc /\ a < b)
Moving(rs) ==
    LET S == Exhausted(rs)
    IN CHOOSE T \in SUBSET S :
        /\ Cardinality(T) = IF Cardinality(S) < MoveCap THEN Cardinality(S) ELSE MoveCap
        /\ \A t \in T, s \in S \ T : Before(rs, t, s)

\* SELECT_DELAY_BARRIER: MIN(id) - 1 of rows with available_at, else Long.MAX_VALUE
Barrier(rs) ==
    LET D == {i \in RowsIn(rs, "src") : rs[i].avail # NULL}
    IN IF SAC /\ D # {} THEN Min(D) - 1 ELSE INF

\* SELECT_PULLABLE: stored ready AND delivery_count < limit AND id <= barrier
\* ORDER BY id LIMIT max
Pullable(rs, max) ==
    FirstK({i \in RowsIn(rs, "src") : StoredReady(rs[i]) /\ rs[i].dc < Limit
                                 /\ i <= Barrier(rs)}, max)

Pull(max, lease) ==
    /\ ~(SAC /\ HasActiveLease)    \* else empty result, nothing written
    /\ LET p   == Promoted
           mv  == IF MaxDeliveries > 0 THEN Moving(p) ELSE {}
           mvL == Cardinality({i \in mv : p[i].token # NULL})
           \* moveExhausted: one dlq insert per moved row, ids in move order
           ord == CHOOSE f \in [1..Cardinality(mv) -> mv] :
                      \A a, b \in 1..Cardinality(mv) : a < b => Before(p, f[a], f[b])
           newIds == [k \in 1..Cardinality(mv) |-> nextId + k - 1]
           moved == [i \in Ids |->
                       IF i \in mv THEN Absent
                       ELSE IF \E k \in 1..Cardinality(mv) : newIds[k] = i
                            THEN LET k == CHOOSE k \in 1..Cardinality(mv) : newIds[k] = i
                                 IN [Absent EXCEPT !.present = TRUE, !.q = "dlq",
                                                   !.origin = ord[k]]
                            ELSE p[i]]
           c1 == AddCnt(AddCnt(cnt, "src", PromotedDelays - (Cardinality(mv) - mvL),
                                   0 - mvL, 0 - PromotedDelays),
                        "dlq", Cardinality(mv), 0, 0)
           picked == Pullable(moved, max)
           fromReady == Cardinality({i \in picked : moved[i].token = NULL})
           tok == leaseSeq + 1
           lower == IF picked = {} THEN {}
                    ELSE {i \in Rows("src") \ mv : i < Max(picked) /\ i \notin picked
                                                   /\ moved[i].dc < Limit}
       IN
       /\ nextId' = nextId + Cardinality(mv)
       /\ fate' = [i \in Ids |-> IF i \in mv THEN "dead" ELSE fate[i]]
       /\ skipped' = lower
       /\ IF picked = {}
          THEN /\ row' = moved
               /\ cnt' = c1
               /\ UNCHANGED stale
               /\ UNCHANGED <<leaseSeq, lastToken, issued>>
          ELSE /\ leaseSeq' = tok
               /\ row' = [i \in Ids |->
                            IF i \in picked
                            THEN [moved[i] EXCEPT !.token = tok, !.deadline = now + lease,
                                                  !.dc = @ + 1]
                            ELSE moved[i]]
               /\ cnt' = AddCnt(c1, "src", 0 - fromReady, fromReady, 0)
               /\ lastToken' = [i \in Ids |-> IF i \in picked THEN tok ELSE lastToken[i]]
               /\ issued' = issued \cup {tok}
               /\ stale' = (stale \/ tok \in issued)   \* a reused token makes old holders current
    /\ UNCHANGED <<now, published>>

(* SqliteStorage.settle, one Disposition per step. The code settles a whole *)
(* list in one operation; splitting it only adds interleavings.             *)
Holds(t, i) == row[i].present /\ row[i].token = t
StaleIf(t, i) == stale' = (stale \/ t # lastToken[i])

\* settleAck: DELETE FROM message WHERE id = ? AND lease_token = ? RETURNING queue_id
Ack(t, i) ==
    /\ Holds(t, i)
    /\ row' = [row EXCEPT ![i] = Absent]
    /\ cnt' = AddCnt(cnt, row[i].q, 0, 0 - 1, 0)
    /\ fate' = [fate EXCEPT ![i] = "acked"]
    /\ StaleIf(t, i)
    /\ UNCHANGED <<now, nextId, leaseSeq, published, lastToken, skipped, issued>>

\* settleNack: UPDATE message SET lease_token = NULL, lease_deadline = NULL,
\*             available_at = ? WHERE id = ? AND lease_token = ?
Nack(t, i, d) ==
    /\ Holds(t, i)
    /\ row' = [row EXCEPT ![i].token = NULL, ![i].deadline = NULL, ![i].avail = DueAt(d)]
    /\ cnt' = IF d = 0 THEN AddCnt(cnt, row[i].q, 1, 0 - 1, 0)
                       ELSE AddCnt(cnt, row[i].q, 0, 0 - 1, 1)
    /\ StaleIf(t, i)
    /\ UNCHANGED <<now, nextId, leaseSeq, published, lastToken, fate, skipped, issued>>

\* reject: copy to the dead letter queue, then delete with the token
Reject(t, i) ==
    /\ Holds(t, i)
    /\ row[i].q = "src"   \* the dlq has no dead letter queue of its own: throws
    /\ row' = [row EXCEPT ![i] = Absent,
                          ![nextId] = [Absent EXCEPT !.present = TRUE, !.q = "dlq",
                                                     !.origin = i]]
    /\ cnt' = AddCnt(AddCnt(cnt, "src", 0, 0 - 1, 0), "dlq", 1, 0, 0)
    /\ nextId' = nextId + 1
    /\ fate' = [fate EXCEPT ![i] = "dead"]
    /\ StaleIf(t, i)
    /\ UNCHANGED <<now, leaseSeq, published, lastToken, skipped, issued>>

\* extend: UPDATE message SET lease_deadline = ? WHERE id = ? AND lease_token = ?
\*   AND (lease_deadline > now OR the queue is not single active consumer)
Extend(t, i, d) ==
    /\ Holds(t, i)
    /\ Gt(row[i].deadline, now) \/ ~SAC
    /\ row' = [row EXCEPT ![i].deadline = now + d]
    /\ StaleIf(t, i)
    /\ UNCHANGED <<now, nextId, leaseSeq, cnt, published, lastToken, fate, skipped, issued>>

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<row, nextId, leaseSeq, cnt, published, lastToken, fate, skipped, issued, stale>>

Done ==   \* clock bound reached: the model's end state, not a deadlock
    /\ now = MaxTime
    /\ UNCHANGED vars

Tokens == 1..leaseSeq

Next ==
    \/ \E d \in Delays : Publish(d)
    \/ \E m \in PullMax, l \in Leases : Pull(m, l)
    \/ \E t \in Tokens, i \in Ids : Ack(t, i) \/ Reject(t, i)
    \/ \E t \in Tokens, i \in Ids, d \in Delays : Nack(t, i, d)
    \/ \E t \in Tokens, i \in Ids, l \in Leases : Extend(t, i, l)
    \/ Tick
    \/ Done

Spec == Init /\ [][Next]_vars

StateBound == leaseSeq <= MaxTokens

----------------------------------------------------------------------------
(* Invariants *)

\* A single active consumer queue has at most one live lease at a time.
SingleActiveLease ==
    SAC => Cardinality({row[i].token : i \in {j \in Rows("src") : Gt(row[j].deadline, now)}}) <= 1

\* A single active consumer pull never passes over a lower id that can still
\* be delivered (exhausted rows awaiting dead-lettering are exempt).
SingleActiveFifo == SAC => skipped = {}

\* No message is delivered more than maxDeliveries times.
DeliveryBound == MaxDeliveries > 0 => \A i \in Rows("src") : row[i].dc <= MaxDeliveries

\* A settle or extend with an older delivery's token is STALE, never OK,
\* and no pull hands out a token an earlier pull already used.
StaleLeaseRejected == ~stale

\* counts() equals the stored state (ADR-0018 mapping).
CountersMatchStored == \A q \in Queues : cnt[q] = Counts(row, q)

\* A published message is live in src, acked, or has exactly one dead letter copy.
NoMessageLost ==
    \A i \in Ids :
        /\ fate[i] = "live" <=> (row[i].present /\ row[i].q = "src")
        /\ fate[i] = "dead" => Cardinality({j \in Rows("dlq") : row[j].origin = i}) = 1

TypeOK ==
    /\ now \in 0..MaxTime
    /\ nextId \in 1..(2 * Msgs + 1)
    /\ \A i \in Ids : row[i].dc \in Nat

=============================================================================
