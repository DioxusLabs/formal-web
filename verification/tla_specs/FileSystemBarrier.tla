------------------------- MODULE FileSystemBarrier -------------------------
\* Models the net main loop's sequence barriers that order an IndexedDB file copy ahead of later file system requests.
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Sequences

VARIABLES
    pendingBarriers,
    issuedBarriers,
    blockedRequests,
    arrivedRequests,
    enqueuedOps,
    lastMainLoopSequence

vars == << pendingBarriers, issuedBarriers, blockedRequests, arrivedRequests,
           enqueuedOps, lastMainLoopSequence >>

SequenceRange(sequence) == { sequence[i] : i \in 1..Len(sequence) }

RECURSIVE RemoveFirst(_, _)
RemoveFirst(sequence, value) ==
    IF sequence = <<>> THEN <<>>
    ELSE IF Head(sequence) = value THEN Tail(sequence)
    ELSE <<Head(sequence)>> \o RemoveFirst(Tail(sequence), value)

BlockedBy(barriers, sequence) == \E barrier \in barriers : barrier < sequence

UnblockedRequests ==
    SelectSeq(blockedRequests, LAMBDA request : ~BlockedBy(pendingBarriers, request))

Draining == Len(UnblockedRequests) > 0

RequestOperations ==
    { entry.sequence : entry \in
        { record \in SequenceRange(enqueuedOps) : record.kind = "request" } }

CopiedBarriers ==
    { entry.sequence : entry \in
        { record \in SequenceRange(enqueuedOps) : record.kind = "copy" } }

OperationPosition(kind, sequence) ==
    CHOOSE index \in 1..Len(enqueuedOps) :
        enqueuedOps[index].kind = kind /\ enqueuedOps[index].sequence = sequence

Init ==
    /\ pendingBarriers = {}
    /\ issuedBarriers = {}
    /\ blockedRequests = <<>>
    /\ arrivedRequests = {}
    /\ enqueuedOps = <<>>
    /\ lastMainLoopSequence = 0

BeginBarrier(sequence) ==
    /\ sequence \in Sequences
    /\ sequence \notin issuedBarriers
    /\ sequence \notin arrivedRequests
    /\ sequence > lastMainLoopSequence
    /\ ~Draining
    /\ pendingBarriers' = pendingBarriers \cup {sequence}
    /\ issuedBarriers' = issuedBarriers \cup {sequence}
    /\ lastMainLoopSequence' = sequence
    /\ UNCHANGED <<blockedRequests, arrivedRequests, enqueuedOps>>

RequestBlocked(sequence) ==
    /\ sequence \in Sequences
    /\ sequence \notin issuedBarriers
    /\ sequence \notin arrivedRequests
    /\ sequence > lastMainLoopSequence
    /\ ~Draining
    /\ BlockedBy(pendingBarriers, sequence)
    /\ arrivedRequests' = arrivedRequests \cup {sequence}
    /\ blockedRequests' = Append(blockedRequests, sequence)
    /\ lastMainLoopSequence' = sequence
    /\ UNCHANGED <<pendingBarriers, issuedBarriers, enqueuedOps>>

RequestEnqueued(sequence) ==
    /\ sequence \in Sequences
    /\ sequence \notin issuedBarriers
    /\ sequence \notin arrivedRequests
    /\ sequence > lastMainLoopSequence
    /\ ~Draining
    /\ ~BlockedBy(pendingBarriers, sequence)
    /\ arrivedRequests' = arrivedRequests \cup {sequence}
    /\ enqueuedOps' = Append(enqueuedOps, [kind |-> "request", sequence |-> sequence])
    /\ lastMainLoopSequence' = sequence
    /\ UNCHANGED <<pendingBarriers, issuedBarriers, blockedRequests>>

CopyRecordEnqueued(sequence) ==
    /\ sequence \in pendingBarriers
    /\ ~Draining
    /\ pendingBarriers' = pendingBarriers \ {sequence}
    /\ enqueuedOps' = Append(enqueuedOps, [kind |-> "copy", sequence |-> sequence])
    /\ UNCHANGED <<issuedBarriers, blockedRequests, arrivedRequests, lastMainLoopSequence>>

BarrierReleased(sequence) ==
    /\ sequence \in pendingBarriers
    /\ ~Draining
    /\ pendingBarriers' = pendingBarriers \ {sequence}
    /\ UNCHANGED <<issuedBarriers, blockedRequests, arrivedRequests, enqueuedOps, lastMainLoopSequence>>

BlockedRequestEnqueued(sequence) ==
    /\ Draining
    /\ sequence = Head(UnblockedRequests)
    /\ blockedRequests' = RemoveFirst(blockedRequests, sequence)
    /\ enqueuedOps' = Append(enqueuedOps, [kind |-> "request", sequence |-> sequence])
    /\ UNCHANGED <<pendingBarriers, issuedBarriers, arrivedRequests, lastMainLoopSequence>>

Next ==
    \/ \E sequence \in Sequences : BeginBarrier(sequence)
    \/ \E sequence \in Sequences : RequestBlocked(sequence)
    \/ \E sequence \in Sequences : RequestEnqueued(sequence)
    \/ \E sequence \in Sequences : CopyRecordEnqueued(sequence)
    \/ \E sequence \in Sequences : BarrierReleased(sequence)
    \/ \E sequence \in Sequences : BlockedRequestEnqueued(sequence)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ pendingBarriers \subseteq Sequences
    /\ issuedBarriers \subseteq Sequences
    /\ blockedRequests \in Seq(Sequences)
    /\ arrivedRequests \subseteq Sequences
    /\ enqueuedOps \in Seq([kind : {"copy", "request"}, sequence : Sequences])
    /\ lastMainLoopSequence \in Nat

BarrierStateConsistent ==
    /\ pendingBarriers \subseteq issuedBarriers
    /\ issuedBarriers \cap arrivedRequests = {}
    /\ \A i, j \in 1..Len(blockedRequests) :
          i # j => blockedRequests[i] # blockedRequests[j]

ArrivedRequestsAreAccounted ==
    /\ \A request \in arrivedRequests :
          request \in SequenceRange(blockedRequests) \/ request \in RequestOperations
    /\ SequenceRange(blockedRequests) \cap RequestOperations = {}

NoRequestEnqueuedBehindPendingBarrier ==
    \A request \in RequestOperations :
        \A barrier \in pendingBarriers : ~(barrier < request)

CopyPrecedesLaterRequests ==
    \A barrier \in CopiedBarriers :
        \A request \in RequestOperations :
            barrier < request =>
                OperationPosition("copy", barrier) < OperationPosition("request", request)

=============================================================================
