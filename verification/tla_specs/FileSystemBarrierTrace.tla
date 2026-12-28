------------------------- MODULE FileSystemBarrierTrace -------------------------
EXTENDS Naturals, Sequences, TLC, FileSystemBarrierTraceData

VARIABLES
    pendingBarriers,
    issuedBarriers,
    blockedRequests,
    arrivedRequests,
    enqueuedOps,
    lastMainLoopSequence,
    trace_index

vars == << pendingBarriers, issuedBarriers, blockedRequests, arrivedRequests,
           enqueuedOps, lastMainLoopSequence, trace_index >>

Base == INSTANCE FileSystemBarrier WITH
    Sequences <- TraceSequences,
    pendingBarriers <- pendingBarriers,
    issuedBarriers <- issuedBarriers,
    blockedRequests <- blockedRequests,
    arrivedRequests <- arrivedRequests,
    enqueuedOps <- enqueuedOps,
    lastMainLoopSequence <- lastMainLoopSequence

TraceLength == Len(Trace)

CurrentEntry ==
    IF trace_index \in 1..TraceLength
    THEN Trace[trace_index]
    ELSE [event |-> "", event_args |-> <<>>]

CurrentEvent == CurrentEntry.event
CurrentArgs == CurrentEntry.event_args

EventArg(position) == CurrentArgs[position]

Advance == trace_index' = trace_index + 1

Init ==
    /\ Base!Init
    /\ trace_index = 1

BarrierBeginTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "BarrierBegin"
    /\ Len(CurrentArgs) = 1
    /\ Base!BeginBarrier(EventArg(1))
    /\ Advance

RequestBlockedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "RequestBlocked"
    /\ Len(CurrentArgs) = 1
    /\ Base!RequestBlocked(EventArg(1))
    /\ Advance

RequestEnqueuedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "RequestEnqueued"
    /\ Len(CurrentArgs) = 1
    /\ Base!RequestEnqueued(EventArg(1))
    /\ Advance

CopyRecordEnqueuedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "CopyRecordEnqueued"
    /\ Len(CurrentArgs) = 1
    /\ Base!CopyRecordEnqueued(EventArg(1))
    /\ Advance

BarrierReleasedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "BarrierReleased"
    /\ Len(CurrentArgs) = 1
    /\ Base!BarrierReleased(EventArg(1))
    /\ Advance

BlockedRequestEnqueuedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "BlockedRequestEnqueued"
    /\ Len(CurrentArgs) = 1
    /\ Base!BlockedRequestEnqueued(EventArg(1))
    /\ Advance

Done ==
    /\ trace_index > TraceLength
    /\ UNCHANGED vars

Next ==
    \/ BarrierBeginTrace
    \/ RequestBlockedTrace
    \/ RequestEnqueuedTrace
    \/ CopyRecordEnqueuedTrace
    \/ BarrierReleasedTrace
    \/ BlockedRequestEnqueuedTrace
    \/ Done

Spec == Init /\ [][Next]_vars

TypeOK == Base!TypeOK

BarrierStateConsistent == Base!BarrierStateConsistent

ArrivedRequestsAreAccounted == Base!ArrivedRequestsAreAccounted

NoRequestEnqueuedBehindPendingBarrier == Base!NoRequestEnqueuedBehindPendingBarrier

CopyPrecedesLaterRequests == Base!CopyPrecedesLaterRequests

=============================================================================
