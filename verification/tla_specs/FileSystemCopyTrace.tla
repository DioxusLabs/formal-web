------------------------- MODULE FileSystemCopyTrace -------------------------
EXTENDS Naturals, Sequences, TLC, FileSystemCopyTraceData

VARIABLES
    fsQueues,
    lastFsSequence,
    lastIdbSequence,
    usedSequences,
    fsRequestSequences,
    copySequences,
    copyRequested,
    startedCopies,
    executeSequences,
    executeRequested,
    waiting,
    parkedResults,
    parkedRequests,
    resolved,
    resolvedRequests,
    executed,
    dropped,
    delivered,
    trace_index

vars == << fsQueues, lastFsSequence, lastIdbSequence, usedSequences,
           fsRequestSequences, copySequences, copyRequested, startedCopies,
           executeSequences, executeRequested, waiting, parkedResults,
           parkedRequests, resolved, resolvedRequests, executed, dropped,
           delivered, trace_index >>

Base == INSTANCE FileSystemCopy WITH
    Sequences <- TraceSequences,
    Requests <- TraceRequests,
    Keys <- TraceKeys,
    fsQueues <- fsQueues,
    lastFsSequence <- lastFsSequence,
    lastIdbSequence <- lastIdbSequence,
    usedSequences <- usedSequences,
    fsRequestSequences <- fsRequestSequences,
    copySequences <- copySequences,
    copyRequested <- copyRequested,
    startedCopies <- startedCopies,
    executeSequences <- executeSequences,
    executeRequested <- executeRequested,
    waiting <- waiting,
    parkedResults <- parkedResults,
    parkedRequests <- parkedRequests,
    resolved <- resolved,
    resolvedRequests <- resolvedRequests,
    executed <- executed,
    dropped <- dropped,
    delivered <- delivered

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

CopyEnqueuedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "CopyEnqueued"
    /\ Len(CurrentArgs) = 3
    /\ Base!CopyEnqueued(EventArg(1), EventArg(2), EventArg(3))
    /\ Advance

FileSystemRequestEnqueuedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "FileSystemRequestEnqueued"
    /\ Len(CurrentArgs) = 2
    /\ Base!FileSystemRequestEnqueued(EventArg(1), EventArg(2))
    /\ Advance

CopyStartedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "CopyStarted"
    /\ Len(CurrentArgs) = 2
    /\ Base!CopyStarted(EventArg(1), EventArg(2))
    /\ Advance

FileSystemRequestStartedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "FileSystemRequestStarted"
    /\ Len(CurrentArgs) = 2
    /\ Base!FileSystemRequestStarted(EventArg(1), EventArg(2))
    /\ Advance

ExecuteRequestedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "ExecuteRequested"
    /\ Len(CurrentArgs) = 2
    /\ Base!ExecuteRequested(EventArg(1), EventArg(2))
    /\ Advance

ExecuteRequestDroppedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "ExecuteRequestDropped"
    /\ Len(CurrentArgs) = 2
    /\ Base!ExecuteRequestDropped(EventArg(1), EventArg(2))
    /\ Advance

CopyDeliveredTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "CopyDelivered"
    /\ Len(CurrentArgs) = 2
    /\ Base!CopyDelivered(EventArg(1), EventArg(2))
    /\ Advance

ExecuteRequestDispatchedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "ExecuteRequestDispatched"
    /\ Len(CurrentArgs) = 1
    /\ Base!ExecuteRequestDispatched(EventArg(1))
    /\ Advance

CopyRequestAbandonedTrace ==
    /\ trace_index \in 1..TraceLength
    /\ CurrentEvent = "CopyRequestAbandoned"
    /\ Len(CurrentArgs) = 1
    /\ Base!CopyRequestAbandoned(EventArg(1))
    /\ Advance

Done ==
    /\ trace_index > TraceLength
    /\ UNCHANGED vars

Next ==
    \/ CopyEnqueuedTrace
    \/ FileSystemRequestEnqueuedTrace
    \/ CopyStartedTrace
    \/ FileSystemRequestStartedTrace
    \/ ExecuteRequestedTrace
    \/ ExecuteRequestDroppedTrace
    \/ CopyDeliveredTrace
    \/ ExecuteRequestDispatchedTrace
    \/ CopyRequestAbandonedTrace
    \/ Done

Spec == Init /\ [][Next]_vars

TypeOK == Base!TypeOK

CopyBeforeLaterFileSystemRequests == Base!CopyBeforeLaterFileSystemRequests

CopyStartedInQueueOrder == Base!CopyStartedInQueueOrder

ArrivedRequestsAccounted == Base!ArrivedRequestsAccounted

ParkedResultsAreUnpaired == Base!ParkedResultsAreUnpaired

=============================================================================
