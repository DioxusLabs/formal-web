------------------------- MODULE FileSystemCopy -------------------------
\* Models content-issued Indexed Database file copies ordered with later file system requests and paired with their execute requests in the network process.
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Sequences,
    Requests,
    Keys

Results == {"none", "ok", "error"}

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
    delivered

vars == << fsQueues, lastFsSequence, lastIdbSequence, usedSequences,
           fsRequestSequences, copySequences, copyRequested, startedCopies,
           executeSequences, executeRequested, waiting, parkedResults,
           parkedRequests, resolved, resolvedRequests, executed, dropped,
           delivered >>

SequenceRange(sequence) == { sequence[i] : i \in 1..Len(sequence) }

CopyEnqueued(key, sequence, request) ==
    /\ key \in Keys
    /\ sequence \in Sequences
    /\ sequence > lastFsSequence
    /\ ~(sequence \in usedSequences)
    /\ request \in Requests
    /\ ~(request \in copyRequested)
    /\ request \in executeRequested => sequence < executeSequences[request]
    /\ fsQueues' = [ fsQueues EXCEPT ![key] =
        Append(fsQueues[key], [kind |-> "copy", request |-> request]) ]
    /\ lastFsSequence' = sequence
    /\ usedSequences' = usedSequences \cup {sequence}
    /\ copySequences' = [copySequences EXCEPT ![request] = sequence]
    /\ copyRequested' = copyRequested \cup {request}
    /\ UNCHANGED << lastIdbSequence, fsRequestSequences, startedCopies,
                    executeSequences, executeRequested, waiting,
                    parkedResults, parkedRequests, resolved,
                    resolvedRequests, executed, dropped, delivered >>

FileSystemRequestEnqueued(key, sequence) ==
    /\ key \in Keys
    /\ sequence \in Sequences
    /\ sequence > lastFsSequence
    /\ ~(sequence \in usedSequences)
    /\ fsQueues' = [ fsQueues EXCEPT ![key] =
        Append(fsQueues[key], [kind |-> "request", sequence |-> sequence]) ]
    /\ lastFsSequence' = sequence
    /\ usedSequences' = usedSequences \cup {sequence}
    /\ fsRequestSequences' = fsRequestSequences \cup {sequence}
    /\ UNCHANGED << lastIdbSequence, copySequences, copyRequested,
                    startedCopies, executeSequences, executeRequested,
                    waiting, parkedResults, parkedRequests, resolved,
                    resolvedRequests, executed, dropped, delivered >>

CopyStarted(key, request) ==
    /\ key \in Keys
    /\ Len(fsQueues[key]) > 0
    /\ Head(fsQueues[key]).kind = "copy"
    /\ Head(fsQueues[key]).request = request
    /\ fsQueues' = [ fsQueues EXCEPT ![key] = Tail(fsQueues[key]) ]
    /\ startedCopies' = startedCopies \cup {request}
    /\ UNCHANGED << lastFsSequence, lastIdbSequence, usedSequences,
                    fsRequestSequences, copySequences, copyRequested,
                    executeSequences, executeRequested, waiting,
                    parkedResults, parkedRequests, resolved,
                    resolvedRequests, executed, dropped, delivered >>

FileSystemRequestStarted(key, sequence) ==
    /\ key \in Keys
    /\ Len(fsQueues[key]) > 0
    /\ Head(fsQueues[key]).kind = "request"
    /\ Head(fsQueues[key]).sequence = sequence
    /\ fsQueues' = [ fsQueues EXCEPT ![key] = Tail(fsQueues[key]) ]
    /\ UNCHANGED << lastFsSequence, lastIdbSequence, usedSequences,
                    fsRequestSequences, copySequences, copyRequested,
                    startedCopies, executeSequences, executeRequested,
                    waiting, parkedResults, parkedRequests, resolved,
                    resolvedRequests, executed, dropped, delivered >>

ExecuteRequested(sequence, request) ==
    /\ sequence \in Sequences
    /\ sequence > lastIdbSequence
    /\ ~(sequence \in usedSequences)
    /\ request \in Requests
    /\ ~(request \in executeRequested)
    /\ request \in copyRequested => sequence > copySequences[request]
    /\ lastIdbSequence' = sequence
    /\ usedSequences' = usedSequences \cup {sequence}
    /\ executeSequences' = [executeSequences EXCEPT ![request] = sequence]
    /\ executeRequested' = executeRequested \cup {request}
    /\ IF request \in parkedRequests
       THEN /\ resolved' = [resolved EXCEPT ![request] = parkedResults[request]]
            /\ resolvedRequests' = resolvedRequests \cup {request}
            /\ parkedRequests' = parkedRequests \ {request}
            /\ parkedResults' = parkedResults
            /\ waiting' = waiting
       ELSE /\ waiting' = waiting \cup {request}
            /\ resolved' = resolved
            /\ resolvedRequests' = resolvedRequests
            /\ parkedRequests' = parkedRequests
            /\ parkedResults' = parkedResults
    /\ UNCHANGED << fsQueues, lastFsSequence, fsRequestSequences,
                    copySequences, copyRequested, startedCopies, executed,
                    dropped, delivered >>

ExecuteRequestDropped(sequence, request) ==
    /\ sequence \in Sequences
    /\ sequence > lastIdbSequence
    /\ ~(sequence \in usedSequences)
    /\ request \in Requests
    /\ ~(request \in executeRequested)
    /\ request \in copyRequested => sequence > copySequences[request]
    /\ lastIdbSequence' = sequence
    /\ usedSequences' = usedSequences \cup {sequence}
    /\ executeSequences' = [executeSequences EXCEPT ![request] = sequence]
    /\ executeRequested' = executeRequested \cup {request}
    /\ dropped' = dropped \cup {request}
    /\ parkedRequests' = parkedRequests \ {request}
    /\ UNCHANGED << fsQueues, lastFsSequence, fsRequestSequences,
                    copySequences, copyRequested, startedCopies, waiting,
                    parkedResults, resolved, resolvedRequests, executed,
                    delivered >>

CopyDelivered(request, result) ==
    /\ result \in {"ok", "error"}
    /\ request \in startedCopies
    /\ ~(request \in delivered)
    /\ delivered' = delivered \cup {request}
    /\ IF request \in dropped
       THEN /\ waiting' = waiting
            /\ parkedRequests' = parkedRequests
            /\ parkedResults' = parkedResults
            /\ resolved' = resolved
            /\ resolvedRequests' = resolvedRequests
       ELSE IF request \in waiting
            THEN /\ waiting' = waiting \ {request}
                 /\ resolved' = [resolved EXCEPT ![request] = result]
                 /\ resolvedRequests' = resolvedRequests \cup {request}
                 /\ parkedRequests' = parkedRequests
                 /\ parkedResults' = parkedResults
            ELSE /\ waiting' = waiting
                 /\ parkedRequests' = parkedRequests \cup {request}
                 /\ parkedResults' = [parkedResults EXCEPT ![request] = result]
                 /\ resolved' = resolved
                 /\ resolvedRequests' = resolvedRequests
    /\ UNCHANGED << fsQueues, lastFsSequence, lastIdbSequence,
                    usedSequences, fsRequestSequences, copySequences,
                    copyRequested, startedCopies, executeSequences,
                    executeRequested, executed, dropped >>

ExecuteRequestDispatched(request) ==
    /\ request \in resolvedRequests
    /\ ~(request \in executed)
    /\ executed' = executed \cup {request}
    /\ UNCHANGED << fsQueues, lastFsSequence, lastIdbSequence,
                    usedSequences, fsRequestSequences, copySequences,
                    copyRequested, startedCopies, executeSequences,
                    executeRequested, waiting, parkedResults, parkedRequests,
                    resolved, resolvedRequests, dropped, delivered >>

CopyRequestAbandoned(request) ==
    /\ request \in executeRequested
    /\ ~(request \in dropped)
    /\ ~(request \in executed)
    /\ (request \in waiting \/ request \in parkedRequests
        \/ request \in resolvedRequests)
    /\ dropped' = dropped \cup {request}
    /\ waiting' = waiting \ {request}
    /\ parkedRequests' = parkedRequests \ {request}
    /\ resolvedRequests' = resolvedRequests \ {request}
    /\ UNCHANGED << fsQueues, lastFsSequence, lastIdbSequence,
                    usedSequences, fsRequestSequences, copySequences,
                    copyRequested, startedCopies, executeSequences,
                    executeRequested, parkedResults, resolved, executed,
                    delivered >>

Init ==
    /\ fsQueues = [ key \in Keys |-> <<>> ]
    /\ lastFsSequence = 0
    /\ lastIdbSequence = 0
    /\ usedSequences = {}
    /\ fsRequestSequences = {}
    /\ copySequences = [ request \in Requests |-> 0 ]
    /\ copyRequested = {}
    /\ startedCopies = {}
    /\ executeSequences = [ request \in Requests |-> 0 ]
    /\ executeRequested = {}
    /\ waiting = {}
    /\ parkedResults = [ request \in Requests |-> "none" ]
    /\ parkedRequests = {}
    /\ resolved = [ request \in Requests |-> "none" ]
    /\ resolvedRequests = {}
    /\ executed = {}
    /\ dropped = {}
    /\ delivered = {}

Next ==
    \/ \E key \in Keys, sequence \in Sequences, request \in Requests :
        CopyEnqueued(key, sequence, request)
    \/ \E key \in Keys, sequence \in Sequences :
        FileSystemRequestEnqueued(key, sequence)
    \/ \E key \in Keys, request \in Requests :
        CopyStarted(key, request)
    \/ \E key \in Keys, sequence \in Sequences :
        FileSystemRequestStarted(key, sequence)
    \/ \E sequence \in Sequences, request \in Requests :
        ExecuteRequested(sequence, request)
    \/ \E sequence \in Sequences, request \in Requests :
        ExecuteRequestDropped(sequence, request)
    \/ \E request \in Requests, result \in {"ok", "error"} :
        CopyDelivered(request, result)
    \/ \E request \in Requests :
        ExecuteRequestDispatched(request)
    \/ \E request \in Requests :
        CopyRequestAbandoned(request)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ lastFsSequence \in Nat
    /\ lastIdbSequence \in Nat
    /\ usedSequences \subseteq Sequences
    /\ fsRequestSequences \subseteq Sequences
    /\ copyRequested \subseteq Requests
    /\ \A request \in Requests : copySequences[request] \in 0..0 \union Sequences
    /\ startedCopies \subseteq Requests
    /\ executeRequested \subseteq Requests
    /\ \A request \in Requests :
          executeSequences[request] \in 0..0 \union Sequences
    /\ waiting \subseteq Requests
    /\ parkedRequests \subseteq Requests
    /\ \A request \in Requests : parkedResults[request] \in Results
    /\ resolvedRequests \subseteq Requests
    /\ \A request \in Requests : resolved[request] \in Results
    /\ executed \subseteq Requests
    /\ dropped \subseteq Requests
    /\ delivered \subseteq Requests
    /\ \A key \in Keys :
          \A index \in 1..Len(fsQueues[key]) :
              fsQueues[key][index].kind \in {"copy", "request"}

CopyBeforeLaterFileSystemRequests ==
    \A request \in executeRequested \cap copyRequested :
        /\ copySequences[request] < executeSequences[request]
        /\ \A sequence \in fsRequestSequences :
              executeSequences[request] < sequence =>
                  copySequences[request] < sequence

CopyStartedInQueueOrder ==
    /\ startedCopies \subseteq copyRequested
    /\ delivered \subseteq startedCopies

ArrivedRequestsAccounted ==
    \A request \in executeRequested :
        request \in dropped \/
        request \in executed \/
        request \in waiting \/
        request \in resolvedRequests

ParkedResultsAreUnpaired ==
    /\ parkedRequests \cap executeRequested = {}
    /\ parkedRequests \cap dropped = {}
    /\ waiting \cap dropped = {}
    /\ executed \subseteq resolvedRequests
    /\ resolvedRequests \subseteq delivered

=============================================================================
