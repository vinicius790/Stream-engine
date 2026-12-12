------------------------- MODULE ChandyLamportBarrier -------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Channels, MaxEvents
VARIABLES inQueue, barrierSeen, checkpointId, snapshotTaken, blocked

Init ==
  /\ inQueue = [c \in Channels |-> << >>]
  /\ barrierSeen = [c \in Channels |-> FALSE]
  /\ checkpointId = 0
  /\ snapshotTaken = FALSE
  /\ blocked = [c \in Channels |-> FALSE]

ReceiveData(c, e) ==
  /\ ~blocked[c]
  /\ Len(inQueue[c]) < MaxEvents
  /\ inQueue' = [inQueue EXCEPT ![c] = Append(@, e)]
  /\ UNCHANGED <<barrierSeen, checkpointId, snapshotTaken, blocked>>

ReceiveBarrier(c) ==
  /\ ~barrierSeen[c]
  /\ barrierSeen' = [barrierSeen EXCEPT ![c] = TRUE]
  /\ blocked' = [blocked EXCEPT ![c] = TRUE]
  /\ IF \A ch \in Channels : barrierSeen'[ch]
     THEN /\ snapshotTaken' = TRUE
          /\ checkpointId' = checkpointId + 1
          /\ blocked' = [ch \in Channels |-> FALSE]
          /\ barrierSeen' = [ch \in Channels |-> FALSE]
     ELSE UNCHANGED <<checkpointId, snapshotTaken>>
  /\ UNCHANGED <<inQueue>>

TypeOK == /\ checkpointId \in Nat /\ snapshotTaken \in BOOLEAN
SafetyNoPrematureSnapshot == snapshotTaken => (\A c \in Channels : ~blocked[c])
=============================================================================
