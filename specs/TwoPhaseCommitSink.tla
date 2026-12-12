-------------------------- MODULE TwoPhaseCommitSink --------------------------
EXTENDS Naturals
CONSTANTS MaxCheckpoints
VARIABLES txnState, activeChk, committedChk, visibleOutputCount

Init == /\ txnState = "Open" /\ activeChk = 1 /\ committedChk = 0 /\ visibleOutputCount = 0

PreCommit == /\ txnState = "Open" /\ activeChk <= MaxCheckpoints /\ txnState' = "PreCommitted" /\ UNCHANGED <<activeChk, committedChk, visibleOutputCount>>
Commit == /\ txnState = "PreCommitted" /\ txnState' = "Committed" /\ committedChk' = activeChk /\ visibleOutputCount' = visibleOutputCount + 1 /\ activeChk' = activeChk + 1
Abort == /\ txnState \in {"Open", "PreCommitted"} /\ txnState' = "Aborted" /\ UNCHANGED <<activeChk, committedChk, visibleOutputCount>>
Recover == /\ txnState \in {"Open", "PreCommitted", "Aborted"} /\ txnState' = "Open" /\ UNCHANGED <<activeChk, committedChk, visibleOutputCount>>

ExactlyOnceInvariant == visibleOutputCount = committedChk
=============================================================================
