------------------------ MODULE WatermarkMonotonicity ------------------------
EXTENDS Integers, FiniteSets
CONSTANTS Partitions, MaxTime
VARIABLES partWm, globalWm

Init == /\ partWm = [p \in Partitions |-> 0] /\ globalWm = 0
AdvancePartition(p, t) ==
  /\ t >= partWm[p] /\ t <= MaxTime
  /\ partWm' = [partWm EXCEPT ![p] = t]
  /\ globalWm' = CHOOSE w \in 0..MaxTime : (\A q \in Partitions : w <= partWm'[q]) /\ (\E q \in Partitions : w = partWm'[q])
MonotonicityInvariant == \A p \in Partitions : globalWm <= partWm[p]
=============================================================================
