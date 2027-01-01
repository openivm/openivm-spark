--------------------------- MODULE PreparedCatchUp ---------------------------
EXTENDS Naturals, TLC
CONSTANT CatchUpPrepared
VARIABLES phase, source, target, acknowledged, intent, snapshotIntent, restoredIntent
vars == <<phase, source, target, acknowledged, intent, snapshotIntent, restoredIntent>>
Init == /\ phase = "seed" /\ source = 0 /\ target = 0 /\ acknowledged = 0
        /\ intent = FALSE /\ snapshotIntent = FALSE /\ restoredIntent = FALSE
AppendA == /\ phase = "seed" /\ source' = 1 /\ phase' = "write"
           /\ UNCHANGED <<target, acknowledged, intent, snapshotIntent, restoredIntent>>
Write == /\ phase = "write" /\ target' = 1 /\ intent' = TRUE /\ phase' = "fail"
         /\ UNCHANGED <<source, acknowledged, snapshotIntent, restoredIntent>>
Fail == /\ phase = "fail" /\ phase' = "sibling"
        /\ UNCHANGED <<source, target, acknowledged, intent, snapshotIntent, restoredIntent>>
Sibling == /\ phase = "sibling" /\ snapshotIntent' = intent /\ phase' = "crash"
           /\ UNCHANGED <<source, target, acknowledged, intent, restoredIntent>>
Crash == /\ phase = "crash" /\ intent' = FALSE /\ phase' = "restore"
         /\ UNCHANGED <<source, target, acknowledged, snapshotIntent, restoredIntent>>
Restore == /\ phase = "restore" /\ intent' = snapshotIntent /\ restoredIntent' = snapshotIntent
           /\ phase' = "appendB" /\ UNCHANGED <<source, target, acknowledged, snapshotIntent>>
AppendB == /\ phase = "appendB" /\ source' = 2 /\ phase' = "refresh"
           /\ UNCHANGED <<target, acknowledged, intent, snapshotIntent, restoredIntent>>
Refresh == /\ phase = "refresh" /\ intent' = FALSE /\ phase' = "success"
           /\ target' = IF restoredIntent /\ ~CatchUpPrepared THEN target ELSE source
           /\ acknowledged' = target'
           /\ UNCHANGED <<source, snapshotIntent, restoredIntent>>
Next == AppendA \/ Write \/ Fail \/ Sibling \/ Crash \/ Restore \/ AppendB \/ Refresh
Spec == Init /\ [][Next]_vars
SuccessfulRefreshIsCurrent == phase = "success" => acknowledged = source /\ target = source
=============================================================================
