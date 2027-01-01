--------------------------- MODULE PublisherRetry ---------------------------
EXTENDS Naturals, TLC
CONSTANT RepairBeforePublish
VARIABLES phase, source, backing, acknowledged, served, intent, snapshot, refused
vars == <<phase, source, backing, acknowledged, served, intent, snapshot, refused>>
Init == /\ phase = "ready" /\ source = 0 /\ backing = 0 /\ acknowledged = 0
        /\ served = 0 /\ intent = FALSE /\ snapshot = FALSE /\ refused = FALSE
AppendA == /\ phase = "ready" /\ source' = 1 /\ phase' = "write"
           /\ UNCHANGED <<backing, acknowledged, served, intent, snapshot, refused>>
Write == /\ phase = "write" /\ backing' = source /\ intent' = TRUE /\ phase' = "failed"
         /\ UNCHANGED <<source, acknowledged, served, snapshot, refused>>
AppendB == /\ phase = "failed" /\ source' = 2 /\ phase' = "sibling"
           /\ UNCHANGED <<backing, acknowledged, served, intent, snapshot, refused>>
PublishSibling == /\ phase = "sibling" /\ snapshot' = intent /\ phase' = "crash"
                  /\ UNCHANGED <<source, backing, acknowledged, served, intent, refused>>
Crash == /\ phase = "crash" /\ intent' = FALSE /\ phase' = "restore"
         /\ UNCHANGED <<source, backing, acknowledged, served, snapshot, refused>>
Restore == /\ phase = "restore" /\ intent' = snapshot /\ phase' = "cine"
           /\ UNCHANGED <<source, backing, acknowledged, served, snapshot, refused>>
RetryCreate ==
  /\ phase = "cine"
  /\ phase' = "cine-complete"
  /\ refused' = ~RepairBeforePublish /\ backing # acknowledged
  /\ backing' = IF RepairBeforePublish THEN source ELSE backing
  /\ acknowledged' = IF RepairBeforePublish THEN source ELSE acknowledged
  /\ served' = IF RepairBeforePublish THEN source ELSE served
  /\ intent' = IF RepairBeforePublish THEN FALSE ELSE intent
  /\ UNCHANGED <<source, snapshot>>
RefreshFirst ==
  /\ phase = "cine-complete" /\ phase' = "repaired"
  /\ backing' = source /\ acknowledged' = source /\ served' = source /\ intent' = FALSE
  /\ UNCHANGED <<source, snapshot, refused>>
Next == AppendA \/ Write \/ AppendB \/ PublishSibling \/ Crash \/ Restore \/ RetryCreate \/ RefreshFirst
Spec == Init /\ [][Next]_vars
RetryDoesNotRefuse == phase = "cine-complete" => ~refused
RepairIsExact == phase = "repaired" => backing = source /\ served = source
=============================================================================
