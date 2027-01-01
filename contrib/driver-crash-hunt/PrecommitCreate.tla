-------------------------- MODULE PrecommitCreate --------------------------
EXTENDS Naturals, TLC
CONSTANT CrashAfterCommit
VARIABLES phase, reservation, files, committed, registered, reason, refused
vars == <<phase, reservation, files, committed, registered, reason, refused>>
Init == /\ phase = "new" /\ reservation = FALSE /\ files = FALSE
        /\ committed = FALSE /\ registered = FALSE /\ reason = "" /\ refused = FALSE
Reserve == /\ phase = "new" /\ phase' = "reserved" /\ reservation' = TRUE
           /\ UNCHANGED <<files, committed, registered, reason, refused>>
WriteFiles == /\ phase = "reserved" /\ phase' = "files" /\ files' = TRUE
              /\ UNCHANGED <<reservation, committed, registered, reason, refused>>
Commit == /\ phase = "files" /\ CrashAfterCommit
          /\ phase' = "commit" /\ committed' = TRUE
          /\ UNCHANGED <<reservation, files, registered, reason, refused>>
Crash == /\ phase = (IF CrashAfterCommit THEN "commit" ELSE "files")
         /\ phase' = "cold"
         /\ UNCHANGED <<reservation, files, committed, registered, reason, refused>>
Probe == /\ phase = "cold" /\ phase' = "retry" /\ reason' = "registration_missing"
         /\ UNCHANGED <<reservation, files, committed, registered, refused>>
Retry == /\ phase = "retry" /\ phase' = "retried"
         /\ refused' = files /\ ~committed
         /\ registered' = committed /\ reservation
         /\ UNCHANGED <<reservation, files, committed, reason>>
DropMissing == /\ phase = "retried" /\ refused /\ phase' = "dropped"
               /\ UNCHANGED <<reservation, files, committed, registered, reason, refused>>
RetryAfterDrop == /\ phase = "dropped" /\ phase' = "done"
                  /\ refused' = files /\ ~committed
                  /\ UNCHANGED <<reservation, files, committed, registered, reason>>
Next == Reserve \/ WriteFiles \/ Commit \/ Crash \/ Probe \/ Retry \/ DropMissing \/ RetryAfterDrop
Spec == Init /\ [][Next]_vars
OriginalCreateCanRecover == phase \in {"retried", "done"} => ~refused
=============================================================================
