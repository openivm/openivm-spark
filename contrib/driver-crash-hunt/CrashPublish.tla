--------------------------- MODULE CrashPublish ---------------------------
EXTENDS Naturals, Sequences, TLC
CONSTANT PrecommitProof
VARIABLES phase, data, proof, published, local, crashed, refused, ack
vars == <<phase, data, proof, published, local, crashed, refused, ack>>
Init == /\ phase = "begin" /\ data = 0 /\ proof = FALSE /\ published = 0
        /\ local = 0 /\ crashed = FALSE /\ refused = FALSE /\ ack = FALSE
Prepare == /\ phase = "begin" /\ phase' = "commit"
           /\ proof' = PrecommitProof
           /\ UNCHANGED <<data, published, local, crashed, refused, ack>>
Commit == /\ phase = "commit" /\ phase' = "seal" /\ data' = 1
          /\ UNCHANGED <<proof, published, local, crashed, refused, ack>>
Seal == /\ phase = "seal" /\ phase' = "upload" /\ proof' = TRUE /\ local' = 1
        /\ UNCHANGED <<data, published, crashed, refused, ack>>
Upload == /\ phase = "upload" /\ phase' = "publish"
          /\ UNCHANGED <<data, proof, published, local, crashed, refused, ack>>
Publish == /\ phase = "publish" /\ phase' = "ack" /\ published' = local
           /\ UNCHANGED <<data, proof, local, crashed, refused, ack>>
Ack == /\ phase = "ack" /\ phase' = "done" /\ ack' = TRUE
       /\ UNCHANGED <<data, proof, published, local, crashed, refused>>
Crash == /\ phase \notin {"begin", "done", "restore", "retry", "refused"}
         /\ ~crashed /\ phase' = "restore" /\ local' = 0 /\ crashed' = TRUE
         /\ UNCHANGED <<data, proof, published, refused, ack>>
Restore == /\ phase = "restore" /\ local' = published /\ phase' = "retry"
           /\ UNCHANGED <<data, proof, published, crashed, refused, ack>>
Retry == /\ phase = "retry"
         /\ IF data = 1 /\ ~proof
               THEN /\ refused' = TRUE /\ phase' = "refused" /\ local' = local
               ELSE /\ refused' = FALSE /\ phase' = "begin" /\ local' = published
         /\ UNCHANGED <<data, proof, published, crashed, ack>>
Next == Prepare \/ Commit \/ Seal \/ Upload \/ Publish \/ Ack \/ Crash \/ Restore \/ Retry
Spec == Init /\ [][Next]_vars
AcknowledgedIsPublished == ack => published = data
OriginalCreateRecoverable == ~refused
=============================================================================
