import Reachability
import History
import Liveness

set_option warningAsError true

open Switchboard.Peering

/-! CI axiom audit for the guarantee surface. Lean prints each theorem's axiom
    dependencies; the build rejects unchecked proofs because warnings are errors. -/

#print axioms Guarantees.allows_false_iff
#print axioms Guarantees.grant_orthogonal
#print axioms Guarantees.commit_success_memory_disk
#print axioms Guarantees.restart_loads_disk
#print axioms Guarantees.conn_gate
#print axioms revoke_no_new_start
#print axioms start_stream_evidence
#print axioms SessionModel.noReplay
#print axioms Copy.denied_no_file_effect
#print axioms Record.merge_comm
#print axioms Record.merge_assoc
#print axioms RecordMap.nodes_bound
#print axioms WF.step
#print axioms WF.startup_wf
#print axioms validateDoc_wf
#print axioms Guarantees.startup_document
#print axioms Guarantees.startup_rejected
#print axioms State.aclChange_closes_on_baseline_loss
#print axioms State.aclChange_refreshes_baseline
#print axioms State.aclChange_preserves_open
#print axioms WF.trace_invariant
#print axioms Guarantees.reachable_open_conn_admitted
#print axioms Guarantees.reachable_open_conn_gate
#print axioms granted_stream_start_authorized
#print axioms live_session_start_authorized
#print axioms announce_idempotent
#print axioms announce_converges
#print axioms open_stream_not_forced
#print axioms tick_trace

def main : IO Unit := pure ()
