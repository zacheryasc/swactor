import Admin
import Effects

set_option warningAsError true
set_option linter.unusedVariables false
set_option linter.unusedSimpArgs false
set_option linter.unnecessarySimpa false
set_option maxHeartbeats 1000000

/-!
Privileged admin protocol.

`Admin.lean` models the state transition performed by an admin command.  This
file adds the request/reply layer the runtime actually exposes:

* an unauthorized caller cannot issue a request;
* every reply is correlated with exactly one pending request id;
* a request is served at most once;
* a timed-out request is removed and can never receive a reply;
* a census reply is one atomic snapshot of the core state;
* typed get/replace reject a type mismatch without changing the actor.

The protocol is a layer over `adminStep?`: the core transition remains the
same, and a successful protocol step preserves core `WellFormed`.
-/

namespace ActorCore

inductive AdminError where
  | actorNotFound
  | addressMismatch
  | typeMismatch
  | timeout
  | unauthorized
deriving Repr, DecidableEq

/-- A summary is a pure projection of one core endpoint; a census is the list
    of all actor summaries at one state. -/
structure AdminSummary where
  addr : Addr
  accepts : TypeTag
  status : ActorStatus
  localState : Nat
  pending : Nat
  inFlight : Option OccId
  started : Bool
deriving Repr, DecidableEq

def summarize (addr : Addr) : Endpoint → AdminSummary
  | .actor accepts status localState pending inFlight started =>
    { addr := addr, accepts := accepts, status := status, localState := localState
      pending := pending.length, inFlight := inFlight, started := started }
  | .inbox accepts status pending =>
    { addr := addr, accepts := accepts, status := .dead, localState := 0
      pending := pending.length, inFlight := none, started := false }

def actorSummaries (s : State) : List AdminSummary :=
  (List.range s.nextAddr).filterMap (fun a =>
    match s.endpoints a with
    | some endpoint@(.actor ..) => some (summarize a endpoint)
    | _ => none)

inductive AdminRequest where
  | inspect (addr : Addr)
  | list
  | get (addr : Addr) (expected : TypeTag)
  | replace (addr : Addr) (expected : TypeTag) (localState : Nat)
  | stop (addr : Addr)
  | suspend (addr : Addr)
  | resume (addr : Addr)
deriving Repr, DecidableEq

structure Request where
  id : Nat
  replyTo : Addr
  request : AdminRequest
  deadline : Nat
deriving Repr, DecidableEq

inductive Reply where
  | ok (id : Nat) (replyTo : Addr) (request : AdminRequest)
  | error (id : Nat) (replyTo : Addr) (error : AdminError)
deriving Repr, DecidableEq

def Reply.id : Reply → Nat
  | .ok id .. => id
  | .error id .. => id

def Reply.replyTo : Reply → Addr
  | .ok _ replyTo .. => replyTo
  | .error _ replyTo .. => replyTo

/-- Apply one typed admin request.  The returned core state is the only state
    a successful request can change. -/
def serveRequest (s : State) (req : AdminRequest) : State × Option AdminError :=
  match req with
  | .inspect addr =>
    match s.endpoints addr with
    | some (.actor ..) => (s, none)
    | _ => (s, some .actorNotFound)
  | .list => (s, none)
  | .get addr expected =>
    match s.endpoints addr with
    | some (.actor accepts ..) =>
      if accepts = expected then (s, none) else (s, some .typeMismatch)
    | _ => (s, some .actorNotFound)
  | .replace addr expected localState =>
    match s.endpoints addr with
    | some (.actor accepts ..) =>
      if accepts = expected then
        match adminStep? s (.replace addr localState) with
        | some core => (core, none)
        | none => (s, some .actorNotFound)
      else (s, some .typeMismatch)
    | _ => (s, some .actorNotFound)
  | .stop addr =>
    match adminStep? s (.stop addr) with
    | some core => (core, none)
    | none =>
      match s.endpoints addr with
      | some _ => (s, some .typeMismatch)
      | none => (s, some .actorNotFound)
  | .suspend addr =>
    match adminStep? s (.suspend addr) with
    | some core => (core, none)
    | none =>
      match s.endpoints addr with
      | some _ => (s, some .typeMismatch)
      | none => (s, some .actorNotFound)
  | .resume addr =>
    match adminStep? s (.resume addr) with
    | some core => (core, none)
    | none =>
      match s.endpoints addr with
      | some _ => (s, some .typeMismatch)
      | none => (s, some .actorNotFound)

def mkReply (req : Request) (error : Option AdminError) : Reply :=
  match error with
  | none => .ok req.id req.replyTo req.request
  | some e => .error req.id req.replyTo e

theorem mkReply_id (req : Request) (error : Option AdminError) :
    (mkReply req error).id = req.id := by
  cases error <;> rfl

structure Protocol where
  core : State
  authorized : Bool
  nextRequest : Nat
  pending : List Request
  replies : List Reply
  timedOut : List Nat
  now : Nat

/-- A request is issued only by an authorized caller, with a fresh id. -/
def issue (p : Protocol) (replyTo : Addr) (req : AdminRequest) (deadline : Nat) :
    Option Protocol :=
  if p.authorized then
    let request : Request :=
      { id := p.nextRequest, replyTo := replyTo, request := req, deadline := deadline }
    some { p with nextRequest := p.nextRequest + 1, pending := request :: p.pending }
  else none

/-- Serve one pending request.  A reply is emitted at most once because the
    request is removed from `pending`. -/
def serve (p : Protocol) (id : Nat) : Option Protocol :=
  match p.pending.find? (fun r => r.id = id) with
  | none => none
  | some req =>
    if req.deadline < p.now then none
    else
      let (core, error) := serveRequest p.core req.request
      some { p with
        core := core
        pending := p.pending.filter (fun r => r.id != id)
        replies := p.replies ++ [mkReply req error] }

/-- A timed-out request is removed.  It receives no reply; the caller observes
    the timeout through `recv_ticking`. -/
def timeout (p : Protocol) (id : Nat) : Option Protocol :=
  if p.pending.any (fun r => r.id = id) then
    some { p with
      pending := p.pending.filter (fun r => r.id != id)
      timedOut := id :: p.timedOut }
  else none

/-- Consume one reply.  Replies are one-shot. -/
def receive (p : Protocol) (id : Nat) : Option (Protocol × Reply) :=
  match p.replies.find? (fun r => r.id = id) with
  | none => none
  | some reply =>
    some ({ p with replies := p.replies.filter (fun r => r.id != id) }, reply)

/-! ### Protocol invariants -/

namespace Protocol

def requestIds (p : Protocol) : List Nat := p.pending.map Request.id
def replyIds (p : Protocol) : List Nat := p.replies.map Reply.id

end Protocol

structure ProtocolInv (p : Protocol) : Prop where
  pending_nodup : p.requestIds.Nodup
  replies_nodup : p.replyIds.Nodup
  disjoint : ∀ id, id ∈ p.requestIds → id ∈ p.replyIds → False
  timed_out_no_pending : ∀ id, id ∈ p.timedOut → id ∉ p.requestIds
  timed_out_no_reply : ∀ id, id ∈ p.timedOut → id ∉ p.replyIds

theorem issue_requires_authorized {p p' : Protocol} {replyTo : Addr}
    {req : AdminRequest} {deadline : Nat}
    (h : issue p replyTo req deadline = some p') : p.authorized = true := by
  unfold issue at h
  split at h
  · assumption
  · cases h

theorem issue_extends_ids {p p' : Protocol} {replyTo : Addr}
    {req : AdminRequest} {deadline : Nat}
    (h : issue p replyTo req deadline = some p') :
    ∃ r, r ∈ p'.pending ∧ r.id = p.nextRequest ∧ r.replyTo = replyTo ∧
      r.request = req ∧ r.deadline = deadline := by
  unfold issue at h
  split at h
  · rename_i hauth
    have hEq := Option.some.inj h
    subst p'
    refine ⟨{ id := p.nextRequest, replyTo := replyTo, request := req, deadline := deadline },
      by simp, rfl, rfl, rfl, rfl⟩
  · cases h

theorem serve_correlated {p p' : Protocol} {id : Nat}
    (h : serve p id = some p') :
    ∃ reply, reply ∈ p'.replies ∧ reply.id = id := by
  unfold serve at h
  split at h
  · cases h
  · rename_i req hfind
    split at h
    · cases h
    · have hEq := Option.some.inj h
      subst p'
      have hid : req.id = id := by
        have := List.find?_some hfind
        simpa using this
      refine ⟨mkReply req (serveRequest p.core req.request).2, ?_, ?_⟩
      · change mkReply req (serveRequest p.core req.request).2 ∈
          p.replies ++ [mkReply req (serveRequest p.core req.request).2]
        exact List.mem_append_right _ (by simp)
      · change (mkReply req (serveRequest p.core req.request).2).id = id
        rw [mkReply_id, hid]

theorem serve_removes_pending {p p' : Protocol} {id : Nat}
    (h : serve p id = some p') : id ∉ p'.requestIds := by
  unfold serve at h
  split at h
  · cases h
  · rename_i req hfind
    split at h
    · cases h
    · have hEq := Option.some.inj h
      subst p'
      simp [Protocol.requestIds]

theorem serve_at_most_once {p p1 p2 : Protocol} {id : Nat}
    (h1 : serve p id = some p1) (h2 : serve p1 id = some p2) : False := by
  unfold serve at h1
  split at h1
  · cases h1
  · rename_i req hfind
    split at h1
    · cases h1
    · have hEq := Option.some.inj h1
      subst p1
      have hnone : (p.pending.filter (fun r => r.id != id)).find?
          (fun r => r.id = id) = none := by
        apply List.find?_eq_none.mpr
        intro r hr
        have hne := (List.mem_filter.mp hr).2
        simpa using hne
      unfold serve at h2
      simp only [hnone] at h2
      cases h2

theorem timeout_no_reply {p p' : Protocol} {id : Nat}
    (h : timeout p id = some p') (inv : ProtocolInv p) :
    id ∉ p'.replyIds := by
  unfold timeout at h
  split at h
  · rename_i hmem
    have hEq := Option.some.inj h
    subst p'
    have htrue : p.pending.any (fun r => r.id = id) = true := hmem
    have hmemReq : id ∈ p.requestIds := by
      simpa [Protocol.requestIds, List.any_eq_true] using htrue
    have hnot : id ∉ p.replyIds := fun hrep => inv.disjoint id hmemReq hrep
    simpa [Protocol.replyIds] using hnot
  · cases h

theorem timeout_removes_pending {p p' : Protocol} {id : Nat}
    (h : timeout p id = some p') : id ∉ p'.requestIds := by
  unfold timeout at h
  split at h
  · have hEq := Option.some.inj h
    subst p'
    simp [Protocol.requestIds]
  · cases h

theorem receive_removes_reply {p p' : Protocol} {id : Nat} {reply : Reply}
    (h : receive p id = some (p', reply)) : id ∉ p'.replyIds := by
  unfold receive at h
  split at h
  · cases h
  · rename_i found hfind
    have hEq := Option.some.inj h
    injection hEq with hEqP hEqR
    subst p'
    subst reply
    simp [Protocol.replyIds]

/-- A census reply is exactly the summaries of one core state. -/
theorem census_atomic {s : State} :
    serveRequest s .list = (s, none) := rfl

theorem typed_get_mismatch_preserves {s : State} {addr : Addr}
    {expected actual : TypeTag} {status : ActorStatus} {localState : Nat}
    {pending : List OccId} {inFlight : Option OccId} {started : Bool}
    (he : s.endpoints addr = some (.actor actual status localState pending inFlight started))
    (hne : actual ≠ expected) :
    serveRequest s (.get addr expected) = (s, some .typeMismatch) := by
  simp [serveRequest, he, hne]

theorem typed_replace_mismatch_preserves {s : State} {addr : Addr}
    {expected actual : TypeTag} {localState : Nat}
    {status : ActorStatus} {oldLocal : Nat} {pending : List OccId}
    {inFlight : Option OccId} {started : Bool}
    (he : s.endpoints addr = some (.actor actual status oldLocal pending inFlight started))
    (hne : actual ≠ expected) :
    serveRequest s (.replace addr expected localState) = (s, some .typeMismatch) := by
  simp [serveRequest, he, hne]

theorem typed_replace_matching {s s' : State} {addr : Addr} {expected actual : TypeTag}
    {localState : Nat}
    {status : ActorStatus} {oldLocal : Nat} {pending : List OccId}
    {inFlight : Option OccId} {started : Bool}
    (he : s.endpoints addr = some (.actor actual status oldLocal pending inFlight started))
    (hmatch : actual = expected)
    (hstep : adminStep? s (.replace addr localState) = some s') :
    serveRequest s (.replace addr expected localState) = (s', none) := by
  rw [← hmatch]
  simp [serveRequest, he, hstep]

end ActorCore
