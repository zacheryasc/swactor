//! Linux action interpreter. Every workload uses the supplied production binary.
use std::collections::BTreeSet;
use std::fs;
use std::time::{Duration, Instant};

use crate::case::*;
use crate::evidence::Evidence;
use crate::fleet::{
    Fleet, Remote, Result, check, fail, invalid_frames, io_fail, recipe, wire_frame,
};

pub fn execute(plan: &Plan, inputs: &Inputs, evidence: &mut Evidence) -> Result<()> {
    let campaign = Instant::now() + Duration::from_secs(plan.limits.campaign_seconds);
    let retained = plan.retains_fixture();
    let mut completed = BTreeSet::new();
    let mut completed_cases = BTreeSet::new();
    if retained {
        let first = plan
            .cases
            .first()
            .ok_or_else(|| fail("nonempty-plan", "harness", "empty retained history"))?;
        let mut fleet = Fleet::new(inputs, &first.nodes, &plan.limits, evidence, 0)
            .map_err(|e| e.at(first.id, first.steps.first().map_or(0, |s| s.id)))?;
        for case in &plan.cases {
            run_case(
                &mut fleet,
                case,
                campaign,
                &mut completed,
                &mut completed_cases,
            )?;
        }
        fleet.deadline = Instant::now() + Duration::from_secs(plan.limits.cleanup_seconds);
        fleet.shutdown()?;
    } else {
        for case in &plan.cases {
            let mut fleet = Fleet::new(inputs, &case.nodes, &plan.limits, evidence, case.id)
                .map_err(|e| e.at(case.id, case.steps.first().map_or(0, |s| s.id)))?;
            run_case(
                &mut fleet,
                case,
                campaign,
                &mut completed,
                &mut completed_cases,
            )?;
            fleet.deadline = Instant::now() + Duration::from_secs(plan.limits.cleanup_seconds);
            fleet.shutdown()?;
        }
    }
    Ok(())
}
fn run_case(
    fleet: &mut Fleet<'_>,
    case: &Case,
    campaign: Instant,
    completed: &mut BTreeSet<u32>,
    completed_cases: &mut BTreeSet<u32>,
) -> Result<()> {
    fleet.deadline = campaign.min(Instant::now() + Duration::from_secs(fleet.limits.case_seconds));
    check(
        case.requires.iter().all(|id| completed_cases.contains(id)),
        "case-prerequisites",
        "scheduler",
        "missing state-producing case",
    )?;
    for step in &case.steps {
        fleet.evidence.intent(case, step)?;
        let result = (|| {
            check(
                step.requires.iter().all(|id| completed.contains(id)),
                "step-prerequisites",
                "scheduler",
                "missing action prerequisite",
            )?;
            fleet.evidence.reached(case, step)?;
            let coverage = action(fleet, &step.action)?;
            fleet.evidence.complete(case, step, &coverage)?;
            Ok(())
        })();
        if let Err(failure) = result {
            return Err(Failure::at(failure, case.id, step.id));
        }
        completed.insert(step.id);
    }
    fleet
        .boundary(&case.retained_sessions, &case.baseline_nodes)
        .map_err(|e| e.at(case.id, case.steps.last().map_or(0, |s| s.id)))?;
    fleet.evidence.case_complete(case)?;
    completed_cases.insert(case.id);
    Ok(())
}
fn action(f: &mut Fleet<'_>, action: &Action) -> Result<Vec<Coverage>> {
    let mut coverage = Vec::new();
    match action {
        Action::Start { node } => f.start(*node)?,
        Action::Stop { node, abrupt } => f.stop(*node, *abrupt)?,
        Action::Pause { node } => f.pause(*node, true)?,
        Action::Resume { node } => f.pause(*node, false)?,
        Action::Membership { node, alive } => {
            f.membership(*node, *alive)?;
            if *alive {
                coverage.push(if f.nodes[node].starts > 1 {
                    Coverage::Recovery
                } else {
                    Coverage::Startup
                });
            }
        }
        Action::Open {
            session,
            node,
            selector,
        } => {
            let target = match selector {
                Selector::PublicId => f.nodes[node].public.clone(),
                Selector::Name(name) => name.clone(),
            };
            // Membership convergence is not shell admission. Each failed opening
            // is retained; retrying a connection executes no user command.
            let end = f.limit();
            loop {
                match f.open(
                    *session,
                    *node,
                    &target,
                    matches!(selector, Selector::Name(_)),
                ) {
                    Ok(()) => break,
                    Err(error) => {
                        if Instant::now() >= end {
                            return Err(error);
                        }
                        f.evidence.record("open-retry",serde_json::json!({"case":0,"session":session,"error":error.to_string()}))?;
                        f.wait(end, "open-retry", "session")?;
                    }
                }
            }
        }
        Action::Send {
            session,
            recipe: work,
            chunk,
        } => {
            if let Recipe::Release { text, .. } = work {
                check(
                    !text.contains(['\n', '\r']),
                    "safe-release",
                    "harness",
                    "release must be one input line",
                )?;
            }
            let process = f.sessions[session].process;
            if let Recipe::CheckState { value } = work {
                let start = format!(
                    "E2E_STATE_START_{session}_{}__",
                    f.processes[&process].out.len()
                );
                let end = format!(
                    "E2E_STATE_END_{session}_{}__",
                    f.processes[&process].out.len()
                );
                let mut source = format!("printf '%s\\n' '{start}'\n").into_bytes();
                source.extend(recipe(work));
                source.extend(format!("printf '%s\\n' '{end}'\n").into_bytes());
                f.send(process, &source, *chunk)?;
                f.marker(process, end.as_bytes(), false)?;
                let s = &f.sessions[session];
                let home = &f.nodes[&s.node].home;
                let directory = if s.cwd_changed {
                    home.join("tmp")
                } else {
                    home.clone()
                };
                let expected = format!(
                    "{}\n{}\n",
                    value.as_deref().unwrap_or(""),
                    directory.display()
                );
                let start = format!("{start}\n");
                let end = format!("{end}\n");
                f.marker(process, end.as_bytes(), false)?;
                let out = &mut f.processes.get_mut(&process).unwrap().out;
                let first = out
                    .windows(start.len())
                    .position(|w| w == start.as_bytes())
                    .ok_or_else(|| fail("shell-state", "session", "missing state prefix"))?;
                let last = out
                    .windows(end.len())
                    .position(|w| w == end.as_bytes())
                    .ok_or_else(|| fail("shell-state", "session", "missing state suffix"))?;
                check(
                    last >= first + start.len(),
                    "shell-state",
                    "session",
                    "invalid state barrier ordering",
                )?;
                check(
                    &out[first + start.len()..last] == expected.as_bytes(),
                    "shell-state",
                    "session",
                    "variable/directory mismatch",
                )?;
                out.drain(last..last + end.len());
                out.drain(first..first + start.len());
                coverage.push(Coverage::SessionState);
            } else {
                f.send(process, &recipe(work), *chunk)?;
                if matches!(work, Recipe::SetState { .. }) {
                    f.sessions.get_mut(session).unwrap().cwd_changed = true;
                }
            }
        }
        Action::Observe {
            session,
            stream,
            marker,
        } => {
            check(
                *stream != Stream::Stdin,
                "output-barrier",
                "scheduler",
                "cannot observe stdin output",
            )?;
            f.marker(
                f.sessions[session].process,
                marker.as_bytes(),
                *stream == Stream::Stderr,
            )?;
            f.sessions.get_mut(session).unwrap().observed = true;
            if f.sessions
                .values()
                .filter(|s| s.observed && s.remote.running())
                .count()
                > 1
            {
                coverage.push(Coverage::Concurrency);
            }
            if f.sessions[session].named {
                coverage.push(Coverage::Names);
            }
            for (id, s) in &mut f.sessions {
                if id != session && s.pressure {
                    s.independent = true;
                }
            }
        }
        Action::Eof { session } => f.eof(f.sessions[session].process),
        Action::Expect {
            session,
            code,
            stdout,
            stderr,
        } => {
            f.expect(f.sessions[session].process, *code, stdout, stderr)?;
            f.session_gone(*session)?;
            coverage.push(Coverage::Pipes);
            if f.sessions[session].named {
                coverage.push(Coverage::Names);
            }
            for (id, s) in &mut f.sessions {
                if id != session && s.pressure {
                    s.independent = true;
                }
            }
        }
        Action::Cancel { session, abrupt } => {
            f.cancel(*session, *abrupt)?;
            coverage.push(Coverage::FailureIsolation);
        }
        Action::RemoteGone { session } => {
            f.session_gone(*session)?;
            coverage.push(Coverage::Ownership);
            if f.sessions[session].pressure && f.sessions[session].independent {
                coverage.push(Coverage::Backpressure);
            }
        }
        Action::Backpressure { session, direction } => {
            f.backpressure(*session, *direction)?;
            f.sessions.get_mut(session).unwrap().pressure = true;
        }
        Action::Rename { node, name } => {
            check(
                f.nodes[node].process.is_none(),
                "rename-stopped-node",
                "scheduler",
                "rename requires restart",
            )?;
            f.nodes.get_mut(node).unwrap().name = name.clone();
        }
        Action::Forget { name } => f.forget(name)?,
        Action::ReplaceIdentity { node } => f.replace(*node)?,
        Action::Fixed { scenario } => coverage = fixed(f, *scenario)?,
    }
    Ok(coverage)
}
const FIRST: u32 = 1_000_000;
const SECOND: u32 = 1_000_001;
fn open(f: &mut Fleet<'_>, session: u32, node: u32) -> Result<()> {
    f.open(session, node, &f.nodes[&node].public.clone(), false)
}
fn send(f: &mut Fleet<'_>, session: u32, source: &[u8]) -> Result<()> {
    f.send(f.sessions[&session].process, source, 4096)
}
fn observe(f: &mut Fleet<'_>, session: u32, marker: &str) -> Result<()> {
    f.marker(f.sessions[&session].process, marker.as_bytes(), false)
}
fn finish(f: &mut Fleet<'_>, session: u32, code: i32, out: Expected, err: Expected) -> Result<()> {
    let id = f.sessions[&session].process;
    f.eof(id);
    f.expect(id, code, &out, &err)?;
    f.session_gone(session)?;
    Ok(())
}
fn held(f: &mut Fleet<'_>, session: u32, node: u32, work: &str) -> Result<()> {
    open(f, session, node)?;
    send(f, session, format!("printf 'HELD\\n'; {work}\n").as_bytes())?;
    observe(f, session, "HELD\n")
}
fn retire(f: &mut Fleet<'_>, session: u32) -> Result<()> {
    f.session_gone(session)?;
    let s = f.sessions.remove(&session).unwrap();
    f.discard(s.process);
    Ok(())
}
fn bootstrap(f: &mut Fleet<'_>) -> Result<()> {
    for node in [1, 0, 2] {
        if f.nodes[&node].process.is_none() {
            f.start(node)?;
        }
    }
    f.ready(1)?;
    f.ready(2)
}
fn fixed(f: &mut Fleet<'_>, scenario: Scenario) -> Result<Vec<Coverage>> {
    bootstrap(f)?;
    let coverage = match scenario {
        Scenario::StartupOrders => {
            for node in [2, 1, 0] {
                f.stop(node, false)?;
            }
            for node in [0, 1, 2] {
                f.start(node)?;
            }
            f.ready(1)?;
            f.ready(2)?;
            f.hardware()?;
            vec![Coverage::Startup, Coverage::Recovery]
        }
        Scenario::ExactStreams => {
            open(f, FIRST, 1)?;
            open(f, SECOND, 2)?;
            f.send(f.sessions[&FIRST].process, b"printf 'first\\n'\n", 1)?;
            f.send(f.sessions[&SECOND].process, b"printf 'second\\n' >&2\n", 3)?;
            observe(f, FIRST, "first\n")?;
            f.marker(f.sessions[&SECOND].process, b"second\n", true)?;
            check(
                f.sessions[&FIRST].remote.running() && f.sessions[&SECOND].remote.running(),
                "concurrent-shells",
                "sessions",
                "missing overlap",
            )?;
            f.send(f.sessions[&FIRST].process, b"exit 23\n", 2)?;
            f.send(f.sessions[&SECOND].process, b"exit 41\n", 5)?;
            finish(
                f,
                FIRST,
                23,
                Expected::Bytes(b"first\n".to_vec()),
                Expected::Empty,
            )?;
            finish(
                f,
                SECOND,
                41,
                Expected::Empty,
                Expected::Bytes(b"second\n".to_vec()),
            )?;
            retire(f, FIRST)?;
            retire(f, SECOND)?;
            for (node, chunk, offset, exit, length) in [
                (1, 1, 0, 73, 4096),
                (2, 997, 17, 0, 4096),
                (1, 16383, 129, 37, 300_001),
            ] {
                open(f, FIRST, node)?;
                f.send(
                    f.sessions[&FIRST].process,
                    &recipe(&Recipe::Binary {
                        length,
                        offset,
                        exit,
                    }),
                    chunk,
                )?;
                finish(
                    f,
                    FIRST,
                    i32::from(exit),
                    Expected::Pattern {
                        length,
                        offset,
                        reverse: false,
                    },
                    Expected::Pattern {
                        length,
                        offset,
                        reverse: true,
                    },
                )?;
                retire(f, FIRST)?;
            }
            vec![Coverage::Pipes, Coverage::Concurrency]
        }
        Scenario::Terminal => {
            terminal(f)?;
            vec![Coverage::Terminal]
        }
        Scenario::Eof => {
            open(f, FIRST, 1)?;
            send(
                f,
                FIRST,
                b"printf 'before\\n'; cat >/dev/null; printf 'after\\n'; exit 29\n",
            )?;
            observe(f, FIRST, "before\n")?;
            finish(
                f,
                FIRST,
                29,
                Expected::Bytes(b"before\nafter\n".to_vec()),
                Expected::Empty,
            )?;
            retire(f, FIRST)?;
            open(f, FIRST, 1)?;
            send(f, FIRST, b"printf 'unterminated'; exit 17")?;
            finish(
                f,
                FIRST,
                17,
                Expected::Bytes(b"unterminated".to_vec()),
                Expected::Empty,
            )?;
            retire(f, FIRST)?;
            vec![Coverage::Pipes]
        }
        Scenario::ClientDeath => {
            for abrupt in [false, true] {
                held(f, FIRST, 1, "exec /bin/sleep 120")?;
                f.eof(f.sessions[&FIRST].process);
                f.cancel(FIRST, abrupt)?;
                retire(f, FIRST)?;
                f.ready(1)?;
            }
            vec![Coverage::Ownership, Coverage::FailureIsolation]
        }
        Scenario::InputBackpressure | Scenario::OutputBackpressure => {
            let input = scenario == Scenario::InputBackpressure;
            held(
                f,
                FIRST,
                1,
                if input {
                    "exec /bin/sleep 120"
                } else {
                    "read answer; exec /usr/bin/yes fleet-output"
                },
            )?;
            if !input {
                f.processes
                    .get_mut(&f.sessions[&FIRST].process)
                    .unwrap()
                    .withheld = Some(Stream::Stdout);
                send(f, FIRST, b"go\n")?;
            }
            f.backpressure(FIRST, if input { Stream::Stdin } else { Stream::Stdout })?;
            f.ready(2)?;
            f.cancel(FIRST, false)?;
            retire(f, FIRST)?;
            f.ready(1)?;
            vec![Coverage::Backpressure, Coverage::FailureIsolation]
        }
        Scenario::Pause => {
            held(f, FIRST, 1, "read answer; exit 0")?;
            f.pause(1, true)?;
            f.ready(2)?;
            f.cancel(FIRST, false)?;
            f.pause(1, false)?;
            retire(f, FIRST)?;
            f.ready(1)?;
            vec![Coverage::Recovery, Coverage::FailureIsolation]
        }
        Scenario::NodeFaults => {
            for (node, abrupt) in [(1, false), (1, true), (0, false), (0, true)] {
                let healthy = node == 1 && abrupt;
                if healthy {
                    held(
                        f,
                        SECOND,
                        2,
                        "read answer; printf '%s\\n' \"$answer\"; exit 37",
                    )?;
                }
                held(f, FIRST, 1, "exec /bin/sleep 120")?;
                f.stop(node, abrupt)?;
                f.expect(
                    f.sessions[&FIRST].process,
                    1,
                    &Expected::Any,
                    &Expected::Any,
                )?;
                retire(f, FIRST)?;
                if healthy {
                    send(f, SECOND, b"quiet-survived\n")?;
                    finish(
                        f,
                        SECOND,
                        37,
                        Expected::Bytes(b"HELD\nquiet-survived\n".to_vec()),
                        Expected::Empty,
                    )?;
                    retire(f, SECOND)?;
                }
                f.start(node)?;
                f.ready(1)?;
                f.ready(2)?;
            }
            vec![Coverage::Recovery, Coverage::FailureIsolation]
        }
        Scenario::PersistentNames => {
            f.named_identity("alpha", 1)?;
            f.stop(1, false)?;
            f.stop(2, false)?;
            f.nodes.get_mut(&2).unwrap().name = "alpha".to_owned();
            f.start(2)?;
            f.ready(2)?;
            reject_name(f, "alpha", None)?;
            f.stop(0, false)?;
            f.start(0)?;
            f.ready(2)?;
            reject_name(f, "alpha", None)?;
            f.start(1)?;
            f.ready(1)?;
            f.named_identity("alpha", 1)?;
            vec![Coverage::Names]
        }
        Scenario::ForgetName => {
            f.named_identity("alpha", 1)?;
            open(f, FIRST, 1)?;
            send(f, FIRST, b"printf 'still-open\\n'\n")?;
            observe(f, FIRST, "still-open\n")?;
            f.forget("alpha")?;
            f.forget("alpha")?;
            send(f, FIRST, b"printf 'after-forget\\n'; exit 0\n")?;
            finish(
                f,
                FIRST,
                0,
                Expected::Bytes(b"still-open\nafter-forget\n".to_vec()),
                Expected::Empty,
            )?;
            retire(f, FIRST)?;
            f.stop(1, false)?;
            f.stop(2, false)?;
            f.nodes.get_mut(&2).unwrap().name = "alpha".to_owned();
            f.start(2)?;
            f.ready(2)?;
            f.forget("alpha")?;
            f.named_identity("alpha", 2)?;
            f.start(1)?;
            f.ready(1)?;
            f.named_identity("alpha", 2)?;
            vec![Coverage::Names]
        }
        Scenario::DuplicateNames => {
            for node in [1, 2] {
                f.stop(node, false)?;
                f.nodes.get_mut(&node).unwrap().name = "duplicate".to_owned();
                f.start(node)?;
                f.ready(node)?;
            }
            reject_name(f, "duplicate", Some("multiple nodes named"))?;
            f.ready(1)?;
            f.ready(2)?;
            vec![Coverage::Names]
        }
        Scenario::SessionState => {
            session_state(f)?;
            vec![Coverage::SessionState, Coverage::Concurrency]
        }
        Scenario::NoReplay => {
            no_replay(f)?;
            vec![Coverage::NoReplay, Coverage::Recovery]
        }
        Scenario::Authority => {
            authority(f)?;
            vec![Coverage::Authority]
        }
        Scenario::InvalidIngress => {
            invalid_ingress(f)?;
            vec![Coverage::InvalidIngress]
        }
        Scenario::ChildTree => {
            child_tree(f)?;
            vec![Coverage::Ownership]
        }
        Scenario::PowerShell => {
            return Err(Failure::new(
                FailureClass::Unsupported,
                "platform-scenario",
                "linux",
                "PowerShell requires the Wine/Windows lane",
            ));
        }
    };
    f.alive()?;
    Ok(coverage)
}
fn reject_name(f: &mut Fleet<'_>, name: &str, diagnostic: Option<&str>) -> Result<()> {
    // Sending an unintended command would make successful misrouting observable.
    let id = f.connect(name)?;
    f.reject_input(id)?;
    f.expect(
        id,
        1,
        &Expected::Empty,
        &diagnostic.map_or(Expected::Any, |s| Expected::Contains(s.to_owned())),
    )?;
    f.discard(id);
    Ok(())
}
fn session_state(f: &mut Fleet<'_>) -> Result<()> {
    open(f, FIRST, 1)?;
    open(f, SECOND, 1)?;
    send(
        f,
        FIRST,
        b"E2E_STATE=private-value; export E2E_STATE; cd tmp; printf 'state-set\\n'\n",
    )?;
    observe(f, FIRST, "state-set\n")?;
    send(f, SECOND, b"printf '%s\\n' \"${E2E_STATE-unset}\"; pwd\n")?;
    observe(f, SECOND, "unset\n")?;
    check(
        f.sessions[&FIRST].remote.running() && f.sessions[&SECOND].remote.running(),
        "session-overlap",
        "session-state",
        "sessions not simultaneously live",
    )?;
    send(f, FIRST, b"printf '%s\\n' \"$E2E_STATE\"; pwd; exit 31\n")?;
    finish(
        f,
        FIRST,
        31,
        Expected::Bytes(
            format!(
                "state-set\nprivate-value\n{}/tmp\n",
                f.nodes[&1].home.display()
            )
            .into_bytes(),
        ),
        Expected::Empty,
    )?;
    send(f, SECOND, b"exit 0\n")?;
    finish(
        f,
        SECOND,
        0,
        Expected::Bytes(format!("unset\n{}\n", f.nodes[&1].home.display()).into_bytes()),
        Expected::Empty,
    )?;
    retire(f, FIRST)?;
    retire(f, SECOND)?;
    open(f, FIRST, 1)?;
    send(
        f,
        FIRST,
        b"printf '%s\\n' \"${E2E_STATE-unset}\"; pwd; exit 0\n",
    )?;
    finish(
        f,
        FIRST,
        0,
        Expected::Bytes(format!("unset\n{}\n", f.nodes[&1].home.display()).into_bytes()),
        Expected::Empty,
    )?;
    retire(f, FIRST)
}
fn no_replay(f: &mut Fleet<'_>) -> Result<()> {
    open(f, FIRST, 1)?;
    send(
        f,
        FIRST,
        b"printf 'one\\n' >> e2e-side-effect; printf 'EXECUTED\\n'; exec /bin/sleep 120\n",
    )?;
    observe(f, FIRST, "EXECUTED\n")?;
    f.stop(0, true)?;
    f.expect(
        f.sessions[&FIRST].process,
        1,
        &Expected::Any,
        &Expected::Any,
    )?;
    retire(f, FIRST)?;
    f.start(0)?;
    f.ready(1)?;
    f.ready(2)?;
    open(f, FIRST, 1)?;
    send(f, FIRST, b"cat e2e-side-effect; exit 0\n")?;
    finish(
        f,
        FIRST,
        0,
        Expected::Bytes(b"one\n".to_vec()),
        Expected::Empty,
    )?;
    retire(f, FIRST)?;
    check(
        fs::read(f.nodes[&1].home.join("e2e-side-effect"))
            .map_err(|e| io_fail("side-effect", e))?
            == b"one\n",
        "no-automatic-replay",
        "remote-shell",
        "confirmed command repeated",
    )
}
fn authority(f: &mut Fleet<'_>) -> Result<()> {
    let command = b"printf unauthorized > e2e-authority\n";
    let mut attack = wire_frame(0, f.nodes[&1].public.as_bytes());
    attack.extend(wire_frame(4, command));
    f.network_attempt(iroh::SecretKey::generate(), attack.clone(), true)?;
    // Retain an enrolled member's real key, but never run two endpoints with it.
    let member = f.secret(2)?;
    f.stop(2, false)?;
    f.network_attempt(member, attack, true)?;
    check(
        !f.nodes[&1].home.join("e2e-authority").exists(),
        "operator-authority",
        "member",
        "unauthorized command executed",
    )?;
    f.start(2)?;
    f.ready(1)?;
    f.ready(2)
}
fn invalid_ingress(f: &mut Fleet<'_>) -> Result<()> {
    f.invalid_ipc()?;
    let operator = f.secret(0)?;
    f.stop(0, false)?;
    let mut attacks = invalid_frames();
    let open = wire_frame(0, f.nodes[&1].public.as_bytes());
    let mut repeated = open.clone();
    repeated.extend(open);
    attacks.push(repeated);
    for attack in attacks {
        f.network_attempt(operator.clone(), attack, false)?;
    }
    check(
        !f.nodes[&1].home.join("e2e-invalid").exists(),
        "invalid-ingress-no-execution",
        "member",
        "malformed command executed",
    )?;
    f.start(0)?;
    f.ready(1)?;
    f.ready(2)
}
fn child_tree(f: &mut Fleet<'_>) -> Result<()> {
    open(f, FIRST, 1)?;
    send(f,FIRST,b"/bin/sh -c 'sleep 120 & child=$!; printf \"CHILD:%s\\n\" \"$child\"; wait' & branch=$!; printf 'BRANCH:%s\\n' \"$branch\"; wait\n")?;
    observe(f, FIRST, "CHILD:")?;
    observe(f, FIRST, "BRANCH:")?;
    let end = f.limit();
    let (branch, child) = loop {
        let text = String::from_utf8_lossy(&f.processes[&f.sessions[&FIRST].process].out);
        let branch = text
            .lines()
            .find_map(|l| l.strip_prefix("BRANCH:")?.parse::<u32>().ok());
        let child = text
            .lines()
            .find_map(|l| l.strip_prefix("CHILD:")?.parse::<u32>().ok());
        if let (Some(branch), Some(child)) = (branch, child) {
            break (branch, child);
        }
        f.wait(end, "child-tree-barrier", "remote-shell")?;
    };
    let branch = Remote::capture(branch, f.sessions[&FIRST].remote.pid)?;
    let child = Remote::capture(child, branch.pid)?;
    f.cancel(FIRST, false)?;
    retire(f, FIRST)?;
    f.gone(&child)?;
    f.gone(&branch)?;
    f.ready(1)
}
fn terminal(f: &mut Fleet<'_>) -> Result<()> {
    let target = f.nodes[&1].public.clone();
    // Normal exit, remote failure, admission failure, and local disconnect all restore modes.
    for (source, code) in [(b"exit 0\n".as_slice(), 0), (b"exit 23\n".as_slice(), 23)] {
        let (id, slave, before) = f.console(&target)?;
        f.marker(id, b"Ctrl-] disconnects.", false)?;
        f.send(id, source, 4096)?;
        f.terminal_restored(id, &slave, &before, code)?;
    }
    let missing = iroh::SecretKey::generate().public().to_string();
    let (id, slave, before) = f.console(&missing)?;
    f.terminal_restored(id, &slave, &before, 1)?;
    let (id, slave, before) = f.console(&target)?;
    f.marker(id, b"Ctrl-] disconnects.", false)?;
    f.send(id, b"stty -echo; printf '\\nPTY_READY\\n'\n", 4096)?;
    f.marker(id, b"\r\nPTY_READY\r\n", false)?;
    f.resize(id, 37, 101)?;
    // A semantic remote native terminal-size observation, not the ioctl return alone.
    f.send(id, b"printf 'SIZE:'; stty size\n", 4096)?;
    f.marker(id, b"SIZE:37 101", false)?;
    f.send(id,b"trap 'printf \"INTERRUPTED\\n\"' INT; /bin/sh -c 'printf \"SIGNAL_READY\\n\"; exec /bin/sleep 120'\n",4096)?;
    f.marker(id, b"SIGNAL_READY\r\n", false)?;
    f.send(id, &[3], 1)?;
    f.marker(id, b"INTERRUPTED", false)?;
    f.send(
        id,
        b"printf 'CLI_REMOTE:%s\\n' \"$$\"; exec /bin/sleep 120\n",
        4096,
    )?;
    f.marker(id, b"CLI_REMOTE:", false)?;
    let end = f.limit();
    let pid = loop {
        if let Some(pid) = String::from_utf8_lossy(&f.processes[&id].out)
            .lines()
            .find_map(|l| l.split("CLI_REMOTE:").nth(1)?.trim().parse::<u32>().ok())
        {
            break pid;
        }
        f.wait(end, "terminal-remote-pid", "console")?;
    };
    let daemon = f.nodes[&1].process.unwrap();
    let remote = Remote::capture(pid, f.processes[&daemon].child.id())?;
    f.send(id, &[0x1d], 1)?;
    f.terminal_restored(id, &slave, &before, 0)?;
    f.gone(&remote)
}
