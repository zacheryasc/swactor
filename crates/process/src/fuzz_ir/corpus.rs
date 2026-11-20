use super::schema::*;

pub struct Random(pub u64);
impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick(&mut self, count: usize) -> usize {
        self.next() as usize % count
    }
}
struct Program {
    case: Case,
    random: Random,
}
impl Program {
    fn new(seed: u64) -> Self {
        Self {
            case: Case {
                version: VERSION,
                seed,
                limits: Limits::default(),
                steps: Vec::new(),
            },
            random: Random(seed | 1),
        }
    }
    fn push(&mut self, step: Step) {
        self.case.steps.push(step);
    }
    fn observe(&mut self, session: SessionId, check: Check) {
        self.push(Step::Observe { session, check });
    }
    fn ready(&mut self, session: SessionId) {
        self.observe(session, Check::Ready);
    }
    fn spawn(&mut self, session: SessionId, mode: Mode, fixture: Fixture) {
        let cwd = self.random.next() & 1 != 0;
        let environment = format!("value with spaces = 日本語 {}", self.random.next());
        self.push(Step::Spawn {
            session,
            mode,
            spec: Spec {
                fixture,
                environment,
                cwd,
                missing_executable: false,
            },
        });
    }
    fn write(&mut self, session: SessionId, len: usize) {
        let bytes = Payload::Pattern {
            seed: self.random.next(),
            len,
        };
        self.push(Step::BeginWrite {
            session,
            bytes,
            future: FutureId(0),
        });
        if self.random.next() & 1 != 0 {
            self.push(Step::Poll {
                future: FutureId(0),
            });
        }
        self.observe(
            session,
            Check::FutureReady {
                future: FutureId(0),
            },
        );
    }
    fn close(&mut self, session: SessionId) {
        self.push(Step::BeginClosePipe {
            session,
            future: FutureId(0),
        });
        self.observe(
            session,
            Check::FutureReady {
                future: FutureId(0),
            },
        );
    }
    fn release(&mut self, session: SessionId, gate: Gate) {
        self.push(Step::ReleaseFixtureGate { session, gate });
    }
    fn echo_moves(&mut self, session: SessionId, drop_input: bool) {
        // All operations share one handle/future ID. Choices cross open/closed
        // states, native chunk boundaries and the documented rejection boundary.
        let count = 2 + self.random.pick(5);
        for _ in 0..count {
            let len = [0, 1, 31, 4095, 4096, MAX_WRITE, MAX_WRITE + 1][self.random.pick(7)];
            self.write(session, len);
        }
        if self.random.next() & 1 != 0 {
            let bytes = Payload::Pattern {
                seed: self.random.next(),
                len: 17,
            };
            self.push(Step::BeginWrite {
                session,
                bytes,
                future: FutureId(0),
            });
            // Exercise both never-polled abandonment and possibly admitted work.
            if self.random.next() & 1 != 0 {
                self.push(Step::Poll {
                    future: FutureId(0),
                });
            }
            self.push(Step::DropFuture {
                future: FutureId(0),
            });
        }
        if drop_input {
            self.push(Step::DropInput { session });
        } else {
            self.close(session);
            self.close(session);
            self.write(session, 0);
            self.write(session, 3);
            self.write(session, MAX_WRITE + 1);
        }
    }
    fn finish(&mut self, session: SessionId) {
        self.observe(session, Check::Complete);
        self.push(Step::DriveActors { budget: 8 });
    }
}

// Corpus programs are seeds, not test functions being shuffled. Generated cases
// vary payloads, write partitions, borrow lifetimes, no-ops, modes and interacting
// sessions. Future IDs are deliberately reused after explicit borrow barriers.
pub fn generate(seed: u64, family: usize) -> Case {
    let mut p = Program::new(seed);
    let family = family % 25;
    let a = SessionId(0);
    let b = SessionId(1);
    match family {
        0 => {
            p.spawn(
                a,
                Mode::StreamPipe,
                Fixture::Burst {
                    payload: Payload::Pattern {
                        seed,
                        len: BURST_MIN,
                    },
                },
            );
            p.ready(a);
            p.observe(a, Check::OutputFull);
            p.spawn(b, Mode::StreamPipe, Fixture::Echo);
            p.ready(b);
            p.echo_moves(b, false);
            p.finish(b);
            p.observe(a, Check::Alive);
            p.push(Step::BeginWrite {
                session: a,
                bytes: Payload::Pattern {
                    seed: seed ^ 9,
                    len: MAX_WRITE,
                },
                future: FutureId(1),
            });
            p.push(Step::Poll {
                future: FutureId(1),
            });
            p.observe(
                a,
                Check::InputBlocked {
                    future: FutureId(1),
                },
            );
            p.push(Step::Cancel { session: a });
            p.observe(a, Check::Finished);
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(1),
                },
            );
            p.close(a);
            p.write(a, 1);
            p.finish(a);
        }
        1 => {
            p.spawn(a, Mode::ActorPipe, Fixture::Echo);
            p.ready(a);
            p.push(Step::DriveActors { budget: 3 });
            p.echo_moves(a, false);
            p.finish(a);
        }
        2 => {
            p.spawn(a, Mode::ActorNull, Fixture::Report);
            p.ready(a);
            p.release(a, Gate::Exit);
            p.finish(a);
        }
        3 => {
            let resource = ResourceId(0);
            p.push(Step::CreateResources {
                resources: resource,
            });
            for (endpoint, target) in [(0, 9), (1, 9), (2, 1), (3, 12)] {
                p.push(Step::CreateEndpoint {
                    endpoint: EndpointId(endpoint),
                    payload: Payload::Pattern {
                        seed: seed.wrapping_add(endpoint as u64),
                        len: 17 + endpoint as usize,
                    },
                });
                p.push(Step::AddDescriptor {
                    resources: resource,
                    endpoint: EndpointId(endpoint),
                    target,
                });
            }
            p.spawn(
                a,
                Mode::ActorResources {
                    resources: resource,
                },
                Fixture::Report,
            );
            p.ready(a);
            // A second independent resource owner gets different contents at the
            // same target number. Parent descriptors remain CLOEXEC throughout.
            p.push(Step::CreateResources {
                resources: ResourceId(1),
            });
            p.push(Step::CreateEndpoint {
                endpoint: EndpointId(4),
                payload: Payload::Pattern {
                    seed: seed ^ 44,
                    len: 29,
                },
            });
            p.push(Step::AddDescriptor {
                resources: ResourceId(1),
                endpoint: EndpointId(4),
                target: 9,
            });
            p.spawn(
                b,
                Mode::ActorResources {
                    resources: ResourceId(1),
                },
                Fixture::Report,
            );
            p.ready(b);
            p.release(b, Gate::Exit);
            p.finish(b);
            p.observe(a, Check::Alive);
            p.release(a, Gate::Exit);
            p.finish(a);
        }
        4 | 5 => {
            p.spawn(a, Mode::StreamPipe, Fixture::GatedInput);
            p.ready(a);
            p.push(Step::BeginWrite {
                session: a,
                bytes: Payload::Pattern {
                    seed,
                    len: MAX_WRITE,
                },
                future: FutureId(0),
            });
            p.push(Step::Poll {
                future: FutureId(0),
            });
            p.observe(
                a,
                Check::InputBlocked {
                    future: FutureId(0),
                },
            );
            if family == 5 {
                p.push(Step::Cancel { session: a });
                p.observe(a, Check::Finished);
                p.observe(
                    a,
                    Check::FutureReady {
                        future: FutureId(0),
                    },
                );
                p.finish(a);
            } else {
                p.push(Step::DropFuture {
                    future: FutureId(0),
                });
                p.release(a, Gate::Input);
                p.push(Step::DropInput { session: a });
                p.observe(a, Check::Alive);
                p.release(a, Gate::Exit);
                p.finish(a);
            }
        }
        6 | 7 => {
            let terminal = Size { rows: 25, cols: 90 };
            let mode = if family == 6 {
                Mode::StreamTerminal { size: terminal }
            } else {
                Mode::ActorTerminal { size: terminal }
            };
            let bytes = [0, 1, 71, 4096][p.random.pick(4)];
            p.spawn(a, mode, Fixture::Terminal { bytes });
            p.ready(a);
            p.push(Step::BeginResize {
                session: a,
                size: Size { rows: 0, cols: 20 },
                future: FutureId(0),
            });
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(0),
                },
            );
            let size = Size {
                rows: 40,
                cols: 120,
            };
            p.push(Step::BeginResize {
                session: a,
                size,
                future: FutureId(0),
            });
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(0),
                },
            );
            p.release(a, Gate::Probe);
            p.observe(a, Check::TerminalSize { size });
            p.write(a, MAX_WRITE + 1);
            p.write(a, bytes);
            p.release(a, Gate::Input);
            p.finish(a);
        }
        8..=11 => {
            let behavior = match family {
                8 => Termination::Normal,
                9 => Termination::Respond,
                _ => Termination::Ignore,
            };
            let mode = if p.random.next() & 1 == 0 {
                Mode::ActorNull
            } else {
                Mode::StreamPipe
            };
            p.spawn(a, mode, Fixture::Termination { behavior });
            p.ready(a);
            let grace_ms = if family == 11 { None } else { Some(500) };
            p.push(Step::Stop {
                session: a,
                grace_ms,
            });
            if behavior == Termination::Ignore {
                p.observe(a, Check::StopSeen);
                p.push(Step::Stop {
                    session: a,
                    grace_ms: Some(if grace_ms.is_none() { 20 } else { 10000 }),
                });
                if grace_ms.is_none() {
                    p.observe(a, Check::NoEscalation);
                    p.push(Step::Cancel { session: a });
                }
            }
            p.finish(a);
            p.push(Step::Stop {
                session: a,
                grace_ms: None,
            });
        }
        12 => {
            p.spawn(a, Mode::ActorPipe, Fixture::GatedInput);
            p.ready(a);
            p.push(Step::BeginWrite {
                session: a,
                bytes: Payload::Pattern {
                    seed,
                    len: MAX_WRITE,
                },
                future: FutureId(0),
            });
            p.observe(
                a,
                Check::InputBlocked {
                    future: FutureId(0),
                },
            );
            p.push(Step::StopActorOwner { session: a });
            p.observe(a, Check::Finished);
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(0),
                },
            );
            p.close(a);
            p.write(a, 1);
        }
        13 => {
            let mode = if p.random.next() & 1 == 0 {
                Mode::StreamPipe
            } else {
                Mode::StreamTerminal {
                    size: Size::default(),
                }
            };
            p.spawn(
                a,
                mode,
                Fixture::Burst {
                    payload: Payload::Pattern {
                        seed,
                        len: BURST_MIN,
                    },
                },
            );
            p.ready(a);
            p.observe(a, Check::OutputFull);
            p.push(Step::DropStream { session: a });
            p.observe(a, Check::Finished);
            p.write(a, 1);
        }
        14 => {
            let mode = if p.random.next() & 1 == 0 {
                Mode::StreamPipe
            } else {
                Mode::ActorPipe
            };
            p.push(Step::Spawn {
                session: a,
                mode,
                spec: Spec {
                    fixture: Fixture::Echo,
                    environment: String::new(),
                    cwd: false,
                    missing_executable: true,
                },
            });
            p.finish(a);
            p.write(a, 1);
            p.close(a);
            p.close(a);
        }
        15 => {
            p.spawn(
                a,
                Mode::StreamTerminal {
                    size: Size::default(),
                },
                Fixture::Exit,
            );
            p.ready(a);
            p.push(Step::DropInput { session: a });
            p.observe(a, Check::Alive);
            p.release(a, Gate::Exit);
            p.finish(a);
        }
        16 => {
            p.spawn(a, Mode::StreamPipe, Fixture::Exit);
            p.ready(a);
            p.push(Step::BeginReceive {
                session: a,
                future: FutureId(1),
            });
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(1),
                },
            );
            p.push(Step::BeginReceive {
                session: a,
                future: FutureId(1),
            });
            p.push(Step::Poll {
                future: FutureId(1),
            });
            p.push(Step::DropFuture {
                future: FutureId(1),
            });
            p.release(a, Gate::Exit);
            p.finish(a);
        }
        17 => {
            p.spawn(a, Mode::StreamPipe, Fixture::Echo);
            p.ready(a);
            p.echo_moves(a, true);
            p.finish(a);
        }
        18 => {
            p.spawn(a, Mode::StreamPipe, Fixture::Echo);
            p.ready(a);
            p.write(a, 71);
            p.push(Step::BeginClosePipe {
                session: a,
                future: FutureId(0),
            });
            p.push(Step::DropFuture {
                future: FutureId(0),
            }); // unpolled close changes nothing
            p.write(a, 17);
            p.push(Step::BeginClosePipe {
                session: a,
                future: FutureId(0),
            });
            p.push(Step::Poll {
                future: FutureId(0),
            });
            p.push(Step::DropFuture {
                future: FutureId(0),
            }); // a polled close has taken the sender
            p.close(a);
            p.write(a, 1);
            p.finish(a);
        }
        19 => {
            p.spawn(
                a,
                Mode::StreamTerminal {
                    size: Size::default(),
                },
                Fixture::Terminal { bytes: 0 },
            );
            p.ready(a);
            p.push(Step::BeginResize {
                session: a,
                size: Size { rows: 1, cols: 1 },
                future: FutureId(0),
            });
            p.push(Step::DropFuture {
                future: FutureId(0),
            });
            p.push(Step::BeginResize {
                session: a,
                size: Size {
                    rows: 31,
                    cols: 101,
                },
                future: FutureId(0),
            });
            p.push(Step::Poll {
                future: FutureId(0),
            });
            p.push(Step::DropFuture {
                future: FutureId(0),
            });
            let size = Size {
                rows: 41,
                cols: 111,
            };
            p.push(Step::BeginResize {
                session: a,
                size,
                future: FutureId(0),
            });
            p.observe(
                a,
                Check::FutureReady {
                    future: FutureId(0),
                },
            );
            p.release(a, Gate::Probe);
            p.observe(a, Check::TerminalSize { size });
            p.release(a, Gate::Input);
            p.finish(a);
        }
        20 => {
            let mode = if p.random.next() & 1 == 0 {
                Mode::StreamPipe
            } else {
                Mode::StreamTerminal {
                    size: Size::default(),
                }
            };
            p.spawn(
                a,
                mode,
                Fixture::Burst {
                    payload: Payload::Pattern {
                        seed,
                        len: BURST_MIN,
                    },
                },
            );
            p.ready(a);
            p.observe(a, Check::OutputFull);
            p.release(a, Gate::Exit);
            p.finish(a);
        }
        21 | 22 => {
            let mode = if family == 21 {
                Mode::StreamPipe
            } else {
                Mode::ActorPipe
            };
            p.spawn(a, mode, Fixture::InteractiveEcho);
            p.ready(a);
            p.write(a, 71);
            p.observe(a, Check::Response);
            p.write(a, MAX_WRITE + 1); // rejection must not change the admitted history
            p.write(a, 4096);
            p.observe(a, Check::Response);
            p.close(a);
            p.close(a);
            p.write(a, 1);
            p.finish(a);
        }
        23 => {
            // Cancel before any readiness observation. The API admission is not
            // OS startup evidence, and a pre-startup cancellation still owns a
            // real child/resource set.
            let mode = if p.random.next() & 1 == 0 {
                Mode::StreamPipe
            } else {
                Mode::ActorPipe
            };
            p.spawn(a, mode, Fixture::GatedInput);
            p.push(Step::Cancel { session: a });
            p.finish(a);
        }
        24 => {
            // Missing executable must remain a terminal spawn failure, not a
            // successful startup or a harness admission error.
            p.push(Step::Spawn {
                session: a,
                mode: Mode::ActorNull,
                spec: Spec {
                    fixture: Fixture::Report,
                    environment: String::new(),
                    cwd: false,
                    missing_executable: true,
                },
            });
            p.observe(a, Check::Complete);
            p.observe(a, Check::Joined);
            p.observe(a, Check::Joined);
        }
        _ => unreachable!(),
    }
    p.observe(a, Check::Joined);
    p.case
}

pub fn seeds() -> Vec<Case> {
    (0..25)
        .map(|family| generate(0x7069_7200 + family as u64 * 17, family))
        .collect()
}

// The campaign generator schedules enabled transitions on two reused sessions,
// rather than permuting corpus cases. An outstanding borrow is part of its state;
// it can switch to the other session while a native operation remains pending.
pub fn generated(seed: u64) -> Case {
    let mut p = Program::new(seed);
    let gated = p.random.next() & 1 != 0;
    for id in 0..2 {
        let mode = if p.random.next() & 1 != 0 {
            Mode::ActorPipe
        } else {
            Mode::StreamPipe
        };
        let fixture = if id == 1 && gated {
            Fixture::GatedInput
        } else {
            Fixture::Echo
        };
        p.spawn(SessionId(id), mode, fixture);
        p.ready(SessionId(id));
    }
    if gated {
        p.release(SessionId(1), Gate::Input);
    }
    let mut remaining = [3 + p.random.pick(6), 3 + p.random.pick(6)];
    let mut pending = [false; 2];
    let mut closed = [false; 2];
    let mut closes = [false; 2];
    let mut abandoned = 0;
    while remaining.iter().any(|count| *count > 0) || pending.iter().any(|pending| *pending) {
        let mut index = p.random.pick(2);
        if remaining[index] == 0 && !pending[index] {
            index = 1 - index;
        }
        let session = SessionId(index as u8);
        let future = FutureId(index as u8);
        if pending[index] {
            p.observe(session, Check::FutureReady { future });
            closed[index] |= closes[index];
            pending[index] = false;
        } else if remaining[index] > 0 {
            remaining[index] -= 1;
            let choice = p.random.pick(8);
            if choice == 0 || (closed[index] && choice == 1) {
                p.push(Step::BeginClosePipe { session, future });
                pending[index] = true;
                closes[index] = true;
            } else {
                let len = [0, 1, 31, 4095, 4096, MAX_WRITE, MAX_WRITE + 1][p.random.pick(7)];
                let bytes = Payload::Pattern {
                    seed: p.random.next(),
                    len,
                };
                p.push(Step::BeginWrite {
                    session,
                    bytes,
                    future,
                });
                if choice == 2 && abandoned < 2 && !closed[index] {
                    if p.random.next() & 1 != 0 {
                        p.push(Step::Poll { future });
                    }
                    p.push(Step::DropFuture { future });
                    abandoned += 1;
                } else {
                    if p.random.next() & 1 != 0 {
                        p.push(Step::Poll { future });
                    }
                    pending[index] = true;
                    closes[index] = false;
                }
            }
        }
    }
    for id in 0..2 {
        let session = SessionId(id);
        p.close(session);
        p.close(session);
        p.write(session, 1);
    }
    if gated {
        p.observe(SessionId(1), Check::Alive);
        p.release(SessionId(1), Gate::Exit);
    }
    let first = p.random.pick(2) as u8;
    p.finish(SessionId(first));
    p.finish(SessionId(1 - first));
    p.observe(SessionId(0), Check::Joined);
    p.case
}

fn protected(step: &Step) -> bool {
    matches!(
        step,
        Step::Observe {
            check: Check::Ready | Check::OutputFull | Check::InputBlocked { .. } | Check::StopSeen,
            ..
        }
    )
}

// Keep readiness/saturation evidence, reject broken references/borrows, and
// preserve the completion obligation as well as its invariant. Never compare
// diagnostic text or normalize by inventing missing producers or releases.
pub fn shrink(
    case: &Case,
    signature: &FailureSignature,
    mut failure: impl FnMut(&Case) -> Option<Failure>,
) -> (Case, usize) {
    let mut best = case.clone();
    let mut attempts = 0;
    let deadline =
        std::time::Instant::now() + std::time::Duration::from_millis(case.limits.shrink_ms);
    let mut width = best.steps.len() / 2;
    let structural_budget = case.limits.shrink_attempts * 2 / 3;
    while width > 0 && attempts < structural_budget && std::time::Instant::now() < deadline {
        let mut start = 0;
        while start + width <= best.steps.len()
            && attempts < structural_budget
            && std::time::Instant::now() < deadline
        {
            if best.steps[start..start + width].iter().any(protected) {
                start += 1;
                continue;
            }
            let mut candidate = best.clone();
            candidate.steps.drain(start..start + width);
            if candidate.validate().is_err() {
                start += 1;
                continue;
            }
            attempts += 1;
            if failure(&candidate)
                .is_some_and(|error| candidate.failure_signature(&error) == *signature)
            {
                best = candidate;
            } else {
                start += 1;
            }
        }
        width /= 2;
    }
    for index in 0..best.steps.len() {
        if attempts >= case.limits.shrink_attempts || std::time::Instant::now() >= deadline {
            break;
        }
        let mut candidate = best.clone();
        let replacement = match &candidate.steps[index] {
            Step::BeginWrite { bytes, future, .. } => {
                let blocked = candidate.steps.iter().any(|step| matches!(step, Step::Observe { check: Check::InputBlocked { future: other }, .. } if other == future));
                let min = if bytes.len() > MAX_WRITE {
                    MAX_WRITE + 1
                } else if blocked {
                    4097
                } else {
                    0
                };
                Some(min.max(bytes.len() / 2))
            }
            Step::CreateEndpoint { payload, .. } => Some(payload.len() / 2),
            Step::Spawn {
                spec:
                    Spec {
                        fixture: Fixture::Burst { payload },
                        ..
                    },
                ..
            } => Some(BURST_MIN.max(payload.len() / 2)),
            _ => None,
        };
        let Some(len) = replacement else {
            continue;
        };
        let payload = match &mut candidate.steps[index] {
            Step::BeginWrite { bytes, .. } => bytes,
            Step::CreateEndpoint { payload, .. } => payload,
            Step::Spawn {
                spec:
                    Spec {
                        fixture: Fixture::Burst { payload },
                        ..
                    },
                ..
            } => payload,
            _ => unreachable!(),
        };
        if len >= payload.len() {
            continue;
        }
        *payload = Payload::Pattern { seed: 1, len };
        if candidate.validate().is_err() {
            continue;
        }
        attempts += 1;
        if failure(&candidate)
            .is_some_and(|error| candidate.failure_signature(&error) == *signature)
        {
            best = candidate;
        }
    }
    (best, attempts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn completion_failure(case: &Case) -> Option<Failure> {
        case.steps
            .iter()
            .enumerate()
            .find_map(|(step, instruction)| match instruction {
                Step::Observe {
                    check: Check::Finished,
                    ..
                } => Some(Failure::new(
                    Invariant::Termination,
                    step,
                    "completion oracle",
                )),
                Step::Observe {
                    check: Check::Complete,
                    ..
                } => Some(Failure::new(Invariant::Deadline, step, "completion oracle")),
                Step::Observe {
                    check: Check::Joined,
                    ..
                } => Some(Failure::new(
                    Invariant::OwnerJoined,
                    step,
                    "completion oracle",
                )),
                _ => None,
            })
    }

    #[test]
    fn reduction_retains_the_only_termination_cause() {
        let session = SessionId(0);
        // Exercise the reducer's adversarial same-invariant predicate, not a
        // defective substitute process: even an oracle accepting every completion
        // instruction cannot admit a timeout on a deliberately live fixture.
        let causes = [
            (Fixture::GatedInput, vec![], Step::Cancel { session }),
            (
                Fixture::Termination {
                    behavior: Termination::Normal,
                },
                vec![],
                Step::Stop {
                    session,
                    grace_ms: None,
                },
            ),
            (
                Fixture::Termination {
                    behavior: Termination::Respond,
                },
                vec![],
                Step::Stop {
                    session,
                    grace_ms: None,
                },
            ),
            (
                Fixture::Termination {
                    behavior: Termination::Ignore,
                },
                vec![],
                Step::Stop {
                    session,
                    grace_ms: Some(50),
                },
            ),
            (
                Fixture::GatedInput,
                vec![
                    Step::ReleaseFixtureGate {
                        session,
                        gate: Gate::Input,
                    },
                    Step::DropInput { session },
                ],
                Step::ReleaseFixtureGate {
                    session,
                    gate: Gate::Exit,
                },
            ),
            (Fixture::GatedInput, vec![], Step::DropStream { session }),
            (
                Fixture::GatedInput,
                vec![],
                Step::StopActorOwner { session },
            ),
        ];
        for (fixture, prerequisites, cause) in causes {
            for check in [Check::Finished, Check::Complete, Check::Joined] {
                if matches!(cause, Step::DropStream { .. } | Step::StopActorOwner { .. })
                    && matches!(check, Check::Complete)
                {
                    continue;
                }
                let mut p = Program::new(71);
                let mode = if matches!(cause, Step::StopActorOwner { .. }) {
                    Mode::ActorPipe
                } else {
                    Mode::StreamPipe
                };
                p.spawn(session, mode, fixture.clone());
                p.ready(session);
                for step in &prerequisites {
                    p.push(step.clone());
                }
                let cause_index = p.case.steps.len();
                p.push(cause.clone());
                p.push(Step::DriveActors { budget: 1 });
                p.observe(session, check);
                let case = p.case;
                case.validate().unwrap();
                let signature = case.failure_signature(&completion_failure(&case).unwrap());
                let mut live = case.clone();
                live.steps.remove(cause_index);
                assert!(
                    live.validate().is_err(),
                    "completion without {cause:?} must be inadmissible"
                );
                live.steps.pop();
                live.validate()
                    .expect("a live fixture without a completion demand is valid");
                let (minimal, attempts) = shrink(&case, &signature, completion_failure);
                minimal.validate().unwrap();
                assert!(attempts > 0);
                assert!(
                    minimal.steps.len() < case.steps.len(),
                    "irrelevant work should still shrink"
                );
                assert_eq!(
                    minimal.failure_signature(&completion_failure(&minimal).unwrap()),
                    signature
                );
            }
        }
    }

    #[test]
    fn termination_signature_preserves_cause_when_another_cause_remains() {
        let session = SessionId(0);
        let mut p = Program::new(71);
        p.spawn(session, Mode::StreamPipe, Fixture::GatedInput);
        p.ready(session);
        p.release(session, Gate::Input);
        p.push(Step::DropInput { session });
        p.release(session, Gate::Exit);
        p.push(Step::Cancel { session });
        p.push(Step::DriveActors { budget: 1 });
        p.observe(session, Check::Finished);
        let original = p.case;
        original.validate().unwrap();
        let failure = completion_failure(&original).unwrap();
        let signature = original.failure_signature(&failure);
        let mut natural = original.clone();
        natural
            .steps
            .retain(|step| !matches!(step, Step::Cancel { .. }));
        natural.validate().unwrap();
        assert_ne!(
            natural.failure_signature(&completion_failure(&natural).unwrap()),
            signature
        );
        let (minimal, _) = shrink(&original, &signature, completion_failure);
        assert!(
            minimal
                .steps
                .iter()
                .any(|step| matches!(step, Step::Cancel { .. }))
        );
        assert!(minimal.steps.iter().any(|step| matches!(
            step,
            Step::ReleaseFixtureGate {
                gate: Gate::Exit,
                ..
            }
        )));
        assert!(minimal.steps.len() < original.steps.len());

        // A final replay is a new observation, not the result that admitted the
        // candidate. Changed step numbering/text is irrelevant; changed cause,
        // invariant, or success must not be called reproduction.
        let mut matching = completion_failure(&minimal).unwrap();
        matching.detail = "a different native diagnostic".into();
        assert_ne!(matching.step, failure.step);
        assert!(signature.reproduced(
            &minimal,
            &RunResult {
                failure: Some(matching),
                observations: vec![]
            }
        ));
        let alternate = RunResult {
            failure: completion_failure(&natural),
            observations: vec![],
        };
        assert!(!signature.reproduced(&natural, &alternate));
        assert!(alternate.failure.is_some());
        assert!(!signature.reproduced(
            &minimal,
            &RunResult {
                failure: None,
                observations: vec![]
            }
        ));
        assert!(!signature.reproduced(
            &minimal,
            &RunResult {
                failure: Some(Failure::new(
                    Invariant::FixtureReport,
                    0,
                    "readiness failed"
                )),
                observations: vec![],
            }
        ));
        assert_eq!(original.failure_signature(&failure), signature);
    }

    #[test]
    fn no_escalation_and_other_sessions_do_not_require_completion() {
        let session = SessionId(0);
        let mut p = Program::new(71);
        p.spawn(
            session,
            Mode::StreamPipe,
            Fixture::Termination {
                behavior: Termination::Ignore,
            },
        );
        p.ready(session);
        p.push(Step::Stop {
            session,
            grace_ms: None,
        });
        p.push(Step::Stop {
            session,
            grace_ms: Some(50),
        });
        p.observe(session, Check::Finished);
        assert!(
            p.case.validate().is_err(),
            "the first stop still forbids escalation"
        );
        p.case.steps.pop();
        p.push(Step::Cancel { session });
        p.observe(session, Check::Finished);
        p.spawn(SessionId(1), Mode::StreamPipe, Fixture::GatedInput);
        p.ready(SessionId(1));
        p.case.validate().unwrap();
        p.observe(SessionId(1), Check::Finished);
        assert!(
            p.case.validate().is_err(),
            "another session's cancellation is not a cause"
        );
        p.case.steps.pop();
        p.observe(session, Check::Joined);
        assert!(
            p.case.validate().is_err(),
            "joining requires every owned session to terminate"
        );
    }
}
