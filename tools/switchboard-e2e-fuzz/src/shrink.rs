use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use crate::case::*;
use crate::generate::validate;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CandidateResult {
    Reproduced,
    Passed,
    DifferentFailure,
    Invalid,
    CleanupFailed,
    DiagnosticBudget,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CandidateOutcome {
    pub ordinal: usize,
    pub cases: usize,
    pub steps: usize,
    pub execution: Option<usize>,
    pub result: CandidateResult,
    pub failure: Option<Failure>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShrinkReport {
    pub original: Plan,
    pub best: Plan,
    /// Reproduction callback invocations; invalid candidates do not count.
    pub attempts: usize,
    pub reproduced: usize,
    pub outcomes: Vec<CandidateOutcome>,
    pub time_exhausted: bool,
    pub attempts_exhausted: bool,
    pub candidates_exhausted: bool,
    pub cleanup_failed: bool,
}

struct Reduction<F> {
    report: ShrinkReport,
    signature: Failure,
    reproduce: F,
    started: Instant,
    budget: Duration,
    max_attempts: usize,
    examined: usize,
}

impl<F: FnMut(&Plan) -> Result<(), Failure>> Reduction<F> {
    fn available(&mut self) -> bool {
        self.report.time_exhausted = self.started.elapsed() >= self.budget;
        self.report.attempts_exhausted = self.report.attempts >= self.max_attempts;
        self.report.candidates_exhausted = self.examined >= 100_000;
        !self.report.time_exhausted
            && !self.report.attempts_exhausted
            && !self.report.cleanup_failed
            && !self.report.candidates_exhausted
    }

    fn candidate(&mut self, candidate: Plan) -> bool {
        if !self.available() {
            return false;
        }
        self.examined += 1;
        let mut outcome = CandidateOutcome {
            ordinal: self.examined,
            cases: candidate.cases.len(),
            steps: candidate.cases.iter().map(|case| case.steps.len()).sum(),
            result: CandidateResult::Invalid,
            failure: None,
            execution: None,
        };
        if let Err(failure) = validate(&candidate) {
            outcome.failure = Some(failure);
            self.report.outcomes.push(outcome);
            return false;
        }
        // A race may fail to reproduce once. Record each real attempt; neither a
        // different invariant nor a timeout is accepted as the requested failure.
        for _ in 0..3 {
            if !self.available() {
                break;
            }
            self.report.attempts += 1;
            let mut attempt = outcome.clone();
            attempt.execution = Some(self.report.attempts);
            let mut diagnostic_exhausted = false;
            let accepted = match (self.reproduce)(&candidate) {
                Ok(()) => {
                    attempt.result = CandidateResult::Passed;
                    false
                }
                Err(failure) => {
                    diagnostic_exhausted = failure.class == FailureClass::Deadline
                        && failure.invariant == "diagnostic-budget"
                        && failure.role == "shrink";
                    let cleanup =
                        failure.role == "cleanup" || failure.invariant.starts_with("cleanup.");
                    let matched = !cleanup
                        && !diagnostic_exhausted
                        && self.signature.same_signature(&failure);
                    attempt.result = if diagnostic_exhausted {
                        CandidateResult::DiagnosticBudget
                    } else if cleanup {
                        CandidateResult::CleanupFailed
                    } else if matched {
                        CandidateResult::Reproduced
                    } else {
                        CandidateResult::DifferentFailure
                    };
                    attempt.failure = Some(failure);
                    if cleanup {
                        self.report.cleanup_failed = true;
                    }
                    if matched {
                        self.report.reproduced += 1;
                    }
                    matched
                }
            };
            self.report.outcomes.push(attempt);
            if diagnostic_exhausted {
                self.report.time_exhausted = true;
                // Preserve exhaustion even when wall time remains but is insufficient
                // for a full independently supervised candidate plus cleanup.
                self.budget = Duration::ZERO;
                break;
            }
            if accepted {
                self.report.best = candidate;
                return true;
            }
        }
        false
    }
}

/// Every callback must execute in a fresh independently supervised fixture and return
/// cleanup failures (role `cleanup`) before another candidate can run. The diagnostic
/// allowance is separate from each candidate's workload/cleanup deadlines. A synchronous
/// callback cannot be interrupted here: the caller's supervisor enforces its own deadline.
pub fn shrink<F>(
    original: &Plan,
    signature: &Failure,
    max_attempts: usize,
    budget: Duration,
    reproduce: F,
) -> Result<ShrinkReport, Failure>
where
    F: FnMut(&Plan) -> Result<(), Failure>,
{
    validate(original)?;
    if max_attempts > 10_000 || budget > Duration::from_secs(86_400) {
        return Err(Failure::new(
            FailureClass::Harness,
            "shrink-budget",
            "model",
            "diagnostic allowance exceeds 10000 attempts or one day",
        ));
    }
    let mut reduction = Reduction {
        report: ShrinkReport {
            original: original.clone(),
            best: original.clone(),
            attempts: 0,
            reproduced: 0,
            outcomes: Vec::new(),
            time_exhausted: false,
            attempts_exhausted: false,
            candidates_exhausted: false,
            cleanup_failed: false,
        },
        signature: signature.clone(),
        reproduce,
        started: Instant::now(),
        budget,
        max_attempts,
        examined: 0,
    };
    // A different failure from the original is not evidence that any reduction works.
    if !reduction.candidate(original.clone()) {
        return Ok(reduction.report);
    }

    let mut width = reduction.report.best.cases.len().div_ceil(2);
    while width > 0 && reduction.available() {
        let mut start = 0;
        while start < reduction.report.best.cases.len() && reduction.available() {
            let end = (start + width).min(reduction.report.best.cases.len());
            let candidate = remove_cases(&reduction.report.best, start, end);
            if !reduction.candidate(candidate) {
                start += width;
            }
        }
        width /= 2;
    }
    let mut case_index = 0;
    while case_index < reduction.report.best.cases.len() && reduction.available() {
        let mut width = reduction.report.best.cases[case_index]
            .steps
            .len()
            .div_ceil(2);
        while width > 0 && reduction.available() {
            let mut start = 0;
            while start < reduction.report.best.cases[case_index].steps.len()
                && reduction.available()
            {
                let end = (start + width).min(reduction.report.best.cases[case_index].steps.len());
                let candidate = remove_steps(&reduction.report.best, case_index, start, end);
                if !reduction.candidate(candidate) {
                    start += width;
                }
            }
            width /= 2;
        }
        case_index += 1;
    }
    // Unused declarations are safe to remove only if the full model admits their absence.
    for case_index in 0..reduction.report.best.cases.len() {
        let nodes: Vec<_> = reduction.report.best.cases[case_index]
            .nodes
            .iter()
            .map(|node| node.id)
            .collect();
        for node in nodes.into_iter().filter(|node| *node != 0) {
            if !reduction.available() {
                break;
            }
            let mut candidate = reduction.report.best.clone();
            for case in &mut candidate.cases {
                case.nodes.retain(|declared| declared.id != node);
                case.baseline_nodes.remove(&node);
            }
            reduction.candidate(candidate);
        }
    }
    for case_index in 0..reduction.report.best.cases.len() {
        for step_index in 0..reduction.report.best.cases[case_index].steps.len() {
            if !reduction.available() {
                break;
            }
            let action = reduction.report.best.cases[case_index].steps[step_index]
                .action
                .clone();
            if let Action::Send {
                session,
                recipe,
                chunk,
            } = action
            {
                for smaller in descending_halves(chunk, 1) {
                    if !reduction.available() {
                        break;
                    }
                    let mut candidate = reduction.report.best.clone();
                    if let Action::Send { chunk, .. } =
                        &mut candidate.cases[case_index].steps[step_index].action
                    {
                        *chunk = smaller;
                    }
                    reduction.candidate(candidate);
                }
                match recipe {
                    Recipe::Binary { length, .. } => {
                        for smaller in descending_halves(length, 0) {
                            if !reduction.available() {
                                break;
                            }
                            let mut candidate = reduction.report.best.clone();
                            if let Action::Send {
                                recipe: Recipe::Binary { length, .. },
                                ..
                            } = &mut candidate.cases[case_index].steps[step_index].action
                            {
                                *length = smaller;
                            }
                            // The independent exact-byte oracle must describe the reduced
                            // workload, rather than manufacturing an output-mismatch failure.
                            let retained = candidate.retains_fixture();
                            let count = if retained {
                                candidate.cases.len() - case_index
                            } else {
                                1
                            };
                            for case in candidate.cases.iter_mut().skip(case_index).take(count) {
                                for step in &mut case.steps {
                                    if let Action::Expect {
                                        session: target,
                                        stdout,
                                        stderr,
                                        ..
                                    } = &mut step.action
                                        && *target == session
                                    {
                                        for expected in [stdout, stderr] {
                                            if let Expected::Pattern { length, .. } = expected {
                                                *length = smaller;
                                            }
                                        }
                                    }
                                }
                            }
                            reduction.candidate(candidate);
                        }
                    }
                    Recipe::Quiet { seconds, .. } => {
                        for smaller in descending_halves(seconds as usize, 0) {
                            if !reduction.available() {
                                break;
                            }
                            let mut candidate = reduction.report.best.clone();
                            if let Action::Send {
                                recipe: Recipe::Quiet { seconds, .. },
                                ..
                            } = &mut candidate.cases[case_index].steps[step_index].action
                            {
                                *seconds = smaller as u32;
                            }
                            reduction.candidate(candidate);
                        }
                    }
                    // Release text is input to a read, not a marker/output oracle.
                    Recipe::Release { text, .. } => {
                        for smaller in descending_halves(text.len(), 0) {
                            if !text.is_char_boundary(smaller) || !reduction.available() {
                                continue;
                            }
                            let mut candidate = reduction.report.best.clone();
                            if let Action::Send {
                                recipe: Recipe::Release { text, .. },
                                ..
                            } = &mut candidate.cases[case_index].steps[step_index].action
                            {
                                text.truncate(smaller);
                            }
                            reduction.candidate(candidate);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    reduction.available();
    Ok(reduction.report)
}

fn descending_halves(value: usize, minimum: usize) -> Vec<usize> {
    let mut values = Vec::new();
    let mut next = value;
    while next > minimum {
        next = (next / 2).max(minimum);
        values.push(next);
    }
    values
}

fn remove_steps(original: &Plan, case: usize, start: usize, end: usize) -> Plan {
    let mut candidate = original.clone();
    candidate.cases[case].steps.drain(start..end);
    // `requires` denotes a hard prerequisite, not just list order. Never splice
    // through a removed execution marker or state producer. Admission rejects
    // consumers that still depend on the removed history.
    candidate
}

fn remove_cases(original: &Plan, start: usize, end: usize) -> Plan {
    let mut candidate = original.clone();
    candidate.cases.drain(start..end);
    candidate
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generate::plan;

    fn signature() -> Failure {
        Failure::new(
            FailureClass::Product,
            "exact-stream",
            "member",
            "binary mismatch",
        )
    }

    #[test]
    fn wrong_failure_does_not_replace_original() {
        let original = plan(5, 2, Profile::Generated, Lane::Linux).unwrap();
        let mut calls = 0;
        let report = shrink(&original, &signature(), 12, Duration::from_secs(2), |_| {
            calls += 1;
            if calls == 1 {
                Err(signature())
            } else {
                Err(Failure::new(
                    FailureClass::Deadline,
                    "exact-stream",
                    "member",
                    "no output",
                ))
            }
        })
        .unwrap();
        assert_eq!(report.best, original);
        assert_eq!(report.reproduced, 1);
        assert!(
            report
                .outcomes
                .iter()
                .any(|outcome| matches!(outcome.result, CandidateResult::DifferentFailure))
        );
    }

    #[test]
    fn reduction_keeps_original_and_reproduces_only_valid_candidates() {
        let original = plan(9, 3, Profile::Generated, Lane::Linux).unwrap();
        let report = shrink(
            &original,
            &signature(),
            24,
            Duration::from_secs(3),
            |candidate| {
                assert!(validate(candidate).is_ok());
                Err(signature())
            },
        )
        .unwrap();
        assert_eq!(report.original, original);
        assert!(report.best.cases.len() < original.cases.len());
        assert!(report.attempts <= 24);
        assert_eq!(report.reproduced, report.attempts);
    }

    #[test]
    fn cleanup_failure_stops_candidate_reuse() {
        let original = plan(1, 2, Profile::Generated, Lane::Linux).unwrap();
        let mut calls = 0;
        let report = shrink(&original, &signature(), 100, Duration::from_secs(2), |_| {
            calls += 1;
            if calls == 1 {
                Err(signature())
            } else {
                Err(Failure::new(
                    FailureClass::Product,
                    "cleanup.orphan",
                    "cleanup",
                    "remaining process",
                ))
            }
        })
        .unwrap();
        assert!(report.cleanup_failed);
        assert_eq!(report.attempts, 2);
        assert_eq!(report.best, original);
    }

    #[test]
    fn zero_diagnostic_budget_never_launches_a_candidate() {
        let original = plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        let report = shrink(&original, &signature(), 10, Duration::ZERO, |_| {
            panic!("no allowance")
        })
        .unwrap();
        assert_eq!(report.attempts, 0);
        assert!(report.time_exhausted);
    }

    #[test]
    fn retained_prefix_cannot_be_removed_as_an_independent_case() {
        let original = plan(7, 3, Profile::Soak, Lane::Linux).unwrap();
        let candidate = remove_cases(&original, 0, 1);
        assert!(validate(&candidate).is_err());
    }

    #[test]
    fn causal_role_and_invariant_are_not_interchangeable() {
        let original = plan(5, 2, Profile::Generated, Lane::Linux).unwrap();
        for wrong in [
            Failure::new(
                FailureClass::Product,
                "exact-stream",
                "operator",
                "wrong causal role",
            ),
            Failure::new(
                FailureClass::Product,
                "shell-exit",
                "member",
                "wrong invariant",
            ),
        ] {
            let mut first = true;
            let report = shrink(&original, &signature(), 4, Duration::from_secs(2), |_| {
                if std::mem::take(&mut first) {
                    Err(signature())
                } else {
                    Err(wrong.clone())
                }
            })
            .unwrap();
            assert_eq!(report.best, original);
            assert_eq!(report.reproduced, 1);
        }
    }

    #[test]
    fn diagnostic_supervisor_budget_stops_without_retries() {
        let original = plan(1, 2, Profile::Generated, Lane::Linux).unwrap();
        let report = shrink(&original, &signature(), 10, Duration::from_secs(30), |_| {
            Err(Failure::new(
                FailureClass::Deadline,
                "diagnostic-budget",
                "shrink",
                "not enough time for workload and cleanup",
            ))
        })
        .unwrap();
        assert_eq!(report.attempts, 1);
        assert_eq!(report.reproduced, 0);
        assert!(report.time_exhausted);
        assert!(matches!(
            report.outcomes[0].result,
            CandidateResult::DiagnosticBudget
        ));
    }

    #[test]
    fn intermittent_reproduction_records_every_attempt() {
        let original = plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        let mut calls = 0;
        let report = shrink(&original, &signature(), 2, Duration::from_secs(2), |_| {
            calls += 1;
            if calls == 1 { Ok(()) } else { Err(signature()) }
        })
        .unwrap();
        assert_eq!(report.attempts, 2);
        assert_eq!(report.reproduced, 1);
        assert!(matches!(report.outcomes[0].result, CandidateResult::Passed));
        assert!(matches!(
            report.outcomes[1].result,
            CandidateResult::Reproduced
        ));
    }

    #[test]
    fn step_reduction_does_not_splice_away_an_execution_barrier() {
        let original = plan(1, 1, Profile::Generated, Lane::Linux).unwrap();
        let marker = original.cases[0]
            .steps
            .iter()
            .position(|step| matches!(step.action, Action::Observe { .. }))
            .unwrap();
        let reduced = remove_steps(&original, 0, marker, marker + 1);
        assert!(validate(&reduced).is_err());
    }
}
