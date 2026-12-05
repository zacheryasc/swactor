use super::Phase;

/// Native facts are supplied by trusted owners after checking their source identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleEvent {
    Stop,
    SetupSettled {
        ready_verified: bool,
    },
    CleanupSettled {
        creators_settled: bool,
        absence_verified: bool,
    },
}

pub fn transition_phase(phase: Phase, event: LifecycleEvent) -> Phase {
    match (phase, event) {
        (
            Phase::Pending,
            LifecycleEvent::SetupSettled {
                ready_verified: true,
            },
        ) => Phase::Running,
        (
            Phase::Pending,
            LifecycleEvent::SetupSettled {
                ready_verified: false,
            },
        )
        | (Phase::Pending | Phase::Running, LifecycleEvent::Stop) => Phase::ShuttingDown,
        (
            Phase::ShuttingDown,
            LifecycleEvent::CleanupSettled {
                creators_settled: true,
                absence_verified: true,
            },
        ) => Phase::Terminated,
        _ => phase,
    }
}
