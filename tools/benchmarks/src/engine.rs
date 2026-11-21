//! Engine-owned task dispatch workloads.

use std::sync::mpsc::{Receiver, Sender, channel};

use swactor_engine::TaskSpawner;

use crate::{WorkUnits, Workload};

const DISPATCH_TASKS: usize = 4096;

pub enum EngineWorkload {
    /// Submit `DISPATCH_TASKS` trivial tasks through the engine capability and
    /// join every completion before the iteration ends.
    TaskDispatch { tasks: TaskSpawner },
}

pub struct DispatchState {
    tasks: TaskSpawner,
    done: Sender<()>,
    completed: Receiver<()>,
    count: usize,
}

impl Workload for EngineWorkload {
    type State = DispatchState;
    type Output = usize;

    fn name(&self) -> String {
        match self {
            Self::TaskDispatch { .. } => {
                format!("engine/task-dispatch/tasks-{DISPATCH_TASKS}")
            }
        }
    }

    fn setup(&self) -> Self::State {
        let Self::TaskDispatch { tasks } = self;
        let (done, completed) = channel();
        DispatchState {
            tasks: tasks.clone(),
            done,
            completed,
            count: DISPATCH_TASKS,
        }
    }

    fn execute(&self, state: &mut Self::State) -> Self::Output {
        for _ in 0..state.count {
            let done = state.done.clone();
            state.tasks.spawn(async move {
                let _ = done.send(());
            });
        }
        state.completed.iter().take(state.count).count()
    }

    fn verify(&self, _state: &Self::State, output: &Self::Output) {
        assert_eq!(*output, DISPATCH_TASKS);
    }

    fn units(&self) -> WorkUnits {
        WorkUnits::Operations(DISPATCH_TASKS as u64)
    }
}

pub fn workloads(tasks: TaskSpawner) -> Vec<EngineWorkload> {
    vec![EngineWorkload::TaskDispatch { tasks }]
}
