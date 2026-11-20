use super::*;

fn old_close_program() -> Case {
    let claim = Claim {
        actor: 0,
        owner: 0,
        generation: 7,
        tamper: None,
    };
    let frame = FrameId {
        producer: 3,
        slot: 0,
        kind: FrameKind::Claims,
        to: 1,
    };
    let operations = vec![
        Op::NewCallback {
            callback: 0,
            kind: CallbackKind::Watch,
        },
        Op::WatchRoutes { at: 1, callback: 0 },
        Op::RegisterClaim { at: 0, claim },
        Op::SyncTo {
            at: 0,
            peer: 1,
            service: Service::Directory,
        },
        Op::DeliverFrame { frame },
        Op::Connect { peer: 0 },
        Op::Disconnect { connection: 5 },
        Op::Connect { peer: 0 },
        Op::DeliverMembership {
            at: 1,
            observer: Service::Directory,
            event: 7,
        },
        Op::SetRelay {
            at: 0,
            value: Some(1),
        },
        Op::StepActors { at: 1, budget: 3 },
        Op::DeliverMembership {
            at: 1,
            observer: Service::Directory,
            event: 6,
        },
        Op::Resolve { at: 1, actor: 0 },
        Op::Observe { at: 1 },
        Op::DropCallback { callback: 0 },
        Op::SetNodeName { at: 0, value: 2 },
        Op::Observe { at: 0 },
    ];
    Case {
        instructions: operations
            .into_iter()
            .enumerate()
            .map(|(id, op)| Instruction { id: id as Id, op })
            .collect(),
    }
}

fn inconsistent_old_close(case: &Case) -> Result<(), crate::Failure> {
    let mut observation = case.execute()?;
    let mut model = Model::new();
    for instruction in &case.instructions {
        let stale_observer = if let Op::DeliverMembership {
            at,
            observer: Service::Directory,
            event,
        } = &instruction.op
        {
            let event = model.events[event];
            let current = model.nodes[*at as usize]
                .versions
                .get(&(Service::Directory, event.peer));
            (event.dead && current.is_some_and(|current| current.0 > event.generation))
                .then_some(*at)
        } else {
            None
        };
        model.apply(instruction).unwrap();
        if let Some(at) = stale_observer {
            let expected = model.snapshot(at);
            if let Some(actor) = expected.routes.iter().position(Option::is_some) {
                let actual = observation
                    .checkpoints
                    .iter_mut()
                    .find(|point| point.instruction == instruction.id)
                    .unwrap()
                    .state
                    .iter_mut()
                    .find(|state| state.at == at)
                    .unwrap();
                // Mutate only the recorded history, never the product or model:
                // this is the plausible regression "old close evicts new route".
                actual.routes[actor] = None;
                let result = check_snapshot(&expected, actual);
                return result.map_err(|error| error.with_observation(&observation));
            }
        }
    }
    Ok(())
}

#[test]
fn route_use_history_is_rejected_when_destination_is_corrupted() {
    let claim = Claim {
        actor: 0,
        owner: 0,
        generation: 1,
        tamper: None,
    };
    let operations = vec![
        Op::Connect { peer: 0 },
        Op::DeliverMembership {
            at: 1,
            observer: Service::Directory,
            event: 0,
        },
        Op::RegisterClaim { at: 1, claim },
        Op::SendApplication {
            at: 1,
            actor: 0,
            payload: 7,
        },
    ];
    let case = Case {
        instructions: operations
            .into_iter()
            .enumerate()
            .map(|(id, op)| Instruction { id: id as Id, op })
            .collect(),
    };
    case.validate().unwrap();
    let mut observation = case.execute().unwrap();
    case.check_applications(&observation).unwrap();
    let app = observation
        .applications
        .first_mut()
        .expect("published route produced an application frame");
    app.host = if app.host == 0 { 1 } else { 0 };
    let failure = case.check_applications(&observation).unwrap_err();
    assert_eq!(failure.invariant, "event.route_use");
    let saved = crate::SavedCase {
        schema_version: 1,
        generator_version: 1,
        seed: 0,
        program: crate::Program::Event(case.clone()),
    };
    let minimized = crate::minimize(&saved, &failure, |candidate| {
        let crate::Program::Event(case) = &candidate.program else {
            panic!("event shrink changed language")
        };
        let mut observation = case.execute()?;
        if let Some(app) = observation.applications.first_mut() {
            app.host = if app.host == 0 { 1 } else { 0 };
        }
        case.check_applications(&observation)
    });
    let crate::Program::Event(reduced) = minimized.program else {
        panic!("event shrink changed language")
    };
    reduced.validate().unwrap();
    assert!(reduced.instructions.len() < case.instructions.len());
}

#[test]
fn old_close_observation_is_rejected_and_minimized_with_dependencies() {
    let case = old_close_program();
    case.validate().unwrap();
    let encoded = serde_json::to_vec(&case).unwrap();
    let replay: Case = serde_json::from_slice(&encoded).unwrap();
    let failure = inconsistent_old_close(&replay).unwrap_err();
    assert_eq!(failure.invariant, "event.published_routes");
    assert!(failure.observation.is_some());
    let saved = crate::SavedCase {
        schema_version: 1,
        generator_version: 1,
        seed: 0,
        program: crate::Program::Event(replay),
    };
    let minimized = crate::minimize(&saved, &failure, |candidate| {
        let crate::Program::Event(case) = &candidate.program else {
            panic!("event shrink changed language")
        };
        inconsistent_old_close(case)
    });
    let crate::Program::Event(reduced) = minimized.program else {
        panic!("event shrink changed language")
    };
    reduced.validate().unwrap();
    assert!(reduced.instructions.len() < case.instructions.len());
    assert_eq!(
        inconsistent_old_close(&reduced).unwrap_err().invariant,
        failure.invariant
    );
    // Each dependency class is checked independently, not inferred from a
    // successful execution or an arbitrary minimum trace length.
    for prerequisite in [0, 3, 5] {
        let mut invalid = case.clone();
        invalid
            .instructions
            .retain(|instruction| instruction.id != prerequisite);
        assert!(
            invalid.validate().is_err(),
            "removed prerequisite {prerequisite} remained valid"
        );
    }
}
