use celld_logic::{
    on_event, CasOutcome, Channel, Config, Effect, Event, Failure, ProofSource, RequestError,
    RestoreOutcome, Route, State, Timer,
};

fn make_resident_cell(cell: &str) -> State {
    let mut state = State::new("node-a", Config::default());

    let effects = on_event(
        &mut state,
        Event::Request {
            request: 1,
            cell: cell.to_string(),
        },
    );
    state.validate().unwrap();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("ReadOwner");

    let effects = on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 100,
            result: Ok(None),
        },
    );
    state.validate().unwrap();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::CasOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("CasOwner");

    let effects = on_event(
        &mut state,
        Event::OwnerCasCompleted {
            op,
            result: Ok(CasOutcome::Applied),
        },
    );
    state.validate().unwrap();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Restore");

    let effects = on_event(
        &mut state,
        Event::RestoreCompleted {
            op,
            result: Ok(RestoreOutcome {
                restored: false,
                alarm: None,
            }),
        },
    );
    state.validate().unwrap();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::StartRuntime { op, .. } => Some(*op),
            _ => None,
        })
        .expect("StartRuntime");

    let effects = on_event(
        &mut state,
        Event::RuntimeStarted {
            op,
            isolate: None,
            generation: 1,
            result: Ok(()),
        },
    );
    state.validate().unwrap();
    let op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Publish { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Publish");

    let effects = on_event(&mut state, Event::Published { op, result: Ok(()) });
    state.validate().unwrap();
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Complete {
            request: 1,
            result: Ok(Route::Local)
        }
    )));
    let _ = on_event(&mut state, Event::ActivityFinished { request: 1 });
    state.validate().unwrap();
    state
}

fn open_write_barrier(state: &mut State, cell: &str, request: u64, pos: u64) -> u64 {
    let effects = on_event(
        state,
        Event::Request {
            request,
            cell: cell.to_string(),
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::Complete {
            request: r,
            result: Ok(Route::Local)
        } if *r == request
    )));
    let effects = on_event(
        state,
        Event::Output {
            request,
            channel: Channel::Response,
            position: Some(pos),
            observed: None,
            epoch: None,
        },
    );
    state.validate().unwrap();
    effects
        .iter()
        .find_map(|e| match e {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .expect("AwaitDurable")
}

fn count_verify_ownership(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::VerifyOwnership { op, .. } => Some(*op),
            _ => None,
        })
        .collect()
}

fn released_ok(effects: &[Effect]) -> Vec<u64> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Release {
                request,
                result: Ok(()),
                ..
            } => Some(*request),
            _ => None,
        })
        .collect()
}

fn released_err(effects: &[Effect]) -> Vec<(u64, RequestError)> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Release {
                request,
                result: Err(err),
                ..
            } => Some((*request, *err)),
            _ => None,
        })
        .collect()
}

#[test]
fn fast_join_coalesces_bucket_verify_ownership() {
    let mut state = make_resident_cell("cell:a");
    let op1 = open_write_barrier(&mut state, "cell:a", 10, 1);
    let op2 = open_write_barrier(&mut state, "cell:a", 11, 2);
    let op3 = open_write_barrier(&mut state, "cell:a", 12, 3);

    // All three barriers rode the same batch covering position 3.
    let effects1 = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(3),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    let verify_ops = count_verify_ownership(&effects1);
    assert_eq!(verify_ops.len(), 1);
    let verify_op = verify_ops[0];

    // Barriers 2 and 3 fast-join with zero additional VerifyOwnership GETs.
    let effects2 = on_event(
        &mut state,
        Event::DurableReached {
            op: op2,
            result: Ok(3),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    assert!(count_verify_ownership(&effects2).is_empty());

    let effects3 = on_event(
        &mut state,
        Event::DurableReached {
            op: op3,
            result: Ok(3),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    assert!(count_verify_ownership(&effects3).is_empty());

    // Single OwnershipVerified settles all 3 outputs.
    let settled = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: verify_op,
            result: Ok(()),
        },
    );
    state.validate().unwrap();
    assert!(count_verify_ownership(&settled).is_empty());
    let mut acked = released_ok(&settled);
    acked.sort_unstable();
    assert_eq!(acked, vec![10, 11, 12]);
}

#[test]
fn later_upload_queues_for_wave2_preserving_linearizability() {
    let mut state = make_resident_cell("cell:a");
    let op1 = open_write_barrier(&mut state, "cell:a", 20, 1);
    let op2 = open_write_barrier(&mut state, "cell:a", 21, 2);
    let op3 = open_write_barrier(&mut state, "cell:a", 22, 4);

    // Wave 1 covers position 2 (barriers 20 and 21).
    let effects1 = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(2),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    let wave1_op = count_verify_ownership(&effects1)[0];

    let effects2 = on_event(
        &mut state,
        Event::DurableReached {
            op: op2,
            result: Ok(2),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    assert!(count_verify_ownership(&effects2).is_empty());

    // Barrier 22 uploaded in a later batch (position 4 > wave1 covered 2):
    // must NOT join Wave 1 and must queue for Wave 2 without launching while Wave 1 is in flight.
    let effects3 = on_event(
        &mut state,
        Event::DurableReached {
            op: op3,
            result: Ok(4),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();
    assert!(count_verify_ownership(&effects3).is_empty());

    // Wave 1 completes: releases 20 and 21, emits exactly one Wave 2 VerifyOwnership for 22.
    let wave1_done = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: wave1_op,
            result: Ok(()),
        },
    );
    state.validate().unwrap();
    let mut acked = released_ok(&wave1_done);
    acked.sort_unstable();
    assert_eq!(acked, vec![20, 21]);
    let wave2_ops = count_verify_ownership(&wave1_done);
    assert_eq!(wave2_ops.len(), 1);
    let wave2_op = wave2_ops[0];

    // Wave 2 completes: releases 22.
    let wave2_done = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: wave2_op,
            result: Ok(()),
        },
    );
    state.validate().unwrap();
    assert_eq!(released_ok(&wave2_done), vec![22]);
}

#[test]
fn failure_deadline_and_teardowns_maintain_invariants() {
    // 1. OwnershipVerified(Err) fails both in-flight and queued waves and resets cell.
    let mut state = make_resident_cell("cell:a");
    let op1 = open_write_barrier(&mut state, "cell:a", 30, 1);
    let op2 = open_write_barrier(&mut state, "cell:a", 31, 2);

    let e1 = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(1),
            source: ProofSource::Bucket,
        },
    );
    let verify_op = count_verify_ownership(&e1)[0];
    let _ = on_event(
        &mut state,
        Event::DurableReached {
            op: op2,
            result: Ok(2),
            source: ProofSource::Bucket,
        },
    );
    state.validate().unwrap();

    let failed = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: verify_op,
            result: Err(Failure::Definite),
        },
    );
    state.validate().unwrap();
    let errs = released_err(&failed);
    assert_eq!(
        errs,
        vec![
            (30, RequestError::DurabilityUnproven),
            (31, RequestError::DurabilityUnproven),
        ]
    );
    assert!(failed
        .iter()
        .any(|e| matches!(e, Effect::StopRuntime { .. })));

    // 2. Stale AwaitDurable deadline for a barrier already waiting on VerifyOwnership is a no-op;
    //    OperationDeadline expiry on verify_op settles failure cleanly.
    let mut state = make_resident_cell("cell:a");
    let op1 = open_write_barrier(&mut state, "cell:a", 40, 1);
    let e1 = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(1),
            source: ProofSource::Bucket,
        },
    );
    let verify_op = count_verify_ownership(&e1)[0];
    let stale_barrier_deadline = on_event(
        &mut state,
        Event::TimerFired {
            timer: Timer::OperationDeadline { op: op1 },
            now_ms: 9_000,
            now_mono_ms: 9_000,
        },
    );
    state.validate().unwrap();
    assert!(released_err(&stale_barrier_deadline).is_empty());
    assert!(!stale_barrier_deadline
        .iter()
        .any(|e| matches!(e, Effect::StopRuntime { .. })));

    let expired = on_event(
        &mut state,
        Event::TimerFired {
            timer: Timer::OperationDeadline { op: verify_op },
            now_ms: 10_000,
            now_mono_ms: 10_000,
        },
    );
    state.validate().unwrap();
    assert_eq!(
        released_err(&expired),
        vec![(40, RequestError::DurabilityUnproven)]
    );

    // 3. ReleaseAll (cancel_cell_outputs) and NodeFenced tear down coalesced groups cleanly.
    let mut state = make_resident_cell("cell:a");
    let op1 = open_write_barrier(&mut state, "cell:a", 50, 1);
    let e1 = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(1),
            source: ProofSource::Bucket,
        },
    );
    let verify_op = count_verify_ownership(&e1)[0];
    let drain_effects = on_event(&mut state, Event::ReleaseAll);
    state.validate().unwrap();
    assert_eq!(
        released_err(&drain_effects),
        vec![(50, RequestError::DurabilityUnproven)]
    );
    // Stale OwnershipVerified after teardown must be a harmless no-op.
    let stale = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: verify_op,
            result: Ok(()),
        },
    );
    state.validate().unwrap();
    assert!(stale.is_empty());

    let mut state = make_resident_cell("cell:b");
    let op1 = open_write_barrier(&mut state, "cell:b", 60, 1);
    let _ = on_event(
        &mut state,
        Event::DurableReached {
            op: op1,
            result: Ok(1),
            source: ProofSource::Bucket,
        },
    );
    let fenced = on_event(&mut state, Event::NodeFenced);
    state.validate().unwrap();
    assert_eq!(released_err(&fenced), vec![(60, RequestError::NodeFenced)]);
}
