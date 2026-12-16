use celld_logic::{
    cell::{cell_app, cell_class, valid_app_name},
    on_event, pressure::Load, CasOutcome, Config, Effect, Event, RequestId, RestoreOutcome, Route,
    State,
};

fn zero_load() -> Load {
    Load {
        resident_cells: 0,
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    }
}

fn activate_cell(state: &mut State, req: RequestId, cell: &str, generation: u64) {
    let effects = on_event(
        state,
        Event::Request {
            request: req,
            cell: cell.to_string(),
        },
    );
    let owner_read_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("ReadOwner");
    let effects = on_event(
        state,
        Event::OwnerRead {
            op: owner_read_op,
            now_ms: 100,
            result: Ok(None),
        },
    );
    let cas_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::CasOwner { op, .. } => Some(*op),
            _ => None,
        })
        .expect("CasOwner");
    let effects = on_event(
        state,
        Event::OwnerCasCompleted {
            op: cas_op,
            result: Ok(CasOutcome::Applied),
        },
    );
    let restore_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Restore { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Restore");
    let effects = on_event(
        state,
        Event::RestoreCompleted {
            op: restore_op,
            result: Ok(RestoreOutcome {
                restored: false,
                alarm: None,
            }),
        },
    );
    let start_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::StartRuntime { op, .. } => Some(*op),
            _ => None,
        })
        .expect("StartRuntime");
    let effects = on_event(
        state,
        Event::RuntimeStarted {
            op: start_op,
            isolate: None,
            generation,
            result: Ok(()),
        },
    );
    let pub_op = effects
        .iter()
        .find_map(|e| match e {
            Effect::Publish { op, .. } => Some(*op),
            _ => None,
        })
        .expect("Publish");
    let _ = on_event(
        state,
        Event::Published {
            op: pub_op,
            result: Ok(()),
        },
    );
    let _ = on_event(state, Event::ActivityFinished { request: req });
    state.validate().unwrap();
}

#[test]
fn cell_scope_app_parsing() {
    assert!(valid_app_name("voice-a"));
    assert!(valid_app_name("app_1"));
    assert!(!valid_app_name(""));
    assert!(!valid_app_name("bad.app"));
    assert!(!valid_app_name("bad:app"));
    assert!(!valid_app_name("BadCase"));

    assert_eq!(cell_app("voice-a.MediaCall:abc"), "voice-a");
    assert_eq!(cell_class("voice-a.MediaCall:abc"), "voice-a.MediaCall");
    assert_eq!(cell_app("__Workflow.voice-a:wf1"), "voice-a");
    assert_eq!(cell_app(".cron.voice-a:script"), "voice-a");
    assert_eq!(cell_app(".cron:script"), "");
    assert_eq!(cell_app("__D1Database:db1"), "");
    assert_eq!(cell_app("MediaCall:abc"), "");
}

#[test]
fn multi_app_generation_isolation() {
    let mut state = State::new(
        "node-1",
        Config {
            require_node_lease: false,
            ..Config::default()
        },
    );
    let cell_a = "voice-a.MediaCall:call-1";
    let cell_b = "billing-b.Invoice:inv-1";
    activate_cell(&mut state, 1, cell_a, 1);
    activate_cell(&mut state, 2, cell_b, 1);

    // Open a media session on App A's cell
    let effects = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: cell_a.to_string(),
            session: 10,
        },
    );
    assert!(effects.is_empty());

    // Deploying App B to generation 2 must ONLY swap App B's cell, never App A's.
    let effects = on_event(
        &mut state,
        Event::GenerationChanged {
            app: "billing-b".to_string(),
            generation: 2,
            max_age_ms: 0,
            media_max_age_ms: None,
            eager_classes: Vec::new(),
            now_mono_ms: 500,
        },
    );
    state.validate().unwrap();
    assert!(
        effects.iter().any(|e| matches!(e, Effect::StopRuntime { cell, .. } if cell == cell_b)),
        "app-b cell must swap to generation 2"
    );
    assert!(
        !effects.iter().any(|e| matches!(e, Effect::StopRuntime { cell, .. } | Effect::CancelCellActivity { cell, .. } if cell == cell_a)),
        "app-a cell must not be touched by app-b deployment"
    );
    assert!(!state.is_swap_deferred_for_media(cell_a));
    assert_eq!(state.app_generation("voice-a"), 0);
    assert_eq!(state.app_generation("billing-b"), 2);
}

#[test]
fn media_do_no_bye_deadlock_on_redeploy() {
    let mut state = State::new(
        "node-1",
        Config {
            require_node_lease: false,
            ..Config::default()
        },
    );
    let call_cell = "voice-a.MediaCall:call-42";
    activate_cell(&mut state, 1, call_cell, 1);

    // Active media session + raw UDP socket on the call DO
    assert!(on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: call_cell.to_string(),
            session: 100,
        }
    )
    .is_empty());
    assert!(on_event(
        &mut state,
        Event::UdpSocketOpened {
            cell: call_cell.to_string(),
            socket: 200,
        }
    )
    .is_empty());

    // App A redeploys with max_age_ms=60_000 and media_max_age_ms=None (wait for BYE).
    let effects = on_event(
        &mut state,
        Event::GenerationChanged {
            app: "voice-a".to_string(),
            generation: 2,
            max_age_ms: 60_000,
            media_max_age_ms: None,
            eager_classes: Vec::new(),
            now_mono_ms: 1_000,
        },
    );
    state.validate().unwrap();
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, Effect::CancelCellActivity { .. } | Effect::StopRuntime { .. })),
        "live call DO must not be cancelled or stopped on redeploy"
    );
    assert!(state.is_swap_deferred_for_media(call_cell));

    // Even well past 60s, live call DO is NOT force-killed and NOT quiesced.
    let effects = on_event(
        &mut state,
        Event::LoadSampled {
            load: zero_load(),
            now_mono_ms: 200_000,
        },
    );
    assert!(!effects
        .iter()
        .any(|e| matches!(e, Effect::CancelCellActivity { .. } | Effect::StopRuntime { .. })));

    // An in-dialog BYE request arrives -> MUST route immediately to the old runtime (not queue!).
    let bye_req: RequestId = 2;
    let effects = on_event(
        &mut state,
        Event::RequestAt {
            request: bye_req,
            cell: call_cell.to_string(),
            now_mono_ms: 200_010,
        },
    );
    assert!(
        effects.iter().any(|e| matches!(
            e,
            Effect::Complete { request, result: Ok(Route::Local) } if *request == bye_req
        )),
        "BYE must be delivered immediately instead of deadlocking behind quiescing"
    );

    // BYE handler closes media session and UDP socket, then finishes.
    let _ = on_event(
        &mut state,
        Event::MediaSessionClosed {
            cell: call_cell.to_string(),
            session: 100,
        },
    );
    let _ = on_event(
        &mut state,
        Event::UdpSocketClosed {
            cell: call_cell.to_string(),
            socket: 200,
        },
    );
    let effects = on_event(&mut state, Event::ActivityFinished { request: bye_req });
    state.validate().unwrap();

    // Immediately after call ends and BYE finishes, pump_swap swaps the cell cleanly!
    assert!(
        effects
            .iter()
            .any(|e| matches!(e, Effect::StopRuntime { cell, .. } if cell == call_cell)),
        "cell must swap to generation 2 as soon as media closes and BYE finishes"
    );
    assert!(!state.is_swap_deferred_for_media(call_cell));
}

#[test]
fn media_drain_max_age_force_cancel() {
    let mut state = State::new(
        "node-1",
        Config {
            require_node_lease: false,
            ..Config::default()
        },
    );
    let call_cell = "voice-a.MediaCall:call-99";
    activate_cell(&mut state, 1, call_cell, 1);

    let _ = on_event(
        &mut state,
        Event::MediaSessionOpened {
            cell: call_cell.to_string(),
            session: 10,
        },
    );
    let _ = on_event(
        &mut state,
        Event::UdpSocketOpened {
            cell: call_cell.to_string(),
            socket: 20,
        },
    );

    // Bounded media drain cap of 10s
    let _ = on_event(
        &mut state,
        Event::GenerationChanged {
            app: "voice-a".to_string(),
            generation: 2,
            max_age_ms: 1_000,
            media_max_age_ms: Some(10_000),
            eager_classes: Vec::new(),
            now_mono_ms: 1_000,
        },
    );
    assert!(state.is_swap_deferred_for_media(call_cell));

    // At 5s (< 10s), still deferred
    let effects = on_event(
        &mut state,
        Event::LoadSampled {
            load: zero_load(),
            now_mono_ms: 6_000,
        },
    );
    assert!(!effects
        .iter()
        .any(|e| matches!(e, Effect::CancelCellActivity { .. })));

    // At 10s elapsed (11_000), forced CancelCellActivity fires with both media_sessions & udp_sockets
    let effects = on_event(
        &mut state,
        Event::LoadSampled {
            load: zero_load(),
            now_mono_ms: 11_000,
        },
    );
    state.validate().unwrap();
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::CancelCellActivity {
            cell,
            media_sessions,
            udp_sockets,
            ..
        } if cell == call_cell && media_sessions == &vec![10] && udp_sockets == &vec![20]
    )));
}

#[test]
fn udp_socket_pins_cell_and_enforces_limit() {
    let mut state = State::new(
        "node-1",
        Config {
            max_udp_sockets: 2,
            require_node_lease: false,
            ..Config::default()
        },
    );
    let cell = "voice-a.UdpCall:u1";
    activate_cell(&mut state, 1, cell, 1);
    assert!(state.is_hibernatable(cell));

    assert!(on_event(
        &mut state,
        Event::UdpSocketOpened {
            cell: cell.to_string(),
            socket: 1,
        }
    )
    .is_empty());
    assert!(state.holds_udp_socket(cell, 1));
    assert!(state.is_active(cell));
    assert!(!state.is_hibernatable(cell));

    // Evict attempt must not evict while UDP socket is held
    let effects = on_event(&mut state, Event::Evict { cell: cell.to_string() });
    assert!(!effects
        .iter()
        .any(|e| matches!(e, Effect::EnsureDurable { .. } | Effect::StopRuntime { .. })));

    assert!(on_event(
        &mut state,
        Event::UdpSocketOpened {
            cell: cell.to_string(),
            socket: 2,
        }
    )
    .is_empty());
    assert_eq!(state.udp_socket_count(cell), 2);

    // 3rd UDP socket exceeds max_udp_sockets=2 -> CloseUdpSocket
    let effects = on_event(
        &mut state,
        Event::UdpSocketOpened {
            cell: cell.to_string(),
            socket: 3,
        },
    );
    assert!(effects.iter().any(|e| matches!(
        e,
        Effect::CloseUdpSocket { cell: c, socket: 3 } if c == cell
    )));
    assert!(!state.holds_udp_socket(cell, 3));

    // Closing both sockets makes cell hibernatable again
    let _ = on_event(
        &mut state,
        Event::UdpSocketClosed {
            cell: cell.to_string(),
            socket: 1,
        },
    );
    let _ = on_event(
        &mut state,
        Event::UdpSocketClosed {
            cell: cell.to_string(),
            socket: 2,
        },
    );
    assert!(!state.is_active(cell));
    assert!(state.is_hibernatable(cell));
    state.validate().unwrap();
}
