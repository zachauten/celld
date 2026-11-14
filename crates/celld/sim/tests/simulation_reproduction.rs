// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Simulation Reproduction & Conformance Suite.
//
// Implements deterministic simulation tests described in
// https://celld.dev/docs/engineering/deterministic-simulation-testing/

use crate::actor::{AppHandle, DrainPinRegistry, Message};
use crate::bucket::{Bucket, StorageBackend};
use crate::conformance_sim_cell_host::SimCellHost;
use crate::conformance_sim_store::{SimStorageFault, SimStore, SplitPhaseStage};
use crate::engine_api::HttpResponse;
use crate::peer_auth::PeerAuth;
use crate::sim::oracle::{
    ActorSafetyOracle, AlarmWakeEntryOracle, InvariantChecker, InvariantViolation,
    LinearizableDurabilityOracle, SingleWriterOracle,
};
use crate::sim::world::Simulation;
use crate::wake::WakeFlusher;
use celld_logic::wake::{entry_key, AlarmSnapshot, AlarmSource, PublicationId};
use object_store::path::Path;
use object_store::ObjectStore;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

#[test]
fn test_simulation_event_loop_deterministic() {
    let mut sim1 = Simulation::new(42);
    let mut sim2 = Simulation::new(42);

    let state1 = Arc::new(AtomicU64::new(1));
    let state2 = Arc::new(AtomicU64::new(1));

    let s1 = state1.clone();
    sim1.schedule_action("action_a", move |_| {
        let cur = s1.load(Ordering::SeqCst);
        s1.store(cur.wrapping_mul(3).wrapping_add(7), Ordering::SeqCst);
        Ok(())
    });
    let s1 = state1.clone();
    sim1.schedule_action("action_b", move |_| {
        let cur = s1.load(Ordering::SeqCst);
        s1.store(cur.wrapping_mul(5).wrapping_add(2), Ordering::SeqCst);
        Ok(())
    });
    let s1 = state1.clone();
    sim1.schedule_action("action_c", move |_| {
        let cur = s1.load(Ordering::SeqCst);
        s1.store(cur ^ 0xdead_beef, Ordering::SeqCst);
        Ok(())
    });

    let s2 = state2.clone();
    sim2.schedule_action("action_a", move |_| {
        let cur = s2.load(Ordering::SeqCst);
        s2.store(cur.wrapping_mul(3).wrapping_add(7), Ordering::SeqCst);
        Ok(())
    });
    let s2 = state2.clone();
    sim2.schedule_action("action_b", move |_| {
        let cur = s2.load(Ordering::SeqCst);
        s2.store(cur.wrapping_mul(5).wrapping_add(2), Ordering::SeqCst);
        Ok(())
    });
    let s2 = state2.clone();
    sim2.schedule_action("action_c", move |_| {
        let cur = s2.load(Ordering::SeqCst);
        s2.store(cur ^ 0xdead_beef, Ordering::SeqCst);
        Ok(())
    });

    sim1.run_simulation().expect("sim1 failed");
    sim2.run_simulation().expect("sim2 failed");

    // Non-commutative actions under identical seeds must execute in the exact same order
    assert_eq!(sim1.execution_trace, sim2.execution_trace);
    assert_eq!(
        state1.load(Ordering::SeqCst),
        state2.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn test_split_phase_storage_interleaving() {
    let mut sim = Simulation::new(12345);
    let durability_oracle = Arc::new(LinearizableDurabilityOracle::new());
    sim = sim.with_oracle(Box::new(durability_oracle.clone()));

    let store = sim.store.clone();
    store.set_split_phase(true);

    let path = Path::from("cells/cell-1/ltx/00000001.ltx");
    let payload = bytes::Bytes::from_static(b"LTX_TRANSACTION_DATA_V1");

    // Stage 1: Celld begins writing an LTX chunk to cloud storage
    // In split-phase mode, store.put enters Stage 1 (Received) and awaits delivery
    let s = store.clone();
    let p = path.clone();
    let write_handle = tokio::spawn(async move {
        s.put(&p, payload.into()).await
    });

    // Allow spawned task to run up to the await point
    tokio::task::yield_now().await;

    // Verify operation is enqueued in Stage 1: Received
    let pending = store.pending_operations();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].stage, SplitPhaseStage::Received);
    assert_eq!(pending[0].path, path);
    let op_id = pending[0].id;

    // Caller is suspended in-flight (has NOT finished)
    assert!(!write_handle.is_finished(), "store.put must be suspended in split-phase Stage 1");

    // Concurrent simulation tasks can interleave while the storage write is in-flight
    let concurrent_task_ran = Arc::new(AtomicBool::new(false));
    let task_flag = concurrent_task_ran.clone();
    sim.schedule_action("concurrent_background_task", move |s| {
        s.advance_time(15);
        task_flag.store(true, Ordering::SeqCst);
        Ok(())
    });

    sim.step().unwrap();
    assert!(concurrent_task_ran.load(Ordering::SeqCst));

    // Stage 2: Cloud storage commits the write to durable media
    store.commit_op(op_id).await.unwrap();

    // Verify stage is Committed
    let pending = store.pending_operations();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].stage, SplitPhaseStage::Committed);

    // Write handle is STILL suspended! Storage committed, but receipt is still in flight on network
    assert!(!write_handle.is_finished(), "store.put must remain suspended until Stage 3 delivery");

    // Update current storage position in durability oracle
    durability_oracle.update_current_position("cell-1", 1);

    // Stage 3: Storage delivers receipt to celld -> celld acknowledges write to client
    store.deliver_op(op_id).await.unwrap();

    // Now the caller completes
    let put_res = write_handle.await.unwrap().expect("store.put should succeed");
    assert!(put_res.e_tag.is_some());

    durability_oracle.record_ack("cell-1", 1);

    // Invariant check: acknowledged write is strictly durable
    sim.check_invariants().expect("durability invariant held");
}

#[tokio::test]
async fn test_split_phase_fault_injection() {
    let store = SimStore::new();
    let path = Path::from("cells/cell-1/state.json");

    // Fault 1: PreconditionFailed (concurrency conflict)
    store.set_fault(SimStorageFault::PreconditionFailed);
    let err = store.put(&path, bytes::Bytes::from("test").into()).await.unwrap_err();
    assert!(matches!(err, object_store::Error::Precondition { .. }));

    // Fault 2: TooManyRequests (429 backpressure)
    store.set_fault(SimStorageFault::TooManyRequests);
    let err = store.put(&path, bytes::Bytes::from("test").into()).await.unwrap_err();
    assert!(err.to_string().contains("TooManyRequests"));

    // Fault 3: DroppedRequest
    store.set_fault(SimStorageFault::DroppedRequest);
    let err = store.put(&path, bytes::Bytes::from("test").into()).await.unwrap_err();
    assert!(err.to_string().contains("dropped"));

    // Fault 4: Ambiguous write (storage commits, but delivery fails)
    store.set_fault(SimStorageFault::AmbiguousWrite);
    let err = store.put(&path, bytes::Bytes::from("committed_data").into()).await.unwrap_err();
    assert!(err.to_string().contains("ambiguous write delivery timeout"));

    // Verify backing storage DID commit despite delivery error
    store.set_fault(SimStorageFault::None);
    let meta = store.head(&path).await.expect("storage should have committed the ambiguous write");
    assert!(meta.size > 0);
}

#[tokio::test]
async fn test_alarm_race_with_real_wake_flusher_and_tooth() {
    // Realistic reproduction of the alarm race described in
    // https://celld.dev/docs/engineering/deterministic-simulation-testing/
    // using real Bucket and WakeFlusher:
    //
    // 1. Cell sets alarm for 10:00 (600_000 ms).
    // 2. At 9:59 (599_000 ms), cell updates alarm to 10:05 (605_000 ms).
    //    Write to 10:05 succeeds; cleanup write deleting 10:00 alarm is delayed in network.
    // 3. At 10:01 (601_000 ms), cell sets alarm for 10:00 again.
    // 4. Delayed delete arrives at cloud storage.
    //
    // PART A: With reuse_publication_identity_for_tooth(), sequence 1 is reused.
    // The delayed delete destroys the active re-armed 10:00 alarm!
    {
        let store = Arc::new(SimStore::new());
        let bucket = Bucket::with_stores(
            store.clone(),
            store.clone(),
            StorageBackend::S3,
            "test-bucket".to_string(),
            "".to_string(),
        );
        let flusher = WakeFlusher::new();
        flusher.reuse_publication_identity_for_tooth();

        let cell = "cell-alpha";

        // Step 1: Arm 10:00 (600_000 ms), sequence 1
        let alarm1 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 1 },
                position: 1,
            },
        );
        flusher.publish(&bucket, cell, alarm1).await.unwrap();

        let key_10_00_seq1 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 1 });
        assert!(bucket.get(&key_10_00_seq1).await.unwrap().is_some(), "10:00 alarm must be published");

        // Step 2: Update alarm to 10:05 (605_000 ms)
        let alarm2 = AlarmSnapshot::committed(
            Some(605_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 2 },
                position: 2,
            },
        );
        flusher.publish(&bucket, cell, alarm2).await.unwrap();

        // The delayed cleanup delete for 10:00 (key_10_00_seq1) is held in flight...
        let delayed_delete_key = key_10_00_seq1.clone();

        // Step 3: Re-arm 10:00 (600_000 ms) again
        let alarm3 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 3 },
                position: 3,
            },
        );
        flusher.publish(&bucket, cell, alarm3).await.unwrap();

        // Because reuse_publication_identity_for_tooth was enabled, publish reused sequence 1!
        // So the active 10:00 alarm was published at key_10_00_seq1.
        assert!(bucket.get(&key_10_00_seq1).await.unwrap().is_some());

        // Step 4: Delayed delete arrives at bucket!
        bucket.delete(&delayed_delete_key).await.unwrap();

        // BUG REPRODUCED: The active 10:00 alarm has been DELETED by the stale cleanup!
        assert!(
            bucket.get(&key_10_00_seq1).await.unwrap().is_none(),
            "Bug reproduction: tooth caused delayed delete to destroy the active 10:00 alarm"
        );

        let oracle = AlarmWakeEntryOracle::new().with_store((*store).clone());
        oracle.set_alarm(cell, 600_000, 1);
        let violation = oracle
            .check()
            .expect_err("AlarmWakeEntryOracle with SimStore must detect uncovered alarm");
        assert!(matches!(
            violation,
            InvariantViolation::AlarmUncovered {
                scheduled_ms: 600_000,
                ..
            }
        ));
    }

    // PART B: Without tooth (normal production mode).
    // Sequence fencing protects the active 10:00 alarm from the delayed delete.
    {
        let store = Arc::new(SimStore::new());
        let bucket = Bucket::with_stores(
            store.clone(),
            store.clone(),
            StorageBackend::S3,
            "test-bucket".to_string(),
            "".to_string(),
        );
        let flusher = WakeFlusher::new();

        let cell = "cell-alpha";

        // Step 1: Arm 10:00 (600_000 ms)
        let alarm1 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 1 },
                position: 1,
            },
        );
        flusher.publish(&bucket, cell, alarm1).await.unwrap();

        let key_seq1 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 1 });
        assert!(bucket.get(&key_seq1).await.unwrap().is_some());

        // Step 2: Update alarm to 10:05 (605_000 ms)
        let alarm2 = AlarmSnapshot::committed(
            Some(605_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 2 },
                position: 2,
            },
        );
        flusher.publish(&bucket, cell, alarm2).await.unwrap();

        // The delayed cleanup delete for key_seq1 is held in flight...
        let delayed_delete_key = key_seq1.clone();

        // Step 3: Re-arm 10:00 (600_000 ms) with new sequence 3
        let alarm3 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 3 },
                position: 3,
            },
        );
        flusher.publish(&bucket, cell, alarm3).await.unwrap();

        let key_seq3 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 3 });
        assert!(bucket.get(&key_seq3).await.unwrap().is_some(), "New 10:00 alarm published under sequence 3");

        // Step 4: Delayed delete arrives targeting stale sequence 1!
        bucket.delete(&delayed_delete_key).await.unwrap();

        // Old entry is gone:
        assert!(bucket.get(&delayed_delete_key).await.unwrap().is_none());

        // FIX VERIFIED: The active 10:00 entry (under sequence 3) remains safely in the bucket!
        assert!(
            bucket.get(&key_seq3).await.unwrap().is_some(),
            "Fix verified: sequence fencing preserved the active 10:00 alarm!"
        );

        let oracle = AlarmWakeEntryOracle::new().with_store((*store).clone());
        oracle.set_alarm(cell, 600_000, 3);
        oracle
            .check()
            .expect("AlarmWakeEntryOracle with SimStore must confirm coverage");
    }
}

#[test]
fn test_alarm_race_oracle_verification() {
    let alarm_oracle = Arc::new(AlarmWakeEntryOracle::new());

    // Step 1: Arm 10:00 alarm (seq 1)
    alarm_oracle.set_alarm("cell-alpha", 600_000, 1);
    assert!(alarm_oracle.check().is_ok());

    // Step 2: At 9:59, change alarm to 10:05 (seq 2)
    alarm_oracle.set_alarm("cell-alpha", 605_000, 2);
    let delayed_delete_time = 600_000;
    let delayed_delete_seq = 1;

    // Step 3: At 10:01, cell re-arms alarm for 10:00 (seq 3)
    alarm_oracle.set_alarm("cell-alpha", 600_000, 3);
    assert!(alarm_oracle.check().is_ok());

    // --- PART A: Bug Reproduction (Unsequenced delete) ---
    let buggy_oracle = Arc::new(AlarmWakeEntryOracle::new());
    buggy_oracle.set_alarm("cell-alpha", 600_000, 3);
    buggy_oracle.unsequenced_delete_wake_entry("cell-alpha", delayed_delete_time);

    let violation = buggy_oracle.check().unwrap_err();
    match violation {
        InvariantViolation::AlarmUncovered { cell, scheduled_ms, .. } => {
            assert_eq!(cell, "cell-alpha");
            assert_eq!(scheduled_ms, 600_000);
        }
        other => panic!("Unexpected violation: {other:?}"),
    }

    // --- PART B: Fix Verification (Sequenced delete fence) ---
    let deleted = alarm_oracle.sequenced_delete_wake_entry(
        "cell-alpha",
        delayed_delete_time,
        delayed_delete_seq,
    );
    assert!(!deleted, "Stale delayed delete must be rejected by sequence fence");
    alarm_oracle.check().expect("sequenced alarm coverage invariant holds");
}

#[tokio::test]
async fn test_sim_cell_host_sqlite_and_wake_flusher_integration() {
    let host = SimCellHost::new();
    let flusher = Arc::new(WakeFlusher::new());
    host.set_wake_flusher(flusher.clone());

    let store = Arc::new(SimStore::new());
    let bucket = Bucket::with_stores(
        store.clone(),
        store.clone(),
        StorageBackend::S3,
        "test-bucket".to_string(),
        "".to_string(),
    );

    let cell = "cell-beta";

    // Verify cell database is created and SQLite schema is initialized
    let conn = host.cell_connection(cell);
    {
        let c = conn.lock().unwrap();
        // Insert into real SQLite _cf_KV
        c.execute(
            "INSERT INTO _cf_KV(scope, k, v) VALUES(?1, ?2, ?3)",
            rusqlite::params![cell, "key1", "val1"],
        ).unwrap();

        let val: String = c.query_row(
            "SELECT v FROM _cf_KV WHERE scope=?1 AND k=?2",
            rusqlite::params![cell, "key1"],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(val, "val1");
    }

    // Set alarm via SQLite _cf_ALARM
    host.set_cell_alarm(cell, 700_000, 1, 1, 10).unwrap();

    // Verify alarm is present in SQLite
    let db_alarm = host.get_cell_alarm_from_db(cell).unwrap();
    assert_eq!(db_alarm, Some(700_000));

    // Initially, alarm is armed in SQLite but NOT yet covered in bucket
    let (snapshot, covered) = host.with_alarm(cell, |alarm, covered| (alarm, covered));
    assert_eq!(snapshot.at_ms(), Some(700_000));
    assert!(!covered, "Alarm should not be covered before WakeFlusher publishes it");

    // Publish to bucket via WakeFlusher
    flusher.publish(&bucket, cell, snapshot).await.unwrap();

    // Now WakeFlusher covers the alarm
    let (_, covered) = host.with_alarm(cell, |alarm, covered| (alarm, covered));
    assert!(covered, "Alarm should be covered after WakeFlusher publishes it");
}

#[test]
fn test_single_writer_epoch_invariant() {
    let oracle = SingleWriterOracle::new();
    // Node A acquires writer lease for cell-1 in epoch 1:
    assert!(oracle.acquire_writer("cell-1", 1, "node-a").is_ok());

    // Same node in same epoch is fine:
    assert!(oracle.acquire_writer("cell-1", 1, "node-a").is_ok());

    // Another node attempting to write in the same epoch violates single-writer invariant:
    let violation = oracle.acquire_writer("cell-1", 1, "node-b").unwrap_err();
    match violation {
        InvariantViolation::MultipleWritersInEpoch { cell, epoch, nodes } => {
            assert_eq!(cell, "cell-1");
            assert_eq!(epoch, 1);
            assert_eq!(nodes, vec!["node-a", "node-b"]);
        }
        other => panic!("Unexpected violation: {other:?}"),
    }

    // New epoch allows a new node:
    assert!(oracle.acquire_writer("cell-1", 2, "node-b").is_ok());
}

#[tokio::test]
async fn test_wake_flusher_maintain_delayed_delete_with_sim_store() {
    let node = "node-alpha";
    let cell = "cell-alpha";

    // --- PART A: With tooth (reuse_publication_identity_for_tooth) ---
    // A delayed delete arrives and destroys the active reused alarm entry.
    {
        let store = Arc::new(SimStore::new());
        let bucket = Bucket::with_stores(
            store.clone(),
            store.clone(),
            StorageBackend::S3,
            "test-bucket".to_string(),
            "".to_string(),
        );
        let flusher = Arc::new(WakeFlusher::new());
        flusher.reuse_publication_identity_for_tooth();

        let host = SimCellHost::new();
        host.set_wake_flusher(flusher.clone());

        let mut mem_ownership = crate::actor::MemoryOwnership::new(node);
        mem_ownership.set_owner(
            cell,
            celld_logic::OwnerRecord {
                node: Some(node.to_string()),
                epoch: 1,
                etag: "e1".to_string(),
            },
        );
        let ownership = crate::actor::Ownership::Memory(Arc::new(tokio::sync::Mutex::new(mem_ownership)));

        // Arm 10:00 (600_000 ms), sequence 1, position 1
        host.set_cell_alarm(cell, 600_000, 1, 1, 1).unwrap();
        let (alarm1, _) = host.with_alarm(cell, |alarm, covered| (alarm, covered));
        flusher.publish(&bucket, cell, alarm1).await.unwrap();

        let key_10_00_seq1 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 1 });
        assert!(bucket.get(&key_10_00_seq1).await.unwrap().is_some());

        // Update alarm in SQLite to 10:05 (605_000 ms), sequence 2, position 2
        host.set_cell_alarm(cell, 605_000, 1, 2, 2).unwrap();
        let (alarm2, _) = host.with_alarm(cell, |alarm, covered| (alarm, covered));

        // Enable split-phase storage before running maintain
        store.set_split_phase(true);

        let b = bucket.clone();
        let f = flusher.clone();
        let h = host.clone();
        let o = ownership.clone();
        let maintain_handle = tokio::spawn(async move {
            f.maintain(&b, cell, alarm2, &h, &o, node).await
        });

        // Yield to allow maintain to run up to await points
        for _ in 0..10 {
            tokio::task::yield_now().await;
            for op in store.pending_operations() {
                if op.op_type != "delete" && op.stage == SplitPhaseStage::Received {
                    store.commit_op(op.id).await.unwrap();
                    store.deliver_op(op.id).await.unwrap();
                }
            }
        }

        // Find the pending delete operation for key_10_00_seq1
        let delete_op = store
            .pending_operations()
            .into_iter()
            .find(|op| op.op_type == "delete")
            .expect("maintain must emit a delete for the obsolete alarm");
        let delete_id = delete_op.id;

        // While the delete is still held in-flight, re-arm 10:00 again!
        // With reuse_publication_identity_for_tooth, publish reuses sequence 1!
        let alarm3 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 3 },
                position: 3,
            },
        );
        let b = bucket.clone();
        let f = flusher.clone();
        let rearm_handle = tokio::spawn(async move {
            f.publish(&b, cell, alarm3).await
        });

        for _ in 0..10 {
            tokio::task::yield_now().await;
            for op in store.pending_operations() {
                if op.id != delete_id && op.stage == SplitPhaseStage::Received {
                    store.commit_op(op.id).await.unwrap();
                    store.deliver_op(op.id).await.unwrap();
                }
            }
        }
        rearm_handle.await.unwrap().unwrap();

        // The active 10:00 alarm was published at key_10_00_seq1 because of the tooth
        assert!(bucket.get(&key_10_00_seq1).await.unwrap().is_some());

        // Now deliver the delayed delete operation!
        store.commit_op(delete_id).await.unwrap();
        store.deliver_op(delete_id).await.unwrap();
        let _ = maintain_handle.await;

        // Active 10:00 alarm has been DESTROYED by the delayed cleanup!
        assert!(
            bucket.get(&key_10_00_seq1).await.unwrap().is_none(),
            "Bug reproduction: tooth caused delayed delete to destroy the active 10:00 alarm"
        );

        // Verify with AlarmWakeEntryOracle: coverage check fails!
        let oracle = AlarmWakeEntryOracle::new().with_store((*store).clone());
        oracle.set_alarm(cell, 600_000, 1);
        let violation = oracle.verify_bucket_coverage(&bucket, cell).await.unwrap_err();
        assert!(oracle.check().is_err());
        match violation {
            InvariantViolation::AlarmUncovered { cell: c, scheduled_ms, .. } => {
                assert_eq!(c, cell);
                assert_eq!(scheduled_ms, 600_000);
            }
            other => panic!("Unexpected violation: {other:?}"),
        }
    }

    // --- PART B: Without tooth (normal monotonic sequence fencing) ---
    {
        let store = Arc::new(SimStore::new());
        let bucket = Bucket::with_stores(
            store.clone(),
            store.clone(),
            StorageBackend::S3,
            "test-bucket".to_string(),
            "".to_string(),
        );
        let flusher = Arc::new(WakeFlusher::new());

        let host = SimCellHost::new();
        host.set_wake_flusher(flusher.clone());

        let mut mem_ownership = crate::actor::MemoryOwnership::new(node);
        mem_ownership.set_owner(
            cell,
            celld_logic::OwnerRecord {
                node: Some(node.to_string()),
                epoch: 1,
                etag: "e1".to_string(),
            },
        );
        let ownership = crate::actor::Ownership::Memory(Arc::new(tokio::sync::Mutex::new(mem_ownership)));

        // Arm 10:00 (600_000 ms), sequence 1, position 1
        host.set_cell_alarm(cell, 600_000, 1, 1, 1).unwrap();
        let (alarm1, _) = host.with_alarm(cell, |alarm, covered| (alarm, covered));
        flusher.publish(&bucket, cell, alarm1).await.unwrap();

        let key_seq1 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 1 });
        assert!(bucket.get(&key_seq1).await.unwrap().is_some());

        // Update alarm in SQLite to 10:05 (605_000 ms), sequence 2, position 2
        host.set_cell_alarm(cell, 605_000, 1, 2, 2).unwrap();
        let (alarm2, _) = host.with_alarm(cell, |alarm, covered| (alarm, covered));

        store.set_split_phase(true);

        let b = bucket.clone();
        let f = flusher.clone();
        let h = host.clone();
        let o = ownership.clone();
        let maintain_handle = tokio::spawn(async move {
            f.maintain(&b, cell, alarm2, &h, &o, node).await
        });

        for _ in 0..10 {
            tokio::task::yield_now().await;
            for op in store.pending_operations() {
                if op.op_type != "delete" && op.stage == SplitPhaseStage::Received {
                    store.commit_op(op.id).await.unwrap();
                    store.deliver_op(op.id).await.unwrap();
                }
            }
        }

        let delete_op = store
            .pending_operations()
            .into_iter()
            .find(|op| op.op_type == "delete")
            .expect("maintain must emit a delete");
        let delete_id = delete_op.id;

        // Re-arm 10:00 with sequence 3
        let alarm3 = AlarmSnapshot::committed(
            Some(600_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence: 3 },
                position: 3,
            },
        );
        let b = bucket.clone();
        let f = flusher.clone();
        let rearm_handle = tokio::spawn(async move {
            f.publish(&b, cell, alarm3).await
        });

        for _ in 0..10 {
            tokio::task::yield_now().await;
            for op in store.pending_operations() {
                if op.id != delete_id && op.stage == SplitPhaseStage::Received {
                    store.commit_op(op.id).await.unwrap();
                    store.deliver_op(op.id).await.unwrap();
                }
            }
        }
        rearm_handle.await.unwrap().unwrap();

        let key_seq3 = entry_key(600_000, cell, PublicationId { epoch: 1, sequence: 3 });
        assert!(bucket.get(&key_seq3).await.unwrap().is_some());

        // Deliver delayed delete targeting sequence 1
        store.commit_op(delete_id).await.unwrap();
        store.deliver_op(delete_id).await.unwrap();
        let _ = maintain_handle.await;

        // Sequence 1 is deleted, but active sequence 3 survives!
        assert!(bucket.get(&key_seq1).await.unwrap().is_none());
        assert!(bucket.get(&key_seq3).await.unwrap().is_some());

        // Verify with AlarmWakeEntryOracle: coverage check passes!
        let oracle = AlarmWakeEntryOracle::new().with_store((*store).clone());
        oracle.set_alarm(cell, 600_000, 3);
        oracle.verify_bucket_coverage(&bucket, cell).await.expect("Active alarm is covered!");
        oracle.check().expect("store coverage check passes");
    }
}

#[tokio::test]
async fn test_output_gate_tooth_verification() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (reload_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let (ws_tx, _) = tokio::sync::mpsc::unbounded_channel();
    let peer_auth = Arc::new(PeerAuth::new([0; 32], "test-node".to_string()).unwrap());
    let drain_pins = DrainPinRegistry::default();

    let app = AppHandle {
        tx,
        runtime: None,
        scripted_activity_host: None,
        reload: reload_tx,
        peer_http: reqwest::Client::new(),
        peer_auth,
        advertise: "127.0.0.1:8080".to_string(),
        websockets: ws_tx,
        max_outbound_websockets: 16,
        draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        fleet_ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        public_in_flight: Arc::new(AtomicUsize::new(0)),
        drain_pins,
        follower: None,
        trust_forwarded_headers: false,
        max_request_body_bytes: 1024 * 1024,
        operation_deadline_ms: 5000,
    };
    let app: &'static AppHandle = Box::leak(Box::new(app));

    // Case 1: Mutation tooth altered position
    {
        let local = app.local_request(1, "cell-1".to_string(), None, "test");
        let req = local.with_mutation_position_for_tooth(Some(999));

        let run_handle = tokio::spawn(async move {
            req.run(async {
                Ok(HttpResponse {
                    status: 200,
                    body: Vec::new(),
                    stream: None,
                    headers: Vec::new(),
                    websocket: None,
                    write_position: Some(10),
                    observed_position: Some(10),
                })
            })
            .await
        });

        let (request, ticket, reply) = loop {
            match rx.recv().await.expect("should receive gate message") {
                Message::Output { request, ticket, reply } => break (request, ticket, reply),
                _ => continue,
            }
        };
        assert_eq!(request, 1);
        // TOOTH VERIFIED: position was rewritten from 10 to 999!
        assert_eq!(ticket.position, Some(999));
        reply.send(Ok(())).unwrap();

        let completion = run_handle.await.unwrap();
        assert!(completion.result.is_ok());
    }

    // Case 2: Read tooth omitted observed position barrier
    {
        let local = app.local_request(2, "cell-1".to_string(), None, "test");
        let req = local.without_read_position_for_tooth();

        let run_handle = tokio::spawn(async move {
            req.run(async {
                Ok(HttpResponse {
                    status: 200,
                    body: Vec::new(),
                    stream: None,
                    headers: Vec::new(),
                    websocket: None,
                    write_position: None,
                    observed_position: Some(10),
                })
            })
            .await
        });

        let (request, ticket, reply) = loop {
            match rx.recv().await.expect("should receive gate message") {
                Message::Output { request, ticket, reply } => break (request, ticket, reply),
                _ => continue,
            }
        };
        assert_eq!(request, 2);
        // TOOTH VERIFIED: observed position was stripped on read!
        assert_eq!(ticket.position, None);
        assert_eq!(ticket.observed, None);
        reply.send(Ok(())).unwrap();

        let completion = run_handle.await.unwrap();
        assert!(completion.result.is_ok());
    }

    // Case 3: Normal execution without teeth preserves both positions
    {
        let local = app.local_request(3, "cell-1".to_string(), None, "test");

        let run_handle = tokio::spawn(async move {
            local.run(async {
                Ok(HttpResponse {
                    status: 200,
                    body: Vec::new(),
                    stream: None,
                    headers: Vec::new(),
                    websocket: None,
                    write_position: Some(25),
                    observed_position: Some(25),
                })
            })
            .await
        });

        let (request, ticket, reply) = loop {
            match rx.recv().await.expect("should receive gate message") {
                Message::Output { request, ticket, reply } => break (request, ticket, reply),
                _ => continue,
            }
        };
        assert_eq!(request, 3);
        assert_eq!(ticket.position, Some(25));
        assert_eq!(ticket.observed, Some(25));
        reply.send(Ok(())).unwrap();

        let completion = run_handle.await.unwrap();
        assert!(completion.result.is_ok());
    }
}

#[tokio::test]
async fn test_actor_output_gate_with_split_phase_sim_store_and_teeth() {
    use crate::engine_api::{RequestBody, RuntimeFetch};

    let mut sim = Simulation::new(42);
    let durability_oracle = Arc::new(LinearizableDurabilityOracle::new());
    sim = sim.with_oracle(Box::new(durability_oracle.clone()));

    let store = sim.store.clone();
    store.set_split_phase(true);

    let node_idx = sim
        .add_node("node-1", "127.0.0.1:8080")
        .await
        .expect("add_node failed");
    let app = sim.nodes[node_idx].app;
    let host = sim.nodes[node_idx].host.clone();

    // Step node lease acquisition until the node is authoritative
    for _ in 0..20 {
        let _ = sim.step_async().await;
        if sim.nodes[node_idx].actor.state_for_world().node_authoritative() {
            break;
        }
    }
    assert!(
        sim.nodes[node_idx]
            .actor
            .state_for_world()
            .node_authoritative(),
        "Node must become authoritative"
    );

    // Route a request for cell-1 until cell-1 is Resident
    let app_handle = app;
    let req_task = tokio::spawn(async move { app_handle.request("cell-1".to_string()).await });

    for _ in 0..50 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if req_task.is_finished() {
            break;
        }
    }
    let routed = req_task
        .await
        .unwrap()
        .expect("cell-1 routing should succeed");
    assert_eq!(routed.route, celld_logic::Route::Local);

    // 1. Normal Write Gate:
    // Execute a scripted SQLite write via SimCellHost::fetch_cell_for_world (advances committed_position to 2)
    let local = app.local_request(routed.request, "cell-1".to_string(), None, "local");
    let host_for_write1 = host.clone();
    let run_handle = tokio::spawn(async move {
        local
            .run(host_for_write1.fetch_cell_for_world(
                "cell-1".to_string(),
                None,
                RuntimeFetch {
                    url: "http://cell/kv/put?key=k1&value=v1".to_string(),
                    method: "POST".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
            ))
            .await
    });

    // Step to process Message::Output and launch the LTX durability put
    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if !store.pending_operations().is_empty() {
            break;
        }
    }

    // Verify operation is suspended while SimStore has pending LTX put
    let pending = store.pending_operations();
    assert!(
        !pending.is_empty(),
        "SimStore must have an in-flight LTX durability put"
    );
    assert!(
        !run_handle.is_finished(),
        "LocalRequest must be suspended waiting for durability"
    );

    // Commit and deliver the storage operation
    let op_id = pending[0].id;
    store.commit_op(op_id).await.unwrap();
    store.deliver_op(op_id).await.unwrap();

    // Deliver completion to Actor
    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if run_handle.is_finished() {
            break;
        }
    }
    let completion = run_handle.await.unwrap();
    assert!(
        completion.result.is_ok(),
        "Normal write gate should resolve successfully"
    );
    assert_eq!(host.durable_position("cell-1"), 2);
    durability_oracle.record_kv_ack("cell-1", "k1", 2, "v1");
    durability_oracle.update_current_position("cell-1", host.durable_position("cell-1"));
    durability_oracle
        .verify_read("cell-1", "k1", Some("v1"))
        .unwrap();

    // 2. Tooth 1: without_read_position_for_tooth
    // A writer handler commits "k2=v3" to SQLite (advancing committed_position to 3 while
    // durable_position is still 2), before the writer handler finishes and opens an output barrier.
    let write3_resp = host
        .fetch_cell_for_world(
            "cell-1".to_string(),
            None,
            RuntimeFetch {
                url: "http://cell/kv/put?key=k2&value=v3".to_string(),
                method: "POST".to_string(),
                body: RequestBody::Bytes(bytes::Bytes::new()),
                headers: Vec::new(),
                request_id: None,
                order: None,
                parent: None,
            },
            None,
        )
        .await
        .expect("SQLite write at position 3 should succeed");
    assert_eq!(write3_resp.write_position, Some(3));
    assert_eq!(host.committed_position("cell-1"), 3);
    assert_eq!(host.durable_position("cell-1"), 2);

    // Concurrent reader runs GET /kv/get?key=k2 and answers before the writer opens its barrier,
    // with .without_read_position_for_tooth() stripping observed_position: Some(3)
    let req_task2 = tokio::spawn(async move { app.request("cell-1".to_string()).await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if req_task2.is_finished() {
            break;
        }
    }
    let routed_read = req_task2
        .await
        .unwrap()
        .expect("cell-1 routing for read should succeed");

    let read_local = app
        .local_request(routed_read.request, "cell-1".to_string(), None, "local")
        .without_read_position_for_tooth();
    let host_for_read = host.clone();
    let read_handle = tokio::spawn(async move {
        read_local
            .run(host_for_read.fetch_cell_for_world(
                "cell-1".to_string(),
                None,
                RuntimeFetch {
                    url: "http://cell/kv/get?key=k2".to_string(),
                    method: "GET".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
            ))
            .await
    });

    // Step the actor on Message::Output
    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if read_handle.is_finished() {
            break;
        }
    }

    // TOOTH VERIFIED: read was released immediately because observed_position was stripped!
    assert!(
        read_handle.is_finished(),
        "Tooth must allow read to escape gate without waiting for durability of position 3"
    );
    let read_res = read_handle.await.unwrap();
    let read_resp = read_res.result.expect("read should succeed");
    assert_eq!(read_resp.body, b"v3");

    // Client observed "v3" at position 3 while durable_position is still 2
    durability_oracle.record_kv_ack("cell-1", "k2", 3, "v3");

    // Simulate a replacement node recovering "cell-1" from durable storage in SimStore
    // (where only position 2 was committed, so the uncommitted write at position 3 is lost):
    let recovered_host = SimCellHost::new();
    recovered_host.set_bucket(sim.bucket.clone());
    recovered_host
        .restore_cell(
            "cell-1",
            &celld_logic::RestoreSpec {
                epoch: 2,
                fresh: false,
                took_over: true,
                resume_local: false,
                prior: None,
            },
        )
        .await
        .expect("restore_cell from SimStore should succeed");

    // Verify durable position 2 ("k1"="v1") survived the restore:
    let k1_after_restore = recovered_host
        .fetch_cell_for_world(
            "cell-1".to_string(),
            None,
            RuntimeFetch {
                url: "http://cell/kv/get?key=k1".to_string(),
                method: "GET".to_string(),
                body: RequestBody::Bytes(bytes::Bytes::new()),
                headers: Vec::new(),
                request_id: None,
                order: None,
                parent: None,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(k1_after_restore.body, b"v1");

    // Read "k2" from the restored cell and verify LinearizableDurabilityOracle::verify_read
    // catches InvariantViolation::DurabilityLoss because position 3 was never made durable:
    let k2_after_restore = recovered_host
        .fetch_cell_for_world(
            "cell-1".to_string(),
            None,
            RuntimeFetch {
                url: "http://cell/kv/get?key=k2".to_string(),
                method: "GET".to_string(),
                body: RequestBody::Bytes(bytes::Bytes::new()),
                headers: Vec::new(),
                request_id: None,
                order: None,
                parent: None,
            },
            None,
        )
        .await
        .unwrap();
    let observed_k2 = std::str::from_utf8(&k2_after_restore.body)
        .ok()
        .filter(|v| !v.is_empty());
    let violation = durability_oracle
        .verify_read("cell-1", "k2", observed_k2)
        .expect_err("verify_read must catch DurabilityLoss after uncommitted write is lost");
    assert!(matches!(violation, InvariantViolation::DurabilityLoss { .. }));

    // 3. Tooth 2: with_mutation_position_for_tooth
    let req_task3 = tokio::spawn(async move { app.request("cell-1".to_string()).await });
    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if req_task3.is_finished() {
            break;
        }
    }
    let routed_mut = req_task3
        .await
        .unwrap()
        .expect("cell-1 routing for mutation should succeed");

    let mut_local = app
        .local_request(routed_mut.request, "cell-1".to_string(), None, "local")
        .with_mutation_position_for_tooth(Some(0));
    let host_for_mut = host.clone();
    let mut_handle = tokio::spawn(async move {
        mut_local
            .run(host_for_mut.fetch_cell_for_world(
                "cell-1".to_string(),
                None,
                RuntimeFetch {
                    url: "http://cell/kv/put?key=k3&value=v4".to_string(),
                    method: "POST".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
            ))
            .await
    });

    for _ in 0..10 {
        tokio::task::yield_now().await;
        let _ = sim.step_async().await;
        if mut_handle.is_finished() {
            break;
        }
    }

    // TOOTH VERIFIED: position was rewritten to 0, so gate released prematurely before position 4 is committed to SimStore!
    assert!(
        mut_handle.is_finished(),
        "Mutation tooth allowed premature gate release"
    );
    let mut_res = mut_handle.await.unwrap();
    assert!(mut_res.result.is_ok());
    durability_oracle.record_kv_ack("cell-1", "k3", 4, "v4");
    durability_oracle.update_current_position("cell-1", host.durable_position("cell-1"));
    let violation2 = durability_oracle.check().unwrap_err();
    assert!(matches!(violation2, InvariantViolation::DurabilityLoss { .. }));
}

#[test]
fn test_actor_safety_oracle_validation() {
    let state = celld_logic::State::new("node-alpha".to_string(), celld_logic::Config::default());
    // Initial state passes validation and observer structural invariant checks
    ActorSafetyOracle::check_state(&state).expect("initial decision core state must be valid");

    let oracle = Arc::new(ActorSafetyOracle::new());
    let state_arc = Arc::new(std::sync::Mutex::new(state));
    let s = state_arc.clone();
    oracle.set_checker(move || {
        let guard = s.lock().unwrap();
        ActorSafetyOracle::check_state(&guard)
    });
    oracle.check().expect("oracle check should pass");
}

#[tokio::test]
async fn test_multi_seed_simulation_exploration() {
    use crate::engine_api::{RequestBody, RuntimeFetch};

    let seeds = Simulation::seeds_from_env(15);
    for seed in seeds {
        let mut sim = Simulation::new(seed);
        sim.store.set_split_phase(true);

        let durability_oracle = Arc::new(LinearizableDurabilityOracle::new());
        let alarm_oracle = Arc::new(AlarmWakeEntryOracle::new().with_store(sim.store.clone()));
        sim = sim.with_oracle(Box::new(durability_oracle.clone()));
        sim = sim.with_oracle(Box::new(alarm_oracle.clone()));

        let node_idx = sim
            .add_node(&format!("node-{seed}"), "127.0.0.1:8080")
            .await
            .expect("node addition should succeed");
        let host = sim.nodes[node_idx].host.clone();

        // Schedule client KV write
        let d_oracle = durability_oracle.clone();
        let host_write = host.clone();
        sim.schedule_action("client_kv_write", move |s| {
            let write_val = format!("val-{seed}");
            let resp = futures_util::FutureExt::now_or_never(host_write.fetch_cell_for_world(
                "cell-seed".to_string(),
                None,
                RuntimeFetch {
                    url: format!("http://cell/kv/put?key=k1&value={write_val}"),
                    method: "POST".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
            ))
            .expect("SQLite KV write is synchronous")?;
            let pos = resp.write_position.unwrap_or(2);
            d_oracle.update_current_position("cell-seed", pos);
            d_oracle.record_kv_ack("cell-seed", "k1", pos, &write_val);
            s.advance_time(50);
            Ok(())
        });

        // Schedule client KV read
        let d_oracle_read = durability_oracle.clone();
        let host_read = host.clone();
        sim.schedule_action("client_kv_read", move |s| {
            let resp = futures_util::FutureExt::now_or_never(host_read.fetch_cell_for_world(
                "cell-seed".to_string(),
                None,
                RuntimeFetch {
                    url: "http://cell/kv/get?key=k1".to_string(),
                    method: "GET".to_string(),
                    body: RequestBody::Bytes(bytes::Bytes::new()),
                    headers: Vec::new(),
                    request_id: None,
                    order: None,
                    parent: None,
                },
                None,
            ))
            .expect("SQLite KV read is synchronous")?;
            let observed = std::str::from_utf8(&resp.body).ok().filter(|v| !v.is_empty());
            if observed.is_some() {
                d_oracle_read
                    .verify_read("cell-seed", "k1", observed)
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            s.advance_time(50);
            Ok(())
        });

        // Schedule alarm arm 600_000 and 605_000
        for (idx, target_ms) in [600_000i64, 605_000i64].into_iter().enumerate() {
            let a_oracle = alarm_oracle.clone();
            let host_alarm = host.clone();
            let bucket = sim.bucket.clone();
            let seq = (idx as u64) + 1;
            sim.schedule_action(format!("client_alarm_set_{target_ms}"), move |s| {
                host_alarm.set_cell_alarm("cell-seed", target_ms, 1, seq, seq + 2)?;
                let key = celld_logic::wake::entry_key(
                    target_ms,
                    "cell-seed",
                    PublicationId {
                        epoch: 1,
                        sequence: seq,
                    },
                );
                let _ = futures_util::FutureExt::now_or_never(
                    bucket.put(&key, bytes::Bytes::from("wake_entry")),
                );
                for op in s.store.pending_operations() {
                    if op.path.as_ref() == key {
                        let _ = futures_util::FutureExt::now_or_never(s.store.commit_op(op.id));
                        let _ = futures_util::FutureExt::now_or_never(s.store.deliver_op(op.id));
                    }
                }
                a_oracle.set_alarm("cell-seed", target_ms, seq);
                s.advance_time(50);
                Ok(())
            });
        }

        // Run simulation loop
        sim.run_simulation_async()
            .await
            .expect("all invariants must hold across every seed");

        // Drain any remaining split-phase storage operations
        while sim.step_storage_operation().await.unwrap() {}

        assert!(sim.check_completion().is_ok());
        assert!(sim.step_count > 0);
        assert!(!sim.execution_trace.is_empty());
    }
}

