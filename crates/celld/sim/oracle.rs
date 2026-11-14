// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deterministic Simulation Testing (DST) Oracles and Invariant Checkers.
//
// As defined in https://celld.dev/docs/engineering/deterministic-simulation-testing/:
// 1. Core Linearizable Durability: any write acknowledged to a client is present
//    in storage and durable across simulated restarts and epoch bumps.
// 2. Single Writer per Epoch: only one active writer node per cell epoch.
// 3. Alarm Wake-Entry Coverage: every scheduled, active cell alarm has a corresponding
//    valid wake entry in storage covering its target time. Delayed cleanups must not delete
//    active or reused wake entries.

use std::collections::HashMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvariantViolation {
    DurabilityLoss {
        cell: String,
        expected_pos: u64,
        actual_pos: u64,
    },
    MultipleWritersInEpoch {
        cell: String,
        epoch: u64,
        nodes: Vec<String>,
    },
    AlarmUncovered {
        cell: String,
        scheduled_ms: i64,
        reason: String,
    },
    ActorSafety {
        reason: String,
    },
}

impl std::fmt::Display for InvariantViolation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DurabilityLoss {
                cell,
                expected_pos,
                actual_pos,
            } => {
                write!(
                    f,
                    "Durability invariant violated for cell {cell}: expected position >= {expected_pos}, found {actual_pos}"
                )
            }
            Self::MultipleWritersInEpoch { cell, epoch, nodes } => {
                write!(
                    f,
                    "Single-writer invariant violated for cell {cell} at epoch {epoch}: multiple writers {nodes:?}"
                )
            }
            Self::AlarmUncovered {
                cell,
                scheduled_ms,
                reason,
            } => {
                write!(
                    f,
                    "Alarm wake-entry coverage invariant violated for cell {cell} at {scheduled_ms}ms: {reason}"
                )
            }
            Self::ActorSafety { reason } => {
                write!(f, "Actor decision-core safety invariant violated: {reason}")
            }
        }
    }
}

impl std::error::Error for InvariantViolation {}

pub trait InvariantChecker: Send + Sync {
    fn name(&self) -> &'static str;
    fn check(&self) -> Result<(), InvariantViolation>;
}

impl<T: InvariantChecker + ?Sized> InvariantChecker for std::sync::Arc<T> {
    fn name(&self) -> &'static str {
        (**self).name()
    }
    fn check(&self) -> Result<(), InvariantViolation> {
        (**self).check()
    }
}

/// Invariant: Acknowledged writes must never be lost upon recovery.
pub struct LinearizableDurabilityOracle {
    acknowledged_positions: std::sync::Mutex<HashMap<String, u64>>,
    current_positions: std::sync::Mutex<HashMap<String, u64>>,
    acknowledged_kv: std::sync::Mutex<HashMap<(String, String), (u64, String)>>,
}

impl LinearizableDurabilityOracle {
    pub fn new() -> Self {
        Self {
            acknowledged_positions: std::sync::Mutex::new(HashMap::new()),
            current_positions: std::sync::Mutex::new(HashMap::new()),
            acknowledged_kv: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn record_ack(&self, cell: &str, position: u64) {
        let mut acks = self.acknowledged_positions.lock().unwrap();
        let cur = acks.entry(cell.to_string()).or_insert(0);
        if position > *cur {
            *cur = position;
        }
    }

    pub fn record_kv_ack(&self, cell: &str, key: &str, pos: u64, value: &str) {
        self.record_ack(cell, pos);
        let mut kv = self.acknowledged_kv.lock().unwrap();
        kv.insert(
            (cell.to_string(), key.to_string()),
            (pos, value.to_string()),
        );
    }

    pub fn verify_read(
        &self,
        cell: &str,
        key: &str,
        observed_value: Option<&str>,
    ) -> Result<(), InvariantViolation> {
        let kv = self.acknowledged_kv.lock().unwrap();
        if let Some(&(expected_pos, ref expected_value)) =
            kv.get(&(cell.to_string(), key.to_string()))
        {
            if observed_value != Some(expected_value.as_str()) {
                return Err(InvariantViolation::DurabilityLoss {
                    cell: cell.to_string(),
                    expected_pos,
                    actual_pos: 0,
                });
            }
        }
        Ok(())
    }

    pub fn update_current_position(&self, cell: &str, position: u64) {
        let mut pos = self.current_positions.lock().unwrap();
        pos.insert(cell.to_string(), position);
    }
}

impl Default for LinearizableDurabilityOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl InvariantChecker for LinearizableDurabilityOracle {
    fn name(&self) -> &'static str {
        "LinearizableDurability"
    }

    fn check(&self) -> Result<(), InvariantViolation> {
        let acks = self.acknowledged_positions.lock().unwrap();
        let current = self.current_positions.lock().unwrap();

        for (cell, &ack_pos) in acks.iter() {
            let actual = current.get(cell).copied().unwrap_or(0);
            if actual < ack_pos {
                return Err(InvariantViolation::DurabilityLoss {
                    cell: cell.clone(),
                    expected_pos: ack_pos,
                    actual_pos: actual,
                });
            }
        }
        Ok(())
    }
}

/// Invariant: At most one node can be the designated writer for any cell epoch.
pub struct SingleWriterOracle {
    active_writers: std::sync::Mutex<HashMap<(String, u64), Vec<String>>>,
}

impl SingleWriterOracle {
    pub fn new() -> Self {
        Self {
            active_writers: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn acquire_writer(
        &self,
        cell: &str,
        epoch: u64,
        node: &str,
    ) -> Result<(), InvariantViolation> {
        let mut writers = self.active_writers.lock().unwrap();
        let entry = writers.entry((cell.to_string(), epoch)).or_default();
        if !entry.iter().any(|n| n == node) {
            entry.push(node.to_string());
        }
        if entry.len() > 1 {
            return Err(InvariantViolation::MultipleWritersInEpoch {
                cell: cell.to_string(),
                epoch,
                nodes: entry.clone(),
            });
        }
        Ok(())
    }

    pub fn check_live_states(states: &[&celld_logic::State]) -> Result<(), InvariantViolation> {
        let mut active_residents: HashMap<(String, u64), String> = HashMap::new();
        for state in states {
            let node_name = state.node().to_string();
            #[cfg(celld_internal_tests)]
            for (cell, phase) in state.phase_snapshot_for_test() {
                let epoch = match phase {
                    celld_logic::Phase::Resident { epoch } => Some(epoch),
                    celld_logic::Phase::EnsuringDurability { epoch, .. } => Some(epoch),
                    _ => None,
                };
                if let Some(epoch) = epoch {
                    let key = (cell.clone(), epoch);
                    if let Some(existing_node) = active_residents.get(&key) {
                        if existing_node != &node_name {
                            return Err(InvariantViolation::MultipleWritersInEpoch {
                                cell,
                                epoch,
                                nodes: vec![existing_node.clone(), node_name],
                            });
                        }
                    }
                    active_residents.insert(key, node_name.clone());
                }
            }
        }
        Ok(())
    }
}

impl Default for SingleWriterOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl InvariantChecker for SingleWriterOracle {
    fn name(&self) -> &'static str {
        "SingleWriterPerEpoch"
    }

    fn check(&self) -> Result<(), InvariantViolation> {
        let writers = self.active_writers.lock().unwrap();
        for ((cell, epoch), nodes) in writers.iter() {
            if nodes.len() > 1 {
                return Err(InvariantViolation::MultipleWritersInEpoch {
                    cell: cell.clone(),
                    epoch: *epoch,
                    nodes: nodes.clone(),
                });
            }
        }
        Ok(())
    }
}

/// Invariant: Every armed alarm must be covered by an active wake entry in storage.
/// Detects races where delayed/stale delete cleanups remove a reused or active wake entry.
pub struct AlarmWakeEntryOracle {
    alarms: std::sync::Mutex<HashMap<String, Option<i64>>>,
    wake_entries: std::sync::Mutex<HashMap<(String, i64), u64>>, // (cell, time) -> sequence
    store: std::sync::Mutex<Option<crate::conformance_sim_store::SimStore>>,
}

impl AlarmWakeEntryOracle {
    pub fn new() -> Self {
        Self {
            alarms: std::sync::Mutex::new(HashMap::new()),
            wake_entries: std::sync::Mutex::new(HashMap::new()),
            store: std::sync::Mutex::new(None),
        }
    }

    pub fn with_store(self, store: crate::conformance_sim_store::SimStore) -> Self {
        *self.store.lock().unwrap() = Some(store);
        self
    }

    pub fn set_alarm(&self, cell: &str, scheduled_ms: i64, sequence: u64) {
        self.alarms
            .lock()
            .unwrap()
            .insert(cell.to_string(), Some(scheduled_ms));
        self.wake_entries
            .lock()
            .unwrap()
            .insert((cell.to_string(), scheduled_ms), sequence);
    }

    pub fn cancel_alarm(&self, cell: &str) {
        self.alarms.lock().unwrap().insert(cell.to_string(), None);
    }

    /// Delete wake entry without sequence fencing (vulnerable to delayed delete races).
    pub fn unsequenced_delete_wake_entry(&self, cell: &str, scheduled_ms: i64) {
        self.wake_entries
            .lock()
            .unwrap()
            .remove(&(cell.to_string(), scheduled_ms));
    }

    /// Delete wake entry with sequence fencing (checks if stored sequence matches).
    pub fn sequenced_delete_wake_entry(
        &self,
        cell: &str,
        scheduled_ms: i64,
        expected_seq: u64,
    ) -> bool {
        let mut entries = self.wake_entries.lock().unwrap();
        let key = (cell.to_string(), scheduled_ms);
        if let Some(&seq) = entries.get(&key) {
            if seq == expected_seq {
                entries.remove(&key);
                return true;
            }
        }
        false
    }

    /// Verifies that for every active alarm, the backing bucket contains a corresponding
    /// valid wake entry under `ENTRY_PREFIX`.
    pub async fn verify_bucket_coverage(
        &self,
        bucket: &crate::bucket::Bucket,
        cell: &str,
    ) -> Result<(), InvariantViolation> {
        let alarms = self.alarms.lock().unwrap();
        if let Some(&Some(scheduled_ms)) = alarms.get(cell) {
            let entries = bucket.list(celld_logic::wake::ENTRY_PREFIX).await.map_err(|e| {
                InvariantViolation::AlarmUncovered {
                    cell: cell.to_string(),
                    scheduled_ms,
                    reason: format!("Failed to list bucket wake entries: {e}"),
                }
            })?;
            let expected_minute = (scheduled_ms / 60_000) * 60_000;
            let found = entries.iter().any(|meta| {
                if let Some(entry) = celld_logic::wake::parse_entry_key(meta.location.as_ref()) {
                    entry.cell == cell && entry.minute_ms == expected_minute
                } else {
                    false
                }
            });
            if !found {
                return Err(InvariantViolation::AlarmUncovered {
                    cell: cell.to_string(),
                    scheduled_ms,
                    reason: format!(
                        "Active alarm scheduled at {scheduled_ms}ms has no matching wake entry in bucket for minute {expected_minute}"
                    ),
                });
            }
        }
        Ok(())
    }

    pub fn verify_store_coverage(
        &self,
        store: &crate::conformance_sim_store::SimStore,
    ) -> Result<(), InvariantViolation> {
        let alarms = self.alarms.lock().unwrap();
        let paths = store.list_committed_paths(celld_logic::wake::ENTRY_PREFIX);
        for (cell, &target) in alarms.iter() {
            if let Some(scheduled_ms) = target {
                let expected_minute = (scheduled_ms / 60_000) * 60_000;
                let found = paths.iter().any(|path| {
                    if let Some(entry) = celld_logic::wake::parse_entry_key(path) {
                        entry.cell == cell.as_str() && entry.minute_ms == expected_minute
                    } else {
                        false
                    }
                });
                if !found {
                    return Err(InvariantViolation::AlarmUncovered {
                        cell: cell.clone(),
                        scheduled_ms,
                        reason: format!(
                            "Active alarm scheduled at {scheduled_ms}ms has no matching wake entry in SimStore for minute {expected_minute}"
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

impl Default for AlarmWakeEntryOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl InvariantChecker for AlarmWakeEntryOracle {
    fn name(&self) -> &'static str {
        "AlarmWakeEntryCoverage"
    }

    fn check(&self) -> Result<(), InvariantViolation> {
        let alarms = self.alarms.lock().unwrap();
        let wake_entries = self.wake_entries.lock().unwrap();

        for (cell, &target) in alarms.iter() {
            if let Some(target_ms) = target {
                let key = (cell.clone(), target_ms);
                if !wake_entries.contains_key(&key) {
                    return Err(InvariantViolation::AlarmUncovered {
                        cell: cell.clone(),
                        scheduled_ms: target_ms,
                        reason: "Active alarm has no matching wake entry in storage; wake entry was deleted or not published".to_string(),
                    });
                }
            }
        }
        drop(alarms);
        drop(wake_entries);

        let store_guard = self.store.lock().unwrap();
        if let Some(ref store) = *store_guard {
            self.verify_store_coverage(store)?;
        }
        Ok(())
    }
}

/// Invariant: The decision core's structural counts must match the cell map
/// and pass all internal state validation checks (`State::validate` and
/// `step_safety_observer_snapshot`).
pub struct ActorSafetyOracle {
    checker: std::sync::Mutex<Option<Box<dyn Fn() -> Result<(), InvariantViolation> + Send + Sync>>>,
}

impl ActorSafetyOracle {
    pub fn new() -> Self {
        Self {
            checker: std::sync::Mutex::new(None),
        }
    }

    pub fn set_checker<F>(&self, f: F)
    where
        F: Fn() -> Result<(), InvariantViolation> + Send + Sync + 'static,
    {
        *self.checker.lock().unwrap() = Some(Box::new(f));
    }

    pub fn check_state(state: &celld_logic::State) -> Result<(), InvariantViolation> {
        if let Err(err) = state.validate() {
            return Err(InvariantViolation::ActorSafety {
                reason: format!("State::validate failed: {err}"),
            });
        }
        #[cfg(celld_internal_tests)]
        {
            let snapshot = state.step_safety_observer_snapshot();
            if snapshot.occupied_counter != snapshot.capacity_holder_ids.len() {
                return Err(InvariantViolation::ActorSafety {
                    reason: format!(
                        "Occupied counter mismatch: counter={}, holders={}",
                        snapshot.occupied_counter,
                        snapshot.capacity_holder_ids.len()
                    ),
                });
            }
            if snapshot.activation_permit_ids.len() != snapshot.activation_holder_ids.len() {
                return Err(InvariantViolation::ActorSafety {
                    reason: format!(
                        "Activation permit mismatch: permits={}, holders={}",
                        snapshot.activation_permit_ids.len(),
                        snapshot.activation_holder_ids.len()
                    ),
                });
            }
            for (cell, phase) in state.phase_snapshot_for_test() {
                let auth = state.authority_observer_snapshot(&cell);
                if auth.phase.as_ref() != Some(&phase) {
                    return Err(InvariantViolation::ActorSafety {
                        reason: format!(
                            "Authority observer snapshot phase mismatch for cell {cell}: state phase={phase:?}, auth phase={:?}",
                            auth.phase
                        ),
                    });
                }
            }
        }
        Ok(())
    }
}

impl Default for ActorSafetyOracle {
    fn default() -> Self {
        Self::new()
    }
}

impl InvariantChecker for ActorSafetyOracle {
    fn name(&self) -> &'static str {
        "ActorSafety"
    }

    fn check(&self) -> Result<(), InvariantViolation> {
        let guard = self.checker.lock().unwrap();
        if let Some(checker) = guard.as_ref() {
            checker()?;
        }
        Ok(())
    }
}
