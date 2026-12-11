// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deterministic Simulation Testing (DST) World Engine & Event Loop.
//
// Implements the simulation loop defined by https://celld.dev/docs/engineering/deterministic-simulation-testing/:
//
// function runSimulation(seed):
//     sim = createSimulation(seed)
//     while !sim.completed():
//         candidates = sim.availableActions()
//         action = sim.choose(candidates)
//         sim.run(action)
//         sim.checkInvariants()

use crate::actor::{
    Actor, ActorIdentity, ActorInput, AppHandle, DrainPinRegistry, Message, Ownership,
    ScriptedActorDecisionState, StepOutput, TimerArm,
};
use crate::bucket::{Bucket, StorageBackend};
use crate::conformance_sim_cell_host::SimCellHost;
use crate::conformance_sim_store::{SimStore, SplitPhaseStage};
use crate::peer_auth::PeerAuth;
use crate::sim::oracle::{
    ActorSafetyOracle, InvariantChecker, InvariantViolation, SingleWriterOracle,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::VecDeque;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

pub type ActionFn = Box<dyn FnOnce(&mut Simulation) -> anyhow::Result<()> + Send + 'static>;

pub struct Action {
    pub name: String,
    pub execute: ActionFn,
}

pub struct SimNode {
    pub node_id: String,
    pub actor: Actor,
    pub app: &'static AppHandle,
    pub mailbox_rx: tokio::sync::mpsc::UnboundedReceiver<Message>,
    pub host: SimCellHost,
    pub pending_effects: VecDeque<crate::actor::EffectFuture>,
    pub completed_effects: VecDeque<crate::actor::CompletedEffect>,
    pub armed_timers: Vec<TimerArm>,
    pub staged_message: Option<Message>,
}

impl SimNode {
    pub fn install_timers(&mut self, timers: impl IntoIterator<Item = TimerArm>) {
        for arm in timers {
            self.armed_timers.retain(|existing| existing.slot != arm.slot);
            self.armed_timers.push(arm);
        }
    }
}

#[derive(Clone, Debug)]
pub enum SimCandidate {
    ScheduledAction(usize),
    ActorMailbox { node_idx: usize },
    PollEffect { node_idx: usize, effect_idx: usize },
    DeliverEffect { node_idx: usize },
    StorageCommit { op_id: u64 },
    StorageDeliver { op_id: u64 },
    FireTimer { node_idx: usize, timer_idx: usize },
}

pub struct Simulation {
    pub seed: u64,
    pub rng: StdRng,
    pub store: SimStore,
    pub bucket: Bucket,
    pub host: SimCellHost,
    pub nodes: Vec<SimNode>,
    pub step_count: usize,
    pub max_steps: usize,
    pub virtual_time_ms: u64,
    pub pending_actions: VecDeque<Action>,
    pub oracles: Vec<Box<dyn InvariantChecker>>,
    pub execution_trace: Vec<String>,
    _clock_guard: crate::asyncrt::SimClockGuard,
}

impl Simulation {
    pub fn new(seed: u64) -> Self {
        let _clock_guard = crate::asyncrt::enter_simulation();
        let _ = crate::asyncrt::test_runtime();
        crate::asyncrt::seed_simulation(seed);
        crate::asyncrt::set_sim_mono_ms(Some(0));
        crate::asyncrt::set_sim_wall_ms(Some(1_700_000_000_000));

        let store = SimStore::new();
        let bucket = Bucket::with_stores(
            Arc::new(store.clone()),
            Arc::new(store.clone()),
            StorageBackend::S3,
            "sim-bucket".to_string(),
            "".to_string(),
        );
        let host = SimCellHost::new();
        host.set_bucket(bucket.clone());
        if let Some(flusher) = host.wake_flusher() {
            crate::wake_entry::set_arm_gate(crate::wake_entry::ArmGate {
                bucket: bucket.clone(),
                flusher,
            });
        }

        Self {
            seed,
            rng: StdRng::seed_from_u64(seed),
            store,
            bucket,
            host,
            nodes: Vec::new(),
            step_count: 0,
            max_steps: 1000,
            virtual_time_ms: 0,
            pending_actions: VecDeque::new(),
            oracles: Vec::new(),
            execution_trace: Vec::new(),
            _clock_guard,
        }
    }

    pub fn seeds_from_env(default_count: usize) -> Vec<u64> {
        if let Ok(seed_str) = std::env::var("CELLD_DST_SEED") {
            if let Ok(seed) = seed_str.trim().parse::<u64>() {
                return vec![seed];
            }
        }
        if let Ok(count_str) = std::env::var("CELLD_DST_SEEDS") {
            if let Ok(count) = count_str.trim().parse::<u64>() {
                return (1..=count).collect();
            }
        }
        (1..=default_count as u64).collect()
    }

    pub fn with_oracle(mut self, oracle: Box<dyn InvariantChecker>) -> Self {
        self.oracles.push(oracle);
        self
    }

    pub async fn add_node(&mut self, node_id: &str, addr: &str) -> anyhow::Result<usize> {
        let (fence_tx, _fence_rx) = tokio::sync::mpsc::unbounded_channel();
        let (mailbox_tx, mailbox_rx) = tokio::sync::mpsc::unbounded_channel();
        let (reload_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let (ws_tx, _) = tokio::sync::mpsc::unbounded_channel();
        let peer_auth = Arc::new(PeerAuth::new([0; 32], node_id.to_string())?);

        let node_host = SimCellHost::new();
        node_host.set_bucket(self.bucket.clone());

        let app = AppHandle {
            tx: mailbox_tx,
            runtime: None,
            scripted_activity_host: Some(node_host.clone()),
            reload: reload_tx,
            peer_http: reqwest::Client::new(),
            peer_auth,
            advertise: addr.to_string(),
            websockets: ws_tx,
            max_outbound_websockets: 16,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fleet_ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            public_in_flight: Arc::new(AtomicUsize::new(0)),
            drain_pins: DrainPinRegistry::default(),
            follower: None,
            trust_forwarded_headers: false,
            max_request_body_bytes: 1024 * 1024,
            operation_deadline_ms: 5000,
        };
        let app: &'static AppHandle = Box::leak(Box::new(app));

        let ownership = Ownership::Bucket(Arc::new(crate::ownership_store::BucketOwnership::new(
            self.bucket.clone(),
            self.bucket.clone(),
            node_id.to_string(),
            addr.to_string(),
        )));

        let identity = ActorIdentity {
            node: node_id.to_string(),
            advertise: addr.to_string(),
            region: "sim-region".to_string(),
        };

        let decision_state = ScriptedActorDecisionState {
            resume_generation: None,
            placement_weight: 100,
            config: celld_logic::Config::default(),
        };

        let mut actor = Actor::from_environment_with_scripted_host_and_config(
            false,
            fence_tx,
            node_host.clone(),
            Some(ownership),
            reqwest::Client::new(),
            identity,
            decision_state,
        )
        .await?;

        node_host.set_wake_flusher(actor.wake_flusher_for_world());

        let mut out = StepOutput::default();
        actor.start(&mut out);

        let pending_effects = VecDeque::from(out.take_effects());
        let mut node = SimNode {
            node_id: node_id.to_string(),
            actor,
            app,
            mailbox_rx,
            host: node_host,
            pending_effects,
            completed_effects: VecDeque::new(),
            armed_timers: Vec::new(),
            staged_message: None,
        };
        node.install_timers(out.timers);

        let node_idx = self.nodes.len();
        self.nodes.push(node);

        Ok(node_idx)
    }

    pub fn schedule_action<F>(&mut self, name: impl Into<String>, f: F)
    where
        F: FnOnce(&mut Simulation) -> anyhow::Result<()> + Send + 'static,
    {
        self.pending_actions.push_back(Action {
            name: name.into(),
            execute: Box::new(f),
        });
    }

    pub fn advance_time(&mut self, delta_ms: u64) {
        self.virtual_time_ms = self.virtual_time_ms.saturating_add(delta_ms);
        crate::asyncrt::set_sim_mono_ms(Some(self.virtual_time_ms));
        let wall = 1_700_000_000_000i64 + (self.virtual_time_ms as i64);
        crate::asyncrt::set_sim_wall_ms(Some(wall));
    }

    pub fn available_candidates(&mut self) -> Vec<SimCandidate> {
        let mut candidates = Vec::new();

        // 1. Scheduled Actions
        for i in 0..self.pending_actions.len() {
            candidates.push(SimCandidate::ScheduledAction(i));
        }

        // 2. Node Mailbox
        for (node_idx, node) in self.nodes.iter_mut().enumerate() {
            if node.staged_message.is_none() {
                if let Ok(msg) = node.mailbox_rx.try_recv() {
                    node.staged_message = Some(msg);
                }
            }
            if node.staged_message.is_some() {
                candidates.push(SimCandidate::ActorMailbox { node_idx });
            }
        }

        // 3. Poll Effects
        for (node_idx, node) in self.nodes.iter().enumerate() {
            for (effect_idx, _) in node.pending_effects.iter().enumerate() {
                candidates.push(SimCandidate::PollEffect {
                    node_idx,
                    effect_idx,
                });
            }
        }

        // 4. Deliver Effects
        for (node_idx, node) in self.nodes.iter().enumerate() {
            if !node.completed_effects.is_empty() {
                candidates.push(SimCandidate::DeliverEffect { node_idx });
            }
        }

        // 5. Storage Commit & Deliver (autonomous when nodes are present)
        if !self.nodes.is_empty() {
            for op in self.store.pending_operations() {
                if op.stage == SplitPhaseStage::Received {
                    candidates.push(SimCandidate::StorageCommit { op_id: op.id });
                } else if op.stage == SplitPhaseStage::Committed {
                    candidates.push(SimCandidate::StorageDeliver { op_id: op.id });
                }
            }
        }

        // 7. Fire Timers
        for (node_idx, node) in self.nodes.iter().enumerate() {
            for (timer_idx, timer) in node.armed_timers.iter().enumerate() {
                if timer.at_mono_ms <= self.virtual_time_ms {
                    candidates.push(SimCandidate::FireTimer {
                        node_idx,
                        timer_idx,
                    });
                }
            }
        }

        // If no candidate is runnable but armed timers exist in the future,
        // advance time directly to the earliest active timer:
        if candidates.is_empty() {
            let mut min_timer = crate::asyncrt::next_virtual_timer_deadline();
            for node in &self.nodes {
                let has_pending_effects = !node.pending_effects.is_empty();
                for timer in &node.armed_timers {
                    let is_active_timer = match timer.timer {
                        celld_logic::Timer::NodeLeaseRenew { .. }
                        | celld_logic::Timer::NodeLeaseFence { .. } => false,
                        celld_logic::Timer::OperationDeadline { .. } => has_pending_effects,
                        _ => true,
                    };
                    if is_active_timer && timer.at_mono_ms > self.virtual_time_ms {
                        min_timer =
                            Some(min_timer.map_or(timer.at_mono_ms, |t: u64| t.min(timer.at_mono_ms)));
                    }
                }
            }
            if let Some(target) = min_timer {
                let delta = target.saturating_sub(self.virtual_time_ms);
                self.advance_time(delta);
                for (node_idx, node) in self.nodes.iter().enumerate() {
                    for (timer_idx, timer) in node.armed_timers.iter().enumerate() {
                        if timer.at_mono_ms <= self.virtual_time_ms {
                            candidates.push(SimCandidate::FireTimer {
                                node_idx,
                                timer_idx,
                            });
                        }
                    }
                }
            }
        }

        candidates
    }

    pub fn completed(&self) -> bool {
        if self.step_count >= self.max_steps {
            return true;
        }
        if !self.pending_actions.is_empty() {
            return false;
        }
        if !self.nodes.is_empty() && !self.store.pending_operations().is_empty() {
            return false;
        }
        if crate::asyncrt::next_virtual_timer_deadline().is_some() {
            return false;
        }
        for node in &self.nodes {
            if node.staged_message.is_some()
                || !node.mailbox_rx.is_empty()
                || !node.pending_effects.is_empty()
                || !node.completed_effects.is_empty()
            {
                return false;
            }
            for timer in &node.armed_timers {
                if timer.at_mono_ms <= self.virtual_time_ms {
                    return false;
                }
                if !matches!(
                    timer.timer,
                    celld_logic::Timer::NodeLeaseRenew { .. }
                        | celld_logic::Timer::NodeLeaseFence { .. }
                        | celld_logic::Timer::OperationDeadline { .. }
                ) {
                    return false;
                }
            }
        }
        true
    }

    pub fn choose<T>(&mut self, candidates: &[T]) -> usize {
        assert!(
            !candidates.is_empty(),
            "Cannot choose from empty candidate actions"
        );
        self.rng.gen_range(0..candidates.len())
    }

    pub fn check_invariants(&self) -> Result<(), InvariantViolation> {
        // 1. Actor Safety Oracle on all nodes
        for node in &self.nodes {
            ActorSafetyOracle::check_state(node.actor.state_for_world())?;
        }

        // 2. Single Writer Oracle across live states
        let states: Vec<&celld_logic::State> =
            self.nodes.iter().map(|n| n.actor.state_for_world()).collect();
        SingleWriterOracle::check_live_states(&states)?;

        // 3. Registered Oracles
        for oracle in &self.oracles {
            oracle.check()?;
        }
        Ok(())
    }

    async fn execute_candidate(&mut self, candidate: SimCandidate) -> anyhow::Result<()> {
        match candidate {
            SimCandidate::ScheduledAction(idx) => {
                let action = self.pending_actions.remove(idx).unwrap();
                self.execution_trace
                    .push(format!("action:{}", action.name));
                (action.execute)(self)?;
            }
            SimCandidate::ActorMailbox { node_idx } => {
                let msg = self.nodes[node_idx].staged_message.take().unwrap();
                self.execution_trace
                    .push(format!("node[{node_idx}]:mailbox"));
                let mut out = StepOutput::default();
                self.nodes[node_idx]
                    .actor
                    .step(ActorInput::Message(msg), &mut out);
                let effects = out.take_effects();
                self.nodes[node_idx].pending_effects.extend(effects);
                self.nodes[node_idx].install_timers(out.timers);
            }
            SimCandidate::PollEffect {
                node_idx,
                effect_idx,
            } => {
                let mut effect = self.nodes[node_idx]
                    .pending_effects
                    .remove(effect_idx)
                    .unwrap();
                self.execution_trace
                    .push(format!("node[{node_idx}]:poll_effect:{effect_idx}"));
                let waker = futures_util::task::noop_waker();
                let mut cx = std::task::Context::from_waker(&waker);
                let mut poll_res = effect.as_mut().poll(&mut cx);
                for _ in 0..50 {
                    if poll_res.is_ready() || !self.store.pending_operations().is_empty() {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_micros(50));
                    poll_res = effect.as_mut().poll(&mut cx);
                }
                match poll_res {
                    std::task::Poll::Ready(completed) => {
                        self.nodes[node_idx].completed_effects.push_back(completed);
                    }
                    std::task::Poll::Pending => {
                        self.nodes[node_idx].pending_effects.push_back(effect);
                    }
                }
            }
            SimCandidate::DeliverEffect { node_idx } => {
                let completed = self.nodes[node_idx]
                    .completed_effects
                    .pop_front()
                    .unwrap();
                self.execution_trace
                    .push(format!("node[{node_idx}]:deliver_effect"));
                let mut out = StepOutput::default();
                self.nodes[node_idx]
                    .actor
                    .step(ActorInput::Completed(completed), &mut out);
                let effects = out.take_effects();
                self.nodes[node_idx].pending_effects.extend(effects);
                self.nodes[node_idx].install_timers(out.timers);
            }
            SimCandidate::StorageCommit { op_id } => {
                self.execution_trace
                    .push(format!("storage:commit:{op_id}"));
                self.store
                    .commit_op(op_id)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            SimCandidate::StorageDeliver { op_id } => {
                self.execution_trace
                    .push(format!("storage:deliver:{op_id}"));
                self.store
                    .deliver_op(op_id)
                    .await
                    .map_err(|e| anyhow::anyhow!("{e}"))?;
            }
            SimCandidate::FireTimer {
                node_idx,
                timer_idx,
            } => {
                let arm = self.nodes[node_idx].armed_timers.remove(timer_idx);
                self.execution_trace
                    .push(format!("node[{node_idx}]:fire_timer:{:?}", arm.slot));
                if self.nodes[node_idx]
                    .actor
                    .fire_timer_slot_for_world(&arm.slot, arm.ordinal)
                {
                    let mut out = StepOutput::default();
                    self.nodes[node_idx]
                        .actor
                        .step(ActorInput::TimerFired(arm.timer), &mut out);
                    let effects = out.take_effects();
                    self.nodes[node_idx].pending_effects.extend(effects);
                    self.nodes[node_idx].install_timers(out.timers);
                }
            }
        }
        Ok(())
    }

    pub fn step(&mut self) -> Result<bool, InvariantViolation> {
        let candidates = self.available_candidates();
        if candidates.is_empty() || self.step_count >= self.max_steps {
            return Ok(false);
        }

        let chosen_idx = self.choose(&candidates);
        let candidate = candidates[chosen_idx].clone();
        self.step_count += 1;

        let res = match tokio::runtime::Handle::try_current() {
            Ok(handle) => match handle.runtime_flavor() {
                tokio::runtime::RuntimeFlavor::MultiThread => {
                    tokio::task::block_in_place(|| {
                        handle.block_on(self.execute_candidate(candidate))
                    })
                }
                _ => futures_util::FutureExt::now_or_never(self.execute_candidate(candidate))
                    .unwrap_or_else(|| Ok(())),
            },
            Err(_) => {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(self.execute_candidate(candidate))
            }
        };

        if let Err(e) = res {
            return Err(InvariantViolation::ActorSafety {
                reason: format!("Candidate execution error: {e}"),
            });
        }

        self.check_invariants()?;
        Ok(true)
    }

    pub async fn step_async(&mut self) -> Result<bool, InvariantViolation> {
        tokio::task::yield_now().await;
        let candidates = self.available_candidates();
        if candidates.is_empty() || self.step_count >= self.max_steps {
            return Ok(false);
        }

        let chosen_idx = self.choose(&candidates);
        let candidate = candidates[chosen_idx].clone();
        self.step_count += 1;

        if let Err(e) = self.execute_candidate(candidate).await {
            return Err(InvariantViolation::ActorSafety {
                reason: format!("Candidate execution error: {e}"),
            });
        }

        self.check_invariants()?;
        Ok(true)
    }

    pub async fn step_storage_operation(&mut self) -> anyhow::Result<bool> {
        let pending = self.store.pending_operations();
        if pending.is_empty() {
            return Ok(false);
        }
        let idx = self.rng.gen_range(0..pending.len());
        let op = &pending[idx];
        let op_id = op.id;
        match op.stage {
            SplitPhaseStage::Received => {
                self.store.commit_op(op_id).await?;
                self.execution_trace.push(format!("storage:commit:{op_id}"));
            }
            SplitPhaseStage::Committed => {
                self.store.deliver_op(op_id).await?;
                self.execution_trace
                    .push(format!("storage:deliver:{op_id}"));
            }
            _ => {}
        }
        Ok(true)
    }

    pub fn check_completion(&self) -> Result<(), String> {
        if !self.pending_actions.is_empty() {
            return Err(format!(
                "Simulation did not drain all actions; {} actions remain",
                self.pending_actions.len()
            ));
        }
        let pending_ops = self.store.pending_operations();
        if !pending_ops.is_empty() {
            return Err(format!(
                "Simulation has {} pending split-phase storage operations undelivered",
                pending_ops.len()
            ));
        }
        Ok(())
    }

    pub fn run_simulation(&mut self) -> Result<(), InvariantViolation> {
        while !self.completed() {
            if !self.step()? {
                break;
            }
        }
        self.check_invariants()
    }

    pub async fn run_simulation_async(&mut self) -> Result<(), InvariantViolation> {
        while !self.completed() {
            if !self.step_async().await? {
                break;
            }
        }
        self.check_invariants()
    }
}
