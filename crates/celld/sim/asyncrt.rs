// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Simulation execution facade for celld.
//
// Provides deterministic virtual clocks, reproducible PRNG streams, and task scheduling
// for simulation testing while maintaining full compatibility with the production asyncrt interface.

use crate::host_services::HostServices;
use rand::rngs::StdRng;
use rand::{CryptoRng, RngCore, SeedableRng};
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::task::{Context, Poll};
use std::thread::ThreadId;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static PROCESS_DOMAIN: OnceLock<ProductionDomain> = OnceLock::new();
static FALLBACK_SERVICES: OnceLock<Arc<HostServices>> = OnceLock::new();
static RUNTIME_SERVICES: OnceLock<Mutex<HashMap<tokio::runtime::Id, Weak<HostServices>>>> =
    OnceLock::new();
static SELECT_STATE: OnceLock<AtomicU64> = OnceLock::new();
static RNG_STREAMS: OnceLock<Mutex<HashMap<&'static str, u64>>> = OnceLock::new();

// Simulation controls
static VIRTUAL_WALL_MS: AtomicI64 = AtomicI64::new(-1);
static VIRTUAL_MONO_MS: AtomicI64 = AtomicI64::new(-1);
static SIMULATION_SEED: AtomicU64 = AtomicU64::new(0);

struct VirtualTimerEntry {
    deadline_ms: u64,
    waker: std::task::Waker,
}
static VIRTUAL_TIMERS: Mutex<Vec<VirtualTimerEntry>> = Mutex::new(Vec::new());

#[derive(Clone, Debug)]
struct SimOwner {
    thread: ThreadId,
    runtime: Option<tokio::runtime::Id>,
    depth: usize,
}

static SIM_OWNER: OnceLock<(Mutex<Option<SimOwner>>, Condvar)> = OnceLock::new();

fn sim_owner_lock() -> &'static (Mutex<Option<SimOwner>>, Condvar) {
    SIM_OWNER.get_or_init(|| (Mutex::new(None), Condvar::new()))
}

fn current_runtime_id() -> Option<tokio::runtime::Id> {
    tokio::runtime::Handle::try_current().ok().map(|h| h.id())
}

fn in_simulation_context() -> bool {
    let (lock, _) = sim_owner_lock();
    let owner = match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    let Some(owner) = owner.as_ref() else {
        return false;
    };
    let cur_thread = std::thread::current().id();
    if owner.thread == cur_thread {
        return true;
    }
    let cur_rt = current_runtime_id();
    owner.runtime.is_some() && owner.runtime == cur_rt
}

pub struct SimClockGuard {
    _private: (),
}

impl Drop for SimClockGuard {
    fn drop(&mut self) {
        let (lock, cvar) = sim_owner_lock();
        let mut guard = match lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(owner) = guard.as_mut() {
            owner.depth = owner.depth.saturating_sub(1);
            if owner.depth == 0 {
                *guard = None;
                set_sim_mono_ms(None);
                set_sim_wall_ms(None);
                clear_simulation_seed();
                cvar.notify_all();
            }
        }
    }
}

pub fn enter_simulation() -> SimClockGuard {
    let (lock, cvar) = sim_owner_lock();
    let cur_thread = std::thread::current().id();
    let cur_rt = current_runtime_id();
    let mut guard = match lock.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    loop {
        match guard.as_mut() {
            None => {
                *guard = Some(SimOwner {
                    thread: cur_thread,
                    runtime: cur_rt,
                    depth: 1,
                });
                break;
            }
            Some(owner) if owner.thread == cur_thread && owner.runtime == cur_rt => {
                owner.depth += 1;
                break;
            }
            Some(_) => {
                guard = match cvar.wait(guard) {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };
            }
        }
    }
    SimClockGuard { _private: () }
}

#[derive(Clone, Debug)]
pub struct SpawnRecord {
    pub file: &'static str,
    pub line: u32,
    pub root: String,
}
static SPAWN_RECORDS: Mutex<Vec<SpawnRecord>> = Mutex::new(Vec::new());

pub fn recorded_spawn_callers() -> Vec<SpawnRecord> {
    SPAWN_RECORDS.lock().unwrap().clone()
}

fn wake_all_virtual_timers() {
    let entries: Vec<VirtualTimerEntry> = {
        let mut timers = VIRTUAL_TIMERS.lock().unwrap();
        std::mem::take(&mut *timers)
    };
    for entry in entries {
        entry.waker.wake();
    }
}

fn wake_due_virtual_timers(now_mono: u64) {
    let mut timers = VIRTUAL_TIMERS.lock().unwrap();
    let mut i = 0;
    while i < timers.len() {
        if timers[i].deadline_ms <= now_mono {
            let entry = timers.swap_remove(i);
            entry.waker.wake();
        } else {
            i += 1;
        }
    }
}

pub fn next_virtual_timer_deadline() -> Option<u64> {
    let now = mono_ms();
    let timers = VIRTUAL_TIMERS.lock().unwrap();
    timers
        .iter()
        .filter(|e| e.deadline_ms > now)
        .map(|e| e.deadline_ms)
        .min()
}

thread_local! {
    static SPAWNS: RefCell<Vec<Spawn>> = const { RefCell::new(Vec::new()) };
}

pub struct ProductionDomain {
    owner: Arc<ProductionDomainOwner>,
    services: Arc<HostServices>,
    filesystem: Arc<dyn celld_ltx::FileSystem>,
    next_core_request: AtomicU64,
    next_async_op: AtomicU64,
    process_tag: u64,
}

impl ProductionDomain {
    fn new(handle: tokio::runtime::Handle) -> Self {
        let owner = Arc::new(ProductionDomainOwner::new(handle));
        let token = DomainToken::new(&owner);
        let services = Arc::new(HostServices::production());
        services.bind_domain(token.clone());
        Self {
            owner,
            services,
            filesystem: Arc::new(celld_ltx::DirectFileSystem),
            next_core_request: AtomicU64::new(1),
            next_async_op: AtomicU64::new(1),
            process_tag: 1,
        }
    }
}

fn current_domain() -> &'static ProductionDomain {
    PROCESS_DOMAIN.get_or_init(|| {
        let rt = test_runtime();
        ProductionDomain::new(rt.handle().clone())
    })
}

pub struct ProductionDomainOwner {
    handle: tokio::runtime::Handle,
    started_at: Instant,
}

impl ProductionDomainOwner {
    fn new(handle: tokio::runtime::Handle) -> Self {
        Self {
            handle,
            started_at: Instant::now(),
        }
    }
}

/// A cloneable capability for scheduling work on one execution domain.
#[derive(Clone)]
pub(crate) struct DomainToken {
    inner: Weak<ProductionDomainOwner>,
}

/// The execution domain no longer accepts work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DomainClosed;

impl fmt::Display for DomainClosed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("execution domain is closed")
    }
}

impl std::error::Error for DomainClosed {}

impl DomainToken {
    fn new(owner: &Arc<ProductionDomainOwner>) -> Self {
        Self {
            inner: Arc::downgrade(owner),
        }
    }

    fn owner(&self) -> Result<Arc<ProductionDomainOwner>, DomainClosed> {
        self.inner.upgrade().ok_or(DomainClosed)
    }

    pub(crate) fn same_owner(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.inner, &other.inner)
    }

    pub(crate) fn mono_ms(&self) -> Result<u64, DomainClosed> {
        if in_simulation_context() {
            let sim_mono = VIRTUAL_MONO_MS.load(Ordering::Relaxed);
            if sim_mono >= 0 {
                return Ok(sim_mono as u64);
            }
        }
        Ok(self.owner()?.started_at.elapsed().as_millis() as u64)
    }

    pub(crate) fn sleep_until(&self, deadline_ms: u64) -> Result<Sleep, DomainClosed> {
        let _ = self.owner()?;
        Ok(crate::asyncrt::sleep_until(deadline_ms))
    }

    #[track_caller]
    pub(crate) fn spawn_detached<T, F>(
        &self,
        root: impl Into<String>,
        future: F,
    ) -> Result<TaskHandle<T>, DomainClosed>
    where
        T: Send + 'static,
        F: Future<Output = T> + Send + 'static,
    {
        let caller = std::panic::Location::caller();
        SPAWN_RECORDS.lock().unwrap().push(SpawnRecord {
            file: caller.file(),
            line: caller.line(),
            root: root.into(),
        });
        let owner = self.owner()?;
        Ok(TaskHandle {
            inner: owner.handle.spawn(future),
        })
    }
}

/// A normalized task panic returned by a typed task handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskPanic {
    pub message: String,
}

impl fmt::Display for TaskPanic {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TaskPanic {}

/// A typed join handle for one production task.
pub struct TaskHandle<T> {
    inner: tokio::task::JoinHandle<T>,
}

impl<T> Unpin for TaskHandle<T> {}

impl<T> TaskHandle<T> {
    /// Detach the task from its join handle.
    pub fn detach(self) {}
}

impl<T> Future for TaskHandle<T> {
    type Output = Result<T, TaskPanic>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().inner)
            .poll(context)
            .map(|result| {
                result.map_err(|error| TaskPanic {
                    message: error.to_string(),
                })
            })
    }
}

/// Install the process runtime handle.
pub fn set_host_handle(handle: tokio::runtime::Handle) {
    let _ = PROCESS_DOMAIN.set(ProductionDomain::new(handle));
}

pub fn test_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        crate::runtime::init_v8();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap();
        set_host_handle(rt.handle().clone());
        rt
    })
}

pub fn op_handle() -> tokio::runtime::Handle {
    current_domain().owner.handle.clone()
}

pub fn spawn<T, F>(future: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let handle = if in_simulation_context() {
        tokio::runtime::Handle::try_current()
            .unwrap_or_else(|_| current_domain().owner.handle.clone())
    } else {
        current_domain().owner.handle.clone()
    };
    TaskHandle {
        inner: handle.spawn(future),
    }
}

pub fn blocking<T, F>(operation: F) -> TaskHandle<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    TaskHandle {
        inner: current_domain().owner.handle.spawn_blocking(operation),
    }
}

pub fn block_on<F>(future: F) -> F::Output
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    current_domain().owner.handle.block_on(future)
}

pub fn fs() -> Arc<dyn celld_ltx::FileSystem> {
    current_domain().filesystem.clone()
}

pub fn filesystem_name_max(path: &std::path::Path) -> std::io::Result<Option<i64>> {
    let directory = std::fs::File::open(path)?;
    nix::unistd::fpathconf(&directory, nix::unistd::PathconfVar::NAME_MAX).map_err(Into::into)
}

pub fn wall_ms() -> i64 {
    if in_simulation_context() {
        let sim_wall = VIRTUAL_WALL_MS.load(Ordering::Relaxed);
        if sim_wall >= 0 {
            return sim_wall;
        }
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

pub fn mono_ms() -> u64 {
    if in_simulation_context() {
        let sim_mono = VIRTUAL_MONO_MS.load(Ordering::Relaxed);
        if sim_mono >= 0 {
            return sim_mono as u64;
        }
    }
    current_domain().owner.started_at.elapsed().as_millis() as u64
}

pub fn mono_us() -> u64 {
    if in_simulation_context() {
        let sim_mono = VIRTUAL_MONO_MS.load(Ordering::Relaxed);
        if sim_mono >= 0 {
            return (sim_mono as u64) * 1000;
        }
    }
    current_domain().owner.started_at.elapsed().as_micros() as u64
}

// Simulation time control helpers
pub fn set_sim_wall_ms(ms: Option<i64>) {
    VIRTUAL_WALL_MS.store(ms.unwrap_or(-1), Ordering::Relaxed);
}

pub fn set_sim_mono_ms(ms: Option<u64>) {
    VIRTUAL_MONO_MS.store(ms.map(|m| m as i64).unwrap_or(-1), Ordering::SeqCst);
    if let Some(now) = ms {
        wake_due_virtual_timers(now);
    } else {
        wake_all_virtual_timers();
    }
}

pub fn advance_sim_mono_ms(delta_ms: u64) {
    let current = mono_ms();
    let new_mono = current.saturating_add(delta_ms);
    set_sim_mono_ms(Some(new_mono));
}

pub fn seed_simulation(seed: u64) {
    SIMULATION_SEED.store(seed, Ordering::Relaxed);
    SELECT_STATE
        .get_or_init(|| AtomicU64::new(seed))
        .store(seed, Ordering::Relaxed);
    if let Some(streams) = RNG_STREAMS.get() {
        streams.lock().unwrap().clear();
    }
    wake_all_virtual_timers();
}

pub fn clear_simulation_seed() {
    SIMULATION_SEED.store(0, Ordering::Relaxed);
    if let Some(streams) = RNG_STREAMS.get() {
        streams.lock().unwrap().clear();
    }
}

pub fn rng(consumer: &'static str) -> rng::Stream {
    let seed = if in_simulation_context() {
        SIMULATION_SEED.load(Ordering::Relaxed)
    } else {
        0
    };
    if seed != 0 {
        let seq = {
            let mut streams = RNG_STREAMS
                .get_or_init(|| Mutex::new(HashMap::new()))
                .lock()
                .unwrap();
            let count = streams.entry(consumer).or_insert(0);
            let cur = *count;
            *count = count.wrapping_add(1);
            cur
        };
        let mut h = seed;
        for b in consumer.bytes() {
            h = h.wrapping_mul(31).wrapping_add(u64::from(b));
        }
        h = mix_select(h ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        rng::Stream::seeded(h)
    } else {
        rng::Stream::production()
    }
}

fn mix_select(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub fn select_start(branches: u32) -> u32 {
    debug_assert!(branches > 0);
    let state = SELECT_STATE
        .get_or_init(|| AtomicU64::new(rand::rngs::OsRng.next_u64()))
        .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
        .wrapping_add(0x9e37_79b9_7f4a_7c15);
    (mix_select(state) % u64::from(branches)) as u32
}

pub fn process_tag() -> u64 {
    current_domain().process_tag
}

pub fn next_core_request() -> u64 {
    current_domain()
        .next_core_request
        .fetch_add(1, Ordering::Relaxed)
}

pub fn services() -> Arc<HostServices> {
    PROCESS_DOMAIN
        .get()
        .map(|domain| domain.services.clone())
        .unwrap_or_else(|| {
            FALLBACK_SERVICES
                .get_or_init(|| Arc::new(HostServices::production()))
                .clone()
        })
}

pub(crate) fn runtime_services() -> Arc<HostServices> {
    if let Some(domain) = PROCESS_DOMAIN.get() {
        return domain.services.clone();
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return services();
    };
    let mut runtimes = RUNTIME_SERVICES
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap();
    runtimes.retain(|_, services| {
        services.upgrade().is_some_and(|services| {
            services
                .domain_token()
                .is_some_and(|domain| domain.mono_ms().is_ok())
        })
    });
    if let Some(services) = runtimes.get(&handle.id()).and_then(Weak::upgrade) {
        return services;
    }
    let owner = Arc::new(ProductionDomainOwner::new(handle.clone()));
    let token = DomainToken::new(&owner);
    let services = Arc::new(HostServices::production());
    services.bind_domain(token);
    let anchor_services = services.clone();
    let anchor_owner = owner;
    handle.spawn(async move {
        std::future::pending::<()>().await;
        drop((anchor_services, anchor_owner));
    });
    runtimes.insert(handle.id(), Arc::downgrade(&services));
    services
}

pub type Sleep = Pin<Box<dyn Future<Output = ()> + Send>>;

pub fn sleep_until(deadline_ms: u64) -> Sleep {
    if in_simulation_context() && VIRTUAL_MONO_MS.load(Ordering::Relaxed) >= 0 {
        let mut real_fallback: Option<Sleep> = None;
        Box::pin(poll_fn(move |cx| {
            if let Some(real) = real_fallback.as_mut() {
                return real.as_mut().poll(cx);
            }
            if !in_simulation_context() || VIRTUAL_MONO_MS.load(Ordering::Relaxed) < 0 {
                let wait = Duration::from_millis(deadline_ms.saturating_sub(mono_ms()));
                let mut real = Box::pin(tokio::time::sleep(wait)) as Sleep;
                let poll = real.as_mut().poll(cx);
                if poll.is_pending() {
                    real_fallback = Some(real);
                }
                return poll;
            }
            let now = mono_ms();
            if now >= deadline_ms {
                Poll::Ready(())
            } else {
                let mut timers = VIRTUAL_TIMERS.lock().unwrap();
                if let Some(existing) = timers
                    .iter_mut()
                    .find(|e| e.deadline_ms == deadline_ms && e.waker.will_wake(cx.waker()))
                {
                    existing.waker.clone_from(cx.waker());
                } else {
                    timers.push(VirtualTimerEntry {
                        deadline_ms,
                        waker: cx.waker().clone(),
                    });
                }
                Poll::Pending
            }
        }))
    } else {
        let wait = Duration::from_millis(deadline_ms.saturating_sub(mono_ms()));
        Box::pin(tokio::time::sleep(wait))
    }
}

pub fn sleep(duration: Duration) -> Sleep {
    sleep_until(mono_ms().saturating_add(duration.as_millis() as u64))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

pub async fn timeout_at<F>(deadline_ms: u64, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    let mut future = Box::pin(future);
    let mut deadline = sleep_until(deadline_ms);
    poll_fn(move |context| {
        if let Poll::Ready(output) = future.as_mut().poll(context) {
            return Poll::Ready(Ok(output));
        }
        if mono_ms() >= deadline_ms {
            return Poll::Ready(Err(Elapsed));
        }
        if deadline.as_mut().poll(context).is_ready() {
            return Poll::Ready(Err(Elapsed));
        }
        Poll::Pending
    })
    .await
}

pub async fn timeout<F>(duration: Duration, future: F) -> Result<F::Output, Elapsed>
where
    F: Future,
{
    timeout_at(
        mono_ms().saturating_add(duration.as_millis() as u64),
        future,
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissedTickBehavior {
    Burst,
    Delay,
    Skip,
}

pub struct Interval {
    next_ms: u64,
    period_ms: u64,
    behavior: MissedTickBehavior,
}

impl Interval {
    pub fn set_missed_tick_behavior(&mut self, behavior: MissedTickBehavior) {
        self.behavior = behavior;
    }

    pub async fn tick(&mut self) {
        sleep_until(self.next_ms).await;
        let now = mono_ms();
        self.next_ms = match self.behavior {
            MissedTickBehavior::Burst => self.next_ms.saturating_add(self.period_ms),
            MissedTickBehavior::Delay => now.saturating_add(self.period_ms),
            MissedTickBehavior::Skip => {
                let missed = now.saturating_sub(self.next_ms) / self.period_ms.max(1);
                self.next_ms
                    .saturating_add(missed.saturating_add(1).saturating_mul(self.period_ms))
            }
        };
    }
}

pub fn interval(period: Duration) -> Interval {
    Interval {
        next_ms: mono_ms(),
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}

pub fn interval_at(start_ms: u64, period: Duration) -> Interval {
    Interval {
        next_ms: start_ms,
        period_ms: period.as_millis().max(1) as u64,
        behavior: MissedTickBehavior::Burst,
    }
}

/// The output of one asynchronous JavaScript operation.
pub enum OpOut {
    Str(String),
    Bytes(Vec<u8>),
    ArrayBuffer(Vec<u8>),
}

impl From<String> for OpOut {
    fn from(value: String) -> Self {
        Self::Str(value)
    }
}

impl From<Vec<u8>> for OpOut {
    fn from(value: Vec<u8>) -> Self {
        Self::Bytes(value)
    }
}

pub type OpFuture = Pin<Box<dyn Future<Output = Result<OpOut, String>> + Send>>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpLifetime {
    Handler,
    IoContext,
    Unrefed,
}

struct Spawn {
    id: u64,
    future: OpFuture,
    lifetime: OpLifetime,
    owner: Option<u64>,
}

fn enqueue_with_lifetime<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
    lifetime: OpLifetime,
) -> u64 {
    let id = current_domain()
        .next_async_op
        .fetch_add(1, Ordering::Relaxed);
    let future: OpFuture = Box::pin(async move { future.await.map(Into::into) });
    SPAWNS.with(|spawns| {
        spawns.borrow_mut().push(Spawn {
            id,
            future,
            lifetime,
            owner: None,
        })
    });
    id
}

pub fn spawn_count() -> usize {
    SPAWNS.with(|spawns| spawns.borrow().len())
}

pub fn attribute_spawns(from: usize, owner: u64) {
    SPAWNS.with(|spawns| {
        for spawn in spawns.borrow_mut().iter_mut().skip(from) {
            spawn.owner.get_or_insert(owner);
        }
    });
}

pub fn enqueue<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Handler)
}

pub(crate) fn enqueue_io_context<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::IoContext)
}

pub(crate) fn enqueue_unrefed<T: Into<OpOut>>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> u64 {
    enqueue_with_lifetime(future, OpLifetime::Unrefed)
}

pub fn drain_spawns() -> Vec<(u64, OpFuture, OpLifetime, Option<u64>)> {
    SPAWNS.with(|spawns| {
        spawns
            .borrow_mut()
            .drain(..)
            .map(|spawn| (spawn.id, spawn.future, spawn.lifetime, spawn.owner))
            .collect()
    })
}

pub use crate::__celld_domain_select as select;
pub use crate::__celld_domain_select_biased as select_biased;

pub mod rng {
    use super::*;

    pub enum StreamInner {
        Production,
        Seeded(StdRng),
    }

    pub struct Stream {
        inner: StreamInner,
    }

    impl Stream {
        pub(super) fn production() -> Self {
            Self {
                inner: StreamInner::Production,
            }
        }

        pub(super) fn seeded(seed: u64) -> Self {
            Self {
                inner: StreamInner::Seeded(StdRng::seed_from_u64(seed)),
            }
        }
    }

    impl RngCore for Stream {
        fn next_u32(&mut self) -> u32 {
            match &mut self.inner {
                StreamInner::Production => rand::rngs::OsRng.next_u32(),
                StreamInner::Seeded(rng) => rng.next_u32(),
            }
        }

        fn next_u64(&mut self) -> u64 {
            match &mut self.inner {
                StreamInner::Production => rand::rngs::OsRng.next_u64(),
                StreamInner::Seeded(rng) => rng.next_u64(),
            }
        }

        fn fill_bytes(&mut self, destination: &mut [u8]) {
            match &mut self.inner {
                StreamInner::Production => rand::rngs::OsRng.fill_bytes(destination),
                StreamInner::Seeded(rng) => rng.fill_bytes(destination),
            }
        }

        fn try_fill_bytes(&mut self, destination: &mut [u8]) -> Result<(), rand::Error> {
            self.fill_bytes(destination);
            Ok(())
        }
    }

    impl CryptoRng for Stream {}
}
