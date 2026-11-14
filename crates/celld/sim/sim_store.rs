// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Deterministic split-phase simulated ObjectStore for celld.
//
// Models cloud storage (S3 / R2 / GCS) with explicit split-phase stages:
// 1. Upload / Send: client submits data to storage (Received)
// 2. Commit: storage persists data (Committed)
// 3. Delivery: storage returns receipt / response to client (Delivered)
//
// In split-phase mode, calls to put, put_opts, and delete enqueue an active
// operation and await a delivery notification. Concurrent simulation tasks can
// interleave between stages.
//
// Supports deterministic fault injection:
// - PreconditionFailed (concurrency conflict)
// - TooManyRequests (rate limiting / throttling)
// - Ambiguous writes (storage commits, but delivery fails / times out)
// - Dropped requests

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SimStorageFault {
    None,
    PreconditionFailed,
    TooManyRequests,
    AmbiguousWrite,
    DroppedRequest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitPhaseStage {
    /// Stage 1: Operation enqueued/received by storage
    Received,
    /// Stage 2: Operation committed to durable storage
    Committed,
    /// Stage 3: Storage response delivered to celld
    Delivered,
}

#[derive(Clone, Debug)]
pub struct PendingStorageOp {
    pub id: u64,
    pub path: Path,
    pub op_type: String,
    pub stage: SplitPhaseStage,
}

enum PendingOpAction {
    Put {
        location: Path,
        payload: PutPayload,
        opts: Option<PutOptions>,
    },
    Delete {
        location: Path,
    },
    Finished,
}

enum PendingOpSender {
    Put(oneshot::Sender<Result<PutResult>>),
    Delete(oneshot::Sender<Result<()>>),
}

enum PendingOpResult {
    Put(Result<PutResult>),
    Delete(Result<()>),
}

struct ActiveOp {
    id: u64,
    path: Path,
    op_type: String,
    stage: SplitPhaseStage,
    action: PendingOpAction,
    sender: Option<PendingOpSender>,
    commit_result: Option<PendingOpResult>,
}

struct SimStoreInner {
    backing: InMemory,
    fault: Mutex<SimStorageFault>,
    split_phase_enabled: AtomicBool,
    next_op_id: AtomicU64,
    pending_ops: Mutex<Vec<ActiveOp>>,
    op_history: Mutex<Vec<PendingStorageOp>>,
    committed_paths: Mutex<std::collections::BTreeSet<String>>,
}

#[derive(Clone)]
pub struct SimStore {
    inner: Arc<SimStoreInner>,
}

impl SimStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(SimStoreInner {
                backing: InMemory::new(),
                fault: Mutex::new(SimStorageFault::None),
                split_phase_enabled: AtomicBool::new(false),
                next_op_id: AtomicU64::new(1),
                pending_ops: Mutex::new(Vec::new()),
                op_history: Mutex::new(Vec::new()),
                committed_paths: Mutex::new(std::collections::BTreeSet::new()),
            }),
        }
    }

    pub fn list_committed_paths(&self, prefix: &str) -> Vec<String> {
        let paths = self.inner.committed_paths.lock().unwrap();
        paths
            .iter()
            .filter(|p| p.starts_with(prefix))
            .cloned()
            .collect()
    }

    pub fn set_fault(&self, fault: SimStorageFault) {
        *self.inner.fault.lock().unwrap() = fault;
    }

    pub fn set_split_phase(&self, enabled: bool) {
        self.inner.split_phase_enabled.store(enabled, Ordering::SeqCst);
    }

    pub fn next_op_id(&self) -> u64 {
        self.inner.next_op_id.fetch_add(1, Ordering::SeqCst)
    }

    pub fn record_op(&self, path: Path, op_type: &str, stage: SplitPhaseStage) -> u64 {
        let id = self.next_op_id();
        let op = PendingStorageOp {
            id,
            path,
            op_type: op_type.to_string(),
            stage,
        };
        self.inner.op_history.lock().unwrap().push(op);
        id
    }

    pub fn pending_operations(&self) -> Vec<PendingStorageOp> {
        self.inner
            .pending_ops
            .lock()
            .unwrap()
            .iter()
            .map(|op| PendingStorageOp {
                id: op.id,
                path: op.path.clone(),
                op_type: op.op_type.clone(),
                stage: op.stage,
            })
            .collect()
    }

    pub fn operation_history(&self) -> Vec<PendingStorageOp> {
        self.inner.op_history.lock().unwrap().clone()
    }

    /// Commit the specified operation to backing storage (Stage 2).
    /// Does not yet deliver the response to the awaiting caller.
    pub async fn commit_op(&self, id: u64) -> Result<()> {
        let (action, fault) = {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            let Some(op) = pending.iter_mut().find(|op| op.id == id) else {
                return Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: format!("No pending op with id {id}").into(),
                });
            };
            if op.stage == SplitPhaseStage::Committed || op.stage == SplitPhaseStage::Delivered {
                return Ok(());
            }
            let fault = *self.inner.fault.lock().unwrap();
            let action = std::mem::replace(&mut op.action, PendingOpAction::Finished);
            (action, fault)
        };

        let result = match fault {
            SimStorageFault::PreconditionFailed => match action {
                PendingOpAction::Put { .. } => PendingOpResult::Put(Err(object_store::Error::Precondition {
                    path: String::new(),
                    source: "Simulated PreconditionFailed".into(),
                })),
                PendingOpAction::Delete { .. } => PendingOpResult::Delete(Err(object_store::Error::Precondition {
                    path: String::new(),
                    source: "Simulated PreconditionFailed".into(),
                })),
                PendingOpAction::Finished => return Ok(()),
            },
            SimStorageFault::TooManyRequests => match action {
                PendingOpAction::Put { .. } => PendingOpResult::Put(Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated TooManyRequests 429".into(),
                })),
                PendingOpAction::Delete { .. } => PendingOpResult::Delete(Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated TooManyRequests 429".into(),
                })),
                PendingOpAction::Finished => return Ok(()),
            },
            SimStorageFault::DroppedRequest => match action {
                PendingOpAction::Put { .. } => PendingOpResult::Put(Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated connection dropped".into(),
                })),
                PendingOpAction::Delete { .. } => PendingOpResult::Delete(Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated connection dropped".into(),
                })),
                PendingOpAction::Finished => return Ok(()),
            },
            SimStorageFault::None | SimStorageFault::AmbiguousWrite => match action {
                PendingOpAction::Put { location, payload, opts } => {
                    let res = if let Some(opts) = opts {
                        self.inner.backing.put_opts(&location, payload, opts).await
                    } else {
                        self.inner.backing.put(&location, payload).await
                    };
                    PendingOpResult::Put(res)
                }
                PendingOpAction::Delete { location } => {
                    let res = self.inner.backing.delete(&location).await;
                    PendingOpResult::Delete(res)
                }
                PendingOpAction::Finished => return Ok(()),
            },
        };

        {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            if let Some(op) = pending.iter_mut().find(|op| op.id == id) {
                op.stage = SplitPhaseStage::Committed;
                match &result {
                    PendingOpResult::Put(Ok(_)) => {
                        self.inner
                            .committed_paths
                            .lock()
                            .unwrap()
                            .insert(op.path.as_ref().to_string());
                    }
                    PendingOpResult::Delete(Ok(_)) => {
                        self.inner
                            .committed_paths
                            .lock()
                            .unwrap()
                            .remove(op.path.as_ref());
                    }
                    _ => {}
                }
                op.commit_result = Some(result);
                self.inner.op_history.lock().unwrap().push(PendingStorageOp {
                    id: op.id,
                    path: op.path.clone(),
                    op_type: op.op_type.clone(),
                    stage: SplitPhaseStage::Committed,
                });
            }
        }

        Ok(())
    }

    /// Deliver the completed operation response to the awaiting caller (Stage 3).
    pub async fn deliver_op(&self, id: u64) -> Result<()> {
        // Ensure op has been committed first
        self.commit_op(id).await?;

        let (sender, commit_res, op_info) = {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            let Some(pos) = pending.iter().position(|op| op.id == id) else {
                return Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: format!("No pending op with id {id}").into(),
                });
            };
            let mut op = pending.remove(pos);
            op.stage = SplitPhaseStage::Delivered;
            let op_info = PendingStorageOp {
                id: op.id,
                path: op.path.clone(),
                op_type: op.op_type.clone(),
                stage: SplitPhaseStage::Delivered,
            };
            (op.sender, op.commit_result, op_info)
        };

        self.inner.op_history.lock().unwrap().push(op_info);

        let fault = *self.inner.fault.lock().unwrap();

        if let (Some(sender), Some(res)) = (sender, commit_res) {
            match sender {
                PendingOpSender::Put(tx) => {
                    let final_res = if fault == SimStorageFault::AmbiguousWrite {
                        Err(object_store::Error::Generic {
                            store: "SimStore",
                            source: "Simulated ambiguous write delivery timeout".into(),
                        })
                    } else {
                        match res {
                            PendingOpResult::Put(r) => r,
                            _ => unreachable!(),
                        }
                    };
                    let _ = tx.send(final_res);
                }
                PendingOpSender::Delete(tx) => {
                    let final_res = if fault == SimStorageFault::AmbiguousWrite {
                        Err(object_store::Error::Generic {
                            store: "SimStore",
                            source: "Simulated ambiguous write delivery timeout".into(),
                        })
                    } else {
                        match res {
                            PendingOpResult::Delete(r) => r,
                            _ => unreachable!(),
                        }
                    };
                    let _ = tx.send(final_res);
                }
            }
        }

        Ok(())
    }

    pub async fn commit_and_deliver_op(&self, id: u64) -> Result<()> {
        self.commit_op(id).await?;
        self.deliver_op(id).await?;
        Ok(())
    }

    pub async fn deliver_all(&self) -> Result<()> {
        let ids: Vec<u64> = {
            let pending = self.inner.pending_ops.lock().unwrap();
            pending.iter().map(|op| op.id).collect()
        };
        for id in ids {
            self.deliver_op(id).await?;
        }
        Ok(())
    }

    fn check_fault(&self, is_write: bool) -> Result<()> {
        let fault = *self.inner.fault.lock().unwrap();
        match fault {
            SimStorageFault::None => Ok(()),
            SimStorageFault::PreconditionFailed => Err(object_store::Error::Precondition {
                path: String::new(),
                source: "Simulated PreconditionFailed".into(),
            }),
            SimStorageFault::TooManyRequests => Err(object_store::Error::Generic {
                store: "SimStore",
                source: "Simulated TooManyRequests 429".into(),
            }),
            SimStorageFault::DroppedRequest => Err(object_store::Error::Generic {
                store: "SimStore",
                source: "Simulated connection dropped".into(),
            }),
            SimStorageFault::AmbiguousWrite => {
                if is_write {
                    Err(object_store::Error::Generic {
                        store: "SimStore",
                        source: "Simulated ambiguous delivery timeout".into(),
                    })
                } else {
                    Ok(())
                }
            }
        }
    }
}

impl Default for SimStore {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for SimStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimStore").finish()
    }
}

impl fmt::Display for SimStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SimStore")
    }
}

#[async_trait]
impl ObjectStore for SimStore {
    async fn put(&self, location: &Path, payload: PutPayload) -> Result<PutResult> {
        if !self.inner.split_phase_enabled.load(Ordering::SeqCst) {
            self.record_op(location.clone(), "put", SplitPhaseStage::Received);
            let fault = *self.inner.fault.lock().unwrap();
            if fault == SimStorageFault::AmbiguousWrite {
                let _ = self.inner.backing.put(location, payload).await;
                self.inner
                    .committed_paths
                    .lock()
                    .unwrap()
                    .insert(location.as_ref().to_string());
                self.record_op(location.clone(), "put", SplitPhaseStage::Committed);
                return Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated ambiguous write delivery timeout".into(),
                });
            }
            self.check_fault(true)?;
            let res = self.inner.backing.put(location, payload).await?;
            self.inner
                .committed_paths
                .lock()
                .unwrap()
                .insert(location.as_ref().to_string());
            self.record_op(location.clone(), "put", SplitPhaseStage::Committed);
            self.record_op(location.clone(), "put", SplitPhaseStage::Delivered);
            return Ok(res);
        }

        let id = self.next_op_id();
        let (tx, rx) = oneshot::channel();
        let active_op = ActiveOp {
            id,
            path: location.clone(),
            op_type: "put".to_string(),
            stage: SplitPhaseStage::Received,
            action: PendingOpAction::Put {
                location: location.clone(),
                payload,
                opts: None,
            },
            sender: Some(PendingOpSender::Put(tx)),
            commit_result: None,
        };
        {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            pending.push(active_op);
            let mut history = self.inner.op_history.lock().unwrap();
            history.push(PendingStorageOp {
                id,
                path: location.clone(),
                op_type: "put".to_string(),
                stage: SplitPhaseStage::Received,
            });
        }
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(object_store::Error::Generic {
                store: "SimStore",
                source: "Split-phase operation cancelled".into(),
            }),
        }
    }

    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        if !self.inner.split_phase_enabled.load(Ordering::SeqCst) {
            self.record_op(location.clone(), "put_opts", SplitPhaseStage::Received);
            let fault = *self.inner.fault.lock().unwrap();
            if fault == SimStorageFault::AmbiguousWrite {
                let res = self.inner.backing.put_opts(location, payload, opts).await;
                if res.is_ok() {
                    self.inner
                        .committed_paths
                        .lock()
                        .unwrap()
                        .insert(location.as_ref().to_string());
                    self.record_op(location.clone(), "put_opts", SplitPhaseStage::Committed);
                }
                return Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated ambiguous write delivery timeout".into(),
                });
            }
            self.check_fault(true)?;
            let res = self.inner.backing.put_opts(location, payload, opts).await?;
            self.inner
                .committed_paths
                .lock()
                .unwrap()
                .insert(location.as_ref().to_string());
            self.record_op(location.clone(), "put_opts", SplitPhaseStage::Committed);
            self.record_op(location.clone(), "put_opts", SplitPhaseStage::Delivered);
            return Ok(res);
        }

        let id = self.next_op_id();
        let (tx, rx) = oneshot::channel();
        let active_op = ActiveOp {
            id,
            path: location.clone(),
            op_type: "put_opts".to_string(),
            stage: SplitPhaseStage::Received,
            action: PendingOpAction::Put {
                location: location.clone(),
                payload,
                opts: Some(opts),
            },
            sender: Some(PendingOpSender::Put(tx)),
            commit_result: None,
        };
        {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            pending.push(active_op);
            let mut history = self.inner.op_history.lock().unwrap();
            history.push(PendingStorageOp {
                id,
                path: location.clone(),
                op_type: "put_opts".to_string(),
                stage: SplitPhaseStage::Received,
            });
        }
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(object_store::Error::Generic {
                store: "SimStore",
                source: "Split-phase operation cancelled".into(),
            }),
        }
    }

    async fn put_multipart(&self, location: &Path) -> Result<Box<dyn MultipartUpload>> {
        self.check_fault(true)?;
        self.inner.backing.put_multipart(location).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.check_fault(true)?;
        self.inner.backing.put_multipart_opts(location, opts).await
    }

    async fn get(&self, location: &Path) -> Result<GetResult> {
        self.record_op(location.clone(), "get", SplitPhaseStage::Received);
        self.check_fault(false)?;
        let res = self.inner.backing.get(location).await?;
        self.record_op(location.clone(), "get", SplitPhaseStage::Delivered);
        Ok(res)
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.record_op(location.clone(), "get_opts", SplitPhaseStage::Received);
        self.check_fault(false)?;
        let res = self.inner.backing.get_opts(location, options).await?;
        self.record_op(location.clone(), "get_opts", SplitPhaseStage::Delivered);
        Ok(res)
    }

    async fn get_range(&self, location: &Path, range: Range<u64>) -> Result<Bytes> {
        self.check_fault(false)?;
        self.inner.backing.get_range(location, range).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.check_fault(false)?;
        self.inner.backing.get_ranges(location, ranges).await
    }

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        self.check_fault(false)?;
        self.inner.backing.head(location).await
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        if !self.inner.split_phase_enabled.load(Ordering::SeqCst) {
            self.record_op(location.clone(), "delete", SplitPhaseStage::Received);
            let fault = *self.inner.fault.lock().unwrap();
            if fault == SimStorageFault::AmbiguousWrite {
                let _ = self.inner.backing.delete(location).await;
                self.inner
                    .committed_paths
                    .lock()
                    .unwrap()
                    .remove(location.as_ref());
                self.record_op(location.clone(), "delete", SplitPhaseStage::Committed);
                return Err(object_store::Error::Generic {
                    store: "SimStore",
                    source: "Simulated ambiguous write delivery timeout".into(),
                });
            }
            self.check_fault(true)?;
            let res = self.inner.backing.delete(location).await?;
            self.inner
                .committed_paths
                .lock()
                .unwrap()
                .remove(location.as_ref());
            self.record_op(location.clone(), "delete", SplitPhaseStage::Committed);
            self.record_op(location.clone(), "delete", SplitPhaseStage::Delivered);
            return Ok(res);
        }

        let id = self.next_op_id();
        let (tx, rx) = oneshot::channel();
        let active_op = ActiveOp {
            id,
            path: location.clone(),
            op_type: "delete".to_string(),
            stage: SplitPhaseStage::Received,
            action: PendingOpAction::Delete {
                location: location.clone(),
            },
            sender: Some(PendingOpSender::Delete(tx)),
            commit_result: None,
        };
        {
            let mut pending = self.inner.pending_ops.lock().unwrap();
            pending.push(active_op);
            let mut history = self.inner.op_history.lock().unwrap();
            history.push(PendingStorageOp {
                id,
                path: location.clone(),
                op_type: "delete".to_string(),
                stage: SplitPhaseStage::Received,
            });
        }
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(object_store::Error::Generic {
                store: "SimStore",
                source: "Split-phase operation cancelled".into(),
            }),
        }
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.backing.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.backing.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.backing.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.check_fault(true)?;
        self.inner.backing.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.check_fault(true)?;
        self.inner.backing.copy_if_not_exists(from, to).await
    }
}
