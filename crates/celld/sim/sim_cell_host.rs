// Copyright 2026 Deno Land Inc. Apache-2.0 license.

// Scripted deterministic CellHost for simulation worlds.
//
// Replaces the V8 isolate / RuntimeManager engine boundary with a deterministic
// scripted host that simulates cell lifecycles, execution, durability proofs,
// and alarm scheduling over real SQLite (_cf_ALARM, _cf_KV) and WakeFlusher.

use crate::engine_api::{HttpResponse, RuntimeFetch, StopMode};
use celld_logic::isolate::HeapId;
use celld_logic::wake::{AlarmSnapshot, AlarmSource, PublicationId};
use celld_logic::{LocalCell, OpId, ProofSource, RestoreOutcome, RestoreSpec};
use rusqlite::OptionalExtension;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct CellRecord {
    epoch: u64,
    heap_id: HeapId,
    running: bool,
    committed_position: u64,
    durable_position: u64,
    next_sequence: u64,
    alarm: AlarmSnapshot,
    alarm_covered: bool,
    db: Arc<Mutex<rusqlite::Connection>>,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct DurableCellSnapshot {
    epoch: u64,
    position: u64,
    next_sequence: u64,
    alarm_at_ms: Option<i64>,
    alarm_epoch: u64,
    alarm_sequence: u64,
    alarm_position: u64,
    kv: Vec<(String, String)>,
}

fn create_cell_db_for_scope(cell: &str, epoch: u64) -> Arc<Mutex<rusqlite::Connection>> {
    let conn = rusqlite::Connection::open_in_memory().expect("in-memory db open failed");
    crate::storage::schema(&conn).expect("schema initialization failed");
    let _ = crate::storage::wake_record::initialize(&conn, cell, epoch.max(1));
    Arc::new(Mutex::new(conn))
}

struct SimCellHostInner {
    cells: Mutex<HashMap<String, CellRecord>>,
    next_heap_id: AtomicU64,
    observes_alarms: AtomicBool,
    wake_flusher: Mutex<Option<Arc<crate::wake::WakeFlusher>>>,
    bucket: Mutex<Option<crate::bucket::Bucket>>,
}

#[derive(Clone)]
pub struct SimCellHost {
    inner: Arc<SimCellHostInner>,
}

impl Default for SimCellHost {
    fn default() -> Self {
        Self::new()
    }
}

impl SimCellHost {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(SimCellHostInner {
                cells: Mutex::new(HashMap::new()),
                next_heap_id: AtomicU64::new(1),
                observes_alarms: AtomicBool::new(true),
                wake_flusher: Mutex::new(Some(Arc::new(crate::wake::WakeFlusher::new()))),
                bucket: Mutex::new(None),
            }),
        }
    }

    pub fn wake_flusher(&self) -> Option<Arc<crate::wake::WakeFlusher>> {
        self.inner.wake_flusher.lock().unwrap().clone()
    }

    pub fn set_bucket(&self, bucket: crate::bucket::Bucket) {
        *self.inner.bucket.lock().unwrap() = Some(bucket);
    }

    pub fn bucket(&self) -> Option<crate::bucket::Bucket> {
        self.inner.bucket.lock().unwrap().clone()
    }

    pub fn committed_position(&self, cell: &str) -> u64 {
        self.inner
            .cells
            .lock()
            .unwrap()
            .get(cell)
            .map(|r| r.committed_position)
            .unwrap_or(1)
    }

    pub fn durable_position(&self, cell: &str) -> u64 {
        self.inner
            .cells
            .lock()
            .unwrap()
            .get(cell)
            .map(|r| r.durable_position)
            .unwrap_or(1)
    }

    pub fn set_wake_flusher(&self, flusher: Arc<crate::wake::WakeFlusher>) {
        *self.inner.wake_flusher.lock().unwrap() = Some(flusher);
    }

    pub fn set_observes_activity_alarms(&self, observes: bool) {
        self.inner.observes_alarms.store(observes, Ordering::SeqCst);
    }

    pub fn cell_connection(&self, cell: &str) -> Arc<Mutex<rusqlite::Connection>> {
        let mut cells = self.inner.cells.lock().unwrap();
        let record = cells.entry(cell.to_string()).or_insert_with(|| CellRecord {
            epoch: 1,
            heap_id: HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst)),
            running: true,
            committed_position: 1,
            durable_position: 1,
            next_sequence: 1,
            alarm: AlarmSnapshot::without_wake(None),
            alarm_covered: false,
            db: create_cell_db_for_scope(cell, 1),
        });
        record.db.clone()
    }

    pub fn set_cell_alarm(
        &self,
        cell: &str,
        at_ms: i64,
        epoch: u64,
        sequence: u64,
        position: u64,
    ) -> anyhow::Result<()> {
        let conn = self.cell_connection(cell);
        {
            let c = conn.lock().unwrap();
            let _ = crate::storage::wake_record::initialize(&c, cell, epoch.max(1));
            c.execute(
                "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
                 VALUES(?1,?2,0,0,random()) \
                 ON CONFLICT(scope) DO UPDATE SET \
                   at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
                rusqlite::params![cell, at_ms],
            )?;
            c.execute(
                "INSERT INTO _cf_WAKE(scope,epoch,sequence,at_ms) VALUES(?1,?2,?3,?4) \
                 ON CONFLICT(scope) DO UPDATE SET \
                   epoch=excluded.epoch, sequence=excluded.sequence, at_ms=excluded.at_ms",
                rusqlite::params![cell, format!("{:016x}", epoch.max(1)), sequence as i64, at_ms],
            )?;
        }
        let snapshot = AlarmSnapshot::committed(
            Some(at_ms),
            AlarmSource {
                id: PublicationId { epoch, sequence },
                position,
            },
        );
        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(cell) {
            record.epoch = record.epoch.max(epoch);
            record.next_sequence = record.next_sequence.max(sequence);
            record.alarm = snapshot;
            record.committed_position = record.committed_position.max(position);
        }
        Ok(())
    }

    pub fn get_cell_alarm_from_db(&self, cell: &str) -> anyhow::Result<Option<i64>> {
        let conn = self.cell_connection(cell);
        let c = conn.lock().unwrap();
        let alarm = c
            .query_row(
                "SELECT at_ms FROM _cf_ALARM WHERE scope=?1",
                rusqlite::params![cell],
                |row| row.get(0),
            )
            .optional()?;
        Ok(alarm)
    }

    pub fn set_alarm_snapshot(&self, cell: &str, alarm: AlarmSnapshot, covered: bool) {
        let mut cells = self.inner.cells.lock().unwrap();
        let record = cells.entry(cell.to_string()).or_insert_with(|| CellRecord {
            epoch: 1,
            heap_id: HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst)),
            running: true,
            committed_position: 1,
            durable_position: 1,
            next_sequence: 1,
            alarm: AlarmSnapshot::without_wake(None),
            alarm_covered: false,
            db: create_cell_db_for_scope(cell, 1),
        });
        record.alarm = alarm;
        record.alarm_covered = covered;
    }

    pub fn alarm_snapshot(&self, cell: &str) -> Option<AlarmSnapshot> {
        self.inner
            .cells
            .lock()
            .unwrap()
            .get(cell)
            .map(|r| r.alarm)
    }

    pub(crate) async fn fetch_cell_for_world(
        &self,
        cell: String,
        _name: Option<String>,
        request: RuntimeFetch,
        _cancel: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> anyhow::Result<HttpResponse> {
        let url = &request.url;
        let method = request.method.as_str();

        if method == "POST" && url.contains("/kv/put") {
            let (k, v) = if let Some(q_idx) = url.find('?') {
                let query = &url[q_idx + 1..];
                let mut key = None;
                let mut val = None;
                for part in query.split('&') {
                    if let Some((pk, pv)) = part.split_once('=') {
                        if pk == "key" || pk == "k" {
                            key = Some(pv.to_string());
                        } else if pk == "value" || pk == "val" || pk == "v" {
                            val = Some(pv.to_string());
                        }
                    }
                }
                (key.unwrap_or_else(|| "key".to_string()), val.unwrap_or_default())
            } else {
                let body_str = std::str::from_utf8(request.body.bytes()).unwrap_or("");
                if let Some((k, v)) = body_str.split_once('=') {
                    (k.to_string(), v.to_string())
                } else {
                    ("key".to_string(), body_str.to_string())
                }
            };

            let conn = self.cell_connection(&cell);
            {
                let c = conn.lock().unwrap();
                c.execute(
                    "INSERT INTO _cf_KV(scope, k, v) VALUES(?1, ?2, ?3) \
                     ON CONFLICT(scope, k) DO UPDATE SET v=excluded.v",
                    rusqlite::params![cell, k, v],
                )?;
            }
            let pos = {
                let mut cells = self.inner.cells.lock().unwrap();
                let record = cells.entry(cell.clone()).or_insert_with(|| CellRecord {
                    epoch: 1,
                    heap_id: HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst)),
                    running: true,
                    committed_position: 1,
                    durable_position: 1,
                    next_sequence: 1,
                    alarm: AlarmSnapshot::without_wake(None),
                    alarm_covered: false,
                    db: create_cell_db_for_scope(&cell, 1),
                });
                record.committed_position += 1;
                record.committed_position
            };
            Ok(HttpResponse {
                status: 200,
                body: Vec::new(),
                stream: None,
                headers: Vec::new(),
                websocket: None,
                write_position: Some(pos),
                observed_position: Some(pos),
            })
        } else if (method == "GET" || method == "POST") && url.contains("/kv/get") {
            let k = if let Some(q_idx) = url.find('?') {
                let query = &url[q_idx + 1..];
                let mut key = None;
                for part in query.split('&') {
                    if let Some((pk, pv)) = part.split_once('=') {
                        if pk == "key" || pk == "k" {
                            key = Some(pv.to_string());
                        }
                    }
                }
                key.unwrap_or_else(|| "key".to_string())
            } else {
                let body_str = std::str::from_utf8(request.body.bytes()).unwrap_or("").trim();
                if !body_str.is_empty() {
                    body_str.to_string()
                } else {
                    "key".to_string()
                }
            };

            let conn = self.cell_connection(&cell);
            let val: Option<String> = {
                let c = conn.lock().unwrap();
                c.query_row(
                    "SELECT v FROM _cf_KV WHERE scope=?1 AND k=?2",
                    rusqlite::params![cell, k],
                    |row| row.get(0),
                )
                .optional()?
            };
            let (committed_pos, durable_pos) = {
                let cells = self.inner.cells.lock().unwrap();
                if let Some(r) = cells.get(&cell) {
                    (r.committed_position, r.durable_position)
                } else {
                    (1, 1)
                }
            };
            let observed_position = if committed_pos > durable_pos {
                Some(committed_pos)
            } else {
                None
            };
            let body = val.unwrap_or_default().into_bytes();
            Ok(HttpResponse {
                status: 200,
                body,
                stream: None,
                headers: Vec::new(),
                websocket: None,
                write_position: None,
                observed_position,
            })
        } else if method == "POST" && url.contains("/alarm/set") {
            let at_ms: i64 = {
                let body_str = std::str::from_utf8(request.body.bytes()).unwrap_or("").trim();
                if let Ok(ms) = body_str.parse::<i64>() {
                    ms
                } else if let Some(q_idx) = url.find('?') {
                    let query = &url[q_idx + 1..];
                    let mut at = 0i64;
                    for part in query.split('&') {
                        if let Some((pk, pv)) = part.split_once('=') {
                            if pk == "at_ms" || pk == "at" {
                                at = pv.parse().unwrap_or(0);
                            }
                        }
                    }
                    at
                } else {
                    0i64
                }
            };
            let (epoch, seq, next_pos) = {
                let mut cells = self.inner.cells.lock().unwrap();
                let record = cells.entry(cell.clone()).or_insert_with(|| CellRecord {
                    epoch: 1,
                    heap_id: HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst)),
                    running: true,
                    committed_position: 1,
                    durable_position: 1,
                    next_sequence: 1,
                    alarm: AlarmSnapshot::without_wake(None),
                    alarm_covered: false,
                    db: create_cell_db_for_scope(&cell, 1),
                });
                record.committed_position += 1;
                record.next_sequence += 1;
                (record.epoch, record.next_sequence, record.committed_position)
            };
            self.set_cell_alarm(&cell, at_ms, epoch, seq, next_pos)?;
            let snapshot = AlarmSnapshot::committed(
                Some(at_ms),
                AlarmSource {
                    id: PublicationId { epoch, sequence: seq },
                    position: next_pos,
                },
            );
            let bucket = self.bucket();
            let flusher = self.inner.wake_flusher.lock().unwrap().clone();
            if let (Some(ref bucket), Some(ref flusher)) = (bucket, flusher) {
                flusher.publish(bucket, &cell, snapshot).await?;
            }
            Ok(HttpResponse {
                status: 200,
                body: Vec::new(),
                stream: None,
                headers: Vec::new(),
                websocket: None,
                write_position: Some(next_pos),
                observed_position: Some(next_pos),
            })
        } else if method == "POST" && url.contains("/alarm/delete") {
            let (epoch, seq, next_pos) = {
                let mut cells = self.inner.cells.lock().unwrap();
                let record = cells.entry(cell.clone()).or_insert_with(|| CellRecord {
                    epoch: 1,
                    heap_id: HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst)),
                    running: true,
                    committed_position: 1,
                    durable_position: 1,
                    next_sequence: 1,
                    alarm: AlarmSnapshot::without_wake(None),
                    alarm_covered: false,
                    db: create_cell_db_for_scope(&cell, 1),
                });
                record.committed_position += 1;
                record.next_sequence += 1;
                (record.epoch, record.next_sequence, record.committed_position)
            };
            let conn = self.cell_connection(&cell);
            {
                let c = conn.lock().unwrap();
                c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", rusqlite::params![cell])?;
            }
            let snapshot = AlarmSnapshot::committed(
                None,
                AlarmSource {
                    id: PublicationId { epoch, sequence: seq },
                    position: next_pos,
                },
            );
            {
                let mut cells = self.inner.cells.lock().unwrap();
                if let Some(record) = cells.get_mut(&cell) {
                    record.alarm = snapshot;
                    record.alarm_covered = false;
                }
            }
            Ok(HttpResponse {
                status: 200,
                body: Vec::new(),
                stream: None,
                headers: Vec::new(),
                websocket: None,
                write_position: Some(next_pos),
                observed_position: Some(next_pos),
            })
        } else {
            Ok(HttpResponse {
                status: 200,
                body: Vec::new(),
                stream: None,
                headers: Vec::new(),
                websocket: None,
                write_position: None,
                observed_position: None,
            })
        }
    }

    fn serialize_cell_snapshot(&self, cell: &str, epoch: u64, target_pos: u64) -> bytes::Bytes {
        let (db, next_sequence, alarm) = {
            let cells = self.inner.cells.lock().unwrap();
            if let Some(r) = cells.get(cell) {
                (Some(r.db.clone()), r.next_sequence, r.alarm)
            } else {
                (None, 1, AlarmSnapshot::without_wake(None))
            }
        };
        let mut kv = Vec::new();
        if let Some(db) = db {
            let c = db.lock().unwrap();
            if let Ok(mut stmt) = c.prepare("SELECT k, v FROM _cf_KV WHERE scope=?1 ORDER BY k") {
                if let Ok(rows) = stmt.query_map(rusqlite::params![cell], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
                }) {
                    for row in rows.flatten() {
                        kv.push(row);
                    }
                }
            };
        }
        let (alarm_epoch, alarm_sequence, alarm_position) = match alarm.source() {
            Some(src) => (src.id.epoch, src.id.sequence, src.position),
            None => (epoch, next_sequence, target_pos),
        };
        let snap = DurableCellSnapshot {
            epoch,
            position: target_pos,
            next_sequence,
            alarm_at_ms: alarm.at_ms(),
            alarm_epoch,
            alarm_sequence,
            alarm_position,
            kv,
        };
        bytes::Bytes::from(serde_json::to_vec(&snap).unwrap_or_else(|_| b"ltx_data".to_vec()))
    }

    pub fn local_reload_cells(&self) -> anyhow::Result<Vec<LocalCell>> {
        Ok(Vec::new())
    }

    pub async fn restore_cell(
        &self,
        cell: &str,
        spec: &RestoreSpec,
    ) -> anyhow::Result<RestoreOutcome> {
        let mut latest_snap: Option<DurableCellSnapshot> = None;
        if let Some(bucket) = self.bucket() {
            let prefix = format!("cells/{cell}/ltx/");
            if let Ok(mut entries) = bucket.list(&prefix).await {
                entries.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
                if let Some(last) = entries.last() {
                    if let Ok(Some((bytes, _))) = bucket.get(last.location.as_ref()).await {
                        latest_snap = serde_json::from_slice(&bytes).ok();
                    }
                }
            }
        }

        let heap_id = HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst));
        if let Some(snap) = latest_snap {
            let epoch = spec.epoch.max(snap.epoch);
            let db = create_cell_db_for_scope(cell, epoch);
            {
                let c = db.lock().unwrap();
                for (k, v) in &snap.kv {
                    c.execute(
                        "INSERT INTO _cf_KV(scope, k, v) VALUES(?1, ?2, ?3) \
                         ON CONFLICT(scope, k) DO UPDATE SET v=excluded.v",
                        rusqlite::params![cell, k, v],
                    )?;
                }
                if let Some(at_ms) = snap.alarm_at_ms {
                    c.execute(
                        "INSERT INTO _cf_ALARM(scope,at_ms,retry,counted_retry,generation) \
                         VALUES(?1,?2,0,0,random()) \
                         ON CONFLICT(scope) DO UPDATE SET \
                           at_ms=excluded.at_ms, retry=0, counted_retry=0, generation=random()",
                        rusqlite::params![cell, at_ms],
                    )?;
                }
                c.execute(
                    "INSERT INTO _cf_WAKE(scope,epoch,sequence,at_ms) VALUES(?1,?2,?3,?4) \
                     ON CONFLICT(scope) DO UPDATE SET \
                       epoch=excluded.epoch, sequence=excluded.sequence, at_ms=excluded.at_ms",
                    rusqlite::params![
                        cell,
                        format!("{:016x}", epoch.max(1)),
                        snap.alarm_sequence as i64,
                        snap.alarm_at_ms
                    ],
                )?;
            }
            let alarm = if snap.alarm_sequence > 0 || snap.alarm_at_ms.is_some() {
                AlarmSnapshot::committed(
                    snap.alarm_at_ms,
                    AlarmSource {
                        id: PublicationId {
                            epoch: snap.alarm_epoch.max(1),
                            sequence: snap.alarm_sequence,
                        },
                        position: snap.alarm_position,
                    },
                )
            } else {
                AlarmSnapshot::without_wake(None)
            };
            let mut cells = self.inner.cells.lock().unwrap();
            cells.insert(
                cell.to_string(),
                CellRecord {
                    epoch,
                    heap_id,
                    running: false,
                    committed_position: snap.position,
                    durable_position: snap.position,
                    next_sequence: snap.next_sequence,
                    alarm,
                    alarm_covered: false,
                    db,
                },
            );
            return Ok(RestoreOutcome {
                restored: true,
                alarm: None,
            });
        }

        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(cell) {
            record.epoch = spec.epoch;
            record.heap_id = heap_id;
            record.running = false;
        } else {
            cells.insert(
                cell.to_string(),
                CellRecord {
                    epoch: spec.epoch,
                    heap_id,
                    running: false,
                    committed_position: 1,
                    durable_position: 1,
                    next_sequence: 1,
                    alarm: AlarmSnapshot::without_wake(None),
                    alarm_covered: false,
                    db: create_cell_db_for_scope(cell, spec.epoch),
                },
            );
        }
        Ok(RestoreOutcome {
            restored: true,
            alarm: None,
        })
    }

    pub async fn start_cell(
        &self,
        cell: String,
        epoch: u64,
        _fresh: bool,
    ) -> anyhow::Result<HeapId> {
        let mut cells = self.inner.cells.lock().unwrap();
        let heap_id = HeapId::new(self.inner.next_heap_id.fetch_add(1, Ordering::SeqCst));
        let cell_name = cell.clone();
        let record = cells.entry(cell).or_insert_with(|| CellRecord {
            epoch,
            heap_id,
            running: true,
            committed_position: 1,
            durable_position: 1,
            next_sequence: 1,
            alarm: AlarmSnapshot::without_wake(None),
            alarm_covered: false,
            db: create_cell_db_for_scope(&cell_name, epoch),
        });
        record.running = true;
        record.epoch = epoch;
        record.heap_id = heap_id;
        Ok(heap_id)
    }

    pub async fn swap_out_cell(&self, cell: &str, _epoch: u64) -> anyhow::Result<()> {
        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(cell) {
            record.running = false;
        }
        Ok(())
    }

    pub fn publish_cell(&self, cell: &str, epoch: u64) -> anyhow::Result<()> {
        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(cell) {
            record.epoch = epoch;
        }
        Ok(())
    }

    pub async fn ensure_durable(
        &self,
        cell: &str,
        epoch: u64,
        _revocable: bool,
    ) -> anyhow::Result<()> {
        let (committed_pos, durable_pos) = {
            let cells = self.inner.cells.lock().unwrap();
            let record = cells.get(cell);
            (
                record.map(|r| r.committed_position).unwrap_or(1),
                record.map(|r| r.durable_position).unwrap_or(1),
            )
        };
        let target_pos = committed_pos.max(durable_pos);
        if target_pos > durable_pos {
            let bucket = self.bucket();
            if let Some(ref bucket) = bucket {
                let path = format!("cells/{cell}/ltx/{epoch:016x}-{target_pos:016x}.ltx");
                let payload = self.serialize_cell_snapshot(cell, epoch, target_pos);
                bucket.put(&path, payload).await?;
            }
            let mut cells = self.inner.cells.lock().unwrap();
            if let Some(record) = cells.get_mut(cell) {
                record.durable_position = record.durable_position.max(target_pos);
            }
        }
        Ok(())
    }

    pub async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, ProofSource)> {
        let durable_pos = {
            let cells = self.inner.cells.lock().unwrap();
            cells.get(cell).map(|r| r.durable_position).unwrap_or(1)
        };
        let target_pos = position.max(durable_pos);
        if target_pos > durable_pos {
            let bucket = self.bucket();
            if let Some(ref bucket) = bucket {
                let path = format!("cells/{cell}/ltx/{epoch:016x}-{target_pos:016x}.ltx");
                let payload = self.serialize_cell_snapshot(cell, epoch, target_pos);
                bucket.put(&path, payload).await?;
            }
            let mut cells = self.inner.cells.lock().unwrap();
            if let Some(record) = cells.get_mut(cell) {
                record.durable_position = record.durable_position.max(target_pos);
            }
        }
        let final_pos = {
            let cells = self.inner.cells.lock().unwrap();
            cells.get(cell).map(|r| r.durable_position).unwrap_or(target_pos)
        };
        Ok((final_pos, ProofSource::Bucket))
    }

    pub(crate) async fn stop_cell(
        &self,
        cell: &str,
        _epoch: u64,
        _mode: StopMode,
    ) -> anyhow::Result<()> {
        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(cell) {
            record.running = false;
        }
        Ok(())
    }

    pub fn with_alarm<T>(&self, cell: &str, f: impl FnOnce(AlarmSnapshot, bool) -> T) -> T {
        let cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get(cell) {
            let flusher = self.inner.wake_flusher.lock().unwrap();
            let covered = if let Some(ref flusher) = *flusher {
                flusher.covered(cell, record.alarm)
            } else {
                record.alarm_covered
            };
            f(record.alarm, covered)
        } else {
            f(AlarmSnapshot::without_wake(None), false)
        }
    }

    pub fn observes_activity_alarms(&self) -> bool {
        self.inner.observes_alarms.load(Ordering::SeqCst)
    }

    pub async fn fire_alarm(
        &self,
        _op: OpId,
        cell: String,
        scheduled_ms: i64,
    ) -> anyhow::Result<(AlarmSnapshot, bool, Option<u64>)> {
        let mut cells = self.inner.cells.lock().unwrap();
        if let Some(record) = cells.get_mut(&cell) {
            if record.alarm.at_ms() == Some(scheduled_ms) {
                record.committed_position += 1;
                record.next_sequence += 1;
                let pos = record.committed_position;
                let seq = record.next_sequence;
                let epoch = record.epoch.max(1);
                {
                    let c = record.db.lock().unwrap();
                    let _ = c.execute("DELETE FROM _cf_ALARM WHERE scope=?1", rusqlite::params![cell]);
                    let _ = c.execute(
                        "INSERT INTO _cf_WAKE(scope,epoch,sequence,at_ms) VALUES(?1,?2,?3,NULL) \
                         ON CONFLICT(scope) DO UPDATE SET \
                           epoch=excluded.epoch, sequence=excluded.sequence, at_ms=NULL",
                        rusqlite::params![cell, format!("{epoch:016x}"), seq as i64],
                    );
                }
                let consumed = AlarmSnapshot::committed(
                    None,
                    AlarmSource {
                        id: PublicationId {
                            epoch,
                            sequence: seq,
                        },
                        position: pos,
                    },
                );
                record.alarm = consumed;
                record.alarm_covered = false;
                return Ok((consumed, false, Some(pos)));
            }
            let flusher = self.inner.wake_flusher.lock().unwrap();
            let covered = if let Some(ref flusher) = *flusher {
                flusher.covered(&cell, record.alarm)
            } else {
                record.alarm_covered
            };
            Ok((record.alarm, covered, None))
        } else {
            Ok((AlarmSnapshot::without_wake(None), false, None))
        }
    }
}

impl crate::wake::AlarmHost for SimCellHost {
    fn alarm_snapshot(&self, cell: &str) -> anyhow::Result<AlarmSnapshot> {
        Ok(self.with_alarm(cell, |alarm, _| alarm))
    }

    fn prove_alarm<'a>(
        &'a self,
        cell: &'a str,
        epoch: u64,
        position: u64,
    ) -> impl std::future::Future<Output = anyhow::Result<(u64, celld_logic::ProofSource)>> + Send + 'a {
        self.await_durable(cell, epoch, position)
    }
}
