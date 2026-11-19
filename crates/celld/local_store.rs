// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! The persistent object store for `celld dev`.
//!
//! The development supervisor and its node are separate processes, and both
//! write the fleet store during a reload. SQLite supplies the cross-process
//! transaction that a directory of files cannot: a conditional update checks
//! its ETag and installs the new object in one commit. This backend is local to
//! one development machine. It is not a shared-filesystem production mode.

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use futures_util::stream::{self, BoxStream};
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use object_store::list::{PaginatedListOptions, PaginatedListResult, PaginatedListStore};
use object_store::path::Path;
use object_store::{
    Attribute, AttributeValue, Attributes, Error, GetOptions, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions,
    PutPayload, PutResult,
};
use rusqlite::{params, Connection, OptionalExtension as _, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, VecDeque};
use std::fmt;
use std::path::{Path as FsPath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::oneshot;

const STORE: &str = "celld development store";
const MAX_READER_POOL: usize = 16;
const WRITE_BATCH_LIMIT: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct LocalStore {
    inner: Arc<LocalStoreInner>,
}

struct LocalStoreInner {
    database: PathBuf,
    readers: Mutex<Vec<Connection>>,
    writer: Mutex<Connection>,
    write_queue: Mutex<WriteQueue>,
}

impl fmt::Debug for LocalStoreInner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("LocalStoreInner")
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

#[derive(Default)]
struct WriteQueue {
    pending: VecDeque<PendingWrite>,
    flushing: bool,
}

enum PendingWrite {
    Put {
        key: String,
        body: Bytes,
        options: PutOptions,
        reply: oneshot::Sender<object_store::Result<PutResult>>,
    },
    Delete {
        key: String,
        reply: oneshot::Sender<object_store::Result<()>>,
    },
    Copy {
        from: String,
        to: String,
        create: bool,
        reply: oneshot::Sender<object_store::Result<()>>,
    },
}

enum BatchOutcome {
    Put(
        oneshot::Sender<object_store::Result<PutResult>>,
        object_store::Result<PutResult>,
    ),
    Unit(
        oneshot::Sender<object_store::Result<()>>,
        object_store::Result<()>,
    ),
}

impl BatchOutcome {
    fn deliver(self) {
        match self {
            Self::Put(reply, result) => {
                let _ = reply.send(result);
            }
            Self::Unit(reply, result) => {
                let _ = reply.send(result);
            }
        }
    }

    fn fail(self, error: &rusqlite::Error) {
        match self {
            Self::Put(reply, _) => {
                let _ = reply.send(Err(db_error(error)));
            }
            Self::Unit(reply, _) => {
                let _ = reply.send(Err(db_error(error)));
            }
        }
    }
}

struct FlushResetGuard<'a> {
    queue: &'a Mutex<WriteQueue>,
    active: bool,
}

impl Drop for FlushResetGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut queue = self.queue.lock().unwrap_or_else(|poison| poison.into_inner());
            queue.flushing = false;
        }
    }
}

struct ReaderGuard<'a> {
    pool: &'a Mutex<Vec<Connection>>,
    connection: Option<Connection>,
}

impl<'a> ReaderGuard<'a> {
    fn acquire(inner: &'a LocalStoreInner) -> object_store::Result<Self> {
        let existing = inner.readers.lock().unwrap().pop();
        let connection = match existing {
            Some(connection) => connection,
            None => open_reader_connection(&inner.database)?,
        };
        Ok(Self {
            pool: &inner.readers,
            connection: Some(connection),
        })
    }

    fn conn(&self) -> &Connection {
        self.connection.as_ref().expect("reader connection present")
    }
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        if let Some(connection) = self.connection.take() {
            let mut pool = self.pool.lock().unwrap_or_else(|poison| poison.into_inner());
            if pool.len() < MAX_READER_POOL {
                pool.push(connection);
            }
        }
    }
}

#[derive(Debug)]
struct StoredObject {
    key: String,
    body: Vec<u8>,
    size: u64,
    etag: i64,
    modified_ms: i64,
    attributes: String,
}

#[derive(Debug)]
struct StoredMeta {
    key: String,
    size: u64,
    etag: i64,
    modified_ms: i64,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredAttribute {
    kind: String,
    name: Option<String>,
    value: String,
}

impl LocalStore {
    pub(crate) fn open(database: impl AsRef<FsPath>) -> object_store::Result<Self> {
        let database = database.as_ref().to_path_buf();
        let writer = open_writer_connection(&database)?;
        writer
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(db_error)?;
        writer
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS objects (
                   key TEXT PRIMARY KEY,
                   body BLOB NOT NULL,
                   etag INTEGER NOT NULL,
                   modified_ms INTEGER NOT NULL,
                   attributes TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS store_sequence (
                   singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                   next_etag INTEGER NOT NULL
                 );
                 INSERT OR IGNORE INTO store_sequence(singleton, next_etag) VALUES (1, 1);",
            )
            .map_err(db_error)?;
        Ok(Self {
            inner: Arc::new(LocalStoreInner {
                database,
                readers: Mutex::new(Vec::new()),
                writer: Mutex::new(writer),
                write_queue: Mutex::new(WriteQueue::default()),
            }),
        })
    }

    fn read(&self, key: &str) -> object_store::Result<StoredObject> {
        let reader = ReaderGuard::acquire(&self.inner)?;
        let mut statement = reader
            .conn()
            .prepare_cached(
                "SELECT key, body, etag, modified_ms, attributes, length(body)
                 FROM objects WHERE key = ?1",
            )
            .map_err(db_error)?;
        statement
            .query_row([key], |row| {
                Ok(StoredObject {
                    key: row.get(0)?,
                    body: row.get(1)?,
                    size: row.get(5)?,
                    etag: row.get(2)?,
                    modified_ms: row.get(3)?,
                    attributes: row.get(4)?,
                })
            })
            .optional()
            .map_err(db_error)?
            .ok_or_else(|| not_found(key))
    }

    fn metadata_range(
        &self,
        lower: Option<(&str, bool)>,
        upper: Option<&str>,
    ) -> object_store::Result<Vec<StoredMeta>> {
        let reader = ReaderGuard::acquire(&self.inner)?;
        let mut p1: Option<&str> = None;
        let mut p2: Option<&str> = None;
        let sql = match (lower, upper) {
            (None, None) => {
                "SELECT key, etag, modified_ms, length(body) FROM objects ORDER BY key"
            }
            (Some((lo, inclusive)), None) => {
                p1 = Some(lo);
                if inclusive {
                    "SELECT key, etag, modified_ms, length(body) FROM objects WHERE key >= ?1 ORDER BY key"
                } else {
                    "SELECT key, etag, modified_ms, length(body) FROM objects WHERE key > ?1 ORDER BY key"
                }
            }
            (None, Some(hi)) => {
                p1 = Some(hi);
                "SELECT key, etag, modified_ms, length(body) FROM objects WHERE key < ?1 ORDER BY key"
            }
            (Some((lo, inclusive)), Some(hi)) => {
                p1 = Some(lo);
                p2 = Some(hi);
                if inclusive {
                    "SELECT key, etag, modified_ms, length(body) FROM objects WHERE key >= ?1 AND key < ?2 ORDER BY key"
                } else {
                    "SELECT key, etag, modified_ms, length(body) FROM objects WHERE key > ?1 AND key < ?2 ORDER BY key"
                }
            }
        };
        let mut statement = reader.conn().prepare_cached(sql).map_err(db_error)?;
        let map_row = |row: &rusqlite::Row<'_>| {
            Ok(StoredMeta {
                key: row.get(0)?,
                size: row.get(3)?,
                etag: row.get(1)?,
                modified_ms: row.get(2)?,
            })
        };
        let rows = match (p1, p2) {
            (None, _) => statement.query_map([], map_row),
            (Some(a), None) => statement.query_map([a], map_row),
            (Some(a), Some(b)) => statement.query_map([a, b], map_row),
        }
        .map_err(db_error)?;
        rows.collect::<Result<Vec<_>, _>>().map_err(db_error)
    }

    fn enqueue_write(&self, op: PendingWrite) {
        let should_spawn = {
            let mut queue = self.inner.write_queue.lock().unwrap();
            queue.pending.push_back(op);
            if queue.flushing {
                false
            } else {
                queue.flushing = true;
                true
            }
        };
        if should_spawn {
            let inner = Arc::clone(&self.inner);
            crate::asyncrt::spawn(async move {
                let _ = crate::asyncrt::blocking(move || inner.flush_write_loop()).await;
            })
            .detach();
        }
    }

    fn list_sync(&self, prefix: Option<&Path>) -> object_store::Result<Vec<ObjectMeta>> {
        let (lower, upper) = path_prefix_bounds(prefix);
        let lower_ref = lower.as_deref().map(|s| (s, true));
        let meta = self.metadata_range(lower_ref, upper.as_deref())?;
        meta.into_iter()
            .map(|object| object_meta(&object))
            .filter(|meta| {
                meta.as_ref().map_or(true, |meta| {
                    prefix.is_none_or(|prefix| {
                        meta.location
                            .prefix_match(prefix)
                            .is_some_and(|mut remainder| remainder.next().is_some())
                    })
                })
            })
            .collect()
    }

    fn list_with_delimiter_sync(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix_path = prefix.cloned().unwrap_or_default();
        let (lower, upper) = path_prefix_bounds(Some(&prefix_path));
        let lower_ref = lower.as_deref().map(|s| (s, true));
        let mut common_prefixes = BTreeSet::new();
        let mut objects = Vec::new();
        for object in self.metadata_range(lower_ref, upper.as_deref())? {
            let location = stored_location(&object.key)?;
            let Some(mut remainder) = location.prefix_match(&prefix_path) else {
                continue;
            };
            let Some(child) = remainder.next() else {
                continue;
            };
            if remainder.next().is_some() {
                common_prefixes.insert(prefix_path.child(child));
            } else {
                objects.push(object_meta(&object)?);
            }
        }
        Ok(ListResult {
            common_prefixes: common_prefixes.into_iter().collect(),
            objects,
        })
    }

    fn list_paginated_sync(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let prefix = prefix.unwrap_or_default();
        let after = options.page_token.as_deref().or(options.offset.as_deref());
        let delimiter = options.delimiter.as_deref();
        let limit = options.max_keys.unwrap_or(usize::MAX);
        let upper = (!prefix.is_empty())
            .then(|| utf8_prefix_upper_bound(prefix))
            .flatten();
        let lower = match after {
            Some(after) if after >= prefix => Some((after, false)),
            _ if !prefix.is_empty() => Some((prefix, true)),
            _ => None,
        };
        let mut entries: Vec<(String, Option<Path>, Option<ObjectMeta>)> = Vec::new();
        for object in self.metadata_range(lower, upper.as_deref())? {
            let Some(remainder) = object.key.strip_prefix(prefix) else {
                continue;
            };
            if after.is_some_and(|after| object.key.as_str() <= after) {
                continue;
            }
            let common = delimiter.and_then(|delimiter| {
                remainder.find(delimiter).map(|index| {
                    stored_location(&format!("{prefix}{}{}", &remainder[..index], delimiter))
                })
            });
            let common = common.transpose()?;
            if let Some(common) = common {
                if let Some((last, Some(previous), _)) = entries.last_mut() {
                    if *previous == common {
                        *last = object.key;
                        continue;
                    }
                }
                entries.push((object.key, Some(common), None));
            } else {
                entries.push((object.key.clone(), None, Some(object_meta(&object)?)));
            }
            if entries.len() > limit {
                break;
            }
        }
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        let page_token = truncated
            .then(|| entries.last().map(|(last, _, _)| last.clone()))
            .flatten();
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        for (_, common, object) in entries {
            if let Some(common) = common {
                result.common_prefixes.push(common);
            }
            if let Some(object) = object {
                result.objects.push(object);
            }
        }
        Ok(PaginatedListResult { result, page_token })
    }
}

impl LocalStoreInner {
    fn flush_write_loop(&self) {
        let mut guard = FlushResetGuard {
            queue: &self.write_queue,
            active: true,
        };
        loop {
            let mut batch = Vec::with_capacity(WRITE_BATCH_LIMIT);
            {
                let mut queue = self.write_queue.lock().unwrap();
                if queue.pending.is_empty() {
                    queue.flushing = false;
                    guard.active = false;
                    return;
                }
                for _ in 0..WRITE_BATCH_LIMIT {
                    let Some(item) = queue.pending.pop_front() else {
                        break;
                    };
                    batch.push(item);
                }
            }
            let modified_ms = crate::asyncrt::wall_ms();
            let mut writer = self.writer.lock().unwrap();
            let outcomes = flush_batch_on_connection(&mut writer, batch, modified_ms);
            drop(writer);
            for outcome in outcomes {
                outcome.deliver();
            }
        }
    }
}

fn flush_batch_on_connection(
    connection: &mut Connection,
    batch: Vec<PendingWrite>,
    modified_ms: i64,
) -> Vec<BatchOutcome> {
    let transaction = match connection.transaction_with_behavior(TransactionBehavior::Immediate) {
        Ok(transaction) => transaction,
        Err(error) => {
            let outcomes = batch
                .into_iter()
                .map(|op| match op {
                    PendingWrite::Put { reply, .. } => {
                        BatchOutcome::Put(reply, Err(db_error(&error)))
                    }
                    PendingWrite::Delete { reply, .. } | PendingWrite::Copy { reply, .. } => {
                        BatchOutcome::Unit(reply, Err(db_error(&error)))
                    }
                })
                .collect();
            return outcomes;
        }
    };

    enum TxStage {
        Continue(BatchOutcome),
        Abort(BatchOutcome, rusqlite::Error),
    }

    let mut pending_replies: Vec<PendingWrite> = Vec::new();
    let mut completed: Vec<BatchOutcome> = Vec::with_capacity(batch.len());
    let mut iter = batch.into_iter();
    let mut sql_failure: Option<rusqlite::Error> = None;

    while let Some(op) = iter.next() {
        let stage = match op {
            PendingWrite::Put {
                key,
                body,
                options,
                reply,
            } => match apply_put_tx(&transaction, &key, body.as_ref(), options, modified_ms) {
                Ok(res) => TxStage::Continue(BatchOutcome::Put(reply, res)),
                Err(error) => TxStage::Abort(BatchOutcome::Put(reply, Err(db_error(&error))), error),
            },
            PendingWrite::Delete { key, reply } => match apply_delete_tx(&transaction, &key) {
                Ok(()) => TxStage::Continue(BatchOutcome::Unit(reply, Ok(()))),
                Err(error) => {
                    TxStage::Abort(BatchOutcome::Unit(reply, Err(db_error(&error))), error)
                }
            },
            PendingWrite::Copy {
                from,
                to,
                create,
                reply,
            } => match apply_copy_tx(&transaction, &from, &to, create, modified_ms) {
                Ok(res) => TxStage::Continue(BatchOutcome::Unit(reply, res)),
                Err(error) => {
                    TxStage::Abort(BatchOutcome::Unit(reply, Err(db_error(&error))), error)
                }
            },
        };
        match stage {
            TxStage::Continue(outcome) => completed.push(outcome),
            TxStage::Abort(outcome, error) => {
                completed.push(outcome);
                pending_replies.extend(iter);
                sql_failure = Some(error);
                break;
            }
        }
    }

    if let Some(error) = sql_failure {
        let _ = transaction.rollback();
        for outcome in completed {
            outcome.fail(&error);
        }
        for op in pending_replies {
            match op {
                PendingWrite::Put { reply, .. } => {
                    let _ = reply.send(Err(db_error(&error)));
                }
                PendingWrite::Delete { reply, .. } | PendingWrite::Copy { reply, .. } => {
                    let _ = reply.send(Err(db_error(&error)));
                }
            }
        }
        return Vec::new();
    }

    match transaction.commit() {
        Ok(()) => completed,
        Err(error) => {
            for outcome in completed {
                outcome.fail(&error);
            }
            Vec::new()
        }
    }
}

fn apply_put_tx(
    transaction: &rusqlite::Transaction<'_>,
    key: &str,
    body: &[u8],
    options: PutOptions,
    modified_ms: i64,
) -> rusqlite::Result<object_store::Result<PutResult>> {
    let attributes = match encode_attributes(&options.attributes) {
        Ok(attributes) => attributes,
        Err(error) => return Ok(Err(error)),
    };
    let current = transaction
        .prepare_cached("SELECT etag FROM objects WHERE key = ?1")?
        .query_row([key], |row| row.get::<_, i64>(0))
        .optional()?;
    match options.mode {
        PutMode::Overwrite => {}
        PutMode::Create if current.is_some() => return Ok(Err(already_exists(key))),
        PutMode::Create => {}
        PutMode::Update(version) => {
            let current = current.map(|etag| etag.to_string());
            if current.as_deref().is_none() || version.e_tag.as_deref() != current.as_deref() {
                return Ok(Err(precondition(key)));
            }
        }
    }
    let etag = transaction
        .prepare_cached(
            "UPDATE store_sequence SET next_etag = next_etag + 1
             WHERE singleton = 1 RETURNING next_etag - 1",
        )?
        .query_row([], |row| row.get::<_, i64>(0))?;
    transaction
        .prepare_cached(
            "INSERT INTO objects(key, body, etag, modified_ms, attributes)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(key) DO UPDATE SET
               body = excluded.body,
               etag = excluded.etag,
               modified_ms = excluded.modified_ms,
               attributes = excluded.attributes",
        )?
        .execute(params![key, body, etag, modified_ms, attributes])?;
    Ok(Ok(PutResult {
        e_tag: Some(etag.to_string()),
        version: None,
    }))
}

fn apply_delete_tx(transaction: &rusqlite::Transaction<'_>, key: &str) -> rusqlite::Result<()> {
    transaction
        .prepare_cached("DELETE FROM objects WHERE key = ?1")?
        .execute([key])?;
    Ok(())
}

fn apply_copy_tx(
    transaction: &rusqlite::Transaction<'_>,
    from: &str,
    to: &str,
    create: bool,
    modified_ms: i64,
) -> rusqlite::Result<object_store::Result<()>> {
    let source = transaction
        .prepare_cached("SELECT body, attributes FROM objects WHERE key = ?1")?
        .query_row([from], |row| {
            Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))
        })
        .optional()?;
    let Some((body, encoded_attributes)) = source else {
        return Ok(Err(not_found(from)));
    };
    let attributes = match decode_attributes(&encoded_attributes) {
        Ok(attributes) => attributes,
        Err(error) => return Ok(Err(error)),
    };
    let put_res = apply_put_tx(
        transaction,
        to,
        &body,
        PutOptions {
            mode: if create {
                PutMode::Create
            } else {
                PutMode::Overwrite
            },
            attributes,
            ..PutOptions::default()
        },
        modified_ms,
    )?;
    Ok(put_res.map(|_| ()))
}

fn path_prefix_bounds(prefix: Option<&Path>) -> (Option<String>, Option<String>) {
    let Some(prefix) = prefix else {
        return (None, None);
    };
    let raw = prefix.as_ref();
    if raw.is_empty() {
        return (None, None);
    }
    (Some(format!("{raw}/")), Some(format!("{raw}0")))
}

fn utf8_prefix_upper_bound(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let next = match last as u32 {
            0xD7FF => Some('\u{E000}'),
            code if code < (char::MAX as u32) => char::from_u32(code + 1),
            _ => None,
        };
        if let Some(ch) = next {
            chars.push(ch);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

fn open_writer_connection(database: &FsPath) -> object_store::Result<Connection> {
    let connection = Connection::open(database).map_err(db_error)?;
    // `synchronous` is connection-local. Keep FULL on the persistent writer so
    // concurrent group-committed batches retain full power-loss durability.
    connection
        .pragma_update(None, "synchronous", "FULL")
        .map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_secs(30))
        .map_err(db_error)?;
    Ok(connection)
}

fn open_reader_connection(database: &FsPath) -> object_store::Result<Connection> {
    let connection = Connection::open(database).map_err(db_error)?;
    connection
        .pragma_update(None, "query_only", "ON")
        .map_err(db_error)?;
    connection
        .busy_timeout(Duration::from_secs(30))
        .map_err(db_error)?;
    Ok(connection)
}

impl fmt::Display for LocalStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "LocalStore({})", self.inner.database.display())
    }
}

#[async_trait]
impl ObjectStore for LocalStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let (reply, rx) = oneshot::channel();
        self.enqueue_write(PendingWrite::Put {
            key: location.to_string(),
            body: payload.into(),
            options,
            reply,
        });
        rx.await
            .map_err(|_| message_error("local store writer stopped"))?
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(LocalUpload {
            store: self.clone(),
            location: location.clone(),
            attributes: options.attributes,
            parts: Arc::new(Mutex::new(Vec::new())),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let store = self.clone();
        let key = location.to_string();
        let object = crate::asyncrt::blocking(move || store.read(&key))
            .await
            .map_err(db_error)??;
        let meta = ObjectMeta {
            location: stored_location(&object.key)?,
            last_modified: SystemTime::UNIX_EPOCH
                .checked_add(Duration::from_millis(object.modified_ms.max(0) as u64))
                .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?
                .into(),
            size: object.size,
            e_tag: Some(object.etag.to_string()),
            version: None,
        };
        options.check_preconditions(&meta)?;
        let full = 0..object.body.len() as u64;
        let range = match options.range {
            Some(range) => range.as_range(full.end).map_err(db_error)?,
            None => full,
        };
        let body = Bytes::from(object.body).slice(range.start as usize..range.end as usize);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(body) }).boxed()),
            meta,
            range,
            attributes: decode_attributes(&object.attributes)?,
        })
    }

    async fn delete(&self, location: &Path) -> object_store::Result<()> {
        let (reply, rx) = oneshot::channel();
        self.enqueue_write(PendingWrite::Delete {
            key: location.to_string(),
            reply,
        });
        rx.await
            .map_err(|_| message_error("local store writer stopped"))?
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let store = self.clone();
        let prefix = prefix.cloned();
        stream::once(async move {
            crate::asyncrt::blocking(move || store.list_sync(prefix.as_ref()))
                .await
                .map_err(db_error)?
        })
        .flat_map(|result| match result {
            Ok(objects) => stream::iter(objects.into_iter().map(Ok)).boxed(),
            Err(error) => stream::once(async move { Err(error) }).boxed(),
        })
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let store = self.clone();
        let prefix = prefix.cloned();
        crate::asyncrt::blocking(move || store.list_with_delimiter_sync(prefix.as_ref()))
            .await
            .map_err(db_error)?
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let (reply, rx) = oneshot::channel();
        self.enqueue_write(PendingWrite::Copy {
            from: from.to_string(),
            to: to.to_string(),
            create: false,
            reply,
        });
        rx.await
            .map_err(|_| message_error("local store writer stopped"))?
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        let (reply, rx) = oneshot::channel();
        self.enqueue_write(PendingWrite::Copy {
            from: from.to_string(),
            to: to.to_string(),
            create: true,
            reply,
        });
        rx.await
            .map_err(|_| message_error("local store writer stopped"))?
    }
}

#[async_trait]
impl PaginatedListStore for LocalStore {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> object_store::Result<PaginatedListResult> {
        let store = self.clone();
        let prefix = prefix.map(str::to_string);
        crate::asyncrt::blocking(move || store.list_paginated_sync(prefix.as_deref(), options))
            .await
            .map_err(db_error)?
    }
}

#[derive(Debug)]
struct LocalUpload {
    store: LocalStore,
    location: Path,
    attributes: Attributes,
    parts: Arc<Mutex<Vec<Bytes>>>,
}

#[async_trait]
impl MultipartUpload for LocalUpload {
    fn put_part(&mut self, data: PutPayload) -> BoxFuture<'static, object_store::Result<()>> {
        self.parts.lock().unwrap().push(data.into());
        async { Ok(()) }.boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let parts = std::mem::take(&mut *self.parts.lock().unwrap());
        let bytes = parts.iter().map(Bytes::len).sum();
        let mut body = Vec::with_capacity(bytes);
        for part in parts {
            body.extend_from_slice(&part);
        }
        self.store
            .put_opts(
                &self.location,
                body.into(),
                PutOptions {
                    attributes: self.attributes.clone(),
                    ..PutOptions::default()
                },
            )
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.parts.lock().unwrap().clear();
        Ok(())
    }
}

fn object_meta(object: &StoredMeta) -> object_store::Result<ObjectMeta> {
    let modified = SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_millis(object.modified_ms.max(0) as u64))
        .ok_or_else(|| message_error("the object timestamp is outside the system clock range"))?;
    Ok(ObjectMeta {
        location: stored_location(&object.key)?,
        last_modified: modified.into(),
        size: object.size,
        e_tag: Some(object.etag.to_string()),
        version: None,
    })
}

fn encode_attributes(attributes: &Attributes) -> object_store::Result<String> {
    let mut stored = Vec::with_capacity(attributes.len());
    for (attribute, value) in attributes {
        let (kind, name) = match attribute {
            Attribute::ContentDisposition => ("content-disposition", None),
            Attribute::ContentEncoding => ("content-encoding", None),
            Attribute::ContentLanguage => ("content-language", None),
            Attribute::ContentType => ("content-type", None),
            Attribute::CacheControl => ("cache-control", None),
            Attribute::StorageClass => ("storage-class", None),
            Attribute::Metadata(name) => ("metadata", Some(name.as_ref().to_string())),
            _ => {
                return Err(message_error(
                    "the development store does not support this attribute",
                ))
            }
        };
        stored.push(StoredAttribute {
            kind: kind.to_string(),
            name,
            value: value.as_ref().to_string(),
        });
    }
    serde_json::to_string(&stored).map_err(db_error)
}

fn decode_attributes(encoded: &str) -> object_store::Result<Attributes> {
    let stored: Vec<StoredAttribute> = serde_json::from_str(encoded).map_err(db_error)?;
    let mut attributes = Attributes::with_capacity(stored.len());
    for stored in stored {
        let attribute = match stored.kind.as_str() {
            "content-disposition" => Attribute::ContentDisposition,
            "content-encoding" => Attribute::ContentEncoding,
            "content-language" => Attribute::ContentLanguage,
            "content-type" => Attribute::ContentType,
            "cache-control" => Attribute::CacheControl,
            "storage-class" => Attribute::StorageClass,
            "metadata" => Attribute::Metadata(stored.name.unwrap_or_default().into()),
            kind => return Err(message_error(format!("unknown stored attribute {kind:?}"))),
        };
        attributes.insert(attribute, AttributeValue::from(stored.value));
    }
    Ok(attributes)
}

#[cfg(all(test, celld_internal_tests))]
mod internal_tests {
    include!(env!("CELLD_INTERNAL_LOCAL_STORE_TESTS"));
}

/// The [`Path`] a stored key came from. Every key is stored as
/// `location.to_string()`, which is already percent-encoded, so this parses
/// that form back. `Path::from` would encode it a second time, and a listed
/// `přehled.html` would come back as `p%25C5%2599ehled.html`, a key that
/// names no object (denoland/celld#232).
fn stored_location(key: &str) -> object_store::Result<Path> {
    Ok(Path::parse(key)?)
}

fn db_error(error: impl fmt::Display) -> Error {
    message_error(error.to_string())
}

fn message_error(message: impl Into<String>) -> Error {
    Error::Generic {
        store: STORE,
        source: Box::new(std::io::Error::other(message.into())),
    }
}

fn not_found(path: &str) -> Error {
    Error::NotFound {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "the object does not exist",
        )),
    }
}

fn already_exists(path: &str) -> Error {
    Error::AlreadyExists {
        path: path.to_string(),
        source: Box::new(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "the object already exists",
        )),
    }
}

fn precondition(path: &str) -> Error {
    Error::Precondition {
        path: path.to_string(),
        source: Box::new(std::io::Error::other("the ETag does not match")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::UpdateVersion;

    #[test]
    fn utf8_prefix_upper_bound_edges() {
        assert_eq!(utf8_prefix_upper_bound("cells/a").as_deref(), Some("cells/b"));
        assert_eq!(utf8_prefix_upper_bound("cells/").as_deref(), Some("cells0"));
        assert_eq!(
            utf8_prefix_upper_bound("a\u{D7FF}").as_deref(),
            Some("a\u{E000}")
        );
        assert_eq!(
            utf8_prefix_upper_bound("a\u{10FFFF}").as_deref(),
            Some("b")
        );
        assert_eq!(utf8_prefix_upper_bound("\u{10FFFF}"), None);
    }

    #[test]
    fn concurrent_group_commit_and_indexed_listing() {
        crate::asyncrt::test_runtime().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = LocalStore::open(dir.path().join("store.sqlite")).unwrap();

            let own_key = Path::from("cells/c0/own.json");
            // Seed one existing key for Create-conflict and Update-CAS tests.
            let initial = store
                .put_opts(
                    &own_key,
                    Bytes::from_static(b"init").into(),
                    PutOptions::default(),
                )
                .await
                .unwrap();
            let initial_etag = initial.e_tag.clone().unwrap();

            let mut futs = Vec::new();
            for i in 0..32_u32 {
                let st = store.clone();
                futs.push(async move {
                    let key = Path::from(format!("cells/shard-{i:02}/ltx/e1/0001.ltx"));
                    st.put_opts(
                        &key,
                        Bytes::from(format!("payload-{i}")).into(),
                        PutOptions {
                            mode: PutMode::Create,
                            ..PutOptions::default()
                        },
                    )
                    .await
                });
            }
            // Conflicting Create on existing key:
            let conflict_create = store.put_opts(
                &own_key,
                Bytes::from_static(b"dup").into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            );
            // Valid CAS Update on existing key:
            let good_cas = store.put_opts(
                &own_key,
                Bytes::from_static(b"updated").into(),
                PutOptions {
                    mode: PutMode::Update(UpdateVersion {
                        e_tag: Some(initial_etag),
                        version: None,
                    }),
                    ..PutOptions::default()
                },
            );
            // Bad CAS Update:
            let bad_cas = store.put_opts(
                &own_key,
                Bytes::from_static(b"bad").into(),
                PutOptions {
                    mode: PutMode::Update(UpdateVersion {
                        e_tag: Some("999999".to_string()),
                        version: None,
                    }),
                    ..PutOptions::default()
                },
            );

            let (batch_res, conflict_res, good_cas_res, bad_cas_res) = futures_util::join!(
                futures_util::future::join_all(futs),
                conflict_create,
                good_cas,
                bad_cas,
            );
            assert!(matches!(conflict_res, Err(Error::AlreadyExists { .. })));
            assert!(good_cas_res.is_ok());
            assert!(matches!(bad_cas_res, Err(Error::Precondition { .. })));

            let mut etags = BTreeSet::new();
            for res in batch_res {
                let put = res.unwrap();
                assert!(etags.insert(put.e_tag.unwrap().parse::<i64>().unwrap()));
            }
            assert_eq!(etags.len(), 32);

            // Verify updated body survived in SQLite.
            let got = store
                .get(&Path::from("cells/c0/own.json"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(got.as_ref(), b"updated");

            // Verify prefix boundaries ("a/b" vs "a/b2" vs "a/b/c") and percent-encoded keys.
            for k in ["a/b", "a/b2", "a/b/c", "a/b/přehled.html"] {
                store
                    .put(&Path::from(k), Bytes::from_static(b"x").into())
                    .await
                    .unwrap();
            }
            let listed: Vec<String> = store
                .list(Some(&Path::from("a/b")))
                .map(|r| r.unwrap().location.to_string())
                .collect()
                .await;
            assert_eq!(listed, vec!["a/b/c", "a/b/p%C5%99ehled.html"]);

            let delim = store
                .list_with_delimiter(Some(&Path::from("a")))
                .await
                .unwrap();
            assert_eq!(
                delim
                    .common_prefixes
                    .iter()
                    .map(|p| p.as_ref())
                    .collect::<Vec<_>>(),
                vec!["a/b"]
            );
            assert_eq!(
                delim
                    .objects
                    .iter()
                    .map(|o| o.location.as_ref())
                    .collect::<Vec<_>>(),
                vec!["a/b", "a/b2"]
            );

            // Paginated listing across delimiter groups.
            let page1 = store
                .list_paginated(
                    Some("cells/"),
                    PaginatedListOptions {
                        delimiter: Some("/".into()),
                        max_keys: Some(2),
                        ..PaginatedListOptions::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(page1.result.common_prefixes.len(), 2);
            assert!(page1.page_token.is_some());

            let page2 = store
                .list_paginated(
                    Some("cells/"),
                    PaginatedListOptions {
                        delimiter: Some("/".into()),
                        max_keys: Some(2),
                        page_token: page1.page_token,
                        ..PaginatedListOptions::default()
                    },
                )
                .await
                .unwrap();
            assert!(!page2.result.common_prefixes.is_empty());
        });
    }
}
