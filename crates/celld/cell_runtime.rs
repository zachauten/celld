// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! What a node's cell runtime holds whichever engine runs the cells: the
//! generations it resolves calls against, the data directory, replication,
//! wake discovery and facet streams. Each engine's `RuntimeManager` wraps one
//! and adds what only its engine knows: cells, isolates, requests.

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::anyhow;
use anyhow::Context;

use crate::asyncrt;
use crate::engine_api::AlarmObserver;
use crate::generation::{Generation, GenerationId, HttpRouteTable};
use crate::ltx_replication::Replication;
use crate::protocol::{AppEntry, AppsManifest};
use crate::wake::WakeFlusher;

/// Per-app generation state: the currently serving generation and any
/// superseded generations whose isolates (e.g. active SIP/UDP media DOs) are
/// still draining.
pub(crate) struct AppSlot {
    pub(crate) current: Arc<Generation>,
    pub(crate) draining: Vec<Arc<Generation>>,
    pub(crate) last_used_mono_ms: u64,
}

/// The generations a node can resolve a call against across all loaded apps:
/// the current generation of each app and any superseded ones still draining.
///
/// One value under one lock, because installing the new generation and
/// keeping the previous one resolvable are the same instant. Held apart,
/// the window between them resolved an in-flight call from the previous
/// generation against the new deployment graph.
pub(crate) struct Generations {
    pub(crate) default_app: String,
    pub(crate) apps: HashMap<String, AppSlot>,
    pub(crate) next_id: GenerationId,
    pub(crate) manifest: Option<AppsManifest>,
    pub(crate) http_router: HttpRouteTable,
}

#[derive(Clone)]
pub struct CellRuntime {
    /// The generations a call can resolve against. A reader takes one
    /// snapshot and never holds the lock across an await.
    pub(crate) generations: Arc<std::sync::RwLock<Generations>>,
    pub(crate) data_dir: Arc<PathBuf>,
    pub(crate) replication: Option<Replication>,
    pub(crate) wake: Option<Arc<WakeFlusher>>,
    pub(crate) alarm_observer: AlarmObserver,
    /// The facet streams of each resident root object.
    pub(crate) facets: crate::facet_streams::FacetStreams,
    pub(crate) node: Arc<str>,
    pub(crate) region: Arc<str>,
}

impl CellRuntime {
    pub(crate) fn new(
        generation: Arc<Generation>,
        data_dir: PathBuf,
        replication: Option<Replication>,
        wake: Option<Arc<WakeFlusher>>,
        alarm_observer: AlarmObserver,
        node: String,
        region: String,
    ) -> anyhow::Result<Self> {
        require_cell_scope_capacity(&data_dir)?;
        let default_app = generation.app_id().to_string();
        let next_id = generation.id.saturating_add(1);
        let mut apps = HashMap::new();
        apps.insert(
            default_app.clone(),
            AppSlot {
                current: generation,
                draining: Vec::new(),
                last_used_mono_ms: asyncrt::mono_ms(),
            },
        );
        Ok(Self {
            generations: Arc::new(std::sync::RwLock::new(Generations {
                default_app,
                apps,
                next_id,
                manifest: None,
                http_router: HttpRouteTable::default(),
            })),
            data_dir: Arc::new(data_dir),
            replication,
            wake,
            alarm_observer,
            facets: Default::default(),
            node: Arc::from(node),
            region: Arc::from(region),
        })
    }

    /// The generation this node serves now (for the default app).
    ///
    /// A caller that makes more than one decision from it takes the snapshot
    /// once and uses it throughout: the current generation can change between
    /// two reads, and a request must see one deployment graph, not two.
    pub fn generation(&self) -> Arc<Generation> {
        let generations = self.generations.read().expect("generation lock poisoned");
        generations
            .apps
            .get(&generations.default_app)
            .or_else(|| generations.apps.values().next())
            .expect("at least one generation is always installed")
            .current
            .clone()
    }

    /// The currently serving generation for `app_id`, if loaded.
    pub fn app_generation(&self, app_id: &str) -> Option<Arc<Generation>> {
        let generations = self.generations.read().expect("generation lock poisoned");
        generations
            .apps
            .get(app_id)
            .map(|slot| slot.current.clone())
    }

    /// Snapshot of all loaded `(app_id, current_generation)` pairs.
    pub fn all_app_generations(&self) -> Vec<(String, Arc<Generation>)> {
        let generations = self.generations.read().expect("generation lock poisoned");
        generations
            .apps
            .iter()
            .map(|(app, slot)| (app.clone(), slot.current.clone()))
            .collect()
    }

    /// Whether this runtime has a multi-app manifest (`deploy/apps.json`) installed.
    pub fn is_multi_app(&self) -> bool {
        self.generations
            .read()
            .expect("generation lock poisoned")
            .manifest
            .is_some()
    }

    /// Snapshot of the latest `AppsManifest`, if operating in multi-app mode.
    pub fn apps_manifest(&self) -> Option<AppsManifest> {
        self.generations
            .read()
            .expect("generation lock poisoned")
            .manifest
            .clone()
    }

    /// Update the installed `AppsManifest` and rebuild the HTTP route table.
    pub fn set_apps_manifest(&self, manifest: AppsManifest) {
        let mut generations = self.generations.write().expect("generation lock poisoned");
        generations.http_router = HttpRouteTable::from_manifest(&manifest);
        if let Some(default_app) = &manifest.default_http_app {
            if generations.apps.contains_key(default_app) {
                generations.default_app = default_app.clone();
            }
        }
        generations.manifest = Some(manifest);
    }

    /// Look up an app's manifest entry if present.
    pub fn app_entry(&self, app_id: &str) -> Option<AppEntry> {
        self.generations
            .read()
            .expect("generation lock poisoned")
            .manifest
            .as_ref()
            .and_then(|m| m.apps.get(app_id).cloned())
    }

    /// Resolve an HTTP `(host, path)` to an app ID using the installed route table.
    pub fn resolve_http_route(&self, host: &str, path: &str) -> Option<String> {
        let generations = self.generations.read().expect("generation lock poisoned");
        if generations.manifest.is_none() {
            return Some(generations.default_app.clone());
        }
        generations
            .http_router
            .resolve(host, path)
            .map(str::to_string)
    }

    /// Configured media drain ceiling (ms) for `app_id`, falling back to
    /// `CELLD_MEDIA_DRAIN_MAX_AGE_S`.
    pub fn media_drain_max_age_ms(&self, app_id: &str) -> Option<u64> {
        let override_secs = self
            .app_entry(app_id)
            .and_then(|entry| entry.media_drain_max_age_s);
        crate::generation::media_drain_max_age_ms(override_secs)
    }

    /// The generation an isolate was built for: the current one when the id
    /// matches, otherwise a superseded generation still draining. Zero — the
    /// tag of an isolate built outside any generation — and an id whose
    /// generation has finished draining both resolve to the default current one.
    pub fn generation_by_id(&self, id: GenerationId) -> Arc<Generation> {
        let generations = self.generations.read().expect("generation lock poisoned");
        if id != 0 {
            for slot in generations.apps.values() {
                if slot.current.id == id {
                    return slot.current.clone();
                }
                if let Some(found) = slot.draining.iter().find(|g| g.id == id) {
                    return found.clone();
                }
            }
        }
        generations
            .apps
            .get(&generations.default_app)
            .or_else(|| generations.apps.values().next())
            .expect("at least one generation is always installed")
            .current
            .clone()
    }

    /// The id the next generation takes: monotonic across all apps on this
    /// node, so an id is never reused while an isolate still carries it.
    pub fn next_generation_id(&self) -> GenerationId {
        let mut generations = self.generations.write().expect("generation lock poisoned");
        let id = generations.next_id;
        generations.next_id = id.saturating_add(1);
        id
    }

    /// The generations still draining across all apps, for `/state`. Each one
    /// holds its isolates until the last cell in them moves, so the caller
    /// reads the census from the generation and not only its version.
    pub fn draining_generations(&self) -> Vec<Arc<Generation>> {
        let generations = self.generations.read().expect("generation lock poisoned");
        generations
            .apps
            .values()
            .flat_map(|slot| slot.draining.iter().cloned())
            .collect()
    }

    /// Resolve a client-supplied cell id to a scope.
    ///
    /// The id arrives from the network, and the scope it becomes is used as a
    /// path component and as an object-store key, so the charset gate runs
    /// first. Without it a scope carries its own path segments and `db_path`
    /// walks out of the data directory through them.
    ///
    /// The fleet-wide storage gate runs a second time on the composed scope. A
    /// bare id takes a class prefix, so the scope that reaches storage is the
    /// value that must fit.
    pub fn cell_scope(&self, id: &str) -> anyhow::Result<String> {
        if !celld_logic::cell::valid_cell_scope(id) {
            return Err(anyhow!("cell id is not a well-formed scope"));
        }
        if id.contains(':') {
            return Ok(id.to_string());
        }
        let generation = self.generation();
        let class = generation.default_do_class().ok_or_else(|| {
            anyhow!("a bare cell id requires exactly one configured Durable Object class")
        })?;
        let scope = format!("{class}:{id}");
        if !celld_logic::cell::valid_cell_scope(&scope) {
            return Err(anyhow!("cell id is not a well-formed scope"));
        }
        Ok(scope)
    }

    pub fn replication(&self) -> Option<Replication> {
        self.replication.clone()
    }

    /// Read the filesystem inventory after the core has replaced the exact
    /// clean predecessor lease generation.
    pub fn local_reload_cells(&self) -> anyhow::Result<Vec<celld_logic::LocalCell>> {
        let replication = self
            .replication
            .as_ref()
            .context("local reload requires replication")?;
        Ok(replication.local_cells())
    }

    pub fn replication_status(&self) -> std::io::Result<Option<std::process::ExitStatus>> {
        match &self.replication {
            Some(replication) => replication.process_status(),
            None => Ok(None),
        }
    }

    pub async fn ensure_durable(
        &self,
        cell: &str,
        epoch: u64,
        revocable: bool,
    ) -> anyhow::Result<()> {
        let Some(replication) = &self.replication else {
            return Ok(());
        };
        for facet in self.facets.resident(cell, epoch) {
            replication.ensure_durable(&facet, epoch, revocable).await?;
        }
        replication.ensure_durable(cell, epoch, revocable).await
    }

    /// The output-gate durability wait (see `Replication::await_durable`).
    /// Returns the proved durable position and its proof source; with no
    /// replicator every position is trivially durable, and the fleet source
    /// keeps the gate read-free exactly like the old immediate release.
    pub async fn await_durable(
        &self,
        cell: &str,
        epoch: u64,
        position: u64,
    ) -> anyhow::Result<(u64, celld_logic::ProofSource)> {
        match &self.replication {
            Some(replication) => replication.await_durable(cell, epoch, position).await,
            None => Ok((position, celld_logic::ProofSource::Fleet)),
        }
    }

    /// Activate a facet's stream and answer its database file.
    pub async fn open_facet(
        &self,
        root: &str,
        epoch: u64,
        names: &[String],
    ) -> anyhow::Result<(PathBuf, bool)> {
        self.facets
            .open(
                self.replication.as_ref(),
                |cell, epoch| self.db_path(cell, epoch),
                root,
                epoch,
                names,
            )
            .await
    }

    /// Delete a facet's stream and every stream below it.
    pub async fn delete_facet(
        &self,
        root: &str,
        epoch: u64,
        names: &[String],
    ) -> anyhow::Result<()> {
        self.facets
            .delete(
                self.replication.as_ref(),
                |cell| self.data_dir.join(cell),
                root,
                epoch,
                names,
            )
            .await
    }

    /// Prove every committed write of a facet's stream durable.
    pub async fn prove_facet(&self, stream: &str, epoch: u64) -> anyhow::Result<()> {
        self.await_durable(stream, epoch, 0).await.map(|_| ())
    }

    pub(crate) fn db_path(&self, cell: &str, epoch: u64) -> PathBuf {
        // A runtime without replication has no remote epoch namespace, so it
        // keeps its only SQLite family at the existing e1 path across logical
        // ownership epochs. The stable path survives a restart, needs no
        // multi-file SQLite family move, and remains compatible with older
        // releases.
        let epoch = if self.replication.is_some() { epoch } else { 1 };
        self.data_dir
            .join(cell)
            .join("ltx")
            .join(format!("e{epoch}"))
            .join("db.sqlite")
    }

    pub fn alarm_covered(&self, cell: &str, alarm: celld_logic::wake::AlarmSnapshot) -> bool {
        match (alarm.at_ms(), &self.wake) {
            (None, _) => true,
            (Some(_), Some(wake)) if self.replication.is_some() => wake.covered(cell, alarm),
            (Some(_), None) => false,
            (Some(_), Some(_)) => false,
        }
    }

    pub fn node(&self) -> &str {
        &self.node
    }

    pub fn region(&self) -> &str {
        &self.region
    }
}

fn require_cell_scope_capacity(data_dir: &Path) -> anyhow::Result<()> {
    asyncrt::fs()
        .create_dir_all(data_dir)
        .with_context(|| format!("create data directory {}", data_dir.display()))?;
    let reported = asyncrt::filesystem_name_max(data_dir)
        .with_context(|| format!("read NAME_MAX for {}", data_dir.display()))?
        .with_context(|| {
            format!(
                "the filesystem does not report NAME_MAX for {}",
                data_dir.display()
            )
        })?;
    let name_max = usize::try_from(reported).context("NAME_MAX does not fit usize")?;
    require_cell_scope_name_max(name_max)
}

pub(crate) fn require_cell_scope_name_max(name_max: usize) -> anyhow::Result<()> {
    anyhow::ensure!(
        name_max >= celld_logic::cell::MAX_CELL_SCOPE,
        "the data filesystem supports {name_max}-byte names, but celld requires {}",
        celld_logic::cell::MAX_CELL_SCOPE
    );
    Ok(())
}
