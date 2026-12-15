use crate::batch::{PendingOp, RelocatedWriteBatch, WriteBatch};
use crate::cell::CellId;
use crate::checkpoint::DbCheckpoint;
use crate::compressed_batch::{
    BatchCodec, CompressedBatch, decompress_wal_entry, find_record, find_record_by,
};
use crate::config::Config;
use crate::context::{DbOpKind, KsContext, ReadType, WalEntryKind};
use crate::control::{ControlRegion, ControlRegionStore, RelocateFiles, SideWalState};
use crate::crc::IntoBytesFixed;
use crate::flusher::{IndexFlusher, RelocationFlush};
use crate::gen_watermark;
use crate::index::index_format::{IndexFormat, IndexIterCaches};
use crate::index::index_table::IndexTable;
use crate::index::levels::IndexLevels;
use crate::index_blob_cache::IndexBlobCache;
use crate::iterators::IteratorResult;
use crate::iterators::db_iterator::{DbIterator, IterationSource};
use crate::key_shape::{KeyShape, KeySpace, KeySpaceDesc, KeySpaces, KeyType};
use crate::large_table::{GetResult, LargeTable, Loader, PendingBatchOp};
use crate::lock::DbLock;
use crate::lookup::RandomRead;
use crate::metrics::{Metrics, TimerExt};
use crate::position_cache::{CacheOutcome, PositionCache};
use crate::relocation::updates::RelocationUpdates;
use crate::relocation::{RelocationCommand, RelocationDriver, RelocationStrategy, Relocator};
use crate::state_snapshot::{self, PendingSnapshot};
use crate::wal::layout::{WalKind, WalLayout};
use crate::wal::position::{LastProcessed, WalFileId, WalPosition};
use crate::wal::tracker::{SharedLastProcessed, WalGuard};
use crate::wal::{MIN_MAX_MAPS, PreparedWalWrite, Wal, WalError, WalRandomRead, WalWriter};
use bytes::{Buf, BufMut, BytesMut};
use minibytes::Bytes;
use parking_lot::Mutex;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io;
use std::io::Write;
use std::iter;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak, mpsc};
use std::thread;
use std::time::{Duration, Instant};

pub struct Db {
    /// Canonicalized database directory; used to rewrite the keyspace
    /// registry when a keyspace is destroyed.
    path: PathBuf,
    pub(crate) large_table: LargeTable,
    pub(crate) wal: Arc<Wal>,
    pub(crate) indexes: Arc<Wal>,
    pub(crate) wal_writer: WalWriter,
    pub(crate) index_writer: WalWriter,
    /// Side WALs for non-G0 generations. Indexed by `generation - 1`. Empty
    /// when `config.wal_generations <= 1`. Each side WAL lives in its own
    /// subdirectory (`gen<N>`) and is not replayed into the index — it is the
    /// destination of relocation promotions.
    pub(crate) generation_wals: Vec<Arc<Wal>>,
    pub(crate) generation_writers: Vec<WalWriter>,
    /// Directory of each side WAL (indexed by `generation - 1`); holds the
    /// generation's `durable` watermark file next to its WAL files.
    generation_paths: Vec<PathBuf>,
    /// The reclaimed files of each side WAL (indexed by `generation - 1`).
    generation_reclaimed: Vec<Mutex<ReclaimedFiles>>,
    pub(crate) control_region_store: Mutex<ControlRegionStore>,
    /// What a control-region store syncs; taken under `control_region_store`.
    store_sync: Mutex<StoreSync>,
    pub(crate) config: Arc<Config>,
    metrics: Arc<Metrics>,
    pub(crate) key_shape: KeyShape,
    /// Canonical name → handle map for the keyspaces the caller declared;
    /// resolved via [`Db::ks`] / [`Db::try_ks`] / [`Db::single_ks`].
    keyspaces: KeySpaces,
    relocator: Relocator,
    /// Set while a WAL-based relocation run is in progress. The run stores a
    /// control region after each stripe, and the periodic snapshot thread
    /// skips its size-triggered snapshots meanwhile; hourly ones still run.
    /// The thread reads the flag once per tick, so a snapshot it has already
    /// started when a run begins runs to completion alongside the run.
    pub(crate) relocation_running: AtomicBool,
    /// Present when `Config::compressed_batch_cache_bytes` is set; serves
    /// decompressed `CompressedBatch` bodies on the read paths.
    decompress_cache: Option<PositionCache>,
    /// Present when `Config::index_blob_cache_bytes` is set; serves whole
    /// index blobs that have aged out of the index WAL's mmap window to the
    /// index readers (see `index_blob_cache`). Shared with the lazy readers
    /// it hands out, hence the `Arc`.
    index_blob_cache: Option<Arc<IndexBlobCache>>,
    commit_pool: Option<rayon::ThreadPool>,
    /// One handle per pending-promotion shard, for waking threads after batch commits.
    /// Index `i` owns mutex shards where `mutex_idx % len == i`.
    pending_promotion_threads: Box<[OnceLock<thread::Thread>]>,
    _lock: Mutex<Option<DbLock>>,
}

pub type DbResult<T> = Result<T, DbError>;

/// Side-WAL handles for non-G0 generations, all indexed by `generation - 1`.
#[derive(Default)]
struct GenerationWals {
    wals: Vec<Arc<Wal>>,
    writers: Vec<WalWriter>,
    paths: Vec<PathBuf>,
    reclaimed: Vec<Mutex<ReclaimedFiles>>,
    /// The durable watermark each side WAL opened at.
    watermarks: Vec<u64>,
}

/// Where a control-region store starts syncing each WAL, and the side-WAL
/// watermarks last saved (see `Db::rebuild_control_region_from`).
///
/// A store syncs a WAL from its tracker's `last_processed` at the previous
/// store, without the cap a checkpoint's latch puts on it
/// (`unlatched_last_processed`): every frame below it was written by then,
/// and that store synced it. Frames at or above it may have been in
/// flight, so the next store syncs the files from there on. 0 until the
/// first store, which syncs every file: a frame written before the open
/// may still be only in the page cache.
///
/// A WAL sync or watermark save that fails during a store, or the WAL sync
/// of a state snapshot, sets `failed`, and every later store and snapshot
/// of this `Db` then fails before it syncs anything.
/// After a failed fsync Linux may drop the dirty pages and report the next
/// fsync of the same file as a success, so a retry could store a control
/// region pointing at bytes that never reached the disk, and the relocation
/// GC and side-WAL reclamation that follow a store would delete the only
/// durable copies. Reopening the `Db` replays from the last stored control
/// region instead.
struct StoreSync {
    main_from: u64,
    index_from: u64,
    side_from: Vec<u64>,
    saved_watermarks: Vec<u64>,
    failed: bool,
    /// Makes the next WAL sync of a store fail, for tests.
    #[cfg(test)]
    fail_next_sync: bool,
}

impl StoreSync {
    /// The error a store or snapshot returns once `failed` is set.
    fn failed_error() -> DbError {
        DbError::Io(io::Error::other(
            "an earlier WAL sync or side-WAL watermark save failed; reopen the database",
        ))
    }

    /// Fails when a test made the next WAL sync of a store or snapshot fail.
    fn injected_failure(&mut self) -> DbResult<()> {
        #[cfg(test)]
        if std::mem::take(&mut self.fail_next_sync) {
            return Err(DbError::Io(io::Error::other("injected WAL sync failure")));
        }
        Ok(())
    }
}

/// The files of one side WAL that reclamation has emptied: every record
/// still live in them was copied to the side WAL's tail and re-pointed
/// (see `RelocationDriver::reclaim_side_wal_files`).
#[derive(Default)]
struct ReclaimedFiles {
    /// Every file marked as reclaimed. A control region store records the
    /// set as it is when the store begins; a file is marked only once no
    /// cell points into it, so a snapshot taken afterwards cannot either.
    marked: BTreeSet<WalFileId>,
    /// The marked files a stored control region lists. Nothing on disk
    /// points into them any more: they may be deleted, and a position in
    /// one of them reads as a reclaimed record.
    stored: BTreeSet<WalFileId>,
}

pub const MAX_KEY_LEN: usize = u16::MAX as usize;
pub const CONTROL_REGION_FILE: &str = "cr";

impl Db {
    pub fn open(
        path: &Path,
        key_shape: KeyShape,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> DbResult<Arc<Self>> {
        let lock = DbLock::acquire(path, config.open_lock_retry_timeout)?;
        Self::open_locked(path, lock, key_shape, config, metrics)
    }

    /// [`Self::open`] with the database's lock already held: a state-snapshot
    /// restore keeps it from before it rewinds the database until the
    /// database is open.
    pub(crate) fn open_locked(
        path: &Path,
        lock: DbLock,
        key_shape: KeyShape,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> DbResult<Arc<Self>> {
        config.validate();
        let path = path.canonicalize()?;
        state_snapshot::check_no_interrupted_restore(&path)?;
        let (key_shape, keyspaces, registry_dirty) = Self::reconcile_key_shape(&path, key_shape)?;
        // Validate the *reconciled* shape: a keyspace retained from the
        // persisted registry (dropped from the declared shape) carries its
        // registry config — including promote_during_relocation — and must
        // pass the same checks as declared keyspaces.
        Self::validate_key_shape_against_config(&key_shape, &config);
        // Read before any file is created or opened for writing, so that a
        // configuration the stored control region rejects leaves the
        // directory as it was.
        let (control_region_store, control_region) =
            Self::read_or_create_control_region(path.join(CONTROL_REGION_FILE), &key_shape)?;
        Self::validate_wal_generations(control_region.side_wals(), &config);
        Self::validate_promoted_key_spaces(control_region.side_wals(), &key_shape);
        Self::maybe_create_config_file(&path, &config)?;
        let wal = Wal::open(&path, config.wal_layout(WalKind::Replay), metrics.clone())?;
        let indexes = Wal::open(&path, config.wal_layout(WalKind::Index), metrics.clone())?;
        let GenerationWals {
            wals: generation_wals,
            writers: generation_writers,
            paths: generation_paths,
            reclaimed: generation_reclaimed,
            watermarks: generation_watermarks,
        } = Self::open_generation_wals(&path, &config, &metrics, control_region.side_wals())?;
        if registry_dirty {
            // Persisted only after the control region verified the canonical
            // shape, so a bad declaration never overwrites the registry.
            // No WAL write can happen before `open` returns, so the registry
            // is always durable before the first write that uses a new id.
            Self::write_shape_file(&path, &key_shape)?;
        }

        // Create channels for flusher threads first
        let (flusher_senders, flusher_receivers) = (0..config.num_flusher_threads)
            .map(|_| mpsc::channel())
            .unzip();
        let (relocator_sender, relocator_receiver) = mpsc::channel();

        let flusher = IndexFlusher::new(flusher_senders, metrics.clone());
        let relocator = Relocator(relocator_sender);
        // The WAL tracker, started by `replay_wal`, publishes its externally
        // observed `last_processed` into this handle; the key space contexts
        // built before it read the handle.
        let last_processed = SharedLastProcessed::default();
        let large_table = LargeTable::from_unloaded(
            &key_shape,
            control_region.snapshot(),
            config.clone(),
            flusher,
            metrics.clone(),
            last_processed.clone(),
            indexes.as_ref(),
        );
        // The key spaces whose stored levels may hold generation-flagged
        // positions, which replay must not shadow (see
        // `LargeTableEntry::apply_replay_buffer`).
        if let Some(side_wals) = control_region.side_wals() {
            for ks in side_wals.promoted_keyspaces() {
                large_table.ks_context(*ks).mark_promoted();
            }
        }
        let wal_iterator = wal.wal_iterator_for_writer(control_region.last_position())?;
        let wal_writer = crate::wal_replay::replay_wal(
            &large_table,
            &key_shape,
            wal_iterator,
            &metrics,
            last_processed,
        )?;
        // The writer resumes at the end of the replayed prefix. A cell
        // frontier above that position was stored when the WAL reached
        // further than it does now (frames lost to a power failure after
        // the store, a CRC failure inside the replay range, a control region
        // restored next to an older WAL), and the offsets in between are
        // about to be handed out again.
        let writer_start = wal_writer.position();
        let lowered_frontiers = large_table.lower_last_processed_to(writer_start);
        let last_index_position = control_region.last_index_wal_position();
        // Restore the mapped window over the fragments holding live index
        // blobs; see `WalIterator::premap_live_fragments` for why.
        let index_writer = indexes.writer_after_premapped(
            last_index_position,
            control_region.snapshot().iter_valid_val_positions(),
        )?;
        let control_region_store = Mutex::new(control_region_store);

        let commit_pool = if config.commit_pool_size > 0 {
            Some(
                rayon::ThreadPoolBuilder::new()
                    .num_threads(config.commit_pool_size)
                    .thread_name(|idx| format!("commit-pool-{}", idx))
                    .build()
                    .expect("Failed to create commit thread pool"),
            )
        } else {
            None
        };

        let num_promotion_threads = config.num_pending_promotion_threads.max(1);
        let pending_promotion_threads = (0..num_promotion_threads)
            .map(|_| OnceLock::new())
            .collect::<Box<[_]>>();

        let decompress_cache = config.compressed_batch_cache_bytes.map(|max_bytes| {
            let reachable_wal = wal.clone();
            PositionCache::new(
                max_bytes,
                Box::new(move |position| reachable_wal.is_reachable(position)),
                metrics.decompress_cache_metrics(),
            )
        });
        let index_blob_cache = config.index_blob_cache_bytes.map(|max_bytes| {
            let reachable_indexes = indexes.clone();
            let frame_indexes = indexes.clone();
            Arc::new(IndexBlobCache::new(
                max_bytes,
                config.index_blob_cache_min_bytes,
                Box::new(move |position| reachable_indexes.is_reachable(position)),
                Box::new(move |position| frame_indexes.read(position).map(|(_, payload)| payload)),
                &metrics,
            ))
        });

        let this = Self {
            path: path.clone(),
            large_table,
            wal_writer,
            index_writer,
            wal,
            indexes,
            generation_wals,
            generation_writers,
            generation_paths,
            generation_reclaimed,
            control_region_store,
            store_sync: Mutex::new(StoreSync {
                main_from: 0,
                index_from: 0,
                side_from: vec![0; generation_watermarks.len()],
                saved_watermarks: generation_watermarks,
                failed: false,
                #[cfg(test)]
                fail_next_sync: false,
            }),
            config,
            metrics: metrics.clone(),
            key_shape,
            keyspaces,
            relocator,
            relocation_running: AtomicBool::new(false),
            decompress_cache,
            index_blob_cache,
            commit_pool,
            pending_promotion_threads,
            _lock: Mutex::new(Some(lock)),
        };
        this.report_memory_estimates();
        let this = Arc::new(this);

        // Now start the flusher threads with the weak reference
        let weak_db = Arc::downgrade(&this);
        let _handles = IndexFlusher::start_threads(flusher_receivers, weak_db, metrics.clone());

        // Start the relocator with the weak reference
        let _handle = RelocationDriver::start(
            Arc::downgrade(&this),
            path,
            relocator_receiver,
            metrics.clone(),
        );

        // Start the event-driven pending-promotion threads (one per shard) and the flat-promotion
        // polling thread.
        let num_shards = this.pending_promotion_threads.len();
        let _pending_handles: Vec<_> = (0..num_shards)
            .map(|shard_idx| {
                Self::start_pending_promotion_job(Arc::downgrade(&this), shard_idx, num_shards)
            })
            .collect();
        let _flat_handle = Self::start_flat_promotion_job(Arc::downgrade(&this));

        // todo: store handles and wait for them on Db drop

        if lowered_frontiers > 0 {
            // The control region on disk still carries those frontiers, and
            // a restart replays against it: a record written below one of
            // them from here on would count as covered by levels that never
            // held it (see `LargeTableEntry::apply_replay_buffer`). Store a
            // control region with the lowered frontiers before `open`
            // returns, so no write is acknowledged against the stale one.
            eprintln!(
                "tidehunter: the control region of {} is ahead of the WAL: {lowered_frontiers} cell frontier(s) were above the WAL end at {writer_start}; storing a control region before accepting writes",
                this.path.display()
            );
            this.rebuild_control_region()?;
        }

        Ok(this)
    }

    /// Deletes the database directory at `path` if no other process holds the lock.
    /// Returns `ErrorKind::AlreadyExists` if the database is currently open.
    pub fn drop_db(path: &Path) -> io::Result<()> {
        let _lock = DbLock::acquire(path, Duration::ZERO)?;
        std::fs::remove_dir_all(path)
    }

    /// Path of the canonical keyspace registry: the shape in canonical id
    /// order, written during `Db::open` — before any WAL write can happen —
    /// at creation and whenever a keyspace is added or removed, and by
    /// `Db::destroy_key_space` to persist a tombstone. The entry order in
    /// this file defines the keyspace ids used in WAL bytes and the control
    /// region.
    pub(crate) fn shape_v2_file_path(path: &Path) -> PathBuf {
        path.join("shape_v2.yaml")
    }

    /// Path of the legacy shape file. Written once at creation by older
    /// versions and never updated, so it may lack keyspaces added later.
    /// Read-only fallback for databases that predate `shape_v2.yaml`.
    fn shape_file_path(path: &Path) -> PathBuf {
        path.join("shape.yaml")
    }

    /// Establishes the canonical keyspace order for this database and the set
    /// of keyspaces exposed to the caller.
    ///
    /// The canonical order is the order keyspaces were first created in,
    /// recorded in the `shape_v2.yaml` registry. The declared `KeyShape` may
    /// list the registry's keyspaces — matched by name — in any order; new
    /// keyspaces are appended. A keyspace in the registry but absent from the
    /// declared shape is **retained** as a live keyspace internally (data
    /// preserved, never destroyed implicitly) but is simply not exposed —
    /// re-declaring its name later reconnects to the same id with its data
    /// intact (this mirrors RocksDB, which never drops a column family
    /// implicitly). Explicit deletion of a retained keyspace is
    /// [`Db::destroy_key_space`]; its registry tombstone keeps the id slot
    /// but no longer matches the name.
    ///
    /// Returns the canonical-ordered shape (the full set of keyspaces, used
    /// for everything internal: WAL bytes, index, control region), the
    /// [`KeySpaces`] map exposing the declared keyspaces by name (returned by
    /// `Db::open`), and whether the registry needs to be (re)written. The
    /// caller persists the registry only after the control region verified
    /// the canonical shape, so a bad declaration never overwrites it; no WAL
    /// write can happen before `open` returns, so the registry is always
    /// durable before the first write that uses a new id.
    ///
    /// When the registry does not exist, the declared order itself is
    /// canonical: databases written before the registry existed allowed
    /// appending keyspaces only, so their declared order always matches the
    /// ids in the WAL. Reordering keyspaces of such a database requires
    /// opening it once with the original shape first (which creates the
    /// registry).
    fn reconcile_key_shape(
        path: &Path,
        declared: KeyShape,
    ) -> DbResult<(KeyShape, KeySpaces, bool)> {
        let registry_path = Self::shape_v2_file_path(path);
        // Only the name order is taken from the stored shape; runtime
        // configuration (compactors, bloom filters, etc.) comes from the
        // declared shape for exposed keyspaces and from the registry for
        // retained (undeclared) ones.
        let registry = if registry_path.exists() {
            Some(Self::load_shape_from_file(&registry_path)?)
        } else {
            None
        };
        let (key_shape, keyspaces, changed) = declared.reorder_to_canonical(registry.as_ref());
        let registry_dirty = registry.is_none() || changed;
        Ok((key_shape, keyspaces, registry_dirty))
    }

    /// Atomically writes the canonical shape to `shape_v2.yaml`
    /// (write to a temp file, fsync, rename).
    fn write_shape_file(path: &Path, key_shape: &KeyShape) -> DbResult<()> {
        let shape_file_path = Self::shape_v2_file_path(path);
        let yaml = key_shape.to_yaml().map_err(|e| {
            DbError::Io(io::Error::other(format!(
                "Failed to serialize key shape: {e}"
            )))
        })?;
        let temp_file = shape_file_path.with_extension("yaml.tmp");
        {
            let mut file = File::create(&temp_file)?;
            file.write_all(yaml.as_bytes())?;
            file.sync_all()?;
        }
        std::fs::rename(&temp_file, &shape_file_path)?;
        Ok(())
    }

    /// Load key shape from database directory.
    /// Prefers the canonical `shape_v2.yaml`, falling back to the legacy
    /// `shape.yaml` for databases that predate it.
    #[doc(hidden)] // Used by tools/tideconsole for loading database schema
    pub fn load_key_shape(path: &Path) -> DbResult<KeyShape> {
        let v2_path = Self::shape_v2_file_path(path);
        if v2_path.exists() {
            return Self::load_shape_from_file(&v2_path);
        }
        let legacy_path = Self::shape_file_path(path);
        if legacy_path.exists() {
            return Self::load_shape_from_file(&legacy_path);
        }
        Err(DbError::Io(io::Error::new(
            io::ErrorKind::NotFound,
            format!(
                "Key shape file not found at {} or {}",
                v2_path.display(),
                legacy_path.display()
            ),
        )))
    }

    fn load_shape_from_file(shape_file_path: &Path) -> DbResult<KeyShape> {
        let yaml = std::fs::read_to_string(shape_file_path)?;
        KeyShape::from_yaml(&yaml).map_err(|e| {
            DbError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Failed to deserialize key shape: {e}"),
            ))
        })
    }

    pub fn config_file_path(path: &Path) -> PathBuf {
        path.join("config.yaml")
    }

    /// Create config file if it doesn't exist
    fn maybe_create_config_file(path: &Path, config: &Config) -> DbResult<()> {
        let config_file_path = Self::config_file_path(path);
        if !config_file_path.exists() {
            let yaml = serde_yaml::to_string(config).map_err(|e| {
                DbError::Io(io::Error::other(format!("Failed to serialize config: {e}")))
            })?;
            std::fs::write(&config_file_path, yaml)?;
        }
        Ok(())
    }

    /// Load config from database directory.
    ///
    /// `config.yaml` is written once, when the database is created, while
    /// `wal_generations` can be raised later. Once records are promoted the
    /// value the control region was stored with is one the database is known
    /// to open with (see `validate_wal_generations`), which the file's may
    /// not be, so that value replaces the file's. Before that, a key space
    /// the stored registry has promoting opens only with a side WAL (see
    /// `validate_key_shape_against_config`), so the value is raised to 2.
    /// A control region whose head cannot be read leaves the file's value.
    /// Such a key space also opens only with WAL-based relocation, so an
    /// index-based strategy from the file is replaced too.
    #[doc(hidden)] // Used by tools/tideconsole for loading database config
    pub fn load_config(path: &Path) -> DbResult<Config> {
        let config_file_path = Self::config_file_path(path);
        if !config_file_path.exists() {
            return Err(DbError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("Config file not found at {}", config_file_path.display()),
            )));
        }

        let yaml = std::fs::read_to_string(&config_file_path)?;
        let mut config: Config = serde_yaml::from_str(&yaml).map_err(|e| {
            DbError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Failed to deserialize config: {e}"),
            ))
        })?;
        if let Ok(Some(wal_generations)) =
            ControlRegion::stored_wal_generations(&path.join(CONTROL_REGION_FILE))
        {
            config.wal_generations = wal_generations;
        }
        let registry_promotes = || {
            Self::load_key_shape(path).is_ok_and(|key_shape| {
                key_shape
                    .iter_ks()
                    .any(|ks| !ks.destroyed() && ks.promote_during_relocation())
            })
        };
        if registry_promotes() {
            config.wal_generations = config.wal_generations.max(2);
            if matches!(
                config.relocation_strategy,
                RelocationStrategy::IndexBased(_)
            ) {
                config.relocation_strategy = RelocationStrategy::WalBased;
            }
        }
        Ok(config)
    }

    pub fn start_periodic_snapshot(self: &Arc<Self>) {
        // todo account number of bytes read during wal replay
        let position = self.wal_writer.position();
        let weak = Arc::downgrade(self);
        thread::Builder::new()
            .name("snapshot".to_string())
            .spawn(move || Self::periodic_snapshot_thread(weak, position))
            .unwrap();
    }

    fn periodic_snapshot_thread(weak: Weak<Db>, mut position: u64) -> Option<()> {
        let start = Instant::now();
        let mut last_snapshot = Duration::ZERO;
        const SNAPSHOT_EVERY_SECS: u64 = 3600;
        loop {
            // Check if database is still alive periodically (every second) to allow faster shutdown
            for _ in 0..60 {
                if weak.strong_count() == 0 {
                    return None;
                }
                thread::sleep(Duration::from_secs(1));
            }

            let db = weak.upgrade()?;
            db.large_table.report_entries_state();
            // A relocation run stores a control region after each stripe. Its
            // copies would otherwise trigger a snapshot every
            // `snapshot_written_bytes`, flushing every dirty cell many times
            // over one run, so only the hourly snapshot runs meanwhile. It
            // bounds replay after a crash between two stripe stores.
            let relocating = db.relocation_running.load(Ordering::Acquire);
            // todo when we get to wal position wrapping around this will need to be fixed
            let current_wal_position = db.wal_writer.position();
            let written = current_wal_position.checked_sub(position).unwrap();
            let now = start.elapsed();
            let timed_snapshot =
                if now.saturating_sub(last_snapshot).as_secs() >= SNAPSHOT_EVERY_SECS {
                    last_snapshot = now;
                    true
                } else {
                    false
                };
            if timed_snapshot || (!relocating && written > db.config.snapshot_written_bytes()) {
                // todo taint storage instance on failure?
                let snapshot_position = db
                    .rebuild_control_region()
                    .expect("Failed to rebuild control region");
                // snapshot_position is now a u64 offset
                position = snapshot_position;
            }
        }
    }

    fn read_or_create_control_region(
        path: PathBuf,
        key_shape: &KeyShape,
    ) -> Result<(ControlRegionStore, ControlRegion), DbError> {
        let control_region = ControlRegion::read_or_create(&path, key_shape);
        let control_region_store = ControlRegionStore::new(path, &control_region);
        Ok((control_region_store, control_region))
    }

    /// Checks `Config::wal_generations` against the side-WAL state of the
    /// stored control region.
    ///
    /// A control region with that state holds generation-flagged positions,
    /// encoded for the `wal_generations` it was stored with: the flag bit
    /// routes a position to a side WAL and `Config::generation_bits` more
    /// bits select which one. The configured value may differ from the
    /// stored one only while every side WAL that holds records stays
    /// configured and its positions decode unchanged (see
    /// `SideWalState::check_wal_generations`); the next control region is
    /// stored with the configured value. A control region without the state
    /// points into no side WAL and opens with any value.
    fn validate_wal_generations(side_wals: Option<&SideWalState>, config: &Config) {
        let Some(side_wals) = side_wals else {
            return;
        };
        if let Err(reason) = side_wals.check_wal_generations(config.wal_generations) {
            panic!(
                "Config::wal_generations is {} but the database holds promoted records \
                 stored with wal_generations = {}: {reason}",
                config.wal_generations,
                side_wals.wal_generations(),
            );
        }
    }

    /// Checks the declared key spaces against the ones the stored control
    /// region records as holding promoted records.
    ///
    /// Every relocation filter path prunes by main-WAL position: the
    /// WAL-based pass cuts a filtered key space's index below its terminal
    /// position, and the index-based pass only visits entries below its
    /// limit. A promoted record sits at a generation-flagged position,
    /// above any such bound, so the filter would never be asked about it and
    /// the record would stay readable for good.
    /// `validate_key_shape_against_config` rejects a key space that sets
    /// `promote_during_relocation` together with a filter; this rejects a
    /// filter added once records are promoted.
    fn validate_promoted_key_spaces(side_wals: Option<&SideWalState>, key_shape: &KeyShape) {
        let Some(side_wals) = side_wals else {
            return;
        };
        for ks in side_wals.promoted_keyspaces() {
            let ks = key_shape.ks(*ks);
            if ks.destroyed() {
                continue;
            }
            assert!(
                ks.relocation_filter().is_none(),
                "keyspace {:?} holds records promoted to a side WAL and declares a relocation \
                 filter; a relocation filter cannot prune promoted records",
                ks.name(),
            );
        }
    }

    /// Cross-validate per-keyspace settings against global `Config`. Called
    /// from `Db::open` to catch misconfigurations that the keyspace builder
    /// can't see (because `Config` is global, not per-keyspace).
    fn validate_key_shape_against_config(key_shape: &KeyShape, config: &Config) {
        for ks in key_shape.iter_ks() {
            // A destroyed key space stays in the registry for good, with the
            // config it had; it holds no data, is never relocated, and no
            // declaration can change its settings any more.
            if ks.destroyed() || !ks.promote_during_relocation() {
                continue;
            }
            assert!(
                config.wal_generations >= 2,
                "keyspace {:?} sets promote_during_relocation but Config::wal_generations \
                 is {} (must be >= 2)",
                ks.name(),
                config.wal_generations,
            );
            // The WAL-based relocation pass routes filtered keyspaces to the
            // clear-below-terminal path and never writes relocated batches —
            // the promote flag would be silently inert, the exact fallback
            // it exists to prevent.
            assert!(
                ks.relocation_filter().is_none(),
                "keyspace {:?} sets promote_during_relocation together with a relocation \
                 filter; promotion is not supported for filtered keyspaces",
                ks.name(),
            );
            // Only the WAL-based pass promotes (see
            // `relocation_target_generation`), so with the index-based
            // strategy configured the flag would be as inert as with a
            // filter. An index-based pass started through
            // `start_relocation_with_strategy` on a database configured for
            // the WAL-based strategy is fine: its copies go to the main WAL.
            assert!(
                !matches!(
                    config.relocation_strategy,
                    RelocationStrategy::IndexBased(_)
                ),
                "keyspace {:?} sets promote_during_relocation but \
                 Config::relocation_strategy is IndexBased; promotion requires the \
                 WAL-based strategy",
                ks.name(),
            );
        }
    }

    /// Opens side WALs for non-G0 generations. Each generation lives in
    /// `<path>/gen<N>/` and is independent of the main replay/index WALs.
    /// Returns vectors indexed by `generation - 1`.
    ///
    /// The writer's resume position is recovered by walking the side WAL
    /// from the generation's persisted durable watermark (see
    /// `crate::gen_watermark`) until it hits EndOfWal/CRC. Starting at the
    /// watermark — not offset 0 — is what keeps control-region-referenced
    /// frames safe: a write that was in flight at a crash can leave a torn
    /// frame *below* referenced frames, and a scan that stopped there would
    /// zero the fragment tail and re-use the offsets. It also bounds the
    /// open-time scan to the tail written since the last control-region
    /// store.
    ///
    /// Every stored generation-flagged position decodes under
    /// `config.wal_generations` as it was encoded: the caller has checked
    /// the value against the control region (see `validate_wal_generations`).
    ///
    /// A side WAL's files are freed one by one, once reclamation has copied
    /// their live records to the tail (`RelocationDriver::
    /// reclaim_side_wal_files`); the control region lists the files freed
    /// so far, which is what this open is checked against.
    ///
    /// `side_wals` is the side-WAL state of the stored control region. A
    /// generation directory that cannot be the one that control region
    /// points into fails the open before anything in it is created or
    /// written (see `side_wal_watermark`).
    fn open_generation_wals(
        path: &Path,
        config: &Config,
        metrics: &Arc<Metrics>,
        side_wals: Option<&SideWalState>,
    ) -> DbResult<GenerationWals> {
        let n = config.wal_generations as usize;
        assert!(n >= 1, "wal_generations must be >= 1");
        if n == 1 {
            return Ok(GenerationWals::default());
        }
        let mut wals = Vec::with_capacity(n - 1);
        let mut writers = Vec::with_capacity(n - 1);
        let mut paths = Vec::with_capacity(n - 1);
        let mut reclaimed = Vec::with_capacity(n - 1);
        let mut watermarks = Vec::with_capacity(n - 1);
        for g in 1..n {
            let gen_path = path.join(format!("gen{g:04}"));
            let mut layout = config.wal_layout(WalKind::Replay);
            // Side WALs share the main WAL's on-disk format (`kind` stays
            // `Replay` for file naming) but publish their own metric series
            // and thread names — otherwise every generation would write to
            // the main WAL's gauges, flapping them between unrelated
            // address spaces.
            layout.label = format!("gen{g:04}");
            // Only relocation writes to a side WAL, in bursts, and reads of
            // the cold records it holds are whole-frame reads that go
            // through `pread` unless the fragment's map was pre-faulted. The
            // fragments the writer has finished are not worth keeping
            // mapped, so a side WAL maps only the writer's fragment and its
            // lookahead.
            layout.max_maps = MIN_MAX_MAPS;
            let stored_watermark = side_wals.map_or(0, |side_wals| side_wals.watermark(g as u8));
            let stored_reclaimed: BTreeSet<WalFileId> = side_wals
                .map(|side_wals| side_wals.reclaimed_files(g as u8).iter().copied().collect())
                .unwrap_or_default();
            let durable =
                Self::side_wal_watermark(&gen_path, &layout, stored_watermark, &stored_reclaimed)?;
            if !gen_path.exists() {
                std::fs::create_dir(&gen_path)?;
            }
            // A reclaimed file that is still on disk was about to be deleted
            // when the process stopped. The control region points at nothing
            // in it.
            for file_id in &stored_reclaimed {
                let file = layout.wal_file_name(&gen_path, *file_id);
                if file.exists() {
                    std::fs::remove_file(&file)?;
                }
            }
            // A store saves the watermark at the start of a file the mapper
            // has not created yet when the allocator has entered that file
            // (see `Wal::within_created_files`); a crash before the mapper
            // creates it leaves the watermark at the start of a file that
            // does not exist. Nothing was written there and every file below
            // is present, so the missing file is the empty one the writer was
            // waiting for: create it for the tail scan to start in.
            let watermark_file = layout.wal_file_name(&gen_path, layout.locate_file(durable));
            if !watermark_file.exists() {
                let _: File = Wal::open_file(&watermark_file, &layout)?;
            }
            let wal = Wal::open(&gen_path, layout, metrics.clone())?;
            // Walk from the durable watermark to find the writer tail. A new
            // (empty) side WAL has watermark 0 and stops immediately at
            // EndOfWal, converting into a writer at offset 0.
            let mut iter = wal.wal_iterator_for_writer(durable)?;
            loop {
                match iter.next() {
                    Ok(_) => continue,
                    Err(WalError::EndOfWal | WalError::Crc(_)) => break,
                    Err(e) => return Err(e.into()),
                }
            }
            let writer = iter.into_writer(None);
            wals.push(wal);
            writers.push(writer);
            paths.push(gen_path);
            watermarks.push(durable);
            reclaimed.push(Mutex::new(ReclaimedFiles {
                marked: stored_reclaimed.clone(),
                stored: stored_reclaimed,
            }));
        }
        Ok(GenerationWals {
            wals,
            writers,
            paths,
            reclaimed,
            watermarks,
        })
    }

    /// Reads the durable watermark of the side WAL in `gen_path` and checks
    /// that the directory can be the one a control region stored at side-WAL
    /// watermark `stored_watermark` points into (0 when it points into no
    /// side WAL).
    ///
    /// A side WAL is not replayed: every record below its watermark is
    /// reachable only through the control region, and stays in its file
    /// until reclamation empties that file, which the control region then
    /// lists in `reclaimed`. A directory that was left out of a copy,
    /// restored from an older one or lost some of its other files would
    /// otherwise open as a shorter or empty side WAL: its promoted keys
    /// would read as reclaimed and the writer would hand out offsets the
    /// control region still points to.
    fn side_wal_watermark(
        gen_path: &Path,
        layout: &WalLayout,
        stored_watermark: u64,
        reclaimed: &BTreeSet<WalFileId>,
    ) -> DbResult<u64> {
        let missing = |what: String| {
            DbError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "side WAL {}: {what}; the directory was not copied or restored together \
                     with the control region",
                    gen_path.display()
                ),
            ))
        };
        if !gen_path.exists() {
            if stored_watermark > 0 {
                return Err(missing(format!(
                    "the directory does not exist, but the control region points into it \
                     (stored at watermark {stored_watermark})"
                )));
            }
            return Ok(0);
        }
        let durable = gen_watermark::read(gen_path)?;
        if durable < stored_watermark {
            return Err(missing(format!(
                "its durable watermark is {durable}, below the watermark \
                 {stored_watermark} the control region was stored at"
            )));
        }
        // Every file holding an offset below the watermark was written and,
        // unless reclaimed, is still needed, the one the watermark is in
        // included. A store never saves a watermark inside a file that does
        // not exist yet, only at its start, where the file may be missing.
        for file_id in layout.files_holding_offsets_below(durable) {
            if reclaimed.contains(&file_id) {
                continue;
            }
            let file = layout.wal_file_name(gen_path, file_id);
            if !file.exists() {
                return Err(missing(format!(
                    "file {} is missing below the durable watermark {durable}",
                    file.display()
                )));
            }
        }
        Ok(durable)
    }

    pub fn insert(&self, ks: KeySpace, k: impl Into<Bytes>, v: impl Into<Bytes>) -> DbResult<()> {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::Insert);
        let k = k.into();
        let v = v.into();
        context.ks_config.check_key(&k);
        let w = PreparedWalWrite::new(&WalEntry::Record(context.id(), k.clone(), v.clone(), false));
        context.inc_wal_written(WalEntryKind::Record, w.len() as u64);
        let guard = self.wal_writer.write(&w)?;
        self.metrics
            .wal_written_bytes
            .set(guard.wal_position().offset() as i64);
        let full_key = k.clone();
        let reduced_key = context.ks_config.reduced_key_bytes(k);
        self.large_table
            .insert(context, reduced_key, full_key, guard, &v, self)?;
        Ok(())
    }

    pub fn remove(&self, ks: KeySpace, k: impl Into<Bytes>) -> DbResult<()> {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::Remove);
        let k = k.into();
        context.ks_config.check_key(&k);
        let w = PreparedWalWrite::new(&WalEntry::Remove(context.id(), k.clone()));
        context.inc_wal_written(WalEntryKind::Tombstone, w.len() as u64);
        let guard = self.wal_writer.write(&w)?;
        let reduced_key = context.ks_config.reduced_key_bytes(k);
        self.large_table.remove(context, reduced_key, guard, self)
    }

    pub fn get(&self, ks: KeySpace, k: &[u8]) -> DbResult<Option<Bytes>> {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::Get);
        let reduced_key = context.ks_config.reduce_key(k);
        let deletions = self.value_wal_deletions();
        match self.large_table.get(context, reduced_key.as_ref(), self)? {
            GetResult::Value(full_key, value) => {
                if context.ks_config.need_check_index_key() && full_key.as_ref() != k {
                    return Ok(None);
                }
                Ok(Some(value))
            }
            GetResult::WalPosition(w) => {
                let value = self.read_looked_up_value(context, k, deletions, w, || {
                    self.large_table.get(context, reduced_key.as_ref(), self)
                })?;
                let Some(value) = value else {
                    return Ok(None);
                };
                self.large_table.update_lru(
                    context,
                    reduced_key.to_vec().into(),
                    Bytes::from(k.to_vec()),
                    value.clone(),
                );
                Ok(Some(value))
            }
            GetResult::NotFound => Ok(None),
        }
    }

    /// Opens a checkpoint: a stable, point-in-time read view of the database as
    /// of the current WAL frontier.
    ///
    /// Acquiring the checkpoint takes a [`WalTrackerLatch`], which (a) blocks
    /// until every WAL position written before this call is recorded in the
    /// in-memory index, and (b) pins the externally observed `last_processed`
    /// at that frontier for as long as the returned [`DbCheckpoint`] is held.
    /// Writes that land after this call sit at or above the frontier and stay
    /// in the index overlay instead of being promoted into flat, so
    /// [`DbCheckpoint::get`] can filter them out and keep returning the value
    /// as of the checkpoint even as the live database advances.
    ///
    /// The checkpoint pins the index frontier but does not itself hold WAL
    /// files from being reclaimed, so it is intended for short-lived reads.
    ///
    /// Returned as an `Arc` so it can back a [`DbCheckpoint::iterator`] (which
    /// needs `Arc<Self>` to keep the latch alive for the iterator's lifetime).
    pub fn checkpoint(self: &Arc<Self>) -> Arc<DbCheckpoint> {
        Arc::new(DbCheckpoint::new(self.clone(), self.wal_writer.latch()))
    }

    pub fn exists(&self, ks: KeySpace, k: &[u8]) -> DbResult<bool> {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::Exists);
        let reduced_key = context.ks_config.reduce_key(k);
        let deletions = self.value_wal_deletions();
        match self.large_table.get(context, reduced_key.as_ref(), self)? {
            GetResult::Value(full_key, _) => {
                Ok(!context.ks_config.need_check_index_key() || full_key.as_ref() == k)
            }
            GetResult::WalPosition(w) => {
                if context.ks_config.need_check_index_key() {
                    // With key reduction an index hit may be a different key that
                    // reduces to the same index key, so read the record to compare.
                    Ok(self
                        .read_looked_up_value(context, k, deletions, w, || {
                            self.large_table.get(context, reduced_key.as_ref(), self)
                        })?
                        .is_some())
                } else {
                    self.looked_up_position_reachable(deletions, w, || {
                        self.large_table.get(context, reduced_key.as_ref(), self)
                    })
                }
            }
            GetResult::NotFound => Ok(false),
        }
    }

    /// Drops all cells in the specified key range for the given key space.
    ///
    /// This method removes all data from cells that contain keys in the range
    /// `[from_inclusive, to_inclusive]`.
    ///
    /// This method requires that cell range provided covers full range of cells,
    /// it is not possible to drop part of the cell with this method.
    ///
    /// # Arguments
    ///
    /// * `ks` - The key space to operate on
    /// * `from_inclusive` - The first key in the range (must be the first key in its cell)
    /// * `to_inclusive` - The last key in the range (must be the last key in its cell)
    ///
    /// # Panics
    ///
    /// This method panics if:
    /// - `from_inclusive` is not the first key in its cell
    /// - `to_inclusive` is not the last key in its cell
    /// - The key space does not support fixed-length keys
    ///
    /// # Behavior by Key Type
    ///
    /// - **Uniform key type** (Array-based storage): Entries are cleared but remain in the fixed-size array
    /// - **PrefixedUniform key type** (Tree-based storage): Entries are completely removed from the large table
    ///
    /// # Checkpoints
    ///
    /// Dropped data is not preserved for held checkpoints: a checkpoint read
    /// of a dropped cell returns `None`, and once GC reclaims the underlying
    /// WAL space the read may fail. Do not hold a checkpoint across a drop
    /// of a range it still needs.
    ///
    /// # Concurrent writes
    ///
    /// Writes to the range being dropped must not race the drop: the WAL
    /// orders them against the DropCells frame while the in-memory clear
    /// orders them against the row locks, and the two orders may differ, so
    /// the live table and a replay can disagree about such a write.
    pub fn drop_cells_in_range(
        &self,
        ks: KeySpace,
        from_inclusive: &[u8],
        to_inclusive: &[u8],
    ) -> DbResult<()> {
        let ksd = self.key_shape.ks(ks);

        // Convert keys from user format to index format
        let from_reduced = ksd.reduce_key(from_inclusive);
        let to_reduced = ksd.reduce_key(to_inclusive);

        // Validate keys and get cell range
        let (from_cell, to_cell) = ksd.map_key_range_to_cell_range(&from_reduced, &to_reduced);

        let entry = WalEntry::DropCells(ks, from_cell.clone(), to_cell.clone());
        let w = PreparedWalWrite::new(&entry);
        // The frame's guard is held until every cell is cleared: the WAL
        // frontier stays at or below the frame, so a control region stored
        // meanwhile has replay_from at or below it and a restart replays the
        // drop over whatever the control region stored for the cells. The
        // clear waits out any async flush of a cell in flight, and the held
        // guard then stalls the tracker: checkpoint creation, relocation and,
        // once writers are past the WAL mapper's lookahead, every write wait
        // for the drop. Dropped cells rarely have a flush pending, so the
        // stall is accepted.
        let guard = self.wal_writer.write(&w)?;

        let context = self.ks_context(ks);
        self.large_table
            .drop_cells_in_range(context, &from_cell, &to_cell);
        drop(guard);

        Ok(())
    }

    /// Destroys a retained keyspace: irreversibly deletes its data and frees
    /// its name for reuse.
    ///
    /// The keyspace must have been removed from the declared [`KeyShape`]
    /// first (making it *retained*: preserved internally but not exposed), so
    /// no handle to it can exist. Panics if `name` is still declared or was
    /// never created; destroying an already-destroyed keyspace is a no-op.
    ///
    /// The commit point is the registry write (`shape_v2.yaml`): once this
    /// returns, the destroy survives a crash — on reopen the keyspace
    /// initializes empty, WAL replay skips its frames, and its control-region
    /// slot is written empty by the next snapshot. The canonical id is
    /// tombstoned forever (ids are positional and never reused; the 255-id
    /// limit includes tombstones). Re-declaring the same name later creates a
    /// fresh, empty keyspace under a new id, with any layout.
    ///
    /// This method only persists the tombstone and clears the keyspace's
    /// in-memory cells; disk space returns lazily through the existing GC
    /// cadences — the next control-region snapshot writes the keyspace's
    /// slots empty (unreferencing its index blobs and unpinning
    /// `replay_from`), and the next relocation pass recycles the dead WAL
    /// frames. Like [`Db::drop_cells_in_range`], this intentionally does
    /// not preserve data for held checkpoints.
    pub fn destroy_key_space(&self, name: &str) -> DbResult<()> {
        let Some(ks) = self.tombstone_key_space(name)? else {
            return Ok(());
        };
        self.large_table.drop_all_cells(self.ks_context(ks));
        Ok(())
    }

    /// Registry-tombstone step of [`Db::destroy_key_space`]: validates the
    /// keyspace and persists the tombstone — the destroy's commit point.
    /// Returns the destroyed keyspace's id, or `None` if it was already
    /// destroyed.
    fn tombstone_key_space(&self, name: &str) -> DbResult<Option<KeySpace>> {
        assert!(
            self.keyspaces.try_ks(name).is_none(),
            "Cannot destroy key space '{name}': it is declared in the current shape. \
             Remove it from the declared KeyShape (making it retained) first."
        );
        let Some(ksd) = self
            .key_shape
            .iter_ks()
            .find(|ks| ks.name() == name && !ks.destroyed())
        else {
            let tombstone_exists = self.key_shape.iter_ks().any(|ks| ks.name() == name);
            assert!(tombstone_exists, "Unknown key space '{name}'");
            return Ok(None);
        };
        // The registry write is the durability point. The shared in-memory
        // flag is flipped first so the tombstone serializes (and internal
        // machinery starts skipping the keyspace), and rolled back if the
        // write fails. A concurrent destroy of the same name loses the swap
        // and returns early.
        if ksd.mark_destroyed() {
            return Ok(None);
        }
        if let Err(e) = Self::write_shape_file(&self.path, &self.key_shape) {
            ksd.unmark_destroyed();
            return Err(e);
        }
        Ok(Some(ksd.id()))
    }

    /// Persists the destroy tombstone without dropping data or rebuilding
    /// the control region — simulates a crash immediately after the commit
    /// point, so tests can verify that reopen alone converges.
    #[cfg(test)]
    pub(crate) fn destroy_key_space_commit_only(&self, name: &str) -> DbResult<()> {
        let _: Option<KeySpace> = self.tombstone_key_space(name)?;
        Ok(())
    }

    pub fn write_batch(self: &Arc<Db>) -> WriteBatch {
        WriteBatch::new(Arc::clone(self))
    }

    pub(crate) fn do_write_batch(&self, batch: WriteBatch) -> DbResult<()> {
        let WriteBatch {
            transaction,
            mut writes,
            tag,
            mut pending_ops,
            ..
        } = batch;
        if writes.is_empty() {
            return Ok(());
        }
        let _timer = self
            .metrics
            .db_op_mcs
            .with_label_values(&["write_batch", &tag])
            .mcs_timer();
        let _write_timer = self
            .metrics
            .write_batch_times
            .with_label_values(&[&tag, "write"])
            .mcs_timer();

        // Either write one compressed frame whose position is shared by every
        // entry in the batch, or write per-record frames. Choice is a config
        // knob; default is the per-record path.
        let (guards, positions) = if let Some(codec) = self.config.batch_codec {
            // Position sharing means the in-memory index can have at most
            // one op per (ks, reduced_key) — `IndexTable::checked_insert`
            // requires strictly increasing positions per key, so two ops
            // on the same key in one batch would panic. Collapse to
            // last-wins both in the WAL frame and in the pending ops.
            dedup_last_wins(&mut writes, &mut pending_ops);
            self.write_compressed_batch_into_wal(&writes, codec)?
        } else {
            self.write_batch_into_wal(&writes)?
        };

        // Group pending_ops by (ks_id, mutex_idx) so each mutex is acquired only once.
        let mut grouped: Vec<(
            usize, /*ks_id*/
            usize, /*mutex_idx*/
            CellId,
            PendingBatchOp,
            WalPosition,
        )> = pending_ops
            .iter()
            .zip(positions.iter())
            .map(|(op, &pos)| {
                let ks = op.ks();
                let cell_id = op.cell_id().clone();
                let context = self.ks_context(ks);
                let mutex_idx = context.ks_config.mutex_for_cell(&cell_id);
                let batch_op = match op {
                    PendingOp::Insert {
                        reduced_key,
                        lru_update,
                        ..
                    } => PendingBatchOp::Insert {
                        reduced_key: reduced_key.clone(),
                        lru_update: lru_update.clone(),
                    },
                    PendingOp::Remove { reduced_key, .. } => PendingBatchOp::Remove {
                        reduced_key: reduced_key.clone(),
                    },
                };
                (ks.as_usize(), mutex_idx, cell_id, batch_op, pos)
            })
            .collect();
        // Stable sort preserves WAL-position order within the same mutex group.
        grouped.sort_by_key(|(ks_id, mutex_idx, _, _, _)| (*ks_id, *mutex_idx));

        // Compute group boundaries: contiguous ranges with the same (ks_id, mutex_idx).
        let mut group_ranges: Vec<(usize, usize)> = Vec::new();
        {
            let mut i = 0;
            while i < grouped.len() {
                let (ks_id_0, mutex_idx_0, _, _, _) = grouped[i];
                let j = i + grouped[i..].partition_point(|(ks_id, mutex_idx, _, _, _)| {
                    *ks_id == ks_id_0 && *mutex_idx == mutex_idx_0
                });
                group_ranges.push((i, j));
                i = j;
            }
        }

        // Apply all pending operations to the large table with known WAL positions.
        // Each group shares one mutex shard and is processed under a single lock.
        let apply_group = |start: usize, end: usize| {
            let group = &grouped[start..end];
            let ks = KeySpace(group[0].0 as u8);
            let mutex_idx = group[0].1;
            let context = self.ks_context(ks);
            let ops: Vec<(CellId, &PendingBatchOp, WalPosition)> = group
                .iter()
                .map(|(_, _, cell, op, pos)| (cell.clone(), op, *pos))
                .collect();
            self.large_table
                .apply_pending_batch(context, mutex_idx, &ops, &transaction);
        };

        if let Some(pool) = &self.commit_pool {
            use rayon::prelude::*;
            pool.install(|| {
                group_ranges
                    .par_iter()
                    .with_min_len(1)
                    .for_each(|&(start, end)| {
                        apply_group(start, end);
                    });
            });
        } else {
            for (start, end) in group_ranges {
                apply_group(start, end);
            }
        }

        let mut num_inserts = 0;
        let mut num_deletes = 0;
        for write in writes.iter() {
            match write {
                WalEntry::Record(..) => num_inserts += 1,
                WalEntry::Remove(..) => num_deletes += 1,
                _ => unreachable!("WriteBatch only produces Record/Remove"),
            }
        }
        if self.config.batch_codec.is_some() {
            // Compressed-batch path: one frame covers many keyspaces, so we
            // credit it under `CompressedBatch` against the first-touched
            // keyspace. No per-record decode is required.
            if let (Some(first), Some(pos)) = (writes.first(), positions.first()) {
                let context = self.ks_context(batch_entry_ks(first));
                context.inc_wal_written(WalEntryKind::CompressedBatch, pos.frame_len() as u64);
            }
        } else {
            // Default path: per-record framing. Credit each entry's WAL bytes
            // to its own keyspace under the appropriate `WalEntryKind`.
            for (write, pos) in writes.iter().zip(positions.iter()) {
                let context = self.ks_context(batch_entry_ks(write));
                context.inc_wal_written(batch_entry_wal_kind(write), pos.frame_len() as u64);
            }
        }

        drop(_write_timer);
        self.metrics
            .write_batch_operations
            .with_label_values(&[&tag, "put"])
            .inc_by(num_inserts as u64);
        self.metrics
            .write_batch_operations
            .with_label_values(&[&tag, "delete"])
            .inc_by(num_deletes as u64);
        let _commit_timer = self
            .metrics
            .write_batch_times
            .with_label_values(&[&tag, "commit"])
            .mcs_timer();

        // keep all guards active until transaction is committed
        transaction.commit();
        let num_shards = self.pending_promotion_threads.len();
        // Wake only the promotion shard(s) that own the mutexes touched by this batch.
        let mut shards_to_wake = vec![false; num_shards];
        for (_, mutex_idx, _, _, _) in &grouped {
            shards_to_wake[mutex_idx % num_shards] = true;
        }
        for (shard_idx, should_wake) in shards_to_wake.iter().enumerate() {
            if *should_wake && let Some(t) = self.pending_promotion_threads[shard_idx].get() {
                t.unpark();
            }
        }

        self.metrics.wal_written_bytes.set(
            guards
                .last()
                .expect("Guards can't be empty")
                .wal_position()
                .offset() as i64,
        );
        // Keep batch WAL guards alive until pending writes are committed.
        drop(guards);

        Ok(())
    }

    /// Writes the copies a relocation pass made of a cell's surviving
    /// records, to the WAL generation the batch was created for, and
    /// re-points the cell's index at them.
    pub(crate) fn write_relocated_batch(&self, batch: RelocatedWriteBatch) -> DbResult<()> {
        self.write_relocated_batches([batch])
    }

    /// [`Self::write_relocated_batch`] for several batches of one cell and
    /// one frontier, e.g. the copies a pass keeps in the main WAL and those it
    /// promotes: each batch's copies go to its own WAL generation, and one
    /// relocation flush re-points the cell at all of them.
    pub(crate) fn write_relocated_batches(
        &self,
        batches: impl IntoIterator<Item = RelocatedWriteBatch>,
    ) -> DbResult<()> {
        let mut target: Option<(KeySpace, CellId)> = None;
        let mut updates: Option<RelocationUpdates> = None;
        let mut wrote_main_wal_copies = false;
        for batch in batches {
            if batch.is_empty() {
                continue;
            }
            let RelocatedWriteBatch {
                prepared_writes,
                keys,
                ks,
                cell_id,
                last_processed,
                size_bytes,
                target_generation,
                sources,
            } = batch;
            match &target {
                None => target = Some((ks, cell_id)),
                Some(target) => assert!(
                    *target == (ks, cell_id),
                    "relocated batches written together must be of one cell"
                ),
            }
            let context = self.ks_context(ks);
            if target_generation != 0 {
                // Before the first copy is written, let alone indexed: a
                // control region that can point at a copy then records the
                // key space as promoted (see `rebuild_control_region_from`).
                context.mark_promoted();
            }

            let written_bytes = match sources {
                None => &self.metrics.relocation_written_bytes,
                Some(_) => &self.metrics.side_wal_compacted_bytes,
            };
            written_bytes.inc_by(size_bytes as u64);
            let positions =
                self.write_relocated_batch_into_wal(&prepared_writes, target_generation)?;
            wrote_main_wal_copies |= target_generation == 0;
            let updates = updates.get_or_insert_with(|| RelocationUpdates::new(last_processed));
            assert_eq!(
                updates.last_processed(),
                last_processed,
                "relocated batches written together must share their frontier"
            );
            let mut sources = sources.map(Vec::into_iter);
            for (pos, key) in positions.into_iter().zip(keys.into_iter()) {
                let reduced_key = context.ks_config.reduced_key_bytes(key);
                match &mut sources {
                    None => updates.add(reduced_key, pos),
                    Some(sources) => {
                        let source = sources.next().expect("one source position per copy");
                        updates.add_exact(reduced_key, source, pos)
                    }
                }
            }
        }
        let (Some((ks, cell_id)), Some(updates)) = (target, updates) else {
            return Ok(());
        };
        if wrote_main_wal_copies {
            // Index the copies only once every frame below them is applied.
            // The next control region rebuild persists the blob written
            // below, and a frame still being written when the process
            // crashes is torn: replay stops at it, so a copy above it is
            // unreachable and, since replay skips relocated frames, never
            // re-derived, while GC has already reclaimed the original. With
            // every frame below the copies applied, a crash can only cut the
            // WAL above them. The wait covers at least every write allocated
            // before the copies; their own guards are already dropped, so it
            // cannot wait on itself.
            //
            // Copies promoted to a side WAL need no such wait: a side WAL is
            // not replayed, and a control region store syncs the side-WAL
            // files written since the previous one before it persists a
            // position into them.
            self.wal_writer.wait_processed();
        }
        let dropped = self.large_table.sync_flush_for_relocation(
            self.ks_context(ks),
            &cell_id,
            self,
            RelocationFlush::Updates(updates),
        )?;
        self.retire_index_blobs(&dropped);
        Ok(())
    }

    /// The WAL generation a relocation pass running `strategy` writes the
    /// surviving records of `ks` to: G1 on a WAL-based pass, for a keyspace
    /// that opted in via `KeySpaceConfig::with_promote_during_relocation`
    /// in a database configured for at least two generations; G0 otherwise.
    /// First-cut policy: single-hop G0 → G1 promotion; multi-hop tiering
    /// comes later.
    ///
    /// Only the WAL-based pass promotes: side-WAL files are reclaimed only
    /// at the end of a WAL-based pass, which counts the live bytes of each
    /// of them while it reads every cell, so on a database relocating with
    /// the index-based strategy a side WAL would only grow. Deciding here,
    /// by the strategy of the running pass, covers every way a pass is
    /// started.
    ///
    /// Which of the key space's records go there is the pass's decision
    /// (see `KeySpaceConfig::with_promote_after_passes`); the rest are
    /// copied to G0.
    pub(crate) fn relocation_target_generation(
        &self,
        ks: KeySpace,
        strategy: RelocationStrategy,
    ) -> u8 {
        let promotes =
            self.key_shape.ks(ks).promote_during_relocation() && self.config.wal_generations >= 2;
        match strategy {
            RelocationStrategy::WalBased if promotes => 1,
            RelocationStrategy::WalBased | RelocationStrategy::IndexBased(_) => 0,
        }
    }

    /// Per-record batch write (default path): one `BatchStart(N)` marker
    /// followed by N `Record`/`Remove` frames. Returns all guards (N+1, with
    /// the marker first) and the N positions that should be installed into
    /// the large-table index — one per entry.
    fn write_batch_into_wal(
        &self,
        entries: &[WalEntry],
    ) -> DbResult<(Vec<WalGuard>, Vec<WalPosition>)> {
        let batch_start_entry = PreparedWalWrite::new(&WalEntry::BatchStart(entries.len() as u32));
        let prepared: Vec<PreparedWalWrite> = entries.iter().map(PreparedWalWrite::new).collect();
        let guards = self
            .wal_writer
            .multi_write(iter::once(&batch_start_entry).chain(prepared.iter()))?;
        let positions = guards[1..].iter().map(|g| *g.wal_position()).collect();
        Ok((guards, positions))
    }

    /// Serialise and compress all inner entries into a single
    /// `WalEntry::CompressedBatch` frame. Returns the single WAL guard and a
    /// `positions` vector with one entry per input — every entry shares the
    /// frame's `WalPosition`.
    fn write_compressed_batch_into_wal(
        &self,
        entries: &[WalEntry],
        codec: BatchCodec,
    ) -> DbResult<(Vec<WalGuard>, Vec<WalPosition>)> {
        let compressed = CompressedBatch::encode(entries, codec);
        let entry = WalEntry::CompressedBatch(
            compressed.codec,
            compressed.uncompressed_len,
            compressed.body,
        );
        let prepared = PreparedWalWrite::new(&entry);
        let guard = self.wal_writer.write(&prepared)?;
        let position = *guard.wal_position();
        let positions = vec![position; entries.len()];
        Ok((vec![guard], positions))
    }

    /// Appends the relocated copies to the WAL of `target_generation` and
    /// returns their positions, generation-encoded for a side WAL. The guards
    /// are dropped at once: a copy is not an acknowledged write of its own,
    /// its original stays readable until relocation reclaims the WAL under
    /// it (at the end of the stripe, or of an index-based run), and
    /// [`Self::write_relocated_batch`] waits for the tracker's frontier to
    /// pass G0 copies before it indexes them.
    fn write_relocated_batch_into_wal(
        &self,
        prepared_writes: &[PreparedWalWrite],
        target_generation: u8,
    ) -> DbResult<Vec<WalPosition>> {
        if target_generation == 0 {
            return prepared_writes
                .iter()
                .map(|write| {
                    self.wal_writer
                        .write(write)
                        .map_err(DbError::from)
                        .map(|g| *g.wal_position())
                })
                .collect();
        }
        let idx = (target_generation as usize)
            .checked_sub(1)
            .expect("target_generation >= 1");
        let writer = self.generation_writers.get(idx).unwrap_or_else(|| {
            panic!(
                "generation {target_generation} not configured (wal_generations = {})",
                self.config.wal_generations
            )
        });
        let generation_bits = self.config.generation_bits();
        prepared_writes
            .iter()
            .map(|write| {
                let guard = writer.write(write).map_err(DbError::from)?;
                let raw = *guard.wal_position();
                Ok(WalPosition::for_generation(
                    target_generation,
                    raw.offset(),
                    raw.frame_len_u32(),
                    generation_bits,
                ))
            })
            .collect()
    }

    /// Ordered iterator over DB in the specified range
    pub fn iterator(self: &Arc<Self>, ks: KeySpace) -> DbIterator {
        DbIterator::new(IterationSource::Db(self.clone()), ks)
    }

    /// Returns true if this storage is empty.
    ///
    /// (warn) Right now it returns true if storage was never inserted true,
    /// but may return false if entry was inserted and then deleted.
    pub fn is_empty(&self) -> bool {
        self.large_table.is_empty()
    }

    /// Canonical handle for the key space named `name`, as declared in the
    /// `KeyShape` passed to [`Db::open`]. Panics if no such key space was
    /// declared. Use the returned handle in all database operations.
    pub fn ks(&self, name: &str) -> KeySpace {
        self.keyspaces.ks(name)
    }

    /// Canonical handle for `name`, or `None` if it was not declared.
    pub fn try_ks(&self, name: &str) -> Option<KeySpace> {
        self.keyspaces.try_ks(name)
    }

    /// Canonical handle for the sole declared key space. Panics unless exactly
    /// one was declared; convenience for single-keyspace databases (those
    /// built with [`KeyShape::new_single`]).
    pub fn single_ks(&self) -> KeySpace {
        self.keyspaces.single()
    }

    /// Names of all declared key spaces, in arbitrary order.
    pub fn ks_names(&self) -> impl Iterator<Item = &str> {
        self.keyspaces.names()
    }

    pub fn ks_name(&self, ks: KeySpace) -> &str {
        self.key_shape.ks(ks).name()
    }

    pub(crate) fn ks_desc(&self, ks: KeySpace) -> &KeySpaceDesc {
        self.key_shape.ks(ks)
    }

    pub(crate) fn ks_context(&self, ks: KeySpace) -> &KsContext {
        self.large_table.ks_context(ks)
    }

    /// Returns the next entry in the database, after the specified previous key.
    /// Iterator must specify the cell to inspect and the (Optional) previous key.
    ///
    /// If the prev_key is set to None, the first key in the cell is returned.
    ///
    /// When iterating the entire DB, the iterator starts with cell=0 and prev_key=None.
    ///
    /// The returned values:
    /// (1) the key fetched by the iterator
    /// (2) the value fetched by the iterator
    ///
    /// This function allows concurrent modification of the database.
    /// The function will return the key-value pair next after the deleted key.
    pub(crate) fn next_entry(
        &self,
        ks: KeySpace,
        mut cell: CellId,
        mut prev_key: Option<Bytes>,
        end_cell_exclusive: &Option<CellId>,
        reverse: bool,
        cache: &mut IndexIterCaches,
    ) -> DbResult<Option<IteratorResult<Bytes>>> {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::NextEntry);
        loop {
            let deletions = self.value_wal_deletions();
            let Some(result) = self.large_table.next_entry(
                context,
                cell,
                prev_key,
                self,
                end_cell_exclusive,
                reverse,
                cache,
                None,
            )?
            else {
                return Ok(None);
            };
            let (key, value) = match result.value {
                GetResult::Value(ref full_key, ref v) => (full_key.clone(), v.clone()),
                GetResult::WalPosition(w) => {
                    let record = self.read_looked_up_record(
                        context,
                        result.key.as_ref(),
                        deletions,
                        w,
                        || self.large_table.get(context, result.key.as_ref(), self),
                    )?;
                    match record {
                        Some((k, v)) => {
                            self.large_table.update_lru(
                                context,
                                result.key.clone(),
                                k.clone(),
                                v.clone(),
                            );
                            (k, v)
                        }
                        None => {
                            // This index entry is unreadable: its WAL frame was
                            // reclaimed, or the batch it points at no longer
                            // holds the key. That means a stale entry, not the
                            // end of the key space - relocation-filter cleanup
                            // is eventual, so such entries survive until a
                            // promote rewrites the index. Advance past it
                            // instead of ending the iteration, otherwise every
                            // live key after it becomes invisible.
                            let Some(next_cell) = result.cell.clone() else {
                                return Ok(None);
                            };
                            cell = next_cell;
                            prev_key = Some(result.key.clone());
                            continue;
                        }
                    }
                }
                GetResult::NotFound => unreachable!(),
            };
            return Ok(Some(result.with_key_value(key, value)));
        }
    }

    /// Returns the next cell in the large table
    pub(crate) fn next_cell(
        &self,
        ks: &KeySpaceDesc, // todo pass context instead of KeySpaceDesc here
        cell: &CellId,
        reverse: bool,
    ) -> Option<CellId> {
        let context = self.ks_context(ks.id());
        let _timer = context.db_op_timer(DbOpKind::NextCell);
        self.large_table.next_cell(context, cell, reverse)
    }

    pub(crate) fn update_flushed_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        original_index: Arc<IndexTable>,
        new_levels: IndexLevels,
    ) {
        let context = self.ks_context(ks);
        let _timer = context.db_op_timer(DbOpKind::UpdateFlushedIndex);
        let dropped =
            self.large_table
                .update_flushed_index(context, &cell, original_index, new_levels);
        self.retire_index_blobs(&dropped);
    }

    pub(crate) fn update_relocated_index(
        &self,
        ks: KeySpace,
        cell: CellId,
        new_levels: IndexLevels,
    ) {
        let context = self.ks_context(ks);
        let dropped = self
            .large_table
            .update_relocated_index(context, &cell, new_levels);
        self.retire_index_blobs(&dropped);
    }

    /// Drops from the index blob cache the blobs a completed flush or
    /// relocation removed from a cell's levels. Positions are never reused
    /// within a `Db` instance, so a blob that no level references is dead;
    /// without this a superseded L1 would occupy the budget until the CLOCK
    /// sweep got to it.
    pub(crate) fn retire_index_blobs(&self, dropped: &[WalPosition]) {
        let Some(cache) = &self.index_blob_cache else {
            return;
        };
        for position in dropped {
            cache.remove(*position);
        }
    }

    /// How many times files of the main WAL and the side WALs were deleted,
    /// summed: it changes when any of them deletes a file. A reader loads it
    /// before an index lookup and passes it to [`Self::read_looked_up_value`]
    /// or [`Self::read_looked_up_record`].
    pub(crate) fn value_wal_deletions(&self) -> u64 {
        self.generation_wals
            .iter()
            .fold(self.wal.deletions(), |sum, wal| sum + wal.deletions())
    }

    /// Whether the record at `position`, which an index lookup returned, can
    /// no longer be read because its WAL file was deleted.
    fn position_unreachable(&self, position: WalPosition) -> bool {
        if position.offset() == WalPosition::INVALID.offset() {
            return false;
        }
        let (wal, target_position) = self.value_wal_for(position);
        !wal.is_reachable(target_position)
    }

    /// Whether a read that found nothing at `position` should look its key
    /// up again: a WAL file was deleted since `deletions_before` was loaded,
    /// before the lookup that returned `position`, and `position` is in a
    /// deleted file. Relocation, garbage collection and side-WAL reclamation
    /// re-point the index at a copy before they delete a file, so a new
    /// lookup finds the copy. An entry whose file was gone before the lookup
    /// is stale, and looking it up again would return it again.
    pub(crate) fn should_look_up_again(
        &self,
        deletions_before: &mut u64,
        position: WalPosition,
    ) -> bool {
        let deletions = self.value_wal_deletions();
        if deletions == *deletions_before || !self.position_unreachable(position) {
            return false;
        }
        *deletions_before = deletions;
        true
    }

    /// Whether the record at `position`, which `lookup`, an index lookup,
    /// returned, can still be read, without reading it: [`Self::exists`]
    /// for a key space whose index holds full keys. A position in a deleted
    /// WAL file is a stale entry, which `get` reads as a missing key, unless
    /// the file was deleted after `deletions_before` was loaded: the key may
    /// then have been copied and re-pointed, so `lookup` runs again, as in
    /// [`Self::read_looked_up_value`].
    fn looked_up_position_reachable(
        &self,
        mut deletions_before: u64,
        mut position: WalPosition,
        mut lookup: impl FnMut() -> DbResult<GetResult>,
    ) -> DbResult<bool> {
        loop {
            if !self.position_unreachable(position) {
                return Ok(true);
            }
            if !self.should_look_up_again(&mut deletions_before, position) {
                return Ok(false);
            }
            match lookup()? {
                GetResult::WalPosition(next) if next != position => position = next,
                GetResult::Value(..) => return Ok(true),
                GetResult::WalPosition(_) | GetResult::NotFound => return Ok(false),
            }
        }
    }

    /// Reads the value of `k` at `position`, which `lookup`, an index lookup
    /// of `k`, returned; `deletions_before` is [`Self::value_wal_deletions`]
    /// loaded before that lookup. The lookup drops the row lock before the
    /// read, so the file holding `position` can be deleted in between, the
    /// record copied and re-pointed first: when the read finds the record
    /// gone that way, `lookup` runs again and the position it returns is
    /// read, until it returns one already read.
    pub(crate) fn read_looked_up_value(
        &self,
        context: &KsContext,
        k: &[u8],
        mut deletions_before: u64,
        mut position: WalPosition,
        mut lookup: impl FnMut() -> DbResult<GetResult>,
    ) -> DbResult<Option<Bytes>> {
        self.large_table.fp.fp_get_before_value_read();
        loop {
            if let Some(value) = self.read_record_check_key(context, k, position)? {
                return Ok(Some(value));
            }
            if !self.should_look_up_again(&mut deletions_before, position) {
                return Ok(None);
            }
            match lookup()? {
                GetResult::WalPosition(next) if next != position => position = next,
                GetResult::Value(full_key, value) => {
                    let matches =
                        !context.ks_config.need_check_index_key() || full_key.as_ref() == k;
                    return Ok(matches.then_some(value));
                }
                GetResult::WalPosition(_) | GetResult::NotFound => return Ok(None),
            }
        }
    }

    /// Iterator counterpart of [`Self::read_looked_up_value`]: reads the
    /// record `indexed_key` points at, looking the key up again when its
    /// file was deleted after `lookup` returned `position`.
    pub(crate) fn read_looked_up_record(
        &self,
        context: &KsContext,
        indexed_key: &[u8],
        mut deletions_before: u64,
        mut position: WalPosition,
        mut lookup: impl FnMut() -> DbResult<GetResult>,
    ) -> DbResult<Option<(Bytes, Bytes)>> {
        loop {
            if let Some(record) =
                self.read_record_for_indexed_key(context, position, indexed_key)?
            {
                return Ok(Some(record));
            }
            if !self.should_look_up_again(&mut deletions_before, position) {
                return Ok(None);
            }
            match lookup()? {
                GetResult::WalPosition(next) if next != position => position = next,
                GetResult::Value(full_key, value) => return Ok(Some((full_key, value))),
                GetResult::WalPosition(_) | GetResult::NotFound => return Ok(None),
            }
        }
    }

    pub(crate) fn read_record_check_key(
        &self,
        context: &KsContext,
        k: &[u8],
        position: WalPosition,
    ) -> DbResult<Option<Bytes>> {
        if !context.ks_config.need_check_index_key() && self.config.batch_codec.is_none() {
            // Optimization only possible if an index key always matches a record key
            // AND the position is guaranteed to point at a single `Record` frame
            // (not a `CompressedBatch` whose payload length could accidentally
            // match `record_len(k, &[])`).
            if position.payload_len() == WalEntry::record_len(k, &[]) {
                // We can see that wal position only holds the key and the value is empty,
                // we don't need disk read from the wal.
                // See test_empty_value_read_optimization
                // todo this optimization can be enabled for iterators as well
                return Ok(Some(Bytes::new()));
            }
        }
        match self.resolve_record_frame(context, position)? {
            None => Ok(None),
            Some(RecordFrame::Record(wal_key, v, _relocated)) => {
                if wal_key.as_ref() != k {
                    Ok(None)
                } else {
                    Ok(Some(v))
                }
            }
            Some(RecordFrame::Batch(body)) => Ok(find_record(&body, context.ks_config.id(), k)),
        }
    }

    /// Decodes a possibly generation-encoded `WalPosition` and returns the
    /// `Wal` it lives in plus the in-generation position to read at. G0
    /// positions are returned unchanged; non-G0 positions are routed to the
    /// matching side WAL with the gen bits stripped from the offset.
    ///
    /// Panics on the tombstone sentinel offset, whatever length it is paired
    /// with: no record lives there, and with its flag bit set it would decode
    /// as a side-WAL position. `read_value_entry` answers such a position
    /// itself.
    fn value_wal_for(&self, position: WalPosition) -> (&Wal, WalPosition) {
        assert_ne!(
            position.offset(),
            WalPosition::INVALID.offset(),
            "value_wal_for called on the tombstone sentinel offset ({position:?})"
        );
        let generation_bits = self.config.generation_bits();
        let (generation, raw_offset) =
            WalPosition::decode_offset(position.offset(), generation_bits);
        if generation == 0 {
            return (self.wal.as_ref(), position);
        }
        let idx = (generation as usize)
            .checked_sub(1)
            .expect("generation >= 1");
        let wal = self.generation_wals.get(idx).unwrap_or_else(|| {
            panic!(
                "generation {generation} is not configured (wal_generations = {})",
                self.config.wal_generations
            )
        });
        (
            wal.as_ref(),
            WalPosition::new(raw_offset, position.frame_len_u32()),
        )
    }

    /// Reads the WAL entry at a (possibly generation-encoded) position from
    /// the WAL of its generation.
    ///
    /// `None` means the file that held the entry was reclaimed: a main-WAL
    /// file by garbage collection, a side-WAL file once reclamation had
    /// copied its live records elsewhere. A position in a side-WAL file that
    /// is missing without having been reclaimed is an error: the record must
    /// not read as deleted. A position at the tombstone sentinel offset holds
    /// no record (see `IndexWalPosition::into_wal_position`) and is `None`
    /// too.
    fn read_value_entry(&self, position: WalPosition) -> DbResult<Option<WalEntry>> {
        if position.offset() == WalPosition::INVALID.offset() {
            return Ok(None);
        }
        let (wal, target_position) = self.value_wal_for(position);
        let entry = self.read_report_entry(wal, target_position)?;
        if entry.is_none()
            && let Some((idx, file_id, _)) = self.side_wal_location(position)
            && !self.generation_reclaimed[idx]
                .lock()
                .stored
                .contains(&file_id)
        {
            return Err(DbError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "side WAL {} has no file for offset {} (position {position:?})",
                    wal.layout().label,
                    target_position.offset()
                ),
            )));
        }
        Ok(entry)
    }

    /// Read the record matching `indexed_key` at `position`. `indexed_key` is
    /// what the large-table index stores — for keyspaces without reduction it
    /// equals the full key; for reducing keyspaces it is the result of
    /// `ks_config.reduce_key(full_key)`.
    ///
    /// Returns `Some((full_key, value))` if a matching record is found, or
    /// `None` if the position is unreachable (GC'd) or the inner batch no
    /// longer contains a record for this indexed key (e.g. it was a tombstone).
    pub(crate) fn read_record_for_indexed_key(
        &self,
        context: &KsContext,
        position: WalPosition,
        indexed_key: &[u8],
    ) -> DbResult<Option<(Bytes, Bytes)>> {
        Ok(self
            .read_record_for_relocation(context, position, indexed_key)?
            .map(|(key, value, _relocated)| (key, value)))
    }

    /// [`Self::read_record_for_indexed_key`] that also says whether the
    /// record is the copy a relocation pass made of an earlier record, i.e.
    /// whether its value already survived a pass. A record inside a
    /// compressed batch is always an original write.
    pub(crate) fn read_record_for_relocation(
        &self,
        context: &KsContext,
        position: WalPosition,
        indexed_key: &[u8],
    ) -> DbResult<Option<(Bytes, Bytes, bool)>> {
        match self.resolve_record_frame(context, position)? {
            None => Ok(None),
            Some(RecordFrame::Record(k, v, relocated)) => Ok(Some((k, v, relocated))),
            Some(RecordFrame::Batch(body)) => {
                Ok(find_record_by(&body, context.ks_config.id(), |full_key| {
                    context.ks_config.reduce_key(full_key).as_ref() == indexed_key
                })
                .map(|(key, value)| (key, value, false)))
            }
        }
    }

    /// Resolves the frame at `position` to a [`RecordFrame`], consulting the
    /// decompressed-batch cache before reading the WAL — a cache hit skips
    /// the frame I/O, CRC pass and copy, not just the decompression.
    /// Returns `None` when the position is unreachable (its WAL file was
    /// garbage-collected); callers rely on that to treat stale index entries
    /// as gone.
    ///
    /// `position` may be generation-encoded: the frame is read from the WAL
    /// of its generation (see `value_wal_for`). Compressed batches live only
    /// in G0, so the batch cache stays keyed by the position as given.
    fn resolve_record_frame(
        &self,
        context: &KsContext,
        position: WalPosition,
    ) -> DbResult<Option<RecordFrame>> {
        if let Some(body) = self.cached_batch_body(context, position) {
            return Ok(Some(RecordFrame::Batch(body)));
        }
        let Some(entry) = self.read_value_entry(position)? else {
            return Ok(None);
        };
        match entry {
            WalEntry::Record(_, key, value, relocated) => {
                Ok(Some(RecordFrame::Record(key, value, relocated)))
            }
            entry @ WalEntry::CompressedBatch(..) => Ok(self
                .decompressed_batch_body(context, position, entry)?
                .map(RecordFrame::Batch)),
            other => panic!("Unexpected wal entry where expected record/batch: {other:?}"),
        }
    }

    /// Pre-I/O probe of the decompressed-batch cache. A hit counts toward
    /// `read_decompress_cache_hits`; the cache itself refuses to serve
    /// bodies whose frame is no longer reachable (a WAL read of a reclaimed
    /// position returns `Ok(None)`, which is load-bearing deletion
    /// semantics for stale index entries — see `resolve_record_frame`). The
    /// probe is skipped entirely while the cache holds nothing (no bodies
    /// and no in-flight fills), so databases that never read compressed
    /// frames pay no shard lock here.
    fn cached_batch_body(&self, context: &KsContext, position: WalPosition) -> Option<Bytes> {
        let cache = self.decompress_cache.as_ref()?;
        if cache.is_empty() {
            return None;
        }
        let body = cache.get(position)?;
        context.read_decompress_cache_hits.inc();
        Some(body)
    }

    /// Returns the decompressed body of the `CompressedBatch` frame read at
    /// `position`, or `None` if the frame became unreachable during a
    /// retry. `resolve_record_frame` checks the cache *before* reading the
    /// frame; this handles the miss path, where the cache single-flights
    /// the decompression across concurrent readers of the same frame. A
    /// waiter releases its frame copy while blocking, so a failed leader
    /// (`CacheOutcome::RetryRead`) requires re-reading the frame here.
    /// Decompression metrics are attributed to the requesting keyspace;
    /// reads that skip decompression (cached, or waited on another reader's
    /// fill) count under `read_decompress_cache_hits` instead of
    /// `read_decompress_count`.
    fn decompressed_batch_body(
        &self,
        context: &KsContext,
        position: WalPosition,
        entry: WalEntry,
    ) -> DbResult<Option<Bytes>> {
        let Some(cache) = &self.decompress_cache else {
            let body = {
                let _timer = context.read_decompress_mcs.clone().mcs_timer();
                decompress_wal_entry(entry).expect("caller matched WalEntry::CompressedBatch")
            };
            context.read_decompress_count.inc();
            return Ok(Some(body));
        };
        let mut entry = Some(entry);
        loop {
            let batch_entry = match entry.take() {
                Some(batch_entry) => batch_entry,
                None => match self.read_value_entry(position)? {
                    Some(batch_entry @ WalEntry::CompressedBatch(..)) => batch_entry,
                    Some(other) => {
                        panic!("Unexpected wal entry where expected record/batch: {other:?}")
                    }
                    None => return Ok(None),
                },
            };
            let decompress = || {
                let _timer = context.read_decompress_mcs.clone().mcs_timer();
                decompress_wal_entry(batch_entry).expect("caller matched WalEntry::CompressedBatch")
            };
            match cache.get_or_fill(position, decompress) {
                CacheOutcome::Hit(body) => {
                    context.read_decompress_cache_hits.inc();
                    return Ok(Some(body));
                }
                CacheOutcome::Filled(body) => {
                    context.read_decompress_count.inc();
                    return Ok(Some(body));
                }
                // The leader we waited on failed after we released our frame
                // copy: re-read the frame and try again.
                CacheOutcome::RetryRead => {}
            }
        }
    }

    /// Reads a record at the given (possibly generation-encoded) WAL position.
    /// Decodes the generation tag and routes to the matching WAL — G0 reads
    /// from the main replay WAL, G1+ reads from the corresponding side WAL.
    ///
    /// Returns `(key, value)` if the position holds a `WalEntry::Record`.
    /// Panics on a `CompressedBatch` frame (callers that may encounter one
    /// must go through `read_record_for_indexed_key` instead).
    #[cfg(test)]
    pub(crate) fn read_record(&self, position: WalPosition) -> DbResult<Option<(Bytes, Bytes)>> {
        let Some(entry) = self.read_value_entry(position)? else {
            return Ok(None);
        };
        if let WalEntry::Record(KeySpace(_), k, v, _relocated) = entry {
            Ok(Some((k, v)))
        } else {
            panic!("Unexpected wal entry where expected record");
        }
    }

    /// Writes a record to the WAL of the given generation and returns a
    /// generation-encoded `WalPosition`. Generation 0 maps to the main
    /// replay WAL; generations 1.. write to per-generation side WALs.
    ///
    /// This does **not** update any index or mark the key space promoted —
    /// it only appends a frame, flagged as relocated, so a test can read the
    /// bytes back via [`Db::read_record`].
    #[cfg(test)]
    pub(crate) fn write_to_generation(
        &self,
        generation: u8,
        ks: KeySpace,
        key: impl Into<Bytes>,
        value: impl Into<Bytes>,
    ) -> DbResult<WalPosition> {
        let key = key.into();
        let value = value.into();
        let w = PreparedWalWrite::new(&WalEntry::Record(ks, key, value, true));
        let generation_bits = self.config.generation_bits();
        if generation == 0 {
            // G0 writes go through the normal WAL writer; no encoding needed.
            let guard = self.wal_writer.write(&w)?;
            return Ok(*guard.wal_position());
        }
        let idx = (generation as usize)
            .checked_sub(1)
            .expect("generation >= 1 here");
        let writer = self.generation_writers.get(idx).unwrap_or_else(|| {
            panic!(
                "generation {generation} is not configured (wal_generations = {})",
                self.config.wal_generations
            )
        });
        let guard = writer.write(&w)?;
        let raw_pos = *guard.wal_position();
        Ok(WalPosition::for_generation(
            generation,
            raw_pos.offset(),
            raw_pos.frame_len_u32(),
            generation_bits,
        ))
    }

    fn report_read(&self, entry: &WalEntry, read_type: ReadType) {
        let (kind, ks) = match entry {
            WalEntry::Record(ks, ..) => (WalEntryKind::Record, *ks),
            WalEntry::Index(ks, _) => (WalEntryKind::Index, *ks),
            WalEntry::Remove(ks, _) => (WalEntryKind::Tombstone, *ks),
            WalEntry::BatchStart(_) => return,
            WalEntry::DropCells(_, _, _) => return, // No metrics for DropCells
            // A compressed batch may serve many keys across multiple keyspaces;
            // per-keyspace attribution would require decompressing the body,
            // which would defeat the metric being lightweight. Skip for the sketch.
            WalEntry::CompressedBatch(_, _, _) => return,
        };
        let context = self.large_table.ks_context(ks);
        context.inc_read(kind, read_type);
        context.inc_read_bytes(kind, read_type, entry.len() as u64);
    }

    pub fn rebuild_control_region(&self) -> DbResult<u64> {
        let current_wal_position = self.wal_writer.position();
        let threshold_position =
            current_wal_position.saturating_sub(self.config.snapshot_unload_threshold);
        self.rebuild_control_region_from(threshold_position)
    }

    pub fn force_rebuild_control_region(&self) -> DbResult<u64> {
        // Wait for the async WAL tracker to catch up so all recent writes are included in the snapshot.
        self.wal_writer.wal_tracker_barrier();
        self.rebuild_control_region_from(self.wal_writer.position())
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn is_all_clean(&self) -> bool {
        self.large_table.is_all_clean()
    }

    pub(crate) fn rebuild_control_region_from(&self, threshold_position: u64) -> DbResult<u64> {
        // Capture index writer position before pass 1 so files created by the
        // pass-1 flushes (and pass-2 force-relocations) are excluded from the
        // relocation candidate set built from the accumulator.
        let pre_snapshot_index_pos = self.index_writer.position();
        // The sparse GC below reclaims index files with no live position in
        // the snapshot. A relocation flush in flight may have written blobs
        // below `pre_snapshot_index_pos` that its cell does not reference yet;
        // wait for it, so they are live in pass 1's accumulator and in the
        // snapshot. One that starts later writes above that position.
        self.large_table.wait_for_relocation_flushes();
        self.large_table.fp.fp_rebuild_after_relocation_wait();
        let layout = self.indexes.layout().clone();

        // Pass 1: queue async flushes for dirty entries past threshold and accumulate
        // per-file live bytes from current on-disk levels — no IO under cell locks.
        let alive_bytes = self
            .large_table
            .flush_and_accumulate(self, &layout, threshold_position);
        // Wait for pass 1 flushes to complete before computing relocation candidates
        // and starting pass 2.
        self.large_table.flusher.barrier();

        let relocate_files = RelocateFiles::from_accumulator(
            alive_bytes,
            layout,
            self.config.index_min_occupancy_pct,
            pre_snapshot_index_pos,
        );

        // Pass 2: queue force-relocations for entries in low-occupancy files,
        // wait for them, then build the snapshot.
        let mut crs = self.control_region_store.lock();
        let _timer = self
            .metrics
            .rebuild_control_region_time_mcs
            .clone()
            .mcs_timer();
        let _snapshot_timer = self.metrics.snapshot_lock_time_mcs.clone().mcs_timer();
        // Read before the snapshot walk, unlike the watermarks below: a
        // side-WAL file is marked reclaimed only after every cell stopped
        // pointing into it, so a walk that starts after the mark was seen
        // finds no such cell, while a walk already under way may have.
        let reclaimed_files: Vec<Vec<WalFileId>> = self
            .generation_reclaimed
            .iter()
            .map(|reclaimed| reclaimed.lock().marked.iter().copied().collect())
            .collect();
        let snapshot = self
            .large_table
            .relocate_and_snapshot(self, &relocate_files);

        // Sparse GC: an open index file is reclaimable iff it has no live
        // position in `snapshot.data` AND sits strictly below both safety
        // bounds:
        //
        //   - `pre_snapshot_file`: a file written during this rebuild may
        //     hold a freshly-flushed blob whose updated `IndexLevels` post-
        //     dates `snapshot.data` — the new valpos lives only in in-memory
        //     state, so deleting that file would orphan it.
        //   - `max_live_file`: on restart the writer rewinds to
        //     `next_after(max(live_valpos))` and the mapper's
        //     INITIAL_MAPS_BUFFER lookahead would immediately panic trying
        //     to mmap a deleted file in `[F_max_live, F_writer]`.
        let layout = self.indexes.layout();
        let pre_snapshot_file = layout.locate_file(pre_snapshot_index_pos);
        let mut live_files: HashSet<WalFileId> = HashSet::new();
        let mut max_live_file: Option<WalFileId> = None;
        for pos in snapshot.data.iter_valid_val_positions() {
            let file_id = layout.locate_file(pos.offset());
            live_files.insert(file_id);
            max_live_file = Some(max_live_file.map_or(file_id, |m| m.max(file_id)));
        }
        let to_delete: Vec<WalFileId> = match max_live_file {
            Some(max_live_file) => {
                let cutoff = pre_snapshot_file.min(max_live_file);
                self.indexes
                    .file_ids()
                    .into_iter()
                    .filter(|id| *id < cutoff && !live_files.contains(id))
                    .collect()
            }
            // Empty snapshot — restart starts the writer at offset 0, so we
            // must keep every file the writer might traverse.
            None => Vec::new(),
        };
        // Everything the control region points at must be on disk before it
        // is stored: the index blobs, the relocated copies in the main WAL
        // (replay skips them, and GC deletes their originals right after a
        // relocation stripe's store) and the side WALs (never replayed).
        // Each WAL is synced in every file written since the previous store
        // (see `StoreSync`), not only in its newest one: a relocation stripe
        // or a promotion burst spans several files, and their background
        // msyncs carry no completion guarantee.
        let mut sync = self.store_sync.lock();
        if sync.failed {
            return Err(StoreSync::failed_error());
        }
        let synced = self.sync_for_store(&mut sync);
        sync.failed = synced.is_err();
        let watermarks = synced?;
        drop(sync);
        // Read after the snapshot, like the watermarks: a key space is
        // marked before its first copy is written, and the snapshot took
        // each cell's lock after any blob pointing at a copy was installed.
        let promoted_keyspaces = self
            .key_shape
            .iter_ks()
            .map(|ks| ks.id())
            .filter(|ks| self.ks_context(*ks).has_promoted())
            .collect();
        // Once a side WAL holds bytes the snapshot may point into it: the
        // control region then records the side-WAL state and is stored in
        // the format version a binary without side WALs refuses to read.
        let side_wals = SideWalState::for_store(
            self.config.wal_generations,
            watermarks,
            promoted_keyspaces,
            reclaimed_files.clone(),
        );
        // Persist the control region BEFORE unlinking files. A crash between
        // these steps must leave the on-disk CR consistent with the files
        // still present: extra (un-deleted) files are tolerated by the next
        // snapshot; a CR that references a file we already deleted is not.
        crs.store(
            snapshot.data,
            snapshot.replay_from,
            &self.key_shape,
            side_wals,
            &self.metrics,
        );
        // The stored control region lists these files as reclaimed and
        // points at nothing in them.
        for (reclaimed, stored) in self.generation_reclaimed.iter().zip(reclaimed_files) {
            reclaimed.lock().stored.extend(stored);
        }
        self.index_writer.delete_files(to_delete)?;
        Ok(snapshot.replay_from)
    }

    /// Where in a side WAL a generation-flagged position lies: the index of
    /// its generation (`generation - 1`), the file, and the bytes its frame
    /// occupies there. `None` for a main-WAL position and for the tombstone
    /// sentinel.
    pub(crate) fn side_wal_location(
        &self,
        position: WalPosition,
    ) -> Option<(usize, WalFileId, u64)> {
        if position == WalPosition::INVALID || !WalPosition::offset_is_flagged(position.offset()) {
            return None;
        }
        let (generation, raw_offset) =
            WalPosition::decode_offset(position.offset(), self.config.generation_bits());
        let idx = generation as usize - 1;
        let layout = self.generation_wals.get(idx)?.layout();
        Some((
            idx,
            layout.locate_file(raw_offset),
            layout.align(position.frame_len() as u64),
        ))
    }

    /// Marks `files` of the side WAL at `idx` (`generation - 1`) as
    /// reclaimed. The caller has re-pointed every index entry that pointed
    /// into them; the files are deleted by
    /// [`Self::delete_reclaimed_side_wal_files`] once a control region that
    /// lists them is stored.
    pub(crate) fn mark_side_wal_files_reclaimed(&self, idx: usize, files: &[WalFileId]) {
        self.generation_reclaimed[idx].lock().marked.extend(files);
    }

    /// Whether `file` of the side WAL at `idx` was marked as reclaimed.
    pub(crate) fn side_wal_file_reclaimed(&self, idx: usize, file: WalFileId) -> bool {
        self.generation_reclaimed[idx].lock().marked.contains(&file)
    }

    /// Syncs every file of `wal` holding an offset at or above `from`, for a
    /// control-region store (see `StoreSync`).
    /// The WAL syncs and side-WAL watermark saves of a control-region store
    /// (see `rebuild_control_region_from`). Returns the durable watermark of
    /// each side WAL.
    fn sync_for_store(&self, sync: &mut StoreSync) -> DbResult<Vec<u64>> {
        sync.injected_failure()?;
        let index_from = self.index_writer.unlatched_last_processed().as_u64();
        self.sync_wal_for_store(&self.indexes, sync.index_from)?;
        let main_from = self.wal_writer.unlatched_last_processed().as_u64();
        self.sync_wal_for_store(&self.wal, sync.main_from)?;
        // After each side-WAL sync, persist the generation's durable
        // watermark — the side allocator's frontier, above every position
        // this control region can reference. The next open resumes the tail
        // scan from it, so a torn in-flight frame left below referenced
        // frames by a crash can never truncate them (see
        // `crate::gen_watermark`). Saved before `crs.store` so no control
        // region ever references positions above the persisted watermark,
        // and skipped when the saved one is current.
        let mut watermarks = Vec::with_capacity(self.generation_wals.len());
        for (idx, gen_wal) in self.generation_wals.iter().enumerate() {
            let writer = &self.generation_writers[idx];
            let side_from = writer.unlatched_last_processed().as_u64();
            // Not above the start of a file the mapper has not created yet:
            // nothing the snapshot points at is in it, and a reopen then
            // finds every file holding an offset below the watermark.
            let durable = gen_wal.within_created_files(writer.position());
            self.sync_wal_for_store(gen_wal, sync.side_from[idx])?;
            if durable != sync.saved_watermarks[idx] {
                gen_watermark::save(&self.generation_paths[idx], durable)?;
                sync.saved_watermarks[idx] = durable;
            }
            sync.side_from[idx] = side_from;
            watermarks.push(durable);
        }
        sync.index_from = index_from;
        sync.main_from = main_from;
        Ok(watermarks)
    }

    fn sync_wal_for_store(&self, wal: &Wal, from: u64) -> DbResult<()> {
        let synced = wal.fsync_from(from)?;
        self.metrics
            .control_region_synced_files
            .with_label_values(&[wal.layout().label.as_str()])
            .inc_by(synced);
        Ok(())
    }

    /// Deletes the side-WAL files a stored control region lists as
    /// reclaimed, and returns how many it deleted. A file that still has a
    /// writeable map is skipped and deleted by a later call.
    pub(crate) fn delete_reclaimed_side_wal_files(&self) -> DbResult<u64> {
        let mut deleted = 0;
        for (idx, wal) in self.generation_wals.iter().enumerate() {
            let present: BTreeSet<WalFileId> = wal.file_ids().into_iter().collect();
            let files: Vec<WalFileId> = self.generation_reclaimed[idx]
                .lock()
                .stored
                .intersection(&present)
                .copied()
                .collect();
            if files.is_empty() {
                continue;
            }
            self.generation_writers[idx].delete_files(files.clone())?;
            // Counted by id: the mapper can create a file meanwhile, and
            // file ids are never reused.
            let present_now: BTreeSet<WalFileId> = wal.file_ids().into_iter().collect();
            deleted += files
                .iter()
                .filter(|file| !present_now.contains(file))
                .count() as u64;
        }
        self.metrics.side_wal_reclaimed_files.inc_by(deleted);
        Ok(deleted)
    }

    fn write_index(&self, ks: KeySpace, index: &IndexTable) -> DbResult<WalPosition> {
        let context = self.ks_context(ks);
        self.metrics
            .flush_count
            .with_label_values(&[context.name()])
            .inc();
        self.metrics
            .flushed_keys
            .with_label_values(&[context.name()])
            .inc_by(index.len() as u64);
        let index = context
            .ks_config
            .index_format()
            .serialize_index(index, &context.ks_config);
        self.metrics
            .flushed_bytes
            .with_label_values(&[context.name()])
            .inc_by(index.len() as u64);
        let w = PreparedWalWrite::new(&WalEntry::Index(ks, index));
        context.inc_wal_written(WalEntryKind::Index, w.len() as u64);
        Ok(*self.index_writer.write(&w)?.wal_position())
    }

    fn read_entry(wal: &Wal, position: WalPosition) -> DbResult<(ReadType, Option<WalEntry>)> {
        let (read_type, entry) = wal.read(position)?;
        Ok((read_type, entry.map(WalEntry::from_bytes)))
    }

    fn read_report_entry(&self, wal: &Wal, position: WalPosition) -> DbResult<Option<WalEntry>> {
        let (read_type, entry) = Self::read_entry(wal, position)?;
        if let Some(ref entry) = entry {
            self.report_read(entry, read_type);
        }
        Ok(entry)
    }

    fn read_index(ks: &KeySpaceDesc, entry: WalEntry) -> DbResult<IndexTable> {
        if let WalEntry::Index(_, bytes) = entry {
            let entry = ks.index_format().deserialize_index(ks, bytes);
            Ok(entry)
        } else {
            panic!("Unexpected wal entry where expected index");
        }
    }

    fn report_memory_estimates(&self) {
        for ks in self.key_shape.iter_ks() {
            match ks.key_type() {
                KeyType::Uniform(config) => {
                    let num_cells = config.num_cells(ks);
                    // todo - provide better way to see memory usage for tables with var key length
                    let cache_estimate = (ks.index_key_size().unwrap_or(64)
                        + size_of::<WalPosition>())
                        * num_cells
                        * self.config.max_dirty_keys;
                    self.metrics
                        .memory_estimate
                        .with_label_values(&[ks.name(), "index_cache"])
                        .set(cache_estimate as i64);
                    if let Some(bloom_filter) = ks.bloom_filter() {
                        // Bits needed for a classic bloom filter at false-positive rate p
                        // holding n items: m = -n * ln(p) / (ln 2)^2. The on-disk layout
                        // is now fastbloom's block bloom, which sizes similarly; this
                        // estimate is for a Prometheus metric so the approximation is fine.
                        let n = bloom_filter.count as f64;
                        let p = bloom_filter.rate as f64;
                        let bits = (-n * p.ln() / (std::f64::consts::LN_2 * std::f64::consts::LN_2))
                            .ceil() as usize;
                        let bloom_size = bits / 8;
                        let bloom_estimate = bloom_size * num_cells;
                        self.metrics
                            .memory_estimate
                            .with_label_values(&[ks.name(), "bloom"])
                            .set(bloom_estimate as i64);
                    }
                }
                KeyType::PrefixedUniform(_) => {
                    // todo report actual values for memory usage since we can't have estimates here
                }
            }
        }
        let maps_estimate = (self.config.max_maps as u64) * self.config.frag_size;
        self.metrics
            .memory_estimate
            .with_label_values(&["_", "maps"])
            .set(maps_estimate as i64);
    }

    /// Starts an event-driven thread for one pending-promotion shard.
    /// The thread parks itself and is unparked by `do_write_batch` when a batch touches any mutex
    /// in this shard, and by `Drop` when the Db is torn down.
    fn start_pending_promotion_job(
        db: Weak<Db>,
        shard_idx: usize,
        num_shards: usize,
    ) -> thread::JoinHandle<()> {
        thread::Builder::new()
            .name(format!("pending-promotion-{shard_idx}"))
            .spawn(move || {
                let Some(initial) = db.upgrade() else { return };
                // OnceLock::set can only fail if set twice; this thread runs once so it always succeeds.
                initial.pending_promotion_threads[shard_idx]
                    .set(thread::current())
                    .ok();
                drop(initial);
                loop {
                    thread::park();
                    let Some(db) = db.upgrade() else { break };
                    let _timer = db
                        .metrics
                        .pending_promotion_job_time_mcs
                        .clone()
                        .mcs_timer();
                    if let Err(e) =
                        db.large_table
                            .promote_dirty_pending(db.as_ref(), shard_idx, num_shards)
                    {
                        eprintln!("Error in pending promotion job: {:?}", e);
                    }
                }
            })
            .unwrap()
    }

    /// Starts a background thread that compacts BTreeMap index entries into flat arrays.
    /// Runs on a 10-second polling cadence, independently of the pending-promotion thread.
    fn start_flat_promotion_job(db: Weak<Db>) -> thread::JoinHandle<()> {
        thread::Builder::new()
            .name("flat-promotion".to_string())
            .spawn(move || {
                loop {
                    thread::sleep(Duration::from_secs(10));
                    let Some(db) = db.upgrade() else { break };
                    let _timer = db.metrics.flat_promotion_job_time_mcs.clone().mcs_timer();
                    if let Err(e) = db.large_table.promote_flat_job(db.as_ref()) {
                        eprintln!("Error in flat promotion job: {:?}", e);
                    }
                }
            })
            .unwrap()
    }

    /// Saves a state snapshot to `snapshot_path`: the control region and the
    /// main WAL's write position. [`Self::restore_state_snapshot`] rewinds the
    /// main WAL to that position within its first file, so the snapshot is
    /// refused (`ErrorKind::Unsupported`) once the main WAL has reached the
    /// end of its first file or relocation reclaimed that file, and while a
    /// side WAL holds records, whose files the snapshot does not save. No
    /// control region is stored while the snapshot is taken, so the saved
    /// one references no position at or above the saved one. Every write
    /// that took its WAL position before the call is in the snapshot: each
    /// frame below the saved position is written and synced before the
    /// snapshot's files are. After a crash the writer resumes at the end of
    /// the last intact frame, and a restore replays the main WAL up to the
    /// saved position as the snapshot's own history. The sync takes part in
    /// the control-region stores' failure handling (see `StoreSync`): it is
    /// refused after a failed one and fails the later ones when it fails.
    pub fn create_state_snapshot(&self, snapshot_path: PathBuf) -> DbResult<()> {
        let guard = self.control_region_store.lock();
        let wal_position = self.wal_writer.position();
        if self.wal.min_wal_position() > 0 {
            return Err(state_snapshot::unsupported(
                "relocation reclaimed the first main-WAL file",
            )
            .into());
        }
        if wal_position >= self.wal.wal_file_size() {
            return Err(state_snapshot::unsupported(
                "the main WAL has reached the end of its first file",
            )
            .into());
        }
        if self
            .generation_writers
            .iter()
            .any(|writer| writer.position() > 0)
        {
            return Err(state_snapshot::unsupported("a side WAL holds records").into());
        }
        // A writer reports its allocation to the tracker only once its map
        // exists, so wait for the allocator position read above rather than
        // for what the tracker has received.
        self.wal_writer.wait_processed_through(wal_position);
        {
            let mut sync = self.store_sync.lock();
            if sync.failed {
                return Err(StoreSync::failed_error());
            }
            let synced = sync
                .injected_failure()
                .and_then(|()| Ok(self.wal.fsync_from(0)?));
            sync.failed = synced.is_err();
            let _: u64 = synced?;
        }
        let pending = PendingSnapshot::capture(guard.path(), &self.config, wal_position)?;
        drop(guard);
        Ok(pending.save(snapshot_path)?)
    }

    /// Restore the database from a snapshot
    pub fn restore_state_snapshot(
        snapshot_path: PathBuf,
        database_path: PathBuf,
        key_shape: KeyShape,
        config: Arc<Config>,
        metrics: Arc<Metrics>,
    ) -> DbResult<Arc<Self>> {
        state_snapshot::load(snapshot_path, database_path, key_shape, config, metrics)
    }

    pub fn start_relocation(&self) -> Result<(), mpsc::SendError<RelocationCommand>> {
        self.start_relocation_with_strategy(self.config.relocation_strategy)
    }

    /// Starts a relocation pass with `strategy`, whatever strategy the
    /// database is configured with. Only a WAL-based pass promotes records
    /// of a `promote_during_relocation` key space; an index-based pass
    /// relocates them inside the main WAL.
    pub fn start_relocation_with_strategy(
        &self,
        strategy: RelocationStrategy,
    ) -> Result<(), mpsc::SendError<RelocationCommand>> {
        self.relocator.0.send(RelocationCommand::Start(strategy))
    }

    #[cfg(test)]
    pub fn start_blocking_relocation(&self) {
        self.start_blocking_relocation_with_strategy(self.config.relocation_strategy)
    }

    /// [`Self::start_relocation_with_strategy`], returning once the pass is
    /// done.
    pub fn start_blocking_relocation_with_strategy(&self, strategy: RelocationStrategy) {
        let (sender, receiver) = mpsc::channel();
        self.relocator
            .0
            .send(RelocationCommand::StartBlocking(strategy, sender))
            .unwrap();
        receiver.recv().unwrap();
    }

    /// Asks the relocation run under way, or the next one, to stop; the
    /// returned receiver gets a message once it does.
    #[cfg(test)]
    pub(crate) fn cancel_relocation(&self) -> mpsc::Receiver<()> {
        let (sender, receiver) = mpsc::channel();
        self.relocator
            .0
            .send(RelocationCommand::Cancel(sender))
            .unwrap();
        receiver
    }

    /// Wait for all background threads to finish by polling until no strong references remain.
    ///
    /// The caller is responsible to make sure there is no more alive Arc references to the Db held by the user.
    ///
    /// This method panics after certain period to avoid hanging forever.
    pub fn wait_for_background_threads_to_finish(self: Arc<Self>) {
        use std::thread;
        use std::time::Duration;
        #[cfg(test)]
        const POLL_LIMIT: usize = 10_000;
        #[cfg(not(test))]
        const POLL_LIMIT: usize = 100_000;

        // Take the lock out before releasing the Arc. This ensures the registry removal
        // happens exactly once, here in the calling thread, after all background threads
        // have finished — not racing with DbLock::drop in a background thread.
        let lock = self._lock.lock().take();

        let weak_db = Arc::downgrade(&self);
        drop(self);

        let mut poll_count = 0usize;
        loop {
            if weak_db.upgrade().is_none() {
                break;
            }
            poll_count += 1;
            if poll_count > POLL_LIMIT {
                panic!(
                    "Database shutdown timeout: background threads not terminating after {poll_count} polls"
                );
            }
            thread::sleep(Duration::from_millis(10));
        }

        // Drop the lock now that all background threads are done.
        // DbLock::drop removes from the registry and releases the fcntl lock.
        drop(lock);
    }

    /// Test utility accessor methods
    #[cfg(feature = "test-utils")]
    pub fn test_get_metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    #[cfg(feature = "test-utils")]
    pub fn test_get_key_shape(&self) -> &KeyShape {
        &self.key_shape
    }

    #[cfg(feature = "test-utils")]
    pub fn test_get_large_table(&self) -> &LargeTable {
        &self.large_table
    }

    #[cfg(feature = "test-utils")]
    pub fn test_get_replay_from(&self) -> u64 {
        let path = self.control_region_store.lock().path().clone();
        let cr = ControlRegion::read_or_create(&path, &self.key_shape);
        cr.last_position()
    }

    /// Drains every cell's BTreeMap into its flat buffer, bypassing
    /// `PROMOTE_THRESHOLD`. Lets concurrent tests reliably hit the
    /// `insert → promote → remove → FlushLoaded` window that triggered
    /// the `clean_self` stale-record bug.
    #[cfg(feature = "test-utils")]
    pub fn test_promote_flat_force(&self) {
        self.large_table.test_promote_flat_force(self)
    }
}

/// Inner keyspace for `WriteBatch`-produced entries. Only `Record`/`Remove`
/// can appear in a batch, so this is total over that domain.
fn batch_entry_ks(e: &WalEntry) -> KeySpace {
    match e {
        WalEntry::Record(ks, ..) | WalEntry::Remove(ks, _) => *ks,
        _ => unreachable!("WriteBatch only produces Record/Remove"),
    }
}

/// Metric kind for a `WriteBatch`-produced entry.
fn batch_entry_wal_kind(e: &WalEntry) -> WalEntryKind {
    match e {
        WalEntry::Record(..) => WalEntryKind::Record,
        WalEntry::Remove(..) => WalEntryKind::Tombstone,
        _ => unreachable!("WriteBatch only produces Record/Remove"),
    }
}

/// Collapse `(writes, pending_ops)` to last-wins per `(ks, reduced_key)`.
/// `writes[i]` and `pending_ops[i]` describe the same logical operation, so
/// they're filtered in lockstep. Required when all entries in the batch share
/// one `WalPosition`: the in-memory index cannot hold two ops on the same key
/// at the same position.
fn dedup_last_wins(writes: &mut Vec<WalEntry>, pending_ops: &mut Vec<PendingOp>) {
    debug_assert_eq!(writes.len(), pending_ops.len());
    if writes.len() < 2 {
        return;
    }
    let mut last_idx: HashMap<(KeySpace, Bytes), usize> = HashMap::with_capacity(pending_ops.len());
    for (i, op) in pending_ops.iter().enumerate() {
        last_idx.insert((op.ks(), op.reduced_key().clone()), i);
    }
    if last_idx.len() == pending_ops.len() {
        return; // no duplicates
    }
    let keep: HashSet<usize> = last_idx.into_values().collect();
    let mut i = 0;
    writes.retain(|_| {
        let k = keep.contains(&i);
        i += 1;
        k
    });
    let mut j = 0;
    pending_ops.retain(|_| {
        let k = keep.contains(&j);
        j += 1;
        k
    });
}

impl Drop for Db {
    fn drop(&mut self) {
        for slot in self.pending_promotion_threads.iter() {
            if let Some(t) = slot.get() {
                t.unpark();
            }
        }
        // Note: we intentionally do NOT send Cancel to the relocation driver here.
        // When this drop runs, the Relocator (Sender) field will be dropped as part
        // of automatic field destruction, disconnecting the channel. The driver's
        // `receiver.recv()` will return Err and the run loop exits cleanly.
        //
        // Sending Cancel and blocking on the ack would deadlock if the relocation
        // driver held the last Arc<Db>: Db::drop would fire inside the driver thread,
        // which is also the channel reader — so nobody would process the Cancel.
    }
}

impl Loader for Wal {
    type Error = DbError;

    fn load(&self, ks: &KeySpaceDesc, position: WalPosition) -> DbResult<IndexTable> {
        let (_, entry) = Db::read_entry(self, position)?;
        Db::read_index(
            ks,
            entry.unwrap_or_else(|| {
                panic!(
                    "Trying to read file from position {} but the file was deleted",
                    position.offset()
                )
            }),
        )
    }

    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        Ok(self.random_reader_at(position, WalEntry::INDEX_PREFIX_SIZE)?)
    }

    fn flush_supported(&self) -> bool {
        false
    }

    fn flush(&self, _ks: KeySpace, _data: &IndexTable) -> DbResult<WalPosition> {
        unimplemented!()
    }

    fn last_processed_wal_position(&self) -> LastProcessed {
        unimplemented!()
    }

    fn current_wal_position(&self) -> u64 {
        unimplemented!()
    }

    fn min_wal_position(&self) -> u64 {
        self.min_wal_position()
    }
}

impl Loader for Db {
    type Error = DbError;

    /// Deserializes the index blob at `position`. A blob resident in the
    /// index blob cache is adopted from there (the cached bytes are exactly
    /// the `WalEntry::Index` payload, see `index_reader`), which spares a
    /// promote or relocation of a hot cell the re-read of its L1 from disk.
    /// `load` never admits a blob, only lookups fill the cache; and it
    /// probes non-blocking because `maybe_load` calls it under the row lock.
    fn load(&self, ks: &KeySpaceDesc, position: WalPosition) -> DbResult<IndexTable> {
        if let Some(cache) = &self.index_blob_cache
            && let Some(blob) = cache.peek(position)
        {
            let context = self.ks_context(ks.id());
            context.inc_read(WalEntryKind::Index, ReadType::Cached);
            context.inc_read_bytes(WalEntryKind::Index, ReadType::Cached, blob.len() as u64);
            return Ok(ks.index_format().deserialize_index(ks, blob));
        }
        let entry = self.read_report_entry(&self.indexes, position)?;
        Self::read_index(
            ks,
            entry.unwrap_or_else(|| {
                panic!(
                    "Trying to read file from position {} but the file was deleted",
                    position.offset()
                )
            }),
        )
    }

    /// Opens a reader over the index blob at `position`. Called under the
    /// row lock by every disk-walking read path, so with the index blob
    /// cache enabled the probe is non-blocking: a resident blob is served as
    /// `WalRandomRead::Cached`, and a syscall-path blob within the admission
    /// bounds becomes a `WalRandomRead::CachedFill` that fills the cache (or
    /// joins the fill in flight) on its first read, after the caller has
    /// released the lock. Mapped blobs, blobs below the floor and blobs
    /// above the budget are returned as they are.
    fn index_reader(&self, position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        let Some(cache) = &self.index_blob_cache else {
            return Ok(self
                .indexes
                .random_reader_at(position, WalEntry::INDEX_PREFIX_SIZE)?);
        };
        if let Some(blob) = cache.peek(position) {
            return Ok(WalRandomRead::Cached(blob));
        }
        let reader = self
            .indexes
            .random_reader_at(position, WalEntry::INDEX_PREFIX_SIZE)?;
        Ok(match reader {
            WalRandomRead::File(file) if cache.admit(file.len()) => {
                WalRandomRead::CachedFill(cache.lazy_reader(position, file))
            }
            reader => reader,
        })
    }

    /// Opens the index blob at `position` for a scan, sourcing it as `load`
    /// does: from the index blob cache when the blob is resident, with a
    /// whole-frame read otherwise, and without admitting it into the cache.
    fn index_scan_reader(&self, position: WalPosition) -> Result<WalRandomRead, Self::Error> {
        if let Some(cache) = &self.index_blob_cache
            && let Some(blob) = cache.peek(position)
        {
            return Ok(WalRandomRead::Cached(blob));
        }
        Ok(self
            .indexes
            .whole_frame_reader_at(position, WalEntry::INDEX_PREFIX_SIZE)?)
    }

    fn flush_supported(&self) -> bool {
        true
    }

    fn flush(&self, ks: KeySpace, data: &IndexTable) -> DbResult<WalPosition> {
        self.write_index(ks, data)
    }

    fn last_processed_wal_position(&self) -> LastProcessed {
        self.wal_writer.last_processed()
    }

    fn current_wal_position(&self) -> u64 {
        self.wal_writer.position()
    }

    fn min_wal_position(&self) -> u64 {
        self.wal.min_wal_position()
    }
}

/// A WAL frame resolved on the record read path: either a plain record's
/// key, value and whether it is a relocation copy, or the decompressed body
/// of a `CompressedBatch` for the caller to scan. See
/// `Db::resolve_record_frame`.
enum RecordFrame {
    Record(Bytes, Bytes, bool),
    Batch(Bytes),
}

#[doc(hidden)] // Used by tools/tideconsole for WAL inspection
#[derive(Debug)]
pub enum WalEntry {
    Record(
        KeySpace,
        Bytes,
        Bytes,
        bool, /* true for relocated record */
    ),
    Index(KeySpace, Bytes),
    Remove(KeySpace, Bytes),
    BatchStart(u32),
    DropCells(KeySpace, CellId, CellId),
    /// A compressed `WriteBatch`: one WAL frame whose payload, when decompressed,
    /// is a sequence of `Record`/`Remove` inner entries (see `compressed_batch.rs`).
    /// All large-table entries produced by a batch share the same `WalPosition`
    /// — the position of this frame. Point lookups linear-scan the inner entries
    /// by key. Tombstones are never point-read.
    CompressedBatch(
        BatchCodec,
        u32,   /* uncompressed_len */
        Bytes, /* body */
    ),
}

#[derive(Debug)]
pub enum DbError {
    Io(io::Error),
    CrCorrupted,
    WalError(WalError),
    CorruptedIndexEntry(bincode::Error),
}

impl WalEntry {
    const WAL_ENTRY_RECORD: u8 = 1;
    const WAL_ENTRY_INDEX: u8 = 2;
    const WAL_ENTRY_REMOVE: u8 = 3;
    const WAL_ENTRY_BATCH_START: u8 = 4;
    const WAL_ENTRY_RELOCATED_RECORD: u8 = 5;
    const WAL_ENTRY_DROP_CELLS: u8 = 6;
    const WAL_ENTRY_COMPRESSED_BATCH: u8 = 7;
    pub const INDEX_PREFIX_SIZE: usize = 2;

    pub fn from_bytes(bytes: Bytes) -> Self {
        let mut b = &bytes[..];
        let entry_type = b.get_u8();
        match entry_type {
            WalEntry::WAL_ENTRY_RECORD | WalEntry::WAL_ENTRY_RELOCATED_RECORD => {
                let ks = KeySpace(b.get_u8());
                let key_len = b.get_u16() as usize;
                let k = bytes.slice(4..4 + key_len);
                let v = bytes.slice(4 + key_len..);
                let relocated = entry_type == WalEntry::WAL_ENTRY_RELOCATED_RECORD;
                WalEntry::Record(ks, k, v, relocated)
            }
            WalEntry::WAL_ENTRY_INDEX => {
                let ks = KeySpace(b.get_u8());
                WalEntry::Index(ks, bytes.slice(2..))
            }
            WalEntry::WAL_ENTRY_REMOVE => {
                let ks = KeySpace(b.get_u8());
                WalEntry::Remove(ks, bytes.slice(2..))
            }
            WalEntry::WAL_ENTRY_BATCH_START => WalEntry::BatchStart(b.get_u32()),
            WalEntry::WAL_ENTRY_DROP_CELLS => {
                let ks = KeySpace(b.get_u8());
                let from_cell = CellId::from_bytes(&mut b);
                let to_cell = CellId::from_bytes(&mut b);
                WalEntry::DropCells(ks, from_cell, to_cell)
            }
            WalEntry::WAL_ENTRY_COMPRESSED_BATCH => {
                let codec = BatchCodec::from_u8(b.get_u8());
                let uncompressed_len = b.get_u32();
                let body = bytes.slice(1 + 1 + 4..);
                WalEntry::CompressedBatch(codec, uncompressed_len, body)
            }
            _ => panic!("Unknown wal entry type {entry_type}"),
        }
    }

    fn record_len(k: &[u8], v: &[u8]) -> usize {
        1 + 1 + 2 + k.len() + v.len()
    }
}

impl IntoBytesFixed for WalEntry {
    fn len(&self) -> usize {
        match self {
            WalEntry::Record(KeySpace(_), k, v, _relocated) => Self::record_len(k, v),
            WalEntry::Index(KeySpace(_), index) => 1 + 1 + index.len(),
            WalEntry::Remove(KeySpace(_), k) => 1 + 1 + k.len(),
            WalEntry::BatchStart(_) => 1 + 4,
            WalEntry::DropCells(KeySpace(_), from_cell, to_cell) => {
                1 + 1 + from_cell.len() + to_cell.len()
            }
            WalEntry::CompressedBatch(_, _, body) => 1 + 1 + 4 + body.len(),
        }
    }

    fn write_into_bytes(&self, buf: &mut BytesMut) {
        // todo avoid copy here
        match self {
            WalEntry::Record(ks, k, v, relocated) => {
                if *relocated {
                    buf.put_u8(Self::WAL_ENTRY_RELOCATED_RECORD);
                } else {
                    buf.put_u8(Self::WAL_ENTRY_RECORD);
                }
                buf.put_u8(ks.0);
                // todo use key len from ks instead
                buf.put_u16(k.len() as u16);
                buf.put_slice(k);
                buf.put_slice(v);
            }
            WalEntry::Index(ks, bytes) => {
                buf.put_u8(Self::WAL_ENTRY_INDEX);
                buf.put_u8(ks.0);
                buf.put_slice(bytes);
            }
            WalEntry::Remove(ks, k) => {
                buf.put_u8(Self::WAL_ENTRY_REMOVE);
                buf.put_u8(ks.0);
                buf.put_slice(k)
            }
            WalEntry::BatchStart(size) => {
                buf.put_u8(Self::WAL_ENTRY_BATCH_START);
                buf.put_u32(*size);
            }
            WalEntry::DropCells(ks, from_cell, to_cell) => {
                buf.put_u8(Self::WAL_ENTRY_DROP_CELLS);
                buf.put_u8(ks.0);
                from_cell.write_into_bytes(buf);
                to_cell.write_into_bytes(buf);
            }
            WalEntry::CompressedBatch(codec, uncompressed_len, body) => {
                buf.put_u8(Self::WAL_ENTRY_COMPRESSED_BATCH);
                buf.put_u8(*codec as u8);
                buf.put_u32(*uncompressed_len);
                buf.put_slice(body);
            }
        }
    }
}

impl From<io::Error> for DbError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<WalError> for DbError {
    fn from(value: WalError) -> Self {
        Self::WalError(value)
    }
}

impl From<bincode::Error> for DbError {
    fn from(value: bincode::Error) -> Self {
        Self::CorruptedIndexEntry(value)
    }
}

#[cfg(test)]
#[path = "db_tests/generated.rs"]
mod tests;

#[cfg(test)]
mod generation_wal_tests {
    use super::*;
    use crate::key_shape::{KeyShapeBuilder, KeyType};
    use tempdir::TempDir;

    /// After a WAL sync fails during a control-region store, every later
    /// store of the `Db` fails too and stores nothing, and a reopen replays
    /// from the last control region stored before the failure.
    #[test]
    fn test_store_after_a_failed_wal_sync_fails() {
        let dir = TempDir::new("test_store_after_failed_sync").unwrap();
        let mut config = Config::small();
        config.wal_generations = 2;
        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 8, 1, KeyType::uniform(1));
        let key_shape = builder.build();
        let config = Arc::new(config);
        {
            let db = Db::open(
                dir.path(),
                key_shape.clone(),
                config.clone(),
                Metrics::new(),
            )
            .unwrap();
            let ks = db.ks("test");
            db.insert(ks, 1u64.to_be_bytes().to_vec(), vec![1u8; 100])
                .unwrap();
            db.force_rebuild_control_region().unwrap();
            let stored = db.control_region_store.lock().last_position();
            db.insert(ks, 2u64.to_be_bytes().to_vec(), vec![2u8; 100])
                .unwrap();
            db.store_sync.lock().fail_next_sync = true;
            for attempt in 0..3 {
                assert!(
                    db.force_rebuild_control_region().is_err(),
                    "store attempt {attempt} after the failed sync"
                );
                assert_eq!(db.control_region_store.lock().last_position(), stored);
            }
            db.wait_for_background_threads_to_finish();
        }
        let db = Db::open(dir.path(), key_shape, config, Metrics::new()).unwrap();
        let ks = db.ks("test");
        for key in [1u64, 2] {
            assert!(
                db.get(ks, &key.to_be_bytes()).unwrap().is_some(),
                "key {key} after the reopen"
            );
        }
        db.force_rebuild_control_region().unwrap();
    }

    /// A state snapshot takes part in the stores' failure handling: it is
    /// refused after a store's WAL sync failed, and once its own WAL sync
    /// failed every later store and snapshot fails too.
    #[test]
    fn test_state_snapshot_after_a_failed_wal_sync_fails() {
        let dir = TempDir::new("test_snapshot_after_failed_sync").unwrap();
        let snapshot = TempDir::new("test_snapshot_after_failed_sync_saved").unwrap();
        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 8, 1, KeyType::uniform(1));
        let key_shape = builder.build();
        let config = Arc::new(Config::small());
        for snapshot_fails in [false, true] {
            let db = Db::open(
                dir.path(),
                key_shape.clone(),
                config.clone(),
                Metrics::new(),
            )
            .unwrap();
            let ks = db.ks("test");
            db.insert(ks, 1u64.to_be_bytes().to_vec(), vec![1u8; 100])
                .unwrap();
            db.force_rebuild_control_region().unwrap();
            db.store_sync.lock().fail_next_sync = true;
            if snapshot_fails {
                assert!(
                    db.create_state_snapshot(snapshot.path().to_path_buf())
                        .is_err(),
                    "the snapshot whose WAL sync fails"
                );
                assert!(
                    db.force_rebuild_control_region().is_err(),
                    "a store after the snapshot's failed WAL sync"
                );
            } else {
                assert!(
                    db.force_rebuild_control_region().is_err(),
                    "the store whose WAL sync fails"
                );
            }
            assert!(
                db.create_state_snapshot(snapshot.path().to_path_buf())
                    .is_err(),
                "a snapshot after the failed WAL sync (snapshot_fails = {snapshot_fails})"
            );
            db.wait_for_background_threads_to_finish();
        }
    }

    #[test]
    fn test_write_read_and_restart_generation_wal() {
        let dir = TempDir::new("test_generation_wal").unwrap();

        let mut config = Config::small();
        config.wal_generations = 2; // G0 + G1

        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 4, 1, KeyType::uniform(1));
        let key_shape = builder.build();

        let key = b"k001".to_vec();
        let value = b"hello-generation-1".to_vec();

        let pos_g1 = {
            let db = Db::open(
                dir.path(),
                key_shape.clone(),
                Arc::new(config.clone()),
                Metrics::new(),
            )
            .unwrap();

            let pos = db
                .write_to_generation(1, KeySpace(0), key.clone(), value.clone())
                .unwrap();

            // High generation flag bit must be set.
            assert_ne!(pos.offset() >> 63, 0, "G1 position must have gen flag set");
            let gen_bits = db.config.generation_bits();
            assert_eq!(pos.generation(gen_bits), 1);

            let (k, v) = db
                .read_record(pos)
                .unwrap()
                .expect("just-written record must be readable");
            assert_eq!(k.as_ref(), key.as_slice());
            assert_eq!(v.as_ref(), value.as_slice());

            db.wait_for_background_threads_to_finish();
            pos
        };

        // Reopen with the same config and verify the record survives restart.
        let db = Db::open(dir.path(), key_shape, Arc::new(config), Metrics::new()).unwrap();

        let (k, v) = db
            .read_record(pos_g1)
            .unwrap()
            .expect("record must still be readable after restart");
        assert_eq!(k.as_ref(), key.as_slice());
        assert_eq!(v.as_ref(), value.as_slice());
    }

    /// A position that carries the tombstone sentinel offset with a length
    /// other than `INVALID`'s must not be routed: with a side WAL configured
    /// the offset decodes as a G1 position, and the read of a file that is
    /// not there would report the key as garbage-collected.
    #[test]
    #[should_panic(expected = "tombstone sentinel offset")]
    fn test_value_wal_for_rejects_sentinel_offset() {
        let dir = TempDir::new("test_value_wal_for_sentinel").unwrap();
        let mut config = Config::small();
        config.wal_generations = 2; // G0 + G1
        let mut builder = KeyShapeBuilder::new();
        builder.add_key_space("test", 4, 1, KeyType::uniform(1));
        let db = Db::open(
            dir.path(),
            builder.build(),
            Arc::new(config),
            Metrics::new(),
        )
        .unwrap();
        let sentinel_offset = WalPosition::new(WalPosition::INVALID.offset(), 0);
        assert!(
            sentinel_offset.is_valid(),
            "not equal to INVALID as a whole"
        );
        let _: (&Wal, WalPosition) = db.value_wal_for(sentinel_offset);
    }

    /// A position at the tombstone sentinel offset, with a length other than
    /// `INVALID`'s, reads as gone, with and without a side WAL: index blobs
    /// written by some earlier builds store tombstones that way.
    #[test]
    fn test_read_of_sentinel_offset_is_none() {
        for wal_generations in [1, 2] {
            let dir = TempDir::new("test_read_of_sentinel_offset").unwrap();
            let mut config = Config::small();
            config.wal_generations = wal_generations;
            let mut builder = KeyShapeBuilder::new();
            builder.add_key_space("test", 4, 1, KeyType::uniform(1));
            let db = Db::open(
                dir.path(),
                builder.build(),
                Arc::new(config),
                Metrics::new(),
            )
            .unwrap();
            for len in [0, 0x3FFF_FFFF] {
                let position = WalPosition::new(WalPosition::INVALID.offset(), len);
                assert!(
                    db.read_value_entry(position).unwrap().is_none(),
                    "{position:?} with wal_generations = {wal_generations}"
                );
            }
        }
    }
}

#[cfg(test)]
mod multi_flusher_tests {
    use super::*;
    use crate::key_shape::{KeyShapeBuilder, KeyType};
    use tempdir::TempDir;

    #[test]
    fn test_multi_flusher_threads() {
        let dir = TempDir::new("test_multi_flusher").unwrap();

        // Test with different numbers of flusher threads
        for num_threads in [1, 2, 4, 8] {
            let mut config = Config::small();
            config.num_flusher_threads = num_threads;

            let mut builder = KeyShapeBuilder::new();
            builder.add_key_space("test", 8, 16, KeyType::uniform(16));
            let key_shape = builder.build();

            let db = Db::open(dir.path(), key_shape, Arc::new(config), Metrics::new()).unwrap();

            // Perform some operations to ensure the DB works
            for i in 0..100 {
                let key = format!("key{:05}", i);
                let value = format!("value{}", i);
                db.insert(KeySpace(0), key, value).unwrap();
            }

            // Wait for all flusher threads to finish
            db.large_table.flusher.barrier();

            // Verify we can read back the data
            for i in 0..100 {
                let key = format!("key{:05}", i);
                let value = db.get(KeySpace(0), key.as_bytes()).unwrap();
                assert!(value.is_some());
                assert_eq!(value.unwrap().as_ref(), format!("value{}", i).as_bytes());
            }
        }
    }
}
