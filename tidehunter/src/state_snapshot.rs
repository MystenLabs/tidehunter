use crate::config::Config;
use crate::control::ControlRegion;
use crate::db::{CONTROL_REGION_FILE, Db, DbResult};
use crate::key_shape::KeyShape;
use crate::lock::DbLock;
use crate::metrics::Metrics;
use crate::wal::layout::{WalKind, WalLayout};
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The error a state snapshot or a restore that cannot work returns.
pub(crate) fn unsupported(why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("state snapshot not supported: {why}"),
    )
}

/// The name of the control region file in the saved snapshot path
const WAL_POSITION_FILE: &str = "ptr";

/// The file a restore keeps in the database directory from before it
/// replaces the control region until the database is rewound to the
/// snapshot. [`check_no_interrupted_restore`] refuses to open a database
/// that has it.
pub(crate) const RESTORE_IN_PROGRESS_FILE: &str = "restore_in_progress";

/// The extension of the file a restore writes the saved control region to
/// before renaming it over the database's.
const RESTORED_CONTROL_REGION_EXTENSION: &str = "restore";

/// Return the path to the control region file in the specified directory.
fn control_region_path(dir: PathBuf) -> PathBuf {
    dir.join(CONTROL_REGION_FILE)
}

/// Return the path to the WAL pointer file in the specified directory.
fn wal_position_path(dir: PathBuf) -> PathBuf {
    dir.join(WAL_POSITION_FILE)
}

/// Create a state snapshot by copying the control region and saving the WAL pointer.
pub fn create(
    wal_position: &u64,
    source_control_region_path: &Path,
    destination_path: PathBuf,
) -> DbResult<()> {
    // Save the control region
    let snapshot_control_region_path = control_region_path(destination_path.clone());
    fs::copy(source_control_region_path, &snapshot_control_region_path)?;

    // Save the WAL pointer
    fs::write(
        wal_position_path(destination_path),
        bincode::serialize(wal_position).expect("Wal position should be serializable"),
    )?;

    Ok(())
}

/// Fails when a restore into `database_path` was interrupted: the database
/// may be partly rewound, so it opens only once the restore is run again.
pub(crate) fn check_no_interrupted_restore(database_path: &Path) -> io::Result<()> {
    let marker = database_path.join(RESTORE_IN_PROGRESS_FILE);
    if marker.exists() {
        return Err(io::Error::other(format!(
            "a state-snapshot restore into {} was interrupted ({} exists); \
             run Db::restore_state_snapshot again",
            database_path.display(),
            marker.display(),
        )));
    }
    Ok(())
}

/// Load the state snapshot from the saved files. It replaces the control
/// region with the saved one and rewinds the database to the saved WAL
/// pointer: the first main-WAL file is truncated there, every later one
/// (which holds only records written after the snapshot) deleted, and the
/// side-WAL directories, empty when the snapshot was taken, removed.
///
/// A snapshot is taken only while the main WAL is within its first file and
/// the side WALs are empty (see `Db::create_state_snapshot`). The restore is
/// refused, before anything is changed, when the first main-WAL file was
/// reclaimed since, when the pointer is not within it, and when an index
/// file the saved control region needs was deleted since (the index WAL
/// deletes files no stored control region references).
///
/// The saved control region replaces the database's by rename. From before
/// that rename until the rewind is synced, a marker file makes
/// [`check_no_interrupted_restore`] refuse to open the database, so a crash
/// in between leaves a database that does not open until the restore is run
/// again, rather than one with the saved control region and the WAL written
/// since.
pub fn load(
    snapshot_path: PathBuf,
    database_path: PathBuf,
    key_shape: KeyShape,
    config: Arc<Config>,
    metrics: Arc<Metrics>,
) -> DbResult<Arc<Db>> {
    // Load the WAL pointer from file
    let saved_wal_position_path = wal_position_path(snapshot_path.clone());
    let serialized_wal_position = fs::read(&saved_wal_position_path)?;
    let last_wal_position: u64 = bincode::deserialize(&serialized_wal_position)?;
    let saved_control_region_path = control_region_path(snapshot_path);

    let lock = DbLock::acquire(&database_path, config.open_lock_retry_timeout)?;
    let main_layout = config.wal_layout(WalKind::Replay);
    let first_wal_file = file_path(&database_path, &main_layout, 0);
    if !first_wal_file.exists() {
        return Err(unsupported("the first main-WAL file was reclaimed since the snapshot").into());
    }
    if last_wal_position >= main_layout.wal_file_size {
        return Err(unsupported("the snapshot points past the first main-WAL file").into());
    }
    check_index_files(
        &database_path,
        &config.wal_layout(WalKind::Index),
        &saved_control_region_path,
    )?;

    let marker = database_path.join(RESTORE_IN_PROGRESS_FILE);
    fs::File::create(&marker)?.sync_all()?;
    sync_directory(&database_path)?;

    let db_control_region_path = control_region_path(database_path.clone());
    let restored_control_region_path =
        db_control_region_path.with_extension(RESTORED_CONTROL_REGION_EXTENSION);
    fs::copy(&saved_control_region_path, &restored_control_region_path)?;
    fs::File::open(&restored_control_region_path)?.sync_all()?;
    fs::rename(&restored_control_region_path, &db_control_region_path)?;
    sync_directory(&database_path)?;

    // Rewind the WAL to the snapshot. Later main-WAL files go highest first,
    // so the files left are always a prefix.
    let later_files: Vec<u64> = file_numbers(&database_path, &main_layout)?
        .into_iter()
        .rev()
        .filter(|number| *number != 0)
        .collect();
    for number in later_files {
        fs::remove_file(file_path(&database_path, &main_layout, number))?;
    }
    for side_wal_dir in side_wal_dirs(&database_path)? {
        fs::remove_dir_all(side_wal_dir)?;
    }
    {
        let file = fs::OpenOptions::new().write(true).open(&first_wal_file)?;
        file.set_len(last_wal_position)?;
        file.sync_all()?;
    }
    sync_directory(&database_path)?;

    fs::remove_file(&marker)?;
    sync_directory(&database_path)?;
    drop(lock);

    Db::open(&database_path, key_shape, config, metrics)
}

/// Fails unless every index file the control region at
/// `saved_control_region_path` needs exists in `database_path`: each file
/// holding a position it references, and every file from the one holding
/// the highest such position (from the first file when it references none)
/// to the last file present, which the index writer resumes through.
fn check_index_files(
    database_path: &Path,
    layout: &WalLayout,
    saved_control_region_path: &Path,
) -> io::Result<()> {
    let present = file_numbers(database_path, layout)?;
    let referenced: BTreeSet<u64> = ControlRegion::read_index_positions(saved_control_region_path)?
        .into_iter()
        .map(|position| position.offset() / layout.wal_file_size)
        .collect();
    let resume_from = referenced.last().copied().unwrap_or(0);
    let resumed_through = present.last().copied().unwrap_or(0).max(resume_from);
    let missing = referenced
        .iter()
        .copied()
        .chain(resume_from..=resumed_through)
        .find(|number| !present.contains(number));
    match missing {
        Some(number) => Err(unsupported(&format!(
            "index file {} the snapshot needs was deleted since",
            file_path(database_path, layout, number).display()
        ))),
        None => Ok(()),
    }
}

/// The numbers of the files of the WAL `layout` describes in `dir`.
fn file_numbers(dir: &Path, layout: &WalLayout) -> io::Result<BTreeSet<u64>> {
    let prefix = format!("{}_", layout.kind.name());
    let mut numbers = BTreeSet::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(number) = name
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
        {
            numbers.insert(number);
        }
    }
    Ok(numbers)
}

/// The path of file `number` of the WAL `layout` describes in `dir`.
fn file_path(dir: &Path, layout: &WalLayout, number: u64) -> PathBuf {
    layout.wal_file_name(dir, layout.locate_file(number * layout.wal_file_size))
}

/// The side-WAL directories (`gen0001`, ...) in `database_path`.
fn side_wal_dirs(database_path: &Path) -> io::Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    for entry in fs::read_dir(database_path)? {
        let entry = entry?;
        let is_side_wal_dir = entry.file_name().to_str().is_some_and(|name| {
            name.strip_prefix("gen").is_some_and(|digits| {
                digits.len() == 4 && digits.bytes().all(|b| b.is_ascii_digit())
            })
        });
        if is_side_wal_dir && entry.file_type()?.is_dir() {
            dirs.push(entry.path());
        }
    }
    Ok(dirs)
}

/// Syncs `dir`, which makes the creations, renames and deletions of its
/// entries durable.
fn sync_directory(dir: &Path) -> io::Result<()> {
    fs::File::open(dir)?.sync_all()
}
