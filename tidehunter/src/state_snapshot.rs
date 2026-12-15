use crate::config::Config;
use crate::control::ControlRegion;
use crate::crc::CrcFrame;
use crate::db::{CONTROL_REGION_FILE, Db, DbResult};
use crate::key_shape::KeyShape;
use crate::lock::DbLock;
use crate::metrics::Metrics;
use crate::relocation::watermark::RELOCATION_FILE;
use crate::wal::layout::{WalKind, WalLayout};
use crate::wal::position::WalFileId;
use crc32fast::Hasher;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The error a state snapshot or a restore that cannot work returns.
pub(crate) fn unsupported(why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("state snapshot not supported: {why}"),
    )
}

/// The name of the WAL pointer file in the saved snapshot path
const WAL_POSITION_FILE: &str = "ptr";

/// The name of the file holding the snapshot's [`SnapshotCheck`] in the
/// saved snapshot path.
const CHECK_FILE: &str = "check";

/// The file a restore keeps in the database directory from before it
/// replaces the control region until the database is rewound to the
/// snapshot. [`check_no_interrupted_restore`] refuses to open a database
/// that has it.
pub(crate) const RESTORE_IN_PROGRESS_FILE: &str = "restore_in_progress";

/// The extension of the files a restore writes the saved control region and
/// key-space registry to before renaming them over the database's.
const RESTORED_FILE_EXTENSION: &str = "restore";

/// Return the path to the control region file in the specified directory.
fn control_region_path(dir: PathBuf) -> PathBuf {
    dir.join(CONTROL_REGION_FILE)
}

/// Return the path to the WAL pointer file in the specified directory.
fn wal_position_path(dir: PathBuf) -> PathBuf {
    dir.join(WAL_POSITION_FILE)
}

/// A state snapshot taken but not written yet: the control region, the
/// key-space registry, the WAL pointer and the parts of the
/// [`SnapshotCheck`] that can change once the control-region lock is
/// released.
pub(crate) struct PendingSnapshot {
    control_region: Vec<u8>,
    registry: Vec<u8>,
    wal_position: u64,
    index_checksum: u32,
    first_wal_file: File,
}

impl PendingSnapshot {
    /// Reads the control region stored at `control_region_path`, the
    /// key-space registry next to it and the frame headers of the index
    /// blobs the control region references, and opens the first main-WAL
    /// file. The caller holds the control-region lock, so neither the
    /// control region nor those blobs change meanwhile, and has made the
    /// main WAL durable up to `wal_position`.
    pub(crate) fn capture(
        control_region_path: &Path,
        config: &Config,
        wal_position: u64,
    ) -> io::Result<Self> {
        let database_path = directory_of(control_region_path);
        let control_region = fs::read(control_region_path)?;
        let registry = fs::read(Db::shape_v2_file_path(database_path))?;
        let index_checksum = index_checksum(database_path, config, &control_region)?;
        let first_wal_file = File::open(file_path(
            database_path,
            &config.wal_layout(WalKind::Replay),
            0,
        ))?;
        Ok(Self {
            control_region,
            registry,
            wal_position,
            index_checksum,
            first_wal_file,
        })
    }

    /// Writes the snapshot to `destination_path`: the control region, the
    /// key-space registry, the WAL pointer and the [`SnapshotCheck`], each
    /// file synced, and then the directory. Hashes the first main-WAL file up to the pointer, which
    /// runs without the control-region lock: the bytes below the pointer do
    /// not change while the database is open, and the file was opened
    /// before the lock was released, so a deletion since does not matter.
    pub(crate) fn save(self, destination_path: PathBuf) -> io::Result<()> {
        let check = SnapshotCheck {
            wal: wal_checksum(self.first_wal_file, self.wal_position)?,
            index: self.index_checksum,
        };
        write_synced(
            &control_region_path(destination_path.clone()),
            &self.control_region,
        )?;
        write_synced(&Db::shape_v2_file_path(&destination_path), &self.registry)?;
        write_synced(
            &wal_position_path(destination_path.clone()),
            &bincode::serialize(&self.wal_position).expect("Wal position should be serializable"),
        )?;
        write_synced(&destination_path.join(CHECK_FILE), &check.to_bytes())?;
        sync_directory(&destination_path)
    }
}

/// Checksums of the database bytes a state snapshot depends on, taken with
/// the snapshot and compared by a restore. Both can change after the
/// snapshot while every file is still there: the index writer reopens past
/// the highest blob the current control region references and writes over
/// the blobs above it, which an earlier snapshot may reference, and a
/// restore of another snapshot truncates the first main-WAL file below this
/// snapshot's pointer, so later writes land where its records were.
#[derive(Debug, PartialEq, Eq)]
struct SnapshotCheck {
    /// CRC32 of the first main-WAL file up to the snapshot's WAL pointer.
    wal: u32,
    /// CRC32 of the offset and frame header of every index blob the saved
    /// control region references, in the order it lists them. A frame
    /// header holds the frame's length and payload CRC, so another blob
    /// written there changes it.
    index: u32,
}

impl SnapshotCheck {
    const LENGTH: usize = 8;

    /// The check of a snapshot of the database at `database_path` made of
    /// the control region `control_region` and the WAL pointer
    /// `wal_position`.
    fn compute(
        database_path: &Path,
        config: &Config,
        control_region: &[u8],
        wal_position: u64,
    ) -> io::Result<Self> {
        let first_wal_file = File::open(file_path(
            database_path,
            &config.wal_layout(WalKind::Replay),
            0,
        ))?;
        Ok(Self {
            wal: wal_checksum(first_wal_file, wal_position)?,
            index: index_checksum(database_path, config, control_region)?,
        })
    }

    fn to_bytes(&self) -> [u8; Self::LENGTH] {
        let mut bytes = [0u8; Self::LENGTH];
        bytes[..4].copy_from_slice(&self.wal.to_le_bytes());
        bytes[4..].copy_from_slice(&self.index.to_le_bytes());
        bytes
    }

    fn from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let bytes: [u8; Self::LENGTH] = bytes.try_into().map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("a snapshot check file holds {} bytes", bytes.len()),
            )
        })?;
        Ok(Self {
            wal: u32::from_le_bytes(bytes[..4].try_into().unwrap()),
            index: u32::from_le_bytes(bytes[4..].try_into().unwrap()),
        })
    }
}

/// [`SnapshotCheck::wal`] of the first main-WAL file, `first_wal_file`, up
/// to the WAL pointer `wal_position`.
fn wal_checksum(first_wal_file: File, wal_position: u64) -> io::Result<u32> {
    let mut hasher = Hasher::new();
    let mut prefix = first_wal_file.take(wal_position);
    let mut buffer = vec![0u8; 1 << 20];
    let mut read = 0;
    loop {
        let n = prefix.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        read += n as u64;
    }
    if read != wal_position {
        return Err(unsupported(
            "the first main-WAL file ends before the snapshot's WAL pointer",
        ));
    }
    Ok(hasher.finalize())
}

/// [`SnapshotCheck::index`] of the index blobs the control region
/// `control_region` references, in the database at `database_path`.
fn index_checksum(database_path: &Path, config: &Config, control_region: &[u8]) -> io::Result<u32> {
    let index_layout = config.wal_layout(WalKind::Index);
    let mut hasher = Hasher::new();
    let mut header = [0u8; CrcFrame::CRC_HEADER_LENGTH];
    let mut open: Option<(WalFileId, File)> = None;
    for position in ControlRegion::index_positions(control_region)? {
        let file_id = index_layout.locate_file(position.offset());
        let file = match &mut open {
            Some((open_id, file)) if *open_id == file_id => file,
            _ => {
                let file = File::open(index_layout.wal_file_name(database_path, file_id))?;
                &mut open.insert((file_id, file)).1
            }
        };
        file.seek(SeekFrom::Start(
            position.offset() - index_layout.file_start(file_id),
        ))?;
        file.read_exact(&mut header)?;
        hasher.update(&position.offset().to_le_bytes());
        hasher.update(&header);
    }
    Ok(hasher.finalize())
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
/// region and the key-space registry with the saved ones and rewinds the
/// database to the saved WAL pointer: the first main-WAL file is truncated
/// there, every later one (which holds only records written after the
/// snapshot) deleted, the side-WAL directories, empty when the snapshot was
/// taken, removed, and the cursor of an index-based relocation run, which
/// counts on the WAL and control region as they were, deleted.
///
/// A snapshot is taken only while the main WAL is within its first file and
/// the side WALs are empty (see `Db::create_state_snapshot`). The restore is
/// refused when the first main-WAL file was reclaimed since, when the
/// pointer is not within it, when an index file the saved control region
/// needs was deleted since (the index WAL deletes files no stored control
/// region references), and when the bytes the snapshot depends on changed
/// since (see [`SnapshotCheck`]). A refusal changes nothing.
///
/// The saved control region replaces the database's by rename. From before
/// that rename until the rewind is synced, a marker file makes
/// [`check_no_interrupted_restore`] refuse to open the database, so a crash
/// in between leaves a database that does not open until the restore is run
/// again, rather than one with the saved control region and the WAL written
/// since. An error before the rename takes the marker back, unless an
/// earlier restore left it, so the database opens as before. The database
/// lock is held from the checks until the restored database is open.
pub fn load(
    snapshot_path: PathBuf,
    database_path: PathBuf,
    key_shape: KeyShape,
    config: Arc<Config>,
    metrics: Arc<Metrics>,
) -> DbResult<Arc<Db>> {
    // Load the WAL pointer from file
    let serialized_wal_position = fs::read(wal_position_path(snapshot_path.clone()))?;
    let last_wal_position: u64 = bincode::deserialize(&serialized_wal_position)?;
    let saved_control_region = fs::read(control_region_path(snapshot_path.clone()))?;
    let saved_check = read_saved(&snapshot_path.join(CHECK_FILE), "check file")?;
    let saved_check = SnapshotCheck::from_bytes(&saved_check)?;
    let saved_registry = read_saved(
        &Db::shape_v2_file_path(&snapshot_path),
        "key-space registry",
    )?;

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
        &saved_control_region,
    )?;
    let check = SnapshotCheck::compute(
        &database_path,
        &config,
        &saved_control_region,
        last_wal_position,
    )?;
    if check.wal != saved_check.wal {
        return Err(unsupported(
            "the first main-WAL file changed below the snapshot's WAL pointer since",
        )
        .into());
    }
    if check.index != saved_check.index {
        return Err(
            unsupported("an index blob the snapshot references was overwritten since").into(),
        );
    }

    let marker = database_path.join(RESTORE_IN_PROGRESS_FILE);
    let interrupted = marker.exists();
    let db_control_region_path = control_region_path(database_path.clone());
    let restored_control_region_path =
        db_control_region_path.with_extension(RESTORED_FILE_EXTENSION);
    if let Err(err) = install_control_region(
        &database_path,
        &marker,
        &saved_control_region,
        &restored_control_region_path,
        &db_control_region_path,
    ) {
        // The rename did not happen, so this restore changed nothing yet.
        let _: io::Result<()> = remove_if_present(&restored_control_region_path);
        if !interrupted {
            let _: io::Result<()> = remove_if_present(&marker);
        }
        let _: io::Result<()> = sync_directory(&database_path);
        return Err(err.into());
    }
    sync_directory(&database_path)?;

    // A key space destroyed since the snapshot has data in the saved
    // control region, which the registry's tombstone would hide.
    let registry_path = Db::shape_v2_file_path(&database_path);
    let restored_registry_path = registry_path.with_extension(RESTORED_FILE_EXTENSION);
    remove_if_present(&restored_registry_path)?;
    write_synced(&restored_registry_path, &saved_registry)?;
    fs::rename(&restored_registry_path, &registry_path)?;
    // Rewind the WAL to the snapshot. Later main-WAL files go highest first,
    // so the files left are always a prefix.
    for (_, path) in wal_files(&database_path, &main_layout)?
        .into_iter()
        .rev()
        .filter(|(number, _)| *number != 0)
    {
        fs::remove_file(path)?;
    }
    for side_wal_dir in side_wal_dirs(&database_path)? {
        fs::remove_dir_all(side_wal_dir)?;
    }
    {
        let file = OpenOptions::new().write(true).open(&first_wal_file)?;
        file.set_len(last_wal_position)?;
        file.sync_all()?;
    }
    remove_if_present(&database_path.join(RELOCATION_FILE))?;
    sync_directory(&database_path)?;

    fs::remove_file(&marker)?;
    sync_directory(&database_path)?;

    Db::open_locked(&database_path, lock, key_shape, config, metrics)
}

/// Reads the file at `path` of a saved snapshot, its `what`; a snapshot
/// without it is unsupported.
fn read_saved(path: &Path, what: &str) -> io::Result<Vec<u8>> {
    match fs::read(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            Err(unsupported(&format!("the snapshot has no {what}")))
        }
        result => result,
    }
}

/// Fails unless every index file the control region `saved_control_region`
/// needs exists in `database_path`: each file holding a position it
/// references, and every file from the one holding the highest such
/// position (from the first file when it references none) to the last file
/// present, which the index writer resumes through.
fn check_index_files(
    database_path: &Path,
    layout: &WalLayout,
    saved_control_region: &[u8],
) -> io::Result<()> {
    let present = wal_files(database_path, layout)?;
    let referenced: BTreeSet<u64> = ControlRegion::index_positions(saved_control_region)?
        .into_iter()
        .map(|position| position.offset() / layout.wal_file_size)
        .collect();
    let resume_from = referenced.last().copied().unwrap_or(0);
    let resumed_through = present
        .last_key_value()
        .map_or(0, |(number, _)| *number)
        .max(resume_from);
    let missing = referenced
        .iter()
        .copied()
        .chain(resume_from..=resumed_through)
        .find(|number| !present.contains_key(number));
    match missing {
        Some(number) => Err(unsupported(&format!(
            "index file {} the snapshot needs was deleted since",
            file_path(database_path, layout, number).display()
        ))),
        None => Ok(()),
    }
}

/// The files of the WAL `layout` describes in `dir`, by number: each regular
/// file named as the WAL names its file of that number (`wal_` or `index_`
/// and 16 lowercase hex digits) whose start offset fits in a `u64`.
fn wal_files(dir: &Path, layout: &WalLayout) -> io::Result<BTreeMap<u64, PathBuf>> {
    let prefix = format!("{}_", layout.kind.name());
    let mut files = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let number = entry
            .file_name()
            .to_str()
            .and_then(|name| name.strip_prefix(&prefix))
            .filter(|hex| {
                hex.len() == 16
                    && hex
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .filter(|number| number.checked_mul(layout.wal_file_size).is_some());
        if let Some(number) = number
            && entry.file_type()?.is_file()
        {
            files.insert(number, entry.path());
        }
    }
    Ok(files)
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

/// Creates the restore marker, then writes the saved control region next
/// to the database's and renames it over it. A file left at
/// `restored_control_region_path` by an interrupted restore is replaced,
/// whatever its permissions.
fn install_control_region(
    database_path: &Path,
    marker: &Path,
    saved_control_region: &[u8],
    restored_control_region_path: &Path,
    db_control_region_path: &Path,
) -> io::Result<()> {
    File::create(marker)?.sync_all()?;
    sync_directory(database_path)?;
    remove_if_present(restored_control_region_path)?;
    write_synced(restored_control_region_path, saved_control_region)?;
    fs::rename(restored_control_region_path, db_control_region_path)
}

/// Writes `bytes` to a new file at `path` and syncs it.
fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Removes the file at `path`, if there is one.
fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// The directory holding `path`.
fn directory_of(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Syncs `dir`, which makes the creations, renames and deletions of its
/// entries durable.
fn sync_directory(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
