use crate::config::Config;
use crate::db::{CONTROL_REGION_FILE, Db, DbResult};
use crate::key_shape::KeyShape;
use crate::metrics::Metrics;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The first file of the main WAL, the one a restore truncates.
const FIRST_WAL_FILE: &str = "wal_0000000000000000";

/// The error a state snapshot or a restore that cannot work returns.
pub(crate) fn unsupported(why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        format!("state snapshot not supported: {why}"),
    )
}

/// The name of the control region file in the saved snapshot path
const WAL_POSITION_FILE: &str = "ptr";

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

/// Load the state snapshot from the saved files. It copies the control region
/// back to the source path and loads the WAL pointer from the saved file, then
/// rewinds the main WAL to it: the first WAL file is truncated there and every
/// later one, which holds only records written after the snapshot, deleted.
///
/// A snapshot is taken only while the main WAL is within its first file (see
/// `Db::create_state_snapshot`). When that file is gone since (relocation
/// reclaimed it), the restore is refused before the control region is
/// replaced, so the database is left as it was.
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

    let first_wal_file = database_path.join(FIRST_WAL_FILE);
    if !first_wal_file.exists() {
        return Err(unsupported("the first main-WAL file was reclaimed since the snapshot").into());
    }
    if last_wal_position > config.wal_file_size {
        return Err(unsupported("the snapshot points past the first main-WAL file").into());
    }

    // Copy back the control region
    let saved_control_region_path = control_region_path(snapshot_path);
    let db_control_region_path = control_region_path(database_path.clone());
    fs::copy(&saved_control_region_path, &db_control_region_path)?;

    // Rewind the main WAL to the snapshot.
    for entry in fs::read_dir(&database_path)? {
        let path = entry?.path();
        let is_later_wal_file = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("wal_") && name != FIRST_WAL_FILE);
        if is_later_wal_file {
            fs::remove_file(&path)?;
        }
    }
    {
        let file = fs::OpenOptions::new().write(true).open(&first_wal_file)?;
        file.set_len(last_wal_position)?;
    }

    Db::open(&database_path, key_shape, config, metrics)
}
