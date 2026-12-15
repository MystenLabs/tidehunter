use super::CellReference;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions, rename};
use std::io::{self, Error, Read, Write};
use std::path::{Path, PathBuf};

pub const RELOCATION_FILE: &str = "rel";

/// The progress of an index-based relocation run.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct WatermarkData {
    /// The cell a resumed run starts at; `None` once a run completed. Saved
    /// only after a control region listing the copies of every cell before
    /// it was stored.
    pub next_to_process: Option<CellReference>,
    /// The highest main-WAL position of a record the run visited.
    pub highest_wal_position: u64,
    /// The highest main-WAL position the run's garbage collection may reach:
    /// the WAL frontier the run started with, lowered to the lowest record a
    /// `Decision::StopRelocation` left in place. A resumed run keeps it, as
    /// the cells before its cursor were relocated only up to it.
    pub upper_limit: u64,
    pub target_position: Option<u64>,
}

pub struct RelocationWatermarks {
    path: PathBuf,
    pub(crate) data: WatermarkData,
}

impl RelocationWatermarks {
    fn relocation_file_path(path: &Path) -> PathBuf {
        path.join(RELOCATION_FILE)
    }

    pub fn read_or_create(path: &Path) -> Result<Self, Error> {
        let rel_path = Self::relocation_file_path(path);

        let mut file = match File::open(&rel_path) {
            Ok(f) => f,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Ok(Self {
                    path: path.to_path_buf(),
                    data: WatermarkData::default(),
                });
            }
            Err(e) => return Err(e),
        };

        let mut buffer = Vec::new();
        file.read_to_end(&mut buffer)?;

        let data = bincode::deserialize::<WatermarkData>(&buffer).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Failed to deserialize watermark: {e}"),
            )
        })?;

        Ok(Self {
            path: path.to_path_buf(),
            data,
        })
    }

    pub fn save(&self) -> Result<(), io::Error> {
        let target_path = Self::relocation_file_path(&self.path);
        let tmp_path = target_path.with_extension("tmp");

        // Serialize using bincode
        let serialized = bincode::serialize(&self.data).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Failed to serialize watermark: {e}"),
            )
        })?;

        // Write atomically
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        file.write_all(&serialized)?;
        file.sync_all()?;
        drop(file);
        rename(&tmp_path, &target_path)?;

        Ok(())
    }

    pub fn set(
        &mut self,
        next_to_process: Option<CellReference>,
        highest_wal_position: u64,
        upper_limit: u64,
        target_position: Option<u64>,
    ) {
        self.data = WatermarkData {
            next_to_process,
            highest_wal_position,
            upper_limit,
            target_position,
        };
    }

    pub fn gc_watermark(&self) -> u64 {
        let mut watermark = std::cmp::min(self.data.highest_wal_position, self.data.upper_limit);
        if let Some(target) = self.data.target_position {
            watermark = std::cmp::min(watermark, target);
        }
        watermark
    }
}
