use std::{
    any::Any,
    collections::{HashMap, HashSet, VecDeque},
    fs::File,
    ops::Range,
    panic::{AssertUnwindSafe, catch_unwind},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, anyhow, bail};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal32Array, Decimal64Array, Decimal128Array, DurationMicrosecondArray,
    DurationMillisecondArray, DurationNanosecondArray, DurationSecondArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, RecordBatchOptions, StringArray, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use arrow_select::{concat::concat_batches, filter::filter_record_batch};
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{
        ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
        RowSelector,
    },
};
use parquet::file::{metadata::ParquetMetaData, statistics::Statistics};

use crate::{
    AggregateExpr, AggregateFunction, AggregateSpec, DataPage, DatasetMetadata, GroupBudget,
    MAX_QUANTILE_VALUES, PageCache, PageCacheLimits, PageCacheStats, PageKey, Projection,
    RowGroupInfo, RowWindow, SortBudget, SortSpec,
    change::{FileChanged, FileStamp, FolderStamp},
    convert::{self, ConvertedFile, FileFormat, ImportOptions, ImportReport},
    dataset::{
        self, MAX_DATASET_METADATA_BYTES, PartitionColumn, constant_array, partition_statistics,
    },
    deletion_vector::{DeletedRows, MAX_DELETED_ROWS_BYTES},
    delta::Shape,
    filter::FilterExpr,
    metadata::ColumnStatistics,
    page::PAGE_LEN,
    page_prune,
    remote::{self, RemoteObject, RemoteReader, redact},
    sort::validate_sort_keys,
    spill::{RunWriter, SortKeys, SortMerge, TempFolder},
    statistics::{leaf_columns, metadata_statistics},
    types::{
        is_comparable, is_decimal, is_float, is_signed_integer, is_summable, is_unsigned_integer,
    },
};

mod find;
mod group;
mod open;
mod read;
mod scan;
mod sorted;
#[cfg(test)]
mod tests;

pub use find::FIND_WINDOW_ROWS;
pub(crate) use group::{
    Accumulator, DECIMAL128_LIMIT, Scalar, aggregate_output_type, build_array, decimal_divisor,
    scalar_at, scalar_compare,
};
pub use group::{PartialAggregate, aggregate_output_schema, check_aggregate};
pub(crate) use read::GuardedReader;
pub use scan::{FilteredWindow, ScanCursor};
pub use sorted::{SortOutput, check_sort};

const BATCH_SIZE: usize = 4096;

pub(crate) fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("decoder panicked")
}

/// Where a Parquet file's bytes are.
#[derive(Clone, Debug)]
enum Location {
    Local(PathBuf),
    /// Read with HTTP range requests (ADR 0008).
    Remote(Arc<RemoteObject>),
}

impl Location {
    /// The file's path or URL, for messages (a URL without its query string).
    fn describe(&self) -> String {
        match self {
            Self::Local(path) => path.display().to_string(),
            Self::Remote(object) => redact(object.url()).to_owned(),
        }
    }

    fn open(&self) -> Result<Handle> {
        match self {
            Self::Local(path) => Ok(Handle::Local(
                File::open(path).with_context(|| format!("open {}", path.display()))?,
            )),
            Self::Remote(object) => Ok(Handle::Remote(RemoteReader(Arc::clone(object)))),
        }
    }
}

/// An open file or remote object, read by the `parquet` crate.
enum Handle {
    Local(File),
    Remote(RemoteReader),
}

impl parquet::file::reader::Length for Handle {
    fn len(&self) -> u64 {
        match self {
            Self::Local(file) => file.len(),
            Self::Remote(remote) => remote.len(),
        }
    }
}

impl parquet::file::reader::ChunkReader for Handle {
    type T = Box<dyn std::io::Read + Send>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(match self {
            Self::Local(file) => Box::new(file.get_read(start)?),
            Self::Remote(remote) => Box::new(remote.get_read(start)?),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        match self {
            Self::Local(file) => file.get_bytes(start, length),
            Self::Remote(remote) => remote.get_bytes(start, length),
        }
    }
}

/// Size and times of the file, folder or remote object a source was opened from.
#[derive(Clone, Debug)]
pub struct FileInfo {
    pub len: u64,
    pub created: Option<std::time::SystemTime>,
    pub modified: Option<std::time::SystemTime>,
    pub is_dir: bool,
}

impl From<std::fs::Metadata> for FileInfo {
    fn from(metadata: std::fs::Metadata) -> Self {
        Self {
            len: metadata.len(),
            created: metadata.created().ok(),
            modified: metadata.modified().ok(),
            is_dir: metadata.is_dir(),
        }
    }
}

/// One Parquet file of a source: the only file, or one file of a folder dataset.
struct SourceFile {
    location: Location,
    bytes: u64,
    /// A local file's size and time when its footer was read; reads check it.
    stamp: Option<FileStamp>,
    metadata: Arc<ParquetMetaData>,
    arrow_metadata: ArrowReaderMetadata,
    /// For each of the source's file columns, this file's top-level column
    /// holding it; `None` when the file lacks it, so its rows read as null
    /// (ADR 0019).
    columns: Vec<Option<usize>>,
    /// For each of the source's file columns, how this file's array becomes the
    /// one a Delta table's log describes (ADR 0040), when it must change.
    shapes: Vec<Option<Shape>>,
    /// For each of the source's file columns, the Parquet leaf column whose
    /// statistics, page index and bloom filter describe it; `None` when nested,
    /// missing, or stored as another type than the source's.
    leaf_columns: Vec<Option<usize>>,
    /// Source-wide index of this file's first row group.
    first_row_group: usize,
    /// This file's value of each partition column.
    partition_values: Vec<Option<String>>,
    /// Per row group of this file, statistics of each partition column.
    partition_statistics: Vec<Vec<Statistics>>,
    deletions: Option<Deletions>,
}

/// The rows of a file that its Delta table no longer holds (ADR 0039). They are
/// left out below everything else: a source's rows, and its row groups' counts,
/// are the live ones. Only [`SourceFile::selection`] and [`SourceFile::live_row`]
/// know how the two numberings fit.
struct Deletions {
    rows: DeletedRows,
    /// The file's row that each row group starts at.
    group_starts: Vec<u64>,
}

/// A Parquet file, or a folder of Parquet files read as one table (ADR 0006).
///
/// Row groups are numbered across all files, in file order; columns are the files'
/// columns followed by the partition columns, taken from `key=value` folder names or
/// a Delta table's log.
pub struct ParquetSource {
    path: PathBuf,
    file_info: FileInfo,
    compression: String,
    dataset_metadata: DatasetMetadata,
    files: Vec<SourceFile>,
    /// For each row group: its file and its index within that file.
    row_group_files: Vec<(usize, usize)>,
    /// Columns stored in the files; partition columns come after them.
    file_columns: usize,
    partition_columns: Vec<PartitionColumn>,
    cache: Mutex<PageCache>,
    /// `(row group, leaf column)` chunks whose dictionary page header passed
    /// [`ParquetSource::check_dictionary_pages`].
    checked_dictionaries: Mutex<HashSet<(usize, usize)>>,
    /// The format of the file opened; not Parquet when it was converted.
    format: FileFormat,
    /// The temporary Parquet copy of a CSV, JSON or Arrow file (ADR 0007),
    /// deleted with the source.
    converted: Option<ConvertedFile>,
    /// A temporary file this source reads, deleted with it: a remote Parquet
    /// file downloaded because its server doesn't answer range requests
    /// (ADR 0008), or a table prepared for a join or subquery (ADR 0009).
    temporary: Option<TempFolder>,
    /// What [`ParquetSource::check_changed`] compares with the disk.
    watch: Watch,
    /// The version read of a Delta table (ADR 0038).
    delta_version: Option<u64>,
}

/// What a source checks to notice that it changed on disk (ADR 0018).
#[derive(Debug)]
enum Watch {
    /// Nothing: a remote object, or a temporary table PAVI wrote itself.
    Nothing,
    /// Parquet files read in place: each file's stamp, and the folders searched
    /// (of a Delta table, its log's folder: other files there aren't in the table).
    Files(Vec<FolderStamp>),
    /// A CSV, JSON or Arrow file read into a temporary copy: the original.
    Original(FileStamp),
}

impl SourceFile {
    /// Opens the file for a read, refusing one that changed since the footer was read.
    fn open(&self) -> Result<Handle> {
        let handle = self.location.open()?;
        if let (Handle::Local(file), Some(stamp), Location::Local(path)) =
            (&handle, &self.stamp, &self.location)
        {
            let now = file
                .metadata()
                .with_context(|| format!("read the size of {}", path.display()))?;
            if FileStamp::of(&now) != *stamp {
                return Err(FileChanged::modified(path).into());
            }
        }
        Ok(handle)
    }
}

impl ParquetSource {
    /// The file or folder this source was opened from.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// `true` when this source is a folder of files.
    pub fn is_folder(&self) -> bool {
        self.file_info.is_dir
    }

    /// Whether the file or folder this source was opened from changed on disk
    /// since then (ADR 0018): `Some` says what changed. A local Parquet file is
    /// compared by size and modification time; a folder also by the times of the
    /// folders searched, which change when a file is added, removed or renamed;
    /// a CSV, JSON or Arrow file by the original's size and time. Remote objects
    /// and temporary tables are not checked. Looks at the disk (one `stat` per
    /// file and folder), so call it on a worker; `cancelled` is checked between files.
    pub fn check_changed(&self, cancelled: &dyn Fn() -> bool) -> Result<Option<FileChanged>> {
        match &self.watch {
            Watch::Nothing => Ok(None),
            Watch::Original(stamp) => Ok(stamp.check(&self.path)),
            Watch::Files(folders) => {
                for file in &self.files {
                    if cancelled() {
                        return Err(Cancelled.into());
                    }
                    if let (Location::Local(path), Some(stamp)) = (&file.location, &file.stamp)
                        && let Some(change) = stamp.check(path)
                    {
                        return Ok(Some(change));
                    }
                }
                for folder in folders {
                    if cancelled() {
                        return Err(Cancelled.into());
                    }
                    if let Some(change) = folder.check() {
                        return Ok(Some(change));
                    }
                }
                Ok(None)
            }
        }
    }

    /// The version of the Delta table this source reads (ADR 0038); `None` for
    /// anything else.
    pub fn delta_version(&self) -> Option<u64> {
        self.delta_version
    }

    /// Rows its files still store but its Delta table deleted (ADR 0039). They are
    /// in no count and no read.
    pub fn deleted_rows(&self) -> u64 {
        self.files
            .iter()
            .filter_map(|file| file.deletions.as_ref())
            .map(|deletions| deletions.rows.len())
            .sum()
    }

    /// How many Parquet files the source reads.
    pub fn file_count(&self) -> usize {
        self.files.len()
    }

    /// Size of the file opened, or of all the Parquet files of a folder together.
    pub fn total_bytes(&self) -> u64 {
        if self.converted.is_some() {
            return self.file_info.len;
        }
        self.files.iter().map(|file| file.bytes).sum()
    }

    /// The format of the file opened. Not Parquet means it was read into a
    /// temporary Parquet file.
    pub fn format(&self) -> FileFormat {
        self.format
    }

    /// How a CSV or JSON file was read (ADR 0020): its options with every
    /// guess resolved, and the columns retyped after a late value. `None` for
    /// Parquet and Arrow.
    pub fn import_report(&self) -> Option<&ImportReport> {
        self.converted
            .as_ref()
            .and_then(|converted| converted.report.as_ref())
    }

    /// Whether a remote file was downloaded rather than read with range requests.
    #[cfg(test)]
    pub(crate) fn is_downloaded(&self) -> bool {
        self.temporary.is_some()
    }

    /// Where the temporary Parquet copy of a converted file is.
    #[cfg(test)]
    pub(crate) fn converted_path(&self) -> Option<&Path> {
        self.converted
            .as_ref()
            .map(|converted| converted.path.as_path())
    }

    /// Names of the columns made from `key=value` folders, in column order.
    pub fn partition_column_names(&self) -> Vec<&str> {
        self.partition_columns
            .iter()
            .map(|column| column.name.as_str())
            .collect()
    }

    /// The file holding source row group `row_group`, and its index in that file.
    fn locate(&self, row_group: usize) -> Result<(&SourceFile, usize)> {
        let (file, local) = self
            .row_group_files
            .get(row_group)
            .copied()
            .ok_or_else(|| anyhow!("row group {row_group} out of range"))?;
        let file = self
            .files
            .get(file)
            .ok_or_else(|| anyhow!("file {file} out of range"))?;
        Ok((file, local))
    }

    pub fn metadata(&self) -> &DatasetMetadata {
        &self.dataset_metadata
    }

    pub fn file_info(&self) -> &FileInfo {
        &self.file_info
    }

    pub fn compression(&self) -> &str {
        &self.compression
    }

    pub fn schema(&self) -> Arc<Schema> {
        self.dataset_metadata.schema.clone()
    }

    pub fn row_count(&self) -> u64 {
        self.dataset_metadata.row_count
    }

    pub fn column_count(&self) -> usize {
        self.dataset_metadata.column_count
    }

    pub fn row_groups(&self) -> &[RowGroupInfo] {
        &self.dataset_metadata.row_groups
    }

    pub fn set_cache_limits(&self, limits: PageCacheLimits) -> Result<()> {
        *self
            .cache
            .lock()
            .map_err(|_| anyhow!("page cache lock poisoned"))? = PageCache::new(limits);
        Ok(())
    }

    pub fn cache_stats(&self) -> Result<PageCacheStats> {
        Ok(self
            .cache
            .lock()
            .map_err(|_| anyhow!("page cache lock poisoned"))?
            .stats())
    }
}

/// The error a long read returns when its `checkpoint` callback asks it to end early.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cancelled;

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("read cancelled")
    }
}

impl std::error::Error for Cancelled {}

fn projected_position(projection: &Projection, column: usize, purpose: &str) -> Result<usize> {
    projection
        .as_slice()
        .iter()
        .position(|projected| *projected == column)
        .ok_or_else(|| anyhow!("{purpose} column {column} was not projected"))
}
