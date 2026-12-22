//! Opening a source: local and remote Parquet files, folder datasets and
//! converted CSV, JSON, Arrow and Excel files.

use super::*;
use crate::delta::{self, FileView, TableColumns};

/// Loads the footer and the Arrow schema.
///
/// Writers may embed an Arrow schema (`ARROW:schema`) as a hint for exact Arrow types.
/// The hint is optional: if it is corrupt, load again without it and derive the schema
/// from the Parquet schema alone, so the file still opens. If that fails too, report the
/// original error. (Before arrow-rs 60, corrupt hints panicked; found by the `parquet_file`
/// fuzz target.)
fn load_arrow_metadata(file: &Handle) -> Result<ArrowReaderMetadata> {
    match ArrowReaderMetadata::load(file, ArrowReaderOptions::new()) {
        Ok(metadata) => Ok(metadata),
        Err(error) => ArrowReaderMetadata::load(
            file,
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )
        .map_err(|_| error.into()),
    }
}

/// Rejects a footer whose row groups cannot hold a real number of rows.
///
/// The `parquet` reader turns each row group's `num_rows` (a signed 64-bit field a file can set
/// to anything) into a `usize` and adds them up, so a negative count wraps and the sum
/// overflows: a panic in debug builds and a wrong total in release builds. (Found by the
/// `parquet_file` fuzz target: row groups of 5, -6 and 2 rows.)
pub(super) fn check_row_counts(metadata: &ParquetMetaData) -> Result<()> {
    let mut total = 0_i64;
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let rows = group.num_rows();
        if rows < 0 {
            bail!("row group {index} claims {rows} rows");
        }
        total = total
            .checked_add(rows)
            .with_context(|| format!("row groups claim more than {} rows", i64::MAX))?;
    }
    Ok(())
}

/// A file whose footer was read, before it becomes a [`SourceFile`].
struct OpenedFile {
    location: Location,
    bytes: u64,
    stamp: Option<FileStamp>,
    arrow_metadata: ArrowReaderMetadata,
    partition_values: Vec<Option<String>>,
    deleted: Option<DeletedRows>,
}

/// Reads one file's footer, and a local file's size and time.
fn open_file(location: Location, name: &Path) -> Result<OpenedFile> {
    use parquet::file::reader::Length;

    let file = location.open()?;
    // From the handle the footer is read through, so they describe the same bytes.
    let stamp = match &file {
        Handle::Local(local) => {
            Some(FileStamp::of(&local.metadata().with_context(|| {
                format!("read the size of {}", name.display())
            })?))
        }
        Handle::Remote(_) => None,
    };
    let bytes = file.len();
    crate::footer::check_footer(&file)
        .with_context(|| format!("read Parquet metadata from {}", name.display()))?;
    let arrow_metadata = load_arrow_metadata(&file)
        .with_context(|| format!("read Parquet metadata from {}", name.display()))?;
    check_row_counts(arrow_metadata.metadata())
        .with_context(|| format!("read Parquet metadata from {}", name.display()))?;
    Ok(OpenedFile {
        location,
        bytes,
        stamp,
        arrow_metadata,
        partition_values: Vec::new(),
        deleted: None,
    })
}

/// The files a folder holds as one table, and what the folder says about them.
struct FolderFiles {
    files: Vec<dataset::FoundFile>,
    partition_columns: Vec<PartitionColumn>,
    /// A Delta table's columns; none for other folders.
    columns: Option<TableColumns>,
    watched: Vec<FolderStamp>,
    delta_version: Option<u64>,
}

impl FolderFiles {
    fn find(path: &Path, cancelled: &dyn Fn() -> bool) -> Result<Self> {
        if delta::is_table(path)? {
            let table = delta::read_table(path, cancelled)?;
            return Ok(Self {
                files: table.files,
                partition_columns: table.partition_columns,
                columns: Some(table.columns),
                watched: vec![table.log],
                delta_version: Some(table.version),
            });
        }
        if let Some(table) = delta::table_above(path) {
            bail!(
                "{} holds only some files of the Delta table {}; open the table and filter it",
                path.display(),
                table.display()
            );
        }
        let listing = dataset::find_files(path, cancelled)?;
        Ok(Self {
            partition_columns: dataset::partition_columns(&listing.files),
            files: listing.files,
            columns: None,
            watched: listing.folders,
            delta_version: None,
        })
    }
}

/// [`dataset::merge_columns`] for the files of a Delta table, whose columns come
/// first and in its order. Also gives each file's [`SourceFile::shapes`].
fn merge_table_columns(
    table: &TableColumns,
    files: &[(String, Schema)],
    opened: &[OpenedFile],
) -> Result<(dataset::MergedColumns, Vec<Vec<Option<Shape>>>)> {
    let views = files
        .iter()
        .zip(opened)
        .map(|((name, schema), file)| {
            table
                .view(schema, file.arrow_metadata.metadata())
                .with_context(|| format!("read {name}"))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut all = Vec::with_capacity(files.len() + 1);
    all.push(("the table's other files".to_owned(), table.schema(&views)));
    for ((name, _), view) in files.iter().zip(&views) {
        all.push((name.clone(), view.schema.clone()));
    }
    let mut merged = dataset::merge_columns(&all)?;
    merged.file_columns.remove(0);
    let mut shapes = Vec::with_capacity(views.len());
    for (columns, view) in merged.file_columns.iter_mut().zip(views) {
        let FileView {
            stored,
            shapes: mut own,
            ..
        } = view;
        let mut file_shapes = Vec::with_capacity(columns.len());
        for column in columns {
            let position = *column;
            file_shapes.push(position.and_then(|at| own.get_mut(at)?.take()));
            *column = position.and_then(|at| stored.get(at).copied());
        }
        shapes.push(file_shapes);
    }
    Ok((merged, shapes))
}

/// Refuses to read a folder as anything but Parquet files.
fn check_folder_format(path: &Path, format: Option<FileFormat>) -> Result<()> {
    if let Some(format) = format.filter(|format| *format != FileFormat::Parquet) {
        bail!(
            "{} is a folder, which is read as Parquet files, not as {}",
            path.display(),
            format.name()
        );
    }
    Ok(())
}

/// Remote downloads go in `<temp>/pavi-download-<pid>-<n>/`.
const DOWNLOAD_PREFIX: &str = "pavi-download-";

impl ParquetSource {
    /// Opens a Parquet file, a CSV, JSON or Arrow file (read into a temporary
    /// Parquet file, ADR 0007), or every Parquet file in a folder as one table; of
    /// a Delta table, the files it holds now (ADR 0038).
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_cancellable(path, &|_| false)
    }

    /// Like [`Self::open`]. `checkpoint` is called with the share of the work done
    /// (0 to 1) between the files of a folder and between the batches of a
    /// conversion; when it returns `true` the open ends with a [`Cancelled`] error.
    pub fn open_cancellable(
        path: impl AsRef<Path>,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        Self::open_with(path.as_ref(), None, &ImportOptions::default(), checkpoint)
    }

    /// Like [`Self::open_cancellable`], but reads a file (local or remote) as
    /// `format` whatever its extension, e.g. a CSV file named `.txt`. A folder
    /// is always read as Parquet files.
    pub fn open_as(
        path: impl AsRef<Path>,
        format: FileFormat,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        Self::open_with(
            path.as_ref(),
            Some(format),
            &ImportOptions::default(),
            checkpoint,
        )
    }

    /// Like [`Self::open_cancellable`], reading a CSV or JSON file with
    /// `options` (ADR 0020), and as `format` when one is given. Options don't
    /// apply to Parquet and Arrow files or folders.
    pub fn open_with_options(
        path: impl AsRef<Path>,
        format: Option<FileFormat>,
        options: &ImportOptions,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        Self::open_with(path.as_ref(), format, options, checkpoint)
    }

    fn open_with(
        path: &Path,
        format: Option<FileFormat>,
        options: &ImportOptions,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        let path = path.to_owned();
        if remote::is_remote(&path) {
            return Self::open_remote(path, format, options, checkpoint);
        }
        let file_info = FileInfo::from(
            std::fs::metadata(&path).with_context(|| format!("open {}", path.display()))?,
        );
        if file_info.is_dir {
            check_folder_format(&path, format)?;
        }
        let format = format.unwrap_or_else(|| FileFormat::from_path(&path));
        if !file_info.is_dir && format != FileFormat::Parquet {
            return Self::open_converted(
                path.clone(),
                &path,
                file_info,
                format,
                options,
                checkpoint,
            );
        }
        if !file_info.is_dir {
            let opened = open_file(Location::Local(path.clone()), &path)?;
            let mut source = Self::from_files(path, file_info, vec![opened], Vec::new(), None)?;
            source.watch = Watch::Files(Vec::new());
            return Ok(source);
        }
        let folder = path.clone();
        Self::open_folder(path, &folder, file_info, checkpoint)
    }

    /// Opens every Parquet file in `root`, a local folder or the URL of a remote
    /// one (ADR 0041), as the table `path`.
    fn open_folder(
        path: PathBuf,
        root: &Path,
        file_info: FileInfo,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        let folder = FolderFiles::find(root, &|| checkpoint(0.0))?;
        let is_remote = remote::is_remote(root);
        let found = folder.files;
        let file_count = found.len().max(1);
        let mut remote_files = if is_remote {
            Some(remote::open_all(&found))
        } else {
            None
        };
        let mut files = Vec::with_capacity(found.len());
        let mut metadata_bytes = 0_usize;
        let mut deleted_bytes_left = MAX_DELETED_ROWS_BYTES;
        for (index, file) in found.into_iter().enumerate() {
            if checkpoint(index as f64 / file_count as f64) {
                return Err(Cancelled.into());
            }
            let location = match remote_files.as_mut().and_then(Iterator::next) {
                Some(object) => Location::Remote(Arc::new(object?)),
                None => Location::Local(file.path.clone()),
            };
            let mut opened = open_file(location, &file.path)?;
            metadata_bytes =
                metadata_bytes.saturating_add(opened.arrow_metadata.metadata().memory_size());
            if metadata_bytes > MAX_DATASET_METADATA_BYTES {
                bail!(
                    "the footers of this folder's files need more than {} MB of memory; \
                     open a smaller folder",
                    MAX_DATASET_METADATA_BYTES / (1024 * 1024)
                );
            }
            if let Some(vector) = &file.deletion_vector {
                let deleted = vector
                    .read(root, &mut deleted_bytes_left)
                    .with_context(|| {
                        format!("read the deletion vector of {}", file.path.display())
                    })?;
                opened.deleted = Some(deleted);
            }
            opened.partition_values = file
                .partitions
                .into_iter()
                .map(|(_, value)| value)
                .collect();
            files.push(opened);
        }
        let mut source = Self::from_files(
            path,
            file_info,
            files,
            folder.partition_columns,
            folder.columns.as_ref(),
        )?;
        source.watch = if is_remote {
            Watch::Nothing
        } else {
            Watch::Files(folder.watched)
        };
        source.delta_version = folder.delta_version;
        Ok(source)
    }

    /// Reads `input` (a CSV, JSON or Arrow file) into a temporary Parquet file
    /// and opens that as `path` (ADR 0007).
    fn open_converted(
        path: PathBuf,
        input: &Path,
        file_info: FileInfo,
        format: FileFormat,
        options: &ImportOptions,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        let converted = convert::convert(input, format, options, checkpoint)
            .with_context(|| format!("open {} as {}", path.display(), format.name()))?;
        let opened = open_file(Location::Local(converted.path.clone()), &path)?;
        // The copy is PAVI's own; the original is what can change. Its size and
        // time are from before it was read, so a change while it was read shows.
        let watch = if remote::is_remote(&path) {
            Watch::Nothing
        } else {
            Watch::Original(FileStamp::new(file_info.len, file_info.modified))
        };
        let mut source = Self::from_files(path, file_info, vec![opened], Vec::new(), None)?;
        source.watch = watch;
        source.compression = format.name().to_string();
        source.format = format;
        source.converted = Some(converted);
        Ok(source)
    }

    /// Opens a Parquet file written in `folder`, which is deleted with the source.
    /// `name` is what the source is called in messages.
    pub(crate) fn open_temporary(file: PathBuf, folder: TempFolder, name: &str) -> Result<Self> {
        let file_info = FileInfo::from(
            std::fs::metadata(&file).with_context(|| format!("open {}", file.display()))?,
        );
        let path = PathBuf::from(name);
        let opened = open_file(Location::Local(file), &path)?;
        let mut source = Self::from_files(path, file_info, vec![opened], Vec::new(), None)?;
        source.temporary = Some(folder);
        Ok(source)
    }

    /// Opens an `https`, `http`, `s3`, `gs` or `az` URL (ADR 0008). A Parquet
    /// object is read with range requests; anything else, or a Parquet object
    /// on a server without range requests, is downloaded first.
    fn open_remote(
        path: PathBuf,
        format: Option<FileFormat>,
        options: &ImportOptions,
        checkpoint: &dyn Fn(f64) -> bool,
    ) -> Result<Self> {
        let url = path
            .to_str()
            .ok_or_else(|| anyhow!("the URL is not valid text"))?
            .to_owned();
        let open_folder = |path: PathBuf, folder: &Path| {
            check_folder_format(&path, format)?;
            let file_info = FileInfo {
                len: 0,
                created: None,
                modified: None,
                is_dir: true,
            };
            Self::open_folder(path, folder, file_info, checkpoint)
        };
        let folder = remote::as_folder(&path);
        if let Some(folder) = folder.as_ref().filter(|_| remote::is_folder(&path)) {
            return open_folder(path, folder);
        }
        let object = match RemoteObject::open(&url) {
            Ok(object) => Arc::new(object),
            // Not an object: maybe a folder, written without the `/` at its end.
            Err(error) => {
                let folder = folder
                    .filter(|_| error.downcast_ref::<remote::Missing>().is_some())
                    .filter(|folder| {
                        remote::list(folder, 1, &|| checkpoint(0.0))
                            .is_ok_and(|objects| !objects.is_empty())
                    });
                return match folder {
                    Some(folder) => open_folder(path, &folder),
                    None => Err(error),
                };
            }
        };
        let file_info = FileInfo {
            len: object.len(),
            created: None,
            modified: object.modified(),
            is_dir: false,
        };
        let format = format.unwrap_or_else(|| FileFormat::from_path(&path));
        if format == FileFormat::Parquet && object.supports_ranges() {
            let opened = open_file(Location::Remote(object), &path)?;
            return Self::from_files(path, file_info, vec![opened], Vec::new(), None);
        }
        let folder = TempFolder::create(DOWNLOAD_PREFIX)?;
        let name = remote::path_part(&path)
            .file_name()
            .map_or_else(|| "download".into(), ToOwned::to_owned);
        let downloaded = folder.path.join(name);
        if format != FileFormat::Parquet {
            // Downloading is the first half of the work, converting the second.
            object
                .download(&downloaded, &|done| checkpoint(done / 2.0))
                .with_context(|| format!("download {}", redact(&url)))?;
            // The download is not needed once it is converted.
            return Self::open_converted(path, &downloaded, file_info, format, options, &|done| {
                checkpoint(0.5 + done / 2.0)
            });
        }
        object
            .download(&downloaded, checkpoint)
            .with_context(|| format!("download {}", redact(&url)))?;
        let opened = open_file(Location::Local(downloaded), &path)?;
        let mut source = Self::from_files(path, file_info, vec![opened], Vec::new(), None)?;
        source.temporary = Some(folder);
        Ok(source)
    }

    /// Builds the source from opened files; a folder's files may have different
    /// columns, merged as ADR 0019 describes. `table` is what a Delta
    /// table's log says of its columns: they come first, in its order, and one
    /// that no file has yet is null in every row.
    fn from_files(
        path: PathBuf,
        file_info: FileInfo,
        opened: Vec<OpenedFile>,
        partition_columns: Vec<PartitionColumn>,
        table: Option<&TableColumns>,
    ) -> Result<Self> {
        let Some(first) = opened.first() else {
            bail!("{} holds no Parquet files", path.display());
        };
        let first_schema = first.arrow_metadata.schema().clone();
        // Columns are read as `types::read_type`: dictionaries as their values,
        // and so on. `reorder_batch` casts each decoded batch to match.
        let own_schemas = opened
            .iter()
            .map(|file| {
                let fields = file
                    .arrow_metadata
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| {
                        let read = crate::types::read_type(field.data_type());
                        field.as_ref().clone().with_data_type(read)
                    })
                    .collect::<Vec<_>>();
                (file.location.describe(), Schema::new(fields))
            })
            .collect::<Vec<_>>();
        // Files of a folder may differ: their columns are merged by name and
        // widened (ADR 0019).
        let (merged, mut shapes) = match table {
            Some(table) => merge_table_columns(table, &own_schemas, &opened)?,
            None => (dataset::merge_columns(&own_schemas)?, Vec::new()),
        };
        let mut fields = merged.fields;
        let file_columns = fields.len();
        // A partition key the files also store as a column (Polars writes both) is
        // read from the files; its folders add no column.
        let keep = partition_columns
            .iter()
            .map(|column| !fields.iter().any(|field| field.name() == &column.name))
            .collect::<Vec<_>>();
        let partition_columns = partition_columns
            .into_iter()
            .zip(&keep)
            .filter_map(|(column, keep)| keep.then_some(column))
            .collect::<Vec<_>>();
        for column in &partition_columns {
            fields.push(Field::new(
                column.name.clone(),
                column.data_type.clone(),
                true,
            ));
        }
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            first_schema.metadata().clone(),
        ));

        let mut codecs = std::collections::BTreeSet::new();
        let mut row_group_counts = Vec::new();
        let mut row_group_files = Vec::new();
        let mut statistics = vec![Vec::new(); schema.fields().len()];
        let mut files = Vec::with_capacity(opened.len());
        for (index, ((opened, columns), (_, own_schema))) in opened
            .into_iter()
            .zip(merged.file_columns)
            .zip(&own_schemas)
            .enumerate()
        {
            let OpenedFile {
                location,
                bytes,
                stamp,
                arrow_metadata,
                partition_values,
                deleted,
            } = opened;
            let partition_values = partition_values
                .into_iter()
                .zip(&keep)
                .filter_map(|(value, keep)| keep.then_some(value))
                .collect::<Vec<_>>();
            let metadata = arrow_metadata.metadata().clone();
            codecs.extend(
                metadata
                    .row_groups()
                    .iter()
                    .flat_map(|group| group.columns())
                    .map(|column| column.compression().to_string()),
            );
            let deletions = deleted
                .map(|rows| Deletions::new(rows, &metadata))
                .transpose()
                .with_context(|| format!("read {}", location.describe()))?;
            // Rows stored in each row group, and those of them that are live.
            let group_rows = (0..metadata.num_row_groups())
                .map(|local| {
                    let stored = u64::try_from(metadata.row_group(local).num_rows()).unwrap_or(0);
                    let deleted = deletions
                        .as_ref()
                        .map_or(0, |deletions| deletions.in_group(local, stored));
                    (stored, stored - deleted)
                })
                .collect::<Vec<_>>();
            let first_row_group = row_group_counts.len();
            let mut partition_stats = Vec::with_capacity(metadata.num_row_groups());
            for (local, &(_, rows)) in group_rows.iter().enumerate() {
                row_group_counts.push(rows);
                row_group_files.push((index, local));
                partition_stats.push(
                    partition_columns
                        .iter()
                        .zip(&partition_values)
                        .map(|(column, value)| {
                            partition_statistics(&column.data_type, value.as_deref(), rows)
                        })
                        .collect(),
                );
                for (offset, value) in partition_values.iter().enumerate() {
                    statistics[file_columns + offset].push(Some(ColumnStatistics {
                        min: value.clone(),
                        max: value.clone(),
                        null_count: Some(if value.is_some() { 0 } else { rows }),
                        distinct_count: Some(u64::from(value.is_some())),
                    }));
                }
            }
            // Statistics are this file's own, shown as its own type; a column the
            // file lacks is null in every row.
            let mut own_statistics = metadata_statistics(&metadata, own_schema);
            for (column, file_column) in columns.iter().enumerate() {
                let column_statistics = match file_column {
                    Some(own) => own_statistics.get_mut(*own).map(std::mem::take),
                    None => None,
                };
                match column_statistics {
                    // With deleted rows, the footer's no longer describe the row
                    // group. They may still prune it: they only say too much.
                    Some(own) => {
                        statistics[column].extend(own.into_iter().zip(&group_rows).map(
                            |(statistics, (stored, live))| statistics.filter(|_| stored == live),
                        ))
                    }
                    None => statistics[column].extend(group_rows.iter().map(|&(_, live)| {
                        Some(ColumnStatistics {
                            min: None,
                            max: None,
                            null_count: Some(live),
                            distinct_count: Some(0),
                        })
                    })),
                }
            }
            // Statistics, page indexes and bloom filters prune only a column
            // stored as the source's type: they hold values of the file's type.
            let own_leaves = leaf_columns(&metadata, own_schema.fields().len());
            let leaves = columns
                .iter()
                .enumerate()
                .map(|(column, own)| {
                    let own = (*own)?;
                    (own_schema.field(own).data_type() == schema.field(column).data_type())
                        .then(|| own_leaves.get(own).copied().flatten())
                        .flatten()
                })
                .collect();
            files.push(SourceFile {
                location,
                bytes,
                stamp,
                columns,
                shapes: shapes
                    .get_mut(index)
                    .map(std::mem::take)
                    .unwrap_or_default(),
                leaf_columns: leaves,
                metadata,
                arrow_metadata,
                first_row_group,
                partition_values,
                partition_statistics: partition_stats,
                deletions,
            });
        }
        let compression = if codecs.is_empty() {
            "Unavailable".to_string()
        } else {
            codecs.into_iter().collect::<Vec<_>>().join(", ")
        };
        let dataset_metadata = DatasetMetadata::new(schema, row_group_counts)
            .with_context(|| format!("build row-group index for {}", path.display()))?
            .with_column_statistics(statistics);
        Ok(Self {
            path,
            file_info,
            compression,
            dataset_metadata,
            files,
            row_group_files,
            file_columns,
            partition_columns,
            cache: Mutex::new(PageCache::default()),
            checked_dictionaries: Mutex::new(HashSet::new()),
            format: FileFormat::Parquet,
            converted: None,
            temporary: None,
            watch: Watch::Nothing,
            delta_version: None,
        })
    }
}
