//! Reading pages and windows of rows: readers, decoding, dictionary-page
//! checks and putting decoded columns in projection order.

use super::scan::{RowMap, ScanRun};
use super::*;
use arrow_array::builder::BooleanBufferBuilder;
use parquet::{
    errors::ParquetError,
    file::{
        metadata::ColumnChunkMetaData,
        reader::{ChunkReader, Length},
    },
};
use std::io::Read;

/// Pulls record batches from the Parquet decoder and turns a decoder panic into an error.
///
/// arrow-rs panics on some malformed pages instead of returning an error (found by the
/// `parquet_file` fuzz target; open upstream as apache/arrow-rs#12129 and #6255, list in
/// docs/FUZZING.md). Guarding here protects every caller, including the CLI and bench, which do
/// not run inside the runtime's worker guard. After a panic the decoder's state is unknown,
/// so the reader stops.
pub(crate) struct GuardedReader<R> {
    inner: Option<R>,
}

impl<R> GuardedReader<R> {
    pub(crate) fn new(inner: R) -> Self {
        Self { inner: Some(inner) }
    }
}

impl<R, E> Iterator for GuardedReader<R>
where
    R: Iterator<Item = std::result::Result<RecordBatch, E>>,
    E: Into<anyhow::Error>,
{
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let reader = self.inner.as_mut()?;
        match catch_unwind(AssertUnwindSafe(|| reader.next())) {
            Ok(item) => item.map(|batch| batch.map_err(Into::into)),
            Err(payload) => {
                self.inner = None;
                Some(Err(anyhow!(
                    "malformed Parquet data: {}",
                    panic_message(&*payload)
                )))
            }
        }
    }
}

/// Largest dictionary page PAVI decodes (uncompressed). Writers default to 1 MiB.
const MAX_DICTIONARY_PAGE_BYTES: i64 = 256 * 1024 * 1024;

/// Page headers are usually under 100 bytes; the read starts here and grows if needed.
const PAGE_HEADER_FIRST_READ_BYTES: u64 = 1024;

/// Where the parquet crate starts to read a column chunk (`byte_range`, which panics
/// on a negative offset).
fn chunk_start(column: &ColumnChunkMetaData) -> Option<u64> {
    let start = column
        .dictionary_page_offset()
        .unwrap_or(column.data_page_offset());
    u64::try_from(start).ok()
}

/// A file as the decoder reads it, which rejects dictionary pages whose header claims
/// more values than the page can hold.
///
/// The parquet crate sizes the dictionary from the header's `num_values` before decoding
/// (`DictDecoder::set_dict`), so a 20-byte page claiming 1.5 billion values allocates
/// gigabytes, and a failed allocation aborts the process. Each chunk is checked once, when
/// the decoder starts to read it: doing them all first would cost a request per chunk of a
/// remote file before its first row.
pub(super) struct CheckedFile {
    file: Handle,
    metadata: Arc<ParquetMetaData>,
    first_row_group: usize,
    /// From [`ParquetSource::unchecked_chunks`]: row groups of this file, and leaf columns.
    unchecked: HashMap<u64, Vec<(usize, usize)>>,
    checked: Arc<Mutex<HashSet<(usize, usize)>>>,
}

impl CheckedFile {
    fn check(&self, start: u64) -> parquet::errors::Result<()> {
        let poisoned = |_| ParquetError::General("dictionary check lock poisoned".to_owned());
        for &(group, leaf) in self.unchecked.get(&start).into_iter().flatten() {
            let key = (self.first_row_group + group, leaf);
            if self.checked.lock().map_err(poisoned)?.contains(&key) {
                continue;
            }
            check_dictionary_page(
                &self.file,
                start,
                self.metadata.row_group(group).column(leaf),
            )?;
            self.checked.lock().map_err(poisoned)?.insert(key);
        }
        Ok(())
    }
}

impl Length for CheckedFile {
    fn len(&self) -> u64 {
        self.file.len()
    }
}

impl ChunkReader for CheckedFile {
    type T = <Handle as ChunkReader>::T;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.check(start)?;
        self.file.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<bytes::Bytes> {
        self.check(start)?;
        self.file.get_bytes(start, length)
    }
}

/// Checks the first page of a column chunk, which starts at `offset`, if it is a
/// dictionary page.
/// Anything this can't read or decode is left for the parquet crate to report.
fn check_dictionary_page(
    file: &Handle,
    offset: u64,
    column: &ColumnChunkMetaData,
) -> parquet::errors::Result<()> {
    let malformed = |what: String| {
        Err(ParquetError::General(format!(
            "malformed Parquet data in column {}: {what}",
            column.column_path()
        )))
    };
    let Ok(chunk) = u64::try_from(column.compressed_size()) else {
        return Ok(());
    };
    // Read more until the header decodes, up to the whole chunk, so padding a header with
    // unknown fields can't push it past this check.
    let limit = chunk.min(file.len().saturating_sub(offset));
    let mut len = PAGE_HEADER_FIRST_READ_BYTES.min(limit);
    let sizes = loop {
        // Read as the decoder reads it next, so a remote file is asked only once.
        let mut header = Vec::new();
        file.get_read(offset)?.take(len).read_to_end(&mut header)?;
        if let Some(sizes) = crate::footer::page_header_sizes(&header) {
            break sizes;
        }
        if len >= limit {
            return Ok(());
        }
        len = len.saturating_mul(16).min(limit);
    };
    if sizes.page_type != Some(crate::footer::DICTIONARY_PAGE) {
        return Ok(());
    }
    let (Some(values), Some(bytes)) = (sizes.dictionary_values, sizes.uncompressed_size) else {
        return Ok(());
    };
    if bytes > MAX_DICTIONARY_PAGE_BYTES {
        return malformed(format!(
            "dictionary page is {bytes} bytes, over PAVI's {MAX_DICTIONARY_PAGE_BYTES}-byte limit"
        ));
    }
    // Smallest PLAIN encoding of one dictionary value, in bits.
    let bits_per_value: i64 = match column.column_type() {
        parquet::basic::Type::BOOLEAN => 1,
        parquet::basic::Type::INT32 | parquet::basic::Type::FLOAT => 32,
        parquet::basic::Type::INT64 | parquet::basic::Type::DOUBLE => 64,
        parquet::basic::Type::INT96 => 96,
        parquet::basic::Type::BYTE_ARRAY => 32, // 4-byte length prefix
        parquet::basic::Type::FIXED_LEN_BYTE_ARRAY => {
            8 * i64::from(column.column_descr().type_length().max(1))
        }
    };
    let needed_bits = values.saturating_mul(bits_per_value);
    if values < 0 || bytes < 0 || needed_bits > bytes.saturating_mul(8) {
        return malformed(format!(
            "dictionary page claims {values} values but holds only {bytes} bytes"
        ));
    }
    Ok(())
}

impl Deletions {
    pub(super) fn new(rows: DeletedRows, metadata: &ParquetMetaData) -> Result<Self> {
        let mut end = 0_u64;
        let mut group_starts = Vec::with_capacity(metadata.num_row_groups());
        for group in metadata.row_groups() {
            group_starts.push(end);
            end = end
                .checked_add(u64::try_from(group.num_rows())?)
                .context("row groups claim too many rows")?;
        }
        if rows.before(end) != rows.len() {
            bail!("its deletion vector deletes rows past its last row, {end}");
        }
        Ok(Self { rows, group_starts })
    }

    fn group_start(&self, local: usize) -> u64 {
        self.group_starts.get(local).copied().unwrap_or(0)
    }

    /// The deleted rows among the first `rows` rows of row group `local`.
    pub(super) fn in_group(&self, local: usize, rows: u64) -> u64 {
        let start = self.group_start(local);
        self.rows.before(start.saturating_add(rows)) - self.rows.before(start)
    }
}

impl SourceFile {
    /// The rows stored in row group `local`, deleted ones included.
    fn stored_rows(&self, local: usize) -> Result<u64> {
        let group = self
            .metadata
            .row_groups()
            .get(local)
            .ok_or_else(|| anyhow!("row group {local} out of range"))?;
        Ok(u64::try_from(group.num_rows())?)
    }

    /// The live rows before stored row `row` of row group `local`: the rows as
    /// the source numbers them.
    fn live_row(&self, local: usize, row: u64) -> u64 {
        let deletions = self.deletions.as_ref();
        row - deletions.map_or(0, |deletions| deletions.in_group(local, row))
    }

    /// What to decode of `row_groups`, read one after the other, to get the live
    /// rows in `ranges`, which count from the first row group's start.
    fn selection(&self, row_groups: &[usize], ranges: &[Range<u64>]) -> Result<RowSelection> {
        if let Some(deletions) = &self.deletions {
            return self.selection_without(deletions, row_groups, ranges);
        }
        let mut selectors = Vec::with_capacity(ranges.len() * 2);
        let mut at = 0;
        for range in ranges {
            if range.start > at {
                selectors.push(RowSelector::skip(usize::try_from(range.start - at)?));
            }
            selectors.push(RowSelector::select(usize::try_from(
                range.end - range.start,
            )?));
            at = range.end;
        }
        Ok(RowSelection::from(selectors))
    }

    /// [`Self::selection`] as one bit per stored row, up to the last one wanted: a
    /// list of stretches could take 32 bytes for each deleted row.
    fn selection_without(
        &self,
        deletions: &Deletions,
        row_groups: &[usize],
        ranges: &[Range<u64>],
    ) -> Result<RowSelection> {
        let mut selected = BooleanBufferBuilder::new(0);
        // Stored and live rows of the row groups before this one.
        let mut stored_before = 0_u64;
        let mut live_before = 0_u64;
        for &local in row_groups {
            let stored = self.stored_rows(local)?;
            let live = self.live_row(local, stored);
            let start = deletions.group_start(local);
            let first_live = start - deletions.rows.before(start);
            for range in ranges {
                let from = range.start.max(live_before);
                let to = range.end.min(live_before + live);
                if from >= to {
                    continue;
                }
                // From the first wanted row to the last one, in the file's rows.
                let first = deletions.rows.file_row(first_live + (from - live_before));
                let last = deletions.rows.file_row(first_live + (to - 1 - live_before));
                // Where the file's row `row` is in the selection.
                let position = |row: u64| usize::try_from(stored_before + (row - start));
                let skipped = position(first)?.saturating_sub(selected.len());
                selected.append_n(skipped, false);
                selected.append_n(usize::try_from(last + 1 - first)?, true);
                for row in deletions.rows.within(first..last + 1) {
                    selected.set_bit(position(row)?, false);
                }
            }
            stored_before += stored;
            live_before += live;
        }
        Ok(RowSelection::from_boolean_buffer(selected.finish()))
    }
}

impl ParquetSource {
    pub fn read_window(
        &self,
        first_row: u64,
        row_count: usize,
        projection: &Projection,
    ) -> Result<RecordBatch> {
        let batches = self.read_window_batches(first_row, row_count, projection)?;
        self.concat_or_empty(projection, batches)
    }

    pub fn read_page(&self, page_index: u64, projection: &Projection) -> Result<DataPage> {
        let key = PageKey::new(page_index, projection.clone());
        if let Some(page) = self
            .cache
            .lock()
            .map_err(|_| anyhow!("page cache lock poisoned"))?
            .get(&key)
        {
            return Ok(page);
        }

        let window = RowWindow::for_page(page_index, self.row_count());
        let batches = self.read_window_batches(window.first_row, window.row_count, projection)?;
        let page = DataPage::new(key, window, batches);
        self.cache
            .lock()
            .map_err(|_| anyhow!("page cache lock poisoned"))?
            .insert(page.clone());
        Ok(page)
    }

    /// A reader over `run` from `start_row` on, with its file and the source rows
    /// it decodes. With a `filter`, pages whose page-index statistics rule it out
    /// are skipped (ADR 0014).
    pub(super) fn run_reader(
        &self,
        run: &ScanRun,
        projection: &Projection,
        start_row: u64,
        filter: Option<&FilterExpr>,
    ) -> Result<(
        &SourceFile,
        GuardedReader<parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
        RowMap,
    )> {
        let file = self
            .files
            .get(run.file)
            .ok_or_else(|| anyhow!("file {} out of range", run.file))?;
        let run_end = run.first_row + run.row_count;
        // Only the run containing `start_row` starts part-way through.
        let from = start_row.clamp(run.first_row, run_end);
        let mut ranges: Vec<Range<u64>> = Vec::new();
        let mut pruned = false;
        let handle = match filter {
            Some(_) => Some(file.open()?),
            None => None,
        };
        let leaf_of = |column: usize| {
            if column >= self.file_columns {
                return None;
            }
            file.leaf_columns.get(column).copied().flatten()
        };
        let mut group_first = run.first_row;
        for &local in &run.local_row_groups {
            let row_group = file
                .metadata
                .row_groups()
                .get(local)
                .ok_or_else(|| anyhow!("row group {local} out of range"))?;
            let stored = file.stored_rows(local)?;
            let group_end = group_first + file.live_row(local, stored);
            let allowed = match (filter, &handle) {
                (Some(filter), Some(handle)) => page_prune::row_group_ranges(
                    filter,
                    &page_prune::PageContext {
                        reader: handle,
                        row_group,
                        schema: &self.dataset_metadata.schema,
                        leaf_of: &leaf_of,
                    },
                ),
                _ => None,
            };
            pruned |= allowed.is_some();
            let allowed = allowed.unwrap_or_else(|| std::iter::once(0..usize::MAX).collect());
            for range in allowed {
                // Pages count the rows stored, the source only live ones.
                let live = |row: usize| group_first + file.live_row(local, stored.min(row as u64));
                let start = live(range.start).max(from);
                let end = live(range.end).min(group_end);
                if start >= end {
                    continue;
                }
                match ranges.last_mut() {
                    Some(last) if last.end == start => last.end = end,
                    _ => ranges.push(start..end),
                }
            }
            group_first = group_end;
        }
        let selection = if pruned || from > run.first_row || file.deletions.is_some() {
            let wanted = ranges
                .iter()
                .map(|range| range.start - run.first_row..range.end - run.first_row)
                .collect::<Vec<_>>();
            Some(file.selection(&run.local_row_groups, &wanted)?)
        } else {
            None
        };
        let reader = self.reader_for(file, projection, run.local_row_groups.clone(), selection)?;
        Ok((
            file,
            reader,
            RowMap {
                ranges: ranges.into(),
                end: run_end,
            },
        ))
    }

    fn read_window_batches(
        &self,
        first_row: u64,
        row_count: usize,
        projection: &Projection,
    ) -> Result<Vec<RecordBatch>> {
        let row_count = self
            .dataset_metadata
            .validate_window(first_row, row_count)
            .with_context(|| {
                format!("validate row window first_row={first_row} row_count={row_count}")
            })?;
        if row_count == 0 {
            return Ok(Vec::new());
        }

        let row_group_indexes = self
            .dataset_metadata
            .overlapping_row_group_indexes(first_row, row_count);
        if row_group_indexes.is_empty() {
            return Ok(Vec::new());
        }

        let end_row = first_row + row_count as u64;
        let mut batches = Vec::new();
        // Consecutive row groups of one file are read with one reader.
        let mut start = 0;
        while start < row_group_indexes.len() {
            let file_index = self
                .row_group_files
                .get(row_group_indexes[start])
                .map(|(file, _)| *file);
            let end = start
                + row_group_indexes[start..]
                    .iter()
                    .take_while(|index| {
                        self.row_group_files.get(**index).map(|(file, _)| *file) == file_index
                    })
                    .count();
            let groups = &row_group_indexes[start..end.max(start + 1)];
            start = end.max(start + 1);

            let (first_group, last_group) = match (groups.first(), groups.last()) {
                (Some(first), Some(last)) => (
                    self.row_groups()
                        .get(*first)
                        .ok_or_else(|| anyhow!("row group {first} out of range"))?,
                    self.row_groups()
                        .get(*last)
                        .ok_or_else(|| anyhow!("row group {last} out of range"))?,
                ),
                _ => continue,
            };
            let chunk_start = first_group.first_row;
            let chunk_end = last_group.first_row + last_group.row_count;
            let select_from = first_row.max(chunk_start);
            let select_to = end_row.min(chunk_end);
            if select_to <= select_from {
                continue;
            }
            let (file, _) = self.locate(groups[0])?;
            let local = groups
                .iter()
                .map(|group| self.locate(*group).map(|(_, local)| local))
                .collect::<Result<Vec<_>>>()?;
            let wanted = select_from - chunk_start..select_to - chunk_start;
            let selection = file.selection(&local, &[wanted])?;
            let mut reader = self.reader_for(file, projection, local, Some(selection))?;
            while let Some(batch) = reader.next().transpose()? {
                if batch.num_rows() > 0 {
                    batches.push(self.reorder_batch(batch, projection, file)?);
                }
            }
        }

        Ok(batches)
    }

    /// The top-level columns of `file` decoded for `projection`, in file order.
    /// Partition columns and columns the file lacks are not stored; when only
    /// they are wanted, the file's first column is decoded so batches still
    /// carry their row counts.
    fn decoded_columns(&self, projection: &Projection, file: &SourceFile) -> Vec<usize> {
        let mut columns = projection
            .as_slice()
            .iter()
            .filter_map(|column| file.columns.get(*column).copied().flatten())
            .collect::<Vec<_>>();
        columns.sort_unstable();
        columns.dedup();
        if columns.is_empty() && !file.arrow_metadata.schema().fields().is_empty() {
            columns.push(0);
        }
        columns
    }

    /// A reader over `row_groups` (indexes within `source_file`).
    fn reader_for(
        &self,
        source_file: &SourceFile,
        projection: &Projection,
        row_groups: Vec<usize>,
        selection: Option<RowSelection>,
    ) -> Result<GuardedReader<parquet::arrow::arrow_reader::ParquetRecordBatchReader>> {
        let parquet_columns = self.decoded_columns(projection, source_file);
        let file = CheckedFile {
            file: source_file.open()?,
            metadata: Arc::clone(&source_file.metadata),
            first_row_group: source_file.first_row_group,
            unchecked: self.unchecked_chunks(source_file, &parquet_columns, &row_groups)?,
            checked: Arc::clone(&self.checked_dictionaries),
        };
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            file,
            source_file.arrow_metadata.clone(),
        );
        let projection = ProjectionMask::roots(builder.parquet_schema(), parquet_columns);
        let mut builder = builder
            .with_batch_size(BATCH_SIZE)
            .with_projection(projection)
            .with_row_groups(row_groups);

        if let Some(selection) = selection {
            builder = builder.with_row_selection(selection);
        }

        Ok(GuardedReader::new(builder.build()?))
    }

    /// The column chunks `reader_for` decodes that no reader has checked yet, by the
    /// offset they start at. Chunks of a malformed file may share one.
    fn unchecked_chunks(
        &self,
        source_file: &SourceFile,
        root_columns: &[usize],
        row_groups: &[usize],
    ) -> Result<HashMap<u64, Vec<(usize, usize)>>> {
        let schema = source_file.metadata.file_metadata().schema_descr();
        let leaves: Vec<usize> = (0..schema.num_columns())
            .filter(|&leaf| root_columns.contains(&schema.get_column_root_idx(leaf)))
            .collect();
        let checked = self
            .checked_dictionaries
            .lock()
            .map_err(|_| anyhow!("dictionary check lock poisoned"))?;
        let mut unchecked: HashMap<_, Vec<_>> = HashMap::new();
        for &group in row_groups {
            let Some(row_group) = source_file.metadata.row_groups().get(group) else {
                continue;
            };
            for &leaf in &leaves {
                let start = row_group.columns().get(leaf).and_then(chunk_start);
                if let Some(start) = start
                    && !checked.contains(&(source_file.first_row_group + group, leaf))
                {
                    unchecked.entry(start).or_default().push((group, leaf));
                }
            }
        }
        Ok(unchecked)
    }

    pub(super) fn concat_or_empty(
        &self,
        projection: &Projection,
        mut batches: Vec<RecordBatch>,
    ) -> Result<RecordBatch> {
        if batches.is_empty() {
            return Ok(self.empty_batch(projection));
        }

        if batches.len() == 1
            && let Some(batch) = batches.pop()
        {
            return Ok(batch);
        }

        Ok(concat_batches(&batches[0].schema(), &batches)?)
    }

    pub(super) fn empty_batch(&self, projection: &Projection) -> RecordBatch {
        RecordBatch::new_empty(Arc::new(self.projected_schema(projection)))
    }

    fn projected_schema(&self, projection: &Projection) -> Schema {
        let fields: Vec<Field> = projection
            .as_slice()
            .iter()
            .map(|column| self.dataset_metadata.schema.field(*column).clone())
            .collect();
        Schema::new(fields)
    }

    /// Puts a decoded batch of `file` into `projection` order, adding partition
    /// columns.
    pub(super) fn reorder_batch(
        &self,
        batch: RecordBatch,
        projection: &Projection,
        file: &SourceFile,
    ) -> Result<RecordBatch> {
        let decoded = self.decoded_columns(projection, file);
        let rows = batch.num_rows();
        let arrays = projection
            .as_slice()
            .iter()
            .map(|&column| {
                if column >= self.file_columns {
                    let partition = column - self.file_columns;
                    let data_type = self
                        .partition_columns
                        .get(partition)
                        .map(|partition| &partition.data_type)
                        .ok_or_else(|| anyhow!("partition column {column} out of range"))?;
                    let value = file.partition_values.get(partition).cloned().flatten();
                    return constant_array(data_type, value.as_deref(), rows);
                }
                let wanted = self.dataset_metadata.schema.field(column).data_type();
                // A folder column this file doesn't have (ADR 0019).
                let Some(own) = file.columns.get(column).copied().flatten() else {
                    return Ok(arrow_array::new_null_array(wanted, rows));
                };
                let array = decoded
                    .iter()
                    .position(|read_column| *read_column == own)
                    .map(|position| batch.column(position).clone())
                    .ok_or_else(|| anyhow!("projected column {column} was not decoded"))?;
                // A nested column of a Delta table takes the shape its log gives.
                let array = match file.shapes.get(column) {
                    Some(Some(shape)) => shape
                        .apply(&array)
                        .with_context(|| format!("read column {column} as {wanted}"))?,
                    _ => array,
                };
                // A column stored as a dictionary (or a narrow Decimal256) is
                // read as its values (`types::read_type`), and a folder column
                // stored as a narrower type than other files' is widened.
                if array.data_type() == wanted {
                    Ok(array)
                } else {
                    arrow_cast::cast(&array, wanted)
                        .with_context(|| format!("read column {column} as {wanted}"))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecordBatch::try_new_with_options(
            Arc::new(self.projected_schema(projection)),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }
}
