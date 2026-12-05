//! Filtered reads: scan runs, `ScanCursor`, filtered windows and match counts.

use super::*;

/// A scan stops adding row groups to one reader's run past this many rows, so the
/// up-front dictionary checks of a run stay small when a filtered page ends early.
const SCAN_RUN_ROWS: u64 = 1 << 20;

/// Consecutive row groups of one file that a scan reads with one reader.
pub(super) struct ScanRun {
    /// Index into [`ParquetSource::files`].
    pub(super) file: usize,
    pub(super) local_row_groups: Vec<usize>,
    /// Source row of the run's first row.
    pub(super) first_row: u64,
    pub(super) row_count: u64,
}

/// The source rows a run's reader decodes, in order, so each decoded row maps
/// back to its row in the source. Holds at most one range per page of the run.
pub(super) struct RowMap {
    pub(super) ranges: VecDeque<Range<u64>>,
    /// The source row just past the run.
    pub(super) end: u64,
}

impl RowMap {
    /// The source row of the next decoded row: how far the scan has come.
    pub(super) fn position(&self) -> u64 {
        self.ranges.front().map_or(self.end, |range| range.start)
    }

    /// Consumes the next `rows` decoded rows, as stretches of consecutive
    /// source rows: (offset in the batch, length, first source row).
    pub(super) fn take(&mut self, rows: usize) -> Result<Vec<(usize, usize, u64)>> {
        let mut stretches = Vec::new();
        let mut offset = 0;
        while offset < rows {
            let range = self
                .ranges
                .front_mut()
                .ok_or_else(|| anyhow!("reader returned more rows than it selected"))?;
            let length = usize::try_from(range.end - range.start)
                .unwrap_or(usize::MAX)
                .min(rows - offset);
            stretches.push((offset, length, range.start));
            range.start += length as u64;
            offset += length;
            if range.start == range.end {
                self.ranges.pop_front();
            }
        }
        Ok(stretches)
    }
}

/// The source row of decoded row `index` of a batch split into `stretches`.
fn source_row(stretches: &[(usize, usize, u64)], index: usize) -> u64 {
    stretches
        .iter()
        .find(|(offset, length, _)| index < offset + length)
        .map_or(0, |(offset, _, first)| first + (index - offset) as u64)
}

/// Matching rows from [`ParquetSource::read_filtered_from`] and where to resume.
#[derive(Clone, Debug)]
pub struct FilteredWindow {
    pub batch: RecordBatch,
    /// Source row to continue scanning from; equal to the row count at the end.
    pub next_row: u64,
    /// The 0-based source row of each row of `batch`, in order.
    pub rows: Vec<u64>,
}

/// A scan that keeps one reader open per run of row groups between reads; see
/// [`ParquetSource::scan_cursor`]. Besides the reader it holds at most one
/// decoded batch (≤ 4,096 rows) that the last read did not hand out.
pub struct ScanCursor {
    filter: Option<FilterExpr>,
    projection: Projection,
    /// `projection` plus the filter's columns.
    read_projection: Projection,
    /// Where each output column sits in a batch read with `read_projection`.
    output_positions: Vec<usize>,
    start_row: u64,
    total_rows: u64,
    /// The next row group [`ParquetSource::next_scan_run`] looks at.
    next_group: usize,
    run: Option<OpenRun>,
    /// Rows decoded (and filtered, projected) but not yet handed out, with the
    /// source row of each.
    leftover: Option<(RecordBatch, Vec<u64>)>,
    /// The source row the next read resumes from.
    next_row: u64,
    done: bool,
}

struct OpenRun {
    /// Index into [`ParquetSource::files`].
    file: usize,
    reader: GuardedReader<parquet::arrow::arrow_reader::ParquetRecordBatchReader>,
    row_map: RowMap,
}

impl ScanCursor {
    /// The source row the next read resumes from; the row count at the end.
    pub fn position(&self) -> u64 {
        self.next_row
    }

    /// Whether the scan has handed out every row.
    pub fn is_finished(&self) -> bool {
        self.done && self.leftover.is_none()
    }

    /// The next up to `row_count` rows (matching ones, with a filter). Fewer
    /// rows come only at the end of the scan, where `next_row` is the row count
    /// (as from [`ParquetSource::read_filtered_from`]). `source` must be the source the
    /// cursor was made from. `checkpoint` works as in
    /// [`ParquetSource::read_filtered_from`]: it gets the scan's position before
    /// each decoded batch and ends the read with [`Cancelled`] when it returns
    /// `true`. A cancelled cursor can be read again; it resumes where it stopped.
    pub fn next_window(
        &mut self,
        source: &ParquetSource,
        row_count: usize,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<FilteredWindow> {
        if source.row_count() != self.total_rows {
            bail!("scan cursor read with a different source");
        }
        let mut batches = Vec::new();
        let mut rows: Vec<u64> = Vec::new();
        let mut remaining = row_count;
        while remaining > 0 {
            if let Some((batch, positions)) = self.leftover.take() {
                let take = remaining.min(batch.num_rows());
                batches.push(batch.slice(0, take));
                rows.extend(positions.iter().take(take));
                if take < batch.num_rows() {
                    self.leftover = Some((
                        batch.slice(take, batch.num_rows() - take),
                        positions.get(take..).unwrap_or_default().to_vec(),
                    ));
                }
                remaining -= take;
                continue;
            }
            if self.done {
                break;
            }
            if let Err(error) = self.decode_next(source, checkpoint) {
                // Rows taken before a cancel stay with the cursor.
                if !batches.is_empty() {
                    let batch = source.concat_or_empty(&self.projection, batches)?;
                    self.leftover = Some((batch, rows));
                }
                return Err(error);
            }
        }
        // A read is short only at the end; the rows a full read leaves decoded
        // come after its last row.
        if self.done {
            self.next_row = self.total_rows;
        } else if let Some(last) = rows.last() {
            self.next_row = last + 1;
        }
        Ok(FilteredWindow {
            batch: source.concat_or_empty(&self.projection, batches)?,
            next_row: self.next_row,
            rows,
        })
    }

    /// Decodes the next batch into `leftover`, opening the next run's reader
    /// when needed, or marks the scan done. A batch with no matches leaves
    /// `leftover` empty.
    fn decode_next(
        &mut self,
        source: &ParquetSource,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<()> {
        let open = match &mut self.run {
            Some(open) => open,
            None => {
                let filter = self.filter.as_ref();
                let keep = |row_group: &RowGroupInfo| {
                    filter.is_none_or(|filter| source.row_group_might_match(filter, row_group))
                };
                let Some(run) =
                    source.next_scan_run(&mut self.next_group, self.start_row, &keep)?
                else {
                    self.done = true;
                    return Ok(());
                };
                let (_, reader, row_map) =
                    source.run_reader(&run, &self.read_projection, self.start_row, filter)?;
                self.run.insert(OpenRun {
                    file: run.file,
                    reader,
                    row_map,
                })
            }
        };
        if checkpoint(open.row_map.position()) {
            return Err(Cancelled.into());
        }
        let Some(batch) = open.reader.next().transpose()? else {
            self.run = None;
            return Ok(());
        };
        let file = source
            .files
            .get(open.file)
            .ok_or_else(|| anyhow!("file {} out of range", open.file))?;
        let batch = source.reorder_batch(batch, &self.read_projection, file)?;
        // Pruned pages leave gaps: each stretch of the batch has its own first
        // source row.
        let stretches = open.row_map.take(batch.num_rows())?;
        let (batch, positions) = match &self.filter {
            Some(filter) => {
                let mask = source.evaluate_filter(filter, &batch, &self.read_projection)?;
                let positions = mask
                    .values()
                    .set_indices()
                    .map(|index| source_row(&stretches, index))
                    .collect::<Vec<_>>();
                (filter_record_batch(&batch, &mask)?, positions)
            }
            None => {
                let positions = stretches
                    .iter()
                    .flat_map(|(_, length, first)| *first..first + *length as u64)
                    .collect::<Vec<_>>();
                (batch, positions)
            }
        };
        if batch.num_rows() > 0 {
            let batch = project_batch(&batch, &self.projection, &self.output_positions)?;
            self.leftover = Some((batch, positions));
        }
        Ok(())
    }
}

fn project_batch(
    batch: &RecordBatch,
    projection: &Projection,
    output_positions: &[usize],
) -> Result<RecordBatch> {
    let fields: Vec<Field> = projection
        .as_slice()
        .iter()
        .enumerate()
        .map(|(index, _)| batch.schema().field(output_positions[index]).clone())
        .collect();
    let arrays = output_positions
        .iter()
        .map(|position| batch.column(*position).clone())
        .collect();

    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
}

impl ParquetSource {
    pub fn validate_filter(&self, filter: &FilterExpr) -> Result<()> {
        filter.validate_schema(&self.dataset_metadata.schema)
    }

    /// A scan from `start_row` to the end of the source, of every row or only
    /// those matching `filter`, that keeps its reader open between reads.
    /// Reading a whole file with [`Self::read_window`] or
    /// [`Self::read_filtered_from`] opens a reader per call; the cursor opens one
    /// per run of row groups, so exports and other long streams decode each
    /// page once. Read it with [`ScanCursor::next_window`].
    pub fn scan_cursor(
        &self,
        filter: Option<FilterExpr>,
        start_row: u64,
        projection: &Projection,
    ) -> Result<ScanCursor> {
        let total_rows = self.row_count();
        if start_row > total_rows {
            bail!("scan start row {start_row} is past row count {total_rows}");
        }
        let mut read_columns = projection.as_slice().to_vec();
        if let Some(filter) = &filter {
            for column in filter.columns(&self.dataset_metadata.schema)? {
                if !read_columns.contains(&column) {
                    read_columns.push(column);
                }
            }
        }
        let read_projection = Projection::columns(read_columns, self.column_count())?;
        let output_positions = projection
            .as_slice()
            .iter()
            .map(|column| projected_position(&read_projection, *column, "output"))
            .collect::<Result<Vec<_>>>()?;
        Ok(ScanCursor {
            filter,
            projection: projection.clone(),
            read_projection,
            output_positions,
            start_row,
            total_rows,
            next_group: 0,
            run: None,
            leftover: None,
            next_row: start_row,
            done: start_row == total_rows,
        })
    }

    /// Reads up to `row_count` rows matching `filter`, after skipping the first
    /// `first_match_offset` matches. This always scans from the start of the file;
    /// to page through results, use [`Self::read_filtered_from`].
    pub fn read_filtered_window(
        &self,
        filter: &FilterExpr,
        first_match_offset: u64,
        row_count: usize,
        projection: &Projection,
    ) -> Result<RecordBatch> {
        Ok(self
            .scan_filtered(
                filter,
                0,
                first_match_offset,
                row_count,
                projection,
                &|_| false,
            )?
            .batch)
    }

    /// Reads up to `row_count` rows matching `filter`, starting at source row
    /// `start_row`, and returns where to resume. Paging with the returned
    /// [`FilteredWindow::next_row`] visits each row once, so reading a whole
    /// filtered result stays linear in the file size.
    ///
    /// `checkpoint` is called before each decoded batch with the number of source
    /// rows scanned so far (a position in the file, so skipped row groups count);
    /// when it returns `true` the read ends with a [`Cancelled`] error.
    pub fn read_filtered_from(
        &self,
        filter: &FilterExpr,
        start_row: u64,
        row_count: usize,
        projection: &Projection,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<FilteredWindow> {
        self.scan_filtered(filter, start_row, 0, row_count, projection, checkpoint)
    }

    fn scan_filtered(
        &self,
        filter: &FilterExpr,
        start_row: u64,
        mut skip_matches: u64,
        row_count: usize,
        projection: &Projection,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<FilteredWindow> {
        let total_rows = self.row_count();
        if start_row > total_rows {
            bail!("filter start row {start_row} is past row count {total_rows}");
        }
        if row_count == 0 {
            return Ok(FilteredWindow {
                batch: self.empty_batch(projection),
                next_row: start_row,
                rows: Vec::new(),
            });
        }

        let mut read_columns = projection.as_slice().to_vec();
        for column in filter.columns(&self.dataset_metadata.schema)? {
            if !read_columns.contains(&column) {
                read_columns.push(column);
            }
        }
        let read_projection = Projection::columns(read_columns, self.column_count())?;
        let output_positions = projection
            .as_slice()
            .iter()
            .map(|column| projected_position(&read_projection, *column, "output"))
            .collect::<Result<Vec<_>>>()?;

        let mut remaining = row_count;
        let mut batches = Vec::new();
        // One source row number per match taken, bounded like the batch by
        // `row_count`.
        let mut rows = Vec::new();
        let mut next_group = 0;
        let keep = |row_group: &RowGroupInfo| self.row_group_might_match(filter, row_group);
        while let Some(run) = self.next_scan_run(&mut next_group, start_row, &keep)? {
            let (file, mut reader, mut row_map) =
                self.run_reader(&run, &read_projection, start_row, Some(filter))?;
            while let Some(batch) = reader.next().transpose()? {
                if checkpoint(row_map.position()) {
                    return Err(Cancelled.into());
                }
                let batch = self.reorder_batch(batch, &read_projection, file)?;
                // Pruned pages leave gaps: each stretch of the batch has its own
                // first source row.
                let stretches = row_map.take(batch.num_rows())?;
                let mask = self.evaluate_filter(filter, &batch, &read_projection)?;
                let matches = mask.true_count();
                if matches as u64 <= skip_matches {
                    skip_matches -= matches as u64;
                    continue;
                }
                // Below `matches` (checked above), so it fits a usize.
                let first = usize::try_from(skip_matches).context("skip past a batch")?;
                skip_matches = 0;
                let take = remaining.min(matches - first);
                let filtered = filter_record_batch(&batch, &mask)?;
                batches.push(project_batch(
                    &filtered.slice(first, take),
                    projection,
                    &output_positions,
                )?);
                rows.extend(
                    mask.values()
                        .set_indices()
                        .skip(first)
                        .take(take)
                        .map(|index| source_row(&stretches, index)),
                );
                remaining -= take;
                if remaining == 0 {
                    // Resume right after the source row of the last match taken.
                    let last = rows
                        .last()
                        .copied()
                        .ok_or_else(|| anyhow!("filter mask lost a match"))?;
                    return Ok(FilteredWindow {
                        batch: self.concat_or_empty(projection, batches)?,
                        next_row: last + 1,
                        rows,
                    });
                }
            }
        }

        Ok(FilteredWindow {
            batch: self.concat_or_empty(projection, batches)?,
            next_row: total_rows,
            rows,
        })
    }

    /// Counts the rows that pass `filter` in each row group, in row-group order:
    /// one entry per row group, so as long as the footer's row-group list. Only
    /// the filter's columns are read; row groups the footer statistics rule out
    /// count 0, and row groups they prove match in full count all their rows,
    /// both without being read. With the counts, a filtered result can be
    /// entered anywhere: its match `n` is in the first row group whose running
    /// total passes `n`. `checkpoint` works as in [`Self::read_filtered_from`].
    pub fn count_matches_by_row_group(
        &self,
        filter: &FilterExpr,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<u64>> {
        self.count_matches_in_row_groups(filter, 0..self.row_groups().len(), checkpoint)
    }

    /// The row groups cut into runs of consecutive row groups of about
    /// `chunk_rows` rows (at least one row group each), in file order: the
    /// parts of a count that [`Self::count_matches_in_row_groups`] counts on
    /// several threads at once.
    pub fn row_group_chunks(&self, chunk_rows: u64) -> Vec<Range<usize>> {
        let row_groups = self.row_groups();
        let mut chunks = Vec::new();
        let mut start = 0;
        let mut rows = 0_u64;
        for (index, info) in row_groups.iter().enumerate() {
            rows += info.row_count;
            if rows >= chunk_rows {
                chunks.push(start..index + 1);
                start = index + 1;
                rows = 0;
            }
        }
        if start < row_groups.len() {
            chunks.push(start..row_groups.len());
        }
        chunks
    }

    /// [`Self::count_matches_by_row_group`] for the row groups in `range` only:
    /// the other entries are 0. Disjoint ranges can be counted on separate
    /// threads and the counts added up.
    pub fn count_matches_in_row_groups(
        &self,
        filter: &FilterExpr,
        range: Range<usize>,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<u64>> {
        let row_groups = self.row_groups();
        let mut counts = vec![0_u64; row_groups.len()];
        let columns = filter
            .columns(&self.dataset_metadata.schema)?
            .into_iter()
            .collect::<Vec<_>>();
        let read_projection = Projection::columns(columns, self.column_count())?;
        let mut proven = vec![false; row_groups.len()];
        for index in range.clone() {
            if let (Some(info), Some(count), Some(proven)) = (
                row_groups.get(index),
                counts.get_mut(index),
                proven.get_mut(index),
            ) && self.row_group_must_match(filter, info)
            {
                *count = info.row_count;
                *proven = true;
            }
        }
        let keep = |row_group: &RowGroupInfo| {
            range.contains(&row_group.index)
                && !proven.get(row_group.index).copied().unwrap_or(false)
                && self.row_group_might_match(filter, row_group)
        };
        let first_row = row_groups.get(range.start).map_or(0, |info| info.first_row);
        let mut next_group = range.start;
        // The row group of the row being counted; rows only move forward.
        let mut group = range.start;
        while let Some(run) = self.next_scan_run(&mut next_group, first_row, &keep)? {
            let (file, mut reader, mut row_map) =
                self.run_reader(&run, &read_projection, 0, Some(filter))?;
            while let Some(batch) = reader.next().transpose()? {
                if checkpoint(row_map.position()) {
                    return Err(Cancelled.into());
                }
                let batch = self.reorder_batch(batch, &read_projection, file)?;
                let mask = self.evaluate_filter(filter, &batch, &read_projection)?;
                // A batch can cross into the next row group, and pruned pages
                // leave gaps: split it at both.
                for (start, rows, first_row) in row_map.take(batch.num_rows())? {
                    let mut offset = 0;
                    while offset < rows {
                        let row = first_row + offset as u64;
                        while row_groups
                            .get(group)
                            .is_some_and(|info| row >= info.first_row + info.row_count)
                        {
                            group += 1;
                        }
                        let info = row_groups
                            .get(group)
                            .ok_or_else(|| anyhow!("row {row} is past the last row group"))?;
                        let length = usize::try_from(info.first_row + info.row_count - row)
                            .unwrap_or(usize::MAX)
                            .min(rows - offset);
                        let count = counts
                            .get_mut(group)
                            .ok_or_else(|| anyhow!("row group {group} has no count"))?;
                        *count += mask.slice(start + offset, length).true_count() as u64;
                        offset += length;
                    }
                }
            }
        }
        Ok(counts)
    }

    /// The next run of row groups a scan reads with one reader, searching from
    /// `next_group` and advancing it: consecutive row groups of one file that end
    /// after `start_row` and that `keep` accepts, up to [`SCAN_RUN_ROWS`] rows.
    /// The run's rows are contiguous in the source, so a scan's position is the
    /// run's first row plus the rows it has decoded.
    pub(super) fn next_scan_run(
        &self,
        next_group: &mut usize,
        start_row: u64,
        keep: &dyn Fn(&RowGroupInfo) -> bool,
    ) -> Result<Option<ScanRun>> {
        let row_groups = self.row_groups();
        let mut run: Option<ScanRun> = None;
        while let Some(row_group) = row_groups.get(*next_group) {
            let (file, local) = self
                .row_group_files
                .get(row_group.index)
                .copied()
                .ok_or_else(|| anyhow!("row group {} out of range", row_group.index))?;
            if let Some(run) = &run
                && (file != run.file || run.row_count >= SCAN_RUN_ROWS)
            {
                break;
            }
            *next_group += 1;
            let wanted = row_group.first_row + row_group.row_count > start_row && keep(row_group);
            match (&mut run, wanted) {
                (Some(run), true) => {
                    run.local_row_groups.push(local);
                    run.row_count += row_group.row_count;
                }
                // A skipped row group ends the run: the next one is not contiguous.
                (Some(_), false) => break,
                (None, true) => {
                    run = Some(ScanRun {
                        file,
                        local_row_groups: vec![local],
                        first_row: row_group.first_row,
                        row_count: row_group.row_count,
                    });
                }
                (None, false) => {}
            }
        }
        Ok(run)
    }

    /// Evaluates `filter` on a batch read with `read_projection`, which holds every
    /// column the filter names.
    pub(super) fn evaluate_filter(
        &self,
        filter: &FilterExpr,
        batch: &RecordBatch,
        read_projection: &Projection,
    ) -> Result<arrow_array::BooleanArray> {
        filter.evaluate(batch, &self.dataset_metadata.schema, &|column| {
            projected_position(read_projection, column, "filter")
        })
    }

    /// `false` only when the row group's statistics, or its bloom filters,
    /// prove no row can pass `filter`.
    pub(super) fn row_group_might_match(
        &self,
        filter: &FilterExpr,
        row_group: &RowGroupInfo,
    ) -> bool {
        let schema = &self.dataset_metadata.schema;
        let Ok((file, local)) = self.locate(row_group.index) else {
            return true;
        };
        let Some(metadata) = file.metadata.row_groups().get(local) else {
            return true;
        };
        let chunks = metadata.columns();
        let by_statistics = filter.might_match(schema, &|column| {
            let data_type = schema.fields().get(column)?.data_type();
            if column >= self.file_columns {
                // Every row of the file holds its folder's value.
                let statistics = file
                    .partition_statistics
                    .get(local)?
                    .get(column - self.file_columns)?;
                return Some((Some(statistics), data_type));
            }
            // A nested column has no single min/max; it never rules a group out.
            let leaf = file.leaf_columns.get(column).copied().flatten()?;
            chunks
                .get(leaf)
                .map(|chunk| (chunk.statistics(), data_type))
        });
        if !by_statistics {
            return false;
        }
        // The file is opened only when a bloom filter has to be read.
        let handle = std::cell::OnceCell::new();
        let reader = || handle.get_or_init(|| file.open().ok()).as_ref();
        let leaf_of = |column: usize| {
            if column >= self.file_columns {
                return None;
            }
            file.leaf_columns.get(column).copied().flatten()
        };
        !page_prune::bloom_rules_out(filter, metadata, schema, &leaf_of, &reader)
    }

    /// `true` only when the row group's statistics prove every row passes
    /// `filter` (see [`FilterExpr::must_match`]).
    fn row_group_must_match(&self, filter: &FilterExpr, row_group: &RowGroupInfo) -> bool {
        let schema = &self.dataset_metadata.schema;
        let Ok((file, local)) = self.locate(row_group.index) else {
            return false;
        };
        let Some(metadata) = file.metadata.row_groups().get(local) else {
            return false;
        };
        let chunks = metadata.columns();
        filter.must_match(schema, &|column| {
            let data_type = schema.fields().get(column)?.data_type();
            if column >= self.file_columns {
                let statistics = file
                    .partition_statistics
                    .get(local)?
                    .get(column - self.file_columns)?;
                return Some((Some(statistics), data_type));
            }
            let leaf = file.leaf_columns.get(column).copied().flatten()?;
            chunks
                .get(leaf)
                .map(|chunk| (chunk.statistics(), data_type))
        })
    }
}
