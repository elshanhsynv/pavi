use std::{
    collections::{BTreeMap, VecDeque},
    ops::Range,
    sync::{
        Arc, Mutex,
        mpsc::{RecvTimeoutError, TryRecvError},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use parquet_reader::{
    AggregateSpec, FilterExpr, FilteredWindow, GroupBudget, PAGE_LEN, ParquetSource,
    PartialAggregate, ScanCursor, SortBudget, SortMerge,
};
use pavi_runtime::{
    CancellationToken, GenerationId, PageOutcome, PageTask, Runtime, RuntimeHandle, SortedRead,
    SubmitError, TaskId,
};

use crate::{LogicalPlan, PhysicalPlan, Planner, logical::Output, prep::PrepTask};

/// Workers a chunked read ([`ChunkedRead`]) leaves free, for other reads: in
/// the app, the grid's pages.
const CHUNK_FREE_WORKERS: usize = 2;
/// Chunks per reading worker, so the workers finish together.
const CHUNKS_PER_WORKER: u64 = 8;
/// Rows of consecutive row groups one chunk's task reads, at least and at
/// most: smaller chunks cost more to hand out than to read, larger ones keep
/// a worker from a cancel or other reads for long.
const MIN_CHUNK_ROWS: u64 = 1 << 20;
const MAX_CHUNK_ROWS: u64 = 64 << 20;
/// How long a waiting caller waits for one chunk before looking at the
/// others, which may have finished first.
const CHUNK_WAIT_SLICE: Duration = Duration::from_millis(10);

pub struct QueryEngine {
    runtime: RuntimeHandle,
    sort_budget: SortBudget,
    group_budget: GroupBudget,
}

/// A running query. A query that joins tables or uses subqueries first
/// prepares its rows on another thread (ADR 0009), then runs like any other.
pub struct QueryExecution {
    generation_id: GenerationId,
    stage: Stage,
    cancelled: bool,
    /// Rows to skip once joins and subqueries are prepared.
    pending_skip: u64,
}

enum Stage {
    Preparing {
        task: PrepTask,
        /// The query to run on the prepared rows.
        template: LogicalPlan,
        runtime: RuntimeHandle,
        sort_budget: SortBudget,
        group_budget: GroupBudget,
    },
    Running(Box<Running>),
}

struct Running {
    runtime: RuntimeHandle,
    sort_budget: SortBudget,
    group_budget: GroupBudget,
    plan: PhysicalPlan,
    generation_id: GenerationId,
    pending: Option<PageTask>,
    in_flight: Option<InFlight>,
    buffered: VecDeque<(TaskId, RecordBatch)>,
    /// Source row the next filtered read resumes from.
    next_filter_row: u64,
    remaining: Option<usize>,
    finished: bool,
    cancelled: bool,
    scheduled_reads: usize,
    sort_submitted: bool,
    /// A sort that spilled to disk; its rows are read a page at a time.
    sort_merge: Option<Arc<Mutex<SortMerge>>>,
    /// Result rows still to drop for a jump ahead (`skip_rows`).
    skip: u64,
    /// Result rows dropped and not yet reported (`take_skipped_rows`).
    skipped: u64,
    /// The scan of a query without sort or aggregate: one open reader per run of
    /// row groups, kept between reads (made at the first read).
    scan_cursor: Option<Arc<Mutex<ScanCursor>>>,
    aggregate_submitted: bool,
    /// An aggregate read in chunks on several workers.
    chunked: Option<ChunkedRead>,
}

/// An aggregate read in chunks of row groups on several workers at once.
/// `SELECT COUNT(*) … WHERE …` counts the filter's matches as the grid's
/// match count does, and adds them up: it copies no rows, and row groups the
/// statistics settle aren't read at all. Any other aggregate (except those
/// that keep every value: `MEDIAN`, the quantiles) computes each chunk's
/// groups and merges them in file order, so groups come in the order of their
/// first rows, as from one pass (ADR 0035).
struct ChunkedRead {
    work: ChunkWork,
    chunks: Vec<Range<usize>>,
    next_chunk: usize,
    /// At most this many chunks are read at once.
    parallel: usize,
    /// Chunks being read: the chunk's index, its rows, its first source row,
    /// its task.
    running: Vec<(usize, u64, u64, PageTask)>,
    /// Source rows in the chunks finished so far.
    counted_rows: u64,
    /// The task of the last chunk finished, for the result batch.
    last_task: Option<TaskId>,
}

enum ChunkWork {
    Count {
        filter: FilterExpr,
        matches: u64,
    },
    Aggregate {
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
        /// The chunks before `next_merge`, merged.
        merged: Option<Box<PartialAggregate>>,
        /// Chunks finished before an earlier one, by index. A chunk is only
        /// started within `parallel` of `next_merge`, so these, the running
        /// ones and `merged` are at most `parallel + 1` group budgets.
        waiting: BTreeMap<usize, PartialAggregate>,
        next_merge: usize,
    },
}

impl ChunkedRead {
    fn count(source: &ParquetSource, filter: FilterExpr, workers: usize) -> Self {
        Self::new(source, ChunkWork::Count { filter, matches: 0 }, workers)
    }

    /// `None` when the source makes one chunk: it is read as one task.
    fn aggregate(
        source: &ParquetSource,
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
        workers: usize,
    ) -> Option<Self> {
        let work = ChunkWork::Aggregate {
            filter,
            aggregate,
            budget,
            merged: None,
            waiting: BTreeMap::new(),
            next_merge: 0,
        };
        let read = Self::new(source, work, workers);
        (read.chunks.len() > 1).then_some(read)
    }

    fn new(source: &ParquetSource, work: ChunkWork, workers: usize) -> Self {
        let parallel = workers.saturating_sub(CHUNK_FREE_WORKERS).max(1);
        let chunk_rows = (source.row_count() / (parallel as u64 * CHUNKS_PER_WORKER))
            .clamp(MIN_CHUNK_ROWS, MAX_CHUNK_ROWS);
        Self::with_chunk_rows(source, work, parallel, chunk_rows)
    }

    fn with_chunk_rows(
        source: &ParquetSource,
        work: ChunkWork,
        parallel: usize,
        chunk_rows: u64,
    ) -> Self {
        let chunks = source.row_group_chunks(chunk_rows);
        Self {
            work,
            parallel: parallel.clamp(1, chunks.len().max(1)),
            chunks,
            next_chunk: 0,
            running: Vec::new(),
            counted_rows: 0,
            last_task: None,
        }
    }

    fn is_done(&self) -> bool {
        self.next_chunk >= self.chunks.len() && self.running.is_empty()
    }

    /// Submits chunks until `parallel` run; a full queue is tried again later.
    fn submit(
        &mut self,
        runtime: &RuntimeHandle,
        source: &Arc<ParquetSource>,
        generation_id: GenerationId,
    ) -> Result<()> {
        while self.running.len() < self.parallel {
            let Some(chunk) = self.chunks.get(self.next_chunk).cloned() else {
                break;
            };
            let row_groups = source.row_groups();
            let first_row = row_groups.get(chunk.start).map_or(0, |info| info.first_row);
            let rows = chunk
                .clone()
                .filter_map(|index| row_groups.get(index))
                .map(|info| info.row_count)
                .sum::<u64>();
            let submitted = match &self.work {
                ChunkWork::Count { filter, .. } => runtime.submit_match_counts_in(
                    Arc::clone(source),
                    filter.clone(),
                    chunk,
                    generation_id,
                ),
                ChunkWork::Aggregate {
                    filter,
                    aggregate,
                    budget,
                    next_merge,
                    ..
                } => {
                    // A chunk far ahead of the merge would wait, holding its groups.
                    if self.next_chunk >= next_merge + self.parallel {
                        break;
                    }
                    runtime.submit_aggregated_in(
                        Arc::clone(source),
                        filter.clone(),
                        aggregate.clone(),
                        *budget,
                        chunk,
                        generation_id,
                    )
                }
            };
            match submitted {
                Ok(task) => {
                    self.running.push((self.next_chunk, rows, first_row, task));
                    self.next_chunk += 1;
                }
                Err(SubmitError::QueueFull) => break,
                Err(error) => return Err(error).context("submit an aggregate's chunk"),
            }
        }
        Ok(())
    }

    /// Takes the results of the chunks that have finished.
    fn collect(&mut self) -> Result<()> {
        let mut index = 0;
        while let Some((_, _, _, task)) = self.running.get(index) {
            match task.try_recv() {
                Ok(response) => self.finish_chunk(index, response)?,
                Err(TryRecvError::Empty) => index += 1,
                Err(TryRecvError::Disconnected) => {
                    bail!("query runtime response channel disconnected")
                }
            }
        }
        Ok(())
    }

    /// Waits up to `timeout` for the oldest chunk, or sleeps when none runs
    /// (the queue was full).
    fn wait(&mut self, timeout: Duration) -> Result<()> {
        let Some((_, _, _, task)) = self.running.first() else {
            std::thread::sleep(timeout);
            return Ok(());
        };
        match task.recv_timeout(timeout) {
            Ok(response) => self.finish_chunk(0, response),
            Err(RecvTimeoutError::Timeout) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => {
                bail!("query runtime response channel disconnected")
            }
        }
    }

    fn finish_chunk(&mut self, index: usize, response: pavi_runtime::PageResponse) -> Result<()> {
        let (chunk, rows, _, _) = self.running.remove(index);
        match (response.outcome, &mut self.work) {
            (PageOutcome::Counted(counts), ChunkWork::Count { matches, .. }) => {
                *matches = matches
                    .checked_add(counts.iter().sum::<u64>())
                    .context("COUNT overflow")?;
            }
            (
                PageOutcome::Aggregated(part),
                ChunkWork::Aggregate {
                    merged,
                    waiting,
                    next_merge,
                    ..
                },
            ) => {
                waiting.insert(chunk, part);
                while let Some(part) = waiting.remove(next_merge) {
                    match merged {
                        Some(merged) => merged.merge(part)?,
                        None => *merged = Some(Box::new(part)),
                    }
                    *next_merge += 1;
                }
            }
            (PageOutcome::Cancelled, _) => {
                bail!("query task {} was cancelled", response.task_id.0)
            }
            (PageOutcome::ReadFailed(error), _) => {
                return Err(error).context(format!("query task {} failed", response.task_id.0));
            }
            _ => bail!("runtime returned another task's outcome for an aggregate's chunk"),
        }
        self.counted_rows += rows;
        self.last_task = Some(response.task_id);
        Ok(())
    }

    /// The aggregate's result once every chunk is done.
    fn result(
        &mut self,
        source: &ParquetSource,
        plan_aggregate: &AggregateSpec,
        budget: GroupBudget,
    ) -> Result<RecordBatch> {
        match &mut self.work {
            ChunkWork::Count { matches, .. } => {
                source.counted_rows_result(plan_aggregate, budget, *matches)
            }
            ChunkWork::Aggregate {
                merged, waiting, ..
            } => {
                if !waiting.is_empty() {
                    bail!("an aggregate's chunk was left unmerged");
                }
                merged
                    .take()
                    .map(|merged| *merged)
                    .context("an aggregate read no chunks")?
                    .finish()
            }
        }
    }

    /// Source rows read so far, all chunks together.
    fn scanned_rows(&self) -> u64 {
        let in_flight = self
            .running
            .iter()
            .map(|(_, rows, first_row, task)| {
                task.progress()
                    .scanned_rows()
                    .saturating_sub(*first_row)
                    .min(*rows)
            })
            .sum::<u64>();
        self.counted_rows.saturating_add(in_flight)
    }

    fn cancel(&self) {
        for (_, _, _, task) in &self.running {
            task.cancel();
        }
    }
}

#[derive(Debug)]
pub struct QueryBatch {
    pub task_id: TaskId,
    pub generation_id: GenerationId,
    pub batch: RecordBatch,
}

/// Nonblocking state returned while incrementally driving a query from an event loop.
pub enum QueryPoll {
    Batch(QueryBatch),
    Pending,
    Finished,
}

enum InFlight {
    Filtered,
    Sorted,
    SortMerge,
    Aggregate,
    /// Rows of a scan dropped in the worker.
    SkipScan,
    /// Rows of a spilled sort dropped in the worker.
    SkipMerge,
}

impl QueryEngine {
    pub fn new(runtime: &Runtime) -> Self {
        Self::from_handle(runtime.handle())
    }

    /// Builds a query engine for a background consumer sharing an existing runtime.
    pub fn from_handle(runtime: RuntimeHandle) -> Self {
        Self {
            runtime,
            sort_budget: SortBudget::default(),
            group_budget: GroupBudget::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_sort_budget(runtime: &Runtime, sort_budget: SortBudget) -> Self {
        Self {
            runtime: runtime.handle(),
            sort_budget,
            group_budget: GroupBudget::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_group_budget(runtime: &Runtime, group_budget: GroupBudget) -> Self {
        Self {
            runtime: runtime.handle(),
            sort_budget: SortBudget::default(),
            group_budget,
        }
    }

    pub fn execute(
        &self,
        logical: &LogicalPlan,
        generation_id: GenerationId,
    ) -> Result<QueryExecution> {
        if let Some(prepared) = logical.prepared() {
            Planner::validate(logical)?;
            let task = PrepTask::start(Arc::clone(&prepared.prep), self.runtime.clone())?;
            return Ok(QueryExecution {
                generation_id,
                stage: Stage::Preparing {
                    task,
                    template: logical.clone(),
                    runtime: self.runtime.clone(),
                    sort_budget: self.sort_budget,
                    group_budget: self.group_budget,
                },
                cancelled: false,
                pending_skip: 0,
            });
        }
        Ok(QueryExecution {
            generation_id,
            stage: Stage::Running(Box::new(Running::start(
                logical,
                self.runtime.clone(),
                self.sort_budget,
                self.group_budget,
                generation_id,
            )?)),
            cancelled: false,
            pending_skip: 0,
        })
    }

    /// Runs a filtered scan (a filter, with or without a projection, and no
    /// sort, aggregate, limit, join or subquery) from source row `start_row`
    /// instead of the start of the file. The rows before it are not read, so a
    /// result can be entered part-way: with per-row-group match counts
    /// (`RuntimeHandle::submit_match_counts`), starting at a row group's first
    /// row starts the result at that group's first match.
    pub fn execute_from_row(
        &self,
        logical: &LogicalPlan,
        start_row: u64,
        generation_id: GenerationId,
    ) -> Result<QueryExecution> {
        if logical.prepared().is_some() {
            bail!("a query that joins tables or uses subqueries can't start part-way");
        }
        let plan = Planner::plan(logical)?;
        if plan.filter.is_none()
            || !plan.sort.is_empty()
            || plan.aggregate.is_some()
            || plan.limit.is_some()
        {
            bail!("only a filtered scan without sort, aggregate or limit can start part-way");
        }
        let row_count = plan.source.row_count();
        if start_row > row_count {
            bail!("start row {start_row} is past the {row_count} rows of the file");
        }
        let mut running = Running::new(
            plan,
            self.runtime.clone(),
            self.sort_budget,
            self.group_budget,
            generation_id,
        );
        running.next_filter_row = start_row;
        if start_row == row_count {
            running.finished = true;
        }
        running.schedule_first()?;
        Ok(QueryExecution {
            generation_id,
            stage: Stage::Running(Box::new(running)),
            cancelled: false,
            pending_skip: 0,
        })
    }

    pub fn output_schema(&self, logical: &LogicalPlan) -> Result<SchemaRef> {
        Planner::validate(logical)
    }
}

impl QueryExecution {
    pub fn generation_id(&self) -> GenerationId {
        self.generation_id
    }

    /// Source rows the scan in flight has passed, or `None` when no filter, sort
    /// or aggregate scan is running. It is a position in the file: divide by the
    /// file's row count for a fraction.
    pub fn scanned_rows(&self) -> Option<u64> {
        match &self.stage {
            Stage::Running(running) => running.scanned_rows(),
            Stage::Preparing { .. } => None,
        }
    }

    /// While joined or subquery rows are being prepared, the share done (0 to 1).
    pub fn preparing_progress(&self) -> Option<f32> {
        match &self.stage {
            Stage::Preparing { task, .. } => Some(task.progress()),
            Stage::Running(_) => None,
        }
    }

    pub fn cancellation_token(&self) -> Option<CancellationToken> {
        match &self.stage {
            Stage::Running(running) => running.cancellation_token(),
            Stage::Preparing { .. } => None,
        }
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        match &mut self.stage {
            Stage::Running(running) => running.cancel(),
            Stage::Preparing { task, .. } => task.cancel(),
        }
    }

    pub fn next_batch(&mut self) -> Result<Option<QueryBatch>> {
        loop {
            if self.cancelled {
                bail!("query execution was cancelled");
            }
            match &mut self.stage {
                Stage::Running(running) => return running.next_batch(),
                Stage::Preparing { task, .. } => {
                    let relation = task.recv()?;
                    self.start(relation)?;
                }
            }
        }
    }

    /// Polls for one next batch without waiting for a runtime response.
    pub fn poll_next_batch(&mut self) -> Result<QueryPoll> {
        self.next_batch_within(None)
    }

    /// Drops the next `rows` result rows, counted from the rows handed out so
    /// far and those already dropped, without handing them out: for a jump
    /// ahead, the workers read past them in large steps instead of one batch
    /// per poll. It replaces a skip still under way (a newer jump). Take
    /// [`Self::take_skipped_rows`] first, then ask; it says how many rows
    /// were dropped (fewer at the end of the result). An aggregate's result,
    /// one bounded batch that `HAVING` may thin, is not skipped: its rows come
    /// as before.
    pub fn skip_rows(&mut self, rows: u64) {
        match &mut self.stage {
            Stage::Running(running) => running.skip_rows(rows),
            Stage::Preparing { .. } => self.pending_skip = rows,
        }
    }

    /// Moves a plain scan (a filter, without sort or aggregate) on to source
    /// row `row`, when the caller knows the rows before it hold no more
    /// results: a filter's match count says so. A read under way is dropped;
    /// its worker stops at its next batch. Does nothing for other results,
    /// while rows are being skipped, or when the scan is already there.
    pub fn resume_scan_at(&mut self, row: u64) {
        if let Stage::Running(running) = &mut self.stage {
            running.resume_scan_at(row);
        }
    }

    /// Result rows dropped by [`Self::skip_rows`] since the last call.
    pub fn take_skipped_rows(&mut self) -> u64 {
        match &mut self.stage {
            Stage::Running(running) => std::mem::take(&mut running.skipped),
            Stage::Preparing { .. } => 0,
        }
    }

    /// The next batch as soon as it arrives, or [`QueryPoll::Pending`] after at
    /// most about `timeout`. For a background loop that also shows progress or
    /// checks for a cancel: it wakes for each batch instead of sleeping a fixed
    /// time between polls. Never call it on the UI thread.
    pub fn wait_next_batch(&mut self, timeout: Duration) -> Result<QueryPoll> {
        self.next_batch_within(Some(Instant::now() + timeout))
    }

    /// `poll_next_batch` without a deadline, `wait_next_batch` with one.
    fn next_batch_within(&mut self, deadline: Option<Instant>) -> Result<QueryPoll> {
        loop {
            if self.cancelled {
                bail!("query execution was cancelled");
            }
            match &mut self.stage {
                Stage::Running(running) => return running.next_batch_within(deadline),
                Stage::Preparing { task, .. } => {
                    let prepared = match deadline {
                        None => task.try_recv()?,
                        Some(deadline) => task.recv_timeout(time_left(deadline))?,
                    };
                    match prepared {
                        Some(relation) => self.start(relation)?,
                        None => return Ok(QueryPoll::Pending),
                    }
                }
            }
        }
    }

    pub fn scheduled_reads(&self) -> usize {
        match &self.stage {
            Stage::Running(running) => running.scheduled_reads(),
            Stage::Preparing { .. } => 0,
        }
    }

    /// Runs the query on the rows its preparation produced.
    fn start(&mut self, relation: crate::prep::Relation) -> Result<()> {
        let Stage::Preparing {
            template,
            runtime,
            sort_budget,
            group_budget,
            ..
        } = &self.stage
        else {
            return Ok(());
        };
        let plan = template.bind(&relation)?;
        let mut running = Running::start(
            &plan,
            runtime.clone(),
            *sort_budget,
            *group_budget,
            self.generation_id,
        )?;
        running.skip_rows(std::mem::take(&mut self.pending_skip));
        self.stage = Stage::Running(Box::new(running));
        Ok(())
    }
}

/// Applies a plan's output step to a result batch: the aliases, then `HAVING`
/// and the sort of the result's columns. The planner allows those two only
/// on an aggregate, whose whole result is this one batch, bounded by its
/// group budget.
fn shape_output(output: Option<&Output>, batch: RecordBatch) -> Result<RecordBatch> {
    let Some(output) = output else {
        return Ok(batch);
    };
    // Calculated columns first, one batch at a time (ADR 0013).
    let batch = match &output.columns {
        Some(columns) => {
            let schema = output
                .computed_schema(batch.schema_ref())?
                .context("calculated columns have no schema")?;
            let arrays = columns
                .iter()
                .map(|column| column.evaluate(&batch))
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new_with_options(
                schema,
                arrays,
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
            )?
        }
        None => batch,
    };
    let mut batch = if output.renames() {
        RecordBatch::try_new(output.rename(batch.schema_ref())?, batch.columns().to_vec())?
    } else {
        batch
    };
    if let Some(having) = &output.having {
        let mask = having
            .to_filter(batch.schema_ref())?
            .evaluate_batch(&batch)
            .context("evaluate HAVING")?;
        batch = arrow_select::filter::filter_record_batch(&batch, &mask)?;
    }
    if !output.sort.is_empty() && batch.num_rows() > 1 {
        let mut keys = output
            .sort
            .iter()
            .map(|key| {
                Ok(arrow_ord::sort::SortColumn {
                    values: Arc::clone(
                        batch
                            .columns()
                            .get(key.column)
                            .context("ORDER BY column is out of range")?,
                    ),
                    options: Some(arrow_schema::SortOptions {
                        descending: key.direction == parquet_reader::SortDirection::Descending,
                        nulls_first: key.nulls == parquet_reader::NullOrder::First,
                    }),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // Ties keep the order the groups were first seen in.
        let rows = u32::try_from(batch.num_rows()).context("aggregate result is too large")?;
        keys.push(arrow_ord::sort::SortColumn {
            values: Arc::new(arrow_array::UInt32Array::from_iter_values(0..rows)),
            options: None,
        });
        let order = arrow_ord::sort::lexsort_to_indices(&keys, None)?;
        batch = arrow_select::take::take_record_batch(&batch, &order)?;
    }
    Ok(batch)
}

impl Running {
    fn start(
        logical: &LogicalPlan,
        runtime: RuntimeHandle,
        sort_budget: SortBudget,
        group_budget: GroupBudget,
        generation_id: GenerationId,
    ) -> Result<Self> {
        let plan = Planner::plan(logical)?;
        let mut execution = Self::new(plan, runtime, sort_budget, group_budget, generation_id);
        execution.schedule_first()?;
        Ok(execution)
    }

    fn new(
        plan: PhysicalPlan,
        runtime: RuntimeHandle,
        sort_budget: SortBudget,
        group_budget: GroupBudget,
        generation_id: GenerationId,
    ) -> Self {
        Running {
            runtime,
            sort_budget,
            group_budget,
            remaining: plan.limit,
            plan,
            generation_id,
            pending: None,
            in_flight: None,
            buffered: VecDeque::new(),
            next_filter_row: 0,
            finished: false,
            cancelled: false,
            scheduled_reads: 0,
            sort_submitted: false,
            sort_merge: None,
            skip: 0,
            skipped: 0,
            scan_cursor: None,
            aggregate_submitted: false,
            chunked: None,
        }
    }

    /// Submits the first read; a full queue is retried by the first poll.
    fn schedule_first(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        if let Err(error) = self.schedule_next()
            && !is_queue_full(&error)
        {
            return Err(error);
        }
        Ok(())
    }

    /// Source rows the scan in flight has passed, or `None` when no filter, sort
    /// or aggregate scan is running. It is a position in the file: divide by the
    /// file's row count for a fraction.
    pub fn scanned_rows(&self) -> Option<u64> {
        if let Some(chunked) = &self.chunked {
            return Some(chunked.scanned_rows());
        }
        let task = self.pending.as_ref()?;
        match self.in_flight.as_ref()? {
            InFlight::Filtered | InFlight::SkipScan => {
                Some(task.progress().scanned_rows().max(self.next_filter_row))
            }
            InFlight::Sorted | InFlight::Aggregate => Some(task.progress().scanned_rows()),
            InFlight::SortMerge | InFlight::SkipMerge => None,
        }
    }

    pub fn cancellation_token(&self) -> Option<CancellationToken> {
        self.pending
            .as_ref()
            .or_else(|| {
                self.chunked
                    .as_ref()
                    .and_then(|chunked| chunked.running.first().map(|(_, _, _, task)| task))
            })
            .map(PageTask::cancellation_token)
    }

    pub fn cancel(&mut self) {
        self.cancelled = true;
        if let Some(task) = &self.pending {
            task.cancel();
        }
        if let Some(chunked) = &self.chunked {
            chunked.cancel();
        }
    }

    /// Moves a chunked read on: takes the chunks that finished, submits
    /// more, and waits for them until `deadline` (not at all without one).
    /// `true` once the read is done and its result buffered.
    fn drive_chunked(&mut self, deadline: Option<Instant>) -> Result<bool> {
        loop {
            let Some(chunked) = self.chunked.as_mut() else {
                return Ok(true);
            };
            chunked.collect()?;
            chunked.submit(&self.runtime, &self.plan.source, self.generation_id)?;
            if chunked.is_done() {
                let aggregate = self
                    .plan
                    .aggregate
                    .as_ref()
                    .context("a chunked aggregate lost its aggregate")?;
                let batch = chunked.result(&self.plan.source, aggregate, self.group_budget)?;
                let task_id = chunked.last_task;
                self.chunked = None;
                self.finished = true;
                self.buffered
                    .push_back((task_id.unwrap_or(TaskId(0)), batch));
                return Ok(true);
            }
            let Some(deadline) = deadline else {
                return Ok(false);
            };
            let left = time_left(deadline);
            if left.is_zero() {
                return Ok(false);
            }
            chunked.wait(left.min(CHUNK_WAIT_SLICE))?;
        }
    }

    pub fn next_batch(&mut self) -> Result<Option<QueryBatch>> {
        loop {
            if self.cancelled {
                bail!("query execution was cancelled");
            }
            self.skip_buffered();
            if let Some((task_id, batch)) = self.buffered.pop_front() {
                let batch = shape_output(self.plan.output.as_ref(), batch)?;
                return Ok(self.apply_limit((task_id, batch)));
            }
            if self.finished {
                return Ok(None);
            }

            self.schedule_next()?;
            if self.finished {
                return Ok(None);
            }
            if self.chunked.is_some() {
                while !self.drive_chunked(Some(Instant::now() + CHUNK_WAIT_SLICE))? {}
                continue;
            }

            let task = self
                .pending
                .take()
                .context("query execution has no pending runtime task")?;
            let response = task.recv().context("receive query runtime response")?;
            let in_flight = self
                .in_flight
                .take()
                .context("query execution lost its pending read")?;

            match response.outcome {
                PageOutcome::Loaded(_) => bail!("runtime returned a page for a query read"),
                PageOutcome::Batch(batch) => {
                    self.buffer_batch(batch, in_flight, response.task_id)?
                }
                PageOutcome::Batches(batches) => {
                    self.buffer_batches(batches, in_flight, response.task_id)?
                }
                PageOutcome::SortSpilled(merge) => self.start_merge(merge, in_flight)?,
                PageOutcome::Merged { batches, finished } => {
                    self.buffer_merged(batches, finished, in_flight, response.task_id)?
                }
                PageOutcome::Filtered(window) => {
                    self.buffer_filtered(window, in_flight, response.task_id)?
                }
                PageOutcome::Skipped {
                    rows,
                    next_row,
                    finished,
                } => self.buffer_skipped(rows, next_row, finished, in_flight)?,
                PageOutcome::Counted(_) => bail!("runtime returned match counts for a query read"),
                PageOutcome::Checked(_)
                | PageOutcome::FoundText(_)
                | PageOutcome::Aggregated(_) => {
                    bail!("runtime returned another task's outcome for a query read")
                }
                PageOutcome::Cancelled => bail!("query task {} was cancelled", response.task_id.0),
                PageOutcome::ReadFailed(error) => {
                    return Err(error).context(format!("query task {} failed", response.task_id.0));
                }
            }
        }
    }

    /// The next batch, waiting for a runtime response until `deadline` (not
    /// at all without one).
    fn next_batch_within(&mut self, deadline: Option<Instant>) -> Result<QueryPoll> {
        loop {
            if self.cancelled {
                bail!("query execution was cancelled");
            }
            self.skip_buffered();
            if let Some((task_id, batch)) = self.buffered.pop_front() {
                let batch = shape_output(self.plan.output.as_ref(), batch)?;
                return Ok(self
                    .apply_limit((task_id, batch))
                    .map_or(QueryPoll::Finished, QueryPoll::Batch));
            }
            if self.finished {
                return Ok(QueryPoll::Finished);
            }

            if let Err(error) = self.schedule_next() {
                if is_queue_full(&error) {
                    // The workers are busy with other reads; a waiting caller
                    // waits here rather than asking again at once.
                    if let Some(deadline) = deadline {
                        std::thread::sleep(time_left(deadline));
                    }
                    return Ok(QueryPoll::Pending);
                }
                return Err(error);
            }
            if self.finished {
                return Ok(QueryPoll::Finished);
            }
            if self.chunked.is_some() {
                if self.drive_chunked(deadline)? {
                    continue;
                }
                return Ok(QueryPoll::Pending);
            }
            let task = self
                .pending
                .as_ref()
                .context("query execution has no pending runtime task")?;
            let received = match deadline {
                None => task.try_recv().map_err(|error| match error {
                    TryRecvError::Empty => None,
                    TryRecvError::Disconnected => Some(()),
                }),
                Some(deadline) => {
                    task.recv_timeout(time_left(deadline))
                        .map_err(|error| match error {
                            RecvTimeoutError::Timeout => None,
                            RecvTimeoutError::Disconnected => Some(()),
                        })
                }
            };
            let response = match received {
                Ok(response) => response,
                Err(None) => return Ok(QueryPoll::Pending),
                Err(Some(())) => {
                    self.pending = None;
                    self.in_flight = None;
                    bail!("query runtime response channel disconnected");
                }
            };
            self.pending = None;
            let in_flight = self
                .in_flight
                .take()
                .context("query execution lost its pending read")?;

            match response.outcome {
                PageOutcome::Loaded(_) => bail!("runtime returned a page for a query read"),
                PageOutcome::Batch(batch) => {
                    self.buffer_batch(batch, in_flight, response.task_id)?
                }
                PageOutcome::Batches(batches) => {
                    self.buffer_batches(batches, in_flight, response.task_id)?
                }
                PageOutcome::SortSpilled(merge) => self.start_merge(merge, in_flight)?,
                PageOutcome::Merged { batches, finished } => {
                    self.buffer_merged(batches, finished, in_flight, response.task_id)?
                }
                PageOutcome::Filtered(window) => {
                    self.buffer_filtered(window, in_flight, response.task_id)?
                }
                PageOutcome::Skipped {
                    rows,
                    next_row,
                    finished,
                } => self.buffer_skipped(rows, next_row, finished, in_flight)?,
                PageOutcome::Counted(_) => bail!("runtime returned match counts for a query read"),
                PageOutcome::Checked(_)
                | PageOutcome::FoundText(_)
                | PageOutcome::Aggregated(_) => {
                    bail!("runtime returned another task's outcome for a query read")
                }
                PageOutcome::Cancelled => bail!("query task {} was cancelled", response.task_id.0),
                PageOutcome::ReadFailed(error) => {
                    return Err(error).context(format!("query task {} failed", response.task_id.0));
                }
            }
        }
    }

    pub fn scheduled_reads(&self) -> usize {
        self.scheduled_reads
    }

    fn buffer_batch(
        &mut self,
        batch: RecordBatch,
        in_flight: InFlight,
        task_id: TaskId,
    ) -> Result<()> {
        match in_flight {
            InFlight::Filtered => bail!("runtime returned a plain batch for a filtered query read"),
            InFlight::Aggregate => self.finished = true,
            InFlight::Sorted | InFlight::SortMerge => {
                bail!("runtime returned one batch for a sorted query read")
            }
            InFlight::SkipScan | InFlight::SkipMerge => {
                bail!("runtime returned a batch for a read that skips rows")
            }
        }
        if batch.num_rows() > 0 {
            self.buffered.push_back((task_id, batch));
        }
        Ok(())
    }

    fn buffer_filtered(
        &mut self,
        window: FilteredWindow,
        in_flight: InFlight,
        task_id: TaskId,
    ) -> Result<()> {
        if !matches!(in_flight, InFlight::Filtered) {
            bail!("runtime returned a filtered window for a non-filter query read");
        }
        if window.next_row < self.next_filter_row {
            bail!("filtered read moved backwards");
        }
        self.next_filter_row = window.next_row;
        if window.next_row >= self.plan.source.row_count() {
            self.finished = true;
        }
        if window.batch.num_rows() > 0 {
            self.buffered.push_back((task_id, window.batch));
        }
        Ok(())
    }

    /// See `QueryExecution::resume_scan_at`.
    fn resume_scan_at(&mut self, row: u64) {
        if self.finished
            || self.skip > 0
            || self.plan.aggregate.is_some()
            || !self.plan.sort.is_empty()
        {
            return;
        }
        let row = row.min(self.plan.source.row_count());
        if row <= self.next_filter_row {
            return;
        }
        if matches!(self.in_flight, Some(InFlight::Filtered)) {
            if let Some(task) = self.pending.take() {
                task.cancel();
            }
            self.in_flight = None;
        }
        // A new cursor starts at `row` with the next read.
        self.scan_cursor = None;
        self.next_filter_row = row;
        if row >= self.plan.source.row_count() {
            self.finished = true;
        }
    }

    /// Drops the next `rows` result rows (see `QueryExecution::skip_rows`);
    /// an aggregate's rows are not skipped.
    fn skip_rows(&mut self, rows: u64) {
        if self.plan.aggregate.is_none() {
            self.skip = rows;
        }
    }

    /// Drops rows still to skip from the batches already received, and from
    /// the LIMIT they count against.
    fn skip_buffered(&mut self) {
        while self.skip > 0 {
            let Some((task_id, batch)) = self.buffered.pop_front() else {
                return;
            };
            let count = batch.num_rows();
            let mut take = usize::try_from(self.skip).unwrap_or(usize::MAX).min(count);
            if let Some(remaining) = &mut self.remaining {
                take = take.min(*remaining);
                *remaining -= take;
            }
            self.skip -= take as u64;
            self.skipped += take as u64;
            if self.remaining == Some(0) {
                // Nothing lies past the LIMIT to skip to.
                self.finished = true;
                self.buffered.clear();
                self.skip = 0;
                return;
            }
            if take < count {
                self.buffered
                    .push_front((task_id, batch.slice(take, count - take)));
            }
        }
    }

    fn buffer_skipped(
        &mut self,
        rows: u64,
        next_row: Option<u64>,
        finished: bool,
        in_flight: InFlight,
    ) -> Result<()> {
        if !matches!(in_flight, InFlight::SkipScan | InFlight::SkipMerge) {
            bail!("runtime returned skipped rows for a read that skips none");
        }
        self.skip = self.skip.saturating_sub(rows);
        self.skipped = self.skipped.saturating_add(rows);
        if let Some(remaining) = &mut self.remaining {
            *remaining = remaining.saturating_sub(usize::try_from(rows).unwrap_or(usize::MAX));
            if *remaining == 0 {
                self.finished = true;
            }
        }
        if let Some(next_row) = next_row {
            if next_row < self.next_filter_row {
                bail!("skipped scan moved backwards");
            }
            self.next_filter_row = next_row;
            if next_row >= self.plan.source.row_count() {
                self.finished = true;
            }
        }
        if finished {
            self.finished = true;
            // Dropping the merge deletes its spill files.
            self.sort_merge = None;
        }
        if self.finished {
            self.skip = 0;
        }
        Ok(())
    }

    fn start_merge(&mut self, merge: Arc<Mutex<SortMerge>>, in_flight: InFlight) -> Result<()> {
        if !matches!(in_flight, InFlight::Sorted) {
            bail!("runtime returned a spilled sort for a non-sort query read");
        }
        self.sort_merge = Some(merge);
        Ok(())
    }

    fn buffer_merged(
        &mut self,
        batches: Vec<RecordBatch>,
        finished: bool,
        in_flight: InFlight,
        task_id: TaskId,
    ) -> Result<()> {
        if !matches!(in_flight, InFlight::SortMerge) {
            bail!("runtime returned merged rows for a non-merge query read");
        }
        self.buffered.extend(
            batches
                .into_iter()
                .filter(|batch| batch.num_rows() > 0)
                .map(|batch| (task_id, batch)),
        );
        if finished {
            self.finished = true;
            // Dropping the merge deletes its spill files.
            self.sort_merge = None;
        }
        Ok(())
    }

    fn buffer_batches(
        &mut self,
        batches: Vec<RecordBatch>,
        in_flight: InFlight,
        task_id: TaskId,
    ) -> Result<()> {
        if !matches!(in_flight, InFlight::Sorted) {
            bail!("runtime returned sorted batches for a non-sort query read");
        }
        self.buffered.extend(
            batches
                .into_iter()
                .filter(|batch| batch.num_rows() > 0)
                .map(|batch| (task_id, batch)),
        );
        self.finished = true;
        Ok(())
    }

    fn apply_limit(&mut self, (task_id, batch): (TaskId, RecordBatch)) -> Option<QueryBatch> {
        let rows = self.remaining.unwrap_or(usize::MAX).min(batch.num_rows());
        if let Some(remaining) = &mut self.remaining {
            *remaining -= rows;
            if *remaining == 0 {
                self.finished = true;
                self.buffered.clear();
            }
        }
        (rows > 0).then(|| QueryBatch {
            task_id,
            generation_id: self.generation_id,
            batch: batch.slice(0, rows),
        })
    }

    fn schedule_next(&mut self) -> Result<()> {
        if self.finished || self.pending.is_some() {
            return Ok(());
        }
        let row_count = self.remaining.unwrap_or(PAGE_LEN).min(PAGE_LEN);
        if row_count == 0 {
            self.finished = true;
            return Ok(());
        }

        let source = Arc::clone(&self.plan.source);
        let projection = self.plan.projection.clone();
        // Rows to drop in the worker: no further than a LIMIT reaches.
        let skip = self
            .remaining
            .map_or(self.skip, |remaining| self.skip.min(remaining as u64));
        let (task, in_flight) = if let Some(aggregate) = &self.plan.aggregate {
            if self.aggregate_submitted {
                return Ok(());
            }
            if aggregate.counts_rows_only()
                && let Some(filter) = &self.plan.filter
            {
                self.chunked = Some(ChunkedRead::count(
                    &self.plan.source,
                    filter.clone(),
                    self.runtime.worker_count(),
                ));
                self.aggregate_submitted = true;
                self.scheduled_reads += 1;
                return Ok(());
            }
            // COUNT(*) alone comes from the footer; MEDIAN and the quantiles
            // keep every value, which chunks would hold several times over.
            let reads_rows = self.plan.filter.is_some() || !aggregate.counts_rows_only();
            let keeps_values = aggregate
                .expressions()
                .iter()
                .any(|expression| expression.function().keeps_values());
            if reads_rows
                && !keeps_values
                && let Some(chunked) = ChunkedRead::aggregate(
                    &self.plan.source,
                    self.plan.filter.clone(),
                    aggregate.clone(),
                    self.group_budget,
                    self.runtime.worker_count(),
                )
            {
                self.chunked = Some(chunked);
                self.aggregate_submitted = true;
                self.scheduled_reads += 1;
                return Ok(());
            }
            (
                self.runtime.submit_aggregated(
                    source,
                    self.plan.filter.clone(),
                    aggregate.clone(),
                    self.group_budget,
                    self.generation_id,
                ),
                InFlight::Aggregate,
            )
        } else if !self.plan.sort.is_empty() {
            if self.sort_submitted {
                // A spilled sort hands out its rows a page at a time.
                let Some(merge) = &self.sort_merge else {
                    return Ok(());
                };
                if skip > 0 {
                    (
                        self.runtime.submit_sort_merge_skip(
                            source,
                            Arc::clone(merge),
                            skip,
                            self.generation_id,
                        ),
                        InFlight::SkipMerge,
                    )
                } else {
                    (
                        self.runtime.submit_sort_merge(
                            source,
                            Arc::clone(merge),
                            row_count,
                            self.generation_id,
                        ),
                        InFlight::SortMerge,
                    )
                }
            } else {
                (
                    self.runtime.submit_sorted(
                        source,
                        self.plan.filter.clone(),
                        projection,
                        SortedRead {
                            sort: self.plan.sort.clone(),
                            budget: self.sort_budget,
                            limit: self.plan.limit,
                        },
                        self.generation_id,
                    ),
                    InFlight::Sorted,
                )
            }
        } else {
            if self.next_filter_row >= self.plan.source.row_count() {
                self.finished = true;
                return Ok(());
            }
            let cursor = match &self.scan_cursor {
                Some(cursor) => Arc::clone(cursor),
                None => {
                    let cursor = Arc::new(Mutex::new(self.plan.source.scan_cursor(
                        self.plan.filter.clone(),
                        self.next_filter_row,
                        &projection,
                    )?));
                    self.scan_cursor = Some(Arc::clone(&cursor));
                    cursor
                }
            };
            if skip > 0 {
                (
                    self.runtime
                        .submit_cursor_skip(source, cursor, skip, self.generation_id),
                    InFlight::SkipScan,
                )
            } else {
                (
                    self.runtime
                        .submit_cursor(source, cursor, row_count, self.generation_id),
                    InFlight::Filtered,
                )
            }
        };
        let task = task.context("submit query source read")?;
        if matches!(in_flight, InFlight::Sorted) {
            self.sort_submitted = true;
        }
        if matches!(in_flight, InFlight::Aggregate) {
            self.aggregate_submitted = true;
        }
        self.pending = Some(task);
        self.in_flight = Some(in_flight);
        self.scheduled_reads += 1;
        Ok(())
    }
}

/// Time from now until `deadline`, zero once it has passed.
fn time_left(deadline: Instant) -> Duration {
    deadline.saturating_duration_since(Instant::now())
}

fn is_queue_full(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<SubmitError>()
            .is_some_and(|error| *error == SubmitError::QueueFull)
    })
}

#[cfg(test)]
mod tests {
    use std::{fs, fs::File, sync::Arc};

    use arrow_array::{
        Array, BooleanArray, Float64Array, Int32Array, Int64Array, ListArray, RecordBatch,
        StringArray, UInt64Array, types::Int32Type,
    };
    use arrow_schema::{DataType, Field, Schema};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use parquet_reader::ParquetSource;
    use pavi_runtime::{Runtime, RuntimeConfig};
    use tempfile::TempDir;

    use super::*;
    use crate::{AggregateExpr, Filter, GroupBudget, NullOrder, SortBudget, SortDirection};

    /// One page plus ten rows.
    const ROWS: i32 = 4_106;
    const _: () = assert!(PAGE_LEN + 10 == 4_106);

    fn source() -> (TempDir, Arc<ParquetSource>, std::path::PathBuf) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("query.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
            Field::new("enabled", DataType::Boolean, false),
        ]));
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(1_000))
                    .build(),
            ),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int32Array::from_iter_values(0..ROWS)),
                        Arc::new(Int32Array::from_iter_values((0..ROWS).map(|row| row * 10))),
                        Arc::new(BooleanArray::from_iter((0..ROWS).map(|row| row % 2 == 0))),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        (dir, Arc::new(ParquetSource::open(&path).unwrap()), path)
    }

    fn runtime() -> Runtime {
        Runtime::new(RuntimeConfig {
            worker_count: 1,
            queue_capacity: 2,
        })
        .unwrap()
    }

    fn sort_source() -> (TempDir, Arc<ParquetSource>) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("sort.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2))
                    .build(),
            ),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int32Array::from(vec![Some(3), None, Some(1), Some(2)])),
                        Arc::new(StringArray::from(vec![
                            Some("z"),
                            Some("a"),
                            None,
                            Some("a"),
                        ])),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        (dir, Arc::new(ParquetSource::open(path).unwrap()))
    }

    fn aggregate_source() -> (TempDir, Arc<ParquetSource>) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("aggregate.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("category", DataType::Utf8, true),
            Field::new("price", DataType::Int64, true),
        ]));
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(2))
                    .build(),
            ),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(vec![
                            Some("alpha"),
                            Some("beta"),
                            Some("alpha"),
                            None,
                            Some("beta"),
                        ])),
                        Arc::new(Int64Array::from(vec![
                            Some(10),
                            None,
                            Some(20),
                            Some(5),
                            Some(-3),
                        ])),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        (dir, Arc::new(ParquetSource::open(path).unwrap()))
    }

    fn nested_source() -> (TempDir, Arc<ParquetSource>) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("nested-query.parquet");
        let items = ListArray::from_iter_primitive::<Int32Type, _, _>([
            Some(vec![Some(1), Some(2)]),
            Some(vec![]),
        ]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "items",
            items.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(items)]).unwrap();
        let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        (dir, Arc::new(ParquetSource::open(path).unwrap()))
    }

    fn ids(batch: &RecordBatch) -> Vec<i32> {
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    #[test]
    fn scans_pages_without_blocking_execute() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source), GenerationId(1))
            .unwrap();

        assert_eq!(execution.scheduled_reads(), 1);
        let batch = execution.next_batch().unwrap().unwrap();
        assert_eq!(batch.batch.num_rows(), PAGE_LEN);
        assert_eq!(batch.batch.num_columns(), 3);
    }

    #[test]
    fn projects_nested_top_level_columns_through_runtime() {
        let (_dir, source) = nested_source();
        let runtime = runtime();
        let batch = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(Arc::clone(&source)).project(vec![0]),
                GenerationId(42),
            )
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .batch;
        assert!(matches!(batch.column(0).data_type(), DataType::List(_)));
        assert_eq!(batch.num_rows(), 2);

        let error = match QueryEngine::new(&runtime).execute(
            &LogicalPlan::scan(source).filter(Filter::parse("items == 1").unwrap()),
            GenerationId(43),
        ) {
            Ok(_) => panic!("nested scalar filter should be rejected"),
            Err(error) => error,
        };
        assert!(format!("{error:#}").contains("filtering is not supported"));
    }

    #[test]
    fn projects_requested_columns_and_plans_pushdown() {
        let (_dir, source, _) = source();
        let logical = LogicalPlan::scan(source).project(vec![1, 0]);
        let physical = Planner::plan(&logical).unwrap();
        assert_eq!(physical.projected_columns(), &[1, 0]);

        let runtime = runtime();
        let batch = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(1))
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .batch;
        assert_eq!(batch.schema().field(0).name(), "value");
        assert_eq!(batch.schema().field(1).name(), "id");
    }

    #[test]
    fn filters_with_source_pushdown() {
        let (_dir, source, _) = source();
        let filter = Filter::parse("id >= 4100").unwrap();
        let logical = LogicalPlan::scan(source).filter(filter);
        let physical = Planner::plan(&logical).unwrap();
        assert!(physical.filter().is_some());

        let runtime = runtime();
        let batch = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(1))
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .batch;
        assert_eq!(ids(&batch), (4100..ROWS).collect::<Vec<_>>());
    }

    #[test]
    fn reports_scan_progress_only_while_a_scan_is_in_flight() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let rows = source.row_count();

        // A plain scan reports its position too, from its first read on.
        let execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(Arc::clone(&source)), GenerationId(1))
            .unwrap();
        assert!(execution.scanned_rows().is_some());

        // A filter that matches nothing scans the whole file in one read.
        let filtered = LogicalPlan::scan(Arc::clone(&source))
            .filter(Filter::parse("id < 0").unwrap())
            .project(vec![0]);
        let mut execution = QueryEngine::new(&runtime)
            .execute(&filtered, GenerationId(2))
            .unwrap();
        let mut last = 0;
        loop {
            if let Some(scanned) = execution.scanned_rows() {
                assert!(scanned >= last && scanned <= rows, "{scanned} of {rows}");
                last = scanned;
            }
            match execution.poll_next_batch().unwrap() {
                QueryPoll::Finished => break,
                QueryPoll::Pending => std::thread::yield_now(),
                QueryPoll::Batch(_) => {}
            }
        }
        assert_eq!(
            execution.scanned_rows(),
            None,
            "nothing in flight once finished"
        );
    }

    #[test]
    fn limit_stops_after_one_bounded_read() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source).limit(2), GenerationId(1))
            .unwrap();

        assert_eq!(
            ids(&execution.next_batch().unwrap().unwrap().batch),
            vec![0, 1]
        );
        assert!(execution.next_batch().unwrap().is_none());
        assert_eq!(execution.scheduled_reads(), 1);
    }

    #[test]
    fn waits_for_each_batch_instead_of_polling() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let plan = LogicalPlan::scan(Arc::clone(&source))
            .filter(Filter::parse("id >= 3").unwrap())
            .project(vec![0]);
        let mut expected = Vec::new();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(1))
            .unwrap();
        while let Some(batch) = execution.next_batch().unwrap() {
            expected.extend(ids(&batch.batch));
        }

        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(2))
            .unwrap();
        let mut waited = Vec::new();
        let mut calls = 0;
        loop {
            calls += 1;
            match execution
                .wait_next_batch(std::time::Duration::from_secs(5))
                .unwrap()
            {
                QueryPoll::Batch(batch) => waited.extend(ids(&batch.batch)),
                QueryPoll::Finished => break,
                QueryPoll::Pending => {}
            }
        }
        assert_eq!(waited, expected);
        // With a long timeout every call returns a batch or the end: none comes
        // back empty-handed, as a poll would while the read is in flight.
        assert!(
            calls <= expected.len().div_ceil(PAGE_LEN) + 2,
            "{calls} calls"
        );

        // A cancelled query fails at once instead of waiting.
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(3))
            .unwrap();
        execution.cancel();
        assert!(
            execution
                .wait_next_batch(std::time::Duration::from_secs(5))
                .is_err()
        );
    }

    #[test]
    fn executes_scan_filter_projection_limit_through_runtime() {
        let (_dir, source, _) = source();
        let logical = LogicalPlan::scan(source)
            .filter(Filter::parse("id >= 1000").unwrap())
            .project(vec![1])
            .limit(3);
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(9))
            .unwrap();
        let batch = execution.next_batch().unwrap().unwrap();

        assert_eq!(batch.generation_id, GenerationId(9));
        assert_eq!(
            batch
                .batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[10_000, 10_010, 10_020]
        );
        assert!(execution.next_batch().unwrap().is_none());
    }

    #[test]
    fn starts_a_filtered_scan_part_way_through_the_file() {
        let (_dir, source, _) = source();
        let rows = source.row_count();
        let logical = LogicalPlan::scan(Arc::clone(&source))
            .filter(Filter::parse("id >= 0").unwrap())
            .project(vec![0]);
        let runtime = runtime();
        let engine = QueryEngine::new(&runtime);
        let mut execution = engine
            .execute_from_row(&logical, rows - 25, GenerationId(4))
            .unwrap();
        let mut ids = Vec::new();
        while let Some(batch) = execution.next_batch().unwrap() {
            assert_eq!(batch.generation_id, GenerationId(4));
            ids.extend_from_slice(
                batch
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values(),
            );
        }
        let first = i32::try_from(rows - 25).unwrap();
        assert_eq!(ids, (first..first + 25).collect::<Vec<_>>());

        // At the very end there is nothing to read.
        let mut end = engine
            .execute_from_row(&logical, rows, GenerationId(5))
            .unwrap();
        assert!(end.next_batch().unwrap().is_none());

        // Only plain filtered scans can start part-way.
        assert!(
            engine
                .execute_from_row(&logical, rows + 1, GenerationId(6))
                .is_err()
        );
        for plan in [
            LogicalPlan::scan(Arc::clone(&source)).project(vec![0]),
            logical.clone().limit(3),
            logical
                .clone()
                .sort(0, SortDirection::Descending, NullOrder::Last),
        ] {
            assert!(engine.execute_from_row(&plan, 0, GenerationId(7)).is_err());
        }
    }

    #[test]
    fn rejects_invalid_columns_and_filter_types_before_execution() {
        let (_dir, source, _) = source();
        assert!(Planner::plan(&LogicalPlan::scan(source.clone()).project(vec![3])).is_err());
        assert!(
            Planner::plan(
                &LogicalPlan::scan(source).filter(Filter::parse("enabled > true").unwrap())
            )
            .is_err()
        );
    }

    #[test]
    fn returns_empty_results_without_reading_more_pages() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source).filter(Filter::parse("id > 999999").unwrap()),
                GenerationId(1),
            )
            .unwrap();

        assert!(execution.next_batch().unwrap().is_none());
        assert_eq!(execution.scheduled_reads(), 1);
    }

    #[test]
    fn streams_multiple_pages_and_row_groups_without_collecting_them() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source), GenerationId(1))
            .unwrap();
        let mut rows = 0;
        while let Some(batch) = execution.next_batch().unwrap() {
            assert!(batch.batch.num_rows() <= PAGE_LEN);
            rows += batch.batch.num_rows();
        }
        assert_eq!(rows, usize::try_from(ROWS).unwrap());
        assert_eq!(execution.scheduled_reads(), 2);
    }

    #[test]
    fn keeps_only_one_page_of_unconsumed_results() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source), GenerationId(1))
            .unwrap();
        let _ = execution.next_batch().unwrap().unwrap();

        assert_eq!(execution.scheduled_reads(), 1);
        let Stage::Running(running) = &execution.stage else {
            panic!("a plain scan runs at once");
        };
        assert!(running.pending.is_none());
        assert!(
            running
                .buffered
                .iter()
                .map(|(_, batch)| batch.num_rows())
                .sum::<usize>()
                <= PAGE_LEN
        );
    }

    #[test]
    fn propagates_runtime_errors_and_cancellation() {
        let (_dir, failing_source, path) = source();
        fs::remove_file(path).unwrap();
        let runtime = runtime();
        let mut failed = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(failing_source).limit(1), GenerationId(1))
            .unwrap();
        assert!(
            failed
                .next_batch()
                .unwrap_err()
                .to_string()
                .contains("query task")
        );

        let (_cancel_dir, cancel_source, _) = source();
        let mut cancelled = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(cancel_source), GenerationId(2))
            .unwrap();
        cancelled.cancel();
        assert!(
            cancelled
                .next_batch()
                .unwrap_err()
                .to_string()
                .contains("cancelled")
        );
    }

    #[test]
    fn preserves_generation_for_stale_results() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let batch = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source).limit(1), GenerationId(7))
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap();
        assert_eq!(batch.generation_id, GenerationId(7));
    }

    #[test]
    fn executes_all_aggregates_with_sql_null_semantics() {
        let (_dir, source) = aggregate_source();
        let runtime = runtime();
        let logical = LogicalPlan::scan(source)
            .aggregate(vec![
                AggregateExpr::count_all(),
                AggregateExpr::count(1),
                AggregateExpr::sum(1),
                AggregateExpr::avg(1),
                AggregateExpr::min(1),
                AggregateExpr::max(1),
                AggregateExpr::min(0),
                AggregateExpr::max(0),
            ])
            .unwrap();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(20))
            .unwrap();
        let batch = execution.next_batch().unwrap().unwrap().batch;
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            5
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            4
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            32
        );
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0),
            8.0
        );
        assert_eq!(
            batch
                .column(4)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            -3
        );
        assert_eq!(
            batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            20
        );
        let min = batch
            .column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let max = batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(min.value(0), "alpha");
        assert_eq!(max.value(0), "beta");
        assert!(execution.next_batch().unwrap().is_none());
    }

    #[test]
    fn groups_incrementally_in_first_seen_order_and_obeys_its_budget() {
        let (_dir, source) = aggregate_source();
        let runtime = runtime();
        let logical = LogicalPlan::scan(Arc::clone(&source))
            .aggregate_grouped(
                vec![0],
                vec![
                    AggregateExpr::count_all(),
                    AggregateExpr::count(1),
                    AggregateExpr::sum(1),
                ],
            )
            .unwrap();
        let batch = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(21))
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .batch;
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some("alpha"), Some("beta"), None]
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values(),
            &[2, 2, 1]
        );
        assert_eq!(
            batch
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values(),
            &[2, 1, 1]
        );
        assert_eq!(
            batch
                .column(3)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(30), Some(-3), Some(5)]
        );

        let mut limited = QueryEngine::with_group_budget(
            &runtime,
            GroupBudget::new(2, GroupBudget::DEFAULT_MAX_BYTES).unwrap(),
        )
        .execute(&logical, GenerationId(22))
        .unwrap();
        assert!(
            format!("{:#}", limited.next_batch().unwrap_err()).contains("group budget of 2 groups")
        );

        let mut byte_limited =
            QueryEngine::with_group_budget(&runtime, GroupBudget::new(10, 1).unwrap())
                .execute(&logical, GenerationId(23))
                .unwrap();
        assert!(
            format!("{:#}", byte_limited.next_batch().unwrap_err())
                .contains("group budget of 1 bytes")
        );
    }

    #[test]
    fn counts_distinct_values_within_the_group_budget() {
        let (_dir, source, _) = source();
        let rows = source.row_count();
        let runtime = runtime();
        let logical = LogicalPlan::scan(Arc::clone(&source))
            .aggregate(vec![AggregateExpr::count_distinct(0)])
            .unwrap();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(30))
            .unwrap();
        let batch = execution.next_batch().unwrap().unwrap().batch;
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
                .unwrap()
                .value(0),
            rows
        );

        // Every distinct value is held, so many of them hit the byte budget.
        let mut limited =
            QueryEngine::with_group_budget(&runtime, GroupBudget::new(10, 4 * 1024).unwrap())
                .execute(&logical, GenerationId(31))
                .unwrap();
        assert!(
            format!("{:#}", limited.next_batch().unwrap_err())
                .contains("group budget of 4096 bytes")
        );
    }

    #[test]
    fn aggregates_multi_page_input_and_preserves_generation_and_cancellation() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let logical = LogicalPlan::scan(Arc::clone(&source))
            .aggregate(vec![
                AggregateExpr::count_all(),
                AggregateExpr::sum(0),
                AggregateExpr::avg(0),
            ])
            .unwrap();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(23))
            .unwrap();
        let batch = execution.next_batch().unwrap().unwrap();
        assert_eq!(batch.generation_id, GenerationId(23));
        let values = batch
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(values, i64::from(ROWS - 1) * i64::from(ROWS) / 2);
        assert_eq!(execution.scheduled_reads(), 1);

        let single = LogicalPlan::scan(Arc::clone(&source))
            .filter(Filter::parse("id == 1").unwrap())
            .aggregate(vec![AggregateExpr::count_all(), AggregateExpr::sum(0)])
            .unwrap();
        let batch = QueryEngine::new(&runtime)
            .execute(&single, GenerationId(24))
            .unwrap()
            .next_batch()
            .unwrap()
            .unwrap()
            .batch;
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(
            batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1
        );

        let mut cancelled = QueryEngine::new(&runtime)
            .execute(&logical, GenerationId(24))
            .unwrap();
        cancelled.cancel();
        assert!(
            cancelled
                .next_batch()
                .unwrap_err()
                .to_string()
                .contains("cancelled")
        );
    }

    #[test]
    fn rejects_aggregate_overflow_and_incompatible_types() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("overflow.parquet");
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
        writer
            .write(
                &RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![i64::MAX, 1]))])
                    .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        let source = Arc::new(ParquetSource::open(path).unwrap());
        let runtime = runtime();
        let mut overflow = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(Arc::clone(&source))
                    .aggregate(vec![AggregateExpr::sum(0)])
                    .unwrap(),
                GenerationId(25),
            )
            .unwrap();
        assert!(format!("{:#}", overflow.next_batch().unwrap_err()).contains("overflow"));
        assert!(
            QueryEngine::new(&runtime)
                .execute(
                    &LogicalPlan::scan(source)
                        .aggregate(vec![AggregateExpr::sum(9)])
                        .unwrap(),
                    GenerationId(26),
                )
                .is_err()
        );
    }

    #[test]
    fn executes_direct_sort_with_deterministic_null_and_string_ordering() {
        let (_dir, source) = sort_source();
        let runtime = runtime();
        let mut ascending = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(Arc::clone(&source)).sort(
                    0,
                    SortDirection::Ascending,
                    NullOrder::Last,
                ),
                GenerationId(5),
            )
            .unwrap();
        let batch = ascending.next_batch().unwrap().unwrap().batch;
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![Some(1), Some(2), Some(3), None]);

        let mut strings = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source).sort(1, SortDirection::Descending, NullOrder::First),
                GenerationId(6),
            )
            .unwrap();
        let batch = strings.next_batch().unwrap().unwrap().batch;
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(names, vec![None, Some("z"), Some("a"), Some("a")]);
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(ids, vec![Some(1), Some(3), None, Some(2)]);
    }

    #[test]
    fn sorts_multiple_pages_and_applies_limit_after_ordering() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source)
                    .sort(0, SortDirection::Descending, NullOrder::Last)
                    .limit(3),
                GenerationId(12),
            )
            .unwrap();
        let batch = execution.next_batch().unwrap().unwrap().batch;
        assert_eq!(ids(&batch), vec![ROWS - 1, ROWS - 2, ROWS - 3]);
        assert!(execution.next_batch().unwrap().is_none());
        assert_eq!(execution.scheduled_reads(), 1);
    }

    #[test]
    fn order_by_limit_keeps_only_the_top_rows_of_inputs_over_the_budget() {
        let (_dir, source, _) = source();
        const { assert!(ROWS > 10) };
        let runtime = runtime();
        let engine = QueryEngine::with_sort_budget(
            &runtime,
            SortBudget::new(10, SortBudget::DEFAULT_MAX_BYTES).unwrap(),
        );
        let plan = crate::SqlAst::parse("SELECT id FROM dataset ORDER BY id DESC LIMIT 3")
            .unwrap()
            .to_logical_plan(Arc::clone(&source))
            .unwrap();
        let mut execution = engine.execute(&plan, GenerationId(30)).unwrap();
        let batch = execution.next_batch().unwrap().unwrap().batch;
        assert_eq!(ids(&batch), vec![ROWS - 1, ROWS - 2, ROWS - 3]);
        assert!(execution.next_batch().unwrap().is_none());

        // A filter that leaves fewer rows than the budget sorts without a LIMIT.
        let plan = crate::SqlAst::parse("SELECT id FROM dataset WHERE id < 5 ORDER BY id DESC")
            .unwrap()
            .to_logical_plan(source)
            .unwrap();
        let mut execution = engine.execute(&plan, GenerationId(31)).unwrap();
        let batch = execution.next_batch().unwrap().unwrap().batch;
        assert_eq!(ids(&batch), vec![4, 3, 2, 1, 0]);
    }

    /// 50,000 rows in row groups of 1,000: `id` 0.., `value` id % 7.
    fn skip_source() -> (TempDir, Arc<ParquetSource>) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("skip.parquet");
        let ids = (0..50_000).collect::<Vec<i32>>();
        let batch = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(ids.clone())) as arrow_array::ArrayRef,
            ),
            (
                "value",
                Arc::new(Int32Array::from_iter_values(ids.iter().map(|id| id % 7))),
            ),
        ])
        .unwrap();
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            batch.schema(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(1_000))
                    .build(),
            ),
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        (dir, Arc::new(ParquetSource::open(&path).unwrap()))
    }

    fn first_column(batch: &RecordBatch) -> Vec<i64> {
        let column = batch.column(0);
        if let Some(values) = column.as_any().downcast_ref::<Int32Array>() {
            return values
                .values()
                .iter()
                .map(|value| i64::from(*value))
                .collect();
        }
        column
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|values| values.values().to_vec())
            .or_else(|| {
                column.as_any().downcast_ref::<UInt64Array>().map(|values| {
                    values
                        .values()
                        .iter()
                        .map(|value| i64::try_from(*value).unwrap())
                        .collect()
                })
            })
            .unwrap()
    }

    #[test]
    fn skips_rows_in_the_workers_like_reading_them_would() {
        let (_dir, source) = skip_source();
        let runtime = Runtime::new(RuntimeConfig {
            worker_count: 2,
            queue_capacity: 8,
        })
        .unwrap();
        let plain = QueryEngine::new(&runtime);
        // A sort budget of 1,000 rows: 50,000 rows spill into runs and merge.
        let spilling = QueryEngine::with_sort_budget(
            &runtime,
            SortBudget::new(1_000, SortBudget::DEFAULT_MAX_BYTES).unwrap(),
        );
        let sql = |text: &str| {
            crate::SqlAst::parse(text)
                .unwrap()
                .to_logical_plan(Arc::clone(&source))
                .unwrap()
        };
        let cases = [
            ("scan", &plain, sql("SELECT id FROM dataset")),
            (
                "filter",
                &plain,
                sql("SELECT id FROM dataset WHERE value = 3"),
            ),
            (
                "sort",
                &plain,
                sql("SELECT id FROM dataset ORDER BY value, id DESC"),
            ),
            (
                "spilled sort",
                &spilling,
                sql("SELECT id FROM dataset ORDER BY value, id DESC"),
            ),
            ("limit", &plain, sql("SELECT id FROM dataset LIMIT 30000")),
            (
                "spilled limit",
                &spilling,
                sql("SELECT id FROM dataset ORDER BY id DESC LIMIT 30000"),
            ),
            (
                "calculation",
                &plain,
                sql("SELECT id * 2 AS twice FROM dataset WHERE value < 3"),
            ),
        ];
        for (name, engine, plan) in &cases {
            let mut all = Vec::new();
            let mut execution = engine.execute(plan, GenerationId(1)).unwrap();
            while let Some(batch) = execution.next_batch().unwrap() {
                all.extend(first_column(&batch.batch));
            }
            let total = all.len() as u64;
            for (read_first, skip) in [
                (0, 0),
                (0, 1),
                (0, 4_096),
                (0, 10_001),
                (4_096, 9_999),
                (0, total - 1),
                (0, total),
                (0, total + 5),
            ] {
                let mut execution = engine.execute(plan, GenerationId(2)).unwrap();
                let mut seen = Vec::new();
                while (seen.len() as u64) < read_first {
                    let batch = execution.next_batch().unwrap().unwrap();
                    seen.extend(first_column(&batch.batch));
                }
                let before = seen.len();
                assert_eq!(execution.take_skipped_rows(), 0);
                execution.skip_rows(skip);
                let mut rest = Vec::new();
                while let Some(batch) = execution.next_batch().unwrap() {
                    rest.extend(first_column(&batch.batch));
                }
                let skipped = execution.take_skipped_rows();
                let expected_skip = skip.min(total - before as u64);
                assert_eq!(skipped, expected_skip, "{name}: skip {skip} after {before}");
                assert_eq!(
                    rest,
                    all[before + usize::try_from(expected_skip).unwrap()..],
                    "{name}: rows after skipping {skip} from {before}"
                );
            }
        }

        // The workers drop rows in one step per skip, not one read a batch.
        let mut execution = plain
            .execute(&sql("SELECT id FROM dataset"), GenerationId(3))
            .unwrap();
        execution.skip_rows(40_000);
        let batch = execution.next_batch().unwrap().unwrap();
        assert_eq!(first_column(&batch.batch)[0], 40_000);
        assert!(
            execution.scheduled_reads() <= 3,
            "{} reads",
            execution.scheduled_reads()
        );

        // A newer skip replaces one still under way.
        let mut execution = plain
            .execute(&sql("SELECT id FROM dataset"), GenerationId(4))
            .unwrap();
        execution.skip_rows(40_000);
        execution.skip_rows(100);
        let batch = execution.next_batch().unwrap().unwrap();
        assert_eq!(first_column(&batch.batch)[0], 100);

        // An aggregate's one batch is not skipped: HAVING may thin it.
        let mut execution = plain
            .execute(
                &sql("SELECT value, COUNT(*) FROM dataset GROUP BY value HAVING value > 2"),
                GenerationId(5),
            )
            .unwrap();
        execution.skip_rows(2);
        let mut rows = 0;
        while let Some(batch) = execution.next_batch().unwrap() {
            rows += batch.batch.num_rows();
        }
        assert_eq!(rows, 4);
        assert_eq!(execution.take_skipped_rows(), 0);
    }

    /// The one value of a one-row, one-column `COUNT` result.
    fn count_of(batch: &RecordBatch) -> u64 {
        assert_eq!(batch.num_rows(), 1);
        let column = batch.column(0);
        if let Some(values) = column.as_any().downcast_ref::<Int64Array>() {
            return u64::try_from(values.value(0)).unwrap();
        }
        column
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0)
    }

    #[test]
    fn an_aggregate_read_in_chunks_matches_one_pass_over_the_rows() {
        let (_dir, source, _path) = source();
        let runtime = Runtime::new(RuntimeConfig {
            worker_count: 4,
            queue_capacity: 2,
        })
        .unwrap();
        let budget = GroupBudget::default();
        for text in [
            "SELECT enabled, COUNT(*), SUM(value), MIN(id), MAX(id), AVG(value) \
             FROM dataset GROUP BY enabled",
            "SELECT value, COUNT(*) FROM dataset WHERE id > 1500 AND id < 3200 GROUP BY value",
            "SELECT COUNT(DISTINCT value), SUM(id), STDDEV(value) FROM dataset WHERE id > 100",
            "SELECT SUM(value) FROM dataset",
        ] {
            let logical = crate::SqlAst::parse(text)
                .unwrap()
                .to_logical_plan(Arc::clone(&source))
                .unwrap();
            let physical = Planner::plan(&logical).unwrap();
            let aggregate = physical.aggregate.clone().unwrap();
            let whole = source
                .read_aggregated(physical.filter.as_ref(), &aggregate, budget, &|_| false)
                .unwrap();
            // Too few rows for chunks of a million: one task reads it all.
            assert!(ChunkedRead::aggregate(&source, None, aggregate.clone(), budget, 4).is_none());

            // Five chunks of one row group, three at a time.
            let work = ChunkWork::Aggregate {
                filter: physical.filter.clone(),
                aggregate: aggregate.clone(),
                budget,
                merged: None,
                waiting: BTreeMap::new(),
                next_merge: 0,
            };
            let mut read = ChunkedRead::with_chunk_rows(&source, work, 3, 1_000);
            assert_eq!(read.chunks.len(), 5);
            while !read.is_done() {
                read.collect().unwrap();
                read.submit(&runtime.handle(), &source, GenerationId(2))
                    .unwrap();
                // Parts waiting for an earlier chunk and chunks running stay
                // within one window of chunks.
                let ChunkWork::Aggregate { waiting, .. } = &read.work else {
                    unreachable!()
                };
                assert!(read.running.len() + waiting.len() <= 3, "{text}");
                read.wait(Duration::from_millis(5)).unwrap();
            }
            assert_eq!(read.counted_rows, 4_106);
            let parts = read.result(&source, &aggregate, budget).unwrap();
            assert_eq!(parts, whole, "{text}");
        }
    }

    #[test]
    fn a_filtered_count_is_counted_in_chunks_like_the_general_aggregate() {
        let (_dir, source, _path) = source();
        // More workers than chunks can use, a queue too short for them all.
        let runtime = Runtime::new(RuntimeConfig {
            worker_count: 4,
            queue_capacity: 2,
        })
        .unwrap();
        let engine = QueryEngine::new(&runtime);
        let plan = |text: &str| {
            crate::SqlAst::parse(text)
                .unwrap()
                .to_logical_plan(Arc::clone(&source))
                .unwrap()
        };
        let run = |text: &str| {
            let mut execution = engine.execute(&plan(text), GenerationId(1)).unwrap();
            let mut batches = Vec::new();
            while let Some(batch) = execution.next_batch().unwrap() {
                batches.push(batch.batch);
            }
            batches
        };
        let rows = i64::from(ROWS);
        for (filter, expected) in [
            ("value > 100", (0..rows).filter(|id| id * 10 > 100).count()),
            ("enabled = true", (0..rows).filter(|id| id % 2 == 0).count()),
            // Row groups the statistics settle: all of them, or none.
            ("id >= 0", 4_106),
            ("id < 0", 0),
            ("id >= 4100 OR id < 3", 9),
        ] {
            let chunked = run(&format!("SELECT COUNT(*) FROM dataset WHERE {filter}"));
            // COUNT(id) counts the same rows (no nulls) the general way.
            let general = run(&format!("SELECT COUNT(id) FROM dataset WHERE {filter}"));
            assert_eq!(count_of(&chunked[0]), expected as u64, "{filter}");
            assert_eq!(count_of(&general[0]), expected as u64, "{filter}");
            assert_eq!(
                chunked[0].schema().field(0).data_type(),
                general[0].schema().field(0).data_type()
            );

            // Its parts, counted in five chunks on three workers, add up the same.
            let physical = Planner::plan(&plan(&format!(
                "SELECT COUNT(*) FROM dataset WHERE {filter}"
            )))
            .unwrap();
            let work = ChunkWork::Count {
                filter: physical.filter.clone().unwrap(),
                matches: 0,
            };
            let mut count = ChunkedRead::with_chunk_rows(&source, work, 3, 1_000);
            assert_eq!(count.chunks.len(), 5);
            while !count.is_done() {
                count.collect().unwrap();
                count
                    .submit(&runtime.handle(), &source, GenerationId(2))
                    .unwrap();
                assert!(count.running.len() <= 3);
                count.wait(Duration::from_millis(5)).unwrap();
            }
            let ChunkWork::Count { matches, .. } = count.work else {
                unreachable!()
            };
            assert_eq!(matches, expected as u64, "{filter}");
            assert_eq!(count.counted_rows, 4_106);
        }

        // Names, several counts and HAVING work as on any aggregate.
        let batch = &run("SELECT COUNT(*) AS n, COUNT(*) AS m FROM dataset WHERE id < 10")[0];
        assert_eq!(batch.schema().field(0).name(), "n");
        assert_eq!(batch.schema().field(1).name(), "m");
        assert_eq!(count_of(batch), 10);
        assert!(run("SELECT COUNT(*) FROM dataset WHERE id < 10 HAVING COUNT(*) > 10").is_empty());

        // Polled, it reports progress and ends with the one row.
        let mut execution = engine
            .execute(
                &plan("SELECT COUNT(*) FROM dataset WHERE value > 5"),
                GenerationId(3),
            )
            .unwrap();
        let batch = loop {
            match execution
                .wait_next_batch(Duration::from_millis(50))
                .unwrap()
            {
                QueryPoll::Batch(batch) => break batch.batch,
                QueryPoll::Pending => assert!(execution.scanned_rows().unwrap() <= 4_106),
                QueryPoll::Finished => panic!("the count ended without its row"),
            }
        };
        assert_eq!(count_of(&batch), 4_106 - 1);
        assert!(matches!(
            execution.poll_next_batch().unwrap(),
            QueryPoll::Finished
        ));

        // A cancelled count ends.
        let mut execution = engine
            .execute(
                &plan("SELECT COUNT(*) FROM dataset WHERE value > 5"),
                GenerationId(4),
            )
            .unwrap();
        execution.cancel();
        assert!(execution.next_batch().is_err());
    }

    #[test]
    fn a_filtered_scan_moves_on_to_a_row_it_is_told_about() {
        let (_dir, source) = skip_source();
        let runtime = runtime();
        let plan = crate::SqlAst::parse("SELECT id FROM dataset WHERE value = 3")
            .unwrap()
            .to_logical_plan(Arc::clone(&source))
            .unwrap();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(1))
            .unwrap();
        let first = execution.next_batch().unwrap().unwrap();
        let mut seen = first_column(&first.batch);
        let last_seen = *seen.last().unwrap();
        // The caller knows nothing matches before row 30,000 (it doesn't here:
        // the rows skipped show that the scan really moved on).
        execution.resume_scan_at(30_000);
        assert!(execution.scanned_rows().is_none_or(|at| at >= 30_000));
        while let Some(batch) = execution.next_batch().unwrap() {
            seen.extend(first_column(&batch.batch));
        }
        let expected = (0..=last_seen)
            .chain(30_000..50_000)
            .filter(|id| id % 7 == 3)
            .collect::<Vec<_>>();
        assert_eq!(seen, expected);

        // A read under way is dropped without an error.
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(2))
            .unwrap();
        execution.resume_scan_at(45_000);
        let mut rest = Vec::new();
        while let Some(batch) = execution.next_batch().unwrap() {
            rest.extend(first_column(&batch.batch));
        }
        // The first read, submitted at once, was dropped: only rows from 45,000.
        assert_eq!(
            rest,
            (45_000..50_000)
                .filter(|id| id % 7 == 3)
                .collect::<Vec<_>>()
        );

        // Past the end finishes the result; a sort is left alone.
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(3))
            .unwrap();
        execution.resume_scan_at(50_000);
        let mut rows = 0;
        while let Some(batch) = execution.next_batch().unwrap() {
            rows += batch.batch.num_rows();
        }
        assert!(rows < 4_096 * 2, "{rows} rows");
        let sorted = crate::SqlAst::parse("SELECT id FROM dataset WHERE value = 3 ORDER BY id")
            .unwrap()
            .to_logical_plan(Arc::clone(&source))
            .unwrap();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&sorted, GenerationId(4))
            .unwrap();
        execution.resume_scan_at(40_000);
        let mut count = 0;
        while let Some(batch) = execution.next_batch().unwrap() {
            count += batch.batch.num_rows();
        }
        assert_eq!(count, (0..50_000).filter(|id| id % 7 == 3).count());
    }

    #[test]
    fn filtered_results_resume_without_rescanning() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source).filter(Filter::parse("enabled == true").unwrap()),
                GenerationId(32),
            )
            .unwrap();
        let mut seen = Vec::new();
        while let Some(batch) = execution.next_batch().unwrap() {
            seen.extend(ids(&batch.batch));
        }
        assert_eq!(seen, (0..ROWS).step_by(2).collect::<Vec<_>>());
    }

    #[test]
    fn spills_sorts_over_the_budget_and_reads_them_a_page_at_a_time() {
        let (directory, source, _) = source();
        let rows = source.row_count();
        let runtime = runtime();
        let engine = QueryEngine::with_sort_budget(
            &runtime,
            SortBudget::new(1_000, SortBudget::DEFAULT_MAX_BYTES).unwrap(),
        );
        // `enabled` descending (true first), then id descending.
        let plan = LogicalPlan::scan(Arc::clone(&source)).sort_by(vec![
            parquet_reader::SortSpec::new(2, SortDirection::Descending, NullOrder::Last),
            parquet_reader::SortSpec::new(0, SortDirection::Descending, NullOrder::Last),
        ]);
        let mut execution = engine.execute(&plan, GenerationId(13)).unwrap();
        let mut seen = Vec::new();
        while let Some(batch) = execution.next_batch().unwrap() {
            assert!(batch.batch.num_rows() <= PAGE_LEN);
            seen.extend(ids(&batch.batch));
        }
        assert_eq!(seen.len() as u64, rows, "every row comes back");
        // `enabled` true first, then false; within each, id descending.
        let mut expected = (0..i32::try_from(rows).unwrap()).collect::<Vec<_>>();
        expected.sort_by_key(|id| (std::cmp::Reverse(id % 2 == 0), std::cmp::Reverse(*id)));
        assert_eq!(seen, expected);
        assert!(
            execution.scheduled_reads() > 2,
            "the merge was read in steps"
        );
        // Spill files live in the system temp folder, never next to the data file.
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);

        // A LIMIT past the budget spills too, and stops where it should.
        let mut execution = engine
            .execute(&plan.clone().limit(1_500), GenerationId(14))
            .unwrap();
        let mut count = 0;
        while let Some(batch) = execution.next_batch().unwrap() {
            count += batch.batch.num_rows();
        }
        assert_eq!(count, 1_500);
    }

    #[test]
    fn sorting_preserves_cancellation_and_generation_handling() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source).sort(0, SortDirection::Ascending, NullOrder::Last),
                GenerationId(14),
            )
            .unwrap();
        execution.cancel();
        assert!(
            execution
                .next_batch()
                .unwrap_err()
                .to_string()
                .contains("cancelled")
        );
    }

    #[test]
    fn sorts_empty_and_single_row_inputs() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut empty = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(Arc::clone(&source))
                    .filter(Filter::parse("id > 999999").unwrap())
                    .sort(0, SortDirection::Ascending, NullOrder::Last),
                GenerationId(15),
            )
            .unwrap();
        assert!(empty.next_batch().unwrap().is_none());

        let mut single = QueryEngine::new(&runtime)
            .execute(
                &LogicalPlan::scan(source)
                    .filter(Filter::parse("id == 1").unwrap())
                    .sort(0, SortDirection::Ascending, NullOrder::Last),
                GenerationId(16),
            )
            .unwrap();
        assert_eq!(ids(&single.next_batch().unwrap().unwrap().batch), vec![1]);
        assert!(single.next_batch().unwrap().is_none());
    }

    #[test]
    fn polls_without_waiting_for_a_runtime_response() {
        let (_dir, source, _) = source();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&LogicalPlan::scan(source).limit(1), GenerationId(3))
            .unwrap();

        let mut batch = None;
        for _ in 0..100 {
            match execution.poll_next_batch().unwrap() {
                QueryPoll::Batch(result) => {
                    batch = Some(result);
                    break;
                }
                QueryPoll::Pending => std::thread::sleep(std::time::Duration::from_millis(1)),
                QueryPoll::Finished => break,
            }
        }

        assert_eq!(batch.unwrap().batch.num_rows(), 1);
    }
}
