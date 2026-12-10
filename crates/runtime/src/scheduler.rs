use std::{
    any::Any,
    fmt,
    panic::{self, AssertUnwindSafe},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, Receiver, SyncSender, TrySendError},
    },
    thread::{self, JoinHandle},
};

use parquet_reader::{
    AggregateSpec, Cancelled, FilterExpr, GroupBudget, ParquetSource, Projection, ScanCursor,
    SortBudget, SortMerge, SortOutput, SortSpec,
};

use crate::{
    CancellationToken, GenerationId, OpenOutcome, OpenResponse, OpenTask, PageOutcome,
    PageResponse, PageTask, ScanProgress, TaskId,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RuntimeConfig {
    pub worker_count: usize,
    pub queue_capacity: usize,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            worker_count: thread::available_parallelism()
                .map_or(1, usize::from)
                .max(1),
            queue_capacity: 32,
        }
    }
}

/// What a sorted read orders by, its memory budget, and an optional row limit
/// (`ORDER BY … LIMIT n`), which lets inputs larger than the budget be sorted.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SortedRead {
    /// Sort keys, most significant first.
    pub sort: Vec<SortSpec>,
    pub budget: SortBudget,
    pub limit: Option<usize>,
}

#[derive(Debug)]
pub enum RuntimeConfigError {
    ZeroWorkers,
    ZeroQueueCapacity,
    WorkerSpawn(std::io::Error),
}

impl fmt::Display for RuntimeConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroWorkers => f.write_str("runtime needs at least one worker"),
            Self::ZeroQueueCapacity => f.write_str("runtime queue capacity must be positive"),
            Self::WorkerSpawn(error) => write!(f, "start runtime worker: {error}"),
        }
    }
}

impl std::error::Error for RuntimeConfigError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubmitError {
    QueueFull,
    Shutdown,
    TaskIdExhausted,
}

impl fmt::Display for SubmitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueFull => f.write_str("runtime request queue is full"),
            Self::Shutdown => f.write_str("runtime has shut down"),
            Self::TaskIdExhausted => f.write_str("runtime task IDs are exhausted"),
        }
    }
}

impl std::error::Error for SubmitError {}

enum ReadOperation {
    Page {
        page_index: u64,
    },
    Window {
        first_row: u64,
        row_count: usize,
    },
    FilteredFrom {
        filter: FilterExpr,
        start_row: u64,
        row_count: usize,
    },
    Sorted {
        filter: Option<FilterExpr>,
        sort: Vec<SortSpec>,
        budget: SortBudget,
        limit: Option<usize>,
    },
    SortMerge {
        merge: Arc<Mutex<SortMerge>>,
        rows: usize,
    },
    Cursor {
        cursor: Arc<Mutex<ScanCursor>>,
        rows: usize,
    },
    CursorSkip {
        cursor: Arc<Mutex<ScanCursor>>,
        rows: u64,
    },
    SortMergeSkip {
        merge: Arc<Mutex<SortMerge>>,
        rows: u64,
    },
    Aggregated {
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
    },
    AggregatedIn {
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
        row_groups: std::ops::Range<usize>,
    },
    CountMatches {
        filter: FilterExpr,
        /// The row groups to count; their counts come back in order.
        row_groups: std::ops::Range<usize>,
    },
    CheckChanged,
    FindText {
        needle: parquet_reader::value::TextNeedle,
        columns: Vec<usize>,
        from: Option<(u64, usize)>,
        backwards: bool,
    },
}

struct PageRequest {
    task_id: TaskId,
    generation_id: GenerationId,
    source: Arc<ParquetSource>,
    operation: ReadOperation,
    projection: Projection,
    cancellation: CancellationToken,
    progress: ScanProgress,
    response: SyncSender<PageResponse>,
    #[cfg(test)]
    before_read: Option<Box<dyn FnOnce() + Send>>,
}

struct OpenRequest {
    task_id: TaskId,
    generation_id: GenerationId,
    path: PathBuf,
    /// Read as this format whatever the extension; `None` goes by it.
    format: Option<parquet_reader::FileFormat>,
    /// How to read a CSV or JSON file (ADR 0020).
    options: parquet_reader::ImportOptions,
    cancellation: CancellationToken,
    /// Share of the open done, in millionths (see [`OpenTask::progress`]).
    progress: ScanProgress,
    response: SyncSender<OpenResponse>,
}

enum Request {
    Open(OpenRequest),
    Read(PageRequest),
}

/// A small, fixed worker pool for background Parquet page reads.
pub struct Runtime {
    submissions: Arc<Mutex<Option<SyncSender<Request>>>>,
    shutdown: Arc<AtomicBool>,
    next_task_id: Arc<AtomicU64>,
    workers: Vec<JoinHandle<()>>,
}

/// Cloneable submission endpoint that does not own runtime worker threads.
#[derive(Clone)]
pub struct RuntimeHandle {
    submissions: Arc<Mutex<Option<SyncSender<Request>>>>,
    next_task_id: Arc<AtomicU64>,
    worker_count: usize,
}

impl Runtime {
    pub fn new(config: RuntimeConfig) -> Result<Self, RuntimeConfigError> {
        if config.worker_count == 0 {
            return Err(RuntimeConfigError::ZeroWorkers);
        }
        if config.queue_capacity == 0 {
            return Err(RuntimeConfigError::ZeroQueueCapacity);
        }

        let (sender, receiver) = mpsc::sync_channel(config.queue_capacity);
        let receiver = Arc::new(Mutex::new(receiver));
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut workers = Vec::with_capacity(config.worker_count);
        for index in 0..config.worker_count {
            let receiver = Arc::clone(&receiver);
            let worker_shutdown = Arc::clone(&shutdown);
            match thread::Builder::new()
                .name(format!("pavi-page-{index}"))
                .spawn(move || worker_loop(receiver, worker_shutdown))
            {
                Ok(worker) => workers.push(worker),
                Err(error) => {
                    shutdown.store(true, Ordering::Release);
                    drop(sender);
                    for worker in workers {
                        let _ = worker.join();
                    }
                    return Err(RuntimeConfigError::WorkerSpawn(error));
                }
            }
        }

        Ok(Self {
            submissions: Arc::new(Mutex::new(Some(sender))),
            shutdown,
            next_task_id: Arc::new(AtomicU64::new(1)),
            workers,
        })
    }

    pub fn handle(&self) -> RuntimeHandle {
        RuntimeHandle {
            submissions: Arc::clone(&self.submissions),
            next_task_id: Arc::clone(&self.next_task_id),
            worker_count: self.workers.len(),
        }
    }

    pub fn submit_page(
        &self,
        source: Arc<ParquetSource>,
        page_index: u64,
        projection: Projection,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.handle().submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Page { page_index },
            None,
        )
    }

    pub fn submit_open(
        &self,
        path: impl Into<PathBuf>,
        generation_id: GenerationId,
    ) -> Result<OpenTask, SubmitError> {
        self.handle().submit_open(path, generation_id)
    }

    pub fn shutdown(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Ok(mut submissions) = self.submissions.lock() {
            submissions.take();
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }

    #[cfg(test)]
    fn submit_page_blocked_before_read(
        &self,
        source: Arc<ParquetSource>,
        page_index: u64,
        projection: Projection,
        generation_id: GenerationId,
        before_read: impl FnOnce() + Send + 'static,
    ) -> Result<PageTask, SubmitError> {
        self.handle().submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Page { page_index },
            Some(Box::new(before_read)),
        )
    }
}

impl RuntimeHandle {
    pub fn submit_page(
        &self,
        source: Arc<ParquetSource>,
        page_index: u64,
        projection: Projection,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Page { page_index },
            None,
        )
    }

    pub fn submit_open(
        &self,
        path: impl Into<PathBuf>,
        generation_id: GenerationId,
    ) -> Result<OpenTask, SubmitError> {
        self.submit_open_with(
            path,
            None,
            parquet_reader::ImportOptions::default(),
            generation_id,
        )
    }

    /// Like [`Self::submit_open`], reading the file as `format` (when given)
    /// and a CSV or JSON file with `options`.
    pub fn submit_open_with(
        &self,
        path: impl Into<PathBuf>,
        format: Option<parquet_reader::FileFormat>,
        options: parquet_reader::ImportOptions,
        generation_id: GenerationId,
    ) -> Result<OpenTask, SubmitError> {
        let sender = self.sender()?;
        let task_id = self.next_task_id()?;
        let cancellation = CancellationToken::default();
        let progress = ScanProgress::default();
        let (response_sender, response_receiver) = mpsc::sync_channel(1);
        let request = OpenRequest {
            task_id,
            generation_id,
            path: path.into(),
            format,
            options,
            cancellation: cancellation.clone(),
            progress: progress.clone(),
            response: response_sender,
        };

        match sender.try_send(Request::Open(request)) {
            Ok(()) => Ok(OpenTask::new(cancellation, progress, response_receiver)),
            Err(TrySendError::Full(_)) => Err(SubmitError::QueueFull),
            Err(TrySendError::Disconnected(_)) => Err(SubmitError::Shutdown),
        }
    }

    pub fn submit_window(
        &self,
        source: Arc<ParquetSource>,
        first_row: u64,
        row_count: usize,
        projection: Projection,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Window {
                first_row,
                row_count,
            },
            None,
        )
    }

    /// Reads up to `row_count` rows matching `filter` from source row `start_row`;
    /// the outcome is [`PageOutcome::Filtered`] with the row to resume from.
    pub fn submit_filtered_from(
        &self,
        source: Arc<ParquetSource>,
        filter: FilterExpr,
        start_row: u64,
        row_count: usize,
        projection: Projection,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::FilteredFrom {
                filter,
                start_row,
                row_count,
            },
            None,
        )
    }

    pub fn submit_sorted(
        &self,
        source: Arc<ParquetSource>,
        filter: Option<FilterExpr>,
        projection: Projection,
        read: SortedRead,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Sorted {
                filter,
                sort: read.sort,
                budget: read.budget,
                limit: read.limit,
            },
            None,
        )
    }

    /// Reads up to about `rows` more rows from a spilled sort; the outcome is
    /// [`PageOutcome::Merged`].
    pub fn submit_sort_merge(
        &self,
        source: Arc<ParquetSource>,
        merge: Arc<Mutex<SortMerge>>,
        rows: usize,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::SortMerge { merge, rows },
            None,
        )
    }

    /// Reads the next up to `rows` rows of a scan cursor (see
    /// `ParquetSource::scan_cursor`), which keeps its reader open between
    /// reads; the outcome is [`PageOutcome::Filtered`] with the row to resume
    /// from, the row count at the end.
    /// Drops the next `rows` rows of a scan cursor in the worker, reading a
    /// 4,096-row batch at a time; the outcome is [`PageOutcome::Skipped`].
    pub fn submit_cursor_skip(
        &self,
        source: Arc<ParquetSource>,
        cursor: Arc<Mutex<ScanCursor>>,
        rows: u64,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::CursorSkip { cursor, rows },
            None,
        )
    }

    /// Drops the next `rows` rows of a spilled sort in the worker; the outcome
    /// is [`PageOutcome::Skipped`].
    pub fn submit_sort_merge_skip(
        &self,
        source: Arc<ParquetSource>,
        merge: Arc<Mutex<SortMerge>>,
        rows: u64,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::SortMergeSkip { merge, rows },
            None,
        )
    }

    pub fn submit_cursor(
        &self,
        source: Arc<ParquetSource>,
        cursor: Arc<Mutex<ScanCursor>>,
        rows: usize,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Cursor { cursor, rows },
            None,
        )
    }

    pub fn submit_aggregated(
        &self,
        source: Arc<ParquetSource>,
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::Aggregated {
                filter,
                aggregate,
                budget,
            },
            None,
        )
    }

    /// Computes `aggregate` over the row groups `row_groups` only; the
    /// outcome is [`PageOutcome::Aggregated`], to merge in order with the
    /// other ranges'. Disjoint ranges can be read on several workers at once.
    pub fn submit_aggregated_in(
        &self,
        source: Arc<ParquetSource>,
        filter: Option<FilterExpr>,
        aggregate: AggregateSpec,
        budget: GroupBudget,
        row_groups: std::ops::Range<usize>,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::AggregatedIn {
                filter,
                aggregate,
                budget,
                row_groups,
            },
            None,
        )
    }

    /// Counts the rows matching `filter` in each row group, reading only the
    /// filter's columns; the outcome is [`PageOutcome::Counted`]. The scan
    /// reports its position and stops between batches when cancelled.
    pub fn submit_match_counts(
        &self,
        source: Arc<ParquetSource>,
        filter: FilterExpr,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        let row_groups = 0..source.row_groups().len();
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::CountMatches { filter, row_groups },
            None,
        )
    }

    /// Counts the rows matching `filter` in the row groups `row_groups` only;
    /// the outcome is [`PageOutcome::Counted`] with one count per row group of
    /// the range, in order. Disjoint ranges can be counted on several workers
    /// at once and their counts put together.
    pub fn submit_match_counts_in(
        &self,
        source: Arc<ParquetSource>,
        filter: FilterExpr,
        row_groups: std::ops::Range<usize>,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        let projection = Projection::all(source.column_count());
        self.submit_read(
            source,
            projection,
            generation_id,
            ReadOperation::CountMatches { filter, row_groups },
            None,
        )
    }

    /// How many workers the pool has.
    pub fn worker_count(&self) -> usize {
        self.worker_count
    }

    /// Finds the next cell whose text contains `needle` in the whole file
    /// (`ParquetSource::find_text`, ADR 0022); the outcome is
    /// [`PageOutcome::FoundText`]. Reports how many rows it has looked at and
    /// stops between windows when cancelled.
    pub fn submit_find_text(
        &self,
        source: Arc<ParquetSource>,
        needle: parquet_reader::value::TextNeedle,
        columns: Vec<usize>,
        from: Option<(u64, usize)>,
        backwards: bool,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            Projection::all(0),
            generation_id,
            ReadOperation::FindText {
                needle,
                columns,
                from,
                backwards,
            },
            None,
        )
    }

    /// Checks whether the source's files changed on disk since it opened
    /// (`ParquetSource::check_changed`); the outcome is [`PageOutcome::Checked`].
    pub fn submit_change_check(
        &self,
        source: Arc<ParquetSource>,
        generation_id: GenerationId,
    ) -> Result<PageTask, SubmitError> {
        self.submit_read(
            source,
            Projection::all(0),
            generation_id,
            ReadOperation::CheckChanged,
            None,
        )
    }

    fn submit_read(
        &self,
        source: Arc<ParquetSource>,
        projection: Projection,
        generation_id: GenerationId,
        operation: ReadOperation,
        #[cfg(test)] before_read: Option<Box<dyn FnOnce() + Send>>,
        #[cfg(not(test))] _before_read: Option<()>,
    ) -> Result<PageTask, SubmitError> {
        let sender = self.sender()?;
        let task_id = self.next_task_id()?;
        let cancellation = CancellationToken::default();
        let progress = ScanProgress::default();
        let (response_sender, response_receiver) = mpsc::sync_channel(1);
        let request = PageRequest {
            task_id,
            generation_id,
            source,
            operation,
            projection,
            cancellation: cancellation.clone(),
            progress: progress.clone(),
            response: response_sender,
            #[cfg(test)]
            before_read,
        };

        match sender.try_send(Request::Read(request)) {
            Ok(()) => Ok(PageTask::new(cancellation, progress, response_receiver)),
            Err(TrySendError::Full(_)) => Err(SubmitError::QueueFull),
            Err(TrySendError::Disconnected(_)) => Err(SubmitError::Shutdown),
        }
    }

    fn sender(&self) -> Result<SyncSender<Request>, SubmitError> {
        self.submissions
            .lock()
            .map_err(|_| SubmitError::Shutdown)?
            .as_ref()
            .cloned()
            .ok_or(SubmitError::Shutdown)
    }

    /// Returns the current ID and advances the counter, failing instead of wrapping.
    fn next_task_id(&self) -> Result<TaskId, SubmitError> {
        // A compare-exchange loop rather than `fetch_update`, which newer toolchains
        // deprecate in favor of `try_update` (not available on older ones).
        let mut current = self.next_task_id.load(Ordering::Relaxed);
        loop {
            let next = current.checked_add(1).ok_or(SubmitError::TaskIdExhausted)?;
            match self.next_task_id.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(TaskId(current)),
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop(receiver: Arc<Mutex<Receiver<Request>>>, shutdown: Arc<AtomicBool>) {
    loop {
        let request = match receiver.lock() {
            Ok(receiver) => receiver.recv(),
            Err(_) => return,
        };
        let Ok(request) = request else {
            return;
        };
        // Remote requests made by the task stop when it is cancelled or the
        // runtime shuts down, instead of after their HTTP timeouts.
        match request {
            Request::Open(request) => {
                let flags = [Arc::clone(&shutdown), request.cancellation.flag()];
                parquet_reader::interruptible(&flags, || execute_open(request, &shutdown));
            }
            Request::Read(request) => {
                let flags = [Arc::clone(&shutdown), request.cancellation.flag()];
                parquet_reader::interruptible(&flags, || execute(request, &shutdown));
            }
        }
    }
}

/// An open's progress is kept as millionths of the work.
pub(crate) const OPEN_PROGRESS_SCALE: f64 = 1_000_000.0;

/// `done` (0 to 1) of an open in progress units.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "clamped to 0..=OPEN_PROGRESS_SCALE first"
)]
fn open_progress_units(done: f64) -> u64 {
    (done.clamp(0.0, 1.0) * OPEN_PROGRESS_SCALE) as u64
}

fn execute_open(request: OpenRequest, shutdown: &AtomicBool) {
    let outcome = if shutdown.load(Ordering::Acquire) || request.cancellation.is_cancelled() {
        OpenOutcome::Cancelled
    } else {
        let cancelled = || shutdown.load(Ordering::Acquire) || request.cancellation.is_cancelled();
        // A folder is opened file by file and a CSV, JSON or Arrow file is read
        // batch by batch; both report how far they are and stop when cancelled.
        let checkpoint = |done: f64| {
            request.progress.set_scanned_rows(open_progress_units(done));
            cancelled()
        };
        match guarded(|| {
            ParquetSource::open_with_options(
                &request.path,
                request.format,
                &request.options,
                &checkpoint,
            )
        }) {
            Ok(_) if cancelled() => OpenOutcome::Cancelled,
            Ok(source) => OpenOutcome::Opened(Arc::new(source)),
            Err(error) if error.downcast_ref::<parquet_reader::Cancelled>().is_some() => {
                OpenOutcome::Cancelled
            }
            Err(error) => OpenOutcome::OpenFailed(error),
        }
    };
    let _ = request.response.send(OpenResponse {
        task_id: request.task_id,
        generation_id: request.generation_id,
        outcome,
    });
}

fn execute(request: PageRequest, shutdown: &AtomicBool) {
    let PageRequest {
        task_id,
        generation_id,
        source,
        operation,
        projection,
        cancellation,
        progress,
        response,
        #[cfg(test)]
        before_read,
    } = request;

    // Long scans check this between batches, so cancelling a task or shutting the
    // runtime down ends them within one batch instead of after the whole read.
    let stop = || shutdown.load(Ordering::Acquire) || cancellation.is_cancelled();
    let outcome = if stop() {
        PageOutcome::Cancelled
    } else {
        let read = guarded(|| {
            #[cfg(test)]
            if let Some(before_read) = before_read {
                before_read();
            }
            // Long scans call this between batches: it records how far they got
            // and tells them whether to stop.
            let checkpoint = |scanned_rows: u64| {
                progress.set_scanned_rows(scanned_rows);
                stop()
            };
            read_source(&source, operation, &projection, &checkpoint)
        });
        match read {
            Ok(_) if stop() => PageOutcome::Cancelled,
            Ok(outcome) => outcome,
            Err(error) if stop() || error.is::<Cancelled>() => PageOutcome::Cancelled,
            Err(error) => PageOutcome::ReadFailed(error),
        }
    };
    let _ = response.send(PageResponse {
        task_id,
        generation_id,
        outcome,
    });
}

/// Runs one read and turns a panic inside it into an error.
///
/// A malformed file can make the Parquet/Arrow decoder panic. Without this the panic
/// would end the worker thread, the pool would shrink, and the caller would only see a
/// closed channel. Shared state stays consistent because no lock is held while decoding.
fn guarded<T>(read: impl FnOnce() -> anyhow::Result<T>) -> anyhow::Result<T> {
    panic::catch_unwind(AssertUnwindSafe(read)).unwrap_or_else(|payload| {
        Err(anyhow::anyhow!(
            "reader panicked: {}",
            panic_message(&*payload)
        ))
    })
}

fn panic_message(payload: &(dyn Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic")
}

fn read_source(
    source: &ParquetSource,
    operation: ReadOperation,
    projection: &Projection,
    checkpoint: &dyn Fn(u64) -> bool,
) -> anyhow::Result<PageOutcome> {
    match operation {
        ReadOperation::Page { page_index } => source
            .read_page(page_index, projection)
            .map(PageOutcome::Loaded),
        ReadOperation::Window {
            first_row,
            row_count,
        } => source
            .read_window(first_row, row_count, projection)
            .map(PageOutcome::Batch),
        ReadOperation::FilteredFrom {
            filter,
            start_row,
            row_count,
        } => source
            .read_filtered_from(&filter, start_row, row_count, projection, checkpoint)
            .map(PageOutcome::Filtered),
        ReadOperation::Sorted {
            filter,
            sort,
            budget,
            limit,
        } => source
            .read_sorted(
                filter.as_ref(),
                projection,
                &sort,
                budget,
                limit,
                checkpoint,
            )
            .map(|output| match output {
                SortOutput::InMemory(batches) => PageOutcome::Batches(batches),
                SortOutput::Spilled(merge) => PageOutcome::SortSpilled(Arc::new(Mutex::new(merge))),
            }),
        ReadOperation::SortMerge { merge, rows } => {
            let mut merge = merge
                .lock()
                .map_err(|_| anyhow::anyhow!("sort merge lock poisoned"))?;
            // The merge reports no position in the file; it only checks for stop.
            merge
                .next_rows(rows, &|| checkpoint(0))
                .map(|(batches, finished)| PageOutcome::Merged { batches, finished })
        }
        ReadOperation::Cursor { cursor, rows } => cursor
            .lock()
            .map_err(|_| anyhow::anyhow!("scan cursor lock poisoned"))?
            .next_window(source, rows, checkpoint)
            .map(PageOutcome::Filtered),
        ReadOperation::CursorSkip { cursor, rows } => {
            let mut cursor = cursor
                .lock()
                .map_err(|_| anyhow::anyhow!("scan cursor lock poisoned"))?;
            let mut skipped = 0_u64;
            while skipped < rows && !cursor.is_finished() {
                let step =
                    usize::try_from((rows - skipped).min(parquet_reader::PAGE_ROWS)).unwrap_or(1);
                let window = cursor.next_window(source, step, checkpoint)?;
                skipped += window.batch.num_rows() as u64;
            }
            Ok(PageOutcome::Skipped {
                rows: skipped,
                next_row: Some(cursor.position()),
                finished: cursor.is_finished(),
            })
        }
        ReadOperation::SortMergeSkip { merge, rows } => {
            let mut merge = merge
                .lock()
                .map_err(|_| anyhow::anyhow!("sort merge lock poisoned"))?;
            merge
                .skip_rows(rows, &|| checkpoint(0))
                .map(|(rows, finished)| PageOutcome::Skipped {
                    rows,
                    next_row: None,
                    finished,
                })
        }
        ReadOperation::Aggregated {
            filter,
            aggregate,
            budget,
        } => source
            .read_aggregated(filter.as_ref(), &aggregate, budget, checkpoint)
            .map(PageOutcome::Batch),
        ReadOperation::AggregatedIn {
            filter,
            aggregate,
            budget,
            row_groups,
        } => source
            .read_partial_aggregate(filter.as_ref(), &aggregate, budget, row_groups, checkpoint)
            .map(PageOutcome::Aggregated),
        ReadOperation::CountMatches { filter, row_groups } => source
            .count_matches_in_row_groups(&filter, row_groups.clone(), checkpoint)
            .map(|counts| {
                PageOutcome::Counted(counts.get(row_groups).unwrap_or_default().to_vec())
            }),
        ReadOperation::CheckChanged => source
            .check_changed(&|| checkpoint(0))
            .map(PageOutcome::Checked),
        ReadOperation::FindText {
            needle,
            columns,
            from,
            backwards,
        } => source
            .find_text(&needle, &columns, from, backwards, checkpoint)
            .map(PageOutcome::FoundText),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        fs::{self, File},
        sync::{Arc, Barrier},
    };

    use arrow_array::{Array, Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    use tempfile::TempDir;

    use super::*;

    fn test_source() -> (TempDir, Arc<ParquetSource>, std::path::PathBuf) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("runtime.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, false),
        ]));
        let mut writer = ArrowWriter::try_new(
            File::create(&path).unwrap(),
            schema.clone(),
            Some(
                WriterProperties::builder()
                    .set_max_row_group_row_count(Some(3))
                    .build(),
            ),
        )
        .unwrap();
        writer
            .write(
                &RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(Int32Array::from_iter_values(0..6)),
                        Arc::new(Int32Array::from_iter_values((0..6).map(|value| value * 10))),
                    ],
                )
                .unwrap(),
            )
            .unwrap();
        writer.close().unwrap();
        let source = Arc::new(ParquetSource::open(&path).unwrap());
        (dir, source, path)
    }

    #[test]
    fn counts_matches_in_a_range_of_row_groups() {
        // Six rows in two row groups of three; `value` is id * 10.
        let (_dir, source, _) = test_source();
        let runtime = runtime(3, 4);
        assert_eq!(runtime.handle().worker_count(), 3);
        let filter = FilterExpr::parse("value >= 20").unwrap();
        let counts = |range: std::ops::Range<usize>| {
            let task = runtime
                .handle()
                .submit_match_counts_in(Arc::clone(&source), filter.clone(), range, GenerationId(1))
                .unwrap();
            match task.recv().unwrap().outcome {
                PageOutcome::Counted(counts) => counts,
                other => panic!("unexpected outcome {other:?}"),
            }
        };
        assert_eq!(counts(0..2), [1, 3]);
        assert_eq!(counts(1..2), [3], "one count per row group of the range");
        assert_eq!(counts(0..1), [1]);
    }

    fn runtime(workers: usize, capacity: usize) -> Runtime {
        Runtime::new(RuntimeConfig {
            worker_count: workers,
            queue_capacity: capacity,
        })
        .unwrap()
    }

    fn loaded(task: PageTask) -> PageResponse {
        let response = task.recv().unwrap();
        assert!(matches!(response.outcome, PageOutcome::Loaded(_)));
        response
    }

    #[test]
    fn change_check_reports_a_file_rewritten_on_disk() {
        let (_dir, source, path) = test_source();
        let runtime = runtime(1, 4);
        let check = |generation| {
            let response = runtime
                .handle()
                .submit_change_check(source.clone(), GenerationId(generation))
                .unwrap()
                .recv()
                .unwrap();
            assert_eq!(response.generation_id, GenerationId(generation));
            match response.outcome {
                PageOutcome::Checked(change) => change,
                other => panic!("expected Checked, got {other:?}"),
            }
        };
        assert_eq!(check(1), None);

        fs::write(&path, b"no longer the file that was opened").unwrap();
        let change = check(2).unwrap();
        assert!(
            change.summary().contains("runtime.parquet changed on disk"),
            "{change}"
        );
        // A read of the changed file fails with the same kind of error.
        let response = runtime
            .submit_page(source, 0, Projection::all(2), GenerationId(3))
            .unwrap()
            .recv()
            .unwrap();
        let PageOutcome::ReadFailed(error) = response.outcome else {
            panic!("expected ReadFailed, got {:?}", response.outcome);
        };
        assert!(
            error
                .downcast_ref::<parquet_reader::FileChanged>()
                .is_some(),
            "{error:#}"
        );
    }

    #[test]
    fn panicking_read_is_reported_and_the_worker_keeps_running() {
        let (_dir, source, _) = test_source();
        // One worker: if the panic killed it, the second request would never be answered.
        let runtime = runtime(1, 4);

        let task = runtime
            .submit_page_blocked_before_read(
                source.clone(),
                0,
                Projection::all(2),
                GenerationId(3),
                || panic!("corrupt page"),
            )
            .unwrap();
        let response = task.recv().unwrap();
        assert_eq!(response.generation_id, GenerationId(3));
        let PageOutcome::ReadFailed(error) = response.outcome else {
            panic!("expected ReadFailed, got {:?}", response.outcome);
        };
        assert_eq!(error.to_string(), "reader panicked: corrupt page");

        loaded(
            runtime
                .submit_page(source, 0, Projection::all(2), GenerationId(4))
                .unwrap(),
        );
    }

    #[test]
    fn executes_page_reads_and_delivers_projected_pages() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(1, 2);
        let task = runtime
            .submit_page(
                source,
                0,
                Projection::columns(vec![1], 2).unwrap(),
                GenerationId(7),
            )
            .unwrap();
        let response = loaded(task);
        assert_eq!(response.generation_id, GenerationId(7));
        let PageOutcome::Loaded(page) = response.outcome else {
            unreachable!()
        };
        assert_eq!(page.batches[0].num_columns(), 1);
        assert_eq!(
            page.batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[0, 10, 20, 30, 40, 50]
        );
    }

    #[test]
    fn opens_sources_on_the_worker_pool() {
        let (_dir, _source, path) = test_source();
        let runtime = runtime(1, 1);
        let response = runtime
            .submit_open(path, GenerationId(7))
            .unwrap()
            .recv()
            .unwrap();

        assert_eq!(response.generation_id, GenerationId(7));
        let OpenOutcome::Opened(source) = response.outcome else {
            panic!("source open did not succeed")
        };
        assert_eq!(source.row_count(), 6);
    }

    #[test]
    fn cancelling_an_open_stops_waiting_for_a_silent_server() {
        // Accepts connections and never answers: a request waits for its
        // 30 s response timeout unless the cancel reaches it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming().flatten() {
                held.push(stream);
            }
        });
        let runtime = runtime(1, 1);
        let task = runtime
            .submit_open(format!("http://{address}/data.parquet"), GenerationId(3))
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let cancelled_at = std::time::Instant::now();
        task.cancel();
        let response = loop {
            match task.try_recv() {
                Ok(response) => break response,
                Err(_) if cancelled_at.elapsed() < std::time::Duration::from_secs(5) => {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => panic!("no answer 5 s after the cancel: {error}"),
            }
        };
        assert!(matches!(response.outcome, OpenOutcome::Cancelled));
        assert!(cancelled_at.elapsed() < std::time::Duration::from_secs(2));
    }

    #[test]
    fn runs_multiple_workers() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(2, 2);
        let started = Arc::new(Barrier::new(3));
        let release = Arc::new(Barrier::new(3));
        let first = runtime
            .submit_page_blocked_before_read(
                source.clone(),
                0,
                Projection::all(2),
                GenerationId(1),
                {
                    let started = Arc::clone(&started);
                    let release = Arc::clone(&release);
                    move || {
                        started.wait();
                        release.wait();
                    }
                },
            )
            .unwrap();
        let second = runtime
            .submit_page_blocked_before_read(source, 0, Projection::all(2), GenerationId(1), {
                let started = Arc::clone(&started);
                let release = Arc::clone(&release);
                move || {
                    started.wait();
                    release.wait();
                }
            })
            .unwrap();
        started.wait();
        release.wait();
        loaded(first);
        loaded(second);
    }

    #[test]
    fn reports_full_queue_and_cancels_queued_work() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(1, 1);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let running = runtime
            .submit_page_blocked_before_read(
                source.clone(),
                0,
                Projection::all(2),
                GenerationId(1),
                {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    move || {
                        entered.wait();
                        release.wait();
                    }
                },
            )
            .unwrap();
        entered.wait();
        let queued = runtime
            .submit_page(source.clone(), 0, Projection::all(2), GenerationId(2))
            .unwrap();
        assert!(matches!(
            runtime.submit_page(source, 0, Projection::all(2), GenerationId(3)),
            Err(SubmitError::QueueFull)
        ));
        queued.cancel();
        release.wait();
        loaded(running);
        assert!(matches!(
            queued.recv().unwrap().outcome,
            PageOutcome::Cancelled
        ));
    }

    #[test]
    fn preserves_generations_for_stale_result_handling() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(1, 2);
        let response = loaded(
            runtime
                .submit_page(source, 0, Projection::all(2), GenerationId(4))
                .unwrap(),
        );
        assert_eq!(response.generation_id, GenerationId(4));
    }

    #[test]
    fn cancellation_before_execution_and_repeated_cancellation_are_safe() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(1, 1);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let running = runtime
            .submit_page_blocked_before_read(
                source.clone(),
                0,
                Projection::all(2),
                GenerationId(1),
                {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    move || {
                        entered.wait();
                        release.wait();
                    }
                },
            )
            .unwrap();
        entered.wait();
        let task = runtime
            .submit_page(source, 0, Projection::all(2), GenerationId(1))
            .unwrap();
        task.cancel();
        task.cancel();
        release.wait();
        loaded(running);
        assert!(matches!(
            task.recv().unwrap().outcome,
            PageOutcome::Cancelled
        ));
    }

    #[test]
    fn propagates_read_failures_and_ignores_dropped_receivers() {
        let (_dir, source, path) = test_source();
        let (_valid_dir, valid_source, _) = test_source();
        fs::remove_file(path).unwrap();
        let runtime = runtime(1, 2);
        let task = runtime
            .submit_page(source.clone(), 0, Projection::all(2), GenerationId(1))
            .unwrap();
        assert!(matches!(
            task.recv().unwrap().outcome,
            PageOutcome::ReadFailed(_)
        ));
        drop(
            runtime
                .submit_page(valid_source.clone(), 0, Projection::all(2), GenerationId(2))
                .unwrap(),
        );
        loaded(
            runtime
                .submit_page(valid_source, 0, Projection::all(2), GenerationId(3))
                .unwrap(),
        );
    }

    #[test]
    fn shutdown_cancels_pending_work_without_deadlocking() {
        let (_dir, source, _) = test_source();
        let runtime = runtime(1, 1);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let running = runtime
            .submit_page_blocked_before_read(
                source.clone(),
                0,
                Projection::all(2),
                GenerationId(1),
                {
                    let entered = Arc::clone(&entered);
                    let release = Arc::clone(&release);
                    move || {
                        entered.wait();
                        release.wait();
                    }
                },
            )
            .unwrap();
        entered.wait();
        let queued = runtime
            .submit_page(source, 0, Projection::all(2), GenerationId(2))
            .unwrap();
        let shutdown_flag = Arc::clone(&runtime.shutdown);
        let shutdown = std::thread::spawn(move || {
            let mut runtime = runtime;
            runtime.shutdown();
        });
        while !shutdown_flag.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        release.wait();
        shutdown.join().unwrap();
        let _ = running.recv().unwrap();
        assert!(matches!(
            queued.recv().unwrap().outcome,
            PageOutcome::Cancelled
        ));
    }

    #[test]
    fn handles_do_not_hold_shutdown_open() {
        let runtime = runtime(1, 1);
        let handle = runtime.handle();
        let mut runtime = runtime;

        runtime.shutdown();
        assert!(matches!(
            handle.submit_open("missing.parquet", GenerationId(1)),
            Err(SubmitError::Shutdown)
        ));
    }
}
