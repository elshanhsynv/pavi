use anyhow::Error;
use arrow_array::RecordBatch;
use parquet_reader::{
    DataPage, FileChanged, FilteredWindow, ParquetSource, PartialAggregate, SortMerge,
};
use std::sync::{Arc, Mutex};

use crate::{GenerationId, TaskId};

/// The terminal outcome of one requested Parquet page.
#[derive(Debug)]
pub enum PageOutcome {
    Loaded(DataPage),
    Batch(RecordBatch),
    Batches(Vec<RecordBatch>),
    /// Filtered rows plus the source row to resume scanning from.
    Filtered(FilteredWindow),
    /// A sort too large for memory spilled to disk; read its rows with
    /// `RuntimeHandle::submit_sort_merge`.
    SortSpilled(Arc<Mutex<SortMerge>>),
    /// Rows matching a filter in each row group, in row-group order (see
    /// `RuntimeHandle::submit_match_counts`).
    Counted(Vec<u64>),
    /// An aggregate over some row groups, to merge with the others' (see
    /// `RuntimeHandle::submit_aggregated_in`).
    Aggregated(PartialAggregate),
    /// Rows from a spilled sort, and whether it has handed out every row.
    Merged {
        batches: Vec<RecordBatch>,
        finished: bool,
    },
    /// Whether the source's files changed on disk since it opened (see
    /// `RuntimeHandle::submit_change_check`): `Some` says what changed.
    Checked(Option<FileChanged>),
    /// The cell a whole-file find stopped at, as (row, position among the
    /// columns searched); `None` when no cell matches (see
    /// `RuntimeHandle::submit_find_text`).
    FoundText(Option<(u64, usize)>),
    /// Result rows dropped without being handed out, for a jump ahead (see
    /// `RuntimeHandle::submit_cursor_skip` and `submit_sort_merge_skip`): how
    /// many, the source row a scan resumes from, and whether the result ended.
    Skipped {
        rows: u64,
        next_row: Option<u64>,
        finished: bool,
    },
    Cancelled,
    ReadFailed(Error),
}

/// A page-read outcome tagged with the request and UI generation that created it.
#[derive(Debug)]
pub struct PageResponse {
    pub task_id: TaskId,
    pub generation_id: GenerationId,
    pub outcome: PageOutcome,
}

pub enum OpenOutcome {
    Opened(Arc<ParquetSource>),
    Cancelled,
    OpenFailed(Error),
}

pub struct OpenResponse {
    pub task_id: TaskId,
    pub generation_id: GenerationId,
    pub outcome: OpenOutcome,
}
