//! Searching the whole file for text (ADR 0022).

use super::*;

/// One stretch of rows [`ParquetSource::find_text`] reads, and the cells in
/// it that count (cells are numbered row * columns + position).
struct FindPass {
    first: u64,
    end: u64,
    cells: std::ops::RangeInclusive<u64>,
}

impl FindPass {
    fn new(first: u64, end: u64, cells: std::ops::RangeInclusive<u64>) -> Self {
        Self { first, end, cells }
    }
}

/// Rows [`ParquetSource::find_text`] reads at a time; it checks for
/// cancellation between them.
pub const FIND_WINDOW_ROWS: usize = 4 * PAGE_LEN;

impl ParquetSource {
    /// Finds the next cell, after `from` (before it when `backwards`), whose
    /// text as the grid shows it contains `needle`, ignoring case, in the
    /// whole file (ADR 0022). Cells are taken row by row and, within a row, in
    /// the order of `columns` (source columns, as displayed). The search wraps
    /// around the file once, so `from` itself is looked at last; with no
    /// `from` it starts at the first (last) cell. Returns the row and the
    /// position in `columns`, or `None` when no cell matches.
    ///
    /// Rows are read [`FIND_WINDOW_ROWS`] at a time, with only `columns`, and
    /// `checkpoint(rows looked at)` is called before each window; when it
    /// returns `true` the search ends with [`Cancelled`].
    pub fn find_text(
        &self,
        needle: &crate::value::TextNeedle,
        columns: &[usize],
        from: Option<(u64, usize)>,
        backwards: bool,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<Option<(u64, usize)>> {
        let total = self.row_count();
        let width = columns.len() as u64;
        if needle.is_empty() || total == 0 || width == 0 {
            return Ok(None);
        }
        let projection = Projection::columns(columns.to_vec(), self.column_count())?;
        let schema = &self.dataset_metadata.schema;
        // Columns whose text can never hold the needle are not looked at.
        let searched = columns
            .iter()
            .map(|column| needle.could_match(schema.field(*column).data_type()))
            .collect::<Vec<_>>();
        if !searched.contains(&true) {
            return Ok(None);
        }
        // Cells are numbered row * width + position, in reading order.
        let start = from
            .map(|(row, position)| row.min(total - 1) * width + (position as u64).min(width - 1));
        // The rows to read, in order, and which cells of them count: first
        // from `from` to the end (start), then around to `from`.
        let passes = match (start, backwards) {
            (None, _) => vec![FindPass::new(0, total, 0..=u64::MAX)],
            (Some(start), false) => {
                let row = start / width;
                vec![
                    FindPass::new(row, total, start + 1..=u64::MAX),
                    FindPass::new(0, row + 1, 0..=start),
                ]
            }
            (Some(start), true) => {
                let row = start / width;
                let mut passes = Vec::with_capacity(2);
                // From the very first cell, nothing comes before it.
                if let Some(last) = start.checked_sub(1) {
                    passes.push(FindPass::new(0, row + 1, 0..=last));
                }
                passes.push(FindPass::new(row, total, start..=u64::MAX));
                passes
            }
        };
        let mut looked_at = 0_u64;
        for FindPass {
            first,
            end,
            cells: counts,
        } in &passes
        {
            let windows = (*first..*end)
                .step_by(FIND_WINDOW_ROWS)
                .map(|window| (window, (window + FIND_WINDOW_ROWS as u64).min(*end)))
                .collect::<Vec<_>>();
            let ordered: Box<dyn Iterator<Item = &(u64, u64)>> = if backwards {
                Box::new(windows.iter().rev())
            } else {
                Box::new(windows.iter())
            };
            for &(window_start, window_end) in ordered {
                if checkpoint(looked_at) {
                    return Err(Cancelled.into());
                }
                let rows = usize::try_from(window_end - window_start)?;
                looked_at += rows as u64;
                let batch = self.read_window(window_start, rows, &projection)?;
                let matches = batch
                    .columns()
                    .iter()
                    .zip(&searched)
                    .map(|(array, searched)| {
                        if *searched {
                            crate::value::text_matches(array.as_ref(), needle).map(Some)
                        } else {
                            Ok(None)
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                let cell_found = |offset: usize, position: usize| {
                    matches[position]
                        .as_ref()
                        .is_some_and(|found| found.value(offset))
                        && counts
                            .contains(&((window_start + offset as u64) * width + position as u64))
                };
                let offsets: Box<dyn Iterator<Item = usize>> = if backwards {
                    Box::new((0..batch.num_rows()).rev())
                } else {
                    Box::new(0..batch.num_rows())
                };
                for offset in offsets {
                    let positions: Box<dyn Iterator<Item = usize>> = if backwards {
                        Box::new((0..columns.len()).rev())
                    } else {
                        Box::new(0..columns.len())
                    };
                    for position in positions {
                        if cell_found(offset, position) {
                            return Ok(Some((window_start + offset as u64, position)));
                        }
                    }
                }
            }
        }
        Ok(None)
    }
}
