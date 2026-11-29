//! Sorted reads: in-memory sorts and the sequence column for spilled ones.

use super::*;

/// Column positions and direction for sorting buffered rows. `sequence` holds each
/// row's position in the filtered input and breaks ties so sorting is stable.
/// The result of [`ParquetSource::read_sorted`].
#[derive(Debug)]
pub enum SortOutput {
    /// Everything fit in memory: the sorted rows, in page-sized batches.
    InMemory(Vec<RecordBatch>),
    /// The sort spilled to disk; rows come from the merge as they are asked for.
    Spilled(SortMerge),
}

/// Appends a sequence-number column starting at `first`.
fn with_sequence(batch: RecordBatch, first: u64) -> Result<RecordBatch> {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(
        "__pavi_sequence",
        DataType::UInt64,
        false,
    )));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(UInt64Array::from_iter_values(
        first..first + batch.num_rows() as u64,
    )));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// Checks sort keys against a schema: every key column must be comparable.
pub fn check_sort(schema: &Schema, sort: &[SortSpec]) -> Result<()> {
    validate_sort_keys(sort)?;
    for key in sort {
        let field = schema
            .fields()
            .get(key.column)
            .ok_or_else(|| anyhow!("sort column {} out of range", key.column))?;
        if !is_comparable(field.data_type()) {
            bail!(
                "sorting is not supported for {:?} columns",
                field.data_type()
            );
        }
    }
    Ok(())
}

impl ParquetSource {
    /// Reads, sorts, and returns 4,096-row output batches for one supported sort key.
    ///
    /// Rows that pass `filter` must fit in `budget`. With `limit` (at most
    /// `budget.max_rows()`), only the best `limit` rows are kept while scanning, so
    /// `ORDER BY … LIMIT n` works on files of any size. Ties keep file order.
    /// PAVI has no external sort for larger inputs. `checkpoint` is called before each
    /// decoded batch with the number of source rows scanned so far; when it returns
    /// `true` the read ends with a [`Cancelled`] error.
    pub fn read_sorted(
        &self,
        filter: Option<&FilterExpr>,
        projection: &Projection,
        sort: &[SortSpec],
        budget: SortBudget,
        limit: Option<usize>,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<SortOutput> {
        self.validate_sort(sort)?;
        if let Some(filter) = filter {
            self.validate_filter(filter)?;
        }
        if limit == Some(0) {
            return Ok(SortOutput::InMemory(Vec::new()));
        }
        let top = limit.filter(|limit| *limit <= budget.max_rows());

        let filter_columns = filter
            .map(|filter| filter.columns(&self.dataset_metadata.schema))
            .transpose()?
            .unwrap_or_default();
        let mut read_columns = projection.as_slice().to_vec();
        for key in sort {
            if !read_columns.contains(&key.column) {
                read_columns.push(key.column);
            }
        }
        // Columns kept with each row: the output, then sort keys not in it.
        let kept_columns = read_columns.clone();
        for column in filter_columns {
            if !read_columns.contains(&column) {
                read_columns.push(column);
            }
        }
        let read_projection = Projection::columns(read_columns, self.column_count())?;
        let kept_positions = kept_columns
            .iter()
            .map(|column| projected_position(&read_projection, *column, "sort"))
            .collect::<Result<Vec<_>>>()?;
        let position_in_kept = |column: usize| {
            kept_columns
                .iter()
                .position(|kept| *kept == column)
                .ok_or_else(|| anyhow!("sort column {column} was not kept"))
        };
        let order = SortKeys {
            keys: sort
                .iter()
                .map(|key| Ok((position_in_kept(key.column)?, *key)))
                .collect::<Result<Vec<_>>>()?,
            sequence: kept_columns.len(),
        };
        let key_types = sort
            .iter()
            .map(|key| {
                self.dataset_metadata
                    .schema
                    .fields()
                    .get(key.column)
                    .map(|field| field.data_type())
                    .ok_or_else(|| anyhow!("sort column {} out of range", key.column))
            })
            .collect::<Result<Vec<_>>>()?;
        let by_rows = crate::spill::sorts_by_rows(&key_types);
        let encoding_per_row = if by_rows {
            (sort.len() + 1) * crate::spill::ROW_ENCODING_BYTES_PER_KEY
        } else {
            0
        };
        let output_positions = projection
            .as_slice()
            .iter()
            .map(|column| position_in_kept(*column))
            .collect::<Result<Vec<_>>>()?;

        let mut rows = 0_usize;
        let mut bytes = 0_usize;
        let mut sequence = 0_u64;
        let mut retained = Vec::new();
        let mut runs: Option<RunWriter> = None;
        let mut scanned_total = 0_u64;
        let mut next_group = 0;
        let keep = |row_group: &RowGroupInfo| {
            filter.is_none_or(|filter| self.row_group_might_match(filter, row_group))
        };
        while let Some(run) = self.next_scan_run(&mut next_group, 0, &keep)? {
            let (file, mut reader, mut row_map) =
                self.run_reader(&run, &read_projection, 0, filter)?;
            while let Some(batch) = reader.next().transpose()? {
                if checkpoint(row_map.position()) {
                    return Err(Cancelled.into());
                }
                row_map.take(batch.num_rows())?;
                scanned_total = row_map.position();
                let batch = self.reorder_batch(batch, &read_projection, file)?;
                let batch = match filter {
                    Some(filter) => filter_record_batch(
                        &batch,
                        &self.evaluate_filter(filter, &batch, &read_projection)?,
                    )?,
                    None => batch,
                };
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = batch.project(&kept_positions)?;
                let batch_rows = batch.num_rows();
                let batch = with_sequence(batch, sequence)?;
                sequence += batch_rows as u64;
                rows = rows.saturating_add(batch_rows);
                bytes = bytes.saturating_add(batch.get_array_memory_size());
                retained.push(batch);
                if let Some(top) = top
                    && rows >= top.saturating_add(8 * BATCH_SIZE)
                {
                    let kept = order.sort(&retained, Some(top))?;
                    rows = kept.num_rows();
                    bytes = kept.get_array_memory_size();
                    retained = vec![kept];
                }
                // Rows, their sorted copy and the concatenation, the indices,
                // and for keys sorted through the row format their encoding.
                let over_budget = (top.is_none() && rows > budget.max_rows())
                    || bytes
                        .saturating_mul(3 + usize::from(by_rows))
                        .saturating_add(rows.saturating_mul(8 + encoding_per_row))
                        > budget.max_bytes();
                if over_budget {
                    // Too many rows to sort in memory: write them out as a sorted
                    // run. Under a LIMIT a run needs only its best `top` rows: a
                    // row with `top` better rows in its own run can't be in the
                    // result. The merge applies the LIMIT.
                    let writer = match &mut runs {
                        Some(writer) => writer,
                        None => runs.insert(RunWriter::new()?),
                    };
                    writer.write(&order.sort(&retained, top)?)?;
                    retained.clear();
                    rows = 0;
                    bytes = 0;
                }
            }
        }

        match runs {
            Some(mut writer) => {
                if !retained.is_empty() {
                    writer.write(&order.sort(&retained, None)?)?;
                }
                drop(retained);
                let merge = writer.into_merge(order, output_positions, limit, &|| {
                    checkpoint(scanned_total)
                })?;
                Ok(SortOutput::Spilled(merge))
            }
            None if retained.is_empty() => Ok(SortOutput::InMemory(Vec::new())),
            None => {
                let sorted = order.sort(&retained, top)?.project(&output_positions)?;
                Ok(SortOutput::InMemory(
                    (0..sorted.num_rows())
                        .step_by(PAGE_LEN)
                        .map(|first_row| {
                            sorted.slice(first_row, (sorted.num_rows() - first_row).min(PAGE_LEN))
                        })
                        .collect(),
                ))
            }
        }
    }

    pub fn validate_sort(&self, sort: &[SortSpec]) -> Result<()> {
        check_sort(&self.dataset_metadata.schema, sort)
    }
}
