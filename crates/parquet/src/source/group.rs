//! Grouping and aggregates: `Scalar`, accumulators, group keys and the
//! output arrays and schemas.

use super::*;

/// Bytes one `COUNT(DISTINCT …)` value costs besides its own, for its slot
/// in the hash set; counted against the group budget.
const DISTINCT_ENTRY_BYTES: usize = 32;

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) enum Scalar {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(u64),
    Utf8(String),
    Date32(i32),
    Date64(i64),
    Timestamp(i64),
    /// Time of day in the column's unit.
    Time(i64),
    /// Unscaled decimal; one column always has one scale.
    Decimal(i128),
    /// A length of time in the column's unit.
    Duration(i64),
    /// Binary values, compared byte by byte.
    Bytes(Vec<u8>),
}

/// Variant tags of [`Scalar::encode`].
const KEY_NULL: u8 = 0;

const KEY_UTF8: u8 = 5;

const KEY_BYTES: u8 = 12;

impl Scalar {
    /// Appends bytes that tell values apart exactly as `==` does: a tag for
    /// the variant, then a fixed-width payload, or a length and the bytes.
    /// Group keys are looked up by this encoding, so no `Scalar` (and no copy
    /// of a text value) is built for a row whose group exists.
    pub(super) fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Null => out.push(KEY_NULL),
            Self::Bool(value) => out.extend([1, u8::from(*value)]),
            Self::I64(value) => encode_fixed(2, &value.to_le_bytes(), out),
            Self::U64(value) => encode_fixed(3, &value.to_le_bytes(), out),
            Self::F64(value) => encode_fixed(4, &value.to_le_bytes(), out),
            Self::Utf8(value) => encode_bytes(KEY_UTF8, value.as_bytes(), out),
            Self::Date32(value) => encode_fixed(6, &value.to_le_bytes(), out),
            Self::Date64(value) => encode_fixed(7, &value.to_le_bytes(), out),
            Self::Timestamp(value) => encode_fixed(8, &value.to_le_bytes(), out),
            Self::Time(value) => encode_fixed(9, &value.to_le_bytes(), out),
            Self::Decimal(value) => encode_fixed(10, &value.to_le_bytes(), out),
            Self::Duration(value) => encode_fixed(11, &value.to_le_bytes(), out),
            Self::Bytes(value) => encode_bytes(KEY_BYTES, value, out),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Utf8(value) => 16 + value.len(),
            Self::Bytes(value) => 16 + value.len(),
            _ => 16,
        }
    }

    pub(crate) fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub(crate) fn f64(&self) -> Result<f64> {
        match self {
            Self::F64(value) => Ok(f64::from_bits(*value)),
            Self::I64(value) => Ok(*value as f64),
            Self::U64(value) => Ok(*value as f64),
            // Unscaled: AVG divides by the scale (`Accumulator::Avg::divisor`).
            Self::Decimal(value) => Ok(*value as f64),
            _ => bail!("aggregate encountered an incompatible numeric value"),
        }
    }
}

/// The continuous quantile at `fraction` of `values`: sorts them, then
/// interpolates between the two values either side of the position
/// `fraction * (n - 1)`. `None` for no values.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "the position is finite and within 0..=last"
)]
fn quantile(values: &[f64], fraction: f64) -> Option<f64> {
    let mut sorted = values.to_vec();
    sorted.sort_unstable_by(f64::total_cmp);
    let last = sorted.len().checked_sub(1)?;
    let position = fraction.clamp(0.0, 1.0) * last as f64;
    let below = position.floor() as usize;
    let above = position.ceil() as usize;
    let (low, high) = (sorted[below.min(last)], sorted[above.min(last)]);
    Some(low + (high - low) * (position - below as f64))
}

pub(crate) enum Accumulator {
    Count(u64),
    SumI64(Option<i64>),
    SumU64(Option<u64>),
    SumF64(Option<f64>),
    /// Unscaled decimal sum.
    SumDecimal(Option<i128>),
    Avg {
        sum: f64,
        count: u64,
        /// 10^scale for decimals, so the mean comes out in the column's units.
        divisor: f64,
    },
    Min(Option<Scalar>),
    Max(Option<Scalar>),
    /// The distinct values seen, and their bytes.
    CountDistinct {
        values: HashSet<Scalar>,
        bytes: usize,
    },
    /// Running count, mean and sum of squared differences (Welford), for the
    /// standard deviations and variances; values in the column's units.
    Moments {
        count: u64,
        mean: f64,
        squares: f64,
        divisor: f64,
    },
    /// Every value, in the column's units, for `MEDIAN` and `QUANTILE_CONT`.
    Quantile {
        values: Vec<f64>,
        divisor: f64,
    },
}

impl Accumulator {
    pub(crate) fn new(expression: AggregateExpr, data_type: Option<&DataType>) -> Result<Self> {
        match expression.function() {
            AggregateFunction::Count => Ok(Self::Count(0)),
            AggregateFunction::Sum => match data_type {
                Some(data_type) if is_decimal(data_type) => Ok(Self::SumDecimal(None)),
                Some(data_type) if is_signed_integer(data_type) => Ok(Self::SumI64(None)),
                Some(data_type) if is_unsigned_integer(data_type) => Ok(Self::SumU64(None)),
                Some(DataType::Float32 | DataType::Float64) => Ok(Self::SumF64(None)),
                _ => bail!("SUM needs a numeric column"),
            },
            AggregateFunction::Avg => Ok(Self::Avg {
                sum: 0.0,
                count: 0,
                divisor: data_type.map_or(1.0, decimal_divisor),
            }),
            AggregateFunction::Min => Ok(Self::Min(None)),
            AggregateFunction::Max => Ok(Self::Max(None)),
            AggregateFunction::CountDistinct => Ok(Self::CountDistinct {
                values: HashSet::new(),
                bytes: 0,
            }),
            AggregateFunction::StdDev
            | AggregateFunction::StdDevPop
            | AggregateFunction::Variance
            | AggregateFunction::VarPop => Ok(Self::Moments {
                count: 0,
                mean: 0.0,
                squares: 0.0,
                divisor: data_type.map_or(1.0, decimal_divisor),
            }),
            AggregateFunction::Median | AggregateFunction::Quantile(_) => Ok(Self::Quantile {
                values: Vec::new(),
                divisor: data_type.map_or(1.0, decimal_divisor),
            }),
        }
    }

    /// Values kept for a quantile.
    fn kept_values(&self) -> usize {
        match self {
            Self::Quantile { values, .. } => values.len(),
            _ => 0,
        }
    }

    pub(crate) fn update(
        &mut self,
        expression: AggregateExpr,
        value: Option<Scalar>,
    ) -> Result<()> {
        match self {
            Self::Count(count) => {
                if expression.column().is_none()
                    || value.as_ref().is_some_and(|value| !value.is_null())
                {
                    *count = count.checked_add(1).context("COUNT overflow")?;
                }
            }
            Self::SumI64(sum) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let Scalar::I64(value) = value else {
                    bail!("SUM encountered an incompatible signed value");
                };
                *sum = Some(
                    sum.unwrap_or(0)
                        .checked_add(value)
                        .context("SUM overflow for signed integer")?,
                );
            }
            Self::SumU64(sum) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let Scalar::U64(value) = value else {
                    bail!("SUM encountered an incompatible unsigned value");
                };
                *sum = Some(
                    sum.unwrap_or(0)
                        .checked_add(value)
                        .context("SUM overflow for unsigned integer")?,
                );
            }
            Self::SumDecimal(sum) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let Scalar::Decimal(value) = value else {
                    bail!("SUM encountered an incompatible decimal value");
                };
                *sum = Some(
                    sum.unwrap_or(0)
                        .checked_add(value)
                        .filter(|sum| sum.unsigned_abs() < DECIMAL128_LIMIT)
                        .context("SUM overflow for decimal (more than 38 digits)")?,
                );
            }
            Self::SumF64(sum) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let value = value.f64()?;
                let next = sum.unwrap_or(0.0) + value;
                if !next.is_finite() {
                    bail!("SUM overflow for floating-point value");
                }
                *sum = Some(next);
            }
            Self::Avg { sum, count, .. } => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let next = *sum + value.f64()?;
                if !next.is_finite() {
                    bail!("AVG overflow for numeric value");
                }
                *sum = next;
                *count = count.checked_add(1).context("AVG count overflow")?;
            }
            Self::Min(current) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                if current
                    .as_ref()
                    .is_none_or(|current| scalar_compare(&value, current).is_lt())
                {
                    *current = Some(value);
                }
            }
            Self::Max(current) => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                if current
                    .as_ref()
                    .is_none_or(|current| scalar_compare(&value, current).is_gt())
                {
                    *current = Some(value);
                }
            }
            Self::CountDistinct { values, bytes } => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let size = value.bytes() + DISTINCT_ENTRY_BYTES;
                if values.insert(value) {
                    *bytes = bytes.saturating_add(size);
                }
            }
            Self::Moments {
                count,
                mean,
                squares,
                divisor,
            } => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                let value = value.f64()? / *divisor;
                *count = count.checked_add(1).context("STDDEV count overflow")?;
                let delta = value - *mean;
                *mean += delta / *count as f64;
                *squares += delta * (value - *mean);
                if !squares.is_finite() {
                    bail!("STDDEV/VARIANCE overflow for numeric value");
                }
            }
            Self::Quantile { values, divisor } => {
                let Some(value) = value.filter(|value| !value.is_null()) else {
                    return Ok(());
                };
                values.push(value.f64()? / *divisor);
            }
        }
        Ok(())
    }

    /// Adds `other`, the same aggregate over other rows, as if its rows had
    /// come after this one's. Sums of floats can differ from one pass over
    /// all the rows in the last bits, as any change in the order of adding.
    fn merge(&mut self, other: Self) -> Result<()> {
        match (self, other) {
            (Self::Count(count), Self::Count(other)) => {
                *count = count.checked_add(other).context("COUNT overflow")?;
            }
            (Self::SumI64(sum), Self::SumI64(other)) => {
                *sum = match (*sum, other) {
                    (Some(sum), Some(other)) => Some(
                        sum.checked_add(other)
                            .context("SUM overflow for signed integer")?,
                    ),
                    (sum, other) => sum.or(other),
                };
            }
            (Self::SumU64(sum), Self::SumU64(other)) => {
                *sum = match (*sum, other) {
                    (Some(sum), Some(other)) => Some(
                        sum.checked_add(other)
                            .context("SUM overflow for unsigned integer")?,
                    ),
                    (sum, other) => sum.or(other),
                };
            }
            (Self::SumDecimal(sum), Self::SumDecimal(other)) => {
                *sum = match (*sum, other) {
                    (Some(sum), Some(other)) => Some(
                        sum.checked_add(other)
                            .filter(|sum| sum.unsigned_abs() < DECIMAL128_LIMIT)
                            .context("SUM overflow for decimal (more than 38 digits)")?,
                    ),
                    (sum, other) => sum.or(other),
                };
            }
            (Self::SumF64(sum), Self::SumF64(other)) => {
                *sum = match (*sum, other) {
                    (Some(sum), Some(other)) => {
                        let next = sum + other;
                        if !next.is_finite() {
                            bail!("SUM overflow for floating-point value");
                        }
                        Some(next)
                    }
                    (sum, other) => sum.or(other),
                };
            }
            (
                Self::Avg { sum, count, .. },
                Self::Avg {
                    sum: other_sum,
                    count: other_count,
                    ..
                },
            ) => {
                let next = *sum + other_sum;
                if !next.is_finite() {
                    bail!("AVG overflow for numeric value");
                }
                *sum = next;
                *count = count
                    .checked_add(other_count)
                    .context("AVG count overflow")?;
            }
            (Self::Min(current), Self::Min(Some(other))) => {
                if current
                    .as_ref()
                    .is_none_or(|current| scalar_compare(&other, current).is_lt())
                {
                    *current = Some(other);
                }
            }
            (Self::Max(current), Self::Max(Some(other))) => {
                if current
                    .as_ref()
                    .is_none_or(|current| scalar_compare(&other, current).is_gt())
                {
                    *current = Some(other);
                }
            }
            (Self::Min(_), Self::Min(None)) | (Self::Max(_), Self::Max(None)) => {}
            (Self::CountDistinct { values, bytes }, Self::CountDistinct { values: other, .. }) => {
                for value in other {
                    let size = value.bytes() + DISTINCT_ENTRY_BYTES;
                    if values.insert(value) {
                        *bytes = bytes.saturating_add(size);
                    }
                }
            }
            (
                Self::Moments {
                    count,
                    mean,
                    squares,
                    ..
                },
                Self::Moments {
                    count: other_count,
                    mean: other_mean,
                    squares: other_squares,
                    ..
                },
            ) => {
                // Chan, Golub and LeVeque's pairwise update of Welford's sums.
                if other_count > 0 {
                    let total = count
                        .checked_add(other_count)
                        .context("STDDEV count overflow")?;
                    let delta = other_mean - *mean;
                    let (left, right, all) = (*count as f64, other_count as f64, total as f64);
                    *mean += delta * right / all;
                    *squares += other_squares + delta * delta * left * right / all;
                    *count = total;
                    if !squares.is_finite() {
                        bail!("STDDEV/VARIANCE overflow for numeric value");
                    }
                }
            }
            (Self::Quantile { values, .. }, Self::Quantile { values: other, .. }) => {
                values.extend(other);
            }
            _ => bail!("aggregates of different kinds can't be merged"),
        }
        Ok(())
    }

    pub(crate) fn value(&self, function: AggregateFunction) -> Option<Scalar> {
        match self {
            Self::Count(value) => Some(Scalar::U64(*value)),
            Self::SumI64(value) => value.map(Scalar::I64),
            Self::SumU64(value) => value.map(Scalar::U64),
            Self::SumF64(value) => value.map(|value| Scalar::F64(value.to_bits())),
            Self::SumDecimal(value) => value.map(Scalar::Decimal),
            Self::Avg {
                sum,
                count,
                divisor,
            } if *count > 0 => Some(Scalar::F64((sum / *count as f64 / divisor).to_bits())),
            Self::Avg { .. } => None,
            Self::Min(value) | Self::Max(value) => value.clone(),
            Self::CountDistinct { values, .. } => Some(Scalar::U64(values.len() as u64)),
            Self::Moments { count, squares, .. } => {
                let variance = match function {
                    AggregateFunction::StdDev | AggregateFunction::Variance if *count > 1 => {
                        *squares / (*count - 1) as f64
                    }
                    AggregateFunction::StdDevPop | AggregateFunction::VarPop if *count > 0 => {
                        *squares / *count as f64
                    }
                    _ => return None,
                };
                let value = match function {
                    AggregateFunction::StdDev | AggregateFunction::StdDevPop => variance.sqrt(),
                    _ => variance,
                };
                Some(Scalar::F64(value.to_bits()))
            }
            Self::Quantile { values, .. } => {
                let fraction = function.quantile_fraction()?;
                quantile(values, fraction).map(|value| Scalar::F64(value.to_bits()))
            }
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Min(Some(value)) | Self::Max(Some(value)) => value.bytes(),
            Self::CountDistinct { bytes, .. } => 16 + bytes,
            _ => 16,
        }
    }
}

struct GroupState {
    /// One value per GROUP BY column; empty for the one overall group.
    key: Vec<Scalar>,
    accumulators: Vec<Accumulator>,
}

impl GroupState {
    fn new(
        key: Vec<Scalar>,
        expressions: &[AggregateExpr],
        input_types: &[Option<DataType>],
    ) -> Result<Self> {
        let accumulators = expressions
            .iter()
            .zip(input_types)
            .map(|(expression, data_type)| Accumulator::new(*expression, data_type.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { key, accumulators })
    }

    fn bytes(&self) -> usize {
        64 + self.key.iter().map(Scalar::bytes).sum::<usize>()
            + self
                .accumulators
                .iter()
                .map(Accumulator::bytes)
                .sum::<usize>()
    }
}

struct GroupCollector {
    expressions: Vec<AggregateExpr>,
    input_types: Vec<Option<DataType>>,
    input_names: Vec<Option<String>>,
    output_types: Vec<DataType>,
    /// Name and type of each GROUP BY column.
    group_by: Vec<(String, DataType)>,
    groups: Vec<GroupState>,
    /// Group index by the encoded key (`Scalar::encode` of each key value).
    indexes: HashMap<Vec<u8>, usize>,
    bytes: usize,
    budget: GroupBudget,
    /// Whether a group's size can change as rows arrive: `COUNT(DISTINCT …)`,
    /// or `MIN`/`MAX` of text or binary. Otherwise it is counted once.
    sizes_vary: bool,
    /// Values kept by `MEDIAN` and `QUANTILE_CONT`, against
    /// [`MAX_QUANTILE_VALUES`] (they don't count against the group budget).
    quantile_values: usize,
    /// Whether any aggregate keeps values, so they are counted at all.
    keeps_values: bool,
}

impl GroupCollector {
    fn new(aggregate: &AggregateSpec, schema: &Schema, budget: GroupBudget) -> Result<Self> {
        let expressions = aggregate.expressions().to_vec();
        let input_types = expressions
            .iter()
            .map(|expression| {
                expression
                    .column()
                    .map(|column| {
                        schema
                            .fields()
                            .get(column)
                            .map(|field| field.data_type().clone())
                            .ok_or_else(|| anyhow!("aggregate column {column} out of range"))
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let output_types = expressions
            .iter()
            .zip(&input_types)
            .map(|(expression, data_type)| aggregate_output_type(*expression, data_type.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let input_names = expressions
            .iter()
            .map(|expression| {
                expression
                    .column()
                    .map(|column| {
                        schema
                            .fields()
                            .get(column)
                            .map(|field| field.name().to_owned())
                            .ok_or_else(|| anyhow!("aggregate column {column} out of range"))
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let group_by = aggregate
            .group_by()
            .iter()
            .map(|column| {
                schema
                    .fields()
                    .get(*column)
                    .map(|field| (field.name().to_owned(), field.data_type().clone()))
                    .ok_or_else(|| anyhow!("group column {column} out of range"))
            })
            .collect::<Result<Vec<_>>>()?;
        let sizes_vary = expressions
            .iter()
            .zip(&input_types)
            .any(|(expression, input)| match expression.function() {
                AggregateFunction::CountDistinct => true,
                AggregateFunction::Min | AggregateFunction::Max => {
                    input.as_ref().is_some_and(|data_type| {
                        crate::types::is_string(data_type)
                            || matches!(
                                data_type,
                                DataType::Binary
                                    | DataType::LargeBinary
                                    | DataType::BinaryView
                                    | DataType::FixedSizeBinary(_)
                            )
                    })
                }
                _ => false,
            });
        let mut collector = Self {
            expressions,
            input_types,
            input_names,
            output_types,
            group_by,
            groups: Vec::new(),
            indexes: HashMap::new(),
            bytes: 0,
            budget,
            sizes_vary,
            quantile_values: 0,
            keeps_values: aggregate
                .expressions()
                .iter()
                .any(|expression| expression.function().keeps_values()),
        };
        if collector.group_by.is_empty() {
            collector.add_group(Vec::new(), Vec::new())?;
        }
        Ok(collector)
    }

    fn update_batch(
        &mut self,
        batch: &RecordBatch,
        group_positions: &[usize],
        expression_positions: &[Option<usize>],
    ) -> Result<()> {
        if group_positions.len() != self.group_by.len() {
            bail!("aggregate group projection was inconsistent");
        }
        let key_columns = self
            .group_by
            .iter()
            .zip(group_positions)
            .map(|((_, data_type), position)| (batch.column(*position).as_ref(), data_type.clone()))
            .collect::<Vec<_>>();
        let mut encoded = Vec::new();
        for row in 0..batch.num_rows() {
            // Without GROUP BY every row is in the one group.
            let index = if key_columns.is_empty() {
                0
            } else {
                encoded.clear();
                for (array, data_type) in &key_columns {
                    encode_key_at(*array, row, data_type, &mut encoded)?;
                }
                match self.indexes.get(encoded.as_slice()) {
                    Some(index) => *index,
                    None => {
                        let key = key_columns
                            .iter()
                            .map(|(array, data_type)| scalar_at(*array, row, data_type))
                            .collect::<Result<Vec<_>>>()?;
                        self.add_group(encoded.clone(), key)?
                    }
                }
            };
            let before = if self.sizes_vary {
                self.groups[index].bytes()
            } else {
                0
            };
            for (expression_index, ((expression, input_type), position)) in self
                .expressions
                .iter()
                .zip(&self.input_types)
                .zip(expression_positions)
                .enumerate()
            {
                let value = match (input_type, position) {
                    (Some(_), Some(position))
                        if expression.function() == AggregateFunction::Count =>
                    {
                        Some(if batch.column(*position).is_null(row) {
                            Scalar::Null
                        } else {
                            Scalar::Bool(true)
                        })
                    }
                    (Some(data_type), Some(position)) => {
                        Some(scalar_at(batch.column(*position).as_ref(), row, data_type)?)
                    }
                    (None, None) => None,
                    _ => bail!("aggregate input projection was inconsistent"),
                };
                let accumulator = self.groups[index]
                    .accumulators
                    .get_mut(expression_index)
                    .ok_or_else(|| anyhow!("aggregate accumulator was lost"))?;
                if !self.keeps_values {
                    accumulator.update(*expression, value)?;
                    continue;
                }
                let kept = accumulator.kept_values();
                accumulator.update(*expression, value)?;
                if accumulator.kept_values() > kept {
                    self.quantile_values += 1;
                    if self.quantile_values > MAX_QUANTILE_VALUES {
                        bail!(
                            "MEDIAN and QUANTILE_CONT keep every value, and this query needs \
                             more than {MAX_QUANTILE_VALUES}; filter the rows first"
                        );
                    }
                }
            }
            if self.sizes_vary {
                let after = self.groups[index].bytes();
                self.bytes = self.bytes.saturating_sub(before).saturating_add(after);
                if self.bytes > self.budget.max_bytes() {
                    bail!(
                        "grouped aggregate exceeds the in-memory group budget of {} bytes",
                        self.budget.max_bytes()
                    );
                }
            }
        }
        Ok(())
    }

    fn update_count_all(&mut self, rows: u64) -> Result<()> {
        for accumulator in &mut self.groups[0].accumulators {
            let Accumulator::Count(count) = accumulator else {
                bail!("COUNT(*) fast path received a non-count aggregate");
            };
            *count = count.checked_add(rows).context("COUNT overflow")?;
        }
        Ok(())
    }

    /// Adds `other`'s groups, the same aggregate over rows after this one's:
    /// a group both have is merged, a new one is added after the others, so
    /// groups stay in the order their first rows came. The budgets apply to
    /// the result as to one pass over all the rows.
    fn merge(&mut self, other: Self) -> Result<()> {
        let mut encoded_keys = vec![Vec::new(); other.groups.len()];
        for (encoded, index) in other.indexes {
            if let Some(slot) = encoded_keys.get_mut(index) {
                *slot = encoded;
            }
        }
        self.quantile_values = self.quantile_values.saturating_add(other.quantile_values);
        if self.quantile_values > MAX_QUANTILE_VALUES {
            bail!(
                "MEDIAN and QUANTILE_CONT keep every value, and this query needs \
                 more than {MAX_QUANTILE_VALUES}; filter the rows first"
            );
        }
        for (group, encoded) in other.groups.into_iter().zip(encoded_keys) {
            let index = match self.indexes.get(encoded.as_slice()) {
                Some(index) => *index,
                None => self.add_group(encoded, group.key)?,
            };
            let state = self
                .groups
                .get_mut(index)
                .ok_or_else(|| anyhow!("aggregate group was lost"))?;
            let before = state.bytes();
            for (accumulator, other) in state.accumulators.iter_mut().zip(group.accumulators) {
                accumulator.merge(other)?;
            }
            let after = state.bytes();
            self.bytes = self.bytes.saturating_sub(before).saturating_add(after);
            if self.bytes > self.budget.max_bytes() {
                bail!(
                    "grouped aggregate exceeds the in-memory group budget of {} bytes",
                    self.budget.max_bytes()
                );
            }
        }
        Ok(())
    }

    /// Adds the group whose key is `key` (encoded as `encoded`); the caller
    /// has looked it up and not found it.
    fn add_group(&mut self, encoded: Vec<u8>, key: Vec<Scalar>) -> Result<usize> {
        if self.groups.len() >= self.budget.max_groups() {
            bail!(
                "grouped aggregate exceeds the in-memory group budget of {} groups",
                self.budget.max_groups()
            );
        }
        let state = GroupState::new(key, &self.expressions, &self.input_types)?;
        // The encoded key is kept too, as the index's key.
        let next_bytes = self
            .bytes
            .saturating_add(state.bytes())
            .saturating_add(encoded.len());
        if next_bytes > self.budget.max_bytes() {
            bail!(
                "grouped aggregate exceeds the in-memory group budget of {} bytes",
                self.budget.max_bytes()
            );
        }
        let index = self.groups.len();
        self.bytes = next_bytes;
        self.indexes.insert(encoded, index);
        self.groups.push(state);
        Ok(index)
    }

    fn finish(self) -> Result<RecordBatch> {
        let mut arrays: Vec<ArrayRef> = Vec::new();
        for (index, (_, data_type)) in self.group_by.iter().enumerate() {
            arrays.push(build_array(
                data_type,
                &self
                    .groups
                    .iter()
                    .map(|group| group.key.get(index).cloned())
                    .collect::<Vec<_>>(),
            )?);
        }
        for (index, (expression, output_type)) in
            self.expressions.iter().zip(&self.output_types).enumerate()
        {
            arrays.push(build_array(
                output_type,
                &self
                    .groups
                    .iter()
                    .map(|group| group.accumulators[index].value(expression.function()))
                    .collect::<Vec<_>>(),
            )?);
        }
        RecordBatch::try_new(self.output_schema(), arrays).map_err(Into::into)
    }

    fn output_schema(&self) -> Arc<Schema> {
        let mut fields = Vec::new();
        for (name, data_type) in &self.group_by {
            fields.push(Field::new(name, data_type.clone(), true));
        }
        for (index, (expression, output_type)) in
            self.expressions.iter().zip(&self.output_types).enumerate()
        {
            fields.push(Field::new(
                aggregate_name(*expression, &self.input_names[index]),
                output_type.clone(),
                !matches!(
                    expression.function(),
                    AggregateFunction::Count | AggregateFunction::CountDistinct
                ),
            ));
        }
        Arc::new(Schema::new(fields))
    }
}

pub(crate) fn aggregate_output_type(
    expression: AggregateExpr,
    input: Option<&DataType>,
) -> Result<DataType> {
    match expression.function() {
        AggregateFunction::Count | AggregateFunction::CountDistinct => Ok(DataType::UInt64),
        AggregateFunction::Sum if input.is_some_and(is_signed_integer) => Ok(DataType::Int64),
        // A sum keeps the scale and gets the widest decimal precision.
        AggregateFunction::Sum => match input {
            Some(
                DataType::Decimal32(_, scale)
                | DataType::Decimal64(_, scale)
                | DataType::Decimal128(_, scale),
            ) => Ok(DataType::Decimal128(38, *scale)),
            _ if input.is_some_and(is_unsigned_integer) => Ok(DataType::UInt64),
            _ if input.is_some_and(is_float) => Ok(DataType::Float64),
            _ => bail!("aggregate expression has an unsupported input type"),
        },
        AggregateFunction::Avg
        | AggregateFunction::StdDev
        | AggregateFunction::StdDevPop
        | AggregateFunction::Variance
        | AggregateFunction::VarPop
        | AggregateFunction::Median
        | AggregateFunction::Quantile(_)
            if input.is_some_and(is_summable) =>
        {
            Ok(DataType::Float64)
        }
        AggregateFunction::Min | AggregateFunction::Max => {
            input.cloned().context("MIN/MAX needs a source column")
        }
        _ => bail!("aggregate expression has an unsupported input type"),
    }
}

fn aggregate_name(expression: AggregateExpr, input: &Option<String>) -> String {
    let function = expression.function().sql_name();
    match (expression.function(), expression.column(), input) {
        (AggregateFunction::Count, None, _) => "COUNT(*)".to_string(),
        (AggregateFunction::CountDistinct, Some(_), Some(column)) => {
            format!("COUNT(DISTINCT {column})")
        }
        (AggregateFunction::Quantile(_), Some(_), Some(column)) => format!(
            "{function}({column}, {})",
            expression
                .function()
                .quantile_fraction()
                .unwrap_or_default()
        ),
        (_, Some(_), Some(column)) => format!("{function}({column})"),
        _ => function.to_string(),
    }
}

fn encode_fixed(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    out.extend_from_slice(payload);
}

fn encode_bytes(tag: u8, value: &[u8], out: &mut Vec<u8>) {
    out.push(tag);
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(value);
}

/// Appends `scalar_at(array, row, data_type)?.encode(..)`, reading text and
/// binary values in place instead of copying them into a `Scalar`.
pub(super) fn encode_key_at(
    array: &dyn Array,
    row: usize,
    data_type: &DataType,
    out: &mut Vec<u8>,
) -> Result<()> {
    if array.is_null(row) {
        out.push(KEY_NULL);
        return Ok(());
    }
    fn value<'a, T: 'static>(
        array: &'a dyn Array,
        read: impl Fn(&'a T) -> &'a [u8],
    ) -> Result<&'a [u8]> {
        array
            .as_any()
            .downcast_ref::<T>()
            .map(read)
            .context("read group key value")
    }
    let borrowed = match data_type {
        DataType::Utf8 => Some((
            KEY_UTF8,
            value(array, |a: &StringArray| a.value(row).as_bytes())?,
        )),
        DataType::LargeUtf8 => Some((
            KEY_UTF8,
            value(array, |a: &LargeStringArray| a.value(row).as_bytes())?,
        )),
        DataType::Utf8View => Some((
            KEY_UTF8,
            value(array, |a: &StringViewArray| a.value(row).as_bytes())?,
        )),
        DataType::Binary => Some((KEY_BYTES, value(array, |a: &BinaryArray| a.value(row))?)),
        DataType::LargeBinary => Some((
            KEY_BYTES,
            value(array, |a: &LargeBinaryArray| a.value(row))?,
        )),
        DataType::BinaryView => {
            Some((KEY_BYTES, value(array, |a: &BinaryViewArray| a.value(row))?))
        }
        DataType::FixedSizeBinary(_) => Some((
            KEY_BYTES,
            value(array, |a: &FixedSizeBinaryArray| a.value(row))?,
        )),
        _ => None,
    };
    match borrowed {
        Some((tag, bytes)) => encode_bytes(tag, bytes, out),
        None => scalar_at(array, row, data_type)?.encode(out),
    }
    Ok(())
}

pub(crate) fn scalar_at(array: &dyn Array, row: usize, data_type: &DataType) -> Result<Scalar> {
    if array.is_null(row) {
        return Ok(Scalar::Null);
    }
    match data_type {
        DataType::Boolean => Ok(Scalar::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .context("read boolean aggregate value")?
                .value(row),
        )),
        DataType::Int8 => Ok(Scalar::I64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int8Array>()
                .context("read int8 aggregate value")?
                .value(row),
        ))),
        DataType::Int16 => Ok(Scalar::I64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int16Array>()
                .context("read int16 aggregate value")?
                .value(row),
        ))),
        DataType::Int32 => Ok(Scalar::I64(i64::from(
            array
                .as_any()
                .downcast_ref::<Int32Array>()
                .context("read int32 aggregate value")?
                .value(row),
        ))),
        DataType::Int64 => Ok(Scalar::I64(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .context("read int64 aggregate value")?
                .value(row),
        )),
        DataType::UInt8 => Ok(Scalar::U64(u64::from(
            array
                .as_any()
                .downcast_ref::<UInt8Array>()
                .context("read uint8 aggregate value")?
                .value(row),
        ))),
        DataType::UInt16 => Ok(Scalar::U64(u64::from(
            array
                .as_any()
                .downcast_ref::<UInt16Array>()
                .context("read uint16 aggregate value")?
                .value(row),
        ))),
        DataType::UInt32 => Ok(Scalar::U64(u64::from(
            array
                .as_any()
                .downcast_ref::<UInt32Array>()
                .context("read uint32 aggregate value")?
                .value(row),
        ))),
        DataType::UInt64 => Ok(Scalar::U64(
            array
                .as_any()
                .downcast_ref::<UInt64Array>()
                .context("read uint64 aggregate value")?
                .value(row),
        )),
        DataType::Float32 => Ok(Scalar::F64(
            f64::from(
                array
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .context("read float32 aggregate value")?
                    .value(row),
            )
            .to_bits(),
        )),
        DataType::Float64 => Ok(Scalar::F64(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .context("read float64 aggregate value")?
                .value(row)
                .to_bits(),
        )),
        DataType::Utf8 => Ok(Scalar::Utf8(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .context("read string aggregate value")?
                .value(row)
                .to_owned(),
        )),
        DataType::LargeUtf8 => Ok(Scalar::Utf8(
            array
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .context("read large string aggregate value")?
                .value(row)
                .to_owned(),
        )),
        DataType::Utf8View => Ok(Scalar::Utf8(
            array
                .as_any()
                .downcast_ref::<StringViewArray>()
                .context("read string view aggregate value")?
                .value(row)
                .to_owned(),
        )),
        DataType::Date32 => Ok(Scalar::Date32(
            array
                .as_any()
                .downcast_ref::<Date32Array>()
                .context("read date32 aggregate value")?
                .value(row),
        )),
        DataType::Date64 => Ok(Scalar::Date64(
            array
                .as_any()
                .downcast_ref::<Date64Array>()
                .context("read date64 aggregate value")?
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Second, _) => Ok(Scalar::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampSecondArray>()
                .context("read second timestamp aggregate value")?
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Scalar::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .context("read millisecond timestamp aggregate value")?
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Scalar::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .context("read microsecond timestamp aggregate value")?
                .value(row),
        )),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => Ok(Scalar::Timestamp(
            array
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .context("read nanosecond timestamp aggregate value")?
                .value(row),
        )),
        DataType::Time32(TimeUnit::Second) => Ok(Scalar::Time(
            array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .context("read time aggregate value")?
                .value(row)
                .into(),
        )),
        DataType::Time32(TimeUnit::Millisecond) => Ok(Scalar::Time(
            array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .context("read time aggregate value")?
                .value(row)
                .into(),
        )),
        DataType::Time64(TimeUnit::Microsecond) => Ok(Scalar::Time(
            array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .context("read time aggregate value")?
                .value(row),
        )),
        DataType::Time64(TimeUnit::Nanosecond) => Ok(Scalar::Time(
            array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .context("read time aggregate value")?
                .value(row),
        )),
        DataType::Decimal32(_, _) => Ok(Scalar::Decimal(
            array
                .as_any()
                .downcast_ref::<Decimal32Array>()
                .context("read decimal aggregate value")?
                .value(row)
                .into(),
        )),
        DataType::Decimal64(_, _) => Ok(Scalar::Decimal(
            array
                .as_any()
                .downcast_ref::<Decimal64Array>()
                .context("read decimal aggregate value")?
                .value(row)
                .into(),
        )),
        DataType::Decimal128(_, _) => Ok(Scalar::Decimal(
            array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .context("read decimal aggregate value")?
                .value(row),
        )),
        DataType::Duration(unit) => {
            let value = match unit {
                TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<DurationSecondArray>()
                    .map(|array| array.value(row)),
                TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<DurationMillisecondArray>()
                    .map(|array| array.value(row)),
                TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<DurationMicrosecondArray>()
                    .map(|array| array.value(row)),
                TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<DurationNanosecondArray>()
                    .map(|array| array.value(row)),
            };
            Ok(Scalar::Duration(
                value.context("read duration aggregate value")?,
            ))
        }
        DataType::Binary => Ok(Scalar::Bytes(
            array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .context("read binary aggregate value")?
                .value(row)
                .to_vec(),
        )),
        DataType::LargeBinary => Ok(Scalar::Bytes(
            array
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .context("read binary aggregate value")?
                .value(row)
                .to_vec(),
        )),
        DataType::BinaryView => Ok(Scalar::Bytes(
            array
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .context("read binary aggregate value")?
                .value(row)
                .to_vec(),
        )),
        DataType::FixedSizeBinary(_) => Ok(Scalar::Bytes(
            array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .context("read binary aggregate value")?
                .value(row)
                .to_vec(),
        )),
        _ => bail!("aggregate cannot read unsupported {data_type:?} values"),
    }
}

pub(crate) fn scalar_compare(left: &Scalar, right: &Scalar) -> std::cmp::Ordering {
    match (left, right) {
        (Scalar::Bool(left), Scalar::Bool(right)) => left.cmp(right),
        (Scalar::I64(left), Scalar::I64(right)) => left.cmp(right),
        (Scalar::U64(left), Scalar::U64(right)) => left.cmp(right),
        (Scalar::F64(left), Scalar::F64(right)) => {
            f64::from_bits(*left).total_cmp(&f64::from_bits(*right))
        }
        (Scalar::Utf8(left), Scalar::Utf8(right)) => left.cmp(right),
        (Scalar::Date32(left), Scalar::Date32(right)) => left.cmp(right),
        (Scalar::Date64(left), Scalar::Date64(right)) => left.cmp(right),
        (Scalar::Timestamp(left), Scalar::Timestamp(right)) => left.cmp(right),
        (Scalar::Time(left), Scalar::Time(right)) => left.cmp(right),
        (Scalar::Decimal(left), Scalar::Decimal(right)) => left.cmp(right),
        (Scalar::Duration(left), Scalar::Duration(right)) => left.cmp(right),
        (Scalar::Bytes(left), Scalar::Bytes(right)) => left.cmp(right),
        _ => std::cmp::Ordering::Equal,
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "a Float32 output column holds the f64 aggregate rounded to f32"
)]
pub(crate) fn build_array(data_type: &DataType, values: &[Option<Scalar>]) -> Result<ArrayRef> {
    macro_rules! values {
        ($convert:expr) => {
            values
                .iter()
                .map(|value| match value {
                    None | Some(Scalar::Null) => Ok(None),
                    Some(value) => Ok(Some($convert(value)?)),
                })
                .collect::<Result<Vec<_>>>()?
        };
    }
    Ok(match data_type {
        DataType::Boolean => Arc::new(BooleanArray::from(values!(|value: &Scalar| match value {
            Scalar::Bool(value) => Ok(*value),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Int8 => Arc::new(Int8Array::from(values!(|value: &Scalar| match value {
            Scalar::I64(value) => i8::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Int16 => Arc::new(Int16Array::from(values!(|value: &Scalar| match value {
            Scalar::I64(value) => i16::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Int32 => Arc::new(Int32Array::from(values!(|value: &Scalar| match value {
            Scalar::I64(value) => i32::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Int64 => Arc::new(Int64Array::from(values!(|value: &Scalar| match value {
            Scalar::I64(value) => Ok(*value),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::UInt8 => Arc::new(UInt8Array::from(values!(|value: &Scalar| match value {
            Scalar::U64(value) => u8::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::UInt16 => Arc::new(UInt16Array::from(values!(|value: &Scalar| match value {
            Scalar::U64(value) => u16::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::UInt32 => Arc::new(UInt32Array::from(values!(|value: &Scalar| match value {
            Scalar::U64(value) => u32::try_from(*value).context("aggregate value out of range"),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::UInt64 => Arc::new(UInt64Array::from(values!(|value: &Scalar| match value {
            Scalar::U64(value) => Ok(*value),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Float32 => Arc::new(Float32Array::from(values!(|value: &Scalar| {
            Ok::<_, anyhow::Error>(value.f64()? as f32)
        }))),
        DataType::Float64 => Arc::new(Float64Array::from(values!(|value: &Scalar| {
            value.f64()
        }))),
        DataType::Utf8 => Arc::new(StringArray::from(values!(|value: &Scalar| match value {
            Scalar::Utf8(value) => Ok(value.clone()),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Utf8(value) => Ok(value.clone()),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Utf8View => Arc::new(StringViewArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Utf8(value) => Ok(value.clone()),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Date32 => Arc::new(Date32Array::from(values!(|value: &Scalar| match value {
            Scalar::Date32(value) => Ok(*value),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Date64 => Arc::new(Date64Array::from(values!(|value: &Scalar| match value {
            Scalar::Date64(value) => Ok(*value),
            _ => bail!("aggregate output type mismatch"),
        }))),
        DataType::Timestamp(TimeUnit::Second, timezone) => Arc::new(
            TimestampSecondArray::from(values!(|value: &Scalar| match value {
                Scalar::Timestamp(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_timezone_opt(timezone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Millisecond, timezone) => Arc::new(
            TimestampMillisecondArray::from(values!(|value: &Scalar| match value {
                Scalar::Timestamp(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_timezone_opt(timezone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Microsecond, timezone) => Arc::new(
            TimestampMicrosecondArray::from(values!(|value: &Scalar| match value {
                Scalar::Timestamp(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_timezone_opt(timezone.clone()),
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => Arc::new(
            TimestampNanosecondArray::from(values!(|value: &Scalar| match value {
                Scalar::Timestamp(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_timezone_opt(timezone.clone()),
        ),
        DataType::Time32(TimeUnit::Second) => Arc::new(Time32SecondArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Time(value) => i32::try_from(*value).context("time out of range"),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Time32(TimeUnit::Millisecond) => Arc::new(Time32MillisecondArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Time(value) => i32::try_from(*value).context("time out of range"),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Time64(TimeUnit::Microsecond) => Arc::new(Time64MicrosecondArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Time(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Time64(TimeUnit::Nanosecond) => Arc::new(Time64NanosecondArray::from(values!(
            |value: &Scalar| match value {
                Scalar::Time(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }
        ))),
        DataType::Duration(unit) => {
            let ticks = values!(|value: &Scalar| match value {
                Scalar::Duration(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            });
            match unit {
                TimeUnit::Second => Arc::new(DurationSecondArray::from(ticks)) as ArrayRef,
                TimeUnit::Millisecond => Arc::new(DurationMillisecondArray::from(ticks)),
                TimeUnit::Microsecond => Arc::new(DurationMicrosecondArray::from(ticks)),
                TimeUnit::Nanosecond => Arc::new(DurationNanosecondArray::from(ticks)),
            }
        }
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            let bytes = values!(|value: &Scalar| match value {
                Scalar::Bytes(value) => Ok(value.clone()),
                _ => bail!("aggregate output type mismatch"),
            });
            match data_type {
                DataType::Binary => Arc::new(BinaryArray::from_iter(bytes)) as ArrayRef,
                DataType::LargeBinary => Arc::new(LargeBinaryArray::from_iter(bytes)),
                DataType::BinaryView => Arc::new(BinaryViewArray::from_iter(bytes)),
                DataType::FixedSizeBinary(size) => Arc::new(
                    FixedSizeBinaryArray::try_from_sparse_iter_with_size(bytes.into_iter(), *size)?,
                ),
                _ => bail!("aggregate output type mismatch"),
            }
        }
        DataType::Decimal32(precision, scale) => Arc::new(
            Decimal32Array::from(values!(|value: &Scalar| match value {
                Scalar::Decimal(value) => i32::try_from(*value).context("decimal out of range"),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_precision_and_scale(*precision, *scale)?,
        ),
        DataType::Decimal64(precision, scale) => Arc::new(
            Decimal64Array::from(values!(|value: &Scalar| match value {
                Scalar::Decimal(value) => i64::try_from(*value).context("decimal out of range"),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_precision_and_scale(*precision, *scale)?,
        ),
        DataType::Decimal128(precision, scale) => Arc::new(
            Decimal128Array::from(values!(|value: &Scalar| match value {
                Scalar::Decimal(value) => Ok(*value),
                _ => bail!("aggregate output type mismatch"),
            }))
            .with_precision_and_scale(*precision, *scale)?,
        ),
        _ => bail!("aggregate output is not supported for {data_type:?}"),
    })
}

/// One more than the largest unscaled `Decimal128(38, _)`: 10^38.
pub(crate) const DECIMAL128_LIMIT: u128 = 100_000_000_000_000_000_000_000_000_000_000_000_000;

/// What an AVG divides its sum by to undo a decimal's scale; 1 for other types.
pub(crate) fn decimal_divisor(data_type: &DataType) -> f64 {
    match data_type {
        DataType::Decimal32(_, scale)
        | DataType::Decimal64(_, scale)
        | DataType::Decimal128(_, scale) => 10_f64.powi((*scale).into()),
        _ => 1.0,
    }
}

/// Checks an aggregate against a schema: group columns must be comparable, SUM
/// and AVG need summable columns, MIN and MAX comparable ones.
pub fn check_aggregate(schema: &Schema, aggregate: &AggregateSpec) -> Result<()> {
    for &group in aggregate.group_by() {
        let field = schema
            .fields()
            .get(group)
            .ok_or_else(|| anyhow!("group column {group} out of range"))?;
        if !is_comparable(field.data_type()) {
            bail!(
                "GROUP BY is not supported for {:?} columns",
                field.data_type()
            );
        }
    }
    for expression in aggregate.expressions() {
        let field = expression
            .column()
            .map(|column| {
                schema
                    .fields()
                    .get(column)
                    .ok_or_else(|| anyhow!("aggregate column {column} out of range"))
            })
            .transpose()?;
        match (expression.function(), field) {
            (AggregateFunction::Count, _) => {}
            (function, Some(field))
                if function.needs_numbers() && is_summable(field.data_type()) => {}
            (
                AggregateFunction::Min | AggregateFunction::Max | AggregateFunction::CountDistinct,
                Some(field),
            ) if is_comparable(field.data_type()) => {}
            (function, Some(field)) if function.needs_numbers() => bail!(
                "{} needs a number column, not {:?}",
                function.sql_name(),
                field.data_type()
            ),
            (_, Some(field)) if !is_comparable(field.data_type()) => bail!(
                "{} is not supported for {:?} columns",
                expression.function().sql_name(),
                field.data_type()
            ),
            (AggregateFunction::CountDistinct, Some(field)) => bail!(
                "COUNT(DISTINCT …) is not supported for {:?} columns",
                field.data_type()
            ),
            (_, Some(field)) => bail!(
                "{} is not supported for {:?} columns",
                expression.function().sql_name(),
                field.data_type()
            ),
            (_, None) => bail!("only COUNT may use *"),
        }
    }
    Ok(())
}

/// The schema an aggregate produces over `schema`, after checking it.
pub fn aggregate_output_schema(schema: &Schema, aggregate: &AggregateSpec) -> Result<Arc<Schema>> {
    check_aggregate(schema, aggregate)?;
    Ok(GroupCollector::new(aggregate, schema, GroupBudget::default())?.output_schema())
}

/// An aggregate over some of a source's row groups
/// ([`ParquetSource::read_partial_aggregate`]), to be merged with the ones
/// over the other row groups, in their order, into the whole result.
pub struct PartialAggregate {
    groups: GroupCollector,
}

impl std::fmt::Debug for PartialAggregate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PartialAggregate")
            .field("groups", &self.groups.groups.len())
            .field("bytes", &self.groups.bytes)
            .finish()
    }
}

impl PartialAggregate {
    /// Adds `other`, the aggregate over the row groups that come next.
    pub fn merge(&mut self, other: Self) -> Result<()> {
        self.groups.merge(other.groups)
    }

    /// The result, as [`ParquetSource::read_aggregated`] gives it.
    pub fn finish(self) -> Result<RecordBatch> {
        self.groups.finish()
    }
}

impl ParquetSource {
    /// Computes aggregates incrementally over decoded batches without retaining input rows.
    /// `checkpoint` is called before each decoded batch with the number of source
    /// rows scanned so far; when it returns `true` the read ends with a
    /// [`Cancelled`] error.
    pub fn read_aggregated(
        &self,
        filter: Option<&FilterExpr>,
        aggregate: &AggregateSpec,
        budget: GroupBudget,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<RecordBatch> {
        let row_groups = 0..self.row_groups().len();
        self.collect_aggregate(filter, aggregate, budget, row_groups, checkpoint)?
            .finish()
    }

    /// The aggregate over the row groups `row_groups` only, to be merged
    /// ([`PartialAggregate::merge`]) with the ones over the row groups after
    /// them. Disjoint ranges can be read on several workers at once. Each
    /// part, like the result, stays under `budget`.
    pub fn read_partial_aggregate(
        &self,
        filter: Option<&FilterExpr>,
        aggregate: &AggregateSpec,
        budget: GroupBudget,
        row_groups: Range<usize>,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<PartialAggregate> {
        let groups = self.collect_aggregate(filter, aggregate, budget, row_groups, checkpoint)?;
        Ok(PartialAggregate { groups })
    }

    fn collect_aggregate(
        &self,
        filter: Option<&FilterExpr>,
        aggregate: &AggregateSpec,
        budget: GroupBudget,
        range: Range<usize>,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<GroupCollector> {
        self.validate_aggregate(aggregate)?;
        if let Some(filter) = filter {
            self.validate_filter(filter)?;
        }

        let filter_columns = filter
            .map(|filter| filter.columns(&self.dataset_metadata.schema))
            .transpose()?
            .unwrap_or_default();
        let mut read_columns = aggregate.group_by().to_vec();
        for expression in aggregate.expressions() {
            if let Some(column) = expression.column()
                && !read_columns.contains(&column)
            {
                read_columns.push(column);
            }
        }
        for column in filter_columns {
            if !read_columns.contains(&column) {
                read_columns.push(column);
            }
        }
        if read_columns.is_empty() {
            let mut groups = GroupCollector::new(aggregate, &self.dataset_metadata.schema, budget)?;
            let rows = self
                .row_groups()
                .get(range)
                .unwrap_or_default()
                .iter()
                .map(|row_group| row_group.row_count)
                .sum();
            groups.update_count_all(rows)?;
            return Ok(groups);
        }
        let read_projection = Projection::columns(read_columns, self.column_count())?;
        let group_positions = aggregate
            .group_by()
            .iter()
            .map(|column| projected_position(&read_projection, *column, "group"))
            .collect::<Result<Vec<_>>>()?;
        let expression_positions = aggregate
            .expressions()
            .iter()
            .map(|expression| {
                expression
                    .column()
                    .map(|column| projected_position(&read_projection, column, "aggregate"))
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;

        let mut groups = GroupCollector::new(aggregate, &self.dataset_metadata.schema, budget)?;
        let first_row = self
            .row_groups()
            .get(range.start)
            .map_or(0, |row_group| row_group.first_row);
        let mut next_group = range.start;
        let keep = |row_group: &RowGroupInfo| {
            range.contains(&row_group.index)
                && filter.is_none_or(|filter| self.row_group_might_match(filter, row_group))
        };
        while let Some(run) = self.next_scan_run(&mut next_group, first_row, &keep)? {
            let (file, mut reader, mut row_map) =
                self.run_reader(&run, &read_projection, 0, filter)?;
            while let Some(batch) = reader.next().transpose()? {
                if checkpoint(row_map.position()) {
                    return Err(Cancelled.into());
                }
                row_map.take(batch.num_rows())?;
                let batch = self.reorder_batch(batch, &read_projection, file)?;
                let batch = match filter {
                    Some(filter) => filter_record_batch(
                        &batch,
                        &self.evaluate_filter(filter, &batch, &read_projection)?,
                    )?,
                    None => batch,
                };
                groups.update_batch(&batch, &group_positions, &expression_positions)?;
            }
            if next_group >= range.end {
                break;
            }
        }
        Ok(groups)
    }

    /// The result of `aggregate`, which only counts rows
    /// ([`AggregateSpec::counts_rows_only`]), over `rows` rows: what
    /// [`Self::read_aggregated`] gives when `rows` rows pass its filter.
    pub fn counted_rows_result(
        &self,
        aggregate: &AggregateSpec,
        budget: GroupBudget,
        rows: u64,
    ) -> Result<RecordBatch> {
        self.validate_aggregate(aggregate)?;
        if !aggregate.counts_rows_only() {
            bail!("only COUNT(*) without GROUP BY follows from a row count");
        }
        let mut groups = GroupCollector::new(aggregate, &self.dataset_metadata.schema, budget)?;
        groups.update_count_all(rows)?;
        groups.finish()
    }

    pub fn validate_aggregate(&self, aggregate: &AggregateSpec) -> Result<()> {
        check_aggregate(&self.dataset_metadata.schema, aggregate)
    }

    /// Returns the schema produced by a validated aggregate without scanning data.
    pub fn aggregate_schema(&self, aggregate: &AggregateSpec) -> Result<Arc<Schema>> {
        aggregate_output_schema(&self.dataset_metadata.schema, aggregate)
    }
}
