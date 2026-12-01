//! Quick numbers without SQL (ADR 0029): totals of the selected cells, shown
//! in the status bar, and one-click column analyses that write a window
//! function query (ADR 0024) into the SQL editor.

use anyhow::{Result, bail};
use arrow_array::ArrayRef;
use parquet_reader::SortDirection;

use crate::chart::quoted;

/// Cells the status bar adds up; a larger selection shows no totals, so a
/// frame never reads more than this.
pub const MAX_TOTAL_CELLS: u64 = 100_000;

/// Totals of the numbers in the selected cells.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SelectionTotals {
    /// Cells holding a number.
    pub numbers: u64,
    pub sum: f64,
    pub min: Option<f64>,
    pub max: Option<f64>,
    /// Selected cells that are empty or not numbers.
    pub other_cells: u64,
}

impl SelectionTotals {
    /// Adds the cell at `row` of `array`.
    pub fn add(&mut self, array: &ArrayRef, row: usize) {
        match number(array, row) {
            Some(value) if value.is_finite() => {
                self.numbers += 1;
                self.sum += value;
                self.min = Some(self.min.map_or(value, |min| min.min(value)));
                self.max = Some(self.max.map_or(value, |max| max.max(value)));
            }
            _ => self.other_cells += 1,
        }
    }

    pub fn average(&self) -> Option<f64> {
        (self.numbers > 0).then(|| self.sum / self.numbers as f64)
    }

    /// "Sum 1,234.5 · Average 41.15 · 30 numbers", for the status bar.
    pub fn short_text(&self) -> Option<String> {
        let average = self.average()?;
        Some(format!(
            "Sum {} · Average {} · {} number{}",
            number_text(self.sum),
            number_text(average),
            group_digits(&self.numbers.to_string()),
            if self.numbers == 1 { "" } else { "s" }
        ))
    }

    /// Every total, for the tooltip.
    pub fn long_text(&self) -> Option<String> {
        let average = self.average()?;
        let mut text = format!(
            "Sum {}\nAverage {}\nMinimum {}\nMaximum {}\nNumbers {}",
            number_text(self.sum),
            number_text(average),
            self.min.map(number_text).unwrap_or_default(),
            self.max.map(number_text).unwrap_or_default(),
            group_digits(&self.numbers.to_string()),
        );
        if self.other_cells > 0 {
            text.push_str(&format!(
                "\nOther cells (empty, text, dates) {}",
                group_digits(&self.other_cells.to_string())
            ));
        }
        Some(text)
    }
}

/// A cell's value as a number, for integer, float and decimal columns only:
/// a sum of dates or text means nothing.
fn number(array: &ArrayRef, row: usize) -> Option<f64> {
    if !parquet_reader::types::is_summable(array.data_type()) {
        return None;
    }
    crate::chart::numeric(array, row).ok().flatten()
}

/// Digits with a comma every three from the right.
fn group_digits(digits: &str) -> String {
    let mut grouped = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// A total as the status bar shows it: whole numbers with thousands
/// separators, others with up to four decimals.
pub fn number_text(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        let whole = format!("{value:.0}");
        let (sign, digits) = whole
            .strip_prefix('-')
            .map_or(("", whole.as_str()), |digits| ("-", digits));
        return format!("{sign}{}", group_digits(digits));
    }
    let text = format!("{value:.4}");
    let trimmed = text.trim_end_matches('0').trim_end_matches('.');
    // Group the whole part as well.
    match trimmed.split_once('.') {
        Some((whole, fraction)) => {
            let whole = whole
                .parse::<f64>()
                .map_or_else(|_| whole.to_owned(), number_text);
            let whole = if value < 0.0 && !whole.starts_with('-') {
                format!("-{whole}")
            } else {
                whole
            };
            format!("{whole}.{fraction}")
        }
        None => trimmed.to_owned(),
    }
}

/// An analysis of one number column, added as a column next to the rest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Analysis {
    /// Each row's share of the column's total, in percent.
    ShareOfTotal,
    /// The total of the rows so far, in the grid's order.
    RunningTotal,
    /// The difference from the row before, in the grid's order.
    Change,
    /// 1 for the largest value; ties share a rank.
    Rank,
}

impl Analysis {
    pub const ALL: [Self; 4] = [
        Self::ShareOfTotal,
        Self::RunningTotal,
        Self::Change,
        Self::Rank,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::ShareOfTotal => "Share of total",
            Self::RunningTotal => "Running total",
            Self::Change => "Change from previous row",
            Self::Rank => "Rank, largest first",
        }
    }

    /// Whether rows need an order (the grid's sort, or a date column).
    pub fn needs_order(self) -> bool {
        matches!(self, Self::RunningTotal | Self::Change)
    }

    fn column_name(self, column: &str) -> String {
        match self {
            Self::ShareOfTotal => format!("{column} % of total"),
            Self::RunningTotal => format!("Running total of {column}"),
            Self::Change => format!("Change in {column}"),
            Self::Rank => format!("Rank by {column}"),
        }
    }

    /// The query: every column of `columns`, then the analysis of `column`.
    /// `order` is the row order for running totals and changes; `filter`
    /// the grid's filter as SQL.
    pub fn sql(
        self,
        column: &str,
        columns: &[String],
        order: &[(String, SortDirection)],
        filter: Option<&str>,
    ) -> Result<String> {
        if self.needs_order() && order.is_empty() {
            bail!(
                "{} needs the rows in an order; sort the grid by a column first",
                self.label().to_lowercase()
            );
        }
        let value = quoted(column);
        let order_by = order
            .iter()
            .map(|(name, direction)| {
                format!(
                    "{}{}",
                    quoted(name),
                    if *direction == SortDirection::Descending {
                        " DESC"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let expression = match self {
            Self::ShareOfTotal => {
                format!("ROUND({value} * 100.0 / SUM({value}) OVER (), 2)")
            }
            Self::RunningTotal => format!(
                "SUM({value}) OVER (ORDER BY {order_by} ROWS BETWEEN UNBOUNDED PRECEDING AND \
                 CURRENT ROW)"
            ),
            Self::Change => format!("{value} - LAG({value}) OVER (ORDER BY {order_by})"),
            Self::Rank => format!("RANK() OVER (ORDER BY {value} DESC)"),
        };
        let name = self.column_name(column);
        let mut items = columns.iter().map(|name| quoted(name)).collect::<Vec<_>>();
        items.push(format!("{expression} AS {}", quoted(&name)));
        let mut sql = format!("SELECT {}\nFROM dataset", items.join(",\n       "));
        if let Some(filter) = filter {
            sql.push_str(&format!("\nWHERE {filter}"));
        }
        match self {
            Self::RunningTotal | Self::Change => sql.push_str(&format!("\nORDER BY {order_by}")),
            Self::Rank => sql.push_str(&format!("\nORDER BY {}", quoted(&name))),
            Self::ShareOfTotal => {}
        }
        Ok(sql)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Decimal128Array, Int32Array, StringArray};

    use super::*;

    #[test]
    fn adds_up_the_numbers_of_a_selection() {
        let mut totals = SelectionTotals::default();
        let ints: ArrayRef = Arc::new(Int32Array::from(vec![Some(4), None, Some(-1)]));
        let text: ArrayRef = Arc::new(StringArray::from(vec!["7"]));
        let decimals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![12_345_i128])
                .with_precision_and_scale(10, 2)
                .unwrap(),
        );
        for row in 0..3 {
            totals.add(&ints, row);
        }
        totals.add(&text, 0);
        totals.add(&decimals, 0);
        assert_eq!(totals.numbers, 3);
        assert_eq!(totals.other_cells, 2);
        assert!((totals.sum - 126.45).abs() < 1e-9);
        assert_eq!(totals.min, Some(-1.0));
        assert_eq!(totals.max, Some(123.45));
        assert_eq!(
            totals.short_text().unwrap(),
            "Sum 126.45 · Average 42.15 · 3 numbers"
        );
        assert!(
            totals
                .long_text()
                .unwrap()
                .ends_with("Other cells (empty, text, dates) 2")
        );
        assert_eq!(SelectionTotals::default().short_text(), None);
    }

    #[test]
    fn writes_totals_readably() {
        assert_eq!(number_text(1_234_567.0), "1,234,567");
        assert_eq!(number_text(-1_000.0), "-1,000");
        assert_eq!(number_text(12_345.678_91), "12,345.6789");
        assert_eq!(number_text(-0.5), "-0.5");
        assert_eq!(number_text(-12_345.5), "-12,345.5");
        assert_eq!(number_text(0.0), "0");
    }

    #[test]
    fn writes_each_analysis_as_a_window_query() {
        let columns = ["day".to_owned(), "amount".to_owned()];
        let order = [("day".to_owned(), SortDirection::Ascending)];
        assert_eq!(
            Analysis::ShareOfTotal
                .sql("amount", &columns, &[], Some(r#""amount" > '5'"#))
                .unwrap(),
            [
                r#"SELECT "day","#,
                r#"       "amount","#,
                r#"       ROUND("amount" * 100.0 / SUM("amount") OVER (), 2) AS "amount % of total""#,
                "FROM dataset",
                r#"WHERE "amount" > '5'"#,
            ]
            .join("\n")
        );
        assert!(
            Analysis::RunningTotal
                .sql("amount", &columns, &order, None)
                .unwrap()
                .ends_with(
                    "SUM(\"amount\") OVER (ORDER BY \"day\" ROWS BETWEEN UNBOUNDED PRECEDING AND \
                     CURRENT ROW) AS \"Running total of amount\"\nFROM dataset\nORDER BY \"day\""
                )
        );
        let descending = [("day".to_owned(), SortDirection::Descending)];
        assert!(
            Analysis::Change
                .sql("amount", &columns, &descending, None)
                .unwrap()
                .contains(
                    r#""amount" - LAG("amount") OVER (ORDER BY "day" DESC) AS "Change in amount""#
                )
        );
        assert!(
            Analysis::Rank
                .sql("amount", &columns, &[], None)
                .unwrap()
                .ends_with("AS \"Rank by amount\"\nFROM dataset\nORDER BY \"Rank by amount\"")
        );
        assert!(
            Analysis::Change
                .sql("amount", &columns, &[], None)
                .unwrap_err()
                .to_string()
                .contains("sort the grid by a column first")
        );
    }
}
