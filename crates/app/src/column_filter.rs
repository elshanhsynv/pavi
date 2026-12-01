//! The column filter dialog's state and the filter it writes (ADR 0027):
//! which of a column's values to keep, and a condition fitted to the column's
//! type (a number range, a date range or preset, a text test). The filter it
//! makes is ordinary filter-box text, joined with `AND` to the tests on other
//! columns, so it shows in the filter box and as chips.

use std::collections::BTreeSet;

use anyhow::{Result, bail};
use arrow_array::{Array, RecordBatch, UInt64Array};
use arrow_schema::DataType;
use chrono::{Datelike, Days, NaiveDate};
use parquet_reader::{FilterExpr, FilterOp, filter::MAX_FILTER_TERMS};
use pavi_query::QueryExecution;

/// Values the dialog lists: the column's groups, read by one `GROUP BY` under
/// the group budget (10,000 different values).
pub const MAX_LISTED_VALUES: usize = 10_000;
/// Values one filter may name, kept or left out, leaving room for the
/// condition and the other columns' tests within [`MAX_FILTER_TERMS`].
pub const MAX_CHOSEN_VALUES: usize = MAX_FILTER_TERMS - 8;

/// How an empty (null) cell is listed.
pub const EMPTY_VALUE: &str = "(empty)";

/// What kind of condition a column gets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ColumnKind {
    Number,
    /// A date column: bounds compare as dates.
    Date,
    /// A timestamp column: a day's bound is its midnight.
    Timestamp,
    Text,
    /// Booleans and other types: values only.
    Other,
}

impl ColumnKind {
    pub fn of(data_type: &DataType) -> Self {
        match data_type {
            DataType::Date32 | DataType::Date64 => Self::Date,
            DataType::Timestamp(_, _) => Self::Timestamp,
            data_type if parquet_reader::types::is_string(data_type) => Self::Text,
            data_type if parquet_reader::types::is_summable(data_type) => Self::Number,
            _ => Self::Other,
        }
    }
}

/// A text test from the dialog.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TextTest {
    Contains,
    StartsWith,
    EndsWith,
    Is,
}

impl TextTest {
    pub const ALL: [Self; 4] = [Self::Contains, Self::StartsWith, Self::EndsWith, Self::Is];

    pub fn label(self) -> &'static str {
        match self {
            Self::Contains => "Contains",
            Self::StartsWith => "Starts with",
            Self::EndsWith => "Ends with",
            Self::Is => "Is",
        }
    }

    fn op(self) -> FilterOp {
        match self {
            Self::Contains => FilterOp::Contains,
            Self::StartsWith => FilterOp::StartsWith,
            Self::EndsWith => FilterOp::EndsWith,
            Self::Is => FilterOp::Eq,
        }
    }
}

/// A period of dates up to today.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DatePreset {
    /// The From and To boxes.
    Between,
    Today,
    Last7Days,
    Last30Days,
    ThisMonth,
    ThisYear,
}

impl DatePreset {
    pub const ALL: [Self; 6] = [
        Self::Between,
        Self::Today,
        Self::Last7Days,
        Self::Last30Days,
        Self::ThisMonth,
        Self::ThisYear,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Self::Between => "Between",
            Self::Today => "Today",
            Self::Last7Days => "Last 7 days",
            Self::Last30Days => "Last 30 days",
            Self::ThisMonth => "This month",
            Self::ThisYear => "This year",
        }
    }

    /// The first day of the period that ends `today`; `None` for Between.
    pub fn first_day(self, today: NaiveDate) -> Option<NaiveDate> {
        match self {
            Self::Between => None,
            Self::Today => Some(today),
            Self::Last7Days => today.checked_sub_days(Days::new(6)),
            Self::Last30Days => today.checked_sub_days(Days::new(29)),
            Self::ThisMonth => today.with_day(1),
            Self::ThisYear => NaiveDate::from_ymd_opt(today.year(), 1, 1),
        }
    }
}

/// The values listed in the dialog.
pub enum ValueList {
    /// The `GROUP BY` that counts them is running.
    Loading(Box<QueryExecution>),
    /// Each value (`None` for empty cells) and its rows, most rows first.
    Loaded(Vec<(Option<String>, u64)>),
    /// The column has more than [`MAX_LISTED_VALUES`] different values.
    TooMany,
    Failed(String),
}

/// The dialog for one column.
pub struct ColumnFilter {
    pub column: String,
    pub kind: ColumnKind,
    pub values: ValueList,
    /// Values counted so far, while the list loads.
    counted: Vec<(Option<String>, u64)>,
    /// Values whose box is cleared; the rest are kept.
    pub left_out: BTreeSet<Option<String>>,
    /// Values the existing filter keeps, applied when the list arrives.
    pub keep_only: Option<BTreeSet<Option<String>>>,
    pub search: String,
    /// Number, date or timestamp bounds, as typed.
    pub low: String,
    pub high: String,
    pub preset: DatePreset,
    pub text_test: TextTest,
    pub text: String,
    /// Tests on this column the dialog can't show, which it replaces.
    pub replaces: Option<String>,
    pub error: Option<String>,
}

impl ColumnFilter {
    /// The dialog for `column`, set up from the tests `existing` makes on it.
    pub fn new(
        column: String,
        kind: ColumnKind,
        values: ValueList,
        existing: Option<&FilterExpr>,
    ) -> Self {
        let mut dialog = Self {
            column,
            kind,
            values,
            counted: Vec::new(),
            left_out: BTreeSet::new(),
            keep_only: None,
            search: String::new(),
            low: String::new(),
            high: String::new(),
            preset: DatePreset::Between,
            text_test: TextTest::Contains,
            text: String::new(),
            replaces: None,
            error: None,
        };
        if let Some(existing) = existing {
            let unread = conjuncts(existing)
                .into_iter()
                .filter(|part| !dialog.read(part))
                .collect::<Vec<_>>();
            if !unread.is_empty() {
                dialog.replaces = Some(join(unread).to_string());
            }
        }
        dialog
    }

    /// Takes in one test on the column, if the dialog can show it.
    fn read(&mut self, part: &FilterExpr) -> bool {
        let tests = |parts: &[FilterExpr], op: FilterOp| -> Option<BTreeSet<Option<String>>> {
            parts
                .iter()
                .map(|part| match part {
                    FilterExpr::Compare(test) if test.op == op => Some(Some(test.value.clone())),
                    FilterExpr::Compare(test)
                        if op == FilterOp::Eq && test.op == FilterOp::IsNull =>
                    {
                        Some(None)
                    }
                    _ => None,
                })
                .collect()
        };
        match part {
            FilterExpr::Compare(test) => match test.op {
                FilterOp::Eq => {
                    self.keep_only
                        .get_or_insert_with(BTreeSet::new)
                        .insert(Some(test.value.clone()));
                    true
                }
                FilterOp::IsNull => {
                    self.keep_only = Some(BTreeSet::from([None]));
                    true
                }
                FilterOp::IsNotNull => {
                    self.left_out.insert(None);
                    true
                }
                FilterOp::Ne => {
                    self.left_out.insert(Some(test.value.clone()));
                    true
                }
                FilterOp::Ge | FilterOp::Gt if self.kind != ColumnKind::Text => {
                    self.low.clone_from(&test.value);
                    true
                }
                FilterOp::Le | FilterOp::Lt if self.kind != ColumnKind::Text => {
                    self.high.clone_from(&test.value);
                    true
                }
                FilterOp::Contains | FilterOp::StartsWith | FilterOp::EndsWith
                    if self.kind == ColumnKind::Text && self.text.is_empty() =>
                {
                    self.text_test = match test.op {
                        FilterOp::StartsWith => TextTest::StartsWith,
                        FilterOp::EndsWith => TextTest::EndsWith,
                        _ => TextTest::Contains,
                    };
                    self.text.clone_from(&test.value);
                    true
                }
                _ => false,
            },
            // `col IN (…)`, maybe with `OR col IS NULL`.
            FilterExpr::Or(parts) => match tests(parts, FilterOp::Eq) {
                Some(kept) => {
                    self.keep_only = Some(kept);
                    true
                }
                None => {
                    // `(col NOT IN (…)) OR col IS NULL`: left out, empty kept.
                    let [first, null] = parts.as_slice() else {
                        return false;
                    };
                    if !matches!(null, FilterExpr::Compare(test) if test.op == FilterOp::IsNull) {
                        return false;
                    }
                    let nots = match first {
                        FilterExpr::And(nots) => nots.clone(),
                        single => vec![single.clone()],
                    };
                    match tests(&nots, FilterOp::Ne) {
                        Some(left_out) => {
                            self.left_out.extend(left_out);
                            true
                        }
                        None => false,
                    }
                }
            },
            FilterExpr::And(parts) => {
                let mut copy = Self {
                    values: ValueList::TooMany,
                    counted: Vec::new(),
                    left_out: self.left_out.clone(),
                    keep_only: self.keep_only.clone(),
                    search: String::new(),
                    replaces: None,
                    error: None,
                    column: self.column.clone(),
                    kind: self.kind,
                    low: self.low.clone(),
                    high: self.high.clone(),
                    preset: self.preset,
                    text_test: self.text_test,
                    text: self.text.clone(),
                };
                if parts.iter().all(|part| copy.read(part)) {
                    self.left_out = copy.left_out;
                    self.keep_only = copy.keep_only;
                    self.low = copy.low;
                    self.high = copy.high;
                    self.text_test = copy.text_test;
                    self.text = copy.text;
                    true
                } else {
                    false
                }
            }
            FilterExpr::AnyContains(_) => false,
        }
    }

    /// Takes in counted values from a `GROUP BY` result batch.
    pub fn take_values(&mut self, batch: &RecordBatch) -> Result<()> {
        let values = batch.column(0);
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| anyhow::anyhow!("value counts have the wrong type"))?;
        for row in 0..batch.num_rows() {
            let value = parquet_reader::value::scalar_text(values.as_ref(), row)?;
            self.counted.push((value, counts.value(row)));
        }
        Ok(())
    }

    /// Lists the counted values, most rows first, once the count is done.
    pub fn finish_values(&mut self) {
        let mut list = std::mem::take(&mut self.counted);
        list.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
        self.values = ValueList::Loaded(list);
        self.settle();
    }

    /// Applies the values the existing filter keeps, now that the list is known.
    fn settle(&mut self) {
        if let (Some(kept), ValueList::Loaded(list)) = (self.keep_only.take(), &self.values) {
            self.left_out = list
                .iter()
                .map(|(value, _)| value.clone())
                .filter(|value| !kept.contains(value))
                .collect();
        }
    }

    /// The tests the dialog makes on its column; `None` when it keeps every row.
    /// `today` is the day date presets count back from.
    pub fn filter(&self, today: NaiveDate) -> Result<Option<FilterExpr>> {
        let mut parts = Vec::new();
        if let Some(values) = self.values_filter()? {
            parts.push(values);
        }
        let compare =
            |op: FilterOp, value: &str| FilterExpr::compare(self.column.clone(), op, value.trim());
        match self.kind {
            ColumnKind::Text => {
                if !self.text.is_empty() {
                    parts.push(compare(self.text_test.op(), &self.text));
                }
            }
            ColumnKind::Number | ColumnKind::Date | ColumnKind::Timestamp => {
                let (low, high) = match self.preset.first_day(today) {
                    Some(first) if self.kind != ColumnKind::Number => {
                        (first.to_string(), String::new())
                    }
                    _ => (self.low.trim().to_owned(), self.high.trim().to_owned()),
                };
                if !low.is_empty() {
                    parts.push(compare(FilterOp::Ge, &low));
                }
                if !high.is_empty() {
                    // A timestamp on the last day is before the next midnight.
                    match (self.kind, NaiveDate::parse_from_str(&high, "%Y-%m-%d")) {
                        (ColumnKind::Timestamp, Ok(day)) => {
                            let next = day
                                .checked_add_days(Days::new(1))
                                .ok_or_else(|| anyhow::anyhow!("{high} is too late a date"))?;
                            parts.push(compare(FilterOp::Lt, &next.to_string()));
                        }
                        _ => parts.push(compare(FilterOp::Le, &high)),
                    }
                }
            }
            ColumnKind::Other => {}
        }
        Ok(match parts.len() {
            0 => None,
            _ => Some(join(parts)),
        })
    }

    /// `col IN (kept)` or `col NOT IN (left out)`, whichever names fewer values.
    fn values_filter(&self) -> Result<Option<FilterExpr>> {
        if self.left_out.is_empty() {
            return Ok(None);
        }
        let ValueList::Loaded(list) = &self.values else {
            return Ok(None);
        };
        let kept = list
            .iter()
            .map(|(value, _)| value)
            .filter(|value| !self.left_out.contains(*value))
            .collect::<Vec<_>>();
        if kept.is_empty() {
            bail!("tick at least one value");
        }
        let test = |op: FilterOp, value: &Option<String>| match value {
            Some(value) => FilterExpr::compare(self.column.clone(), op, value.clone()),
            None => FilterExpr::compare(
                self.column.clone(),
                if op == FilterOp::Eq {
                    FilterOp::IsNull
                } else {
                    FilterOp::IsNotNull
                },
                "",
            ),
        };
        if kept.len() <= self.left_out.len() {
            if kept.len() > MAX_CHOSEN_VALUES {
                bail!(
                    "a filter can name at most {MAX_CHOSEN_VALUES} values; tick fewer, or clear \
                     at most {MAX_CHOSEN_VALUES}"
                );
            }
            let tests = kept
                .iter()
                .map(|value| test(FilterOp::Eq, value))
                .collect::<Vec<_>>();
            return Ok(Some(any(tests)));
        }
        if self.left_out.len() > MAX_CHOSEN_VALUES {
            bail!(
                "a filter can name at most {MAX_CHOSEN_VALUES} values; clear fewer, or tick at \
                 most {MAX_CHOSEN_VALUES}"
            );
        }
        let not_in = join(
            self.left_out
                .iter()
                .map(|value| test(FilterOp::Ne, value))
                .collect(),
        );
        // `!=` never passes an empty cell, so empty cells that stay ticked are added back.
        Ok(Some(
            if self.left_out.contains(&None) || !kept.contains(&&None) {
                not_in
            } else {
                FilterExpr::Or(vec![
                    not_in,
                    FilterExpr::compare(self.column.clone(), FilterOp::IsNull, ""),
                ])
            },
        ))
    }
}

/// Column names suggested in the filter box: those that start with the word
/// being typed (the text after the last space, bracket or comma), then those
/// that contain it, ignoring case. None once the word is a whole name.
pub fn filter_suggestions(text: &str, columns: &[String]) -> Vec<String> {
    const MAX: usize = 8;
    let word = word_at_end(text);
    if word.is_empty() || columns.iter().any(|column| column == word) {
        return Vec::new();
    }
    let lower = word.to_lowercase();
    let mut found = columns
        .iter()
        .filter(|column| column.to_lowercase().starts_with(&lower))
        .cloned()
        .collect::<Vec<_>>();
    for column in columns {
        if found.len() >= MAX {
            break;
        }
        if !found.contains(column) && column.to_lowercase().contains(&lower) {
            found.push(column.clone());
        }
    }
    found.truncate(MAX);
    found
}

/// `text` with its last word replaced by `column`, and a space after it.
pub fn complete(text: &str, column: &str) -> String {
    let word = word_at_end(text);
    format!("{}{column} ", &text[..text.len() - word.len()])
}

fn word_at_end(text: &str) -> &str {
    let start = text.rfind([' ', '(', ',']).map_or(0, |at| at + 1);
    &text[start..]
}

/// The parts of a filter joined by its top-level `AND`.
pub fn conjuncts(filter: &FilterExpr) -> Vec<FilterExpr> {
    match filter {
        FilterExpr::And(parts) => parts.clone(),
        other => vec![other.clone()],
    }
}

/// Every part must pass; one part is itself.
pub fn join(mut parts: Vec<FilterExpr>) -> FilterExpr {
    if parts.len() == 1 {
        return parts.remove(0);
    }
    parts
        .into_iter()
        .reduce(FilterExpr::and)
        .unwrap_or_else(|| FilterExpr::And(Vec::new()))
}

/// One part must pass; one part is itself.
fn any(mut parts: Vec<FilterExpr>) -> FilterExpr {
    if parts.len() == 1 {
        return parts.remove(0);
    }
    FilterExpr::Or(parts)
}

/// The columns `filter` tests, each once, in order.
pub fn columns_of(filter: &FilterExpr) -> Vec<String> {
    fn walk(filter: &FilterExpr, columns: &mut Vec<String>) {
        match filter {
            FilterExpr::Compare(test) => {
                if !columns.contains(&test.column) {
                    columns.push(test.column.clone());
                }
            }
            FilterExpr::And(parts) | FilterExpr::Or(parts) => {
                for part in parts {
                    walk(part, columns);
                }
            }
            FilterExpr::AnyContains(_) => {}
        }
    }
    let mut columns = Vec::new();
    walk(filter, &mut columns);
    columns
}

/// Whether every test in `part` is on `column` (a name, matched exactly).
pub fn only_on(part: &FilterExpr, column: &str) -> bool {
    match part {
        FilterExpr::Compare(test) => test.column == column,
        FilterExpr::And(parts) | FilterExpr::Or(parts) => {
            parts.iter().all(|part| only_on(part, column))
        }
        FilterExpr::AnyContains(_) => false,
    }
}

/// The column every test of `part` is on, if there is one.
pub fn single_column(part: &FilterExpr) -> Option<String> {
    let first = match part {
        FilterExpr::Compare(test) => test.column.clone(),
        FilterExpr::And(parts) | FilterExpr::Or(parts) => single_column(parts.first()?)?,
        FilterExpr::AnyContains(_) => return None,
    };
    only_on(part, &first).then_some(first)
}

/// Splits `active` into the tests on `column` and the rest.
pub fn split(
    active: Option<&FilterExpr>,
    column: &str,
) -> (Option<FilterExpr>, Option<FilterExpr>) {
    let Some(active) = active else {
        return (None, None);
    };
    let (mine, others): (Vec<_>, Vec<_>) = conjuncts(active)
        .into_iter()
        .partition(|part| only_on(part, column));
    let joined = |parts: Vec<FilterExpr>| (!parts.is_empty()).then(|| join(parts));
    (joined(mine), joined(others))
}

/// The filter with its top-level part at `index` taken out; `None` when
/// nothing is left.
pub fn without_part(active: &FilterExpr, index: usize) -> Option<FilterExpr> {
    let mut parts = conjuncts(active);
    if index < parts.len() {
        parts.remove(index);
    }
    (!parts.is_empty()).then(|| join(parts))
}

/// Groups a column's values for the list: value and rows, under the group budget.
pub fn count_values_plan(
    source: std::sync::Arc<parquet_reader::ParquetSource>,
    column: usize,
    filter: Option<FilterExpr>,
) -> Result<pavi_query::LogicalPlan> {
    let mut plan = pavi_query::LogicalPlan::scan(source);
    if let Some(filter) = filter {
        plan = plan.filter(pavi_query::Filter::new(filter));
    }
    plan.aggregate_grouped(
        vec![column],
        vec![parquet_reader::AggregateExpr::count_all()],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn today() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, 1).unwrap()
    }

    fn listed(
        kind: ColumnKind,
        values: &[(Option<&str>, u64)],
        existing: Option<&str>,
    ) -> ColumnFilter {
        let existing = existing.map(|text| FilterExpr::parse(text).unwrap());
        let mut dialog = ColumnFilter::new(
            "city".to_owned(),
            kind,
            ValueList::Loaded(
                values
                    .iter()
                    .map(|(value, count)| (value.map(str::to_owned), *count))
                    .collect(),
            ),
            existing.as_ref(),
        );
        dialog.settle();
        dialog
    }

    fn text(dialog: &ColumnFilter) -> String {
        dialog
            .filter(today())
            .unwrap()
            .map(|filter| filter.to_string())
            .unwrap_or_default()
    }

    const CITIES: [(Option<&str>, u64); 4] = [
        (Some("Baku"), 5),
        (Some("Ganja"), 3),
        (None, 2),
        (Some("Quba"), 1),
    ];

    #[test]
    fn ticked_values_become_the_shorter_of_in_and_not_in() {
        let mut dialog = listed(ColumnKind::Text, &CITIES, None);
        assert_eq!(text(&dialog), "");
        // Two of four cleared: keep the other two, with the empty ones.
        dialog.left_out = BTreeSet::from([Some("Ganja".to_owned()), Some("Quba".to_owned())]);
        assert_eq!(text(&dialog), "city == Baku OR city IS NULL");
        // One cleared: leave it out, and keep empty cells, which != drops.
        dialog.left_out = BTreeSet::from([Some("Quba".to_owned())]);
        assert_eq!(text(&dialog), "city != Quba OR city IS NULL");
        dialog.left_out = BTreeSet::from([None]);
        assert_eq!(text(&dialog), "city IS NOT NULL");
        dialog.left_out = CITIES
            .iter()
            .map(|(value, _)| value.map(str::to_owned))
            .collect();
        assert!(
            dialog
                .filter(today())
                .unwrap_err()
                .to_string()
                .contains("tick at least one")
        );
        // A text test joins the values.
        dialog.left_out = BTreeSet::from([None]);
        dialog.text_test = TextTest::StartsWith;
        dialog.text = "Ba".to_owned();
        assert_eq!(text(&dialog), "city IS NOT NULL AND city starts with Ba");
    }

    #[test]
    fn reads_back_the_filter_it_wrote() {
        for written in [
            "city == Baku OR city IS NULL",
            "city != Quba OR city IS NULL",
            "city IS NOT NULL AND city starts with Ba",
            "city IN (Baku, Quba)",
        ] {
            let dialog = listed(ColumnKind::Text, &CITIES, Some(written));
            assert_eq!(dialog.replaces, None, "{written}");
            assert_eq!(
                FilterExpr::parse(&text(&dialog)).unwrap(),
                FilterExpr::parse(written).unwrap(),
                "{written}"
            );
        }
        // A test it can't show is named, and replaced.
        let dialog = listed(ColumnKind::Text, &CITIES, Some("city LIKE B%"));
        assert_eq!(dialog.replaces.as_deref(), Some("city LIKE \"B%\""));
        assert_eq!(text(&dialog), "");
    }

    #[test]
    fn ranges_and_date_presets() {
        let mut number = listed(
            ColumnKind::Number,
            &[],
            Some("amount >= 10 AND amount <= 20"),
        );
        number.column = "amount".to_owned();
        assert_eq!((number.low.as_str(), number.high.as_str()), ("10", "20"));
        assert_eq!(text(&number), "amount >= 10 AND amount <= 20");
        number.low.clear();
        assert_eq!(text(&number), "amount <= 20");

        let mut day = listed(ColumnKind::Date, &[], None);
        day.column = "day".to_owned();
        for (preset, expected) in [
            (DatePreset::Today, "day >= 2026-12-01"),
            (DatePreset::Last7Days, "day >= 2026-11-25"),
            (DatePreset::Last30Days, "day >= 2026-11-02"),
            (DatePreset::ThisMonth, "day >= 2026-12-01"),
            (DatePreset::ThisYear, "day >= 2026-01-01"),
        ] {
            day.preset = preset;
            assert_eq!(text(&day), expected);
        }
        day.preset = DatePreset::Between;
        day.low = "2026-01-01".to_owned();
        day.high = "2026-01-31".to_owned();
        assert_eq!(text(&day), "day >= 2026-01-01 AND day <= 2026-01-31");
        // A timestamp's last day runs to the next midnight.
        day.kind = ColumnKind::Timestamp;
        assert_eq!(text(&day), "day >= 2026-01-01 AND day < 2026-02-01");
    }

    #[test]
    fn splits_and_removes_parts_of_the_active_filter() {
        let active = FilterExpr::parse(
            "city == Baku AND amount > 5 AND (city == Quba OR amount < 2) AND * contains x",
        )
        .unwrap();
        let (mine, others) = split(Some(&active), "city");
        assert_eq!(mine.unwrap().to_string(), "city == Baku");
        assert_eq!(
            others.unwrap().to_string(),
            "amount > 5 AND (city == Quba OR amount < 2) AND * contains x"
        );
        assert_eq!(
            single_column(&FilterExpr::parse("a > 1 AND a < 3").unwrap()).as_deref(),
            Some("a")
        );
        assert_eq!(
            single_column(&FilterExpr::parse("a > 1 OR b < 3").unwrap()),
            None
        );
        assert_eq!(
            without_part(&active, 1).unwrap().to_string(),
            "city == Baku AND (city == Quba OR amount < 2) AND * contains x"
        );
        assert_eq!(without_part(&FilterExpr::parse("a > 1").unwrap(), 0), None);
    }

    #[test]
    fn suggests_column_names_for_the_word_being_typed() {
        let columns = ["DEP_DELAY", "ARR_DELAY", "DEST", "dest city"].map(str::to_owned);
        assert_eq!(
            filter_suggestions("de", &columns),
            ["DEP_DELAY", "DEST", "dest city", "ARR_DELAY"]
        );
        assert_eq!(
            filter_suggestions("x > 1 AND (dela", &columns),
            ["DEP_DELAY", "ARR_DELAY"]
        );
        assert!(filter_suggestions("DEST", &columns).is_empty());
        assert!(filter_suggestions("DEST ", &columns).is_empty());
        assert_eq!(
            complete("x > 1 AND (dela", "ARR_DELAY"),
            "x > 1 AND (ARR_DELAY "
        );
    }

    #[test]
    fn caps_the_values_a_filter_names() {
        let many = (0..200)
            .map(|index| (Some(format!("v{index:03}")), 1))
            .collect::<Vec<_>>();
        let mut dialog = ColumnFilter::new(
            "v".to_owned(),
            ColumnKind::Text,
            ValueList::Loaded(many),
            None,
        );
        dialog.left_out = (0..100).map(|index| Some(format!("v{index:03}"))).collect();
        assert!(
            dialog
                .filter(today())
                .unwrap_err()
                .to_string()
                .contains("at most 56 values")
        );
        dialog.left_out = (0..150).map(|index| Some(format!("v{index:03}"))).collect();
        // 50 kept: fine.
        assert_eq!(
            FilterExpr::parse(&text(&dialog))
                .unwrap()
                .to_string()
                .matches("==")
                .count(),
            50
        );
    }
}
