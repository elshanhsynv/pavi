//! The Summarize dialog's query (ADR 0028): rows grouped by up to three
//! columns, one or more values per group, and optionally one column's values
//! spread across as columns (a pivot). The app writes SQL and runs it in the
//! SQL workspace, so the query is there to read, change or save.

use anyhow::{Result, bail};
use arrow_schema::DataType;
use parquet_reader::{FilterExpr, FilterOp};

use crate::chart::{DateBucket, Measure, quoted};

/// Columns rows are grouped by.
pub const MAX_ROW_GROUPS: usize = 3;
/// Values that become columns in a pivot; the rest add up to "Other".
pub const MAX_PIVOT_COLUMNS: usize = 20;
/// Values shown per group without a pivot.
pub const MAX_MEASURES: usize = 6;
/// The column of a pivot's cells whose value is empty (null).
pub const EMPTY_PIVOT: &str = "(empty)";
/// The pivot column of values past the largest ones.
pub const OTHER_PIVOT: &str = "Other";
/// The pivot column of all values together.
pub const TOTAL_PIVOT: &str = "Total";

/// A column rows or columns are grouped by; dates by a period.
#[derive(Clone, Debug, PartialEq)]
pub struct Grouping {
    pub column: String,
    pub dates: DateBucket,
}

impl Grouping {
    pub fn new(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            dates: DateBucket::Month,
        }
    }

    /// The grouped value: the column, or its date period.
    fn expression(&self, data_type: &DataType) -> String {
        match self.dates.unit() {
            Some(unit) if parquet_reader::types::is_temporal(data_type) => {
                format!("DATE_TRUNC('{unit}', {})", quoted(&self.column))
            }
            _ => quoted(&self.column),
        }
    }
}

/// What to summarize.
#[derive(Clone, Debug, PartialEq)]
pub struct SummarizeConfig {
    /// Each distinct combination is a row (none: one row for everything).
    pub rows: Vec<Grouping>,
    /// Its values become columns (a pivot).
    pub columns: Option<Grouping>,
    /// The values per group; a pivot shows the first.
    pub measures: Vec<(Measure, String)>,
    /// With a pivot, a last column of all values together.
    pub total: bool,
}

impl Default for SummarizeConfig {
    fn default() -> Self {
        Self {
            rows: vec![Grouping::new(String::new())],
            columns: None,
            measures: vec![(Measure::Count, String::new())],
            total: true,
        }
    }
}

/// One value of the pivot column, as `CAST(… AS VARCHAR)` reads it; `None`
/// for empty cells.
pub type PivotValue = Option<String>;

impl SummarizeConfig {
    /// Checks the choices and gives each grouping's type.
    fn check(&self, type_of: &dyn Fn(&str) -> Option<DataType>) -> Result<Vec<DataType>> {
        if self.rows.len() > MAX_ROW_GROUPS {
            bail!("rows are grouped by at most {MAX_ROW_GROUPS} columns");
        }
        if self.measures.is_empty() {
            bail!("add a value to show");
        }
        if self.measures.len() > MAX_MEASURES {
            bail!("show at most {MAX_MEASURES} values");
        }
        if self.rows.is_empty() && self.columns.is_none() {
            bail!("group the rows by a column, or spread a column's values across");
        }
        let mut types = Vec::new();
        for grouping in self.rows.iter().chain(&self.columns) {
            let name = grouping.column.trim();
            if name.is_empty() {
                bail!("choose a column to group by");
            }
            let data_type =
                type_of(name).ok_or_else(|| anyhow::anyhow!("this file has no column {name}"))?;
            if !parquet_reader::types::is_comparable(&data_type) {
                bail!("{name} can't be grouped by ({data_type} values)");
            }
            types.push(data_type);
        }
        for (index, grouping) in self.rows.iter().enumerate() {
            if self.rows[..index]
                .iter()
                .any(|other| other.column == grouping.column)
            {
                bail!("{} is grouped by twice", grouping.column);
            }
        }
        for (measure, column) in &self.measures {
            if measure.needs_column() && column.trim().is_empty() {
                bail!("choose a column for {}", measure.label());
            }
        }
        Ok(types)
    }

    /// The query for the pivot column's values, largest first: one more
    /// than fit, to know there are others. `None` without a pivot.
    pub fn pivot_values_sql(
        &self,
        type_of: &dyn Fn(&str) -> Option<DataType>,
        filter: Option<&str>,
    ) -> Result<Option<String>> {
        self.check(type_of)?;
        let Some(columns) = &self.columns else {
            return Ok(None);
        };
        let data_type = type_of(columns.column.trim())
            .ok_or_else(|| anyhow::anyhow!("this file has no column {}", columns.column))?;
        let text = format!("CAST({} AS VARCHAR)", columns.expression(&data_type));
        Ok(Some(format!(
            "SELECT {text} AS \"value\", COUNT(*) AS \"rows\"\nFROM dataset{}\nGROUP BY {text}\nORDER BY 2 DESC, 1\nLIMIT {}",
            where_clause(filter),
            MAX_PIVOT_COLUMNS + 1
        )))
    }

    /// The summary query. With a pivot, `values` are its column's values,
    /// largest first, as [`Self::pivot_values_sql`] found them.
    pub fn sql(
        &self,
        type_of: &dyn Fn(&str) -> Option<DataType>,
        filter: Option<&str>,
        values: &[PivotValue],
    ) -> Result<String> {
        let types = self.check(type_of)?;
        let mut items = Vec::new();
        let mut names: Vec<String> = Vec::new();
        let mut unique = |name: String| {
            let mut candidate = name.clone();
            let mut number = 2;
            while names
                .iter()
                .any(|taken| taken.eq_ignore_ascii_case(&candidate))
            {
                candidate = format!("{name} ({number})");
                number += 1;
            }
            names.push(candidate.clone());
            quoted(&candidate)
        };
        let groups = self
            .rows
            .iter()
            .zip(&types)
            .map(|(grouping, data_type)| grouping.expression(data_type))
            .collect::<Vec<_>>();
        for (grouping, expression) in self.rows.iter().zip(&groups) {
            items.push(format!(
                "{expression} AS {}",
                unique(grouping.column.clone())
            ));
        }
        let aggregate = |measure: Measure, column: &str, when: Option<&str>| -> String {
            match (measure, when) {
                (Measure::Count, None) => "COUNT(*)".to_owned(),
                (Measure::Count, Some(when)) => format!("COUNT(CASE WHEN {when} THEN 1 END)"),
                (measure, None) => format!("{}({})", measure.sql(), quoted(column.trim())),
                (measure, Some(when)) => format!(
                    "{}(CASE WHEN {when} THEN {} END)",
                    measure.sql(),
                    quoted(column.trim())
                ),
            }
        };
        let label = |measure: Measure, column: &str| {
            if measure.needs_column() {
                format!("{} of {}", measure.label(), column.trim())
            } else {
                "Rows".to_owned()
            }
        };
        // The column values are sorted by: the first value, or the total.
        let mut sort_by = None;
        match (&self.columns, types.get(self.rows.len())) {
            (Some(columns), Some(data_type)) => {
                let (measure, column) = &self.measures[0];
                let text = format!("CAST({} AS VARCHAR)", columns.expression(data_type));
                let shown = values.iter().take(MAX_PIVOT_COLUMNS).collect::<Vec<_>>();
                for value in &shown {
                    let when = match value {
                        Some(value) => format!("{text} = '{}'", value.replace('\'', "''")),
                        None => format!("{text} IS NULL"),
                    };
                    let name = (*value).clone().unwrap_or_else(|| EMPTY_PIVOT.to_owned());
                    items.push(format!(
                        "{} AS {}",
                        aggregate(*measure, column, Some(&when)),
                        unique(name)
                    ));
                }
                if values.len() > MAX_PIVOT_COLUMNS {
                    // Calculations have no IN, so each value is ruled out in turn.
                    let mut when = shown
                        .iter()
                        .filter_map(|value| value.as_ref())
                        .map(|value| format!("{text} <> '{}'", value.replace('\'', "''")))
                        .collect::<Vec<_>>()
                        .join(" AND ");
                    if !shown.iter().any(|value| value.is_none()) {
                        when = format!("({when} OR {text} IS NULL)");
                    }
                    items.push(format!(
                        "{} AS {}",
                        aggregate(*measure, column, Some(&when)),
                        unique(OTHER_PIVOT.to_owned())
                    ));
                }
                if self.total {
                    items.push(format!(
                        "{} AS {}",
                        aggregate(*measure, column, None),
                        unique(TOTAL_PIVOT.to_owned())
                    ));
                    sort_by = Some(items.len());
                }
            }
            _ => {
                for (measure, column) in &self.measures {
                    items.push(format!(
                        "{} AS {}",
                        aggregate(*measure, column, None),
                        unique(label(*measure, column))
                    ));
                    sort_by.get_or_insert(items.len());
                }
            }
        }
        let mut sql = format!(
            "SELECT {}\nFROM dataset{}",
            items.join(",\n       "),
            where_clause(filter)
        );
        if !groups.is_empty() {
            sql.push_str(&format!("\nGROUP BY {}", groups.join(", ")));
            // Text groups come largest first; dates and numbers in order.
            let ordered_by_value = types
                .first()
                .is_some_and(|data_type| !ordered_type(data_type));
            let positions = (1..=groups.len())
                .map(|n| n.to_string())
                .collect::<Vec<_>>();
            match sort_by {
                Some(value) if ordered_by_value => {
                    sql.push_str(&format!(
                        "\nORDER BY {value} DESC, {}",
                        positions.join(", ")
                    ));
                }
                _ => sql.push_str(&format!("\nORDER BY {}", positions.join(", "))),
            }
        }
        Ok(sql)
    }
}

/// The Summarize dialog of a tab.
#[derive(Default)]
pub struct SummarizeState {
    pub visible: bool,
    pub config: SummarizeConfig,
    /// The query listing the pivot column's values, while it runs.
    pub finding: Option<Box<pavi_query::QueryExecution>>,
    /// The pivot column's values found so far, largest first.
    pub values: Vec<PivotValue>,
    /// The `WHERE` the summary is run with: the grid's filter.
    pub filter: Option<String>,
    pub error: Option<String>,
}

impl SummarizeState {
    pub fn cancel(&mut self) {
        if let Some(finding) = &mut self.finding {
            finding.cancel();
        }
        self.finding = None;
        self.values.clear();
    }
}

/// Numbers, dates and times, whose groups read best in order.
fn ordered_type(data_type: &DataType) -> bool {
    parquet_reader::types::is_summable(data_type)
        || parquet_reader::types::is_temporal(data_type)
        || parquet_reader::types::is_time(data_type)
}

fn where_clause(filter: Option<&str>) -> String {
    filter.map_or_else(String::new, |filter| format!("\nWHERE {filter}"))
}

/// The grid's filter as a SQL `WHERE` condition; `None` when part of it has
/// no SQL form (`* contains`, a `%` or `_` in a text test).
pub fn filter_sql(filter: &FilterExpr) -> Option<String> {
    let text = |value: &str| format!("'{}'", value.replace('\'', "''"));
    let pattern = |value: &str| (!value.contains(['%', '_'])).then(|| value.replace('\'', "''"));
    Some(match filter {
        FilterExpr::Compare(test) => {
            let column = quoted(&test.column);
            match test.op {
                FilterOp::Eq => format!("{column} = {}", text(&test.value)),
                FilterOp::Ne => format!("{column} <> {}", text(&test.value)),
                FilterOp::Gt => format!("{column} > {}", text(&test.value)),
                FilterOp::Ge => format!("{column} >= {}", text(&test.value)),
                FilterOp::Lt => format!("{column} < {}", text(&test.value)),
                FilterOp::Le => format!("{column} <= {}", text(&test.value)),
                FilterOp::Contains => format!("{column} LIKE '%{}%'", pattern(&test.value)?),
                FilterOp::StartsWith => format!("{column} LIKE '{}%'", pattern(&test.value)?),
                FilterOp::EndsWith => format!("{column} LIKE '%{}'", pattern(&test.value)?),
                FilterOp::Like => format!("{column} LIKE {}", text(&test.value)),
                FilterOp::NotLike => format!("{column} NOT LIKE {}", text(&test.value)),
                FilterOp::IsNull => format!("{column} IS NULL"),
                FilterOp::IsNotNull => format!("{column} IS NOT NULL"),
            }
        }
        FilterExpr::And(parts) | FilterExpr::Or(parts) => {
            let joiner = if matches!(filter, FilterExpr::And(_)) {
                " AND "
            } else {
                " OR "
            };
            let parts = parts
                .iter()
                .map(|part| {
                    let sql = filter_sql(part)?;
                    Some(if matches!(part, FilterExpr::Compare(_)) {
                        sql
                    } else {
                        format!("({sql})")
                    })
                })
                .collect::<Option<Vec<_>>>()?;
            parts.join(joiner)
        }
        FilterExpr::AnyContains(_) => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn types(name: &str) -> Option<DataType> {
        match name {
            "region" | "flag" => Some(DataType::Utf8),
            "day" => Some(DataType::Date32),
            "amount" => Some(DataType::Float64),
            "nested" => Some(DataType::Struct(arrow_schema::Fields::empty())),
            _ => None,
        }
    }

    fn lines(text: &[&str]) -> String {
        text.join("\n")
    }

    #[test]
    fn groups_rows_with_their_values() {
        let config = SummarizeConfig {
            rows: vec![Grouping::new("region")],
            measures: vec![
                (Measure::Count, String::new()),
                (Measure::Sum, "amount".to_owned()),
            ],
            ..SummarizeConfig::default()
        };
        assert_eq!(
            config.sql(&types, None, &[]).unwrap(),
            lines(&[
                r#"SELECT "region" AS "region","#,
                r#"       COUNT(*) AS "Rows","#,
                r#"       SUM("amount") AS "Sum of amount""#,
                "FROM dataset",
                r#"GROUP BY "region""#,
                "ORDER BY 2 DESC, 1",
            ])
        );
        // Dates by month and text: in date order, through a filter.
        let config = SummarizeConfig {
            rows: vec![Grouping::new("day"), Grouping::new("region")],
            measures: vec![(Measure::Average, "amount".to_owned())],
            ..SummarizeConfig::default()
        };
        assert_eq!(
            config.sql(&types, Some(r#""amount" > '5'"#), &[]).unwrap(),
            lines(&[
                r#"SELECT DATE_TRUNC('month', "day") AS "day","#,
                r#"       "region" AS "region","#,
                r#"       AVG("amount") AS "Average of amount""#,
                "FROM dataset",
                r#"WHERE "amount" > '5'"#,
                r#"GROUP BY DATE_TRUNC('month', "day"), "region""#,
                "ORDER BY 1, 2",
            ])
        );
    }

    #[test]
    fn spreads_a_columns_values_across() {
        let config = SummarizeConfig {
            rows: vec![Grouping::new("day")],
            columns: Some(Grouping::new("region")),
            measures: vec![(Measure::Sum, "amount".to_owned())],
            total: true,
        };
        assert_eq!(
            config.pivot_values_sql(&types, None).unwrap().unwrap(),
            lines(&[
                r#"SELECT CAST("region" AS VARCHAR) AS "value", COUNT(*) AS "rows""#,
                "FROM dataset",
                r#"GROUP BY CAST("region" AS VARCHAR)"#,
                "ORDER BY 2 DESC, 1",
                "LIMIT 21",
            ])
        );
        let sql = config
            .sql(
                &types,
                None,
                &[Some("Baku".to_owned()), None, Some("O'Neil".to_owned())],
            )
            .unwrap();
        assert_eq!(
            sql,
            lines(&[
                r#"SELECT DATE_TRUNC('month', "day") AS "day","#,
                r#"       SUM(CASE WHEN CAST("region" AS VARCHAR) = 'Baku' THEN "amount" END) AS "Baku","#,
                r#"       SUM(CASE WHEN CAST("region" AS VARCHAR) IS NULL THEN "amount" END) AS "(empty)","#,
                r#"       SUM(CASE WHEN CAST("region" AS VARCHAR) = 'O''Neil' THEN "amount" END) AS "O'Neil","#,
                r#"       SUM("amount") AS "Total""#,
                "FROM dataset",
                r#"GROUP BY DATE_TRUNC('month', "day")"#,
                "ORDER BY 1",
            ])
        );
        // Past the largest values, the rest add up to Other; a name taken twice is numbered.
        let mut many = (0..=MAX_PIVOT_COLUMNS)
            .map(|index| Some(format!("v{index}")))
            .collect::<Vec<_>>();
        many[0] = Some("day".to_owned());
        let config = SummarizeConfig {
            rows: vec![Grouping::new("day")],
            columns: Some(Grouping::new("region")),
            measures: vec![(Measure::Count, String::new())],
            total: false,
        };
        let sql = config.sql(&types, None, &many).unwrap();
        assert!(
            sql.contains(
                r#"COUNT(CASE WHEN CAST("region" AS VARCHAR) = 'day' THEN 1 END) AS "day (2)""#
            ),
            "{sql}"
        );
        assert!(
            sql.contains(
                r#"CAST("region" AS VARCHAR) <> 'day' AND CAST("region" AS VARCHAR) <> 'v1' AND "#
            ),
            "{sql}"
        );
        assert!(
            sql.contains(r#"OR CAST("region" AS VARCHAR) IS NULL) THEN 1 END) AS "Other""#),
            "{sql}"
        );
        assert!(!sql.contains("v20'"), "{sql}");
        // Only a pivot: one row.
        let config = SummarizeConfig {
            rows: Vec::new(),
            columns: Some(Grouping::new("region")),
            measures: vec![(Measure::Count, String::new())],
            total: true,
        };
        assert!(
            !config
                .sql(&types, None, &[None])
                .unwrap()
                .contains("GROUP BY")
        );
    }

    #[test]
    fn explains_what_it_cannot_summarize() {
        for (config, message) in [
            (SummarizeConfig::default(), "choose a column to group by"),
            (
                SummarizeConfig {
                    rows: vec![Grouping::new("nowhere")],
                    ..SummarizeConfig::default()
                },
                "this file has no column nowhere",
            ),
            (
                SummarizeConfig {
                    rows: vec![Grouping::new("nested")],
                    ..SummarizeConfig::default()
                },
                "can't be grouped by",
            ),
            (
                SummarizeConfig {
                    rows: vec![Grouping::new("region"), Grouping::new("region")],
                    ..SummarizeConfig::default()
                },
                "region is grouped by twice",
            ),
            (
                SummarizeConfig {
                    rows: vec![Grouping::new("region")],
                    measures: vec![(Measure::Max, String::new())],
                    ..SummarizeConfig::default()
                },
                "choose a column for Maximum",
            ),
            (
                SummarizeConfig {
                    rows: Vec::new(),
                    ..SummarizeConfig::default()
                },
                "group the rows by a column",
            ),
        ] {
            let error = config.sql(&types, None, &[]).unwrap_err().to_string();
            assert!(error.contains(message), "{error}");
        }
    }

    #[test]
    fn writes_the_grid_filter_as_sql() {
        let sql = |text: &str| filter_sql(&FilterExpr::parse(text).unwrap());
        assert_eq!(
            sql("region IN (Baku, \"O'Neil\") AND amount >= 10").as_deref(),
            Some(r#"("region" = 'Baku' OR "region" = 'O''Neil') AND "amount" >= '10'"#)
        );
        assert_eq!(
            sql("region starts with Ba OR region ends with u OR region contains a").as_deref(),
            Some(r#""region" LIKE 'Ba%' OR "region" LIKE '%u' OR "region" LIKE '%a%'"#)
        );
        assert_eq!(
            sql("region IS NULL OR region NOT LIKE B_k%").as_deref(),
            Some(r#""region" IS NULL OR "region" NOT LIKE 'B_k%'"#)
        );
        // No SQL form: any column, or a wildcard inside a text test.
        assert_eq!(sql("* contains x"), None);
        assert_eq!(sql("region contains \"5%\""), None);
    }
}
