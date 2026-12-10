//! Add a column with a formula (ADR 0030): a name and a calculation, checked
//! against the file's columns as it is typed, then run as a SQL query that
//! shows every column plus the new one.

use anyhow::{Result, bail};
use arrow_schema::{DataType, Field, Schema};
use parquet_reader::SortDirection;

use crate::chart::quoted;

/// Characters a column name may have.
pub const MAX_NAME_CHARS: usize = 64;
/// Characters a formula may have; the query engine also caps its parts.
pub const MAX_FORMULA_CHARS: usize = 2_000;

/// Functions the dialog offers, by group: what is inserted, and what it does.
pub const FUNCTIONS: [(&str, &[(&str, &str)]); 4] = [
    (
        "Text",
        &[
            ("UPPER(text)", "In capital letters"),
            ("LOWER(text)", "In small letters"),
            ("TRIM(text)", "Without spaces at either end"),
            ("LEFT(text, 3)", "The first 3 characters"),
            ("RIGHT(text, 3)", "The last 3 characters"),
            ("SUBSTRING(text, 2, 3)", "3 characters from the 2nd"),
            ("LENGTH(text)", "How many characters"),
            (
                "POSITION('-' IN text)",
                "Where '-' starts, counting from 1; 0 when it isn't there",
            ),
            ("REPLACE(text, 'old', 'new')", "Every 'old' becomes 'new'"),
            (
                "CONCAT(a, ' ', b)",
                "Joined into one text; empty values are left out",
            ),
            ("a || b", "Joined into one text; empty when either is"),
        ],
    ),
    (
        "Numbers",
        &[
            ("ROUND(x, 2)", "Rounded to 2 decimals"),
            ("FLOOR(x)", "The whole number at or below"),
            ("CEIL(x)", "The whole number at or above"),
            ("ABS(x)", "Without its sign"),
            ("POWER(x, 2)", "x squared"),
            ("SQRT(x)", "The square root"),
            ("GREATEST(a, b)", "The larger value"),
            ("LEAST(a, b)", "The smaller value"),
            ("a / NULLIF(b, 0)", "a divided by b, empty where b is 0"),
            ("x % 7", "The remainder after dividing by 7"),
        ],
    ),
    (
        "Dates",
        &[
            ("YEAR(date)", "The year"),
            ("MONTH(date)", "The month, 1 to 12"),
            ("MONTHNAME(date)", "The month's name"),
            ("DAYNAME(date)", "The weekday's name"),
            ("DAYOFWEEK(date)", "1 for Monday to 7 for Sunday"),
            ("DATE_TRUNC('month', date)", "The first day of its month"),
            (
                "DATE_DIFF('day', first_day, last_day)",
                "Days from one date to another",
            ),
            ("STRFTIME(date, '%Y-%m')", "As text, such as 2024-03"),
            ("date + INTERVAL '7 days'", "A week later"),
            ("CURRENT_DATE", "Today"),
        ],
    ),
    (
        "Logic",
        &[
            ("IF(x > 0, 'yes', 'no')", "One value or another, by a test"),
            (
                "CASE WHEN x < 10 THEN 'low' WHEN x < 100 THEN 'mid' ELSE 'high' END",
                "The value of the first test that holds",
            ),
            ("COALESCE(x, 0)", "0 where x is empty"),
            ("x IS NULL", "Whether x is empty"),
            (
                "CAST(x AS INT)",
                "As another type: INT, DOUBLE, VARCHAR, DATE…",
            ),
        ],
    ),
];

/// Columns that can be added one on another (ADR 0030). Each is a `WITH`
/// step whose rows are written to a temporary table, so each adds a pass.
pub const MAX_ADDED_COLUMNS: usize = 8;

/// A column the dialog added.
#[derive(Clone, Debug, PartialEq)]
pub struct AddedColumn {
    pub name: String,
    pub formula: String,
    pub data_type: DataType,
}

/// Columns added one on another, and the rows they were read from.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Stack {
    pub columns: Vec<AddedColumn>,
    /// The grid's filter (as SQL) and order when the first was added.
    pub filter: Option<String>,
    pub order: Vec<(String, SortDirection)>,
    /// The file's columns the grid showed then, in its order: the result
    /// shows these, not the hidden ones.
    pub shown: Vec<String>,
    /// The grid's view when the first was added: what taking them all away
    /// shows again.
    pub view: Option<crate::session::GridView>,
    /// The query showing them: the next formula builds on them while the
    /// SQL editor still holds it and the grid shows its result.
    pub written: String,
}

/// The Add column dialog.
#[derive(Debug, Default)]
pub struct FormulaState {
    pub visible: bool,
    pub name: String,
    pub formula: String,
    /// The last formula checked, with how many added columns it could use,
    /// and its result's type or what is wrong. Checked again only when
    /// either changes.
    pub checked: Option<(String, usize, std::result::Result<DataType, String>)>,
    pub error: Option<String>,
    /// Columns added before, which a new formula builds on.
    pub stack: Option<Stack>,
}

impl FormulaState {
    /// The columns added before that a new formula can use.
    pub fn added(&self) -> &[AddedColumn] {
        self.stack.as_ref().map_or(&[], |stack| &stack.columns)
    }

    /// `schema` with the columns added before after the file's.
    pub fn schema_with_added(&self, schema: &Schema) -> Schema {
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
        fields.extend(self.added().iter().map(|column| {
            std::sync::Arc::new(Field::new(&column.name, column.data_type.clone(), true))
        }));
        Schema::new(fields)
    }

    /// The type the formula gives, or what is wrong with it, against the
    /// file's `schema` and the columns added before.
    pub fn check(&mut self, schema: &Schema) -> std::result::Result<DataType, String> {
        let added = self.added().len();
        let stale = self
            .checked
            .as_ref()
            .is_none_or(|(formula, columns, _)| *formula != self.formula || *columns != added);
        if stale {
            let result = if self.formula.chars().count() > MAX_FORMULA_CHARS {
                Err(format!(
                    "a formula has at most {MAX_FORMULA_CHARS} characters"
                ))
            } else {
                pavi_query::expr::check(
                    formula_text(&self.formula),
                    &self.schema_with_added(schema),
                )
                .map_err(|error| format!("{error:#}"))
            };
            self.checked = Some((self.formula.clone(), added, result));
        }
        self.checked
            .as_ref()
            .map_or_else(|| Err(String::new()), |(_, _, result)| result.clone())
    }

    /// Takes in the column just added, giving `data_type`, by the query
    /// `written`; the first one keeps the grid's `filter`, `order` and
    /// `shown` columns.
    pub fn record(
        &mut self,
        data_type: DataType,
        filter: Option<String>,
        order: Vec<(String, SortDirection)>,
        shown: Vec<String>,
        written: String,
    ) {
        let column = AddedColumn {
            name: self.name.trim().to_owned(),
            formula: formula_text(&self.formula).to_owned(),
            data_type,
        };
        let stack = self.stack.get_or_insert_with(|| Stack {
            filter,
            order,
            shown,
            ..Stack::default()
        });
        stack.columns.push(column);
        stack.written = written;
    }
}

/// The formula without a closing `;` or spaces around it.
fn formula_text(formula: &str) -> &str {
    formula.trim().trim_end_matches(';').trim_end()
}

/// A result type as people say it.
pub fn type_words(data_type: &DataType) -> String {
    use parquet_reader::types;
    if types::is_signed_integer(data_type) || types::is_unsigned_integer(data_type) {
        "whole numbers".to_owned()
    } else if types::is_numeric(data_type) {
        "numbers".to_owned()
    } else if types::is_string(data_type) {
        "text".to_owned()
    } else if *data_type == DataType::Boolean {
        "true or false".to_owned()
    } else if matches!(data_type, DataType::Date32 | DataType::Date64) {
        "dates".to_owned()
    } else if matches!(data_type, DataType::Timestamp(..)) {
        "dates and times".to_owned()
    } else if *data_type == DataType::Null {
        "empty values".to_owned()
    } else {
        format!("{data_type} values")
    }
}

/// The query: every column of `columns`, the columns `added` before, then
/// `formula` as `name`, through the grid's `filter` (as SQL) and in its
/// `order`. Each added column is a `WITH` step, so a formula can use those
/// before it.
#[cfg(test)]
pub fn sql(
    name: &str,
    formula: &str,
    columns: &[String],
    added: &[AddedColumn],
    filter: Option<&str>,
    order: &[(String, SortDirection)],
) -> Result<String> {
    sql_showing(name, formula, columns, added, filter, order, columns)
}

/// As `sql`, but the result shows only `shown` of the file's columns, in
/// that order (the grid's visible columns), before the added ones. The
/// steps before it keep every column, so a formula can still use a hidden
/// one, and the grid's order can still sort by it.
pub fn sql_showing(
    name: &str,
    formula: &str,
    columns: &[String],
    added: &[AddedColumn],
    filter: Option<&str>,
    order: &[(String, SortDirection)],
    shown_columns: &[String],
) -> Result<String> {
    let name = name.trim();
    if name.is_empty() {
        bail!("give the new column a name");
    }
    if name.chars().count() > MAX_NAME_CHARS {
        bail!("a column name has at most {MAX_NAME_CHARS} characters");
    }
    if columns
        .iter()
        .chain(added.iter().map(|column| &column.name))
        .any(|column| column.eq_ignore_ascii_case(name))
    {
        bail!("there is already a column named {name}; choose another name");
    }
    if added.len() >= MAX_ADDED_COLUMNS {
        bail!(
            "at most {MAX_ADDED_COLUMNS} columns can be added one on another; start again from \
             the file"
        );
    }
    let formula = formula_text(formula);
    if formula.is_empty() {
        bail!("write a formula, such as price * qty");
    }
    let steps = added
        .iter()
        .map(|column| (column.name.as_str(), column.formula.as_str()))
        .chain(std::iter::once((name, formula)));
    let steps = steps.collect::<Vec<_>>();
    let last_step = steps.len() - 1;
    let mut shown = columns.to_vec();
    let mut bodies = Vec::new();
    for (index, (step_name, step_formula)) in steps.into_iter().enumerate() {
        // The last step is the result: the grid's shown columns, then those
        // added. Earlier steps carry every column on.
        let listed = if index == last_step && !shown_columns.is_empty() {
            shown_columns
                .iter()
                .chain(shown.get(columns.len()..).unwrap_or_default())
                .cloned()
                .collect::<Vec<_>>()
        } else {
            shown.clone()
        };
        let mut items = listed
            .iter()
            .map(|column| quoted(column))
            .collect::<Vec<_>>();
        // On a line of its own, so a `--` comment can't hide the column's name.
        let step_formula = if step_formula.contains("--") {
            format!("{step_formula}\n")
        } else {
            step_formula.to_owned()
        };
        items.push(format!("({step_formula}) AS {}", quoted(step_name)));
        let from = if index == 0 {
            "dataset".to_owned()
        } else {
            format!("added_{index}")
        };
        let mut body = format!("SELECT {}\nFROM {from}", items.join(",\n       "));
        if index == 0
            && let Some(filter) = filter
        {
            body.push_str(&format!("\nWHERE {filter}"));
        }
        bodies.push(body);
        shown.push(step_name.to_owned());
    }
    let last = bodies.pop().unwrap_or_default();
    let mut sql = if bodies.is_empty() {
        last
    } else {
        let steps = bodies
            .iter()
            .enumerate()
            .map(|(index, body)| format!("added_{} AS (\n{body}\n)", index + 1))
            .collect::<Vec<_>>()
            .join(",\n");
        format!("WITH {steps}\n{last}")
    };
    if !order.is_empty() {
        let order = order
            .iter()
            .map(|(column, direction)| {
                let descending = if *direction == SortDirection::Descending {
                    " DESC"
                } else {
                    ""
                };
                format!("{}{descending}", quoted(column))
            })
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!("\nORDER BY {order}"));
    }
    Ok(sql)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::Field;

    use super::*;

    #[test]
    fn writes_the_formula_as_a_query() {
        let columns = ["price".to_owned(), "qty".to_owned()];
        assert_eq!(
            sql(" Total ", "price * qty;", &columns, &[], None, &[]).unwrap(),
            [
                r#"SELECT "price","#,
                r#"       "qty","#,
                r#"       (price * qty) AS "Total""#,
                "FROM dataset",
            ]
            .join("\n")
        );
        let order = [("qty".to_owned(), SortDirection::Descending)];
        let query = sql(
            "Big",
            "qty > 5 -- many",
            &columns,
            &[],
            Some(r#""price" > 1"#),
            &order,
        )
        .unwrap();
        assert!(
            query.ends_with(
                "(qty > 5 -- many\n) AS \"Big\"\nFROM dataset\nWHERE \"price\" > 1\nORDER BY \"qty\" DESC"
            ),
            "{query}"
        );
        for (name, formula, message) in [
            ("", "qty", "give the new column a name"),
            ("QTY", "qty", "already a column named QTY"),
            ("x", " ; ", "write a formula"),
        ] {
            let error = sql(name, formula, &columns, &[], None, &[]).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[test]
    fn checks_the_formula_as_it_changes() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let mut state = FormulaState {
            formula: "ROUND(price * 2, 1);".to_owned(),
            ..FormulaState::default()
        };
        assert_eq!(
            state.check(&schema).map(|t| type_words(&t)),
            Ok("numbers".to_owned())
        );
        state.formula = "LEFT(name, 2)".to_owned();
        assert_eq!(
            state.check(&schema).map(|t| type_words(&t)),
            Ok("text".to_owned())
        );
        state.formula = "LENGTH(name) > 3".to_owned();
        assert_eq!(
            state.check(&schema).map(|t| type_words(&t)),
            Ok("true or false".to_owned())
        );
        state.formula = "cost * 2".to_owned();
        assert!(
            state
                .check(&schema)
                .unwrap_err()
                .contains("there is no column cost")
        );
        state.formula = "x".repeat(MAX_FORMULA_CHARS + 1);
        assert!(state.check(&schema).unwrap_err().contains("at most"));
    }

    #[test]
    fn leaves_hidden_columns_out_of_the_result_but_not_the_steps() {
        let columns = ["price".to_owned(), "qty".to_owned(), "note".to_owned()];
        // The grid hides qty and shows note before price.
        let shown = ["note".to_owned(), "price".to_owned()];
        let order = [("qty".to_owned(), SortDirection::Ascending)];
        let first =
            sql_showing("Total", "price * qty", &columns, &[], None, &order, &shown).unwrap();
        assert_eq!(
            first,
            [
                r#"SELECT "note","#,
                r#"       "price","#,
                r#"       (price * qty) AS "Total""#,
                "FROM dataset",
                r#"ORDER BY "qty""#,
            ]
            .join("\n")
        );
        // A second column: the first step keeps qty for it.
        let added = [AddedColumn {
            name: "Total".to_owned(),
            formula: "price * qty".to_owned(),
            data_type: DataType::Float64,
        }];
        let second =
            sql_showing("Per", "Total / qty", &columns, &added, None, &order, &shown).unwrap();
        assert_eq!(
            second,
            [
                "WITH added_1 AS (",
                r#"SELECT "price","#,
                r#"       "qty","#,
                r#"       "note","#,
                r#"       (price * qty) AS "Total""#,
                "FROM dataset",
                ")",
                r#"SELECT "note","#,
                r#"       "price","#,
                r#"       "Total","#,
                r#"       (Total / qty) AS "Per""#,
                "FROM added_1",
                r#"ORDER BY "qty""#,
            ]
            .join("\n")
        );
    }

    #[test]
    fn stacks_added_columns_as_with_steps() {
        let columns = ["price".to_owned(), "qty".to_owned()];
        let schema = Schema::new(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("qty", DataType::Int64, true),
        ]);
        let mut state = FormulaState {
            name: "Total".to_owned(),
            formula: "price * qty".to_owned(),
            ..FormulaState::default()
        };
        let first = sql(
            &state.name,
            &state.formula,
            &columns,
            &[],
            Some("qty > 1"),
            &[],
        )
        .unwrap();
        let order = vec![("qty".to_owned(), SortDirection::Descending)];
        let data_type = state.check(&schema).unwrap();
        state.record(
            data_type,
            Some("qty > 1".to_owned()),
            order.clone(),
            columns.to_vec(),
            first,
        );
        // The next formula can use the column added before, and only then.
        state.name = "Big".to_owned();
        state.formula = "Total > 100".to_owned();
        assert_eq!(state.check(&schema), Ok(DataType::Boolean));
        assert!(
            FormulaState {
                formula: "Total > 100".to_owned(),
                ..FormulaState::default()
            }
            .check(&schema)
            .unwrap_err()
            .contains("there is no column Total")
        );
        let stack = state.stack.clone().unwrap();
        let query = sql(
            &state.name,
            &state.formula,
            &columns,
            &stack.columns,
            stack.filter.as_deref(),
            &stack.order,
        )
        .unwrap();
        assert_eq!(
            query,
            [
                "WITH added_1 AS (",
                r#"SELECT "price","#,
                r#"       "qty","#,
                r#"       (price * qty) AS "Total""#,
                "FROM dataset",
                "WHERE qty > 1",
                ")",
                r#"SELECT "price","#,
                r#"       "qty","#,
                r#"       "Total","#,
                r#"       (Total > 100) AS "Big""#,
                "FROM added_1",
                r#"ORDER BY "qty" DESC"#,
            ]
            .join("\n")
        );
        assert!(
            sql("total", "1", &columns, &stack.columns, None, &[])
                .unwrap_err()
                .to_string()
                .contains("already a column named total")
        );
        let full = vec![stack.columns[0].clone(); MAX_ADDED_COLUMNS];
        assert!(
            sql("x", "1", &columns, &full, None, &[])
                .unwrap_err()
                .to_string()
                .contains("start again from the file")
        );
    }

    #[test]
    fn every_offered_function_checks() {
        let schema = Schema::new(vec![
            Field::new("text", DataType::Utf8, true),
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int64, true),
            Field::new("x", DataType::Float64, true),
            Field::new("date", DataType::Date32, true),
            Field::new("first_day", DataType::Date32, true),
            Field::new("last_day", DataType::Date32, true),
        ]);
        for (_, functions) in FUNCTIONS {
            for (insert, _) in functions {
                // `a / NULLIF(b, 0)` needs numbers in a.
                let insert = insert.replace("a / ", "x / ");
                pavi_query::expr::check(&insert, &schema)
                    .unwrap_or_else(|error| panic!("{insert}: {error:#}"));
            }
        }
    }
}
