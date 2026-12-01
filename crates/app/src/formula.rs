//! Add a column with a formula (ADR 0030): a name and a calculation, checked
//! against the file's columns as it is typed, then run as a SQL query that
//! shows every column plus the new one.

use anyhow::{Result, bail};
use arrow_schema::{DataType, Schema};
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

/// The Add column dialog.
#[derive(Debug, Default)]
pub struct FormulaState {
    pub visible: bool,
    pub name: String,
    pub formula: String,
    /// The last formula checked and what checking found: the result's type
    /// in words, or what is wrong. Checked again only when it changes.
    pub checked: Option<(String, std::result::Result<String, String>)>,
    pub error: Option<String>,
}

impl FormulaState {
    /// What the formula gives, or what is wrong with it, against `schema`.
    pub fn check(&mut self, schema: &Schema) -> &std::result::Result<String, String> {
        let stale = self
            .checked
            .as_ref()
            .is_none_or(|(formula, _)| *formula != self.formula);
        if stale {
            self.checked = None;
        }
        let formula = &self.formula;
        &self
            .checked
            .get_or_insert_with(|| {
                let result = if formula.chars().count() > MAX_FORMULA_CHARS {
                    Err(format!(
                        "a formula has at most {MAX_FORMULA_CHARS} characters"
                    ))
                } else {
                    pavi_query::expr::check(formula_text(formula), schema)
                        .map(|data_type| type_words(&data_type))
                        .map_err(|error| format!("{error:#}"))
                };
                (formula.clone(), result)
            })
            .1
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

/// The query: every column of `columns`, then `formula` as `name`, through
/// the grid's `filter` (as SQL) and in the grid's `order`.
pub fn sql(
    name: &str,
    formula: &str,
    columns: &[String],
    filter: Option<&str>,
    order: &[(String, SortDirection)],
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
        .any(|column| column.eq_ignore_ascii_case(name))
    {
        bail!("there is already a column named {name}; choose another name");
    }
    let formula = formula_text(formula);
    if formula.is_empty() {
        bail!("write a formula, such as price * qty");
    }
    // On a line of its own, so a `--` comment can't hide the column's name.
    let formula = if formula.contains("--") {
        format!("{formula}\n")
    } else {
        formula.to_owned()
    };
    let mut items = columns
        .iter()
        .map(|column| quoted(column))
        .collect::<Vec<_>>();
    items.push(format!("({formula}) AS {}", quoted(name)));
    let mut sql = format!("SELECT {}\nFROM dataset", items.join(",\n       "));
    if let Some(filter) = filter {
        sql.push_str(&format!("\nWHERE {filter}"));
    }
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
            sql(" Total ", "price * qty;", &columns, None, &[]).unwrap(),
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
            let error = sql(name, formula, &columns, None, &[]).unwrap_err();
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
        assert_eq!(state.check(&schema), &Ok("numbers".to_owned()));
        state.formula = "LEFT(name, 2)".to_owned();
        assert_eq!(state.check(&schema), &Ok("text".to_owned()));
        state.formula = "LENGTH(name) > 3".to_owned();
        assert_eq!(state.check(&schema), &Ok("true or false".to_owned()));
        state.formula = "cost * 2".to_owned();
        assert!(
            state
                .check(&schema)
                .as_ref()
                .unwrap_err()
                .contains("there is no column cost")
        );
        state.formula = "x".repeat(MAX_FORMULA_CHARS + 1);
        assert!(
            state
                .check(&schema)
                .as_ref()
                .unwrap_err()
                .contains("at most")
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
