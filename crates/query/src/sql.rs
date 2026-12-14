use std::{collections::BTreeSet, sync::Arc};

use anyhow::{Context, Result, anyhow, bail};
use arrow_schema::{Field, Schema, SchemaRef};
use parquet_reader::{
    FilterExpr, FilterOp, JoinKind, MAX_JOIN_KEYS, MAX_SORT_KEYS, MAX_WINDOW_OFFSET, NullOrder,
    ParquetSource, SortDirection, SortSpec, WindowExpr, WindowFrame, WindowFunction, WindowSpec,
    aggregate::MAX_GROUP_COLUMNS, join::check_join_key_types,
};
use sqlparser::{
    ast::{
        BinaryOperator, Distinct, DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr,
        FunctionArguments, GroupByExpr, JoinConstraint, JoinOperator, OrderBy, OrderByKind, Query,
        SelectItem, SetExpr, Statement, TableFactor, UnaryOperator, WindowFrameBound,
        WindowFrameUnits, WindowType,
    },
    dialect::GenericDialect,
    parser::Parser,
};

use crate::{
    AggregateExpr, AggregateFunction, Filter, LogicalPlan, Planner,
    expr::{self as calc},
    logical::{Output, OutputFilter, Prepared},
    prep::{MAX_JOINS, MAX_SUBQUERY_DEPTH, Prep, PrepFilter, PrepValue, WindowGroup},
};

mod parse;
mod plan;
#[cfg(test)]
mod tests;

pub(crate) use parse::{is_bare_name, parse_path};

/// The tables a query can name: `dataset` (the tab running the query) and the
/// other open tabs (ADR 0009).
#[derive(Clone, Default)]
pub struct Tables {
    entries: Vec<(String, Arc<ParquetSource>)>,
    /// Filters a table is read through, by table name: the grid's filter,
    /// for a chart that summarizes what the tab shows.
    filters: Vec<(String, FilterExpr)>,
}

impl Tables {
    /// Tables with only `dataset`.
    pub fn new(dataset: Arc<ParquetSource>) -> Self {
        Self {
            entries: vec![("dataset".to_owned(), dataset)],
            filters: Vec::new(),
        }
    }

    /// Reads table `name` only through `filter`, as if its other rows were
    /// not there. `filter` must name the table's own columns.
    pub fn filtered(mut self, name: impl Into<String>, filter: FilterExpr) -> Self {
        let name = name.into();
        self.filters
            .retain(|(existing, _)| !existing.eq_ignore_ascii_case(&name));
        self.filters.push((name, filter));
        self
    }

    /// The filter table `name` is read through, if any.
    fn filter(&self, name: &str) -> Option<FilterExpr> {
        self.filters
            .iter()
            .find(|(table, _)| table.eq_ignore_ascii_case(name))
            .map(|(_, filter)| filter.clone())
    }

    /// Adds a table; a name already present is ignored.
    pub fn with(mut self, name: impl Into<String>, source: Arc<ParquetSource>) -> Self {
        let name = name.into();
        if !self
            .names()
            .any(|existing| existing.eq_ignore_ascii_case(&name))
        {
            self.entries.push((name, source));
        }
        self
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(name, _)| name.as_str())
    }

    fn get(&self, name: &str) -> Result<Arc<ParquetSource>> {
        self.entries
            .iter()
            .find(|(table, _)| table.eq_ignore_ascii_case(name))
            .map(|(_, source)| Arc::clone(source))
            .ok_or_else(|| {
                anyhow!(
                    "unknown table {name}; the open tables are {}",
                    self.names().collect::<Vec<_>>().join(", ")
                )
            })
    }
}

/// A SQL table name for a file or folder: its name without extensions, with
/// characters other than letters, digits and `_` turned into `_`, not starting
/// with a digit, and not `dataset` or one of `taken` (ignoring case). The app
/// names its tabs with it and the CLI its `--table` files (ADR 0009, 0011).
pub fn table_name(path: &std::path::Path, taken: &[String]) -> String {
    let shown = parquet_reader::display_path(path);
    let stem = shown
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let stem = stem.split('.').next().unwrap_or_default();
    let mut name = stem
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect::<String>();
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        name.insert_str(0, "t_");
    }
    let free = |candidate: &str| {
        !candidate.eq_ignore_ascii_case("dataset")
            && !taken
                .iter()
                .any(|taken| taken.eq_ignore_ascii_case(candidate))
    };
    if free(&name) {
        return name;
    }
    (2..)
        .map(|suffix| format!("{name}_{suffix}"))
        .find(|candidate| free(candidate))
        .unwrap_or(name)
}

/// A column, optionally qualified by a table name or alias (`f.ORIGIN`).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlColumn {
    pub table: Option<String>,
    pub name: String,
}

impl SqlColumn {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            table: None,
            name: name.into(),
        }
    }

    pub fn qualified(table: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            table: Some(table.into()),
            name: name.into(),
        }
    }

    fn same(&self, other: &Self) -> bool {
        self.name.eq_ignore_ascii_case(&other.name)
            && match (&self.table, &other.table) {
                (Some(left), Some(right)) => left.eq_ignore_ascii_case(right),
                _ => true,
            }
    }
}

impl std::fmt::Display for SqlColumn {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.table {
            Some(table) => write!(formatter, "{table}.{}", self.name),
            None => formatter.write_str(&self.name),
        }
    }
}

/// Hidden column names for calculations start with this.
const CALC_PREFIX: &str = "#calc";

/// Distinct calculations in one query.
pub const MAX_CALCULATIONS: usize = 32;

/// The calculations a query makes (ADR 0013). Each is named by a hidden column
/// (`#calc0` …) that the rest of the query uses like any column; the same
/// calculation written twice is one column.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SqlCalcs {
    items: Vec<SqlCalc>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct SqlCalc {
    name: String,
    expr: calc::Expr<SqlColumn>,
    /// As written, for messages.
    text: String,
    /// Used by WHERE, GROUP BY, ORDER BY, HAVING or an aggregate, so it must
    /// be calculated before rows are filtered, grouped or sorted.
    outside_select: bool,
}

impl SqlCalcs {
    /// The column `expression` stands for: itself when it is a column, else
    /// the hidden column of its calculation.
    fn column(&mut self, expression: &Expr, outside_select: bool) -> Result<SqlColumn> {
        let parsed = calc::parse(expression)?;
        self.add(parsed, expression.to_string(), outside_select)
    }

    /// The column an already parsed calculation stands for.
    fn add(
        &mut self,
        parsed: calc::Expr<SqlColumn>,
        text: String,
        outside_select: bool,
    ) -> Result<SqlColumn> {
        if let calc::Expr::Column(column) = parsed {
            return Ok(column);
        }
        if let Some(existing) = self.items.iter_mut().find(|item| item.expr == parsed) {
            existing.outside_select |= outside_select;
            return Ok(SqlColumn::new(existing.name.clone()));
        }
        if self.items.len() >= MAX_CALCULATIONS {
            bail!("a query makes at most {MAX_CALCULATIONS} different calculations");
        }
        let name = format!("{CALC_PREFIX}{}", self.items.len());
        self.items.push(SqlCalc {
            name: name.clone(),
            expr: parsed,
            text,
            outside_select,
        });
        Ok(SqlColumn::new(name))
    }

    /// Which calculation `column` names, if it is one.
    fn position(&self, column: &SqlColumn) -> Option<usize> {
        if column.table.is_some() {
            return None;
        }
        self.items.iter().position(|item| item.name == column.name)
    }

    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn outside_select(&self) -> bool {
        self.items.iter().any(|item| item.outside_select)
    }

    /// Every column the calculations read.
    fn columns(&self) -> Vec<&SqlColumn> {
        let mut columns = Vec::new();
        for item in &self.items {
            item.expr.columns(&mut columns);
        }
        columns
    }
}

/// The deliberately small SQL shape accepted by PAVI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlAst {
    from: SqlFrom,
    projection: SqlProjection,
    /// `AS` names of the SELECT items, in result order; `None` where there is none.
    aliases: Vec<Option<String>>,
    /// The SQL text of SELECT items that calculate, as their default names.
    labels: Vec<Option<String>>,
    calcs: SqlCalcs,
    /// The window functions SELECT uses (ADR 0024); the one at `n` is the
    /// column `#win{n}`.
    windows: Vec<SqlWindow>,
    predicate: Option<SqlPredicate>,
    having: Option<SqlHaving>,
    /// ORDER BY keys, most significant first.
    sort: Vec<SqlSort>,
    limit: Option<usize>,
}

/// Columns that hold a window function's result.
const WIN_PREFIX: &str = "#win";

/// Window functions in one query.
pub const MAX_WINDOWS: usize = 16;

/// Different `OVER (PARTITION BY … ORDER BY …)` in one query: each sorts the rows.
pub const MAX_WINDOW_SORTS: usize = 4;

/// One window function, `function(column) OVER (PARTITION BY … ORDER BY …
/// frame)` (ADR 0024). Its column and keys may be calculations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlWindow {
    pub function: WindowFunction,
    pub column: Option<SqlColumn>,
    /// LAG/LEAD's default, as text.
    pub default: Option<String>,
    pub frame: WindowFrame,
    pub partition_by: Vec<SqlColumn>,
    pub order_by: Vec<(SqlColumn, SortDirection, NullOrder)>,
}

impl SqlWindow {
    /// Whether `other` sorts the rows the same way, so they share one pass.
    fn same_order(&self, other: &Self) -> bool {
        self.partition_by.len() == other.partition_by.len()
            && self
                .partition_by
                .iter()
                .zip(&other.partition_by)
                .all(|(left, right)| left.same(right))
            && self.order_by.len() == other.order_by.len()
            && self.order_by.iter().zip(&other.order_by).all(
                |((left, left_direction, left_nulls), (right, right_direction, right_nulls))| {
                    left.same(right)
                        && left_direction == right_direction
                        && left_nulls == right_nulls
                },
            )
    }

    fn columns(&self) -> impl Iterator<Item = &SqlColumn> {
        self.column
            .iter()
            .chain(&self.partition_by)
            .chain(self.order_by.iter().map(|(column, _, _)| column))
    }
}

/// Which window function `column` names, when it holds one's result.
fn window_result(column: &SqlColumn) -> Option<usize> {
    column
        .table
        .is_none()
        .then(|| column.name.strip_prefix(WIN_PREFIX)?.parse().ok())
        .flatten()
}

/// `FROM` a table or subquery, then `JOIN`s.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlFrom {
    pub first: SqlRelation,
    pub joins: Vec<SqlJoin>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlRelation {
    pub table: SqlTable,
    pub alias: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlTable {
    Named(String),
    Subquery(Box<SqlAst>),
    /// `part UNION [ALL] part …` (ADR 0023): the parts' rows one after the
    /// other; without `ALL`, each distinct row once.
    Union {
        parts: Vec<SqlAst>,
        all: bool,
    },
}

/// Parts one `UNION` may join.
pub const MAX_UNION_PARTS: usize = 16;

/// Names one `WITH` may define.
pub const MAX_WITH_NAMES: usize = 16;

/// `[INNER | LEFT] JOIN relation ON a = b [AND c = d …]`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlJoin {
    pub kind: JoinKind,
    pub relation: SqlRelation,
    pub on: Vec<(SqlColumn, SqlColumn)>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlProjection {
    All,
    Columns(Vec<SqlColumn>),
    Aggregates(SqlAggregate),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlAggregate {
    /// GROUP BY columns, in order; empty for one overall group.
    pub group_by: Vec<SqlColumn>,
    /// Every aggregate computed: the ones SELECT lists, and the ones only
    /// used inside its calculations.
    pub expressions: Vec<SqlAggregateExpr>,
    /// The result's columns, in SELECT order.
    pub items: Vec<SqlItem>,
}

/// One result column of an aggregate query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlItem {
    /// A GROUP BY column, by its place in GROUP BY.
    Group(usize),
    /// An aggregate, by its place in [`SqlAggregate::expressions`].
    Aggregate(usize),
    /// A calculation on the group's values and aggregates' results
    /// (`ROUND(AVG(x), 2)`); an aggregate's result is the column `#agg{n}`.
    Calc(calc::Expr<SqlColumn>),
}

/// Columns that hold an aggregate's result inside a SELECT calculation.
const AGG_PREFIX: &str = "#agg";

/// Which aggregate `column` names, when it is one's result inside a SELECT
/// calculation.
fn aggregate_result(column: &SqlColumn) -> Option<usize> {
    column
        .table
        .is_none()
        .then(|| column.name.strip_prefix(AGG_PREFIX)?.parse().ok())
        .flatten()
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlAggregateExpr {
    pub function: AggregateFunction,
    pub column: Option<SqlColumn>,
}

impl SqlAggregateExpr {
    /// The same aggregate of the same column (names compare ignoring case).
    fn same(&self, other: &Self) -> bool {
        self.function == other.function
            && match (&self.column, &other.column) {
                (Some(left), Some(right)) => left.same(right),
                (None, None) => true,
                _ => false,
            }
    }
}

impl std::fmt::Display for SqlAggregateExpr {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let function = self.function.sql_name();
        match (&self.column, self.function) {
            (None, _) => write!(formatter, "{function}(*)"),
            (Some(column), AggregateFunction::CountDistinct) => {
                write!(formatter, "COUNT(DISTINCT {column})")
            }
            (Some(column), AggregateFunction::Quantile(_)) => write!(
                formatter,
                "{function}({column}, {})",
                self.function.quantile_fraction().unwrap_or_default()
            ),
            (Some(column), _) => write!(formatter, "{function}({column})"),
        }
    }
}

/// A result column named by `ORDER BY` or `HAVING`: a column (or a SELECT
/// alias), an aggregate, or a 1-based position in the SELECT list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlTarget {
    Column(SqlColumn),
    Aggregate(SqlAggregateExpr),
    Position(usize),
}

impl SqlTarget {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Column(left), Self::Column(right)) => left.same(right),
            (Self::Aggregate(left), Self::Aggregate(right)) => left.same(right),
            (Self::Position(left), Self::Position(right)) => left == right,
            _ => false,
        }
    }
}

impl std::fmt::Display for SqlTarget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Column(column) => column.fmt(formatter),
            Self::Aggregate(aggregate) => aggregate.fmt(formatter),
            Self::Position(position) => position.fmt(formatter),
        }
    }
}

/// A `HAVING` clause: tests on result columns joined by `AND` and `OR`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlHaving {
    Compare {
        target: SqlTarget,
        op: FilterOp,
        value: String,
    },
    And(Vec<SqlHaving>),
    Or(Vec<SqlHaving>),
}

impl SqlHaving {
    fn compare(target: SqlTarget, op: FilterOp, value: impl Into<String>) -> Self {
        Self::Compare {
            target,
            op,
            value: value.into(),
        }
    }

    fn targets<'a>(&'a self, targets: &mut Vec<&'a SqlTarget>) {
        match self {
            Self::Compare { target, .. } => targets.push(target),
            Self::And(parts) | Self::Or(parts) => {
                parts.iter().for_each(|part| part.targets(targets))
            }
        }
    }

    fn to_output(&self, index_of: &dyn Fn(&SqlTarget) -> Result<usize>) -> Result<OutputFilter> {
        Ok(match self {
            Self::Compare { target, op, value } => OutputFilter::Compare {
                column: index_of(target)?,
                op: op.clone(),
                value: value.clone(),
            },
            Self::And(parts) => OutputFilter::And(
                parts
                    .iter()
                    .map(|part| part.to_output(index_of))
                    .collect::<Result<_>>()?,
            ),
            Self::Or(parts) => OutputFilter::Or(
                parts
                    .iter()
                    .map(|part| part.to_output(index_of))
                    .collect::<Result<_>>()?,
            ),
        })
    }
}

/// A `WHERE` clause: comparisons joined by `AND` and `OR`. `IN`, `BETWEEN` and
/// their `NOT` forms are stored as the comparisons they stand for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SqlPredicate {
    Compare {
        column: SqlColumn,
        op: FilterOp,
        value: String,
    },
    /// `column [NOT] IN (SELECT one_column …)`.
    InSubquery {
        column: SqlColumn,
        query: Box<SqlAst>,
        negated: bool,
    },
    /// `column <op> (SELECT …)`, a subquery returning one value.
    CompareSubquery {
        column: SqlColumn,
        op: FilterOp,
        query: Box<SqlAst>,
    },
    And(Vec<SqlPredicate>),
    Or(Vec<SqlPredicate>),
}

impl SqlPredicate {
    fn compare(column: SqlColumn, op: FilterOp, value: impl Into<String>) -> Self {
        Self::Compare {
            column,
            op,
            value: value.into(),
        }
    }

    fn has_subquery(&self) -> bool {
        match self {
            Self::Compare { .. } => false,
            Self::InSubquery { .. } | Self::CompareSubquery { .. } => true,
            Self::And(parts) | Self::Or(parts) => parts.iter().any(Self::has_subquery),
        }
    }

    fn has_in_subquery(&self) -> bool {
        match self {
            Self::InSubquery { .. } => true,
            Self::Compare { .. } | Self::CompareSubquery { .. } => false,
            Self::And(parts) | Self::Or(parts) => parts.iter().any(Self::has_in_subquery),
        }
    }

    fn columns<'a>(&'a self, columns: &mut Vec<&'a SqlColumn>) {
        match self {
            Self::Compare { column, .. }
            | Self::InSubquery { column, .. }
            | Self::CompareSubquery { column, .. } => columns.push(column),
            Self::And(parts) | Self::Or(parts) => {
                parts.iter().for_each(|part| part.columns(columns))
            }
        }
    }

    /// Resolves column names against `source` and builds the reader's filter.
    fn to_filter(
        &self,
        source: &ParquetSource,
        resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
    ) -> Result<FilterExpr> {
        match self {
            Self::Compare { column, op, value } => {
                let index = resolve(column)?;
                Ok(FilterExpr::compare(
                    source.schema().field(index).name().to_owned(),
                    op.clone(),
                    value.clone(),
                ))
            }
            Self::And(parts) => parts
                .iter()
                .map(|part| part.to_filter(source, resolve))
                .collect::<Result<Vec<_>>>()
                .map(FilterExpr::And),
            Self::Or(parts) => parts
                .iter()
                .map(|part| part.to_filter(source, resolve))
                .collect::<Result<Vec<_>>>()
                .map(FilterExpr::Or),
            Self::InSubquery { .. } | Self::CompareSubquery { .. } => {
                bail!("a subquery can't be used here")
            }
        }
    }

    /// The prepared filter; `resolve` maps a column to the input's column.
    fn to_prep_filter(
        &self,
        tables: &Tables,
        resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
    ) -> Result<PrepFilter> {
        Ok(match self {
            Self::Compare { column, op, value } => PrepFilter::Compare {
                column: resolve(column)?,
                op: op.clone(),
                value: PrepValue::Literal(value.clone()),
            },
            Self::CompareSubquery { column, op, query } => PrepFilter::Compare {
                column: resolve(column)?,
                op: op.clone(),
                value: PrepValue::Subquery(query.to_logical_plan_with(tables)?),
            },
            Self::And(parts) => PrepFilter::And(
                parts
                    .iter()
                    .map(|part| part.to_prep_filter(tables, resolve))
                    .collect::<Result<_>>()?,
            ),
            Self::Or(parts) => PrepFilter::Or(
                parts
                    .iter()
                    .map(|part| part.to_prep_filter(tables, resolve))
                    .collect::<Result<_>>()?,
            ),
            Self::InSubquery { .. } => {
                bail!("IN (SELECT …) can't be combined with OR; join the tests with AND")
            }
        })
    }

    /// The parts of a top-level `AND`.
    fn conjuncts(&self) -> Vec<&SqlPredicate> {
        match self {
            Self::And(parts) => parts.iter().flat_map(Self::conjuncts).collect(),
            predicate => vec![predicate],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SqlSort {
    pub target: SqlTarget,
    pub direction: SortDirection,
    pub nulls: NullOrder,
}

impl SqlAst {
    pub fn projection(&self) -> &SqlProjection {
        &self.projection
    }

    pub fn predicate(&self) -> Option<&SqlPredicate> {
        self.predicate.as_ref()
    }

    pub fn from(&self) -> &SqlFrom {
        &self.from
    }

    pub fn limit(&self) -> Option<usize> {
        self.limit
    }

    /// ORDER BY keys, most significant first.
    pub fn sort(&self) -> &[SqlSort] {
        &self.sort
    }
}
