//! Parsing: the syntax tree from `sqlparser` into an [`SqlAst`], checking
//! the subset PAVI supports.

use std::cell::RefCell;

use super::plan::union_parts;
use super::*;

thread_local! {
    /// The tables and aliases of the query being parsed and of the queries
    /// around it, so `a.b` can be read: a column `b` of table `a` when `a`
    /// names one of them, else the field `b` of a struct column `a`.
    static TABLES: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// The tables a query reads, in [`TABLES`] while it is parsed.
struct TableScope(usize);

impl TableScope {
    fn enter(names: Vec<String>) -> Self {
        TABLES.with(|tables| {
            let mut tables = tables.borrow_mut();
            let outer = tables.len();
            tables.extend(names);
            Self(outer)
        })
    }
}

impl Drop for TableScope {
    fn drop(&mut self) {
        TABLES.with(|tables| tables.borrow_mut().truncate(self.0));
    }
}

fn is_table(name: &str) -> bool {
    TABLES.with(|tables| {
        tables
            .borrow()
            .iter()
            .any(|table| table.eq_ignore_ascii_case(name))
    })
}

/// The names and aliases of the tables in a FROM clause.
fn table_names(from: &[sqlparser::ast::TableWithJoins]) -> Vec<String> {
    let mut names = Vec::new();
    let factors = from.iter().flat_map(|source| {
        std::iter::once(&source.relation).chain(source.joins.iter().map(|join| &join.relation))
    });
    for factor in factors {
        match factor {
            TableFactor::Table { name, alias, .. } => {
                if let Some(identifier) = name.0.last().and_then(|part| part.as_ident()) {
                    names.push(identifier.value.clone());
                }
                names.extend(alias.iter().map(|alias| alias.name.value.clone()));
            }
            TableFactor::Derived { alias, .. } => {
                names.extend(alias.iter().map(|alias| alias.name.value.clone()));
            }
            _ => {}
        }
    }
    names
}

fn parse_order_by(order_by: Option<&OrderBy>, calcs: &mut SqlCalcs) -> Result<Vec<SqlSort>> {
    let Some(order_by) = order_by else {
        return Ok(Vec::new());
    };
    if order_by.interpolate.is_some() {
        bail!("ORDER BY INTERPOLATE is not supported");
    }
    let OrderByKind::Expressions(expressions) = &order_by.kind else {
        bail!("ORDER BY ALL is not supported");
    };
    if expressions.len() > MAX_SORT_KEYS {
        bail!(
            "ORDER BY names {} columns; the limit is {MAX_SORT_KEYS}",
            expressions.len()
        );
    }
    let sort = expressions
        .iter()
        .map(|expression| {
            if expression.with_fill.is_some() {
                bail!("ORDER BY WITH FILL is not supported");
            }
            Ok(SqlSort {
                target: parse_target(&expression.expr, "ORDER BY", calcs)?,
                direction: if expression.options.asc == Some(false) {
                    SortDirection::Descending
                } else {
                    SortDirection::Ascending
                },
                nulls: if expression.options.nulls_first == Some(true) {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            })
        })
        .collect::<Result<Vec<_>>>()?;
    for (index, key) in sort.iter().enumerate() {
        if sort
            .get(..index)
            .is_some_and(|earlier| earlier.iter().any(|other| other.target.same(&key.target)))
        {
            bail!("ORDER BY names {} twice", key.target);
        }
    }
    Ok(sort)
}

/// A result column named in `clause`: a column or alias, an aggregate, or a
/// 1-based position in the SELECT list.
fn parse_target(expression: &Expr, clause: &str, calcs: &mut SqlCalcs) -> Result<SqlTarget> {
    match expression {
        Expr::Nested(inner) => parse_target(inner, clause, calcs),
        Expr::Function(function) if is_aggregate(function) => {
            Ok(SqlTarget::Aggregate(parse_aggregate(function, calcs)?))
        }
        Expr::Value(_) => match parse_literal(expression)?.parse::<usize>() {
            Ok(position) if position > 0 => Ok(SqlTarget::Position(position)),
            _ => bail!("{clause} takes a column, an aggregate, a calculation or a position from 1"),
        },
        // A column, or a calculation (`ORDER BY price * qty`).
        _ => Ok(SqlTarget::Column(calcs.column(expression, true)?)),
    }
}

/// Whether a function call is one of the aggregates (`SUM(x) OVER (…)` is a
/// window function).
fn is_aggregate(function: &Function) -> bool {
    function.over.is_none() && parquet_reader::is_aggregate_name(&function.name.to_string())
}

/// Fails when a column appears twice (names compare case-insensitively).
fn reject_repeats<'a>(columns: impl Iterator<Item = &'a SqlColumn>, clause: &str) -> Result<()> {
    let mut seen: Vec<&SqlColumn> = Vec::new();
    for column in columns {
        if seen.iter().any(|earlier| earlier.same(column)) {
            bail!("{clause} names the column {column} twice");
        }
        seen.push(column);
    }
    Ok(())
}

fn reject_select_clauses(select: &sqlparser::ast::Select) -> Result<()> {
    if select.top.is_some() {
        bail!("TOP is not supported; use LIMIT");
    }
    if select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || !select.connect_by.is_empty()
    {
        bail!("this SELECT clause is not supported");
    }
    Ok(())
}

fn parse_from(from: &[sqlparser::ast::TableWithJoins], depth: usize) -> Result<SqlFrom> {
    let [source] = from else {
        bail!("FROM names one table; combine tables with JOIN … ON");
    };
    if source.joins.len() > MAX_JOINS {
        bail!("a query joins at most {MAX_JOINS} tables");
    }
    let joins = source
        .joins
        .iter()
        .map(|join| {
            let (kind, constraint) = match &join.join_operator {
                JoinOperator::Join(constraint) | JoinOperator::Inner(constraint) => {
                    (JoinKind::Inner, constraint)
                }
                JoinOperator::Left(constraint) | JoinOperator::LeftOuter(constraint) => {
                    (JoinKind::Left, constraint)
                }
                JoinOperator::Right(_) | JoinOperator::RightOuter(_) => {
                    bail!("RIGHT JOIN is not supported; swap the tables and use LEFT JOIN")
                }
                JoinOperator::FullOuter(_) => bail!("FULL JOIN is not supported"),
                JoinOperator::CrossJoin(_) => {
                    bail!("CROSS JOIN is not supported; join ON matching columns")
                }
                _ => bail!("only INNER JOIN and LEFT JOIN are supported"),
            };
            let JoinConstraint::On(condition) = constraint else {
                bail!("a join needs ON with equal columns, e.g. ON a.id = b.id");
            };
            let mut on = Vec::new();
            parse_on(condition, &mut on)?;
            if on.len() > MAX_JOIN_KEYS {
                bail!("ON compares at most {MAX_JOIN_KEYS} pairs of columns");
            }
            Ok(SqlJoin {
                kind,
                relation: parse_relation(&join.relation, depth)?,
                on,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(SqlFrom {
        first: parse_relation(&source.relation, depth)?,
        joins,
    })
}

fn parse_relation(factor: &TableFactor, depth: usize) -> Result<SqlRelation> {
    let alias = |alias: &Option<sqlparser::ast::TableAlias>| -> Result<Option<String>> {
        match alias {
            Some(alias) if !alias.columns.is_empty() => {
                bail!("column aliases on a table are not supported")
            }
            Some(alias) => Ok(Some(alias.name.value.clone())),
            None => Ok(None),
        }
    };
    match factor {
        TableFactor::Table {
            name,
            alias: table_alias,
            args: None,
            ..
        } => {
            let [part] = name.0.as_slice() else {
                bail!("a table name has no schema or catalog part: {name}");
            };
            let Some(identifier) = part.as_ident() else {
                bail!("{name} is not a table name");
            };
            Ok(SqlRelation {
                table: SqlTable::Named(identifier.value.clone()),
                alias: alias(table_alias)?,
            })
        }
        TableFactor::Derived {
            lateral: false,
            subquery,
            alias: table_alias,
            ..
        } => Ok(SqlRelation {
            table: SqlTable::Subquery(Box::new(SqlAst::from_query(subquery, depth + 1)?)),
            alias: alias(table_alias)?,
        }),
        _ => bail!("FROM must name an open table or a (SELECT …) subquery"),
    }
}

/// `ON a = b [AND c = d …]`.
fn parse_on(condition: &Expr, on: &mut Vec<(SqlColumn, SqlColumn)>) -> Result<()> {
    match condition {
        Expr::Nested(inner) => parse_on(inner, on),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            parse_on(left, on)?;
            parse_on(right, on)
        }
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => {
            on.push((parse_column(left)?, parse_column(right)?));
            Ok(())
        }
        _ => bail!("ON supports column = column tests joined by AND"),
    }
}

/// The SELECT list, and the `AS` name of each item. `SELECT DISTINCT` and
/// `GROUP BY` without aggregates list each distinct combination once.
#[expect(clippy::type_complexity)]
fn parse_projection(
    items: &[SelectItem],
    group_by: &GroupByExpr,
    distinct: bool,
    calcs: &mut SqlCalcs,
    windows: &mut Vec<SqlWindow>,
) -> Result<(SqlProjection, Vec<Option<String>>, Vec<Option<String>>)> {
    if matches!(items, [SelectItem::Wildcard(_)]) {
        if !matches!(group_by, GroupByExpr::Expressions(expressions, modifiers) if expressions.is_empty() && modifiers.is_empty())
        {
            bail!("SELECT * cannot be combined with GROUP BY");
        }
        if distinct {
            bail!("SELECT DISTINCT needs the columns named, not *");
        }
        return Ok((SqlProjection::All, Vec::new(), Vec::new()));
    }
    if items.is_empty() {
        bail!("SELECT needs at least one column");
    }
    let group_by = parse_group_by(group_by, calcs)?;
    let mut columns = Vec::new();
    let mut aggregates = Vec::new();
    let mut aliases: Vec<Option<String>> = Vec::new();
    let mut labels: Vec<Option<String>> = Vec::new();
    let mut result: Vec<SqlItem> = Vec::new();
    for item in items {
        let (expression, alias) = match item {
            SelectItem::UnnamedExpr(expression) => (expression, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(alias.value.clone())),
            SelectItem::QualifiedWildcard(_, _) => {
                bail!("table.* is not supported; use * or name the columns")
            }
            SelectItem::Wildcard(_) => {
                bail!("SELECT * cannot be combined with explicit columns")
            }
            SelectItem::ExprWithAliases { .. } => {
                bail!("a SELECT item has one alias")
            }
        };
        let calculated = calcs.items.len();
        let windowed = windows.len();
        let mut on_result = false;
        match expression {
            Expr::Function(function) if is_aggregate(function) => {
                aggregates.push(parse_aggregate(function, calcs)?);
                result.push(SqlItem::Aggregate(aggregates.len() - 1));
            }
            // A column, a calculation (`price * qty AS total`), or a
            // calculation on aggregates' results (`ROUND(AVG(x), 2)`).
            _ => {
                let mut inner: Vec<SqlAggregateExpr> = Vec::new();
                let mut hook = |function: &Function| -> Result<SqlColumn> {
                    if function.over.is_some() {
                        return parse_window(function, calcs, windows);
                    }
                    inner.push(parse_aggregate(function, calcs)?);
                    Ok(SqlColumn::new(format!("{AGG_PREFIX}{}", inner.len() - 1)))
                };
                let parsed = calc::parse_with(expression, &mut hook)?;
                if inner.is_empty() {
                    // A column, a calculation, or one with window functions'
                    // results (`amount - LAG(amount) OVER (…)`).
                    let column = calcs.add(parsed, expression.to_string(), false)?;
                    columns.push(column);
                    // Its place among the columns for now; GROUP BY's below.
                    result.push(SqlItem::Group(columns.len() - 1));
                } else {
                    // Each aggregate it uses is computed once, with the others.
                    let global = inner
                        .into_iter()
                        .map(|aggregate| {
                            match aggregates.iter().position(|other| other.same(&aggregate)) {
                                Some(index) => index,
                                None => {
                                    aggregates.push(aggregate);
                                    aggregates.len() - 1
                                }
                            }
                        })
                        .collect::<Vec<_>>();
                    let mapped = parsed.map_columns(&|column: &SqlColumn| {
                        Ok(
                            match aggregate_result(column).and_then(|local| global.get(local)) {
                                Some(index) => SqlColumn::new(format!("{AGG_PREFIX}{index}")),
                                None => column.clone(),
                            },
                        )
                    })?;
                    result.push(SqlItem::Calc(mapped));
                    on_result = true;
                }
            }
        }
        // An item that calculates is shown by its SQL text unless it has an alias.
        let calculates = calcs.items.len() > calculated
            || windows.len() > windowed
            || columns
                .last()
                .is_some_and(|column| calcs.position(column).is_some())
                && !matches!(expression, Expr::Function(function) if is_aggregate(function));
        let aggregate_of_calc = matches!(expression, Expr::Function(function) if is_aggregate(function))
            && aggregates
                .last()
                .and_then(|aggregate: &SqlAggregateExpr| aggregate.column.as_ref())
                .is_some_and(|column| calcs.position(column).is_some());
        labels.push((on_result || calculates || aggregate_of_calc).then(|| expression.to_string()));
        if let Some(name) = &alias
            && aliases
                .iter()
                .flatten()
                .any(|earlier| earlier.eq_ignore_ascii_case(name))
        {
            bail!("two result columns are called {name}");
        }
        aliases.push(alias);
    }
    if !windows.is_empty() && (!aggregates.is_empty() || !group_by.is_empty() || distinct) {
        bail!(
            "window functions can't be combined with GROUP BY, DISTINCT or aggregates in one \
             SELECT; group in a subquery or WITH, then use window functions on its rows"
        );
    }
    if aggregates.is_empty() {
        if !distinct && group_by.is_empty() {
            return Ok((SqlProjection::Columns(columns), aliases, labels));
        }
        // Each distinct combination once: a grouping without aggregates.
        let same = group_by.is_empty()
            || (columns.len() == group_by.len()
                && columns
                    .iter()
                    .zip(&group_by)
                    .all(|(column, group)| column.same(group)));
        if !same {
            bail!("SELECT must list the GROUP BY columns, in the same order");
        }
        reject_repeats(columns.iter(), "SELECT DISTINCT")?;
        if columns.len() > MAX_GROUP_COLUMNS {
            bail!(
                "SELECT DISTINCT names {} columns; the limit is {MAX_GROUP_COLUMNS}",
                columns.len()
            );
        }
        let items = (0..columns.len()).map(SqlItem::Group).collect();
        return Ok((
            SqlProjection::Aggregates(SqlAggregate {
                group_by: columns,
                expressions: Vec::new(),
                items,
            }),
            aliases,
            labels,
        ));
    }
    if group_by.is_empty() && !columns.is_empty() {
        bail!("aggregate SELECT cannot include ordinary columns without GROUP BY");
    }
    // A plain column of an aggregate query is one of its GROUP BY columns; SELECT
    // may list them in any order, or leave some out.
    let result = result
        .into_iter()
        .map(|item| match item {
            SqlItem::Group(index) => {
                let column = columns
                    .get(index)
                    .ok_or_else(|| anyhow!("SELECT column {index} is missing"))?;
                group_by
                    .iter()
                    .position(|group| group.same(column))
                    .map(SqlItem::Group)
                    .ok_or_else(|| anyhow!("{column} must be in GROUP BY or inside an aggregate"))
            }
            other => Ok(other),
        })
        .collect::<Result<Vec<_>>>()?;
    // Grouped rows are distinct already, so DISTINCT changes nothing here.
    Ok((
        SqlProjection::Aggregates(SqlAggregate {
            group_by,
            expressions: aggregates,
            items: result,
        }),
        aliases,
        labels,
    ))
}

fn parse_group_by(group_by: &GroupByExpr, calcs: &mut SqlCalcs) -> Result<Vec<SqlColumn>> {
    match group_by {
        GroupByExpr::Expressions(expressions, modifiers) if modifiers.is_empty() => {
            if expressions.len() > MAX_GROUP_COLUMNS {
                bail!(
                    "GROUP BY names {} columns; the limit is {MAX_GROUP_COLUMNS}",
                    expressions.len()
                );
            }
            // Columns, or calculations (`GROUP BY YEAR(day)`).
            let columns = expressions
                .iter()
                .map(|expression| calcs.column(expression, true))
                .collect::<Result<Vec<_>>>()?;
            reject_repeats(columns.iter(), "GROUP BY")?;
            Ok(columns)
        }
        _ => bail!("GROUP BY supports plain column names only (no ROLLUP, CUBE or ALL)"),
    }
}

fn parse_aggregate(function: &Function, calcs: &mut SqlCalcs) -> Result<SqlAggregateExpr> {
    let function_name = function.name.to_string().to_ascii_uppercase();
    if function.over.is_some() {
        bail!("{function_name}(…) OVER (…): {}", calc::WINDOW_PLACE);
    }
    let within_group = function_name == "PERCENTILE_CONT";
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || (!within_group && !function.within_group.is_empty())
    {
        bail!("aggregate modifiers are not supported");
    }
    let FunctionArguments::List(arguments) = &function.args else {
        bail!("aggregate needs parentheses");
    };
    if !arguments.clauses.is_empty() {
        bail!("aggregate argument clauses are not supported");
    }
    let distinct = arguments.duplicate_treatment == Some(DuplicateTreatment::Distinct);
    if distinct && function_name != "COUNT" {
        bail!("only COUNT supports DISTINCT");
    }
    // The quantiles take a fraction too: `QUANTILE_CONT(x, 0.9)`, or the
    // standard `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY x)`.
    if within_group {
        let [order] = function.within_group.as_slice() else {
            bail!("PERCENTILE_CONT(p) needs WITHIN GROUP (ORDER BY column)");
        };
        let [FunctionArg::Unnamed(FunctionArgExpr::Expr(fraction))] = arguments.args.as_slice()
        else {
            bail!("PERCENTILE_CONT takes one fraction, e.g. PERCENTILE_CONT(0.9)");
        };
        let mut fraction = quantile_fraction(fraction)?;
        if order.options.asc == Some(false) {
            fraction = 1.0 - fraction;
        }
        return Ok(SqlAggregateExpr {
            function: AggregateFunction::quantile(fraction)?,
            column: Some(calcs.column(&order.expr, true)?),
        });
    }
    if matches!(function_name.as_str(), "QUANTILE_CONT" | "QUANTILE") {
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(column)),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(fraction)),
        ] = arguments.args.as_slice()
        else {
            bail!(
                "{function_name} takes a column and a fraction, e.g. {function_name}(price, 0.9)"
            );
        };
        return Ok(SqlAggregateExpr {
            function: AggregateFunction::quantile(quantile_fraction(fraction)?)?,
            column: Some(calcs.column(column, true)?),
        });
    }
    let function = match parquet_reader::aggregate_by_name(&function_name) {
        Some(AggregateFunction::Count) if distinct => AggregateFunction::CountDistinct,
        Some(function) => function,
        None => bail!("unsupported aggregate {function_name}"),
    };
    let column = match arguments.args.as_slice() {
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
            if function == AggregateFunction::Count =>
        {
            None
        }
        // A column, or a calculation (`SUM(price * qty)`).
        [FunctionArg::Unnamed(FunctionArgExpr::Expr(expression))] => {
            Some(calcs.column(expression, true)?)
        }
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] if distinct => {
            bail!("COUNT(DISTINCT …) needs a column, not *")
        }
        [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)] => bail!("only COUNT may use *"),
        _ => bail!("aggregate needs exactly one column argument"),
    };
    Ok(SqlAggregateExpr { function, column })
}

/// Parses `function(…) OVER (…)` into `windows` and names the column that
/// will hold its result (ADR 0024).
fn parse_window(
    function: &Function,
    calcs: &mut SqlCalcs,
    windows: &mut Vec<SqlWindow>,
) -> Result<SqlColumn> {
    let name = function.name.to_string().to_ascii_uppercase();
    let spec = match &function.over {
        Some(WindowType::WindowSpec(spec)) if spec.window_name.is_none() => spec,
        Some(_) => bail!("named windows (OVER w, WINDOW w AS …) are not supported; write OVER (…)"),
        None => bail!("{name} needs OVER (…) to be a window function"),
    };
    if function.uses_odbc_syntax
        || function.filter.is_some()
        || function.null_treatment.is_some()
        || !function.within_group.is_empty()
        || !matches!(function.parameters, FunctionArguments::None)
    {
        bail!("{name} … OVER (…): FILTER, IGNORE NULLS and other modifiers are not supported");
    }
    let arguments = match &function.args {
        FunctionArguments::None => Vec::new(),
        FunctionArguments::List(list) => {
            if !list.clauses.is_empty() {
                bail!("{name} … OVER (…): argument clauses are not supported");
            }
            if list.duplicate_treatment == Some(DuplicateTreatment::Distinct) {
                bail!("{name}(DISTINCT …) OVER (…) is not supported");
            }
            list.args.iter().collect()
        }
        FunctionArguments::Subquery(_) => bail!("{name} … OVER (…) takes columns, not a subquery"),
    };
    fn argument<'a>(name: &str, argument: &'a FunctionArg) -> Result<&'a Expr> {
        match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => Ok(expression),
            _ => bail!("{name} … OVER (…) takes values, not named arguments or *"),
        }
    }
    let (window_function, column, default) = match name.as_str() {
        "ROW_NUMBER" | "RANK" | "DENSE_RANK" => {
            if !arguments.is_empty() {
                bail!("{name}() takes no arguments");
            }
            let function = match name.as_str() {
                "ROW_NUMBER" => WindowFunction::RowNumber,
                "RANK" => WindowFunction::Rank,
                _ => WindowFunction::DenseRank,
            };
            (function, None, None)
        }
        "LAG" | "LEAD" => {
            let (column, offset, default) = match arguments.as_slice() {
                [column] => (column, None, None),
                [column, offset] => (column, Some(offset), None),
                [column, offset, default] => (column, Some(offset), Some(default)),
                _ => bail!(
                    "{name} takes a column, then optionally an offset and a default, e.g. \
                     {name}(amount, 1, 0)"
                ),
            };
            let offset = match offset {
                Some(offset) => parse_literal(argument(&name, offset)?)
                    .ok()
                    .and_then(|text| text.parse::<usize>().ok())
                    .filter(|offset| *offset <= MAX_WINDOW_OFFSET)
                    .ok_or_else(|| {
                        anyhow!("{name}'s offset is a whole number from 0 to {MAX_WINDOW_OFFSET}")
                    })?,
                None => 1,
            };
            let default = match default
                .map(|default| argument(&name, default))
                .transpose()?
            {
                Some(Expr::Value(literal))
                    if matches!(literal.value, sqlparser::ast::Value::Null) =>
                {
                    None
                }
                Some(default) => Some(parse_literal(default).map_err(|_| {
                    anyhow!("{name}'s default is a number, text or date literal, e.g. 0 or 'none'")
                })?),
                None => None,
            };
            let function = if name == "LAG" {
                WindowFunction::Lag(offset)
            } else {
                WindowFunction::Lead(offset)
            };
            (
                function,
                Some(calcs.column(argument(&name, column)?, true)?),
                default,
            )
        }
        _ => match parquet_reader::aggregate_by_name(&name) {
            Some(
                aggregate @ (AggregateFunction::Count
                | AggregateFunction::Sum
                | AggregateFunction::Avg
                | AggregateFunction::Min
                | AggregateFunction::Max),
            ) => {
                let column = match arguments.as_slice() {
                    [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                        if aggregate == AggregateFunction::Count =>
                    {
                        None
                    }
                    [only] => Some(calcs.column(argument(&name, only)?, true)?),
                    _ => bail!("{name} … OVER (…) takes one column"),
                };
                (WindowFunction::Aggregate(aggregate), column, None)
            }
            Some(_) => bail!(
                "{name} … OVER (…) is not supported; window aggregates are COUNT, SUM, AVG, MIN \
                 and MAX"
            ),
            None => bail!(
                "{name} is not a window function; they are ROW_NUMBER, RANK, DENSE_RANK, LAG, \
                 LEAD, COUNT, SUM, AVG, MIN and MAX"
            ),
        },
    };
    let partition_by = spec
        .partition_by
        .iter()
        .map(|expression| calcs.column(expression, true))
        .collect::<Result<Vec<_>>>()?;
    let order_by = spec
        .order_by
        .iter()
        .map(|expression| {
            if expression.with_fill.is_some() {
                bail!("ORDER BY WITH FILL is not supported");
            }
            Ok((
                calcs.column(&expression.expr, true)?,
                if expression.options.asc == Some(false) {
                    SortDirection::Descending
                } else {
                    SortDirection::Ascending
                },
                if expression.options.nulls_first == Some(true) {
                    NullOrder::First
                } else {
                    NullOrder::Last
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    if partition_by.len() + order_by.len() > MAX_SORT_KEYS {
        bail!(
            "OVER (…) sorts by at most {MAX_SORT_KEYS} columns, PARTITION BY and ORDER BY together"
        );
    }
    let whole = if order_by.is_empty() {
        WindowFrame::Partition
    } else {
        WindowFrame::Peers
    };
    let frame = match &spec.window_frame {
        None => whole,
        Some(frame) => {
            let end = frame
                .end_bound
                .as_ref()
                .unwrap_or(&WindowFrameBound::CurrentRow);
            match (frame.units, &frame.start_bound, end) {
                (_, WindowFrameBound::Preceding(None), WindowFrameBound::Following(None)) => {
                    WindowFrame::Partition
                }
                (
                    WindowFrameUnits::Range,
                    WindowFrameBound::Preceding(None),
                    WindowFrameBound::CurrentRow,
                ) => whole,
                (
                    WindowFrameUnits::Rows,
                    WindowFrameBound::Preceding(None),
                    WindowFrameBound::CurrentRow,
                ) => WindowFrame::Rows,
                (
                    WindowFrameUnits::Rows,
                    WindowFrameBound::CurrentRow,
                    WindowFrameBound::CurrentRow,
                ) => WindowFrame::Preceding(0),
                (
                    WindowFrameUnits::Rows,
                    WindowFrameBound::Preceding(Some(rows)),
                    WindowFrameBound::CurrentRow,
                ) => WindowFrame::Preceding(
                    parse_literal(rows)
                        .ok()
                        .and_then(|text| text.parse::<usize>().ok())
                        .filter(|rows| *rows <= MAX_WINDOW_OFFSET)
                        .ok_or_else(|| {
                            anyhow!(
                                "ROWS BETWEEN n PRECEDING takes a whole number from 0 to \
                                 {MAX_WINDOW_OFFSET}"
                            )
                        })?,
                ),
                _ => bail!(
                    "this window frame is not supported; use ROWS BETWEEN UNBOUNDED PRECEDING \
                     AND CURRENT ROW, ROWS BETWEEN n PRECEDING AND CURRENT ROW, or none"
                ),
            }
        }
    };
    let window = SqlWindow {
        function: window_function,
        column,
        default,
        frame,
        partition_by,
        order_by,
    };
    let index = match windows.iter().position(|other| *other == window) {
        Some(index) => index,
        None => {
            if windows.len() >= MAX_WINDOWS {
                bail!("a query uses at most {MAX_WINDOWS} window functions");
            }
            windows.push(window);
            windows.len() - 1
        }
    };
    Ok(SqlColumn::new(format!("{WIN_PREFIX}{index}")))
}

/// A quantile's fraction: a number literal from 0 to 1.
fn quantile_fraction(expression: &Expr) -> Result<f64> {
    let text = match expression {
        Expr::Value(value) => match &value.value {
            sqlparser::ast::Value::Number(text, _) => text.clone(),
            _ => String::new(),
        },
        _ => String::new(),
    };
    text.parse::<f64>()
        .ok()
        .filter(|fraction| (0.0..=1.0).contains(fraction))
        .ok_or_else(|| anyhow!("a quantile's fraction is a number from 0 to 1, such as 0.5"))
}

fn comparison_op(op: &BinaryOperator) -> Result<FilterOp> {
    Ok(match op {
        BinaryOperator::Eq => FilterOp::Eq,
        BinaryOperator::NotEq => FilterOp::Ne,
        BinaryOperator::Gt => FilterOp::Gt,
        BinaryOperator::GtEq => FilterOp::Ge,
        BinaryOperator::Lt => FilterOp::Lt,
        BinaryOperator::LtEq => FilterOp::Le,
        _ => bail!("WHERE supports =, !=, >, >=, <, <=, IN, BETWEEN, LIKE and IS NULL"),
    })
}

fn parse_predicate(expression: &Expr, depth: usize, calcs: &mut SqlCalcs) -> Result<SqlPredicate> {
    match expression {
        Expr::Nested(inner) => parse_predicate(inner, depth, calcs),
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::And | BinaryOperator::Or),
            right,
        } => {
            let parts = vec![
                parse_predicate(left, depth, calcs)?,
                parse_predicate(right, depth, calcs)?,
            ];
            Ok(if *op == BinaryOperator::And {
                SqlPredicate::And(parts)
            } else {
                SqlPredicate::Or(parts)
            })
        }
        Expr::BinaryOp { left, op, right } => match right.as_ref() {
            Expr::Subquery(query) => Ok(SqlPredicate::CompareSubquery {
                column: calcs.column(left, true)?,
                op: comparison_op(op)?,
                query: Box::new(SqlAst::from_query(query, depth + 1)?),
            }),
            right => match parse_literal(right) {
                Ok(value) => Ok(SqlPredicate::compare(
                    calcs.column(left, true)?,
                    comparison_op(op)?,
                    value,
                )),
                // Two columns or calculations (`a > b`): the test itself is
                // calculated, and must be true.
                Err(_) => Ok(SqlPredicate::compare(
                    calcs.column(expression, true)?,
                    FilterOp::Eq,
                    "true",
                )),
            },
        },
        Expr::InSubquery {
            expr,
            subquery,
            negated,
        } => Ok(SqlPredicate::InSubquery {
            column: calcs.column(expr, true)?,
            query: Box::new(SqlAst::from_query(subquery, depth + 1)?),
            negated: *negated,
        }),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let column = calcs.column(expr, true)?;
            let op = if *negated { FilterOp::Ne } else { FilterOp::Eq };
            let mut tests = list
                .iter()
                .map(|value| {
                    Ok(SqlPredicate::compare(
                        column.clone(),
                        op.clone(),
                        parse_literal(value)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(match (tests.len(), negated) {
                (0, _) => bail!("IN needs at least one value"),
                (1, _) => tests.remove(0),
                // `NOT IN (a, b)` is `!= a AND != b`; `IN (a, b)` is `= a OR = b`.
                (_, true) => SqlPredicate::And(tests),
                (_, false) => SqlPredicate::Or(tests),
            })
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let column = calcs.column(expr, true)?;
            let (low, high) = (parse_literal(low)?, parse_literal(high)?);
            Ok(if *negated {
                SqlPredicate::Or(vec![
                    SqlPredicate::compare(column.clone(), FilterOp::Lt, low),
                    SqlPredicate::compare(column, FilterOp::Gt, high),
                ])
            } else {
                SqlPredicate::And(vec![
                    SqlPredicate::compare(column.clone(), FilterOp::Ge, low),
                    SqlPredicate::compare(column, FilterOp::Le, high),
                ])
            })
        }
        Expr::IsNull(expr) => Ok(SqlPredicate::compare(
            calcs.column(expr, true)?,
            FilterOp::IsNull,
            "",
        )),
        Expr::IsNotNull(expr) => Ok(SqlPredicate::compare(
            calcs.column(expr, true)?,
            FilterOp::IsNotNull,
            "",
        )),
        Expr::Like {
            negated,
            any,
            expr,
            pattern,
            escape_char,
        } => {
            if *any {
                bail!("LIKE ANY is not supported");
            }
            if escape_char.is_some() {
                bail!("LIKE ... ESCAPE is not supported");
            }
            let column = calcs.column(expr, true)?;
            let pattern = parse_literal(pattern)?;
            // `LIKE '%text%'` stays the plain contains test it has always been.
            let contained = pattern
                .strip_prefix('%')
                .and_then(|value| value.strip_suffix('%'))
                .filter(|value| !value.contains('%') && !value.contains('_'));
            Ok(match (contained, negated) {
                (Some(value), false) => SqlPredicate::compare(column, FilterOp::Contains, value),
                (_, false) => SqlPredicate::compare(column, FilterOp::Like, pattern),
                (_, true) => SqlPredicate::compare(column, FilterOp::NotLike, pattern),
            })
        }
        Expr::Exists { .. } => bail!("EXISTS is not supported; use IN (SELECT …)"),
        // `NOT (…)` is calculated, and must be true.
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            ..
        } => Ok(SqlPredicate::compare(
            calcs.column(expression, true)?,
            FilterOp::Eq,
            "true",
        )),
        _ => {
            bail!("WHERE supports comparisons, IN, BETWEEN, LIKE and IS NULL, joined by AND and OR")
        }
    }
}

/// `HAVING`: comparisons, `IN`, `BETWEEN` and `IS [NOT] NULL` on result
/// columns (GROUP BY columns, aggregates, aliases), joined by `AND` and `OR`.
fn parse_having(expression: &Expr, calcs: &mut SqlCalcs) -> Result<SqlHaving> {
    match expression {
        Expr::Nested(inner) => parse_having(inner, calcs),
        Expr::BinaryOp {
            left,
            op: op @ (BinaryOperator::And | BinaryOperator::Or),
            right,
        } => {
            let parts = vec![parse_having(left, calcs)?, parse_having(right, calcs)?];
            Ok(if *op == BinaryOperator::And {
                SqlHaving::And(parts)
            } else {
                SqlHaving::Or(parts)
            })
        }
        Expr::BinaryOp { left, op, right } => Ok(SqlHaving::compare(
            parse_target(left, "HAVING", calcs)?,
            comparison_op(op)?,
            parse_literal(right)?,
        )),
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let target = parse_target(expr, "HAVING", calcs)?;
            let op = if *negated { FilterOp::Ne } else { FilterOp::Eq };
            let mut tests = list
                .iter()
                .map(|value| {
                    Ok(SqlHaving::compare(
                        target.clone(),
                        op.clone(),
                        parse_literal(value)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(match (tests.len(), negated) {
                (0, _) => bail!("IN needs at least one value"),
                (1, _) => tests.remove(0),
                (_, true) => SqlHaving::And(tests),
                (_, false) => SqlHaving::Or(tests),
            })
        }
        Expr::Between {
            expr,
            negated,
            low,
            high,
        } => {
            let target = parse_target(expr, "HAVING", calcs)?;
            let (low, high) = (parse_literal(low)?, parse_literal(high)?);
            Ok(if *negated {
                SqlHaving::Or(vec![
                    SqlHaving::compare(target.clone(), FilterOp::Lt, low),
                    SqlHaving::compare(target, FilterOp::Gt, high),
                ])
            } else {
                SqlHaving::And(vec![
                    SqlHaving::compare(target.clone(), FilterOp::Ge, low),
                    SqlHaving::compare(target, FilterOp::Le, high),
                ])
            })
        }
        Expr::IsNull(expr) => Ok(SqlHaving::compare(
            parse_target(expr, "HAVING", calcs)?,
            FilterOp::IsNull,
            "",
        )),
        Expr::IsNotNull(expr) => Ok(SqlHaving::compare(
            parse_target(expr, "HAVING", calcs)?,
            FilterOp::IsNotNull,
            "",
        )),
        _ => bail!(
            "HAVING supports comparisons, IN, BETWEEN and IS NULL on result columns, joined by AND and OR"
        ),
    }
}

/// A column and the struct fields read below it: `a.b` is the column `b` of
/// table `a` when the query reads a table named `a`, else the field `b` of
/// the column `a`; `t.a.b` is the field `b` of `t.a`.
pub(crate) fn parse_path(expression: &Expr) -> Result<(SqlColumn, Vec<String>)> {
    match expression {
        Expr::Identifier(identifier) => Ok((SqlColumn::new(identifier.value.clone()), Vec::new())),
        Expr::CompoundIdentifier(parts) => {
            let names = parts.iter().map(|part| part.value.clone());
            match parts.as_slice() {
                [table, column, ..] if is_table(&table.value) => Ok((
                    SqlColumn::qualified(table.value.clone(), column.value.clone()),
                    names.skip(2).collect(),
                )),
                [column, ..] => Ok((
                    SqlColumn::new(column.value.clone()),
                    names.skip(1).collect(),
                )),
                [] => bail!("expected a column name"),
            }
        }
        // `payload.user`: sqlparser reads a dotted name that ends in a word
        // such as USER as a function written without brackets.
        Expr::Function(function) if is_bare_name(function) => {
            let parts = function
                .name
                .0
                .iter()
                .map(|part| {
                    part.as_ident()
                        .cloned()
                        .ok_or_else(|| anyhow!("{} is not a column name", function.name))
                })
                .collect::<Result<Vec<_>>>()?;
            parse_path(&Expr::CompoundIdentifier(parts))
        }
        _ => bail!("expected a column name"),
    }
}

/// Whether a "function" is a dotted name without brackets (`payload.user`),
/// which [`parse_path`] reads as a column and its fields.
pub(crate) fn is_bare_name(function: &sqlparser::ast::Function) -> bool {
    matches!(function.args, FunctionArguments::None)
        && function.over.is_none()
        && function.filter.is_none()
        && function.within_group.is_empty()
        && function.name.0.len() >= 2
}

pub(crate) fn parse_column(expression: &Expr) -> Result<SqlColumn> {
    match expression {
        Expr::Identifier(identifier) => Ok(SqlColumn::new(identifier.value.clone())),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [table, column] => Ok(SqlColumn::qualified(
                table.value.clone(),
                column.value.clone(),
            )),
            _ => bail!("a column is written name or table.name; ON can't use a struct's field"),
        },
        _ => bail!("expected a column name"),
    }
}

fn parse_literal(expression: &Expr) -> Result<String> {
    match expression {
        Expr::Value(_) => Ok(unquote_sql_literal(&expression.to_string())),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => Ok(format!("-{}", parse_literal(expr)?)),
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => parse_literal(expr),
        _ => bail!("the right side of WHERE must be a string, number, or boolean literal"),
    }
}

fn unquote_sql_literal(value: &str) -> String {
    value
        .strip_prefix('\'')
        .and_then(|value| value.strip_suffix('\''))
        .map(|value| value.replace("''", "'"))
        .unwrap_or_else(|| value.to_owned())
}

fn parse_limit(limit: Option<&sqlparser::ast::LimitClause>) -> Result<Option<usize>> {
    let Some(limit) = limit else {
        return Ok(None);
    };
    let rendered = limit.to_string();
    let rendered = rendered.trim();
    let value = rendered
        .strip_prefix("LIMIT ")
        .or_else(|| rendered.strip_prefix("LIMIT"))
        .ok_or_else(|| {
            anyhow::anyhow!("only LIMIT <non-negative integer> is supported: {rendered}")
        })?
        .trim()
        .parse::<usize>()
        .context("LIMIT must be a non-negative integer")?;
    Ok(Some(value))
}

impl SqlAst {
    /// Parses one `SELECT` statement.
    pub fn parse(sql: &str) -> Result<Self> {
        let dialect = GenericDialect {};
        let mut statements = Parser::parse_sql(&dialect, sql).context("parse SQL")?;
        if statements.len() != 1 {
            bail!("SQL input must contain exactly one statement");
        }
        let Some(Statement::Query(query)) = statements.pop() else {
            bail!("only SELECT queries are supported");
        };
        Self::from_query(&query, 0)
    }

    pub(super) fn from_query(query: &Query, depth: usize) -> Result<Self> {
        if depth > MAX_SUBQUERY_DEPTH {
            bail!("subqueries nest at most {MAX_SUBQUERY_DEPTH} deep");
        }
        // `WITH name AS (…)`: each name is a subquery, written where it is used.
        let mut named: Vec<(String, SqlAst)> = Vec::new();
        if let Some(with) = &query.with {
            if with.recursive {
                bail!("WITH RECURSIVE is not supported");
            }
            if with.cte_tables.len() > MAX_WITH_NAMES {
                bail!("WITH defines at most {MAX_WITH_NAMES} names");
            }
            for table in &with.cte_tables {
                if !table.alias.columns.is_empty() {
                    bail!("WITH name(columns) is not supported; name the columns with AS inside");
                }
                let name = table.alias.name.value.clone();
                if named
                    .iter()
                    .any(|(earlier, _)| earlier.eq_ignore_ascii_case(&name))
                {
                    bail!("WITH defines {name} twice");
                }
                let mut definition = Self::from_query(&table.query, depth + 1)?;
                // A name can use the names defined before it.
                definition.inline_named(&named);
                named.push((name, definition));
            }
        }
        let mut ast = Self::from_query_body(query, depth)?;
        ast.inline_named(&named);
        Ok(ast)
    }

    /// Puts each `WITH` definition in place of the tables named after it.
    fn inline_named(&mut self, named: &[(String, SqlAst)]) {
        if named.is_empty() {
            return;
        }
        let relations = std::iter::once(&mut self.from.first)
            .chain(self.from.joins.iter_mut().map(|join| &mut join.relation));
        for relation in relations {
            match &mut relation.table {
                SqlTable::Named(name) => {
                    if let Some((found, definition)) = named
                        .iter()
                        .find(|(defined, _)| defined.eq_ignore_ascii_case(name))
                    {
                        if relation.alias.is_none() {
                            relation.alias = Some(found.clone());
                        }
                        relation.table = SqlTable::Subquery(Box::new(definition.clone()));
                    }
                }
                SqlTable::Subquery(query) => query.inline_named(named),
                SqlTable::Union { parts, .. } => {
                    for part in parts {
                        part.inline_named(named);
                    }
                }
            }
        }
        fn in_predicate(predicate: &mut SqlPredicate, named: &[(String, SqlAst)]) {
            match predicate {
                SqlPredicate::Compare { .. } => {}
                SqlPredicate::InSubquery { query, .. }
                | SqlPredicate::CompareSubquery { query, .. } => query.inline_named(named),
                SqlPredicate::And(parts) | SqlPredicate::Or(parts) => {
                    for part in parts {
                        in_predicate(part, named);
                    }
                }
            }
        }
        if let Some(predicate) = &mut self.predicate {
            in_predicate(predicate, named);
        }
    }

    /// The query without its `WITH`: one SELECT, or a `UNION` of them.
    pub(super) fn from_query_body(query: &Query, depth: usize) -> Result<Self> {
        if query.fetch.is_some() {
            bail!("FETCH is not supported; use LIMIT");
        }
        if !query.locks.is_empty() || query.for_clause.is_some() || !query.pipe_operators.is_empty()
        {
            bail!("locking and pipe clauses are not supported");
        }

        let _scope = TableScope::enter(match query.body.as_ref() {
            SetExpr::Select(select) => table_names(&select.from),
            _ => Vec::new(),
        });
        let limit = parse_limit(query.limit_clause.as_ref())?;
        let mut calcs = SqlCalcs::default();
        let sort = parse_order_by(query.order_by.as_ref(), &mut calcs)?;
        let select = match query.body.as_ref() {
            SetExpr::Select(select) => select,
            // `(SELECT …) ORDER BY …`: the brackets change nothing.
            SetExpr::Query(inner) if query.order_by.is_none() && limit.is_none() => {
                return Self::from_query(inner, depth);
            }
            SetExpr::SetOperation { .. } => {
                let mut parts = Vec::new();
                let mut kinds = Vec::new();
                union_parts(query.body.as_ref(), depth, &mut parts, &mut kinds)?;
                let all = kinds.iter().all(|all| *all);
                if !all && kinds.iter().any(|all| *all) {
                    bail!(
                        "a query mixes UNION and UNION ALL; use one of them, or put brackets \
                         around a part"
                    );
                }
                if parts.len() > MAX_UNION_PARTS {
                    bail!("UNION joins at most {MAX_UNION_PARTS} queries");
                }
                // The union is read like a table: `SELECT * FROM (… UNION …)`,
                // with the query's ORDER BY and LIMIT.
                return Ok(Self {
                    from: SqlFrom {
                        first: SqlRelation {
                            table: SqlTable::Union { parts, all },
                            alias: Some("union".to_owned()),
                        },
                        joins: Vec::new(),
                    },
                    projection: SqlProjection::All,
                    aliases: Vec::new(),
                    labels: Vec::new(),
                    calcs,
                    windows: Vec::new(),
                    predicate: None,
                    having: None,
                    sort,
                    limit,
                });
            }
            _ => bail!("only SELECT, UNION and UNION ALL are supported"),
        };
        reject_select_clauses(select)?;
        let distinct = match &select.distinct {
            None | Some(Distinct::All) => false,
            Some(Distinct::Distinct) => true,
            Some(Distinct::On(_)) => bail!("DISTINCT ON is not supported; use SELECT DISTINCT"),
        };
        let mut windows = Vec::new();
        let (projection, aliases, labels) = parse_projection(
            &select.projection,
            &select.group_by,
            distinct,
            &mut calcs,
            &mut windows,
        )?;
        let predicate = select
            .selection
            .as_ref()
            .map(|selection| parse_predicate(selection, depth, &mut calcs))
            .transpose()?;
        let having = select
            .having
            .as_ref()
            .map(|having| parse_having(having, &mut calcs))
            .transpose()?;
        Ok(Self {
            from: parse_from(&select.from, depth)?,
            projection,
            aliases,
            labels,
            calcs,
            windows,
            predicate,
            having,
            sort,
            limit,
        })
    }
}
