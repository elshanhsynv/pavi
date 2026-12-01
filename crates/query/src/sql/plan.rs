//! Planning: an [`SqlAst`] into a [`LogicalPlan`], resolving tables,
//! columns, joins, unions, subqueries and window steps.

use super::*;

/// A table or subquery the query reads, while it is being planned.
struct Relation {
    alias: String,
    schema: SchemaRef,
    source: RelationSource,
    /// On the optional side of a LEFT JOIN.
    optional: bool,
}

enum RelationSource {
    /// A table, and the filter it is read through ([`Tables::filtered`]).
    Table(Arc<ParquetSource>, Option<FilterExpr>),
    Query(LogicalPlan),
}

impl Relation {
    fn plan(relation: &SqlRelation, tables: &Tables, optional: bool) -> Result<Self> {
        let (alias, schema, source) = match &relation.table {
            SqlTable::Named(name) => {
                let source = tables.get(name)?;
                (
                    relation.alias.clone().unwrap_or_else(|| name.clone()),
                    source.schema(),
                    RelationSource::Table(source, tables.filter(name)),
                )
            }
            SqlTable::Subquery(query) => {
                let plan = query.to_logical_plan_with(tables)?;
                (
                    relation
                        .alias
                        .clone()
                        .unwrap_or_else(|| "subquery".to_owned()),
                    Planner::validate(&plan)?,
                    RelationSource::Query(plan),
                )
            }
            SqlTable::Union { parts, all } => {
                let plan = union_relation(parts, *all, tables)?;
                (
                    relation.alias.clone().unwrap_or_else(|| "union".to_owned()),
                    Planner::validate(&plan)?,
                    RelationSource::Query(plan),
                )
            }
        };
        Ok(Self {
            alias,
            schema,
            source,
            optional,
        })
    }

    fn prep(&self, columns: Vec<usize>) -> Prep {
        match &self.source {
            RelationSource::Table(source, filter) => Prep::Table {
                source: Arc::clone(source),
                filter: filter.clone(),
                columns,
            },
            RelationSource::Query(plan) => Prep::Query {
                plan: plan.clone(),
                columns,
            },
        }
    }
}

/// The parts of `a UNION b UNION c`, left to right, and whether each `UNION`
/// is `ALL`.
pub(super) fn union_parts(
    body: &SetExpr,
    depth: usize,
    parts: &mut Vec<SqlAst>,
    kinds: &mut Vec<bool>,
) -> Result<()> {
    match body {
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            if *op != sqlparser::ast::SetOperator::Union {
                bail!("{op} is not supported; UNION and UNION ALL are");
            }
            let all = match set_quantifier {
                sqlparser::ast::SetQuantifier::All => true,
                sqlparser::ast::SetQuantifier::None | sqlparser::ast::SetQuantifier::Distinct => {
                    false
                }
                other => bail!("UNION {other} is not supported; use UNION or UNION ALL"),
            };
            union_parts(left, depth, parts, kinds)?;
            kinds.push(all);
            union_parts(right, depth, parts, kinds)
        }
        SetExpr::Select(select) => {
            let query = Query {
                with: None,
                body: Box::new(SetExpr::Select(select.clone())),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: Vec::new(),
                for_clause: None,
                settings: None,
                format_clause: None,
                pipe_operators: Vec::new(),
            };
            parts.push(SqlAst::from_query_body(&query, depth + 1)?);
            Ok(())
        }
        // `(SELECT … ORDER BY … LIMIT 3) UNION …`: a bracketed part is its own query.
        SetExpr::Query(query) => {
            parts.push(SqlAst::from_query(query, depth + 1)?);
            Ok(())
        }
        _ => bail!("each side of UNION is a SELECT"),
    }
}

/// The rows of a UNION's parts as one prepared table (ADR 0023): the parts'
/// column counts must match; each column takes a type that holds every
/// part's values (`types::common_type`) and the first part's name.
fn union_relation(parts: &[SqlAst], all: bool, tables: &Tables) -> Result<LogicalPlan> {
    let plans = parts
        .iter()
        .map(|part| part.to_logical_plan_with(tables))
        .collect::<Result<Vec<_>>>()?;
    let schemas = plans
        .iter()
        .map(Planner::validate)
        .collect::<Result<Vec<_>>>()?;
    let first = schemas
        .first()
        .ok_or_else(|| anyhow!("UNION needs at least two queries"))?;
    let mut fields = first
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect::<Vec<_>>();
    for (index, schema) in schemas.iter().enumerate().skip(1) {
        if schema.fields().len() != fields.len() {
            bail!(
                "the queries of a UNION select the same number of columns; the first selects \
                 {} and query {} selects {}",
                fields.len(),
                index + 1,
                schema.fields().len()
            );
        }
        for (position, (field, other)) in fields.iter_mut().zip(schema.fields()).enumerate() {
            let common = parquet_reader::types::common_type(field.data_type(), other.data_type())
                .ok_or_else(|| {
                anyhow!(
                    "column {} of the UNION is {} in one query and {} in another, and no \
                         type holds both",
                    position + 1,
                    field.data_type(),
                    other.data_type()
                )
            })?;
            *field = field.clone().with_data_type(common);
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let columns = (0..schema.fields().len()).collect::<Vec<_>>();
    let plan = LogicalPlan::Prepared(crate::logical::Prepared {
        prep: Arc::new(Prep::Union {
            plans,
            schema: Arc::clone(&schema),
            columns: columns.clone(),
        }),
        schema,
    });
    if all {
        return Ok(plan);
    }
    // Each distinct row once: grouped by every column, as SELECT DISTINCT is.
    if columns.len() > MAX_GROUP_COLUMNS {
        bail!(
            "UNION removes repeated rows by comparing at most {MAX_GROUP_COLUMNS} columns; \
             this one has {}; use UNION ALL to keep every row",
            columns.len()
        );
    }
    plan.aggregate_grouped(columns, Vec::new())
}

/// The relation and column a name refers to.
fn find_column(relations: &[Relation], column: &SqlColumn) -> Result<(usize, usize)> {
    let lookup = |relation: &Relation| -> Option<usize> {
        let fields = relation.schema.fields();
        fields
            .iter()
            .position(|field| field.name() == &column.name)
            .or_else(|| {
                let mut matches = fields
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| field.name().eq_ignore_ascii_case(&column.name));
                let first = matches.next().map(|(index, _)| index);
                if matches.next().is_some() {
                    None
                } else {
                    first
                }
            })
    };
    if let Some(table) = &column.table {
        let (index, relation) = relations
            .iter()
            .enumerate()
            .find(|(_, relation)| relation.alias.eq_ignore_ascii_case(table))
            .ok_or_else(|| anyhow!("unknown table {table} in {column}"))?;
        let found = lookup(relation).ok_or_else(|| anyhow!("unknown SQL column '{column}'"))?;
        return Ok((index, found));
    }
    let matches = relations
        .iter()
        .enumerate()
        .filter_map(|(index, relation)| lookup(relation).map(|found| (index, found)))
        .collect::<Vec<_>>();
    match matches.as_slice() {
        [found] => Ok(*found),
        [] => bail!("unknown SQL column '{column}'"),
        _ => bail!(
            "column {column} is in more than one table; write {}.{column}",
            relations[matches[0].0].alias
        ),
    }
}

/// Applies `WHERE` tests to `prep`: comparisons as a filter, `IN (SELECT …)`
/// as semi joins and `NOT IN` as anti joins. `resolve` maps a column to one of
/// `prep`'s columns, whose schema is `schema`.
fn apply_where(
    mut prep: Prep,
    conjuncts: &[&SqlPredicate],
    tables: &Tables,
    resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
    schema: &Schema,
) -> Result<Prep> {
    let mut filters = Vec::new();
    for conjunct in conjuncts {
        if let SqlPredicate::InSubquery {
            column,
            query,
            negated,
        } = conjunct
        {
            let plan = query.to_logical_plan_with(tables)?;
            let inner = Planner::validate(&plan)?;
            let [inner_field] = inner.fields().as_ref() else {
                bail!("IN (SELECT …) must select exactly one column");
            };
            let key = resolve(column)?;
            check_join_key_types(schema.field(key), inner_field)?;
            let names = schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            prep = Prep::Join {
                left: Box::new(prep),
                right: Box::new(Prep::Query {
                    plan,
                    columns: vec![0],
                }),
                kind: if *negated {
                    JoinKind::Anti
                } else {
                    JoinKind::Semi
                },
                left_keys: vec![key],
                right_keys: vec![0],
                names,
            };
        } else {
            filters.push(conjunct.to_prep_filter(tables, resolve)?);
        }
    }
    if filters.is_empty() {
        return Ok(prep);
    }
    let filter = if filters.len() == 1 {
        filters.remove(0)
    } else {
        PrepFilter::And(filters)
    };
    filter.validate(schema)?;
    Ok(Prep::Filter {
        input: Box::new(prep),
        filter,
    })
}

fn resolve_column(source: &ParquetSource, name: &str) -> Result<usize> {
    let schema = source.schema();
    if let Some(index) = schema
        .fields()
        .iter()
        .position(|field| field.name() == name)
    {
        return Ok(index);
    }
    let mut matches = schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| field.name().eq_ignore_ascii_case(name).then_some(index));
    let Some(index) = matches.next() else {
        bail!("unknown SQL column '{name}'");
    };
    if matches.next().is_some() {
        bail!("SQL column '{name}' is ambiguous when matched case-insensitively");
    }
    Ok(index)
}

impl SqlAst {
    /// Whether the query's calculations must be made before its rows are
    /// filtered, grouped or sorted, so it runs on prepared rows (ADR 0013).
    /// Calculations only in a plain SELECT list are made on the way out.
    fn calculates_first(&self) -> bool {
        // Window functions are made on prepared rows, with every calculation.
        if !self.windows.is_empty() {
            return true;
        }
        if self.calcs.is_empty() {
            return false;
        }
        if self.calcs.outside_select() || matches!(self.projection, SqlProjection::Aggregates(_)) {
            return true;
        }
        // ORDER BY a calculated SELECT item, by its alias or position.
        let SqlProjection::Columns(columns) = &self.projection else {
            return false;
        };
        let item = |position: usize| {
            columns
                .get(position)
                .is_some_and(|column| self.calcs.position(column).is_some())
        };
        self.sort.iter().any(|key| match &key.target {
            SqlTarget::Column(column) => self.alias_position(column).is_some_and(item),
            SqlTarget::Position(position) => item(position.saturating_sub(1)),
            SqlTarget::Aggregate(_) => false,
        })
    }

    /// The name each result column is shown with: its alias, else the SQL
    /// text of a calculation; `None` keeps the column's own name.
    fn result_names(&self) -> Vec<Option<String>> {
        self.aliases
            .iter()
            .zip(self.labels.iter().chain(std::iter::repeat(&None)))
            .map(|(alias, label)| alias.clone().or_else(|| label.clone()))
            .collect()
    }

    /// Plans the query against `source` as the only table, `dataset`.
    pub fn to_logical_plan(&self, source: Arc<ParquetSource>) -> Result<LogicalPlan> {
        self.to_logical_plan_with(&Tables::new(source))
    }

    /// Resolves names against `tables` and plans the query. A query that joins
    /// tables or uses subqueries gets a prepared plan (ADR 0009); the rest read
    /// their table directly, as before.
    pub fn to_logical_plan_with(&self, tables: &Tables) -> Result<LogicalPlan> {
        if self.from.joins.is_empty()
            && let SqlTable::Union { parts, all } = &self.from.first.table
        {
            return self.union_plan(parts, *all, tables);
        }
        let direct = self.from.joins.is_empty()
            && matches!(self.from.first.table, SqlTable::Named(_))
            && !self
                .predicate
                .as_ref()
                .is_some_and(SqlPredicate::has_subquery)
            && !self.calculates_first()
            && self.windows.is_empty();
        let plan = if direct {
            self.direct_plan(tables)?
        } else {
            self.prepared_plan(tables)?
        };
        Planner::validate(&plan).context("validate SQL query")?;
        Ok(plan)
    }

    /// Plans `SELECT * FROM (… UNION …)`: the parts' rows into one prepared
    /// table, with column types that hold every part's values; without ALL,
    /// grouped by every column so each row comes once.
    fn union_plan(&self, parts: &[SqlAst], all: bool, tables: &Tables) -> Result<LogicalPlan> {
        let plan = union_relation(parts, all, tables)?;
        let schema = Planner::validate(&plan)?;
        // ORDER BY the union's columns, by name or position.
        let mut keys = Vec::new();
        for key in &self.sort {
            let column = match &key.target {
                SqlTarget::Position(position) => position
                    .checked_sub(1)
                    .filter(|index| *index < schema.fields().len()),
                SqlTarget::Column(column) if column.table.is_none() => schema
                    .fields()
                    .iter()
                    .position(|field| field.name().eq_ignore_ascii_case(&column.name)),
                _ => None,
            }
            .ok_or_else(|| {
                anyhow!("ORDER BY of a UNION names one of its columns, by name or position")
            })?;
            keys.push(SortSpec::new(column, key.direction, key.nulls));
        }
        let mut plan = plan;
        if !keys.is_empty() {
            // A UNION without ALL is grouped: its one result batch is sorted.
            plan = if all {
                plan.sort_by(keys)
            } else {
                plan.output(crate::logical::Output {
                    sort: keys,
                    ..crate::logical::Output::default()
                })
            };
        }
        if let Some(limit) = self.limit {
            plan = plan.limit(limit);
        }
        Planner::validate(&plan).context("validate SQL query")?;
        Ok(plan)
    }

    fn direct_plan(&self, tables: &Tables) -> Result<LogicalPlan> {
        let SqlTable::Named(name) = &self.from.first.table else {
            bail!("expected a table");
        };
        let source = tables.get(name)?;
        let alias = self.from.first.alias.as_deref().unwrap_or(name);
        let resolve = |column: &SqlColumn| -> Result<usize> {
            if let Some(table) = &column.table
                && !table.eq_ignore_ascii_case(alias)
                && !table.eq_ignore_ascii_case(name)
            {
                bail!("unknown table {table} in {column}");
            }
            resolve_column(&source, &column.name)
        };
        let predicate = self
            .predicate
            .as_ref()
            .map(|predicate| predicate.to_filter(&source, &resolve))
            .transpose()?;
        let filter = match (tables.filter(name), predicate) {
            (Some(table), Some(predicate)) => Some(table.and(predicate)),
            (table, predicate) => table.or(predicate),
        }
        .map(Filter::new);
        self.shape(
            LogicalPlan::scan(Arc::clone(&source)),
            filter,
            &resolve,
            None,
        )
    }

    /// Adds the filter, projection, aggregate, sort and limit above `plan`;
    /// `resolve` maps a column to the input's column. `all` is how many input
    /// columns `SELECT *` shows, when the input has hidden calculations after
    /// them.
    fn shape(
        &self,
        mut plan: LogicalPlan,
        filter: Option<Filter>,
        resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
        all: Option<usize>,
    ) -> Result<LogicalPlan> {
        // Calculations in a plain SELECT list of a direct query are made on
        // the way out, over the columns they read (ADR 0013).
        let mut computed = None;
        let (projection, aggregate) = match &self.projection {
            SqlProjection::All => (all.map(|count| (0..count).collect()), None),
            SqlProjection::Columns(columns)
                if !self.calcs.is_empty() && !self.calculates_first() =>
            {
                let items = columns
                    .iter()
                    .map(|column| match self.calcs.position(column) {
                        Some(index) => self
                            .calcs
                            .items
                            .get(index)
                            .map(|item| item.expr.clone())
                            .ok_or_else(|| anyhow!("calculation {index} is missing")),
                        None => Ok(calc::Expr::Column(column.clone())),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut inputs = Vec::new();
                for item in &items {
                    let mut read = Vec::new();
                    item.columns(&mut read);
                    for column in read {
                        let index = resolve(column)?;
                        if !inputs.contains(&index) {
                            inputs.push(index);
                        }
                    }
                }
                let position = |column: &SqlColumn| -> Result<usize> {
                    let index = resolve(column)?;
                    inputs
                        .iter()
                        .position(|input| *input == index)
                        .ok_or_else(|| anyhow!("column {column} was not read"))
                };
                computed = Some(
                    items
                        .iter()
                        .map(|item| item.map_columns(&position))
                        .collect::<Result<Vec<_>>>()?,
                );
                (Some(inputs), None)
            }
            SqlProjection::Columns(columns) => (
                Some(columns.iter().map(resolve).collect::<Result<Vec<_>>>()?),
                None,
            ),
            SqlProjection::Aggregates(aggregate) => {
                let expressions = aggregate
                    .expressions
                    .iter()
                    .map(|expression| {
                        let column = expression.column.as_ref().map(resolve).transpose()?;
                        Ok(match (expression.function, column) {
                            (AggregateFunction::Count, None) => AggregateExpr::count_all(),
                            (function, Some(column)) => AggregateExpr::of(function, column),
                            (_, None) => bail!("only COUNT may use *"),
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let group_by = aggregate
                    .group_by
                    .iter()
                    .map(resolve)
                    .collect::<Result<Vec<_>>>()?;
                (None, Some((group_by, expressions)))
            }
        };
        // ORDER BY and HAVING: on an aggregate they name its result columns
        // (an output step); otherwise ORDER BY sorts the input's columns.
        let mut output_sort = Vec::new();
        let mut having = None;
        let mut sort = Vec::new();
        if let SqlProjection::Aggregates(aggregate) = &self.projection {
            // The result's columns, when SELECT doesn't list them as the
            // aggregate makes them (GROUP BY columns, then aggregates): made
            // from its one result batch (ADR 0013).
            let groups = aggregate.group_by.len();
            let natural = aggregate.items.len() == groups + aggregate.expressions.len()
                && aggregate
                    .items
                    .iter()
                    .enumerate()
                    .all(|(index, item)| match item {
                        SqlItem::Group(group) => *group == index,
                        SqlItem::Aggregate(expression) => groups + expression == index,
                        SqlItem::Calc(_) => false,
                    });
            if !natural {
                let on_result = |column: &SqlColumn| -> Result<usize> {
                    match aggregate_result(column) {
                        Some(index) => Ok(groups + index),
                        None => aggregate
                            .group_by
                            .iter()
                            .position(|group| group.same(column))
                            .ok_or_else(|| {
                                anyhow!(
                                    "{column} must be in GROUP BY or inside an aggregate to be calculated with"
                                )
                            }),
                    }
                };
                computed = Some(
                    aggregate
                        .items
                        .iter()
                        .map(|item| match item {
                            SqlItem::Group(group) => Ok(calc::Expr::Column(*group)),
                            SqlItem::Aggregate(expression) => {
                                Ok(calc::Expr::Column(groups + expression))
                            }
                            SqlItem::Calc(expression) => expression.map_columns(&on_result),
                        })
                        .collect::<Result<Vec<_>>>()?,
                );
            }
            let index_of = |target: &SqlTarget| self.result_index(aggregate, target);
            for key in &self.sort {
                output_sort.push(SortSpec::new(
                    index_of(&key.target)?,
                    key.direction,
                    key.nulls,
                ));
            }
            having = self
                .having
                .as_ref()
                .map(|having| having.to_output(&index_of))
                .transpose()?;
        } else {
            if self.having.is_some() {
                bail!("HAVING needs GROUP BY or an aggregate; filter rows with WHERE");
            }
            for key in &self.sort {
                let column = match &key.target {
                    SqlTarget::Column(column) => match self.alias_position(column) {
                        Some(position) => self.selected_column(position, resolve)?,
                        None => resolve(column)?,
                    },
                    SqlTarget::Position(position) => {
                        self.selected_column(position.saturating_sub(1), resolve)?
                    }
                    SqlTarget::Aggregate(aggregate) => {
                        bail!("ORDER BY {aggregate} needs the aggregate in SELECT")
                    }
                };
                sort.push(SortSpec::new(column, key.direction, key.nulls));
            }
        }

        if let Some(filter) = filter {
            plan = plan.filter(filter);
        }
        if let Some(projection) = projection {
            plan = plan.project(projection);
        }
        if let Some((group_by, expressions)) = aggregate {
            plan = if group_by.is_empty() {
                plan.aggregate(expressions)?
            } else {
                plan.aggregate_grouped(group_by, expressions)?
            };
        }
        if !sort.is_empty() {
            plan = plan.sort_by(sort);
        }
        let names = self.result_names();
        if having.is_some()
            || !output_sort.is_empty()
            || computed.is_some()
            || names.iter().any(Option::is_some)
        {
            plan = plan.output(Output::new(having, output_sort, names).computing(computed));
        }
        if let Some(limit) = self.limit {
            plan = plan.limit(limit);
        }
        Ok(plan)
    }

    /// Where `column` is a SELECT alias, its position in the SELECT list.
    fn alias_position(&self, column: &SqlColumn) -> Option<usize> {
        if column.table.is_some() {
            return None;
        }
        self.aliases.iter().position(|alias| {
            alias
                .as_ref()
                .is_some_and(|alias| alias.eq_ignore_ascii_case(&column.name))
        })
    }

    /// The input column the SELECT item at `position` (0-based) reads, for a
    /// query without aggregates.
    fn selected_column(
        &self,
        position: usize,
        resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
    ) -> Result<usize> {
        match &self.projection {
            SqlProjection::Columns(columns) => resolve(columns.get(position).ok_or_else(|| {
                anyhow!(
                    "ORDER BY {} is past the {} selected columns",
                    position + 1,
                    columns.len()
                )
            })?),
            // SELECT *: positions are the input's columns.
            _ => Ok(position),
        }
    }

    /// The result column an aggregate query's ORDER BY or HAVING names: a
    /// GROUP BY column, an aggregate in SELECT, an alias or a position.
    fn result_index(&self, aggregate: &SqlAggregate, target: &SqlTarget) -> Result<usize> {
        let columns = aggregate.items.len();
        match target {
            SqlTarget::Position(position) if (1..=columns).contains(position) => Ok(position - 1),
            SqlTarget::Position(position) => {
                bail!("position {position} is not one of the {columns} result columns")
            }
            SqlTarget::Column(column) => self
                .alias_position(column)
                .or_else(|| {
                    aggregate.items.iter().position(|item| {
                        matches!(item, SqlItem::Group(group)
                            if aggregate.group_by.get(*group).is_some_and(|group| group.same(column)))
                    })
                })
                .ok_or_else(|| {
                    anyhow!(
                        "{column} is not a result column; name a GROUP BY column, an aggregate in SELECT or an alias"
                    )
                }),
            SqlTarget::Aggregate(wanted) => aggregate
                .items
                .iter()
                .position(|item| {
                    matches!(item, SqlItem::Aggregate(index)
                        if aggregate.expressions.get(*index).is_some_and(|expression| expression.same(wanted)))
                })
                .ok_or_else(|| anyhow!("{wanted} must also be in SELECT to sort or filter by it")),
        }
    }

    /// Every column the query names outside subqueries.
    fn referenced_columns(&self) -> Vec<&SqlColumn> {
        let mut columns = Vec::new();
        match &self.projection {
            SqlProjection::All => {}
            SqlProjection::Columns(names) => columns.extend(names),
            SqlProjection::Aggregates(aggregate) => {
                columns.extend(&aggregate.group_by);
                columns.extend(
                    aggregate
                        .expressions
                        .iter()
                        .filter_map(|expression| expression.column.as_ref()),
                );
            }
        }
        let mut targets = self
            .sort
            .iter()
            .map(|sort| &sort.target)
            .collect::<Vec<_>>();
        if let Some(having) = &self.having {
            having.targets(&mut targets);
        }
        for target in targets {
            match target {
                SqlTarget::Column(column) if self.alias_position(column).is_none() => {
                    columns.push(column)
                }
                SqlTarget::Aggregate(aggregate) => columns.extend(aggregate.column.as_ref()),
                SqlTarget::Column(_) | SqlTarget::Position(_) => {}
            }
        }
        if let Some(predicate) = &self.predicate {
            predicate.columns(&mut columns);
        }
        for join in &self.from.joins {
            for (left, right) in &join.on {
                columns.push(left);
                columns.push(right);
            }
        }
        // Hidden calculation and window columns are made later, from the
        // columns they read.
        let hidden = |column: &SqlColumn| {
            self.calcs.position(column).is_some() || window_result(column).is_some()
        };
        columns.retain(|column| !hidden(column));
        columns.extend(
            self.calcs
                .columns()
                .into_iter()
                .filter(|column| window_result(column).is_none()),
        );
        for window in &self.windows {
            columns.extend(window.columns().filter(|column| !hidden(column)));
        }
        columns
    }

    /// Plans a query with joins or subqueries: its rows are prepared into one
    /// table first (ADR 0009), then shaped like a single-table query.
    fn prepared_plan(&self, tables: &Tables) -> Result<LogicalPlan> {
        // The tables and subqueries the query reads, in FROM order.
        let mut relations = vec![Relation::plan(&self.from.first, tables, false)?];
        for join in &self.from.joins {
            relations.push(Relation::plan(
                &join.relation,
                tables,
                join.kind == JoinKind::Left,
            )?);
        }
        for (index, relation) in relations.iter().enumerate() {
            if relations[..index]
                .iter()
                .any(|earlier| earlier.alias.eq_ignore_ascii_case(&relation.alias))
            {
                bail!(
                    "two tables are called {}; give one an alias (… AS other)",
                    relation.alias
                );
            }
        }
        let find = |column: &SqlColumn| find_column(&relations, column);

        // The columns kept from each relation: all for SELECT *, else the ones
        // the query names, in table order.
        let mut kept: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); relations.len()];
        if matches!(self.projection, SqlProjection::All) {
            for (index, relation) in relations.iter().enumerate() {
                kept[index].extend(0..relation.schema.fields().len());
            }
        }
        for column in self.referenced_columns() {
            let (relation, index) = find(column)?;
            kept[relation].insert(index);
        }
        // Window functions read at least one column, for the row count.
        if !self.windows.is_empty() && kept.iter().all(BTreeSet::is_empty) {
            kept[0].insert(0);
        }
        let kept = kept
            .into_iter()
            .map(|columns| columns.into_iter().collect::<Vec<_>>())
            .collect::<Vec<_>>();

        // The prepared table's columns: each relation's kept columns, in order.
        // A name that two relations share is written `alias.name`.
        let mut output = Vec::new();
        for (relation, columns) in kept.iter().enumerate() {
            for column in columns {
                output.push((relation, *column));
            }
        }
        let names = output
            .iter()
            .map(|(relation, column)| {
                let name = relations[*relation].schema.field(*column).name();
                let shared = output
                    .iter()
                    .filter(|(other, other_column)| {
                        relations[*other]
                            .schema
                            .field(*other_column)
                            .name()
                            .eq_ignore_ascii_case(name)
                    })
                    .count()
                    > 1;
                if shared {
                    format!("{}.{name}", relations[*relation].alias)
                } else {
                    name.clone()
                }
            })
            .collect::<Vec<_>>();
        let output_index = |column: &SqlColumn| -> Result<usize> {
            let found = find(column)?;
            output
                .iter()
                .position(|kept| *kept == found)
                .ok_or_else(|| anyhow!("column {column} was not kept"))
        };
        let local_index = |relation: usize, column: &SqlColumn| -> Result<usize> {
            let (found, index) = find(column)?;
            if found != relation {
                bail!("column {column} is not in {}", relations[relation].alias);
            }
            kept[relation]
                .iter()
                .position(|kept| *kept == index)
                .ok_or_else(|| anyhow!("column {column} was not kept"))
        };

        // WHERE: a test on one table is applied while reading it, except on the
        // optional side of a LEFT JOIN; the rest apply to the joined rows.
        let mut pushed: Vec<Vec<&SqlPredicate>> = vec![Vec::new(); relations.len()];
        let mut after = Vec::new();
        if let Some(predicate) = &self.predicate {
            for conjunct in predicate.conjuncts() {
                if !matches!(conjunct, SqlPredicate::InSubquery { .. })
                    && conjunct.has_in_subquery()
                {
                    bail!("IN (SELECT …) can't be combined with OR; join the tests with AND");
                }
                let mut columns = Vec::new();
                conjunct.columns(&mut columns);
                // A test on a calculation applies once it is made.
                if columns
                    .iter()
                    .any(|column| self.calcs.position(column).is_some())
                {
                    after.push(conjunct);
                    continue;
                }
                let mut sides = columns
                    .iter()
                    .map(|column| find(column).map(|(relation, _)| relation))
                    .collect::<Result<BTreeSet<_>>>()?;
                match (sides.len(), sides.pop_first()) {
                    (1, Some(relation)) if !relations[relation].optional => {
                        pushed[relation].push(conjunct)
                    }
                    _ => after.push(conjunct),
                }
            }
        }

        let local_schema = |relation: usize| {
            Schema::new(
                kept[relation]
                    .iter()
                    .map(|column| relations[relation].schema.field(*column).clone())
                    .collect::<Vec<_>>(),
            )
        };
        let mut preps = Vec::new();
        for (index, relation) in relations.iter().enumerate() {
            let mut prep = relation.prep(kept[index].clone());
            let resolve = |column: &SqlColumn| local_index(index, column);
            prep = apply_where(prep, &pushed[index], tables, &resolve, &local_schema(index))?;
            preps.push(prep);
        }

        // Joins, left to right.
        let mut preps = preps.into_iter();
        let mut prepared = preps.next().ok_or_else(|| anyhow!("FROM names no table"))?;
        let mut width = kept[0].len();
        for (offset, join) in self.from.joins.iter().enumerate() {
            let relation = offset + 1;
            let right = preps
                .next()
                .ok_or_else(|| anyhow!("a joined table is missing"))?;
            let mut left_keys = Vec::new();
            let mut right_keys = Vec::new();
            for (first, second) in &join.on {
                let (first_side, _) = find(first)?;
                let (second_side, _) = find(second)?;
                let (earlier, joined) = match (first_side == relation, second_side == relation) {
                    (false, true) if first_side < relation => (first, second),
                    (true, false) if second_side < relation => (second, first),
                    _ => bail!(
                        "ON must compare a column of {} with a column of a table before it",
                        relations[relation].alias
                    ),
                };
                let left_key = output_index(earlier)?;
                let right_key = local_index(relation, joined)?;
                let (left_relation, left_column) = find(earlier)?;
                let (_, right_column) = find(joined)?;
                check_join_key_types(
                    relations[left_relation].schema.field(left_column),
                    relations[relation].schema.field(right_column),
                )?;
                left_keys.push(left_key);
                right_keys.push(right_key);
            }
            width += kept[relation].len();
            prepared = Prep::Join {
                left: Box::new(prepared),
                right: Box::new(right),
                kind: join.kind,
                left_keys,
                right_keys,
                names: names[..width].to_vec(),
            };
        }

        let mut schema: SchemaRef = Arc::new(Schema::new(
            output
                .iter()
                .zip(&names)
                .map(|((relation, column), name)| {
                    relations[*relation]
                        .schema
                        .field(*column)
                        .clone()
                        .with_name(name.clone())
                        .with_nullable(true)
                })
                .collect::<Vec<Field>>(),
        ));
        // Calculations, over the joined rows, become columns after them (ADR
        // 0013); then WHERE tests on them, then window functions (ADR 0024),
        // then the calculations that use window functions' results.
        let base = output.len();
        let uses_windows = |item: &SqlCalc| {
            let mut read = Vec::new();
            item.expr.columns(&mut read);
            read.iter().any(|column| window_result(column).is_some())
        };
        let (late, early): (Vec<usize>, Vec<usize>) =
            (0..self.calcs.items.len()).partition(|index| uses_windows(&self.calcs.items[*index]));
        let mut calc_columns = vec![0; self.calcs.items.len()];
        for (offset, index) in early.iter().enumerate() {
            calc_columns[*index] = base + offset;
        }
        let window_base = base + early.len();
        for (offset, index) in late.iter().enumerate() {
            calc_columns[*index] = window_base + self.windows.len() + offset;
        }
        let resolve = |column: &SqlColumn| -> Result<usize> {
            if let Some(index) = self.calcs.position(column) {
                return Ok(calc_columns[index]);
            }
            match window_result(column) {
                Some(index) if index < self.windows.len() => Ok(window_base + index),
                Some(_) => bail!("window function {column} is missing"),
                None => output_index(column),
            }
        };
        let compute =
            |prepared: Prep, schema: SchemaRef, items: &[usize]| -> Result<(Prep, SchemaRef)> {
                if items.is_empty() {
                    return Ok((prepared, schema));
                }
                let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
                let mut expressions = Vec::new();
                for index in items {
                    let item = &self.calcs.items[*index];
                    let expression = item.expr.map_columns(&resolve)?;
                    let data_type = expression
                        .data_type(&schema)
                        .with_context(|| format!("calculation {}", item.text))?;
                    fields.push(Arc::new(Field::new(&item.name, data_type, true)));
                    expressions.push((item.name.clone(), expression));
                }
                Ok((
                    Prep::Compute {
                        input: Box::new(prepared),
                        expressions,
                    },
                    Arc::new(Schema::new(fields)),
                ))
            };
        (prepared, schema) = compute(prepared, schema, &early)?;
        prepared = apply_where(prepared, &after, tables, &resolve, &schema)?;
        if !self.windows.is_empty() {
            (prepared, schema) = self.window_step(prepared, &schema, &resolve)?;
        }
        (prepared, schema) = compute(prepared, schema, &late)?;
        let plan = LogicalPlan::Prepared(Prepared {
            prep: Arc::new(prepared),
            schema,
        });
        let all = (!self.calcs.is_empty() || !self.windows.is_empty()).then_some(base);
        self.shape(plan, None, &resolve, all)
    }

    /// Adds a column per window function after `schema`'s (ADR 0024). Window
    /// functions with the same `OVER (PARTITION BY … ORDER BY …)` share one
    /// sort and one pass over the rows.
    fn window_step(
        &self,
        prepared: Prep,
        schema: &SchemaRef,
        resolve: &dyn Fn(&SqlColumn) -> Result<usize>,
    ) -> Result<(Prep, SchemaRef)> {
        let mut grouped: Vec<Vec<usize>> = Vec::new();
        for (index, window) in self.windows.iter().enumerate() {
            match grouped
                .iter_mut()
                .find(|members| self.windows[members[0]].same_order(window))
            {
                Some(members) => members.push(index),
                None => grouped.push(vec![index]),
            }
        }
        if grouped.len() > MAX_WINDOW_SORTS {
            bail!(
                "window functions sort the rows at most {MAX_WINDOW_SORTS} ways in one query; \
                 this one has {} different OVER (PARTITION BY … ORDER BY …)",
                grouped.len()
            );
        }
        let mut types = vec![None; self.windows.len()];
        let mut groups = Vec::new();
        for members in grouped {
            let first = &self.windows[members[0]];
            let partition_by = first
                .partition_by
                .iter()
                .map(resolve)
                .collect::<Result<Vec<_>>>()?;
            // Sorted by PARTITION BY, then ORDER BY; a column once.
            let mut sort = partition_by
                .iter()
                .map(|column| SortSpec::new(*column, SortDirection::Ascending, NullOrder::Last))
                .collect::<Vec<_>>();
            let mut order_by = Vec::new();
            for (column, direction, nulls) in &first.order_by {
                let column = resolve(column)?;
                if !order_by.contains(&column) {
                    order_by.push(column);
                }
                if !sort.iter().any(|key| key.column == column) {
                    sort.push(SortSpec::new(column, *direction, *nulls));
                }
            }
            let windows = members
                .iter()
                .map(|index| {
                    let window = &self.windows[*index];
                    Ok(WindowExpr {
                        function: window.function,
                        column: window.column.as_ref().map(resolve).transpose()?,
                        default: window.default.clone(),
                        frame: window.frame,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let spec = WindowSpec {
                partition_by,
                order_by,
                windows,
            };
            for (index, data_type) in members
                .iter()
                .zip(parquet_reader::check_windows(schema, &spec)?)
            {
                types[*index] = Some(data_type);
            }
            groups.push(WindowGroup {
                sort,
                spec,
                names: members
                    .iter()
                    .map(|index| format!("{WIN_PREFIX}{index}"))
                    .collect(),
                windows: members,
            });
        }
        let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
        for (index, data_type) in types.into_iter().enumerate() {
            fields.push(Arc::new(Field::new(
                format!("{WIN_PREFIX}{index}"),
                data_type.ok_or_else(|| anyhow!("window function {index} has no type"))?,
                true,
            )));
        }
        Ok((
            Prep::Window {
                input: Box::new(prepared),
                groups,
                count: self.windows.len(),
            },
            Arc::new(Schema::new(fields)),
        ))
    }
}
