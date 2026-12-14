use std::{fs::File, sync::Arc};

use arrow_array::{
    Array, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use pavi_runtime::{GenerationId, Runtime, RuntimeConfig};
use tempfile::TempDir;

use super::*;
use crate::{AggregateExpr, QueryEngine};

const ROWS: i32 = 4_100;

fn source() -> (TempDir, Arc<ParquetSource>) {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("sql.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("enabled", DataType::Boolean, false),
    ]));
    let mut writer = ArrowWriter::try_new(
        File::create(&path).unwrap(),
        schema.clone(),
        Some(
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(1_000))
                .build(),
        ),
    )
    .unwrap();
    writer
        .write(
            &RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from_iter_values(0..ROWS)),
                    Arc::new(StringArray::from_iter_values(
                        (0..ROWS).map(|row| if row % 2 == 0 { "alpha" } else { "beta" }),
                    )),
                    Arc::new(BooleanArray::from_iter((0..ROWS).map(|row| row % 2 == 0))),
                ],
            )
            .unwrap(),
        )
        .unwrap();
    writer.close().unwrap();
    (directory, Arc::new(ParquetSource::open(path).unwrap()))
}

fn runtime() -> Runtime {
    Runtime::new(RuntimeConfig {
        worker_count: 2,
        queue_capacity: 4,
    })
    .unwrap()
}

fn execute(sql: &str, source: Arc<ParquetSource>) -> Vec<RecordBatch> {
    let plan = SqlAst::parse(sql).unwrap().to_logical_plan(source).unwrap();
    let runtime = runtime();
    let mut execution = QueryEngine::new(&runtime)
        .execute(&plan, GenerationId(4))
        .unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = execution.next_batch().unwrap() {
        assert_eq!(batch.generation_id, GenerationId(4));
        batches.push(batch.batch);
    }
    batches
}

/// Seven flights: carrier and delay (one null).
fn flights() -> (TempDir, Arc<ParquetSource>) {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("flights.parquet");
    let batch = RecordBatch::try_from_iter(vec![
        (
            "carrier",
            Arc::new(StringArray::from(vec![
                "AA", "AA", "BB", "BB", "BB", "CC", "AA",
            ])) as arrow_array::ArrayRef,
        ),
        (
            "delay",
            Arc::new(Int32Array::from(vec![
                Some(10),
                Some(20),
                Some(5),
                Some(5),
                None,
                Some(30),
                Some(10),
            ])),
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, Arc::new(ParquetSource::open(path).unwrap()))
}

/// The rows of a result as text, one `Vec` per row.
fn rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        parquet_reader::value::scalar_text(column.as_ref(), row)
                            .unwrap()
                            .unwrap_or_else(|| "null".to_owned())
                    })
                    .collect(),
            );
        }
    }
    rows
}

fn names(batches: &[RecordBatch]) -> Vec<String> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn sorts_filters_and_names_aggregate_results() {
    let (_directory, source) = flights();
    let run = |sql: &str| execute(sql, Arc::clone(&source));

    // ORDER BY an alias of an aggregate, then a GROUP BY column; ties
    // keep the order the groups were first seen in.
    let counts =
        run("SELECT carrier, COUNT(*) AS n FROM dataset GROUP BY carrier ORDER BY n DESC, carrier");
    assert_eq!(names(&counts), ["carrier", "n"]);
    assert_eq!(rows(&counts), [["AA", "3"], ["BB", "3"], ["CC", "1"]]);

    // ORDER BY the aggregate itself, and LIMIT after the sort.
    let top = run(
        "SELECT carrier, SUM(delay) FROM dataset GROUP BY carrier ORDER BY SUM(delay) DESC LIMIT 2",
    );
    assert_eq!(rows(&top), [["AA", "40"], ["CC", "30"]]);

    // HAVING on an aggregate, an alias and a GROUP BY column.
    let having = run("SELECT carrier, COUNT(*) FROM dataset GROUP BY carrier HAVING COUNT(*) > 1");
    assert_eq!(rows(&having), [["AA", "3"], ["BB", "3"]]);
    let both = run(
        "SELECT carrier, COUNT(*) AS n FROM dataset GROUP BY carrier \
         HAVING n >= 3 AND carrier <> 'AA'",
    );
    assert_eq!(rows(&both), [["BB", "3"]]);
    let between = run(
        "SELECT carrier, AVG(delay) AS mean FROM dataset GROUP BY carrier \
         HAVING mean BETWEEN 5 AND 15 ORDER BY 1 DESC",
    );
    assert_eq!(rows(&between), [["BB", "5"], ["AA", "13.333333333333334"]]);

    // COUNT(DISTINCT …) skips nulls; ORDER BY a position.
    let distinct =
        run("SELECT carrier, COUNT(DISTINCT delay) FROM dataset GROUP BY carrier ORDER BY 2 DESC");
    assert_eq!(names(&distinct), ["carrier", "COUNT(DISTINCT delay)"]);
    assert_eq!(rows(&distinct), [["AA", "2"], ["BB", "1"], ["CC", "1"]]);
    assert_eq!(
        rows(&run(
            "SELECT COUNT(DISTINCT carrier) AS carriers FROM dataset"
        )),
        [["3"]]
    );

    // SELECT DISTINCT, and GROUP BY without aggregates.
    assert_eq!(
        rows(&run(
            "SELECT DISTINCT carrier FROM dataset ORDER BY carrier DESC"
        )),
        [["CC"], ["BB"], ["AA"]]
    );
    assert_eq!(
        rows(&run("SELECT carrier FROM dataset GROUP BY carrier")),
        [["AA"], ["BB"], ["CC"]]
    );
    assert_eq!(
        run("SELECT DISTINCT carrier, delay FROM dataset")
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        5
    );

    // Aliases on plain columns, and ORDER BY one (nulls last).
    let aliased = run("SELECT delay AS d, carrier FROM dataset ORDER BY d DESC LIMIT 2");
    assert_eq!(names(&aliased), ["d", "carrier"]);
    assert_eq!(rows(&aliased), [["30", "CC"], ["20", "AA"]]);

    // A query over a subquery is prepared first; the output step still applies.
    let nested = run(
        "SELECT carrier, COUNT(*) AS n FROM (SELECT carrier FROM dataset WHERE delay > 5) AS t \
         GROUP BY carrier ORDER BY n DESC",
    );
    assert_eq!(rows(&nested), [["AA", "3"], ["CC", "1"]]);
}

#[test]
fn calculates_in_select_where_group_by_and_order_by() {
    let (_directory, source) = flights();
    let run = |sql: &str| execute(sql, Arc::clone(&source));

    // A plain SELECT calculates on the way out; items are named by their
    // alias or their SQL text.
    let select = run("SELECT carrier, delay * 2 AS double, delay + 1 FROM dataset LIMIT 3");
    assert_eq!(names(&select), ["carrier", "double", "delay + 1"]);
    assert_eq!(
        rows(&select),
        [["AA", "20", "11"], ["AA", "40", "21"], ["BB", "10", "6"]]
    );
    let plan = SqlAst::parse("SELECT UPPER(carrier) FROM dataset")
        .unwrap()
        .to_logical_plan(Arc::clone(&source))
        .unwrap();
    assert!(
        !plan.is_prepared(),
        "a SELECT-only calculation reads the file directly"
    );
    let case = run(
        "SELECT CASE WHEN delay >= 20 THEN 'late' WHEN delay IS NULL THEN '?' ELSE 'ok' END AS status \
         FROM dataset",
    );
    assert_eq!(
        rows(&case).concat(),
        ["ok", "late", "ok", "ok", "?", "late", "ok"]
    );

    // WHERE on a calculation, on two columns, and NOT: calculated first.
    assert_eq!(
        rows(&run("SELECT delay FROM dataset WHERE delay * 2 > 25")),
        [["20"], ["30"]]
    );
    assert_eq!(
        rows(&run(
            "SELECT delay FROM dataset WHERE delay > LENGTH(carrier) * 5"
        )),
        [["20"], ["30"]]
    );
    assert_eq!(
        rows(&run("SELECT delay FROM dataset WHERE NOT (delay > 5)")),
        [["5"], ["5"]]
    );
    // SELECT * doesn't show the hidden calculation columns.
    assert_eq!(
        names(&run("SELECT * FROM dataset WHERE delay * 2 > 25")),
        ["carrier", "delay"]
    );

    // GROUP BY a calculation, named by its text in SELECT.
    let grouped = run("SELECT delay > 10, COUNT(*) FROM dataset GROUP BY delay > 10 ORDER BY 1");
    assert_eq!(names(&grouped), ["delay > 10", "COUNT(*)"]);
    assert_eq!(
        rows(&grouped),
        [["false", "4"], ["true", "2"], ["null", "1"]]
    );

    // An aggregate of a calculation.
    let sums = run(
        "SELECT carrier, SUM(delay * 2) AS twice FROM dataset GROUP BY carrier ORDER BY twice DESC",
    );
    assert_eq!(rows(&sums), [["AA", "80"], ["CC", "60"], ["BB", "20"]]);

    // SELECT lists GROUP BY columns in any order, or leaves them out.
    assert_eq!(
        rows(&run(
            "SELECT COUNT(*), carrier FROM dataset GROUP BY carrier"
        )),
        [["3", "AA"], ["3", "BB"], ["1", "CC"]]
    );
    assert_eq!(
        rows(&run("SELECT COUNT(*) FROM dataset GROUP BY carrier, delay")).len(),
        5
    );

    // Calculations on aggregates' results, made from the aggregate's one
    // result batch; HAVING and ORDER BY use their aliases.
    let on_results = run(
        "SELECT carrier, ROUND(AVG(delay), 1) AS mean, SUM(delay) / COUNT(*) FROM dataset \
         GROUP BY carrier HAVING mean > 10 ORDER BY mean DESC",
    );
    assert_eq!(
        names(&on_results),
        ["carrier", "mean", "SUM(delay) / COUNT(*)"]
    );
    assert_eq!(
        rows(&on_results),
        [["CC", "30", "30"], ["AA", "13.3", "13.333333333333334"]]
    );
    assert_eq!(
        rows(&run("SELECT COUNT(*) * 2 AS twice FROM dataset")),
        [["14"]]
    );
    assert_eq!(
        rows(&run(
            "SELECT carrier || ':' || COUNT(*) FROM dataset GROUP BY carrier ORDER BY 1 DESC"
        )),
        [["CC:1"], ["BB:3"], ["AA:3"]]
    );

    // ORDER BY a calculation, and by the alias of one.
    assert_eq!(
        rows(&run(
            "SELECT carrier, delay FROM dataset ORDER BY delay * -1 LIMIT 2"
        )),
        [["CC", "30"], ["AA", "20"]]
    );
    assert_eq!(
        rows(&run(
            "SELECT delay % 7 AS rest FROM dataset ORDER BY rest DESC LIMIT 2"
        )),
        [["6"], ["5"]]
    );

    for (sql, message) in [
        (
            "SELECT carrier FROM dataset WHERE SUM(delay) > 1",
            "is an aggregate and can't be used here",
        ),
        (
            "SELECT carrier, delay + SUM(delay) FROM dataset GROUP BY carrier",
            "delay must be in GROUP BY or inside an aggregate",
        ),
        (
            "SELECT delay FROM dataset WHERE carrier * 2 > 1",
            "arithmetic needs numbers",
        ),
        (
            "SELECT SOUNDEX(carrier) FROM dataset",
            "unknown function SOUNDEX",
        ),
    ] {
        let error = SqlAst::parse(sql)
            .and_then(|parsed| parsed.to_logical_plan(Arc::clone(&source)))
            .err()
            .unwrap_or_else(|| panic!("{sql} should be refused"));
        assert!(format!("{error:#}").contains(message), "{sql}: {error:#}");
    }
}

#[test]
fn explains_what_aggregate_ordering_and_having_cannot_do() {
    let (_directory, source) = flights();
    for (sql, message) in [
        (
            "SELECT carrier, COUNT(*) FROM dataset GROUP BY carrier ORDER BY MAX(delay)",
            "MAX(delay) must also be in SELECT",
        ),
        (
            "SELECT carrier, COUNT(*) FROM dataset GROUP BY carrier ORDER BY delay",
            "delay is not a result column",
        ),
        (
            "SELECT carrier FROM dataset HAVING carrier = 'AA'",
            "HAVING needs GROUP BY or an aggregate",
        ),
        (
            "SELECT carrier, COUNT(*) FROM dataset GROUP BY carrier ORDER BY 3",
            "position 3 is not one of the 2 result columns",
        ),
        (
            "SELECT carrier FROM dataset ORDER BY COUNT(*)",
            "ORDER BY COUNT(*) needs the aggregate in SELECT",
        ),
        (
            "SELECT DISTINCT * FROM dataset",
            "SELECT DISTINCT needs the columns named",
        ),
        (
            "SELECT carrier AS x, COUNT(*) AS X FROM dataset GROUP BY carrier",
            "two result columns are called X",
        ),
        (
            "SELECT SUM(DISTINCT delay) FROM dataset",
            "only COUNT supports DISTINCT",
        ),
        (
            "SELECT COUNT(DISTINCT *) FROM dataset",
            "COUNT(DISTINCT …) needs a column, not *",
        ),
        (
            "SELECT DISTINCT ON (carrier) carrier FROM dataset",
            "DISTINCT ON is not supported",
        ),
        (
            "SELECT carrier, COUNT(*) FROM dataset GROUP BY carrier HAVING COUNT(*) > 'x'",
            "HAVING",
        ),
    ] {
        let error = SqlAst::parse(sql)
            .and_then(|parsed| parsed.to_logical_plan(Arc::clone(&source)))
            .err()
            .unwrap_or_else(|| panic!("{sql} should be refused"));
        assert!(format!("{error:#}").contains(message), "{sql}: {error:#}");
    }
}

#[test]
fn translates_select_star_and_projection() {
    let (_directory, source) = source();
    let all = SqlAst::parse("SELECT * FROM dataset").unwrap();
    assert_eq!(all.projection(), &SqlProjection::All);
    assert_eq!(
        SqlAst::parse("SELECT name, id FROM dataset")
            .unwrap()
            .projection(),
        &SqlProjection::Columns(vec![SqlColumn::new("name"), SqlColumn::new("id")])
    );

    let batches = execute("SELECT name FROM dataset LIMIT 2", source);
    assert_eq!(batches[0].schema().field(0).name(), "name");
    assert_eq!(batches[0].num_rows(), 2);
}

#[test]
fn combines_predicates_with_and_or_in_between_like_and_null_tests() {
    let (_directory, source) = source();
    let ids = |sql: &str| {
        execute(sql, Arc::clone(&source))
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>()
    };
    // `name` is alpha for even ids and beta for odd ones; `enabled` is true for even.
    for (predicate, expected) in [
        ("id < 4 AND name = 'beta'", vec![1, 3]),
        ("id = 1 OR id = 4099", vec![1, 4099]),
        ("id = 0 OR id < 6 AND enabled = false", vec![0, 1, 3, 5]),
        ("(id = 0 OR id < 6) AND enabled = false", vec![1, 3, 5]),
        ("id IN (3, 1, 9999)", vec![1, 3]),
        ("id < 5 AND id NOT IN (0, 2)", vec![1, 3, 4]),
        ("id BETWEEN 1000 AND 1002", vec![1000, 1001, 1002]),
        ("id NOT BETWEEN 2 AND 4097", vec![0, 1, 4098, 4099]),
        ("id < 4 AND name LIKE 'al%'", vec![0, 2]),
        ("id < 4 AND name LIKE '_et_'", vec![1, 3]),
        ("id < 4 AND name NOT LIKE '%ph%'", vec![1, 3]),
        ("id < 3 AND name IS NOT NULL", vec![0, 1, 2]),
        ("name IS NULL", vec![]),
    ] {
        let sql = format!("SELECT id FROM dataset WHERE {predicate}");
        assert_eq!(ids(&sql), expected, "{sql}");
    }

    // The filter also narrows aggregates and sorts.
    let count = execute(
        "SELECT COUNT(*) FROM dataset WHERE id < 100 AND enabled = true",
        Arc::clone(&source),
    );
    assert_eq!(
        parquet_reader::value::format_cell(count[0].column(0).as_ref(), 0),
        "50"
    );
    assert_eq!(
        ids("SELECT id FROM dataset WHERE id IN (7, 5, 6) ORDER BY id DESC"),
        vec![7, 6, 5]
    );

    // `LIKE '%text%'` is still the plain contains test.
    assert_eq!(
        SqlAst::parse("SELECT id FROM dataset WHERE name LIKE '%ph%'")
            .unwrap()
            .predicate(),
        Some(&SqlPredicate::compare(
            SqlColumn::new("name"),
            FilterOp::Contains,
            "ph"
        ))
    );
    // More comparisons than the reader allows is a planning error, not a hang.
    let many = (0..=parquet_reader::filter::MAX_FILTER_TERMS)
        .map(|id| id.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let error = SqlAst::parse(&format!("SELECT id FROM dataset WHERE id IN ({many})"))
        .unwrap()
        .to_logical_plan(Arc::clone(&source))
        .err()
        .unwrap();
    assert!(
        format!("{error:#}").contains("the limit is 64"),
        "{error:#}"
    );
}

#[test]
fn translates_every_supported_predicate() {
    let (_directory, source) = source();
    for sql in [
        "SELECT id FROM dataset WHERE id = 2",
        "SELECT id FROM dataset WHERE id == 2",
        "SELECT id FROM dataset WHERE id != 2",
        "SELECT id FROM dataset WHERE id > 2",
        "SELECT id FROM dataset WHERE id >= 2",
        "SELECT id FROM dataset WHERE id < 2",
        "SELECT id FROM dataset WHERE id <= 2",
        "SELECT name FROM dataset WHERE name LIKE '%ph%' LIMIT 1",
        "SELECT enabled FROM dataset WHERE enabled = true LIMIT 1",
    ] {
        assert!(!execute(sql, Arc::clone(&source)).is_empty(), "{sql}");
    }
}

#[test]
fn combines_filter_projection_limit_and_matches_direct_plan() {
    let (_directory, source) = source();
    let sql = "SELECT name FROM dataset WHERE id >= 1000 LIMIT 3";
    let sql_batches = execute(sql, Arc::clone(&source));
    let direct = LogicalPlan::scan(source)
        .filter(Filter::parse("id >= 1000").unwrap())
        .project(vec![1])
        .limit(3);
    let runtime = runtime();
    let direct_batch = QueryEngine::new(&runtime)
        .execute(&direct, GenerationId(4))
        .unwrap()
        .next_batch()
        .unwrap()
        .unwrap()
        .batch;
    assert_eq!(sql_batches[0], direct_batch);
}

#[test]
fn translates_single_column_order_by_through_the_runtime_path() {
    let (_directory, order_source) = source();
    let sql = "SELECT id FROM dataset ORDER BY id DESC NULLS LAST LIMIT 3";
    let ast = SqlAst::parse(sql).unwrap();
    assert_eq!(
        ast.sort(),
        [SqlSort {
            target: SqlTarget::Column(SqlColumn::new("id")),
            direction: SortDirection::Descending,
            nulls: NullOrder::Last,
        }]
    );
    let batches = execute(sql, order_source);
    let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values();
    assert_eq!(ids, &[ROWS - 1, ROWS - 2, ROWS - 3]);

    let (_directory, projected_source) = source();
    let projected = execute(
        "SELECT id FROM dataset ORDER BY name ASC LIMIT 3",
        projected_source,
    );
    let ids = projected[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values();
    assert_eq!(ids, &[0, 2, 4]);
}

#[test]
fn translates_aggregates_and_group_by_through_the_runtime_path() {
    let (_directory, source) = source();
    let sql = "SELECT COUNT(*), COUNT(id), SUM(id), AVG(id), MIN(name), MAX(name) FROM dataset";
    let ast = SqlAst::parse(sql).unwrap();
    assert!(matches!(ast.projection(), SqlProjection::Aggregates(_)));
    let batch = execute(sql, Arc::clone(&source)).pop().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        ROWS as u64
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        ROWS as u64
    );
    assert_eq!(
        batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        i64::from(ROWS - 1) * i64::from(ROWS) / 2
    );
    assert_eq!(
        batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        f64::from(ROWS - 1) / 2.0
    );
    assert_eq!(
        batch
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "alpha"
    );
    assert_eq!(
        batch
            .column(5)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "beta"
    );

    let grouped_sql = "SELECT name, COUNT(*), AVG(id) FROM dataset GROUP BY name";
    let grouped = execute(grouped_sql, Arc::clone(&source));
    let direct = LogicalPlan::scan(source)
        .aggregate_grouped(
            vec![1],
            vec![AggregateExpr::count_all(), AggregateExpr::avg(0)],
        )
        .unwrap();
    let runtime = runtime();
    let direct_batch = QueryEngine::new(&runtime)
        .execute(&direct, GenerationId(30))
        .unwrap()
        .next_batch()
        .unwrap()
        .unwrap()
        .batch;
    assert_eq!(grouped, vec![direct_batch]);
}

#[test]
fn aggregates_empty_input_and_rejects_unsupported_forms() {
    let (_directory, source) = source();
    let empty = execute(
        "SELECT COUNT(*), SUM(id) FROM dataset WHERE id > 999999",
        Arc::clone(&source),
    );
    assert_eq!(empty.len(), 1);
    assert_eq!(
        empty[0]
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        0
    );
    assert!(empty[0].column(1).is_null(0));

    for sql in [
        "SELECT id, COUNT(*) FROM dataset",
        "SELECT name, COUNT(*) FROM dataset GROUP BY id",
        "SELECT SUM(DISTINCT id) FROM dataset",
        "SELECT SUM(name) FROM dataset",
    ] {
        assert!(
            SqlAst::parse(sql)
                .and_then(|parsed| parsed.to_logical_plan(Arc::clone(&source)))
                .is_err(),
            "{sql}"
        );
    }
    assert!(
        SqlAst::parse("SELECT COUNT(*) FROM dataset ORDER BY id")
            .unwrap()
            .to_logical_plan(source)
            .is_err()
    );
}

#[test]
fn rejects_invalid_unsupported_and_invalid_source_queries() {
    for sql in [
        "SELECT FROM dataset",
        "SELECT id FROM dataset a RIGHT JOIN dataset b ON a.id = b.id",
        "SELECT id FROM dataset a CROSS JOIN dataset b",
        "SELECT id FROM dataset a JOIN dataset b USING (id)",
        "SELECT id FROM dataset a JOIN dataset b ON a.id > b.id",
        "SELECT id FROM dataset, other",
        "SELECT a.* FROM dataset a",
        "SELECT id FROM dataset WHERE EXISTS (SELECT id FROM dataset)",
        "SELECT id FROM dataset EXCEPT SELECT id FROM dataset",
        "SELECT id FROM dataset WHERE name LIKE 'a!%' ESCAPE '!'",
        "SELECT id FROM dataset WHERE name ILIKE 'a%'",
        "SELECT id FROM dataset WHERE id BETWEEN name AND 3",
        "SELECT id FROM dataset ORDER BY id, id",
        "SELECT id, COUNT(*) FROM dataset GROUP BY enabled",
        "SELECT id FROM dataset LIMIT 1 OFFSET 1",
    ] {
        assert!(SqlAst::parse(sql).is_err(), "{sql}");
    }

    // Calculated tests in WHERE run on prepared rows (ADR 0013).
    let (_directory, calculated) = source();
    for sql in [
        "SELECT id FROM dataset WHERE NOT (id = 1)",
        "SELECT id FROM dataset WHERE NOT enabled",
        "SELECT id FROM dataset WHERE id + 1 = 2",
    ] {
        let plan = SqlAst::parse(sql)
            .and_then(|parsed| parsed.to_logical_plan(Arc::clone(&calculated)))
            .unwrap_or_else(|error| panic!("{sql}: {error:#}"));
        assert!(plan.is_prepared(), "{sql}");
    }
    assert_eq!(
        rows(&execute(
            "SELECT id FROM dataset WHERE id + 1 = 2",
            calculated
        )),
        [["1"]]
    );

    let (_directory, source) = source();
    let error = SqlAst::parse("SELECT id FROM other")
        .unwrap()
        .to_logical_plan(Arc::clone(&source))
        .err()
        .unwrap();
    assert!(
        format!("{error:#}").contains("unknown table other"),
        "{error:#}"
    );
    assert!(
        SqlAst::parse("SELECT missing FROM dataset")
            .unwrap()
            .to_logical_plan(Arc::clone(&source))
            .is_err()
    );
    assert!(
        SqlAst::parse("SELECT * FROM dataset WHERE id LIKE '%2%'")
            .unwrap()
            .to_logical_plan(source)
            .is_err()
    );
}

#[test]
fn handles_empty_results_and_streams_bounded_batches() {
    let (_directory, source) = source();
    assert!(
        execute(
            "SELECT * FROM dataset WHERE id > 999999",
            Arc::clone(&source)
        )
        .is_empty()
    );

    let batches = execute("SELECT * FROM dataset", source);
    assert!(batches.len() > 1);
    assert!(
        batches
            .iter()
            .all(|batch| batch.num_rows() <= parquet_reader::PAGE_LEN)
    );
}

#[test]
fn preserves_runtime_cancellation_and_generation() {
    let (_directory, source) = source();
    let plan = SqlAst::parse("SELECT * FROM dataset")
        .unwrap()
        .to_logical_plan(source)
        .unwrap();
    let runtime = runtime();
    let mut execution = QueryEngine::new(&runtime)
        .execute(&plan, GenerationId(11))
        .unwrap();
    execution.cancel();
    assert!(
        execution
            .next_batch()
            .unwrap_err()
            .to_string()
            .contains("cancelled")
    );
}

/// `orders` and `customers`, for joins and subqueries.
fn tables() -> (TempDir, Tables) {
    let directory = TempDir::new().unwrap();
    let write = |name: &str, batch: RecordBatch| {
        let path = directory.path().join(name);
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Arc::new(ParquetSource::open(path).unwrap())
    };
    let orders = write(
        "orders.parquet",
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as arrow_array::ArrayRef,
            ),
            (
                "customer",
                Arc::new(Int64Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(10),
                    None,
                    Some(30),
                ])),
            ),
            (
                "amount",
                Arc::new(Float64Array::from(vec![5.0, 10.0, 15.0, 20.0, 50.0])),
            ),
        ])
        .unwrap(),
    );
    let customers = write(
        "customers.parquet",
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![10, 20, 30])) as arrow_array::ArrayRef,
            ),
            ("name", Arc::new(StringArray::from(vec!["Ann", "Bo", "Cy"]))),
        ])
        .unwrap(),
    );
    let tables = Tables::new(Arc::clone(&orders))
        .with("orders", orders)
        .with("customers", customers);
    (directory, tables)
}

fn run(sql: &str, tables: &Tables) -> Result<(Vec<String>, Vec<String>)> {
    let plan = SqlAst::parse(sql)?.to_logical_plan_with(tables)?;
    let runtime = runtime();
    let mut execution = QueryEngine::new(&runtime).execute(&plan, GenerationId(9))?;
    let mut names = Vec::new();
    let mut rows = Vec::new();
    while let Some(batch) = execution.next_batch()? {
        let batch = batch.batch;
        names = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        for row in 0..batch.num_rows() {
            rows.push(
                (0..batch.num_columns())
                    .map(|column| {
                        parquet_reader::value::scalar_text(batch.column(column).as_ref(), row)
                            .unwrap()
                            .unwrap_or_else(|| "null".into())
                    })
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
    }
    Ok((names, rows))
}

#[test]
fn waiting_for_batches_gives_the_rows_of_a_blocking_read() {
    // A join is prepared on its own thread first; waiting covers that too.
    let (_directory, tables) = tables();
    for sql in [
        "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id",
        "SELECT id, amount FROM orders WHERE amount > 6",
    ] {
        let plan = SqlAst::parse(sql)
            .unwrap()
            .to_logical_plan_with(&tables)
            .unwrap();
        let runtime = runtime();
        let mut execution = QueryEngine::new(&runtime)
            .execute(&plan, GenerationId(3))
            .unwrap();
        let mut waited = Vec::new();
        loop {
            match execution
                .wait_next_batch(std::time::Duration::from_millis(5))
                .unwrap()
            {
                crate::QueryPoll::Batch(batch) => waited.push(batch.batch),
                crate::QueryPoll::Finished => break,
                crate::QueryPoll::Pending => {}
            }
        }
        let rows = waited
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows()).map(|row| {
                    (0..batch.num_columns())
                        .map(|column| {
                            parquet_reader::value::scalar_text(batch.column(column).as_ref(), row)
                                .unwrap()
                                .unwrap_or_else(|| "null".into())
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(rows, run(sql, &tables).unwrap().1, "{sql}");
    }
}

#[test]
fn skips_rows_of_a_join_asked_for_while_it_is_prepared() {
    let (_directory, tables) = tables();
    let sql =
        "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id";
    let plan = SqlAst::parse(sql)
        .unwrap()
        .to_logical_plan_with(&tables)
        .unwrap();
    let runtime = runtime();
    let mut execution = QueryEngine::new(&runtime)
        .execute(&plan, GenerationId(4))
        .unwrap();
    // Asked before the join's rows are prepared; applied once they are.
    execution.skip_rows(2);
    let mut rows = Vec::new();
    while let Some(batch) = execution.next_batch().unwrap() {
        let batch = batch.batch;
        for row in 0..batch.num_rows() {
            rows.push(
                parquet_reader::value::scalar_text(batch.column(1).as_ref(), row)
                    .unwrap()
                    .unwrap_or_default(),
            );
        }
    }
    assert_eq!(rows, ["Ann", "Cy"]);
    assert_eq!(execution.take_skipped_rows(), 2);
}

#[test]
fn joins_open_tables() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap().1;
    assert_eq!(
        rows(
            "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.id"
        ),
        ["1,Ann", "2,Bo", "3,Ann", "5,Cy"]
    );
    assert_eq!(
        rows(
            "SELECT o.id, name FROM orders AS o LEFT JOIN customers c ON c.id = o.customer ORDER BY o.id"
        ),
        ["1,Ann", "2,Bo", "3,Ann", "4,null", "5,Cy"]
    );
    // Tests on one table are applied while reading it; others after the join.
    assert_eq!(
        rows(
            "SELECT o.id FROM orders o JOIN customers c ON o.customer = c.id \
              WHERE o.amount > 6 AND (c.name = 'Ann' OR o.id = 5) ORDER BY o.id"
        ),
        ["3", "5"]
    );
    // On the optional side of a LEFT JOIN a test applies after the join.
    assert_eq!(
        rows(
            "SELECT o.id FROM orders o LEFT JOIN customers c ON o.customer = c.id \
              WHERE c.name IS NULL"
        ),
        ["4"]
    );
    assert_eq!(
        rows(
            "SELECT c.name, COUNT(*), SUM(o.amount) FROM orders o \
              JOIN customers c ON o.customer = c.id GROUP BY c.name"
        ),
        ["Ann,2,20", "Bo,1,10", "Cy,1,50"]
    );
    // `dataset` is the tab running the query (orders here).
    assert_eq!(
        rows(
            "SELECT dataset.id FROM dataset JOIN customers ON dataset.customer = customers.id \
              WHERE customers.name = 'Bo'"
        ),
        ["2"]
    );
    // SELECT * keeps every column; a name in both tables gets its table's name.
    let (names, all) = run(
        "SELECT * FROM orders o JOIN customers c ON o.customer = c.id LIMIT 1",
        &tables,
    )
    .unwrap();
    assert_eq!(names, ["o.id", "customer", "amount", "c.id", "name"]);
    assert_eq!(all, ["1,10,5,10,Ann"]);
}

#[test]
fn computes_spread_and_quantiles_in_sql() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap();
    // amount: 5, 10, 15, 20, 50.
    let (names, values) = rows(
        "SELECT MEDIAN(amount), QUANTILE_CONT(amount, 0.25) AS q1, \
         PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY amount) AS q3, \
         ROUND(STDDEV(amount), 3), VAR_POP(amount), STDDEV_POP(amount) FROM orders",
    );
    assert_eq!(
        names,
        [
            "MEDIAN(amount)",
            "q1",
            "q3",
            "ROUND(STDDEV(amount), 3)",
            "VAR_POP(amount)",
            "STDDEV_POP(amount)"
        ]
    );
    // Mean 20; the squared differences add up to 1,250.
    assert_eq!(values, ["15,10,20,17.678,250,15.811388300841896"]);
    // Descending order counts from the top.
    assert_eq!(
        rows("SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY amount DESC) FROM orders").1,
        ["20"]
    );
    // Grouped, and on a calculation.
    assert_eq!(
        rows(
            "SELECT customer, MEDIAN(amount * 2) FROM orders WHERE customer IS NOT NULL \
             GROUP BY customer ORDER BY customer"
        )
        .1,
        ["10,20", "20,20", "30,100"]
    );
    for (sql, message) in [
        (
            "SELECT MEDIAN(id) FROM customers WHERE name = 'x' OR MEDIAN(name) > 1",
            "aggregate",
        ),
        ("SELECT QUANTILE_CONT(amount, 2) FROM orders", "from 0 to 1"),
        (
            "SELECT QUANTILE_CONT(amount) FROM orders",
            "takes a column and a fraction",
        ),
        ("SELECT PERCENTILE_CONT(0.5) FROM orders", "WITHIN GROUP"),
        (
            "SELECT MEDIAN(name) FROM customers",
            "MEDIAN needs a number column",
        ),
    ] {
        let error = format!("{:#}", run(sql, &tables).unwrap_err());
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[test]
fn runs_window_functions() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap();
    // Numbering by a sort of its own, shown in the query's order.
    let (names, numbered) =
        rows("SELECT id, ROW_NUMBER() OVER (ORDER BY amount DESC) AS rn FROM orders ORDER BY id");
    assert_eq!(names, ["id", "rn"]);
    assert_eq!(numbered, ["1,5", "2,4", "3,3", "4,2", "5,1"]);
    // Running totals per partition; NULL is a partition of its own.
    assert_eq!(
        rows(
            "SELECT id, customer, SUM(amount) OVER (PARTITION BY customer ORDER BY id) \
             AS running FROM orders ORDER BY id"
        )
        .1,
        ["1,10,5", "2,20,10", "3,10,20", "4,null,20", "5,30,50"]
    );
    // Calculations with window functions' results, and a whole-table total.
    assert_eq!(
        rows(
            "SELECT id, amount - LAG(amount, 1, 0) OVER (ORDER BY id) AS change, \
             ROUND(amount * 100 / SUM(amount) OVER (), 1) AS share FROM orders ORDER BY id"
        )
        .1,
        ["1,5,5", "2,5,10", "3,5,15", "4,5,20", "5,30,50"]
    );
    // Ties share a rank; NULLs sort last.
    assert_eq!(
        rows(
            "SELECT id, RANK() OVER (ORDER BY customer) AS r, \
             DENSE_RANK() OVER (ORDER BY customer) AS d FROM orders ORDER BY id"
        )
        .1,
        ["1,1,1", "2,3,2", "3,1,1", "4,5,4", "5,4,3"]
    );
    // A moving average over the row and the one before it.
    assert_eq!(
        rows(
            "SELECT AVG(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             FROM orders ORDER BY id"
        ),
        (
            vec![
                "AVG(amount) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
                    .to_owned()
            ],
            ["5", "7.5", "12.5", "17.5", "35"]
                .map(str::to_owned)
                .to_vec()
        )
    );
    // WHERE filters before the window functions number the rows.
    assert_eq!(
        rows(
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) FROM orders WHERE amount > 10 \
             ORDER BY id"
        )
        .1,
        ["3,1", "4,2", "5,3"]
    );
    // The top row per partition, filtered in an outer query.
    assert_eq!(
        rows(
            "SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY customer \
             ORDER BY amount DESC) AS rn FROM orders) AS ranked WHERE rn = 1 ORDER BY id"
        )
        .1,
        ["2", "3", "4", "5"]
    );
    // Over grouped rows from WITH, and over joined tables.
    assert_eq!(
        rows(
            "WITH totals AS (SELECT customer, SUM(amount) AS total FROM orders \
             GROUP BY customer) \
             SELECT customer, RANK() OVER (ORDER BY total DESC) AS place FROM totals \
             ORDER BY place, customer"
        )
        .1,
        ["30,1", "10,2", "null,2", "20,4"]
    );
    assert_eq!(
        rows(
            "SELECT o.id, c.name, COUNT(*) OVER (PARTITION BY c.name) AS n FROM orders o \
             JOIN customers c ON o.customer = c.id ORDER BY o.id"
        )
        .1,
        ["1,Ann,2", "2,Bo,1", "3,Ann,2", "5,Cy,1"]
    );
    // No column read: one is read for the row count.
    assert_eq!(
        rows("SELECT ROW_NUMBER() OVER () AS n FROM orders ORDER BY n DESC LIMIT 2").1,
        ["5", "4"]
    );
    for (sql, message) in [
        (
            "SELECT id FROM orders WHERE ROW_NUMBER() OVER (ORDER BY id) = 1",
            "work only in the SELECT list",
        ),
        (
            "SELECT SUM(ROW_NUMBER() OVER (ORDER BY id)) OVER () FROM orders",
            "work only in the SELECT list",
        ),
        (
            "SELECT customer, COUNT(*) OVER () FROM orders GROUP BY customer",
            "can't be combined with GROUP BY",
        ),
        (
            "SELECT NTILE(4) OVER (ORDER BY id) FROM orders",
            "not a window function",
        ),
        (
            "SELECT MEDIAN(amount) OVER () FROM orders",
            "window aggregates are COUNT, SUM, AVG, MIN and MAX",
        ),
        (
            "SELECT LAG(amount, 2000) OVER (ORDER BY id) FROM orders",
            "offset is a whole number from 0 to 1000",
        ),
        (
            "SELECT LAG(amount, 1, 'x') OVER (ORDER BY id) FROM orders",
            "LAG's default x is not a Float64 value",
        ),
        (
            "SELECT SUM(amount) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND \
             UNBOUNDED FOLLOWING) FROM orders",
            "window frame is not supported",
        ),
        (
            "SELECT SUM(name) OVER () FROM customers",
            "SUM needs a number column",
        ),
        (
            "SELECT ROW_NUMBER() OVER w FROM orders WINDOW w AS (ORDER BY id)",
            "not supported",
        ),
    ] {
        let error = format!("{:#}", run(sql, &tables).unwrap_err());
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[test]
fn calculates_with_text_and_dates() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap().1;
    assert_eq!(
        rows("SELECT REPLACE(name, 'n', 'N') FROM customers ORDER BY 1"),
        ["ANN", "Bo", "Cy"]
    );
    assert_eq!(
        rows(
            "SELECT DATE_TRUNC('month', DATE '2024-02-29'), \
             DATE '2024-01-31' + INTERVAL '1 month', \
             DATE '2024-01-31' - INTERVAL 1 DAY, \
             DATE '2024-01-01' + INTERVAL '36 hours', \
             DATE_DIFF('month', DATE '2023-11-30', DATE '2024-02-01'), \
             DATE_DIFF('day', TIMESTAMP '2024-03-01 23:00:00', TIMESTAMP '2024-03-02 01:00:00') \
             FROM customers LIMIT 1"
        ),
        ["2024-02-01,2024-02-29,2024-01-30,2024-01-02T12:00:00,3,1"]
    );
    // NOW and CURRENT_DATE are the same for every row, and in the past of nothing here.
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM orders WHERE NOW() > TIMESTAMP '2020-01-01 00:00:00' \
             AND CURRENT_DATE >= DATE '2020-01-01'"
        ),
        ["5"]
    );
    for (sql, message) in [
        (
            "SELECT DATE_TRUNC('fortnight', DATE '2024-01-01') FROM orders",
            "not a date unit",
        ),
        (
            "SELECT DATE_TRUNC(amount, DATE '2024-01-01') FROM orders",
            "unit in quotes",
        ),
        (
            "SELECT DATE_TRUNC('day', amount) FROM orders",
            "needs a date or timestamp",
        ),
        (
            "SELECT amount + INTERVAL '1 day' FROM orders",
            "needs a date or timestamp",
        ),
        ("SELECT INTERVAL '1 day' FROM orders", "not on its own"),
        (
            "SELECT REPLACE(name, 'a') FROM customers",
            "takes 3 arguments",
        ),
    ] {
        let error = format!("{:#}", run(sql, &tables).unwrap_err());
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[test]
fn unions_queries_and_names_subqueries_with_with() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap();
    // UNION ALL keeps every row; types are widened to hold both (Int32 and Int64).
    let (names, all) = rows(
        "SELECT id FROM customers UNION ALL SELECT customer FROM orders \
         WHERE customer IS NOT NULL ORDER BY 1",
    );
    assert_eq!(names, ["id"]);
    assert_eq!(all, ["10", "10", "10", "20", "20", "30", "30"]);
    // UNION keeps each row once, and takes ORDER BY and LIMIT.
    assert_eq!(
        rows(
            "SELECT id FROM customers UNION SELECT customer FROM orders \
             WHERE customer IS NOT NULL ORDER BY id DESC LIMIT 2"
        )
        .1,
        ["30", "20"]
    );
    // A union can be read like a table.
    assert_eq!(
        rows(
            "SELECT COUNT(*) FROM (SELECT name FROM customers UNION ALL \
             SELECT name FROM customers) AS both_lists"
        )
        .1,
        ["6"]
    );
    // WITH: names used by later names and by the query, in FROM and JOIN.
    assert_eq!(
        rows(
            "WITH big AS (SELECT id, customer, amount FROM orders WHERE amount >= 15), \
             named AS (SELECT big.id AS order_id, c.name FROM big \
             JOIN customers c ON big.customer = c.id) \
             SELECT name, order_id FROM named ORDER BY order_id"
        )
        .1,
        ["Ann,3", "Cy,5"]
    );
    assert_eq!(
        rows(
            "WITH ann AS (SELECT id FROM customers WHERE name = 'Ann') \
             SELECT id FROM orders WHERE customer IN (SELECT id FROM ann) ORDER BY id"
        )
        .1,
        ["1", "3"]
    );
    for (sql, message) in [
        (
            "SELECT id FROM orders INTERSECT SELECT id FROM customers",
            "INTERSECT is not supported",
        ),
        (
            "SELECT id, amount FROM orders UNION SELECT id FROM customers",
            "same number of columns",
        ),
        (
            "SELECT amount FROM orders UNION SELECT name FROM customers",
            "no type holds both",
        ),
        (
            "SELECT id FROM orders UNION SELECT id FROM customers UNION ALL SELECT 1 FROM orders",
            "mixes UNION and UNION ALL",
        ),
        (
            "WITH RECURSIVE t AS (SELECT 1) SELECT * FROM t",
            "RECURSIVE",
        ),
        (
            "WITH t(a) AS (SELECT id FROM orders) SELECT * FROM t",
            "name(columns)",
        ),
    ] {
        let error = format!("{:#}", run(sql, &tables).unwrap_err());
        assert!(error.contains(message), "{sql}: {error}");
    }
}

#[test]
fn runs_subqueries() {
    let (_directory, tables) = tables();
    let rows = |sql: &str| run(sql, &tables).unwrap().1;
    assert_eq!(
        rows(
            "SELECT id FROM orders WHERE customer IN (SELECT id FROM customers WHERE name < 'C') ORDER BY id"
        ),
        ["1", "2", "3"]
    );
    assert_eq!(
        rows(
            "SELECT id FROM orders WHERE customer NOT IN (SELECT id FROM customers WHERE name = 'Ann')"
        ),
        ["2", "5"]
    );
    assert_eq!(
        rows("SELECT id FROM orders WHERE amount > (SELECT AVG(amount) FROM orders) ORDER BY id"),
        ["5"]
    );
    assert_eq!(
        rows("SELECT name FROM (SELECT * FROM customers WHERE id > 10) AS c ORDER BY name"),
        ["Bo", "Cy"]
    );
    assert_eq!(
        rows(
            "SELECT c.name, big.id FROM (SELECT id, customer FROM orders WHERE amount >= 15) big \
              JOIN customers c ON big.customer = c.id ORDER BY big.id"
        ),
        ["Ann,3", "Cy,5"]
    );
    // A subquery comparison that finds no row compares with NULL: nothing passes.
    assert!(
        rows("SELECT id FROM orders WHERE amount = (SELECT MAX(amount) FROM orders WHERE id > 99)")
            .is_empty()
    );
}

#[test]
fn explains_what_joins_and_subqueries_cannot_do() {
    let (_directory, tables) = tables();
    let error = |sql: &str| format!("{:#}", run(sql, &tables).err().unwrap());
    assert!(
        error("SELECT id FROM orders o JOIN customers c ON o.customer = c.id")
            .contains("more than one table"),
    );
    assert!(
        error("SELECT o.id FROM orders o JOIN customers c ON o.customer = c.name")
            .contains("types must match"),
    );
    assert!(
        error("SELECT o.id FROM orders o JOIN orders o ON o.id = o.id")
            .contains("give one an alias"),
    );
    assert!(error("SELECT id FROM missing").contains("unknown table missing"));
    assert!(
        error("SELECT id FROM orders WHERE amount > (SELECT amount FROM orders)")
            .contains("more than one row"),
    );
    assert!(
        error("SELECT id FROM orders WHERE customer IN (SELECT id, name FROM customers)")
            .contains("exactly one column"),
    );
    assert!(
        error("SELECT id FROM orders WHERE id = 1 OR customer IN (SELECT id FROM customers)")
            .contains("can't be combined with OR"),
    );
    let deep = "SELECT id FROM orders WHERE id IN (SELECT id FROM orders WHERE id IN \
                (SELECT id FROM orders WHERE id IN (SELECT id FROM orders WHERE id IN \
                (SELECT id FROM orders))))";
    assert!(error(deep).contains("nest at most"));
}

#[test]
fn reads_a_table_through_its_filter() {
    let (_directory, tables) = tables();
    let tables = tables.filtered("orders", FilterExpr::parse("amount >= 15").unwrap());
    let rows = |sql: &str| run(sql, &tables).unwrap().1;
    // A direct query, and one with a WHERE of its own on top.
    assert_eq!(rows("SELECT COUNT(*) FROM orders"), ["3"]);
    assert_eq!(
        rows("SELECT id FROM orders WHERE id < 5 ORDER BY id"),
        ["3", "4"]
    );
    // A prepared query: a calculation grouped, and a join.
    assert_eq!(
        rows("SELECT amount > 18 AS big, COUNT(*) FROM orders GROUP BY amount > 18 ORDER BY 1"),
        ["false,1", "true,2"]
    );
    assert_eq!(
        rows("SELECT c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY 1"),
        ["Ann", "Cy"]
    );
    // Other tables are read whole.
    assert_eq!(rows("SELECT COUNT(*) FROM customers"), ["3"]);
}

/// Four events whose `payload` struct holds a user, a country and a `geo`
/// struct; the third event's payload is null.
fn events() -> (TempDir, Tables) {
    use arrow_array::StructArray;
    use arrow_schema::Fields;
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("events.parquet");
    let geo_fields = Fields::from(vec![Field::new("lat", DataType::Float64, true)]);
    let geo = StructArray::new(
        geo_fields.clone(),
        vec![Arc::new(Float64Array::from(vec![40.4, 52.5, 0.0, 41.7]))],
        None,
    );
    let payload_fields = Fields::from(vec![
        Field::new("user", DataType::Utf8, true),
        Field::new("country", DataType::Utf8, true),
        Field::new("geo", DataType::Struct(geo_fields), true),
    ]);
    let payload = StructArray::new(
        payload_fields,
        vec![
            Arc::new(StringArray::from(vec!["ann", "bo", "cy", "di"])),
            Arc::new(StringArray::from(vec![
                Some("AZ"),
                Some("DE"),
                Some("AZ"),
                None,
            ])),
            Arc::new(geo),
        ],
        Some(vec![true, true, false, true].into()),
    );
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef,
        ),
        ("payload", Arc::new(payload)),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let source = Arc::new(ParquetSource::open(path).unwrap());
    let tables = Tables::new(Arc::clone(&source)).with("events", source);
    (directory, tables)
}

#[test]
fn reads_struct_fields_anywhere_a_column_can_be_named() {
    let (_directory, tables) = events();
    let (names, rows) = run("SELECT id, payload.user FROM events", &tables).unwrap();
    assert_eq!(names, ["id", "payload.user"]);
    // A null struct makes its fields null.
    assert_eq!(rows, ["1,ann", "2,bo", "3,null", "4,di"]);
    let (_, rows) = run(
        "SELECT id FROM events WHERE payload.country = 'AZ'",
        &tables,
    )
    .unwrap();
    assert_eq!(rows, ["1"]);
    let (_, rows) = run(
        "SELECT payload.country, COUNT(*) FROM events GROUP BY payload.country \
         ORDER BY payload.country",
        &tables,
    )
    .unwrap();
    assert_eq!(rows, ["AZ,1", "DE,1", "null,2"]);
    let (_, rows) = run(
        "SELECT id FROM events ORDER BY payload.user DESC LIMIT 2",
        &tables,
    )
    .unwrap();
    assert_eq!(rows, ["4", "2"]);
    // Deeper fields, after a table's alias; brackets and quotes read fields too.
    let (_, rows) = run(
        "SELECT e.payload.geo.lat, (payload).geo['lat'] AS lat FROM events AS e WHERE id = 2",
        &tables,
    )
    .unwrap();
    assert_eq!(rows, ["52.5,52.5"]);
    // A table's name still comes first.
    let (_, rows) = run("SELECT events.id FROM events WHERE id = 4", &tables).unwrap();
    assert_eq!(rows, ["4"]);
}

#[test]
fn explains_fields_that_cannot_be_read() {
    let (_directory, tables) = events();
    let error = |sql: &str| format!("{:#}", run(sql, &tables).unwrap_err());
    let missing = error("SELECT payload.age FROM events");
    assert!(missing.contains("no field age"), "{missing}");
    assert!(missing.contains("user, country, geo"), "{missing}");
    let plain = error("SELECT id.x FROM events");
    assert!(plain.contains("only a struct has fields"), "{plain}");
    let item = error("SELECT payload[1] FROM events");
    assert!(item.contains("list items and map keys"), "{item}");
}
