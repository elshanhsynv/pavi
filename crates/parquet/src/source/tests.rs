use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Date32Array, Int32Array, LargeListArray, ListArray, RecordBatch, StringArray,
    StructArray, TimestampMillisecondArray,
    builder::{Int32Builder, MapBuilder, StringBuilder},
    types::Int32Type,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
use tempfile::TempDir;

use super::group::encode_key_at;
use super::*;
use crate::{NullOrder, SortDirection};

impl ParquetSource {
    /// [`ParquetSource::read_sorted`], with a spilled merge read to the end.
    fn read_sorted_all(
        &self,
        filter: Option<&FilterExpr>,
        projection: &Projection,
        sort: &[SortSpec],
        budget: SortBudget,
        limit: Option<usize>,
        checkpoint: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<RecordBatch>> {
        self.read_sorted(filter, projection, sort, budget, limit, checkpoint)
            .map(drain)
    }
}

/// Every row a sort gives, draining a spilled merge.
fn drain(output: SortOutput) -> Vec<RecordBatch> {
    match output {
        SortOutput::InMemory(batches) => batches,
        SortOutput::Spilled(mut merge) => {
            let mut batches = Vec::new();
            loop {
                let (more, finished) = merge.next_rows(100_000, &|| false).unwrap();
                batches.extend(more);
                if finished {
                    return batches;
                }
            }
        }
    }
}

fn test_file() -> (TempDir, PathBuf) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("test.parquet");
    let file = File::create(&path).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("value", DataType::Int32, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(3))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();

    for start in [0, 3] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(start..start + 3)),
                Arc::new(Int32Array::from_iter_values(
                    (start..start + 3).map(|value| value * 10),
                )),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }

    writer.close().unwrap();
    (dir, path)
}

/// A 9-byte unknown footer field, `list<bool>` claiming i32::MAX elements, made the parquet
/// crate spin for ~5 s per field while skipping it (found by the `parquet_file` fuzz target).
#[test]
fn rejects_footer_collections_claiming_more_elements_than_bytes() {
    let (_dir, path) = test_file();
    assert!(ParquetSource::open(&path).is_ok());

    let bytes = std::fs::read(&path).unwrap();
    let n = bytes.len();
    let footer_len = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
    let mut footer = bytes[n - 8 - footer_len..n - 8].to_vec();
    assert_eq!(footer.pop(), Some(0x00), "FileMetaData stop byte");
    // Unknown field 100 (long form), list<bool> with i32::MAX elements, then stop.
    footer.extend([0x09, 0xC8, 0x01, 0xF1, 0xFF, 0xFF, 0xFF, 0xFF, 0x07, 0x00]);
    let mut forged = bytes[..n - 8 - footer_len].to_vec();
    forged.extend(&footer);
    forged.extend(u32::try_from(footer.len()).unwrap().to_le_bytes());
    forged.extend(b"PAR1");
    std::fs::write(&path, forged).unwrap();

    let started = std::time::Instant::now();
    let error = ParquetSource::open(&path).err().unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "took {:?}",
        started.elapsed()
    );
    assert!(
        format!("{error:#}").contains("claims 2147483647 elements"),
        "{error:#}"
    );
}

/// The parquet crate sizes a dictionary from its page header's `num_values` before decoding;
/// fuzzing found 20-byte pages claiming 1.5 billion values (a 5.9 GB allocation).
#[test]
fn rejects_dictionary_pages_claiming_more_values_than_bytes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("dictionary.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("i", DataType::Int32, false)]));
    let values: ArrayRef = Arc::new(Int32Array::from(vec![7, 8, 7, 8]));
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
    let batch = RecordBatch::try_new(schema, vec![values]).unwrap();
    for _ in 0..2 {
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let source = ParquetSource::open(&path).unwrap();
    let rows = |source: &ParquetSource, count| {
        source
            .read_window(0, count, &Projection::all(1))
            .map(|batch| batch.num_rows())
    };
    assert_eq!(rows(&source, 8).unwrap(), 8);

    // PageHeader … 7: DictionaryPageHeader { 1: num_values = 2 } is `4C 15 04`. Claim 63
    // values instead (zigzag 0x7E keeps the byte length) in a page that holds 8 bytes.
    // The second row group's page, which one reader reaches after the first's.
    let column = source.files[0].metadata.row_group(1).column(0);
    let offset = usize::try_from(column.dictionary_page_offset().unwrap()).unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    let at = offset
        + bytes[offset..offset + 32]
            .windows(3)
            .position(|window| window == [0x4C, 0x15, 0x04])
            .unwrap();
    bytes[at + 2] = 0x7E;
    std::fs::write(&path, bytes).unwrap();

    let source = ParquetSource::open(&path).unwrap();
    assert_eq!(rows(&source, 4).unwrap(), 4);
    // Again: a chunk that failed is not taken for checked.
    for _ in 0..2 {
        let message = format!("{:#}", rows(&source, 8).unwrap_err());
        assert!(
            message.contains("dictionary page claims 63 values but holds only 8 bytes"),
            "{message}"
        );
    }
}

#[test]
fn decoder_panics_become_errors_and_stop_the_reader() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef],
    )
    .unwrap();
    let mut calls = 0;
    let decoder = std::iter::from_fn(move || {
        calls += 1;
        match calls {
            1 => Some(Ok::<_, anyhow::Error>(batch.clone())),
            2 => panic!("Decoder for dict should have been set"),
            _ => Some(Ok(batch.clone())),
        }
    });
    let mut reader = GuardedReader::new(decoder);

    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 2);
    let error = reader.next().unwrap().unwrap_err();
    assert_eq!(
        error.to_string(),
        "malformed Parquet data: Decoder for dict should have been set"
    );
    assert!(
        reader.next().is_none(),
        "a panicked decoder is not polled again"
    );
}

/// A footer whose row groups claim 5, -6 and 2 rows made the `parquet` reader overflow when it
/// added them up (found by the `parquet_file` fuzz target). The check rejects it at open.
#[test]
fn rejects_row_groups_with_a_negative_or_overflowing_row_count() {
    use parquet::file::metadata::ParquetMetaDataBuilder;

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("groups.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(&path).unwrap(),
        schema.clone(),
        Some(properties),
    )
    .unwrap();
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5]));
    writer
        .write(&RecordBatch::try_new(schema, vec![values]).unwrap())
        .unwrap();
    writer.close().unwrap();
    let loaded =
        ArrowReaderMetadata::load(&File::open(&path).unwrap(), ArrowReaderOptions::new()).unwrap();
    let original = loaded.metadata().clone();
    assert_eq!(original.num_row_groups(), 3);
    assert!(super::open::check_row_counts(&original).is_ok());

    let with_counts = |counts: [i64; 3]| {
        let groups = original
            .row_groups()
            .iter()
            .zip(counts)
            .map(|(group, rows)| {
                group
                    .clone()
                    .into_builder()
                    .set_num_rows(rows)
                    .build()
                    .unwrap()
            })
            .collect();
        ParquetMetaDataBuilder::from(original.as_ref().clone())
            .set_row_groups(groups)
            .build()
    };
    let negative = super::open::check_row_counts(&with_counts([5, -6, 2])).unwrap_err();
    assert!(
        negative.to_string().contains("row group 1 claims -6 rows"),
        "{negative}"
    );
    let overflow = super::open::check_row_counts(&with_counts([i64::MAX, 1, 0])).unwrap_err();
    assert!(overflow.to_string().contains("more than"), "{overflow}");
}

/// Regression for a `parquet_file` fuzz crash: an embedded Arrow schema whose integer
/// width is invalid ("Int type with bit width of 524288"). arrow-rs 59 panicked on it;
/// 60 returns an error. Either way PAVI opens the file using the Parquet schema.
#[test]
fn opens_files_whose_embedded_arrow_schema_is_corrupt() {
    use arrow_array::Int16Array;
    use base64::{Engine as _, engine::general_purpose::STANDARD};

    let dir = TempDir::new().unwrap();
    let path = dir.path().join("hint.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int16, false)]));
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
    let values: ArrayRef = Arc::new(Int16Array::from(vec![1, 2, 3]));
    writer
        .write(&RecordBatch::try_new(schema, vec![values]).unwrap())
        .unwrap();
    writer.close().unwrap();

    let original = std::fs::read(&path).unwrap();
    let metadata =
        ArrowReaderMetadata::load(&File::open(&path).unwrap(), ArrowReaderOptions::new()).unwrap();
    let hint = metadata
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .unwrap()
        .iter()
        .find(|entry| entry.key == "ARROW:schema")
        .and_then(|entry| entry.value.clone())
        .unwrap();
    let ipc = STANDARD.decode(&hint).unwrap();
    let hint_at = original
        .windows(hint.len())
        .position(|window| window == hint.as_bytes())
        .unwrap();

    // Set the Int16 column's bit width to the value the fuzzer found. The hint keeps its
    // byte length, so the footer stays valid. Keep the patch that arrow-rs rejects (it
    // must return an error, not panic).
    let hint_rejected = (0..ipc.len().saturating_sub(3))
        .filter(|&at| ipc[at..at + 4] == 16_i32.to_le_bytes())
        .any(|at| {
            let mut forged = ipc.clone();
            forged[at..at + 4].copy_from_slice(&524_288_i32.to_le_bytes());
            let mut bytes = original.clone();
            bytes[hint_at..hint_at + hint.len()]
                .copy_from_slice(STANDARD.encode(&forged).as_bytes());
            std::fs::write(&path, &bytes).unwrap();
            ArrowReaderMetadata::load(&File::open(&path).unwrap(), ArrowReaderOptions::new())
                .is_err()
        });
    assert!(hint_rejected, "no patch made arrow-rs reject the hint");

    let source = ParquetSource::open(&path).unwrap();
    assert_eq!(source.schema().field(0).data_type(), &DataType::Int16);
    let batch = source.read_window(0, 3, &Projection::all(1)).unwrap();
    assert_eq!(batch.num_rows(), 3);
}

#[test]
fn filters_and_reports_statistics_for_large_unsigned_values() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("unsigned.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("u32", DataType::UInt32, false),
        Field::new("u64", DataType::UInt64, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let high = (1_u64 << 63) + 5;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt32Array::from(vec![
                3_000_000_000,
                3_000_000_001,
                5,
                6,
                5,
                3_000_000_002,
            ])),
            Arc::new(UInt64Array::from(vec![high, high + 1, 5, 6, 5, high + 2])),
        ],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    assert_eq!(source.row_groups().len(), 3);
    let projection = Projection::all(source.column_count());
    let count = |expression: &str| {
        source
            .read_filtered_window(&FilterExpr::parse(expression).unwrap(), 0, 100, &projection)
            .unwrap()
            .num_rows()
    };
    assert_eq!(count("u32 > 2999999999"), 3);
    assert_eq!(count("u32 == 3000000001"), 1);
    assert_eq!(count("u32 < 10"), 3);
    assert_eq!(count(&format!("u64 > {}", 1_u64 << 63)), 3);
    assert_eq!(count(&format!("u64 == {}", high + 1)), 1);
    assert_eq!(count("u64 < 10"), 3);

    let statistics = |column: usize, row_group: usize| {
        source.metadata().columns()[column].row_group_statistics[row_group]
            .clone()
            .unwrap()
    };
    assert_eq!(statistics(0, 0).min.as_deref(), Some("3000000000"));
    assert_eq!(statistics(0, 0).max.as_deref(), Some("3000000001"));
    assert_eq!(statistics(0, 2).min.as_deref(), Some("5"));
    assert_eq!(statistics(0, 2).max.as_deref(), Some("3000000002"));
    assert_eq!(statistics(1, 0).min, Some(high.to_string()));
    assert_eq!(statistics(1, 2).max, Some((high + 2).to_string()));
}

#[test]
fn reports_readable_statistics_for_dates_timestamps_and_decimals() {
    use arrow_array::Decimal128Array;

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("typed-stats.parquet");
    let batch = RecordBatch::try_from_iter(vec![
        (
            "day",
            Arc::new(Date32Array::from(vec![19_000, 19_010])) as ArrayRef,
        ),
        (
            "at",
            Arc::new(TimestampMillisecondArray::from(vec![1_000, 61_000]).with_timezone("+01:00")),
        ),
        (
            // Precision 10 is stored as INT64.
            "price",
            Arc::new(
                Decimal128Array::from(vec![-5, 12_345])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
        (
            // Precision 25 is stored as a fixed-length byte array.
            "big",
            Arc::new(
                Decimal128Array::from(vec![-12_345, 10_i128.pow(20)])
                    .with_precision_and_scale(25, 3)
                    .unwrap(),
            ),
        ),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    let range = |column: usize| {
        let statistics = source.metadata().columns()[column].row_group_statistics[0]
            .clone()
            .unwrap();
        (statistics.min.unwrap(), statistics.max.unwrap())
    };
    assert_eq!(range(0), ("2022-01-08".into(), "2022-01-18".into()));
    assert_eq!(
        range(1),
        (
            "1970-01-01T01:00:01+01:00".into(),
            "1970-01-01T01:01:01+01:00".into()
        )
    );
    assert_eq!(range(2), ("-0.05".into(), "123.45".into()));
    assert_eq!(
        range(3),
        ("-12.345".into(), "100000000000000000.000".into())
    );
}

#[test]
fn sorts_aggregates_and_filters_every_comparable_type() {
    use arrow_array::{BooleanArray, LargeStringArray, StringViewArray};

    use crate::value::format_cell;

    let directory = TempDir::new().unwrap();
    let path = directory.path().join("comparable.parquet");
    let start = 1_700_000_000_000_i64; // 2023-11-14T23:13:20+01:00
    let batch = RecordBatch::try_from_iter(vec![
        (
            "name",
            Arc::new(LargeStringArray::from(vec!["b", "a", "b", "a", "c"])) as ArrayRef,
        ),
        (
            "view",
            Arc::new(StringViewArray::from(vec![
                "kiwi", "apple", "banana", "cherry", "date",
            ])),
        ),
        (
            "day",
            Arc::new(Date32Array::from(vec![
                19_000, 19_001, 19_002, 19_003, 19_004,
            ])),
        ),
        (
            "at",
            Arc::new(
                TimestampMillisecondArray::from_iter_values(
                    (0..5).map(|hour| start + hour * 3_600_000),
                )
                .with_timezone("Europe/Berlin"),
            ),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from(vec![true, false, true, false, true])),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let source = ParquetSource::open(path).unwrap();
    assert_eq!(source.schema().field(0).data_type(), &DataType::LargeUtf8);
    assert_eq!(source.schema().field(1).data_type(), &DataType::Utf8View);
    let all = Projection::all(source.column_count());
    let cells = |batch: &RecordBatch, column: usize| {
        (0..batch.num_rows())
            .map(|row| format_cell(batch.column(column).as_ref(), row))
            .collect::<Vec<_>>()
    };

    // GROUP BY a LargeUtf8 column with MIN over a zoned timestamp and MAX over Utf8View.
    let grouped = source
        .read_aggregated(
            None,
            &AggregateSpec::grouped(
                0,
                vec![
                    AggregateExpr::count_all(),
                    AggregateExpr::min(3),
                    AggregateExpr::max(1),
                ],
            )
            .unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(cells(&grouped, 0), ["b", "a", "c"]);
    assert_eq!(cells(&grouped, 1), ["2", "2", "1"]);
    assert_eq!(
        cells(&grouped, 2),
        [
            "2023-11-14T23:13:20+01:00",
            "2023-11-15T00:13:20+01:00",
            "2023-11-15T03:13:20+01:00"
        ]
    );
    assert_eq!(cells(&grouped, 3), ["kiwi", "cherry", "date"]);
    let minimum = source
        .read_aggregated(
            None,
            &AggregateSpec::new(vec![AggregateExpr::min(0)]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(minimum.schema().field(0).data_type(), &DataType::LargeUtf8);
    assert_eq!(cells(&minimum, 0), ["a"]);

    // Sorting by Utf8View and by a zoned timestamp.
    let sort = |column: usize, direction: SortDirection| {
        let batches = source
            .read_sorted_all(
                None,
                &Projection::columns(vec![column], source.column_count()).unwrap(),
                &[SortSpec::new(column, direction, NullOrder::Last)],
                SortBudget::default(),
                None,
                &|_| false,
            )
            .unwrap();
        cells(&batches[0], 0)
    };
    assert_eq!(
        sort(1, SortDirection::Ascending),
        ["apple", "banana", "cherry", "date", "kiwi"]
    );
    assert_eq!(
        sort(3, SortDirection::Descending)[0],
        "2023-11-15T03:13:20+01:00"
    );

    // Filters on dates, zoned timestamps (local time unless an offset is given) and Utf8View.
    let count = |expression: &str| {
        source
            .read_filtered_window(&FilterExpr::parse(expression).unwrap(), 0, 100, &all)
            .unwrap()
            .num_rows()
    };
    assert_eq!(count("day >= 2022-01-10"), 3);
    assert_eq!(count("day == 2022-01-08"), 1);
    assert_eq!(count("day > 2030-01-01"), 0);
    assert_eq!(count("at < 2023-11-15T01:00:00"), 2);
    assert_eq!(count("at == 2023-11-15T00:13:20+01:00"), 1);
    assert_eq!(count("at >= 2023-11-14T22:13:20Z"), 5);
    assert_eq!(count("view contains an"), 1);
    assert_eq!(count("view > c"), 3);
    assert_eq!(count("name == b"), 2);

    let error = |expression: &str| {
        source
            .validate_filter(&FilterExpr::parse(expression).unwrap())
            .unwrap_err()
            .to_string()
    };
    assert!(error("day == tomorrow").contains("is not a date"));
    assert!(error("at > soon").contains("is not a timestamp"));
    assert!(error("day contains 2022").contains("only supported for text"));
    assert!(error("flag > true").contains("only support == and !="));
}

fn numbered_file(rows: i32, row_group_rows: usize) -> (TempDir, ParquetSource) {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("numbered.parquet");
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..rows)) as ArrayRef,
        ),
        (
            "bucket",
            Arc::new(Int32Array::from_iter_values((0..rows).map(|id| id % 7))),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(row_group_rows))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, ParquetSource::open(path).unwrap())
}

/// Writes ids `range` as one Parquet file at `root/relative`.
fn write_ids(root: &Path, relative: &str, range: std::ops::Range<i32>, nullable: bool) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "id",
        DataType::Int32,
        nullable,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from_iter_values(range))],
    )
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(2048))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

fn texts(batch: &RecordBatch, column: usize) -> Vec<String> {
    (0..batch.num_rows())
        .map(|row| {
            crate::value::scalar_text(batch.column(column).as_ref(), row)
                .unwrap()
                .unwrap_or_else(|| "null".to_string())
        })
        .collect()
}

#[test]
fn reads_a_partitioned_folder_as_one_table() {
    let directory = TempDir::new().unwrap();
    let root = directory.path();
    write_ids(root, "year=2023/region=east/a.parquet", 0..5000, false);
    write_ids(root, "year=2023/region=west/b.parquet", 5000..6000, true);
    write_ids(root, "year=2024/region=east/c.parquet", 6000..9000, false);
    write_ids(
        root,
        "year=2024/region=__HIVE_DEFAULT_PARTITION__/d.parquet",
        9000..9100,
        false,
    );
    std::fs::write(root.join("_SUCCESS"), b"").unwrap();
    let source = ParquetSource::open(root).unwrap();

    // Files in name order: a, b, d (`_` sorts before `e`), c.
    assert!(source.is_folder());
    assert_eq!(source.file_count(), 4);
    assert_eq!(source.row_count(), 9100);
    assert_eq!(source.partition_column_names(), ["year", "region"]);
    let schema = source.schema();
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert_eq!(schema.field(2).data_type(), &DataType::Utf8);
    assert!(schema.field(0).is_nullable(), "nullable in one file");
    assert_eq!(source.row_groups().len(), 3 + 1 + 1 + 2);

    // A window across two files, and one ending in the null partition.
    let all = Projection::all(3);
    let window = source.read_window(4998, 4, &all).unwrap();
    assert_eq!(texts(&window, 0), ["4998", "4999", "5000", "5001"]);
    assert_eq!(texts(&window, 2), ["east", "east", "west", "west"]);
    let window = source.read_window(5998, 4, &all).unwrap();
    assert_eq!(texts(&window, 0), ["5998", "5999", "9000", "9001"]);
    assert_eq!(texts(&window, 1), ["2023", "2023", "2024", "2024"]);
    assert_eq!(texts(&window, 2), ["west", "west", "null", "null"]);
    // Only a partition column.
    let page = source
        .read_window(6098, 4, &Projection::columns(vec![2], 3).unwrap())
        .unwrap();
    assert_eq!(texts(&page, 0), ["null", "null", "east", "east"]);
    assert_eq!(
        source.metadata().columns()[1].row_group_statistics[0]
            .as_ref()
            .and_then(|statistics| statistics.min.clone()),
        Some("2023".to_string())
    );

    // A filter on a partition column reads only that partition's file.
    let scanned = std::cell::RefCell::new(Vec::new());
    let west = source
        .read_filtered_from(
            &FilterExpr::parse("region == west").unwrap(),
            0,
            10_000,
            &all,
            &|row| {
                scanned.borrow_mut().push(row);
                false
            },
        )
        .unwrap();
    assert_eq!(west.batch.num_rows(), 1000);
    // Read: `west` (rows 5000..6000) and the null region (6000..6100), whose
    // statistics have no min/max. Skipped: every `east` file.
    assert!(
        scanned
            .borrow()
            .iter()
            .all(|row| (5000..6100).contains(row))
    );
    let late = source
        .read_filtered_window(
            &FilterExpr::parse("year == 2024 AND id < 9050").unwrap(),
            0,
            10_000,
            &all,
        )
        .unwrap();
    assert_eq!(late.num_rows(), 3000 + 50);
    let unknown = source
        .read_filtered_window(
            &FilterExpr::parse("region IS NULL").unwrap(),
            0,
            10_000,
            &all,
        )
        .unwrap();
    assert_eq!(unknown.num_rows(), 100);

    // Sort and group by partition columns across files.
    let sorted = source
        .read_sorted_all(
            None,
            &all,
            &[
                SortSpec::new(1, SortDirection::Descending, NullOrder::Last),
                SortSpec::new(0, SortDirection::Ascending, NullOrder::Last),
            ],
            SortBudget::default(),
            Some(2),
            &|_| false,
        )
        .unwrap();
    assert_eq!(texts(&sorted[0], 0), ["6000", "6001"]);
    let grouped = source
        .read_aggregated(
            None,
            &AggregateSpec::grouped(1, vec![AggregateExpr::count_all()]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(texts(&grouped, 0), ["2023", "2024"]);
    assert_eq!(texts(&grouped, 1), ["6000", "3100"]);
}

#[test]
fn rejects_folders_whose_column_types_cannot_be_merged() {
    let directory = TempDir::new().unwrap();
    let root = directory.path();
    write_ids(root, "a.parquet", 0..10, false);
    let path = root.join("b.parquet");
    let batch = RecordBatch::try_from_iter(vec![(
        "id",
        Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
    )])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let error = format!("{:#}", ParquetSource::open(root).err().unwrap());
    assert!(error.contains("can't be read as one table"), "{error}");
    assert!(
        error.contains("column id is Utf8 in") && error.contains("but Int32 in"),
        "{error}"
    );

    // A partition key the files also store (as Polars writes them) is read
    // from the files, not added again.
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "id=1/a.parquet", 0..10, false);
    let polars = ParquetSource::open(directory.path()).unwrap();
    assert_eq!(polars.column_count(), 1);
    assert!(polars.partition_column_names().is_empty());
    assert_eq!(
        texts(&polars.read_window(8, 2, &Projection::all(1)).unwrap(), 0),
        ["8", "9"]
    );

    // Cancelled between files.
    assert!(
        ParquetSource::open_cancellable(root, &|_| true)
            .err()
            .unwrap()
            .downcast_ref::<Cancelled>()
            .is_some()
    );
}

#[test]
fn pages_filtered_rows_with_a_resume_cursor() {
    let (_directory, source) = numbered_file(30_000, 10_000);
    assert_eq!(source.row_groups().len(), 3);
    let projection = Projection::columns(vec![0], 2).unwrap();
    let filter = FilterExpr::parse("bucket == 3").unwrap();
    let expected = (0..30_000).filter(|id| id % 7 == 3).collect::<Vec<_>>();

    let mut seen = Vec::new();
    let mut next_row = 0;
    loop {
        let window = source
            .read_filtered_from(&filter, next_row, 1_000, &projection, &|_| false)
            .unwrap();
        assert!(window.next_row > next_row || window.batch.num_rows() == 0);
        // `id` is the row's position, so `rows` must list the same numbers.
        let positions = ids(&window.batch)
            .into_iter()
            .map(|id| u64::try_from(id).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(window.rows, positions);
        seen.extend(ids(&window.batch));
        next_row = window.next_row;
        if next_row == source.row_count() {
            break;
        }
    }
    assert_eq!(seen, expected);

    // Same rows as the offset-based reader.
    let by_offset = source
        .read_filtered_window(&filter, 1_500, 10, &projection)
        .unwrap();
    assert_eq!(ids(&by_offset), expected[1_500..1_510]);

    // Starting part-way through a row group, and after a pruned prefix.
    let middle = source
        .read_filtered_from(&filter, 15_001, 2, &projection, &|_| false)
        .unwrap();
    assert_eq!(ids(&middle.batch), [15_004, 15_011]);
    assert_eq!(middle.next_row, 15_012);
    let late = source
        .read_filtered_from(
            &FilterExpr::parse("id >= 25000").unwrap(),
            0,
            3,
            &projection,
            &|_| false,
        )
        .unwrap();
    assert_eq!(ids(&late.batch), [25_000, 25_001, 25_002]);
    assert_eq!(late.rows, [25_000, 25_001, 25_002]);
    assert_eq!(late.next_row, 25_003);
    assert!(
        source
            .read_filtered_from(&filter, 30_001, 1, &projection, &|_| false)
            .is_err()
    );
}

/// Six rows in row groups of two: an id, a dictionary column, a duration,
/// binary and a narrow Decimal256, each with a null.
fn more_types_file() -> (TempDir, ParquetSource) {
    use arrow_array::{DictionaryArray, DurationMillisecondArray, Int32Array, types::Int32Type};
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("types.parquet");
    // Written as a Decimal256 of 20 digits, as pyarrow can.
    let amounts = arrow_cast::cast(
        &arrow_array::Decimal128Array::from(vec![
            Some(150),
            Some(250),
            None,
            Some(100),
            Some(999),
            Some(250),
        ])
        .with_precision_and_scale(20, 2)
        .unwrap(),
        &DataType::Decimal256(20, 2),
    )
    .unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..6)) as ArrayRef,
        ),
        (
            "cat",
            Arc::new(
                vec![Some("a"), Some("b"), Some("a"), None, Some("c"), Some("b")]
                    .into_iter()
                    .collect::<DictionaryArray<Int32Type>>(),
            ),
        ),
        (
            "d",
            Arc::new(DurationMillisecondArray::from(vec![
                Some(1_000),
                Some(2_000),
                None,
                Some(1_500),
                Some(3_000),
                Some(2_000),
            ])),
        ),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![
                Some(b"hi".as_slice()),
                Some(b"\x00".as_slice()),
                None,
                Some(b"zz".as_slice()),
                Some(b"hi".as_slice()),
                Some(b"a".as_slice()),
            ])),
        ),
        ("amount", amounts),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(
        File::create(&path).unwrap(),
        batch.schema(),
        Some(
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(2))
                .build(),
        ),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, ParquetSource::open(&path).unwrap())
}

#[test]
fn filters_sorts_and_groups_dictionaries_durations_binary_and_wide_decimals() {
    let (_directory, source) = more_types_file();
    assert_eq!(source.row_groups().len(), 3);
    let schema = source.schema();
    // Dictionaries are read as their values; a narrow Decimal256 as Decimal128.
    assert_eq!(schema.field(1).data_type(), &DataType::Utf8);
    assert_eq!(
        schema.field(2).data_type(),
        &DataType::Duration(TimeUnit::Millisecond)
    );
    assert_eq!(schema.field(3).data_type(), &DataType::Binary);
    assert_eq!(schema.field(4).data_type(), &DataType::Decimal128(20, 2));

    let projection = Projection::all(5);
    let matching = |filter: &str| {
        let filter = FilterExpr::parse(filter).unwrap();
        ids(&source
            .read_filtered_window(&filter, 0, 10, &projection)
            .unwrap())
    };
    assert_eq!(matching("cat == 'b'"), [1, 5]);
    assert_eq!(matching("cat LIKE 'a%'"), [0, 2]);
    assert_eq!(matching("cat IS NULL"), [3]);
    // Durations: ISO 8601 as the grid shows them, or a number in the column's unit.
    assert_eq!(matching("d >= PT2S"), [1, 4, 5]);
    assert_eq!(matching("d == 1500"), [3]);
    assert_eq!(matching("d < PT1.5S"), [0]);
    assert_eq!(matching("d == P0DT0.0025S"), Vec::<i32>::new());
    // Binary: hex, with or without 0x, compared byte by byte.
    assert_eq!(matching("bin == 0x6869"), [0, 4]);
    assert_eq!(matching("bin > 61"), [0, 3, 4]);
    assert_eq!(matching("amount > 2.00"), [1, 4, 5]);

    // Grouping, MIN and MAX keep each type.
    let spec = AggregateSpec::grouped_by(
        vec![1],
        vec![
            AggregateExpr::count_all(),
            AggregateExpr::min(2),
            AggregateExpr::max(3),
            AggregateExpr::max(4),
        ],
    )
    .unwrap();
    let grouped = source
        .read_aggregated(None, &spec, GroupBudget::default(), &|_| false)
        .unwrap();
    let text = |column: usize| {
        (0..grouped.num_rows())
            .map(|row| {
                crate::value::scalar_text(grouped.column(column).as_ref(), row)
                    .unwrap()
                    .unwrap_or_else(|| "null".to_owned())
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(text(0), ["a", "b", "null", "c"]);
    assert_eq!(text(1), ["2", "2", "1", "1"]);
    assert_eq!(text(2), ["PT1S", "PT2S", "PT1.5S", "PT3S"]);
    assert_eq!(text(3), ["6869", "61", "7a7a", "6869"]);
    assert_eq!(text(4), ["1.50", "2.50", "1.00", "9.99"]);

    // Sorting by a duration, nulls last, ties in file order.
    let sorted = match source
        .read_sorted(
            None,
            &projection,
            &[SortSpec::new(2, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            None,
            &|_| false,
        )
        .unwrap()
    {
        SortOutput::InMemory(batches) => batches.iter().flat_map(ids).collect::<Vec<_>>(),
        SortOutput::Spilled(_) => panic!("six rows fit in memory"),
    };
    assert_eq!(sorted, [4, 1, 5, 3, 0, 2]);

    for (filter, message) in [
        ("bin == zz", "is not binary"),
        ("d > one hour", "is not a length of time"),
        (
            "bin contains 68",
            "contains is only supported for text columns",
        ),
    ] {
        let error = source
            .validate_filter(&FilterExpr::parse(filter).unwrap())
            .unwrap_err();
        assert!(
            format!("{error:#}").contains(message),
            "{filter}: {error:#}"
        );
    }
}

#[test]
fn counts_filter_matches_per_row_group() {
    // Row groups of 10,000 rows, read in batches that don't line up with them.
    let (_directory, source) = numbered_file(30_000, 10_000);
    let bucket = FilterExpr::parse("bucket == 3").unwrap();
    let counts = source
        .count_matches_by_row_group(&bucket, &|_| false)
        .unwrap();
    let expected = (0..3)
        .map(|group| {
            (group * 10_000..(group + 1) * 10_000)
                .filter(|id| id % 7 == 3)
                .count() as u64
        })
        .collect::<Vec<_>>();
    assert_eq!(counts, expected);

    // Groups the statistics rule out are 0 without being read.
    let seen = std::sync::Mutex::new(Vec::new());
    let record = |row| {
        seen.lock().unwrap().push(row);
        false
    };
    let late = FilterExpr::parse("id >= 25000").unwrap();
    assert_eq!(
        source.count_matches_by_row_group(&late, &record).unwrap(),
        [0, 0, 5_000]
    );
    assert!(seen.lock().unwrap().iter().all(|row| *row >= 20_000));

    // Uneven groups: a batch that crosses a boundary is split there. (No
    // single `==` can prove a whole group, so every group is read.)
    let (_directory, uneven) = numbered_file(10_000, 3_333);
    let all = FilterExpr::parse("bucket IN (0, 1, 2, 3, 4, 5, 6)").unwrap();
    assert_eq!(
        uneven.count_matches_by_row_group(&all, &|_| false).unwrap(),
        [3_333, 3_333, 3_333, 1]
    );

    let stop = FilterExpr::parse("bucket == 1").unwrap();
    assert!(
        source
            .count_matches_by_row_group(&stop, &|_| true)
            .unwrap_err()
            .downcast_ref::<Cancelled>()
            .is_some()
    );
}

#[test]
fn counts_row_groups_the_statistics_prove_without_reading_them() {
    let (_directory, source) = numbered_file(30_000, 1_000);
    let every_group = |filter: &FilterExpr| {
        let matches = source
            .read_filtered_from(filter, 0, 30_000, &Projection::all(2), &|_| false)
            .unwrap();
        let mut counts = vec![0_u64; 30];
        for id in ids(&matches.batch) {
            counts[usize::try_from(id).unwrap() / 1_000] += 1;
        }
        counts
    };
    let positions = std::sync::Mutex::new(Vec::new());
    let record = |row| {
        positions.lock().unwrap().push(row);
        false
    };
    for (filter, read_from) in [
        // Groups 0-4 ruled out, 5-29 proven: nothing is read.
        ("id >= 5000", None),
        ("id IS NOT NULL", None),
        ("id != 30000 AND id >= 5000", None),
        // Group 5 is cut by the bound and read; the rest are settled.
        ("id >= 5500", Some(5_000)),
        ("id < 5500 OR id >= 29000", Some(5_000)),
        // Every group holds matches and non-matches: all are read.
        ("bucket == 3", Some(0)),
    ] {
        let parsed = FilterExpr::parse(filter).unwrap();
        positions.lock().unwrap().clear();
        let counts = source.count_matches_by_row_group(&parsed, &record).unwrap();
        assert_eq!(counts, every_group(&parsed), "{filter}");
        let read = positions.lock().unwrap().first().copied();
        assert_eq!(read, read_from, "{filter}: first row read");
    }

    // Disjoint ranges add up to the whole count; outside its range a count is 0.
    let filter = FilterExpr::parse("id >= 5500 AND bucket != 2").unwrap();
    let whole = source
        .count_matches_by_row_group(&filter, &|_| false)
        .unwrap();
    let mut sum = vec![0_u64; 30];
    for range in [0..7, 7..19, 19..30] {
        let part = source
            .count_matches_in_row_groups(&filter, range.clone(), &|_| false)
            .unwrap();
        for (index, count) in part.iter().enumerate() {
            if !range.contains(&index) {
                assert_eq!(*count, 0, "group {index} outside {range:?}");
            }
            sum[index] += count;
        }
    }
    assert_eq!(sum, whole);
    assert_eq!(whole, every_group(&filter));
}

#[test]
fn keeps_the_top_rows_with_stable_ties_and_counts_only_filtered_rows() {
    let (_directory, source) = numbered_file(30_000, 4_000);
    let projection = Projection::all(2);
    let tiny = SortBudget::new(100, SortBudget::DEFAULT_MAX_BYTES).unwrap();
    let by_bucket = SortSpec::new(1, SortDirection::Descending, NullOrder::Last);

    // 30,000 rows exceed the 100-row budget, but LIMIT 5 keeps only the top 5;
    // equal buckets keep file order.
    let top = source
        .read_sorted_all(None, &projection, &[by_bucket], tiny, Some(5), &|_| false)
        .unwrap();
    assert_eq!(ids(&top[0]), [6, 13, 20, 27, 34]);

    // Without a LIMIT (or with one past the budget) the sort spills to disk
    // and still gives every row, in the same stable order.
    let all = source
        .read_sorted_all(None, &projection, &[by_bucket], tiny, None, &|_| false)
        .unwrap();
    let all = all.iter().flat_map(ids).collect::<Vec<_>>();
    let mut expected = (0..30_000).collect::<Vec<i32>>();
    expected.sort_by_key(|id| std::cmp::Reverse(id % 7));
    assert_eq!(all, expected);
    let limited = source
        .read_sorted_all(None, &projection, &[by_bucket], tiny, Some(101), &|_| false)
        .unwrap();
    assert_eq!(
        limited.iter().flat_map(ids).collect::<Vec<_>>(),
        expected[..101]
    );

    // A LIMIT within the row budget whose rows don't fit its bytes spills
    // too, each run trimmed to its best rows, instead of failing.
    let narrow = SortBudget::new(10_000, 200_000).unwrap();
    let spilled_top = source
        .read_sorted_all(
            None,
            &projection,
            &[by_bucket],
            narrow,
            Some(5_000),
            &|_| false,
        )
        .unwrap();
    assert_eq!(
        spilled_top.iter().flat_map(ids).collect::<Vec<_>>(),
        expected[..5_000]
    );

    // The budget counts rows that pass the filter, not the whole file.
    let filtered = source
        .read_sorted_all(
            Some(&FilterExpr::parse("id < 50").unwrap()),
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            tiny,
            None,
            &|_| false,
        )
        .unwrap();
    assert_eq!(ids(&filtered[0]), (0..50).rev().collect::<Vec<_>>());
    assert!(
        source
            .read_sorted_all(None, &projection, &[by_bucket], tiny, Some(0), &|_| false)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn long_reads_stop_between_batches_when_asked() {
    use std::cell::Cell;

    // 30,000 rows in 4,096-row batches: about nine batches per full scan.
    let (_directory, source) = numbered_file(30_000, 10_000);
    let projection = Projection::all(2);
    let is_cancelled = |error: anyhow::Error| error.downcast_ref::<Cancelled>().is_some();

    let calls = Cell::new(0);
    let stop_on_third = |_| {
        calls.set(calls.get() + 1);
        calls.get() >= 3
    };
    // Asking for more matches than exist forces a scan of every batch.
    let filter = FilterExpr::parse("bucket == 3").unwrap();
    let error = source
        .read_filtered_from(&filter, 0, 30_000, &projection, &stop_on_third)
        .unwrap_err();
    assert!(is_cancelled(error));
    assert_eq!(calls.get(), 3);

    calls.set(0);
    let error = source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            Some(5),
            &stop_on_third,
        )
        .unwrap_err();
    assert!(is_cancelled(error));
    assert_eq!(calls.get(), 3);

    calls.set(0);
    let error = source
        .read_aggregated(
            None,
            &AggregateSpec::new(vec![AggregateExpr::sum(0)]).unwrap(),
            GroupBudget::default(),
            &stop_on_third,
        )
        .unwrap_err();
    assert!(is_cancelled(error));
    assert_eq!(calls.get(), 3);
}

#[test]
fn long_reads_report_how_far_they_have_scanned() {
    use std::cell::RefCell;

    // Three row groups of 10,000 rows, read in 4,096-row batches.
    let (_directory, source) = numbered_file(30_000, 10_000);
    let projection = Projection::all(2);
    let seen = RefCell::new(Vec::new());
    let record = |rows: u64| {
        seen.borrow_mut().push(rows);
        false
    };
    let check = |what: &str| {
        let positions = seen.take();
        assert_eq!(
            positions.first(),
            Some(&0),
            "{what} starts at the first row"
        );
        assert!(
            positions.is_sorted(),
            "{what} only moves forward: {positions:?}"
        );
        let last = positions.last().copied().unwrap_or_default();
        // The last call comes before the final batch of the last row group.
        assert!((20_000..30_000).contains(&last), "{what} ended at {last}");
    };

    let filter = FilterExpr::parse("bucket == 3").unwrap();
    source
        .read_filtered_from(&filter, 0, 30_000, &projection, &record)
        .unwrap();
    check("filter");

    source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            Some(5),
            &record,
        )
        .unwrap();
    check("sort");

    source
        .read_aggregated(
            None,
            &AggregateSpec::new(vec![AggregateExpr::sum(0)]).unwrap(),
            GroupBudget::default(),
            &record,
        )
        .unwrap();
    check("aggregate");

    // A filtered read that resumes part-way reports positions in the file, not
    // rows since it started.
    source
        .read_filtered_from(&filter, 15_000, 30_000, &projection, &record)
        .unwrap();
    assert!(seen.take().iter().all(|rows| *rows >= 15_000));
}

/// Every position a scan passes to `checkpoint`.
fn scan_positions(source: &ParquetSource, filter: Option<&str>) -> [Vec<u64>; 3] {
    use std::cell::RefCell;

    let seen = RefCell::new(Vec::new());
    let record = |rows: u64| {
        seen.borrow_mut().push(rows);
        false
    };
    let filter = filter.map(|filter| FilterExpr::parse(filter).unwrap());
    let projection = Projection::all(source.column_count());
    let all = FilterExpr::parse("id >= 0").unwrap();
    source
        .read_filtered_from(
            filter.as_ref().unwrap_or(&all),
            0,
            usize::MAX,
            &projection,
            &record,
        )
        .unwrap();
    let filtered = seen.take();
    source
        .read_sorted_all(
            filter.as_ref(),
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            None,
            &record,
        )
        .unwrap();
    let sorted = seen.take();
    source
        .read_aggregated(
            filter.as_ref(),
            &AggregateSpec::new(vec![AggregateExpr::sum(0)]).unwrap(),
            GroupBudget::default(),
            &record,
        )
        .unwrap();
    [filtered, sorted, seen.take()]
}

#[test]
fn scans_report_exact_positions_across_row_group_runs() {
    // Thirty 1,000-row groups read as one run: batches span row groups.
    let (_directory, source) = numbered_file(30_000, 1_000);
    assert_eq!(source.row_groups().len(), 30);
    let every_batch = (0..30_000).step_by(BATCH_SIZE).collect::<Vec<u64>>();
    for positions in scan_positions(&source, None) {
        assert_eq!(positions, every_batch);
    }

    // Pruned row groups split the scan into runs that start at their own rows.
    for positions in scan_positions(&source, Some("id < 3000 OR id >= 25500")) {
        assert_eq!(positions, [0, 25_000, 29_096]);
    }

    // Each file of a folder is its own run.
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "a.parquet", 0..5_000, false);
    write_ids(directory.path(), "b.parquet", 5_000..9_000, false);
    let folder = ParquetSource::open(directory.path()).unwrap();
    assert_eq!(folder.row_groups().len(), 5);
    for positions in scan_positions(&folder, None) {
        assert_eq!(positions, [0, 4_096, 5_000]);
    }
    for positions in scan_positions(&folder, Some("id >= 4500")) {
        assert_eq!(positions, [4_096, 5_000]);
    }
}

#[test]
fn resume_cursors_stay_exact_across_row_group_runs() {
    let (_directory, source) = numbered_file(30_000, 1_000);
    let projection = Projection::columns(vec![0], 2).unwrap();
    let filter = FilterExpr::parse("bucket == 3").unwrap();
    let expected = (0..30_000).filter(|id| id % 7 == 3).collect::<Vec<_>>();

    // Pages end in the middle of runs and batches; each resumes after its last match.
    let mut seen = Vec::new();
    let mut next_row = 0;
    while next_row < source.row_count() {
        let window = source
            .read_filtered_from(&filter, next_row, 333, &projection, &|_| false)
            .unwrap();
        let page = ids(&window.batch);
        if let Some(last) = page.last()
            && window.next_row < source.row_count()
        {
            assert_eq!(window.next_row, u64::try_from(*last).unwrap() + 1);
        }
        seen.extend(page);
        next_row = window.next_row;
    }
    assert_eq!(seen, expected);

    // Starting inside a row group and inside a batch of a later run.
    let middle = source
        .read_filtered_from(&filter, 15_001, 2, &projection, &|_| false)
        .unwrap();
    assert_eq!(ids(&middle.batch), [15_004, 15_011]);
    assert_eq!(middle.next_row, 15_012);
    let split = FilterExpr::parse("id < 3000 OR id >= 25500").unwrap();
    let after_gap = source
        .read_filtered_from(&split, 2_999, 3, &projection, &|_| false)
        .unwrap();
    assert_eq!(ids(&after_gap.batch), [2_999, 25_500, 25_501]);
    assert_eq!(after_gap.next_row, 25_502);
    let resumed = source
        .read_filtered_from(&split, 26_000, 2, &projection, &|_| false)
        .unwrap();
    assert_eq!(ids(&resumed.batch), [26_000, 26_001]);
    assert_eq!(resumed.next_row, 26_002);
}

/// Reads `cursor` to the end in windows of `rows`, checking each window's
/// rows and resume row; returns the ids and the reads it took.
fn drain_cursor(source: &ParquetSource, cursor: &mut ScanCursor, rows: usize) -> Vec<i32> {
    let mut seen = Vec::new();
    while !cursor.is_finished() {
        let window = cursor.next_window(source, rows, &|_| false).unwrap();
        let page = ids(&window.batch);
        assert!(page.len() <= rows);
        assert_eq!(
            window.rows,
            page.iter()
                .map(|id| u64::try_from(*id).unwrap())
                .collect::<Vec<_>>(),
            "source rows match the ids"
        );
        if page.len() < rows {
            assert_eq!(window.next_row, source.row_count(), "only the end is short");
        } else if let Some(last) = page.last() {
            assert_eq!(window.next_row, u64::try_from(*last).unwrap() + 1);
        }
        assert_eq!(cursor.position(), window.next_row);
        seen.extend(page);
    }
    seen
}

#[test]
fn scan_cursor_streams_every_row_once_across_runs_and_files() {
    // Thirty 1,000-row groups; reads of 333 rows end inside batches and row groups.
    let (_directory, source) = numbered_file(30_000, 1_000);
    let projection = Projection::columns(vec![0], 2).unwrap();
    let mut cursor = source.scan_cursor(None, 0, &projection).unwrap();
    assert_eq!(
        drain_cursor(&source, &mut cursor, 333),
        (0..30_000).collect::<Vec<_>>()
    );
    // Reading past the end hands out nothing.
    let end = cursor.next_window(&source, 10, &|_| false).unwrap();
    assert_eq!((end.batch.num_rows(), end.next_row), (0, 30_000));

    // Starting part-way, with windows larger than a decoded batch.
    let mut cursor = source.scan_cursor(None, 12_345, &projection).unwrap();
    assert_eq!(
        drain_cursor(&source, &mut cursor, 10_000),
        (12_345..30_000).collect::<Vec<_>>()
    );
    let mut at_end = source.scan_cursor(None, 30_000, &projection).unwrap();
    assert!(at_end.is_finished());
    assert_eq!(
        at_end.next_window(&source, 5, &|_| false).unwrap().next_row,
        30_000
    );
    assert!(source.scan_cursor(None, 30_001, &projection).is_err());

    // Each file of a folder is its own run.
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "a.parquet", 0..5_000, false);
    write_ids(directory.path(), "b.parquet", 5_000..9_000, false);
    let folder = ParquetSource::open(directory.path()).unwrap();
    let mut cursor = folder.scan_cursor(None, 0, &Projection::all(1)).unwrap();
    assert_eq!(
        drain_cursor(&folder, &mut cursor, 4_096),
        (0..9_000).collect::<Vec<_>>()
    );
}

#[test]
fn scan_cursor_filters_like_resumed_filtered_reads() {
    let (_directory, source) = numbered_file(30_000, 1_000);
    let projection = Projection::columns(vec![0], 2).unwrap();
    for (filter, expected) in [
        // A filter column that is not in the output.
        (
            "bucket == 3",
            (0..30_000).filter(|id| id % 7 == 3).collect::<Vec<_>>(),
        ),
        // Pruned row groups leave a gap between runs.
        (
            "id < 3000 OR id >= 25500",
            (0..3_000).chain(25_500..30_000).collect(),
        ),
        ("id < 0", Vec::new()),
    ] {
        let parsed = FilterExpr::parse(filter).unwrap();
        for rows in [1, 333, 4_096, 50_000] {
            let mut cursor = source
                .scan_cursor(Some(parsed.clone()), 0, &projection)
                .unwrap();
            assert_eq!(
                drain_cursor(&source, &mut cursor, rows),
                expected,
                "{filter} in reads of {rows}"
            );
        }
    }

    // Starting inside a row group, as `read_filtered_from` does.
    let mut cursor = source
        .scan_cursor(
            Some(FilterExpr::parse("bucket == 3").unwrap()),
            15_001,
            &projection,
        )
        .unwrap();
    let first = cursor.next_window(&source, 2, &|_| false).unwrap();
    assert_eq!(ids(&first.batch), [15_004, 15_011]);
    assert_eq!(first.next_row, 15_012);
}

#[test]
fn scan_cursor_resumes_after_a_cancelled_read_without_losing_rows() {
    use std::cell::Cell;

    let (_directory, source) = numbered_file(30_000, 1_000);
    let projection = Projection::columns(vec![0], 2).unwrap();
    let mut cursor = source.scan_cursor(None, 0, &projection).unwrap();
    let mut seen = ids(&cursor.next_window(&source, 100, &|_| false).unwrap().batch);

    // The read is cancelled after it has taken rows from two decoded batches.
    let calls = Cell::new(0);
    let cancel_third = |_| {
        calls.set(calls.get() + 1);
        calls.get() == 3
    };
    let error = cursor
        .next_window(&source, 20_000, &cancel_third)
        .unwrap_err();
    assert!(error.downcast_ref::<Cancelled>().is_some());

    seen.extend(drain_cursor(&source, &mut cursor, 4_096));
    assert_eq!(seen, (0..30_000).collect::<Vec<_>>());
}

#[test]
fn filters_on_several_columns_across_row_groups() {
    // Three row groups of 10,000 rows; `bucket` is `id % 7`.
    let (_directory, source) = numbered_file(30_000, 10_000);
    // Only `id` is read out: the filter columns are added to the read and dropped.
    let projection = Projection::columns(vec![0], 2).unwrap();
    let matches = |filter: &str| {
        let filter = FilterExpr::parse(filter).unwrap();
        source.validate_filter(&filter).unwrap();
        let window = source
            .read_filtered_from(&filter, 0, 30_000, &projection, &|_| false)
            .unwrap();
        assert_eq!(window.batch.num_columns(), 1);
        ids(&window.batch)
    };

    // One match in each of the last two row groups.
    assert_eq!(matches("id IN (5, 10005, 25000)"), [5, 10_005, 25_000]);
    // AND over two columns, spanning a row-group boundary.
    assert_eq!(
        matches("id BETWEEN 9990 AND 10010 AND bucket == 3"),
        (9_990..=10_010)
            .filter(|id| id % 7 == 3)
            .collect::<Vec<_>>()
    );
    // An OR must keep row groups that only one side can match.
    assert_eq!(
        matches("id == 3 OR (id > 29990 AND bucket == 0)"),
        [3, 29_995]
    );
    assert_eq!(matches("id < 3 AND bucket NOT IN (0, 1)"), [2]);
    assert_eq!(matches("id IS NULL"), Vec::<i32>::new());
    assert_eq!(matches("id IS NOT NULL AND id < 2"), [0, 1]);

    // The same filter narrows a sort and an aggregate.
    let filter = FilterExpr::parse("id >= 29990 AND (bucket == 1 OR bucket == 2)").unwrap();
    let sorted = source
        .read_sorted_all(
            Some(&filter),
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            None,
            &|_| false,
        )
        .unwrap();
    assert_eq!(
        sorted.iter().flat_map(ids).collect::<Vec<_>>(),
        [29_997, 29_996, 29_990]
    );
    let counted = source
        .read_aggregated(
            Some(&filter),
            &AggregateSpec::new(vec![AggregateExpr::count_all()]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(
        crate::value::format_cell(counted.column(0).as_ref(), 0),
        "3"
    );
}

/// 40 rows in row groups of 10: `id`; `tags` (a list, so the file is nested);
/// `price` Decimal128(9, 2) = id - 20 + 0.25 (INT32 storage); `big`
/// Decimal128(30, 2) (byte-array storage); `at` Time64(µs) = 08:00:00 + id
/// minutes; `alarm` Time32(s), null for odd ids.
fn typed_file() -> (TempDir, ParquetSource) {
    use arrow_array::{
        Decimal128Array, Time32SecondArray, Time64MicrosecondArray, builder::ListBuilder,
    };
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("typed.parquet");
    let ids = 0..40_i32;
    let mut tags = ListBuilder::new(Int32Builder::new());
    for id in ids.clone() {
        tags.values().append_value(id);
        tags.append(true);
    }
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(ids.clone())) as ArrayRef,
        ),
        ("tags", Arc::new(tags.finish())),
        (
            "price",
            Arc::new(
                Decimal128Array::from_iter_values(
                    ids.clone().map(|id| i128::from(id - 20) * 100 + 25),
                )
                .with_precision_and_scale(9, 2)
                .unwrap(),
            ),
        ),
        (
            "big",
            Arc::new(
                Decimal128Array::from_iter_values(
                    ids.clone().map(|id| 10_i128.pow(27) + i128::from(id)),
                )
                .with_precision_and_scale(30, 2)
                .unwrap(),
            ),
        ),
        (
            "at",
            Arc::new(Time64MicrosecondArray::from_iter_values(
                ids.clone()
                    .map(|id| (8 * 3_600 + i64::from(id) * 60) * 1_000_000),
            )),
        ),
        (
            "alarm",
            Arc::new(Time32SecondArray::from_iter(
                ids.clone()
                    .map(|id| (id % 2 == 0).then_some(6 * 3_600 + id)),
            )),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(10))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, ParquetSource::open(path).unwrap())
}

#[test]
fn filters_sorts_and_aggregates_decimals_and_times() {
    let (_directory, source) = typed_file();
    let projection = Projection::columns(vec![0], 6).unwrap();
    let matches = |filter: &str| {
        let filter = FilterExpr::parse(filter).unwrap();
        source.validate_filter(&filter).unwrap();
        ids(&source
            .read_filtered_from(&filter, 0, 100, &projection, &|_| false)
            .unwrap()
            .batch)
    };
    // price is id - 19.75.
    assert_eq!(matches("price > 18"), [38, 39]);
    assert_eq!(matches("price == -0.75"), [19]);
    assert_eq!(matches("price == -0.750"), [19], "trailing zeros are exact");
    assert_eq!(
        matches("price == 0.251"),
        Vec::<i32>::new(),
        "between two cents"
    );
    assert_eq!(matches("price > 0.251 AND price < 2"), [21]);
    assert_eq!(matches("price BETWEEN -1 AND 1"), [19, 20]);
    assert_eq!(matches("big >= 10000000000000000000000000.38"), [38, 39]);
    // at is 08:00 + id minutes; alarm is 06:00:00 + id seconds, null for odd ids.
    assert_eq!(matches("at >= 08:38:00"), [38, 39]);
    assert_eq!(matches("at == 08:05:00.000000"), [5]);
    assert_eq!(matches("alarm < 06:00:04"), [0, 2]);
    assert_eq!(matches("alarm IS NULL AND id < 4"), [1, 3]);
    for (filter, message) in [
        ("price == ten", "not a number"),
        ("at > noon", "not a time of day"),
        ("at contains 08", "contains is only supported for text"),
    ] {
        let error = source
            .validate_filter(&FilterExpr::parse(filter).unwrap())
            .unwrap_err()
            .to_string();
        assert!(error.contains(message), "{filter}: {error}");
    }

    // Pruning uses decimal and time statistics, and skips the right groups.
    let groups = source.row_groups().to_vec();
    let might = |filter: &str| {
        let filter = FilterExpr::parse(filter).unwrap();
        groups
            .iter()
            .map(|group| source.row_group_might_match(&filter, group))
            .collect::<Vec<_>>()
    };
    assert_eq!(might("price > 18"), [false, false, false, true]);
    assert_eq!(might("at < 08:10:00"), [true, false, false, false]);
    // Byte-array decimal statistics are not read as text: nothing is skipped.
    assert_eq!(might("big < 0"), [true, true, true, true]);

    let sorted = source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(2, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            Some(3),
            &|_| false,
        )
        .unwrap();
    assert_eq!(
        sorted.iter().flat_map(ids).collect::<Vec<_>>(),
        [39, 38, 37]
    );
    let sorted = source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(5, SortDirection::Ascending, NullOrder::Last)],
            SortBudget::default(),
            Some(2),
            &|_| false,
        )
        .unwrap();
    assert_eq!(sorted.iter().flat_map(ids).collect::<Vec<_>>(), [0, 2]);

    let aggregate = AggregateSpec::new(vec![
        AggregateExpr::sum(2),
        AggregateExpr::avg(2),
        AggregateExpr::min(2),
        AggregateExpr::max(4),
        AggregateExpr::min(5),
        AggregateExpr::sum(3),
    ])
    .unwrap();
    source.validate_aggregate(&aggregate).unwrap();
    let result = source
        .read_aggregated(None, &aggregate, GroupBudget::default(), &|_| false)
        .unwrap();
    let text = |column: usize| crate::value::format_cell(result.column(column).as_ref(), 0);
    // Sum of id - 19.75 over 0..40: 780 - 790 = -10.00.
    assert_eq!(text(0), "-10.00");
    assert_eq!(
        result.schema().field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    assert_eq!(text(1), "-0.25");
    assert_eq!(text(2), "-19.75");
    assert_eq!(text(3), "08:39:00");
    assert_eq!(text(4), "06:00:00");
    assert_eq!(text(5), "400000000000000000000000007.80");
    // Times can be compared but not summed.
    assert!(
        source
            .validate_aggregate(&AggregateSpec::new(vec![AggregateExpr::sum(4)]).unwrap())
            .is_err()
    );

    // GROUP BY a decimal keeps its type.
    let grouped = source
        .read_aggregated(
            Some(&FilterExpr::parse("id < 2").unwrap()),
            &AggregateSpec::grouped(2, vec![AggregateExpr::count_all()]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(
        crate::value::format_cell(grouped.column(0).as_ref(), 1),
        "-18.75"
    );
}

#[test]
fn nested_files_keep_statistics_and_pruning_for_their_plain_columns() {
    let (_directory, source) = typed_file();
    let columns = source.metadata().columns();
    let stats = |column: usize| columns[column].row_group_statistics.clone();
    // The list column has none; the columns after it still have theirs.
    assert!(stats(1).iter().all(Option::is_none));
    let price = stats(2)[3].clone().unwrap();
    assert_eq!(price.min.as_deref(), Some("10.25"));
    assert_eq!(price.max.as_deref(), Some("19.25"));
    let at = stats(4)[0].clone().unwrap();
    assert_eq!(at.max.as_deref(), Some("08:09:00"));
    assert_eq!(stats(0)[1].clone().unwrap().min.as_deref(), Some("10"));
    assert_eq!(stats(5)[0].clone().unwrap().null_count, Some(5));

    let groups = source.row_groups().to_vec();
    let filter = FilterExpr::parse("id >= 35").unwrap();
    assert_eq!(
        groups
            .iter()
            .map(|group| source.row_group_might_match(&filter, group))
            .collect::<Vec<_>>(),
        [false, false, false, true]
    );
    // A filter on the list column itself never rules a group out.
    let filter = FilterExpr::parse("tags IS NULL").unwrap();
    assert!(
        groups
            .iter()
            .all(|group| source.row_group_might_match(&filter, group))
    );
}

fn ids(batch: &RecordBatch) -> Vec<i32> {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn builds_row_group_ranges() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();

    assert_eq!(source.row_count(), 6);
    assert_eq!(
        source.row_groups(),
        &[
            RowGroupInfo {
                index: 0,
                first_row: 0,
                row_count: 3
            },
            RowGroupInfo {
                index: 1,
                first_row: 3,
                row_count: 3
            }
        ]
    );
}

#[test]
fn exposes_top_level_column_metadata_and_available_statistics() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let columns = source.metadata().columns();

    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name, "id");
    assert!(!columns[0].nullable);
    assert_eq!(columns[0].row_group_statistics.len(), 2);
    let statistics = columns[0].row_group_statistics[0].as_ref().unwrap();
    assert_eq!(statistics.min.as_deref(), Some("0"));
    assert_eq!(statistics.max.as_deref(), Some("2"));
}

#[test]
fn reads_window_within_one_row_group() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::columns(vec![0], source.column_count()).unwrap();
    let batch = source.read_window(1, 2, &projection).unwrap();

    assert_eq!(ids(&batch), vec![1, 2]);
}

#[test]
fn reads_window_spanning_row_groups() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::columns(vec![0], source.column_count()).unwrap();
    let batch = source.read_window(2, 3, &projection).unwrap();

    assert_eq!(ids(&batch), vec![2, 3, 4]);
}

#[test]
fn projects_requested_columns() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::columns(vec![1], source.column_count()).unwrap();
    let batch = source.read_window(0, 2, &projection).unwrap();

    assert_eq!(batch.num_columns(), 1);
    assert_eq!(batch.schema().field(0).name(), "value");
}

#[test]
fn preserves_projected_order() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::columns(vec![1, 0], source.column_count()).unwrap();
    let batch = source.read_window(0, 2, &projection).unwrap();

    assert_eq!(batch.schema().field(0).name(), "value");
    assert_eq!(batch.schema().field(1).name(), "id");
}

#[test]
fn reads_filtered_window_without_materializing_all_matches() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let filter = FilterExpr::parse("id >= 2").unwrap();
    let projection = Projection::columns(vec![0], source.column_count()).unwrap();
    let batch = source
        .read_filtered_window(&filter, 1, 2, &projection)
        .unwrap();

    assert_eq!(ids(&batch), vec![3, 4]);
}

#[test]
fn filters_with_a_projected_column_before_its_filter_column() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let filter = FilterExpr::parse("id >= 3").unwrap();
    let projection = Projection::columns(vec![1], source.column_count()).unwrap();
    let batch = source
        .read_filtered_window(&filter, 0, 2, &projection)
        .unwrap();

    assert_eq!(ids(&batch), vec![30, 40]);
}

#[test]
fn reads_fixed_pages() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::all(source.column_count());
    let page = source.read_page(0, &projection).unwrap();

    assert_eq!(page.window.first_row, 0);
    assert_eq!(page.window.row_count, 6);
    assert_eq!(
        page.batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        6
    );
}

#[test]
fn rejects_windows_starting_past_end() {
    let (_dir, path) = test_file();
    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::all(source.column_count());

    assert!(source.read_window(7, 1, &projection).is_err());
}

#[test]
fn reports_malformed_parquet_without_panicking() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("malformed.parquet");
    std::fs::write(&path, b"not a parquet file").unwrap();

    let error = ParquetSource::open(path).err().unwrap();
    assert!(error.to_string().contains("read Parquet metadata"));
}

#[test]
fn opens_and_reads_a_wide_schema() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("wide.parquet");
    let schema = Arc::new(Schema::new(
        (0..64)
            .map(|column| Field::new(format!("column_{column}"), DataType::Int32, false))
            .collect::<Vec<_>>(),
    ));
    let arrays: Vec<ArrayRef> = (0..64)
        .map(|column| Arc::new(Int32Array::from(vec![column])) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    let page = source
        .read_page(0, &Projection::all(source.column_count()))
        .unwrap();
    assert_eq!(source.column_count(), 64);
    assert_eq!(source.metadata().columns().len(), 64);
    assert_eq!(page.batches[0].num_columns(), 64);
}

#[test]
fn reads_projected_top_level_nested_columns_without_flattening() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("nested.parquet");
    let list =
        ListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(1), Some(2)]), None]);
    let large_list =
        LargeListArray::from_iter_primitive::<Int32Type, _, _>([Some(vec![Some(3)]), Some(vec![])]);
    let structure = StructArray::from(vec![
        (
            Arc::new(Field::new("code", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![7, 8])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("label", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
        ),
    ]);
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    map.keys().append_value("first");
    map.values().append_value(1);
    map.append(true).unwrap();
    map.keys().append_value("second");
    map.values().append_value(2);
    map.append(true).unwrap();
    let map = map.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("items", list.data_type().clone(), true),
        Field::new("large_items", large_list.data_type().clone(), true),
        Field::new("payload", structure.data_type().clone(), true),
        Field::new("attributes", map.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(list),
            Arc::new(large_list),
            Arc::new(structure),
            Arc::new(map),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::columns(vec![3, 0], source.column_count()).unwrap();
    let nested = source.read_window(0, 2, &projection).unwrap();

    assert_eq!(source.metadata().columns().len(), 4);
    assert!(matches!(
        source.metadata().columns()[2].data_type,
        DataType::Struct(_)
    ));
    assert!(matches!(
        source.metadata().columns()[3].data_type,
        DataType::Map(_, _)
    ));
    assert!(matches!(nested.column(0).data_type(), DataType::Map(_, _)));
    assert!(matches!(nested.column(1).data_type(), DataType::List(_)));
    assert_eq!(nested.num_rows(), 2);

    let sort_error = source
        .validate_sort(&[SortSpec::new(0, SortDirection::Ascending, NullOrder::Last)])
        .unwrap_err();
    assert!(sort_error.to_string().contains("sorting is not supported"));
    let aggregate_error = source
        .validate_aggregate(&AggregateSpec::new(vec![AggregateExpr::sum(0)]).unwrap())
        .unwrap_err();
    assert!(
        aggregate_error
            .to_string()
            .contains("SUM needs a number column"),
        "{aggregate_error}"
    );

    // A filter on a struct's field reads the struct column, even when the
    // result shows other columns only, and counts like any filter.
    let filter = FilterExpr::parse("payload.code == 8").unwrap();
    let projection = Projection::columns(vec![0], source.column_count()).unwrap();
    let matched = source
        .read_filtered_window(&filter, 0, 10, &projection)
        .unwrap();
    assert_eq!(matched.num_rows(), 1);
    assert_eq!(matched.num_columns(), 1);
    assert_eq!(
        source
            .count_matches_by_row_group(&filter, &|_| false)
            .unwrap(),
        [1]
    );
    let labelled = FilterExpr::parse("payload.label IS NOT NULL").unwrap();
    assert_eq!(
        source
            .count_matches_by_row_group(&labelled, &|_| false)
            .unwrap(),
        [1]
    );
}

#[test]
fn sorts_rows_with_explicit_null_order_and_a_budget() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("sorted.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int32Array::from(vec![
            Some(3),
            None,
            Some(1),
            Some(2),
        ]))],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::all(source.column_count());
    let ascending = source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(0, SortDirection::Ascending, NullOrder::First)],
            SortBudget::new(10, 1_000_000).unwrap(),
            None,
            &|_| false,
        )
        .unwrap();
    let ascending = ascending[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(
        ascending.iter().collect::<Vec<_>>(),
        vec![None, Some(1), Some(2), Some(3)]
    );

    let descending = source
        .read_sorted_all(
            None,
            &projection,
            &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
            SortBudget::new(10, 1_000_000).unwrap(),
            None,
            &|_| false,
        )
        .unwrap();
    let descending = descending[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(
        descending.iter().collect::<Vec<_>>(),
        vec![Some(3), Some(2), Some(1), None]
    );

    // Over a 3-row budget the sort spills, and nulls still come last.
    let spilled = source
        .read_sorted(
            None,
            &projection,
            &[SortSpec::new(0, SortDirection::Ascending, NullOrder::Last)],
            SortBudget::new(3, 1_000_000).unwrap(),
            None,
            &|_| false,
        )
        .unwrap();
    assert!(matches!(spilled, SortOutput::Spilled(_)));
    let spilled = drain(spilled);
    let spilled = spilled[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(
        spilled.iter().collect::<Vec<_>>(),
        vec![Some(1), Some(2), Some(3), None]
    );
}

#[test]
fn sorts_by_several_keys_in_memory_and_spilled() {
    // bucket = id % 7, id 0..30,000: sort by bucket ascending, then id descending.
    let (_directory, source) = numbered_file(30_000, 4_000);
    let projection = Projection::all(2);
    let keys = [
        SortSpec::new(1, SortDirection::Ascending, NullOrder::Last),
        SortSpec::new(0, SortDirection::Descending, NullOrder::Last),
    ];
    let mut expected = (0..30_000).collect::<Vec<i32>>();
    expected.sort_by_key(|id| (id % 7, std::cmp::Reverse(*id)));
    for budget in [
        SortBudget::default(),
        SortBudget::new(1_000, 1_000_000_000).unwrap(),
    ] {
        let rows = source
            .read_sorted_all(None, &projection, &keys, budget, None, &|_| false)
            .unwrap();
        assert_eq!(rows.iter().flat_map(ids).collect::<Vec<_>>(), expected);
    }
    // Only the output columns come back, even when a key is not one of them.
    let only_ids = Projection::columns(vec![0], 2).unwrap();
    let rows = source
        .read_sorted_all(
            None,
            &only_ids,
            &keys,
            SortBudget::new(1_000, 1_000_000_000).unwrap(),
            Some(3),
            &|_| false,
        )
        .unwrap();
    assert_eq!(rows[0].num_columns(), 1);
    assert_eq!(
        rows.iter().flat_map(ids).collect::<Vec<_>>(),
        [29_995, 29_988, 29_981]
    );
    for (keys, message) in [
        (vec![], "at least one column"),
        (vec![keys[0], keys[0]], "same column twice"),
    ] {
        let error = source.validate_sort(&keys).unwrap_err().to_string();
        assert!(error.contains(message), "{error}");
    }
}

#[test]
fn groups_by_several_columns() {
    let (_directory, source) = numbered_file(70, 70);
    // Grouping by (bucket, id): every row of id < 14 is its own group.
    let aggregate =
        AggregateSpec::grouped_by(vec![1, 0], vec![AggregateExpr::count_all()]).unwrap();
    source.validate_aggregate(&aggregate).unwrap();
    let result = source
        .read_aggregated(
            Some(&FilterExpr::parse("id < 14").unwrap()),
            &aggregate,
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(result.num_columns(), 3, "two group columns and the count");
    assert_eq!(result.schema().field(0).name(), "bucket");
    assert_eq!(result.schema().field(1).name(), "id");
    assert_eq!(result.num_rows(), 14);
    let bucket_and_id = AggregateSpec::grouped_by(vec![1, 1], vec![AggregateExpr::count_all()]);
    assert!(
        bucket_and_id
            .unwrap_err()
            .to_string()
            .contains("same column twice")
    );

    // One key: 70 ids fall into 7 buckets of 10.
    let result = source
        .read_aggregated(
            None,
            &AggregateSpec::grouped_by(vec![1], vec![AggregateExpr::count_all()]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(result.num_rows(), 7);
    assert_eq!(
        crate::value::format_cell(result.column(1).as_ref(), 0),
        "10"
    );
}

#[test]
fn group_keys_are_encoded_as_their_scalars_and_never_collide() {
    // Every key type: the in-place encoding is the encoding of `scalar_at`.
    for array in crate::value::tests::scalar_arrays() {
        let data_type = crate::types::read_type(array.data_type());
        let array = arrow_cast::cast(array.as_ref(), &data_type).unwrap();
        for row in 0..array.len() {
            let Ok(scalar) = scalar_at(array.as_ref(), row, &data_type) else {
                continue;
            };
            let mut expected = Vec::new();
            scalar.encode(&mut expected);
            let mut encoded = Vec::new();
            encode_key_at(array.as_ref(), row, &data_type, &mut encoded).unwrap();
            assert_eq!(encoded, expected, "{data_type:?} row {row}");
        }
    }

    // Keys that a plain concatenation would mix up stay apart.
    let key = |values: &[Scalar]| {
        let mut out = Vec::new();
        for value in values {
            value.encode(&mut out);
        }
        out
    };
    let text = |value: &str| Scalar::Utf8(value.to_string());
    let distinct = [
        key(&[text("a"), text("bc")]),
        key(&[text("ab"), text("c")]),
        key(&[text(""), Scalar::Null]),
        key(&[Scalar::Null, text("")]),
        key(&[Scalar::I64(1)]),
        key(&[Scalar::U64(1)]),
        key(&[text("1")]),
        key(&[Scalar::Bytes(b"1".to_vec())]),
        key(&[Scalar::Date32(1)]),
        key(&[Scalar::F64(0.0_f64.to_bits())]),
        key(&[Scalar::F64((-0.0_f64).to_bits())]),
    ];
    for (index, left) in distinct.iter().enumerate() {
        for right in &distinct[index + 1..] {
            assert_ne!(left, right);
        }
    }
}

#[test]
fn groups_text_keys_and_aggregates_like_before() {
    // Two text columns whose values would collide if simply joined, with
    // nulls and empty text, and every aggregate.
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("text-groups.parquet");
    let first = [
        Some("a"),
        Some("ab"),
        Some(""),
        None,
        Some("a"),
        Some("ab"),
        None,
        Some(""),
    ];
    let second = [
        Some("bc"),
        Some("c"),
        None,
        Some(""),
        Some("bc"),
        Some("c"),
        Some(""),
        None,
    ];
    let batch = RecordBatch::try_from_iter(vec![
        ("x", Arc::new(StringArray::from(first.to_vec())) as ArrayRef),
        ("y", Arc::new(StringArray::from(second.to_vec()))),
        ("n", Arc::new(Int32Array::from((0..8).collect::<Vec<_>>()))),
    ])
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let source = ParquetSource::open(path).unwrap();
    let aggregate = AggregateSpec::grouped_by(
        vec![0, 1],
        vec![
            AggregateExpr::count_all(),
            AggregateExpr::sum(2),
            AggregateExpr::min(2),
            AggregateExpr::max(1),
            AggregateExpr::count_distinct(2),
        ],
    )
    .unwrap();
    let result = source
        .read_aggregated(None, &aggregate, GroupBudget::default(), &|_| false)
        .unwrap();
    let rows = (0..result.num_rows())
        .map(|row| {
            (0..result.num_columns())
                .map(|column| crate::value::format_cell(result.column(column).as_ref(), row))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>();
    // Groups in order of first appearance: x, y, COUNT(*), SUM(n), MIN(n), MAX(y), COUNT(DISTINCT n).
    assert_eq!(
        rows,
        [
            "a|bc|2|4|0|bc|2",
            "ab|c|2|6|1|c|2",
            "|null|2|9|2|null|2",
            "null||2|9|3||2",
        ]
    );

    // The budget still counts every group, text keys included.
    let tiny = GroupBudget::new(3, GroupBudget::DEFAULT_MAX_BYTES).unwrap();
    assert!(
        source
            .read_aggregated(None, &aggregate, tiny, &|_| false)
            .unwrap_err()
            .to_string()
            .contains("3 groups")
    );
}

#[test]
fn sorts_dates_and_timestamps() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("temporal-sort.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("date", DataType::Date32, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 2])),
            Arc::new(Date32Array::from(vec![3, 1, 2])),
            Arc::new(TimestampMillisecondArray::from(vec![20, 10, 30])),
        ],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(File::create(&path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let source = ParquetSource::open(path).unwrap();
    let projection = Projection::all(source.column_count());
    for (column, direction, expected) in [
        (1, SortDirection::Ascending, vec![1, 2, 0]),
        (2, SortDirection::Descending, vec![2, 0, 1]),
    ] {
        let sorted = source
            .read_sorted_all(
                None,
                &projection,
                &[SortSpec::new(column, direction, NullOrder::Last)],
                SortBudget::new(10, 1_000_000).unwrap(),
                None,
                &|_| false,
            )
            .unwrap();
        assert_eq!(ids(&sorted[0]), expected);
    }
}

#[test]
fn opens_a_file_in_the_format_asked_for_whatever_its_extension() {
    let directory = TempDir::new().unwrap();
    let text = directory.path().join("export.txt");
    std::fs::write(&text, "id,name\n1,a\n2,b\n").unwrap();

    // By its extension a .txt file is taken for Parquet, which it isn't.
    assert!(ParquetSource::open(&text).is_err());
    let source = ParquetSource::open_as(&text, FileFormat::Csv, &|_| false).unwrap();
    assert_eq!(source.row_count(), 2);
    assert_eq!(source.format(), FileFormat::Csv);
    assert_eq!(source.schema().field(1).name(), "name");

    // A folder is always Parquet files.
    let Err(error) = ParquetSource::open_as(directory.path(), FileFormat::Csv, &|_| false) else {
        panic!("a folder opened as CSV");
    };
    assert!(format!("{error:#}").contains("folder"), "{error:#}");
}

/// 3,000 rows in row groups of 1,000 and pages of 100: `id` counts up,
/// `scattered` holds the same numbers shuffled (so every row group's min
/// and max span them all) and `name` is `n<id>`. Bloom filters on all.
fn lookup_file() -> (TempDir, ParquetSource) {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("lookup.parquet");
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..3000)) as ArrayRef,
        ),
        (
            "scattered",
            Arc::new(Int32Array::from_iter_values((0..3000).map(scattered))),
        ),
        (
            "name",
            Arc::new(StringArray::from_iter_values(
                (0..3000).map(|id| format!("n{id}")),
            )),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1000))
        .set_data_page_row_count_limit(100)
        .set_write_batch_size(100)
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_fpp(0.0001)
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, ParquetSource::open(path).unwrap())
}

fn scattered(id: i64) -> i32 {
    i32::try_from(id * 7919 % 3001).unwrap()
}

#[test]
fn filtered_reads_skip_pages_the_page_index_rules_out() {
    use std::cell::RefCell;

    let (_directory, source) = lookup_file();
    let projection = Projection::all(3);
    let filter = FilterExpr::parse("id >= 1450 AND id < 1460 OR id == 2990").unwrap();
    let positions = RefCell::new(Vec::new());
    let record = |row: u64| {
        positions.borrow_mut().push(row);
        false
    };
    let window = source
        .read_filtered_from(&filter, 0, 100, &projection, &record)
        .unwrap();
    let expected = (1450..1460).chain([2990]).collect::<Vec<u64>>();
    assert_eq!(window.rows, expected);
    assert_eq!(
        texts(&window.batch, 0),
        expected.iter().map(u64::to_string).collect::<Vec<_>>()
    );
    // Only the page holding 1450..1460 and the one holding 2990 are read:
    // their 200 rows come as one batch, which starts at the first page.
    assert_eq!(*positions.borrow(), [1400]);

    // Resuming part-way through a page keeps the source rows right.
    let window = source
        .read_filtered_from(&filter, 1455, 100, &projection, &|_| false)
        .unwrap();
    assert_eq!(window.rows, [1455, 1456, 1457, 1458, 1459, 2990]);
    let window = source
        .read_filtered_from(&filter, 0, 3, &projection, &|_| false)
        .unwrap();
    assert_eq!(
        (window.rows, window.next_row),
        (vec![1450, 1451, 1452], 1453)
    );

    assert_eq!(
        source
            .count_matches_by_row_group(&filter, &|_| false)
            .unwrap(),
        [0, 10, 1]
    );
}

#[test]
fn pruned_reads_find_the_same_rows_as_full_scans() {
    let (_directory, source) = lookup_file();
    let projection = Projection::columns(vec![0], 3).unwrap();
    type Case = (&'static str, fn(i64) -> bool);
    let cases: Vec<Case> = vec![
        ("id == 5", |id| id == 5),
        ("id < 150", |id| id < 150),
        ("id > 2950", |id| id > 2950),
        ("id != 7", |id| id != 7),
        ("scattered == 17", |id| scattered(id) == 17),
        ("name == n2500", |id| id == 2500),
        ("id >= 990 AND id <= 1010", |id| (990..=1010).contains(&id)),
        ("id == 5 OR scattered == 5", |id| {
            id == 5 || scattered(id) == 5
        }),
        ("id < 100 OR id > 2899", |id| !(100..=2899).contains(&id)),
        ("id == 5 AND name IS NOT NULL", |id| id == 5),
        ("id IS NULL OR id == 2999", |id| id == 2999),
    ];
    for (text, predicate) in cases {
        let filter = FilterExpr::parse(text).unwrap();
        let expected = (0..3000)
            .filter(|id| predicate(*id))
            .map(|id| u64::try_from(id).unwrap())
            .collect::<Vec<_>>();
        let window = source
            .read_filtered_from(&filter, 0, 3000, &projection, &|_| false)
            .unwrap();
        assert_eq!(window.rows, expected, "{text}");
        let counts = source
            .count_matches_by_row_group(&filter, &|_| false)
            .unwrap();
        assert_eq!(counts.iter().sum::<u64>(), expected.len() as u64, "{text}");
        let sorted = source
            .read_sorted_all(
                Some(&filter),
                &projection,
                &[SortSpec::new(0, SortDirection::Descending, NullOrder::Last)],
                SortBudget::default(),
                None,
                &|_| false,
            )
            .unwrap();
        assert_eq!(
            sorted.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected.len(),
            "{text}"
        );
    }
}

#[test]
fn bloom_filters_rule_out_row_groups_an_equal_value_is_missing_from() {
    let (_directory, source) = lookup_file();
    let groups = source.row_groups().to_vec();
    let kept = |text: &str| {
        let filter = FilterExpr::parse(text).unwrap();
        groups
            .iter()
            .filter(|group| source.row_group_might_match(&filter, group))
            .map(|group| group.index)
            .collect::<Vec<_>>()
    };
    // Min and max can't rule these out: every row group spans them.
    let in_last = scattered(2500);
    assert_eq!(kept(&format!("scattered == {in_last}")), [2]);
    assert_eq!(kept("name == n2500"), [2]);
    let in_first = scattered(10);
    assert_eq!(
        kept(&format!(
            "scattered == {in_last} OR scattered == {in_first}"
        )),
        [0, 2]
    );
    assert_eq!(kept(&format!("id < 3000 AND scattered == {in_last}")), [2]);
    // Only `==` is looked up.
    assert_eq!(kept(&format!("scattered != {in_last}")), [0, 1, 2]);
    assert_eq!(kept(&format!("scattered >= {in_last}")), [0, 1, 2]);

    let window = source
        .read_filtered_from(
            &FilterExpr::parse(&format!("scattered == {in_last}")).unwrap(),
            0,
            10,
            &Projection::all(3),
            &|_| false,
        )
        .unwrap();
    assert_eq!(window.rows, [2500]);
}

#[test]
fn files_without_bloom_filters_keep_every_row_group() {
    let (_directory, source) = numbered_file(30, 10);
    let filter = FilterExpr::parse("bucket == 3").unwrap();
    assert!(
        source
            .row_groups()
            .iter()
            .all(|group| source.row_group_might_match(&filter, group))
    );
}

/// Sets a file's modification time without changing its bytes.
fn touch(path: &Path, modified: std::time::SystemTime) {
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(modified)
        .unwrap();
}

fn changed_message(source: &ParquetSource) -> Option<String> {
    source
        .check_changed(&|| false)
        .unwrap()
        .map(|change| change.summary().to_string())
}

#[test]
fn notices_a_parquet_file_rewritten_after_it_opened() {
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "ids.parquet", 0..100, false);
    let path = directory.path().join("ids.parquet");
    let source = ParquetSource::open(&path).unwrap();
    assert_eq!(changed_message(&source), None);

    write_ids(directory.path(), "ids.parquet", 0..5000, false);
    let message = changed_message(&source).unwrap();
    assert!(message.contains("ids.parquet changed on disk"), "{message}");
    // Reading the old footer against the new bytes is refused, with an
    // error the app can recognise.
    let error = source
        .read_page(0, &Projection::all(source.column_count()))
        .unwrap_err();
    assert!(error.downcast_ref::<FileChanged>().is_some(), "{error:#}");
    assert!(format!("{error:#}").contains("open it again"), "{error:#}");
    // Opening it again reads it as it is now.
    assert_eq!(ParquetSource::open(&path).unwrap().row_count(), 5000);
}

#[test]
fn notices_a_new_modification_time_with_the_same_size() {
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "ids.parquet", 0..100, false);
    let path = directory.path().join("ids.parquet");
    let source = ParquetSource::open(&path).unwrap();
    touch(
        &path,
        std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000),
    );
    assert!(changed_message(&source).is_some());
    let error = source
        .read_window(0, 10, &Projection::all(source.column_count()))
        .unwrap_err();
    assert!(error.downcast_ref::<FileChanged>().is_some(), "{error:#}");
}

#[test]
fn notices_a_removed_file() {
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "ids.parquet", 0..100, false);
    let path = directory.path().join("ids.parquet");
    let source = ParquetSource::open(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let message = changed_message(&source).unwrap();
    assert!(message.contains("was removed"), "{message}");
}

#[test]
fn notices_files_added_to_or_changed_in_a_folder() {
    let directory = TempDir::new().unwrap();
    let root = directory.path();
    write_ids(root, "year=2023/a.parquet", 0..100, false);
    write_ids(root, "year=2024/b.parquet", 100..200, false);
    let source = ParquetSource::open(root).unwrap();
    assert_eq!(changed_message(&source), None);

    // A new file in a partition folder changes that folder's time.
    // File times move in clock ticks (about 16 ms on Windows), so wait for
    // one to pass: a file added within the same tick leaves the time as it was.
    std::thread::sleep(std::time::Duration::from_millis(50));
    write_ids(root, "year=2024/c.parquet", 200..300, false);
    let message = changed_message(&source).unwrap();
    assert!(message.contains("added to or removed from"), "{message}");
    assert!(message.contains("year=2024"), "{message}");

    // A file rewritten in place changes its own size and time.
    let source = ParquetSource::open(root).unwrap();
    assert_eq!(changed_message(&source), None);
    write_ids(root, "year=2023/a.parquet", 0..5000, false);
    let message = changed_message(&source).unwrap();
    assert!(message.contains("a.parquet changed on disk"), "{message}");
}

#[test]
fn a_change_check_stops_when_cancelled() {
    let directory = TempDir::new().unwrap();
    write_ids(directory.path(), "a/x.parquet", 0..10, false);
    let source = ParquetSource::open(directory.path()).unwrap();
    let error = source.check_changed(&|| true).unwrap_err();
    assert!(error.is::<Cancelled>(), "{error:#}");
}

#[test]
fn notices_a_csv_file_changed_after_it_was_read() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("ids.csv");
    std::fs::write(
        &path, "id
1
2
",
    )
    .unwrap();
    let source = ParquetSource::open(&path).unwrap();
    assert_eq!(changed_message(&source), None);

    std::fs::write(
        &path,
        "id
1
2
3
",
    )
    .unwrap();
    let message = changed_message(&source).unwrap();
    assert!(message.contains("ids.csv changed on disk"), "{message}");
    // The rows already read stay readable from PAVI's own copy.
    let page = source
        .read_page(0, &Projection::all(source.column_count()))
        .unwrap();
    assert_eq!(
        page.batches
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        2
    );
}

/// Writes `batch` as one Parquet file at `root/relative`, in row groups of `rows`.
fn write_batch(root: &Path, relative: &str, batch: &RecordBatch, rows: usize) {
    let path = root.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rows))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

/// A folder whose second file widens `id`, stores `name` as large text,
/// adds `score` and puts its columns in another order.
fn drifted_folder() -> (TempDir, ParquetSource) {
    let directory = TempDir::new().unwrap();
    let root = directory.path();
    let old = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..4)) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(root, "part-0.parquet", &old, 2);
    let new = RecordBatch::try_from_iter(vec![
        (
            "score",
            Arc::new(arrow_array::Float64Array::from(vec![0.5, 2.5, 4.5])) as ArrayRef,
        ),
        (
            "name",
            Arc::new(arrow_array::LargeStringArray::from(vec!["e", "f", "g"])) as ArrayRef,
        ),
        (
            "id",
            Arc::new(arrow_array::Int64Array::from(vec![5_000_000_000, 5, 6])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(root, "part-1.parquet", &new, 2);
    let source = ParquetSource::open(root).unwrap();
    (directory, source)
}

#[test]
fn merges_folder_files_with_different_columns_and_types() {
    let (_directory, source) = drifted_folder();
    let schema = source.schema();
    let shape = schema
        .fields()
        .iter()
        .map(|field| {
            (
                field.name().as_str(),
                field.data_type().clone(),
                field.is_nullable(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        shape,
        [
            ("id", DataType::Int64, false),
            ("name", DataType::LargeUtf8, false),
            // Only the second file has it, so the first file's rows are null.
            ("score", DataType::Float64, true),
        ]
    );
    assert_eq!(source.row_count(), 7);
    let all = Projection::all(3);
    // A window across both files.
    let window = source.read_window(2, 4, &all).unwrap();
    assert_eq!(texts(&window, 0), ["2", "3", "5000000000", "5"]);
    assert_eq!(texts(&window, 1), ["c", "d", "e", "f"]);
    assert_eq!(texts(&window, 2), ["null", "null", "0.5", "2.5"]);
    // Only a column the first file lacks: its rows still come back, as nulls.
    let scores = source
        .read_window(0, 7, &Projection::columns(vec![2], 3).unwrap())
        .unwrap();
    assert_eq!(
        texts(&scores, 0),
        ["null", "null", "null", "null", "0.5", "2.5", "4.5"]
    );
    // Columns in another order: the same values under the same names.
    let reordered = source
        .read_window(4, 3, &Projection::columns(vec![1, 0], 3).unwrap())
        .unwrap();
    assert_eq!(texts(&reordered, 0), ["e", "f", "g"]);
    assert_eq!(texts(&reordered, 1), ["5000000000", "5", "6"]);
}

#[test]
fn filters_sorts_counts_and_groups_a_drifted_folder() {
    let (_directory, source) = drifted_folder();
    let all = Projection::all(3);
    let filtered = |expression: &str| {
        source
            .read_filtered_window(&FilterExpr::parse(expression).unwrap(), 0, 100, &all)
            .unwrap()
    };
    // On the widened column: the first file is scanned (its Int32
    // statistics aren't used for an Int64 column), the second pruned by them.
    assert_eq!(
        texts(&filtered("id >= 3"), 0),
        ["3", "5000000000", "5", "6"]
    );
    assert_eq!(texts(&filtered("id > 4000000000"), 0), ["5000000000"]);
    // On the added column: rows of the file without it are null.
    assert_eq!(texts(&filtered("score > 1"), 0), ["5", "6"]);
    assert_eq!(texts(&filtered("score IS NULL"), 0), ["0", "1", "2", "3"]);
    assert_eq!(texts(&filtered("name == f"), 0), ["5"]);
    // Counting per row group agrees with the rows read.
    let counts = source
        .count_matches_by_row_group(&FilterExpr::parse("score IS NULL").unwrap(), &|_| false)
        .unwrap();
    assert_eq!(counts.iter().sum::<u64>(), 4);
    let counts = source
        .count_matches_by_row_group(&FilterExpr::parse("id < 10").unwrap(), &|_| false)
        .unwrap();
    assert_eq!(counts.iter().sum::<u64>(), 6);

    let sorted = source
        .read_sorted_all(
            None,
            &all,
            &[SortSpec::new(2, SortDirection::Descending, NullOrder::Last)],
            SortBudget::default(),
            None,
            &|_| false,
        )
        .unwrap();
    let sorted = concat_batches(&sorted[0].schema(), &sorted).unwrap();
    assert_eq!(
        texts(&sorted, 0),
        ["6", "5", "5000000000", "0", "1", "2", "3"]
    );

    let grouped = source
        .read_aggregated(
            None,
            &AggregateSpec::new(vec![AggregateExpr::count(2), AggregateExpr::max(0)]).unwrap(),
            GroupBudget::default(),
            &|_| false,
        )
        .unwrap();
    assert_eq!(texts(&grouped, 0), ["3"]);
    assert_eq!(texts(&grouped, 1), ["5000000000"]);
}

#[test]
fn shows_each_files_statistics_in_a_drifted_folder() {
    let (_directory, source) = drifted_folder();
    let columns = source.metadata().columns();
    // Row groups: part-0 has two of 2 rows, part-1 one of 2 and one of 1.
    let score = &columns[2].row_group_statistics;
    assert_eq!(score.len(), 4);
    let missing = score[0].as_ref().unwrap();
    assert_eq!(
        (missing.min.as_deref(), missing.null_count),
        (None, Some(2))
    );
    let stored = score[2].as_ref().unwrap();
    assert_eq!(stored.min.as_deref(), Some("0.5"));
    let id = &columns[0].row_group_statistics;
    assert_eq!(id[1].as_ref().unwrap().max.as_deref(), Some("3"));
    assert_eq!(id[2].as_ref().unwrap().max.as_deref(), Some("5000000000"));
}

#[test]
fn merges_partitioned_folders_whose_files_differ() {
    let directory = TempDir::new().unwrap();
    let root = directory.path();
    write_ids(root, "year=2023/a.parquet", 0..3, false);
    let newer = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(3..5)) as ArrayRef,
        ),
        (
            "note",
            Arc::new(StringArray::from(vec!["x", "y"])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(root, "year=2024/b.parquet", &newer, 10);
    let source = ParquetSource::open(root).unwrap();
    let names = source
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    // File columns first, then the partition column.
    assert_eq!(names, ["id", "note", "year"]);
    let rows = source.read_window(0, 5, &Projection::all(3)).unwrap();
    assert_eq!(texts(&rows, 1), ["null", "null", "null", "x", "y"]);
    assert_eq!(texts(&rows, 2), ["2023", "2023", "2023", "2024", "2024"]);
}

/// 40,000 rows: `id` and `name` ("row <id>", but "Needle" at rows 5 and 35,000).
fn find_fixture() -> (TempDir, ParquetSource) {
    let directory = TempDir::new().unwrap();
    let names = (0..40_000)
        .map(|id| {
            if id == 5 || id == 35_000 {
                "Needle".to_string()
            } else {
                format!("row {id}")
            }
        })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..40_000)) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from_iter_values(names)) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(directory.path(), "find.parquet", &batch, 10_000);
    let source = ParquetSource::open(directory.path().join("find.parquet")).unwrap();
    (directory, source)
}

#[test]
fn finds_text_anywhere_in_the_file_and_wraps_around() {
    let (_directory, source) = find_fixture();
    let needle = crate::value::TextNeedle::new("NEEDLE");
    let find = |from, backwards| {
        source
            .find_text(&needle, &[0, 1], from, backwards, &|_| false)
            .unwrap()
    };
    assert_eq!(find(None, false), Some((5, 1)));
    assert_eq!(find(Some((5, 1)), false), Some((35_000, 1)));
    // Past the last match, it wraps to the first.
    assert_eq!(find(Some((35_000, 1)), false), Some((5, 1)));
    assert_eq!(find(Some((35_000, 1)), true), Some((5, 1)));
    assert_eq!(find(Some((5, 1)), true), Some((35_000, 1)));
    assert_eq!(find(None, true), Some((35_000, 1)));
    // A cell in the row it starts from, before the start, is looked at last.
    assert_eq!(find(Some((35_000, 0)), false), Some((35_000, 1)));

    // Columns in display order: the id comes before the name in a row.
    let digits = crate::value::TextNeedle::new("34999");
    assert_eq!(
        source
            .find_text(&digits, &[0, 1], None, false, &|_| false)
            .unwrap(),
        Some((34_999, 0))
    );
    assert_eq!(
        source
            .find_text(&digits, &[1, 0], None, false, &|_| false)
            .unwrap(),
        Some((34_999, 0)),
        "the name column, shown first"
    );
    // Only the columns asked for are searched.
    assert_eq!(
        source
            .find_text(&needle, &[0], None, false, &|_| false)
            .unwrap(),
        None
    );
    assert_eq!(
        source
            .find_text(
                &crate::value::TextNeedle::new("absent"),
                &[0, 1],
                None,
                false,
                &|_| false
            )
            .unwrap(),
        None
    );
    let error = source
        .find_text(&needle, &[0, 1], Some((5, 1)), false, &|looked_at| {
            looked_at > 0
        })
        .unwrap_err();
    assert!(error.is::<Cancelled>(), "{error:#}");
}

#[test]
fn filters_rows_with_text_in_any_column() {
    let (_directory, source) = find_fixture();
    let all = Projection::all(2);
    let rows = source
        .read_filtered_window(
            &FilterExpr::parse("* contains needle").unwrap(),
            0,
            100,
            &all,
        )
        .unwrap();
    assert_eq!(texts(&rows, 0), ["5", "35000"]);
    let counts = source
        .count_matches_by_row_group(&FilterExpr::parse("* contains 3999").unwrap(), &|_| false)
        .unwrap();
    // 3999, 13999, 23999, 33999 (id and name), 39990-39999.
    assert_eq!(counts.iter().sum::<u64>(), 14);
}

#[test]
fn computes_spread_and_quantiles_per_group() {
    let directory = TempDir::new().unwrap();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "g",
            Arc::new(StringArray::from(vec![
                "a", "a", "a", "a", "a", "b", "b", "c",
            ])) as ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
                Some(10),
                Some(7),
                None,
                Some(5),
            ])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_batch(directory.path(), "stats.parquet", &batch, 3);
    let source = ParquetSource::open(directory.path().join("stats.parquet")).unwrap();
    let spec = AggregateSpec::grouped(
        0,
        vec![
            AggregateExpr::of(AggregateFunction::Median, 1),
            AggregateExpr::of(AggregateFunction::quantile(0.9).unwrap(), 1),
            AggregateExpr::of(AggregateFunction::StdDev, 1),
            AggregateExpr::of(AggregateFunction::VarPop, 1),
            AggregateExpr::of(AggregateFunction::Variance, 1),
        ],
    )
    .unwrap();
    let result = source
        .read_aggregated(None, &spec, GroupBudget::default(), &|_| false)
        .unwrap();
    let names = result
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "g",
            "MEDIAN(v)",
            "QUANTILE_CONT(v, 0.9)",
            "STDDEV(v)",
            "VAR_POP(v)",
            "VARIANCE(v)"
        ]
    );
    let number = |column: usize, row: usize| {
        let values = result
            .column(column)
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .unwrap();
        (!values.is_null(row)).then(|| values.value(row))
    };
    // Group a: 1, 2, 3, 4, 10.
    assert_eq!(number(1, 0), Some(3.0));
    assert!(
        (number(2, 0).unwrap() - 7.6).abs() < 1e-9,
        "{:?}",
        number(2, 0)
    );
    assert!((number(3, 0).unwrap() - 12.5_f64.sqrt()).abs() < 1e-9);
    assert!((number(4, 0).unwrap() - 10.0).abs() < 1e-9);
    assert!((number(5, 0).unwrap() - 12.5).abs() < 1e-9);
    // Group b: 7 and a null; one value has no sample spread.
    assert_eq!(number(1, 1), Some(7.0));
    assert_eq!(number(3, 1), None);
    assert_eq!(number(4, 1), Some(0.0));
    // An even count interpolates between the middle two.
    let even = AggregateSpec::new(vec![AggregateExpr::of(AggregateFunction::Median, 1)]).unwrap();
    let filter = FilterExpr::parse("v <= 4").unwrap();
    let median = source
        .read_aggregated(Some(&filter), &even, GroupBudget::default(), &|_| false)
        .unwrap();
    assert_eq!(texts(&median, 0), ["2.5"]);

    // Text is refused with a message that names the function.
    let text = AggregateSpec::new(vec![AggregateExpr::of(AggregateFunction::Median, 0)]).unwrap();
    let error = source.validate_aggregate(&text).unwrap_err().to_string();
    assert!(error.contains("MEDIAN needs a number column"), "{error}");
    assert!(AggregateFunction::quantile(1.5).is_err());
}

/// 2,000 rows in 20 row groups of 100: keys with nulls, text, floats with
/// nulls, decimals and flags, for aggregates read in parts.
fn grouping_file() -> (TempDir, ParquetSource) {
    use arrow_array::{BooleanArray, Decimal128Array, Float64Array, Int64Array};
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("grouping.parquet");
    let rows = 0..2_000_i64;
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(rows.clone())) as ArrayRef,
        ),
        (
            "bucket",
            // Later buckets first appear in later row groups.
            Arc::new(Int32Array::from_iter(rows.clone().map(|id| {
                (id % 11 != 0).then(|| i32::try_from((id * 7) % (13 + id / 400)).unwrap())
            }))),
        ),
        (
            "name",
            Arc::new(StringArray::from_iter(rows.clone().map(|id| {
                (id % 5 != 0).then(|| format!("name-{}", (id * 31) % 97))
            }))),
        ),
        (
            "value",
            Arc::new(Float64Array::from_iter(rows.clone().map(|id| {
                (id % 3 != 0).then(|| (id as f64).sin() * 1_000.0 + 0.1)
            }))),
        ),
        (
            "amount",
            Arc::new(
                Decimal128Array::from_iter_values(rows.clone().map(|id| i128::from(id) * 37 - 900))
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from_iter(
                rows.clone().map(|id| Some(id % 4 == 1)),
            )),
        ),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .build();
    let mut writer =
        ArrowWriter::try_new(File::create(&path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    (directory, ParquetSource::open(path).unwrap())
}

/// Asserts `parts` (merged) and `whole` are the same result: the same
/// groups in the same order, floats equal up to the order of adding.
fn assert_same_aggregate(parts: &RecordBatch, whole: &RecordBatch, what: &str) {
    assert_eq!(parts.schema(), whole.schema(), "{what}");
    assert_eq!(parts.num_rows(), whole.num_rows(), "{what}");
    for (index, field) in whole.schema().fields().iter().enumerate() {
        let (left, right) = (parts.column(index), whole.column(index));
        if field.data_type() == &DataType::Float64 {
            let left = left
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            let right = right
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            for row in 0..right.len() {
                assert_eq!(
                    left.is_null(row),
                    right.is_null(row),
                    "{what}: {}",
                    field.name()
                );
                let (a, b) = (left.value(row), right.value(row));
                assert!(
                    (a - b).abs() <= 1e-9 * b.abs().max(1.0),
                    "{what}: {} row {row}: {a} vs {b}",
                    field.name()
                );
            }
        } else {
            assert_eq!(left.to_data(), right.to_data(), "{what}: {}", field.name());
        }
    }
}

#[test]
fn aggregates_read_in_parts_merge_into_the_whole_result() {
    let (_directory, source) = grouping_file();
    assert_eq!(source.row_groups().len(), 20);
    let (id, bucket, name, value, amount, flag) = (0, 1, 2, 3, 4, 5);
    let expressions = vec![
        AggregateExpr::count_all(),
        AggregateExpr::count(name),
        AggregateExpr::sum(id),
        AggregateExpr::sum(value),
        AggregateExpr::sum(amount),
        AggregateExpr::avg(value),
        AggregateExpr::avg(amount),
        AggregateExpr::min(name),
        AggregateExpr::max(name),
        AggregateExpr::min(value),
        AggregateExpr::max(amount),
        AggregateExpr::count_distinct(name),
        AggregateExpr::of(AggregateFunction::StdDev, value),
        AggregateExpr::of(AggregateFunction::VarPop, amount),
        AggregateExpr::of(AggregateFunction::Median, value),
    ];
    let filter = FilterExpr::parse("id >= 150 AND id < 1830").unwrap();
    let splits: [&[usize]; 4] = [
        &[0, 20],
        &[0, 1, 7, 20],
        &(0..=20).collect::<Vec<_>>(),
        &[0, 2, 3, 19, 20],
    ];
    for group_by in [vec![], vec![bucket], vec![flag, bucket], vec![name]] {
        let aggregate = AggregateSpec::grouped_by(group_by.clone(), expressions.clone()).unwrap();
        for filter in [None, Some(&filter)] {
            let whole = source
                .read_aggregated(filter, &aggregate, GroupBudget::default(), &|_| false)
                .unwrap();
            for split in splits {
                let mut merged: Option<PartialAggregate> = None;
                for range in split.windows(2) {
                    let part = source
                        .read_partial_aggregate(
                            filter,
                            &aggregate,
                            GroupBudget::default(),
                            range[0]..range[1],
                            &|_| false,
                        )
                        .unwrap();
                    match &mut merged {
                        Some(merged) => merged.merge(part).unwrap(),
                        None => merged = Some(part),
                    }
                }
                let parts = merged.unwrap().finish().unwrap();
                let what = format!(
                    "by {group_by:?}, filter {}, split {split:?}",
                    filter.is_some()
                );
                assert_same_aggregate(&parts, &whole, &what);
            }
        }
    }

    // COUNT(*) alone, from the footer: each part counts its own row groups.
    let count = AggregateSpec::new([AggregateExpr::count_all()]).unwrap();
    let mut merged = source
        .read_partial_aggregate(None, &count, GroupBudget::default(), 0..3, &|_| false)
        .unwrap();
    merged
        .merge(
            source
                .read_partial_aggregate(None, &count, GroupBudget::default(), 3..20, &|_| false)
                .unwrap(),
        )
        .unwrap();
    assert_eq!(
        crate::value::format_cell(merged.finish().unwrap().column(0).as_ref(), 0),
        "2000"
    );
}

#[test]
fn merged_parts_keep_to_the_group_budget() {
    let (_directory, source) = grouping_file();
    // 100 ids per row group: each part fits 150 groups, the two together don't.
    let aggregate = AggregateSpec::grouped_by(vec![0], vec![AggregateExpr::count_all()]).unwrap();
    let budget = GroupBudget::new(150, 8 * 1024 * 1024).unwrap();
    let part = |range| {
        source
            .read_partial_aggregate(None, &aggregate, budget, range, &|_| false)
            .unwrap()
    };
    let mut merged = part(0..1);
    let error = merged.merge(part(1..2)).unwrap_err();
    assert!(error.to_string().contains("150 groups"), "{error}");

    // COUNT(DISTINCT) sets that fit apart but not together, by bytes.
    let distinct = AggregateSpec::new([AggregateExpr::count_distinct(0)]).unwrap();
    let budget = GroupBudget::new(10, 5_000).unwrap();
    let part = |range| {
        source
            .read_partial_aggregate(None, &distinct, budget, range, &|_| false)
            .unwrap()
    };
    let mut merged = part(0..1);
    let error = merged.merge(part(1..2)).unwrap_err();
    assert!(error.to_string().contains("5000 bytes"), "{error}");
}
