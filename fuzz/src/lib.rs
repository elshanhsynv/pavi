//! Shared fixtures for the fuzz targets and the seed generator.

use std::{
    cell::RefCell,
    fs::{self, File},
    io::{Cursor, Write},
    panic::{self, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, DictionaryArray, Float64Array,
    Int32Array, Int64Array, LargeStringArray, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMillisecondArray, types::Int32Type,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel},
    file::properties::WriterProperties,
};
use parquet_reader::{ParquetSource, value};

thread_local! {
    static LAST_PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Replaces libfuzzer-sys's panic hook, which aborts on every panic, even one PAVI catches
/// on purpose (`load_arrow_metadata`, `GuardedReader`). Call it from `fuzz_target!`'s `init:`.
/// The hook only remembers the message; [`run`] decides whether the panic was a bug.
pub fn allow_contained_panics() {
    panic::set_hook(Box::new(|info| {
        let message = info.payload_as_str().unwrap_or("non-text panic payload");
        let location = info
            .location()
            .map(|location| format!(" at {location}"))
            .unwrap_or_default();
        LAST_PANIC.with(|slot| *slot.borrow_mut() = Some(format!("{message}{location}")));
    }));
}

/// Runs one fuzz input. A panic that escapes PAVI's code is a bug: print it and abort so
/// libFuzzer saves the input.
pub fn run(check: impl FnOnce()) {
    if panic::catch_unwind(AssertUnwindSafe(check)).is_err() {
        let message = LAST_PANIC.with(|slot| slot.borrow_mut().take());
        eprintln!("panic escaped PAVI: {}", message.unwrap_or_default());
        std::process::abort();
    }
}

/// A per-process scratch directory, so parallel fuzz jobs do not share files.
pub fn scratch_dir() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("pavi-fuzz-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("create fuzz scratch dir");
    dir
}

/// A small batch covering the column types that filters, SQL and formatting accept or reject.
pub fn fixture_batch(rows: i32) -> RecordBatch {
    let ids = 0..rows;
    let tags = ListArray::from_iter_primitive::<Int32Type, _, _>(
        ids.clone()
            .map(|id| (id % 3 != 0).then(|| (0..id % 4).map(Some).collect::<Vec<_>>())),
    );
    let point = StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, false)),
            Arc::new(Int32Array::from_iter_values(ids.clone())) as ArrayRef,
        ),
        (
            Arc::new(Field::new("label", DataType::Utf8, true)),
            Arc::new(StringArray::from_iter(
                ids.clone()
                    .map(|id| (id % 2 == 0).then(|| format!("p{id}"))),
            )) as ArrayRef,
        ),
    ]);
    let category: DictionaryArray<Int32Type> = ids
        .clone()
        .map(|id| ["red", "green", "blue"][(id % 3) as usize])
        .collect();
    let timestamps = TimestampMillisecondArray::from_iter_values(
        ids.clone()
            .map(|id| 1_700_000_000_000 + i64::from(id) * 3_600_000),
    )
    .with_timezone("Europe/Berlin");
    let amounts = Decimal128Array::from_iter_values(ids.clone().map(|id| i128::from(id) * 1_234))
        .with_precision_and_scale(10, 2)
        .expect("decimal");
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(ids.clone().map(i64::from))),
        ),
        (
            "small",
            Arc::new(Int32Array::from_iter(
                ids.clone().map(|id| (id % 5 != 0).then_some(id - 3)),
            )),
        ),
        (
            "score",
            Arc::new(Float64Array::from_iter_values(
                ids.clone().map(|id| f64::from(id) * 1.5 - 4.0),
            )),
        ),
        (
            "name",
            Arc::new(StringArray::from_iter(
                ids.clone()
                    .map(|id| (id % 4 != 0).then(|| format!("name-{id}"))),
            )),
        ),
        (
            "text",
            Arc::new(LargeStringArray::from_iter_values(
                ids.clone().map(|id| "é".repeat((id % 5) as usize)),
            )),
        ),
        (
            "active",
            Arc::new(BooleanArray::from_iter(
                ids.clone().map(|id| Some(id % 2 == 0)),
            )),
        ),
        (
            "day",
            Arc::new(Date32Array::from_iter_values(
                ids.clone().map(|id| 19_700 + id),
            )),
        ),
        ("ts", Arc::new(timestamps)),
        ("amount", Arc::new(amounts)),
        (
            "at",
            Arc::new(arrow_array::Time64MicrosecondArray::from_iter(
                ids.clone()
                    .map(|id| (id % 6 != 0).then_some(i64::from(id) * 600_000_000)),
            )),
        ),
        ("category", Arc::new(category)),
        (
            "wait",
            Arc::new(arrow_array::DurationMillisecondArray::from_iter(
                ids.clone()
                    .map(|id| (id % 7 != 0).then_some(i64::from(id) * 250)),
            )),
        ),
        (
            "blob",
            Arc::new(arrow_array::BinaryArray::from_iter(
                ids.clone()
                    .map(|id| (id % 5 != 1).then(|| id.to_le_bytes().to_vec())),
            )),
        ),
        ("tags", Arc::new(tags)),
        ("point", Arc::new(point)),
    ];
    let fields: Fields = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, array)| array).collect(),
    )
    .expect("fixture batch")
}

/// Writes `batch` as Parquet with the given compression and row-group size.
pub fn write_parquet(
    path: &Path,
    batch: &RecordBatch,
    compression: Compression,
    row_group_rows: usize,
) {
    let properties = WriterProperties::builder()
        .set_compression(compression)
        .set_max_row_group_row_count(Some(row_group_rows))
        // Several pages per row group, and bloom filters, so filtered reads
        // exercise page and bloom filter pruning (ADR 0014).
        .set_data_page_row_count_limit(4)
        .set_write_batch_size(4)
        .set_bloom_filter_enabled(true)
        .build();
    let file = File::create(path).expect("create parquet");
    let mut writer =
        ArrowWriter::try_new(file, batch.schema(), Some(properties)).expect("parquet writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close parquet");
}

/// The data file of the table that `delta_log` inputs describe: a number (field ID 1)
/// and a struct (2) with a number in it (3), so that logs can map its columns.
pub fn small_parquet() -> Vec<u8> {
    let path = scratch_dir().join("small.parquet");
    let ids = Arc::new(Int64Array::from_iter_values(0..3)) as ArrayRef;
    let field = |name: &str, id: i32, data_type: &DataType| {
        Field::new(name, data_type.clone(), true)
            .with_metadata([("PARQUET:field_id".to_owned(), id.to_string())])
    };
    let inner = StructArray::from(vec![(
        Arc::new(field("c-3", 3, ids.data_type())),
        ids.clone(),
    )]);
    let schema = Schema::new(vec![
        field("id", 1, ids.data_type()),
        field("c-2", 2, inner.data_type()),
    ]);
    let batch =
        RecordBatch::try_new(Arc::new(schema), vec![ids, Arc::new(inner)]).expect("small batch");
    write_parquet(&path, &batch, Compression::UNCOMPRESSED, 16);
    std::fs::read(&path).expect("read small parquet")
}

/// The source that SQL and filter inputs run against, opened once per process.
pub fn fixture_source() -> Arc<ParquetSource> {
    static SOURCE: OnceLock<Arc<ParquetSource>> = OnceLock::new();
    SOURCE
        .get_or_init(|| {
            let path = scratch_dir().join("fixture.parquet");
            write_parquet(&path, &fixture_batch(40), Compression::SNAPPY, 16);
            Arc::new(ParquetSource::open(&path).expect("open fixture"))
        })
        .clone()
}

/// Formats every cell the way the grid, CSV export and profiling would.
pub fn format_all(batch: &RecordBatch) {
    for column in batch.columns() {
        for row in 0..column.len() {
            let _ = value::format_cell_with_limit(column.as_ref(), row, 256);
            let _ = value::scalar_text(column.as_ref(), row);
        }
    }
}

/// Seed Parquet files: every fixture column type, under each codec PAVI can read.
pub fn parquet_seeds() -> Vec<(String, Vec<u8>)> {
    let codecs = [
        ("plain", Compression::UNCOMPRESSED),
        ("snappy", Compression::SNAPPY),
        ("zstd", Compression::ZSTD(ZstdLevel::default())),
        ("gzip", Compression::GZIP(GzipLevel::default())),
        ("lz4", Compression::LZ4_RAW),
        ("brotli", Compression::BROTLI(BrotliLevel::default())),
    ];
    let dir = scratch_dir();
    codecs
        .into_iter()
        .map(|(name, codec)| {
            let path = dir.join(format!("seed-{name}"));
            write_parquet(&path, &fixture_batch(12), codec, 5);
            (format!("seed-{name}"), fs::read(&path).expect("read seed"))
        })
        .collect()
}

/// File extensions the `other_formats` target picks from with its first byte
/// (its low three bits): every format PAVI imports, so the legacy workbook
/// readers (`.xls`, `.xlsb`, `.ods`) are fuzzed as well as `.xlsx`.
pub const OTHER_FORMAT_EXTENSIONS: &[&str] =
    &["csv", "tsv", "jsonl", "arrow", "xlsx", "xls", "xlsb", "ods"];

/// Seeds for `other_formats`: the selector byte, then a small file of that format.
pub fn other_format_seeds() -> Vec<(String, Vec<u8>)> {
    let with = |selector: u8, bytes: &[u8]| {
        let mut seed = vec![selector];
        seed.extend_from_slice(bytes);
        seed
    };
    let mut arrow = Vec::new();
    let batch = fixture_batch(12);
    let mut writer =
        arrow_ipc::writer::FileWriter::try_new(&mut arrow, &batch.schema()).expect("ipc writer");
    writer.write(&batch).expect("write ipc");
    writer.finish().expect("finish ipc");
    drop(writer);
    let mut xlsx = Vec::new();
    let mut writer = parquet_reader::export::BatchWriter::new(
        parquet_reader::export::ExportFormat::Xlsx,
        &mut xlsx,
        batch.schema(),
    )
    .expect("xlsx writer");
    writer.write(&batch).expect("write xlsx");
    writer.finish().expect("finish xlsx");
    vec![
        (
            "seed-csv".to_string(),
            with(0, b"id,name,score,day\n1,\"a, b\",1.5,2024-01-02\n2,,x,\n"),
        ),
        ("seed-tsv".to_string(), with(1, b"a\tb\n1\ttrue\n")),
        (
            "seed-jsonl".to_string(),
            with(
                2,
                b"{\"id\": 1, \"tags\": [1, 2], \"point\": {\"x\": 0.5}}\n{\"id\": null}\n",
            ),
        ),
        (
            "seed-json-array".to_string(),
            with(2, b"[{\"id\": 1, \"s\": \"]\\\"[\"}, {\"id\": 2}]"),
        ),
        ("seed-arrow".to_string(), with(3, &arrow)),
        ("seed-xlsx".to_string(), with(4, &xlsx)),
        ("seed-xls".to_string(), with(5, &xls_seed())),
        ("seed-xlsb".to_string(), with(6, &xlsb_seed())),
        ("seed-ods".to_string(), with(7, &ods_seed())),
    ]
}

/// The cells every workbook seed holds: a header row, then a number, a
/// text, a true/false and a date-like number per row.
const WORKBOOK_HEADER: [&str; 4] = ["id", "name", "flag", "day"];
const WORKBOOK_ROWS: u16 = 3;

/// A small `.xls`: BIFF8 records in the "Workbook" stream of an OLE2
/// (compound file) container. The workbook globals give one sheet and a
/// shared string table for the header; the sheet has Dimensions, LabelSst,
/// Number, Label and BoolErr cells.
fn xls_seed() -> Vec<u8> {
    fn record(out: &mut Vec<u8>, typ: u16, data: &[u8]) {
        out.extend_from_slice(&typ.to_le_bytes());
        out.extend_from_slice(
            &u16::try_from(data.len())
                .expect("small record")
                .to_le_bytes(),
        );
        out.extend_from_slice(data);
    }
    // BOF: BIFF8, then the substream's kind (5 globals, 0x10 a worksheet).
    let bof = |kind: u16| {
        let mut data = Vec::new();
        data.extend_from_slice(&0x0600_u16.to_le_bytes());
        data.extend_from_slice(&kind.to_le_bytes());
        data.extend_from_slice(&[0; 12]);
        data
    };
    // Row, column and format index, the start of every cell record.
    let cell = |row: u16, column: u16| {
        let mut data = Vec::new();
        data.extend_from_slice(&row.to_le_bytes());
        data.extend_from_slice(&column.to_le_bytes());
        data.extend_from_slice(&0_u16.to_le_bytes());
        data
    };
    // A string as Label and SST hold it: length, flags (0: one byte a
    // character), characters.
    let string = |data: &mut Vec<u8>, text: &str| {
        data.extend_from_slice(&u16::try_from(text.len()).expect("short text").to_le_bytes());
        data.push(0);
        data.extend_from_slice(text.as_bytes());
    };

    let mut sheet = Vec::new();
    record(&mut sheet, 0x0809, &bof(0x0010));
    let mut dimensions = Vec::new();
    dimensions.extend_from_slice(&0_u32.to_le_bytes());
    dimensions.extend_from_slice(&u32::from(WORKBOOK_ROWS).to_le_bytes());
    dimensions.extend_from_slice(&0_u16.to_le_bytes());
    dimensions.extend_from_slice(&4_u16.to_le_bytes());
    dimensions.extend_from_slice(&0_u16.to_le_bytes());
    record(&mut sheet, 0x0200, &dimensions);
    for (column, index) in (0_u16..).zip(0_u32..4) {
        let mut data = cell(0, column);
        data.extend_from_slice(&index.to_le_bytes());
        record(&mut sheet, 0x00FD, &data); // LabelSst
    }
    for row in 1..WORKBOOK_ROWS {
        let mut data = cell(row, 0);
        data.extend_from_slice(&(f64::from(row) * 1.5).to_le_bytes());
        record(&mut sheet, 0x0203, &data); // Number
        let mut data = cell(row, 1);
        string(&mut data, &format!("name {row}"));
        record(&mut sheet, 0x0204, &data); // Label
        let mut data = cell(row, 2);
        data.extend_from_slice(&[u8::from(row == 1), 0]);
        record(&mut sheet, 0x0205, &data); // BoolErr: a boolean
        let mut data = cell(row, 3);
        data.extend_from_slice(&(45_000.0 + f64::from(row)).to_le_bytes());
        record(&mut sheet, 0x0203, &data);
    }
    record(&mut sheet, 0x000A, &[]); // EOF

    let name = "Sheet1";
    let mut globals = Vec::new();
    record(&mut globals, 0x0809, &bof(0x0005));
    record(&mut globals, 0x0042, &1200_u16.to_le_bytes()); // CodePage: UTF-16
    // BoundSheet8: where the sheet starts in the stream (filled in below),
    // visible, a worksheet, its name.
    let offset_at = globals.len() + 4;
    let mut bound = vec![
        0,
        0,
        0,
        0,
        0,
        0,
        u8::try_from(name.len()).expect("short name"),
        0,
    ];
    bound.extend_from_slice(name.as_bytes());
    record(&mut globals, 0x0085, &bound);
    let mut sst = Vec::new();
    sst.extend_from_slice(&4_u32.to_le_bytes());
    sst.extend_from_slice(&4_u32.to_le_bytes());
    for text in WORKBOOK_HEADER {
        string(&mut sst, text);
    }
    record(&mut globals, 0x00FC, &sst);
    record(&mut globals, 0x000A, &[]); // EOF
    let offset = u32::try_from(globals.len())
        .expect("small stream")
        .to_le_bytes();
    globals[offset_at..offset_at + 4].copy_from_slice(&offset);
    globals.extend_from_slice(&sheet);

    let mut file = cfb::CompoundFile::create(Cursor::new(Vec::new())).expect("compound file");
    file.create_stream("/Workbook")
        .expect("workbook stream")
        .write_all(&globals)
        .expect("write workbook");
    file.flush().expect("flush compound file");
    file.into_inner().into_inner()
}

/// A zip of `parts`, stored uncompressed, so the fuzzer's changes land on
/// the parts themselves (a changed byte still fails the entry's checksum).
fn stored_zip(parts: &[(&str, Vec<u8>)]) -> Vec<u8> {
    let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
    let options =
        zip::write::SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
    for (name, bytes) in parts {
        zip.start_file(*name, options).expect("zip entry");
        zip.write_all(bytes).expect("write zip entry");
    }
    zip.finish().expect("finish zip").into_inner()
}

/// A small `.xlsb`: the workbook's and the sheet's binary records (BIFF12,
/// MS-XLSB) in a zip with the relationship that links them.
fn xlsb_seed() -> Vec<u8> {
    // A record: its type and length as 7-bit groups, then its data.
    fn record(out: &mut Vec<u8>, typ: u16, data: &[u8]) {
        if typ < 0x80 {
            out.push(u8::try_from(typ).expect("one byte"));
        } else {
            out.push(u8::try_from(typ & 0x7F).expect("seven bits") | 0x80);
            out.push(u8::try_from(typ >> 7).expect("second byte"));
        }
        let mut length = data.len();
        loop {
            let byte = u8::try_from(length & 0x7F).expect("seven bits");
            length >>= 7;
            if length == 0 {
                out.push(byte);
                break;
            }
            out.push(byte | 0x80);
        }
        out.extend_from_slice(data);
    }
    let wide = |data: &mut Vec<u8>, text: &str| {
        let units = text.encode_utf16().collect::<Vec<_>>();
        data.extend_from_slice(
            &u32::try_from(units.len())
                .expect("short text")
                .to_le_bytes(),
        );
        for unit in units {
            data.extend_from_slice(&unit.to_le_bytes());
        }
    };
    // Column and style, the start of every cell record.
    let cell = |column: u32| {
        let mut data = Vec::new();
        data.extend_from_slice(&column.to_le_bytes());
        data.extend_from_slice(&0_u32.to_le_bytes());
        data
    };

    let mut workbook = Vec::new();
    record(&mut workbook, 0x0083, &[]); // BrtBeginBook
    record(&mut workbook, 0x008F, &[]); // BrtBeginBundleShs
    let mut bundle = Vec::new();
    bundle.extend_from_slice(&0_u32.to_le_bytes()); // visible
    bundle.extend_from_slice(&1_u32.to_le_bytes()); // sheet id
    wide(&mut bundle, "rId1");
    wide(&mut bundle, "Sheet1");
    record(&mut workbook, 0x009C, &bundle); // BrtBundleSh
    record(&mut workbook, 0x0090, &[]); // BrtEndBundleShs
    record(&mut workbook, 0x0084, &[]); // BrtEndBook

    let mut sheet = Vec::new();
    record(&mut sheet, 0x0081, &[]); // BrtBeginSheet
    let mut dimensions = Vec::new();
    for value in [0, u32::from(WORKBOOK_ROWS) - 1, 0, 3_u32] {
        dimensions.extend_from_slice(&value.to_le_bytes());
    }
    record(&mut sheet, 0x0094, &dimensions); // BrtWsDim
    record(&mut sheet, 0x0091, &[]); // BrtBeginSheetData
    for row in 0..u32::from(WORKBOOK_ROWS) {
        let mut header = row.to_le_bytes().to_vec();
        header.extend_from_slice(&[0; 13]);
        record(&mut sheet, 0x0000, &header); // BrtRowHdr
        if row == 0 {
            for (column, text) in (0_u32..).zip(WORKBOOK_HEADER) {
                let mut data = cell(column);
                wide(&mut data, text);
                record(&mut sheet, 0x0006, &data); // BrtCellSt
            }
            continue;
        }
        let mut data = cell(0);
        data.extend_from_slice(&(f64::from(row) * 1.5).to_le_bytes());
        record(&mut sheet, 0x0005, &data); // BrtCellReal
        let mut data = cell(1);
        wide(&mut data, &format!("name {row}"));
        record(&mut sheet, 0x0006, &data); // BrtCellSt
        let mut data = cell(2);
        data.push(u8::from(row == 1));
        record(&mut sheet, 0x0004, &data); // BrtCellBool
        let mut data = cell(3);
        // An RK number: a whole number shifted left by two, flagged whole.
        let rk = (45_000_i32 + i32::try_from(row).expect("few rows")) << 2 | 2;
        data.extend_from_slice(&rk.to_le_bytes());
        record(&mut sheet, 0x0002, &data); // BrtCellRk
    }
    record(&mut sheet, 0x0092, &[]); // BrtEndSheetData
    record(&mut sheet, 0x0082, &[]); // BrtEndSheet

    let relationships = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/></Relationships>"#;
    let content_types = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="bin" ContentType="application/vnd.ms-excel.sheet.binary.macroEnabled.main"/><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/></Types>"#;
    stored_zip(&[
        ("[Content_Types].xml", content_types.to_vec()),
        ("xl/workbook.bin", workbook),
        ("xl/_rels/workbook.bin.rels", relationships.to_vec()),
        ("xl/worksheets/sheet1.bin", sheet),
    ])
}

/// A small `.ods`: OpenDocument's `mimetype`, `content.xml` and manifest, with a
/// string, float, boolean and date cell a row and a repeated row.
fn ods_seed() -> Vec<u8> {
    let mut content = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document-content xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0" office:version="1.2"><office:body><office:spreadsheet><table:table table:name="Sheet1"><table:table-row>"#,
    );
    for text in WORKBOOK_HEADER {
        content.push_str(&format!(
            r#"<table:table-cell office:value-type="string"><text:p>{text}</text:p></table:table-cell>"#
        ));
    }
    content.push_str("</table:table-row>");
    for row in 1..WORKBOOK_ROWS {
        let repeated = if row == 1 {
            ""
        } else {
            r#" table:number-rows-repeated="2""#
        };
        content.push_str(&format!(
            r#"<table:table-row{repeated}><table:table-cell office:value-type="float" office:value="{}"><text:p>x</text:p></table:table-cell><table:table-cell office:value-type="string"><text:p>name {row}</text:p></table:table-cell><table:table-cell office:value-type="boolean" office:boolean-value="{}"><text:p>x</text:p></table:table-cell><table:table-cell office:value-type="date" office:date-value="2024-01-0{row}"><text:p>x</text:p></table:table-cell></table:table-row>"#,
            f64::from(row) * 1.5,
            row == 1,
        ));
    }
    content.push_str("</table:table></office:spreadsheet></office:body></office:document-content>");
    stored_zip(&[
        (
            "mimetype",
            b"application/vnd.oasis.opendocument.spreadsheet".to_vec(),
        ),
        ("content.xml", content.into_bytes()),
        (
            "META-INF/manifest.xml",
            br#"<?xml version="1.0" encoding="UTF-8"?>
<manifest:manifest xmlns:manifest="urn:oasis:names:tc:opendocument:xmlns:manifest:1.0" manifest:version="1.2"><manifest:file-entry manifest:full-path="/" manifest:media-type="application/vnd.oasis.opendocument.spreadsheet"/><manifest:file-entry manifest:full-path="content.xml" manifest:media-type="text/xml"/></manifest:manifest>"#
                .to_vec(),
        ),
    ])
}

#[cfg(test)]
mod tests {
    use parquet_reader::{ImportOptions, ParquetSource};

    /// Every `other_formats` seed is a file PAVI opens, so the fuzzer starts
    /// from real structure in each format.
    #[test]
    fn every_other_format_seed_opens() {
        for (name, bytes) in super::other_format_seeds() {
            let (&selector, contents) = bytes.split_first().unwrap();
            let extension = super::OTHER_FORMAT_EXTENSIONS
                [usize::from(selector) % super::OTHER_FORMAT_EXTENSIONS.len()];
            let path = super::scratch_dir().join(format!("check-{name}.{extension}"));
            std::fs::write(&path, contents).unwrap();
            let source =
                ParquetSource::open_with_options(&path, None, &ImportOptions::default(), &|_| {
                    false
                })
                .unwrap_or_else(|error| panic!("{name}: {error:#}"));
            assert!(source.row_count() >= 1, "{name}: no rows");
            if ["xls", "xlsb", "ods"].contains(&extension) {
                // The header row names the columns; the rest are rows.
                assert_eq!(source.column_count(), 4, "{name}");
                assert!(
                    source.row_count() >= 2,
                    "{name}: {} rows",
                    source.row_count()
                );
            }
        }
    }
}

pub const FILTER_SEEDS: &[&str] = &[
    "id >= 3",
    "small != 2",
    "score < 1.5",
    "name contains \"me-1\"",
    "name STARTS WITH na AND text ends with é",
    "(category starts with \"r\" OR name ends with '-1') AND id IS NOT NULL",
    "text contains é",
    "active == true",
    "day >= 2023-12-10",
    "ts < 2023-11-15T02:00:00",
    "ts >= 2023-11-14T23:13:20+01:00",
    "amount > 10",
    "category == red",
    "tags == 1",
    "0 > 42",
    "id >= 3 AND (name contains me OR active == true)",
    "category IN (red, \"dark blue\") OR score NOT BETWEEN 1 AND 2.5",
    "name LIKE me-_% AND text IS NOT NULL OR amount IS NULL",
    "amount > 10.5 AND at < 01:30:00",
    "amount == 12.340 OR at BETWEEN 00:10:00 AND 00:20:00.5",
    "wait >= PT1.5S AND wait < 5000",
    "blob == 0x05000000 OR category == 'red'",
    "* contains me-1",
    "* contains \"2023-12\" OR id > 3",
    "(* contains RED AND score < 2) OR * contains é",
    "point.x >= 3 AND point.label IS NOT NULL",
    "point.label starts with p1 OR point.nope == 1 OR id.x == 2",
];

/// Logs of a Delta table, after the byte that picks a commit (`0`) or a checkpoint (`1`).
pub const DELTA_SEEDS: &[&str] = &[
    concat!(
        "0",
        r#"{"protocol":{"minReaderVersion":3,"readerFeatures":["deletionVectors","timestampNtz"]}}"#,
        "\n",
        r#"{"metaData":{"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\"},{\"name\":\"day\",\"type\":\"date\"},{\"name\":\"tags\",\"type\":{\"type\":\"map\",\"keyType\":\"string\",\"valueType\":{\"type\":\"array\",\"elementType\":\"decimal(10,2)\"}}}]}","partitionColumns":["day"],"configuration":{"delta.columnMapping.mode":"none"}}}"#,
        "\n",
        r#"{"add":{"path":"b%20c.parquet","partitionValues":{"day":null}}}"#,
        "\n",
        r#"{"add":{"path":"a.parquet","partitionValues":{"day":"2024-01-02"}}}"#,
        "\n",
        r#"{"remove":{"path":"b c.parquet"}}"#,
    ),
    concat!(
        "1",
        r#"{"protocol":{"minReaderVersion":1}}"#,
        "\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"at\",\"type\":\"timestamp\"}]}","partitionColumns":["at"]}}"#,
        "\n",
        r#"{"add":{"path":"a.parquet","partitionValues":{"at":"2024-01-02 03:04:05"},"deletionVector":null}}"#,
        "\n",
        r#"{"sidecar":{"path":"../x.parquet"}}"#,
    ),
    concat!(
        "0",
        r#"{"protocol":{"minReaderVersion":2}}"#,
        "\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"Order ID\",\"type\":\"long\",\"metadata\":{\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"id\"}},{\"name\":\"Place\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"n\",\"type\":\"long\",\"metadata\":{\"delta.columnMapping.id\":3,\"delta.columnMapping.physicalName\":\"c-3\"}},{\"name\":\"added\",\"type\":\"string\",\"metadata\":{\"delta.columnMapping.id\":4,\"delta.columnMapping.physicalName\":\"c-4\"}}]},\"metadata\":{\"delta.columnMapping.id\":2,\"delta.columnMapping.physicalName\":\"c-2\"}},{\"name\":\"day\",\"type\":\"date\",\"metadata\":{\"delta.columnMapping.id\":5,\"delta.columnMapping.physicalName\":\"c-5\"}}]}","partitionColumns":["day"],"configuration":{"delta.columnMapping.mode":"name"}}}"#,
        "\n",
        r#"{"add":{"path":"a.parquet","partitionValues":{"c-5":"2024-01-02"}}}"#,
    ),
    concat!(
        "0",
        r#"{"protocol":{"minReaderVersion":2}}"#,
        "\n",
        r#"{"metaData":{"schemaString":"{\"fields\":[{\"name\":\"Order ID\",\"type\":\"long\",\"metadata\":{\"delta.columnMapping.id\":1,\"delta.columnMapping.physicalName\":\"id\"}},{\"name\":\"Place\",\"type\":{\"type\":\"struct\",\"fields\":[{\"name\":\"n\",\"type\":\"long\",\"metadata\":{\"delta.columnMapping.id\":3,\"delta.columnMapping.physicalName\":\"c-3\"}},{\"name\":\"added\",\"type\":\"string\",\"metadata\":{\"delta.columnMapping.id\":4,\"delta.columnMapping.physicalName\":\"c-4\"}}]},\"metadata\":{\"delta.columnMapping.id\":2,\"delta.columnMapping.physicalName\":\"c-2\"}},{\"name\":\"day\",\"type\":\"date\",\"metadata\":{\"delta.columnMapping.id\":5,\"delta.columnMapping.physicalName\":\"c-5\"}}]}","partitionColumns":["day"],"configuration":{"delta.columnMapping.mode":"id"}}}"#,
        "\n",
        r#"{"add":{"path":"a.parquet","partitionValues":{"c-5":"2024-01-02"}}}"#,
    ),
];

/// Deletion vectors, after the byte that picks one (`2`) and the number of rows it
/// deletes: row 1 as a list, then rows 0 and 1 as a run.
pub const DELTA_VECTOR_SEEDS: &[&[u8]] = &[
    b"2\x01\xd1\xd3\x39\x64\x01\0\0\0\0\0\0\0\0\0\0\0\x3a\x30\0\0\x01\0\0\0\0\0\0\0\x10\0\0\0\x01\0",
    b"2\x02\xd1\xd3\x39\x64\x01\0\0\0\0\0\0\0\0\0\0\0\x3b\x30\0\0\x01\0\0\x01\0\x01\0\0\0\x01\0",
];

/// Z85, the base 85 text a Delta log holds a deletion vector as.
pub fn base85(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 85] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let mut text = String::new();
    for group in bytes.chunks(4) {
        let mut word = [0; 4];
        word[..group.len()].copy_from_slice(group);
        let value = u32::from_be_bytes(word) as usize;
        for place in [85 * 85 * 85 * 85, 85 * 85 * 85, 85 * 85, 85, 1] {
            text.push(char::from(DIGITS[value / place % 85]));
        }
    }
    text
}

pub const SQL_SEEDS: &[&str] = &[
    "SELECT * FROM dataset",
    "SELECT name, id FROM dataset WHERE score > 2.5 LIMIT 7",
    "SELECT id FROM dataset WHERE day >= '2023-12-10' ORDER BY id DESC LIMIT 3",
    "SELECT name, ts FROM dataset ORDER BY ts",
    "SELECT COUNT(*) FROM dataset",
    "SELECT category, COUNT(*), SUM(score), AVG(small), MIN(ts), MAX(name) FROM dataset GROUP BY category",
    "SELECT active, MAX(day) FROM dataset WHERE id < 30 GROUP BY active",
    "SELECT * FROM dataset WHERE name LIKE '%2%'",
    "SELECT id FROM other",
    "SELECT id FROM dataset WHERE (id < 5 OR id > 30) AND active = true",
    "SELECT name FROM dataset WHERE category IN ('red', 'blue') AND score NOT BETWEEN 1 AND 2",
    "SELECT COUNT(*) FROM dataset WHERE name LIKE 'me-_%' AND amount IS NOT NULL",
    "SELECT SUM(amount), AVG(amount), MIN(at), MAX(at) FROM dataset WHERE at > '00:30:00'",
    "SELECT at, COUNT(*) FROM dataset GROUP BY at",
    "SELECT id FROM dataset ORDER BY amount DESC LIMIT 5",
    "SELECT id, name FROM dataset ORDER BY active DESC, day, id DESC",
    "SELECT active, category, COUNT(*), MAX(score) FROM dataset GROUP BY active, category",
    "SELECT a.id, b.name FROM dataset a JOIN dataset b ON a.id = b.id WHERE a.score > 1",
    "SELECT a.category, COUNT(*) FROM dataset a LEFT JOIN dataset b ON a.id = b.small GROUP BY a.category",
    "SELECT * FROM dataset a JOIN dataset b ON a.category = b.category AND a.active = b.active LIMIT 9",
    "SELECT id FROM dataset WHERE id IN (SELECT small FROM dataset WHERE active = true)",
    "SELECT id FROM dataset WHERE name NOT IN (SELECT name FROM dataset WHERE id < 3)",
    "SELECT id FROM dataset WHERE score > (SELECT AVG(score) FROM dataset)",
    "SELECT name FROM (SELECT id, name FROM dataset WHERE id < 10) t ORDER BY id DESC",
    "SELECT category, COUNT(*) AS n FROM dataset GROUP BY category HAVING n > 1 ORDER BY n DESC, 1",
    "SELECT active, COUNT(DISTINCT name), SUM(score) FROM dataset GROUP BY active ORDER BY SUM(score) LIMIT 1",
    "SELECT DISTINCT category, active FROM dataset ORDER BY category DESC",
    "SELECT id AS key, name AS label FROM dataset ORDER BY key DESC LIMIT 4",
    "SELECT id * 2 + small AS x, UPPER(name) || '!', CASE WHEN score > 2 THEN 'hi' ELSE 'lo' END FROM dataset",
    "SELECT YEAR(day), COUNT(*), SUM(score * 2) FROM dataset WHERE id % 3 = 0 GROUP BY YEAR(day)",
    "SELECT name FROM dataset WHERE LENGTH(name) > small AND NOT (active) ORDER BY ROUND(score / 3, 1) DESC",
    "SELECT CAST(score AS DECIMAL(10, 2)), TRY_CAST(name AS INT), COALESCE(amount, 0) FROM dataset",
    "SELECT ROUND(AVG(score), 2) AS mean, category, SUM(score) / COUNT(*) FROM dataset GROUP BY category HAVING mean > 1 ORDER BY 2",
    "SELECT category, MIN(wait), MAX(blob), COUNT(DISTINCT blob) FROM dataset WHERE wait > 'PT1S' GROUP BY category ORDER BY MIN(wait) DESC",
    "SELECT category, MEDIAN(score), QUANTILE_CONT(amount, 0.9), STDDEV(id), VAR_POP(score) FROM dataset GROUP BY category",
    "SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY score DESC) FROM dataset WHERE id > 2",
    "SELECT DATE_TRUNC('week', day), DATE_DIFF('month', day, DATE '2024-02-29'), day + INTERVAL '1 month 2 days' FROM dataset",
    "SELECT REPLACE(name, 'me', 'you'), ts - INTERVAL 90 MINUTE FROM dataset WHERE ts < NOW() AND day <= CURRENT_DATE",
    "SELECT LEFT(name, 2), RIGHT(name, id), POSITION('e' IN name), LTRIM(name), IF(score > 2, 'hi', NULLIF(category, 'red')) FROM dataset",
    "SELECT FLOOR(score), CEIL(amount), POWER(score, small), SQRT(id - 3), GREATEST(id, small, score), LEAST(day, ts) FROM dataset",
    "SELECT MONTHNAME(day), DAYNAME(ts), STRFTIME(ts, '%Y-%m-%d %H:%M'), STRFTIME(day, '%q %Z') FROM dataset WHERE STRPOS(name, '1') > 0",
    "SELECT id, name FROM dataset WHERE id < 3 UNION ALL SELECT id, category FROM dataset WHERE id > 7 ORDER BY 1 DESC LIMIT 4",
    "WITH red AS (SELECT id, score FROM dataset WHERE category = 'red') SELECT id FROM red UNION SELECT id FROM dataset WHERE score > 2",
    "SELECT id, ROW_NUMBER() OVER (PARTITION BY category ORDER BY score DESC NULLS FIRST) AS rn, RANK() OVER (ORDER BY day), DENSE_RANK() OVER (ORDER BY day) FROM dataset ORDER BY rn",
    "SELECT id, score - LAG(score, 2, 0) OVER (ORDER BY id), LEAD(name) OVER (PARTITION BY active ORDER BY id) FROM dataset WHERE id > 1",
    "SELECT category, SUM(amount) OVER (PARTITION BY category), AVG(score) OVER (ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), MAX(day) OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM dataset",
    "SELECT id FROM (SELECT id, COUNT(*) OVER (PARTITION BY category ORDER BY id) AS n FROM dataset) AS t WHERE n < 3",
    "SELECT point.x * 2, UPPER(point.label), (point)['label'] FROM dataset WHERE point.x > 2 ORDER BY point.label DESC",
    "SELECT d.point.label, COUNT(*), SUM(d.point.x) FROM dataset AS d GROUP BY d.point.label HAVING COUNT(*) > 0",
];

/// One runtime shared by fuzz inputs that need the query engine. It is kept in a
/// static (not leaked), so the leak checker sees it as still in use at exit.
pub fn runtime() -> pavi_runtime::RuntimeHandle {
    static RUNTIME: OnceLock<std::sync::Mutex<pavi_runtime::Runtime>> = OnceLock::new();
    RUNTIME
        .get_or_init(|| {
            std::sync::Mutex::new(
                pavi_runtime::Runtime::new(pavi_runtime::RuntimeConfig {
                    worker_count: 2,
                    queue_capacity: 32,
                })
                .expect("start the fuzz runtime"),
            )
        })
        .lock()
        .expect("fuzz runtime lock")
        .handle()
}
