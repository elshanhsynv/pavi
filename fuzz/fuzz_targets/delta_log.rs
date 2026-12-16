//! Arbitrary text as the log of a Delta table (ADR 0038) whose folder holds one Parquet
//! file, `a.parquet`: the first byte picks a commit or a checkpoint, the rest is its
//! actions. Or it picks a deletion vector for that file (ADR 0039): the next byte is how
//! many rows the log says it deletes, the rest its bytes. Opens the table, then reads the first page and formats every cell. A panic,
//! hang or runaway allocation here is a bug a user could hit by opening a folder.
#![no_main]

use std::fs;

use libfuzzer_sys::fuzz_target;
use parquet_reader::{ParquetSource, Projection};

fuzz_target!(
    init: pavi_fuzz::allow_contained_panics(),
    |data: &[u8]| pavi_fuzz::run(|| check(data))
);

fn check(data: &[u8]) {
    let Some((&selector, actions)) = data.split_first() else {
        return;
    };
    let table = pavi_fuzz::scratch_dir().join("delta");
    let log = table.join("_delta_log");
    let commit = log.join("00000000000000000000.json");
    let checkpoint = log.join("00000000000000000000.checkpoint.0.json");
    let file = table.join("a.parquet");
    if !file.exists() {
        fs::create_dir_all(&log).expect("create the table's folders");
        fs::write(&file, pavi_fuzz::small_parquet()).expect("write the data file");
    }
    let (used, unused) = if selector & 1 == 0 {
        (commit, checkpoint)
    } else {
        (checkpoint, commit)
    };
    let _ = fs::remove_file(unused);
    let vector_log;
    let actions = match actions.split_first() {
        Some((rows, vector)) if selector & 2 != 0 => {
            vector_log = format!(
                concat!(
                    r#"{{"protocol":{{"minReaderVersion":3}}}}"#,
                    "\n",
                    r#"{{"metaData":{{"schemaString":"{{\"fields\":[]}}"}}}}"#,
                    "\n",
                    r#"{{"add":{{"path":"a.parquet","deletionVector":{{"storageType":"i","#,
                    r#""pathOrInlineDv":"{}","sizeInBytes":{},"cardinality":{}}}}}}}"#,
                ),
                pavi_fuzz::base85(vector),
                vector.len(),
                rows % 4,
            );
            vector_log.as_bytes()
        }
        _ => actions,
    };
    fs::write(used, actions).expect("write fuzz input");
    let Ok(source) = ParquetSource::open(&table) else {
        return;
    };
    let projection = Projection::all(source.column_count());
    if let Ok(page) = source.read_page(0, &projection) {
        for batch in &page.batches {
            pavi_fuzz::format_all(batch);
        }
    }
}
