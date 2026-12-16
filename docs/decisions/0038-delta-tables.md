# 0038. A Delta table's folder is read through its log

- Status: accepted
- Date: 2026-12-16
- Amends: [0006](0006-folder-datasets.md) (a folder is every `.parquet` file below it)

## Context
A Delta Lake table is a folder of Parquet files plus `_delta_log`, which says which files the table holds at each version. Deleting, updating or compacting rows writes new files and leaves the old ones until a vacuum. PAVI skipped `_delta_log` and read every file, so it showed deleted and outdated rows, counted rows twice, and said nothing. Iceberg tables keep old files the same way.

## Decision
- **Read the log.** A folder with a `_delta_log` folder opens as the table's newest version (`delta::read_table`): the newest whole checkpoint (one file, in parts, or "V2" with sidecars), then every commit after it. A missing commit fails the open. `_last_checkpoint` and compacted commits are only shortcuts and aren't read.
- **No new dependency.** The `deltalake` crate needs tokio, which is banned (ADR 0001). What a reader needs is small: JSON lines, and checkpoints that are Parquet files, read with `ParquetSource` and turned into the same JSON lines.
- **Columns** come in the log's order, partition columns last as in other folders. The files give their own types (ADR 0019). The log types a column that no file has yet, and the partition columns: whole numbers as `Int64`, dates, timestamps, decimals, floats and booleans as themselves, the rest as text. Filters on whole-number, date and text partitions skip other partitions' files.
- **Refused, with the reason,** rather than shown wrong: files with deletion vectors, column mapping, reader versions above 3, reader features not on a list of known ones, and files outside the folder (shallow clones). A feature that is on but unused, such as deletion vectors before the first delete, is fine.
- **The log is untrusted.** A path in it must stay inside the table's folder. At most 256 MB of log text is read (`MAX_DELTA_LOG_BYTES`), and the folder limits (4,096 files, 256 MB of footers) apply to the files the table holds now.
- **Changes.** The change check (ADR 0018) watches the log's folder instead of the data folders, so a commit offers a reload and an uncommitted file doesn't.
- **Other ways in.** Opening one `key=value` folder of a Delta table, or a folder that has a Delta table inside it, is refused and names the table. An Iceberg table (a `metadata` folder with a `*.metadata.json`) is refused too: its list of files is in Avro, which PAVI can't read. Single files always open.
- **Shown.** The Inspector and the CLI summary give the version read.

## Consequences
- A Delta table shows the rows its other readers show, or an error that says why not.
- Tables with deletion vectors are common on Databricks after a `DELETE` or `UPDATE`, so reading them is the next step: each is a bitmap of rows to leave out of a file.
- Iceberg folders that never had rows removed used to open correctly and are now refused, because the folder alone can't tell them apart.
- Older versions ("time travel") and remote tables aren't covered: remote folders can't be listed yet.
