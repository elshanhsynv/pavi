# 0039. Deleted rows are left out where rows are read

- Status: accepted
- Date: 2026-12-16
- Amends: [0038](0038-delta-tables.md) (tables with deletion vectors were refused)

## Context
With deletion vectors, a Delta `DELETE` or `UPDATE` doesn't rewrite a data file. It writes a bitmap of the file's rows that are gone. Databricks can turn the feature on for new tables by default, so many tables could not be opened.

## Decision
- **One numbering for everything else.** A source's rows are its live rows: row groups count only those, and row 5 is the fifth live row. The grid, filters, counts, sorts, aggregates, SQL, find and exports need no change and can't forget a deleted row. Only `SourceFile::selection` and `SourceFile::live_row` (`source/read.rs`) know the file's own numbering, and every read goes through them.
- **Read at open.** Each file's bitmap is decoded when the table opens (`deletion_vector::DeletionVector`), so row counts are right from the start. It is kept as 8 KB for each stretch of 65,536 rows that has deleted rows, at most 256 MB for the table (`MAX_DELETED_ROWS_BYTES`).
- **Rows are skipped by the decoder**, through a `RowSelection` made from one bit per row. A list of stretches could take 32 bytes for each deleted row.
- **Pruning still works.** Footer statistics, page indexes and bloom filters also cover the deleted rows, so they only say too much: what they rule out is still ruled out, and what they prove for every row holds for the live ones.
- **Footer statistics aren't shown** for a row group with deleted rows. Its null count is wrong, and its least or greatest value may be gone.
- **Checked.** The size, checksum, format and number of rows must match the log, and no row may be past the file's end. A vector outside the table's folder is refused, as is the older "native" bitmap format, which the reference reader refuses too.
- **No Roaring crate.** Reading the format takes about 100 lines that bound every length. `crc32fast`, already in the tree through `zip`, checks the checksum.

## Consequences
- Tables with deletion vectors open. The Inspector and the CLI summary say how many rows were left out.
- A filtered count of a row group with deleted rows is still taken from statistics when they prove that every row matches.
- Column mapping was the next most common reason for a refusal; it is read since [0040](0040-delta-column-mapping.md).
