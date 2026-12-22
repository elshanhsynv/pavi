# Architecture decisions (ADRs)

One short file per decision that would be expensive to reverse or easy to "improve" by accident.
Before changing something an ADR covers, write a new ADR that supersedes it.

Name files `NNNN-short-title.md` and use this template:

```markdown
# NNNN. Title

- Status: accepted | superseded by NNNN
- Date: YYYY-MM-DD

## Context
What problem or force made a decision necessary.

## Decision
What we do, in one or two sentences.

## Consequences
What gets easier, what gets harder, what we must keep doing because of this.
```

0001–0004 were reconstructed after the fact from the code and docs. **Owner: confirm or correct the
"Context" and "Decision" of each**; until then treat their reasons as informed guesses, not intent.

| ADR | Decision |
|---|---|
| [0001](0001-no-async-runtime.md) | Std threads and bounded channels, no async runtime |
| [0002](0002-bounded-memory.md) | Every buffer has an explicit cap |
| [0003](0003-windowed-grid.md) | The grid shows huge files through a 500,000-row window |
| [0004](0004-custom-query-engine.md) | A small custom query engine instead of DataFusion/DuckDB/Polars |
| [0005](0005-external-sort.md) | Sorts larger than memory spill to temporary files (amends 0002) |
| [0006](0006-folder-datasets.md) | A folder of Parquet files (with `key=value` partitions) is one table |
| [0007](0007-other-formats.md) | CSV, JSON and Arrow files are converted to a temporary Parquet file when opened |
| [0008](0008-remote-files.md) | Remote files (S3, GCS, Azure, HTTPS) are read with blocking HTTP range requests |
| [0009](0009-joins-and-subqueries.md) | Joins and subqueries are evaluated into a temporary table, then queried (amends 0004) |
| [0010](0010-light-theme.md) | A light theme beside the dark one, from one `Palette` type (amends DESIGN.md principle 5) |
| [0011](0011-cli-sql.md) | The CLI runs `--sql` through `pavi_query` and the worker pool (amends "the CLI uses only `parquet_reader`") |
| [0012](0012-result-navigation.md) | Results are entered anywhere: counted filters start at a row group, other results read on or again (amends 0003) |
| [0013](0013-sql-calculations.md) | SQL calculations are made on the way out in a plain SELECT, otherwise on prepared rows first (amends 0009) |
| [0014](0014-page-index-and-bloom-filters.md) | Filtered scans read the page index and bloom filters of the columns they test, row group by row group |
| [0015](0015-interruptible-remote-requests.md) | Remote requests wait on a helper thread, so cancelling a task ends the wait at once (amends 0008) |
| [0016](0016-counts-from-statistics.md) | Counts take whole row groups from statistics that prove every row matches; the CLI counts on threads (amends 0011) |
| [0017](0017-locked-temp-folders.md) | Temporary folders are locked while in use; left-over ones are removed when the app or CLI starts (amends 0005, 0007, 0011) |
| [0018](0018-file-changes-on-disk.md) | Files that change on disk are noticed, refused for reads and reloaded on request, keeping the filter and sort |
| [0019](0019-folder-schema-merging.md) | The files of a folder may differ: columns are merged by name, types widened, missing columns read as null (amends 0006) |
| [0020](0020-import-options.md) | CSV and JSON are read with import options (delimiter, header, encoding, all text); a late value retypes the column instead of failing (amends 0007) |
| [0021](0021-excel-workbooks.md) | Excel and OpenDocument workbooks are read a sheet at a time (calamine) and results exported to .xlsx (rust_xlsxwriter) (amends 0007) |
| [0022](0022-whole-file-search.md) | Find looks through the whole file on a worker; `* contains` filters rows by text in any column |
| [0023](0023-sql-statistics-dates-union.md) | SQL gains MEDIAN, quantiles, STDDEV/VARIANCE, REPLACE, DATE_TRUNC, DATE_DIFF, INTERVAL, NOW, UNION and WITH (amends 0009, 0013) |
| [0024](0024-window-functions.md) | SQL window functions (ROW_NUMBER, RANK, LAG, LEAD, running and moving aggregates), streamed over sorted rows without holding partitions (amends 0023) |
| [0025](0025-gnome-style.md) | PAVI follows GNOME's libadwaita style: neutral greys, the blue accent, 6 and 12 px corners; the grid keeps its density (amends 0010) |
| [0026](0026-summary-charts.md) | Charts summarize every row by a group (counts, sums, averages, date periods, top N with Other), through the grid's filter |
| [0027](0027-point-and-click-filters.md) | Point-and-click filters: a column's values to tick, ranges, date presets and text tests in a dialog; chips for the filter's parts; `starts with` / `ends with`; column-name suggestions |
| [0028](0028-summarize-and-pivot.md) | The Summarize dialog groups rows and spreads a column across (a pivot), written as SQL and run in the SQL workspace, through the grid's filter |
| [0029](0029-selection-totals-and-column-analysis.md) | The status bar adds up selected numbers; a number column's menu writes share of total, running total, change and rank as window queries |
| [0030](0030-add-a-column-with-a-formula.md) | A dialog adds a column from a formula, checked as it is typed and run as SQL; calculations gain LEFT, RIGHT, IF, NULLIF, FLOOR, CEIL, GREATEST, LEAST, POWER, SQRT, POSITION, LTRIM, RTRIM, month and weekday names and STRFTIME |
| [0031](0031-steps-undo-and-saved-views.md) | Ctrl+Z / Ctrl+Y undo and redo filters, sorts and column changes per tab; a Steps menu lists what the view applies, each with a ×, and saves views by name |
| [0032](0032-theme-presets.md) | Four presets (GNOME, Sepia, Ocean, High contrast) change the grounds and text in dark and light; every contrast test runs over all 80 palettes |
| [0033](0033-wgpu-renderer.md) | wgpu draws the window (Vulkan, then DirectX 12 on Windows; Metal on macOS) on the integrated GPU with small memory blocks; OpenGL through glow when none can start |
| [0034](0034-opengl-first-on-windows.md) | On Windows wgpu starts on OpenGL, then Vulkan, then DirectX 12: Vulkan and DirectX 12 took 0.75–2 s to open the window once the graphics had been idle, OpenGL ~140 ms |
| [0035](0035-group-by-in-chunks.md) | Aggregates are read in chunks of row groups on all workers but two and merged in file order, so groups keep their order; MEDIAN and the quantiles stay on one worker |
| [0036](0036-struct-fields.md) | `column.field` reads a struct's field in filters and SQL; a table name or alias wins in `a.b`; tests on fields never use statistics |
| [0037](0037-updates-from-github-releases.md) | PAVI updates itself from GitHub releases, only when asked, after checking the SHA-256 |
| [0038](0038-delta-tables.md) | A Delta table's folder is read through its log, as its newest version; features that would show wrong rows, and Iceberg tables, are refused |
| [0039](0039-deletion-vectors.md) | Rows a Delta deletion vector deletes are left out where rows are read, so row numbers and counts everywhere are those of live rows |
| [0040](0040-delta-column-mapping.md) | A Delta table's columns are found in each file by physical name or field ID when it opens; nested columns take the type its log gives |
| [0041](0041-remote-folders.md) | A folder on S3, Google Cloud Storage or Azure is listed once and read with the rules of a local one; its footers are fetched 16 at a time |
