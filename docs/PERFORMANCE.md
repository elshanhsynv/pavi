# Performance

PAVI must stay responsive on files of any size, including the 1-billion-row sample (`data/dummy_1b.parquet`, ~4.3 GB).
It gets there by reading lazily, doing all I/O off the UI thread, and capping every buffer.

## Memory budgets

Each budget is a named constant. Change it in one place and update this table.

| What | Cap | Constant |
|---|---|---|
| Source page cache | 8 pages / 128 MB | `parquet_reader::cache::DEFAULT_MAX_PAGES`, `DEFAULT_MAX_BYTES` |
| UI loaded pages | 8 pages | `pavi::pages::MAX_LOADED_PAGES` |
| Page size | 4,096 rows | `parquet_reader::page::PAGE_ROWS` |
| Filter/SQL/sort result window | 8 batches (~32k rows); a jump keeps 2,048 rows above its target | `pavi::results::MAX_FILTERED_BATCHES`, `JUMP_CONTEXT_ROWS` |
| Add a column (ADR 0030) | name ≤ 64 characters, formula ≤ 2,000 characters (and ≤ 256 parts, as every calculation); ≤ 8 columns added one on another, each a `WITH` step written to a temporary table (one pass each); checked again only when it or the added columns change; a `STRFTIME` format ≤ 64 characters | `formula::MAX_NAME_CHARS`, `MAX_FORMULA_CHARS`, `MAX_ADDED_COLUMNS`; `expr::MAX_EXPR_NODES`; `dates::MAX_FORMAT_LEN` |
| Selection totals (ADR 0029) | from loaded rows only; none past 100,000 cells; kept until the selection or the grid's contents change | `analysis::MAX_TOTAL_CELLS` |
| Summarize (ADR 0028) | rows by ≤ 3 columns, ≤ 6 values; a pivot spreads the 20 values with the most rows (one calculation each, under the 32-calculation limit) plus Other and Total, after one GROUP BY listing them (`LIMIT 21`); both under the group budget | `summarize::MAX_ROW_GROUPS`, `MAX_MEASURES`, `MAX_PIVOT_COLUMNS` |
| Column filter dialog (ADR 0027) | the values listed: one GROUP BY under the group budget (10,000 values / 8 MB), cancelled when the dialog closes; a filter names at most 56 values | `GroupBudget`, `column_filter::MAX_LISTED_VALUES`, `MAX_CHOSEN_VALUES` |
| Filter match count (ADR 0012, 0016) | One `u64` per row group of the file (the footer's list), no other buffer; row groups the statistics settle are not read. Counted in chunks (about 8 per worker) on all workers but two at once, or on half the workers while the user scrolls, types or moves the pointer (and for 500 ms after), each task holding one reader and one batch of the filter's columns. Measured on 12 logical cores, 1B rows: the count takes 3.6 s either way when left alone; scrolling meanwhile took 3.1 ms a frame (median; slowest 11–43 ms) with ten workers counting, and takes 2.3 ms (slowest 3.5 ms once the chunks already running finish, about 0.5 s) with six, against 1.4 ms with no count | `ParquetSource::count_matches_in_row_groups`, `results::COUNT_FREE_WORKERS`, `COUNT_INTERACTIVE_SHARE`, `COUNT_CHUNKS_PER_WORKER`, `MIN/MAX_COUNT_CHUNK_ROWS`; `app::INTERACTION_WINDOW` |
| Sort rows in memory (larger sorts spill, ADR 0005); also the size of one spilled run | 1,048,576 rows / 128 MB (the bytes counted three times: the rows, their sorted copy and the concatenation; four times, plus 16 bytes a row per key, when two or more keys with a text or other non-numeric one are sorted through Arrow's row format, for the encoded keys) | `SortBudget::DEFAULT_MAX_ROWS`, `DEFAULT_MAX_BYTES` |
| Sort spill files | 32 GiB per sort; a killed process's folder is removed at the next app or CLI start (ADR 0017) | `spill::MAX_SPILL_BYTES` |
| Sort merge | 16 runs at once, one 4,096-row batch each | `spill::MERGE_FAN_IN` |
| Sort keys / GROUP BY columns | 8 / 8 | `sort::MAX_SORT_KEYS`, `aggregate::MAX_GROUP_COLUMNS` |
| Values MEDIAN and QUANTILE_CONT keep (ADR 0023), for one query across its groups | 16,777,216 (128 MB); they don't count against the group budget | `parquet_reader::MAX_QUANTILE_VALUES` |
| Window functions (ADR 0024) | 16 per query, sorting the rows at most 4 ways; `LAG`/`LEAD` offsets and `ROWS n PRECEDING` ≤ 1,000 (a moving frame keeps n + 1 values). Nothing is held per partition: the rows are sorted (spilling) and streamed into a temporary table under the 32 GiB prepared limit | `pavi_query::MAX_WINDOWS`, `MAX_WINDOW_SORTS`, `parquet_reader::MAX_WINDOW_OFFSET` |
| UNION parts, WITH names (ADR 0023) | 16 each; UNION without ALL groups by every column, so it has the GROUP BY limits below | `pavi_query::MAX_UNION_PARTS`, `MAX_WITH_NAMES` |
| GROUP BY, SELECT DISTINCT, UNION without ALL (and the values `COUNT(DISTINCT …)` keeps, which count against the bytes, as does each group's encoded key); HAVING and ORDER BY on an aggregate work on this one result | 10,000 groups / 8 MB | `GroupBudget::DEFAULT_MAX_GROUPS`, `DEFAULT_MAX_BYTES` |
| An aggregate read in chunks (ADR 0035): each chunk's groups, and those finished before an earlier chunk, until merged | each part under the group budget; a chunk starts only within `parallel` chunks of the next to merge, so at most `parallel + 1` budgets (88 MB with ten workers) | `pavi_query` `execution::ChunkedRead`, `CHUNK_FREE_WORKERS` |
| Profile distinct values | 4,096 values / 1 MB, 128 bytes each | `parquet_reader::profile::MAX_DISTINCT_*` |
| Whole-file profile (app's Profile window and CLI `--profile`) | 256 columns; per column 1,000 distinct values / 64 KB, then the count reads "more than"; the CLI also holds one 4,096-row batch of the profiled columns | `parquet_reader::profile::MAX_FILE_PROFILE_COLUMNS`, `FILE_PROFILE_DISTINCT_VALUES`, `FILE_PROFILE_DISTINCT_BYTES` |
| Chart input | 16,384 rows | `chart::MAX_INPUT_ROWS` |
| Chart series | 6 Y columns | `chart::MAX_SERIES` |
| Summary chart (ADR 0026) | one GROUP BY over every row, under the group budget (10,000 groups / 8 MB); 1–200 bars kept (default 20), the rest as Other | `GroupBudget`, `chart::MAX_TOP_BARS` |
| Clipboard copy | 16 MB of text; values are formatted only up to the space left | `MAX_CLIPBOARD_BYTES` |
| Find, one step on the UI thread | 500,000 cells (only rows already loaded) | `find::MAX_FIND_CELLS` |
| Find through the whole file (ADR 0022) | on a worker, one at a time per tab; the visible columns, 16,384 rows at a time, cancellable between windows | `parquet_reader::FIND_WINDOW_ROWS` |
| Cell value used as a filter | 1,024 bytes | `MAX_FILTER_VALUE_BYTES` |
| SQL calculations (ADR 0013) | 256 parts per calculation, 32 calculations per query; evaluated one batch at a time; calculations used to filter, group or sort write a temporary table under the 32 GiB prepared limit | `expr::MAX_EXPR_NODES`, `sql::MAX_CALCULATIONS` |
| Comparisons in one filter | 64 (each `IN` value counts), 16 levels deep | `filter::MAX_FILTER_TERMS`, `MAX_FILTER_DEPTH` |
| `LIKE` pattern | 256 characters | `filter::MAX_LIKE_PATTERN_CHARS` |
| Grid row window | 500,000 rows | `state::GRID_WINDOW_ROWS` |
| CLI table preview | 1,000 rows (`--head`), each cell ≤ 1,024 bytes, plus one row number per row under `--filter` | `cli::MAX_HEAD_ROWS`, `value::DEFAULT_CELL_LIMIT` |
| CLI streamed output (`--format csv/jsonl/parquet/arrow`) | one 4,096-row batch of the projected columns; Parquet also buffers its open row group, as in the app's export. No row limit | `cli::STREAM_BATCH_ROWS` |
| CLI `--count` with a filter (ADR 0016) | up to 16 threads, each with one reader and one 4,096-row batch of the filter's columns, reading chunks of about 1,048,576 rows; one `u64` per row group per chunk | `cli::MAX_COUNT_THREADS`, `COUNT_CHUNK_ROWS` |
| SQL `COUNT(*)` with a filter and no `GROUP BY` | counted as a filter's match count: chunks of about 1/8 of the rows per worker (1,048,576 to 67,108,864 rows), on all workers but two at once, each task holding one reader and one batch of the filter's columns; one `u64` per row group per chunk | `pavi_query` `execution::CHUNK_FREE_WORKERS`, `CHUNKS_PER_WORKER`, `MIN/MAX_CHUNK_ROWS` |
| CLI `--sql` | the query engine's own budgets, as in the app: sort, `GroupBudget`, the join build side (`MAX_JOIN_BUILD_ROWS` / `_BYTES`) and the prepared table (`MAX_PREPARED_BYTES`); one worker pool of `available_parallelism` threads with a 32-task queue. The table holds ≤1,000 result rows | `RuntimeConfig::default()`, ADR 0009, 0011 |
| CLI `--sort` | the app's sort budget in memory (1,048,576 rows / 128 MB, or the best `offset + head` rows with `--head`), then spill files up to 32 GiB in the temporary folder, deleted when the run ends | `SortBudget::DEFAULT_MAX_*`, `spill::MAX_SPILL_BYTES` |
| CLI standard input (`-`) | copied to a temporary file, at most 32 GiB (as a remote download); CSV, JSON and Arrow input is then converted as for any file | `cli::files::MAX_STDIN_BYTES`, `MAX_CONVERTED_BYTES` |
| CLI `--stats` table | 1,000 rows (row group × column) unless `--head` is lower; streamed formats print every row. The rows come from the footer, which is bounded at open | `cli::MAX_HEAD_ROWS`, `MAX_DATASET_METADATA_BYTES` |
| Rows per scan reader (filter, sort and aggregate scans, query results, exports, the CLI's streamed output and join scans read consecutive row groups of one file with one reader; each dictionary page is checked when the reader reaches it). A query result or stream keeps its reader open between reads (`ScanCursor`), with at most one decoded batch it has not handed out | 1,048,576 rows | `SCAN_RUN_ROWS` in `crates/parquet/src/source/scan.rs` |
| Page index read by a filtered scan (ADR 0014) | 4 MB per column chunk (column index + offset index each); larger ones aren't read and the chunk is scanned whole. The selected row ranges a scan reader keeps (`RowMap`) are at most one per page of its run | `page_prune::MAX_PAGE_INDEX_BYTES` |
| Bloom filter read for an `==` test (ADR 0014) | 16 MB per column chunk, only when the footer records its length; one at a time | `page_prune::MAX_BLOOM_FILTER_BYTES` |
| Dictionary page (uncompressed) | 256 MB; also never more values than its bytes can hold | `MAX_DICTIONARY_PAGE_BYTES` in `crates/parquet/src/source/read.rs` |
| Restored tab views | one per open tab (≤16): filter ≤ 16 KB, ≤ 8 sort keys | `session::MAX_SAVED_FILTER_BYTES`, `MAX_SAVED_SORT_KEYS` |
| Saved import options (ADR 0020) | 32 files | `session::MAX_SAVED_IMPORTS` |
| Reading an Excel workbook (ADR 0021) | `.xlsx`/`.xlsm`: the sheet streamed cell by cell, twice; shared strings, styles and workbook part ≤ 256 MB uncompressed. `.xlsb`/`.ods` ≤ 256 MB uncompressed and `.xls` ≤ 256 MB, read whole; ≤ 16,384 columns; rows in 8,192-row batches | `excel::MAX_EXCEL_SHARED_BYTES`, `MAX_EXCEL_WHOLE_BYTES`, `MAX_EXCEL_COLUMNS` |
| Excel export (ADR 0021) | one sheet of ≤ 1,048,575 rows, written row by row to temporary files (constant-memory mode); cells ≤ 32,767 characters | `export::MAX_XLSX_ROWS`, `MAX_XLSX_CELL_CHARS` |
| Text decoding of CSV and JSON (ADR 0020) | 64 KB read and decoded at a time; a file that needs retyping is read up to three times (guessed types, inference from every value, conversion) | `encoding::CHUNK_BYTES` |
| Log file and crash reports | 1 MB, then it becomes `pavi.old.log` (2 MB in all); the newest 5 crash reports | `logging::MAX_LOG_BYTES`, `MAX_CRASH_REPORTS` |
| Remote request in flight (ADR 0015) | one `pavi-http` helper thread per waiting worker; a cancel is noticed within 50 ms, and the abandoned request stops at its next 64 KB of body or its timeout | `remote::INTERRUPT_POLL`, `BODY_CHUNK_BYTES` |
| Query history | 50 entries / 256 KB | `session::MAX_HISTORY_*` |
| Undo history (ADR 0031) | 50 views per tab, each its filter text and the column names it changes; looked at only when the grid's generation or the layout's revision changes | `view::MAX_UNDO_STEPS` |
| Saved views (ADR 0031) | 50, names ≤ 80 characters, filters ≤ 16 KB, order and hidden ≤ 2,048 names each | `session::MAX_SAVED_VIEWS`, `MAX_SAVED_NAME_CHARS`, `MAX_SAVED_FILTER_BYTES`, `MAX_LAYOUT_COLUMNS` |
| Saved queries | 100, each ≤ 16 KB, names ≤ 80 characters | `session::MAX_SAVED_QUERIES`, `MAX_QUERY_BYTES`, `MAX_SAVED_NAME_CHARS` |
| SQL completions shown | 8 | `sql_editor::MAX_SUGGESTIONS` |
| Open tabs | 16; each parked tab keeps its own bounded pages, result window and footer metadata, so the per-dataset budgets above apply per tab | `tabs::MAX_TABS` (= `session::MAX_OPEN_FILES`) |
| Folder dataset search (ADR 0006) | 4,096 files, 16 folder levels, 100,000 directory entries looked at | `dataset::MAX_DATASET_FILES`, `MAX_FOLDER_DEPTH`, `MAX_FOLDER_ENTRIES` |
| Delta table log (ADR 0038) | 256 MB of commits and checkpoint actions, 100,000 files in the log's folder; the table's current files are bounded like any folder's | `delta::MAX_DELTA_LOG_BYTES`, `dataset::MAX_FOLDER_ENTRIES` |
| Deleted rows of a Delta table (ADR 0039) | 256 MB for all files together: 8 KB per 65,536-row stretch with any; a read also takes one bit per row of the row groups it opens | `deletion_vector::MAX_DELETED_ROWS_BYTES` |
| Folder dataset footers in memory | 256 MB for all files together | `dataset::MAX_DATASET_METADATA_BYTES` |
| Change check of the open tab (ADR 0018) | one in flight, every 2 s; one `stat` per file (≤ 4,096) and per searched folder (the folder times kept are bounded by the 100,000 entries a search looks at) | `watch::CHANGE_CHECK_INTERVAL` |
| CSV / JSON type inference (ADR 0007) | first 10,000 records | `convert::MAX_INFER_ROWS` |
| Reading CSV, JSON, Arrow into Parquet | 8,192-row batches; a row group is written at 262,144 rows or 64 MB buffered; the temporary file ≤ 32 GiB | `convert::BATCH_ROWS`, `ROW_GROUP_ROWS`, `MAX_BUFFERED_BYTES`, `MAX_CONVERTED_BYTES` |
| Remote range cache (ADR 0008) | 256 MB per object, or for all of a folder's objects together; ranges over 128 MB are not kept | `remote::REMOTE_CACHE_BYTES`, `MAX_CACHED_RANGE_BYTES` |
| Remote folder (ADR 0041) | listed 1,000 objects a page, each page ≤ 8 MB, within the folder limits above; 16 files opened at once, 64 KB read from the end of each | `remote::folder::LIST_PAGE`, `MAX_LIST_PAGE_BYTES`, `PARALLEL_OPENS`, `FOOTER_BYTES` |
| Remote download (no range requests; CSV, JSON, Arrow) | 32 GiB | `remote::MAX_DOWNLOAD_BYTES` |
| Arrow file metadata message / decompressed buffer | 64 MB / 1 GB | `convert::MAX_ARROW_MESSAGE_BYTES`, `MAX_ARROW_BUFFER_BYTES` |
| Update (ADR 0037): release listing / checksum / archive / each program | 1 MB / 1 KB / 256 MB (held in memory) / 512 MB | `pavi_update::MAX_METADATA_BYTES`, `MAX_CHECKSUM_BYTES`, `MAX_ARCHIVE_BYTES`, `archive::MAX_PROGRAM_BYTES` |
| JSON export nesting | 64 levels | `export::MAX_JSON_DEPTH` |
| Join, side kept in memory (ADR 0009) | 1,000,000 rows / 256 MB after its filters | `join::MAX_JOIN_BUILD_ROWS`, `MAX_JOIN_BUILD_BYTES` |
| Joined or subquery rows written to disk | 32 GiB per temporary table | `join::MAX_PREPARED_BYTES` |
| Joins, join keys, subquery nesting | 4 joins, 4 `ON` pairs each, 3 levels | `prep::MAX_JOINS`, `join::MAX_JOIN_KEYS`, `prep::MAX_SUBQUERY_DEPTH` |

## Responsiveness rules

- The UI thread only polls (`try_recv`). Nothing on it may scale with file size.
- Per-frame work is limited to visible rows × visible columns.
- Cancelled or replaced work stops within one 4,096-row batch. The one longer step is a sort sorting the rows it holds in memory (one run, ≤ 1,048,576 rows / 128 MB; about 0.1 s for flights' million rows), which finishes before the cancel is seen.
- Repaint every 16 ms only while rows are about to land (a file opening, grid pages loading); every 33 ms while only background work runs with a spinner or progress text (a filter, sort or SQL scan, a profile, a chart, an export, a whole-file find: `widgets::BUSY_REPAINT`); every 250 ms while only a match count runs; idle, one frame every 2 s while a file is open, for its change check (a check due within 50 ms is sent at once, `watch::CHECK_EARLY`: egui wakes a little early, and waiting out the rest drew 4 frames per check, about 1.9% of a core instead of 1.2%). PAVI's spinner (`widgets::spinner`) asks for its next frame in 33 ms: egui's asks for every frame, which on a 144 Hz screen kept the UI thread at 100% of a core for as long as the work ran (now about 14%).

## Targets

Measured 2026-11-22 on the reference machine: Intel i5-11400H (12 threads), 16 GB RAM, SSD,
Windows 11, on mains power (on battery every timing is about 3–4× slower), release build (thin LTO),
warm OS file cache, median of 3 runs. The first run after a build is slower (cold file cache) and is not counted.
Files: `flights` (1M rows, 7 cols), `dummy_5m` (5M rows, 4 cols), `dummy_1b` (1B rows, 10 cols).

Each target is about 1.5× the slowest measured file, rounded up, with a 50 ms floor so
sub-frame operations aren't held to timer noise. A change that breaks a target needs a reason in the PR.

| Scenario | How measured | flights | dummy_5m | dummy_1b | Target |
|---|---|---|---|---|---|
| Read footer metadata | bench `open_metadata_ms` | 0 ms | 0 ms | 9 ms | < 50 ms |
| First page, all columns, empty cache | bench `first_page_all_cold_ms` | 4 ms | 2 ms | 8 ms | < 50 ms |
| Jump to the last page | bench `large_jump_ms` | 1 ms | 1 ms | 8 ms | < 50 ms |
| First batch of a `LIMIT` query | bench `query_first_batch_ms` | 3 ms | 2 ms | 6 ms | < 50 ms |
| Scroll 8 pages (32,768 rows) | bench `sequential_scroll_ms` | 33 ms | 17 ms | 55 ms | < 220 ms |
| App start to the visible window, file given on the command line | `Start-Process` until a window titled `PAVI` exists, **after 25 s of idle** (re-measured 2026-12-10; warm starts 137–152 ms. dummy_5m re-measured with egui 0.38 on 2026-12-13, back to back with 0.31: median 125 ms against 124 ms; the first start of a freshly built binary took 334 ms while Windows read it into its cache). The process's first window, `MainWindowHandle`, is an untitled helper that appears at 33–49 ms; timing it misses ~100 ms. Drawn with wgpu on OpenGL (ADR 0034); on Vulkan it took 1.4–1.5 s after idle and ~230 ms only right after another start | 137–213 ms | 117–177 ms | 131–138 ms | < 300 ms |
| App memory after loading a file | working set 5 s after start (re-measured 2026-12-10, wgpu on OpenGL; 162 / 163 / 170 MB on Vulkan. dummy_5m with egui 0.38 on 2026-12-13: 117 MB, against 114 MB with 0.31) | 118 MB | 117 MB | 126 MB | < 200 MB |
| UI thread while scrolling (mouse wheel, 144 Hz screen, 6 s) | thread CPU time of the window's thread, dummy_5m (2026-12-10; with egui 0.38 on 2026-12-13, 29–45% against 26–46% for 0.31 back to back) | — | 29–45% of a core with wgpu on OpenGL (25–31% on Vulkan; 98% with glow, whose driver spins while it waits for the screen; ADRs 0033, 0034) | — | — |
| CLI open + 1,000-row preview (includes process start) | PowerShell `Measure-Command` (re-measured 2026-12-05). Timing from Git Bash adds ~50–60 ms of its own process spawn (`whoami.exe` takes ~70 ms there) | 30 ms | 24 ms | 48 ms | < 400 ms |
| Full scan: filter matching nothing on a text column | `pavi-cli --filter "category contains zzz"` | — | 318 ms | — | < 800 ms (≥ 6M rows/s) |
| Lookup in a column sorted within row groups (page index, ADR 0014) | `pavi-cli --filter "user_id == 123" --count` | — | — | 394 ms (2,126 ms before ADR 0016, 15,354 ms before ADR 0014) | < 3,200 ms |
| Frame time while scrolling (UI thread: layout + tessellation, p95) | `cargo test --release -p pavi -- --ignored --nocapture frame_time` on a generated 1M-row, 12-column file, 20 rows a frame (the grid's work doesn't grow with the file): 6.7 ms with egui 0.38 (p50 5.2 ms), against 5.6 ms (p50 4.4 ms) with egui 0.31 measured back to back on 2026-12-13 | — | — | — | < 16 ms (60 fps) |
| Cancel a running scan (cancel to return, all columns) | bench `cancel_scan_ms` | 0.7 ms | 0.4 ms | — | < 50 ms |

Whole-file jobs, measured the same day (no targets yet; `pavi_bench` doesn't finish these on
`dummy_1b`, whose whole-file sort would spill hundreds of GB):

| Job | How measured | flights | dummy_5m | dummy_1b |
|---|---|---|---|---|
| Read every row and column through the query engine | bench `scan_all_ms` | 25 ms | 182 ms | — |
| Whole-file sort by one column: first rows / all rows | bench `sort_first_batch_ms` / `sort_all_ms` | 137 / 138 ms | 567 / 779 ms (991 / 1,233 before plain spill files) | — |
| Sort by a text key then a number, written to Arrow | `pavi-cli --sort category,user_id --format arrow -o …` | — | 2.6 s (4.4 s before the row format) | — |
| Ctrl+End in the app's sorted result (rows skipped in the workers) | on screen, Ctrl+End to the last rows shown | — | 0.58 s (7.5 s before) | — |
| App filter with no match (`label contains zzz`) | on screen, Enter to "No rows match" | — | — | 7.5 s (126 s before) |
| App filter whose one match is the last row | on screen, Enter to the row shown and done | — | — | 10.2 s (98.5 s before) |
| Export to CSV / Parquet | `pavi-cli --format csv/parquet -o …` | 607 / 152 ms | 1,860 / 727 ms | — |
| Profile every column | `pavi-cli --profile` | 899 ms | 1,552 ms | — |
| Count a filter the statistics settle (half the file matches) | `pavi-cli --filter "value_int > 5000000000" --count` | — | — | 93 ms |
| Count a filter that reads every row (text search) | `pavi-cli --filter "label contains zzz" --count` | — | — | 5,631 ms |
| The same count in SQL | `pavi-cli --sql "SELECT COUNT(*) FROM dataset WHERE label LIKE '%zzz%'"` (5.9 s in the app's SQL view) | — | — | 5.4–5.8 s (27 s before it was counted in chunks) |
| GROUP BY a few values (ADR 0035, 2026-12-10) | `pavi-cli --sql "SELECT category, COUNT(*), SUM(user_id), AVG(amount), MIN(amount), MAX(amount) … GROUP BY category"`; on `dummy_1b` `SELECT day_of_week, COUNT(*), AVG(value_float) … GROUP BY day_of_week` | 128–132 ms (one chunk) | 201–223 ms (588–746 ms on one worker) | 13.0–14.7 s (61.5 s on one worker) |
| GROUP BY with a filter | `dummy_5m`: `SELECT user_id, COUNT(*) … WHERE amount > 100 GROUP BY user_id`; `dummy_1b`: `SELECT category_id, COUNT(*), SUM(value_int), MIN(value_float) … WHERE is_even = true GROUP BY category_id` | — | 205–243 ms (446–451 ms) | 13.0 s (57.6 s) |

Not yet enforced in CI: GitHub runners are too noisy for millisecond targets. Check them with the
`perf-check` skill before merging changes to reading, the runtime, the query engine or the grid,
and re-measure this table (same machine) when a target is changed.

## Measuring

```bash
cargo run --release -p pavi_bench -- data/dummy_5m.parquet
```

Prints CSV-like timings and cache metrics for open, page reads and a scan query. Pass a second argument to set the number of sequential pages.
Always use `--release`. Compare against `main` before and after a change that touches reading, the runtime, the query engine or the grid, and put the numbers in the PR.

Sample files are not in git. `create_dummy_data.py` (needs `polars`) writes `dummy_1b.parquet`; change `N` and `OUTPUT` for smaller files.
