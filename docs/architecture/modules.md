# Crates, modules and layers

> Part of the [architecture docs](../ARCHITECTURE.md). `file:line` references can drift; search for the symbol name if a line doesn't match.

## 1. Overview

### What the app does

PAVI opens local Parquet files, or a folder of them as one table (ADR 0006), each in its own tab. It reads only footer metadata up front (`ParquetSource::open`, `crates/parquet/src/source/open.rs`), and then decodes rows lazily in fixed 4,096-row pages projected to the visible columns. On top of that it layers a deliberately small query engine (one filter, one sort key, one group-by column, limit) executed incrementally on a background thread pool, with every in-memory structure capped by an explicit budget. The GUI adds an Inspector, charts, column profiling, query history, session restore and streaming export. The CLI is a thin, synchronous preview tool for the same reader.

### Tech stack

| Area | What's used | Where |
|---|---|---|
| Language | Rust **edition 2024** in every crate. The toolchain is pinned to **1.99.1** with rustfmt and clippy in `rust-toolchain.toml`, used locally and by CI. No `rust-version`/MSRV is declared; the code uses let-chains, which need Rust ≥ 1.88. | `rust-toolchain.toml`, `crates/*/Cargo.toml` |
| GUI | `eframe 0.38` with default features (which include `wgpu`) plus `glow`: the **wgpu** renderer (OpenGL first on Windows, Vulkan or Metal elsewhere; ADRs 0033 and 0034), with **glow** (OpenGL) as the fallback; winit, accesskit. wgpu 30 comes through eframe with all its backends (`eframe::wgpu`); the app has no direct wgpu dependency. **No `persistence` feature.** `egui_extras 0.38` (`TableBuilder`) for the grid, with no cell margin so rows are exactly 24 px. No `egui_plot` — charts are hand-painted. | `Cargo.toml`, `crates/app/Cargo.toml` |
| Dialogs | `rfd 0.15` synchronous `FileDialog` (open/save) | `app.rs:444`, `app.rs:855`, `ui/toolbar.rs:115` |
| Clipboard | egui's `ctx.copy_text` (no extra crate) | `app.rs:1745`, `ui/inspector.rs:66,127` |
| Parquet/Arrow | `parquet 60` (feature `arrow`), `arrow-array/-schema/-select/-ord 60`, `arrow-cast 60` (value display rules), `calamine` and `rust_xlsxwriter` (reading workbooks, writing `.xlsx`, ADR 0021), `arrow-csv`/`arrow-json`/`arrow-ipc 60` (opening CSV, JSON and Arrow files, Arrow export; ADR 0007), `arrow-array`'s `chrono-tz` feature (named time zones). **No** polars/datafusion/duckdb. | workspace `Cargo.toml` |
| SQL | `sqlparser 0.62` (GenericDialect) used only for parsing; execution is custom | `crates/query/src/sql.rs`, `sql/` |
| Network | `ureq 3` (blocking HTTP), `rustls` with `ring` and `rustls-native-certs` (system root certificates); `ring` also signs S3 requests (SigV4). ADR 0008 | `crates/parquet/src/remote.rs` |
| Threading | `std::thread` + `std::sync::mpsc::sync_channel` + `Arc<AtomicBool>` cancellation. No tokio, no rayon. | `crates/runtime/` |
| CLI | `clap 4` derive | `crates/cli/src/args.rs` |
| Errors | `anyhow` everywhere; small hand-written error enums in the runtime (`RuntimeConfigError`, `SubmitError`). No `thiserror`. | |
| Serialization | `serde` + `serde_json` for the session file only | `crates/app/src/session.rs` |
| Time | `chrono` (std only) for formatting file timestamps in the Inspector | `ui/inspector.rs:316` |
| Logging | **None** (no `log`/`tracing`; errors go to the status bar) | |
| Tests | built-in `#[test]` + `tempfile` dev-dep; fixtures are written with `ArrowWriter` at test time | |


## 2. Crate & module structure

### Crates and dependency direction

| Crate (package → target) | Kind | Responsibility | Depends on |
|---|---|---|---|
| `parquet_reader` → lib | library | Open file, metadata/statistics model, page/window reads with projection, filter evaluation & row-group pruning, in-memory sort, streaming aggregates, page cache, cell → string formatting | arrow-*, parquet, anyhow |
| `pavi_runtime` → lib | library | Fixed worker pool; typed tasks (`OpenTask`, `PageTask`) with one bounded response channel each; cooperative cancellation; generation IDs | parquet_reader |
| `pavi_query` → lib | library | SQL subset parser, `LogicalPlan` builder, `Planner` (flattens to `PhysicalPlan`), `QueryExecution` (incremental, blocking or polling) | parquet_reader, pavi_runtime, sqlparser |
| `pavi_update` → lib | library | Check GitHub for a newer release, download, verify and replace the programs (ADR 0037) | parquet_reader, ureq, ring, zip, flate2, tar, serde_json |
| `pavi` → bin `pavi` | GUI | eframe app, all UI, export, profiling, charts, session persistence | all three libs, pavi_update + eframe, egui_extras, rfd, serde(_json), chrono, parquet (writer) |
| `cli` → bin `pavi-cli` | CLI | metadata + preview printer, row streaming, sort, row count, schema and statistics, `--sql` | `parquet_reader`, `pavi_update` + clap; `pavi_query` and `pavi_runtime` for `--sql` only (ADR 0011) |
| `pavi_bench` → bin `pavi-bench` | tool | prints CSV-like timing/cache metrics for open, page reads, a scan query | all three libs |

Direction is strictly downward: `app → query → runtime → parquet_reader`. No cycles. No library depends on the GUI.

### Module trees

```text
crates/parquet/src/            (parquet_reader)
├── lib.rs          re-exports the public surface
├── source.rs       ParquetSource, its files and handles, accessors; Cancelled
├── source/
│   ├── open.rs     open*, from_files: local and remote files, folders, converted files
│   ├── read.rs     read_page/window, readers, decoding, CheckedFile (dictionary-page checks), GuardedReader
│   ├── find.rs     find_text (ADR 0022)
│   ├── scan.rs     filtered reads, ScanCursor, FilteredWindow, match counts, row-group pruning
│   ├── sorted.rs   read_sorted, SortOutput, check_sort
│   ├── group.rs    read_aggregated, GroupCollector/Accumulator/Scalar, group keys, output arrays
│   └── tests.rs    the source's unit tests
├── dataset.rs      folder datasets (ADR 0006): find the files (and the folders searched, with their times), merge their columns (ADR 0019), `key=value` partition columns, their values and statistics
├── deletion_vector.rs  Delta deletion vectors (ADR 0039): decode the bitmap of a file's deleted rows, and number its live rows
├── delta.rs        Delta tables (ADR 0038): replay `_delta_log` (checkpoints, commits) into the table's current files, columns and partition types; refuse features PAVI can't read
├── delta/schema.rs  a Delta table's columns (ADR 0040): find them in each file by name, physical name or field ID, and give nested ones the log's type
├── convert.rs      FileFormat; CSV, JSON and Arrow files read into a temporary Parquet file (ADR 0007); ImportOptions, ImportReport, the retyping second pass (ADR 0020)
├── excel.rs        Excel and OpenDocument workbooks read a sheet at a time into Parquet (calamine; size checks, column kinds, two passes) (ADR 0021)
├── encoding.rs     TextEncoding (detect, parse), Decoded: CSV and JSON text in UTF-16 or Windows-1252 decoded to UTF-8 (ADR 0020)
├── change.rs       FileStamp, FolderStamp, FileChanged: noticing that the files a source read changed on disk (ADR 0018)
├── join.rs         hash joins (inner, left, semi, anti) into a temporary table; TempTableWriter (ADR 0009)
├── remote.rs       URLs (ADR 0008): resolving s3/gs/az URLs, SigV4, RemoteObject (range requests, range cache, download), RemoteReader (ChunkReader)
├── remote/folder.rs  folders in object storage (ADR 0041): listings, opening many files at once
├── statistics.rs   row-group statistics → display text, typed by the column's Arrow type
├── metadata.rs     DatasetMetadata, RowGroupInfo, ColumnInfo, ColumnStatistics; row→row-group math
├── page.rs         PAGE_ROWS = 4096 (and PAGE_LEN, the same as a usize), PageKey, RowWindow, DataPage
├── cache.rs        PageCache (LRU in a VecDeque), PageCacheLimits (8 pages / 128 MB), stats
├── projection.rs   Projection (ordered, de-duplicated top-level column indexes)
├── filter.rs       FilterExpr (AND/OR tree), Comparison, FilterOp: text parser, schema validation, batch evaluation, stats pruning, Display
├── fields.rs       struct fields (ADR 0036): struct_field (by name), find_path (`column.field…` in filter text), field_values / path_values (a field's values, null where the struct is)
├── sort.rs         SortSpec, SortDirection, NullOrder, SortBudget (100k rows / 128 MB), MAX_SORT_KEYS
├── spill.rs        external sort: SortKeys, RunWriter (sorted runs in temp Parquet files), SortMerge (ADR 0005)
├── types.rs        which Arrow types each operation accepts (is_comparable, is_numeric, is_string, …), read_type, common_type (folder columns, ADR 0019)
├── aggregate.rs    AggregateFunction/Expr/Spec, GroupBudget (10k groups / 8 MB)
├── window.rs       window functions over sorted rows: WindowSpec, compute_windows (run starts, shifted cursors for LAG/LEAD, totals tables, moving frames) (ADR 0024)
└── value.rs        shared value → text: format_cell* (bounded display), scalar_text / ScalarTexts (full, for CSV/JSON/profiling; ScalarTexts prepares a column once)

crates/runtime/src/            (pavi_runtime)
├── scheduler.rs    Runtime, RuntimeHandle, RuntimeConfig, ReadOperation, worker_loop, execute
├── task.rs         TaskId, GenerationId, PageTask, OpenTask (receiver + cancel token; IDs arrive with the response)
├── response.rs     PageOutcome/PageResponse, OpenOutcome/OpenResponse
└── cancellation.rs CancellationToken(Arc<AtomicBool>), ScanProgress(Arc<AtomicU64>): source rows a scan has passed

crates/query/src/              (pavi_query)
├── sql.rs          SqlAst and its parts, Tables, table_name
├── sql/
│   ├── parse.rs    SqlAst::parse: the supported subset, from sqlparser's syntax tree
│   ├── plan.rs     to_logical_plan(_with): direct plans, and prepared plans for joins, unions and subqueries
│   └── tests.rs    the SQL unit tests
├── prep.rs         Prep tree (tables, subqueries, filters, joins, unions, window steps) and PrepTask, the thread that runs it (ADR 0009, 0023, 0024)
├── dates.rs        DATE_TRUNC, DATE_DIFF, ± INTERVAL and NOW on wall-clock time in the column's zone (chrono) (ADR 0023)
├── logical.rs      LogicalPlan tree (Scan/Prepared/Projection/Filter/Limit/Sort/Aggregate), replace_sort, bind
├── planner.rs      Planner::validate (schema only, also for prepared plans) and Planner::plan → PhysicalPlan
└── execution.rs    QueryEngine, QueryExecution (a preparing stage, then Running: next_batch / poll_next_batch / wait_next_batch), QueryPoll

crates/app/src/                (pavi)
├── main.rs         NativeOptions + eframe::run_native
├── cast.rs         count, index, narrow: the deliberate lossy conversions for screen math and progress
├── app.rs          PaviApp + Dataset: actions (open, filter, SQL, sort, export, chart, profile), polling, grid window
├── pages.rs        SourcePages: source-grid page reads in flight, 8-page cache, off-screen cancellation
├── results.rs      FilteredGrid, QueryKind, MatchCount: the bounded filter/SQL/sort result window, its size and jumps (ADR 0012)
├── app_tests.rs    57 tests driving PaviApp without a window
├── tabs.rs         TabState (one tab's fields, parked), Tabs, switch/new/close/move tab, tab_views (each tab's filter and sort for the session), open_path (mounted inside app.rs)
├── watch.rs        FileWatch: the open tab's change checks every 2 s, reload_document (keeps filter and sort) (ADR 0018, mounted inside app.rs)
├── state.rs        GridState, ColumnLayout (order, hidden, widths, pinned count, number formats), SelectionRange, LoadState, Workspace, ToolbarCommand
├── export.rs       ExportState, ExportTask (own thread), progress, temp-file + rename; the writers are parquet_reader::export::BatchWriter
├── find.rs         find text in the loaded rows: bounded steps that resume where they stopped (the whole-file search is `FileSearch` in app.rs, ADR 0022)
├── import.rs       ImportChoice (format + ImportOptions, as kept in the session), ImportDialog state (ADR 0020)
├── profile.rs      ProfileState, ProfileTask and FileProfileTask (own threads), ProfileAccumulator (parquet_reader::profile statistics + distribution chart), ColumnProfile (derefs to ColumnStats)
├── chart.rs        ChartState, ChartConfig, ChartAccumulator, ChartModel (bounded sampling/binning, series), image saving
├── compare.rs      CompareState, SchemaDiff, key_query (SQL for rows only in one tab)
├── logging.rs      the log file (`log` facade → `pavi.log`, rotated at 1 MB), the panic hook and crash reports, Open log folder
├── copy.rs         CopyBuilder: "Copy as" Markdown, JSON or a SQL IN list, within the clipboard limit
├── inspector.rs    CellDetails, column_summary, nested_schema_preview
├── session.rs      SessionState (serde: recent files, history, saved queries, saved views (`GridView`), layouts, zoom, style preset, tab views), SessionStore (JSON in the platform's folder, `session_dir`), ThemeChoice
├── sql_editor.rs   SQL tokens for highlighting, word-at-cursor completions, column quoting
└── ui/             (mounted via #[path = "ui/mod.rs"] inside app.rs; every file is `impl PaviApp`)
    ├── toolbar.rs     top bar: file menu (path box, open file or folder, new tab, recent), Grid/SQL/Chart switch, filter box, View (Sort/Columns/Steps pages), Analyze and Export menus, Inspector toggle, main menu (Preferences, shortcuts, log folder), window controls, window resize strips
    ├── tabs.rs        tab strip under the top bar (from two tabs on); drag to reorder
    ├── shortcuts.rs   the keyboard shortcuts window (F1) and the one list of shortcuts
    ├── preferences.rs Preferences dialog (Ctrl+,): theme, style, accent, zoom
    ├── import.rs      Import options window; open_import_dialog, apply_import (reads again in its tab, keeping filter and sort)
    ├── chips.rs       the row of chips above the grid: filter parts, sort, column changes and added columns, each with a ×
    ├── grid.rs        virtualized source grid + filtered/SQL/sort grid, keyboard, header click → select column, header and cell menus, pinned-column overlay, find bar
    ├── sql.rs         SQL workspace: highlighted editor with completions, History and Saved menus
    ├── inspector.rs   right panel: cell, whole row, column and profile, file info, schema, row-group stats
    ├── charts.rs / profile.rs / file_profile.rs / compare.rs
    ├── status.rs      status bar: message, dataset facts, jump-to-row
    └── theme.rs, spacing.rs, widgets.rs (colors, fonts and sizes, spacing scale, painted icons and shared controls)
```

### Sharing between GUI and CLI

- **Shared:** `ParquetSource::open`, `read_window`, `read_filtered_window`, `read_filtered_from`, `scan_cursor` (`ScanCursor`), `FilterExpr::parse`, `Projection`, the `value` module (`format_cell*` for display, `scalar_text` for one value and `ScalarTexts` for a whole column, used by CSV and JSON Lines export and profiling, `format_number` for the grid's number formats, `sql_literal` for Copy as SQL), the `export` module (`ExportFormat`, `BatchWriter`: CSV, JSON Lines, Parquet and Arrow IPC written batch by batch to any `Write`), and the `profile` module (`StatsAccumulator`, `FileProfiler`, `ColumnStats` and the distinct-value caps; the app adds the distribution chart and its threads).
- **Shared through `pavi_query` (CLI `--sql`, ADR 0011):** the runtime, the query engine and SQL subset, joins and subqueries, and `pavi_query::table_name`, which names the app's tabs and the CLI's `--table` files alike.
- **GUI-only:** page cache use (`read_page`), the export task (thread, progress, temp file + rename), profiling, charts.
- **Duplicated logic:** CLI has its own table printer and truncation (`crates/cli/src/output.rs`). Value → text conversion lives in one place, `value.rs`: display, CSV export, profiling and row-group statistics all use it. Aggregation keeps its own typed `Scalar` values (`source/group.rs::scalar_at`), which are turned back into Arrow arrays and displayed through `value.rs`. Type support is defined once in `types.rs` and used by sort, aggregates, filters and profiling; CSV export uses `value::is_scalar_type`. Charts keep their own checks.

### Cargo features

None. No crate defines `[features]`, there are no optional dependencies, no `build.rs`, no `[profile.*]` overrides, no `.cargo/config.toml`. `clippy.toml` only allows `unwrap`/`expect`/`panic` inside tests; the lint policy itself is `[workspace.lints]` in the root `Cargo.toml`. `--all-features` is therefore identical to a default build. eframe's defaults (glow, x11, wayland, accesskit; `persistence` **off**) plus its `wgpu` feature (ADR 0033).


## 3. Layered architecture

**Pattern actually used:** layered library crates underneath, and a **central `PaviApp` with direct mutation** on top, which delegates page loading, the result window, charts, profiling and export to their own state types. UI code calls `PaviApp` methods (`begin_open`, `apply_filter`, `run_sql`, `toggle_sort`, `start_export`, …) inline from inside rendering closures. The only "command"-like enum is `ToolbarCommand`, used solely to compute button enablement (`state.rs:13-40`), not to dispatch actions. Asynchronous work follows a consistent *submit task → keep receiver in a field → poll every frame → check generation* pattern.

### Entry / shell

| Type / fn | Responsibility | Ref |
|---|---|---|
| `main()` (GUI) | Takes optional path from `argv[1]`; window 1448×900 (min 900×600), **`with_decorations(false)`** (custom title bar), centered; `run_native("PAVI", …)` | `crates/app/src/main.rs:12-27` |
| `PaviApp::new` / `new_with_store` | Starts `Runtime` (worker count = CPU count, queue 32), loads session, reopens `argv[1]` or last file | `app.rs:335-396` |
| `eframe::App for PaviApp` | `ui()` = poll everything then draw: eframe hands over the root `Ui`, and the panels (top bar, tab strip, status bar, Inspector, central panel) are added to it; windows and popups still take the `Context`. `save()` = `persist_session()` but **never called** (eframe `persistence` feature off) | `app.rs:1775-1831` |
| `main()` / `run()` (CLI) | `Args::parse` → open → check columns, filter and sort → count, schema/stats rows (`write_facts`), or rows through `Rows::for_each` (window, filtered or sorted reads) to a `BatchWriter` or the table | `crates/cli/src/main.rs` |

### UI layer

| Piece | Responsibility | Ref |
|---|---|---|
| `show_top_bar` | File menu (path box + Enter → open a file or folder, Open file, Open folder, New tab, Reload, Recent), Grid/SQL/Chart switch, filter box, View menu (Sort, Columns: types, pinned header, column layout; Steps), Analyze menu (Summarize, Chart, Add a column, Profile all columns, Compare), Export menu, Inspector toggle, main menu (Preferences, Keyboard shortcuts, Open log folder), window buttons | `ui/toolbar.rs` |
| `show_tab_strip` | One tab per open file or folder; click shows, × or middle click closes, + opens an empty tab. Drawn only with two or more tabs | `ui/tabs.rs` |
| `show_grid` / `show_grid_content` | Source grid via `TableBuilder::body.rows()` (virtualized); requests pages for rendered rows | `ui/grid.rs:11-196` |
| `show_filtered_grid` | Same, over `FilteredGrid.batches`; asks for more when the last row is rendered | `ui/grid.rs:198-386` |
| `render_headers` | Painted header with name/type. A click selects the column; a right-click opens a menu (sort, Then by ▸, filter, Analyze ▸, Number format ▸, hide, Column ▸). The choice is stored as a `HeaderAction` and run by `apply_header_action` after the table is drawn | `ui/grid.rs`, `app.rs` |
| `show_inspector_panel` | File props, schema, nested preview, per-row-group stats (virtualized `show_rows`), selected cell, profile | `ui/inspector.rs` |
| `show_sql_workspace`, `show_chart_view`, `show_file_profile_window`, `show_compare_window`, `status::show` | SQL editor (highlighting, completions) with history and saved queries, charts, the whole-file profile, comparing two tabs, status bar with the row and column counts and jump-to-row (selection and jump-to-row left out in the Chart view) (returns `true` when Enter was pressed in the row box) | `ui/sql.rs`, `ui/charts.rs`, `ui/file_profile.rs`, `ui/compare.rs`, `ui/status.rs` |
| `theme`, `spacing`, `widgets` | Dark and light `Palette` read through colour functions (ADR 0010), the built-in Inter font with the system font per platform behind it, and widget sizes, spacing scale, painted icons and shared controls | `ui/theme.rs`, `ui/spacing.rs`, `ui/widgets.rs` |

### Application state

| Type | Holds | Ref |
|---|---|---|
| `PaviApp` | runtime, the open tab's id and the parked tabs (`tabs: Tabs`), the Compare window (`compare: CompareState`, shared by all tabs), dataset, open task, `pages: SourcePages`, `filtered: Option<FilteredGrid>`, column layout, grid window offsets, `export: ExportState`, chart/profile state (the profile includes the whole-file one), text inputs, session, UI toggles, status string | `app.rs` |
| `TabState`, `Tabs` | One parked tab: the same fields as `PaviApp` from `tab_id` to `file_watch`, and `pending_view` (dataset, pages, result, layout, inputs, chart, profile, export, change checks). Switching swaps them with `PaviApp`'s; nothing is re-run. `Tabs` holds the parked tabs (≤16) and the open tab's position | `tabs.rs` |
| `SourcePages` | page reads in flight, loaded pages (LRU ≤8), this frame's requests and drawn page range; `poll`, `track`, `cancel_offscreen`, `clear` | `pages.rs` |
| `Dataset` | `Arc<ParquetSource>`, path, column names | `app.rs:45-49` |
| `GridState` | generation, `first_row` (absolute index of the first row in a slid result window), row/column counts, load state, requested/loaded page sets, selection (absolute rows) | `state.rs:198-319` |
| `FilteredGrid` | query kind, `LogicalPlan`, running `QueryExecution`, sliding `VecDeque<RecordBatch>` (≤8), `first_result`, `rows`, `target_result` | `results.rs` |
| `ColumnLayout` | display order, hidden set, widths (72–480 px) | `state.rs:72-196` |
| `ChartState`, `ProfileState`, `ExportState` | own generation, running execution/task, result, error. `ExportState` also drops events from replaced exports and turns events into status text | `chart.rs`, `profile.rs`, `export.rs` |
| `SessionState` | recent files and folders (≤12), last file, files and folders open in tabs (≤16) and the shown one, SQL input, history (≤50 / 256 KB), inspector/chart visibility, zoom (0.5–2), per-schema grid layouts (≤8, with number formats), each open tab's filter (≤16 KB) and sort (≤8 keys) | `session.rs:46-53` |

State changes happen by direct method calls. Every "restart" (open, filter, SQL, sort, clear) bumps `GridState.generation` via `GridState::reset()` (`state.rs:214-224`) so late responses are ignored.

### Core / domain

| Type | Responsibility | Ref |
|---|---|---|
| `DatasetMetadata`, `RowGroupInfo`, `ColumnInfo`, `ColumnStatistics` | Schema, cumulative row ranges per row group, stringified min/max/null/distinct per (column, row group) | `crates/parquet/src/metadata.rs` |
| `Projection` | Ordered unique top-level column indexes; `parquet_columns()` gives sorted order for the reader | `projection.rs` |
| `FilterExpr` | A tree of `Comparison`s joined by `And` / `Or`. A `Comparison` is `col OP value` with `== != > >= < <= contains LIKE NOT LIKE IS NULL IS NOT NULL`; `col` is a name, or a 0-based position when no column has that name (`column_index`), or else `column.field…`, a struct's field (`target`, ADR 0036; never pruned by statistics); a null cell passes only `IS NULL`. `IN` / `BETWEEN` are parsed into comparisons. The value is parsed for the column's type (`ordered_value`): integers exactly (as `i128`), floats as `f64` (rounded to the nearest `f32` for `Float32` columns, so a filter on the displayed value matches the cell), decimals as unscaled integers in the column's scale (`decimal_value`), times as `HH:MM:SS[.fff]` in the column's unit, dates as `YYYY-MM-DD`, timestamps as `YYYY-MM-DD[THH:MM:SS][offset]` (read in the column's time zone when no offset is given). Row-group pruning reads statistics in the same units | `filter.rs:28-157` |
| `SortSpec`/`SortBudget`, `AggregateSpec`/`GroupBudget` | Up to 8 sort keys (a `&[SortSpec]`, most significant first); up to 8 GROUP BY columns with COUNT/SUM/AVG/MIN/MAX, COUNT(DISTINCT), STDDEV/VARIANCE (Welford) and MEDIAN/QUANTILE_CONT (values kept, `MAX_QUANTILE_VALUES`) | `sort.rs`, `aggregate.rs` |
| `SqlAst` → `LogicalPlan` → `Planner` → `PhysicalPlan` | Parse → tree → validated flat struct `{projection, filter, limit, sort, aggregate}` (operator order is ignored) | `crates/query/src/{sql,logical,planner}.rs` |
| `format_cell_with_limit` / `scalar_text` / `ScalarTexts` | Arrow value → text. Display is truncated (nested ≤8 deep/≤16 items); `scalar_text` is full-length for scalars. `ScalarTexts::new(array)` looks at the type (and builds the date/timestamp/decimal formatter) once per column and appends each row's text to a reused buffer; `scalar_text` is the same code for one value, and the grid's leaf text uses the same `leaf_writer` | `value.rs` |
| `value_tree` / `decimal_f64` | A nested cell as a bounded tree for the Inspector; a decimal as a float for charts and profile means | `value.rs` |

### Data access

| Function | What it reads | Ref |
|---|---|---|
| `ParquetSource::open` | A file, a URL (read with range requests or downloaded, ADR 0008), or every `.parquet` file in a local or remote folder (`open_cancellable` stops between files). Bytes are read through `Handle` (a local `File` or a `RemoteReader`), the `ChunkReader` every read path uses. Footers only (`ArrowReaderMetadata::load`, default options → **no page index**; a filtered scan reads the page index and bloom filters of its columns per row group, ADR 0014); builds row-group index + statistics strings | `source/open.rs` |
| `reader_for` | **Re-opens the row group's file** for every read (a window that crosses files uses one reader per file; partition columns are added by `reorder_batch`), builds a `ParquetRecordBatchReader` with `ProjectionMask::roots`, row groups, optional `RowSelection`, batch size 4096 | `source/read.rs` |
| `read_window_batches` / `read_window` | Rows `[first, first+n)` → overlapping row groups + skip/select `RowSelection` | `source/read.rs` |
| `read_page` | `read_window` for page `i` through the `Mutex<PageCache>` | `source/read.rs` |
| `read_filtered_from` | From source row `start_row` (stats-pruned row groups; the first group is entered with a `RowSelection` skip), filter each batch, return ≤n matches, their 0-based source rows (`rows`, one per match, so bounded like the batch) and `next_row`, the row after the last match taken (`FilteredWindow`). Paging with `next_row` reads each row once | `source/scan.rs` (`scan_filtered`) |
| `scan_cursor` / `ScanCursor::next_window` | The same scan with or without a filter, from `start_row` to the end, keeping one reader per run of row groups open between reads (plus at most one decoded batch not yet handed out), so streaming a whole file opens a reader per run, not per 4,096 rows. Used by query execution without sort or aggregate (grid results, SQL, export), the CLI's streamed output, `--count` and `--profile`, and join scans | `source/scan.rs` |
| `read_filtered_window` | Offset-based variant (skip the first N matches, scanning from row 0); used by the CLI | `source/scan.rs` |
| `read_sorted` | Rows that pass the filter are buffered (kept columns + a sequence-number column, the stable tie-breaker). With `limit` ≤ budget rows the buffer is cut back to the best `limit` rows every ~32k rows (top-N). Otherwise a buffer past the budget is sorted and written as a run; the result is `SortOutput::InMemory(batches)` or `SortOutput::Spilled(SortMerge)` | `source/sorted.rs`, `spill.rs` |
| `read_aggregated` | Streaming row-by-row accumulation into `GroupCollector`: each row's key is written as bytes into one reused buffer (`encode_key_at`, the same bytes as `Scalar::encode` of each key value; text and binary read in place) and looked up by them, so a `Scalar` key is built only for a new group. Without GROUP BY every row goes to the one group; a group's size is recomputed only when an accumulator can grow (`COUNT(DISTINCT)`, `MIN`/`MAX` of text or binary) | `source/group.rs` |
| Export writers | `BatchWriter`: `CsvWriter` (any one-byte delimiter: `,` for CSV, a tab for `BatchWriter::tsv`) and `JsonWriter` (hand-rolled), `parquet::arrow::ArrowWriter`, `arrow_ipc::writer::FileWriter`, to any `Write`. The app writes to `<name>.pavi-<gen>.tmp`, then `fs::rename`; the CLI writes to stdout | `crates/parquet/src/export.rs`, `crates/app/src/export.rs` |

Caching: two independent LRU layers of 8 pages each — `PageCache` inside `ParquetSource` (keyed by page index **and** projection, 128 MB cap) and `PaviApp.pages` (8 pages, no byte cap).

### CLI

One implicit command. Arguments (`crates/cli/src/args.rs`), shown by `-h` under the headings Arguments, Input, Choosing rows, Output, Facts instead of rows, SQL and Help (`help_heading`). Each doc comment's first paragraph is the one-line `-h` text; the rest shows under `--help`, which also lists examples, exit codes and colours (`after_long_help`). Help wraps to the terminal up to 100 columns (clap's `wrap_help`, `MAX_HELP_WIDTH`) and is coloured in cargo's style (`args::STYLES`), as is the `Error:` label (through `anstream`); colour is dropped off a terminal and follows `NO_COLOR` / `CLICOLOR_FORCE`. Short flags: `-c` columns, `-f` filter, `-s` sort, `-n` head, `-o` output, `-q` quiet, `-h` help, `-V` version. `--completions <SHELL>` (clap_complete) and `--man` (clap_mangen, roff, with the `--help` footer without colour codes in its EXTRA section) print a completion script or the manual page from the same definitions and need no FILE (`generate.rs`); FILE is optional to clap for that reason (`required_unless_present_any`), and an explicit usage line keeps showing `<FILE>`. FILE and `--output` carry path hints for completion.

| Arg | Meaning |
|---|---|
| `FILE` (positional, required) | Anything `ParquetSource::open` opens (or, with `--input-format`, `ParquetSource::open_as`, which reads one file as the given format whatever its extension): a Parquet file, a folder, a CSV/JSON/Arrow file or the URL of a remote file or folder; or `-`: standard input copied to `<temp>/pavi-stdin-<pid>-<nanos>/stdin.<ext>` (≤ `MAX_STDIN_BYTES`), the extension chosen from the first bytes (`PAR1`, `ARROW1`, an IPC continuation marker, `{`/`[`, else CSV), deleted after the run (`files.rs`) |
| `--format F` | `table`, or `csv`, `tsv`, `jsonl` (alias `json`), `parquet`, `arrow`: rows only, streamed with `parquet_reader::export::BatchWriter`. Default: `--output`'s extension, else `table` |
| `--sql "QUERY"` | The app's SQL subset run by `pavi_query` on a `Runtime` started for it (`query.rs`). `FILE` is `dataset` and also its `table_name` (`stdin` for `-`). Planned before any output; `--head`/`--offset` cut the result, and the execution is cancelled once `--head` rows are out. The table shows the result without the file summary. Excludes `--filter`, `--sort`, `--columns`, `--count`, `--schema`, `--stats`, `--quiet` |
| `--profile` | One row per column of `--columns` (≤ `MAX_FILE_PROFILE_COLUMNS`, else an error naming `--columns`): column, type, rows, nulls, distinct, distinct_capped, min, max, mean, min_length, max_length, mean_length (text columns, in characters), top_value, top_count, from `parquet_reader::profile::FileProfiler` fed by `Rows::for_each` (so `--filter` works). The top value is left empty when the distinct count capped; a list, struct or map shows the footer's null count (empty when unknown). Excludes `--count`, `--schema`, `--stats`, `--sql`, `--sort`, `--offset`, `--head`, `--quiet` |
| `--table [NAME=]PATH` | Another table for `--sql`, opened on the main thread; named `NAME` (letters, digits, `_`) or `table_name(PATH)`. Repeatable; requires `--sql` |
| `-o`, `--output PATH` | Write to `PATH` instead of stdout: into `<name>.pavi-cli-<pid>.tmp` next to it, locked while written, `sync_all`, then `fs::rename`; removed on any error. Partial files a killed run left for the same `PATH` are removed first (ADR 0017). Refused when `PATH` is the input file (`files::check_not_input`) |
| `--head N` | Rows to output. Table: default 10, rejected if >1000 (`validate_head`, `MAX_HEAD_ROWS`). Other formats: default every row |
| `--offset N` (default 0) | Skip N rows, or N matching rows with `--filter`. The table's `#` counts from N + 1, except with `--filter` and no `--sort`, where it shows each row's 1-based row in the file (`FilteredWindow::rows`, kept only for the table) |
| `--columns a,b` | Column names or 0-based indexes; a name is tried first, so a column called `7` is found by name |
| `--filter "…"` | Same `FilterExpr` grammar as the GUI filter box |
| `--sort "a:desc,b"` | Up to 8 keys by name or index, `:asc` (default) or `:desc`, nulls last; through `read_sorted` with `SortBudget::default()` (`sort.rs`) |
| `--count` | Print only the row count (footer), or the matching rows: row groups the statistics settle are not read, the rest are counted in ~1M-row chunks on up to 16 threads (`count_rows`, ADR 0016). Excludes `--head`, `--offset`, `--columns`, `--format`, `--quiet`, `--sort` |
| `--schema` | One row per column (index, name, Arrow type text, nullable), in any `--format` (`inspect.rs`). Excludes every row option except `--columns` and `--format` |
| `--stats` | One row per row group × column from the footer's statistics (rows, nulls, min, max, distinct), in any `--format`; the table shows ≤1,000 rows (`inspect.rs`). Allows `--columns`, `--head`, `--format` |
| `-q`, `--quiet` | Table without the summary |
| `--no-progress` | Never show the progress line (`progress.rs`). Otherwise it shows on stderr when stderr is a terminal and the work has run over a second, updated at most every 200 ms through the readers' checkpoints (open share, rows scanned for filters, sorts, counts and profiles, rows read for plain reads), and blanked before output. Off while rows stream to a terminal on stdout; `--sql` polls its execution every 5 ms and shows the share of joins and subqueries prepared, then rows scanned (no total, as the scanned table can be any of the query's) |
| `--ascii` | Table drawn with `+ - |`, `~` for cut text, `x` in the title and `NULL` for null cells (`output::Borders`); otherwise a null cell is `∅`, so it is not mistaken for the text "null". Widths are measured per grapheme (`unicode-segmentation`), so emoji sequences and combining marks keep the table aligned. On a terminal the table fits its width (`terminal_size`): `output::fit` caps every column at the largest width from 32 down to 10 that fits, then keeps columns from both ends around one `…` column and says in the title how many show; to a pipe or file it is never narrowed. Table floats use `value::format_cell_readable` (15 significant digits, scientific below 1e-4 and from 1e16) |

Table output goes to stdout: unless `--quiet`, for a folder its file count and partition columns; row/column/row-group counts, schema (`{:?}` of `DataType`), first 10 row-group ranges; then a box-drawn table with headers and cells cut to 4–32 terminal columns (numbers right-aligned, control characters escaped). Arguments are all checked before the first line is written. Exit codes: `0` success, also when the reader of stdout closes early (broken pipe); `1` for any `anyhow` error (printed as `Error: …` with Debug formatting on stderr, the same text Rust prints for an error returned from `main`); `2` for clap usage errors.
