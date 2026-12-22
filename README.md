# PAVI

A native desktop explorer for Parquet files, built to stay responsive and memory-bounded on files of any size, up to billions of rows. It also opens CSV, JSON, Arrow, Excel and OpenDocument files, remote files and whole folders. Written in Rust (egui, Apache Arrow); no async runtime.

## Install

Download the archive for your system from the [latest release](https://github.com/elshanhsynv/pavi/releases/latest), unpack it and run `pavi` (`pavi.exe` on Windows).

| System | Archive | Contents |
|---|---|---|
| Windows x64 | `pavi-X.Y.Z-windows-x64.zip` | `pavi.exe`, `pavi-cli.exe`, PowerShell completions |
| Linux x64 | `pavi-X.Y.Z-linux-x64.tar.gz` | `pavi`, `pavi-cli`, man page, bash/zsh/fish completions |

- **Windows:** the builds are not code-signed yet, so SmartScreen may warn on first launch ("More info" → "Run anyway").
- **Linux:** built on Ubuntu's latest image; needs a matching glibc and an X11 or Wayland desktop.
- **macOS:** no download yet. Build from source (below); CI builds and tests on macOS.
- **Updates:** ☰ → Check for updates, or `pavi-cli --update`. PAVI contacts GitHub only then. Version 0.9.5 and earlier have to be replaced by hand once.
- Each archive has a `.sha256` file: `sha256sum -c pavi-X.Y.Z-linux-x64.tar.gz.sha256`.

## What it does

**Open**
- Parquet, CSV/TSV, JSON and JSON Lines, Arrow/Feather, and Excel/OpenDocument workbooks (one sheet at a time). Import options for delimiter, header, encoding and sheet.
- Remote files by `https://`, `s3://`, `gs://` and `az://`, and whole folders and Delta tables on S3, Google Cloud Storage and Azure (`s3://bucket/folder/`). Parquet is read in place with range requests, so only what you look at is downloaded.
- A folder of Parquet files as one table, including `key=value` partition folders and files whose columns differ.
- A local Delta Lake table, as its newest version: only the files its log says it holds now, without the rows its deletion vectors delete.
- Each file or folder in its own tab. Tabs and preferences are restored on the next start. The app notices when a file changes on disk and offers to reload.

**Browse**
- Scroll to any row of very large files, with a scrollbar for the whole file.
- Column resizing, pinning, hiding and reordering; cell and range selection with totals (sum, average, count, min, max) in the status bar; a row view and a tree for nested values in the Inspector.
- Find in the loaded rows, then across the whole file in the background.
- Dark and light themes (or follow the system), four styles (GNOME, Sepia, Ocean and High contrast) and a choice of accent colour.

**Filter, sort and shape**
- Filters with `AND` / `OR`, `IN`, `BETWEEN`, `LIKE`, `starts with`, `ends with`, `IS NULL` and `* contains` (any column), on columns or on fields inside struct columns (`payload.user_id == 42`). Build them by clicking: tick values, give a range or a period such as "Last 30 days", then remove parts as chips. The sort, hidden columns and added columns show as chips too, each with a × that takes it away.
- Sort by up to 8 columns, on files of any size (large sorts spill to temporary files). Filtered scans skip pages and row groups using statistics, page indexes and bloom filters.
- Add columns with formulas, checked as you type. Summaries and pivots without SQL, written out as SQL you can edit.
- Undo and redo, a Steps list (in the View menu) that shows what the view applies, and views saved by name that apply to any file with the same columns.

**SQL**
- `SELECT [DISTINCT]`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, aliases, joins between open tabs, subqueries, `UNION [ALL]`, `WITH`.
- Fields of struct columns anywhere a column can go: `SELECT payload.user_id, COUNT(*) FROM dataset GROUP BY payload.user_id`.
- Aggregates including `COUNT(DISTINCT …)`, `MEDIAN`, `QUANTILE_CONT`, `STDDEV` and `VARIANCE`; window functions (`ROW_NUMBER`, `RANK`, `LAG`, `LEAD`, running and moving aggregates); calculations, `CASE`, `CAST`, text, number and date functions.
- Editor with highlighting, column-name completion, history and saved queries.

**Analyze and export**
- Charts of every row summarized by a group, or of a SQL result, with several series; save as PNG or SVG.
- Whole-file column profiles, comparing two tabs, and file metadata and statistics in the Inspector.
- Export the current result as CSV, Parquet, JSON Lines, Arrow or Excel (`.xlsx`), streamed in batches. Copy cells or rows as text, or selected cells as a Markdown table, JSON or a SQL `IN (…)` list.

Press **F1** (or Ctrl+/) in the app for every keyboard shortcut.

## Command line

`pavi-cli` reads anything the app opens. By default it prints a summary and the first rows as a table. With `--format` it writes only rows to standard output, for pipelines.

```bash
pavi-cli flights.parquet                                    # summary + first 10 rows
pavi-cli --check-update                                     # or --update to install it
pavi-cli flights.parquet -q -n 50 -c FL_DATE,DEP_DELAY
pavi-cli flights.parquet --count --filter "DEP_DELAY > 60"
pavi-cli flights.parquet --sort DEP_DELAY:desc --head 20
pavi-cli flights.parquet --format csv --filter "DEP_DELAY > 60" > late.csv
pavi-cli data/ --format jsonl --offset 1000 --head 100 | jq .
pavi-cli flights.parquet --schema --format csv
pavi-cli flights.parquet --stats --columns DEP_DELAY        # min/max per row group, no scan
pavi-cli flights.parquet --profile --format csv             # nulls, distinct, min, max, mean
pavi-cli flights.csv -o flights.parquet                     # convert; the file appears when complete
pavi-cli budget.xlsx --sheet "2026" -o budget-2026.parquet
pavi-cli export.txt --input-format csv --delimiter ";" --encoding windows-1252
curl -s https://example.com/data.parquet | pavi-cli - --count
pavi-cli flights.parquet --sql "SELECT ORIGIN, COUNT(*), AVG(DEP_DELAY) FROM flights GROUP BY ORIGIN"
pavi-cli flights.parquet --table airports.csv --format csv \
    --sql "SELECT f.FL_DATE, a.name FROM flights AS f JOIN airports AS a ON f.ORIGIN = a.code"
```

`--format` is `table`, `csv`, `tsv`, `jsonl`, `parquet`, `arrow` or `xlsx`; the streamed formats use the same text as the app's export. `pavi-cli -h` lists the options by group; `--help` adds details and exit codes (0 ok, 1 error, 2 invalid arguments).

Shell completions and a man page come from the program itself (the release archives include them):

```bash
pavi-cli --completions bash > ~/.local/share/bash-completion/completions/pavi-cli
pavi-cli --completions powershell >> $PROFILE               # or zsh, fish, elvish
pavi-cli --man > ~/.local/share/man/man1/pavi-cli.1         # then: man pavi-cli
```

## Limits

- Up to 16 tabs. A folder opens at most 4,096 files, found within 16 folder levels. An `https://` address opens one file, not a folder.
- Delta tables with files outside their folder, or with features PAVI doesn't know, are refused with the reason, as are Iceberg tables, rather than shown with rows they no longer have.
- CSV, JSON, Arrow and Excel files are first read into a temporary Parquet file of at most 32 GiB. ORC and Feather v1 are not supported.
- One side of a SQL join must fit in memory after its filters (1,000,000 rows).
- An Excel export holds one sheet of at most 1,048,575 rows.
- Every buffer that grows with the file is capped by a named constant; see [docs/PERFORMANCE.md](docs/PERFORMANCE.md) and [docs/architecture/boundaries.md](docs/architecture/boundaries.md).

## Build from source

Needs Rust; `rust-toolchain.toml` pins the version (rustup installs it on first use).

```bash
cargo run --release -p pavi -- data/flights.parquet        # the app (path optional)
cargo run --release -p cli -- data/flights.parquet --head 20
cargo run --release -p pavi_bench -- data/dummy_5m.parquet # performance numbers
```

Before sending a change, make these pass (CI runs them on Windows, Ubuntu and macOS):

```bash
cargo fmt --all
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --all-targets --locked
cargo deny check
```

`data/` and `*.parquet` are git-ignored; `create_dummy_data.py` (needs `polars`) generates sample files, including one with a billion rows.

## Project layout

```text
crates/
├── parquet/    # all Parquet/Arrow I/O, filters, sorting, aggregates, value formatting
├── runtime/    # fixed worker pool, bounded channels, cancellation
├── query/      # SQL → logical plan → physical plan → incremental execution
├── app/        # the desktop app: grid, inspector, SQL editor, charts, export, sessions
├── cli/        # pavi-cli
├── bench/      # performance and cache measurements
└── update/     # updates from GitHub releases
```

Dependencies point down only: app → query → runtime → parquet.

## Documentation

| | |
|---|---|
| [Architecture](docs/ARCHITECTURE.md) | Overview and invariants; details in `docs/architecture/` |
| [Design](docs/DESIGN.md) | How the interface looks and behaves |
| [Performance](docs/PERFORMANCE.md) | Budgets and benchmarks |
| [Testing](docs/TESTING.md), [Fuzzing](docs/FUZZING.md) | How it is tested |
| [Decisions](docs/decisions/) | Why it is built this way (ADRs) |
| [Releasing](docs/RELEASING.md) | Versions, changelog, publishing |
| [Changelog](CHANGELOG.md), [Security](SECURITY.md) | |
