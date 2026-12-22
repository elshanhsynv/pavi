# Changelog

All notable changes to PAVI are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/). The release workflow publishes the section that
matches the tag as the GitHub Release notes, so write entries for users.

## [Unreleased]

### Added
- Open a whole folder on S3, Google Cloud Storage or Azure as one table, such as `s3://bucket/sales/`, `gs://bucket/sales/` or `az://account/container/sales/`. It works like a local folder: `key=value` folders become columns, and a Delta table shows its newest version. Your credentials need permission to list the bucket as well as to read it.
- Open a Delta Lake table by its folder. PAVI reads the table's log and shows its newest version, with the partition columns as the dates, numbers or text the table says they are. The Inspector and `pavi-cli` show the version, and PAVI offers a reload when a new one is committed. Rows deleted through deletion vectors are left out everywhere, and the Inspector and `pavi-cli` say how many. Renamed and dropped columns (column mapping) show as the table has them now, inside nested columns too. Tables with files outside their folder can't be read yet, and say so.

### Changed
- The first rows of a remote Parquet file with many row groups show much sooner. PAVI used to make one request for each row group before it showed any row; it now asks only for what it reads.
- An Iceberg table's folder is refused with a message, because it can also hold files with rows the table no longer has. Its Parquet files still open one at a time.

### Fixed
- A Delta table's folder no longer shows deleted and outdated rows: every Parquet file in it used to be read, including those the table had replaced. Opening one data folder inside a Delta table, or a folder with a Delta table inside, now points to the table.
- A Parquet file whose footer gives a row group a negative number of rows is refused with a clear message when opened, instead of adding up a wrong row total (and panicking in debug builds).

## [0.9.6] - 2026-12-15

### Added
- Update from inside PAVI: ☰ → Check for updates, or `pavi-cli --check-update` and `pavi-cli --update`. It downloads the newest release from GitHub, checks its SHA-256 and replaces `pavi` and `pavi-cli`. Nothing contacts GitHub unless you ask.
- Filter, sort, group and calculate on the fields inside struct columns, as in Parquet from Spark or BigQuery and nested JSON objects. Write `payload.user_id == 42` in the filter box, or `SELECT payload.country, COUNT(*) FROM dataset GROUP BY payload.country` in SQL, at any depth (`payload.geo.lat`). In SQL, `t.payload.user_id`, `(payload).user_id` and `payload['user_id']` work too, and so does a formula in Add a column. A field of an empty (null) struct is null. When a query also reads a table called `payload`, `payload.user_id` still means that table's column. List items and map keys can't be read yet.
- Click a row number to select the whole row, and Shift+click another to select the rows between. A selected row is highlighted like a selected cell, and copy, totals and the Inspector work on it as on any selection.
- A Preferences dialog (☰ → Preferences, or Ctrl+,) for the theme, style, accent and zoom, laid out in GNOME's grouped rows.
- Four styles in Preferences: GNOME, Sepia (warm paper), Ocean (cool blue-greys) and High contrast, each in dark and light, with any accent.

### Changed
- PAVI's window is drawn with egui 0.38 (was 0.31). Tables, menus and dialogs look and work as before. On a trackpad or touch screen, egui now lets lists and dialogs coast after a flick and spring back at their ends; the data grid stops at its ends as before. The update drops an older XML parser with two security advisories, which only Linux's accessibility support used.
- GROUP BY and other aggregates read large files on all processor cores: about 4–5× faster on a billion rows (61 s to 13 s), and 2–3× on a few million. This speeds up SQL queries, Summarize, "Whole file" charts and the column Filter… value list. Groups keep their order. Floating-point sums and averages can differ in their last digits. MEDIAN and the quantiles still use one core.
- A selection of several cells or rows is outlined once around its edge instead of around every cell.
- The status bar no longer repeats the row groups and compression shown in the Inspector, and leaves out the selection and Go to row in the Chart view. The Go to row box has the same height and padding as other text boxes.
- Before a cell is clicked, the Inspector shows one line about what a click shows instead of three. Undo and Redo in View → Steps have icons.
- A column's right-click menu is shorter: sort, Filter… and Hide column stay as rows, and the rest moves into the Then by, Analyze, Number format and Column submenus.
- Charts are a view beside Grid and SQL (Ctrl+3, or Analyze → Chart…) instead of a window over the table: the form is at the left and the chart fills the rest of the window.
- Every dialog opens in the middle of the window and closes with Esc, and the dialogs with a form share one width.
- The chips above the table now show everything it applies, not only the filter: the sort, hidden, moved and pinned columns, number formats and columns added with a formula. Each has a × that takes it away (Ctrl+Z puts it back), and clicking one opens the place that changes it. Clear all shows the file as it is.
- A tidier header bar with fewer buttons. Sort, Columns and Steps are pages of one **View** menu. Summarize, Chart, Add a column, Profile all columns and Compare are in an **Analyze** menu. A new main menu (☰) at the right holds Preferences, keyboard shortcuts and the log folder, so the file menu holds only files. The separate Reload button is gone: reload from the file menu, with Ctrl+R, or from the banner shown when the file changes.
- Light charts draw orange, green and lavender a little deeper, so they stay clear on every style's background.
- The window is drawn with wgpu instead of eframe's OpenGL renderer: scrolling now uses under half of a processor core instead of a whole one, on the computer's built-in graphics. On Windows it draws through OpenGL, which opens the window in about 0.15 s even when the computer has been idle; Vulkan and DirectX 12 are used when OpenGL can't start. macOS draws with Metal, Linux with Vulkan.
- An idle window draws one frame per 2-second file-change check instead of four, using less power.
- A SQL count with a filter (`SELECT COUNT(*) FROM dataset WHERE …`) is counted on all processor cores, like the filter box's count: about 5× faster on large files (27 s to 5.5 s on a billion rows).
- Scrolling stays smooth while a filter's matches are being counted: the count uses half the processor cores while you scroll or type, and all but two otherwise.

### Fixed
- Changing or clearing the filter keeps the sort instead of going back to file order.
- Adding a column with a formula keeps hidden columns hidden in the result, in the grid's column order; a formula and the sort can still use a hidden column.
- In a maximized or wide window the filter box stays beside the Grid / SQL / Chart switch instead of moving right.

### Security
- Updated the JSON library (`serde_json`) to 1.0.157 for RUSTSEC-2026-0649, RUSTSEC-2026-0650 and RUSTSEC-2026-0659: a crafted, deeply nested `.json` or `.jsonl` file could make PAVI or `pavi-cli` crash while working out its columns. `serde` 1.0.229, which was withdrawn from crates.io, is replaced by 1.0.230.
- Updated the Excel and OpenDocument reader (`calamine`) to 0.39 for RUSTSEC-2026-0628: a crafted `.xls`, `.xlsb` or `.ods` file could make PAVI crash or run out of memory when opened.

## [0.9.5] - 2026-12-01

### Added
- A column added with a formula can use the columns added before it, while their result is shown.
- Applying a saved view names it in the status bar while its rows are read.
- Undo and redo filters, sorts and column changes with Ctrl+Z and Ctrl+Y, per tab.
- A Steps menu lists what the grid's view applies, each step with a × to take it away, and saves views by name to apply again, on this file or any file with the same columns.
- Add a column with a formula, from a column's menu or the top bar: the formula is checked as you type, and the file's columns and the functions are a click away.
- Calculations gain `LEFT`, `RIGHT`, `LTRIM`, `RTRIM`, `POSITION`, `IF`, `NULLIF`, `FLOOR`, `CEIL`, `GREATEST`, `LEAST`, `POWER`, `SQRT`, `MONTHNAME`, `DAYNAME` and `STRFTIME`.
- Select several cells to see their sum, average and count in the status bar; hover for the minimum and maximum.
- A number column's menu adds its share of the total, a running total, the change from the previous row, or its rank, as a SQL query that follows the grid's filter and sort.
- Summarize without SQL: the table button in the top bar (or "Summarize by this column" in a column's menu) groups rows by up to three columns, dates by day to year, and shows counts, sums, averages, minimums or maximums for each group. "Spread a column's values across" makes a pivot: its 20 most common values become columns, with Other and a Total. The summary runs as a SQL query you can change or save, and follows the grid's filter.
- Charts summarize the whole file: pick a column to group by and what to show for each group (count rows, or the sum, average, minimum or maximum of a column), and dates by day, week, month, quarter or year. Every row is counted, not a sample; the largest groups are drawn, with the rest added up as "Other", and the grid's filter applies. This is the new default chart source; "SQL query" and "Current result" still chart rows as before.
- Bar charts label dates as dates (`2024-03-01`) instead of day numbers, and can group by any text column.
- Filter without typing: "Filter…" in a column's menu lists its values with their rows to tick, and offers a range for numbers, periods such as "Last 30 days" for dates, and contains / starts with / ends with for text. The values listed are those of the rows the other columns' filters keep.
- The applied filter shows as chips above the grid, one per part; × takes a part away, and a filtered column has a funnel in its header.
- The filter box suggests column names as you type; Tab takes one.
- Clicking a value in a column's profile filters the rows to it.
- Filters take `starts with` and `ends with`, e.g. `city starts with "San"`.

### Changed
- The dark theme's fifth chart colour is GNOME's yellow instead of a pale pink that was hard to tell from grey.
- A query that prepares rows (a join, a subquery, a calculation) shows "preparing rows" and its progress; a calculation used to stay at 0% until it finished.

## [0.9.0] - 2026-12-01

### Added
- An accent colour choice in the file menu, next to the theme: GNOME's nine accent colours (blue, teal, green, yellow, orange, red, pink, purple and slate) and Oak, PAVI's accent before the GNOME look. It colours selections, switched-on tools, switches, the primary button and the logo, in both themes, and is remembered between sessions.

### Changed
- The window has a thin edge line, as GNOME windows do, so it stands out from the desktop behind it; it goes away when the window is maximized or full screen.
- PAVI draws its text in Inter, the typeface GNOME's own font is built on, so it looks the same on Windows, macOS and Linux. The system font still covers characters Inter lacks, such as Chinese, Japanese and Korean. The font's licence (SIL Open Font License) is in the release archives under `licenses/`. Icons are redrawn in GNOME's style: a little larger and bolder, a three-line Sort icon, a sidebar icon for the Inspector, and smaller window-button symbols. Columns start 120 px wide instead of 110, so a name and its type label still fit in Inter; widths you have set are kept.
- The Profile, Compare, Import options, Charts and Keyboard shortcuts windows look like GNOME dialogs, with their settings grouped on rounded cards. Settings that are on or off (Full value, As text, Show types, Pin header, 1,000 separators, the header-line choice and Read every column as text) are now GNOME-style switches instead of checkboxes.
- The Inspector is now a GNOME-style sidebar: each section's rows sit on a rounded card under a heading, the selected row is a rounded fill inside its card, and the cell's value sits in a box sunk into the card.
- The top bar is now a GNOME-style header bar: a little taller (46 px) with roomier buttons, switches and filter box, Grid / SQL and the other switches drawn as GNOME's toggle group (the chosen option raised on a tinted track), and round minimize, maximize and close buttons. Close still turns red under the pointer.
- PAVI now looks like a GNOME app: neutral grey surfaces instead of warm ones, GNOME's blue as the accent instead of oak, and rounder corners (6 px on buttons and fields, 12 px on windows, popups and menus). Chart series start with the blue and follow GNOME's orange, teal, green, red and purple, still easy to tell apart with colour blindness. The data grid keeps its compact rows.
- Sorting large files is faster: 15–20% for most sorts, and up to 40% for a sort by text and another column (`category, user_id` on 5 million rows: 2.6 s instead of 4.4 s). Sorts that spill to disk write their temporary files faster, and several sort keys with text among them are compared in one step.

### Fixed
- In the light theme, the × of the window's close button is now light on its red background when you point at it, as in Windows, instead of dark and hard to see.
- Text fields, buttons, checkboxes, dropdowns and the Grid / SQL switch have a clearer outline in both themes, so an empty filter, Go to row or find box shows where it is. Their edge now stands out at 3:1 or more against every background; it was about 1.5:1.
- Chart series are easier to tell apart, including for people with colour blindness. The first two colours are unchanged; the next four are a rose, purple, teal and green that each differ in lightness too, so no two series look alike. Before, the first and fourth series (blue and purple) looked the same to many colour-blind viewers.
- Numbers too large for their column are no longer silently clipped or wrapped. In an Excel sheet, a decimal number beyond the 64-bit range in a whole-number column is read as empty, and so is a duration that large. A chart's date or time axis shows no label for such a value instead of a date in the year 292 million. ROUND of a whole number to tens or more gives NULL instead of the largest number when the result overflows.

## [0.8.1] - 2026-11-27

### Changed
- While a long job runs (a filter, sort or SQL scan, a profile, an export), the app redraws its spinner 30 times a second instead of at the screen's full refresh rate. On a 144 Hz screen that took a whole CPU core for as long as the job ran; now it takes about a seventh of one.
- Filters that match few or no rows of a large file finish much sooner. The count of matches now runs on several cores at once, and once it is in, the filter stops scanning when it has every match, or jumps straight to the part of the file where the next match is. A filter with no match in a billion rows says so after 7.5 seconds instead of 2 minutes.
- Jumping far ahead in a sort, SQL or filter result (End, Go to row, the scrollbar) is much faster: the rows in between are skipped in the background in large steps instead of one batch per screen frame. Ctrl+End in a sorted 5-million-row file takes about half a second instead of 7.5 seconds.

### Fixed
- In a file of over 500,000 rows, Ctrl+End and dragging the scrollbar to the bottom show the last row whole. They stopped a row or two short, leaving the last row (selected, after Ctrl+End) under the status bar; the arrow keys could likewise leave the selected row half hidden at the bottom.
- The status bar names the selected cell's column ("Row 1,204 · ARR_TIME") instead of giving its number, and gives the size of a selected range ("3 × 2 cells").
- "Go to row" with a number past the end of the file says how many rows the file has, as it already did for a filter or SQL result.
- Page Up and Page Down move one screen of rows, not a fixed 20.
- Shortcuts need exactly their keys: Ctrl+Shift+W no longer closes the tab, and Ctrl+Shift+R or Ctrl+Alt+I no longer act as Ctrl+R or Ctrl+I.
- Switching to a tab past the edge of the tab strip (Ctrl+Tab, or a new tab) scrolls it into view.
- When a folder fails to open, the screen offers another folder, not another file. It also offers the other kind and the recent files, like the start screen.
- The tooltip of "Import options…" on that screen lost a run of spaces in the middle.
- A long SQL error now wraps on its own line under the Run button, and you can select and copy it. Before, it ran off the edge of the window.
- In the SQL editor, Enter starts a new line even while completions are listed. It takes a completion only after you pick one with ↑/↓; Tab still takes the highlighted one. Esc closes the list without leaving the editor.
- Loading a saved query or a history entry over other text in the SQL editor can be undone with "Restore previous query". "Clear history…" and deleting a saved query ask before they remove anything.
- The Windows download's `.sha256` file now works with `sha256sum -c`: it ended its line with a Windows line break, which the tool read as part of the file name.
- "Back to file order" in the Sort menu works: it did nothing for a sorted file, and on a sorted filter it dropped the filter too. Now it drops only the sort and keeps the filter. A sorted SQL result says to run the query again, since its query decides its order.
- Column widths set in the Columns menu, with Fit width or with Reset now show in the grid straight away. A width dragged in the grid is kept for the next start, and hiding or showing a column no longer resets the others. A column also shrinks smoothly while its edge is dragged.

## [0.8.0] - 2026-11-26

### Added
- SQL window functions: `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG(x, n, default)`, `LEAD(…)` and `COUNT` / `SUM` / `AVG` / `MIN` / `MAX … OVER (PARTITION BY … ORDER BY …)`, with running totals, `ROWS BETWEEN n PRECEDING AND CURRENT ROW` moving frames and whole-partition totals (`x / SUM(x) OVER ()`). They work on files of any size: rows are sorted on disk if needed, and no partition is held in memory.
- SQL: `MEDIAN(x)`, `QUANTILE_CONT(x, 0.9)` and `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY x)`, and `STDDEV` / `STDDEV_POP` / `VARIANCE` / `VAR_POP`, also per group and on calculations.
- SQL: `REPLACE(text, from, to)`; `DATE_TRUNC('month', day)`; `DATE_DIFF('day', start, end)`; `day + INTERVAL '7 days'` (or `- INTERVAL 1 MONTH`); `NOW()`, `CURRENT_TIMESTAMP` and `CURRENT_DATE`; and `DATE '2024-03-01'` / `TIMESTAMP '…'` values.
- SQL: `UNION` and `UNION ALL` stack the rows of several queries (column types widen to fit both sides), and `WITH name AS (SELECT …)` names a subquery to use in the query.
- Find (Ctrl+Shift+F) looks through the whole file. Enter, F3 and the arrows check the loaded rows first, then search the rest of the file in the background, from the selected cell forward or back, and jump to the next match. The find bar shows how far it has got, and a new search or closing the bar stops it.
- `* contains text` in the filter box (and the CLI's `--filter`) keeps the rows where any column contains the text, ignoring case, e.g. `* contains boston AND year > 2020`. The find bar's new "Show matching rows" button applies it.
- Open Excel and OpenDocument workbooks (`.xlsx`, `.xlsm`, `.xlsb`, `.xls`, `.ods`), a sheet at a time: the first one, or one chosen in the Import options window or with `--sheet`. Columns get their types from the cells (numbers, whole numbers, booleans, dates and times), and the first row names them unless you say otherwise.
- Export to Excel (`.xlsx`): from the Export menu, or with `-o result.xlsx` / `--format xlsx` in the CLI. Numbers, booleans and dates stay numbers, booleans and dates in Excel. A sheet holds at most 1,048,575 rows; larger results need CSV or Parquet.
- Folders whose files have different columns open as one table. Columns are matched by name; a column some files lack is empty (null) in their rows; a column stored as different types is read as one that holds both (`Int32` and `Int64` as `Int64`, an integer and a float as `Float64`, text types as large text, decimals with enough digits). Columns whose types can't be combined (say, a number in one file and text in another) still stop the open, with a message naming both files.
- Import options for CSV and JSON files: the delimiter, whether the first line holds the column names, the text encoding (UTF-8, UTF-16 as Excel's "Unicode text" saves it, or Windows-1252), and reading every column as text (to keep values such as `007`). In the app: File menu → Open with import options…, the Inspector of a CSV or JSON tab, or the screen of a file that couldn't be opened; the choice is remembered for that file. In the CLI: `--delimiter`, `--no-header`, `--encoding` and `--all-text`. The CLI summary and the Inspector say how the file was read.
- PAVI notices when the open file changes on disk, or when files are added to, removed from or rewritten in an open folder. A bar above the grid says what changed and offers Reload. Remote files are not checked.

### Changed
- Reload (Ctrl+R) keeps the tab's filter and sort.

### Fixed
- A CSV or JSON file whose value after the first 10,000 records doesn't fit the type guessed from them (text in a number column, a fraction among whole numbers) now opens: the column types are chosen again from every value. Before, the open stopped with an error.
- A JSON field that first appears after the first 10,000 records is no longer left out.
- Files in UTF-16 or Windows-1252 open with their text intact instead of failing or showing garbled characters, and a UTF-8 byte order mark no longer ends up in the first column's name.
- Reading a Parquet file that another program rewrote after PAVI opened it no longer mixes the old file's layout with the new bytes, which could fail with a confusing error or show wrong rows. The read stops with a message that says the file changed; Reload reads it as it is now. The CLI does the same.
- CLI: a table wider than the terminal no longer wraps into an unreadable mess. Its widest columns are narrowed (down to 10 characters) until it fits; if that isn't enough, middle columns are left out and shown as one `…` column, and the title says how many columns are shown. Tables written to a pipe or a file keep every column.
- CLI: floating-point numbers in the table read as people write them: `0.009` instead of `0.009000000000000001`, and `1e-20` instead of twenty zeros. CSV, JSON and the other formats keep the full value.

### Security
- Updated Apache Arrow and Parquet to 60.2.0 for RUSTSEC-2026-0595 (bloom filters written unencrypted in encrypted Parquet files). PAVI doesn't write encrypted files, so it wasn't affected, but the dependency check flagged the old version.

## [0.7.1] - 2026-11-22

### Changed
- `GROUP BY`, `COUNT(DISTINCT …)` and other aggregates are 30–60% faster: each row's group is found without copying its key, and a query without `GROUP BY` skips the group lookup. Results are unchanged.
- Exports from the app are much faster (about 20× for Arrow and 4–5× for CSV on the sample files), and so are column profiles and the CLI's `--sql` output: they no longer pause 5 ms each time they ask for the next 4,096 rows.
- CSV, TSV and JSON Lines export is about twice as fast, and column profiles are about 40% faster: each column's values are turned into text with one prepared formatter per batch instead of one per value. The text written is unchanged.
- Sorting large files is about 4× faster. A sort keeps up to about a million rows in memory (still within 128 MB) before it writes to disk, so a sort of a few million rows needs no extra merge pass, and the final merge sorts each row once. A sort by a column of a 5-million-row file now shows its first rows in about 1 second instead of 4. A large `LIMIT` whose rows don't fit in memory now spills to disk instead of failing.
- Counting the rows that match a filter is faster. Row groups whose footer statistics show that every row matches are counted without being read (on a sorted or clustered column, most of the file). In the CLI, `--count` with a filter also reads the rest on all CPU cores. The app's match count uses the statistics too.
- Exports, conversions and other whole-file reads are faster: a file is read with one open reader instead of reopening it every 4,096 rows. In the app this speeds up exporting, scrolling through filter and SQL results, and joins; in the CLI, `--format csv/jsonl/parquet/arrow`, `--count` with a filter, `--profile` and `--sql`.

### Fixed
- An export or `pavi-cli -o` that was stopped part-way no longer leaves its unfinished `<name>.pavi-….tmp` file next to the target for good: the next export to the same file removes it.
- A large sort stopped with Ctrl+C (or a crash) no longer leaves its temporary files, up to 32 GB, on disk for a day: they are removed the next time `pavi-cli` runs or the app starts.

### Security
- Updated the `url` dependency to 2.5.9 for RUSTSEC-2026-0592 (a stack overflow on deeply nested `blob:` URLs).

## [0.7.0] - 2026-11-22

### Added
- CLI: shell completions. `pavi-cli --completions bash` (or `zsh`, `fish`, `powershell`, `elvish`) prints a script that completes options and their values; `pavi-cli --help` says where to save it.
- CLI: a manual page. `pavi-cli --man > pavi-cli.1` writes it; the Linux release includes it as `man/man1/pavi-cli.1`.
- Releases include the completion scripts: PowerShell in the Windows zip, bash, zsh and fish in the Linux archive.

## [0.6.0] - 2026-11-22

### Added
- Releases include a Linux x64 build (`pavi-X.Y.Z-linux-x64.tar.gz`) besides the Windows zip.
- CLI: short flags `-c` (`--columns`), `-f` (`--filter`), `-s` (`--sort`) and `-n` (`--head`).

### Changed
- CLI: `pavi-cli -h` groups its options (Input, Choosing rows, Output, Facts instead of rows, SQL), gives each a one-line description with an example, wraps to the terminal and shows a few examples; `pavi-cli --help` adds the details, more examples, the exit codes and how colours work.
- CLI: help and the "Error:" label are coloured on a terminal. Colours are left out in pipes and files, and `NO_COLOR=1` turns them off.

## [0.5.0] - 2026-11-21

### Added
- PAVI keeps a log of what it did and what failed (File menu → Open log folder). When the app crashes it writes a crash report, and the next start says so.
- Cancelling the open or a read of a remote file stops at once, instead of waiting up to minutes for a slow or silent server.
- macOS is built and tested in CI.
- Tabs reopen with the filter and sort they had when the app closed.
- Number columns can show a fixed number of decimals and thousands separators (header right-click → Number format). Copy and export keep every digit.
- "Copy as" in the cell menu: the selected cells as a Markdown table, as JSON, or as a SQL `IN (…)` list of their distinct values.
- "Count values" in the header menu counts each value of a column, most frequent first.
- Zoom the interface with Ctrl+= / Ctrl+- / Ctrl+0 or from the file menu; the zoom is remembered.
- A list of keyboard shortcuts (F1, or the file menu).
- Drag tabs to reorder them, or move the open tab with Ctrl+Shift+PgUp / PgDn.
- "Clear recent files" in the file menu.
- Filters skip data pages, not only row groups: a lookup in a sorted or clustered column reads one page of each row group (`user_id == 123` on a billion rows: 2 s instead of 15 s), using the page index most Parquet writers include. An `==` test also skips row groups whose bloom filter says the value is absent, in files that have bloom filters.
- More column types can be filtered, sorted, grouped, profiled and used in MIN/MAX and SQL: dictionary-encoded columns (pandas categoricals), which now work like their values everywhere; durations, written as the grid shows them (`wait >= PT1M30S`) or as a number in the column's unit; binary, as hex (`hash == 0x6869`); and Decimal256 columns of up to 38 digits.
- SQL calculations: arithmetic (`price * qty`), `||`, comparisons and `AND`/`OR`/`NOT`, `CAST`/`TRY_CAST`, `CASE`, and the functions `LOWER`, `UPPER`, `TRIM`, `LENGTH`, `SUBSTRING`, `CONCAT`, `ABS`, `ROUND`, `COALESCE`, `YEAR`, `QUARTER`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `DAYOFWEEK` and `EXTRACT`. They work in SELECT, WHERE (`WHERE a > b`, `WHERE NOT (…)`), GROUP BY (`GROUP BY YEAR(day)`), ORDER BY, HAVING, inside aggregates (`SUM(price * qty)`) and on aggregates' results (`ROUND(AVG(delay), 2)`, `SUM(a) / COUNT(*)`). In a plain SELECT they cost nothing extra; used to filter, group or sort, the rows are prepared first, as for a join.
- SQL: `ORDER BY` an aggregate's results (`ORDER BY COUNT(*) DESC`, an alias, or a position such as `ORDER BY 2`), `HAVING` (e.g. `HAVING COUNT(*) > 100`), `SELECT DISTINCT`, `COUNT(DISTINCT column)`, and `AS` aliases, which name the result's columns. `GROUP BY` without aggregates lists each value once.
- Filter, SQL and sort results can be entered anywhere: "Go to row", Home, End, the arrow keys and a new scrollbar for the whole result reach any row, and scrolling up brings back rows scrolled past. A filter's matches are counted in the background ("rows 1–4,096 of 999,999,989"), after which a jump only reads the row group that holds the row, even in a billion-row file.
- CLI: `--sql` shows the progress line too: how much of a join or subquery is prepared, then the rows scanned.
- CLI: `--profile` reports text lengths (`min_length`, `max_length`, `mean_length`, in characters) for text columns.
- CLI: `--input-format csv|json|arrow|parquet` reads a file whatever its extension says (a CSV saved as `.txt`), or standard input whatever its first bytes suggest.
- CLI: `--format tsv` (and `-o out.tsv`) writes tab-separated text.

### Changed
- SQL: SELECT may list GROUP BY columns in any order, or leave them out (`SELECT COUNT(*) FROM dataset GROUP BY carrier`).
- CLI: with `--filter`, the table's `#` column shows each row's number in the file, not its place among the matches. With `--sort` or `--sql` it still counts the result.

### Fixed
- The arrow keys, Page Up/Down, Home and End scroll the selected cell into view.
- Text wider than its column ends in "…" instead of being cut off; numbers keep their first digits instead of losing them to the left edge.
- CLI: a null cell in the table shows as `∅` (`NULL` with `--ascii`), so it can't be mistaken for the text "null".
- CLI: the table stays aligned with emoji that have a skin tone, emoji made of several (👨‍👩‍👧), flags and accents typed as separate marks, and never cuts them in half.

## [0.4.0] - 2026-11-14

This release turns the command-line tool into a full companion to the app: it streams, converts, sorts, queries and profiles files in scripts and pipelines. **The program is renamed from `cli` to `pavi-cli`**; scripts that call it need the new name. Run `pavi-cli --help` for every option.

### Added
- CLI: `--format csv`, `jsonl`, `parquet` or `arrow` writes the rows, and only the rows, to standard output, so the CLI works in pipelines. These formats stream every row unless `--head` is given; the table stays at most 1,000 rows.
- CLI: `-o`/`--output PATH` writes to a file instead of standard output, in the format its extension names (`.csv`, `.jsonl`, `.json`, `.parquet`, `.arrow`, `.feather`) unless `--format` is given. The file appears only once it is complete, so converting is `pavi-cli in.csv -o out.parquet`. The CLI refuses to overwrite the file it is reading.
- CLI: `-` reads standard input (Parquet, Arrow, JSON or CSV, told apart by their first bytes), e.g. `curl … | pavi-cli - --count`.
- CLI: `--sql "SELECT …"` runs the app's SQL (WHERE, ORDER BY, LIMIT, COUNT/SUM/AVG/MIN/MAX with GROUP BY, joins and subqueries) and outputs the result in any format or to a file. The file is the table `dataset`, or its own name (`flights`); `--table [NAME=]PATH` adds other files to join, named as the app names its tabs.
- CLI: `--sort "DEP_DELAY:desc,FL_DATE"` sorts by up to 8 columns, with `--filter`, `--offset`, `--head` and every format. Sorts larger than memory spill to temporary files, as in the app.
- CLI: `--profile` profiles every column (or `--columns`, up to 256) in one scan, as the app's Profile window does: rows, nulls, distinct values, min, max, mean and the most frequent value, in any format. With `--filter`, only matching rows are profiled.
- CLI: `--schema` prints each column's index, name, type and nullability, and `--stats` prints the row-group statistics (rows, nulls, min, max, distinct count) from the file footer without reading any data. Both work with `--columns` and every `--format`.
- CLI: `--columns` takes column names as well as numbers, `--offset N` skips rows (or matching rows with `--filter`), `--count` prints only the number of (matching) rows, and `--quiet` leaves out the summary above the table.
- CLI: a progress line on the terminal ("Counting: 13,064,960 of 1,000,000,000 rows (1%)") while opening, scanning, sorting, counting or profiling takes more than a second. It goes to standard error, is erased when the output appears, and never shows in pipes or logs; `--no-progress` turns it off.
- CLI: `--ascii` draws tables with `+ - |` for consoles and code pages that can't show box-drawing characters.
- CLI: `--help` describes every option and the exit codes, and `--version` prints the version.

### Changed
- The command-line program is now `pavi-cli` (`pavi-cli.exe` in the release zip) instead of `cli`.
- A number in a filter is a column's name first: `2023 > 5` now means the column named `2023` if there is one, and the column at position 2023 only if there isn't (see Fixed).
- The table's `#` column counts from `--offset`, so it shows row numbers in the file (or match numbers with `--filter`).
- The CLI summary shows column types as `Int64` or `Timestamp(µs, "UTC")` instead of Rust's debug form.

### Fixed
- Filters and SQL `WHERE` on a column whose name is a number (such as `2023`) use that column. A bare number in a filter was always read as a column position, so such a column couldn't be filtered and SQL could read the wrong column.

## [0.3.0] - 2026-11-12

### Added
- Filters can combine tests with `AND`, `OR` and brackets, in the filter box and in SQL `WHERE`.
- New filter tests: `IN (…)`, `BETWEEN … AND …`, `LIKE` with `%` and `_`, `IS NULL`, and their `NOT` forms. The filter box also accepts `=` and `<>`.
- Cell menu: "Add to filter" narrows the filter already applied instead of replacing it, and a null cell can be filtered to or away from nulls.
- Find in the loaded rows (Ctrl+Shift+F): Enter or F3 moves to the next match, Shift+Enter or Shift+F3 to the previous one.
- Pin columns: right-click a header and choose "Pin columns up to here". Pinned columns and the row numbers stay in place when the grid scrolls sideways. The pin is saved with the column layout.
- The Inspector has a Row section listing every shown column of the selected row; click a line to select that cell.
- Decimal and time-of-day columns can be filtered (`price > 12.50`, `at < 08:30:00`), sorted, grouped, profiled and charted, and used in MIN/MAX. Decimals also work with SUM and AVG.
- A list, struct or map cell opens as a tree in the Inspector.
- Sort by several columns: right-click a header and choose "Then by", or write `ORDER BY a DESC, b` in SQL.
- The SQL editor highlights keywords, strings, numbers and column names, and completes column names and keywords as you type (Tab or Enter takes a suggestion).
- Save SQL queries under a name from the new Saved menu, and load or delete them later. They are kept with the session.
- SQL `GROUP BY` takes several columns, e.g. `SELECT carrier, origin, COUNT(*) FROM dataset GROUP BY carrier, origin`.
- Open a folder (Ctrl+Shift+O, the file menu, or drop it on the window) to read every Parquet file in it as one table. Folders named `key=value`, as Spark, DuckDB, Polars and pyarrow write them, become columns, and filters on them skip the other folders' files. The CLI opens folders too.
- Open CSV, TSV, JSON (one object per line, or an array) and Arrow/Feather files. Column types are guessed from the first 10,000 records; the file is read into a temporary Parquet file while it opens, with progress in the status bar, so filters, sorts, SQL and charts work on it as on Parquet.
- Export to JSON Lines and Arrow, besides CSV and Parquet.
- SQL can join open tabs and use subqueries: every tab is a table named after its file (`dataset` is still the tab you are in), e.g. `SELECT f.ORIGIN, a.name FROM dataset f JOIN airports a ON f.ORIGIN = a.code`. `INNER` and `LEFT` joins on equal columns, `FROM (SELECT …) AS t`, `WHERE x [NOT] IN (SELECT …)` and `WHERE x > (SELECT AVG(…) …)` work. One side of a join, after its filters, must fit in memory (1,000,000 rows).
- Open remote files by URL: `https://…`, `s3://bucket/key`, `gs://bucket/key` or `az://account/container/blob`, in the file menu's path box or on the command line. Parquet files are read in place with range requests, so only the parts you look at are downloaded. Credentials come from the usual environment variables (`AWS_ACCESS_KEY_ID`, `~/.aws/credentials`, `GOOGLE_OAUTH_ACCESS_TOKEN`, `AZURE_STORAGE_SAS_TOKEN`); pre-signed URLs work as they are.
- Tabs: each file or folder opens in its own tab with its own filter, sort, SQL and layout. Ctrl+T opens a tab, Ctrl+W closes one, Ctrl+Tab moves between them. The tabs open when PAVI closes are reopened next time.
- Charts can draw up to six Y columns at once, each in its own colour with a legend. Axes have round ticks, names, shortened numbers (12k, 3.4M) and date or time labels.
- Save a chart as PNG (as on screen) or SVG (960 × 540) from the Charts window.
- Profile all columns at once: the Inspector's Schema section has "Profile all columns", which shows nulls, distinct values, min, max and mean of every column in one scan.
- Compare two open tabs (file menu ▸ Compare with another tab): see the columns only one has or with another type, and list the rows whose key is only in one tab, or in both.
- A light theme: file menu ▸ Theme ▸ Light, or System to follow the operating system's setting, also when it changes while PAVI runs. The choice is kept with the session.
- macOS and Linux: PAVI uses a system font (Arial on macOS, Noto Sans or DejaVu Sans on Linux) and keeps the session in the platform's own folder (`~/Library/Application Support/PAVI`, or `$XDG_STATE_HOME/pavi`, by default `~/.local/state/pavi`) instead of the temp folder. On macOS the window keeps the system title bar, so it can be resized.

### Changed
- Line charts join their points from left to right instead of in the order the rows came in.
- Sorting sorts the whole file instead of showing only the first 100,000 rows. A sort too large for memory writes temporary files (up to 32 GB) and may take a while.
- Copying cells copies their full values instead of the first 256 characters, quotes values that contain a tab, line break or quote, and allows up to 16 MB instead of 64 KB.
- In the filter box, quote a value that contains `AND`, `OR`, a comma or brackets, e.g. `title == "war and peace"`. Unquoted, `and` / `or` now join two tests.
- Opening a file while another is shown opens it in a new tab instead of replacing it. Dropping several files opens each of them.
- Filtering, sorting and aggregating are faster on files and folders with many small row groups: consecutive row groups of a file are read together instead of one at a time.

### Fixed
- The window can be resized by dragging its edges and corners.
- Files with a list, struct or map column now show row-group statistics for their other columns, and filters on those columns skip row groups again.
- CLI: piping the output into a command that stops reading early (`cli file.parquet | head`) no longer crashes.
- CLI: an invalid `--filter` is reported before anything is printed.
- CLI: the preview table stays aligned with long column names, Chinese/Japanese/Korean text and emoji, and values with line breaks or tabs (shown as `\n` and `\t`). Numbers are right-aligned, and "1 rows" now reads "1 row".

## [0.2.0] - 2026-11-10

### Added
- Drop a Parquet file on the window to open it.
- Ctrl+G jumps to the "Go to row" box.
- Sort menu in the top bar.
- A running filter, sort or SQL query shows how much of the file it has scanned, in the status bar and in the grid.
- Right-click a cell to filter to its value, exclude its value, or copy the cell or row.
- Right-click a column header to sort ascending or descending, profile the column, fit its width, hide it or copy its name.

### Changed
- Redesigned interface: one top bar (file menu, Grid / SQL switch, always-visible filter box, Sort, Columns and Export menus), a denser grid with striped 24 px rows, right-aligned numbers and colored type labels, a collapsible Inspector, and a status bar that shows the file's row, column and row-group counts.
- The path box and recent files moved into the file menu; jump-to-row moved to the status bar; column layout moved to the Columns menu; query history moved to the SQL workspace. The separate dataset bar and "Dataset tools" window are gone.
- The start screen offers Browse and the most recent files.
- Text uses Segoe UI on Windows.
- The Charts window uses the same controls as the rest of the app: switches for the source and chart type, and a column picker next to each column name.
- Clicking a column header selects the column and shows it in the Inspector instead of starting a sort.
- Sorting a large file no longer fails with a budget error: it shows the first 100,000 rows in sort order and says so.
- The status bar shows a spinner while a filter or sort is scanning.
- On narrow windows the Sort, Columns and Export buttons show only their icons, leaving room for the filter box.
- Upgraded Apache Arrow and Parquet to 60.1.0. Files with a corrupt embedded Arrow schema still open, using the Parquet schema.
- Release builds no longer open a console window next to the app.

### Fixed
- A filter on a 32-bit float column now matches the value the grid shows, e.g. `DEP_TIME == 8.916667`.
- A file opened once by a relative path and once by its full path is listed once under recent files.
- A malformed Parquet file shows a "malformed Parquet data" error instead of crashing the CLI or a worker thread.
- A crafted Parquet footer can no longer keep a file open busy for seconds to hours; such files are rejected immediately.
- A crafted Parquet file can no longer make PAVI try to allocate gigabytes (and close) through an oversized dictionary page or schema; it shows an error instead.

## [0.1.0] - 2026-11-08

First tracked version.

### Added
- Native Windows explorer for Parquet files: virtualized grid that reaches every row of files with billions of rows, column resizing, hiding and reordering, frozen headers, and cell selection with copy.
- Filters, a SQL subset (`SELECT … WHERE … ORDER BY … LIMIT`, `COUNT/SUM/AVG/MIN/MAX` with `GROUP BY`), click-to-sort, and query history.
- Charts, column profiling, and an Inspector with schema, file properties and row-group statistics.
- Streaming CSV and Parquet export, session restore and recent files.
- `cli` preview tool and `pavi-bench` benchmark.

### Changed
- Filtered results resume from a cursor, and `ORDER BY … LIMIT n` keeps only the top rows, so both work on files of any size.
- Long scans stop within one batch when cancelled; off-screen page reads are cancelled.
- One shared value formatter and one set of type rules across grid, CLI, CSV, profiling, sort, aggregates and statistics.

### Fixed
- Unsigned statistics, exact integer filters, the opened path, and window selection.

### Security
- Updated zstd to fix advisories reachable from crafted Parquet files; dependency checks with `cargo deny`.
- Worker threads survive decoder panics; inputs are fuzzed.

[Unreleased]: https://github.com/elshanhsynv/pavi/compare/v0.9.6...HEAD
[0.9.6]: https://github.com/elshanhsynv/pavi/compare/v0.9.5...v0.9.6
[0.9.5]: https://github.com/elshanhsynv/pavi/compare/v0.9.0...v0.9.5
[0.9.0]: https://github.com/elshanhsynv/pavi/compare/v0.8.1...v0.9.0
[0.8.1]: https://github.com/elshanhsynv/pavi/compare/v0.8.0...v0.8.1
[0.8.0]: https://github.com/elshanhsynv/pavi/compare/v0.7.1...v0.8.0
[0.7.1]: https://github.com/elshanhsynv/pavi/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/elshanhsynv/pavi/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/elshanhsynv/pavi/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/elshanhsynv/pavi/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/elshanhsynv/pavi/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/elshanhsynv/pavi/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/elshanhsynv/pavi/releases/tag/v0.2.0
[0.1.0]: https://github.com/elshanhsynv/pavi/releases/tag/v0.1.0
