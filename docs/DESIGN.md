# PAVI Design

How PAVI looks and behaves on screen. The code is the source of truth for values:
colors in `crates/app/src/ui/theme.rs`, spacing in `crates/app/src/ui/spacing.rs`,
icons and shared controls in `crates/app/src/ui/widgets.rs`. This file explains the rules for using them.

## Principles

1. **Data first.** The grid takes the space and runs edge to edge. Chrome is one 46 px header bar (GNOME's height), one 26 px status bar and the Inspector; it stays thin and quiet.
2. **Dense but readable.** Developer-tool density: 13 px text, 24 px rows, small gaps.
3. **Always responsive.** The UI never freezes on data work. Anything not ready shows a placeholder (`…` in a cell, a spinner or status text) and fills in when it arrives.
4. **Say what happened.** Errors and limits appear where the user acted (under the filter box, in the SQL workspace, in the grid) and in the status bar, in plain words with the limit that was hit and what to do next.
5. **GNOME's look, one accent.** PAVI follows GNOME's libadwaita style (ADR 0025): neutral grey surfaces, the GNOME blue accent, 6 px corners on controls and 12 px on windows and popups. The grid keeps its density; roomier GNOME spacing is for the chrome. Dark, blue and the GNOME style are the defaults; Light and System, the style (GNOME, Sepia, Ocean or High contrast, ADR 0032, which changes the grounds and text only), and the accent (GNOME's nine accent colours, and Oak, PAVI's accent before the GNOME look), are picked in the main menu (☰, ADR 0010, 0025) and saved in the session (`preferences.theme`, `preferences.preset`, `preferences.accent`; an unknown name reads as the default). Do not add per-widget colors or "light only" tweaks; extend `Palette`, which gives every colour a dark and a light value.
6. **One filled button per view.** `primary_button` marks the main action (Browse, Run, Draw chart); everything else is a flat `tool_button` or a menu.

## Color tokens (`ui/theme.rs`)

Each token is a field of `Palette` (`theme::DARK`, `theme::LIGHT`), read in UI code through a function of the same name. An accent changes only `accent`, `accent_fill`, `switch_on` and `selected`: `theme::DARK_ACCENTS` and `LIGHT_ACCENTS` hold one palette per accent, in the order of `Accent::ALL`, built at compile time from the base palettes (blue is the base), and `set_theme(ctx, light, accent)` picks one. A style (`Preset`) changes only the surfaces and their text: `theme::PALETTES` holds every style in dark and light in every accent (80 palettes), and `set_theme(ctx, light, accent, preset)` picks one. Every contrast test runs over all eighty. Chart series keep their colours whatever the accent. Examples: `theme::muted()`, `theme::chart_series()`. Both palettes are held to WCAG contrast by a test: 7:1 for body text, 4.5:1 for muted text, the accent, errors and type colours, and 3:1 for control outlines (`input_border()`), on every surface.

| Token | Use |
|---|---|
| `background()` | Deepest surface: text inputs, grid body (`extreme_bg_color`) |
| `stripe()` | Alternate grid rows |
| `panel()` | Bars, the Inspector sidebar, popups and windows; the Cell value box sunk into its card |
| `card()` | The Inspector's section cards (GNOME's boxed lists). Held to the same contrast as the other surfaces |
| `header()` | Grid header, resting control fill, the row of the selected cell |
| `hover()` | A control or header under the pointer |
| `raised()` | The chosen option of a `segmented` switch, raised on its `hover()` track |
| `window_button()`, `window_button_hover()` | The round window buttons' circles, at rest and under the pointer |
| `border()` | Panel, popup and window outlines, dividers |
| `window_edge()` | The 1 px line around PAVI's own window (`toolbar::window_edge`): a defined edge against any desktop, as GNOME's windows have. Not drawn when the window is maximized or full screen, or on macOS (system frame). At least 1.5:1 on `panel()` and `background()` |
| `input_border()` | Outlines of things to type into or click: text fields, buttons, checkboxes, dropdowns, `segmented` (egui's resting and open widget stroke). At least 3:1 on every surface |
| `grid_line()` | Lines between grid cells |
| `text()` | Primary text |
| `muted()` | Secondary text, labels, resting icons, `null` cells |
| `disabled()` | Disabled controls and text, `…` placeholders |
| `accent()` | Focus and selection outline, switched-on tools, the text cursor, SQL keywords, chart bars |
| `accent_fill()` | The accent as a fill: the primary button. Deeper than `accent()` so `on_accent()` text is 4.5:1 on it |
| `on_accent()` | Text and icons on an `accent_fill()` fill, and the knob of a `switch` |
| `switch_on()` | The track of a `switch` that is on (off uses `input_border()`). At least 3:1 on every surface |
| `selected()` | Selected cells, switched-on tools |
| `error()` | Errors, everywhere |
| `success()` | The idle status dot |
| `close_hover()` | The window close button under the pointer |
| `on_close_hover()` | The close icon on a `close_hover()` fill: light in both themes, at least 4.5:1 |
| `type_number()`, `type_temporal()`, `type_bool()` | Type labels in grid headers and the schema list, by type family (other types use `muted()`) |
| `chart_series()` (6), `chart_bar()`, `chart_grid()` | Chart series in order (the first Y column takes the first colour, also in the form's swatches and the legend): blue (`accent`), then GNOME's orange, teal, green, red (yellow in the dark theme, where red would join the orange under colour blindness) and purple. Each series differs from every other in lightness as well as hue, so a test holds every pair apart (ΔE ≥ 15) under protanopia, deuteranopia and tritanopia, each at 3.5:1 on the plot, and none pale (a series with CIELAB lightness of 65 or more has chroma of at least 30). Then histogram bars and grid lines behind the marks |
| `sql_keyword()`, `sql_function()`, `sql_string()`, `sql_number()`, `sql_muted()` | SQL editor highlighting; column names and `dataset` use `text()`, unknown names and comments `sql_muted()` so a typo stands out |

**Rule:** UI code uses these `theme::*` functions only. A new color is a new `Palette` field with a dark and a light value, a one-line comment saying what it is for, and a function to read it.

## Spacing and sizes

- Spacing uses the `Spacing` scale only: `None 0`, `Xs 2`, `Sm 4`, `Md 8`, `Lg 12` px. Use `Spacing::Md.px()`, `.margin()`, `.symmetric()`, `.vec()`; never a raw number for a gap or padding.
- Widget sizes are separate from spacing and live in `theme.rs`: header bar 46 px (`BAR_HEIGHT`) with 34 px buttons, switches and filter box (`HEADER_CONTROL_HEIGHT`; the bar sets `interact_size.y`, and `tool_button`, `menu` and `segmented` take the larger of it and `CONTROL_HEIGHT`), status bar 26 px (`STATUS_HEIGHT`), buttons, inputs and menu rows 26 px (`CONTROL_HEIGHT`), corner radius 6 px for controls, menu rows and selected cells (`RADIUS`) and 12 px for windows, popups and menus (`WINDOW_RADIUS`), Inspector section titles 28 px (`SECTION_ROW_HEIGHT`) and their "label  value" and list rows 20 px (`DETAIL_ROW_HEIGHT`), window buttons 44 px wide (`WINDOW_BUTTON_WIDTH`). A size used by one painted piece only is a named constant at the top of its file (for example `FACTS_WIDTH` and `JUMP_BOX_WIDTH` in `status.rs`, `TAB_ICON_SPACE` in `tabs.rs`); never a bare number in the drawing code. Grid rows are 24 px and the header row 28 px; the custom row scrollbar is 12 px; egui scrollbars are 10 px.
- The row-number gutter is as wide as the last row number needs (44 px minimum). Numeric columns are right-aligned so digits line up.
- The Inspector opens 280 px wide and can be dragged between 240 and 460 px.
- Column widths are 72–480 px (`MIN_COLUMN_WIDTH`, `MAX_COLUMN_WIDTH`) and start at 120 px (`INITIAL_COLUMN_WIDTH`), room for a name like DEP_DELAY and its type label in Inter. `ColumnLayout` holds them: dragging a column edge in the grid, the Columns menu, Fit width and Reset all set its width, and the grid draws what it holds (`column_table_id`).
- Window: 1448×900 default, 900×600 minimum, no OS decorations (the top bar is the drag area and draws minimize, maximize and close; a 1 px `window_edge()` line marks the window's edge while it isn't maximized or full screen). Strips `RESIZE_BORDER` (5 px) wide along the edges and corners resize the window (`window_resize_handles`), except when it is maximized. On macOS the window keeps the system title bar and border instead, and PAVI's window buttons and resize strips are left out (`native_window_frame`): winit can't start a resize there.

## Typography

| Font | Use |
|---|---|
| `theme::body()`, 13 px | Body, buttons, grid cells (`TextStyle::Body` / `Button`) |
| `theme::small()`, 11.5 px | Type labels, row numbers, status bar, captions, chart axis labels (`TextStyle::Small`) |
| `theme::strong(size)` | Semibold: column names and section titles at 12.5 px, chart titles and the primary button at 13 px, headings at 17 px (`TextStyle::Heading`) |
| Monospace, 12.5 px | SQL editors (`TextStyle::Monospace`) |

Fonts come from `theme.rs` only: use `TextStyle` or these three functions, never `FontId::proportional(n)` in UI code.

The text font is Inter (Regular and SemiBold), the face GNOME's own UI font is built on, built into the app (`theme::INTER_REGULAR`, `INTER_SEMIBOLD`; files and their SIL Open Font License in `crates/app/assets/fonts/`, the licence shipped as `licenses/Inter-OFL.txt` in every release) so text looks the same on every system (ADR 0025). Behind it, for the characters Inter lacks (Chinese, Japanese, Korean and other scripts), comes the system's UI font, read once before the first frame (`app::apply_theme`, called from `main`; the files to try are `theme::font_files`): Segoe UI and Segoe UI Semibold on Windows, Arial and Arial Bold on macOS, and on Linux the first of Noto Sans (Regular and SemiBold; Fedora's variable Noto Sans draws regular only) or DejaVu Sans (and Bold) that is installed. A font file that is missing or larger than 16 MB (`MAX_FONT_BYTES`) is skipped; then egui's built-in fonts.

## Components (`ui/widgets.rs`)

- `icon` / `Icon`: painted line icons in GNOME's symbolic style (no image assets): a 16 px box, 1.5 px lines (`ICON_STROKE`), 2.5 px corners on rectangles; shapes are written on a 14-unit grid and scaled by `ICON_SCALE`. Add a variant to `Icon` instead of using text glyphs or emoji. `logo` paints the PAVI mark.
- `tool_button`: flat button with an icon, a label or both, and a switched-on state.
- `primary_button`: the one filled button of a view.
- `menu`, `menu_item`, `menu_caption`, `close_menu`: a top-bar button with a popup below it, and its rows.
- `segmented`: a switch between a few options (Grid / SQL, the chart source and type, the theme), drawn as GNOME's toggle group: a `hover()` track with the chosen option raised in `raised()`.
- `window_button`, `divider`: top-bar pieces. Window buttons are GNOME's round ones: a 24 px circle (`WINDOW_BUTTON_CIRCLE`) in a 36 px wide slot (`WINDOW_BUTTON_WIDTH`), `window_button()` at rest and `window_button_hover()` under the pointer; close turns `close_hover()` with an `on_close_hover()` cross.
- `elided`: one line of text cut with "…" at a width (tool buttons, tabs).
- `section`, `detail`: collapsible Inspector sections and their "label  value" rows, drawn as GNOME's preferences groups: a heading row (chevron, semibold title, optional note), then the rows on a `card()` card with a 1px `border()` and `WINDOW_RADIUS` corners, 8 px in from the sidebar's edges and 12 px apart. A selected row is an inset `RADIUS` fill inside the card.
- `card`: the rounded card under an Inspector section, and under the settings of a dialog (Profile, Compare, Import options, Charts, Keyboard shortcuts). Dialogs put each group of settings on a card under a semibold heading, as GNOME's preferences dialogs do.
- `switch`: an on/off setting, as GNOME draws it: a 36 × 20 px pill track and a sliding knob. Use it for a setting that is on or off (Full value, Show types, 1,000 separators, Read every column as text); keep checkboxes for picking items from a list (the Columns menu's columns).
- `error`: error text in the one error color.
- `placeholder`: centered empty, loading and error states.

Reuse these before writing a new control. A new shared control goes in `widgets.rs`.

## Layout

- **Top bar** (`ui/toolbar.rs`), left to right: logo, file menu, Grid / SQL switch, filter box, View, Analyze, Export, Inspector toggle, main menu (☰), window buttons. Each control has one job, and each menu holds one kind of thing:
  - **File menu**: files only. Path box for a file or folder path or an `https`/`s3`/`gs`/`az` URL, Open file, Open folder, Open with import options, New tab, Reload from disk, Copy path, recent files and folders with Clear recent files.
  - **View** (`view_menu`): how this table is shown, in one popup of three pages picked by a segmented switch at its top (the page is remembered while the app runs): **Sort** (Back to file order, then the columns), **Columns** (show types, pin header, find, show/hide, reorder, width, fit, reset) and **Steps** (below). The button is drawn selected while the table is sorted, and its tooltip names the sort.
  - **Analyze** (`analyze_menu`): tools that make something new from the data: Summarize…, Chart…, Add a column…, Profile all columns, and Compare with another tab… when more than one tab is open.
  - **Export**: the result or the selected row as CSV, Parquet, JSON Lines, Arrow or Excel; copy cell/row.
  - **Main menu** (`main_menu`, `widgets::icon_menu`, no chevron): the app's own settings and help, apart from any file. Appearance: Theme (Dark / Light / System), Style, Accent, Zoom (− / 100% / +, also Ctrl+= / Ctrl+- / Ctrl+0, 50–200%, saved); Keyboard shortcuts (F1 or Ctrl+/: a window listing every shortcut, from `ui/shortcuts.rs`); Open log folder.

  Reload has no button of its own: it is in the file menu, on Ctrl+R and in the banner shown when the file changes on disk. An active filter is outlined in `accent()`. Below a window width of 1,100 px (`COMPACT_BAR_WIDTH`) View, Analyze and Export show only their icons, with the name in the tooltip, so the filter box keeps a usable width. A new command goes into the menu of its kind, not onto the bar.
- **Tab strip** (`ui/tabs.rs`): under the top bar once a second tab is open (`TAB_BAR_HEIGHT`, 32 px). One tab per file or folder, with a table or folder icon and the name cut at 220 px; the open tab has the `background()` fill of the grid and an `accent()` line on top. × (shown on the open tab and under the pointer) or a middle click closes a tab; + opens an empty one. Dragging a tab moves it (it takes the place of the tab under the pointer), as do Ctrl+Shift+PgUp / PgDn. The tooltip is the full path. When another tab is shown (Ctrl+Tab, a new tab), the strip scrolls it into view once; otherwise the strip stays where it was scrolled.
- **Grid** (`ui/grid.rs`): striped rows, pinned header with name, sort arrow and colored type label, row-number gutter. Above a filter, SQL or sort result a thin strip names the result, the rows held and its size ("rows 1–4,096 of 999,999,989"; "of at least 4,096 · counting, 7% of the file read" while a filter's matches are counted). A result larger than the rows held gets the whole-result scrollbar windowed files use; dragging it, scrolling up past the first row held, "Go to row", Home and End all jump in the result, with "Going to row N…" while the rows are read (ADR 0012). Text wider than its cell ends in "…" (numbers keep their first digits) and shows in full on hover. The row of the selected cell is tinted. When the grid scrolls sideways, the row numbers and any pinned columns are drawn again at the left edge, over the columns that slide under them, with a `border()` line at their right edge; pinned columns stop at 60% of the grid width (`MAX_PINNED_SHARE`).
- **Changed-on-disk bar** (`show_top_bar`, ADR 0018): under the tab strip once the open file or folder changed on disk. One line in `text()` on `panel()` naming what changed, and a primary Reload button that opens it again with its filter and sort. It stays until the file is reloaded; there is nothing to dismiss, because the old file can no longer be read.
- **Find bar** (`show_find_bar`): opens above the grid with Ctrl+Shift+F. Enter, F3 and the arrows look at the loaded rows first; on the file's own grid they then search the whole file in the background (ADR 0022), showing "Searching the whole file… 42%" and then where the match is ("Row 21, ARR_TIME") or "Not in the file". In a filter, sort or SQL result they look only at its loaded rows. "Show matching rows" applies `* contains <text>` on top of the filter in use. A muted line on the right says what is searched.
- **SQL workspace** (`ui/sql.rs`): editor, Run, Cancel, the History menu and the Saved menu above the result grid. The editor highlights keywords, functions, strings, numbers, table names and the open tabs' column names, and lists completions (columns, then table names, then keywords and functions) under the cursor while a word is typed. The line under it names the tables: `dataset` for this tab and every open tab by a name from its file: ↑/↓ choose, Tab takes the highlighted one, Enter takes one only after ↑/↓ (otherwise it starts a new line, since the list opens on almost every word), Esc closes the list and keeps the editor focused. A completed column name is quoted when it needs to be. The Saved menu saves the editor's query under a name (the same name replaces it), and loads or deletes saved ones; loading does not run the query, and deleting asks first. "Clear history…" asks first too. When loading a saved query or a history entry replaces other text in the editor, "Restore previous query" puts that text back, until the editor is changed. An error shows on its own line under the buttons, wrapped and selectable.
- **Inspector** (`ui/inspector.rs`): collapsible sections Cell (a list, struct or map value opens as a tree, first level expanded; "As text" shows it on one line), Row (every shown column of the selected row, one per line; click a line to select that cell), Column (with profile), File (Folder for a folder dataset, with its file count and partition columns; Size is all its files together. A CSV, JSON or Arrow file shows Format instead of Compression, with a note that it was read into a temporary Parquet file), Schema (with "Profile all columns", which opens the Profile window), Row groups, Page cache.
- **Status bar** (`ui/status.rs`): status dot or spinner, the share of the file a running filter, sort or SQL scan has read (e.g. `42%`), and message on the left (the activity word is left out when the message already starts with it); the selected cell ("Row 1,204 · ARR_TIME", the column name cut at 32 characters, plus "· 3 × 2 cells" for a range), row/column/row-group counts, compression and the "Go to row" box on the right. A "Go to row" number out of range says how many rows there are.
- **Floating windows.** Four, each opened on demand and closed with its ×:
  - **Import options** (`ui/import.rs`, ADR 0020): a "label  control" form for one file: Read as (by extension, CSV, JSON, Excel), Sheet (Excel only: a list of the workbook's sheets once it has been read, else a name box; "The first sheet" by default), Between fields (Guess, Comma, Semicolon, Tab, Pipe, Other + one character; CSV only), "The first line holds the column names" (CSV; "first row" for Excel), Encoding (Detect or one of four; not for Excel), "Read every column as text". Below, in `muted()` small text, how the file was last read and which columns were retyped. A primary Open button, "Guess everything" and Cancel. Opened from the file menu ("Open with import options…"), from the Inspector's File section of a CSV or JSON tab, and from the "could not be opened" screen of a file.
  - **Charts** (`ui/charts.rs`): a form of "label  control" rows. The "Whole file" source (the default, ADR 0026) shows Bar / Line, Group by, Dates by (for a date column: Day … Year, Exact), one "Show" row per measure (a menu of Count rows, Sum, Average, Minimum, Maximum, then "of" a column, with its colour swatch and a ×), "+ Add measure", and Bars (largest N, and a switch to add up the rest as Other, off unless every measure is a count or sum), under a caption saying whether the grid's filter applies. The other sources show (source and type switches, column names that can be typed or picked from the file's columns, one Y row per series with its colour swatch and a × to remove it, "+ Add series" up to six, title, limits), then Draw chart, the Save image menu (PNG as on screen, or a 960 × 540 SVG) and the plot. The plot has a title, a legend when there are several series, round axis ticks with names under and beside the axes, numbers shortened to k/M/G/T, and date or time labels on a date or time X axis. Lines, points and grouped bars use `chart_series()`; the screen and the SVG are drawn by the same code (`paint_chart` on a `Canvas`).
  - **Profile** (`ui/file_profile.rs`): one row per column (name, type, nulls with their share, distinct values, min, max, mean); "> 1,000" when a column has more distinct values than a whole-file profile counts. While it runs, a spinner, the share of rows read and Cancel; afterwards, Profile again.
  - **Compare** (`ui/compare.rs`): this tab against another open tab picked by its SQL table name; row and column counts of both; the columns only here, only there or with another type; then a "Match rows by" column (same name and type in both) and Only here / Only there / In both, which put the matching query in the SQL editor, run it and close the window.

## UI states every view must handle

| State | Pattern |
|---|---|
| No file | Centered prompt: drop files or folders, Open file (Parquet, CSV, JSON, Arrow), Open folder, or pick a recent one |
| Loading | Placeholders (`…`) plus a status bar message; no blocking spinners. A scan of the whole file, or reading a CSV, JSON or Arrow file into Parquet while it opens, shows how far it has got |
| Empty result | Say so ("No rows match") rather than an empty grid |
| Error | Red text in the area that failed, plus the status bar; the rest of the UI keeps working. A file or folder that failed to open offers another of the same kind as the primary button, the other kind beside it, and the recent ones |
| Limit reached | Name the limit and the way out (e.g. "add a LIMIT or a filter") |
| Disabled | `disabled()` color; `ToolbarAvailability` decides toolbar enablement |

## Interaction

- Keyboard: Ctrl+O open a file, Ctrl+Shift+O open a folder, Ctrl+T new tab, Ctrl+W close tab, Ctrl+Tab / Ctrl+Shift+Tab next / previous tab, Ctrl+R reload (keeps the filter and sort), Ctrl+F focus the filter box, Ctrl+Shift+F find in the file (Enter / F3 next, Shift+Enter / Shift+F3 previous, Esc closes), Ctrl+G focus "Go to row", Ctrl+I toggle the Inspector, Ctrl+1 / Ctrl+2 Grid / SQL, Ctrl+C copy selection, Ctrl+Z / Ctrl+Y (or Ctrl+Shift+Z) undo / redo a filter, sort or column change when no text box has focus, Ctrl+Enter run SQL, arrow keys, Page Up/Down (one screen of rows, less one), Home and End (+Shift) move/extend the cell selection and scroll it into view (in a result, Home and End are its first and last rows).
- Shortcuts match their modifiers exactly: Ctrl+Shift+W does not close a tab, Ctrl+Shift+R does not reload.
- Opening a file or folder uses the open tab when it is empty and a new tab otherwise; one that is already open is shown instead. Each dropped file or folder opens in its own tab. The tabs open when the app closed are reopened at start.
- A URL is shown everywhere (tab, file button, Inspector, status bar, errors) without its query string, which may carry a signature or token; "Copy path" copies it whole.
- Each tab keeps its own filter, sort, SQL text and result, scroll position, column layout and Inspector state; switching tabs does not re-run anything.
- A header click selects the column: it is underlined in `accent()` and the Inspector's Column section describes it. It never starts a scan.
- A header right-click opens a menu: Sort ascending / descending (by this column alone), Then by ascending / descending (once something is sorted: this column breaks its ties), Profile column, Count values (runs `SELECT col, COUNT(*) … GROUP BY col ORDER BY count DESC` in the SQL workspace), Number format (number columns: as stored or 0–4 decimals, and thousands separators; only what the grid shows changes, copy and export keep every digit; saved with the layout), Fit width, Hide column, Pin columns, Copy name. With several sort keys each sorted header shows its arrow and its position (1, 2, …).
- With two or more cells selected, the status bar adds "Sum … · Average … · n numbers" after the selection (tooltip: minimum, maximum, other cells), from loaded rows only (ADR 0029). A number column's menu has a section "Analyze, as a SQL query" (Share of total, Running total, Change from previous row, Rank, largest first); the two that need an order are disabled, with a tooltip, until the grid is sorted or the file has a date column.
- The **Steps** page of the top bar's View menu: Undo and Redo buttons (tooltips name the step, e.g. "Undo the sort (Ctrl+Z)"), then "Applied to this view": one row per step (each filter part, the sort, hidden columns, moved columns, pinned columns, number formats) with a × on the right, and "Remove all steps" when there are several; a caption when there are none or a SQL result is shown. Then "Saved views": a name box with a Save button, and saved views as menu items with their step count as a hint, the steps as a tooltip, and a × that asks before deleting (ADR 0031).
- "Add a column…" in the top bar's Analyze menu opens **Add a column** (also "Add a column with a formula…" in a column's menu, which starts the formula with that column): a caption on the rows shown, a card with Name, a code-font Formula box (3 rows), Columns and Functions menus that insert at the cursor (functions grouped Text, Numbers, Dates, Logic, each with a tooltip), and a line under the box saying "Gives numbers" in the success color or what is wrong as an error; then a caption on quoting, and the primary Add column button (disabled until the formula checks; Ctrl+Enter in the box does the same) with a caption that it runs as SQL (ADR 0030). While the grid shows a result the dialog added, the first caption says the formula can use the columns added before (they are in the Columns menu too), with a "Start from the file" button beside it.
- "Summarize…" in the top bar's Analyze menu opens **Summarize** (also "Summarize by this column" in a column's menu): a dialog of cards: Rows by (up to three column pickers, each with a "by month" menu for dates and a ×, then "+ Group by another column"), a switch "Spread a column's values across" with its column, a caption on the 20 columns and Other, and a "Add a Total column" switch, then Show (the chart's measure rows, one with a pivot), then the primary Summarize button and a caption that it runs as SQL.
- A column header's menu has Filter… (comparable columns), which opens a dialog titled "Filter column": a card with a search box, All / None and the column's values with their rows (a checkbox each, most rows first, "(empty)" for nulls, a count of those ticked), and a card with the column's condition (From / to boxes for numbers; Between, Today, Last 7 days, Last 30 days, This month, This year for dates, then From / to; Contains / Starts with / Ends with / Is and a text box for text), then Apply (the primary button) and Clear this column. While a filter is applied, a row of chips above the grid (funnel in `accent()`, then one rounded `hover()` chip per part of the filter with a ×, and Clear all) shows its parts, and each filtered column has a funnel after its name in the header. While a word is typed in the filter box, matching column names show in a popup under it; Tab takes the first.
- A cell right-click selects the cell and opens a menu: Filter to this value, Exclude this value, Copy cell, Copy row, Copy as (the selected cells as a Markdown table or a JSON array of objects, both keyed by column name, or their distinct values as a SQL `IN (…)` list; within the 16 MB clipboard limit). While a filter is applied it also offers "Add to filter: this value" and "Add to filter: not this value", which narrow that filter. A null cell filters to or away from nulls. When the cell cannot be filtered by (an unsupported type, an aggregate result) the filter rows are disabled and a caption says why.
- Sorting is always an explicit choice (the View menu's Sort page or the header menu), because it scans the whole file. It sorts every row; a large sort shows its scan progress and may take a while, because it writes temporary files. "Back to file order" on the Sort page clears it and keeps a filter. A SQL result is in the order its query gives, so there the menu says to run the query again instead.
- Every long action can be cancelled or replaced by starting a new one.

## Known design debt

Fix these when touching the file; do not copy them:

- None known. Add an entry here when a change leaves something that breaks the rules above.
