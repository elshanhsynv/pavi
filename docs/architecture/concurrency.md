# Frame loop, concurrency and dependencies

> Part of the [architecture docs](../ARCHITECTURE.md). `file:line` references can drift; search for the symbol name if a line doesn't match.

## What `update()` does every frame (`app.rs:1780-1831`)

1. Apply theme once; `handle_global_shortcuts` (may open a blocking rfd dialog on Ctrl+O).
2. Poll: `poll_open`, `SourcePages::poll` (iterates all pending page tasks), `poll_filtered` (drains available batches), `poll_chart`, `poll_profile`, `poll_export`, `poll_file_watch` (picks up the change check and sends the next when due, ADR 0018). All are `try_recv` — no blocking waits.
3. Draw top bar, dialogs, status bar, inspector, then the central Grid, SQL or Chart workspace.
4. `PaviApp::repaint_delay`: a file opening or grid pages loading → `request_repaint_after(16 ms)`; other background work (a scan, a profile, a chart, an export, a find) → 33 ms (`widgets::BUSY_REPAINT`, also what a spinner asks for); only a match count → 250 ms; otherwise, while a file is open, wake for its next change check (≤ 2 s, or 100 ms while one is in flight).

**Per-frame allocations worth knowing:** `column_names.clone()` and a fresh `Vec<Header>` (with `type_label` strings and `source.schema()` `Arc` clones per column) in the grid (`ui/grid.rs:72-102`); `display_columns.clone()` for filtered grids (`ui/grid.rs:211`); one `String` per visible cell from `format_cell_with_limit` (≤256 chars) plus `on_hover_text(text)` per cell. With ~40 visible rows × ~15 columns this is a few hundred small strings per frame — fine, but formatting is not cached between frames. No large data is cloned per frame (`RecordBatch` clones are `Arc` bumps).

**Cached between frames:** decoded pages/batches, metadata, column layout, chart/profile models, status strings.

## Background work and cancellation

| Work | Thread | Cancel mechanism | Effective? |
|---|---|---|---|
| Open, page, window, filtered read, sort, aggregate | `pavi-page-N` pool (N = CPU count) | `CancellationToken` and the runtime's shutdown flag, combined into a `stop` check (`scheduler.rs::execute`). Checked before and after every read. Filtered/sorted/aggregated scans call the runtime's `checkpoint(scanned_rows)` before each 4,096-row batch: it stores the scan position in the task's `ScanProgress` (an `Arc<AtomicU64>`, written by the worker and read by the UI with relaxed ordering; it is a display value and guards nothing) and returns the `stop` check. A stopped scan returns `parquet_reader::Cancelled`, reported as `PageOutcome::Cancelled` | Yes; a running scan stops within one batch (sub-millisecond on the sample files) |
| A filter's match count (ADR 0012) | `pavi-page-N` pool: chunks of row groups on all workers but two at once (`COUNT_FREE_WORKERS`), or half of them while the user interacts (`COUNT_INTERACTIVE_SHARE`), the next submitted as one finishes | the `stop` check before each batch; every chunk's task is cancelled with the result, and the rest are never submitted | Yes |
| An aggregate in chunks: SQL `COUNT(*)` with a filter, and other aggregates over more than a million rows (ADR 0035) | `pavi-page-N` pool: chunks of row groups on all workers but two at once (`execution::CHUNK_FREE_WORKERS`), the next submitted as one finishes; an aggregate's chunk only within `parallel` of the next to merge | the `stop` check before each batch; `QueryExecution::cancel` cancels every running chunk, and the rest are never submitted | Yes |
| Whole-file find (ADR 0022) | `pavi-page-N` pool, one per tab | the `stop` check between 16,384-row windows; cancelled by a new query, closing the find bar or leaving the file | Yes |
| Change check (ADR 0018) | `pavi-page-N` pool, one at a time for the open tab | the `stop` check between files and folders | Yes; it is a few `stat` calls |
| Export | `pavi-export` (one per export) | token checked between batches | Yes, at batch granularity |
| Profile | `pavi-profile` | token checked between polls; cancels its query's pool task | Yes, at batch granularity |
| Left-over temp folders (ADR 0017) | `pavi-cleanup` (one, at app and CLI start) | none needed: it removes only folders whose `.pavi-lock` it can lock, so never one in use; the CLI joins it after its output | — |
| Panics in a read or open | worker thread | `guarded` (`catch_unwind`) turns the panic into `ReadFailed` / `OpenFailed` | Yes; the worker survives and the pool keeps its size |
| Stale results | — | `GenerationId` per grid / chart / profile / export | Yes; late responses are dropped |

Opening a new file cancels all of the above (`app.rs:643-660`). If the user acts while loading, the newest action bumps the generation and results from older actions are ignored; replaced filter/SQL/sort/chart queries are cancelled, so their scans stop within a batch. All consumers share the one pool; grid page reads, filters, charts, profiling and export all queue on the same workers.

**Shutdown:** `Runtime` is dropped with `PaviApp`; `Drop` → `shutdown()` sets the shutdown flag, closes the queue and joins the workers. Running scans see the flag before their next batch, so closing the window doesn't wait for them to finish. Export/profile threads are detached.

## Shared state

- `ParquetSource.cache: Mutex<PageCache>` — locked only around `get`/`insert`, never across decoding or UI rendering. Two workers can decode the same missing page concurrently (no in-flight dedupe); harmless.
- `Runtime.submissions: Arc<Mutex<Option<SyncSender>>>` — locked briefly to clone the sender.
- A query's `Arc<Mutex<ScanCursor>>` (and a spilled sort's `Arc<Mutex<SortMerge>>`) — held by the one worker running that query's read, across its decoding; a query has at most one read in flight, so no one else waits on it. A cancelled read leaves the cursor where it stopped.
- Worker receiver `Arc<Mutex<Receiver>>` — the standard shared-receiver pattern; a worker holds the lock while blocked in `recv()`, which serializes dequeueing but not execution.
- Atomics: task ID counter, shutdown flag, cancellation flags.
- No `RwLock`, no locks touched by the UI thread except via `ParquetSource::cache_stats` (Inspector). No lock is held across rendering.

## Query preparation

A query that joins tables or uses subqueries (ADR 0009) is prepared on its own thread, `pavi-query-prep`, like export and profiling. It drives subqueries through `QueryEngine` (whose reads run on the worker pool) and reads join inputs directly with `parquet_reader`. Because it is not a pool worker, a subquery waiting on the pool can't deadlock it. It checks a cancellation flag between batches and stores its progress in an atomic; `QueryExecution` polls its one-slot result channel each frame.

## Network reads

Remote reads (ADR 0008) are blocking HTTP requests made on the worker that runs the read, through one shared `ureq` agent (connection pool). The files of a remote folder open on up to 16 short-lived `pavi-open` threads (ADR 0041), which take over the worker's cancellation flags and end before the open goes on. The range cache of a `RemoteObject`, shared by the files of a folder, is behind a `Mutex` held only to look up or insert a range, never during a request. Cancellation is checked between batches as for local files, and also while a request is in flight (ADR 0015): the worker runs the task inside `parquet_reader::interruptible` with its cancellation and shutdown flags, each request runs on a short-lived `pavi-http` helper thread, and the worker stops waiting within `INTERRUPT_POLL` (50 ms) of a cancel. The abandoned request stops at its next 64 KB of body or at its own timeout.

## Tabs

Only the open tab is polled. A parked tab keeps its `OpenTask`, page tasks, `QueryExecution` and export/profile receivers; workers finish their reads and send into those one-slot channels, which never block because each holds one response. The results are picked up, and checked against the tab's own `GridState.generation`, when the tab is shown again. An export keeps writing while its tab is parked. Closing a tab cancels all of its work.

## Persistence

Custom JSON session at `session-v1.json` in the platform's folder (`session::session_dir`: `%LOCALAPPDATA%\PAVI` on Windows, `~/Library/Application Support/PAVI` on macOS, `$XDG_STATE_HOME/pavi` or `~/.local/state/pavi` elsewhere; the temp dir when none can be found), written atomically via `.tmp` + rename (`session.rs:213-229`). It stores recent files and folders, last file, the files and folders open in tabs (reopened at start), SQL input, query history, inspector/chart visibility, the interface zoom, per-schema grid layouts (order, hidden, widths, number formats) and each open tab's filter and sort (`tab_views`, restored once the tab's file has opened). It's also saved when a filter or sort is applied or cleared. It's saved synchronously on many actions (open, SQL run/finish, layout change, inspector toggle). eframe's own storage is unused: `App::save` is implemented but eframe only calls it with the `persistence` feature, which is off; window size/position are not persisted.


## Dependency graph

### Crate/component level

```mermaid
flowchart LR
    subgraph app["pavi (GUI)"]
        PA["PaviApp<br/>app.rs"]
        UIM["ui/* (impl PaviApp)"]
        EXP["ExportTask"]
        PROF["ProfileTask"]
        SES["SessionStore"]
    end
    subgraph query["pavi_query"]
        SQL["SqlAst"]
        LP["LogicalPlan"]
        PL["Planner/PhysicalPlan"]
        QE["QueryEngine/QueryExecution"]
    end
    subgraph runtime["pavi_runtime"]
        RTH["Runtime / RuntimeHandle"]
        TASK["PageTask / OpenTask"]
    end
    subgraph pq["parquet_reader"]
        PS["ParquetSource"]
        PC["PageCache"]
        VAL["value::format_cell"]
    end
    UIM --> PA
    PA --> SQL --> LP --> PL
    PA --> QE
    EXP --> QE
    PROF --> QE
    QE --> PL
    QE --> RTH
    PA --> RTH
    RTH --> TASK
    RTH --> PS
    PS --> PC
    PA --> VAL
    PA --> SES
```

### Abstraction boundaries

There are almost no traits. The boundaries are concrete types:
- `Arc<ParquetSource>` is the only "data source"; `LogicalPlan::Scan` hard-codes it (`logical.rs`); there is no data-source trait.
- `RuntimeHandle` (cloneable) is the boundary between query/app and threads.
- `QueryPoll` / `QueryExecution::poll_next_batch` is the boundary between event-loop consumers and the engine. Background loops (export, profiles, the CLI's `--sql`) call `wait_next_batch(timeout)` instead: it blocks on the runtime's response channel (`PageTask::recv_timeout`) until a batch arrives or the timeout passes, so they never sleep while a batch is ready. The UI thread only polls.
- The only trait is private: `export.rs::BatchSource` (one-batch vs query-backed input).

```mermaid
flowchart TB
    subgraph Consumers
        GRID["FilteredGrid (UI thread)"]
        CH["ChartState (UI thread)"]
        EXP["pavi-export thread"]
        PRO["pavi-profile thread"]
    end
    QX["QueryExecution::poll_next_batch()"]
    RH["RuntimeHandle::submit_*()"]
    POOL["pavi-page-0..N workers"]
    PS["ParquetSource (Arc, Mutex<PageCache>)"]
    PAGES["PaviApp::request_page (UI thread)"]
    GRID --> QX
    CH --> QX
    EXP --> QX
    PRO --> QX
    QX --> RH
    PAGES --> RH
    RH --> POOL --> PS
```
