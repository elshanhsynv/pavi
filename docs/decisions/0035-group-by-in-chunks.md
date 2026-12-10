# 0035. Aggregate in chunks on all workers

- Status: accepted
- Date: 2026-12-10

## Context
An aggregate read every row on one worker, converting each value and updating its group's accumulators row by row (`read_aggregated`). On the reference laptop (i5-11400H, 12 logical cores) a GROUP BY of a billion rows took about a minute at exactly one core. The Summarize dialog, "Whole file" charts and the column Filter… value list run these queries. ADR 0012 and #119 already count a filter's matches in chunks of row groups on all workers but two.

## Decision
- **Chunks of row groups:** an aggregate over more than one chunk (`ParquetSource::row_group_chunks`: about an eighth of each worker's share of the rows, 1M–64M rows) is read the way a count is. `ChunkedRead` in `pavi_query::execution` keeps all workers but two reading chunks (`submit_aggregated_in`). Each chunk is a `PartialAggregate`: the groups of its rows, under the group budget.
- **Merge in file order:** parts are merged as they finish (`PartialAggregate::merge`), in file order. A group both parts have is merged; a new one goes after the others. Groups therefore come in the order of their first rows, as from one pass. The group and byte budgets apply to the merged result as to one pass.
- **Bounded holding:** a chunk is only started within `parallel` chunks of the next to merge. So the parts held (running, finished early, and the merged one) are at most `parallel + 1` group budgets: 11 × 8 MB with ten workers.
- **Exact merges:**
  - counts, integer and decimal sums: added (overflow checked);
  - MIN, MAX: compared;
  - COUNT(DISTINCT) sets: unioned;
  - AVG: sums and counts added;
  - standard deviations and variances: Chan, Golub and LeVeque's pairwise formula over Welford's sums.
- **Still one task:** MEDIAN and the quantiles keep every value, which chunks would hold several times over; small files make one chunk; and `COUNT(*)` alone comes from the footer.

## Consequences
- **Speed:** a GROUP BY of a billion rows takes about 13 s instead of about 60 s (4.5×); on 5M rows about 0.2 s instead of 0.45–0.6 s.
- **Float sums and averages** can differ from one pass in the last digits (about 1 part in 10^14), because the numbers are added in another order. They are the same on every run of the same file.
- **Other work:** two workers stay free for the grid's pages. A long aggregate keeps the others busy, like a filter's count. Unlike the grid's count, it does not drop to half the workers while the user scrolls.
- **Memory:** up to 11 group budgets (88 MB) instead of one (8 MB), and only for queries whose groups fill the budget.
