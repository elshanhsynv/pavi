# 0040. A Delta table's columns are found in each file when it opens

- Status: accepted
- Date: 2026-12-16
- Amends: [0038](0038-delta-tables.md) (tables with column mapping were refused)

## Context
With column mapping, a Delta table can rename or drop a column without rewriting its files. The files keep a physical name that never changes, often a random `col-…`, and the log says which column of the table it is. Fields inside structs, lists and maps are mapped too. Delta writers only rename or drop a column in a table that has it on.

## Decision
- **Resolved once, at open.** `delta::schema::TableColumns::view` finds each of the table's columns in each file: by physical name in `name` mode, by Parquet field ID in `id` mode, by the table's own name otherwise. Everything after that uses the table's names and column positions, so filters, SQL, sorting and exports don't know about the mapping, and footer statistics, page indexes and bloom filters still skip data.
- **Nested columns take the log's type.** A nested column is rebuilt after decoding (`delta::schema::Shape`): its fields get the table's names and order, and one the file lacks is null. This also covers tables without a mapping, whose files could not be read together once a field was added inside a struct. Other columns keep the type their files give them (ADR 0019).
- **Columns a file has but the table doesn't** are ones it dropped, so they aren't shown. Without a mapping they still are, as in other folders.
- **Partition values** are looked up by physical name, as the log stores them.
- **Folders inside a table.** Writers put files of a mapped table in folders with random names. Opening one is refused and names the table, as for `key=value` folders.
- **Only where the protocol says so.** The mode counts for reader version 2, and for version 3 with the `columnMapping` feature. Elsewhere it is ignored, as the protocol asks.
- **Refused, with the reason:** a mode PAVI doesn't know, a column without a physical name or ID, two columns stored in one place, a file without field IDs in `id` mode, and a nested column whose stored type can't become the log's.

## Consequences
- Tables with column mapping open with the names other Delta readers show.
- A renamed column keeps its values, and a new column that takes a dropped one's name doesn't show the old values.
- Nested columns of Delta tables cost one pass over their arrays' structure for each batch, and a copy of the values only where a type was widened.
- Still refused: files outside the table's folder (shallow clones) and features PAVI doesn't know.
