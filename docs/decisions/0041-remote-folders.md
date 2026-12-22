# 0041. A remote folder is listed once and read like a local one

- Status: accepted
- Date: 2026-12-22
- Amends: [0008](0008-remote-files.md) (one object was one dataset), [0038](0038-delta-tables.md) (remote tables weren't covered)

## Context
Datasets of many files, and most Delta tables, live in object storage. A store has no folders, only objects whose names hold slashes, and a request to it takes tens to hundreds of milliseconds where a local file takes microseconds.

## Decision
- **What is a folder.** An `s3://`, `gs://` or `az://` URL that ends with `/`, or names only a bucket or container. Any other is looked for as an object first; if there is none, or it is empty (Azure stores a folder as an empty object), PAVI lists what is below it. An `https://` URL is always one file: the web has no listing.
- **One flat listing.** `remote::folder::list` asks for every object below the folder, whatever its depth, 1,000 at a time. S3, stores that speak its protocol and Google Cloud Storage take the same request (`ListObjectsV2`), Azure its own. The answers are XML of a fixed shape, so the few elements needed are picked out by hand rather than with a new dependency.
- **The same rules as a local folder.** The names go through the same limits, order, skipped names, partitions and refusals (`dataset::list_remote`), and a Delta table is read through its log, checkpoints and deletion vectors by the same code (`delta`), which only lists and opens differently.
- **Footers sixteen at a time.** Sizes come from the listing, so each file takes one request: its last 64 KB, which nearly always hold the footer, or a second one for a longer footer. Sixteen threads make them, inside the open's cancellation.
- **One cache for the folder.** The 256 MB of cached ranges are shared by its files; per file they could have added up to 4,096 times that.
- **Regions remembered.** The region S3 gives for a bucket in another one than configured is kept while PAVI runs, instead of asking again for each file.

## Consequences
- Credentials need permission to list (`s3:ListBucket`, the `l` permission of a SAS token), besides reading.
- Opening takes a few requests to look for a Delta log in the folder and those above it, one per 1,000 objects, and one per file.
- A folder is as it was when it opened: remote changes aren't noticed (ADR 0018). Reload lists it again.
- A server that ignores range requests can't serve a folder; downloading every file isn't tried.
- Folders of CSV or JSON files aren't read, as for local ones.
