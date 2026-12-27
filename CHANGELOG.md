# Changelog

All notable changes to this project are documented here. Format loosely
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions
follow `shard.yml`'s own `version:` field (synced via `make version`, then
tagged via `make tag`).

## [Unreleased]

## [0.4.2] - 2026-12-27

### Fixed

- SQLite: a path containing `#`, `?`, `+` or `%` opened another file: `c#1.db` and
  `c#2.db` both opened `c` and shared their documents, `a+b.db` opened `a b.db`.
  The file now has exactly the given name.

  **If you use such a path**, opening it raises an error that names the old file,
  as long as only that one exists. Nothing is moved or deleted. Rename the old file
  while no program uses it. If several paths shared it, copy it for each of them;
  every copy then holds the documents of all.

## [0.4.1] - 2026-12-27

### Fixed

- `sync` returned `ok? == true` when the pull failed but the push succeeded. It
  now returns the failed session.
- `get_attachment` over HTTP returned altered bytes if the content type named a
  charset other than UTF-8.
- Design documents could not be read over HTTP, as CouchDB answers the encoded
  slash in `_design%2Fname` with a redirect.
- `get_local` and `put_local` over HTTP did not encode the document ID.
- `find` and `query` treated different integers above 2^53 as equal.
- `$mod` matched fractions, and it and `_sum` raised `OverflowError` for large
  numbers.
- `put` with an `on_conflict` hook raised `NotFound` instead of `Conflict` if the
  document had been deleted.

## [0.4.0] - 2026-12-25

SQLite files written by v0.3 are upgraded when opened. This is one-way: v0.3
must not write to an upgraded file. Checkpoint IDs changed, so the first
replication after the upgrade scans all changes once.

### Changed

- The winning revision is chosen by CouchDB's rule instead of by arrival order,
  and conflicting revisions are kept. Any leaf can be updated or removed by `rev`.
- `changes` returns each document once and lists all leaf revisions.
- `bulk_get` returns `_revisions`.
- Replication ends with `ok? == false` when documents could not be transferred.
- Runs with a `filter` proc are only resumable with the new `filter_id` argument.
- A `put` without `_attachments` drops the attachments, as in CouchDB.
- `LocalReplica` stores checkpoints on both sides, and `close` waits for a sync
  run in progress.
- HTTP requests have a connect (10 s) and read (60 s) timeout, configurable on
  `Adapter::HTTP`.

### Fixed

- `all_docs`, `find` and `query` returned deleted documents.
- Replicated updates and deletes lacked their revision history, so CouchDB
  stored them as conflicts and kept deleted documents alive.
- Replication skipped documents after a failed write, after a filtered run, and
  when a local database was recreated or shared its file name with another one.
- Replication with CouchDB 3.x restarted from the beginning every time.
- Deleted documents could not be recreated, and `put` ignored `_deleted`.
- Using the database inside a `changes_feed` block raised `DB::PoolTimeout`.
- `LocalReplica` kept polling after `close`, did not retry failed runs until the
  next change, and ignored `bearer_token=`, `tls=` and the interceptors.
- Upstream mode wrote `bulk_docs` and attachments to the local database only and
  did not call the conflict hooks.
- `docs_written` was 0 when replicating to CouchDB.
- `$elemMatch` never matched scalar array elements.
- `startkey` and `endkey` containing quotes produced invalid requests over HTTP.
- `put` replaced inline attachment data in the caller's document.
- Multi-statement SQLite writes were not atomic; HTTP connections were not closed.

## [0.3.2] - 2026-10-11

- Upgraded to ameba 1.7.0 and standardized the CI pipeline (split lint/test
  jobs, pinned Crystal version, shards cache, kept the macOS and e2e jobs
  gated behind the lint job).
- ameba 1.7.0 no longer ships a `postinstall` build step for its bundled
  `shards install`, so `lib/ameba/bin/ameba` is now compiled explicitly from
  `lib/ameba/src/cli.cr` in both `make lint`/`make fix` and CI.
- Fixed `Adapter::SQLite#bulk_get` to inline attachment bytes (instead of
  returning a bare `stub: true` entry) when this adapter is used as a
  replication source, matching what `Adapter::HTTP#bulk_get` already did.
  Without this, replicating a document with an attachment from a local
  SQLite database to a target that had never seen that attachment's bytes
  (e.g. a real CouchDB server) failed with `412 missing_stub`; replicating
  to another SQLite database silently dropped the attachment data. See
  [#5](https://github.com/threez/couchdb.cr/issues/5). Covered by a new
  spec in `spec/replication_spec.cr`.
