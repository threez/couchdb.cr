# couchdb.cr

A Crystal shard for CouchDB — local-first storage backed by SQLite3 that replicates to and from a remote CouchDB server. Inspired by PouchDB.

Queries are answered instantly from local SQLite storage. Replication syncs with a remote CouchDB instance in the background, making it well-suited for offline-capable applications.

## Features

- **Local-first**: all reads and writes go to a local SQLite3 database — no network required
- **CouchDB replication**: 7-step protocol with resumable checkpoints; sync to/from any CouchDB 3.x server
- **Continuous sync**: `Database.local_replica` sets up live bidirectional replication in the background; choose local or upstream write semantics
- **Typed documents**: subclass `CouchDB::Document` to add strongly-typed fields to your models
- **Open schema**: unknown fields are preserved transparently through `json_unmapped`
- **Auto-routing**: pass a file path for SQLite, pass an `http://` URL for a remote CouchDB

## Installation

Add to your `shard.yml`:

```yaml
dependencies:
  couchdb:
    github: threez/couchdb.cr
    version: ~> 0.2
```

Then run:

```
shards install
```

## Quick Start

```crystal
require "couchdb"

db = CouchDB::Database.new("notes.db")

# Create a document
doc = CouchDB::Document.new
doc.id = "hello"
doc["message"] = JSON::Any.new("world")
result = db.put(doc)
puts result[:rev]   # => "1-5d41402abc4b2a76b9719d911017c592"

# Read it back
fetched = db.get("hello")
puts fetched["message"].as_s   # => "world"
puts fetched.rev               # => "1-5d41402abc4b2a76b9719d911017c592"

# Update — provide the current rev
fetched["message"] = JSON::Any.new("updated")
fetched.rev = result[:rev]
db.put(fetched)

# Delete
db.remove("hello", fetched.rev!)
```

## Typed Documents

Subclass `CouchDB::Document` to define strongly-typed models. Subclass fields are serialized as top-level JSON keys — they live alongside `_id`, `_rev`, and any other dynamic fields.

```crystal
class Note < CouchDB::Document
  property title : String = ""
  property body  : String = ""
  property tags  : Array(String) = [] of String
end

db = CouchDB::Database.new("notes.db")

note = Note.new
note.id    = "note-1"
note.title = "Shopping list"
note.body  = "Milk, eggs, bread"
db.put(note)

# Retrieve as the typed subclass
fetched = db.get("note-1", as: Note)
puts fetched.title   # => "Shopping list"
puts fetched.id      # => "note-1"
puts fetched.rev     # => "1-..."

# List all notes as typed objects
result = db.all_docs(as: Note)
result[:rows].each { |note| puts note.title }
```

Extra fields not declared on the subclass are still preserved in `json_unmapped` and round-trip through replication without loss.

## Document API

`CouchDB::Document` provides:

- `id` *(`String`)* — maps to `_id` in JSON
- `rev` *(`String?`)* — maps to `_rev`; `nil` for new documents
- `deleted` *(`Bool?`)* — maps to `_deleted`; `nil` for normal documents
- `deleted?` *(`Bool`)* — predicate; returns `true` when `deleted == true`
- `next_rev` *(`String`)* — computes what the next revision string would be
- `json_unmapped` *(`Hash(String, JSON::Any)`)* — all fields not covered by declared properties
- `doc["key"]` *(`JSON::Any`)* — hash-style read; routes `_id`/`_rev`/`_deleted` to typed fields
- `doc["key"] = v` — hash-style write
- `doc["key"]?` *(`JSON::Any?`)* — hash-style read; returns `nil` if absent

## Database API

```crystal
db = CouchDB::Database.new(location)
```

`location` is auto-detected:
- `"http://..."` or `"https://..."` → remote CouchDB via HTTP
- anything else → local SQLite (`.db` extension appended if not present; `":memory:"` for in-memory)

### CRUD

```crystal
db.get(id)                      # => Document   (raises NotFound)
db.get(id, as: MyDoc)           # => MyDoc       (typed subclass)
db.put(doc)                     # => {ok:, id:, rev:}  (raises Conflict)
db.remove(id, rev)              # => {ok:}
db.bulk_docs(docs)              # => [{id:, rev:, ok:}, ...]
db.bulk_docs(docs, new_edits: false)  # replication write path
```

### Query

```crystal
db.all_docs                                            # all non-deleted docs
db.all_docs(include_docs: true, limit: 50, skip: 0)
db.all_docs(startkey: "a", endkey: "m")               # range [a, m] inclusive
db.all_docs(startkey: "note-", endkey: "note-\uffff") # prefix scan
db.all_docs(as: Note)                                  # typed rows — implies include_docs: true
db.all_docs(as: Note, limit: 50, startkey: "note-")   # typed + range/pagination
db.changes(since: "0")                                 # changes feed (snapshot)
db.changes(since: seq, limit: 100, include_docs: true)
db.info                                                # => {db_name:, doc_count:, update_seq:}
```

### Changes Feed

`changes_feed` opens a persistent streaming connection, yielding each change to a block. Call `break` to stop.

```crystal
# Stream all changes from the beginning
db.changes_feed(since: "0") do |change|
  puts "#{change["id"]} changed (seq #{change["seq"]})"
  break if done?
end

# Pick up only changes after a known sequence, embedding full doc bodies
db.changes_feed(since: last_seq, include_docs: true) do |change|
  process(change["doc"])
  save_checkpoint(change["seq"].as_s)
  break if shutting_down?
end
```

- `since` (default `"0"`) — starting sequence (exclusive); `"0"` yields all changes
- `heartbeat` (default `1000`) — polling interval in ms (SQLite) or CouchDB heartbeat in ms (HTTP)
- `include_docs` (default `false`) — embed full document bodies in each change entry

**SQLite**: polls `update_seq` in a loop, sleeping `heartbeat` ms between polls.
**HTTP**: opens a `feed=continuous` connection to CouchDB and reads the response body line by line.

### Query (map/reduce)

`query` runs an in-memory map/reduce over all documents, PouchDB-style. Pass a block that calls `emit` for each key/value pair you want in the result; rows are sorted by key using CouchDB collation order (null < false < true < numbers < strings < arrays < objects).

**Basic emit:**

```crystal
result = db.query do |doc, emit|
  emit.call(JSON::Any.new(doc["type"].as_s), JSON::Any.new(1_i64))
end
result[:rows].each { |r| puts "#{r["key"]} → #{r["value"]}" }
# result[:total_rows]  — total after filtering, before skip/limit
# result[:offset]      — the skip value used
```

**Key filtering:**

```crystal
# Exact key
db.query(key: JSON::Any.new("note")) { |doc, emit| ... }

# Multiple exact keys
db.query(keys: [JSON::Any.new("note"), JSON::Any.new("task")]) { |doc, emit| ... }

# Inclusive range
db.query(startkey: JSON::Any.new("b"), endkey: JSON::Any.new("d")) { |doc, emit| ... }
```

**Pagination and ordering:**

```crystal
db.query(limit: 10, skip: 20)             { |doc, emit| ... }
db.query(descending: true)                { |doc, emit| ... }

# descending with bounds — pass the higher key as startkey:
db.query(descending: true, startkey: JSON::Any.new("z"), endkey: JSON::Any.new("a")) { |doc, emit| ... }
```

**Embedding full documents:**

```crystal
result = db.query(include_docs: true) do |doc, emit|
  emit.call(JSON::Any.new(doc["type"].as_s), JSON::Any.new(nil))
end
result[:rows].each { |r| puts r["doc"]["title"] }
```

**Reduce functions:**

```crystal
# _count — total number of emitted rows
db.query(reduce: "_count") { |doc, emit| emit.call(..., ...) }
# => [{key: null, value: 42}]

# _count with grouping — one row per key
db.query(reduce: "_count", group: true) { |doc, emit| emit.call(JSON::Any.new(doc["type"].as_s), ...) }
# => [{key: "note", value: 10}, {key: "task", value: 5}]

# _sum — sums numeric values (raises ArgumentError on non-numeric)
db.query(reduce: "_sum") { |doc, emit| emit.call(JSON::Any.new(nil), JSON::Any.new(doc["score"].as_i64)) }

# _stats — returns sum/count/min/max/sumsq (raises ArgumentError on non-numeric)
db.query(reduce: "_stats") { |doc, emit| emit.call(JSON::Any.new(nil), JSON::Any.new(doc["score"].as_i64)) }
# => [{key: null, value: {sum: 60.0, count: 3, min: 2.0, max: 30.0, sumsq: 1400.0}}]
```

**group_level with array keys** — truncates composite keys to the first N elements before grouping:

```crystal
# Emit [year, month] keys, then group by year only
db.query(reduce: "_count", group_level: 1) do |doc, emit|
  key = JSON::Any.new([JSON::Any.new(doc["year"].as_i64), JSON::Any.new(doc["month"].as_i64)])
  emit.call(key, JSON::Any.new(nil))
end
# => [{key: [2024], value: 12}, {key: [2025], value: 3}]
```

`query` performs a full in-memory scan — it is suited for small-to-medium datasets and ad-hoc indexing. For very large databases, use `all_docs` range queries instead.

### Find (Mango selectors)

`find` runs an in-memory Mango-style selector query over all documents, PouchDB/CouchDB-style. Instead of a Crystal block, pass a JSON hash describing the conditions; `find` handles filtering, sorting, projection, and pagination.

**Basic usage:**

```crystal
result = db.find(JSON.parse(%({"type": "note"})))
result[:docs].each { |doc| puts doc["title"] }
# result[:docs]    — Array(JSON::Any) of matching documents
# result[:warning] — always present; full scan, no index used
```

**Field projection** — restrict keys returned per document:

```crystal
result = db.find(JSON.parse(%({"type": "note"})), fields: ["_id", "title", "author"])
result[:docs].first.as_h.keys  # => ["_id", "title", "author"]
# Dot-notation paths are stored flat: "address.city" becomes a top-level key in the result
```

**Sorting** — pass an array of field names (ascending) or single-key hashes with `"asc"`/`"desc"`:

```crystal
# Ascending (bare string)
db.find(sel, sort: [JSON::Any.new("name")])

# Descending (single-key hash)
db.find(sel, sort: [JSON.parse(%({"score": "desc"}))])

# Multi-key: primary sort by group, secondary by rank
db.find(sel, sort: [JSON::Any.new("group"), JSON::Any.new("rank")])
```

**Pagination:**

```crystal
db.find(sel, limit: 10, skip: 20)
```

**Operator reference:**

- `$eq` — equal (default for bare values); e.g. `{"$eq": "note"}`
- `$ne` — not equal; e.g. `{"$ne": "deleted"}`
- `$lt` — less than; e.g. `{"$lt": 100}`
- `$lte` — less than or equal; e.g. `{"$lte": 100}`
- `$gt` — greater than; e.g. `{"$gt": 0}`
- `$gte` — greater than or equal; e.g. `{"$gte": 0}`
- `$exists` — field presence; e.g. `{"$exists": true}`
- `$type` — JSON type check; e.g. `{"$type": "string"}`
- `$in` — value in set; e.g. `{"$in": ["a", "b"]}`
- `$nin` — value not in set; e.g. `{"$nin": ["x"]}`
- `$all` — array contains all; e.g. `{"$all": ["a", "b"]}`
- `$size` — array length; e.g. `{"$size": 3}`
- `$mod` — integer modulo; e.g. `{"$mod": [2, 0]}` (even)
- `$regex` — string matches regex; e.g. `{"$regex": "^Al"}`
- `$elemMatch` — array element matches sub-selector; e.g. `{"$elemMatch": {"score": {"$gt": 5}}}`
- `$not` — negate field condition; e.g. `{"$not": {"$gt": 10}}`
- `$and` — all sub-selectors match; e.g. `{"$and": [{"a": 1}, {"b": 2}]}`
- `$or` — any sub-selector matches; e.g. `{"$or": [{"type": "a"}, {"type": "b"}]}`
- `$nor` — no sub-selector matches; e.g. `{"$nor": [{"deleted": true}]}`

Valid `$type` values: `"null"`, `"boolean"`, `"number"`, `"string"`, `"array"`, `"object"`.

Comparisons (`$lt`, `$gt`, etc.) use the same CouchDB collation order as `query` (null < false < true < numbers < strings < arrays < objects), so mixed-type fields sort predictably.

> **Note:** `warning` is always present in the result because `find` always does a full scan — there is no index. The message prompts you to create an index if performance matters.

### Conflict Resolution

Register a hook on a `Database` instance to handle `put` or `remove` conflicts automatically instead of rescuing `Conflict` manually.

**`on_conflict`** — invoked when `put` raises `Conflict` (stale `_rev`):

```crystal
db.on_conflict do |existing, attempted|
  # existing  — the current document in the database (fresh rev)
  # attempted — the document you tried to write
  # Return a Document to retry with (rev is set automatically), or nil to re-raise.
  attempted   # last-write-wins
end
```

**`on_remove_conflict`** — invoked when `remove` raises `Conflict`:

```crystal
db.on_remove_conflict do |existing, attempted_rev|
  # existing      — the current document in the database
  # attempted_rev — the stale rev you passed to remove
  # Return true to retry the delete with the current rev, or nil to re-raise.
  true
end
```

Field-merge example:

```crystal
db.on_conflict do |existing, attempted|
  merged = CouchDB::Document.new
  merged.id = existing.id
  merged["count"] = JSON::Any.new(existing["count"].as_i + attempted["count"].as_i)
  merged
end
```

- A second conflict on retry propagates without re-invoking the hook (no infinite loop).
- Raise inside the hook to propagate a custom exception.
- Hooks apply to `put` and `remove` only; `bulk_docs` and attachment methods are unaffected.

### Attachments

```crystal
# Store a binary attachment (creates a new document revision)
rev = db.put(doc)[:rev]
db.put_attachment("doc-id", "photo.jpg", rev, bytes, "image/jpeg")  # => {ok:, id:, rev:}

# Retrieve raw bytes
att = db.get_attachment("doc-id", "photo.jpg")  # => {data: Bytes, content_type:}
File.write("photo.jpg", att[:data])

# Delete an attachment (creates a new document revision)
db.delete_attachment("doc-id", "photo.jpg", att_rev)  # => {ok:, id:, rev:}
```

Attachment metadata (content type, length) is stored as a stub in the document's `_attachments` field. Binary data is stored separately (in an `attachments` SQLite table for the local adapter, or via native CouchDB attachment endpoints for the HTTP adapter).

### Replication

```crystal
local  = CouchDB::Database.new("myapp.db")
remote = CouchDB::Database.new("https://admin:secret@db.example.com/myapp")

local.sync(remote)              # pull then push — full bidirectional sync
local.replicate_from(remote)    # pull only
local.replicate_to(remote)      # push only
```

`sync` and `replicate_*` return a `CouchDB::Replication::Session`:

```crystal
session = local.replicate_to(remote)
puts session.ok?             # true / false
puts session.docs_written    # number of documents transferred
puts session.docs_read       # number of documents fetched from source
puts session.last_seq        # last sequence number processed
puts session.error           # error message if ok == false
```

Replication is **resumable** — a checkpoint is written to both source and target after every batch of 100 documents, so interrupted replications restart from where they left off. A checkpoint is only used when both sides agree on it; if either database was recreated or restored from a backup, all changes are scanned again (documents that are already present are not re-sent).

If a document cannot be transferred, for example because a validation function rejects it, the other documents are still replicated. The session then has `ok? == false` and a non-zero `doc_write_failures`, and the next run tries that document again.

Filtered runs keep their own checkpoints, separate from full runs. `doc_ids` and `selector` are identified automatically. A `filter` proc cannot be, so it scans all changes on every run unless you name it:

```crystal
local.replicate_to(remote, filter: only_notes, filter_id: "only-notes-v1")
```

#### Conflicts

When both sides edit the same document, both revisions are kept. The winner is chosen the way CouchDB does it (live before deleted, then highest generation, then highest hash), so all replicas show the same version. The other leaf revisions are listed after the winner in `changes`. Removing one resolves the conflict; it then stays listed as a deleted leaf:

```crystal
local.changes[:results].each do |change|
  _winner, *losers = change["changes"].as_a.map(&.["rev"].as_s)
  losers.each do |rev|
    doc = local.bulk_get([{id: change["id"].as_s, rev: rev}]).first # inspect or merge it
    local.remove(doc.id, rev) unless doc.deleted?                   # resolve the conflict
  end
end
```

### Continuous Sync

`Database.local_replica` creates a local SQLite database that continuously syncs bidirectionally with a remote CouchDB. Two background fibers (push and pull) run for the lifetime of the object. The local file can be deleted at any time: the next start pulls everything again (local changes that were not pushed yet are lost with it).

```crystal
db = CouchDB::Database.local_replica("notes.db",
       "https://admin:secret@db.example.com/notes")

# Use db exactly like a regular Database — reads/writes go to local SQLite.
db.put(note)
db.get("note-1")

db.close   # stops sync fibers (waits up to 5 s for a run in progress), closes both adapters
```

#### Write modes

**Local writes** (default) — `put`/`remove` are instant (local SQLite only). The background push fiber syncs them to the remote asynchronously.

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url)

result = db.put(note)   # returns immediately — written to local SQLite
db.get(result[:id])     # available locally right away
# … push fiber syncs to remote in the background
```

**Upstream writes** (`write_upstream: true`) — `put`, `remove`, `bulk_docs` and the attachment methods write to the remote first, then block until the change has been replicated locally. Reads always come from local.

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url,
       write_upstream: true)

result = db.put(note)   # writes to remote, then waits for local copy
db.get(result[:id])     # guaranteed to be present immediately
```

Use upstream mode when you need read-your-own-writes consistency across devices, or when the local store is treated as a cache rather than the source of truth.

> **Timeout**: upstream writes raise `CouchDB::Error` if the change does not replicate locally within 5 seconds.

#### Heartbeat

`heartbeat` controls how often (in ms) the sync fibers poll for new changes. Lower values mean lower latency but more frequent network/DB activity.

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url,
       heartbeat: 500)   # poll every 500 ms (default: 2000)
```

#### Error handling

When a background sync run fails (network drop, DNS error, auth error, etc.) the library automatically applies **exponential backoff** before retrying — starting at 1 second and doubling up to 60 seconds. This prevents error floods when the remote is temporarily unreachable.

Register `on_sync_error` to be notified of failures. The callback receives the direction (`"push"` or `"pull"`) and the exception. Without a registered callback, errors are silently swallowed while the fibers keep running with backoff.

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url)

db.on_sync_error do |direction, ex|
  case ex
  when CouchDB::Unauthorized
    puts "#{direction}: credentials rejected"
    db.bearer_token = refresh_token()
  else
    puts "#{direction} sync error: #{ex.message}"
  end
end
```

The backoff limits are configurable:

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url,
       sync_initial_backoff: 500.milliseconds,
       sync_max_backoff: 30.seconds)
```

#### Logging

The shard emits warnings through Crystal's standard `Log` module under the `"couchdb"` source. Logging is **off by default** — no output is produced unless your application configures a backend:

```crystal
require "log"
Log.setup("couchdb", :warn, Log::IOBackend.new)
```

This logs the same errors that `on_sync_error` receives. Both mechanisms can be used together.

#### Conflict resolution

Edits made on both sides between two sync runs are kept as conflicting revisions; see [Conflicts](#conflicts). They do not call `on_conflict`. That hook handles a `put` whose `rev` is out of date, for example because the pull fiber updated the document after you read it:

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url)

# Last-write-wins: the local (attempted) version always wins
db.on_conflict do |existing, attempted|
  attempted
end

# Field-merge: combine numeric fields from both sides
db.on_conflict do |existing, attempted|
  merged = attempted.dup
  merged["count"] = JSON::Any.new(
    existing["count"].as_i64 + attempted["count"].as_i64
  )
  merged
end
```

In **upstream write mode**, conflicts happen on the remote during `put`. The same `on_conflict` hook applies — returning a `Document` retries the remote write and then waits for the resolved document to replicate locally.

```crystal
db = CouchDB::Database.local_replica("notes.db", remote_url,
       write_upstream: true)

db.on_conflict { |existing, _attempted| existing }   # remote always wins
```

## Error Handling

```crystal
begin
  db.get("missing")
rescue CouchDB::NotFound => e
  puts e.message   # "Document not found: missing"
end

begin
  db.put(doc_with_wrong_rev)
rescue CouchDB::Conflict => e
  # Fetch the latest rev and retry
end
```

- `CouchDB::NotFound` — `get` on a non-existent or deleted document
- `CouchDB::Conflict` — `put`/`remove` with a stale or missing revision
- `CouchDB::Unauthorized` — HTTP 401 from remote CouchDB
- `CouchDB::BadRequest` — missing `_id`, missing `_rev` on replication write, etc.
- `CouchDB::ReplicationError` — unrecoverable failure during replication

All exceptions inherit from `CouchDB::Error < Exception`.

## Architecture

```
CouchDB::Database           public facade — auto-detects adapter
  └── LocalReplica          continuous bidirectional sync (local_replica)
        |
CouchDB::Adapter            abstract interface
  ├── Adapter::SQLite        local storage via crystal-db + crystal-sqlite3
  └── Adapter::HTTP          remote CouchDB via HTTP::Client
        |
CouchDB::Replication::Replicator   7-step CouchDB protocol
  ├── Replication::Checkpoint       _local/ checkpoint read/write
  └── Replication::Session          result object for one replication run
```

### SQLite schema

These tables underpin the local adapter:

- `docs` — every stored revision of every document; `leaf` marks revisions without a successor, `winner` the one `get` returns
- `revs` — parent-revision linkage, including ancestors whose body is unknown
- `local_docs` — `_local/` documents; checkpoints, never replicated
- `update_seq` — append-only sequence log; ROWID is the `update_seq`
- `attachments` — attachment data of all leaf revisions, keyed by `(doc_id, name, digest)`
- `meta` — database UUID, part of the replication checkpoint ID

Deleted documents are soft-deleted (a `deleted=1` row is stored) so the deletion can be replicated. A deleted document can be recreated by a `put` without a `rev`.

The schema version is kept in `PRAGMA user_version`. Files written by v0.3 are upgraded when opened; v0.3 must not write to them afterwards.

## Development

```bash
shards install
crystal spec          # all specs run without a CouchDB instance
```

To run e2e tests against a live server (optional):

```bash
# Option A: locally installed goydb
make goydb            # starts goydb on :7070 (foreground)
make e2e              # in another terminal

# Option B: Docker
docker run -d -p 7070:7070 ghcr.io/goydb/goydb:latest
make e2e
```

`COUCHDB_URL` defaults to `http://admin:secret@localhost:7070`. Override to point at any CouchDB-compatible server.

## Contributing

1. Fork it (<https://github.com/threez/couchdb.cr/fork>)
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Add specs for your change and make sure `crystal spec` passes
4. Commit your changes (`git commit -am 'Add some feature'`)
5. Push to the branch (`git push origin my-new-feature`)
6. Open a Pull Request

## Contributors

- [Vincent Landgraf](https://github.com/threez) — creator and maintainer
