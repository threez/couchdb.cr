require "../document"
require "../error"

module CouchDB
  # Abstract interface implemented by both `Adapter::SQLite` and `Adapter::HTTP`.
  #
  # Users interact with `CouchDB::Database`, which wraps an adapter and delegates
  # all operations to it. Adapters are not instantiated directly in normal usage.
  module Adapter
    # Releases the underlying connection or database handle.
    #
    # For `Adapter::SQLite` this closes the connection pool. For `Adapter::HTTP` this
    # is a no-op (connections are request-scoped). `Database` delegates this when called.
    abstract def close

    # Returns database metadata: name, live document count, and latest update sequence.
    abstract def info : NamedTuple(db_name: String, doc_count: Int64, update_seq: Int64)

    # Stable identifier of this database, used to derive replication checkpoint IDs.
    #
    # Two different databases must not share an identifier, or replication may skip
    # changes. Custom adapters should override the default when `info[:db_name]` is
    # not unique.
    def replication_id : String
      info[:db_name]
    end

    # Fetches the winning revision of a document by ID.
    # Raises `NotFound` if the document is absent or has been deleted.
    abstract def get(id : String) : Document

    # Creates or updates a document.
    #
    # For updates, `doc.rev` must match the current winning revision; raises `Conflict`
    # on a mismatch. For new documents, `doc.rev` must be `nil` or empty.
    # Returns `{ok: true, id:, rev:}` on success.
    abstract def put(doc : Document) : NamedTuple(ok: Bool, id: String, rev: String)

    # Soft-deletes a document by writing a tombstone revision.
    # Raises `Conflict` when `rev` does not match the current winning revision.
    abstract def remove(id : String, rev : String) : NamedTuple(ok: Bool)

    # Writes multiple documents in a single operation.
    #
    # When `new_edits` is `true` (default), normal conflict detection applies and
    # new revisions are generated. When `new_edits` is `false`, documents are stored
    # with their supplied revision strings exactly as given — this is the replication
    # write path and bypasses conflict checking.
    abstract def bulk_docs(docs : Array(Document), new_edits : Bool) : Array(NamedTuple(id: String, rev: String, ok: Bool))

    # Returns all non-deleted winning revisions, sorted by `_id`.
    #
    # Pass `include_docs: true` to embed full document bodies in each row's `"doc"` field.
    # Use `limit` and `skip` for pagination.
    # Use `startkey` and `endkey` for range queries (both bounds are inclusive).
    abstract def all_docs(include_docs : Bool, limit : Int32?, skip : Int32,
                          startkey : String?, endkey : String?) : NamedTuple(
      total_rows: Int64,
      offset: Int32,
      rows: Array(JSON::Any))

    # Returns the changes feed since a given sequence number.
    #
    # `since` is the last sequence number already seen (use `"0"` to fetch all changes).
    # Pass `include_docs: true` to embed full document bodies in each change entry.
    # Each document appears once, at its latest sequence; its `changes` array lists all
    # leaf revisions, winner first. The others are conflicts or already deleted.
    abstract def changes(since : String, limit : Int32?, include_docs : Bool) : NamedTuple(
      last_seq: String,
      results: Array(JSON::Any))

    # Streams changes continuously, yielding each change as a `JSON::Any` to the block.
    # The caller can `break` from the block to stop the feed.
    #
    # `since` — starting sequence (`"0"` for all). `heartbeat` — polling interval in ms
    # (SQLite) or CouchDB heartbeat interval in ms (HTTP). `include_docs: true` embeds
    # full document bodies.
    abstract def changes_feed(since : String, heartbeat : Int32, include_docs : Bool, &block : JSON::Any -> _)

    # Given a map of `id → [revs]`, returns only the revisions missing from this adapter.
    #
    # Used by the replication engine to determine which documents need to be transferred.
    # Returns an empty hash when all supplied revisions are already present.
    abstract def revs_diff(id_revs : Hash(String, Array(String))) : Hash(String, NamedTuple(missing: Array(String)))

    # Fetches specific `{id, rev}` pairs in bulk.
    #
    # Returns only documents that were found; missing pairs are silently skipped.
    # Used internally by the replication engine after `revs_diff`. Documents carry their
    # ancestry in `_revisions`; without it the target would store updates as conflicts.
    abstract def bulk_get(id_revs : Array(NamedTuple(id: String, rev: String))) : Array(Document)

    # Reads a `_local/` checkpoint document by ID.
    #
    # `_local/` documents are never replicated. Raises `NotFound` if absent.
    abstract def get_local(id : String) : Document

    # Writes a `_local/` checkpoint document, creating or replacing it.
    #
    # The `_local/` prefix is added automatically if not already present.
    abstract def put_local(doc : Document) : NamedTuple(ok: Bool, id: String, rev: String)

    # Returns the raw bytes and content-type for *attname* on document *id*.
    # Raises `NotFound` if the document or attachment is absent.
    abstract def get_attachment(id : String, attname : String) : NamedTuple(data: Bytes, content_type: String)

    # Stores *data* as attachment *attname* on document *id* at revision *rev*.
    # Writes a new document revision (as CouchDB does). Raises `Conflict` on rev mismatch.
    abstract def put_attachment(id : String, attname : String, rev : String,
                                data : Bytes, content_type : String) : NamedTuple(ok: Bool, id: String, rev: String)

    # Removes attachment *attname* from document *id* at revision *rev*.
    # Writes a new document revision. Raises `Conflict` on rev mismatch.
    abstract def delete_attachment(id : String, attname : String, rev : String) : NamedTuple(ok: Bool, id: String, rev: String)
  end
end
