require "base64"
require "digest/md5"
require "db"
require "sqlite3"
require "./base"

module CouchDB
  module Adapter
    # Local-storage adapter backed by SQLite3.
    #
    # All reads and writes go to a single SQLite file, making the database
    # available without any network connection. Use `":memory:"` for a transient
    # in-memory database (useful for testing).
    #
    # These tables underpin the adapter:
    # - `docs` — every stored revision of every document; `leaf` marks revisions
    #   without a successor, `winner` the one leaf that `get` returns
    # - `revs` — parent-revision linkage, including ancestors whose body is unknown
    # - `local_docs` — `_local/` documents (checkpoints, never replicated)
    # - `update_seq` — append-only sequence log; ROWID is the `update_seq`
    # - `attachments` — attachment bytes keyed by document, name and digest
    # - `meta` — persistent database UUID used to identify replication checkpoints
    #
    # The winning revision is chosen like CouchDB does: live leaves before deleted
    # ones, then the highest generation, then the highest revision hash. Replicas
    # holding the same revisions therefore agree on the winner. Deleted documents
    # are kept as tombstones (`deleted=1`) so the deletion can be replicated.
    class SQLite
      include Adapter

      # Schema version stored in `PRAGMA user_version`.
      SCHEMA_VERSION = 1

      # Number of ancestors reported in `_revisions` (CouchDB's default `revs_limit`).
      REVS_LIMIT = 1000

      # Number of changes `changes_feed` reads at a time.
      CHANGES_BATCH_SIZE = 100

      # Base tables as created by v0.3; `MIGRATION_V1` upgrades them.
      SCHEMA = <<-SQL
        CREATE TABLE IF NOT EXISTS docs (
          id      TEXT    NOT NULL,
          rev     TEXT    NOT NULL,
          seq     INTEGER NOT NULL,
          deleted INTEGER NOT NULL DEFAULT 0,
          body    TEXT    NOT NULL,
          PRIMARY KEY (id, rev)
        );
        CREATE INDEX IF NOT EXISTS idx_docs_id_seq ON docs(id, seq DESC);

        CREATE TABLE IF NOT EXISTS revs (
          id         TEXT NOT NULL,
          rev        TEXT NOT NULL,
          parent_rev TEXT,
          PRIMARY KEY (id, rev)
        );

        CREATE TABLE IF NOT EXISTS local_docs (
          id   TEXT PRIMARY KEY,
          body TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS update_seq (
          seq     INTEGER PRIMARY KEY AUTOINCREMENT,
          doc_id  TEXT NOT NULL,
          doc_rev TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS attachments (
          doc_id       TEXT NOT NULL,
          name         TEXT NOT NULL,
          content_type TEXT NOT NULL DEFAULT 'application/octet-stream',
          data         BLOB NOT NULL,
          PRIMARY KEY (doc_id, name)
        );
        SQL

      # v0.3 replicated revisions without their ancestry, so leaves cannot be derived
      # from `revs` for existing rows. The latest row per document, which v0.3 treated
      # as the winner, becomes the only leaf: visible state does not change.
      MIGRATION_V1 = <<-SQL
        ALTER TABLE docs ADD COLUMN leaf INTEGER NOT NULL DEFAULT 0;
        ALTER TABLE docs ADD COLUMN winner INTEGER NOT NULL DEFAULT 0;
        UPDATE docs SET leaf = 1, winner = 1
          WHERE seq = (SELECT MAX(d.seq) FROM docs d WHERE d.id = docs.id);
        CREATE UNIQUE INDEX idx_docs_winner ON docs(id) WHERE winner = 1;
        CREATE INDEX idx_docs_seq ON docs(seq);
        CREATE INDEX idx_revs_parent ON revs(id, parent_rev);

        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);

        ALTER TABLE attachments RENAME TO attachments_v0;
        CREATE TABLE attachments (
          doc_id       TEXT NOT NULL,
          name         TEXT NOT NULL,
          digest       TEXT NOT NULL DEFAULT '',
          content_type TEXT NOT NULL DEFAULT 'application/octet-stream',
          data         BLOB NOT NULL,
          PRIMARY KEY (doc_id, name, digest)
        );
        INSERT INTO attachments (doc_id, name, content_type, data)
          SELECT doc_id, name, content_type, data FROM attachments_v0;
        DROP TABLE attachments_v0;
        SQL

      private alias Conn = DB::Database | DB::Connection

      @db : DB::Database
      @db_name : String

      # Stable identity of this database file, used to derive checkpoint IDs.
      # A deleted and recreated file gets a new one and is fully resynced.
      getter replication_id : String = ""

      # Opens (or creates) a SQLite3 database at *path*.
      #
      # Pass `":memory:"` for a transient in-memory database. If *path* does not end
      # in `.db`, the extension is appended automatically by `Database.new`. The
      # connection pool is limited to a single connection (`max_pool_size=1`) to
      # keep `:memory:` databases on one connection and avoid SQLite write-lock
      # contention on file databases.
      #
      # Raises `Error` if *path* does not exist but an older version stored this
      # database under another name (see `.legacy_path`).
      def initialize(path : String)
        refuse_legacy_file(path)
        # max_pool_size=1 ensures :memory: databases stay on a single connection
        # and also avoids SQLite write-lock contention
        @db = DB.open(SQLite.uri(path))
        # Use path as db_name for stable checkpoint IDs; random suffix for :memory:
        @db_name = path == ":memory:" ? "sqlite_#{Random::Secure.hex(8)}" : path
        migrate!
        @replication_id = "sqlite:#{@db.scalar("SELECT value FROM meta WHERE key = 'uuid'").as(String)}"
      end

      # The connection URI of the file *path*. The driver decodes the path, so
      # `#`, `?`, `+` and `%` must be encoded.
      protected def self.uri(path : String) : String
        "sqlite3:#{URI.encode_www_form(path)}?max_pool_size=1"
      end

      # The file that versions up to 0.4.1 opened for *path*: they did not encode it,
      # so `c#1.db` became `c` and `a+b.db` became `a b.db`. Nil if it is the same.
      protected def self.legacy_path(path : String) : String?
        legacy = SQLite3::Connection.filename(URI.parse("sqlite3:#{path}?max_pool_size=1"))
        legacy unless legacy == path || legacy.empty?
      rescue URI::Error
        nil
      end

      # Starting with an empty database would look like a loss of data. Moving the
      # old file is left to the user: it may belong to several paths, or be a
      # database of its own.
      private def refuse_legacy_file(path : String) : Nil
        return if path == ":memory:" || File.exists?(path)
        legacy = SQLite.legacy_path(path)
        return unless legacy && File.file?(legacy) && couchdb_file?(legacy)
        raise Error.new("#{path} does not exist, but couchdb.cr up to 0.4.1 stored this database in #{legacy}. " \
                        "Rename that file to #{path} to keep its data (copy it if other databases were stored in it too), or create an empty file #{path} to start a new database.")
      end

      private def couchdb_file?(path : String) : Bool
        DB.open(SQLite.uri(path)) do |db|
          db.scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('docs', 'revs', 'update_seq')") == 3
        end
      rescue SQLite3::Exception | DB::Error
        false
      end

      # Closes the underlying database connection pool.
      def close
        @db.close
      end

      # SQLite implementation of `Adapter#info`. See `Adapter#info` for the contract.
      def info : NamedTuple(db_name: String, doc_count: Int64, update_seq: Int64)
        doc_count = @db.scalar("SELECT COUNT(*) FROM docs WHERE winner = 1 AND deleted = 0").as(Int64)
        last_seq = @db.scalar("SELECT COALESCE(MAX(seq), 0) FROM update_seq").as(Int64)
        {db_name: @db_name, doc_count: doc_count, update_seq: last_seq}
      end

      # SQLite implementation of `Adapter#get`. See `Adapter#get` for the contract.
      def get(id : String) : Document
        live_winner(@db, id)
      end

      # SQLite implementation of `Adapter#put`. See `Adapter#put` for the contract.
      #
      # `doc.rev` may name any leaf, so a losing conflict revision can be updated too.
      # A deleted document can be recreated without a `rev`.
      def put(doc : Document) : NamedTuple(ok: Bool, id: String, rev: String)
        raise BadRequest.new("Missing _id") if doc.id.empty?
        rev = with_tx { |cnn| write_edit(cnn, doc) }
        raise Conflict.new(doc.id, doc.rev || "") unless rev
        {ok: true, id: doc.id, rev: rev}
      end

      # SQLite implementation of `Adapter#remove`. See `Adapter#remove` for the contract.
      #
      # *rev* may name any live leaf; removing a losing one resolves that conflict.
      def remove(id : String, rev : String) : NamedTuple(ok: Bool)
        with_tx do |cnn|
          existing = live_leaf(cnn, id, rev)
          existing.deleted = true
          store_doc(cnn, existing, existing.next_rev, [rev])
        end
        {ok: true}
      end

      # SQLite implementation of `Adapter#bulk_docs`. See `Adapter#bulk_docs` for the contract.
      def bulk_docs(docs : Array(Document), new_edits : Bool = true) : Array(NamedTuple(id: String, rev: String, ok: Bool))
        with_tx do |cnn|
          docs.map do |doc|
            raise BadRequest.new("Missing _id") if doc.id.empty?
            if new_edits
              rev = write_edit(cnn, doc)
              {id: doc.id, rev: rev || doc.rev || "", ok: !rev.nil?}
            else
              rev = doc.rev || raise BadRequest.new("Missing _rev for new_edits=false")
              store_doc(cnn, doc, rev, ancestors_of(doc))
              {id: doc.id, rev: rev, ok: true}
            end
          end
        end
      end

      # SQLite implementation of `Adapter#all_docs`. See `Adapter#all_docs` for the contract.
      def all_docs(include_docs : Bool = false, limit : Int32? = nil, skip : Int32 = 0,
                   startkey : String? = nil, endkey : String? = nil) : NamedTuple(
        total_rows: Int64,
        offset: Int32,
        rows: Array(JSON::Any))
        # total_rows is always the unfiltered count — matches CouchDB behaviour
        total = @db.scalar(
          "SELECT COUNT(*) FROM docs WHERE winner = 1 AND deleted = 0"
        ).as(Int64)

        limit_val = limit || -1
        rows = [] of JSON::Any

        sql, key_params = all_docs_sql(startkey, endkey)
        @db.query(sql, args: key_params + [limit_val, skip] of DB::Any) do |result_set|
          build_all_docs_rows(result_set, rows, include_docs)
        end

        {total_rows: total, offset: skip, rows: rows}
      end

      # SQLite implementation of `Adapter#changes`. See `Adapter#changes` for the contract.
      #
      # Like CouchDB with `style=all_docs`: each document appears once, at its latest
      # sequence, and `changes` lists every leaf revision starting with the winner.
      def changes(since : String = "0", limit : Int32? = nil, include_docs : Bool = false) : NamedTuple(
        last_seq: String,
        results: Array(JSON::Any))
        since_seq = since.to_i64? || 0_i64
        limit_val = limit || -1

        sql = <<-SQL
          SELECT s.seq, w.id, w.rev, w.deleted, w.body,
                 (SELECT GROUP_CONCAT(l.rev) FROM docs l WHERE l.id = w.id AND l.leaf = 1)
          FROM (
            SELECT id, MAX(seq) AS seq FROM docs WHERE seq > ? GROUP BY id ORDER BY 2 LIMIT ?
          ) s
          JOIN docs w ON w.id = s.id AND w.winner = 1
          ORDER BY s.seq
          SQL

        results = [] of JSON::Any
        last_seq = since_seq

        @db.query(sql, since_seq, limit_val) do |result_set|
          result_set.each do
            seq = result_set.read(Int64)
            doc_id = result_set.read(String)
            doc_rev = result_set.read(String)
            deleted = result_set.read(Int64) == 1
            body = result_set.read(String)
            others = result_set.read(String).split(',').reject(doc_rev)
            others.sort_by! { |rev| {DocumentHelper.rev_num(rev), rev} }.reverse!

            last_seq = seq
            results << build_change_json(seq, doc_id, [doc_rev] + others, deleted, body, include_docs)
          end
        end

        {last_seq: last_seq.to_s, results: results}
      end

      # SQLite implementation of `Adapter#changes_feed`. See `Adapter#changes_feed` for the contract.
      def changes_feed(since : String = "0", heartbeat : Int32 = 1000,
                       include_docs : Bool = false, & : JSON::Any -> _)
        current_seq = since

        loop do
          # Read a batch before yielding: the block may use this database, and there
          # is only one connection.
          batch = changes(current_seq, CHANGES_BATCH_SIZE, include_docs)
          batch[:results].each { |change| yield change }
          current_seq = batch[:last_seq]
          sleep heartbeat.milliseconds if batch[:results].size < CHANGES_BATCH_SIZE
        end
      end

      # SQLite implementation of `Adapter#revs_diff`. See `Adapter#revs_diff` for the contract.
      def revs_diff(id_revs : Hash(String, Array(String))) : Hash(String, NamedTuple(missing: Array(String)))
        result = {} of String => NamedTuple(missing: Array(String))

        id_revs.each do |id, revs|
          missing = revs.reject do |rev|
            @db.scalar(
              "SELECT COUNT(*) FROM revs WHERE id = ? AND rev = ?", id, rev
            ).as(Int64) > 0
          end

          result[id] = {missing: missing} unless missing.empty?
        end

        result
      end

      # SQLite implementation of `Adapter#bulk_get`. See `Adapter#bulk_get` for the contract.
      #
      # Each document carries its ancestry in `_revisions` and its attachments inline.
      def bulk_get(id_revs : Array(NamedTuple(id: String, rev: String))) : Array(Document)
        docs = [] of Document

        id_revs.each do |pair|
          row = @db.query_one?(
            "SELECT body FROM docs WHERE id = ? AND rev = ?",
            pair[:id], pair[:rev],
            as: String
          )
          next unless row
          doc = parse_doc(row)
          doc["_revisions"] = revisions_json(pair[:id], pair[:rev])
          inline_attachment_stubs(doc)
          docs << doc
        end

        docs
      end

      # SQLite implementation of `Adapter#get_local`. See `Adapter#get_local` for the contract.
      def get_local(id : String) : Document
        full_id = local_id(id)
        row = @db.query_one?(
          "SELECT body FROM local_docs WHERE id = ?", full_id, as: String
        )
        raise NotFound.new(full_id) unless row
        parse_doc(row)
      end

      # SQLite implementation of `Adapter#put_local`. See `Adapter#put_local` for the contract.
      def put_local(doc : Document) : NamedTuple(ok: Bool, id: String, rev: String)
        raw_id = doc.id
        raise BadRequest.new("Missing _id") if raw_id.empty?
        full_id = local_id(raw_id)

        new_rev = doc.next_rev

        # Clone to avoid mutating the caller's document
        stored = Document.from_json(doc.to_json)
        stored.id = full_id
        stored.rev = new_rev

        @db.exec(
          "INSERT OR REPLACE INTO local_docs (id, body) VALUES (?, ?)",
          full_id, stored.to_json
        )

        {ok: true, id: full_id, rev: new_rev}
      end

      # SQLite implementation of `Adapter#get_attachment`. See `Adapter#get_attachment` for the contract.
      def get_attachment(id : String, attname : String) : NamedTuple(data: Bytes, content_type: String)
        doc = get(id) # raises NotFound if document missing or deleted
        meta = doc["_attachments"]?.try(&.as_h?).try(&.[attname]?)
        row = meta && attachment_row(@db, id, attname, meta)
        raise NotFound.new("#{id}/#{attname}") unless row
        ct, data = row
        {data: data, content_type: ct}
      end

      # SQLite implementation of `Adapter#put_attachment`. See `Adapter#put_attachment` for the contract.
      def put_attachment(id : String, attname : String, rev : String,
                         data : Bytes, content_type : String) : NamedTuple(ok: Bool, id: String, rev: String)
        new_rev = edit_attachments(id, rev) do |attachments|
          attachments[attname] = JSON::Any.new({
            "content_type" => JSON::Any.new(content_type),
            "data"         => JSON::Any.new(Base64.strict_encode(data)),
          } of String => JSON::Any)
        end
        {ok: true, id: id, rev: new_rev}
      end

      # SQLite implementation of `Adapter#delete_attachment`. See `Adapter#delete_attachment` for the contract.
      def delete_attachment(id : String, attname : String, rev : String) : NamedTuple(ok: Bool, id: String, rev: String)
        new_rev = edit_attachments(id, rev, &.delete(attname))
        {ok: true, id: id, rev: new_rev}
      end

      private def all_docs_sql(startkey : String?, endkey : String?) : {String, Array(DB::Any)}
        conditions = ["d.winner = 1", "d.deleted = 0"]
        params = [] of DB::Any
        if startkey
          conditions << "d.id >= ?"
          params << startkey
        end
        if endkey
          conditions << "d.id <= ?"
          params << endkey
        end
        sql = <<-SQL
          SELECT d.id, d.rev, d.body
          FROM docs d
          WHERE #{conditions.join(" AND ")}
          ORDER BY d.id
          LIMIT ? OFFSET ?
          SQL
        {sql, params}
      end

      private def build_change_json(seq : Int64, doc_id : String, revs : Array(String),
                                    deleted : Bool, body : String,
                                    include_docs : Bool) : JSON::Any
        entry = {
          "seq"     => JSON::Any.new(seq.to_s),
          "id"      => JSON::Any.new(doc_id),
          "changes" => JSON::Any.new(revs.map { |rev| JSON::Any.new({"rev" => JSON::Any.new(rev)} of String => JSON::Any) }),
        } of String => JSON::Any
        entry["deleted"] = JSON::Any.new(true) if deleted
        entry["doc"] = JSON.parse(body) if include_docs
        JSON::Any.new(entry)
      end

      private def build_all_docs_rows(result_set : DB::ResultSet, rows : Array(JSON::Any), include_docs : Bool)
        result_set.each do
          doc_id = result_set.read(String)
          rev = result_set.read(String)
          body = result_set.read(String)

          row_data = {
            "id"    => JSON::Any.new(doc_id),
            "key"   => JSON::Any.new(doc_id),
            "value" => JSON::Any.new({"rev" => JSON::Any.new(rev)} of String => JSON::Any),
          } of String => JSON::Any

          row_data["doc"] = JSON.parse(body) if include_docs

          rows << JSON::Any.new(row_data)
        end
      end

      # Runs the block in a transaction on the single pooled connection. Everything
      # inside must use the yielded connection; `@db` would wait for it forever.
      private def with_tx(&)
        @db.using_connection do |cnn|
          cnn.exec("BEGIN IMMEDIATE")
          begin
            result = yield cnn
            cnn.exec("COMMIT")
            result
          rescue ex
            cnn.exec("ROLLBACK")
            raise ex
          end
        end
      end

      private def migrate!
        exec_all(@db, SCHEMA)
        with_tx do |cnn|
          version = cnn.scalar("PRAGMA user_version").as(Int64)
          if version > SCHEMA_VERSION
            raise Error.new("#{@db_name} uses schema version #{version}, newer than the supported #{SCHEMA_VERSION}")
          end
          if version < 1
            exec_all(cnn, MIGRATION_V1)
            cnn.exec("INSERT INTO meta (key, value) VALUES ('uuid', ?)", Random::Secure.hex(16))
            cnn.exec("PRAGMA user_version = #{SCHEMA_VERSION}")
          end
        end
      end

      private def exec_all(cnn : Conn, sql : String)
        sql.split(";").each do |stmt|
          cnn.exec(stmt) unless stmt.blank?
        end
      end

      # Raises `NotFound` when the document is missing or deleted.
      private def live_winner(cnn : Conn, id : String) : Document
        body = cnn.query_one?(
          "SELECT body FROM docs WHERE id = ? AND winner = 1 AND deleted = 0", id, as: String
        )
        raise NotFound.new(id) unless body
        parse_doc(body)
      end

      # Fetches the live leaf *rev*. Raises `NotFound` when the document is missing or
      # deleted, `Conflict` when *rev* is not a live leaf of it.
      private def live_leaf(cnn : Conn, id : String, rev : String) : Document
        winner = live_winner(cnn, id)
        return winner if winner.rev == rev
        body = cnn.query_one?(
          "SELECT body FROM docs WHERE id = ? AND rev = ? AND leaf = 1 AND deleted = 0", id, rev, as: String
        )
        raise Conflict.new(id, rev) unless body
        parse_doc(body)
      end

      # Stores *doc* as a new revision and returns it, or `nil` on a conflict.
      private def write_edit(cnn : Conn, doc : Document) : String?
        parent = doc.rev.presence
        if parent
          leaf = cnn.query_one?("SELECT 1 FROM docs WHERE id = ? AND rev = ? AND leaf = 1", doc.id, parent, as: Int64)
          return unless leaf
        elsif winner = cnn.query_one?("SELECT rev, deleted FROM docs WHERE id = ? AND winner = 1", doc.id, as: {String, Int64})
          parent, deleted = winner
          return if deleted == 0
        end

        edited = clone_doc(doc)
        edited.rev = parent
        rev = edited.next_rev
        store_doc(cnn, edited, rev, [parent].compact)
        rev
      end

      private def edit_attachments(id : String, rev : String, &) : String
        with_tx do |cnn|
          existing = live_leaf(cnn, id, rev)
          attachments = existing["_attachments"]?.try(&.as_h?) || {} of String => JSON::Any
          yield attachments
          existing["_attachments"] = JSON::Any.new(attachments)
          new_rev = existing.next_rev
          store_doc(cnn, existing, new_rev, [rev])
          new_rev
        end
      end

      # Ancestor revisions named by the document's `_revisions`, newest first.
      private def ancestors_of(doc : Document) : Array(String)
        revisions = doc["_revisions"]?.try(&.as_h?)
        ids = revisions.try(&.["ids"]?).try(&.as_a?)
        start = revisions.try(&.["start"]?).try(&.as_i?)
        return [] of String unless ids && start
        ids.skip(1).map_with_index(1) { |hash, i| "#{start - i}-#{hash.as_s}" }
      end

      private def revisions_json(id : String, rev : String) : JSON::Any
        revs = @db.query_all(<<-SQL, rev, id, REVS_LIMIT - 1, as: String)
          WITH RECURSIVE chain(rev, depth) AS (
            SELECT ?, 0
            UNION ALL
            SELECT r.parent_rev, c.depth + 1
            FROM chain c JOIN revs r ON r.id = ? AND r.rev = c.rev
            WHERE r.parent_rev IS NOT NULL AND c.depth < ?
          )
          SELECT rev FROM chain ORDER BY depth
          SQL
        JSON::Any.new({
          "start" => JSON::Any.new(DocumentHelper.rev_num(rev).to_i64),
          "ids"   => JSON::Any.new(revs.map { |entry| JSON::Any.new(entry.split("-", 2).last) }),
        } of String => JSON::Any)
      end

      # Stores *doc* as revision *rev* descending from *ancestors* (newest first) and
      # re-elects the winner. *doc* itself is not modified.
      private def store_doc(cnn : Conn, doc : Document, rev : String, ancestors : Array(String))
        id = doc.id
        link_ancestors(cnn, id, rev, ancestors)

        known = cnn.scalar("SELECT COUNT(*) FROM docs WHERE id = ? AND rev = ?", id, rev).as(Int64) > 0
        unless known
          stored = clone_doc(doc)
          stored.rev = rev
          stored.json_unmapped.delete("_revisions")
          extract_inline_attachments(cnn, stored)

          seq = cnn.exec("INSERT INTO update_seq (doc_id, doc_rev) VALUES (?, ?)", id, rev).last_insert_id
          cnn.exec(<<-SQL, id, rev, seq, stored.deleted? ? 1 : 0, stored.to_json, id, rev)
            INSERT INTO docs (id, rev, seq, deleted, body, leaf)
            VALUES (?, ?, ?, ?, ?, NOT EXISTS (SELECT 1 FROM revs WHERE id = ? AND parent_rev = ?))
            SQL
        end

        elect_winner(cnn, id)
        prune_attachments(cnn, id)
      end

      # Records the chain *rev* → *ancestors* in `revs` and clears their `leaf` flag.
      private def link_ancestors(cnn : Conn, id : String, rev : String, ancestors : Array(String))
        chain = [rev] + ancestors
        chain.each_with_index do |entry, i|
          cnn.exec("UPDATE docs SET leaf = 0 WHERE id = ? AND rev = ? AND leaf = 1", id, entry) if i > 0
          known_parent = cnn.query_one?("SELECT parent_rev FROM revs WHERE id = ? AND rev = ?", id, entry, as: String?)
          break if known_parent # everything older is already linked
          cnn.exec(<<-SQL, id, entry, chain[i + 1]?)
            INSERT INTO revs (id, rev, parent_rev) VALUES (?, ?, ?)
            ON CONFLICT (id, rev) DO UPDATE SET parent_rev = excluded.parent_rev
            SQL
        end
      end

      private def elect_winner(cnn : Conn, id : String)
        cnn.exec("UPDATE docs SET winner = 0 WHERE id = ? AND winner = 1", id)
        cnn.exec(<<-SQL, id, id)
          UPDATE docs SET winner = 1 WHERE id = ? AND rev = (
            SELECT rev FROM docs WHERE id = ? AND leaf = 1
            ORDER BY deleted, CAST(rev AS INTEGER) DESC, rev DESC LIMIT 1
          )
          SQL
      end

      private def clone_doc(doc : Document) : Document
        Document.from_json(doc.to_json)
      end

      # Moves inline attachment data of *doc* into the `attachments` table, leaving
      # stubs whose `digest` identifies the bytes.
      private def extract_inline_attachments(cnn : Conn, doc : Document)
        attachments = doc["_attachments"]?.try(&.as_h?) || return

        attachments.each do |name, meta|
          fields = meta.as_h? || next
          if inline_data = fields["data"]?.try(&.as_s?)
            bytes = Base64.decode(inline_data)
            type = fields["content_type"]?.try(&.as_s?) || "application/octet-stream"
            digest = "md5-#{Digest::MD5.base64digest(bytes)}"
            cnn.exec(<<-SQL, doc.id, name, digest, type, bytes)
              INSERT OR REPLACE INTO attachments (doc_id, name, digest, content_type, data)
              VALUES (?, ?, ?, ?, ?)
              SQL
            attachments[name] = JSON::Any.new({
              "content_type" => JSON::Any.new(type),
              "digest"       => JSON::Any.new(digest),
              "length"       => JSON::Any.new(bytes.size.to_i64),
              "stub"         => JSON::Any.new(true),
            } of String => JSON::Any)
          elsif !fields.has_key?("digest")
            # A hand-written stub refers to the attachment by name only.
            digest = cnn.query_one?(
              "SELECT digest FROM attachments WHERE doc_id = ? AND name = ? ORDER BY rowid DESC LIMIT 1",
              doc.id, name, as: String
            )
            fields["digest"] = JSON::Any.new(digest) if digest.presence
          end
        end
      end

      # Deletes attachment bytes that no leaf revision refers to any more.
      private def prune_attachments(cnn : Conn, id : String)
        blobs = cnn.query_all("SELECT name, digest FROM attachments WHERE doc_id = ?", id, as: {String, String})
        return if blobs.empty?

        used = Set({String, String}).new
        cnn.query_all("SELECT body FROM docs WHERE id = ? AND leaf = 1", id, as: String).each do |body|
          parse_doc(body)["_attachments"]?.try(&.as_h?).try &.each do |name, meta|
            used << {name, stub_digest(meta)}
          end
        end
        blobs.each do |name, digest|
          next if used.includes?({name, digest})
          cnn.exec("DELETE FROM attachments WHERE doc_id = ? AND name = ? AND digest = ?", id, name, digest)
        end
      end

      # Attachments stored by v0.3 have neither a digest in the stub nor in the table.
      private def stub_digest(meta : JSON::Any) : String
        meta.as_h?.try(&.["digest"]?).try(&.as_s?) || ""
      end

      private def attachment_row(cnn : Conn, id : String, name : String, meta : JSON::Any) : {String, Bytes}?
        cnn.query_one?(
          "SELECT content_type, data FROM attachments WHERE doc_id = ? AND name = ? AND digest = ?",
          id, name, stub_digest(meta), as: {String, Bytes}
        )
      end

      private def local_id(id : String) : String
        id.starts_with?("_local/") ? id : "_local/#{id}"
      end

      private def parse_doc(body : String) : Document
        Document.from_json(body)
      end

      # Fetches the stored bytes for every attachment stub on *doc* and inlines
      # them as base64 `data`. Used by `bulk_get` when this adapter is the
      # replication source: downstream targets (notably real CouchDB) have never
      # seen attachments that originated here, so a stub-only `_attachments`
      # entry is rejected with `412 missing_stub`. Replicating the full bytes on
      # every read is simpler and matches what `Adapter::HTTP#bulk_get` already
      # does for the same reason.
      private def inline_attachment_stubs(doc : Document)
        attachments = doc["_attachments"]?.try(&.as_h?) || return
        updated = false

        attachments.each do |attname, meta|
          meta_h = meta.as_h? || next
          next if meta_h["data"]?                     # already inlined
          next unless meta_h["stub"]?.try(&.as_bool?) # not a stub

          row = attachment_row(@db, doc.id, attname, meta)
          next unless row
          ct, data = row

          attachments[attname] = JSON::Any.new({
            "content_type" => JSON::Any.new(ct),
            "data"         => JSON::Any.new(Base64.strict_encode(data)),
            "length"       => JSON::Any.new(data.size.to_i64),
          } of String => JSON::Any)
          updated = true
        end

        doc["_attachments"] = JSON::Any.new(attachments) if updated
      end
    end
  end
end
