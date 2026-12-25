require "./database"

module CouchDB
  # A `Database` backed by a local SQLite file that continuously syncs with a
  # remote CouchDB in both directions. All reads operate on the local store for
  # low latency and offline capability.
  #
  # The local file can be deleted at any time; the next start pulls everything again.
  # Local changes that were not pushed yet are lost with it.
  #
  # Two write modes are available:
  #
  # - **local** (default): `put`/`remove` write to local SQLite; background
  #   fibers push changes to the remote and pull remote changes down.
  # - **upstream**: all document and attachment writes go to the remote and block
  #   until the change has been replicated to local (via the pull fiber). Reads
  #   always come from local.
  #
  # Use `Database.local_replica` to create instances.
  #
  # ```
  # db = CouchDB::Database.local_replica("notes.db",
  #   "https://user:pass@mycouch.example.com/notes")
  # db.on_sync_error { |dir, ex| Log.error { "#{dir}: #{ex.message}" } }
  # db.put(note)     # writes locally; background push syncs to remote
  # db.get("note-1") # reads from local
  # db.close         # stops sync fibers, closes both adapters
  # ```
  class LocalReplica < Database
    # Callback invoked when a background replication run fails.
    # The first argument is `"push"` or `"pull"`; the second is the exception.
    alias SyncErrorCallback = Proc(String, Exception, Nil)

    UPSTREAM_WAIT_INTERVAL = 10.milliseconds
    UPSTREAM_WAIT_TIMEOUT  = 5000.milliseconds
    SYNC_INITIAL_BACKOFF   = 1.second
    SYNC_MAX_BACKOFF       = 60.seconds
    # How long `close` waits for a replication run in progress.
    CLOSE_TIMEOUT = 5.seconds

    @remote : Database
    @stop = Channel(Nil).new
    @done = Channel(Nil).new(2)
    @sync_fibers = [] of Fiber
    @write_upstream : Bool
    @on_sync_error : SyncErrorCallback?
    @sync_initial_backoff : Time::Span
    @sync_max_backoff : Time::Span

    # Registers a block called when a background sync run fails.
    def on_sync_error(&block : String, Exception -> Nil)
      @on_sync_error = block
    end

    # :nodoc: Use `Database.local_replica` instead.
    def initialize(
      local_path : String,
      remote_url : String,
      heartbeat : Int32 = 2000,
      write_upstream : Bool = false,
      sync_initial_backoff : Time::Span = SYNC_INITIAL_BACKOFF,
      sync_max_backoff : Time::Span = SYNC_MAX_BACKOFF,
    )
      super(local_path)
      @remote = Database.new(remote_url)
      @write_upstream = write_upstream
      @sync_initial_backoff = sync_initial_backoff
      @sync_max_backoff = sync_max_backoff
      start_sync(heartbeat)
    end

    # -------------------------------------------------------------------------
    # Remote configuration
    # -------------------------------------------------------------------------

    # Assigns the TLS client context used for the remote. See `Database#tls=`.
    def tls=(ctx : OpenSSL::SSL::Context::Client)
      @remote.tls = ctx
    end

    # Sets Bearer token authentication for the remote. See `Database#bearer_token=`.
    def bearer_token=(token : String)
      @remote.bearer_token = token
    end

    # Registers a before-request interceptor for the remote.
    def on_request(&block : ::HTTP::Request -> Nil)
      @remote.on_request { |req| block.call(req) }
    end

    # Registers an after-response interceptor for the remote.
    def on_response(&block : ::HTTP::Client::Response -> ::HTTP::Client::Response)
      @remote.on_response { |resp| block.call(resp) }
    end

    # Registers a conflict resolver for `put`, wherever it writes to.
    def on_conflict(&block : Document, Document -> Document?)
      @put_conflict_resolver = block
      @remote.on_conflict { |existing, attempted| block.call(existing, attempted) }
    end

    # Registers a conflict resolver for `remove`, wherever it writes to.
    def on_remove_conflict(&block : Document, String -> Bool?)
      @remove_conflict_resolver = block
      @remote.on_remove_conflict { |existing, rev| block.call(existing, rev) }
    end

    # -------------------------------------------------------------------------
    # Upstream write overrides (only active when write_upstream: true)
    # -------------------------------------------------------------------------

    # In upstream mode: writes to the remote and blocks until the change has
    # replicated to local. In local mode: delegates to `super` (local SQLite).
    def put(doc : Document) : NamedTuple(ok: Bool, id: String, rev: String)
      return super unless @write_upstream
      result = @remote.put(doc)
      wait_for_local({result[:id] => [result[:rev]]})
      result
    end

    # In upstream mode: removes on the remote and blocks until the result has
    # replicated to local. In local mode: delegates to `super`.
    def remove(id : String, rev : String) : NamedTuple(ok: Bool)
      return super unless @write_upstream
      result = @remote.remove(id, rev)
      # The remote may still have a live conflicting revision, which then wins.
      expected = current_rev(@remote, id)
      wait_until("removal of #{id}") { current_rev(@adapter, id) == expected }
      result
    end

    # In upstream mode: writes to the remote and blocks until all accepted documents
    # have replicated to local. In local mode: delegates to `super`.
    def bulk_docs(docs : Array(Document), new_edits : Bool = true) : Array(NamedTuple(id: String, rev: String, ok: Bool))
      return super unless @write_upstream
      results = @remote.bulk_docs(docs, new_edits)
      written = results.select(&.[:ok]).group_by(&.[:id]).transform_values(&.map(&.[:rev]))
      wait_for_local(written)
      results
    end

    # In upstream mode: stores the attachment on the remote and blocks until it has
    # replicated to local. In local mode: delegates to `super`.
    def put_attachment(id : String, attname : String, rev : String,
                       data : Bytes, content_type : String) : NamedTuple(ok: Bool, id: String, rev: String)
      return super unless @write_upstream
      result = @remote.put_attachment(id, attname, rev, data, content_type)
      wait_for_local({result[:id] => [result[:rev]]})
      result
    end

    # In upstream mode: deletes the attachment on the remote and blocks until that has
    # replicated to local. In local mode: delegates to `super`.
    def delete_attachment(id : String, attname : String, rev : String) : NamedTuple(ok: Bool, id: String, rev: String)
      return super unless @write_upstream
      result = @remote.delete_attachment(id, attname, rev)
      wait_for_local({result[:id] => [result[:rev]]})
      result
    end

    # -------------------------------------------------------------------------
    # Lifecycle
    # -------------------------------------------------------------------------

    # Stops the background sync fibers and closes both the local and remote adapters.
    # Waits up to `CLOSE_TIMEOUT` for a replication run in progress to finish.
    def close
      unless @stop.closed?
        @stop.close
        wait_for_fibers unless @sync_fibers.includes?(Fiber.current)
      end
      super # closes local SQLite
      @remote.close
    end

    private def wait_for_fibers
      deadline = Time.instant + CLOSE_TIMEOUT
      @sync_fibers.size.times do
        select
        when @done.receive
        when timeout({deadline - Time.instant, Time::Span.zero}.max)
          return
        end
      end
    end

    # -------------------------------------------------------------------------
    # Background sync
    # -------------------------------------------------------------------------

    private def start_sync(heartbeat : Int32)
      @sync_fibers << spawn_sync_fiber("push", @adapter, @remote.adapter, heartbeat.milliseconds)
      @sync_fibers << spawn_sync_fiber("pull", @remote.adapter, @adapter, heartbeat.milliseconds)
    end

    private def spawn_sync_fiber(direction : String, source : Adapter, target : Adapter, heartbeat : Time::Span) : Fiber
      spawn do
        backoff = @sync_initial_backoff
        until @stop.closed?
          begin
            session = Replication::Replicator.new(source, target).replicate
            unless session.ok?
              raise(session.exception || ReplicationError.new(session.error || "replication failed"))
            end
            backoff = @sync_initial_backoff
            wait_for_change(source, session.last_seq, heartbeat)
          rescue ex : Exception
            break if @stop.closed?
            notify_error(direction, ex)
            pause(backoff)
            backoff = {backoff * 2, @sync_max_backoff}.min
          end
        end
      ensure
        @done.send(nil)
      end
    end

    # Polls *source* until it has a change after *since* or the replica is closed.
    private def wait_for_change(source : Adapter, since : String, heartbeat : Time::Span)
      until @stop.closed?
        return unless source.changes(since, 1, false)[:results].empty?
        pause(heartbeat)
      end
    end

    # Sleeps for *span*, returning early when the replica is closed.
    private def pause(span : Time::Span)
      select
      when @stop.receive?
      when timeout(span)
      end
    end

    private def notify_error(direction : String, ex : Exception)
      Log.warn { "#{direction}: #{ex.message}" }
      @on_sync_error.try(&.call(direction, ex))
    end

    # -------------------------------------------------------------------------
    # Upstream-write helpers
    # -------------------------------------------------------------------------

    # Blocks until the local database knows all of *id_revs*.
    private def wait_for_local(id_revs : Hash(String, Array(String)))
      wait_until("replication of #{id_revs.keys.join(", ")}") { @adapter.revs_diff(id_revs).empty? }
    end

    private def wait_until(what : String, &)
      deadline = Time.instant + UPSTREAM_WAIT_TIMEOUT
      until yield
        raise Error.new("Timeout waiting for local #{what}") if Time.instant >= deadline
        sleep UPSTREAM_WAIT_INTERVAL
      end
    end

    # Winning revision of *id*, or `nil` when it is missing or deleted.
    private def current_rev(db : Adapter, id : String) : String?
      db.get(id).rev
    rescue NotFound
      nil
    end
  end
end
