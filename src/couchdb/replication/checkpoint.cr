require "digest/md5"

module CouchDB
  module Replication
    # Manages resumable replication checkpoints stored as `_local/` documents.
    #
    # A checkpoint records the last sequence number successfully replicated. When a
    # replication run is interrupted, the next run reads the checkpoint and resumes
    # from where the previous run left off rather than reprocessing the entire
    # changes feed.
    #
    # By default checkpoints are stored on both the source and the target adapter, and
    # are only trusted when both sides hold the same one. If either database was
    # recreated or restored from a backup, replication starts over; `revs_diff` keeps
    # that cheap. Sequences are opaque strings and are never compared by value.
    #
    # When a *store* adapter is provided, checkpoints are read from and written to
    # that single adapter only.
    class Checkpoint
      CHECKPOINT_PREFIX = "_local/"

      @checkpoint_id : String

      # Creates a checkpoint manager for the given *source* and *target* adapters.
      # The checkpoint document ID is derived from the `Adapter#replication_id` of both
      # sides and from *scope*, which must describe any filtering: runs that see
      # different documents must not share a checkpoint.
      #
      # Pass *store* to pin checkpoint reads and writes to a single adapter.
      def initialize(@source : Adapter, @target : Adapter, @store : Adapter? = nil, @scope : String = "")
        @checkpoint_id = compute_id
      end

      # Returns the sequence number to start from for this replication.
      #
      # Returns `"0"` when no checkpoint exists or the two sides disagree.
      def read : String
        if s = @store
          return read_from(s).try(&.first) || "0"
        end
        source = read_from(@source)
        return "0" unless source && source == read_from(@target)
        source.first
      end

      # Writes *seq* as the new checkpoint.
      # When a *store* adapter was given, writes only to that adapter.
      # Otherwise writes to both source and target.
      # Called by `Replicator` after each successfully processed batch.
      def write(seq : String)
        doc = Document.new
        doc.id = checkpoint_doc_id
        doc["last_seq"] = JSON::Any.new(seq)
        doc["session_id"] = JSON::Any.new(Random::Secure.hex(16))

        if s = @store
          write_to(s, doc)
        else
          write_to(@source, doc)
          write_to(@target, doc)
        end
      end

      # Returns the stored `{last_seq, session_id}`, or `nil` when there is none.
      private def read_from(adapter : Adapter) : {String, String}?
        doc = adapter.get_local(checkpoint_doc_id)
        last_seq = doc["last_seq"]?.try(&.as_s?) || return
        {last_seq, doc["session_id"]?.try(&.as_s?) || ""}
      rescue NotFound
        nil
      end

      private def write_to(adapter : Adapter, doc : Document)
        # Clone per adapter to avoid cross-contaminating the rev field
        updated = Document.from_json(doc.to_json)
        existing = adapter.get_local(checkpoint_doc_id)
        updated.rev = existing.rev
        adapter.put_local(updated)
      rescue NotFound
        adapter.put_local(doc)
      end

      private def checkpoint_doc_id : String
        "#{CHECKPOINT_PREFIX}#{@checkpoint_id}"
      end

      private def compute_id : String
        Digest::MD5.hexdigest([@source.replication_id, @target.replication_id, @scope].to_json)
      end
    end
  end
end
