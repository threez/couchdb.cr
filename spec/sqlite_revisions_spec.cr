require "base64"
require "file_utils"
require "./spec_helper"

private def mem : CouchDB::Adapter::SQLite
  CouchDB::Adapter::SQLite.new(":memory:")
end

private def rdoc(id : String, rev : String? = nil, **fields) : CouchDB::Document
  doc = CouchDB::Document.new
  doc.id = id
  doc.rev = rev
  fields.each { |key, value| doc[key.to_s] = JSON::Any.new(value) }
  doc
end

# A replicated document at *rev* whose ancestry is *ids* (newest first, hashes only).
private def replicated(id : String, start : Int32, ids : Array(String), **fields) : CouchDB::Document
  doc = rdoc(id, "#{start}-#{ids.first}", **fields)
  doc["_revisions"] = JSON.parse({"start" => start, "ids" => ids}.to_json)
  doc
end

private def with_attachment(doc : CouchDB::Document, data : String) : CouchDB::Document
  doc["_attachments"] = JSON.parse({
    "f.txt" => {"content_type" => "text/plain", "data" => Base64.strict_encode(data)},
  }.to_json)
  doc
end

describe CouchDB::Adapter::SQLite do
  describe "deleted documents" do
    it "hides them from all_docs, find and query" do
      db = CouchDB::Database.new(":memory:")
      rev = db.put(rdoc("a"))[:rev]
      db.put(rdoc("b"))
      db.remove("a", rev)

      result = db.all_docs
      result[:rows].map(&.["id"].as_s).should eq(["b"])
      result[:total_rows].should eq(1)
      db.find(JSON.parse("{}"))[:docs].size.should eq(1)
      db.query { |doc, emit| emit.call(JSON::Any.new(doc.id), nil) }[:total_rows].should eq(1)
    end

    it "can be recreated without a rev, extending the tombstone" do
      db = mem
      rev = db.put(rdoc("a", v: "1"))[:rev]
      db.remove("a", rev)
      db.put(rdoc("a", v: "2"))[:rev].should start_with("3-")
      db.get("a")["v"].as_s.should eq("2")
    end

    it "can be recreated through bulk_docs" do
      db = mem
      db.remove("a", db.put(rdoc("a"))[:rev])
      db.bulk_docs([rdoc("a", v: "2")]).first[:ok].should be_true
      db.get("a")["v"].as_s.should eq("2")
    end

    it "honours _deleted: true on put" do
      db = mem
      doc = rdoc("a", db.put(rdoc("a"))[:rev])
      doc.deleted = true
      db.put(doc)
      expect_raises(CouchDB::NotFound) { db.get("a") }
      db.info[:doc_count].should eq(0)
    end
  end

  describe "winning revision" do
    it "prefers the higher generation over the later arrival" do
      db = mem
      rev = db.put(rdoc("a", v: "1"))[:rev]
      db.put(rdoc("a", rev, v: "2"))
      db.bulk_docs([rdoc("a", "1-zzz", v: "late")], new_edits: false)
      db.get("a")["v"].as_s.should eq("2")
    end

    it "compares generations numerically" do
      db = mem
      db.bulk_docs([rdoc("a", "10-aaa", v: "ten"), rdoc("a", "9-bbb", v: "nine")], new_edits: false)
      db.get("a")["v"].as_s.should eq("ten")
    end

    it "prefers a live leaf over a deleted one" do
      db = mem
      tombstone = rdoc("a", "5-aaa")
      tombstone.deleted = true
      db.bulk_docs([rdoc("a", "1-bbb", v: "live"), tombstone], new_edits: false)
      db.get("a")["v"].as_s.should eq("live")
    end

    it "supersedes the parent when a replicated child carries _revisions" do
      db = mem
      db.bulk_docs([rdoc("a", "1-aaa")], new_edits: false)
      tombstone = replicated("a", 3, ["ccc", "bbb", "aaa"])
      tombstone.deleted = true
      db.bulk_docs([tombstone], new_edits: false)
      expect_raises(CouchDB::NotFound) { db.get("a") }
    end

    it "does not resurrect an ancestor that arrives after its descendant" do
      db = mem
      tombstone = replicated("a", 2, ["bbb", "aaa"])
      tombstone.deleted = true
      db.bulk_docs([tombstone], new_edits: false)
      db.bulk_docs([rdoc("a", "1-aaa")], new_edits: false)
      expect_raises(CouchDB::NotFound) { db.get("a") }
    end

    it "lists all leaves in changes and lets a losing one be removed" do
      db = mem
      db.bulk_docs([rdoc("a", "1-aaa", v: "lose"), rdoc("a", "1-bbb", v: "win")], new_edits: false)
      changes = db.changes[:results]
      changes.size.should eq(1)
      changes.first["changes"].as_a.map(&.["rev"].as_s).should eq(["1-bbb", "1-aaa"])

      db.remove("a", "1-aaa")
      db.get("a").rev.should eq("1-bbb")
    end
  end

  describe "revision history" do
    it "bulk_get returns _revisions" do
      db = mem
      first = db.put(rdoc("a"))[:rev]
      second = db.put(rdoc("a", first, v: "2"))[:rev]
      revisions = db.bulk_get([{id: "a", rev: second}]).first["_revisions"]
      revisions["start"].as_i.should eq(2)
      revisions["ids"].as_a.map(&.as_s).should eq([second, first].map(&.split("-").last))
    end

    it "does not store _revisions in the document" do
      db = mem
      db.bulk_docs([replicated("a", 2, ["bbb", "aaa"])], new_edits: false)
      db.get("a")["_revisions"]?.should be_nil
      db.revs_diff({"a" => ["1-aaa", "2-bbb"]}).should be_empty
    end

    it "ignores a revision it already has" do
      db = mem
      2.times { db.bulk_docs([rdoc("a", "1-aaa")], new_edits: false) }
      db.info[:update_seq].should eq(1)
    end
  end

  describe "changes" do
    it "reports each document once, at its latest seq" do
      db = mem
      rev = db.put(rdoc("a"))[:rev]
      db.put(rdoc("b"))
      db.put(rdoc("a", rev, v: "2"))
      db.changes[:results].map(&.["id"].as_s).should eq(["b", "a"])
    end

    it "allows database access from inside changes_feed" do
      db = mem
      db.put(rdoc("a", v: "1"))
      seen = nil
      db.changes_feed(heartbeat: 10) do |change|
        seen = db.get(change["id"].as_s)["v"].as_s
        break
      end
      seen.should eq("1")
    end
  end

  describe "attachments" do
    it "does not modify the caller's document" do
      doc = with_attachment(rdoc("a"), "hi")
      before = doc.to_json
      mem.put(doc)
      doc.to_json.should eq(before)
    end

    it "keeps the bytes of conflicting revisions apart" do
      db = mem
      db.bulk_docs([with_attachment(rdoc("a", "1-bbb"), "win"), with_attachment(rdoc("a", "1-aaa"), "lose")], new_edits: false)
      String.new(db.get_attachment("a", "f.txt")[:data]).should eq("win")
      loser = db.bulk_get([{id: "a", rev: "1-aaa"}]).first
      Base64.decode_string(loser["_attachments"]["f.txt"]["data"].as_s).should eq("lose")
    end

    it "drops attachments missing from an update" do
      db = mem
      rev = db.put(with_attachment(rdoc("a"), "hi"))[:rev]
      db.put(rdoc("a", rev))
      expect_raises(CouchDB::NotFound) { db.get_attachment("a", "f.txt") }
    end
  end

  describe "migration from v0.3" do
    it "keeps visible documents, tombstones and attachments" do
      path = File.tempname("couchdb-legacy", ".db")
      begin
        DB.open("sqlite3:#{path}") do |raw|
          raw.exec "CREATE TABLE docs (id TEXT NOT NULL, rev TEXT NOT NULL, seq INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0, body TEXT NOT NULL, PRIMARY KEY (id, rev))"
          raw.exec "CREATE TABLE revs (id TEXT NOT NULL, rev TEXT NOT NULL, parent_rev TEXT, PRIMARY KEY (id, rev))"
          raw.exec "CREATE TABLE local_docs (id TEXT PRIMARY KEY, body TEXT NOT NULL)"
          raw.exec "CREATE TABLE update_seq (seq INTEGER PRIMARY KEY AUTOINCREMENT, doc_id TEXT NOT NULL, doc_rev TEXT NOT NULL)"
          raw.exec "CREATE TABLE attachments (doc_id TEXT NOT NULL, name TEXT NOT NULL, content_type TEXT NOT NULL DEFAULT 'application/octet-stream', data BLOB NOT NULL, PRIMARY KEY (doc_id, name))"
          stub = %("_attachments":{"f.txt":{"content_type":"text/plain","length":2,"stub":true}})
          [
            {"live", "1-aaa", 0, %({"_id":"live","_rev":"1-aaa","v":"old"})},
            {"live", "2-bbb", 0, %({"_id":"live","_rev":"2-bbb","v":"new",#{stub}})},
            {"gone", "1-aaa", 0, %({"_id":"gone","_rev":"1-aaa"})},
            {"gone", "2-bbb", 1, %({"_id":"gone","_rev":"2-bbb","_deleted":true})},
          ].each_with_index(1) do |(id, rev, deleted, body), seq|
            raw.exec "INSERT INTO docs VALUES (?, ?, ?, ?, ?)", id, rev, seq, deleted, body
            raw.exec "INSERT INTO revs VALUES (?, ?, NULL)", id, rev
            raw.exec "INSERT INTO update_seq (doc_id, doc_rev) VALUES (?, ?)", id, rev
          end
          raw.exec "INSERT INTO attachments VALUES ('live', 'f.txt', 'text/plain', ?)", "hi".to_slice
        end

        2.times do # the second open must not migrate again
          db = CouchDB::Adapter::SQLite.new(path)
          db.all_docs[:rows].map(&.["id"].as_s).should eq(["live"])
          db.get("live")["v"].as_s.should eq("new")
          expect_raises(CouchDB::NotFound) { db.get("gone") }
          String.new(db.get_attachment("live", "f.txt")[:data]).should eq("hi")
          db.info[:update_seq].should eq(4)
          db.close
        end

        db = CouchDB::Adapter::SQLite.new(path)
        db.put(rdoc("live", "2-bbb", v: "newer"))[:rev].should start_with("3-")
        db.get("live")["v"].as_s.should eq("newer")
        db.close
      ensure
        FileUtils.rm_rf(path)
      end
    end
  end
end
