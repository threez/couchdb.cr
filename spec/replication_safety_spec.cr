require "./spec_helper"
require "./support/fake_couchdb"

private def sdoc(id : String, rev : String? = nil, **fields) : CouchDB::Document
  doc = CouchDB::Document.new
  doc.id = id
  doc.rev = rev
  fields.each { |key, value| doc[key.to_s] = JSON::Any.new(value) }
  doc
end

private def mem_database : CouchDB::Database
  CouchDB::Database.new(":memory:")
end

private def wait_until(timeout = 3.seconds, &) : Bool
  deadline = Time.instant + timeout
  while Time.instant < deadline
    return true if yield
    sleep 10.milliseconds
  end
  false
end

describe CouchDB::Replication::Replicator do
  it "retries documents whose write failed, without blocking the others" do
    FakeCouchDB.run do |fake|
      local = mem_database
      local.put(sdoc("bad"))
      150.times { |i| local.put(sdoc("ok#{i}")) }
      fake.reject_ids << "bad"

      session = local.replicate_to(CouchDB::Database.new(fake.url))
      session.ok?.should be_false
      session.error.to_s.should contain("1 document")
      session.doc_write_failures.should eq(1)
      session.docs_written.should eq(150)
      fake.store.info[:doc_count].should eq(150)

      fake.reject_ids.clear
      retried = local.replicate_to(CouchDB::Database.new(fake.url))
      retried.ok?.should be_true
      retried.docs_written.should eq(1)
      fake.store.get("bad").id.should eq("bad")
    end
  end

  it "does not let a filtered run hide documents from a full run" do
    source, target = mem_database, mem_database
    source.put(sdoc("keep", type: "a"))
    source.put(sdoc("skip", type: "b"))
    source.replicate_to(target, doc_ids: ["keep"])
    source.replicate_to(target, selector: JSON.parse(%({"type": "a"})))
    source.replicate_to(target, filter: ->(doc : CouchDB::Document) { doc.id == "keep" })
    source.replicate_to(target).docs_written.should eq(1)
    target.get("skip").id.should eq("skip")
  end

  it "checkpoints a filter proc only when it has a filter_id" do
    source, target = mem_database, mem_database
    source.put(sdoc("a"))
    none = ->(_doc : CouchDB::Document) { false }
    2.times { source.replicate_to(target, filter: none).docs_read.should eq(0) }
    source.changes[:last_seq].should eq("1")

    calls = 0
    counting = ->(_doc : CouchDB::Document) { calls += 1; false }
    2.times { source.replicate_to(target, filter: counting) }
    calls.should eq(2)
    calls = 0
    2.times { source.replicate_to(target, filter: counting, filter_id: "none") }
    calls.should eq(1)
  end

  it "fully resyncs a deleted and recreated local file" do
    path = File.tempname("couchdb-recreate", ".db")
    begin
      remote = mem_database
      remote.put(sdoc("one"))
      2.times do
        local = CouchDB::Database.new(path)
        CouchDB::Replication::Replicator.new(remote.adapter, local.adapter,
          checkpoint_store: remote.adapter).replicate.ok?.should be_true
        local.get("one").id.should eq("one")
        local.close
        File.delete(path)
      end
    ensure
      File.delete?(path)
    end
  end

  it "resumes with opaque CouchDB sequences" do
    FakeCouchDB.run do |fake|
      fake.store.put(sdoc("a"))
      local = mem_database
      remote = CouchDB::Database.new(fake.url)
      local.replicate_from(remote).last_seq.should eq("1-g1AAA")
      fake.requests.clear
      local.replicate_from(remote).last_seq.should eq("1-g1AAA")
      fake.requests.find!(&.includes?("_changes")).should contain("since=1-g1AAA")
    end
  end

  it "propagates updates and deletes without creating conflicts" do
    FakeCouchDB.run do |fake|
      local = mem_database
      remote = CouchDB::Database.new(fake.url)
      rev = local.put(sdoc("a", v: "1"))[:rev]
      local.replicate_to(remote).ok?.should be_true
      rev = local.put(sdoc("a", rev, v: "2"))[:rev]
      local.replicate_to(remote)
      fake.store.changes[:results].first["changes"].as_a.size.should eq(1)

      local.remove("a", rev)
      local.replicate_to(remote)
      expect_raises(CouchDB::NotFound) { fake.store.get("a") }

      rev = fake.store.put(sdoc("b"))[:rev]
      local.replicate_from(remote)
      fake.store.remove("b", rev)
      local.replicate_from(remote)
      expect_raises(CouchDB::NotFound) { local.get("b") }
    end
  end

  it "converges on the same winner and keeps both conflicting edits" do
    a, b = mem_database, mem_database
    a.put(sdoc("x", v: "A"))
    b.put(sdoc("x", v: "B"))
    a.sync(b)
    a.get("x").rev.should eq(b.get("x").rev)
    a.changes[:results].first["changes"].as_a.size.should eq(2)
    b.changes[:results].first["changes"].should eq(a.changes[:results].first["changes"])
  end
end

describe CouchDB::Adapter::HTTP do
  it "parses the numeric prefix of an opaque update_seq" do
    FakeCouchDB.run do |fake|
      fake.store.put(sdoc("a"))
      CouchDB::Database.new(fake.url).info[:update_seq].should eq(1)
    end
  end

  it "sends JSON-encoded keys and asks for revision history" do
    FakeCouchDB.run do |fake|
      db = CouchDB::Database.new(fake.url)
      key = %(a&b+c"d é)
      db.all_docs(startkey: key)
      query = fake.requests.last.split("?").last
      URI::Params.parse(query)["startkey"].should eq(key.to_json)

      db.bulk_get([{id: "a", rev: "1-a"}])
      fake.requests.last.should contain("revs=true")
      db.changes
      fake.requests.last.should contain("style=all_docs")
    end
  end
end

describe CouchDB::Database do
  it "$elemMatch matches scalar elements with operators" do
    db = mem_database
    doc = sdoc("a")
    doc["n"] = JSON.parse("[1, 10]")
    doc["o"] = JSON.parse(%([{"k": 1}, {"k": 5}]))
    db.put(doc)
    count = ->(json : String) { db.find(JSON.parse(json))[:docs].size }
    count.call(%({"n": {"$elemMatch": {"$gt": 5}}})).should eq(1)
    count.call(%({"n": {"$elemMatch": {"$gt": 10}}})).should eq(0)
    count.call(%({"o": {"$elemMatch": {"k": {"$gt": 4}}}})).should eq(1)
    count.call(%({"o": {"$elemMatch": {"$or": [{"k": 9}, {"k": 5}]}}})).should eq(1)
  end
end

describe CouchDB::Database do
  it "reports a failed pull of sync, even if the push succeeds" do
    FakeCouchDB.run do |fake|
      fake.store.put(sdoc("remote"))
      local = mem_database
      local.put(sdoc("local"))
      remote = CouchDB::Database.new(fake.url)
      remote.on_request { |req| raise IO::Error.new("connection lost") if req.path.ends_with?("/_bulk_get") }

      session = local.sync(remote)
      session.ok?.should be_false
      session.error.should eq("connection lost")
      fake.store.get("local").id.should eq("local")
    end
  end
end

describe CouchDB::LocalReplica do
  it "stops polling and reports nothing after close" do
    FakeCouchDB.run do |fake|
      db = CouchDB::Database.local_replica(":memory:", fake.url, heartbeat: 20)
      errors = [] of String
      db.on_sync_error { |direction, ex| errors << "#{direction}: #{ex.message}" }
      sleep 100.milliseconds
      db.close
      count = fake.requests.size
      sleep 150.milliseconds
      fake.requests.size.should eq(count)
      errors.should be_empty
    end
  end

  it "retries a failed push without waiting for another change" do
    FakeCouchDB.run do |fake|
      fake.reject_ids << "a"
      db = CouchDB::Database.local_replica(":memory:", fake.url, heartbeat: 20,
        sync_initial_backoff: 20.milliseconds, sync_max_backoff: 20.milliseconds)
      failed = false
      db.on_sync_error { |_direction, _ex| failed = true }
      db.put(sdoc("a"))
      wait_until { failed }.should be_true
      fake.reject_ids.clear
      wait_until { fake.store.info[:doc_count] == 1 }.should be_true
      db.close
    end
  end

  it "applies credentials and interceptors to the remote" do
    FakeCouchDB.run do |fake|
      db = CouchDB::Database.local_replica(":memory:", fake.url, heartbeat: 20)
      db.bearer_token = "tok"
      intercepted = false
      db.on_request { |_req| intercepted = true; nil }
      wait_until { fake.last_auth == "Bearer tok" }.should be_true
      intercepted.should be_true
      db.close
    end
  end

  it "reports Unauthorized so the application can refresh its token" do
    FakeCouchDB.run do |fake|
      fake.required_auth = "Bearer fresh"
      fake.store.put(sdoc("a"))
      db = CouchDB::Database.local_replica(":memory:", fake.url, heartbeat: 20,
        sync_initial_backoff: 20.milliseconds, sync_max_backoff: 20.milliseconds)
      db.on_sync_error { |_direction, ex| db.bearer_token = "fresh" if ex.is_a?(CouchDB::Unauthorized) }
      wait_until { db.info[:doc_count] == 1 }.should be_true
      db.close
    end
  end

  it "routes every write to the remote in upstream mode" do
    FakeCouchDB.run do |fake|
      db = CouchDB::Database.local_replica(":memory:", fake.url, heartbeat: 20, write_upstream: true)
      db.on_conflict { |_existing, attempted| attempted }

      rev = db.bulk_docs([sdoc("a")]).first[:rev]
      fake.store.get("a").rev.should eq(rev)
      db.get("a").rev.should eq(rev)

      rev = db.put_attachment("a", "f.txt", rev, "hi".to_slice, "text/plain")[:rev]
      fake.store.get("a").rev.should eq(rev)
      String.new(db.get_attachment("a", "f.txt")[:data]).should eq("hi")
      rev = db.delete_attachment("a", "f.txt", rev)[:rev]
      db.get("a").rev.should eq(rev)

      db.put(sdoc("a", v: "forced"))
      db.get("a")["v"].as_s.should eq("forced")
      fake.store.get("a")["v"].as_s.should eq("forced")

      db.remove("a", db.get("a").rev.to_s)
      expect_raises(CouchDB::NotFound) { db.get("a") }
      db.close
    end
  end
end
