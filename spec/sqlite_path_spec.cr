require "./spec_helper"
require "file_utils"

private def in_tempdir(&)
  dir = File.tempname("couchdb-path")
  Dir.mkdir(dir)
  begin
    yield dir
  ensure
    FileUtils.rm_rf(dir)
  end
end

private def store(path : String, id : String)
  db = CouchDB::Database.new(path)
  db.put(CouchDB::Document.from_json(%({"_id":"#{id}"})))
ensure
  db.try(&.close)
end

private def doc_count(path : String) : Int64
  db = CouchDB::Database.new(path)
  db.info[:doc_count]
ensure
  db.try(&.close)
end

describe "SQLite file names" do
  it "opens exactly the given file" do
    in_tempdir do |dir|
      names = ["c#1.db", "c#2.db", "a+b.db", "a b.db", "q?x=1.db", "p%20q.db", "100%.db", "x:y.db", "n&m.db", "ü.db"]
      names.each { |name| store("#{dir}/#{name}", name.to_slice.hexstring) }
      Dir.children(dir).sort!.should eq(names.sort)
      names.each { |name| doc_count("#{dir}/#{name}").should eq(1) }
    end
  end

  {"c#1.db" => "c", "a+b.db" => "a b.db", "p%20q.db" => "p q.db"}.each do |name, legacy|
    it "does not start #{name} empty when an older version stored it in #{legacy}" do
      in_tempdir do |dir|
        store("#{dir}/seed.db", "old")
        File.rename("#{dir}/seed.db", "#{dir}/#{legacy}")

        error = expect_raises(CouchDB::Error, "#{dir}/#{legacy}") { CouchDB::Database.new("#{dir}/#{name}") }
        error.message.to_s.should contain("#{dir}/#{name}")
        Dir.children(dir).should eq([legacy])

        File.rename("#{dir}/#{legacy}", "#{dir}/#{name}")
        doc_count("#{dir}/#{name}").should eq(1)
      end
    end
  end

  it "starts a new database next to the old file once an empty file exists" do
    in_tempdir do |dir|
      store("#{dir}/a b.db", "other")
      File.touch("#{dir}/a+b.db")
      doc_count("#{dir}/a+b.db").should eq(0)
      doc_count("#{dir}/a b.db").should eq(1)
    end
  end

  it "ignores a file that is no database of this library" do
    in_tempdir do |dir|
      File.write("#{dir}/c", "just some text")
      doc_count("#{dir}/c#1.db").should eq(0)
      File.read("#{dir}/c").should eq("just some text")
    end
  end
end
