require "http/server"
require "./spec_helper"

# Runs a server that records each request line and answers with *body*.
private def with_server(body : Bytes, content_type : String, & : CouchDB::Adapter::HTTP, Array(String) -> _)
  requests = [] of String
  server = HTTP::Server.new do |context|
    requests << "#{context.request.method} #{context.request.resource}"
    context.response.content_type = content_type
    context.response.write(body)
  end
  port = server.bind_unused_port.port
  spawn { server.listen }
  yield CouchDB::Adapter::HTTP.new("http://127.0.0.1:#{port}/db"), requests
ensure
  server.try(&.close)
end

describe CouchDB::Adapter::HTTP do
  it "returns the bytes of an attachment as they are, whatever its charset" do
    latin1 = Bytes[0x67, 0x72, 0xfc, 0x6e]
    with_server(latin1, "text/plain; charset=iso-8859-1") do |adapter, _|
      attachment = adapter.get_attachment("doc", "colour.txt")
      attachment[:data].should eq(latin1)
      attachment[:content_type].should eq("text/plain; charset=iso-8859-1")
    end
  end

  # CouchDB redirects a GET with an encoded slash after `_design`
  it "keeps the slash in the path of a design document" do
    with_server(%({"_id":"_design/a/b"}).to_slice, "application/json") do |adapter, requests|
      adapter.get("_design/a/b")
      adapter.get_attachment("_design/a/b", "x/y")
      requests.should eq(["GET /db/_design/a%2Fb", "GET /db/_design/a%2Fb/x%2Fy"])
    end
  end

  it "encodes the ID of a local document" do
    with_server(%({"_id":"_local/a b?c"}).to_slice, "application/json") do |adapter, requests|
      adapter.get_local("a b?c")
      requests.should eq(["GET /db/_local/a%20b%3Fc"])
    end
  end
end
