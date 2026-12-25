require "base64"
require "http/server"
require "../spec_helper"

# Minimal in-process CouchDB 3.x look-alike for exercising `Adapter::HTTP` without
# a live server. Documents live in an `Adapter::SQLite`; the wire format mimics
# CouchDB where it differs from goydb: opaque `N-g1AAA` sequences, and
# `_bulk_docs` with `new_edits: false` listing only the failures.
class FakeCouchDB
  getter store : CouchDB::Adapter::SQLite = CouchDB::Adapter::SQLite.new(":memory:")
  # Every request as `"METHOD /path?query"`.
  getter requests = [] of String
  # Authorization header of the most recent request.
  getter last_auth : String? = nil
  # Document IDs that `_bulk_docs` rejects as forbidden.
  getter reject_ids = Set(String).new

  # When set, requests without this Authorization header get a 401.
  property required_auth : String? = nil

  @port : Int32

  def initialize
    @server = HTTP::Server.new { |context| handle(context) }
    @port = @server.bind_tcp("127.0.0.1", 0).port
    server = @server
    spawn { server.listen }
  end

  def self.run(&)
    fake = new
    begin
      yield fake
    ensure
      fake.close
    end
  end

  def url : String
    "http://127.0.0.1:#{@port}/fake"
  end

  def close
    @server.close
  end

  private def handle(context : HTTP::Server::Context)
    request = context.request
    @requests << "#{request.method} #{request.resource}"
    @last_auth = request.headers["Authorization"]?
    return fail(context, 401, "unauthorized") if @required_auth && @required_auth != @last_auth
    response = context.response
    response.content_type = "application/json"
    body = request.body.try(&.gets_to_end) || ""
    parts = request.path.lchop("/fake").lchop("/").split("/").map { |part| URI.decode(part) }
    response.print(route(request, parts, body))
  rescue CouchDB::NotFound
    fail(context, 404, "not_found")
  rescue CouchDB::Conflict
    fail(context, 409, "conflict")
  end

  private def fail(context, status : Int32, error : String)
    context.response.status_code = status
    context.response.print({"error" => error, "reason" => error}.to_json)
  end

  private def route(request, parts : Array(String), body : String) : String
    case parts.first
    when ""           then info
    when "_changes"   then changes(request.query_params)
    when "_all_docs"  then @store.all_docs(include_docs: true).to_json
    when "_revs_diff" then @store.revs_diff(Hash(String, Array(String)).from_json(body)).to_json
    when "_bulk_get"  then bulk_get(body)
    when "_bulk_docs" then bulk_docs(body)
    when "_local"     then local(request, "_local/#{parts[1]}", body)
    else
      parts.size > 1 ? attachment(request, parts, body) : document(request, parts.first, body)
    end
  end

  private def info : String
    info = @store.info
    {"db_name" => "fake", "doc_count" => info[:doc_count], "update_seq" => opaque(info[:update_seq])}.to_json
  end

  private def opaque(seq) : String
    "#{seq}-g1AAA"
  end

  private def changes(params : URI::Params) : String
    result = @store.changes(params["since"].split("-").first, params["limit"]?.try(&.to_i))
    rows = result[:results].map do |row|
      fields = row.as_h.dup
      fields["seq"] = JSON::Any.new(opaque(row["seq"].as_s))
      fields
    end
    {"last_seq" => opaque(result[:last_seq]), "results" => rows}.to_json
  end

  private def bulk_get(body : String) : String
    results = JSON.parse(body)["docs"].as_a.map do |pair|
      docs = @store.bulk_get([{id: pair["id"].as_s, rev: pair["rev"].as_s}])
      {"id" => pair["id"].as_s, "docs" => docs.map { |doc| {"ok" => doc} }}
    end
    {"results" => results}.to_json
  end

  private def bulk_docs(body : String) : String
    payload = JSON.parse(body)
    new_edits = payload["new_edits"].as_bool
    docs = Array(CouchDB::Document).from_json(payload["docs"].to_json)
    rejected, accepted = docs.partition { |doc| @reject_ids.includes?(doc.id) }
    written = @store.bulk_docs(accepted, new_edits)
    failures = rejected.map { |doc| {"id" => doc.id, "error" => "forbidden", "reason" => "rejected"} }
    return failures.to_json unless new_edits
    String.build do |io|
      JSON.build(io) do |json|
        json.array do
          written.each(&.to_json(json))
          failures.each(&.to_json(json))
        end
      end
    end
  end

  private def local(request, id : String, body : String) : String
    return @store.get_local(id).to_json if request.method == "GET"
    @store.put_local(CouchDB::Document.from_json(body)).to_json
  end

  private def document(request, id : String, body : String) : String
    case request.method
    when "GET" then @store.get(id).to_json
    when "PUT" then @store.put(CouchDB::Document.from_json(body)).to_json
    else            @store.remove(id, request.query_params["rev"]).to_json
    end
  end

  private def attachment(request, parts : Array(String), body : String) : String
    id, name = parts
    case request.method
    when "PUT"
      type = request.headers["Content-Type"]
      @store.put_attachment(id, name, request.query_params["rev"], body.to_slice, type).to_json
    when "DELETE"
      @store.delete_attachment(id, name, request.query_params["rev"]).to_json
    else
      String.new(@store.get_attachment(id, name)[:data])
    end
  end
end
