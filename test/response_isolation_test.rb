# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# A reply must never reach another call than its own, however the call that
# asked for it has ended, and however late the reply comes.
class ResponseIsolationTest < Minitest::Test
  include Interruptions

  ALICE = ["GET", "session:alice"].freeze
  # "$12\r\nalice-secret\r\n" is held after this number of bytes.
  STAGES = { "before the reply" => 0, "in its header" => 2, "in its body" => 9, "before its last byte" => 18 }.freeze

  def setup
    @server = MiniRedis.new
    @server["session:alice"] = "alice-secret"
    @server["session:bob"] = "bob-secret"
    @server["session:carol"] = "carol-secret"
    @pool = config.new_pool(size: 1)
  end

  def teardown
    @pool.close
    @server.stop
  end

  KINDS.each do |kind|
    STAGES.each do |stage, bytes|
      define_method("test_#{kind}_#{stage.tr(" ", "_")}") do
        interrupted_read(kind, bytes)
        assert_next_callers_get_their_own_replies
      end
    end
  end

  # The late reply may come before, during or after the next call, or never.
  def test_the_delay_of_the_late_reply_does_not_matter
    { before: 0, after_a_pause: 0.03, never: nil }.each do |moment, delay|
      gate = interrupted_read(:raise, 0, open: false)
      gate.open if delay
      sleep delay if delay
      assert_next_callers_get_their_own_replies(moment)
      gate.open
    end

    gate = interrupted_read(:raise, 0, open: false)
    late = Thread.new { sleep 0.02; gate.open }
    50.times { assert_equal "bob-secret", @pool.call("GET", "session:bob") }
    late.join
  end

  # Looking at an idle connection is a convenience, not the proof: the same
  # results are expected without it.
  def test_the_guarantee_does_not_rest_on_the_probe_of_idle_connections
    without_probe do
      KINDS.product(STAGES.values, [0, 0.03]) do |kind, bytes, delay|
        interrupted_read(kind, bytes)
        sleep delay
        assert_next_callers_get_their_own_replies([kind, bytes, delay])
      end
    end
  end

  def test_a_pipeline_interrupted_between_two_replies
    KINDS.each do |kind|
      gate = @server.hold("GET", "session:carol")
      interrupt(kind, gate) do
        @pool.pipelined do |pipeline|
          pipeline.call(*ALICE)
          pipeline.call("GET", "session:carol")
        end
      end
      gate.open
      assert_next_callers_get_their_own_replies(kind)
    end
  end

  def test_a_blocking_command
    KINDS.each do |kind|
      @server["jobs"] = ["job-1"]
      gate = @server.hold("BLPOP", "jobs", 5)
      interrupt(kind, gate) { @pool.blocking_call(5, "BLPOP", "jobs", 5) }
      gate.open
      assert_next_callers_get_their_own_replies(kind)
    end
  end

  # The request itself is cut: the bytes of the next command must not complete
  # it. A UNIX socket has small buffers, so the request cannot fit in them.
  def test_a_request_sent_in_part
    directory = Dir.mktmpdir
    server = MiniRedis.new(path: File.join(directory, "redis"))
    pool = SolidRedis.config(path: server.path, timeout: 2.0).new_pool(size: 1)
    KINDS.each do |kind|
      server.stop_reading
      interrupt(kind, ->(thread) { server.open_connections == 1 && thread.status == "sleep" && sleep(0.02) }) do
        pool.call("SET", "blob:alice", "a" * 4_000_000)
      end
      server.resume_reading
      assert_equal "OK", pool.call("SET", "blob:bob", "b" * 4_000_000), kind
      assert pool.call("GET", "blob:bob") == "b" * 4_000_000, "#{kind}: the value was not stored as sent"
      assert_nil server["blob:alice"]&.bytesize, "#{kind}: a command sent in part was executed"
    end
  ensure
    pool&.close
    server&.stop
    FileUtils.remove_entry(directory)
  end

  # AUTH, SELECT and CLIENT SETNAME are exchanges like the others.
  def test_a_handshake_interrupted_halfway
    server = MiniRedis.new(password: "sesame")
    handshake = [["AUTH", "sesame"], ["SELECT", 3], ["CLIENT", "SETNAME", "worker"]]
    KINDS.product(handshake) do |kind, command|
      client = config(server, password: "sesame", db: 3).new_client(name: "worker")
      gate = server.hold(*command)
      interrupt(kind, gate) { client.call("PING") }
      refute client.connected?, "#{kind} #{command}: a connection without its handshake is kept"
      gate.open
      assert_equal "OK", client.call("SET", "key", "#{kind} #{command}")
      assert_equal "#{kind} #{command}", server["key", 3]
      assert_equal "worker", client.call("CLIENT", "GETNAME")
      client.close
    end
    assert_nil server["key", 0]
    wait_until { server.open_connections.zero? }
  ensure
    server&.stop
  end

  def test_an_interrupted_connection_is_closed_at_once
    client = config.new_client
    gate = @server.hold(*ALICE)
    interrupt(:raise, gate) { client.call(*ALICE) }

    refute client.connected?
    gate.open
    wait_until { @server.open_connections.zero? }
  ensure
    client&.close
  end

  def test_a_client_used_without_a_pool
    client = config(reconnect_attempts: 0).new_client
    KINDS.each do |kind|
      gate = @server.hold(*ALICE)
      interrupt(kind, gate) { client.call(*ALICE) }
      gate.open
      assert_equal "bob-secret", client.call("GET", "session:bob"), kind
      assert_equal "carol-secret", client.call("GET", "session:carol"), kind
    end
  ensure
    client&.close
  end

  # The next command of the same loan is concerned as well.
  def test_an_interruption_rescued_inside_the_loan
    gate = @server.hold(*ALICE)
    @pool.with do |client|
      assert_raises(Timeout::Error) { Timeout.timeout(0.05) { client.call(*ALICE) } }
      gate.open
      assert_equal "bob-secret", client.call("GET", "session:bob")
    end
    assert_next_callers_get_their_own_replies
  end

  def test_threads_that_share_a_client_get_their_own_replies
    client = config.new_client
    20.times do
      gate = @server.hold(*ALICE)
      alice = Thread.new { client.call(*ALICE) }
      gate.reached
      bob = Thread.new { client.call("GET", "session:bob") }
      wait_until { bob.status == "sleep" }
      gate.open
      assert_equal %w[alice-secret bob-secret], [alice.value, bob.value]
    end
    assert_equal 1, @server.connection_count
  ensure
    client&.close
  end

  # The block of Signal.trap runs in the middle of whatever the main thread does.
  def test_a_signal_handler_does_not_cut_into_a_request
    client = config.new_client
    gate = @server.hold(*ALICE)
    outcome = nil
    previous = trap("USR1") do
      outcome = begin
        client.call("GET", "session:bob")
      rescue ThreadError => error
        error
      end
    end
    signal = Thread.new do
      gate.reached
      Process.kill("USR1", Process.pid)
      sleep 0.05
      gate.open
    end

    assert_equal "alice-secret", client.call(*ALICE)
    assert_instance_of ThreadError, outcome, "the handler has received the reply of the main thread"
  ensure
    signal&.join
    trap("USR1", previous || "DEFAULT")
    client&.close
  end

  def test_a_storm_of_interruptions
    # On a UNIX socket: so many TCP connections would use up the ports.
    directory = Dir.mktmpdir
    server = MiniRedis.new(path: File.join(directory, "redis"))
    server["session:bob"] = "bob-secret"
    pool = SolidRedis.config(path: server.path, timeout: 2.0).new_pool(size: 3, timeout: 5)
    wrong = Queue.new
    threads = 8.times.map do |thread|
      Thread.new do
        Thread.current.report_on_exception = false
        random = Random.new(thread)
        120.times do |index|
          token = "#{thread}:#{index}"
          reply = begin
            Timeout.timeout(random.rand * 0.002) { pool.call("ECHO", token) }
          rescue Timeout::Error
            next
          end
          wrong << [token, reply] unless reply == token
        end
      end
    end
    threads.each(&:join)

    assert_empty wrong
    assert_equal "bob-secret", pool.call("GET", "session:bob")
  ensure
    pool&.close
    server&.stop
    FileUtils.remove_entry(directory) if directory
  end

  private

  def config(server = @server, **options)
    SolidRedis.config(port: server.port, timeout: 2.0, **options)
  end

  def interrupted_read(kind, bytes, open: true)
    gate = @server.hold(*ALICE, after: bytes)
    interrupt(kind, gate) { @pool.call(*ALICE) }
    gate.open if open
    gate
  end

  def assert_next_callers_get_their_own_replies(message = nil)
    replies = %w[bob carol bob].map { |name| @pool.call("GET", "session:#{name}") }
    assert_equal %w[bob-secret carol-secret bob-secret], replies, message.inspect
  end

  def without_probe
    return yield unless SolidRedis.const_defined?(:Connection)

    probe = SolidRedis::Connection.instance_method(:quiet?)
    SolidRedis::Connection.send(:remove_method, :quiet?)
    SolidRedis::Connection.send(:define_method, :quiet?) { true }
    yield
  ensure
    if probe
      SolidRedis::Connection.send(:remove_method, :quiet?)
      SolidRedis::Connection.send(:define_method, :quiet?, probe)
      SolidRedis::Connection.send(:private, :quiet?)
    end
  end
end
