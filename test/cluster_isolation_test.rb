# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# The guarantees of Client, through a pool of cluster clients.
class ClusterIsolationTest < Minitest::Test
  include Interruptions

  def setup
    @server = MiniRedis.new
    %w[alice bob carol].each { |name| @server[name] = "#{name}-secret" }
    @pool = SolidRedis.cluster(nodes: ["127.0.0.1:#{@server.port}"], timeout: 2.0).new_pool(size: 1)
    @pool.call("PING")
    @connections = @server.connection_count
  end

  def teardown
    @pool.close
    @server.stop
  end

  KINDS.each do |kind|
    define_method("test_#{kind}_before_the_reply") do
      gate = @server.hold("GET", "alice")
      interrupt(kind, gate) { @pool.call("GET", "alice") }
      gate.open

      assert_equal %w[bob-secret carol-secret], %w[bob carol].map { |name| @pool.call("GET", name) }
    end

    define_method("test_#{kind}_after_an_ask_redirection") do
      target = MiniRedis.new
      target["alice"] = "alice-secret"
      target["bob"] = "bob-secret"
      %w[alice bob].each { |name| @server.ask(name, target.port) }
      gate = target.hold("GET", "alice")
      interrupt(kind, gate) { @pool.call("GET", "alice") }
      gate.open

      assert_equal "bob-secret", @pool.call("GET", "bob")
    ensure
      target&.stop
    end
  end

  def test_what_a_caller_leaves_on_a_node_is_not_passed_on
    @pool.with { |client| client.call("WATCH", "seen") }
    @server["seen"] = "1"
    replies = @pool.with { |client| [%w[MULTI], %w[SET key 1], %w[EXEC]].map { |command| client.call(*command) } }

    assert_equal ["OK", "QUEUED", ["OK"]], replies
    assert_equal @connections + 1, @server.connection_count
  end

  def test_the_connection_is_kept_when_nothing_is_left_on_it
    target = MiniRedis.new
    target["alice"] = "alice-secret"
    @server.ask("alice", target.port)
    3.times { assert_equal "alice-secret", @pool.call("GET", "alice") }

    assert_equal @connections, @server.connection_count
    assert_equal 1, target.connection_count
  ensure
    target&.stop
  end

  def test_a_connection_lost_after_watch_is_not_replaced_silently
    @pool.with do |client|
      client.call("WATCH", "stock")
      @server.disconnect_all
      2.times { assert_raises(SolidRedis::ConnectionError) { client.call("SET", "stock", "0") } }
    end

    assert_nil @server["stock"]
    assert_equal "PONG", @pool.call("PING")
  end
end
