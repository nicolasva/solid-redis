# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# What a caller has set on a connection must not reach the next caller, and must
# not vanish silently when the connection is lost.
class SessionStateTest < Minitest::Test
  include Interruptions

  def setup
    @server = MiniRedis.new
    @pool = SolidRedis.config(port: @server.port, timeout: 2.0).new_pool(size: 1)
  end

  def teardown
    @pool.close
    @server.stop
  end

  # Loans after which the connection is as good as new.
  {
    "ordinary commands" => [%w[PING], %w[SET key 1], ["GET", "key"]],
    "a refused command" => [%w[FAIL]],
    "a transaction" => [%w[WATCH key], %w[MULTI], %w[SET key 1], %w[EXEC]],
    "a discarded transaction" => [%w[MULTI], %w[SET key 1], %w[DISCARD]],
    "a transaction aborted by Redis" => [%w[MULTI], %w[BAD], %w[EXEC]],
    "a released WATCH" => [%w[WATCH key], %w[UNWATCH]],
    "questions about the connection" => [%w[CLIENT ID], %w[CLIENT INFO], %w[client getname], %w[SCRIPT LOAD x]],
    "ASKING and its command" => [%w[ASKING], %w[GET key]],
  }.each do |name, commands|
    define_method("test_the_connection_is_kept_after_#{name.tr(" ", "_")}") do
      loan(commands)
      assert_equal "PONG", @pool.call("PING")
      assert_equal 1, @server.connection_count
    end
  end

  # Loans that leave something behind.
  {
    "MULTI" => [%w[MULTI]],
    "a symbol" => [[:multi]],
    "mixed case" => [%w[Multi]],
    "a nested array" => [[["MULTI"]]],
    "UNWATCH queued in a transaction" => [%w[WATCH key], %w[MULTI], %w[UNWATCH]],
    "a refused MULTI in a transaction" => [%w[MULTI], %w[MULTI]],
    "WATCH" => [%w[watch key]],
    "SELECT" => [["SELECT", 3]],
    "SELECT queued in a transaction" => [%w[MULTI], ["SELECT", 3], %w[EXEC]],
    "a refused SELECT" => [["SELECT", 99]],
    "HELLO" => [%w[HELLO 2]],
    "CLIENT SETNAME" => [%w[CLIENT SETNAME alice]],
    "CLIENT with nested arguments" => [["CLIENT", %w[SETNAME alice]]],
    "CLIENT TRACKING" => [%w[CLIENT TRACKING ON]],
    "an unknown CLIENT subcommand" => [%w[CLIENT FUTURE]],
    "SCRIPT DEBUG" => [%w[SCRIPT DEBUG YES]],
    "READONLY" => [%w[READONLY]],
    "ASKING without its command" => [%w[ASKING]],
    "MONITOR" => [%w[MONITOR]],
    "QUIT" => [%w[QUIT]],
    "RESET" => [%w[RESET]],
  }.each do |name, commands|
    define_method("test_the_connection_is_not_passed_on_after_#{name.tr(" ", "_")}") do
      loan(commands)
      assert_equal 1, @pool.call("RPUSH", "jobs", "job-1")
      assert_nil @pool.call("CLIENT", "GETNAME")
      assert_equal ["job-1"], @server["jobs"], "the next command did not run in its own session"
      assert_equal 2, @server.connection_count
      wait_until { @server.open_connections == 1 }
    end
  end

  # The connection remembers what a command does, by its name.
  def test_a_command_that_is_used_again_counts_as_the_first_time
    2.times { loan([%w[WATCH key], %w[MULTI], %w[SET key 1], %w[EXEC]]) }
    assert_equal 1, @server.connection_count
    loan([%w[MULTI]])

    assert_equal 1, @pool.call("RPUSH", "jobs", "job-1")
    assert_equal ["job-1"], @server["jobs"]
    assert_equal 2, @server.connection_count
  end

  # The name is not enough for these.
  def test_a_subcommand_counts_even_after_another_one_that_left_nothing
    loan([%w[CLIENT ID], %w[CLIENT SETNAME alice]])
    assert_nil @pool.call("CLIENT", "GETNAME")
    loan([%w[SCRIPT LOAD x], %w[SCRIPT DEBUG YES]])

    assert_equal "PONG", @pool.call("PING")
    assert_equal 3, @server.connection_count
  end

  # Not when the next one begins: Redis would keep the transaction until then.
  def test_the_connection_is_closed_as_soon_as_the_loan_ends
    loan([%w[WATCH key], %w[MULTI]])

    wait_until { @server.open_connections.zero? }
  end

  def test_an_exception_between_multi_and_exec
    assert_raises(ArgumentError) do
      @pool.with do |client|
        client.call("MULTI")
        raise ArgumentError, "validation failed"
      end
    end

    assert_equal 1, @pool.call("RPUSH", "jobs", "job-1")
    assert_equal ["job-1"], @server["jobs"]
  end

  def test_a_watch_left_behind_does_not_abort_the_transaction_of_the_next_caller
    @pool.with { |client| client.call("WATCH", "seen") }
    @server["seen"] = "1"
    replies = @pool.pipelined do |pipeline|
      pipeline.call("MULTI")
      pipeline.call("RPUSH", "jobs", "job-1")
      pipeline.call("EXEC")
    end

    assert_equal ["OK", "QUEUED", [1]], replies
  end

  def test_a_pipeline_that_leaves_a_transaction_open
    @pool.pipelined { |pipeline| pipeline.call("MULTI"); pipeline.call("SET", "key", "1") }

    assert_equal 1, @pool.call("RPUSH", "jobs", "job-1")
  end

  # The transaction would otherwise run without its WATCH.
  def test_a_connection_lost_after_watch_is_not_replaced_silently
    error = assert_raises(SolidRedis::ConnectionError) do
      @pool.with do |client|
        client.call("WATCH", "stock")
        @server.disconnect_all
        client.pipelined { |pipeline| pipeline.call("MULTI"); pipeline.call("SET", "sold", "1"); pipeline.call("EXEC") }
      end
    end

    refute_instance_of SolidRedis::CommandError, error
    assert_nil @server["sold"]
    assert_equal "PONG", @pool.call("PING")
  end

  # The value would otherwise be written to the wrong database.
  def test_a_connection_lost_after_select_refuses_every_command
    @pool.with do |client|
      client.call("SELECT", 3)
      @server.disconnect_all
      3.times { assert_raises(SolidRedis::ConnectionError) { client.call("SET", "note", "for database 3") } }
      assert_match(/lost.*SELECT.*#close/m, assert_raises(SolidRedis::ConnectionError) { client.call("PING") }.message)
      client.close
      assert_equal "OK", client.call("SET", "other", "for database 0")
    end

    assert_nil @server["note"]
    assert_equal "PONG", @pool.call("PING")
  end

  def test_an_interrupted_command_loses_the_session_too
    gate = @server.hold("SET", "key", "1")
    @pool.with do |client|
      client.call("MULTI")
      assert_raises(Timeout::Error) { Timeout.timeout(0.05) { client.call("SET", "key", "1") } }
      gate.open
      assert_raises(SolidRedis::ConnectionError) { client.call("SET", "key", "2") }
    end

    assert_nil @server["key"], "a command of the transaction ran outside of it"
    assert_equal "PONG", @pool.call("PING")
  end

  def test_a_blocking_command_does_not_replace_the_session_either
    @pool.with do |client|
      client.call("SELECT", 3)
      @server.disconnect_all
      sleep 0.02
      2.times { assert_raises(SolidRedis::ConnectionError) { client.blocking_call(1, "BLPOP", "jobs", 1) } }
    end
    refute_includes @server.commands, %w[BLPOP jobs 1]
  end

  # A client that only gave itself a name survives a restart of Redis.
  def test_settings_that_change_nothing_for_the_caller_do_not_block_the_client
    client = SolidRedis.config(port: @server.port).new_client
    client.call("CLIENT", "SETNAME", "worker")
    assert_raises(SolidRedis::CommandError) { client.call("SELECT", 99) }
    @server.disconnect_all

    assert_equal "PONG", client.call("PING")
  ensure
    client&.close
  end

  def test_quit_and_reset_end_the_session_without_an_error
    server = MiniRedis.new(password: "sesame")
    client = SolidRedis.config(port: server.port, password: "sesame", db: 2).new_client
    [["QUIT", "OK"], ["RESET", "RESET"]].each do |command, reply|
      client.call("SELECT", 3)
      assert_equal reply, client.call(command)
      assert_equal "OK", client.call("SET", "key", command), "the next command needs a complete handshake"
      assert_equal command, server["key", 2]
    end
  ensure
    client&.close
    server&.stop
  end

  def test_a_command_with_several_replies
    @server["key"] = "value"
    @pool.with do |client|
      assert_equal ["subscribe", "a", 1], client.call("SUBSCRIBE", "a", "b", "c")
      assert_equal "value", client.call("GET", "key")
    end
    assert_equal "value", @pool.call("GET", "key")
  end

  def test_settings_of_the_configuration_are_not_a_state_of_the_caller
    server = MiniRedis.new(password: "sesame")
    pool = SolidRedis.config(port: server.port, password: "sesame", db: 3).new_pool(size: 1)
    3.times { assert_equal "PONG", pool.call("PING") }

    assert_equal 1, server.connection_count
    server.disconnect_all
    assert_equal "PONG", pool.call("PING")
  ensure
    pool&.close
    server&.stop
  end

  private

  def loan(commands)
    @pool.with do |client|
      commands.each do |command|
        client.call(*command)
      rescue SolidRedis::CommandError
        nil
      end
    end
  end
end
