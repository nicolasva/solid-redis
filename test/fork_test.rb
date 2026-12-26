# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"
require_relative "support/pool_state"

# A forked child shares the sockets of its parent. If both used them, each would
# receive replies meant for the other one.
class ForkTest < Minitest::Test
  include Interruptions

  READS = 50

  def setup
    skip "no fork on this platform" unless Process.respond_to?(:fork)

    @server = MiniRedis.new
    READS.times { |index| %w[parent child].each { |name| @server["#{name}:#{index}"] = "#{name}-#{index}" } }
    @config = SolidRedis.config(port: @server.port, timeout: 1.0, reconnect_attempts: 0)
  end

  def teardown
    @server&.stop
  end

  def test_a_pool_opened_before_the_fork
    pool = @config.new_pool(size: 1, timeout: 0.5)
    pool.call("PING")
    child = in_a_child { own_replies(pool, "child") }

    assert_equal [], own_replies(pool, "parent")
    assert_equal [], child.call
    assert_equal 2, @server.connection_count
  ensure
    pool&.close
  end

  def test_a_client_opened_before_the_fork
    client = @config.new_client
    client.call("PING")
    child = in_a_child { own_replies(client, "child").tap { client.close } }

    assert_equal [], own_replies(client, "parent")
    assert_equal [], child.call
    assert_equal "PONG", client.call("PING"), "the child has closed the connection of its parent"
    assert_equal 2, @server.connection_count
  ensure
    client&.close
  end

  # The threads of the parent do not exist in the child: what they have borrowed
  # would never come back.
  def test_a_fork_while_every_client_is_lent
    pool = @config.new_pool(size: 1, timeout: 0.5)
    ready = Queue.new
    release = Queue.new
    borrower = Thread.new { pool.with { |client| client.call("PING"); ready << true; release.pop } }
    ready.pop

    assert_equal [], in_a_child { own_replies(pool, "child") }.call
    release << true
    borrower.join
    assert_equal [], own_replies(pool, "parent")
  ensure
    pool&.close
  end

  def test_a_fork_inside_a_loan
    pool = @config.new_pool(size: 1, timeout: 0.5)
    child = nil
    pool.with do |client|
      client.call("PING")
      child = in_a_child { own_replies(client, "child") }
      assert_equal [], own_replies(client, "parent")
    end

    assert_equal [], child.call
    assert_equal [], own_replies(pool, "parent")
  ensure
    pool&.close
  end

  # The child leaves the block of its parent as well, after it has used the pool.
  def test_a_child_that_leaves_the_loan_of_its_parent
    parent = Process.pid
    reader, writer = IO.pipe
    pool = @config.new_pool(size: 2, timeout: 0.5)
    child = pool.with do |client|
      client.call("PING")
      fork.tap { |pid| pool.call("PING") if pid.nil? }
    end
    if child.nil?
      wrong = own_replies(pool, "child")
      writer.write(Marshal.dump([wrong, PoolState.created(pool) - PoolState.free(pool)]))
      exit!(0)
    end
    writer.close
    Process.wait(child)

    assert_equal [[], 0], Marshal.load(reader.read)
    assert_equal [], own_replies(pool, "parent")
  ensure
    exit!(1) if Process.pid != parent
    pool&.close
    reader&.close
  end

  # Another thread has asked for something: its reply comes after the fork.
  def test_a_fork_while_a_reply_is_awaited
    pool = @config.new_pool(size: 1, timeout: 0.5)
    pool.call("PING")
    gate = @server.hold("GET", "parent:0")
    reader = Thread.new { pool.call("GET", "parent:0") }
    gate.reached
    child = in_a_child { own_replies(pool, "child") }
    assert_equal [], child.call
    gate.open

    assert_equal "parent-0", reader.value
  ensure
    pool&.close
  end

  def test_a_subscription_opened_before_the_fork
    subscription = @config.new_subscription
    subscription.subscribe("events")
    subscription.next_message(timeout: 1)
    child = in_a_child do
      message = subscription.next_message(timeout: 1)
      subscription.close
      [message.type, message.channel]
    end

    assert_equal [:subscribe, "events"], child.call, "the child must subscribe on a connection of its own"
    assert subscription.connected?
    subscription.ping
    assert_equal :pong, subscription.next_message(timeout: 1).type
  ensure
    subscription&.close
  end

  private

  # Runs the block in a child. Returns a lambda that waits for its result.
  def in_a_child
    reader, writer = IO.pipe
    pid = fork do
      reader.close
      result = begin
        yield
      rescue Exception => error # rubocop:disable Lint/RescueException
        "#{error.class}: #{error.message}"
      end
      writer.write(Marshal.dump(result))
      writer.close
      exit!(0)
    end
    writer.close
    lambda do
      result = reader.read
      Process.wait(pid)
      Marshal.load(result)
    ensure
      reader.close
    end
  end

  # Returns the replies that are not the ones that were asked for.
  def own_replies(client, name)
    Array.new(READS) { |index| client.call("GET", "#{name}:#{index}") }.each_with_index.reject { |value, index| value == "#{name}-#{index}" }
  end
end
