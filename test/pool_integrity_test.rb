# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"
require_relative "support/pool_state"

# However a loan ends, its slot comes back: once, and to whoever waits for it.
class PoolIntegrityTest < Minitest::Test
  include Interruptions

  def setup
    @server = MiniRedis.new
    @pool = pool(size: 1, timeout: 3.0)
  end

  def teardown
    @pool.close
    @server.stop
  end

  def test_every_way_out_of_the_block
    @pool.with { break }
    @pool.with { next }
    catch(:done) { @pool.with { throw :done } }
    [1].each { return_from_a_loan }
    assert_raises(NotImplementedError) { @pool.with { raise NotImplementedError } }
    Thread.new { @pool.with { Thread.exit } }.join
    Fiber.new { @pool.with { nil } }.resume

    assert_intact
    assert_equal 1, @server.connection_count
  end

  # Both threads wait. The first one is woken up and interrupted at the same
  # time: the second one must not sleep on while a client is free.
  def test_a_waiter_that_is_interrupted_passes_its_wake_up_on
    release = borrow(@pool)
    first = waiter { @pool.call("PING") }
    started = now
    second = waiter { @pool.call("PING") }
    @pool.instance_variable_get(:@mutex).synchronize do
      release << true
      sleep 0.02 # the client comes back as soon as the mutex is free, but the first waiter cannot run yet
      first.raise(Stop)
      sleep 0.02
    end

    assert_equal "PONG", second.value
    assert_operator now - started, :<, 1.5
    assert_raises(Stop) { first.value }
    assert_intact
  end

  def test_a_thread_killed_while_it_returns_its_client
    mutex = @pool.instance_variable_get(:@mutex)
    release = Queue.new
    borrower = borrow(@pool, release)
    mutex.synchronize do
      release << true
      wait_until { borrower.status == "sleep" && release.empty? }
      sleep 0.02 # it now waits for the mutex, in its cleanup
      borrower.kill
      sleep 0.02
    end
    borrower.join

    assert_intact
  end

  KINDS.each do |kind|
    define_method("test_#{kind}_while_waiting_for_a_client") do
      release = borrow(@pool)
      started = now
      interrupt(kind, ->(thread) { thread.status == "sleep" }) { @pool.call("PING") }
      assert_operator now - started, :<, 1.5, "the wait could not be interrupted"
      release << true

      assert_intact
    end
  end

  # Another thread can take the client before the one that was woken up. The
  # time already spent still counts.
  def test_a_thread_woken_up_for_nothing_does_not_wait_longer
    pool = pool(size: 1, timeout: 0.3)
    release = borrow(pool)
    started = now
    waiting = waiter { pool.call("PING") }
    mutex, resource = %i[@mutex @resource].map { |name| pool.instance_variable_get(name) }
    while waiting.alive? && now - started < 3
      mutex.synchronize { resource.signal }
      sleep 0.01
    end

    refute_predicate waiting, :alive?, "each wake-up started the wait again"
    assert_raises(SolidRedis::CheckoutTimeoutError) { waiting.value }
    assert_operator now - started, :>=, 0.3
    release << true
    assert_intact(pool)
  ensure
    pool&.close
  end

  # An interruption that the caller has deferred stays deferred in the pool.
  def test_a_mask_of_the_caller_stays_in_force
    gate = @server.hold("PING")
    reply = nil
    caller = Thread.new do
      Thread.current.report_on_exception = false
      Thread.handle_interrupt(Stop => :never) { reply = @pool.call("PING") }
    end
    gate.reached
    caller.raise(Stop)
    sleep 0.02
    gate.open

    assert_raises(Stop) { caller.value }
    assert_equal "PONG", reply
    assert_equal 1, @server.connection_count
    assert_intact
  end

  def test_a_client_that_cannot_be_created_costs_no_slot
    config = SolidRedis.config(port: @server.port)
    failures = [ArgumentError.new("no client"), NotImplementedError.new("no client")]
    broken = Object.new
    broken.define_singleton_method(:new_client) { failures.empty? ? config.new_client : raise(failures.shift) }
    pool = SolidRedis::Pool.new(broken, size: 1, timeout: 0.1)

    assert_raises(ArgumentError) { pool.call("PING") }
    assert_raises(NotImplementedError) { pool.call("PING") }
    assert_intact(pool)
  ensure
    pool&.close
  end

  # Ruby refuses to lock a mutex in the block of Signal.trap. The call fails
  # there, before it takes anything.
  def test_a_call_inside_a_signal_handler_costs_no_slot
    @pool.call("PING")
    outcome = nil
    previous = trap("USR1") do
      @pool.call("PING")
    rescue ThreadError => error
      outcome = error
    end
    Process.kill("USR1", Process.pid)
    wait_until { outcome }

    assert_intact
    assert_equal 1, @server.connection_count
  ensure
    trap("USR1", previous || "DEFAULT")
  end

  module Refusal
    def self.call(*) = raise(ArgumentError, "callback")
  end

  %i[connected disconnected connection_error].each do |event|
    define_method("test_a_#{event}_callback_that_raises") do
      callbacks = CallbackCollection.new { |collection| collection.register(event, Refusal, :call) }
      pool = pool(size: 1, timeout: 0.1, callbacks: callbacks, reconnect_attempts: 0)
      @server["key"] = "value"
      3.times do
        pool.with do |client|
          client.call("SELECT", 3)
          @server.disconnect_all
          client.call("GET", "key")
        end
      rescue ArgumentError, SolidRedis::ConnectionError
        nil
      end

      assert_equal 1, PoolState.free(pool)
      wait_until { @server.open_connections <= 1 }
    end
  end

  # The loan goes on until the end of its block. Threads that wait give up at once.
  def test_closing_the_pool_during_a_loan
    pool = pool(size: 1, timeout: 5.0)
    waiting = nil
    pool.with do |client|
      client.call("PING")
      waiting = waiter { pool.call("PING") }
      from = now
      pool.close
      assert_raises(SolidRedis::ClosedError) { waiting.value }
      assert_operator now - from, :<, 2
      sleep 0.02 # an idle connection is checked before it is used
      assert_equal "PONG", client.call("PING")
      assert_equal 1, @server.connection_count
    end

    wait_until { @server.open_connections.zero? }
    assert_raises(SolidRedis::ClosedError) { pool.call("PING") }
  end

  def test_threads_that_wait_all_get_a_client
    pool = pool(size: 2, timeout: 5.0)
    replies = Array.new(12) { |index| Thread.new { Array.new(50) { |turn| pool.call("ECHO", "#{index}-#{turn}") } } }.map(&:value)

    assert_equal Array.new(12) { |index| Array.new(50) { |turn| "#{index}-#{turn}" } }, replies
    assert_operator @server.connection_count, :<=, 2
  ensure
    pool&.close
  end

  private

  def pool(size:, timeout:, **options)
    SolidRedis.config(port: @server.port, timeout: 2.0, **options).new_pool(size: size, timeout: timeout)
  end

  # Holds a client until something is pushed to +release+. Returns +release+,
  # or the thread if the queue is given.
  def borrow(pool, release = nil)
    queue = release || Queue.new
    ready = Queue.new
    thread = Thread.new do
      pool.with do |client|
        client.call("PING")
        ready << true
        queue.pop
      end
    end
    ready.pop
    release ? thread : queue
  end

  def waiter(&block)
    thread = Thread.new do
      Thread.current.report_on_exception = false
      block.call
    end
    wait_until { thread.status == "sleep" }
    sleep 0.02
    thread
  end

  def return_from_a_loan
    @pool.with { return }
  end

  def assert_intact(pool = @pool)
    clients = pool.instance_variable_get(:@available)
    wait_until { PoolState.free(pool) == PoolState.created(pool) }
    assert_equal clients.length, clients.uniq(&:object_id).length
    assert_equal "PONG", pool.call("PING")
  end

  def now
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end
end
