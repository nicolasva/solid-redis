# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# Several threads wait for the same lock. The first of them is interrupted at the
# moment when it could go on. Before Ruby 4.1, nobody wakes the next one then (Ruby
# bug 22719): it sleeps next to a free lock until someone uses it again.
class LockTest < Minitest::Test
  include Interruptions

  KINDS = %i[raise kill].freeze

  def setup
    @server = MiniRedis.new
    @servers = [@server]
    @config = SolidRedis.config(port: @server.port, timeout: 5.0)
    @threads = []
  end

  def teardown
    @threads.each { |thread| thread.kill.join }
    @servers.each(&:stop)
  end

  KINDS.each do |kind|
    define_method("test_a_client_that_threads_share_after_a_#{kind}") do
      client = @config.new_client
      gate = @server.hold("GET", "key")

      assert_woken(kind, gate, -> { client.call("PING") }) { client.call("GET", "key") }
    end

    define_method("test_a_pipeline_after_a_#{kind}") do
      client = @config.new_client
      gate = @server.hold("GET", "key")

      assert_woken(kind, gate, -> { client.pipelined { |pipeline| pipeline.call("PING") } }) { client.call("GET", "key") }
    end

    define_method("test_the_topology_of_a_cluster_after_a_#{kind}") do
      cluster = SolidRedis.cluster(nodes: ["127.0.0.1:#{@server.port}"], timeout: 5.0)
      gate = @server.hold("CLUSTER", "SLOTS")

      assert_woken(kind, gate, -> { cluster.new_client.call("PING") }) { cluster.state.refresh }
    end

    define_method("test_the_address_of_a_sentinel_after_a_#{kind}") do
      sentinel = MiniRedis.new
      @servers << sentinel
      gate = sentinel.hold("SENTINEL", "get-master-addr-by-name", "main", reply: "*2\r\n+127.0.0.1\r\n+#{@server.port}\r\n")
      sentinel.answer("SENTINEL", "sentinels", "main", "*0\r\n")
      config = SolidRedis.sentinel(name: "main", sentinels: [{ host: "127.0.0.1", port: sentinel.port }], timeout: 5.0)

      assert_woken(kind, gate, -> { config.new_client.call("PING") }) { config.resolve }
    end

    define_method("test_a_subscription_that_threads_share_after_a_#{kind}") do
      subscription = SolidRedis.config(port: @server.port, db: 3, timeout: 5.0).new_subscription
      gate = @server.hold("SELECT", "3")

      assert_woken(kind, gate, -> { subscription.ping }) { subscription.ping }
    end

    define_method("test_a_pool_that_lends_a_client_after_a_#{kind}") do
      pool = @config.new_pool(size: 2)

      assert_woken_by(pool, kind, -> { pool.call("PING") })
    end

    # Here the threads have a client, and give it back while the pool is locked.
    define_method("test_a_pool_that_takes_a_client_back_after_a_#{kind}") do
      pool = @config.new_pool(size: 2)
      steps = Array.new(2) { Queue.new }
      steps.each { |step| start { pool.with { step.pop } } }
      wait_until { steps.all? { |step| step.num_waiting == 1 } }
      pool.instance_variable_get(:@mutex).synchronize do
        steps.zip(@threads) do |step, thread|
          step.close
          wait_until { step.num_waiting.zero? && thread.stop? }
        end
      end

      assert_second_goes_on(kind)
      assert_equal 2, pool.instance_variable_get(:@available).length
    end

    define_method("test_a_pool_that_is_not_closed_after_a_#{kind}") do
      pool = @config.new_pool(size: 2)

      assert_woken_by(pool, kind, -> { pool.close }, -> { pool.call("PING") })
    end
  end

  # As with a Mutex. The inner call must not unlock what the outer one holds.
  def test_a_thread_does_not_wait_for_itself
    mutex = Mutex.new
    lock = SolidRedis::Lock.new(mutex)
    within = [->(&block) { block.call }, ->(&block) { SolidRedis::Deadline.within(10, &block) }]
    within.each do |context|
      context.call do
        lock.synchronize do
          assert_raises(ThreadError) { lock.synchronize { flunk } }
          assert_predicate mutex, :owned?
        end
      end
      refute_predicate mutex, :locked?
    end
  end

  private

  # The block has the lock until the server answers. Meanwhile, two threads make
  # their call. The first one is interrupted as soon as the block is over.
  def assert_woken(kind, gate, first, second = first)
    other = Thread.new do
      gate.reached
      [first, second].each do |call|
        start(&call)
        wait_until { @threads.last.stop? }
      end
      gate.open
    end
    yield
    assert_second_goes_on(kind)
    other.join
  end

  def assert_woken_by(pool, kind, *calls)
    gate = MiniRedis::Gate.new([])
    assert_woken(kind, gate, *calls) { pool.instance_variable_get(:@mutex).synchronize { gate.hold } }
  end

  def assert_second_goes_on(kind)
    first, second = @threads
    kind == :kill ? first.kill : first.raise(Stop)

    assert second.join(2), "the second thread still sleeps"
  end

  def start
    @threads << Thread.new do
      yield
    rescue Stop
      nil
    end
  end
end
