# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# A block with a deadline never waits for Redis beyond it, whatever it waits for.
# The other timeouts are so long here that none of them can end a wait.
class DeadlineTest < Minitest::Test
  include Interruptions

  DEADLINE = 0.2
  PATIENT = { host: "127.0.0.1", timeout: 20.0 }.freeze

  def setup
    @server = MiniRedis.new
    @servers = [@server]
    @config = SolidRedis.config(**PATIENT, port: @server.port)
    @pool = @config.new_pool(size: 1, timeout: 20.0)
  end

  def teardown
    @servers.each(&:stop)
  end

  # --- one server

  def test_a_reply_that_does_not_come
    @server.hold("GET", "key")

    refute_predicate assert_over { |time| @pool.with(deadline: time) { |client| client.call("GET", "key") } }, :outcome_unknown?
    assert_equal 1, @server.commands.count(%w[GET key]), "nothing may be sent again once the time is over"
  end

  def test_a_write_whose_reply_does_not_come
    @server.hold("INCR", "key")

    assert_predicate assert_over { |time| @pool.with(deadline: time) { |client| client.call("INCR", "key") } }, :outcome_unknown?
    assert_equal "1", @server["key"]
  end

  # The other timeouts start again with each byte.
  def test_a_reply_that_comes_byte_by_byte
    port = listen { |socket| "+#{"x" * 1_000}".each_char { |byte| socket.write(byte) || sleep(0.02) } }

    assert_over { |time| pool(port: port, read_timeout: 1.0).with(deadline: time) { |client| client.call("GET", "key") } }
  end

  def test_a_command_that_the_server_does_not_read
    @server.stop_reading
    error = assert_over { |time| @pool.with(deadline: time) { |client| client.call("SET", "key", "x" * 16_000_000) } }
    @server.resume_reading

    refute_predicate error, :outcome_unknown?
  end

  def test_a_handshake_without_an_answer
    silent = start(SilentServer.new)

    [{ password: "secret" }, { db: 3 }, { ssl: true }].each do |options|
      assert_over { |time| pool(port: silent.port, **options).with(deadline: time) { |client| client.call("GET", "key") } }
    end
  end

  def test_a_connection_that_is_not_accepted
    with_dead_end do |host, port|
      error = assert_over { |time| pool(host: host, port: port).with(deadline: time) { |client| client.call("INCR", "key") } }

      refute_predicate error, :outcome_unknown?
    end
  end

  # The one that answers comes last, and still has its turn.
  def test_a_host_with_several_addresses
    with_dead_end do |host, port|
      with_addresses([host, port], [host, port], ["127.0.0.1", @server.port]) do
        assert_equal "PONG", @pool.with(deadline: 1.0) { |client| client.call("PING") }
      end
      with_addresses([host, port], [host, port]) do
        assert_over { |time| pool(port: port).with(deadline: time) { |client| client.call("PING") } }
      end
    end
  end

  def test_blocking_commands_and_pipelines
    @server["jobs"] = %w[one two]
    @server.hold("BLPOP", "jobs", "0")
    @server.hold("PING")

    assert_over { |time| @pool.with(deadline: time) { |client| client.blocking_call(nil, "BLPOP", "jobs", "0") } }
    assert_over { |time| @pool.with(deadline: time) { |client| client.pipelined { |pipeline| pipeline.call("PING") } } }
  end

  # --- waiting for another thread

  def test_a_pool_without_a_free_client
    @pool.with do
      error = Thread.new { assert_over(SolidRedis::CheckoutTimeoutError) { |time| @pool.with(deadline: time) { flunk } } }.value

      refute_predicate error, :outcome_unknown?
    end
  end

  def test_a_client_that_another_thread_uses
    client = @config.new_client
    gate = @server.hold("GET", "key")
    other = Thread.new { client.call("GET", "key") }
    gate.reached

    assert_over { |time| client.with_deadline(time) { client.call("PING") } }
    gate.open
    assert_nil other.value, "the other thread must get its reply"
    assert_equal "PONG", client.with_deadline(5) { client.call("PING") }
  end

  # As with a Mutex. The inner call must not unlock what the outer one holds.
  def test_a_thread_does_not_wait_for_itself
    mutex = Mutex.new
    lock = SolidRedis::Deadline::Lock.new(mutex)
    SolidRedis::Deadline.within(10) do
      lock.synchronize do
        assert_raises(ThreadError) { lock.synchronize { flunk } }
        assert_predicate mutex, :owned?
      end
    end
    refute_predicate mutex, :locked?
  end

  # --- how the time is counted

  def test_the_calls_of_a_block_share_the_time
    replies = 0
    port = listen { |socket| socket.write("+OK\r\n") if sleep(0.1) }

    assert_over(after: 0.35) do |time|
      pool(port: port).with(deadline: time) { |client| loop { client.call("PING") && replies += 1 } }
    end
    assert_includes 1..3, replies
  end

  def test_a_command_is_sent_again_while_there_is_time
    @server.cut("GET", "key")

    assert_nil(@pool.with(deadline: 10) { |client| client.call("GET", "key") })
    assert_equal 2, @server.commands.count(%w[GET key])
  end

  def test_the_first_deadline_counts_in_nested_blocks
    [[DEADLINE, 10], [10, DEADLINE]].each do |outer, inner|
      gate = @server.hold("GET", "key")
      @pool.with(deadline: outer) do |client|
        assert_over { client.with_deadline(inner) { client.call("GET", "key") } }
        gate.open
        if outer == 10
          assert_equal "PONG", client.call("PING"), "the outer block still has time"
        else
          assert_raises(SolidRedis::TimeoutError) { client.call("PING") }
        end
      end
    end
  end

  def test_nothing_is_limited_after_the_block
    client = @config.new_client
    client.with_deadline(0.2) { client.call("PING") }
    gate = @server.hold("GET", "key")
    opening = Thread.new { sleep(0.3) && gate.open }

    assert_nil client.call("GET", "key")
    opening.join
  end

  # The code of the caller is not interrupted. It has used up the time.
  def test_nothing_is_sent_once_the_time_is_over
    [0.02, 0, -1].each do |time|
      ended = false
      error = assert_raises(SolidRedis::TimeoutError) do
        @pool.with(deadline: time) do |client|
          sleep 0.03
          ended = true
          client.call("INCR", "key")
        end
      end

      assert ended
      refute_predicate error, :outcome_unknown?
    end
    assert_nil @server["key"]
  end

  def test_the_connection_stays_if_the_time_was_over_before
    client = @config.new_client
    client.call("PING")
    assert_raises(SolidRedis::TimeoutError) { client.with_deadline(0) { client.call("PING") } }

    assert_equal "PONG", client.call("PING")
    assert_equal 1, @server.connection_count
  end

  # Otherwise the next command would only be queued, and "QUEUED" its result.
  def test_a_transaction_that_cannot_be_finished
    client = @config.new_client
    assert_raises(SolidRedis::TimeoutError) do
      client.with_deadline(0.5) do
        client.call("MULTI")
        client.call("INCR", "key")
        sleep 0.5
        client.call("EXEC")
      end
    end

    assert_raises(SolidRedis::ConnectionError) { client.call("GET", "key") }
    assert_nil client.close.call("GET", "key")
  end

  def test_other_threads_are_not_limited
    gate = @server.hold("GET", "key")
    client = @config.new_client
    value = @pool.with(deadline: 0.01) { Thread.new { client.call("GET", "key") }.tap { sleep(0.05) && gate.open }.value }

    assert_nil value
  end

  def test_other_clients_of_the_block_are_limited
    @server.hold("GET", "key")
    other = @config.new_client

    assert_over { |time| @pool.with(deadline: time) { other.call("GET", "key") } }
  end

  def test_a_deadline_is_a_number_of_seconds
    client = @config.new_client

    assert_equal "PONG", client.with_deadline("5") { |itself| itself.call("PING") }
    assert_raises(TypeError) { client.with_deadline(nil) { flunk } }
    [Float::NAN, Float::INFINITY].each { |time| assert_raises(ArgumentError) { client.with_deadline(time) { flunk } } }
  end

  def test_in_a_ractor
    @server.hold("GET", "key")
    ractor = Ractor.new(@config) do |config|
      config.new_client.with_deadline(0.2) { |client| client.call("GET", "key") }
    rescue SolidRedis::TimeoutError => error
      error.message
    end

    assert_equal "The deadline is over", ractor_result(ractor)
  end

  # What went wrong before may explain where the time has gone.
  def test_the_error_keeps_its_cause
    client = sentinel(unused_port)
    error = assert_over(after: 0.08) { |time| client.with_deadline(time) { client.call("PING") } }

    assert_match(/No Sentinel available.*127\.0\.0\.1:\d+: /, error.cause.message)
  end

  # --- Sentinel

  def test_a_sentinel_that_does_not_answer
    silent = start(SilentServer.new)
    client = sentinel(silent.port, sentinel_for(@server).port)
    assert_over { |time| client.with_deadline(time) { client.call("PING") } }

    assert_equal "PONG", client.with_deadline(5) { client.call("PING") }, "the next one must be asked first"
  end

  def test_a_master_that_does_not_answer
    frozen = start(MiniRedis.new)
    master = frozen
    client = sentinel(start(FakeRedisServer.new { |command| command[1] == "sentinels" ? [] : ["127.0.0.1", master.port.to_s] }).port)
    client.call("PING")
    frozen.hold("PING")
    assert_over { |time| client.with_deadline(time) { client.call("PING") } }
    master = @server

    assert_equal "PONG", client.with_deadline(5) { client.call("PING") }, "the address must be asked again"
    assert_equal 1, @server.commands.count(%w[PING])
  end

  # Another thread asks for the address, or for the topology of a cluster. It has
  # all its time.
  { "a_sentinel" => :sentinel, "a_cluster" => :cluster }.each do |name, kind|
    define_method("test_an_address_that_another_thread_asks_#{name}_for") do
      silent = start(SilentServer.new)
      first = kind == :sentinel ? sentinel(silent.port) : cluster(silent)
      other = Thread.new { first.call("PING") }
      wait_until { silent.open_connections == 1 }

      assert_over { |time| first.config.new_client.with_deadline(time) { |client| client.call("PING") } }
      assert_predicate other, :alive?
    ensure
      other&.kill&.join
    end
  end

  # --- cluster

  def test_a_cluster_node_that_does_not_answer
    silent = start(SilentServer.new)
    client = cluster(silent, @server)
    assert_over { |time| client.with_deadline(time) { client.call("PING") } }

    assert_equal "PONG", client.with_deadline(5) { client.call("PING") }, "the next one must be asked first"
  end

  def test_a_cluster_node_that_is_replaced
    frozen = start(MiniRedis.new)
    [@server, frozen].each { |node| node.slots = [[0, 16_383, frozen.port]] }
    client = cluster(@server)
    client.call("SET", "key", "1")
    frozen.hold("GET", "key")
    @server["key"] = "2"
    @server.slots = [[0, 16_383, @server.port]]
    assert_over { |time| client.with_deadline(time) { client.call("GET", "key") } }

    assert_equal "2", client.with_deadline(5) { client.call("GET", "key") }
  end

  # The node cannot be reported to the topology, because another thread asks for it.
  # This must not hide that Redis has received the write.
  def test_a_cluster_pipeline_whose_reply_does_not_come
    client = cluster(@server)
    client.call("PING")
    gates = [@server.hold("INCR", "key"), @server.hold("CLUSTER", "SLOTS")]
    other = Thread.new { client.config.state.refresh }
    gates.last.reached
    error = assert_over { |time| client.with_deadline(time) { client.pipelined { |pipeline| pipeline.call("INCR", "key") } } }

    assert_equal "1", @server["key"]
    assert_predicate error, :outcome_unknown?
  ensure
    gates&.each(&:open)
    other&.join
  end

  def test_a_cluster_that_is_down
    100.times { @server.answer("GET", "key", "-CLUSTERDOWN The cluster is down\r\n") }
    client = cluster(@server, max_redirections: 1_000)

    assert_over { |time| client.with_deadline(time) { client.call("GET", "key") } }
    assert_operator @server.commands.count(%w[CLUSTER SLOTS]), :<, 10
  end

  # Its node has done nothing wrong: the topology stays.
  def test_a_cluster_call_after_the_time_is_over
    client = cluster(@server)
    client.call("PING")
    2.times { assert_raises(SolidRedis::TimeoutError) { client.with_deadline(0) { client.call("PING") } } }
    assert_raises(SolidRedis::TimeoutError) { client.with_deadline(0) { client.pipelined { |pipeline| pipeline.call("PING") } } }

    assert_equal "PONG", client.call("PING")
    assert_equal [1, 2], [@server.commands.count(%w[CLUSTER SLOTS]), @server.connection_count]
  end

  # --- Pub/Sub

  def test_a_message_that_does_not_come
    subscription = @config.new_subscription.subscribe("events")
    assert_equal :subscribe, subscription.next_message.type
    assert_over { |time| subscription.with_deadline(time) { subscription.next_message } }
    assert_over { |time| subscription.with_deadline(time) { subscription.each_message { flunk } } }
    assert_raises(SolidRedis::TimeoutError) { subscription.with_deadline(0) { subscription.subscribe("others") } }
    @server.publish("events", "first")

    assert_equal "first", subscription.next_message.payload, "nothing may be lost"
  end

  # --- interruptions

  KINDS.each do |kind|
    # Many short waits for a client that is never free, then many that get it.
    define_method("test_#{kind}_while_waiting_for_a_client") do
      client = @config.new_client
      gate = @server.hold("GET", "key")
      other = Thread.new { client.call("GET", "key") }
      gate.reached
      interrupt(kind, ->(thread) { thread.status == "sleep" }) { client.with_deadline(20) { client.call("PING") } }
      gate.open

      assert_nil other.value
      assert_equal "PONG", client.call("PING")
    end
  end

  private

  # The block must raise once the time is over, and not much later.
  def assert_over(type = SolidRedis::TimeoutError, after: DEADLINE)
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    error = assert_raises(type) { yield after }
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    assert_operator elapsed, :>=, after - 0.01
    assert_operator elapsed, :<, after + 2
    assert_match(/deadline is over|checkout timed out after 0\.\d+s/, error.message)
    error
  end

  def start(server)
    @servers << server
    server
  end

  def pool(**options)
    SolidRedis.config(**PATIENT, **options).new_pool(size: 1, timeout: 20.0)
  end

  def sentinel(*ports)
    sentinels = ports.map { |port| { host: "127.0.0.1", port: port } }
    SolidRedis.sentinel(name: "main", sentinels: sentinels, **PATIENT.slice(:timeout)).new_client
  end

  def sentinel_for(server)
    start(FakeRedisServer.new { |command| command[1] == "sentinels" ? [] : ["127.0.0.1", server.port.to_s] })
  end

  def cluster(*nodes, **options)
    SolidRedis.cluster(nodes: nodes.map { |node| "127.0.0.1:#{node.port}" }, **PATIENT.slice(:timeout), **options).new_client
  end

  # A server that runs the block for each command.
  def listen(&answer)
    server = FakeRedisServer.new { |_command| flunk }
    server.define_singleton_method(:serve) do |socket|
      answer.call(socket) while read_command(socket)
    rescue IOError, SystemCallError
      nil
    end
    start(server).port
  end

  # An address that neither accepts nor refuses a connection. On macOS, those of
  # the loopback do so, except the first one. On Linux, a listener does so once two
  # connections wait to be accepted.
  def with_dead_end
    return yield("127.0.0.2", 6379) if RUBY_PLATFORM.include?("darwin")

    listener = Socket.new(:INET, :STREAM)
    listener.bind(Addrinfo.tcp("127.0.0.1", 0))
    listener.listen(1)
    waiting = Array.new(4) { Socket.new(:INET, :STREAM) }
    waiting.each { |socket| socket.connect_nonblock(listener.local_address, exception: false) }
    yield("127.0.0.1", listener.local_address.ip_port)
  ensure
    [listener, *waiting].compact.each(&:close)
  end

  # The name of the host leads to these addresses.
  def with_addresses(*addresses)
    resolver = Addrinfo.singleton_class
    resolver.alias_method(:resolve_really, :getaddrinfo)
    resolver.define_method(:getaddrinfo) { |*, **| addresses.map { |host, port| Addrinfo.tcp(host, port) } }
    yield
  ensure
    resolver.remove_method(:getaddrinfo)
    resolver.alias_method(:getaddrinfo, :resolve_really)
    resolver.remove_method(:resolve_really)
  end
end
