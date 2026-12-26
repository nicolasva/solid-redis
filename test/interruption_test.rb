# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "support/interruptions"
require_relative "support/mini_redis"
require_relative "support/pool_state"

# Interrupts pooled calls everywhere, their cleanup included. The next caller
# must find a free client, and receive its own reply from its own session.
class InterruptionTest < Minitest::Test
  include Interruptions

  LIBRARY = File.join(File.dirname($LOADED_FEATURES.find { |path| path.end_with?("/solid_redis/pool.rb") }), "")
  EVENTS = %i[line call return c_call c_return b_call b_return].freeze

  # The lines that start an ensure clause and lead straight to a mask, or do all
  # that has to be done with a single call.
  STRAIGHT = %w[client.rb pool.rb lock.rb deadline.rb sentinel/resolve_service.rb cluster/discover_service.rb].flat_map do |name|
    path = File.join(LIBRARY, name)
    lines = File.foreach(path).with_index(1).select do |line, _|
      line.match?(/\{ connection\.close|\{ Connection\.release|client&\.close|client\.close if|if pending$|mutex\.unlock if|Lock\.pass_on|\] = outer$/)
    end
    lines.map { |_, number| [path, number] }
  end

  # Traced like calls, but single instructions: Ruby does not look for
  # interruptions there.
  INSTRUCTIONS = %i[<< + == client loan loan= thread thread=].freeze

  # What the interrupted caller does. In database 3, "theirs" has no value.
  LOANS = {
    "a_first_call" => ->(pool) { pool.call("GET", "mine") },
    "a_later_call" => ->(pool) { pool.call("GET", "mine") },
    "a_loan_with_a_session" => ->(pool) { pool.with { |client| client.call("SELECT", 3); client.call("GET", "mine") } },
    "a_loan_with_a_deadline" => ->(pool) { pool.with(deadline: 5) { |client| client.call("GET", "mine") } },
  }.freeze

  def setup
    @directory = Dir.mktmpdir
    @server = MiniRedis.new(path: File.join(@directory, "redis"))
    @server["mine"] = "mine"
    @server["theirs"] = "theirs"
    @config = SolidRedis.config(path: @server.path, timeout: 2.0)
    @pool = @config.new_pool(size: 1, timeout: 0.1)
  end

  def teardown
    @leave&.push(true)
    @pool.close
    @server.stop
    FileUtils.remove_entry(@directory)
  end

  LOANS.each do |name, loan|
    %i[raise kill].each do |kind|
      define_method(:"test_#{kind}_at_every_step_of_#{name}") do
        at_every_step(kind) do |step|
          @pool.with(&:close) if name == "a_first_call"
          interrupted_at(kind, step) { loan.call(@pool) }
        end
        assert_idle @pool
      end
    end
  end

  # The first interruption lands while the caller waits for its reply, the
  # second one at every step of the cleanup that follows.
  %i[raise kill].each do |kind|
    define_method(:"test_#{kind}_at_every_step_of_the_cleanup") do
      at_every_step(kind) { |step| interrupted_twice(kind, step, @pool) }
      assert_idle @pool
    end

    define_method(:"test_#{kind}_at_every_step_of_the_cleanup_without_a_pool") do
      client = @config.new_client
      at_every_step(kind, client) { |step| interrupted_twice(kind, step, client) }
      client.close
      wait_until { @server.open_connections.zero? }
    end
  end

  # The same while a connection is being opened: nobody else knows it yet.
  %i[raise kill].each do |kind|
    define_method(:"test_#{kind}_at_every_step_of_the_cleanup_of_a_handshake") do
      client = @config.new_client(name: "worker")
      at_every_step(kind, client) do |step|
        client.close
        interrupted_twice(kind, step, client, "CLIENT", "SETNAME", "worker")
      end
    end

    define_method(:"test_#{kind}_at_every_step_of_the_cleanup_of_a_tls_handshake") do
      silent = SilentServer.new(path: "#{@server.path}-tls")
      client = SolidRedis.config(path: silent.path, ssl: true, timeout: 5.0).new_client
      waiting = ->(thread) { silent.open_connections == 1 && thread.status == "sleep" && sleep(0.002) }
      step = 0
      while (place = interrupted_at(kind, step += 1, waiting) { client.call("PING") })
        wait_until { silent.open_connections.zero? }
      end
      assert_operator step, :>, 25, place
    ensure
      silent.stop
    end
  end

  # The address of the server may come from a Sentinel, or from the slot table of
  # a cluster. Nobody else knows the connection that asks for it, and every later
  # call relies on what it has changed.
  %i[raise kill].each do |kind|
    define_method(:"test_#{kind}_at_every_step_of_a_lookup_by_sentinel") do
      sentinels = [{ host: "127.0.0.1", port: (server = LookupServer.new).port }]
      config = SolidRedis.sentinel(name: "main", sentinels: sentinels, timeout: 2.0)
      interrupt_every_lookup(kind, server, -> { config.tap(&:reset).resolve })
    end

    define_method(:"test_#{kind}_at_every_step_of_a_lookup_in_a_cluster") do
      server = LookupServer.new
      state = SolidRedis.cluster(nodes: ["127.0.0.1:#{server.port}"], timeout: 2.0).state
      interrupt_every_lookup(kind, server, -> { state.refresh }, -> { state.any_node })
    end

    define_method(:"test_#{kind}_at_every_step_of_a_loan_that_outlives_the_pool") do
      step = 0
      loop do
        pool = @config.new_pool(size: 1)
        place = interrupted_at(kind, step += 1) { pool.with { |client| client.call("GET", "mine").then { pool.close } } }
        pool.close
        wait_until { @server.open_connections.zero? }
        break assert_operator(step, :>, 25) unless place
      end
    end
  end

  # A first interruption lands at the start of the cleanup of a loan, so it has to
  # be done again. The second one lands at every step that follows.
  %i[raise kill].each do |kind|
    define_method(:"test_#{kind}_during_the_second_cleanup_of_a_loan") do
      gap = 0
      loop do
        pool = @config.new_pool(size: 1, timeout: 0.05)
        place = interrupted_at(kind, 1, from: :put_back, again: gap += 1) { pool.call("GET", "mine") }
        assert_equal "theirs", pool.call("GET", "theirs"), "after #{kind} at #{place}"
        assert_idle pool, exact: false
        pool.close
        break assert_operator(gap, :>, 10) unless place
      end
    end
  end

  # Nothing is forced here: the interruption is waiting when #close is called, and
  # lands at the first place where Ruby looks for one.
  %i[raise kill].each do |kind|
    define_method(:"test_a_#{kind}_that_is_waiting_does_not_leave_a_connection_open") do
      client = @config.new_client
      client.call("GET", "mine")
      closing = Thread.new do
        caller = Thread.current
        Thread.handle_interrupt(Object => :never) do
          Thread.new { kind == :kill ? caller.kill : caller.raise(Stop) }.join
          Thread.handle_interrupt(Object => :immediate) { client.close }
        end
        :finished
      rescue Stop
        nil
      end
      assert_nil closing.value
      wait_until { @server.open_connections.zero? }
    end
  end

  # Ruby does not defer the exception of a signal handler. A connection may then
  # stay open until the garbage collector runs, but no slot is lost.
  def test_an_exception_of_a_signal_handler_at_every_step
    step = 0
    loop do
      pool = @config.new_pool(size: 1, timeout: 0.05)
      place = interrupted_at(:signal, step += 1) { pool.call("GET", "mine") }
      assert_idle pool, exact: false
      pool.close
      break assert_operator(step, :>, 25) unless place
    end
  end

  # The interruption lands at every step of the end of a loan, and another thread
  # runs before the cleanup goes on: it takes the client if it is already back.
  %i[raise kill signal].each do |kind|
    define_method(:"test_#{kind}_while_another_thread_takes_the_client") do
      step = 0
      loop do
        pool = @config.new_pool(size: 1, timeout: 1.0)
        taken, release = Queue.new, Queue.new
        borrower = nil
        place = interrupted_at(kind, step += 1, contended: true) do |start|
          pool.with do
            borrower = Thread.new { pool.with { taken << true; release.pop } }
            wait_until { borrower.status == "sleep" }
            start.call
          end
        end
        wait_until { !taken.empty? }
        pool.instance_variable_set(:@timeout, 0.001)
        assert_raises(SolidRedis::CheckoutTimeoutError, "lent twice after #{kind} at #{place}") { pool.with { nil } }
        release << true
        borrower.join
        assert_idle pool, exact: false
        pool.close
        break assert_operator(step, :>, 10) unless place
      end
    end
  end

  %i[raise kill].each do |kind|
    define_method(:"test_#{kind}_and_more_interruptions_at_any_time") do
      @pool = @config.new_pool(size: 3, timeout: 5)
      wrong = Queue.new
      Array.new(6) do |index|
        Thread.new do
          key = index.even? ? "mine" : "theirs"
          300.times do |turn|
            caller = Thread.new do
              Thread.current.report_on_exception = false
              loop { LOANS["a_loan_with_a_session"].call(@pool) } if turn % 5 == 4
              loop { @pool.call("GET", key).then { |value| wrong << value unless value == key } }
            end
            sleep rand * 0.002
            caller.kill if kind == :kill
            (1 + turn % 12).times { caller.raise(Stop) }
            caller.join rescue nil
          end
        end
      end.each(&:join)

      assert_equal 0, wrong.size
      # Now and then, Ruby 3.2 loses the socket of an interrupted UNIXSocket.new.
      assert_idle @pool, exact: RUBY_VERSION >= "3.3"
    end
  end

  private

  # A Sentinel or a cluster node that gives its own address. It only announces two
  # slots: the client would go through 16,384 steps for a complete table.
  class LookupServer < MiniRedis
    def control(session, name, arguments)
      case name
      when "SENTINEL" then encode(arguments.first == "sentinels" ? [] : ["127.0.0.1", port.to_s])
      when "CLUSTER" then encode([[0, 1, ["127.0.0.1", port, "node"]]])
      else super
      end
    end

    # Answers the end of a connection with a reset: thousands of closed ports
    # would otherwise stay reserved for a while.
    def serve(socket)
      socket.setsockopt(Socket::Option.linger(true, 0))
      super
    end
  end

  def interrupt_every_lookup(kind, server, lookup, later = lookup)
    step = 0
    while (place = interrupted_at(kind, step += 1, &lookup))
      wait_until { server.open_connections.zero? }
      assert_equal server.port, later.call&.port, "after #{kind} at #{place}"
    end
    assert_operator step, :>, 25
  ensure
    server.stop
  end

  # Yields 1, 2, 3... until the block returns nil, and checks the next calls. No
  # connection is left open either.
  def at_every_step(kind, redis = @pool)
    step = 0
    while (place = yield(step += 1))
      begin
        2.times { assert_equal "theirs", redis.call("GET", "theirs"), "after #{kind} at #{place}" }
        assert_nil @deadline, "after #{kind} at #{place}"
        wait_until { @server.open_connections == 1 }
      rescue SolidRedis::Error => error
        flunk "#{error.class} after #{kind} at #{place}"
      end
    end
    assert_operator step, :>, 25
  end

  def interrupted_twice(kind, step, redis, *held)
    held = ["GET", "mine"] if held.empty?
    gate = @server.hold(*held)
    interrupted_at(kind, step, gate) { redis.call("GET", "mine") }.tap { gate.open }
  end

  # Runs the block in a thread and interrupts it at the given step. Returns the
  # place, or nil if there are fewer steps. The steps count from the start, or
  # - from a first interruption, which lands at the point given as +first+;
  # - from the first call of the method +from+;
  # - from the moment when the block asks for it, if other threads compete: they
  #   run at every step that follows the interruption.
  # With +again+, another interruption lands that many steps later.
  #
  # The thread lives until the next interruption, unless it was killed: the pool
  # would find a slot that was lost by a dead thread.
  def interrupted_at(kind, wanted, first = nil, from: nil, contended: false, again: nil)
    @leave&.push(true)
    @leave = leave = Queue.new
    ended = false
    step = 0
    places = []
    targets = [wanted, *(wanted + again if again)]
    counting = !(first || from || contended)
    victim = Thread.new do
      Thread.current.report_on_exception = false
      trace = TracePoint.new(*EVENTS) do |point|
        next sleep(0.0003) if contended && places.any?

        counting = true if from && point.method_id == from
        next unless counting && interruptible?(point) && targets.include?(step += 1)

        places << "#{File.basename(point.path)}:#{point.lineno} (#{point.event} #{point.method_id})"
        raise Stop if kind == :signal

        target = Thread.current
        Thread.new { kind == :kill ? target.kill : target.raise(Stop) }.join
      end
      start = -> { counting = true }
      begin
        trace.enable(target_thread: Thread.current) { contended ? yield(start) : yield }
      rescue Stop
        nil
      end
      @deadline = SolidRedis::Deadline.left
      ended = true
      leave.pop
    ensure
      ended = true
    end
    if first
      wait_for(first, victim)
      wait_until { victim.status == "sleep" } # it waits for its reply
      counting = true
      victim.raise(Stop)
    end
    Thread.pass until ended && victim.stop?
    victim.join unless victim.alive?
    return places.join(" then ") if places.length == targets.length

    # There are less steps if a reply is already there when it is awaited.
    assert_operator step, :>, wanted - 50, "some steps were not counted"
    nil
  end

  # Ruby looks for interruptions when a method, a block or a function written in C
  # returns, when it jumps, and when it waits. So nothing lands between the start
  # of an ensure clause and a mask that comes first in it, nor in the call of
  # #backtrace by raise. One window is left out because only Ruby could close it:
  # a new socket is lost if an interruption lands before UNIXSocket.new returns it.
  def interruptible?(point)
    return false unless point.path.start_with?(LIBRARY) && point.method_id != :backtrace
    return false if %i[c_call c_return].include?(point.event) && INSTRUCTIONS.include?(point.method_id)
    return false if point.event == :c_return && point.return_value.is_a?(BasicSocket)

    @straight = true if point.event == :line && STRAIGHT.include?([point.path, point.lineno])
    skipped = @straight && %i[line call c_call].include?(point.event)
    @straight = false if !skipped || point.method_id == :handle_interrupt
    !skipped
  end

  # All the clients can be lent at the same time, and they are as good as new.
  def assert_idle(pool, exact: true)
    count = PoolState.created(pool)
    borrow(pool, count) do |clients|
      assert_equal count, clients.uniq(&:object_id).length
      clients.each { |client| assert_equal "theirs", client.call("GET", "theirs") }
      wait_until { @server.open_connections == count } if exact
    end
    assert_equal count, PoolState.free(pool)
  end

  def borrow(pool, count, clients = [], &block)
    return yield(clients) if count.zero?

    pool.with { |client| borrow(pool, count - 1, [client, *clients], &block) }
  end
end
