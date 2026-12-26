# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# What happens to a command when its connection fails. It depends on how much of
# it has left, and on what it does: a command that may have changed something is
# not sent again behind the back of its caller, who could not know that it ran
# twice.
class ReplayTest < Minitest::Test
  include Interruptions

  WRITE = %w[INCR counter].freeze
  READ = %w[GET counter].freeze

  def setup
    @server = MiniRedis.new
    @server["counter"] = "1"
    @client = client
  end

  def teardown
    @client.close
    @other&.close
    @server.stop
  end

  # Ways to lose a reply after the whole command has been sent.
  LOSSES = {
    "the_connection_is_closed" => ->(server, command) { server.cut(*command) },
    "the_reply_is_cut" => ->(server, command) { server.cut(*command, after: 1) },
    "the_reply_is_late" => ->(server, command) { server.hold(*command) },
  }.freeze

  LOSSES.each do |name, loss|
    define_method("test_a_write_is_not_sent_again_when_#{name}") do
      gate = loss.call(@server, WRITE)
      error = assert_raises(SolidRedis::ConnectionError) { @client.call(*WRITE) }
      gate.open

      assert_equal 1, sent(WRITE)
      assert_equal "2", @server["counter"]
      assert_predicate error, :outcome_unknown?
      assert_equal "2", @client.call("GET", "counter"), "the client must still be usable"
    end

    define_method("test_a_read_is_sent_again_when_#{name}") do
      gate = loss.call(@server, READ)

      assert_equal "1", @client.call(*READ)
      gate.open
      assert_equal 2, sent(READ)
    end

    define_method("test_a_declared_write_is_sent_again_when_#{name}") do
      command = %w[SET key value]
      gate = loss.call(@server, command)

      assert_equal "OK", @client.idempotent_call(*command)
      gate.open
      assert_equal 2, sent(command)
      assert_equal "value", @server["key"]
    end

    define_method("test_a_blocking_command_is_not_sent_again_when_#{name}") do
      command = %w[BLPOP jobs 1]
      @server["jobs"] = %w[one two]
      gate = loss.call(@server, command)
      error = assert_raises(SolidRedis::ConnectionError) { @client.blocking_call(0.01, *command) }
      gate.open

      assert_equal 1, sent(command)
      assert_equal %w[two], @server["jobs"]
      assert_predicate error, :outcome_unknown?
    end
  end

  # --- pipelines: a part of the commands may have run

  def test_a_pipeline_with_a_write_is_not_sent_again
    @server.cut("GET", "other")
    error = assert_raises(SolidRedis::ConnectionError) { pipelined(WRITE, %w[GET other], WRITE) }

    assert_equal 1, sent(WRITE)
    assert_equal "2", @server["counter"]
    assert_predicate error, :outcome_unknown?
  end

  def test_a_pipeline_of_reads_is_sent_again
    @server.cut("GET", "other")

    assert_equal ["1", nil], pipelined(READ, %w[GET other])
    assert_equal [2, 2], [sent(READ), sent(%w[GET other])]
  end

  def test_a_pipeline_of_reads_and_declared_writes_is_sent_again
    @server.cut("SET", "key", "value")
    replies = @client.pipelined do |pipeline|
      assert_nil pipeline.call(*READ)
      assert_nil pipeline.idempotent_call("SET", "key", "value")
      assert_nil pipeline.idempotent_call_v(%w[SET other value])
    end

    assert_equal %w[1 OK OK], replies
    assert_equal 2, sent(%w[SET key value])
  end

  # The same command counts for each place where it stands.
  def test_a_declaration_only_counts_for_its_own_place_in_the_pipeline
    command = %w[RPUSH jobs job-1]
    @server.cut(*command)
    error = assert_raises(SolidRedis::ConnectionError) do
      @client.pipelined do |pipeline|
        pipeline.call_v(command)
        pipeline.idempotent_call_v(command)
      end
    end

    assert_equal %w[job-1], @server["jobs"]
    assert_predicate error, :outcome_unknown?
  end

  def test_a_transaction_is_sent_again_if_it_is_declared
    @server.cut("EXEC")
    replies = @client.pipelined do |pipeline|
      pipeline.call("MULTI")
      pipeline.idempotent_call("SET", "key", "value")
      pipeline.idempotent_call("EXEC")
    end

    assert_equal ["OK", "QUEUED", ["OK"]], replies
    assert_equal 2, sent(%w[EXEC])
  end

  def test_a_transaction_is_not_sent_again_otherwise
    @server.cut("EXEC")
    error = assert_raises(SolidRedis::ConnectionError) { pipelined(%w[MULTI], WRITE, %w[EXEC]) }

    assert_equal 1, sent(%w[EXEC])
    assert_equal "2", @server["counter"]
    assert_predicate error, :outcome_unknown?
  end

  # --- before the command has left

  # It is found before the command is sent: nothing can have run.
  def test_an_idle_connection_closed_by_the_server_costs_nothing
    @server["jobs"] = %w[one]
    [WRITE, READ, %w[BLPOP jobs 1]].each do |command|
      @client.call("PING")
      @server.disconnect_all
      sleep 0.02
      command.first == "BLPOP" ? @client.blocking_call(1, *command) : @client.call(*command)
      assert_equal 1, sent(command)
    end
    assert_equal "2", @server["counter"]
  end

  # On a UNIX socket, the first byte already fails if the server has gone.
  def test_a_command_of_which_nothing_has_left_is_sent_again
    Dir.mktmpdir do |directory|
      server = MiniRedis.new(path: File.join(directory, "redis"))
      @other = SolidRedis.config(path: server.path).new_client
      {
        1 => -> { @other.call("INCR", "counter") },
        3 => -> { @other.pipelined { |pipeline| 2.times { pipeline.call("INCR", "counter") } }.last },
      }.each do |expected, request|
        @other.call("PING")
        skip_the_look_at(@other)
        server.disconnect_all
        assert_equal expected, request.call
      end
      assert_equal 3, server.commands.count(%w[INCR counter])
    ensure
      server&.stop
    end
  end

  # Redis only runs a command that it has received to its last byte.
  def test_a_command_that_has_left_in_part_is_sent_again
    value = "x" * 8_388_608
    assert_equal "OK", cut_while_sending { @client.call("SET", "large", value) }
    assert_equal value, @server["large"]
    assert_equal 1, sent(["SET", "large", value])
  end

  # Its first commands may have been complete.
  def test_a_pipeline_that_has_left_in_part_is_not_sent_again
    gate = @server.hold(*WRITE)
    error = assert_raises(SolidRedis::ConnectionError) do
      cut_while_sending(gate) { pipelined(WRITE, ["SET", "large", "x" * 8_388_608]) }
    end

    assert_equal 1, sent(WRITE)
    assert_equal "2", @server["counter"]
    assert_predicate error, :outcome_unknown?
  end

  def test_a_blocking_command_that_has_left_in_part_did_not_run
    error = assert_raises(SolidRedis::ConnectionError) do
      cut_while_sending { @client.blocking_call(1, "BLPOP", "x" * 8_388_608, 1) }
    end

    refute_predicate error, :outcome_unknown?
  end

  def test_nothing_was_sent_if_no_connection_can_be_opened
    @server.stop_listening
    [-> { @client.call(*WRITE) }, -> { pipelined(WRITE) }, -> { @client.idempotent_call(*WRITE) }, -> { @client.blocking_call(1, *WRITE) }].each do |request|
      refute_predicate assert_raises(SolidRedis::ConnectionError, &request), :outcome_unknown?
    end
  end

  # The command itself has not left.
  def test_every_command_is_sent_if_only_the_handshake_was_lost
    @other = config.new_client(name: "worker")
    @server["jobs"] = %w[one]
    requests = [-> { @other.call(*WRITE) }, -> { @other.pipelined { |pipeline| pipeline.call(*WRITE) } }, -> { @other.blocking_call(1, "BLPOP", "jobs", "1") }]
    results = requests.map do |request|
      @other.close
      @server.cut("CLIENT", "SETNAME", "worker")
      request.call
    end

    assert_equal [2, [3], %w[jobs one]], results
  end

  # --- how often

  def test_reconnect_attempts_limits_the_number_of_times
    { 0 => 1, 1 => 2, 2 => 3 }.each do |attempts, expected|
      command = ["SET", "key", attempts.to_s]
      @other&.close
      @other = client(reconnect_attempts: attempts)
      4.times { @server.cut(*command) }
      error = assert_raises(SolidRedis::ConnectionError) { @other.idempotent_call(*command) }

      assert_equal expected, sent(command)
      assert_predicate error, :outcome_unknown?
    end
  end

  def test_no_command_is_sent_again_without_reconnect_attempts
    @other = client(reconnect_attempts: 0)
    @server.cut(*READ)
    refute_predicate assert_raises(SolidRedis::ConnectionError) { @other.call(*READ) }, :outcome_unknown?
    @server.cut(*WRITE)
    assert_predicate assert_raises(SolidRedis::ConnectionError) { @other.call(*WRITE) }, :outcome_unknown?

    assert_equal [1, 1], [sent(READ), sent(WRITE)]
  end

  # --- what the last error says about the first time

  def test_an_error_that_answers_the_second_time_does_not_hide_the_first_one
    command = %w[SET key value]
    @server.cut(*command)
    @server.answer(*command, "-LOADING Redis is loading the dataset in memory\r\n")
    error = assert_raises(SolidRedis::CommandError) { @client.idempotent_call(*command) }

    assert_equal "value", @server["key"]
    assert_predicate error, :outcome_unknown?
  end

  def test_the_same_in_a_pipeline_and_inside_a_reply
    @server.cut("EXEC")
    @server.answer("EXEC", "*2\r\n-ERR nested\r\n+after\r\n")
    replies = @client.pipelined(exception: false) do |pipeline|
      pipeline.idempotent_call("FAIL")
      pipeline.call("MULTI")
      pipeline.idempotent_call("EXEC")
    end

    assert_predicate replies.first, :outcome_unknown?
    assert_predicate replies.last.first, :outcome_unknown?
  end

  def test_an_error_reply_alone_is_a_known_outcome
    refute_predicate assert_raises(SolidRedis::CommandError) { @client.call("FAIL") }, :outcome_unknown?
    refute_predicate assert_raises(SolidRedis::CommandError) { @client.idempotent_call("FAIL") }, :outcome_unknown?
    refute_predicate pipelined(%w[FAIL], exception: false).first, :outcome_unknown?
  end

  def test_an_error_that_answers_a_read_the_second_time_is_a_known_outcome
    @server.cut(*READ)
    @server.answer(*READ, "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n")

    refute_predicate assert_raises(SolidRedis::CommandError) { @client.call(*READ) }, :outcome_unknown?
  end

  def test_a_failed_reconnection_does_not_hide_the_first_time
    @client.call("PING")
    @server.stop_listening
    @server.cut("SET", "key", "value")
    error = assert_raises(SolidRedis::ConnectionError) { @client.idempotent_call("SET", "key", "value") }

    assert_equal "value", @server["key"]
    assert_predicate error, :outcome_unknown?
  end

  def test_nor_does_a_refused_password
    server = MiniRedis.new(password: "sesame")
    @other = SolidRedis.config(port: server.port, password: "sesame").new_client
    @other.call("PING")
    server.password = "changed"
    server.cut("SET", "key", "value")
    error = assert_raises(SolidRedis::AuthenticationError) { @other.idempotent_call("SET", "key", "value") }

    assert_equal "value", server["key"]
    assert_predicate error, :outcome_unknown?
  ensure
    server&.stop
  end

  # Such a reply cannot be trusted, and neither can the connection.
  def test_a_reply_that_cannot_be_read
    malformed = "?\r\n"
    @server.answer(*WRITE, malformed)
    assert_predicate assert_raises(SolidRedis::ProtocolError) { @client.call(*WRITE) }, :outcome_unknown?
    @server.answer("SET", "key", "value", "+OK\r\n+OK\r\n")
    assert_predicate assert_raises(SolidRedis::ProtocolError) { @client.idempotent_call("SET", "key", "value") }, :outcome_unknown?
    @server.answer(*READ, malformed)
    refute_predicate assert_raises(SolidRedis::ProtocolError) { @client.call(*READ) }, :outcome_unknown?

    assert_equal [1, 1, 1], [sent(WRITE), sent(%w[SET key value]), sent(READ)]
  end

  # --- connections with settings of the caller

  def test_nothing_is_sent_again_if_the_connection_had_settings
    @client.call("SELECT", 3)
    @server.cut(*READ)
    refute_predicate assert_raises(SolidRedis::ConnectionError) { @client.call(*READ) }, :outcome_unknown?
    @client.close
    @client.call("SELECT", 3)
    @server.cut("SET", "key", "value")
    assert_predicate assert_raises(SolidRedis::ConnectionError) { @client.idempotent_call("SET", "key", "value") }, :outcome_unknown?
    refute_predicate assert_raises(SolidRedis::ConnectionError) { @client.call(*WRITE) }, :outcome_unknown?, "this one was refused"

    assert_equal [1, 1, 0], [sent(READ), sent(%w[SET key value]), sent(WRITE)]
  end

  def test_the_first_error_tells_what_has_happened_to_the_connection_with_settings
    @client.call("SELECT", 3)
    gate = @server.hold(*READ)
    first, second = Array.new(2) { assert_raises(SolidRedis::ConnectionError) { @client.call(*READ) } }
    gate.open

    assert_instance_of SolidRedis::TimeoutError, first
    assert_match(/#close/, second.message)
  end

  # These only concern their own connection, which is gone.
  def test_a_setting_whose_reply_is_lost_is_made_again
    [%w[SELECT 3], %w[MULTI], %w[WATCH key], %w[READONLY], %w[CLIENT SETNAME worker]].each do |command|
      @client.close
      @server.cut(*command)

      assert_equal "OK", @client.call(*command)
      assert_equal 2, sent(command)
    end
  end

  # --- what counts as a read

  def test_commands_that_only_read
    commands = [
      %w[GET a], %w[get a], [:get, "a"], ["Get", "a"], [%w[GET a]], %w[MGET a b], %w[HGETALL a], %w[ZRANGE a 0 -1], %w[XRANGE a - +],
      %w[XREAD COUNT 1 STREAMS a 0], %w[SORT_RO a], %w[EVAL_RO return 0], %w[PING], %w[INFO], %w[INFO server], %w[COMMAND],
      %w[COMMAND COUNT], %w[CONFIG GET maxmemory], %w[config get maxmemory], %w[CLUSTER SLOTS], %w[OBJECT ENCODING a], %w[XINFO STREAM a],
      %w[MEMORY USAGE a], %w[SCRIPT EXISTS a], %w[SENTINEL get-master-addr-by-name mymaster], %w[CLIENT LIST],
    ]
    assert_equal commands, (commands.select { |command| SolidRedis::Replay.safe?(command) })
  end

  # When in doubt, a command counts as a write.
  def test_commands_that_write_or_are_unknown
    commands = [
      %w[SET a 1], %w[INCR a], %w[GETSET a 1], %w[GETDEL a], %w[GETEX a], %w[SPOP a], %w[RPOP a], %w[SORT a STORE b], %w[GEORADIUS a],
      %w[BITFIELD a], %w[XREADGROUP GROUP g c STREAMS a >], %w[EVAL return 0], %w[EVALSHA a 0], %w[FCALL a 0], %w[PUBLISH a b],
      %w[EXEC], %w[WAIT 1 0], %w[CONFIG], %w[CONFIG SET a 1], %w[CONFIG RESETSTAT], %w[CLUSTER FAILOVER], %w[SCRIPT LOAD a],
      %w[SCRIPT FLUSH], %w[CLIENT KILL a], %w[CLIENT PAUSE 1], %w[MEMORY PURGE], %w[SLOWLOG RESET], %w[SENTINEL FAILOVER mymaster],
      %w[FLUSHALL], %w[DEBUG SLEEP 1], %w[JSON.SET a $ 1], %w[JSON.GET a], %w[FUTURE a], ["GET a"],
    ]
    assert_empty(commands.select { |command| SolidRedis::Replay.safe?(command) })
  end

  # --- the other classes

  def test_a_pool_follows_the_same_rules
    pool = config.new_pool(size: 1)
    @server.cut(*WRITE)
    assert_predicate assert_raises(SolidRedis::ConnectionError) { pool.call(*WRITE) }, :outcome_unknown?
    @server.cut("SET", "key", "1")
    assert_equal "OK", pool.idempotent_call("SET", "key", "1")
    @server.cut("SET", "key", "2")
    assert_equal "OK", pool.idempotent_call_v(%w[SET key 2])

    assert_equal %w[2 2], [@server["counter"], @server["key"]]
  ensure
    pool&.close
  end

  def test_waiting_for_a_client_of_the_pool_is_a_known_outcome
    pool = config.new_pool(size: 1, timeout: 0.01)
    pool.with do
      thread = Thread.new { assert_raises(SolidRedis::CheckoutTimeoutError) { pool.call(*WRITE) } }
      refute_predicate thread.value, :outcome_unknown?
    end
  ensure
    pool&.close
  end

  def test_a_subscription_refuses_declared_calls_too
    @other = config.new_subscription
    %i[idempotent_call idempotent_call_v].each do |name|
      assert_raises(SolidRedis::Error) { @other.public_send(name, "SET", "key", "value") }
    end
    assert_empty @server.commands
  end

  def test_the_rules_are_the_same_in_a_ractor
    @server.cut(*WRITE)
    @server.cut(*READ)
    ractor = Ractor.new(config) do |config|
      client = config.new_client
      unknown = begin
        client.call("INCR", "counter")
      rescue SolidRedis::ConnectionError => error
        error.outcome_unknown?
      end
      [unknown, client.call("GET", "counter"), client.idempotent_call("SET", "key", "value")]
    ensure
      client&.close
    end

    assert_equal [true, "2", "OK"], ractor_result(ractor)
  end

  private

  def config(**options)
    SolidRedis.config(port: @server.port, timeout: 5.0, read_timeout: 0.1, **options)
  end

  def client(**options)
    config(**options).new_client
  end

  # How many times Redis has received +command+.
  def sent(command)
    @server.commands.count(command)
  end

  def pipelined(*commands, exception: true)
    @client.pipelined(exception: exception) { |pipeline| commands.each { |command| pipeline.call_v(command) } }
  end

  # Closes the connection while the client is still sending: Redis has stopped
  # reading, at once or at the gate, and the request is too long for the buffers
  # of the socket.
  def cut_while_sending(gate = nil, &request)
    @client.call("PING")
    @server.stop_reading unless gate
    thread = Thread.new(&request)
    thread.report_on_exception = false
    gate&.reached
    sleep 0.05
    wait_until { thread.status == "sleep" }
    @server.disconnect_all
    gate&.open
    @server.resume_reading
    thread.value
  end

  # A client only looks at a connection that has been idle for a while.
  def skip_the_look_at(client)
    client.instance_variable_get(:@connection).instance_variable_set(:@used_at, Float::INFINITY)
  end
end
