# frozen_string_literal: true

require "test_helper"
require_relative "support/mini_redis"

# The rules of ReplayTest for a cluster. The router replaces the client that has
# lost its connection, so it has to follow them too. "a" belongs to the second
# node, "b" to the first one.
class ClusterReplayTest < Minitest::Test
  def setup
    @first = MiniRedis.new
    @second = MiniRedis.new
    @nodes = [@first, @second]
    @nodes.each { |node| node.slots = [[0, 8_191, @first.port], [8_192, 16_383, @second.port]] }
    @client = SolidRedis.cluster(nodes: @nodes.map { |node| "127.0.0.1:#{node.port}" }, timeout: 5.0, read_timeout: 0.1).new_client
    @client.call("PING")
  end

  def teardown
    @client.close
    @nodes.each(&:stop)
  end

  LOSSES = {
    "the_connection_is_closed" => ->(node, command) { node.cut(*command) },
    "the_reply_is_late" => ->(node, command) { node.hold(*command) },
  }.freeze

  LOSSES.each do |name, loss|
    define_method("test_a_write_is_not_sent_again_when_#{name}") do
      gate = loss.call(@first, %w[INCR b])
      error = assert_raises(SolidRedis::ConnectionError) { @client.call("INCR", "b") }
      gate.open

      assert_equal "1", @first["b"]
      assert_predicate error, :outcome_unknown?
      assert_equal "1", @client.call("GET", "b"), "the client must still be usable"
    end

    define_method("test_reads_and_declared_writes_are_sent_again_when_#{name}") do
      gates = [loss.call(@first, %w[SET b 1]), loss.call(@first, %w[GET b])]

      assert_equal %w[OK 1], [@client.idempotent_call("SET", "b", "1"), @client.call("GET", "b")]
      gates.each(&:open)
      assert_equal [2, 2], [%w[SET b 1], %w[GET b]].map { |command| @first.commands.count(command) }
    end
  end

  def test_a_blocking_command_is_not_sent_again
    @first["b"] = %w[one two]
    @first.cut("BLPOP", "b", "1")
    error = assert_raises(SolidRedis::ConnectionError) { @client.blocking_call(1, "BLPOP", "b", "1") }

    assert_equal %w[two], @first["b"]
    assert_predicate error, :outcome_unknown?
  end

  # Nothing was sent: the new owner of the key gets the command.
  def test_a_write_goes_to_the_node_that_has_taken_over
    @client.call("SET", "a", "1")
    @first["a"] = "1"
    @first.slots = [[0, 16_383, @first.port]]
    @second.stop
    sleep 0.02

    assert_equal 2, @client.call("INCR", "a")
  end

  def test_redirections_are_followed_for_writes_too
    @first.answer("INCR", "b", "-TRYAGAIN Multiple keys request during rehashing of slot\r\n")
    move("INCR", "b", times: 1)

    assert_equal 1, @client.call("INCR", "b")
    assert_equal "1", @second["b"]
  end

  # The write itself has not left.
  def test_a_write_is_sent_if_only_asking_was_lost
    @first.answer("INCR", "b", "-ASK 3300 127.0.0.1:#{@second.port}\r\n")
    @second.cut("ASKING")
    @client.call("INCR", "b")

    assert_equal 1, @nodes.sum { |node| node["b"].to_i }
  end

  def test_an_error_that_follows_does_not_hide_the_first_time
    @first.cut("SET", "b", "1")
    @first.answer("SET", "b", "1", "-LOADING Redis is loading the dataset in memory\r\n")
    assert_predicate assert_raises(SolidRedis::CommandError) { @client.idempotent_call("SET", "b", "1") }, :outcome_unknown?

    @client.call("PING")
    @nodes.each(&:stop_listening)
    @first.cut("SET", "b", "2")
    assert_predicate assert_raises(SolidRedis::ConnectionError) { @client.idempotent_call("SET", "b", "2") }, :outcome_unknown?
    refute_predicate assert_raises(SolidRedis::ConnectionError) { @client.call("INCR", "b") }, :outcome_unknown?
  end

  # --- pipelines: each node gets its own one

  def test_a_pipeline_that_fails_on_one_node_tells_about_the_others
    @first.cut("GET", "b")
    error = assert_raises(SolidRedis::ConnectionError) { pipelined(%w[INCR a], %w[GET b]) }

    assert_equal "1", @second["a"]
    assert_predicate error, :outcome_unknown?
  end

  def test_a_pipeline_of_reads_that_fails_on_one_node_has_changed_nothing
    @first.cut("GET", "b")

    refute_predicate assert_raises(SolidRedis::ConnectionError) { pipelined(%w[GET a], %w[GET b]) }, :outcome_unknown?
  end

  def test_a_pipeline_that_never_left_has_changed_nothing
    @nodes.each(&:stop)

    refute_predicate assert_raises(SolidRedis::ConnectionError) { pipelined(%w[INCR a], %w[INCR b]) }, :outcome_unknown?
  end

  def test_a_redirected_command_of_a_pipeline_keeps_its_declaration
    move("SET", "b", "1", times: 2)
    @second.cut("SET", "b", "1")
    replies = @client.pipelined do |pipeline|
      pipeline.call("GET", "a")
      pipeline.idempotent_call("SET", "b", "1")
    end

    assert_equal [nil, "OK"], replies
    assert_equal "1", @second["b"]
  end

  def test_a_redirected_command_of_a_pipeline_that_is_not_declared
    move("INCR", "b", times: 2)
    @second.cut("INCR", "b")
    error = assert_raises(SolidRedis::ConnectionError) { pipelined(%w[GET a], %w[INCR b]) }

    assert_equal %w[1], @nodes.filter_map { |node| node["b"] }
    assert_predicate error, :outcome_unknown?
  end

  # The redirected command never left, but the other one has run.
  { %w[GET b] => false, %w[INCR b] => true }.each do |other, unknown|
    define_method("test_a_redirection_to_a_node_that_is_gone_after_#{other.first}") do
      @second.stop_listening
      move("SET", "{b}", "1", times: 3)
      error = assert_raises(SolidRedis::ConnectionError) { pipelined(other, %w[SET {b} 1]) }

      assert_equal unknown, error.outcome_unknown?
      assert_empty(@nodes.filter_map { |node| node["{b}"] })
    end
  end

  private

  # The first node answers that +command+ belongs to the second one.
  def move(*command, times:)
    times.times { @first.answer(*command, "-MOVED 3300 127.0.0.1:#{@second.port}\r\n") }
  end

  def pipelined(*commands)
    @client.pipelined { |pipeline| commands.each { |command| pipeline.call_v(command) } }
  end
end
