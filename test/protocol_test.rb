# frozen_string_literal: true

require "test_helper"
require_relative "support/mini_redis"

# Data that is not the reply of the last command: RESP3 push messages, which
# are legitimate once the caller has asked for RESP3, and everything else.
class ProtocolTest < Minitest::Test
  PUSH = ">2\r\n$10\r\ninvalidate\r\n*1\r\n$3\r\nkey\r\n"

  def setup
    @server = MiniRedis.new
    @server["key"] = "value"
    @server["other"] = "other value"
    @pool = config.new_pool(size: 1)
  end

  def teardown
    @pool.close
    @server.stop
  end

  # RAW makes the server send its argument as the reply.
  def test_a_reply_followed_by_another_one_is_refused
    error = assert_raises(SolidRedis::ProtocolError) { @pool.call("RAW", "+first\r\n+second\r\n") }

    refute_match(/first|second/, error.message)
    assert_equal "value", @pool.call("GET", "key")
    assert_equal 2, @server.connection_count
  end

  def test_the_same_in_a_pipeline
    assert_raises(SolidRedis::ProtocolError) do
      @pool.pipelined { |pipeline| pipeline.call("GET", "key"); pipeline.call("RAW", "+first\r\n+sec") }
    end
    assert_equal "value", @pool.call("GET", "key")
  end

  def test_data_received_while_the_connection_was_idle
    @pool.call("PING")
    @server.push("$11\r\nnot for you\r\n")
    sleep 0.03

    assert_equal "value", @pool.call("GET", "key")
    assert_equal 2, @server.connection_count
  end

  def test_a_connection_closed_by_the_server_while_it_was_idle_is_replaced_before_use
    client = config(reconnect_attempts: 0).new_client
    client.call("PING")
    @server.disconnect_all
    sleep 0.03

    assert_equal "value", client.call("GET", "key")
  ensure
    client&.close
  end

  def test_a_push_message_is_refused_without_resp3
    error = assert_raises(SolidRedis::ProtocolError) { @pool.call("RAW", "#{PUSH}+OK\r\n") }

    assert_match(/push/, error.message)
    assert_equal "value", @pool.call("GET", "key")
    assert_equal 2, @server.connection_count
  end

  def test_push_messages_are_skipped_with_resp3
    @pool.with do |client|
      assert_equal({ "proto" => 3 }, client.call("HELLO", 3))
      assert_equal "OK", client.call("RAW", "#{PUSH}#{PUSH}+OK\r\n"), "before the reply"
      assert_equal "OK", client.call("RAW", "+OK\r\n#{PUSH}#{PUSH}"), "after the reply"
      assert_equal "value", client.call("GET", "key")
      @server.push(PUSH)
      sleep 0.03
      assert_equal "value", client.call("GET", "key"), "after a pause"
      assert_equal ["value", "OK", "other value"], client.pipelined { |pipeline|
        pipeline.call("GET", "key")
        pipeline.call("RAW", "#{PUSH}+OK\r\n#{PUSH}")
        pipeline.call("GET", "other")
      }
      assert_equal "job", client.blocking_call(1, "RAW", "#{PUSH}+job\r\n")
    end
    assert_equal 1, @server.connection_count
    assert_equal "value", @pool.call("GET", "key")
    assert_equal 2, @server.connection_count, "a RESP3 connection must not be passed on"
  end

  def test_push_messages_do_not_hide_an_unexpected_reply
    @pool.with do |client|
      client.call("HELLO", 3)
      assert_raises(SolidRedis::ProtocolError) { client.call("RAW", "+OK\r\n#{PUSH}+second\r\n") }
      assert_raises(SolidRedis::ConnectionError) { client.call("GET", "key") }
    end
    assert_equal "value", @pool.call("GET", "key")
  end

  # In RESP3, the confirmation of a subscription is a push message.
  def test_a_subscription_with_resp3
    @pool.with do |client|
      client.call("HELLO", 3)
      assert_equal ["subscribe", "events", 1], client.call("SUBSCRIBE", "events", "more")
    end
    assert_equal "value", @pool.call("GET", "key")
  end

  def test_errors_nested_in_a_reply_are_raised_and_the_connection_kept
    error = assert_raises(SolidRedis::CommandError) { @pool.call("NESTED") }
    assert_equal "ERR nested", error.message
    results = @pool.pipelined { |pipeline| pipeline.call("NESTED"); pipeline.call("GET", "key") }

    assert_equal "ERR nested", results.first.first.message
    assert_equal "value", results.last
    assert_equal 1, @server.connection_count
  end

  # The parser quotes what it cannot read, and that is somebody's data.
  def test_protocol_errors_do_not_quote_the_reply
    replies = [
      ":secret\r\n", "$secret\r\n", "*secret\r\n", "#secret\r\n", ",secret\r\n", "(secret\r\n", "_secret\r\n",
      "secret\r\n", "$3\r\nabcsecret\r\n", "=6\r\nsecret\r\n", "$?\r\nsecret\r\n", "%secret\r\n", "~secret\r\n",
      "*?\r\n.secret\r\n", ">secret\r\n",
    ]
    replies.each do |reply|
      error = assert_raises(SolidRedis::ProtocolError, reply.inspect) { @pool.call("RAW", reply) }
      described = "#{error.full_message(highlight: false, order: :top)} #{error.cause&.message} #{error.inspect}"
      refute_match(/secret|"s"|\\?"se/, described.gsub(/#{Regexp.escape(__FILE__)}[^\n]*/, ""), reply.inspect)
      refute_empty error.message
    end
  end

  private

  def config(**options)
    SolidRedis.config(port: @server.port, timeout: 1.0, **options)
  end
end
