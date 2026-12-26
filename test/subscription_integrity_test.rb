# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "support/interruptions"
require_relative "support/mini_redis"

# Interrupts a Subscription while it reads, waits and writes.
class SubscriptionIntegrityTest < Minitest::Test
  include Interruptions

  WAITING = ->(thread) { thread.status == "sleep" && sleep(0.02) }

  # A UNIX socket has small buffers: a long command cannot fit in them.
  def setup
    @directory = Dir.mktmpdir
    @server = MiniRedis.new(path: File.join(@directory, "redis"))
    @subscription = SolidRedis.config(path: @server.path, timeout: 2.0).new_subscription
    @subscription.subscribe("events")
    assert_equal [:subscribe, "events"], next_event
  end

  def teardown
    @subscription.close
    @server.stop
    FileUtils.remove_entry(@directory)
  end

  KINDS.each do |kind|
    # The rest of the message would otherwise be taken for the next one.
    define_method("test_#{kind}_inside_a_message") do
      @server.push("*3\r\n$7\r\nmessage\r\n$6\r\nevents\r\n")
      interrupt(kind, WAITING) { @subscription.next_message }
      @server.push("$5\r\nfirst\r\n")

      assert_equal [:subscribe, "events"], next_event, "a new connection was expected"
      wait_until { @server.open_connections == 1 }
      assert_equal 1, @server.publish("events", "second")
      assert_equal [:message, "second"], next_event
      assert_equal 2, @server.connection_count
    end

    # Nothing has been read yet: the connection stays, and so do its messages.
    define_method("test_#{kind}_while_waiting_for_a_message") do
      interrupt(kind, WAITING) { @subscription.next_message }
      assert_equal 1, @server.publish("events", "first")

      assert_equal [:message, "first"], next_event
      assert_equal 1, @server.connection_count
    end

    # Half a command is on its way: the next one must not complete it.
    define_method("test_#{kind}_while_subscribing") do
      names = Array.new(8) { |index| index.to_s * 500_000 }
      @server.stop_reading
      interrupt(kind, WAITING) { @subscription.subscribe(*names) }
      @server.resume_reading
      @subscription.subscribe("more")

      expected = [["events", *names].map(&:length), [4]].flatten
      assert_equal expected, Array.new(10) { next_event.last.length }
      wait_until { @server.open_connections == 1 }
      assert_equal 1, @server.publish("events", "after")
      assert_equal [:message, "after"], next_event
      assert_equal 2, @server.connection_count
    end
  end

  def test_subscribing_while_another_thread_waits_for_messages
    received = Queue.new
    reader = Thread.new do
      while (message = @subscription.next_message(timeout: 2)&.payload) != "last"
        received << message if message.is_a?(String)
      end
    end
    writer = Thread.new { 200.times { |index| @subscription.subscribe("side").unsubscribe("side") if index.even? } }
    200.times { |index| @server.publish("events", "message-#{index}") }
    writer.join
    @server.publish("events", "last")
    reader.join

    assert_equal(Array.new(200) { |index| "message-#{index}" }, Array.new(received.size) { received.pop })
    assert_equal 1, @server.connection_count
  end

  def test_errors_do_not_quote_what_was_received
    @server.push("+secret\r\n")
    error = assert_raises(SolidRedis::ProtocolError) { @subscription.next_message(timeout: 1) }

    refute_match(/secret/, "#{error.message} #{error.cause&.message}")
  end

  # A subscription is usually closed by another thread than its reader. Ruby then
  # waits until the reader has let go of the socket. This reader takes its time.
  %i[raise kill].each do |kind|
    define_method("test_#{kind}_while_closing_the_socket_of_a_reader") do
      @subscription.close
      subscription = SolidRedis.config(path: @server.path, reconnect_attempts: 0).new_subscription
      subscription.subscribe("events")
      reader = Thread.new do
        Thread.current.report_on_exception = false
        Thread.handle_interrupt(IOError => :never) { subscription.each_message { nil } }
      end
      wait_until { @server.commands.count(%w[SUBSCRIBE events]) == 2 && WAITING.call(reader) }
      closer = Thread.new do
        Thread.current.report_on_exception = false
        subscription.close
      end
      wait_until { closer.backtrace&.first.to_s.end_with?("close'") && sleep(0.02) }
      kind == :kill ? closer.kill : closer.raise(Stop)
      sleep 0.02
      @server.push("*") # lets the reader go
      [closer, reader].each { |thread| thread.join(5) rescue nil }

      wait_until { @server.open_connections.zero? }
    end
  end

  private

  # Type and channel of a confirmation, type and payload of a message.
  def next_event
    message = @subscription.next_message(timeout: 2)
    message&.message? ? [message.type, message.payload] : [message&.type, message&.channel]
  end
end
