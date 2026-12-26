# frozen_string_literal: true

require "test_helper"
require_relative "support/fake_redis_server"

class FaultInjectionTest < Minitest::Test
  def setup
    @attempts = Hash.new(0)
    @attempts_mutex = Mutex.new
    @server = FakeRedisServer.new do |command|
      attempt = @attempts_mutex.synchronize do
        @attempts[command] += 1
      end

      case command.last
      when "partial"
        attempt == 1 ? FakeRedisServer::Close.new("$5\r\nab") : "recovered"
      when "slow"
        sleep(0.5) if attempt == 1
        "recovered"
      when /\Aflaky/
        attempt == 1 ? FakeRedisServer::Close.new : command.last
      else
        FakeRedisServer::Simple.new("PONG")
      end
    end
  end

  def teardown
    @server.stop
  end

  def test_reconnects_after_response_is_truncated_mid_frame
    client = config.new_client

    assert_equal "recovered", client.call("GET", "partial")
    assert_equal 2, attempts_for(%w[GET partial])
    assert_equal 2, @server.connection_count
  ensure
    client&.close
  end

  def test_reconnects_after_read_timeout
    client = config(read_timeout: 0.2).new_client

    assert_equal "recovered", client.call("GET", "slow")
    assert_equal 2, attempts_for(%w[GET slow])
    assert_equal 2, @server.connection_count
  ensure
    client&.close
  end

  def test_pool_survives_repeated_connection_failures_under_contention
    pool = config.new_pool(size: 4, timeout: 2.0)
    threads = 6.times.map do |thread_index|
      Thread.new do
        20.times.map do |iteration|
          token = "flaky:#{thread_index}:#{iteration}"
          pool.call("GET", token)
        end
      end
    end

    results = threads.flat_map(&:value)
    assert_equal 120, results.length
    assert_equal 120, results.uniq.length
    assert results.all? { |token| attempts_for(["GET", token]) == 2 }
  ensure
    pool&.close
  end

  # The same failures, but Redis may already have run the command.
  def test_pool_survives_the_same_failures_without_sending_a_write_again
    pool = config.new_pool(size: 4, timeout: 2.0)
    threads = 6.times.map do |thread_index|
      Thread.new do
        20.times.count do |iteration|
          pool.call("RPUSH", "jobs", "flaky:#{thread_index}:#{iteration}")
        rescue SolidRedis::ConnectionError => error
          error.outcome_unknown?
        end
      end
    end

    assert_equal 120, threads.sum(&:value)
    assert_equal 120, @server.commands.count { |command| command.first == "RPUSH" }
  ensure
    pool&.close
  end

  private

  def config(read_timeout: 2.0)
    SolidRedis.config(
      port: @server.port,
      connect_timeout: 2.0,
      read_timeout: read_timeout,
      write_timeout: 2.0,
      reconnect_attempts: 1,
    )
  end

  def attempts_for(command)
    @attempts_mutex.synchronize { @attempts[command] }
  end
end
