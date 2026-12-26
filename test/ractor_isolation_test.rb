# frozen_string_literal: true

require "test_helper"
require "objspace"
require "tmpdir"
require_relative "support/mini_redis"
require_relative "support/pool_state"

# Several Ractors, each with its own pool, interrupt their own calls.
class RactorIsolationTest < Minitest::Test
  # Before Ruby 4.0, Ractors that run threads can stall by themselves: only one
  # works next to the main one.
  RACTORS = RUBY_VERSION < "4.0" ? 1 : 4
  Stop = Class.new(StandardError)

  # Returns the wrong replies and the number of missing slots.
  def self.work(path, name)
    pool = SolidRedis.config(path: path, timeout: 2.0).new_pool(size: 1, timeout: 2.0)
    wrong = []
    150.times do |turn|
      caller = Thread.new do
        Thread.current.report_on_exception = false
        (1..).each do |index|
          token = "#{name}-#{turn}-#{index}"
          reply = pool.call("ECHO", token)
          wrong << [token, reply] unless reply == token
        rescue SolidRedis::ConnectionError
          sleep 0.001 # too many connections at once for the test server
        end
      end
      sleep rand * 0.001
      caller.raise(Stop)
      begin
        caller.join
      rescue Stop
        nil
      end
    end
    [wrong, PoolState.created(pool) - PoolState.free(pool)]
  ensure
    pool&.close
  end

  def test_no_reply_reaches_another_caller_or_another_ractor
    skip "I/O in several Ractors can hang CRuby 3.1" if RUBY_VERSION < "3.2"

    Dir.mktmpdir do |directory|
      server = MiniRedis.new(path: File.join(directory, "redis"))
      ractors = RACTORS.times.map do |index|
        Ractor.new(server.path, "ractor-#{index}") { |path, name| RactorIsolationTest.work(path, name) }
      end
      results = [self.class.work(server.path, "main"), *ractors.map { |ractor| ractor_result(ractor) }]

      assert_equal [[[], 0]] * (RACTORS + 1), results
    ensure
      server&.stop
    end
  end

  # Up to Ruby 3.4 and 4.0.5, super with a keyword stores a new description of the
  # call in the compiled code, which all Ractors share. Two Ractors that opened a
  # connection at once could freeze or crash Ruby (Ruby bug 22075). One is enough
  # to see these descriptions.
  def test_opening_a_connection_changes_nothing_that_ractors_share
    Dir.mktmpdir do |directory|
      server = MiniRedis.new(path: File.join(directory, "redis"))
      config = SolidRedis.config(path: server.path, timeout: 2.0)
      connect = lambda do
        client = config.new_client
        client.call("PING")
        client.close
      end
      3.times { connect.call } # the first calls fill the caches
      GC.start
      GC.disable
      before = call_descriptions
      20.times { connect.call }

      assert_equal 0, call_descriptions - before
    ensure
      GC.enable
      server&.stop
    end
  end

  private

  def call_descriptions
    ObjectSpace.count_imemo_objects.fetch(:imemo_callinfo, 0)
  end
end
