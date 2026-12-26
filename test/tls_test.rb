# frozen_string_literal: true

require "test_helper"
require_relative "support/interruptions"
require_relative "support/tls_redis"

class TlsTest < Minitest::Test
  include Interruptions

  def setup
    @server = TlsRedis.new
    %w[alice bob].each { |name| @server[name] = "#{name}-secret" }
    @pool = SolidRedis.config(
      port: @server.port, ssl: true, ssl_params: { verify_mode: OpenSSL::SSL::VERIFY_NONE }, timeout: 2.0,
    ).new_pool(size: 1)
  end

  def teardown
    @pool.close
    @server.stop
  end

  KINDS.each do |kind|
    define_method("test_#{kind}_before_the_reply") do
      gate = @server.hold("GET", "alice")
      interrupt(kind, gate) { @pool.call("GET", "alice") }
      gate.open

      2.times { assert_equal "bob-secret", @pool.call("GET", "bob") }
      wait_until { @server.open_connections == 1 }
    end
  end

  # Such an error is not an IOError: the pool used to keep the connection.
  def test_a_connection_whose_encryption_is_broken_is_replaced
    @pool.call("PING")
    gate = @server.hold("GET", "alice")
    reader = Thread.new { @pool.call("GET", "alice") }
    gate.reached
    @server.push_unencrypted("this is not a TLS record")

    assert_equal "alice-secret", reader.value
    assert_equal "bob-secret", @pool.call("GET", "bob")
    gate.open
  end

  def test_an_idle_connection_whose_encryption_is_broken_is_replaced
    @pool.call("PING")
    @server.push_unencrypted("this is not a TLS record")
    sleep 0.03

    assert_equal "bob-secret", @pool.call("GET", "bob")
  end

  def test_a_server_without_tls
    plain = MiniRedis.new
    client = SolidRedis.config(port: plain.port, ssl: true, timeout: 0.3).new_client

    2.times { assert_raises(SolidRedis::ConnectionError) { client.call("PING") } }
    wait_until { plain.open_connections.zero? }
  ensure
    client&.close
    plain&.stop
  end

  # Closing TLS properly tells the server that the session is over. A forked
  # child would end the session of its parent.
  def test_a_forked_child_does_not_end_the_session_of_its_parent
    skip "no fork on this platform" unless Process.respond_to?(:fork)

    @pool.with do |client|
      client.call("PING")
      child = fork do
        reply = client.call("GET", "alice")
        client.close
        exit!(reply == "alice-secret")
      end
      _, status = Process.wait2(child)

      assert status.success?
      assert_equal "bob-secret", client.call("GET", "bob")
      assert_equal 2, @server.connection_count
    end
  end
end
