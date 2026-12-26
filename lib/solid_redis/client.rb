# frozen_string_literal: true

require "openssl"
require "socket"

module SolidRedis
  # One connection at a time, opened on the first command and replaced when it
  # is lost. Threads that share a client wait for each other.
  class Client
    LOST = "The connection was lost with what MULTI, WATCH, SELECT, AUTH, HELLO or CLIENT had set on it. " \
      "Nothing was sent again. Call #close to start with a new connection."
    private_constant :LOST

    attr_reader :config

    def initialize(config, name: nil)
      @config = config
      @name = name&.to_s
      @exclusive = Mutex.new
      @connection = nil
      @lost = false
    end

    def call(*command)
      call_v(command)
    end

    def call_v(command)
      error = nil
      reply = exchange(RESP.encode(command)) do |connection|
        value = connection.reply_to(command)
        error = connection.reader.error
        value
      end
      raise error if error

      reply
    end

    # Runs a blocking command such as BLPOP, BRPOP, BZPOPMIN or XREAD BLOCK.
    #
    # +timeout+ is the number of seconds Redis was asked to block for; the
    # socket read timeout becomes +timeout+ plus the configured read timeout.
    # Pass +nil+ or +0+ when Redis blocks indefinitely: the read then waits
    # forever. The command is never retried after a connection error because
    # the element may already have been consumed.
    def blocking_call(timeout, *command)
      blocking_call_v(timeout, command)
    end

    def blocking_call_v(timeout, command)
      error = nil
      reply = exchange(RESP.encode(command), replay: false) do |connection|
        read_timeout = timeout && timeout.positive? ? timeout + connection.target.read_timeout : nil
        connection.reader.with_timeout(read_timeout) do
          value = connection.reply_to(command)
          error = connection.reader.error
          value
        end
      end
      raise error if error

      reply
    end

    def pipelined(exception: true)
      pipeline = Pipeline.new
      yield pipeline
      commands = pipeline.commands
      return [] if commands.empty?

      results = exchange(commands.map { |command| RESP.encode(command) }.join) do |connection|
        commands.map { |command| connection.reply_to(command) }
      end
      if exception && (error = results.find { |result| result.is_a?(CommandError) })
        raise error
      end

      results
    end

    def connected?
      connection = @connection
      connection && !connection.socket.closed?
    end

    def close
      discard
      self
    ensure
      @lost = false
    end

    # Called by Pool at both ends of a loan, because the first call may have
    # been interrupted. A connection that still owes a reply, or that keeps
    # settings of its last caller, is not passed on.
    def recycle
      close if @lost || @connection&.dirty?
    end

    # True once a connection has been lost with settings that the caller relies
    # on. Every command is then refused until #close.
    def lost?
      @lost
    end

    def server_url
      config.server_url
    end

    private

    # Runs one request: sends +payload+ and lets the block read the replies.
    # Whatever ends it early (an exception of any class, throw, Thread#kill,
    # Fiber#raise), a connection that still owes a reply is closed. If the
    # ensure is interrupted as well, #ready? refuses the connection later on.
    def exchange(payload, replay: true)
      @exclusive.synchronize do
        raise ConnectionError, LOST if @lost

        attempts = 0
        begin
          finished = connection = nil
          current = @connection
          connection = current&.ready? ? current : replace(current)
          connection.write(payload)
          reply = yield connection
          finished = connection.settle
          reply
        rescue ProtocolError => error
          handle_connection_failure(error, connection)
          raise
        rescue ConnectionError, IO::WaitReadable, IO::WaitWritable, SystemCallError => error
          handle_connection_failure(error, connection)
          if attempts < config.reconnect_attempts && (replay || connection.nil?) && !@lost
            attempts += 1
            retry
          end
          raise error if error.is_a?(Error)

          raise ConnectionError, error.message, cause: error
        ensure
          discard(connection) unless finished
        end
      end
    end

    def handle_connection_failure(error, connection)
      discard(connection)
      config.reset if config.sentinel?
      config.notify(:connection_error, error.class.name, error.message)
    end

    # Closes +connection+ and forgets it, unless another thread has already
    # replaced it. The mask comes first: nobody would close the temporary client
    # of an address lookup later on.
    def discard(connection = @connection)
      held = false
      Thread.handle_interrupt(DEFERRED) do
        @lost = true if connection&.bound?
        connection&.close
        held = connection&.equal?(@connection)
        @connection = nil if held
      end
      config.notify(:disconnected, connection.target.server_url) if held
    end

    def replace(connection)
      discard(connection)
      raise ConnectionError, LOST if @lost

      connect
    end

    # The connection is only stored once its handshake is complete. Until then
    # nobody else knows it, so it is closed here if anything ends this early.
    def connect
      target = config.sentinel? ? config.resolve : config
      connection = nil
      open_socket(target) { |socket| connection = Connection.new(socket, target) }
      handshake(connection)
      config.notify(:connected, target.server_url)
      @connection = connection.prepared
    ensure
      # Both are nil if no socket could be opened.
      Thread.handle_interrupt(DEFERRED) { connection.close unless connection.equal?(@connection) }
      config.notify(:disconnected, target.server_url) unless connection.equal?(@connection)
    end

    def handshake(connection)
      target = connection.target
      raw_call(connection, ["AUTH", *target.username, target.password]) if target.password
      raw_call(connection, ["SELECT", target.db]) unless target.db.zero?
      raw_call(connection, ["CLIENT", "SETNAME", @name]) if @name
      verify_role(connection) if config.sentinel?
    end

    # Yields the socket instead of returning it: an interruption in between would
    # leave it open. The block returns the connection that will close it.
    def open_socket(target)
      if target.path
        socket = UNIXSocket.new(target.path)
      else
        socket = Socket.tcp(target.host, target.port, connect_timeout: target.connect_timeout)
        # Each request is written at once; Nagle would only delay it.
        socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      end
      return kept = yield(socket) unless target.ssl?

      context = OpenSSL::SSL::SSLContext.new
      apply_ssl_params(context, target.ssl_params || {})
      ssl_socket = OpenSSL::SSL::SSLSocket.new(socket, context)
      ssl_socket.hostname = target.host if ssl_socket.respond_to?(:hostname=)
      ssl_socket.sync_close = true
      ssl_connect(ssl_socket, target.connect_timeout)
      kept = yield(ssl_socket)
    rescue IOError, SystemCallError, SocketError, OpenSSL::SSL::SSLError => error
      raise ConnectionError, error.message, cause: error
    ensure
      Thread.handle_interrupt(DEFERRED) { Connection.release(socket) if socket && !kept }
    end

    def ssl_connect(socket, timeout)
      deadline = monotonic_time + timeout
      loop do
        result = socket.connect_nonblock(exception: false)
        return if result == socket

        remaining = deadline - monotonic_time
        raise TimeoutError, "TLS handshake timed out after #{timeout}s" unless remaining.positive?

        readers = result == :wait_readable ? [socket] : nil
        writers = result == :wait_writable ? [socket] : nil
        IO.select(readers, writers, nil, remaining)
      end
    end

    def apply_ssl_params(context, params)
      params.each do |name, value|
        writer = :"#{name}="
        raise ArgumentError, "Unknown SSL context option: #{name.inspect}" unless context.respond_to?(writer)

        context.public_send(writer, value)
      end
    end

    def verify_role(connection)
      actual = raw_call(connection, ["ROLE"]).first
      expected = config.role == :master ? "master" : "slave"
      return if actual == expected

      raise FailoverError, "Expected Redis role #{expected.inspect}, got #{actual.inspect}"
    end

    def raw_call(connection, command)
      connection.write(RESP.encode(command))
      reply = connection.reply_to(command)
      raise reply if reply.is_a?(CommandError)

      connection.settle
      reply
    end

    def monotonic_time
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end

    class Pipeline
      attr_reader :commands

      def initialize
        @commands = []
      end

      def call(*command)
        @commands << command
        nil
      end

      def call_v(command)
        @commands << command
        nil
      end
    end
  end
end
