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

    # If the connection fails after the command has been sent, a command that
    # only reads is sent again. Any other one may have run: it raises an error
    # whose #outcome_unknown? is true.
    def call(*command)
      call_v(command)
    end

    def call_v(command)
      run(command, :if_safe)
    end

    # The same for a command that changes something, but that may run twice: it is
    # sent again as well. Only the caller can know this. "SET key value" gives the
    # same result twice, as does a script that checks a token first; INCR, RPUSH
    # and PUBLISH do not.
    def idempotent_call(*command)
      run(command, :always)
    end

    def idempotent_call_v(command)
      run(command, :always)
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
      reply = exchange(RESP.encode(command), command, :never) do |connection|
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

    # A pipeline is only sent again if each of its commands may be: it only reads,
    # or was added by Pipeline#idempotent_call.
    def pipelined(exception: true)
      pipeline = Pipeline.new
      yield pipeline
      commands = pipeline.commands
      return [] if commands.empty?

      payload = commands.map { |command| RESP.encode(command) }.join
      results = exchange(payload, pipeline, :if_safe) { |connection| connection.replies_to(commands) }
      if exception && (error = results.find { |result| result.is_a?(CommandError) })
        raise error
      end

      results
    end

    # Limits the time that Redis may take for the whole block: opening the
    # connection, looking for its address, the replies and the new attempts. Then
    # TimeoutError is raised, and #outcome_unknown? tells more. Every client that
    # the current thread uses in the block is concerned.
    def with_deadline(seconds)
      Deadline.within(seconds) { yield self }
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

    def run(command, again)
      error = nil
      reply = exchange(RESP.encode(command), command, again) do |connection|
        value = connection.reply_to(command)
        error = connection.reader.error
        value
      end
      raise error if error

      reply
    end

    # Runs one request: sends +payload+ and lets the block read the replies.
    # Whatever ends it early (an exception of any class, throw, Thread#kill,
    # Fiber#raise), a connection that still owes a reply is closed. If the
    # ensure is interrupted as well, #ready? refuses the connection later on.
    #
    # +request+ is the command, or the pipeline. It is looked at when the
    # connection fails. Then +again+ tells whether it may be sent a second time
    # although it may have run: :if_safe, :always or :never.
    def exchange(payload, request, again)
      unknown = entered = false
      # All that this costs without a deadline is this look: it must stay so.
      limited = Thread.current[Deadline::KEY]
      (limited ? Lock.new(@exclusive) : @exclusive).synchronize do
        entered = true
        raise ConnectionError, LOST if @lost

        give_up if limited && Deadline.over?
        attempts = 0
        begin
          finished = connection = nil
          current = @connection
          connection = current&.ready? ? current : replace(current)
          connection.reader.limit if limited
          connection.write(payload)
          reply = yield connection
          finished = connection.settle
          unknown ? doubt(reply) : reply
        rescue ProtocolError => error
          unknown ||= run?(request, connection) && !safe?(request)
          handle_connection_failure(error, connection)
          raise
        rescue ConnectionError, IO::WaitReadable, IO::WaitWritable, SystemCallError => error
          unknown ||= run?(request, connection) && !safe?(request)
          handle_connection_failure(error, connection)
          Deadline.check(error)
          if attempts < config.reconnect_attempts && !@lost && again?(request, connection, again)
            attempts += 1
            retry
          end
          raise error if error.is_a?(Error)

          raise ConnectionError, error.message, cause: error
        ensure
          discard(connection) unless finished
        end
      end
    rescue Error => error
      raise unknown ? error.outcome_unknown! : error
    ensure
      Lock.pass_on(@exclusive) unless entered
    end

    # Nothing is sent once the time is over. The connection is still good, but a
    # transaction that its caller cannot finish must not swallow the next commands.
    def give_up
      discard if @connection&.bound?
      Deadline.check
    end

    # True if Redis may have run +request+. It only runs a command that it has
    # received to its last byte, but the first commands of a pipeline may be
    # complete when the last ones are not.
    def run?(request, connection)
      return false unless connection

      request.is_a?(Pipeline) ? connection.sent != :nothing : connection.sent == :all
    end

    def safe?(request)
      request.is_a?(Pipeline) ? request.safe? : Replay.safe?(request)
    end

    def again?(request, connection, again)
      case again
      when :never then connection.nil?
      when :always then true
      else !run?(request, connection) || (request.is_a?(Pipeline) ? request.repeatable? : Replay.safe?(request))
      end
    end

    # The first attempt may have run: an error that answers another one does not
    # tell what has become of it.
    def doubt(reply)
      reply.outcome_unknown! if reply.is_a?(Error)
      reply.each { |item| doubt(item) } if reply.is_a?(Array)
      reply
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
      connection.reader.limit if Deadline.left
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
        hosts = addresses(target)
        begin
          socket = Socket.tcp(hosts.first, target.port, connect_timeout: Deadline.cap(target.connect_timeout, hosts.length))
        rescue SystemCallError
          hosts.shift
          retry unless hosts.empty?
          raise
        end
        # Each request is written at once; Nagle would only delay it.
        socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      end
      return kept = yield(socket) unless target.ssl?

      context = OpenSSL::SSL::SSLContext.new
      apply_ssl_params(context, target.ssl_params || {})
      ssl_socket = OpenSSL::SSL::SSLSocket.new(socket, context)
      ssl_socket.hostname = target.host if ssl_socket.respond_to?(:hostname=)
      ssl_socket.sync_close = true
      ssl_connect(ssl_socket, Deadline.cap(target.connect_timeout))
      kept = yield(ssl_socket)
    rescue IOError, SystemCallError, SocketError, OpenSSL::SSL::SSLError => error
      raise ConnectionError, error.message, cause: error
    ensure
      Thread.handle_interrupt(DEFERRED) { Connection.release(socket) if socket && !kept }
    end

    # Ruby allows +connect_timeout+ for each address of a host. With a deadline, all
    # of them share what is left: one that does not answer leaves some to the next.
    def addresses(target)
      return [target.host] unless Deadline.left

      Addrinfo.getaddrinfo(target.host, target.port, nil, :STREAM, timeout: Deadline.cap(target.connect_timeout)).map(&:ip_address)
    end

    def ssl_connect(socket, timeout)
      deadline = monotonic_time + timeout
      loop do
        result = socket.connect_nonblock(exception: false)
        return if result == socket

        remaining = deadline - monotonic_time
        unless remaining.positive?
          Deadline.check
          raise TimeoutError, "TLS handshake timed out after #{timeout}s"
        end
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
      # The commands, and the positions of those that were declared: a Hash, or
      # nil if there is none.
      attr_reader :commands, :declared

      def initialize
        @commands = []
        @declared = nil
      end

      def call(*command)
        @commands << command
        nil
      end

      def call_v(command)
        @commands << command
        nil
      end

      # See Client#idempotent_call.
      def idempotent_call(*command)
        idempotent_call_v(command)
      end

      def idempotent_call_v(command)
        (@declared ||= {})[@commands.length] = true
        @commands << command
        nil
      end

      # True if no command changes anything.
      def safe?
        @commands.all? { |command| Replay.safe?(command) }
      end

      # True if every command may run twice.
      def repeatable?
        @commands.each_with_index.all? { |command, index| @declared&.key?(index) || Replay.safe?(command) }
      end
    end
  end
end
