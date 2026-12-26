# frozen_string_literal: true

require "openssl"

module SolidRedis
  # Defers Thread#raise, Timeout and Thread#kill while a client or a descriptor
  # changes hands. Exception would not be enough: a kill is not an exception.
  DEFERRED = Ractor.make_shareable({ Object => :never }.compare_by_identity)
  private_constant :DEFERRED

  # An open socket, its parser, and the proof that both ends are in step.
  #
  # Redis replies in the order of the requests, and a reply does not say which
  # request it answers. One that is left unread would be taken for the reply of
  # the next command, which may belong to someone else. So the connection
  # records that replies are owed before the first byte of a request can leave,
  # and that none is owed after the last byte of the last reply. In between, no
  # other request may use it, however long the reply takes: it is only closed.
  class Connection
    IDLE = 0.01 # seconds

    attr_reader :socket, :reader, :target

    # How much of the last request may have left: :nothing, :part or :all.
    attr_reader :sent

    def initialize(socket, target)
      @socket = socket
      @target = target
      @reader = RESP::Reader.new(socket, read_timeout: target.read_timeout)
      @pid = Process.pid
      @owed = false
      @sent = :nothing
      @state = 0
      @effects = {}
      @used_at = monotonic_time
    end

    # Sends a request. The caller then reads every reply and calls #settle.
    #
    # An interruption can hide how much the socket has taken. So all of the
    # request counts as sent, until the socket says that a part is left.
    def write(payload)
      @owed = true
      offset = 0
      deadline = nil
      while offset < payload.bytesize
        chunk = offset.zero? ? payload : payload.byteslice(offset..)
        @sent = :all
        written = @socket.write_nonblock(chunk, exception: false)
        if written == :wait_writable
          @sent = offset.zero? ? :nothing : :part
          deadline ||= monotonic_time + Deadline.cap(@target.write_timeout)
          remaining = deadline - monotonic_time
          if remaining <= 0 || !IO.select(nil, [@socket], nil, remaining)
            Deadline.check
            raise TimeoutError, "Redis write timed out after #{@target.write_timeout}s"
          end
          next
        end

        offset += written
      end
    rescue IOError, SystemCallError, OpenSSL::SSL::SSLError => error
      @sent = offset.zero? ? :nothing : :part
      raise ConnectionError, error.message, cause: error
    end

    # Sends Pub/Sub commands: their confirmations are messages like the others.
    def post(payload)
      write(payload)
      @owed = false
    end

    # Reads the reply to +command+ and records what the command has changed.
    # Nearly all of them leave nothing behind.
    def reply_to(command)
      reply = @reader.next_reply
      reply = @reader.next_reply while reply.is_a?(RESP::Push) && !answer?(command)
      effect = @effects[command[0]] || effect_of(command)
      @state = effect == :none ? @state & Session::LASTING : Session.after(@state, effect, reply)
      reply
    end

    # Reads the replies to a pipeline. What its first commands have set only
    # counts once the last reply is there: a caller who gets an error instead
    # relies on nothing.
    def replies_to(commands)
      before = @state
      replies = commands.map { |command| reply_to(command) }
      complete = true
      replies
    ensure
      @state = before unless complete
    end

    # Ends a request. Whatever follows the last reply would be taken for the
    # reply of the next command; only push messages may come there. Returns
    # false if no further command can use the connection.
    def settle
      return false if @state != 0 && @state.anybits?(Session::OVER)

      until @reader.drained?
        next if resp3? && @reader.next_reply.is_a?(RESP::Push)

        raise ProtocolError, "Redis sent more data than the command asked for"
      end
      @owed = false
      true
    end

    # The handshake prepares the connection. It is no state of the caller.
    def prepared
      @state = 0
      self
    end

    # False if a request was interrupted halfway, or if the socket belongs to
    # the parent process.
    def open?
      !@owed && @pid == Process.pid && !@socket.closed?
    end

    # True if the next reply can only belong to the next request. @owed is the
    # proof. Looking at a connection that has been idle proves nothing, but it
    # finds what only the socket knows: the server has closed it, or has sent
    # something that nobody asked for.
    def ready?
      return false unless open?

      now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      idle = now - @used_at
      @used_at = now
      idle < IDLE || quiet?
    end

    # True if something of the current caller is left on the connection: a reply
    # that is still owed, or settings.
    def dirty?
      @owed || @state != 0
    end

    # True if the caller relies on settings that a new connection would not have.
    def bound?
      @state.anybits?(Session::BINDING)
    end

    # A forked child only closes its own descriptor: a TLS close_notify would
    # end the session of its parent.
    def close
      @owed = true
      self.class.release(@pid == Process.pid ? @socket : @socket.to_io)
    end

    # The caller defers interruptions. Ruby marks a socket as closed, waits until
    # no other thread uses it, and only then closes the descriptor: an
    # interruption in between would leave it open for good.
    def self.release(socket)
      socket.close
    rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
      socket.to_io.close
    end

    private

    def quiet?
      resp3? || @socket.read_nonblock(1, exception: false) == :wait_readable
    rescue IOError, SystemCallError, OpenSSL::SSL::SSLError
      false
    end

    # Remembers the effect of each name, so that a command only costs a lookup.
    def effect_of(command)
      effect = Session.effect(command)
      name = command[0]
      if (name.is_a?(String) || name.is_a?(Symbol)) && Session.fixed?(command)
        @effects.clear if @effects.size >= 256
        @effects[name] = effect
      end
      effect
    end

    # A push message answers no command, except those of Pub/Sub. It is skipped
    # if the caller has asked for RESP3, and refused otherwise.
    def answer?(command)
      return true if Session.effect(command) == :stream
      raise ProtocolError, "Unexpected RESP3 push message" unless resp3?

      false
    end

    def resp3?
      @state.anybits?(Session::RESP3)
    end

    def monotonic_time
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
