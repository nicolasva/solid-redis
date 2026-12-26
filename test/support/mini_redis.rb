# frozen_string_literal: true

require "timeout"
require_relative "fake_redis_server"

# A Redis with just enough state to observe what one caller leaves to the next:
# databases, transactions, WATCH, passwords, Pub/Sub, RESP3. A reply can be held
# back or cut at any byte, so that a test can interrupt a call at a known point.
class MiniRedis < FakeRedisServer
  # Stops the reply to one command after +after+ bytes, until #open.
  class Gate
    attr_reader :command, :after, :reply

    def initialize(command, after: 0, cut: false, reply: nil)
      @command = command.map(&:to_s)
      @after = after
      @cut = cut
      @reply = reply
      @reached = Queue.new
      @opened = Queue.new
    end

    # True if the connection is closed there instead.
    def cut?
      @cut
    end

    def hold
      @reached << true
      @opened.pop
    end

    # Waits until the server has stopped at the gate.
    def reached
      Timeout.timeout(5) { @reached.pop }
      self
    end

    def open
      @opened.close
    end
  end

  Session = Struct.new(:socket, :db, :user, :queue, :watched, :version, :name)

  def initialize(password: nil, path: nil)
    @password = password
    @data = Hash.new { |databases, db| databases[db] = {} }
    @writes = Hash.new(0)
    @redirections = {}
    @slots = nil
    @gates = []
    @reading = true
    @open = 0
    super(path: path) { |command| raise "not used: #{command}" }
  end

  # Changes the password, or the nodes that CLUSTER SLOTS announces: a list of
  # [first slot, last slot, port].
  attr_writer :password, :slots

  # Holds the next reply to +command+, or +reply+ instead of it.
  def hold(*command, after: 0, reply: nil)
    add_gate(Gate.new(command, after: after, reply: reply))
  end

  # Runs the next +command+, and closes the connection after +after+ bytes of
  # its reply.
  def cut(*command, after: 0)
    add_gate(Gate.new(command, after: after, cut: true))
  end

  # Answers the next +command+ with +reply+, without running it.
  def answer(*command, reply)
    add_gate(Gate.new(command, reply: reply)).open
  end

  # Refuses new connections. Those that are open stay.
  def stop_listening
    @server.close
    @accept_thread.join
  end

  # Stops reading the connections, so that a long request gets stuck halfway.
  def stop_reading
    @mutex.synchronize { @reading = false }
  end

  def resume_reading
    @mutex.synchronize { @reading = true }
  end

  def stop
    @mutex.synchronize { @gates.each(&:open) }
    super
  end

  # Number of connections that the clients have not closed.
  def open_connections
    @mutex.synchronize { @open }
  end

  # Sends bytes that nobody has asked for, on every connection.
  def push(bytes)
    @mutex.synchronize { @clients.dup }.each { |socket| socket.write(bytes) rescue nil }
  end

  # Reads or writes a key directly, behind the clients' back.
  def [](key, db = 0)
    @mutex.synchronize { @data[db][key] }
  end

  def []=(key, value)
    @mutex.synchronize { write(0, key, value) }
  end

  # Answers GET for this key as a cluster node does while the slot is migrating.
  def ask(key, port)
    @mutex.synchronize { @redirections[key] = port }
  end

  private

  def add_gate(gate)
    @mutex.synchronize { @gates << gate }
    gate
  end

  # Like Redis, ignores a command that has not been received to its last byte,
  # and does not check that an argument really ends where its length says.
  def read_command(socket)
    header = socket.gets("\r\n") or return
    sleep 0.001 until @mutex.synchronize { @reading }
    Array.new(Integer(header[1..])) do
      length = Integer(socket.gets("\r\n")&.slice(1..) || (return nil))
      value = socket.read(length + 2)
      return nil unless value&.bytesize == length + 2

      value.byteslice(0, length)
    end
  end

  def serve(socket)
    session = Session.new(socket, 0, @password ? nil : "default", nil, nil, 2, nil)
    @mutex.synchronize { @open += 1 }
    while (command = read_command(socket))
      gate = @mutex.synchronize do
        @commands << command
        @gates.find { |candidate| candidate.command == command }.tap { |found| @gates.delete(found) }
      end
      reply = gate&.reply || dispatch(session, command)
      if gate
        socket.write(reply.byteslice(0, gate.after))
        break if gate.cut?

        gate.hold
        reply = reply.byteslice(gate.after..)
      end
      socket.write(reply)
      break if command.first.casecmp?("QUIT")
    end
  rescue IOError, SystemCallError, ArgumentError, NoMethodError
    nil # a lost connection, or bytes that are not a command
  ensure
    @mutex.synchronize do
      @open -= 1
      @subscriptions.delete(socket)
    end
    socket.close rescue nil
  end

  # Returns the encoded reply, or replies.
  def dispatch(session, command)
    name = command.first.upcase
    return error("NOAUTH Authentication required.") if session.user.nil? && !%w[AUTH HELLO QUIT RESET].include?(name)

    if session.queue && !%w[EXEC DISCARD MULTI WATCH QUIT RESET].include?(name)
      session.queue << command
      return simple("QUEUED")
    end
    if (events = pubsub(session.socket, command))
      return session.version == 3 ? events.gsub(/^\*/, ">") : events
    end
    @mutex.synchronize { execute(session, name, command.drop(1)) }
  end

  def execute(session, name, arguments)
    data = @data[session.db]
    key, value = arguments
    case name
    when "PING" then simple("PONG")
    when "ECHO" then encode(key)
    when "GET" then @redirections[key] ? error("ASK 1 127.0.0.1:#{@redirections[key]}") : encode(data[key])
    when "SET" then write(session.db, key, value) && simple("OK")
    when "INCR" then encode(write(session.db, key, (data[key].to_i + 1).to_s).to_i)
    when "RPUSH" then encode(write(session.db, key, [*data[key], *arguments.drop(1)]).length)
    when "LRANGE", "BLPOP" then encode(name == "LRANGE" ? data[key].to_a : [key, data[key].shift])
    when "FAIL" then error("ERR failed")
    when "NESTED" then "*2\r\n-ERR nested\r\n+after\r\n"
    when "RAW" then key
    else control(session, name, arguments)
    end
  end

  def control(session, name, arguments)
    case name
    when "AUTH" then authenticate(session, arguments)
    when "SELECT"
      return error("ERR DB index is out of range") if arguments.first.to_i > 15

      session.db = arguments.first.to_i
      simple("OK")
    when "HELLO"
      session.version = arguments.first.to_i
      session.version == 3 ? "%1\r\n+proto\r\n:3\r\n" : encode(["proto", 2])
    when "MULTI"
      return error("ERR MULTI calls can not be nested") if session.queue

      session.queue = []
      simple("OK")
    when "WATCH"
      return error("ERR WATCH inside MULTI is not allowed") if session.queue

      session.watched = (session.watched || {}).merge(arguments.to_h { |key| [key, @writes[[session.db, key]]] })
      simple("OK")
    when "UNWATCH" then session.watched = nil || simple("OK")
    when "EXEC", "DISCARD" then finish(session, name)
    when "CLIENT", "SCRIPT", "READONLY", "READWRITE", "ASKING", "REPLCONF", "MONITOR" then client(session, arguments)
    when "ROLE" then encode(["master", 0, []])
    when "CLUSTER" then encode((@slots || [[0, 16_383, port]]).map { |from, to, port| [from, to, ["127.0.0.1", port, "node-#{port}"]] })
    when "RESET", "QUIT"
      session.db = 0
      session.queue = session.watched = session.name = nil
      session.user = @password ? nil : "default"
      simple(name == "RESET" ? "RESET" : "OK")
    else error("ERR unknown command '#{name}'")
    end
  end

  def client(session, arguments)
    session.name = arguments.last if arguments.first&.casecmp?("SETNAME")
    arguments.first&.casecmp?("GETNAME") ? encode(session.name) : simple("OK")
  end

  def authenticate(session, arguments)
    return error("WRONGPASS invalid username-password pair") unless arguments.last == @password

    session.user = arguments.length == 2 ? arguments.first : "default"
    simple("OK")
  end

  def finish(session, name)
    queue = session.queue or return error("ERR #{name} without MULTI")
    stale = session.watched&.any? { |key, version| @writes[[session.db, key]] != version }
    session.queue = session.watched = nil
    return simple("OK") if name == "DISCARD"
    return error("EXECABORT Transaction discarded because of previous errors.") if queue.any? { |command| command.first == "BAD" }
    return "*-1\r\n" if stale

    "*#{queue.length}\r\n#{queue.map { |command| execute(session, command.first.upcase, command.drop(1)) }.join}"
  end

  def write(db, key, value)
    @writes[[db, key]] += 1
    @data[db][key] = value
  end

  def simple(text) = "+#{text}\r\n"
  def error(text) = "-#{text}\r\n"
end

# Accepts connections and never answers.
class SilentServer < MiniRedis
  private

  def serve(socket)
    @mutex.synchronize { @open += 1 }
    socket.read
  rescue IOError, SystemCallError
    nil
  ensure
    @mutex.synchronize { @open -= 1 }
    socket.close rescue nil
  end
end
