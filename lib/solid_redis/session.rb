# frozen_string_literal: true

module SolidRedis
  # What the commands of a caller leave on their connection.
  #
  # Redis keeps some settings per connection: an open transaction, the selected
  # database, the user. They must not reach the next caller, nor vanish silently
  # when the connection is replaced. They are recorded as an Integer made of the
  # flags below. Zero means that the connection is as good as new.
  module Session
    WATCH = 1       # until EXEC, DISCARD or UNWATCH
    TRANSACTION = 2 # until EXEC or DISCARD
    PRIVATE = 4     # SELECT, AUTH...: the next commands have another meaning
    ASKING = 8      # until the next command
    MARKED = 16     # CLIENT SETNAME, READONLY...: may be lost, but not passed on
    RESP3 = 32      # push messages may come between two replies
    OVER = 64       # no further command can use the connection

    # The caller relies on these: a new connection cannot replace the lost one.
    BINDING = WATCH | TRANSACTION | PRIVATE
    # All but ASKING, which any command ends.
    LASTING = ~ASKING

    EFFECTS = Ractor.make_shareable({
      "WATCH" => :watch, "UNWATCH" => :unwatch,
      "MULTI" => :multi, "EXEC" => :finish, "DISCARD" => :finish,
      "SELECT" => :private, "AUTH" => :private, "HELLO" => :hello,
      "READONLY" => :mark, "READWRITE" => :mark, "ASKING" => :asking,
      "QUIT" => :quit, "RESET" => :quit,
      # These do not have exactly one reply.
      **%w[
        MONITOR PSUBSCRIBE PSYNC PUNSUBSCRIBE REPLCONF SSUBSCRIBE SUBSCRIBE SUNSUBSCRIBE SYNC UNSUBSCRIBE
      ].to_h { |name| [name, :stream] },
    })

    # The effect of CLIENT and SCRIPT depends on their subcommand. An unknown
    # subcommand of CLIENT is assumed to change the connection.
    CLIENT_EFFECTS = Ractor.make_shareable({
      "SETNAME" => :mark, "SETINFO" => :mark,
      **%w[GETNAME GETREDIR HELP ID INFO KILL LIST PAUSE TRACKINGINFO UNBLOCK UNPAUSE].to_h { |name| [name, :none] },
    })

    module_function

    # Returns the effect of +command+, :none when it leaves nothing behind, like
    # nearly all of them. Every spelling counts: the encoder sends "multi",
    # :multi and ["MULTI"] as MULTI as well.
    def effect(command)
      name, option = words(command)
      case name
      when "CLIENT" then CLIENT_EFFECTS.fetch(option, :private)
      when "SCRIPT" then option == "DEBUG" ? :private : :none
      else EFFECTS.fetch(name, :none)
      end
    end

    # True if all the commands with the same name as +command+ have its effect.
    def fixed?(command)
      name = words(command)[0]
      name != "CLIENT" && name != "SCRIPT"
    end

    # Returns the state that follows +state+ once +command+ has been answered.
    # A refused command changes nothing. When in doubt, the state is kept: that
    # only costs a connection.
    def after(state, effect, reply)
      state &= LASTING
      refused = reply.is_a?(CommandError)
      case effect
      when :watch then refused ? state : state | WATCH
      when :multi then refused ? state : state | TRANSACTION
      when :unwatch then refused ? state : state & ~WATCH # in a transaction it is only queued, but TRANSACTION remains
      when :finish
        refused && !reply.message.start_with?("EXECABORT") ? state : state & ~(WATCH | TRANSACTION)
      when :private then state | (refused ? MARKED : PRIVATE)
      when :hello then state | RESP3 | (refused ? MARKED : PRIVATE)
      when :mark then state | MARKED
      when :asking then state | ASKING
      when :stream then state | OVER
      when :quit then OVER # the caller has ended its session
      else state
      end
    end

    # The first two words of +command+, in capitals.
    def words(command)
      Array(command).flatten(1).first(2).map { |word| word.to_s.b.upcase }
    end
  end
end
