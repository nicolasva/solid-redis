# frozen_string_literal: true

module SolidRedis
  # The time limit of a block, for all that it asks of Redis. See Pool#with and
  # Client#with_deadline.
  #
  # The other timeouts limit a single wait, and one call may wait many times. So
  # the moment when the block has to be over is kept for the current fiber, and
  # every wait asks how long it may still last. The client could not keep it:
  # threads may share one, and looking for an address needs other ones.
  #
  # The code of the caller is not interrupted: its next call to Redis raises.
  module Deadline
    KEY = :solid_redis_deadline

    # Locks a mutex, but does not wait for it beyond a deadline.
    class Lock
      def initialize(mutex = Mutex.new)
        @mutex = mutex
      end

      def synchronize
        return @mutex.synchronize { yield } unless Thread.current[KEY]
        raise ThreadError, "deadlock; recursive locking" if @mutex.owned?

        begin
          until @mutex.try_lock
            Deadline.check
            sleep 0.001
          end
          yield
        ensure
          Thread.handle_interrupt(DEFERRED) { @mutex.unlock if @mutex.owned? }
        end
      end
    end

    module_function

    # Runs the block. In nested blocks, the first deadline that comes counts.
    def within(seconds)
      seconds = Float(seconds)
      raise ArgumentError, "deadline must be finite" unless seconds.finite?

      thread = Thread.current
      outer = thread[KEY]
      moment = now + seconds
      begin
        thread[KEY] = outer && outer < moment ? outer : moment
        yield
      ensure
        thread[KEY] = outer
      end
    end

    # The seconds that are left, or nil without a deadline. They are rounded up:
    # a wait that is cut by the deadline must not end just before it.
    def left
      moment = Thread.current[KEY]
      moment && [(moment - now).ceil(3), 0.0].max
    end

    # Shortens a wait of +seconds+ to what is left, or to its share if there are
    # several +parts+ to come. Nil means without a limit.
    def cap(seconds, parts = 1)
      rest = left
      return seconds unless rest

      rest /= parts
      seconds && seconds < rest ? seconds : rest
    end

    def over?
      moment = Thread.current[KEY]
      !moment.nil? && now >= moment
    end

    # Raises if the time is over. +error+ is what has happened: it is raised again
    # if it already tells that something took too long, and is the cause otherwise.
    def check(error = nil)
      return unless over?
      raise error if error.is_a?(TimeoutError)

      raise TimeoutError, "The deadline is over", cause: error
    end

    # The parser waits for data with this method. See RESP::Reader#limit.
    def wait(io, event, timeout)
      SolidRespRactor::Selectors::IOSelect.wait(io, event, cap(timeout))
    end

    def now
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
