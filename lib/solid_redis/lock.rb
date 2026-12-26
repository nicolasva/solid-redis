# frozen_string_literal: true

module SolidRedis
  # A Mutex for threads that may be interrupted while they wait for it, or that
  # have a deadline.
  class Lock
    # To be called by a thread that has stopped waiting for +mutex+ without getting
    # it. Wakes the next one, unless somebody has the mutex.
    #
    # Unlocking a Mutex wakes a single thread. If this one is interrupted before it
    # can go on (Timeout, Thread#raise, Thread#kill), Ruby wakes nobody else: the
    # next thread sleeps next to a free mutex until someone uses it again. This is
    # Ruby bug 22719, corrected in Ruby 4.1.
    def self.pass_on(mutex)
      Thread.handle_interrupt(DEFERRED) { mutex.unlock if mutex.try_lock }
    end

    def initialize(mutex = Mutex.new)
      @mutex = mutex
    end

    def synchronize
      return within_deadline { yield } if Thread.current[Deadline::KEY]

      entered = false
      begin
        @mutex.synchronize do
          entered = true
          yield
        end
      ensure
        Lock.pass_on(@mutex) unless entered
      end
    end

    private

    # Asks again and again, because Mutex#lock has no time limit.
    def within_deadline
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
end
