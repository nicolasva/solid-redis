# frozen_string_literal: true

module SolidRedis
  class Pool
    # A client, the loan that holds it, and the thread that has asked for it.
    class Slot
      attr_reader :client
      attr_accessor :loan, :thread

      def initialize(client)
        @client = client
        @loan = @thread = nil
      end
    end
    private_constant :Slot

    attr_reader :size

    def initialize(config, size: 5, timeout: 1.0)
      @config = config
      @size = Integer(size)
      raise ArgumentError, "Pool size must be positive" unless @size.positive?

      @timeout = Float(timeout)
      raise ArgumentError, "Pool timeout must be positive" unless @timeout.positive?

      @slots = []
      @available = []
      @loans = 0
      @mutex = Mutex.new
      @resource = ConditionVariable.new
      @closed = false
      @owner = Ractor.current
    end

    # Lends a client to the block. No slot is lost, and no client is lent twice,
    # wherever an interruption lands. Each loan writes its number on its slot: a
    # slot without a number is free, and a loan can only end if the slot still
    # has its number. Ending it twice changes nothing, so a cleanup that was
    # interrupted is simply done again.
    #
    # +deadline+ is the time in seconds that Redis may take for the whole block,
    # the wait for a client included. See Client#with_deadline.
    def with(deadline: nil)
      return Deadline.within(deadline) { with { |client| yield client } } if deadline

      ensure_owner!
      slot = loan = nil
      pending = true
      @mutex.synchronize do
        slot = free_slot || add_slot || reclaim_slot || wait_for_slot
        slot.thread = Thread.current
        slot.loan = loan = (@loans += 1)
        @available.pop
      end
      client = slot.client
      begin
        client.recycle
        yield client
      ensure
        client.recycle
        pending = put_back(slot, loan)
      end
    ensure
      # Either the pool is closed, or something interrupted the lines above. This
      # time, other interruptions have to wait.
      if pending
        begin
          Thread.handle_interrupt(DEFERRED) { put_back(slot, loan, again: true) }
        ensure
          slot.client.close if loan && slot.loan == loan
        end
      end
    end
    alias_method :then, :with

    def call(*command)
      with { |client| client.call_v(command) }
    end

    def call_v(command)
      with { |client| client.call_v(command) }
    end

    # See Client#idempotent_call.
    def idempotent_call(*command)
      with { |client| client.idempotent_call_v(command) }
    end

    def idempotent_call_v(command)
      with { |client| client.idempotent_call_v(command) }
    end

    def blocking_call(timeout, *command)
      with { |client| client.blocking_call_v(timeout, command) }
    end

    def blocking_call_v(timeout, command)
      with { |client| client.blocking_call_v(timeout, command) }
    end

    def pipelined(exception: true, &block)
      with { |client| client.pipelined(exception: exception, &block) }
    end

    def close
      ensure_owner!
      slots = nil
      begin
        @mutex.synchronize do
          @closed = true
          @resource.broadcast
          slots = @available.shift(@available.length)
        end
      ensure
        Lock.pass_on(@mutex) unless slots
      end
      slots.each { |slot| slot.client.close }
      self
    end

    private

    # Returns the last slot of the list, or nil if the list is empty.
    def free_slot
      raise ClosedError, "Redis pool is closed" if @closed

      @available[-1]
    end

    def add_slot
      return if @slots.length >= size

      slot = Slot.new(@config.new_client)
      @slots << slot # from here on, #reclaim_slot would find it
      @available << slot
      slot
    end

    # A slot is free again if its thread has ended without giving it back: this
    # process was forked during the loan, or every cleanup was interrupted.
    def reclaim_slot
      slot = @slots.find { |candidate| candidate.loan.nil? || !candidate.thread.alive? }
      return unless slot

      slot.loan = nil
      @available << slot
      slot
    end

    def wait_for_slot
      timeout = Deadline.cap(@timeout)
      deadline = monotonic_time + timeout
      while (remaining = deadline - monotonic_time).positive?
        @resource.wait(@mutex, remaining)
        slot = free_slot
        return slot if slot
      end
      raise CheckoutTimeoutError, "Redis pool checkout timed out after #{timeout}s"
    end

    # Ends a loan, unless it has already ended. Returns true if the pool is
    # closed: the client must then be closed as well. Always wakes a waiting
    # thread: the current one may have consumed a wake-up and been interrupted
    # before it could take a slot.
    def put_back(slot, loan, again: false)
      @mutex.synchronize do
        @resource.signal
        if loan.nil? || slot.loan != loan
          false
        elsif @closed
          true
        else
          @available << slot unless again && @available.include?(slot)
          slot.thread = slot.loan = nil
        end
      end
    end

    def ensure_owner!
      return if Ractor.current == @owner

      raise Ractor::IsolationError, "SolidRedis::Pool cannot cross Ractor boundaries"
    end

    def monotonic_time
      Process.clock_gettime(Process::CLOCK_MONOTONIC)
    end
  end
end
