# frozen_string_literal: true

require "timeout"

# Ways to end a call from outside, at a known point.
module Interruptions
  Stop = Class.new(StandardError)
  KINDS = %i[timeout raise kill].freeze

  # Runs the block in a thread and interrupts it once +point+ has been reached:
  # a MiniRedis::Gate, or a callable that is polled. Fails if the call was not
  # interrupted, because the test would then prove nothing.
  def interrupt(kind, point)
    outcome = Queue.new
    thread = Thread.new do
      Thread.current.report_on_exception = false
      if kind == :timeout
        # Longer than it takes to reach the point, even on a busy machine.
        Timeout.timeout(point.respond_to?(:reached) ? 0.1 : 0.5) { yield }
      else
        yield
      end
      outcome << :finished
    rescue Stop, Timeout::Error => error
      outcome << error.class
    end
    wait_for(point, thread)
    thread.raise(Stop) if kind == :raise
    thread.kill if kind == :kill
    thread.join(5) or flunk("the call could not be interrupted")
    ended = outcome.empty? ? :killed : outcome.pop
    assert_equal({ timeout: Timeout::Error, raise: Stop, kill: :killed }.fetch(kind), ended)
  end

  def wait_for(point, thread)
    point.respond_to?(:reached) ? point.reached : wait_until { point.call(thread) }
  end

  def wait_until(timeout = 5)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until (value = yield)
      flunk("condition not met within #{timeout}s") if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.001
    end
    value
  end
end
