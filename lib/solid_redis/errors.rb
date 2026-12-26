# frozen_string_literal: true

module SolidRedis
  class Error < StandardError
    # True if the command may have changed something although its reply never
    # came. It may even still run: closing a connection cancels nothing. Look at
    # the state of Redis before you send it again. False in all other cases:
    # nothing was sent, Redis has refused the command, or it only reads.
    def outcome_unknown?
      @outcome_unknown == true
    end

    # For the clients only.
    def outcome_unknown!
      @outcome_unknown = true
      self
    end
  end

  class ConnectionError < Error; end
  class TimeoutError < ConnectionError; end
  class ProtocolError < Error; end
  class CommandError < Error; end
  class AuthenticationError < CommandError; end
  class FailoverError < ConnectionError; end
  class CheckoutTimeoutError < TimeoutError; end
  class ClosedError < Error; end
end
