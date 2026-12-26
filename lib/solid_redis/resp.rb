# frozen_string_literal: true

module SolidRedis
  module RESP
    CRLF = SolidRespRactor::Encoder::CRLF

    module ErrorMapper
      module_function

      def call(message, blob:)
        error_class = if message.start_with?("NOAUTH", "WRONGPASS")
          AuthenticationError
        else
          CommandError
        end
        error_class.new(message)
      end
    end

    CODEC = SolidRespRactor::Codec.new(error_mapper: ErrorMapper)
    Ractor.make_shareable(CODEC)

    module_function

    def encode(command)
      CODEC.encode(command)
    end

    # A RESP3 push message. It comes on top of the replies and answers no
    # command, so it must not be taken for one.
    class Push < Array
    end

    module Handler
      module_function

      def call(type, value)
        type == :push ? Push.new(value) : SolidRespRactor::Handlers::Compatible.call(type, value)
      end
    end

    class Reader < SolidRespRactor::Reader
      # Up to Ruby 3.4 and 4.0.5, super with a keyword creates an object each time,
      # and two Ractors that do it at once can freeze or crash Ruby (Ruby bug
      # 22075). So the methods of the parent are called by an alias.
      alias_method :set_up, :initialize
      alias_method :parse, :read
      private :set_up, :parse

      # The first error found in the last reply, at any depth.
      attr_reader :error

      def initialize(io, read_timeout:)
        set_up(io, read_timeout: read_timeout, handler: Handler, error_mapper: method(:map_error))
        # Handler treats plain values like the default handler, so the parser
        # may keep its short cut for them. Without this line it is only slower.
        @passthrough = true
        @complete = true
        @io = io
        @limited = false
      end

      # From now on, no wait lasts longer than the deadline of the current block
      # allows. Without it, the reader does not look for a deadline: this takes 4 %
      # of the time of a call.
      def limit
        return if @limited

        @source = SolidRespRactor::Sources::IO.new(@io, selector: Deadline)
        @limited = true
      end

      def read(exception: true)
        reply = next_reply
        raise @error if exception && @error

        reply
      end

      # Leaves the errors of Redis in the reply. See #error.
      def next_reply
        @error = nil
        @complete = false
        reply = parse(exception: false)
        @complete = true
        reply
      rescue SolidRespRactor::ProtocolError => error
        # The parser quotes the bytes it could not read. They belong to a reply:
        # they must not reach the logs, not even through #cause.
        raise ProtocolError, error.message[/\A[^:,]*/], cause: nil
      rescue SolidRespRactor::TimeoutError => error
        Deadline.check
        raise TimeoutError, error.message, cause: error
      rescue SolidRespRactor::ConnectionError, OpenSSL::SSL::SSLError => error
        raise ConnectionError, error.message, cause: error
      end

      # False if the last reply has only been read in part.
      def complete?
        @complete
      end

      # True if no byte received so far is left to read.
      def drained?
        available_bytes == 0
      end

      def wait_readable(...)
        super
      rescue SolidRespRactor::TimeoutError => error
        raise TimeoutError, error.message, cause: error
      rescue SolidRespRactor::ConnectionError, OpenSSL::SSL::SSLError => error
        raise ConnectionError, error.message, cause: error
      end

      private

      def map_error(message, blob:)
        error = ErrorMapper.call(message, blob: blob)
        @error ||= error
        error
      end
    end
  end
end
