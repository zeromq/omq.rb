# frozen_string_literal: true

require "io/stream"

module OMQ
  module Transport
    # A buffered stream whose reads don't write.
    #
    # +IO::Stream+ flushes its write buffer before it reads from the
    # socket. A reader then waits for a send pump blocked on a peer that
    # takes no more, and with both peers doing so, neither ever reads
    # again. OMQ flushes after each batch itself.
    #
    class Stream < IO::Stream::Buffered
      # Converts the plain buffered stream of a transport plugin.
      #
      # @param io [IO::Stream::Buffered, Object] a stream nothing was read
      #   from or written to yet
      # @return [Stream, Object] +io+ itself if it's another kind of stream
      #
      def self.for(io)
        io.instance_of?(IO::Stream::Buffered) ? wrap(io.io) : io
      end


      # Flushes the write buffer, unless called by a read.
      #
      # @return [void]
      #
      def flush
        super unless @reader && @reader.equal?(Fiber.current)
      end


      private


      def fill_read_buffer(...)
        @reader = Fiber.current
        super
      ensure
        @reader = nil
      end

    end
  end
end
