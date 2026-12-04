# frozen_string_literal: true

require "timeout"

module OMQ
  # Pure Ruby Readable mixin. Dequeues messages from the engine's recv queue.
  #
  module Readable
    include QueueReadable

    # Receives the next message directly from the engine recv queue.
    #
    # @return [Array<String>] message parts
    # @raise [IO::TimeoutError] if read_timeout exceeded
    #
    def receive
      timeout = @options.read_timeout

      if timeout || @engine.on_io_thread?
        Reactor.run(timeout:, requeue_to: @engine) { @engine.dequeue_recv }
      else
        @engine.dequeue_recv
      end
    end


    # Waits until the socket is readable.
    #
    # @param timeout [Numeric, nil] timeout in seconds
    # @return [true]
    #
    def wait_readable(timeout = @options.read_timeout)
      true
    end
  end
end
