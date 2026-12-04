# frozen_string_literal: true

require "timeout"

module OMQ
  # Pure Ruby Readable mixin. Dequeues messages from the engine's recv queue.
  #
  module Readable
    include QueueReadable

    # Receives the next message directly from the engine recv queue.
    #
    # @param timeout [Numeric, nil] seconds for this call, nil waits
    #   forever; 0 raises at once with nothing queued, like libzmq's
    #   +ZMQ_DONTWAIT+
    # @return [Array<String>, nil] message parts, or nil once the socket
    #   is closed
    # @raise [IO::TimeoutError] if +timeout+ exceeded
    #
    def receive(timeout: @options.read_timeout)
      if timeout || @engine.on_io_thread?
        Reactor.run(timeout:, requeue_to: @engine) { @engine.dequeue_recv }
      else
        @engine.dequeue_recv
      end
    rescue IO::TimeoutError
      raise_timed_out("receive", timeout)
    end


    # Waits until a message can be received, without receiving it: the
    # next {#receive} returns it at once. Like +zmq_poll+ with
    # +ZMQ_POLLIN+. Also true once the socket is closed, as {#receive}
    # then returns +nil+ at once. See {OMQ.poll} for several sockets.
    #
    # @param timeout [Numeric, nil] timeout in seconds; nil waits forever
    # @return [true, nil] nil if nothing arrived within +timeout+
    #
    def wait_readable(timeout = @options.read_timeout)
      if timeout || @engine.on_io_thread?
        Reactor.run(timeout:) { @engine.wait_readable }
      else
        @engine.wait_readable
      end
    rescue IO::TimeoutError
      nil
    end
  end
end
