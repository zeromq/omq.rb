# frozen_string_literal: true

module OMQ
  module Routing
    # Waiting for input on REQ and REP, which send and receive in turns.
    # Like libzmq, a REP that owes a reply has no input, whatever waits
    # in its queue, and neither has a REQ without a request. Finding a
    # message doesn't take the socket's turn, #receive does.
    #
    # Including classes implement +#expects_input?+, take messages with
    # {#dequeue_message} and call {#input_expected} when their turn to
    # receive comes.
    #
    module Lockstep
      # Waits until {Engine#dequeue_recv} returns at once.
      #
      # @return [void] also once the socket is closed or {#unblock_recv}
      #   is called
      #
      def wait_recv
        loop do
          signal = (@input_signal ||= Async::Promise.new)
          return if @engine.closed?
          break if expects_input?
          return if signal.wait == :unblocked
        end

        @peeked ||= dequeue_message
      end


      # Wakes a blocked {#dequeue_recv} with a nil sentinel, and {#wait_recv}.
      #
      # @return [void]
      #
      def unblock_recv
        @recv_queue.enqueue(nil)
        input_expected(:unblocked)
      end


      def close_queues
        super
        input_expected
      end


      def wake_receivers
        super
        input_expected
      end


      private


      # Dequeues the next message, first the one {#wait_recv} found.
      #
      # @raise [StateError] if another fiber already waits for one
      #
      def dequeue_message
        raise StateError, "another fiber is receiving on this socket" if @receiving

        message, @peeked = @peeked, nil
        return message if message

        @receiving = true
        begin
          @recv_queue.dequeue
        ensure
          @receiving = false
        end
      end


      # Wakes {#wait_recv} to check again.
      #
      def input_expected(reason = true)
        signal, @input_signal = @input_signal, nil
        signal&.resolve(reason)
      end

    end
  end
end
