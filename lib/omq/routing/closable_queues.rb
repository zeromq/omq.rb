# frozen_string_literal: true

module OMQ
  module Routing
    # Closes the queues a routing strategy owns once its socket is closed.
    #
    # Fibers blocked in a send raise +Async::Queue::ClosedError+ (or
    # +ClosedQueueError+ for a {DropQueue}), which {Engine#enqueue_send}
    # turns into {SocketClosedError}. Fibers blocked in a receive get
    # +nil+, like +Thread::Queue#pop+ on a closed queue.
    #
    # Relies on the ivar names the built-in strategies share:
    # +@recv_queue+, +@send_queue+, +@staging_queue+ and the
    # per-connection +@conn_queues+ Hash.
    #
    module ClosableQueues
      # @return [void]
      #
      def close_queues
        @recv_queue&.close
        @send_queue&.close
        @staging_queue&.close
        @conn_queues&.each_value(&:close)
      end


      # Wakes every receive blocked on the receive queue with +nil+,
      # leaving the queue open. A queue with a receive blocked on it is
      # empty. On a full one, the waiting count is that of the pumps
      # blocked on putting messages in, and another nil would block too.
      #
      # @return [void]
      #
      def wake_receivers
        queue = @recv_queue
        return unless queue.respond_to?(:waiting_count) && queue.empty?

        queue.waiting_count.times { queue.enqueue(nil) }
      end

    end
  end
end
