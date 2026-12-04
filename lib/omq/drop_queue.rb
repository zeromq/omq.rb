# frozen_string_literal: true

module OMQ
  # A bounded queue that drops messages when full instead of blocking.
  #
  # Two drop strategies:
  #   :drop_newest — discard the incoming message (tail drop)
  #   :drop_oldest — discard the head, then enqueue the new message
  #
  # Used for PUB/XPUB per-subscriber send queues and for recv queues
  # when on_mute is a drop strategy.
  #
  class DropQueue
    # Reactor turns a full queue gives its consumer before dropping: one
    # for the consumer to run, one for the write it started to finish.
    # io_uring completes a socket write a turn after it was issued.
    #
    ROOM_WAIT_TURNS = 2


    # @param limit [Integer] maximum number of items
    # @param strategy [Symbol] :drop_newest or :drop_oldest
    #
    def initialize(limit, strategy: :drop_newest)
      @queue    = Thread::SizedQueue.new(limit)
      @strategy = strategy
      @stalled  = false # full after the consumer had its turns
    end


    # Enqueues an item. If full, it first yields so a consumer in the
    # same reactor can drain, as libzmq's IO thread does in parallel: a
    # send loop that never yields would otherwise drop all past the
    # limit, however fast the peer. Drops according to the configured
    # strategy if still full.
    #
    # @param item [Object]
    # @return [void]
    #
    def enqueue(item)
      @queue.push(item, true)
    rescue ThreadError
      retry if wait_for_room

      return if @strategy == :drop_newest

      # :drop_oldest — discard head, enqueue new
      @queue.pop(true) rescue nil
      retry
    end


    # Removes and returns the next item, blocking if empty.
    #
    # @return [Object]
    #
    def dequeue(timeout: nil)
      @stalled = false

      if timeout
        @queue.pop(timeout: timeout)
      else
        @queue.pop
      end
    end


    # Closes the queue. Blocked and later dequeues return +nil+ once it
    # is empty; enqueues raise +ClosedQueueError+.
    #
    # @return [void]
    #
    def close
      @queue.close
    end


    # @return [Boolean]
    #
    def closed?
      @queue.closed?
    end


    # @return [Boolean]
    #
    def empty?
      @queue.empty?
    end


    # @return [Integer] number of blocked dequeues
    #
    def waiting_count
      @queue.num_waiting
    end


    private


    # Yields for up to ROOM_WAIT_TURNS reactor turns while the queue is
    # full. If that frees no room, the consumer is stuck, and later
    # enqueues drop without yielding until it dequeues again, so it
    # doesn't slow the producer.
    #
    # @return [Boolean] true if the consumer made room
    #
    def wait_for_room
      return false if @stalled

      task = Async::Task.current?
      return false unless task

      ROOM_WAIT_TURNS.times do
        task.yield
        return true if @queue.size < @queue.max
      end

      @stalled = true
      false
    end
  end
end
