# frozen_string_literal: true

module OMQ
  # A send queue that keeps only the latest message, for a subscriber of
  # a conflating publisher. With a block, it keeps the latest one for each
  # key the block returns. A message that replaces another takes its turn.
  #
  class ConflateQueue
    # @param limit [Integer] most keys to keep a message for, 0 = unlimited.
    #   A message for a further key is dropped.
    # @yieldparam item [Object]
    # @yieldreturn [Object] key
    #
    def initialize(limit = 0, &key)
      @limit  = limit
      @key    = key
      @mutex  = Thread::Mutex.new
      @latest = {} # key => item
      @turns  = Thread::Queue.new # keys of @latest, in order
    end


    # Never blocks.
    #
    # @param item [Object]
    # @return [void]
    #
    def enqueue(item)
      key = @key ? @key.call(item) : :latest

      @mutex.synchronize do
        raise ClosedQueueError, "queue closed" if @turns.closed?

        unless @latest.key?(key)
          return if @limit > 0 && @latest.size >= @limit

          @turns.push(key)
        end

        @latest[key] = item
      end
    end


    # Removes and returns the next item, blocking if empty.
    #
    # @param timeout [Numeric, nil]
    # @return [Object, nil] nil after +timeout+, or once closed and empty
    #
    def dequeue(timeout: nil)
      key = @turns.pop(timeout: timeout) or return
      @mutex.synchronize { @latest.delete(key) }
    end


    # Closes the queue. Blocked and later dequeues return +nil+ once it
    # is empty; enqueues raise +ClosedQueueError+.
    #
    # @return [void]
    #
    def close
      @turns.close
    end


    # @return [Boolean]
    #
    def empty?
      @turns.empty?
    end
  end
end
