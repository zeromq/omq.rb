# frozen_string_literal: true

module OMQ
  # Waits until at least one of +sockets+ has a message to receive, like
  # +zmq_poll+ with +ZMQ_POLLIN+, and returns those that do. Their
  # messages stay queued for {Readable#receive}. Runs in the current
  # Async task, or in a reactor of its own outside Async.
  #
  # @param sockets [Array<Readable>]
  # @param timeout [Numeric, nil] seconds; nil waits forever
  # @return [Array<Readable>] the readable sockets, empty after +timeout+
  #
  def self.poll(*sockets, timeout: nil)
    ready = readable(sockets)
    return ready unless ready.empty?
    return ready if timeout && timeout <= 0

    Sync do |task|
      first   = Async::Promise.new
      barrier = Async::Barrier.new

      sockets.each do |socket|
        barrier.async do
          readable = socket.wait_readable(nil)
          first.resolve(true) if readable && !first.resolved?
        end
      end

      if timeout
        task.with_timeout(timeout) { first.wait }
      else
        first.wait
      end
    rescue Async::TimeoutError
      nil
    ensure
      barrier&.stop
    end

    readable(sockets)
  end


  # @return [Array<Readable>] those of +sockets+ with a message queued
  #
  def self.readable(sockets)
    sockets.select { |socket| socket.wait_readable(0) }
  end
  private_class_method :readable
end
