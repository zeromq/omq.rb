# frozen_string_literal: true

module OMQ
  # Forwards messages between +frontend+ and +backend+, like
  # +zmq_proxy+: each way where one socket can receive and the other
  # can send, so ROUTER/DEALER and XSUB/XPUB both ways, PULL/PUSH one
  # way. Sends a copy of each message to +capture+ if given. Returns
  # once a socket it reads from or writes to is closed. Runs in the
  # current Async task, or in a reactor of its own outside Async.
  #
  # @param frontend [Socket]
  # @param backend [Socket]
  # @param capture [Writable, nil]
  # @return [nil]
  # @raise [ArgumentError] if neither socket can receive what the other
  #   sends
  #
  def self.proxy(frontend, backend, capture: nil)
    ways = [[frontend, backend], [backend, frontend]].select do |from, to|
      from.is_a?(Readable) && to.is_a?(Writable)
    end
    raise ArgumentError, "#{frontend.class} and #{backend.class} can't forward to each other" if ways.empty?

    error = Sync do |task|
      done  = Async::Promise.new
      tasks = ways.map do |from, to|
        task.async do
          result = forward(from, to, capture)
          done.resolve(result) unless done.resolved?
        end
      end

      result = done.wait
      tasks.each(&:stop)
      result
    end

    raise error if error
  end


  # Forwards from +from+ to +to+ until either is closed.
  #
  # @return [Exception, nil] what ended it, unless a socket closed
  #
  def self.forward(from, to, capture)
    while (msg = from.dequeue(timeout: nil))
      capture << msg if capture
      to << msg
    end

    nil
  rescue SocketClosedError
    nil
  rescue => error
    error
  end
  private_class_method :forward
end
