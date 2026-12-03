# frozen_string_literal: true

require "timeout"

module OMQ
  # Pure Ruby Writable mixin. Enqueues messages to the engine's send path.
  #
  module Writable
    include QueueWritable


    # Sends a message.
    #
    # Parts must be String-like (respond to `#to_str`). Use an empty
    # string to send an empty frame — `nil` raises `NoMethodError` so
    # accidental nils surface instead of silently producing a zero-byte
    # frame.
    #
    # The caller's strings and Array are left untouched. Parts that aren't
    # frozen `BINARY` Strings are queued as frozen `String#b` copies,
    # which share the bytes copy-on-write, so changing a part after
    # `#send` doesn't change the queued message. The receiver always gets
    # frozen `BINARY` parts.
    #
    # @param message [String, #to_str, Array<String, #to_str>]
    # @return [self]
    # @raise [IO::TimeoutError] if write_timeout exceeded
    # @raise [NoMethodError] if a part is not String-like
    #
    def send(message)
      parts = frozen_parts(message)

      if @engine.on_io_thread?
        Reactor.run(timeout: @options.write_timeout) { @engine.enqueue_send(parts) }
      elsif (timeout = @options.write_timeout)
        if Reactor.native_fiber_scheduler?
          Async::Task.current.with_timeout(timeout, IO::TimeoutError) { @engine.enqueue_send(parts) }
        else
          Reactor.run(timeout:) { @engine.enqueue_send(parts) }
        end
      else
        @engine.enqueue_send(parts)
      end

      self
    end


    # Sends a message (chainable).
    #
    # @param message [String, Array<String>]
    # @return [self]
    #
    def <<(message)
      send(message)
    end


    # Waits until the socket is writable.
    #
    # @param timeout [Numeric, nil] timeout in seconds
    # @return [true]
    #
    def wait_writable(timeout = @options.write_timeout)
      true
    end


    private


    # Returns +message+ as a frozen Array of frozen BINARY Strings. Parts
    # that already are one are used as they are, and so is a frozen Array
    # of them (e.g. one from +#receive+). +String#b+ doesn't memcpy large
    # parts: the copy shares the bytes until the caller changes them.
    #
    # @param message [String, #to_str, Array<String, #to_str>]
    # @return [Array<String>]
    # @raise [ArgumentError] if +message+ is an empty Array
    # @raise [NoMethodError] if a part is not String-like
    #
    def frozen_parts(message)
      if message.is_a?(Array)
        raise ArgumentError, "message has no parts" if message.empty?
        return message if message.frozen? && message.all? { |part| frozen_binary?(part) }

        message.map { |part| frozen_binary(part) }.freeze
      else
        [frozen_binary(message)].freeze
      end
    end


    def frozen_binary?(part)
      part.is_a?(String) && part.frozen? && part.encoding == Encoding::BINARY
    end


    def frozen_binary(part)
      part = part.to_str unless part.is_a?(String)
      return part if part.frozen? && part.encoding == Encoding::BINARY

      part.b.freeze
    end

  end
end
