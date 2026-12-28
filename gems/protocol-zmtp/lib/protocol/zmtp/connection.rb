# frozen_string_literal: true

require "timeout"

module Protocol
  module ZMTP
    # Manages one ZMTP peer connection over any transport IO.
    #
    # Delegates the security handshake to a Mechanism object (Null, Curve, etc.),
    # then provides message send/receive and command send/receive on top of the
    # framing codec.
    #
    # Heartbeat timing is tracked but not driven — the caller (e.g. an engine)
    # is responsible for periodically sending PINGs and checking expiry.
    #
    class Connection
      # @return [String] peer's socket type (from READY handshake)
      attr_reader :peer_socket_type


      # @return [String] peer's identity (from READY handshake)
      attr_reader :peer_identity


      # @return [Object, nil] peer's CURVE long-term public key post-handshake
      #   (+crypto::PublicKey+ when the mechanism is CURVE; +nil+ for NULL).
      attr_reader :peer_public_key


      # @return [Hash{String => String}, nil] full peer READY property hash
      #   (set after a successful handshake; nil before).
      #   Upper layers extract their own X-* properties from here.
      attr_reader :peer_properties


      # @return [Integer, nil] peer ZMTP major version (from greeting)
      attr_reader :peer_major


      # @return [Integer, nil] peer ZMTP minor version (from greeting);
      #   0 for ZMTP 3.0 peers, 1 for ZMTP 3.1+
      attr_reader :peer_minor


      # @return [Object] transport IO (#peek, #read_exactly, #write, #flush, #close)
      attr_reader :io


      # @return [Float, nil] monotonic timestamp of last received frame
      attr_reader :last_received_at


      # @return [Float, nil] TTL in seconds the peer put in its last PING,
      #   nil if it never sent a non-zero one. The connection should be
      #   closed when nothing arrives for that long.
      attr_reader :peer_ttl


      # @return [#call, nil] called once, when the peer first sends a PING
      #   with a non-zero TTL, so a caller without its own heartbeat can
      #   start watching {#peer_ttl}
      attr_accessor :on_peer_ttl

      # @return [Integer, nil] largest frame body accepted after decryption,
      #   nil = unlimited
      attr_reader :max_message_size


      # @return [Integer, nil] most frames one received message may have,
      #   nil = unlimited
      attr_accessor :max_message_parts


      # Encrypted mechanisms that don't report their per-frame overhead
      # get this much room on the wire before decryption.
      ENCRYPTED_WIRE_SLACK = 64


      # Ruby 4.0's IO#close interrupts fibers waiting on the IO in the
      # fiber scheduler. Before that, {#close} interrupts the writer.
      CLOSE_INTERRUPTS_FIBERS = RUBY_VERSION >= "4.0"


      # @param io [#peek, #read_exactly, #write, #flush, #close] transport IO
      # @param socket_type [String] our socket type name (e.g. "REQ")
      # @param identity [String] our identity
      # @param as_server [Boolean] whether we are the server side
      # @param mechanism [Mechanism::Null, Mechanism::Curve] security mechanism
      # @param max_message_size [Integer, nil] max frame size in bytes, nil = unlimited
      # @param opts [Hash{String => String}] extra READY properties to
      #   advertise (e.g. +"X-Compression" => "lz4"+). Upper-layer extensions use
      #   this to inject their own negotiated properties without the
      #   codec needing to know about them.
      def initialize(io, socket_type:, identity: "", as_server: false,
                     mechanism: nil, max_message_size: nil, **opts)
        @io               = io
        @socket_type      = socket_type
        @identity         = identity
        @as_server        = as_server
        @mechanism        = mechanism || Mechanism::Null.new
        @peer_socket_type = nil
        @peer_identity    = nil
        @peer_public_key  = nil
        @peer_properties  = nil
        @peer_major       = nil
        @peer_minor       = nil
        @metadata         = opts.empty? ? nil : opts.transform_keys(&:to_s)
        @mutex            = Mutex.new
        @writer           = nil
        @writer_scheduler = nil
        @last_received_at = nil
        @reading_paused   = false
        @peer_ttl         = nil
        @max_message_parts = nil
        @on_peer_ttl      = nil
        @pending_pong     = nil # context of a PING to answer

        self.max_message_size = max_message_size

        # Reusable scratch buffer for frame headers. Array#pack(buffer:)
        # writes in place so the per-message 2-or-9 byte String allocation
        # in write_frames disappears on the hot send path.
        @header_buf = String.new(capacity: 9, encoding: Encoding::BINARY)
        @frame_buf  = String.new(capacity: 257, encoding: Encoding::BINARY)
      end


      # Sets the frame size limit. Transport wrappers may need room for
      # bounded wire envelopes in addition to the application message
      # limit they enforce after decoding. Encrypted frames are allowed
      # the mechanism's overhead on the wire and checked against +size+
      # after decryption.
      #
      # @param size [Integer, nil] max frame body in bytes, nil = unlimited
      def max_message_size=(size)
        @max_message_size = size
        @max_wire_size    = size && size + wire_overhead
      end


      # Performs the full ZMTP handshake via the configured mechanism.
      #
      # @return [void]
      # @raise [Error] on handshake failure
      def handshake!
        result = @mechanism.handshake! @io,
          as_server:   @as_server,
          socket_type: @socket_type,
          identity:    @identity,
          metadata:    @metadata

        @peer_socket_type = result[:peer_socket_type]
        @peer_identity    = result[:peer_identity]
        @peer_public_key  = result[:peer_public_key]
        @peer_properties  = result[:peer_properties]
        @peer_major       = result[:peer_major]
        @peer_minor       = result[:peer_minor]

        if @peer_identity && @peer_identity.bytesize > 255
          raise Error, "peer identity exceeds 255 bytes"
        end

        unless @peer_socket_type
          raise Error, "peer READY missing Socket-Type"
        end

        unless VALID_PEERS[@socket_type.to_sym]&.include?(@peer_socket_type.to_sym)
          raise Error,
                "incompatible socket types: #{@socket_type} cannot connect to #{@peer_socket_type}"
        end
      end


      # Returns a {PeerInfo} value bundling the peer's CURVE public key
      # and identity for use as a stable per-peer key (frozen, hash-usable).
      # Nil before the handshake has completed.
      #
      # @return [PeerInfo, nil]
      def peer_info
        return nil unless @peer_socket_type
        PeerInfo.new(public_key: @peer_public_key, identity: @peer_identity)
      end


      # Sends a multi-frame message (write + flush).
      #
      # @param parts [Array<String>] message frames
      # @return [void]
      def send_message(parts)
        with_deferred_cancel do
          with_write_lock do
            write_frames(parts)
            @io.flush
          end
        end
      end


      # Writes a multi-frame message to the buffer without flushing.
      # Call {#flush} after batching writes.
      #
      # @param parts [Array<String>] message frames
      # @return [void]
      def write_message(parts)
        with_deferred_cancel do
          with_write_lock do
            write_frames(parts)
          end
        end
      end


      # Writes a batch of multi-frame messages to the buffer under a
      # single mutex acquisition. Used by work-stealing send pumps that
      # dequeue up to N messages at once — avoids the N lock/unlock
      # pairs per batch that a plain `batch.each { write_message }`
      # would incur.
      #
      # @param messages [Array<Array<String>>] each element is one
      #   multi-frame message
      # @return [void]
      def write_messages(messages)
        with_deferred_cancel do
          with_write_lock do
            i = 0
            n = messages.size
            while i < n
              write_frames(messages[i])
              i += 1
            end
          end
        end
      end


      # Writes pre-encoded wire bytes to the buffer without flushing.
      # Used for fan-out: encode once, write to many connections.
      #
      # @param wire_bytes [String] ZMTP wire-format bytes
      # @return [void]
      def write_wire(wire_bytes)
        with_deferred_cancel do
          with_write_lock do
            @io.write(wire_bytes)
          end
        end
      end


      # Writes multiple pre-encoded wire byte strings under a single
      # mutex acquisition.
      #
      # @param wire_strings [Array<String>]
      # @return [void]
      def write_wire_batch(wire_strings)
        with_deferred_cancel do
          with_write_lock do
            i = 0
            n = wire_strings.size
            while i < n
              @io.write(wire_strings[i])
              i += 1
            end
          end
        end
      end


      # Returns true if the ZMTP mechanism encrypts at the frame level
      # (e.g. CURVE, BLAKE3ZMQ).
      #
      # @return [Boolean]
      def encrypted?
        @mechanism.encrypted?
      end


      # Flushes the write buffer to the underlying IO.
      #
      # @return [void]
      def flush
        with_write_lock do
          @io.flush
        end
      end


      # Receives a multi-frame message.
      # PING/PONG commands are handled automatically by #read_frame.
      #
      # @return [Array<String>] message frames
      # @raise [EOFError] if connection is closed
      def receive_message
        frames = []

        loop do
          frame = read_frame

          if frame.command?
            yield frame if block_given?
            next
          end

          frames << frame.body
          break unless frame.more?

          if @max_message_parts && frames.size >= @max_message_parts
            raise Error, "message exceeds max_message_parts #{@max_message_parts}"
          end
        end

        frames
      end


      # Sends a command.
      #
      # @param command [Codec::Command]
      # @return [void]
      def send_command(command)
        with_deferred_cancel do
          with_write_lock do
            write_command(command)
          end
        end
      end


      # Reads one frame from the wire. Handles PING/PONG automatically.
      # When using an encrypted mechanism, all frames are decrypted
      # transparently (supports both CURVE MESSAGE wrapping and inline
      # encryption like BLAKE3ZMQ).
      #
      # @return [Codec::Frame]
      # @raise [EOFError] if connection is closed
      def read_frame
        loop do
          frame = Codec::Frame.read_from(@io, max_message_size: @max_wire_size)

          touch_heartbeat

          if @mechanism.encrypted?
            frame = @mechanism.decrypt(frame)
            check_decrypted_size!(frame) if @max_message_size
          end

          if frame.command?
            cmd = Codec::Command.from_body(frame.body)
            case cmd.name
            when "PING"
              ttl, context = cmd.ping_ttl_and_context
              note_peer_ttl(ttl)
              send_pong(context)
              next
            when "PONG"
              raise Error, "PONG context exceeds 16 bytes" if cmd.data.bytesize > 16
              next
            end
          end

          return frame
        end
      rescue Error
        close
        raise
      end


      # Marks a stretch where the reader stopped on purpose, e.g. while
      # it waits for room in a full receive queue. Frames may be sitting
      # unread, so silence from the peer means nothing then: heartbeat
      # expiry ignores it, and the clock restarts when reading resumes.
      #
      # @yield the blocking step
      def pause_reading
        @reading_paused = true
        yield
      ensure
        @reading_paused = false
        touch_heartbeat
      end


      # @return [Boolean] whether the reader is paused by local backpressure
      def reading_paused?
        @reading_paused
      end


      # Records that a frame was received (for heartbeat expiry tracking).
      #
      # @return [void]
      def touch_heartbeat
        @last_received_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end


      # Returns true if no frame has been received within +timeout+ seconds.
      #
      # @param timeout [Numeric] seconds
      # @return [Boolean]
      def heartbeat_expired?(timeout)
        return false unless @last_received_at
        (Process.clock_gettime(Process::CLOCK_MONOTONIC) - @last_received_at) > timeout
      end


      # Closes the connection.
      #
      # @return [void]
      def close
        raw = @io.respond_to?(:io) ? @io.io : @io

        if writing? && stalled?(raw)
          # A writer is blocked on a peer that stopped reading. A
          # buffered close would flush behind it and never return.
          close_under_writer(raw)
        else
          # Idle, or a write still making progress: flush and close.
          @io.close
        end
      rescue IOError, SystemCallError
        # already closed
      end


      # Closes once the peer has read everything we sent. Flushes and
      # shuts down the write side, then reads and discards until the
      # peer's EOF or +timeout+. Bytes the peer sends meanwhile, such as
      # a PING, would otherwise make our kernel reset the connection and
      # discard what it hasn't sent yet. A writer blocked on a peer that
      # stopped reading is waited for until +timeout+ too, then the
      # socket is shut down under it.
      #
      # @param timeout [Numeric] seconds to wait for the peer's EOF
      # @return [void]
      def linger_close(timeout)
        return unless @io.respond_to?(:close_write)

        raw      = @io.respond_to?(:io) ? @io.io : @io
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

        return unless close_write_by(deadline)

        loop do
          remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)

          break unless remaining.positive? && raw.wait_readable(remaining)
          break if raw.read_nonblock(16_384, exception: false).nil?
        end
      rescue IOError, SystemCallError
        # the peer reset the connection, or it is closed
      ensure
        close
      end


      # @return [Boolean] whether a frame write is in progress
      def writing?
        @mutex.locked?
      end

      private


      # Answers a PING without holding up the reader, whose peer may wait
      # for it to read on: a write in progress sends the PONG when it is
      # done, else a fiber of its own does. Only the latest PING is
      # answered, as in libzmq. A failed write doesn't end reading, since
      # what the peer sent before it closed is still to be read.
      def send_pong(context)
        @pending_pong = context
        return if writing?

        if Fiber.current_scheduler
          Fiber.schedule { flush_pong }
        else
          flush_pong
        end
      end


      def flush_pong
        with_deferred_cancel { with_write_lock {} }
      rescue IOError, SystemCallError
        # The reader will find out too.
      end


      # Writes the PONG that waits, and one that a PING asks for meanwhile.
      # Call with the write lock held.
      def write_pending_pong
        while (context = @pending_pong)
          @pending_pong = nil
          write_command(Codec::Command.pong(context: context))
        end
      end


      def write_command(command)
        if @mechanism.encrypted?
          @io.write(@mechanism.encrypt(command.to_body, command: true))
        else
          @io.write(command.to_frame.to_wire)
        end

        @io.flush
      end


      if CLOSE_INTERRUPTS_FIBERS
        # Holds the write lock for the block.
        def with_write_lock
          @mutex.synchronize do
            yield
            write_pending_pong if @pending_pong
          end
        end
      else
        # Holds the write lock for the block and records the fiber that
        # holds it, and its scheduler, so {#close_under_writer} can
        # interrupt it.
        def with_write_lock
          @mutex.synchronize do
            @writer           = Fiber.current
            @writer_scheduler = Fiber.current_scheduler

            begin
              yield
              write_pending_pong if @pending_pong
            ensure
              @writer           = nil
              @writer_scheduler = nil
            end
          end
        end
      end


      # Shuts the socket down under a blocked writer, which fails the
      # blocked write, then closes it.
      #
      # Before Ruby 4.0, closing an IO doesn't wake a fiber waiting on
      # it in the scheduler. With epoll or kqueue the close drops the
      # fd from the selector before the shutdown is reported, so the
      # writer would wait forever, inside defer_cancel where not even
      # the reactor's exit can stop it. It's interrupted here instead,
      # as Ruby 4.0's IO#close does. Nothing yields between the close
      # and the interrupt, and the scheduler runs the interrupt before
      # any IO event or timer, so it lands in the blocked write.
      #
      # @param raw [IO] the socket under the buffered stream
      def close_under_writer(raw)
        writer    = @writer
        scheduler = @writer_scheduler

        raw.shutdown if raw.respond_to?(:shutdown)
        raw.close
      ensure
        interrupt_writer(writer, scheduler)
      end


      # @param writer [Fiber, nil] fiber holding the write lock, nil
      #   from Ruby 4.0 on, which doesn't record it
      # @param scheduler [Fiber::Scheduler, nil] the writer's scheduler
      def interrupt_writer(writer, scheduler)
        return unless writer&.alive?
        return if writer.equal?(Fiber.current)
        return unless scheduler.respond_to?(:fiber_interrupt)

        scheduler.fiber_interrupt(writer, IOError.new("closed stream"))
      end


      # Flushes and shuts down the write side under the write lock, so it
      # doesn't interleave with a frame write. Gives up at +deadline+: a
      # writer blocked on a peer that stopped reading holds the lock, and
      # so would the flush.
      #
      # @param deadline [Float] monotonic clock time
      # @return [Boolean] false if +deadline+ passed first
      def close_write_by(deadline)
        remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
        return false unless remaining.positive?

        with_timeout(remaining) do
          with_write_lock do
            @pending_pong = nil # nothing can be written any more
            @io.close_write
          end
        end

        true
      rescue ::Timeout::Error
        false
      end


      # Runs the block with a timeout that raises +Timeout::Error+, in
      # the current Async task if there is one.
      def with_timeout(seconds, &block)
        if defined?(Async::Task) && (task = Async::Task.current?)
          task.with_timeout(seconds, ::Timeout::Error, &block)
        else
          ::Timeout.timeout(seconds, &block)
        end
      end


      # @return [Boolean] true if +raw+ can't take more bytes right now
      def stalled?(raw)
        return false unless raw.respond_to?(:wait_writable)

        !raw.wait_writable(0)
      end


      def note_peer_ttl(ttl)
        return unless ttl.positive?

        first     = @peer_ttl.nil?
        @peer_ttl = ttl
        @on_peer_ttl&.call if first
      end


      # Per-frame wire overhead of the mechanism (0 for plaintext).
      def wire_overhead
        return 0 unless @mechanism.encrypted?
        return @mechanism.wire_overhead if @mechanism.respond_to?(:wire_overhead)

        ENCRYPTED_WIRE_SLACK
      end


      def check_decrypted_size!(frame)
        size = frame.body.bytesize
        return if size <= @max_message_size

        raise Error, "frame size #{size} exceeds max_message_size #{@max_message_size}"
      end


      # Defers task cancellation around a block of wire writes so the
      # peer never sees a half-written frame or partial multipart
      # message. Without this, an +Async::Cancel+ arriving between
      # successive frames (or between header and body writes for long
      # frames) would desync the peer's framer unrecoverably.
      #
      # When called outside an Async task (test fixtures, blocking
      # callers), the block runs directly -- there is no task to defer
      # on. Cancellation arriving from inside the block (peer
      # disconnect raising +EPIPE+/+EOFError+) propagates normally.
      def with_deferred_cancel
        if defined?(Async::Task) && (task = Async::Task.current?)
          task.defer_cancel { yield }
        else
          yield
        end
      end


      # Writes message parts as ZMTP frames, encrypting if needed.
      #
      # Short frames (body <= 255 B) combine the 2-byte header and
      # body into a reusable buffer for a single +@io.write+, halving
      # the per-frame mutex overhead in io-stream. Long frames write
      # header and body separately to avoid copying the body.
      def write_frames(parts)
        encrypted  = @mechanism.encrypted?
        buf        = @header_buf
        fbuf       = @frame_buf
        flag_bytes = Codec::Frame::FLAG_BYTES
        last       = parts.size - 1

        i = 0

        while i < parts.size
          part = parts[i]
          more = i < last

          if encrypted
            body = part.encoding == Encoding::BINARY ? part : part.b
            @io.write(@mechanism.encrypt(body, more: more))
          else
            body  = part.encoding == Encoding::BINARY ? part : part.b
            size  = body.bytesize
            flags = more ? Codec::Frame::FLAGS_MORE : 0

            if size > Codec::Frame::SHORT_MAX
              buf.clear
              [flags | Codec::Frame::FLAGS_LONG, size].pack("CQ>", buffer: buf)
              @io.write(buf)
              @io.write(body)
            else
              fbuf.clear
              fbuf << flag_bytes[flags]
              fbuf << flag_bytes[size]
              fbuf << body
              @io.write(fbuf)
            end
          end

          i += 1
        end
      end

    end
  end
end
