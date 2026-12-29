# frozen_string_literal: true

module OMQ
  module Routing
    # The receiving side of a ROUTER whose connections can take over each
    # other's identity.
    #
    # A client that closed and connected again can be back before its last
    # messages were read. So a replaced connection is read to its end, and
    # the newer one waits for its turn to deliver. It sends right away.
    #
    # A client that didn't close must not hold up the newer connection for
    # ever, nor must a dead path: see {Input#wait_for_end}.
    #
    class Handover
      # Replaced connections kept per identity. Beyond that, the oldest
      # is dropped.
      MAX_REPLACED = 100


      # What one connection receives.
      #
      class Input
        # Seconds between two checks for the end of the input. Counted in
        # checks, not by the clock, so a busy reactor doesn't look like a
        # silent peer.
        TICK = 0.05


        # Seconds of silence that end the input. Leaves room for a round
        # trip and a lost packet.
        QUIET = 0.5


        # Seconds of all waits for input together.
        PATIENCE = 30


        # More bytes than a client's queue and the socket buffers usually
        # hold.
        MAX_BYTES = 64 * 1024 * 1024


        # @return [String]
        #
        attr_reader :identity


        # @return [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
        #
        attr_reader :conn


        # @return [Boolean] whether messages go through {#receive}: before
        #   the connection's turn, and once it is replaced
        #
        attr_reader :watched


        # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
        # @param identity [String]
        # @param recv_queue [Async::LimitedQueue, Async::Queue]
        # @param waits [Boolean] whether older connections deliver first
        #
        def initialize(conn, identity, recv_queue, waits:)
          @conn       = conn
          @identity   = identity
          @recv_queue = recv_queue
          @turn       = Async::Promise.new if waits
          @watched    = waits
          @replaced   = false
          @stream     = conn.io if conn.respond_to?(:io) && conn.io.respond_to?(:reads)
          @messages   = 0
          @bytes      = 0
        end


        # @return [Boolean] whether older connections deliver first
        #
        def waits?
          !@turn.nil? && !@turn.resolved?
        end


        # Lets the connection deliver.
        #
        def start
          return unless waits?

          @watched = @replaced
          @turn.resolve(true)
        end


        # Fails a peer that still waits to deliver over inproc.
        #
        def stop
          @turn.reject(IOError.new("closed")) if waits?
        end


        def replace
          @replaced = true
          @watched  = true
        end


        # Waits for the connection's turn, and counts +msg+ if a newer
        # connection waits for this one.
        #
        # @param msg [Array<String>]
        #
        def receive(msg)
          wait_for_turn if waits?
          return unless @replaced

          @messages += 1
          msg.each { |part| @bytes += part.bytesize if part.is_a?(String) }
        end


        # Waits until reading a replaced connection is no longer worth it:
        # after {QUIET} seconds of silence, {PATIENCE} seconds of waiting
        # in total, or {MAX_BYTES}. Time the connection waits for the
        # application doesn't count.
        #
        # @return [void]
        #
        def wait_for_end
          quiet = patience = 0
          seen  = progress

          while @bytes < MAX_BYTES
            sleep TICK
            current = progress

            if held_up? || current != seen
              seen  = current
              quiet = 0
              next
            end

            quiet    += TICK
            patience += TICK
            break if quiet >= QUIET || patience >= PATIENCE
          end
        end


        private


        # The wait must not look like a silent peer to the heartbeat.
        #
        def wait_for_turn
          if @conn.respond_to?(:pause_reading)
            @conn.pause_reading { @turn.wait }
          else
            @turn.wait
          end
        end


        def progress
          [@messages, @stream&.reads]
        end


        def held_up?
          waits? || !Routing.room?(@recv_queue)
        end

      end


      # @param engine [Engine]
      # @param recv_queue [Async::LimitedQueue, Async::Queue]
      #
      def initialize(engine, recv_queue)
        @engine     = engine
        @recv_queue = recv_queue
        @inputs     = {} # connection => Input
        @lines      = {} # identity => Inputs in the order they deliver
      end


      # Starts to receive from +conn+, after the connections that had
      # +identity+ before.
      #
      # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
      # @param identity [String]
      # @return [void]
      #
      def receive_from(conn, identity)
        line          = (@lines[identity] ||= [])
        input         = Input.new(conn, identity, @recv_queue, waits: !line.empty?)
        @inputs[conn] = input
        line << input

        return start_recv_pump(input) unless input.waits?

        # Over inproc, messages the peer sent already wait right here.
        @engine.spawn_pump_task(annotation: "recv pump start", parent: @engine.barrier) { start_recv_pump(input) }
      end


      # Reads +conn+, whose identity a newer connection took, to its end
      # and then drops it.
      #
      # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
      # @param reason [Exception]
      # @return [void]
      #
      def read_to_end(conn, reason)
        input = @inputs[conn] or return
        input.replace
        @engine.read_to_end(conn, reason) { input.wait_for_end }

        line = @lines[input.identity]
        @engine.connection_lost(line.first.conn) if line.size > MAX_REPLACED
      end


      # Forgets +conn+, and lets the next connection deliver.
      #
      # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
      # @return [void]
      #
      def connection_removed(conn)
        input = @inputs.delete(conn) or return
        input.stop

        line = @lines[input.identity]
        line.delete(input)
        line.empty? ? @lines.delete(input.identity) : line.first.start
      end


      private


      def start_recv_pump(input)
        identity = input.identity

        @engine.start_recv_pump(input.conn, @recv_queue) do |msg|
          input.receive(msg) if input.watched
          [identity, *msg]
        end
      end

    end
  end
end
