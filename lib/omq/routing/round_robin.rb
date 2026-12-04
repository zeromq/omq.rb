# frozen_string_literal: true

module OMQ
  module Routing
    # Mixin for routing strategies that load-balance across peers.
    #
    # One shared bounded send queue per socket (`send_hwm` enforced
    # at the socket level, not per peer). Each connected peer gets its
    # own send pump fiber that races to drain the shared queue. A pump
    # takes only its share of what is queued, split among the pumps
    # waiting for work, so a burst is dealt evenly like libzmq's
    # round-robin. Slow peers' pumps block on their own TCP flush and
    # stop taking work, so fast peers get more under load.
    #
    # See doc/ARCHITECTURE.md "Send queues and HWM".
    #
    # Including classes must call `init_round_robin(engine)` from
    # their #initialize.
    #
    module RoundRobin
      BATCH_MSG_CAP  = 256
      BATCH_BYTE_CAP = 512 * 1024

      # @return [Boolean] true when the shared send queue is empty.
      #   Batches a pump is still writing are counted by
      #   {Engine#sending_batch}.
      #
      def send_queues_drained?
        @send_queue.empty?
      end


      # @return [Boolean] whether a send wouldn't block on the full
      #   shared send queue
      #
      def send_room?
        Routing.room?(@send_queue)
      end


      private


      # Initializes the shared send queue for the including class.
      #
      # @param engine [Engine]
      #
      def init_round_robin(engine)
        @connections   = []
        @send_queue    = Routing.build_queue(engine.options.send_hwm, :block)
        @direct_pipe   = nil
        @pumps_waiting = 0 # send pumps blocked on an empty send queue
      end


      # Registers a connection and starts its send pump.
      # Call from #connection_added.
      #
      # @param conn [Protocol::ZMTP::Connection]
      #
      def add_round_robin_send_connection(conn)
        @connections << conn
        update_direct_pipe
        start_conn_send_pump(conn)
      end


      # Removes the connection. Any message the pump had already
      # dequeued but not yet written is dropped — matching libzmq's
      # behavior on `pipe_terminated`. PUSH has no cross-peer ordering
      # guarantee, so this is safe. The pump itself is torn down by
      # the per-connection lifecycle barrier.
      #
      # @param conn [Protocol::ZMTP::Connection]
      #
      def remove_round_robin_send_connection(conn)
        update_direct_pipe
      end


      # Updates the direct-pipe shortcut for inproc single-peer bypass.
      #
      def update_direct_pipe
        if @connections.size == 1 && @connections.first.is_a?(Transport::Inproc::Pipe)
          @direct_pipe = @connections.first
        else
          @direct_pipe = nil
        end
      end


      # Enqueues a message. For inproc single-peer, bypasses the queue
      # and writes directly to the peer's recv queue. Otherwise blocks
      # on the shared bounded send queue (backpressure when full).
      #
      # If the peer closed before this socket noticed, the message goes
      # to the send queue and waits for the next peer.
      #
      def enqueue_round_robin(parts)
        pipe = @direct_pipe

        if pipe&.direct_recv_queue
          begin
            pipe.send_message(transform_send(parts))
          rescue IOError
            @send_queue.enqueue(parts)
          end
        else
          @send_queue.enqueue(parts)
        end
      end


      # Transforms parts before sending. Override in subclasses
      # (e.g. REQ prepends an empty delimiter frame).
      #
      # @param parts [Array<String>]
      # @return [Array<String>]
      #
      def transform_send(parts)
        parts
      end


      # Spawns a send pump for one connection. Drains the shared send
      # queue, writes to its peer, and yields. On disconnect, the
      # in-flight batch is dropped and the engine reconnect kicks in.
      #
      # Each batch is capped at the pump's share of the queue (see
      # {#dequeue_batch_capped}), and at BATCH_MSG_CAP messages or
      # BATCH_BYTE_CAP bytes, whichever hits first. Without the share,
      # the first pump that wakes up takes a whole burst before any
      # other pump runs (TCP send buffers absorb bursts without forcing
      # a fiber yield), and one peer gets all of it. 512 KB lets
      # large-message workloads batch naturally (8 × 64 KB per batch)
      # while keeping per-pump latency bounded.
      #
      # A `Task.yield` between batches ensures peer pumps actually
      # get a turn: `write_batch` may complete without yielding when
      # TCP buffers absorb the whole batch, so without this the first
      # pump to wake can drain a pre-filled queue in one continuous
      # run. The yield is effectively free when the scheduler has no
      # other work.
      #
      # @param conn [Protocol::ZMTP::Connection]
      #
      def start_conn_send_pump(conn)
        @engine.spawn_conn_pump_task(conn, annotation: "send pump") do
          batch = []

          loop do
            dequeue_batch_capped(batch) or break
            @engine.sending_batch { write_batch(conn, batch) }

            batch.each do |parts|
              @engine.emit_verbose_msg_sent(conn, parts)
            end
            batch.clear

            Async::Task.current.yield
          end
        end
      end


      # Takes a batch off the shared send queue: at most this pump's
      # share of what is queued, split with the pumps still waiting for
      # work. Pumps woken for this burst count as waiting until they
      # run, so 100 messages queued at once for 4 idle peers go out as
      # 25 each.
      #
      # @return [Array, nil] +batch+, or nil once the send queue is closed
      #
      def dequeue_batch_capped(batch = [])
        first = dequeue_waiting or return
        batch << first
        bytes = batch_bytes(first)
        cap   = (1 + @send_queue.size).ceildiv(1 + @pumps_waiting)
        cap   = BATCH_MSG_CAP if cap > BATCH_MSG_CAP

        while batch.size < cap && bytes < BATCH_BYTE_CAP
          msg = @send_queue.dequeue(timeout: 0)
          break unless msg
          batch << msg
          bytes += batch_bytes(msg)
        end

        batch
      end


      # Dequeues one message, counted in +@pumps_waiting+ while it waits.
      #
      # A pump back from writing yields while every queued message
      # already has a woken pump on its way to take it. Otherwise it
      # would take a message the queue woke another pump for, and with
      # one message at a time (receive one, send one) that other pump
      # would never get one. Which pump the scheduler runs first
      # differs between selectors.
      #
      def dequeue_waiting
        while @pumps_waiting > 0 && !@send_queue.empty? && @send_queue.size <= @pumps_waiting
          Async::Task.current.yield
        end

        begin
          @pumps_waiting += 1
          @send_queue.dequeue
        ensure
          @pumps_waiting -= 1
        end
      end


      # Byte accounting for send-queue batching. Connection wrappers
      # (e.g. OMQ::Ractor's MarshalConnection) may enqueue non-string
      # parts that get transformed at write time — skip those for the
      # fairness cap rather than crashing on #bytesize.
      #
      def batch_bytes(parts)
        if parts.size == 1
          p = parts.first
          p.respond_to?(:bytesize) ? p.bytesize : 0
        else
          total = 0
          i, n  = 0, parts.size
          while i < n
            p      = parts[i]
            total += p.bytesize if p.respond_to?(:bytesize)
            i     += 1
          end
          total
        end
      end


      def write_batch(conn, batch)
        if batch.size == 1
          conn.send_message(transform_send(batch.first))
        else
          conn.write_messages(batch)
          conn.flush
        end
      end

    end
  end
end
