# frozen_string_literal: true

module OMQ
  module Routing
    # Mixin for routing strategies that fan-out to subscribers.
    #
    # Manages per-connection subscription sets, subscription command
    # listeners, and per-connection send queues/pumps that deliver
    # to each matching peer independently.
    #
    # HWM is enforced per subscriber: each connection gets its own
    # bounded send queue. DropQueues (for :drop_newest/:drop_oldest)
    # silently drop messages for a slow subscriber without affecting
    # others. LimitedQueues (for :block) block the publisher.
    #
    # Including classes must call `init_fan_out(engine)` from
    # their #initialize.
    #
    module FanOut
      # Shared frozen empty binary string to avoid repeated allocations.
      EMPTY_BINARY = ::Protocol::ZMTP::Codec::EMPTY_BINARY


      # @return [Async::Promise] resolves when the first subscriber joins
      #
      attr_reader :subscriber_joined


      # @return [Boolean] true when all per-connection send queues are empty
      #
      def send_queues_drained?
        @conn_queues.values.all?(&:empty?)
      end


      # @return [Boolean] whether a send wouldn't block on a full
      #   subscriber queue (only with +on_mute: :block+)
      #
      def send_room?
        @fan_out_targets.all? { |_, q| Routing.room?(q) }
      end


      private


      def init_fan_out(engine)
        @connections        = Set.new
        @subscriptions      = {} # connection => PrefixSet
        @conn_queues        = {} # connection => per-connection send queue
        @fan_out_targets    = [].freeze # snapshot: [PrefixSet, queue] per connection
        @conflate           = engine.options.conflate
        @subscriber_joined  = Async::Promise.new
      end


      # Called when a subscription command is received from a peer.
      # Override in subclasses to expose subscriptions to the
      # application (e.g. XPUB enqueues to recv_queue).
      #
      # @param conn [Protocol::ZMTP::Connection]
      # @param prefix [String]
      #
      def on_subscribe(conn, prefix)
        Routing.check_peer_subscriptions!(@subscriptions[conn], prefix, @engine.options.max_peer_subscriptions)

        @subscriptions[conn] << prefix
        @subscriber_joined.resolve(conn) unless @subscriber_joined.resolved?
      end


      # Called when a cancel command is received from a peer.
      # Override in subclasses (e.g. XPUB enqueues to recv_queue).
      #
      # @param conn [Protocol::ZMTP::Connection]
      # @param prefix [String]
      #
      def on_cancel(conn, prefix)
        @subscriptions[conn]&.delete(prefix)
      end


      # Creates a per-connection send queue and starts its send pump.
      # Call from #connection_added.
      #
      # @param conn [Protocol::ZMTP::Connection]
      #
      def add_fan_out_send_connection(conn)
        q = @conflate ? build_conflate_queue : Routing.build_queue(@engine.options.send_hwm, @engine.options.on_mute)
        @conn_queues[conn] = q
        snapshot_fan_out_targets
        start_conn_send_pump(conn, q)
      end


      # With +conflate+, a subscriber's queue holds one message, the latest
      # it subscribed to, whatever the topic, as in libzmq. The HWM and
      # +on_mute+ have no effect then: no send waits or is dropped.
      #
      # @return [ConflateQueue]
      #
      def build_conflate_queue
        ConflateQueue.new
      end


      # Removes the per-connection send queue. The pump itself is torn
      # down by the per-connection lifecycle barrier.
      # Call from #connection_removed.
      #
      # @param conn [Protocol::ZMTP::Connection]
      #
      def remove_fan_out_send_connection(conn)
        @conn_queues.delete(conn)&.close
        snapshot_fan_out_targets
      end


      # Pairs each connection's subscriptions with its send queue. The
      # PrefixSets change in place, so the snapshot stays current until
      # a peer joins or leaves.
      #
      def snapshot_fan_out_targets
        @fan_out_targets = @conn_queues.map { |conn, q| [@subscriptions[conn], q] }.freeze
      end


      # Queues a message for every peer subscribed to its topic, like
      # libzmq: the HWM counts only messages a peer will get, and a
      # message sent before a peer's SUBSCRIBE arrived isn't sent to it.
      #
      # Per-connection queues honor the socket's on_mute strategy.
      # PUB/XPUB/RADIO default to :drop_newest so one slow subscriber
      # silently drops its own messages without stalling the publisher
      # or other subscribers. Applications can opt in to :block for
      # strict backpressure.
      #
      # Iterates a frozen snapshot: a :block enqueue can yield, and peers
      # that join or leave meanwhile must not break the iteration.
      #
      # @param parts [Array<String>]
      #
      def fan_out_enqueue(parts)
        topic = parts.first || EMPTY_BINARY

        @fan_out_targets.each do |subscriptions, q|
          Routing.enqueue_to_peer(q, parts) if subscriptions&.match?(topic)
        end
      end


      # Called for a message from a peer that is no subscription: what an
      # XSUB sends upstream. XPUB overrides it to receive them.
      #
      # @param parts [Array<String>]
      #
      def on_message(parts)
      end


      # Reads subscriptions, as ZMTP 3.1 commands or as messages of one
      # frame, and hands every other message to {#on_message}.
      #
      def start_subscription_listener(conn)
        @engine.spawn_conn_pump_task(conn, annotation: "subscription listener") do
          loop do
            parts = conn.receive_message { |frame| apply_subscription(conn, frame) }
            next if parts.size == 1 && apply_subscription(conn, Protocol::ZMTP::Codec::Frame.new(parts.first))

            on_message(parts)
          end
        end
      end


      # @param frame [Protocol::ZMTP::Codec::Frame]
      # @return [Boolean] false if +frame+ is no subscription
      #
      def apply_subscription(conn, frame)
        action, prefix = Protocol::ZMTP::Codec::Subscription.parse(frame)

        case action
        when :subscribe
          on_subscribe(conn, prefix)
        when :cancel
          on_cancel(conn, prefix)
        else
          return false
        end

        true
      end


      # Starts a dedicated send pump for one subscriber connection.
      # Uses write_wire (pre-encoded bytes) for non-encrypted TCP connections
      # to avoid re-encoding the same message N times during fan-out.
      #
      # @param conn [Protocol::ZMTP::Connection]
      # @param q [Async::LimitedQueue, DropQueue, ConflateQueue]
      #
      def start_conn_send_pump(conn, q)
        use_wire = conn.respond_to?(:write_wire) && !conn.encrypted?

        if @conflate
          start_conn_send_pump_conflate(conn, q)
        else
          start_conn_send_pump_normal(conn, q, use_wire)
        end
      end


      # Send pump variant for non-conflate fan-out: dequeues, batch-drains,
      # writes each message, then flushes once.
      #
      # @param conn [Protocol::ZMTP::Connection]
      # @param q [Async::LimitedQueue, DropQueue]
      # @param use_wire [Boolean] true iff the encoded wire bytes can
      #   be shared across peers (unencrypted ZMTP)
      # @return [Async::Task]
      #
      def start_conn_send_pump_normal(conn, q, use_wire)
        @engine.spawn_conn_send_pump_task(conn) do
          batch     = []
          aux_batch = []

          loop do
            Routing.dequeue_batch(q, batch) or break

            @engine.sending_batch do
              write_batch(conn, batch, use_wire, aux_batch)
              conn.flush
              batch.each { |parts| @engine.emit_verbose_msg_sent(conn, parts) }
            end

            batch.clear
          end
        end
      end


      # Writes every batch entry to +conn+'s write buffer. Does not
      # flush. The entries were filtered when queued.
      #
      def write_batch(conn, batch, use_wire, wire_batch)
        if !use_wire
          write_batch_framed(conn, batch)
        elsif batch.size == 1
          conn.write_wire(Protocol::ZMTP::Codec::Frame.encode_message(batch.first))
        else
          batch.each { |parts| wire_batch << Protocol::ZMTP::Codec::Frame.encode_message(parts) }
          conn.write_wire_batch(wire_batch)
          wire_batch.clear
        end
      end


      def write_batch_framed(conn, batch)
        if batch.size == 1
          conn.write_message(batch.first)
        else
          conn.write_messages(batch)
        end
      end


      # Send pump variant for conflate mode: takes one message at a time,
      # so that a newer one can replace what still waits while it writes.
      #
      # @param conn [Protocol::ZMTP::Connection]
      # @param q [ConflateQueue]
      # @return [Async::Task]
      #
      def start_conn_send_pump_conflate(conn, q)
        @engine.spawn_conn_send_pump_task(conn) do
          while (parts = q.dequeue)
            @engine.sending_batch do
              conn.write_message(parts)
              conn.flush
              @engine.emit_verbose_msg_sent(conn, parts)
            end
          end
        end
      end

    end
  end
end
