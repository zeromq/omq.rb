# frozen_string_literal: true

module OMQ
  module Routing
    # RADIO socket routing: group-based fan-out to DISH peers.
    #
    # Like PUB, but with exact group matching and JOIN/LEAVE commands
    # instead of SUBSCRIBE/CANCEL. Each DISH gets its own bounded send
    # queue, so one that stops reading loses only its own messages.
    #
    # Messages are sent as two frames on the wire:
    #   group (MORE=1) + body (MORE=0)
    #
    class Radio
      include FanOut
      include ClosableQueues


      # The groups a DISH joined, asked like a {PrefixSet}.
      #
      class GroupSet < Set
        alias_method :match?, :include?
      end


      # Used for UDP peers, which can't tell us their groups: any group
      # is a match.
      #
      ANY_GROUPS = Object.new.tap { |o| o.define_singleton_method(:match?) { |_| true } }.freeze


      # @param engine [Engine]
      #
      def initialize(engine)
        @engine = engine
        @staged = Routing.build_queue(engine.options.send_hwm, :drop_newest) # until a udp:// peer's name is resolved
        init_fan_out(engine)
      end


      # RADIO is write-only.
      #
      def recv_queue
        raise "RADIO sockets cannot receive"
      end


      # No-op; RADIO has no recv queue to unblock.
      #
      def unblock_recv
      end


      # @param connection [Protocol::ZMTP::Connection]
      #
      def connection_added(connection)
        @connections << connection

        if connection.respond_to?(:read_frame)
          @subscriptions[connection] = GroupSet.new
          start_group_listener(connection)
        else
          @subscriptions[connection] = ANY_GROUPS
        end

        add_fan_out_send_connection(connection)
        send_staged
      end


      # @param connection [Protocol::ZMTP::Connection]
      #
      def connection_removed(connection)
        @connections.delete(connection)
        @subscriptions.delete(connection)
        remove_fan_out_send_connection(connection)
      end


      # Queues a message for every peer in its group. A udp:// peer
      # counts from {Engine#connect} on, like in libzmq, though its host
      # name may still be looked up.
      #
      # @param parts [Array<String>] [group, body]
      #
      def enqueue(parts)
        if @fan_out_targets.empty? && @engine.dials?("udp")
          @staged.enqueue(parts)
        else
          fan_out_enqueue(parts)
        end
      end


      # @return [Boolean] true when all send queues are empty
      #
      def send_queues_drained?
        @staged.empty? && super
      end


      private


      # Keeps the latest message of each group. A udp:// peer gets every
      # group, and the DISH may want only the one a newer message of
      # another group would replace.
      #
      def build_conflate_queue
        ConflateQueue.new(@engine.options.send_hwm.to_i, &:first)
      end


      def send_staged
        while (parts = @staged.dequeue(timeout: 0))
          fan_out_enqueue(parts)
        end
      end


      def start_group_listener(conn)
        @engine.spawn_conn_pump_task(conn, annotation: "group listener") do
          loop do
            frame = conn.read_frame
            next unless frame.command?

            cmd = Protocol::ZMTP::Codec::Command.from_body(frame.body)

            case cmd.name
            when "JOIN"
              on_subscribe(conn, cmd.data)
            when "LEAVE"
              on_cancel(conn, cmd.data)
            end
          end
        end
      end

    end
  end
end
