# frozen_string_literal: true

require "securerandom"
require "socket"

module OMQ
  module Routing
    # ROUTER socket routing: identity-based routing.
    #
    # Prepends peer identity frame on receive. Uses first frame as
    # routing identity on send. A dialed peer keeps its identity and
    # queue across reconnects ({IdentityRouting}).
    #
    # A peer asking for an identity another peer holds takes it over,
    # and the older connection is read to its end and dropped, like
    # libzmq with +ZMQ_ROUTER_HANDOVER+, which doesn't read on. So a peer
    # that reconnects before its old connection was found dead gets its
    # identity back at once ({Handover}). A peer with another CURVE key
    # than the holder's is refused instead.
    #
    class Router
      include ClosableQueues
      include IdentityRouting
      include ContestedDials

      # Connects of two ROUTERs to each other are ready within this many
      # seconds.
      RIVALRY = 2


      # @return [Async::LimitedQueue]
      #
      attr_reader :recv_queue


      # @param engine [Engine]
      #
      def initialize(engine)
        @engine          = engine
        @recv_queue      = Routing.build_queue(engine.options.recv_hwm, :block)
        @next_routing_id = SecureRandom.random_number(1 << 32)
        init_identity_routing(engine)
        init_contested_dials
        @handover = Handover.new(engine, @recv_queue)
      end


      # Dequeues the next received message. Blocks until one is available.
      #
      # @return [Array<String>, nil]
      #
      def dequeue_recv
        @recv_queue.dequeue
      end


      # Wakes a blocked {#dequeue_recv} with a nil sentinel.
      #
      # @return [void]
      #
      def unblock_recv
        @recv_queue.enqueue(nil)
      end


      # @param connection [Protocol::ZMTP::Connection]
      # @raise [PeerRefusedError] if a peer with another CURVE key holds
      #   the identity this one asks for
      #
      def connection_added(connection)
        peer_id = requested_identity(connection)
        older   = peer_id && route_to(peer_id)
        holder  = older&.conn

        if holder && public_key(holder) != public_key(connection)
          raise PeerRefusedError, "ROUTER identity #{peer_id.inspect} is held by a peer with another key"
        end

        note_start(connection)
        route    = attach_route(connection, peer_id)
        identity = route.id
        rivals   = holder && rivals?(holder, connection)

        move_queued(older, route) if older && !older.equal?(route)

        # Before the holder goes: that yields, and yet another connection
        # may replace this one meanwhile.
        @handover.receive_from(connection, identity)

        if holder
          contested(route, older)
          hand_over(older, holder, now: rivals)
        end
      end


      # @param connection [Protocol::ZMTP::Connection]
      #
      def connection_removed(connection)
        note_loss(connection)
        detach_route(connection)
        @handover.connection_removed(connection)
      end


      # Enqueues a message for sending. The first frame is the routing identity.
      #
      # Like libzmq, a ROUTER without +router_mandatory+ drops a message
      # whose peer is unknown or at HWM. With +router_mandatory+ it
      # raises for an unknown peer and blocks at HWM. A dialed peer that
      # is down is still known: its sends queue up.
      #
      # @param parts [Array<String>]
      #
      def enqueue(parts)
        identity  = parts.first
        mandatory = @engine.options.router_mandatory?
        route     = route_to(identity)

        unless route
          raise UnroutableError, "no route to identity #{identity.inspect}" if mandatory
          return
        end

        queue = route.queue
        return if !mandatory && queue.is_a?(Async::LimitedQueue) && queue.limited?

        Routing.enqueue_to_peer(queue, parts[1..])
      end


      private


      # The identity the peer set, unless empty or zero-prefixed (those
      # are reserved for generated ids).
      #
      def requested_identity(connection)
        identity = connection.peer_identity
        identity if identity && !identity.empty? && !identity.getbyte(0).zero?
      end


      # Moves the messages that wait for a peer to its newer connection,
      # as far as its queue has room.
      #
      def move_queued(older, newer)
        while Routing.room?(newer.queue) && (parts = older.queue.dequeue(timeout: 0))
          newer.queue.enqueue(parts)
        end
      end


      # The peer's CURVE key, nil without CURVE.
      #
      def public_key(connection)
        connection.peer_public_key if connection.respond_to?(:peer_public_key)
      end


      # Lets go of the connection of +older+, whose identity a newer peer
      # took. The newer peer is routed first, so a send never finds the
      # identity unroutable meanwhile.
      #
      # @param older [IdentityRouting::Route]
      # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
      # @param now [Boolean] drop it without reading it to its end
      #
      def hand_over(older, conn, now:)
        error = PeerRefusedError.new("ROUTER identity #{older.id.inspect} taken over by a newer peer")

        if now
          @engine.record_disconnect_reason(conn, error)
          @engine.connection_lost(conn)
        else
          @handover.read_to_end(conn, error)
          older.queue.close unless older.endpoint # kept for the redial
        end
      end


      # Whether two connections come from two ROUTERs that connected to
      # each other at once. The other one may keep the connection that
      # this one gives up. If each read on, neither would end while both
      # send.
      #
      def rivals?(holder, newer)
        !@engine.dialed_endpoint(holder) != !@engine.dialed_endpoint(newer) &&
          Async::Clock.now - @started[holder] < RIVALRY
      end


      # Routing id for a peer without a usable identity: a zero byte and
      # a 32-bit counter, as in libzmq. Peers can't claim identities
      # starting with a zero byte, so these never collide with theirs.
      #
      def generate_routing_id
        @next_routing_id = (@next_routing_id + 1) & 0xFFFF_FFFF
        [0, @next_routing_id].pack("CN")
      end

    end
  end
end
