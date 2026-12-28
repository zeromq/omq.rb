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
    # and the older peer is dropped, like libzmq with
    # +ZMQ_ROUTER_HANDOVER+. So a peer that reconnects before its old
    # connection was found dead gets its identity back at once. A peer
    # with another CURVE key than the holder's is refused instead.
    #
    class Router
      include ClosableQueues
      include IdentityRouting
      include ContestedDials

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
        @engine.start_recv_pump(connection, @recv_queue) { |msg| [identity, *msg] }

        move_queued(older, route) if older && !older.equal?(route)

        if holder
          contested(route, older)
          hand_over(holder, identity)
        end
      end


      # @param connection [Protocol::ZMTP::Connection]
      #
      def connection_removed(connection)
        note_loss(connection)
        detach_route(connection)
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


      # Drops +connection+, whose identity a newer peer took. It would
      # keep delivering under an identity that routes to the newer one.
      # The newer peer is routed first, so a send never finds the
      # identity unroutable meanwhile.
      #
      def hand_over(connection, identity)
        error = PeerRefusedError.new("ROUTER identity #{identity.inspect} taken over by a newer peer")

        @engine.record_disconnect_reason(connection, error)
        @engine.connection_lost(connection)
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
