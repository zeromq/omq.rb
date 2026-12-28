# frozen_string_literal: true

module OMQ
  module Routing
    # Redials of a ROUTER whose connects lead to a peer that another
    # connection already reaches: two connects to one peer, or two ROUTERs
    # connected to each other. The newer connection takes the identity over
    # and the older one is dropped, so redialing that one at once would
    # replace the newer one in turn, and so on for ever.
    #
    # A replaced dial therefore waits until the connection that replaced
    # it ends. When both ends dial, their connections can cross, and each
    # end drops the one the other keeps. So connects that contested an
    # identity dial one after the other: the ROUTER with the smaller
    # identity goes first, and the wait between them doubles each time.
    #
    # Extends {IdentityRouting}. A connection that started after the dialed
    # one was lost doesn't hold up its redial if the two never contested the
    # identity: the peer may have moved, and another one may answer at the
    # old endpoint.
    #
    module ContestedDials
      # Seconds between contested dials, doubled up to {MAX_DOUBLINGS}
      # times. More than a handshake takes.
      STAGGER       = 0.05
      MAX_DOUBLINGS = 7


      # A connection that lasts this long ends the contest.
      SETTLED_AFTER = 30


      # Per dialed endpoint: when its connection was lost, and how often
      # it contested an identity since it last settled.
      Contest = Struct.new(:lost_at, :count)


      # Called before each redial of +endpoint+.
      #
      # @param endpoint [String]
      # @return [void]
      #
      def await_dial_turn(endpoint)
        route   = @dial_routes[endpoint] or return
        contest = @contests[endpoint] or return

        loop do
          @released.wait while replaced?(route, contest)
          delay = stagger(route, contest)
          sleep delay if delay > 0
          break unless replaced?(route, contest)
        end
      end


      private


      def init_contested_dials
        @contests = {} # endpoint => Contest
        @started  = {} # connection => when its transport connected
        @released = Async::Notification.new
      end


      def note_start(conn)
        @started[conn] = @engine.connection_started_at(conn)
      end


      # Counts a contest for +route+ and +holder+, the routes of a newer
      # and an older live connection, as far as this socket dialed them.
      #
      def contested(route, holder)
        [route, holder].each do |contender|
          next unless contender.endpoint

          (@contests[contender.endpoint] ||= Contest.new(nil, 0)).count += 1
        end
      end


      # Notes the loss of +conn+, and wakes the dials that wait for it.
      # Call before its route is detached.
      #
      def note_loss(conn)
        endpoint = @route_by_conn[conn]&.endpoint
        started  = @started.delete(conn)

        if endpoint
          contest         = (@contests[endpoint] ||= Contest.new(nil, 0))
          contest.lost_at = Async::Clock.now
          contest.count   = 0 if started && contest.lost_at - started > SETTLED_AFTER
        end

        @released.signal
      end


      def drop(route)
        super
        @contests.delete(route.endpoint)
      end


      # @return [Boolean] whether another connection reaches the peer that
      #   +route+ led to: it took over from this one, or was there before
      #   this one was lost
      #
      def replaced?(route, contest)
        conn    = @routes[route.id]&.conn or return false
        started = @started[conn]
        return false if conn.equal?(route.conn)

        contest.count > 0 || (started && contest.lost_at && started <= contest.lost_at)
      end


      # Seconds this dial waits so that contested ones don't cross. Both
      # sockets know both identities, so they agree on who goes first.
      #
      def stagger(route, contest)
        return 0 if contest.count.zero?

        rivals = @dial_routes.each_value.select { |dialed| dialed.id == route.id }
        rank   = rivals.index { |dialed| dialed.equal?(route) } || 0
        rank  += 0.5 if @engine.options.identity.b > route.id.b

        rank * STAGGER * 2**[contest.count - 1, MAX_DOUBLINGS].min
      end

    end
  end
end
