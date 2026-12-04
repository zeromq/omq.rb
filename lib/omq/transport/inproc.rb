# frozen_string_literal: true

require "async"
require "async/queue"
require_relative "inproc/pipe"

module OMQ
  module Transport
    # Ruby in-process transport (ruby:// scheme).
    #
    # Both peers are Ruby backend sockets in the same process. Messages
    # are transferred as Ruby arrays — no ZMTP framing, no byte
    # serialization. Parts are already frozen by Writable#send, so the
    # receiver sees the same immutable contract as ZMTP transports.
    #
    # inproc:// is treated as a compatibility alias by the Ruby backend
    # unless a backend or plugin registers a real inproc transport.
    #
    module Inproc
      Engine.transports["ruby"] = self


      # Socket types that exchange commands (SUBSCRIBE/CANCEL) over inproc.
      #
      COMMAND_TYPES = %i[PUB SUB XPUB XSUB RADIO DISH].freeze


      # Global registry of bound inproc endpoints.
      #
      @registry = {}
      @mutex    = Mutex.new
      @waiters  = Hash.new { |h, k| h[k] = [] }


      class << self
        # @return [Hash{String => Engine}] bound inproc endpoints
        #
        attr_reader :registry


        # Canonicalizes compatibility aliases so ruby:// and inproc://
        # share the same in-process endpoint namespace.
        #
        # @param endpoint [String]
        # @return [String]
        #
        def canonical_endpoint(endpoint)
          endpoint.sub(/\Ainproc:\/\//, "ruby://")
        end


        # Creates a bound inproc listener.
        #
        # @param endpoint [String] e.g. "ruby://my-endpoint"
        # @param engine [Engine] the owning engine
        # @return [Listener]
        # @raise [ArgumentError] if endpoint is already bound
        #
        def listener(endpoint, engine, **)
          endpoint = canonical_endpoint(endpoint)

          @mutex.synchronize do
            if @registry.key?(endpoint)
              raise ArgumentError, "endpoint already bound: #{endpoint}"
            end

            @registry[endpoint] = engine

            # Wake any pending connects
            @waiters[endpoint].each { |p| p.resolve(true) }
            @waiters.delete(endpoint)
          end
          Listener.new(endpoint)
        end


        # Creates an inproc dialer.
        #
        # @param endpoint [String] e.g. "ruby://my-endpoint"
        # @param engine [Engine] the connecting engine
        # @return [Dialer]
        #
        def dialer(endpoint, engine, **)
          Dialer.new(canonical_endpoint(endpoint), engine)
        end


        # Connects to a bound inproc endpoint.
        #
        # @param endpoint [String] e.g. "ruby://my-endpoint"
        # @param engine [Engine] the connecting engine
        # @param wait [Boolean] wait up to one reconnect interval for a bind
        # @return [void]
        # @raise [Errno::ECONNREFUSED] if nothing is bound. It is in
        #   {CONNECTION_FAILED}, so {Engine::Reconnect} retries.
        #
        def connect(endpoint, engine, wait: false, **)
          endpoint     = canonical_endpoint(endpoint)
          bound_engine = @mutex.synchronize { @registry[endpoint] }

          if bound_engine.nil? && wait
            bound_engine = await_bind(endpoint, engine)
          end

          raise Errno::ECONNREFUSED, endpoint unless bound_engine

          establish_link(engine, bound_engine, endpoint)
        end


        # Removes a bound endpoint from the registry.
        #
        # @param endpoint [String]
        # @return [void]
        #
        def unbind(endpoint)
          endpoint = canonical_endpoint(endpoint)
          @mutex.synchronize { @registry.delete(endpoint) }
        end


        # Resets the registry. Used in tests.
        #
        # @return [void]
        #
        def reset!
          @mutex.synchronize do
            @registry.clear
            @waiters.clear
          end
        end


        private


        # Wires up a client-server inproc pipe pair after validating
        # that the two socket types are compatible.
        #
        # @param client_engine [Engine] the connecting engine
        # @param server_engine [Engine] the bound engine
        # @param endpoint [String] the inproc endpoint name
        #
        def establish_link(client_engine, server_engine, endpoint)
          client_type = client_engine.socket_type
          server_type = server_engine.socket_type

          unless Protocol::ZMTP::VALID_PEERS[client_type]&.include?(server_type)
            raise Protocol::ZMTP::Error,
                  "incompatible socket types: #{client_type} cannot connect to #{server_type}"
          end

          needs_cmds = needs_commands?(client_type, server_type)
          client_pipe, server_pipe = make_pipe_pair client_engine, server_engine,
                                                    client_type, server_type, needs_cmds

          # A refused client closes its pipe; don't hand the server a dead peer.
          client_engine.connection_ready(client_pipe, endpoint: endpoint, dialed: true) or return

          # The server may run in another reactor, which only it may
          # spawn tasks in.
          server_engine.run_in_reactor do
            server_engine.connection_ready(server_pipe, endpoint: endpoint)
          end
        end


        # Decides whether a Pipe pair needs command queues.
        # Pipe's fast path skips queues entirely; command queues
        # are only needed for socket types that exchange ZMTP commands
        # (e.g. ROUTER/DEALER identity, PUB/SUB subscriptions).
        #
        # @return [Boolean]
        #
        def needs_commands?(client_type, server_type)
          COMMAND_TYPES.include?(client_type) || COMMAND_TYPES.include?(server_type)
        end


        # Builds a bidirectional {Pipe} pair for client + server.
        # When +needs_cmds+ is false the pipes have no command queues
        # (fast path — all traffic bypasses Async::Queue entirely).
        #
        # @return [Array(Pipe, Pipe)] client, server
        #
        def make_pipe_pair(ce, se, ct, st, needs_cmds)
          if needs_cmds
            a_to_b = Async::Queue.new
            b_to_a = Async::Queue.new
          end

          client = Pipe.new(send_queue: needs_cmds ? a_to_b : nil,
                            receive_queue: needs_cmds ? b_to_a : nil,
                            peer_identity: se.options.identity, peer_type: st.to_s)
          server = Pipe.new(send_queue: needs_cmds ? b_to_a : nil,
                            receive_queue: needs_cmds ? a_to_b : nil,
                            peer_identity: ce.options.identity, peer_type: ct.to_s)

          client.peer = server
          server.peer = client
          [client, server]
        end


        # Waits up to one reconnect interval for +endpoint+ to be bound.
        # Matches ZMQ 4.x: connect to unbound inproc succeeds silently,
        # and the caller retries in the background.
        #
        # @return [Engine, nil] the bound engine, or nil on timeout
        #
        def await_bind(endpoint, engine)
          ri      = engine.options.reconnect_interval
          timeout = ri.is_a?(Range) ? ri.begin : ri
          promise = Async::Promise.new

          @mutex.synchronize do
            @waiters[endpoint] << promise
          end

          if promise.wait?(timeout: timeout)
            @mutex.synchronize do
              @registry[endpoint]
            end
          else
            @mutex.synchronize do
              @waiters[endpoint].delete(promise)
            end

            nil
          end
        end
      end


      # An inproc dialer: stateful factory for outgoing connections.
      #
      # Created once per {Engine#connect}, stored in +@dialers[endpoint]+.
      # {Engine#connect} calls {#connect} synchronously with +wait: true+;
      # {Engine::Reconnect} calls it while nothing is bound, and again
      # after the bound peer goes away.
      #
      class Dialer
        # @return [String] the endpoint this dialer connects to
        #
        attr_reader :endpoint


        # @param endpoint [String] e.g. "ruby://my-endpoint"
        # @param engine [Engine]
        #
        def initialize(endpoint, engine)
          @endpoint = endpoint
          @engine   = engine
        end


        # Links to the bound endpoint.
        #
        # @param wait [Boolean] wait up to one reconnect interval for a bind
        # @return [void]
        # @raise [Errno::ECONNREFUSED] if nothing is bound
        #
        def connect(wait: false)
          Inproc.connect(@endpoint, @engine, wait: wait)
        end

      end


      # A bound inproc endpoint handle.
      #
      class Listener
        # @return [String] the bound endpoint
        #
        attr_reader :endpoint


        # @param endpoint [String]
        #
        def initialize(endpoint)
          @endpoint = endpoint
        end


        # Stops the listener by removing it from the registry.
        #
        # @return [void]
        #
        def stop
          Inproc.unbind(@endpoint)
        end
      end

    end
  end
end
