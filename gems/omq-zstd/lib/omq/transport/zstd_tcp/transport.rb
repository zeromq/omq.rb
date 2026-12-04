# frozen_string_literal: true

require "socket"
require "uri"
require "io/stream"

module OMQ
  module Transport
    module ZstdTcp
      SCHEME = "zstd+tcp"

      # Levels a connection adapts within by default, as omq.rs.
      DEFAULT_LEVEL_RANGE = (-7..4)

      # The level an adaptive connection starts at, and fan-out keeps: the
      # end of the range nearest it when the range leaves it out.
      START_LEVEL = -1

      # Levels zrip accepts: -8 runs as -7, and 0 as its default level.
      LEVELS = (-8..4)


      # WeakKeyMap keyed by Engine — the Codec for a socket lives as long
      # as the Engine (and therefore the socket) lives.  When the socket is
      # closed and the Engine is GC'd, the entry disappears automatically.
      #
      @codecs = ObjectSpace::WeakKeyMap.new


      class << self
        # Creates a bound zstd+tcp listener.
        #
        # @param endpoint [String] e.g. "zstd+tcp://127.0.0.1:5555"
        # @param engine [Engine]
        # @param level [Integer, Range, nil] a fixed level (-7..4), or a
        #   Range each connection adapts its level within. Nil adapts within
        #   -7..4. Fan-out sockets (PUB, XPUB, RADIO) compress a message once
        #   for all subscribers, so they keep a fixed level: -1, or the end
        #   of the range nearest it.
        # @param dict [String, nil] user-supplied dictionary bytes
        # @param auto_dict [true, Hash, nil] enable automatic dictionary
        #   training. Pass `true` for defaults or `{ capacity: N }`.
        # @return [Listener]
        # @raise [ArgumentError] on an unknown option or a level zrip lacks
        #
        def listener(endpoint, engine, level: nil, dict: nil, auto_dict: nil)
          codec = codec_for(engine, level: level, dict: dict, auto_dict: auto_dict)

          host, port = parse_endpoint(endpoint)
          host       = normalize_bind_host(host)
          servers    = ::Socket.tcp_server_sockets(host, port)

          if servers.empty?
            raise ::Socket::ResolutionError, "no addresses for #{host.inspect}"
          end

          actual_port  = servers.first.local_address.ip_port
          display_host = host || "*"
          host_part    = display_host.include?(":") ? "[#{display_host}]" : display_host
          resolved     = "#{SCHEME}://#{host_part}:#{actual_port}"

          Listener.new(resolved, servers, actual_port, engine, codec)
        end


        # Creates a zstd+tcp dialer for an endpoint.
        #
        # @param endpoint [String] e.g. "zstd+tcp://127.0.0.1:5555"
        # @param engine [Engine]
        # @param level [Integer, Range, nil] see {.listener}
        # @param dict [String, nil] user-supplied dictionary bytes
        # @param auto_dict [true, Hash, nil] enable automatic dictionary
        #   training. Pass `true` for defaults or `{ capacity: N }`.
        # @return [Dialer]
        # @raise [ArgumentError] on an unknown option or a level zrip lacks
        #
        def dialer(endpoint, engine, level: nil, dict: nil, auto_dict: nil)
          Dialer.new(endpoint, engine, codec_for(engine, level: level, dict: dict, auto_dict: auto_dict))
        end


        # Endpoints parse, check and normalize like tcp://: the port is
        # required, and a connect resolves its host when dialing.
        #
        # @param endpoint [String]
        # @raise [ArgumentError] without a port, or with a bad one
        #
        def validate_endpoint!(endpoint)
          TCP.validate_endpoint!(endpoint)
        end


        # @param endpoint [String]
        # @return [Array(String, Integer)]
        #
        def parse_endpoint(endpoint)
          TCP.parse_endpoint(endpoint)
        end


        def normalize_bind_host(host)
          TCP.normalize_bind_host(host)
        end


        def normalize_connect_host(host)
          TCP.normalize_connect_host(host)
        end


        def connect_timeout(options)
          ri = options.reconnect_interval
          return ri.end if ri.is_a?(Range) && ri.end&.finite?

          ri = ri.begin if ri.is_a?(Range) # endless: no cap
          [ri * 10, 30].min
        end


        # @param engine [Engine]
        # @return [Proc] whether the socket has messages queued to send
        def queued_probe(engine)
          routing = engine.routing
          return -> { false } unless routing.respond_to?(:send_queues_drained?)

          -> { !routing.send_queues_drained? }
        end


        private


        def validate_security!(engine)
          if engine.options.mechanism&.encrypted?
            raise ArgumentError, "compressed transports do not support encrypted mechanisms"
          end
        end


        # Returns the shared Codec for this engine (socket), creating one
        # on first call.  Stored in a WeakKeyMap keyed by engine — the
        # entry is automatically removed when the engine is GC'd.
        #
        # Inside a Ractor the module-level @codecs ivar is inaccessible,
        # so we fall back to creating a fresh Codec per call.  This is
        # fine: each Ractor worker owns a single socket with one endpoint,
        # so there is nothing to share.
        #
        # @param engine [Engine]
        # @param level [Integer]
        # @param dict [String, nil]
        # @return [Codec]
        #
        def validate_auto_dict!(auto_dict, dict)
          return unless auto_dict

          if dict
            raise ArgumentError, "cannot combine auto_dict: and dict:"
          end

          return if auto_dict == true

          unless auto_dict.is_a?(Hash)
            raise TypeError, "auto_dict: must be true or a Hash; got #{auto_dict.class}"
          end

          cap = auto_dict[:capacity]
          if cap && (cap < 1 || cap > Codec::MAX_DICT_SIZE)
            raise ArgumentError,
              "auto_dict capacity #{cap} out of range [1, #{Codec::MAX_DICT_SIZE}]"
          end
        end


        def normalize_auto_dict(auto_dict)
          return unless auto_dict
          return { capacity: Codec::DICT_CAPACITY }.freeze if auto_dict == true

          { capacity: auto_dict[:capacity] || Codec::DICT_CAPACITY }.freeze
        end


        # The socket's codec: the first bind or connect sets its options,
        # and each one checks them.
        def codec_for(engine, level:, dict:, auto_dict:)
          validate_security!(engine)
          validate_auto_dict!(auto_dict, dict)
          level_range(level)
          @codecs[engine] ||= build_codec(engine, level, dict, normalize_auto_dict(auto_dict))
        rescue Ractor::IsolationError
          build_codec(engine, level, dict, normalize_auto_dict(auto_dict))
        end


        def build_codec(engine, level, dict, auto_dict)
          range = level_range(level)
          start = range ? Zrip::AdaptiveLevel.new(range, start: START_LEVEL).level : level
          range = nil if fan_out?(engine.routing)
          Codec.new(level: start, level_range: range, dict: dict, auto_dict: auto_dict,
                    max_message_size: engine.options.max_message_size)
        end


        # PUB, XPUB and RADIO compress each message once for all peers.
        # RADIO is a draft type, loaded only by `require "omq/radio_dish"`.
        def fan_out?(routing)
          return true if routing.is_a?(Routing::FanOut)

          return false unless defined?(Routing::Radio)

          routing.is_a?(Routing::Radio)
        end


        # @return [Range, nil] the range to adapt within, nil for a fixed level
        # @raise [ArgumentError] on a level or range zrip lacks
        def level_range(level)
          case level
          when nil
            DEFAULT_LEVEL_RANGE
          when Range
            Zrip::AdaptiveLevel.new(level, start: START_LEVEL) # validates the range
            level
          when Integer
            raise ArgumentError, "level #{level} is outside #{LEVELS}" unless LEVELS.cover?(level)
            nil
          else
            raise ArgumentError, "level must be an Integer or a Range, got #{level.inspect}"
          end
        end
      end


      # A zstd+tcp dialer — stateful factory for outgoing connections.
      #
      # Holds the Codec (compression cache, training state, dict) and
      # wraps new connections with {ZstdConnection}.
      #
      class Dialer
        # @return [String] the endpoint this dialer connects to
        #
        attr_reader :endpoint


        # @param endpoint [String]
        # @param engine [Engine]
        # @param codec [Codec]
        #
        def initialize(endpoint, engine, codec)
          @endpoint = endpoint
          @engine   = engine
          @codec    = codec
        end


        # Establishes a TCP connection to the endpoint.
        #
        # @return [void]
        #
        def connect
          host, port = ZstdTcp.parse_endpoint(@endpoint)
          host       = ZstdTcp.normalize_connect_host(host)
          sock       = ::Socket.tcp host, port, connect_timeout: ZstdTcp.connect_timeout(@engine.options)

          TCP.reject_self_connect! sock
          TCP.apply_buffer_sizes sock, @engine.options

          @engine.handle_connected IO::Stream::Buffered.wrap(sock), endpoint: @endpoint
        rescue
          sock&.close
          raise
        end


        # Wraps a raw ZMTP connection with Zstd compression.
        #
        # @param conn [Protocol::ZMTP::Connection]
        # @return [ZstdConnection]
        #
        def wrap_connection(conn)
          ZstdConnection.new(conn, @codec, adaptive: true, send_hwm: @engine.options.send_hwm,
                                             queued: ZstdTcp.queued_probe(@engine))
        end

      end


      # A bound zstd+tcp listener.
      #
      class Listener
        # @return [String] resolved endpoint with actual port
        #
        attr_reader :endpoint


        # @return [Integer] bound port
        #
        attr_reader :port


        # @param endpoint [String] resolved endpoint URI
        # @param servers [Array<Socket>]
        # @param port [Integer] bound port number
        # @param engine [Engine]
        # @param codec [Codec]
        #
        def initialize(endpoint, servers, port, engine, codec)
          @endpoint = endpoint
          @servers  = servers
          @port     = port
          @engine   = engine
          @codec    = codec
          @tasks    = []
        end


        # Wraps a raw ZMTP connection with Zstd compression.
        #
        # @param conn [Protocol::ZMTP::Connection]
        # @return [ZstdConnection]
        #
        def wrap_connection(conn)
          ZstdConnection.new(conn, @codec, adaptive: true, send_hwm: @engine.options.send_hwm,
                                             queued: ZstdTcp.queued_probe(@engine))
        end


        # Spawns accept loop tasks under +parent_task+.
        #
        # @param parent_task [Async::Task]
        # @yieldparam io [IO::Stream::Buffered]
        #
        def start_accept_loops(parent_task, &on_accepted)
          @tasks = @servers.map do |server|
            parent_task.async(transient: true, annotation: "zstd+tcp accept #{@endpoint}") do
              loop do
                client, _addr = server.accept

                Async::Task.current.defer_stop do
                  TCP.apply_buffer_sizes(client, @engine.options)

                  stream = IO::Stream::Buffered.wrap(client)

                  on_accepted.call stream
                end
              rescue *AcceptLoop::RECOVERABLE_ERRORS => error
                client&.close rescue nil
                AcceptLoop.recover(error, @engine, @endpoint)
              end
            rescue Async::Stop
            rescue IOError
            ensure
              server.close rescue nil
            end
          end
        end


        # Stops the listener and closes all server sockets.
        #
        # @return [void]
        #
        def stop
          @tasks.each(&:stop)
          @servers.each { |s| s.close rescue nil }
        end

      end

    end
  end
end
