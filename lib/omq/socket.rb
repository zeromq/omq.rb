# frozen_string_literal: true

require "forwardable"

module OMQ
  # Socket base class.
  #
  class Socket
    extend Forwardable

    # A finalizer that closes +engine+ once its socket is garbage
    # collected while open. It must not reference the socket.
    #
    # @param engine [Engine]
    # @return [Proc]
    #
    def self.close_on_collect(engine)
      proc { engine.close_later }
    end


    # Creates a new socket and binds it to the given endpoint.
    #
    # @param endpoint [String]
    # @param opts [Hash] keyword arguments forwarded to {#initialize}
    # @return [Socket]
    #
    def self.bind(endpoint, **opts)
      new("@#{endpoint}", **opts)
    end


    # Creates a new socket and connects it to the given endpoint.
    #
    # @param endpoint [String]
    # @param opts [Hash] keyword arguments forwarded to {#initialize}
    # @return [Socket]
    #
    def self.connect(endpoint, **opts)
      new(">#{endpoint}", **opts)
    end


    # @return [Options]
    #
    attr_reader :options


    # @return [Engine] the socket's engine. Exposed for peer tooling
    #   (omq-cli, omq-ractor) that needs to reach into the
    #   socket's internals — not part of the stable user API.
    #
    attr_reader :engine


    # @return [URI::Generic, nil] what the last {#bind} or {#connect}
    #   returned, like libzmq's +ZMQ_LAST_ENDPOINT+: the port a bind to
    #   port 0 got, also for a socket made with +.bind+
    #
    attr_reader :last_endpoint


    # Delegate socket option accessors to @options.
    #
    def_delegators :@options,
      :send_hwm,              :send_hwm=,
      :recv_hwm,              :recv_hwm=,
      :linger,                :linger=,
      :identity,              :identity=,
      :recv_timeout,          :recv_timeout=,
      :send_timeout,          :send_timeout=,
      :read_timeout,          :read_timeout=,
      :write_timeout,         :write_timeout=,
      :router_mandatory,      :router_mandatory=,
      :router_mandatory?,
      :conflate,              :conflate=,
      :xpub_verbose,          :xpub_verbose=,
      :xpub_verboser,         :xpub_verboser=,
      :tcp_keepalive,         :tcp_keepalive=,
      :tcp_keepalive_idle,    :tcp_keepalive_idle=,
      :tcp_keepalive_interval, :tcp_keepalive_interval=,
      :tcp_keepalive_count,   :tcp_keepalive_count=,
      :reconnect_interval,    :reconnect_interval=,
      :heartbeat_interval,    :heartbeat_interval=,
      :heartbeat_ttl,         :heartbeat_ttl=,
      :heartbeat_timeout,     :heartbeat_timeout=,
      :max_message_size,      :max_message_size=,
      :max_message_parts,     :max_message_parts=,
      :max_peer_subscriptions, :max_peer_subscriptions=,
      :sndbuf,                :sndbuf=,
      :rcvbuf,                :rcvbuf=,
      :on_mute,               :on_mute=,
      :mechanism,             :mechanism=


    # @param endpoints [String, nil] optional endpoint with prefix convention
    #   (+@+ for bind, +>+ for connect, plain uses subclass default)
    #
    # @yieldparam [self] the socket, when a block is passed; the socket
    #   is {#close}d when the block returns (or raises).
    #
    # Use option accessors (e.g. +socket.linger = 0+) to configure
    # post-construction.
    #
    def initialize(endpoints = nil)
    end


    # Yields +self+ if a block was given, then closes. Called by every
    # subclass initializer so +OMQ::PUSH.new { |p| ... }+ behaves like
    # +File.open+: configure, use, auto-close.
    #
    def finalize_init
      return unless block_given?
      begin
        yield self
      ensure
        close
      end
    end


    # Binds to an endpoint.
    #
    # @param endpoint [String, URI::Generic]
    # @param parent [#async, nil] Async parent for the socket's task tree.
    #   Accepts any object that responds to +#async+ — +Async::Task+,
    #   +Async::Barrier+, +Async::Semaphore+. When given, every task
    #   spawned under this socket (connection supervisors, reconnect
    #   loops, heartbeat, monitor) is placed under +parent+, so callers
    #   can coordinate teardown with their own Async tree. Only the
    #   *first* bind/connect call captures the parent — subsequent
    #   calls ignore the kwarg.
    # @return [URI::Generic] resolved endpoint URI (with auto-selected port for "tcp://host:0")
    #
    def bind(endpoint, parent: nil, **opts)
      ensure_parent_task(parent: parent)
      @last_endpoint = Reactor.run { @engine.bind(endpoint.to_s, **opts) } # TODO: use timeout?
    end


    # Connects to an endpoint.
    #
    # @param endpoint [String, URI::Generic]
    # @param parent [#async, nil] see {#bind}.
    # @return [URI::Generic] parsed endpoint URI
    #
    def connect(endpoint, parent: nil, **opts)
      ensure_parent_task(parent: parent)
      @last_endpoint = Reactor.run { @engine.connect(endpoint.to_s, **opts) } # TODO: use timeout?
    end


    # Disconnects from an endpoint.
    #
    # @param endpoint [String, URI::Generic]
    # @return [void]
    #
    def disconnect(endpoint)
      Reactor.run { @engine.disconnect(endpoint.to_s) } # TODO: use timeout?
    end


    # Unbinds from an endpoint.
    #
    # @param endpoint [String, URI::Generic]
    # @return [void]
    #
    def unbind(endpoint)
      Reactor.run { @engine.unbind(endpoint.to_s) } # TODO: use timeout?
    end


    # @return [Async::Promise] resolves when first peer completes handshake
    def peer_connected
      @engine.peer_connected
    end


    # @return [Async::Promise] resolves when first subscriber joins (PUB/XPUB only)
    def subscriber_joined
      @engine.subscriber_joined
    end


    # @return [Async::Promise] resolves when all peers disconnect (after having had peers)
    def all_peers_gone
      @engine.all_peers_gone
    end


    # @return [Integer] current number of peer connections
    def connection_count
      @engine.connections.size
    end


    # Signals end-of-stream on the receive side. A subsequent
    # +#receive+ call that would otherwise block returns +nil+.
    #
    # @return [void]
    #
    def close_read
      @engine.dequeue_recv_sentinel
    end


    # Yields lifecycle events for this socket.
    #
    # Spawns a background fiber that reads from an internal event queue.
    # The block receives {MonitorEvent} instances until the socket is
    # closed or the returned task is stopped.
    #
    # The block runs in the socket's reactor: for a socket made outside
    # Async, on the shared IO thread that does the I/O of every such
    # socket in the process. A block that blocks without the fiber
    # scheduler, or computes for long, stalls them all. To handle events
    # on a thread of your own, push them onto a +Thread::Queue+ there.
    #
    # @yield [event] called for each lifecycle event
    # @yieldparam event [MonitorEvent]
    # @return [Async::Task] the monitor task (call +#stop+ to end early)
    #
    # @example
    #   task = socket.monitor do |event|
    #     case event
    #     in type: :connected, endpoint:
    #       puts "peer up: #{endpoint}"
    #     in type: :disconnected, endpoint:
    #       puts "peer down: #{endpoint}"
    #     end
    #   end
    #   # later:
    #   task.stop
    #
    def monitor(verbose: false, &block)
      unless Reactor.native_fiber_scheduler?
        raise NotImplementedError, "Socket#monitor requires native Fiber.scheduler"
      end

      ensure_parent_task

      queue                   = MonitorQueue.new
      @engine.monitor_queue   = queue
      @engine.verbose_monitor = verbose

      Reactor.run do
        @engine.parent_task.async(transient: true, annotation: "monitor") do
          while (event = queue.dequeue)
            block.call(event)
          end
        rescue Async::Stop
        ensure
          @engine.monitor_queue = nil
          queue.close
          block.call(MonitorEvent.new(type: :monitor_stopped))
        end
      end
    end


    # Disable auto-reconnect for connected endpoints.
    #
    # @param val [Boolean]
    # @return [void]
    #
    def reconnect_enabled=(val)
      @engine.reconnect_enabled = val
    end


    # Closes the socket and returns at once, like libzmq's zmq_close:
    # sends raise and receives return nil from now on. Messages still
    # queued go out in the background for up to +linger+ seconds
    # (forever by default), then every connection and task stops. The
    # reactor waits for that, but once it exits (the IO thread at
    # process exit, or the Async block that closed the socket) an
    # infinite linger lasts {Engine.exit_linger} more.
    #
    # A socket that is already closed returns at once. That includes
    # sockets the IO thread closed when it shut down at exit.
    #
    # @return [nil]
    #
    def close
      return if closed?

      Reactor.run { @engine.close } # TODO: use timeout?
      nil
    rescue SocketClosedError
      raise unless closed? # the IO thread stopped meanwhile

      nil
    end


    # @return [Boolean] true once the underlying engine is closed.
    def closed?
      @engine.closed?
    end


    # Immediate hard stop. Skips the linger drain, or cuts one after
    # {#close} short, and cascades teardown through the socket-level
    # Async::Barrier. Intended for crash-path cleanup or when the caller
    # already knows no pending sends matter.
    #
    # @return [nil]
    #
    def stop
      Reactor.run { @engine.stop } # TODO: use timeout?
      nil
    end


    # Raises for a socket that can't send, instead of +Object#send+
    # calling a method named after the message. {Writable#send}
    # overrides it. Call a method by name with +__send__+.
    #
    # @raise [NoMethodError]
    #
    def send(*)
      raise NoMethodError, "#{self.class} sockets can't send (call a method by name with #__send__)"
    end


    # Set socket to use unbounded pipes (HWM=0).
    #
    # @return [nil]
    #
    def set_unbounded
      @options.send_hwm = 0
      @options.recv_hwm = 0
      nil
    end


    # @return [String]
    #
    def inspect
      format("#<%s bound=%p>", self.class, @engine.listeners.keys)
    end


    # Connects or binds based on endpoint prefix convention. Called
    # from subclass initializers (including out-of-tree socket types).
    #
    # @param endpoints [String, nil]
    # @param default [Symbol] :connect or :bind
    #
    def attach_endpoints(endpoints, default:)
      return unless endpoints

      if endpoints.is_a?(Array)
        endpoints.each { |ep| attach_endpoints(ep, default: default) }
        return
      end

      case endpoints
      when /\A@(.+)\z/
        bind($1)
      when /\A>(.+)\z/
        connect($1)
      else
        __send__(default, endpoints)
      end
    end


    # Initializes engine and options for a socket type. Called from
    # subclass initializers (including out-of-tree socket types).
    #
    # @param socket_type [Symbol]
    #
    def init_engine(socket_type, send_hwm: nil, recv_hwm: nil,
                    send_timeout: nil, recv_timeout: nil, conflate: false,
                    on_mute: nil, backend: nil)
      @options = Options.new
      @options.send_hwm     = send_hwm     if send_hwm
      @options.recv_hwm     = recv_hwm     if recv_hwm
      @options.send_timeout = send_timeout if send_timeout
      @options.recv_timeout = recv_timeout if recv_timeout
      @options.conflate     = conflate
      @options.on_mute      = on_mute      if on_mute
      backend_name = backend ? backend.to_sym : default_backend
      if backend_name == :ruby && !Reactor.native_fiber_scheduler?
        raise NotImplementedError, "Ruby backend requires native Fiber.scheduler; use backend: :rust"
      end

      require_backend(backend_name) unless Backend.registered?(backend_name)

      engine_class = Backend.fetch(backend_name)
      raise ArgumentError, "unknown backend: #{backend}" unless engine_class

      @socket_type = socket_type
      @engine      = engine_class.new(socket_type, @options)

      if @engine.respond_to?(:close_later)
        ObjectSpace.define_finalizer(self, Socket.close_on_collect(@engine))
      end
    end


    private


    # Raises the IO::TimeoutError of a timed out +operation+, saying
    # which and after how long instead of "execution expired".
    #
    # @param operation [String] e.g. "receive"
    # @param timeout [Numeric]
    # @raise [IO::TimeoutError]
    #
    def raise_timed_out(operation, timeout)
      raise IO::TimeoutError, "#{@socket_type} #{operation} timed out after #{timeout} s", cause: nil
    end


    def default_backend
      return :ruby if Reactor.native_fiber_scheduler?
      return :rust if Backend.registered?(:rust)

      begin
        require_backend(:rust)
      rescue LoadError => error
        raise error if error.path && error.path != "omq/backend/rust"

        raise NotImplementedError,
              "Ruby backend requires native Fiber.scheduler; install omq-backend-rust or use backend: :rust"
      end

      :rust if Backend.registered?(:rust)
    end


    def require_backend(name)
      path = case name
             when :libzmq then "omq/backend/libzmq"
             when :rust then "omq/backend/rust"
             end
      return unless path

      require path
    end


    # Sets the engine's parent task before the first bind or connect.
    # Must be called OUTSIDE Reactor.run so that non-Async callers
    # get the IO thread's root task, not an ephemeral work task.
    #
    def ensure_parent_task(parent: nil)
      @engine.capture_parent_task(parent: parent)
    end

  end
end
