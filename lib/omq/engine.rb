# frozen_string_literal: true

require "async"
require "uri"
require_relative "engine/recv_pump"
require_relative "engine/heartbeat"
require_relative "engine/reconnect"
require_relative "engine/connection_lifecycle"
require_relative "engine/socket_lifecycle"
require_relative "engine/maintenance"
require_relative "engine/endpoints"
require_relative "engine/monitoring"
require_relative "engine/pump_tasks"

module OMQ
  # Per-socket orchestrator.
  #
  # Manages connections, transports, and the routing strategy for one
  # OMQ::Socket instance. Each socket type creates one Engine.
  #
  class Engine
    include Endpoints
    include Monitoring
    include PumpTasks


    # Seconds a connection closing without a linger limit waits for its
    # peer to read what we sent, as in omq.rs.
    PEER_CLOSE_TIMEOUT = 10


    # How often an infinite linger checks whether its reactor exits.
    LINGER_EXIT_CHECK = 0.1


    # Scheme → transport module registry.
    # Plugins add entries via +Engine.transports["scheme"] = MyTransport+.
    #
    @transports  = {}
    @exit_linger = 5


    class << self
      # @return [Hash{String => Module}] registered transports
      attr_reader :transports


      # @return [Numeric] seconds an infinite linger lasts once the
      #   reactor exits: the IO thread at process exit, or the Async
      #   block that closed the socket. A finite linger is honored in
      #   full. Default 5.
      attr_accessor :exit_linger


      # The URI {#bind} and {#connect} return for +endpoint+. A transport
      # with +.endpoint_uri+ builds it: IPC keeps the @ of abstract names.
      # The native backends use it for the endpoints they resolve.
      #
      # @param endpoint [String]
      # @return [URI::Generic]
      #
      def endpoint_uri(endpoint)
        transport = @transports[endpoint[/\A[^:]+/]]
        return transport.endpoint_uri(endpoint) if transport.respond_to?(:endpoint_uri)

        URI.parse(endpoint)
      end
    end


    # @return [Symbol] socket type (e.g. :REQ, :PAIR)
    #
    attr_reader :socket_type


    # @return [Options] socket options
    #
    attr_reader :options


    # @return [Hash{String => Listener}] active listeners keyed by resolved endpoint
    #
    attr_reader :listeners


    # @return [Hash{Connection => ConnectionLifecycle}] active connections
    #
    attr_reader :connections


    # @return [Async::Task, nil] the task draining the send queues
    #   after {#close}, while the socket lingers
    #
    attr_reader :linger_task


    # Optional proc that wraps new connections (e.g. for serialization).
    # Called with the raw connection; must return the (possibly wrapped) connection.
    #
    attr_accessor :connection_wrapper


    # @return [SocketLifecycle] socket-level state + signaling
    #
    attr_reader :lifecycle


    # @return [Numeric, nil] seconds a gracefully closing connection waits
    #   for its peer's EOF, set once {#close} has drained the send queues
    #
    attr_reader :linger_close_timeout


    # @!attribute [w] monitor_queue
    #   @param value [MonitorQueue, nil] queue for monitor events
    #
    attr_writer :monitor_queue


    # @return [Boolean] when true, every monitor event is also printed
    #   to stderr for debugging. Set via {Socket#monitor}.
    attr_accessor :verbose_monitor


    # @return [Routing] routing strategy (created lazily on first access)
    #
    def routing
      @routing ||= Routing.for(@socket_type).new(self)
    end


    # @param socket_type [Symbol] e.g. :REQ, :REP, :PAIR
    # @param options [Options]
    #
    def initialize(socket_type, options)
      @socket_type     = socket_type
      @options         = options
      @routing         = nil
      @connections     = {} # connection => ConnectionLifecycle
      @dialers         = {} # endpoint => Dialer (reconnect intent + connect logic)
      @dialer_barriers = {} # endpoint => Async::Barrier (its reconnect + connection tasks)
      @listeners       = {} # endpoint => Listener
      @bind_aliases    = {} # endpoint as passed to #bind => listener endpoint
      @lifecycle       = SocketLifecycle.new
      @fatal_error     = nil
      @monitor_queue   = nil
      @verbose_monitor = false
      @drain_signal    = nil # set while #close waits for send queues
      @batches_sending = 0   # batches pumps took off a queue and haven't flushed

      @linger_close_timeout = nil
    end


    # @return [Async::Promise] resolves with the first peer that connects
    #
    def peer_connected
      @lifecycle.peer_connected
    end


    # @return [Async::Promise] resolves once every peer is gone
    #
    def all_peers_gone
      @lifecycle.all_peers_gone
    end


    # @return [Async::Task, nil] the task the socket's tasks run under
    #
    def parent_task
      @lifecycle.parent_task
    end


    # @return [Async::Barrier, nil] the socket-level barrier
    #
    def barrier
      @lifecycle.barrier
    end


    # @return [Boolean] true once {#close} or {#stop} started, also while
    #   the socket lingers
    #
    def closed?
      !@lifecycle.alive?
    end


    # @return [Boolean] true once the socket is torn down, after any
    #   linger
    #
    def torn_down?
      @lifecycle.closed?
    end


    # @return [Boolean] true if the socket runs on the shared IO thread
    #
    def on_io_thread?
      @lifecycle.on_io_thread
    end


    # Enables or disables auto-reconnect for dropped connections.
    # Delegated to {SocketLifecycle}. Close paths flip this to +false+
    # so a lost connection doesn't schedule a new retry after linger.
    #
    # @param value [Boolean]
    #
    def reconnect_enabled=(value)
      @lifecycle.reconnect_enabled = value
    end


    # Delegated to the routing strategy. Forwards the PUB/XPUB/SUB/XSUB
    # subscription surface so callers don't have to chain through
    # `engine.routing`.
    #
    def subscriber_joined
      routing.subscriber_joined
    end


    # Subscribes to a topic prefix on SUB/XSUB sockets. Delegates to the
    # routing strategy so callers don't have to chain through
    # `engine.routing`.
    #
    # @param prefix [String]
    #
    def subscribe(prefix)
      routing.subscribe(prefix)
    end


    # Unsubscribes from a topic prefix on SUB/XSUB sockets. Delegates to
    # the routing strategy so callers don't have to chain through
    # `engine.routing`.
    #
    # @param prefix [String]
    #
    def unsubscribe(prefix)
      routing.unsubscribe(prefix)
    end


    # Records the disconnect reason on the {ConnectionLifecycle} for
    # +conn+, if any. Called by the recv pump rescue so the upcoming
    # `:disconnected` monitor event carries an error reason, without
    # exposing the internal connection map.
    #
    def record_disconnect_reason(conn, error)
      @connections[conn]&.record_disconnect_reason(error)
    end


    # Binds to an endpoint.
    #
    # @param endpoint [String] e.g. "tcp://127.0.0.1:5555", "ruby://foo"
    # @return [URI::Generic] resolved endpoint URI (with auto-selected port for "tcp://host:0")
    # @raise [ArgumentError] on unsupported transport
    #
    def bind(endpoint, parent: nil, **opts)
      OMQ.freeze_for_ractors!
      capture_parent_task(parent: parent)
      endpoint, transport = resolve_endpoint(endpoint)
      listener            = transport.listener(endpoint, self, **opts)

      start_accept_loops(listener)

      @listeners[listener.endpoint] = listener
      remember_bind_alias(endpoint, listener.endpoint)
      emit_monitor_event(:listening, endpoint: listener.endpoint)
      Engine.endpoint_uri(listener.endpoint)
    rescue => error
      emit_monitor_event(:bind_failed, endpoint: endpoint, detail: { error: error })
      raise
    end


    # Connects to an endpoint.
    #
    # @param endpoint [String]
    # @return [URI::Generic] parsed endpoint URI
    #
    def connect(endpoint, parent: nil, **opts)
      OMQ.freeze_for_ractors!
      capture_parent_task(parent: parent)
      endpoint, transport = resolve_endpoint(endpoint)
      validate_endpoint!(endpoint, transport)

      dialer             = transport.dialer(endpoint, self, **opts)
      @dialers[endpoint] = dialer

      if endpoint.start_with?("ruby://")
        connect_inproc(endpoint, dialer)
      else
        emit_monitor_event(:connect_delayed, endpoint: endpoint)
        schedule_reconnect(endpoint, delay: 0)
      end

      Engine.endpoint_uri(endpoint)
    end


    # Disconnects from an endpoint. Stops its reconnect loop and any
    # handshake in progress, then closes its connections.
    #
    # @param endpoint [String]
    # @return [void]
    #
    def disconnect(endpoint)
      endpoint = canonical_endpoint(endpoint)
      @dialers.delete(endpoint)
      @dialer_barriers.delete(endpoint)&.stop
      close_connections_at(endpoint)
      drop_route(endpoint)
    end


    # Unbinds from an endpoint. Stops the listener and closes all
    # connections that were accepted on it. Accepts the resolved
    # endpoint (as returned by {#bind}) or the string passed to
    # {#bind}, e.g. +tcp://localhost:5555+.
    #
    # @param endpoint [String]
    # @return [void]
    #
    def unbind(endpoint)
      endpoint = canonical_endpoint(endpoint)
      endpoint = @bind_aliases.fetch(endpoint, endpoint)
      listener = @listeners.delete(endpoint) or return

      @bind_aliases.delete_if { |_, bound| bound == endpoint }
      listener.stop
      close_connections_at(endpoint)
    end


    # Called by a transport when an incoming connection is accepted.
    #
    # @param io [#read, #write, #close]
    # @param endpoint [String, nil] the endpoint this was accepted on
    # @return [void]
    #
    def handle_accepted(io, endpoint: nil)
      emit_monitor_event(:accepted, endpoint: endpoint)
      spawn_connection(io, as_server: true, endpoint: endpoint)
    end


    # Called by a transport when an outgoing connection is established.
    #
    # @param io [#read, #write, #close]
    # @return [void]
    #
    def handle_connected(io, endpoint: nil)
      barrier = @dialer_barriers[endpoint]

      # Disconnected (or closed) while the dial was in flight.
      unless barrier && @dialers.key?(endpoint)
        io.close rescue nil
        return
      end

      emit_monitor_event(:connected, endpoint: endpoint)
      spawn_connection(io, as_server: false, endpoint: endpoint, parent: barrier)
    end


    # Called by inproc transport with a pre-validated Pipe.
    # Skips ZMTP handshake — just registers with routing strategy.
    #
    # @param pipe [Transport::Inproc::Pipe]
    # @return [Boolean] false if the routing strategy refused the peer
    #
    def connection_ready(pipe, endpoint: nil, dialed: false)
      ConnectionLifecycle.new(self, endpoint: endpoint, dialed: dialed).ready_direct!(pipe)
    end


    # Waits while the routing strategy doesn't want +endpoint+ redialed
    # (ROUTER, when another connection to the same peer replaced it).
    #
    # @param endpoint [String]
    # @return [void]
    #
    def await_dial_turn(endpoint)
      @routing.await_dial_turn(endpoint) if @routing.respond_to?(:await_dial_turn)
    end


    # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
    # @return [String, nil] the endpoint this socket dialed to get +conn+,
    #   nil for an accepted connection
    #
    def dialed_endpoint(conn)
      lifecycle = @connections[conn]
      lifecycle.endpoint if lifecycle&.dialed?
    end


    # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
    # @return [Float, nil] monotonic time the transport connected
    #
    def connection_started_at(conn)
      @connections[conn]&.started_at
    end


    # Ends +conn+ once the block returns, or once its input ends.
    #
    # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
    # @param reason [Exception] for the :disconnected monitor event
    # @return [void]
    #
    def read_to_end(conn, reason, &block)
      @connections[conn]&.read_to_end(reason, &block)
    end


    # @param endpoint [String, nil]
    # @return [Boolean] true if a lost connection to +endpoint+ gets
    #   redialed
    #
    def redials?(endpoint)
      return false unless endpoint && @dialers.key?(endpoint)

      !@lifecycle.closed? && @lifecycle.reconnect_enabled && !@lifecycle.parent_finished?
    end


    # @param scheme [String] e.g. "udp"
    # @return [Boolean] true if this socket connects to an endpoint of
    #   that transport
    #
    def dials?(scheme)
      @dialers.each_key.any? { |endpoint| endpoint.start_with?("#{scheme}://") }
    end


    # Drops the send queue a routing strategy keeps for a dialed
    # endpoint between connections (ROUTER, SERVER, PEER).
    #
    # @param endpoint [String, nil]
    # @return [void]
    #
    def drop_route(endpoint)
      @routing.drop_route(endpoint) if endpoint && @routing.respond_to?(:drop_route)
      wake_drain
    end


    # Wakes {#drain_send_queues} to check the send queues again. Send
    # pumps call it after each batch, teardown when a queue goes away.
    # A no-op unless {#close} is waiting.
    #
    # @return [void]
    #
    def wake_drain
      @drain_signal&.signal
    end


    # Runs a send pump's write of a batch it took off a queue. Until the
    # block returns, {#drain_send_queues} counts the batch as unsent, so
    # #close doesn't tear the connection down under the write. Taking
    # the batch made room in the queue, so it wakes {#wait_writable}.
    #
    # @yield the write and flush
    # @return [Object] the block's value
    #
    def sending_batch
      @batches_sending += 1
      wake_writers
      yield
    ensure
      @batches_sending -= 1
      wake_drain
    end


    # Dequeues the next received message. Blocks until available.
    #
    # @return [Array<String>, nil] message parts, or nil once the socket
    #   is closed (like +Thread::Queue#pop+ on a closed queue)
    # @raise if a background pump task crashed
    #
    def dequeue_recv
      raise @fatal_error if @fatal_error
      return @requeued.shift if @requeued && !@requeued.empty?
      return unless @lifecycle.alive?

      msg = routing.dequeue_recv
      raise @fatal_error if msg.nil? && @fatal_error

      msg
    end


    # Hands back a message whose cross-thread receiver gave up after it
    # was dequeued (see {Reactor.run}). The next {#dequeue_recv} returns it.
    #
    # @param msg [Array<String>]
    #
    def requeue_recv(msg)
      (@requeued ||= []) << msg
    end


    # Waits until a message can be received, and keeps it for the next
    # {#dequeue_recv}. Also returns once the socket is closed. A REP that
    # owes a reply has no message until it sent that, and a REQ none until
    # it sent a request.
    #
    # @return [true]
    #
    def wait_readable
      return true if @requeued && !@requeued.empty?

      if routing.respond_to?(:wait_recv)
        routing.wait_recv
        raise @fatal_error if @fatal_error
        return true
      end

      msg = dequeue_recv
      requeue_recv(msg) if msg
      true
    end


    # Waits until a send wouldn't block on a full send queue. Also
    # returns once the socket is closed, as a send then raises at once.
    # The waiter may run in another reactor, so it waits on a promise,
    # which it takes before it checks for room: a pump that frees room
    # after the check resolves it.
    #
    # @return [true]
    #
    def wait_writable
      loop do
        signal = (@room_signal ||= Async::Promise.new)
        return true unless @lifecycle.alive?
        return true if send_room?

        signal.wait
      end
    end


    # Pushes a nil sentinel into the recv queue, unblocking a
    # pending {#dequeue_recv} with a nil return value.
    #
    def dequeue_recv_sentinel
      routing.unblock_recv
    end


    # Enqueues a message for sending. Blocks at HWM.
    #
    # @param parts [Array<String>]
    # @return [void]
    # @raise if a background pump task crashed
    # @raise [SocketClosedError] if the socket is closing or closed,
    #   including while blocked at HWM
    #
    def enqueue_send(parts)
      raise @fatal_error if @fatal_error
      raise_if_closed!

      routing.enqueue(parts)
    rescue Async::Queue::ClosedError, ClosedQueueError
      raise SocketClosedError, "#{@socket_type} socket closed while sending"
    end


    # Starts a recv pump for a connection, or wires the inproc fast path.
    #
    # @param conn [Protocol::ZMTP::Connection, Transport::Inproc::Pipe]
    # @param recv_queue [Async::LimitedQueue]
    # @yield [msg] optional per-message transform
    # @return [Async::Task, nil]
    #
    def start_recv_pump(conn, recv_queue, &transform)
      # Spawn on the connection's lifecycle barrier so the recv pump is
      # torn down together with the rest of its sibling per-connection
      # pumps when the connection is lost.
      parent = @connections[conn]&.barrier || @lifecycle.barrier

      RecvPump.start(parent, conn, recv_queue, self, transform)
    end


    # Called when a connection is lost.
    #
    # @param connection [Protocol::ZMTP::Connection]
    # @return [void]
    #
    def connection_lost(connection)
      @connections[connection]&.lost!
    end


    # Resolves `all_peers_gone` if we had peers and now have none.
    # Called by ConnectionLifecycle during teardown.
    #
    def maybe_resolve_all_peers_gone
      @lifecycle.maybe_resolve_all_peers_gone(@connections)
    end


    # Schedules a reconnect for +endpoint+ if auto-reconnect is enabled
    # and the endpoint is still dialed.
    #
    def maybe_reconnect(endpoint)
      return unless redials?(endpoint)

      Reconnect.schedule(@dialers[endpoint], @options, dialer_barrier(endpoint), self)
    end


    # Closes the socket: sends raise and receives return nil from now
    # on. Queued messages still go out for up to +linger+ seconds, like
    # libzmq's zmq_close: a {#linger_task} drains them in the
    # background, so this returns at once, then cascades teardown
    # through the socket-level {SocketLifecycle#barrier}. With nothing
    # queued, or no linger, teardown happens before this returns.
    #
    # @return [void]
    #
    def close
      return close_unopened if @lifecycle.state == :new
      return unless @lifecycle.open?

      @lifecycle.start_closing!
      stop_listeners unless @connections.empty?

      if lingers? && !send_queues_drained?
        @linger_task = spawn_linger_task
        wake_receivers
      else
        @linger_close_timeout = remaining_linger(nil) if lingers?
        finish_close
      end
    end


    # Closes the socket in its own reactor without waiting, as {#close}
    # would: for a socket garbage collected while open. Takes no lock,
    # so a finalizer can call it from any thread. A socket made with an
    # explicit +parent:+ is left to that parent.
    #
    # @return [void]
    #
    def close_later
      return unless @lifecycle.open?

      post { close }
    end


    # Marks a socket the IO thread ran before a fork as dead in the
    # child: its tasks and connections belong to the parent's reactor,
    # which the child doesn't have. Touches none of them, since shutting
    # a connection down would cut the parent's too. Sends and receives
    # raise {SocketDeadError}, and {#close} does nothing.
    #
    # @param parent [Integer] the parent's pid
    #
    def forked!(parent)
      @fatal_error = SocketDeadError.new("#{@socket_type} socket was made before fork, in process #{parent}; make sockets after fork")
      @lifecycle.force_close! unless @lifecycle.closed?
    end


    # Runs +block+ in the socket's reactor: at once if that is the
    # current thread's, else without waiting, in a task of its own.
    # Lets a peer in another reactor, like an inproc one, hand this
    # socket a connection.
    #
    # @raise [ThreadError] if the socket runs under an explicit
    #   +parent:+ in another thread, which can't take work
    #
    def run_in_reactor(&block)
      return yield if Thread.current == @lifecycle.reactor_thread
      return if post(&block)

      raise ThreadError, "#{@socket_type} socket made with parent: in another thread can't be reached from here"
    end


    # Hands +block+ to the socket's reactor without waiting.
    #
    # @return [Boolean] false if there is no way in
    #
    def post(&block)
      if @lifecycle.on_io_thread
        Reactor.post(&block)
        true
      else
        @lifecycle.post(&block)
      end
    end


    # Immediate hard stop: skips the linger drain, or cuts one short,
    # and cascades teardown through the socket-level barrier. Intended
    # for crash-path cleanup where {#close}'s drain is either unsafe or
    # undesired.
    #
    # @return [void]
    #
    def stop
      return if @lifecycle.closed?

      @lifecycle.force_close!
      @linger_close_timeout = nil

      tear_down
      stop_linger_task
    end


    # Captures the socket's task tree root and starts the socket-level
    # maintenance task. If +parent+ is given, it is used as the parent
    # for every task spawned under this socket (connection supervisors,
    # reconnect loops, maintenance, monitor). Otherwise the current
    # Async task (or the shared Reactor root, for non-Async callers)
    # is captured automatically.
    #
    # Idempotent: first call wins. Subsequent calls (including from
    # later bind/connect invocations) with a different +parent+ are
    # silently ignored.
    #
    # @param parent [#async, nil] optional Async parent
    #
    def capture_parent_task(parent: nil)
      raise_if_closed!

      task = @lifecycle.capture_parent_task(
        parent:,
        annotation:      "#{@socket_type} socket",
        on_reactor_stop: method(:stop),
      )

      return unless task

      Reactor.register(self) if @lifecycle.on_io_thread
      Maintenance.start(@lifecycle.barrier, @options.mechanism)
    end


    private


    # Spawns a per-connection task on the socket-level barrier that runs
    # the handshake and then blocks on +done+ until the connection is
    # torn down. The +ensure+ path runs {ConnectionLifecycle#close!} so
    # side effects (routing removal, monitor event, reconnect) always
    # fire exactly once, regardless of how the task unwinds.
    #
    # @param io [#read, #write, #close] accepted or dialed socket
    # @param as_server [Boolean] true for accepted connections
    # @param endpoint [String, nil] the endpoint URI, for monitor events
    # @param parent [Async::Barrier, nil] owner of the connection task:
    #   the dialer's barrier for dialed connections, so {#disconnect}
    #   also stops a handshake in progress
    #
    def spawn_connection(io, as_server:, endpoint: nil, parent: @lifecycle.barrier)
      parent&.async(transient: true, annotation: "conn #{endpoint}") do
        done      = Async::Promise.new
        transport = endpoint ? transport_for(endpoint) : nil
        lifecycle = ConnectionLifecycle.new(self, endpoint: endpoint, done: done, transport: transport, dialed: !as_server)
        lifecycle.handshake!(Transport::Stream.for(io), as_server: as_server)
        done.wait
      rescue Async::Stop, Async::Cancel
        # socket barrier stopped — cascade teardown
      rescue Async::Queue::ClosedError
        # connection dropped during drain — message re-staged
      rescue Protocol::ZMTP::Error, *CONNECTION_LOST, Async::TimeoutError
        # handshake failed, connection lost, or handshake timed out
      ensure
        lifecycle&.close!
      end
    end


    # Waits until the send queues drained or +linger+ ran out. Sleeps
    # until {#wake_drain} says something changed. An infinite linger
    # also wakes every {LINGER_EXIT_CHECK} seconds: once the reactor
    # exits, it lasts {Engine.exit_linger} more.
    #
    # @param linger [Numeric, nil] seconds; nil or Infinity: no limit
    # @return [Float, nil] the deadline it ended with, nil for none
    #
    def drain_send_queues(linger)
      deadline      = linger&.finite? ? Async::Clock.now + linger : nil
      @drain_signal = Async::Notification.new

      until send_queues_drained?
        deadline ||= exit_deadline
        wait       = deadline ? deadline - Async::Clock.now : LINGER_EXIT_CHECK
        break if wait <= 0

        begin
          Async::Task.current.with_timeout(wait) { @drain_signal.wait }
        rescue Async::TimeoutError
          # linger expired, or time to check for the reactor's exit
        end
      end

      deadline
    ensure
      @drain_signal = nil
    end


    # @return [Boolean] true once no batch is being written and the
    #   routing strategy's send queues are empty
    #
    def send_queues_drained?
      return true unless @routing.respond_to?(:send_queues_drained?)

      @batches_sending.zero? && @routing.send_queues_drained?
    end


    # @return [Boolean] true if {#close} waits for queued messages
    #
    def lingers?
      linger = @options.linger

      linger.nil? || linger > 0
    end


    # Drains the send queues in a task of its own, then tears down. Not
    # transient: like libzmq's context termination, the reactor waits for
    # it, up to the linger. Stopping it, or the task that called
    # {#close}, ends the drain and closes the connections at once.
    #
    # @return [Async::Task]
    #
    def spawn_linger_task
      Async::Task.current.async(annotation: "#{@socket_type} linger") do
        deadline              = drain_send_queues(@options.linger)
        @linger_close_timeout = remaining_linger(deadline)
      rescue Async::Stop
        @linger_close_timeout = nil
      ensure
        @linger_task = nil
        finish_close unless @lifecycle.closed?
      end
    end


    # Wakes receives blocked when the socket starts lingering: they
    # return nil, like later ones. The receive queue stays open for the
    # pumps until teardown, and what they put in is discarded.
    #
    def wake_receivers
      if @routing.respond_to?(:discard_received)
        @routing.wake_receivers do
          @lifecycle.barrier.async(transient: true, annotation: "discard received") do
            @routing.discard_received
          end
        end
      end

      wake_writers
    end


    # Wakes fibers in {#wait_writable}, in any reactor, to check again.
    #
    def wake_writers
      signal = @room_signal
      return unless signal

      @room_signal = nil
      signal.resolve(true)
    end


    # @return [Boolean] whether a send wouldn't block on a full queue.
    #   Routings that never block a send, such as ROUTER, have no
    #   +send_room?+.
    #
    def send_room?
      !routing.respond_to?(:send_room?) || routing.send_room?
    end


    # Stops a {#linger_task} still draining, unless that is the caller.
    #
    def stop_linger_task
      task, @linger_task = @linger_task, nil

      return if task.nil? || task.equal?(Async::Task.current?)

      task.stop
    end


    # @return [Float, nil] when an infinite linger ends: {.exit_linger}
    #   from now once the reactor exits, else nil
    #
    def exit_deadline
      Async::Clock.now + Engine.exit_linger if reactor_exiting?
    end


    # The reactor exits once no task above the current one still runs
    # its block: the IO thread's loop ended, or the Async block that
    # called {#close} returned. Async keeps running only for tasks like
    # this one then.
    #
    # @return [Boolean]
    #
    def reactor_exiting?
      task = Async::Task.current.parent

      while task.is_a?(Async::Task)
        return false if task.alive?

        task = task.parent
      end

      true
    end


    # Schedules a reconnect attempt for +endpoint+ using its dialer.
    # Called on initial connect (with +delay: 0+) and after a lost
    # connection (with the dialer's backoff delay).
    #
    # @param endpoint [String]
    # @param delay [Numeric, nil] initial delay override in seconds
    #
    def schedule_reconnect(endpoint, delay: nil)
      dialer = @dialers[endpoint]
      Reconnect.schedule(dialer, @options, dialer_barrier(endpoint), self, delay: delay)
    end


    # Returns the barrier that owns +endpoint+'s reconnect loop and
    # dialed connection tasks, nested in the socket barrier so
    # {#close} stops them too.
    #
    # @param endpoint [String]
    # @return [Async::Barrier]
    #
    def dialer_barrier(endpoint)
      @dialer_barriers[endpoint] ||= Async::Barrier.new(parent: @lifecycle.barrier)
    end


    # Ruby in-process connects are synchronous: link now, or wait up to
    # one reconnect interval for a bind, then keep retrying in the
    # background like any other dialer.
    #
    # @param endpoint [String]
    # @param dialer [Transport::Inproc::Dialer]
    #
    def connect_inproc(endpoint, dialer)
      dialer.connect(wait: true)
    rescue Errno::ECONNREFUSED
      emit_monitor_event(:connect_delayed, endpoint: endpoint)
      schedule_reconnect(endpoint)
    rescue
      @dialers.delete(endpoint)
      raise
    end


    # Starts the listener's accept loops on the socket-level barrier
    # and routes accepted IOs through {#handle_accepted}.
    #
    # @param listener [#start_accept_loops, #endpoint]
    #
    def start_accept_loops(listener)
      return unless listener.respond_to?(:start_accept_loops)

      listener.start_accept_loops(@lifecycle.barrier) do |io|
        handle_accepted(io, endpoint: listener.endpoint)
      end
    end


    # Stops every active listener and clears the registry. Called from
    # close paths; connection teardown is handled separately via the
    # socket-level barrier.
    #
    def stop_listeners
      @listeners.each_value(&:stop)
      @listeners.clear
      @bind_aliases.clear
    end


    # Lets {#unbind} find a listener by the string the caller passed to
    # {#bind}. Ephemeral-port requests (+:0+, +:*+) can bind many
    # listeners, so they don't get an alias.
    #
    # @param requested [String] canonical endpoint passed to #bind
    # @param bound [String] the listener's resolved endpoint
    #
    def remember_bind_alias(requested, bound)
      return if requested == bound
      return if requested.end_with?(":0", ":*")

      @bind_aliases[requested] = bound
    end


    # Closes all connections currently bound to or connected from
    # +endpoint+. Used by {#disconnect} and {#unbind}.
    #
    # @param endpoint [String]
    #
    def close_connections_at(endpoint)
      @connections.values.select { |lc| lc.endpoint == endpoint }.each(&:close!)
    end


    # Cascades teardown through the socket-level barrier. Stopping the
    # barrier cancels every tracked task: connection supervisors (whose
    # `ensure lost!` runs the ordered disconnect side effects), accept
    # loops, heartbeat, maintenance, and the per-endpoint dialer
    # barriers with their reconnect loops.
    #
    def tear_down_barrier
      @lifecycle.barrier&.stop
      @lifecycle.release_root_task
    end


    # @raise [SocketClosedError] once {#close} or {#stop} has started
    #
    def raise_if_closed!
      return if @lifecycle.alive?

      raise @fatal_error if @fatal_error
      raise SocketClosedError, "#{@socket_type} socket is closed"
    end


    # Closes a socket that never bound or connected: there are no tasks
    # to stop, but later calls must see it closed.
    #
    def close_unopened
      @lifecycle.finish_closing!
      close_routing_queues
      emit_monitor_event(:closed)
      close_monitor_queue
    end


    # How long a closing connection waits for its peer to read what we
    # sent: the rest of the linger, or PEER_CLOSE_TIMEOUT without a
    # limit.
    #
    # @param deadline [Float, nil] when the linger ends, nil for never
    # @return [Numeric]
    #
    def remaining_linger(deadline)
      linger = @options.linger

      return [deadline - Async::Clock.now, 0].max if deadline
      return PEER_CLOSE_TIMEOUT unless linger&.finite?

      linger
    end


    # The end of {#close}, after any linger.
    #
    def finish_close
      @lifecycle.finish_closing!
      tear_down
    end


    # Stops listeners and every task, wakes blocked senders and
    # receivers, and reports the socket closed.
    #
    def tear_down
      Reactor.unregister(self) if @lifecycle.on_io_thread

      stop_listeners
      tear_down_barrier
      close_routing_queues
      emit_monitor_event(:closed)
      close_monitor_queue
    end


    # Wakes fibers blocked in a send (they raise {SocketClosedError}), a
    # receive (they get +nil+) or {#wait_writable}.
    #
    def close_routing_queues
      @routing.close_queues if @routing.respond_to?(:close_queues)
      wake_writers
    end

  end
end
