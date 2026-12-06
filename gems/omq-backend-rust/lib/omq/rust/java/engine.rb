# frozen_string_literal: true

require "jar_dependencies"
require "thread"
require "uri"
require "java"

require_relative "../version"
require_relative "platform"

require_jar "io.github.paddor", "omq-java",
            OMQ::Rust::Java.classifier, OMQ::Rust::OMQ_JAVA_VERSION

module OMQ
  module Rust
    module Java
      Duration = ::Java::JavaTime::Duration
      JavaOMQ = ::Java::IoOmq::OMQ
      SocketOptions = ::Java::IoOmq::SocketOptions
      SocketType = ::Java::IoOmq::SocketType
      Message = ::Java::IoOmq::Message
      CurveKeypair = ::Java::IoOmq::CurveKeypair
      OnMute = ::Java::IoOmq::OnMute
      @context_mutex = Mutex.new

      class << self
        def context
          @context_mutex.synchronize do
            @context ||= JavaOMQ.context(OMQ::Rust.io_threads.to_i).tap do
              at_exit { @context&.close rescue nil } unless @context_at_exit
              @context_at_exit = true
            end
          end
        end
      end

      class Promise
        def initialize(&resolver)
          @mutex    = Mutex.new
          @cv       = ConditionVariable.new
          @resolved = false
          @value    = nil
          @resolver = resolver
        end


        def resolved?
          @mutex.synchronize { @resolved }
        end


        def resolve(value = nil)
          @mutex.synchronize do
            return @value if @resolved

            @resolved = true
            @value    = value
            @cv.broadcast
          end
        end


        def wait
          until resolved?
            if @resolver
              @resolver.call(self)
            else
              @mutex.synchronize { @cv.wait(@mutex, 0.05) unless @resolved }
            end
          end

          @value
        end
      end

      class Engine
        POLL_SECONDS = 0.005
        POLL_DURATION = Duration.ofMillis((POLL_SECONDS * 1000).to_i)

        # OMQ.java blocks a send on these types while they have no pipe:
        # before any connect, and after a handshake was refused. OMQ queues
        # their sends per socket up to send_hwm, so a sender thread feeds
        # OMQ.java from such a queue.
        QUEUED_SEND_TYPES = %i[PUSH SCATTER DEALER REQ PAIR CLIENT CHANNEL].freeze

        attr_reader :options, :connections, :routing, :socket_type
        attr_reader :peer_connected, :all_peers_gone, :parent_task
        attr_reader :on_io_thread
        alias on_io_thread? on_io_thread
        attr_writer :reconnect_enabled
        attr_accessor :subscriber_joined


        def initialize(socket_type, options)
          @socket_type         = socket_type
          @options             = options
          @connections         = {}
          @closed              = false
          @parent_task         = nil
          @on_io_thread        = false
          @materialized        = false
          @recv_sentinels      = 0
          @compression_options = {}

          @peer_connected = Promise.new do |promise|
            wait_connected(1)
            promise.resolve(true) unless @closed
          end
          @all_peers_gone = Promise.new do |promise|
            wait_all_peers_gone
            promise.resolve(true) unless @closed
          end
          @subscriber_joined = Promise.new do |promise|
            wait_subscribed(1)
            promise.resolve(true) unless @closed
          end

          @routing = RoutingStub.new(self)
        end


        def capture_parent_task(parent: nil)
          @parent_task ||= parent
        end


        def bind(endpoint, parent: nil, **opts)
          capture_parent_task(parent: parent)
          apply_endpoint_options!(opts)
          ensure_materialized
          ::OMQ::Engine.endpoint_uri(with_java_errors { @native.bind(endpoint) })
        end


        def connect(endpoint, parent: nil, **opts)
          capture_parent_task(parent: parent)
          apply_endpoint_options!(opts)
          ensure_materialized
          with_java_errors { @native.connect(endpoint) }
          resolve_peer_connected if endpoint.start_with?("inproc://")
          ::OMQ::Engine.endpoint_uri(endpoint)
        end


        def disconnect(endpoint)
          ensure_materialized
          with_java_errors { @native.disconnect(endpoint) }
        end


        def unbind(endpoint)
          ensure_materialized
          with_java_errors { @native.unbind(endpoint) }
        end


        def enqueue_send(parts)
          ensure_materialized
          msg = java_message(parts)

          if @send_queue
            queue_send(msg)
          elsif (timeout = @options.write_timeout)
            ok = with_java_errors { @native.send(msg, duration_from_seconds("write_timeout", timeout)) }
            raise IO::TimeoutError, "operation timed out" unless ok
          else
            with_java_errors { @native.send(msg) }
          end

          nil
        end


        def dequeue_recv
          return @requeued.shift if @requeued && !@requeued.empty?

          ensure_materialized
          @recv_deadline = monotonic_time + @options.read_timeout.to_f if @options.read_timeout

          loop do
            return take_recv_sentinel if @recv_sentinels.positive?
            return if @closed

            optional = with_java_errors { @native.tryReceive }
            return ruby_parts(optional.get) if optional.isPresent

            raise IO::TimeoutError, "operation timed out" if recv_deadline_expired?

            sleep recv_poll_seconds
          end
        ensure
          @recv_deadline = nil
        end


        # Hands back a message that {#wait_readable} took, or whose
        # receiver gave up after it was dequeued. The next
        # {#dequeue_recv} returns it.
        #
        def requeue_recv(msg)
          (@requeued ||= []) << msg
        end


        # Waits until a message can be received, and keeps it for the
        # next {#dequeue_recv}. Ignores +read_timeout+: the caller
        # passes its own.
        #
        # @return [true]
        #
        def wait_readable
          return true if @requeued && !@requeued.empty?

          ensure_materialized

          loop do
            return true if @recv_sentinels.positive? || @closed

            optional = with_java_errors { @native.tryReceive }

            if optional.isPresent
              requeue_recv(ruby_parts(optional.get))
              return true
            end

            sleep recv_poll_seconds
          end
        end


        # omq.rs takes sends without a readiness signal to wait on, so
        # this doesn't wait.
        #
        # @return [true]
        #
        def wait_writable
          true
        end


        def dequeue_recv_sentinel
          @recv_sentinels += 1
          nil
        end


        # Returns at once. Queued sends drain within the linger on the
        # sender thread, which then closes the native socket.
        #
        def close
          close_with_linger(@options.linger)
        end


        # Like {#close}, but drops queued sends, also those a {#close}
        # still lingers on, and closes the native socket with linger 0.
        #
        # NOTE: This can't cut short an OMQ.java close already running with
        # the configured linger, because that close took the native handle.
        # {#close} starts one at once for types outside QUEUED_SEND_TYPES,
        # and the sender thread starts one once it has drained the queue.
        # The Ruby and libzmq engines cut such a close short.
        #
        def stop
          @stopping = true
          close_with_linger(0)
          drop_send_queue if @send_queue
        end


        def closed?
          @closed
        end


        def subscribe(prefix)
          @routing.subscribe(prefix)
        end


        def unsubscribe(prefix)
          @routing.unsubscribe(prefix)
        end


        def emit_monitor_event(_type, endpoint: nil, detail: nil)
        end


        def monitor_queue=(queue)
          @monitor_queue = queue
        end


        def verbose_monitor=(val)
          @verbose_monitor = val
        end


        private


        def ensure_materialized
          return if @materialized

          @native       = Java.context.socket(SocketType.valueOf(@socket_type.to_s), java_options)
          @materialized = true
          start_send_thread if QUEUED_SEND_TYPES.include?(@socket_type)
          @routing.replay_pending(@native)
        end


        def start_send_thread
          hwm          = @options.send_hwm.to_i
          @send_queue  = hwm.positive? ? Thread::SizedQueue.new(hwm) : Thread::Queue.new
          @send_thread = Thread.new { pump_send_queue }
        end


        def queue_send(msg)
          queued = if @send_queue.is_a?(Thread::SizedQueue)
            @send_queue.push(msg, timeout: @options.write_timeout)
          else
            @send_queue.push(msg)
          end

          raise IO::TimeoutError, "operation timed out" unless queued
        rescue ClosedQueueError
          raise SocketClosedError, "socket closed"
        end


        # Sends queued messages. After {#close}, sends what is left until
        # the linger runs out, then closes the native socket.
        #
        def pump_send_queue
          while (msg = @send_queue.pop)
            return unless send_queued(msg)
          end
        rescue ::Java::IoOmq::ClosedException
          nil
        ensure
          close_native if @closed
        end


        # OMQ.java holds the socket's operation lock while a send waits, so
        # this waits in POLL_DURATION slices to let connect, bind and
        # receive in between.
        #
        # @return [Boolean] false if the linger ran out first
        #
        def send_queued(msg)
          until @native.send(msg, POLL_DURATION)
            return false if linger_expired?
          end

          true
        end


        def linger_expired?
          @linger_deadline && monotonic_time >= @linger_deadline
        end


        def close_with_linger(linger)
          return if @closed

          @closed = true
          @peer_connected.resolve(nil)
          @all_peers_gone.resolve(nil)
          @subscriber_joined.resolve(nil)

          if @send_queue
            close_send_queue(linger)
          else
            close_native
          end

          @connections.clear
          nil
        end


        def close_send_queue(linger)
          @linger_deadline = monotonic_time + linger if linger.finite?
          @send_queue.close
          drop_send_queue if linger.zero?
        end


        def drop_send_queue
          @linger_deadline = monotonic_time
          @send_queue.clear
          close_native
        end


        def close_native
          with_java_errors do
            if @stopping
              @native&.close(Duration::ZERO)
            else
              @native&.close
            end
          end
        end


        # SERVER messages carry the routing ID as metadata in OMQ.java, and
        # as a leading 4-byte frame in OMQ, as with the MRI engine.
        def java_message(parts)
          routing_id, parts = split_routing_id(parts)
          frames            = parts.map { |part| part.to_java_bytes }
          message           = frames.size == 1 ? Message.of(frames.first) : Message.multipart(*frames)

          routing_id ? message.withRoutingId(routing_id) : message
        end


        def ruby_parts(message)
          parts      = []
          routing_id = message.routingId

          parts << [routing_id.getAsInt].pack("N").freeze if server? && routing_id.isPresent
          message.partCount.times do |index|
            parts << String.from_java_bytes(message.part(index)).b.freeze
          end
          parts.freeze
        end


        def split_routing_id(parts)
          return [nil, parts] unless server?

          routing_id, *body = parts
          unless routing_id.is_a?(String) && routing_id.bytesize == 4
            raise ArgumentError, "SERVER routing ID must be a 4-byte String"
          end
          [routing_id.unpack1("N"), body]
        end


        def server?
          @socket_type.to_sym == :SERVER
        end


        def take_recv_sentinel
          @recv_sentinels -= 1
          nil
        end


        def recv_deadline_expired?
          return false unless @options.read_timeout

          monotonic_time >= @recv_deadline
        end


        def recv_poll_seconds
          return POLL_SECONDS unless @options.read_timeout

          [[@recv_deadline - monotonic_time, POLL_SECONDS].min, 0].max
        end


        def monotonic_time
          Process.clock_gettime(Process::CLOCK_MONOTONIC)
        end


        def wait_connected(count)
          ensure_materialized

          loop do
            result = @native.waitConnected(count, POLL_DURATION)
            resolve_peer_connected if result.to_i.positive?
            return result
          rescue ::Java::IoOmq::TimeoutException
            return nil if @closed
          rescue ::Java::IoOmq::ClosedException
            return nil
          end
        end


        def resolve_peer_connected
          @connections[:peer] = true
          @peer_connected.resolve(true) unless @peer_connected.resolved?
        end


        def wait_subscribed(count)
          ensure_materialized

          loop do
            result = @native.waitSubscribed(count, POLL_DURATION)
            return result
          rescue ::Java::IoOmq::TimeoutException
            return nil if @closed
          rescue ::Java::IoOmq::ClosedException
            return nil
          end
        end


        def wait_all_peers_gone
          @peer_connected.wait

          loop do
            @native.waitConnected(1, POLL_DURATION)
            sleep POLL_SECONDS
          rescue ::Java::IoOmq::TimeoutException
            @connections.clear
            return true
          rescue ::Java::IoOmq::ClosedException
            return nil
          end
        end


        def java_options
          builder = SocketOptions.builder
          apply_socket_options(builder)
          apply_compression_options(builder)
          apply_mechanism(builder)
          builder.build
        end


        def apply_socket_options(builder)
          builder.sendHighWaterMark([integer_option("send_hwm", @options.send_hwm), 0].max)
          builder.receiveHighWaterMark([integer_option("recv_hwm", @options.recv_hwm), 0].max)

          if @options.linger == Float::INFINITY
            builder.lingerForever
          else
            builder.linger(duration_from_seconds("linger", @options.linger))
          end

          builder.identity(bytes(@options.identity)) if @options.identity && !@options.identity.empty?
          builder.routerMandatory(!!@options.router_mandatory)
          builder.conflate(!!@options.conflate)
          builder.maxMessageSize(nonnegative_integer("max_message_size", @options.max_message_size)) if @options.max_message_size
          builder.sendBufferSize(nonnegative_integer("sndbuf", @options.sndbuf)) if @options.sndbuf
          builder.receiveBufferSize(nonnegative_integer("rcvbuf", @options.rcvbuf)) if @options.rcvbuf
          builder.onMute(on_mute)

          apply_duration_option(builder, :heartbeatInterval, "heartbeat_interval", @options.heartbeat_interval)
          apply_duration_option(builder, :heartbeatTtl, "heartbeat_ttl", @options.heartbeat_ttl)
          apply_duration_option(builder, :heartbeatTimeout, "heartbeat_timeout", @options.heartbeat_timeout)
          apply_reconnect_option(builder)
          apply_keepalive_option(builder)
          apply_xpub_options(builder)
        end


        # nil keeps the OS default, for keepalive and each timing knob.
        def apply_keepalive_option(builder)
          case @options.tcp_keepalive
          when true
            idle     = @options.tcp_keepalive_idle
            interval = @options.tcp_keepalive_interval

            builder.tcpKeepalive(
              idle && Duration.ofSeconds(idle),
              interval && Duration.ofSeconds(interval),
              @options.tcp_keepalive_count || -1,
            )
          when false
            builder.tcpKeepaliveOff
          end
        end


        def apply_xpub_options(builder)
          builder.xpubVerbose(true) if @options.xpub_verbose
          builder.xpubVerboser(true) if @options.xpub_verboser
        end


        def apply_reconnect_option(builder)
          reconnect = @options.reconnect_interval

          case reconnect
          when Range
            builder.reconnectExponential(
              duration_from_seconds("reconnect_interval min", reconnect.begin),
              duration_from_seconds("reconnect_interval max", reconnect.end),
            )
          when nil, false
            builder.reconnectDisabled
          else
            builder.reconnectInterval(duration_from_seconds("reconnect_interval", reconnect))
          end
        end


        def apply_duration_option(builder, method, label, value)
          builder.public_send(method, duration_from_seconds(label, value)) if value
        end


        def apply_compression_options(builder)
          if @compression_options.key?("compression_auto_train")
            builder.compressionAutoTrain(!!@compression_options["compression_auto_train"])
          end
          if (value = @compression_options["compression_threshold"])
            builder.compressionThreshold(nonnegative_integer("compression_threshold", value))
          end
          if (value = @compression_options["compression_level"])
            builder.compressionLevel(integer_option("compression_level", value))
          end
          if (value = @compression_options["compression_dict"])
            builder.compressionDict(bytes(value))
          end
          if (value = @compression_options["compression_dict_capacity"])
            builder.compressionDictCapacity(nonnegative_integer("compression_dict_capacity", value))
          end
          if (value = @compression_options["max_recv_dict_size"])
            builder.maxReceiveDictSize(nonnegative_integer("max_recv_dict_size", value))
          end

          return unless @compression_options.key?("compression_offload_threshold")

          value = @compression_options["compression_offload_threshold"]
          if value.nil? || value.to_i.negative?
            builder.noCompressionOffload
          else
            builder.compressionOffloadThreshold(nonnegative_integer("compression_offload_threshold", value))
          end
        end


        def apply_mechanism(builder)
          mech = @options.mechanism
          return if mech.nil? || mech.instance_of?(Protocol::ZMTP::Mechanism::Null)

          unless defined?(Protocol::ZMTP::Mechanism::Curve) && mech.instance_of?(Protocol::ZMTP::Mechanism::Curve)
            raise ArgumentError, "Rust backend does not support security mechanism #{mech.class}"
          end

          require "protocol/zmtp/z85"

          keypair = CurveKeypair.new(
            z85_key(mech.instance_variable_get(:@permanent_public), "public key"),
            z85_key(mech.instance_variable_get(:@permanent_secret), "secret key"),
          )

          if mech.instance_variable_get(:@as_server)
            if (authenticator = mech.instance_variable_get(:@authenticator))
              validate_authenticator_classpath!
              crypto = mech.instance_variable_get(:@crypto)
              callback = lambda do |peer|
                public_key = crypto::PublicKey.new(Protocol::ZMTP::Z85.decode(peer.publicKey.orElse(nil)))
                !!authenticator.call(Protocol::ZMTP::PeerInfo.new(public_key: public_key, identity: ""))
              end
              builder.curveServer(keypair, callback)
            else
              builder.curveServer(keypair)
            end
          else
            builder.curveClient(keypair, z85_key(mech.instance_variable_get(:@server_public), "server key"))
          end
        end


        # OMQ.java's JNI callback threads resolve PeerInfo through the JVM
        # system class loader, which cannot see JRuby's dynamically loaded jars.
        def validate_authenticator_classpath!
          ::Java::JavaLang::Class.forName("io.omq.PeerInfo", false, ::Java::JavaLang::ClassLoader.getSystemClassLoader)
        rescue ::Java::JavaLang::ClassNotFoundException
          raise ArgumentError, "JRuby CURVE authenticators require the OMQ.java jar on the JVM CLASSPATH"
        end


        def z85_key(key, label)
          raw = key&.to_s&.b
          raise ArgumentError, "#{label} must be exactly 32 bytes" unless raw&.bytesize == 32

          Protocol::ZMTP::Z85.encode(raw)
        end


        def on_mute
          case @options.on_mute&.to_sym
          when :drop_newest, :drop
            OnMute::DROP_NEWEST
          when :drop_oldest
            OnMute::DROP_OLDEST
          else
            OnMute::BLOCK
          end
        end


        def duration_from_seconds(label, value)
          seconds = Float(value)
          raise ArgumentError, "#{label} must be finite and non-negative" unless seconds.finite? && !seconds.negative?

          Duration.ofNanos((seconds * 1_000_000_000).round)
        end


        def nonnegative_integer(label, value)
          value = integer_option(label, value)
          raise ArgumentError, "#{label} must be non-negative" if value.negative?

          value
        end


        def integer_option(label, value)
          Integer(value)
        rescue ArgumentError, TypeError
          raise ArgumentError, "#{label} must be an Integer"
        end


        def bytes(value)
          value.to_s.b.to_java_bytes
        end


        def apply_endpoint_options!(opts)
          compression = extract_endpoint_compression_options(opts)
          return if compression.empty?

          if @materialized
            existing = compression.keys.to_h do |key|
              [key, @compression_options.fetch(key, default_compression_option(key))]
            end
            return if compression == existing

            raise ArgumentError,
              "Rust backend compression options must be set before first bind/connect"
          end

          @compression_options.merge!(compression)
        end


        def extract_endpoint_compression_options(opts)
          out = {}

          if opts.key?(:level)
            validate_zstd_level!(opts[:level])
            out["compression_level"] = opts[:level]
          end
          out["compression_dict"] = opts[:dict].b if opts.key?(:dict) && opts[:dict]

          if opts.key?(:auto_dict)
            auto_dict = opts[:auto_dict]
            if auto_dict && opts[:dict]
              raise ArgumentError, "cannot combine auto_dict: and dict:"
            end

            case auto_dict
            when nil, false
              out["compression_auto_train"] = false
            when true
              out["compression_auto_train"] = true
            when Hash
              if auto_dict.key?(:trigger)
                raise ArgumentError,
                  "Rust backend does not support auto_dict: trigger"
              end
              validate_positive!("auto_dict capacity", auto_dict[:capacity]) if auto_dict[:capacity]
              out["compression_auto_train"] = true
              out["compression_dict_capacity"] = auto_dict[:capacity] if auto_dict[:capacity]
            else
              raise TypeError, "auto_dict: must be true, false, or a Hash; got #{auto_dict.class}"
            end
          end

          out["compression_threshold"] = opts[:compression_threshold] if opts.key?(:compression_threshold)
          out["max_recv_dict_size"] = opts[:max_recv_dict_size] if opts.key?(:max_recv_dict_size)
          if opts.key?(:compression_offload_threshold)
            out["compression_offload_threshold"] = opts[:compression_offload_threshold] || -1
          end

          out
        end


        def default_compression_option(key)
          key == "compression_auto_train" ? false : nil
        end


        def validate_positive!(label, value)
          return if value.respond_to?(:positive?) && value.positive?

          raise ArgumentError, "#{label} must be positive"
        end


        def validate_zstd_level!(level)
          return if level.is_a?(Integer) && (-8..4).cover?(level)

          raise ArgumentError, "zstd compression level must be -8..4, got #{level.inspect}"
        end


        def with_java_errors
          yield
        rescue ::Java::IoOmq::TimeoutException => error
          raise IO::TimeoutError, error.message
        rescue ::Java::IoOmq::ClosedException => error
          raise IOError, error.message
        rescue ::Java::IoOmq::InvalidEndpointException => error
          raise ArgumentError, error.message
        rescue ::Java::IoOmq::OMQException => error
          raise RuntimeError, error.message
        end

        class RoutingStub
          def initialize(engine)
            @engine            = engine
            @pending_subscribe = []
            @pending_join      = []
          end


          def subscriber_joined
            @engine.subscriber_joined
          end


          def subscribe(prefix)
            native = @engine.instance_variable_get(:@native)
            if @engine.instance_variable_get(:@materialized)
              native.subscribe(prefix.b.to_java_bytes)
            else
              @pending_subscribe << prefix.b
            end
          end


          def unsubscribe(prefix)
            @engine.instance_variable_get(:@native).unsubscribe(prefix.b.to_java_bytes)
          end


          def join(group)
            native = @engine.instance_variable_get(:@native)
            if @engine.instance_variable_get(:@materialized)
              native.join(group.b.to_java_bytes)
            else
              @pending_join << group.b
            end
          end


          def leave(group)
            @engine.instance_variable_get(:@native).leave(group.b.to_java_bytes)
          end


          def replay_pending(native)
            @pending_subscribe.each { |prefix| native.subscribe(prefix.to_java_bytes) }
            @pending_subscribe.clear
            @pending_join.each { |group| native.join(group.to_java_bytes) }
            @pending_join.clear
          end
        end
      end
    end

    Engine = Java::Engine
  end
end
