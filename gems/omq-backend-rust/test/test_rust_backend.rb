# frozen_string_literal: true

require_relative "test_helper"
require "omq/client_server"
require "omq/radio_dish"
require "omq/scatter_gather"
require "omq/channel"
require "omq/peer"
require "timeout"

class OMQBackendRustRustBackendTest < Minitest::Spec
  describe "Rust backend" do
    def bind_port(sock)
      ep = sock.bind("tcp://127.0.0.1:0")
      ep.port
    end

    describe "socket options" do
      it "materializes options set through public accessors" do
        option_cases = [
          [:send_hwm, 2],
          [:recv_hwm, 2],
          [:linger, 0],
          [:identity, "D1"],
          [:recv_timeout, 0.1],
          [:send_timeout, 0.1],
          [:read_timeout, 0.1],
          [:write_timeout, 0.1],
          [:router_mandatory, true],
          [:reconnect_interval, 0.01],
          [:reconnect_interval, 0.01..0.1],
          [:heartbeat_interval, 0.1],
          [:heartbeat_ttl, 0.1],
          [:heartbeat_timeout, 0.1],
          [:max_message_size, 4096],
          [:conflate, true],
          [:sndbuf, 4096],
          [:rcvbuf, 4096],
          [:on_mute, :drop_newest],
          [:mechanism, Protocol::ZMTP::Mechanism::Null.new],
        ]

        option_cases.each do |name, value|
          dealer = OMQ::DEALER.new(backend: BACKEND)
          dealer.public_send("#{name}=", value)

          assert_equal value, dealer.public_send(name)
          assert_instance_of URI::Generic, dealer.bind("tcp://127.0.0.1:0")
        ensure
          dealer&.close
        end
      end


      it "rejects negative numeric options that map to Rust sizes or durations" do
        invalid_cases = [
          [:linger, -0.1],
          [:reconnect_interval, -0.1],
          [:heartbeat_interval, -0.1],
          [:heartbeat_ttl, -0.1],
          [:heartbeat_timeout, -0.1],
          [:max_message_size, -2],
          [:sndbuf, -2],
          [:rcvbuf, -2],
        ]

        invalid_cases.each do |name, value|
          dealer = OMQ::DEALER.new(backend: BACKEND)

          # Options may reject the value in the setter (reconnect_interval)
          # or the backend at bind time.
          assert_raises(ArgumentError, "#{name}=#{value.inspect}") do
            dealer.public_send("#{name}=", value)
            dealer.bind("tcp://127.0.0.1:0")
          end
        ensure
          dealer&.close
        end
      end
    end


    describe "TCP keepalive" do
      # The timer of the established connection to +port+, from
      # /proc/net/tcp: its kind (2 is keepalive) and seconds left.
      #
      def tcp_timer(port)
        File.foreach("/proc/net/tcp") do |line|
          fields = line.split
          next unless fields[2].end_with?(format(":%04X", port)) && fields[3] == "01"

          kind, ticks = fields[5].split(":")
          return [kind.to_i(16), ticks.to_i(16) / 100.0]
        end

        nil
      end


      it "applies tcp_keepalive to TCP connections" do
        skip "needs /proc/net/tcp" unless File.exist?("/proc/net/tcp")

        run_backend do
          pull                    = OMQ::PULL.new(backend: BACKEND)
          push                    = OMQ::PUSH.new(backend: BACKEND)
          pull.linger             = 0
          push.linger             = 0
          push.tcp_keepalive      = true
          push.tcp_keepalive_idle = 30
          port                    = bind_port(pull)

          push.connect("tcp://127.0.0.1:#{port}")
          push << "x"
          pull.receive
          kind, seconds = tcp_timer(port)

          assert_equal 2, kind
          assert_operator seconds, :<=, 30
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "XPUB subscription reports" do
      def xpub_with(**options)
        xpub              = OMQ::XPUB.new(backend: BACKEND)
        xpub.linger       = 0
        xpub.recv_timeout = 2
        options.each { |name, value| xpub.public_send("#{name}=", value) }
        xpub
      end


      it "reports a prefix's first subscribe and last cancel among peers" do
        run_backend do
          xpub     = xpub_with
          endpoint = "tcp://127.0.0.1:#{bind_port(xpub)}"
          a        = OMQ::SUB.connect(endpoint)
          b        = OMQ::SUB.connect(endpoint)

          a.subscribe("news")
          assert_equal ["\x01news".b], xpub.receive
          b.subscribe("news")
          b.subscribe("b")
          assert_equal ["\x01b".b], xpub.receive
          a.unsubscribe("news")
          b.unsubscribe("news")
          assert_equal ["\x00news".b], xpub.receive
        ensure
          a&.close
          b&.close
          xpub&.close
        end
      end


      it "reports every subscribe and cancel with xpub_verboser" do
        run_backend do
          xpub     = xpub_with(xpub_verboser: true)
          endpoint = "tcp://127.0.0.1:#{bind_port(xpub)}"

          a = OMQ::SUB.connect(endpoint, subscribe: "news")
          assert_equal ["\x01news".b], xpub.receive
          b = OMQ::SUB.connect(endpoint, subscribe: "news")
          assert_equal ["\x01news".b], xpub.receive

          a.unsubscribe("news")
          assert_equal ["\x00news".b], xpub.receive
        ensure
          a&.close
          b&.close
          xpub&.close
        end
      end
    end


    describe "receive lifecycle" do
      it "honors recv_timeout before bind or connect" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND, recv_timeout: 0.02)

          assert_raises(IO::TimeoutError) { pull.receive }
        ensure
          pull&.close
        end
      end


      it "uses wait_readable instead of IO.select while waiting" do
        original_select = nil
        verbose         = $VERBOSE
        skip "TruffleRuby fallback uses io-event Select internally" unless OMQ::Reactor.native_fiber_scheduler?

        original_select = IO.method(:select)
        $VERBOSE = nil
        IO.define_singleton_method(:select) do |*|
          raise "IO.select should not be called"
        end
        $VERBOSE = verbose

        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND, recv_timeout: 0.02)

          assert_raises(IO::TimeoutError) { pull.receive }
        ensure
          pull&.close
        end
      ensure
        $VERBOSE = nil
        IO.define_singleton_method(:select, original_select) if original_select
        $VERBOSE = verbose
      end


      it "waits for a message with wait_readable and leaves it for receive" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("tcp://127.0.0.1:#{port}")

          assert_nil pull.wait_readable(0.05)
          assert_equal true, push.wait_writable(0)

          push << "a"
          push << "b"
          assert_equal true, pull.wait_readable(1)
          assert_equal ["a"], pull.receive
          assert_equal ["b"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "close_read wakes a blocked receive with nil" do
        run_backend do |task|
          pull = OMQ::PULL.new(backend: BACKEND)
          reader = task.async { pull.receive }

          sleep 0.05
          pull.close_read

          assert_nil task.with_timeout(1) { reader.wait }
        ensure
          pull&.close
        end
      end
    end


    describe "non-native Fiber scheduler fallback" do
      it "rejects the pure Ruby backend without a native Fiber scheduler" do
        skip unless NON_NATIVE_WITHOUT_ASYNC

        err = assert_raises(NotImplementedError) { OMQ::PULL.new(backend: :ruby) }
        assert_equal "Ruby backend requires native Fiber.scheduler; use backend: :rust", err.message
      end


      it "rejects monitor without a native Fiber scheduler" do
        skip unless NON_NATIVE_WITHOUT_ASYNC

        pull = OMQ::PULL.new(backend: BACKEND)
        err = assert_raises(NotImplementedError) { pull.monitor { |_| } }
        assert_equal "Socket#monitor requires native Fiber.scheduler", err.message
      ensure
        pull&.close
      end
    end


    describe "send queue" do
      [
        [OMQ::PUSH,   OMQ::PULL,   ["early"]],
        [OMQ::DEALER, OMQ::ROUTER, ["early"]],
        [OMQ::REQ,    OMQ::REP,    ["early"]],
        [OMQ::PAIR,   OMQ::PAIR,   ["early"]],
      ].each do |sender_type, receiver_type, expected|
        it "queues #{sender_type.name} sends made before connect" do
          run_backend do
            sender              = sender_type.new(backend: BACKEND)
            sender.send_timeout = 1

            sender << "early"
            receiver = receiver_type.new(backend: BACKEND)
            port     = bind_port(receiver)
            sender.connect("tcp://127.0.0.1:#{port}")

            message = receiver.receive
            message = message.drop(1) if receiver_type == OMQ::ROUTER
            assert_equal expected, message
          ensure
            sender&.close
            receiver&.close
          end
        end
      end


      it "stop drops queued sends instead of lingering on them" do
        skip "abstract namespace only on Linux" unless RbConfig::CONFIG["host_os"].include?("linux")

        run_backend do
          endpoint    = "ipc://@omq-test-rust-stop-#{$$}"
          push        = OMQ::PUSH.new(backend: BACKEND)
          push.linger = 30
          push.connect(endpoint)

          push << "dropped"
          push.stop
          pull              = OMQ::PULL.new(backend: BACKEND)
          pull.recv_timeout = 0.5
          pull.bind(endpoint)

          assert push.closed?
          assert_raises(IO::TimeoutError) { pull.receive }
        ensure
          pull&.close
        end
      end


      it "delivers queued sends to a peer that binds while close lingers" do
        skip "abstract namespace only on Linux" unless RbConfig::CONFIG["host_os"].include?("linux")

        run_backend do |task|
          endpoint    = "ipc://@omq-test-rust-linger-#{$$}"
          push        = OMQ::PUSH.new(backend: BACKEND)
          push.linger = 5
          push.connect(endpoint)

          push << "late"
          closer = task.async { push.close }
          pull   = OMQ::PULL.new(backend: BACKEND)
          pull.bind(endpoint)

          assert_equal ["late"], pull.receive
          closer.wait
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "PUSH/PULL" do
      it "sends and receives a single message" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push << "hello"
          assert_equal ["hello"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "returns abstract namespace URIs that keep the @" do
        skip "abstract namespace only on Linux" unless RUBY_PLATFORM =~ /linux/

        run_backend do
          endpoint = "ipc://@omq-test-rust-uri-#{$$}"
          pull     = OMQ::PULL.new(backend: BACKEND)
          push     = OMQ::PUSH.new(backend: BACKEND)
          bound    = pull.bind(endpoint)
          assert_equal endpoint, bound.to_s

          assert_equal endpoint, push.connect(bound.to_s).to_s
          push.peer_connected.wait
          push << "via the bound URI"
          assert_equal ["via the bound URI"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "sends multipart messages" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push.send(["part1", "part2", "part3"])
          assert_equal ["part1", "part2", "part3"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "handles binary data" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          binary = (0..255).map(&:chr).join.b
          push << binary
          msg = pull.receive
          assert_equal [binary], msg
          assert_equal Encoding::BINARY, msg.first.encoding
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "REQ/REP" do
      it "round-trips request and reply" do
        run_backend do
          rep = OMQ::REP.new(backend: BACKEND)
          port = bind_port(rep)
          req = OMQ::REQ.new(backend: BACKEND)
          req.connect("tcp://127.0.0.1:#{port}")
          req.peer_connected.wait

          req << "ping"
          assert_equal ["ping"], rep.receive
          rep << "pong"
          assert_equal ["pong"], req.receive
        ensure
          req&.close
          rep&.close
        end
      end
    end


    describe "PUB/SUB" do
      it "delivers to subscriber" do
        run_backend do
          pub = OMQ::PUB.new(backend: BACKEND)
          port = bind_port(pub)
          sub = OMQ::SUB.new(backend: BACKEND)
          sub.connect("tcp://127.0.0.1:#{port}")
          sub.subscribe("")
          pub.subscriber_joined.wait

          pub << "broadcast"
          assert_equal ["broadcast"], sub.receive
        ensure
          pub&.close
          sub&.close
        end
      end


      it "filters by prefix" do
        run_backend do
          pub = OMQ::PUB.new(backend: BACKEND)
          port = bind_port(pub)
          sub = OMQ::SUB.new(backend: BACKEND)
          sub.connect("tcp://127.0.0.1:#{port}")
          sub.subscribe("A")
          pub.subscriber_joined.wait

          pub << "Ahit"
          pub << "Bmiss"
          pub << "Ahit2"
          assert_equal ["Ahit"], sub.receive
          assert_equal ["Ahit2"], sub.receive
        ensure
          pub&.close
          sub&.close
        end
      end
    end


    describe "PAIR" do
      it "sends bidirectionally" do
        run_backend do
          a = OMQ::PAIR.new(backend: BACKEND)
          port = bind_port(a)
          b = OMQ::PAIR.new(backend: BACKEND)
          b.connect("tcp://127.0.0.1:#{port}")
          b.peer_connected.wait

          b << "b->a"
          assert_equal ["b->a"], a.receive
          a << "a->b"
          assert_equal ["a->b"], b.receive
        ensure
          a&.close
          b&.close
        end
      end
    end


    describe "DEALER/ROUTER" do
      it "routes with identity envelope" do
        run_backend do
          router = OMQ::ROUTER.new(backend: BACKEND)
          port = bind_port(router)
          dealer = OMQ::DEALER.new(backend: BACKEND)
          dealer.identity = "D1"
          dealer.connect("tcp://127.0.0.1:#{port}")
          dealer.peer_connected.wait

          dealer << "request"
          msg = router.receive
          assert_equal 2, msg.size
          identity = msg[0]
          assert_equal "request", msg[1]

          router.send([identity, "", "reply"])
          assert_equal ["", "reply"], dealer.receive
        ensure
          dealer&.close
          router&.close
        end
      end
    end


    describe "XPUB/XSUB" do
      it "relays subscriptions" do
        run_backend do
          xpub = OMQ::XPUB.new(backend: BACKEND)
          port = bind_port(xpub)
          xsub = OMQ::XSUB.new(backend: BACKEND)
          xsub.connect("tcp://127.0.0.1:#{port}")
          xsub << "\x01".b
          xpub.subscriber_joined.wait

          xpub << "hello"
          assert_equal ["hello"], xsub.receive
        ensure
          xpub&.close
          xsub&.close
        end
      end
    end


    describe "CLIENT/SERVER" do
      it "exchanges messages" do
        run_backend do
          server = OMQ::SERVER.new(backend: BACKEND)
          port = bind_port(server)
          client = OMQ::CLIENT.new(backend: BACKEND)
          client.connect("tcp://127.0.0.1:#{port}")
          client.peer_connected.wait

          client << "hello"
          msg = server.receive
          assert_equal ["hello"], msg[1..]
          server.send_to(msg[0], msg[1])
          assert_equal ["hello"], client.receive
        ensure
          client&.close
          server&.close
        end
      end
    end


    describe "SCATTER/GATHER" do
      it "distributes work" do
        run_backend do
          gather = OMQ::GATHER.new(backend: BACKEND)
          port = bind_port(gather)
          scatter = OMQ::SCATTER.new(backend: BACKEND)
          scatter.connect("tcp://127.0.0.1:#{port}")
          scatter.peer_connected.wait

          scatter << "work"
          assert_equal ["work"], gather.receive
        ensure
          scatter&.close
          gather&.close
        end
      end
    end


    describe "RADIO/DISH" do
      it "delivers to joined group" do
        run_backend do
          radio = OMQ::RADIO.new(backend: BACKEND)
          port = bind_port(radio)
          dish = OMQ::DISH.new(backend: BACKEND)
          dish.connect("tcp://127.0.0.1:#{port}")
          dish.join("grp")
          radio.peer_connected.wait
          sleep 0.05

          radio.publish("grp", "msg")
          assert_equal ["grp", "msg"], dish.receive
        ensure
          radio&.close
          dish&.close
        end
      end
    end


    describe "CHANNEL" do
      it "sends bidirectionally" do
        run_backend do
          a = OMQ::CHANNEL.new(backend: BACKEND)
          port = bind_port(a)
          b = OMQ::CHANNEL.new(backend: BACKEND)
          b.connect("tcp://127.0.0.1:#{port}")
          b.peer_connected.wait

          b << "hi"
          assert_equal ["hi"], a.receive
        ensure
          a&.close
          b&.close
        end
      end
    end


    describe "cross-backend interop" do
      before do
        skip_without_ruby_backend
      end


      it "Rust PUSH -> Ruby PULL" do
        run_backend do
          pull = OMQ::PULL.new(backend: :ruby)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: :rust)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push << "rust-to-ruby"
          assert_equal ["rust-to-ruby"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "Ruby PUSH -> Rust PULL" do
        run_backend do
          pull = OMQ::PULL.new(backend: :rust)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: :ruby)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push << "ruby-to-rust"
          assert_equal ["ruby-to-rust"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "Rust PUB -> Ruby SUB" do
        run_backend do
          pub = OMQ::PUB.new(backend: :rust)
          port = bind_port(pub)
          sub = OMQ::SUB.new(backend: :ruby)
          sub.connect("tcp://127.0.0.1:#{port}")
          sub.subscribe("")
          pub.subscriber_joined.wait

          pub << "cross-pubsub"
          assert_equal ["cross-pubsub"], sub.receive
        ensure
          pub&.close
          sub&.close
        end
      end


      it "Ruby REQ -> Rust REP" do
        run_backend do
          rep = OMQ::REP.new(backend: :rust)
          port = bind_port(rep)
          req = OMQ::REQ.new(backend: :ruby)
          req.connect("tcp://127.0.0.1:#{port}")
          req.peer_connected.wait

          req << "ping"
          assert_equal ["ping"], rep.receive
          rep << "pong"
          assert_equal ["pong"], req.receive
        ensure
          req&.close
          rep&.close
        end
      end
    end


    describe "compression transports" do
      it "round-trips over lz4+tcp" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          uri = pull.bind("lz4+tcp://127.0.0.1:0")
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect(uri.to_s)
          push.peer_connected.wait

          payload = ("A" * 4096).b
          push << payload
          assert_equal [payload], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "accepts a static lz4 dictionary" do
        dict = ("event=login user=alice payload=" * 10).b

        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          uri = pull.bind("lz4+tcp://127.0.0.1:0")
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect(uri.to_s, dict: dict)
          push.peer_connected.wait

          payload = (dict + "body").b
          push << payload
          assert_equal [payload], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "ships a static lz4 dictionary to a raw tcp peer" do
        dict = ("event=login user=alice payload=" * 10).b

        run_backend do
          raw = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(raw)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("lz4+tcp://127.0.0.1:#{port}", dict: dict)
          push.peer_connected.wait

          push << (dict + "body").b
          assert_equal "LZ4D".b, raw.receive.first.byteslice(0, 4)
        ensure
          push&.close
          raw&.close
        end
      end


      it "keeps lz4 auto_dict off by default" do
        run_backend do |task|
          raw = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(raw)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("lz4+tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          120.times { |i| push << json_payload(i) }
          frames = task.with_timeout(2) { receive_lz4_wire_messages(raw, 120) }
          refute frames.any? { |frame| frame.start_with?("LZ4D".b) }
        ensure
          push&.close
          raw&.close
        end
      end


      it "enables lz4 auto_dict when requested" do
        run_backend do |task|
          raw = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(raw)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("lz4+tcp://127.0.0.1:#{port}", auto_dict: true)
          push.peer_connected.wait

          140.times { |i| push << json_payload(i) }
          frames = task.with_timeout(2) { receive_lz4_wire_messages(raw, 140) }
          assert frames.any? { |frame| frame.start_with?("LZ4D".b) }
        ensure
          push&.close
          raw&.close
        end
      end


      it "rejects lz4 auto_dict trigger because OMQ.rs has a fixed trigger" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          assert_raises(ArgumentError) do
            pull.bind("lz4+tcp://127.0.0.1:0", auto_dict: { trigger: 20 })
          end
        ensure
          pull&.close
        end
      end


      it "round-trips over zstd+tcp with a custom level" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          uri = pull.bind("zstd+tcp://127.0.0.1:0")
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect(uri.to_s, level: 4)
          push.peer_connected.wait

          payload = ("zstd payload " * 512).b
          push << payload
          assert_equal [payload], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "ships a static zstd dictionary to a raw tcp peer" do
        dict = zstd_test_dict

        run_backend do
          raw = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(raw)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("zstd+tcp://127.0.0.1:#{port}", dict: dict, level: 4)
          push.peer_connected.wait

          push << ("omq-" * 20).b
          assert_equal "\x37\xA4\x30\xEC".b, raw.receive.first.byteslice(0, 4)
        ensure
          push&.close
          raw&.close
        end
      end


      it "rejects an invalid zstd compression level" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          assert_raises(ArgumentError) do
            pull.bind("zstd+tcp://127.0.0.1:0", level: 99)
          end
        ensure
          pull&.close
        end
      end


      it "rejects negative compression size options" do
        invalid_cases = [
          { compression_threshold: -1 },
          { max_recv_dict_size: -1 },
        ]

        invalid_cases.each do |opts|
          pull = OMQ::PULL.new(backend: BACKEND)
          assert_raises(ArgumentError, opts.inspect) do
            pull.bind("zstd+tcp://127.0.0.1:0", **opts)
          end
        ensure
          pull&.close
        end
      end
    end


    def json_payload(i)
      %Q({"event":"login","user":"user_#{i}","region":"us-east-1","status":200}).b
    end


    # A raw TCP peer sees dictionary shipments and arenas as wire messages.
    # Count the logical messages carried by each arena before stopping.
    def receive_lz4_wire_messages(socket, expected)
      frames = []
      count  = 0
      while count < expected
        frame = socket.receive.first
        frames << frame
        if frame.start_with?("LZ4A")
          count += frame.byteslice(12, 4).unpack1("V")
        elsif !frame.start_with?("LZ4D")
          count += 1
        end
      end
      assert_equal expected, count
      frames
    end


    def zstd_test_dict
      require "zrip"

      trainer = Zrip::DictTrainer.new(2048)
      200.times do
        trainer.add_sample("omq-omq-omq-omq-omq-omq-shared-prefix\n")
      end
      trainer.train.b
    rescue LoadError
      skip "zrip not available"
    end


    describe "lifecycle promises" do
      it "resolves peer_connected on handshake" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)

          refute push.peer_connected.resolved?
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait
          assert push.peer_connected.resolved?
        ensure
          push&.close
          pull&.close
        end
      end


      it "resolves subscriber_joined for PUB" do
        run_backend do
          pub = OMQ::PUB.new(backend: BACKEND)
          port = bind_port(pub)
          sub = OMQ::SUB.new(backend: BACKEND)
          sub.connect("tcp://127.0.0.1:#{port}")
          sub.subscribe("test")
          pub.subscriber_joined.wait
          assert pub.subscriber_joined.resolved?
        ensure
          pub&.close
          sub&.close
        end
      end
    end


    describe "CURVE encryption" do
      it "encrypts end-to-end between Rust sockets" do
        require "nuckle"
        require "protocol/zmtp/mechanism/curve"
        crypto = Nuckle
        server_sec = crypto::PrivateKey.generate
        server_pub = server_sec.public_key
        client_sec = crypto::PrivateKey.generate
        client_pub = client_sec.public_key

        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          pull.mechanism = Protocol::ZMTP::Mechanism::Curve.server(
            public_key: server_pub.to_s, secret_key: server_sec.to_s, crypto: crypto,
          )
          port = bind_port(pull)

          push = OMQ::PUSH.new(backend: BACKEND)
          push.mechanism = Protocol::ZMTP::Mechanism::Curve.client(
            server_key: server_pub.to_s, public_key: client_pub.to_s,
            secret_key: client_sec.to_s, crypto: crypto,
          )
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push << "encrypted"
          assert_equal ["encrypted"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end


      it "interops: Rust CURVE server, Ruby CURVE client" do
        skip_without_ruby_backend

        require "nuckle"
        require "protocol/zmtp/mechanism/curve"
        crypto = Nuckle
        server_sec = crypto::PrivateKey.generate
        server_pub = server_sec.public_key
        client_sec = crypto::PrivateKey.generate
        client_pub = client_sec.public_key

        run_backend do
          pull = OMQ::PULL.new(backend: :rust)
          pull.mechanism = Protocol::ZMTP::Mechanism::Curve.server(
            public_key: server_pub.to_s, secret_key: server_sec.to_s, crypto: crypto,
          )
          port = bind_port(pull)

          push = OMQ::PUSH.new(backend: :ruby)
          push.mechanism = Protocol::ZMTP::Mechanism::Curve.client(
            server_key: server_pub.to_s, public_key: client_pub.to_s,
            secret_key: client_sec.to_s, crypto: crypto,
          )
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          push << "cross-curve"
          assert_equal ["cross-curve"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "inproc transport" do
      it "uses the native Rust inproc endpoint" do
        run_backend do
          endpoint = "inproc://rust-inproc-#{object_id}"
          pull = OMQ::PULL.new(backend: BACKEND)
          pull.bind(endpoint)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect(endpoint)
          push.peer_connected.wait

          push << "inproc-msg"
          assert_equal ["inproc-msg"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "IPC transport" do
      # An XPUB that reports every subscribe, so a test can publish once each
      # forked subscriber's subscription arrived.
      #
      def fork_subscribers_pub(endpoint)
        pub              = OMQ::XPUB.new(backend: BACKEND)
        pub.linger       = 0
        pub.recv_timeout = 3
        pub.xpub_verbose = true
        pub.bind(endpoint)
        pub
      end


      it "sends over Unix socket" do
        run_backend do
          path = "/tmp/omq-rust-test-#{$$}.sock"
          pull = OMQ::PULL.new(backend: BACKEND)
          pull.bind("ipc://#{path}")
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("ipc://#{path}")
          push.peer_connected.wait

          push << "ipc-msg"
          assert_equal ["ipc-msg"], pull.receive
        ensure
          push&.close
          pull&.close
          File.delete(path) rescue nil
        end
      end


      it "delivers PUB/SUB after forking with a background reactor" do
        skip "fork unavailable" unless Process.respond_to?(:fork)

        n = 6
        path = "/tmp/omq-rust-pubsub-fork-#{$$}.sock"
        endpoint = "ipc://#{path}"
        ready_r, ready_w = IO.pipe
        result_r, result_w = IO.pipe
        children = []
        pub = fork_subscribers_pub(endpoint)

        n.times do |i|
          children << fork do
            ready_r.close
            result_r.close
            child = nil

            begin
              child = OMQ::SUB.new(backend: BACKEND)
              child.linger = 0
              child.read_timeout = 3
              child.connect(endpoint)
              child.subscribe("")
              ready_w.write("R")
              result_w.write("#{i}:#{child.receive.first}\n")
            rescue => error
              result_w.write("#{i}:ERR #{error.class}: #{error.message}\n") rescue nil
            ensure
              child&.close
              ready_w.close rescue nil
              result_w.close rescue nil
              exit! 0
            end
          end
        end

        ready_w.close
        result_w.close
        assert_equal "R" * n, Timeout.timeout(3) { ready_r.read(n) }

        n.times { assert_equal ["\x01".b], pub.receive }
        10.times { |i| pub << "msg-#{i}" }

        result = +""
        Timeout.timeout(5) do
          result << result_r.readpartial(1024) while result.lines.size < n
        end

        lines = result.lines
        assert_equal n, lines.size
        lines.each do |line|
          assert_match(/^\d+:msg-\d+$/, line.chomp)
        end
      ensure
        children&.each do |pid|
          Process.kill("KILL", pid) rescue nil
          Process.wait(pid) rescue nil
        end
        pub&.close
        ready_r&.close rescue nil
        ready_w&.close rescue nil
        result_r&.close rescue nil
        result_w&.close rescue nil
        File.delete(path) rescue nil
      end


      it "delivers to forked IPC subscribers using constructor subscriptions" do
        skip "fork unavailable" unless Process.respond_to?(:fork)

        n = 6
        path = "/tmp/omq-rust-pubsub-constructor-fork-#{$$}.sock"
        endpoint = "ipc://#{path}"
        ready_r, ready_w = IO.pipe
        result_r, result_w = IO.pipe
        children = []
        pub = fork_subscribers_pub(endpoint)

        n.times do |i|
          children << fork do
            ready_r.close
            result_r.close
            child = nil

            begin
              child = OMQ::SUB.connect(endpoint, subscribe: "", backend: BACKEND)
              child.linger = 0
              child.read_timeout = 3
              ready_w.write("R")
              result_w.write("#{i}:#{child.receive.first}\n")
            rescue => error
              result_w.write("#{i}:ERR #{error.class}: #{error.message}\n") rescue nil
            ensure
              child&.close
              ready_w.close rescue nil
              result_w.close rescue nil
              exit! 0
            end
          end
        end

        ready_w.close
        result_w.close
        assert_equal "R" * n, Timeout.timeout(3) { ready_r.read(n) }

        n.times { assert_equal ["\x01".b], pub.receive }
        10.times { |i| pub << "msg-#{i}" }

        result = +""
        Timeout.timeout(5) do
          result << result_r.readpartial(1024) while result.lines.size < n
        end

        lines = result.lines
        assert_equal n, lines.size
        lines.each do |line|
          assert_match(/^\d+:msg-\d+$/, line.chomp)
        end
      ensure
        children&.each do |pid|
          Process.kill("KILL", pid) rescue nil
          Process.wait(pid) rescue nil
        end
        pub&.close
        ready_r&.close rescue nil
        ready_w&.close rescue nil
        result_r&.close rescue nil
        result_w&.close rescue nil
        File.delete(path) rescue nil
      end
    end


    describe "large messages" do
      it "handles 1 MiB payload" do
        run_backend do
          pull = OMQ::PULL.new(backend: BACKEND)
          port = bind_port(pull)
          push = OMQ::PUSH.new(backend: BACKEND)
          push.connect("tcp://127.0.0.1:#{port}")
          push.peer_connected.wait

          big = "X" * (1024 * 1024)
          push << big
          msg = pull.receive
          assert_equal big.bytesize, msg.first.bytesize
        ensure
          push&.close
          pull&.close
        end
      end
    end
  end
end
