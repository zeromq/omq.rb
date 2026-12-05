# frozen_string_literal: true

require_relative "../test_helper"

class OMQBackendLibzmqLibzmqTest < Minitest::Spec
  describe "libzmq backend" do
    before { skip "libzmq not available" unless OMQ_LIBZMQ_AVAILABLE }

    it "PUSH/PULL over TCP" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port
        refute_nil port
        assert port > 0

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        push.send("hello libzmq")
        msg = pull.receive
        assert_equal ["hello libzmq"], msg
      ensure
        push&.close
        pull&.close
      end
    end

    it "returns abstract namespace URIs that keep the @" do
      skip "abstract namespace only on Linux" unless RUBY_PLATFORM =~ /linux/

      Async do
        endpoint = "ipc://@omq-test-libzmq-uri-#{$$}"
        pull     = OMQ::PULL.new(backend: :libzmq)
        push     = OMQ::PUSH.new(backend: :libzmq)
        bound    = pull.bind(endpoint)
        assert_equal endpoint, bound.to_s

        assert_equal endpoint, push.connect(bound.to_s).to_s
        push.send("via the bound URI")
        assert_equal ["via the bound URI"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end

    it "stop drops queued sends instead of lingering on them" do
      skip "abstract namespace only on Linux" unless RUBY_PLATFORM =~ /linux/

      Async do
        endpoint = "ipc://@omq-test-libzmq-stop-#{$$}"
        push     = OMQ::PUSH.new(backend: :libzmq, linger: 30)
        push.connect(endpoint)

        push.send("dropped")
        push.stop
        pull              = OMQ::PULL.new(backend: :libzmq)
        pull.recv_timeout = 0.5
        pull.bind(endpoint)

        assert push.closed?
        assert_raises(IO::TimeoutError) { pull.receive }
      ensure
        pull&.close
      end
    end


    it "stop cuts short a close that lingers on queued sends" do
      skip "abstract namespace only on Linux" unless RUBY_PLATFORM =~ /linux/

      Async do |task|
        push = OMQ::PUSH.new(backend: :libzmq, linger: 30, send_hwm: 1)
        push.connect("ipc://@omq-test-libzmq-stop-close-#{$$}")
        5.times { |i| push.send("queued #{i}") }

        closer = task.async { push.close }
        push.stop

        task.with_timeout(5) { closer.wait }
        assert push.closed?
      end
    end


    it "waits for a message with wait_readable and leaves it for receive" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port
        push = OMQ::PUSH.new(backend: :libzmq)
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


    it "REQ/REP over TCP" do
      Async do
        rep = OMQ::REP.new(backend: :libzmq)
        port = rep.bind("tcp://127.0.0.1:0").port

        req = OMQ::REQ.new(backend: :libzmq)
        req.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        req.send("request")
        assert_equal ["request"], rep.receive

        rep.send("reply")
        assert_equal ["reply"], req.receive
      ensure
        req&.close
        rep&.close
      end
    end

    it "PAIR over TCP" do
      Async do
        server = OMQ::PAIR.new(backend: :libzmq)
        port = server.bind("tcp://127.0.0.1:0").port

        client = OMQ::PAIR.new(backend: :libzmq)
        client.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        client.send("hello")
        assert_equal ["hello"], server.receive

        server.send("world")
        assert_equal ["world"], client.receive
      ensure
        client&.close
        server&.close
      end
    end

    it "PUB/SUB with topic filtering" do
      Async do
        pub = OMQ::PUB.new(backend: :libzmq)
        port = pub.bind("tcp://127.0.0.1:0").port

        sub = OMQ::SUB.new(subscribe: "weather.", backend: :libzmq)
        sub.connect("tcp://127.0.0.1:#{port}")
        sleep 0.03

        pub.send("weather.rain")
        pub.send("sports.goal")   # should be filtered out
        pub.send("weather.sun")

        assert_equal ["weather.rain"], sub.receive
        assert_equal ["weather.sun"], sub.receive
      ensure
        sub&.close
        pub&.close
      end
    end

    it "passes xpub_verbose to libzmq" do
      Async do
        xpub = OMQ::XPUB.new(backend: :libzmq)
        xpub.xpub_verbose = true
        port = xpub.bind("tcp://127.0.0.1:0").port

        subs = 2.times.map { OMQ::SUB.connect("tcp://127.0.0.1:#{port}", subscribe: "news.") }
        assert_equal [["\x01news.".b]] * 2, 2.times.map { xpub.receive }
      ensure
        subs&.each(&:close)
        xpub&.close
      end
    end


    it "hands a ROUTER identity over to a newer peer" do
      Async do
        router = OMQ::ROUTER.new(backend: :libzmq, linger: 0)
        port   = router.bind("tcp://127.0.0.1:0").port

        old_peer = OMQ::DEALER.new(linger: 0)
        old_peer.identity           = "worker"
        old_peer.reconnect_interval = 60
        old_peer.connect("tcp://127.0.0.1:#{port}")
        old_peer << "from old"
        assert_equal ["worker", "from old"], router.receive

        new_peer = OMQ::DEALER.new(linger: 0)
        new_peer.identity = "worker"
        new_peer.connect("tcp://127.0.0.1:#{port}")
        new_peer << "from new"
        assert_equal ["worker", "from new"], router.receive

        router << ["worker", "reply"]
        assert_equal ["reply"], new_peer.receive
      ensure
        old_peer&.close
        new_peer&.close
        router&.close
      end
    end


    it "passes the TCP keepalive options to libzmq" do
      Async do
        push = OMQ::PUSH.new(backend: :libzmq, linger: 0)
        push.tcp_keepalive          = true
        push.tcp_keepalive_idle     = 30
        push.tcp_keepalive_interval = 5
        push.tcp_keepalive_count    = 3
        push.connect("tcp://127.0.0.1:1")

        native = OMQ::Backend::Libzmq::Native
        got    = [native::ZMQ_TCP_KEEPALIVE, native::ZMQ_TCP_KEEPALIVE_IDLE, native::ZMQ_TCP_KEEPALIVE_INTVL, native::ZMQ_TCP_KEEPALIVE_CNT].map do |option|
          push.engine.__send__(:get_int_option, option)
        end
        assert_equal [1, 30, 5, 3], got
      ensure
        push&.close
      end
    end


    it "PUB/SUB subscribe to everything" do
      Async do
        pub = OMQ::PUB.new(backend: :libzmq)
        port = pub.bind("tcp://127.0.0.1:0").port

        sub = OMQ::SUB.new(subscribe: "", backend: :libzmq)
        sub.connect("tcp://127.0.0.1:#{port}")
        sleep 0.03

        pub.send("any topic")
        assert_equal ["any topic"], sub.receive
      ensure
        sub&.close
        pub&.close
      end
    end

    it "multipart messages" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        push.send(["part1", "part2", "part3"])
        assert_equal ["part1", "part2", "part3"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end

    it "empty frame in multipart" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        push.send(["identity", "", "body"])
        msg = pull.receive
        assert_equal 3, msg.size
        assert_equal "identity", msg[0]
        assert_equal "", msg[1]
        assert_equal "body", msg[2]
      ensure
        push&.close
        pull&.close
      end
    end

    it "binary data preserved" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        binary = (0..255).map(&:chr).join.b
        push.send(binary)
        msg = pull.receive
        assert_equal [binary], msg
      ensure
        push&.close
        pull&.close
      end
    end

    it "large messages (64 KB)" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        big = "X" * 65_536
        push.send(big)
        msg = pull.receive
        assert_equal [big], msg
        assert_equal 65_536, msg.first.bytesize
      ensure
        push&.close
        pull&.close
      end
    end

    it "many messages without deadlock" do
      Async do
        pull = OMQ::PULL.new(backend: :libzmq)
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        n = 5000
        100.times do
          push << "warmup"
          pull.receive
        end

        sender = Async { n.times { |i| push << "msg-#{i}" } }
        n.times { pull.receive }
        sender.wait
      ensure
        push&.close
        pull&.close
      end
    end

    it "over IPC" do
      Async do
        addr = "ipc:///tmp/omq_libzmq_test_#{$$}.sock"

        pull = OMQ::PULL.new(backend: :libzmq)
        pull.bind(addr)

        push = OMQ::PUSH.new(backend: :libzmq)
        push.connect(addr)
        sleep 0.01

        push.send("ipc msg")
        assert_equal ["ipc msg"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end

    it "DEALER/ROUTER with identity" do
      Async do
        router = OMQ::ROUTER.new(backend: :libzmq)
        port = router.bind("tcp://127.0.0.1:0").port

        dealer = OMQ::DEALER.new(backend: :libzmq)
        dealer.identity = "worker-1"
        dealer.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        dealer.send("hello from dealer")
        msg = router.receive
        # ROUTER prepends the sender identity frame
        assert_equal "worker-1", msg[0]
        assert msg.size >= 2
      ensure
        dealer&.close
        router&.close
      end
    end

    it "multiple REQ/REP roundtrips" do
      Async do
        rep = OMQ::REP.new(backend: :libzmq)
        port = rep.bind("tcp://127.0.0.1:0").port

        req = OMQ::REQ.new(backend: :libzmq)
        req.connect("tcp://127.0.0.1:#{port}")
        sleep 0.01

        20.times do |i|
          req.send("request-#{i}")
          assert_equal ["request-#{i}"], rep.receive
          rep.send("reply-#{i}")
          assert_equal ["reply-#{i}"], req.receive
        end
      ensure
        req&.close
        rep&.close
      end
    end

    it "backend: :ruby is default (nil)" do
      Async do
        push_default = OMQ::PUSH.new
        push_ruby    = OMQ::PUSH.new(backend: :ruby)
        # Both should use the native Ruby engine
        assert_instance_of OMQ::Engine, push_default.engine
        assert_instance_of OMQ::Engine, push_ruby.engine
      ensure
        push_default&.close
        push_ruby&.close
      end
    end

    it "backend: :libzmq uses libzmq engine" do
      Async do
        push = OMQ::PUSH.new(backend: :libzmq)
        assert_instance_of OMQ::Backend::Libzmq::Engine, push.engine
      ensure
        push&.close
      end
    end

    it "raises on unknown backend" do
      assert_raises(ArgumentError) { OMQ::PUSH.new(backend: :bogus) }
    end

    it "bricks the socket when the I/O thread dies" do
      Async do
        push = OMQ::PUSH.new(backend: :libzmq)
        engine = push.engine
        def engine.drain_sends = raise("libzmq boom")

        push << "trigger"

        err = nil
        deadline = Async::Clock.now + 1.0
        until err
          begin
            push << "again"
          rescue OMQ::SocketDeadError => e
            err = e
          end

          raise "socket did not brick" if Async::Clock.now >= deadline

          sleep 0.01
        end

        assert_match(/PUSH/, err.message)
        assert_kind_of RuntimeError, err.cause
        assert_equal "libzmq boom", err.cause.message
        assert_raises(OMQ::SocketDeadError) { push << "third" }
      ensure
        push&.close
      end
    end

    it "wakes a waiting command when command processing dies" do
      Async do
        push = OMQ::PUSH.new(backend: :libzmq)
        push.identity = "peer"
        engine = push.engine
        def engine.set_bytes_option(*) = raise("cmd boom")

        err = assert_raises(OMQ::SocketDeadError) do
          push.bind("tcp://127.0.0.1:0")
        end

        assert_match(/PUSH/, err.message)
        assert_kind_of RuntimeError, err.cause
        assert_equal "cmd boom", err.cause.message
        assert_raises(OMQ::SocketDeadError) { push << "again" }
      ensure
        push&.close
      end
    end

    describe "errno mapping" do
      it "bind to a busy TCP port raises Errno::EADDRINUSE (same as pure Ruby)" do
        Async do
          holder = OMQ::PULL.new(backend: :libzmq)
          port = holder.bind("tcp://127.0.0.1:0").port

          clash = OMQ::PULL.new(backend: :libzmq)
          error = assert_raises(Errno::EADDRINUSE) { clash.bind("tcp://127.0.0.1:#{port}") }
          assert_kind_of SystemCallError, error
        ensure
          clash&.close
          holder&.close
        end
      end

      it "connect to a bogus endpoint raises a SystemCallError (not RuntimeError)" do
        Async do
          push = OMQ::PUSH.new(backend: :libzmq)
          error = assert_raises(SystemCallError) { push.connect("tcp://not a valid endpoint") }
          refute_equal SystemCallError, error.class  # expect a specific Errno::X subclass
        ensure
          push&.close
        end
      end
    end
  end
end
