# frozen_string_literal: true

require_relative "../../test_helper"

class OMQTransportTCPTest < Minitest::Spec
  describe "TCP transport" do
    # A socket bound to a port and connected to that same port opens a TCP
    # connection to itself.
    def self_connected_socket
      sock = ::Socket.new(:INET, :STREAM)
      sock.bind(Addrinfo.tcp("127.0.0.1", 0))
      sock.connect(sock.local_address)

      sock
    end


    it "advertises Protocol::ZMTP::Connection as its connection_class" do
      assert_equal Protocol::ZMTP::Connection, OMQ::Transport::TCP.connection_class
    end


    it "PAIR over TCP with ephemeral port" do
      Async do
        server = OMQ::PAIR.new
        port = server.bind("tcp://127.0.0.1:0").port
        refute_nil port
        assert port > 0

        client = OMQ::PAIR.connect("tcp://127.0.0.1:#{port}")

        client.send("hello tcp")
        msg = server.receive
        assert_equal ["hello tcp"], msg

        server.send("reply tcp")
        msg = client.receive
        assert_equal ["reply tcp"], msg
      ensure
        client&.close
        server&.close
      end
    end

    it "REQ/REP over TCP" do
      Async do
        rep = OMQ::REP.new
        port = rep.bind("tcp://127.0.0.1:0").port

        req = OMQ::REQ.connect("tcp://127.0.0.1:#{port}")

        req.send("request")
        request = rep.receive
        assert_equal ["request"], request

        rep.send("reply")
        reply = req.receive
        assert_equal ["reply"], reply
      ensure
        req&.close
        rep&.close
      end
    end

    it "PUSH/PULL over TCP" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")

        push.send("pipeline msg")
        msg = pull.receive
        assert_equal ["pipeline msg"], msg
      ensure
        push&.close
        pull&.close
      end
    end

    it "applies sndbuf and rcvbuf to dialed and accepted connections" do
      Async do
        pull = OMQ::PULL.new
        pull.sndbuf = 65_536
        pull.rcvbuf = 65_536
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new
        push.sndbuf = 65_536
        push.rcvbuf = 65_536
        push.connect("tcp://127.0.0.1:#{port}")

        push.send("buffered")
        assert_equal ["buffered"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "applies TCP keepalive options to dialed and accepted connections" do
      Async do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new

        [pull, push].each do |socket|
          socket.tcp_keepalive          = true
          socket.tcp_keepalive_idle     = 30
          socket.tcp_keepalive_interval = 5
          socket.tcp_keepalive_count    = 3
        end

        port = pull.bind("tcp://127.0.0.1:0").port
        push.connect("tcp://127.0.0.1:#{port}")
        wait_connected(push, pull)

        [pull, push].each do |socket|
          sock = socket.engine.connections.keys.first.io.io

          assert sock.getsockopt(::Socket::SOL_SOCKET, ::Socket::SO_KEEPALIVE).bool
          assert_equal 30, sock.getsockopt(::Socket::IPPROTO_TCP, ::Socket.const_get(OMQ::Transport::TCP::KEEPALIVE_IDLE)).int
          assert_equal 5, sock.getsockopt(::Socket::IPPROTO_TCP, ::Socket::TCP_KEEPINTVL).int
          assert_equal 3, sock.getsockopt(::Socket::IPPROTO_TCP, ::Socket::TCP_KEEPCNT).int
        end
      ensure
        push&.close
        pull&.close
      end
    end


    it "keeps accepting after a transient accept error" do
      Async do
        pull = OMQ::PULL.new
        pull.reconnect_interval = RECONNECT_INTERVAL
        events = []
        pull.monitor { |event| events << event.type }
        port   = pull.bind("tcp://127.0.0.1:0").port
        server = pull.instance_variable_get(:@engine).listeners.values.first.servers.first

        # The accept after the first client fails once with EMFILE.
        original = server.method(:accept)
        failed   = false
        server.define_singleton_method(:accept) do |*args|
          unless failed
            failed = true
            raise Errno::EMFILE
          end

          original.call(*args)
        end

        first = OMQ::PUSH.new(linger: 0)
        first.connect("tcp://127.0.0.1:#{port}")
        first << "first"
        assert_equal ["first"], pull.receive

        second = OMQ::PUSH.new(linger: 0)
        second.connect("tcp://127.0.0.1:#{port}")
        second << "second"
        assert_equal ["second"], pull.receive
        assert_includes events, :accept_failed
      ensure
        second&.close
        first&.close
        pull&.close
      end
    end


    it "drops a dial that connected to itself and dials again" do
      skip "TCP self-connect needs Linux" unless RUBY_PLATFORM.include?("linux")

      Async do
        server = OMQ::PAIR.new(linger: 0)
        port   = server.bind("tcp://127.0.0.1:0").port

        # The first dial returns a socket connected to itself, as a dial to
        # a free local port can when it gets that port as its source.
        itself   = self_connected_socket
        original = ::Socket.method(:tcp)
        dials    = 0

        ::Socket.define_singleton_method(:tcp) do |*args, **kwargs|
          dials += 1
          dials > 1 ? original.call(*args, **kwargs) : itself
        end

        client = OMQ::PAIR.new(linger: 0)
        client.reconnect_interval = RECONNECT_INTERVAL
        client.connect("tcp://127.0.0.1:#{port}")

        client << "hello"
        assert_equal ["hello"], server.receive
        assert_equal 2, dials
      ensure
        ::Socket.define_singleton_method(:tcp, original) if original
        client&.close
        server&.close
      end
    end


    it "refuses a socket connected to itself when closing it fails" do
      skip "TCP self-connect needs Linux" unless RUBY_PLATFORM.include?("linux")

      sock  = self_connected_socket
      close = sock.method(:close)

      sock.define_singleton_method(:close) do
        close.call
        raise Errno::EIO
      end

      assert_raises(Errno::ECONNREFUSED) { OMQ::Transport::TCP.reject_self_connect!(sock) }
      assert sock.closed?
    end


    it "keeps a dialed socket connected to a listener" do
      server = ::Socket.tcp_server_sockets("127.0.0.1", 0).first
      sock   = ::Socket.tcp("127.0.0.1", server.local_address.ip_port)

      assert_nil OMQ::Transport::TCP.reject_self_connect!(sock)
      refute sock.closed?
    ensure
      sock&.close
      server&.close
    end


    it "binds the wildcard port :* like :0" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:*").port
        assert_operator port, :>, 0

        push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
        push << "wildcard"
        assert_equal ["wildcard"], pull.receive

        assert_operator pull.bind("tcp://*:*").port, :>, 0
        assert_operator pull.bind("tcp://[::1]:*").port, :>, 0 if Socket.ip_address_list.any?(&:ipv6_loopback?)
      ensure
        push&.close
        pull&.close
      end
    end


    describe "endpoint checks" do
      it "rejects an endpoint without a port" do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        assert_raises(ArgumentError) { pull.bind("tcp://127.0.0.1") }
        assert_raises(ArgumentError) { push.connect("tcp://127.0.0.1") }
      ensure
        push&.close
        pull&.close
      end


      it "rejects a port above 65535" do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        assert_raises(ArgumentError) { pull.bind("tcp://127.0.0.1:70000") }
        assert_raises(ArgumentError) { push.connect("tcp://127.0.0.1:70000") }
      ensure
        push&.close
        pull&.close
      end


      it "rejects a connect to port 0" do
        push = OMQ::PUSH.new
        assert_raises(ArgumentError) { push.connect("tcp://127.0.0.1:0") }
      ensure
        push&.close
      end


      it "retries a host that doesn't resolve instead of raising" do
        Async do
          push = OMQ::PUSH.new(linger: 0)
          push.reconnect_interval = RECONNECT_INTERVAL

          retried = Async::Promise.new
          push.monitor do |event|
            retried.resolve(event.detail[:error]) if event.type == :connect_retried
          end

          push.connect("tcp://omq-test.invalid:5555")
          assert_kind_of OMQ::RESOLUTION_ERROR, retried.wait
        ensure
          push&.close
        end
      end
    end


    describe "host normalization" do
      it "normalize_bind_host maps * to nil (dual-stack wildcard)" do
        assert_nil OMQ::Transport::TCP.normalize_bind_host("*")
      end

      it "normalize_bind_host maps empty/nil to loopback_host" do
        lb = OMQ::Transport::TCP.loopback_host
        assert_equal lb, OMQ::Transport::TCP.normalize_bind_host("")
        assert_equal lb, OMQ::Transport::TCP.normalize_bind_host(nil)
      end


      it "normalize_bind_host leaves localhost to the resolver" do
        assert_equal "localhost", OMQ::Transport::TCP.normalize_bind_host("localhost")
      end

      it "normalize_bind_host passes through explicit addresses" do
        assert_equal "0.0.0.0", OMQ::Transport::TCP.normalize_bind_host("0.0.0.0")
        assert_equal "::",      OMQ::Transport::TCP.normalize_bind_host("::")
        assert_equal "10.1.2.3", OMQ::Transport::TCP.normalize_bind_host("10.1.2.3")
      end

      it "normalize_connect_host maps *, empty, nil to loopback_host" do
        lb = OMQ::Transport::TCP.loopback_host
        assert_equal lb, OMQ::Transport::TCP.normalize_connect_host("*")
        assert_equal lb, OMQ::Transport::TCP.normalize_connect_host("")
        assert_equal lb, OMQ::Transport::TCP.normalize_connect_host(nil)
        assert_equal "localhost", OMQ::Transport::TCP.normalize_connect_host("localhost")
      end

      it "normalize_connect_host passes through real hostnames" do
        assert_equal "example.com", OMQ::Transport::TCP.normalize_connect_host("example.com")
        assert_equal "127.0.0.1",   OMQ::Transport::TCP.normalize_connect_host("127.0.0.1")
      end

      it "loopback_host returns ::1 or 127.0.0.1" do
        assert_includes ["::1", "127.0.0.1"], OMQ::Transport::TCP.loopback_host
      end
    end

    it "binds tcp://*:0 as dual-stack and accepts IPv4 and IPv6 loopback connects" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("tcp://*:0")
        port = uri.port
        assert_match %r{\Atcp://\*:\d+\z}, uri.to_s

        push4 = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
        push4.send("via-ipv4")
        assert_equal ["via-ipv4"], pull.receive

        push6 = OMQ::PUSH.connect("tcp://[::1]:#{port}")
        push6.send("via-ipv6")
        assert_equal ["via-ipv6"], pull.receive
      ensure
        push4&.close
        push6&.close
        pull&.close
      end
    end

    it "binds tcp://localhost on every address localhost resolves to" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://localhost:0").port

        addresses = Addrinfo.getaddrinfo("localhost", nil, nil, :STREAM).map(&:ip_address).uniq
        pushes    = addresses.map do |address|
          host = address.include?(":") ? "[#{address}]" : address
          OMQ::PUSH.connect("tcp://#{host}:#{port}").tap { |push| push << address }
        end

        assert_equal addresses.sort, addresses.size.times.map { pull.receive.first }.sort
      ensure
        pushes&.each(&:close)
        pull&.close
      end
    end


    it "binds tcp://localhost:0 and tcp://:0 to the preferred loopback family" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://localhost:0").port

        push = OMQ::PUSH.connect("tcp://localhost:#{port}")
        push.send("loopback msg")
        assert_equal ["loopback msg"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end

    it "connect normalizes tcp://localhost and tcp://: to loopback" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://*:0").port

        push_localhost = OMQ::PUSH.connect("tcp://localhost:#{port}")
        push_localhost.send("from-localhost")
        assert_equal ["from-localhost"], pull.receive

        push_empty = OMQ::PUSH.connect("tcp://:#{port}")
        push_empty.send("from-empty")
        assert_equal ["from-empty"], pull.receive
      ensure
        push_localhost&.close
        push_empty&.close
        pull&.close
      end
    end
  end
end
