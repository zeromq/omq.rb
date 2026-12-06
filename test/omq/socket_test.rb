# frozen_string_literal: true

require_relative "../test_helper"

class OMQSocketTest < Minitest::Spec
  describe OMQ::Socket do
    before { OMQ::Transport::Inproc.reset! }

    describe "#inspect" do
      it "includes class name and bound endpoints" do
        Async do
          rep = OMQ::REP.bind("ruby://inspect-test")
          s = rep.inspect
          assert_match(/OMQ::REP/, s)
          assert_match(/ruby:\/\/inspect-test/, s)
        ensure
          rep&.close
        end
      end

      it "shows empty bound list before bind/connect" do
        Async do
          rep = OMQ::REP.new
          assert_match(/bound=\[\]/, rep.inspect)
        ensure
          rep&.close
        end
      end
    end

    describe "ØMQ alias" do
      it "is the same as OMQ" do
        assert_equal OMQ, ØMQ
        assert_equal OMQ::REQ, ØMQ::REQ
        assert_equal OMQ::PUB, ØMQ::PUB
      end
    end

    describe "options" do
      it "exposes every core option through socket accessors" do
        socket = OMQ::PUSH.new
        mechanism = Protocol::ZMTP::Mechanism::Null.new

        options = {
          send_hwm: 10,
          recv_hwm: 11,
          linger: 0,
          identity: "sock-1",
          read_timeout: 0.1,
          write_timeout: 0.2,
          router_mandatory: true,
          reconnect_interval: 0.3,
          heartbeat_interval: 0.4,
          heartbeat_ttl: 0.5,
          heartbeat_timeout: 0.6,
          max_message_size: 42,
          max_message_parts: 16,
          max_peer_subscriptions: 32,
          conflate: true,
          xpub_verbose: true,
          xpub_verboser: true,
          sndbuf: 1024,
          rcvbuf: 2048,
          tcp_keepalive: true,
          tcp_keepalive_idle: 60,
          tcp_keepalive_interval: 10,
          tcp_keepalive_count: 4,
          on_mute: :drop_newest,
          mechanism: mechanism,
        }

        options.each do |name, value|
          socket.public_send("#{name}=", value)

          assert_equal value, socket.public_send(name)
        end

        socket.recv_timeout = 0.7
        socket.send_timeout = 0.8

        assert_equal 0.7, socket.recv_timeout
        assert_equal 0.7, socket.read_timeout
        assert_equal 0.8, socket.send_timeout
        assert_equal 0.8, socket.write_timeout
      ensure
        socket&.close
      end


      it "applies SUB constructor subscription before connecting" do
        events = []
        engine_class = Class.new do
          define_singleton_method(:events) { events }

          def initialize(_socket_type, _options)
          end

          def capture_parent_task(parent: nil)
          end

          def connect(endpoint, **)
            self.class.events << [:connect, endpoint]
          end

          def subscribe(prefix)
            self.class.events << [:subscribe, prefix]
          end

          def closed?
            false
          end

          def close
          end
        end
        OMQ::Backend.register(:sub_order_test, engine_class)

        Async do
          socket = OMQ::SUB.connect("ipc://sub-order-test", subscribe: "", backend: :sub_order_test)
        ensure
          socket&.close
        end

        assert_equal [
          [:subscribe, ""],
          [:connect, "ipc://sub-order-test"],
        ], events
      end
    end

    describe "after close" do
      it "closes a socket that never bound or connected" do
        socket = OMQ::PUSH.new
        socket.close

        assert socket.closed?
        assert_raises(OMQ::SocketClosedError) { socket.bind("tcp://127.0.0.1:0") }
        assert_raises(OMQ::SocketClosedError) { socket.connect("tcp://127.0.0.1:1") }
        assert_raises(OMQ::SocketClosedError) { socket << "late" }
      end


      it "refuses bind, connect and send, and receives nil" do
        Async do
          pull = OMQ::PULL.bind("tcp://127.0.0.1:0")
          push = OMQ::PUSH.new(linger: 0)
          push.connect("tcp://127.0.0.1:1")
          pull.close
          push.close

          assert_raises(OMQ::SocketClosedError) { pull.bind("tcp://127.0.0.1:0") }
          assert_raises(OMQ::SocketClosedError) { push.connect("tcp://127.0.0.1:1") }
          assert_raises(OMQ::SocketClosedError) { push << "late" }
          assert_nil pull.receive
        end
      end


      it "wakes a fiber blocked in #receive with nil" do
        Async do |task|
          pull   = OMQ::PULL.bind("tcp://127.0.0.1:0")
          reader = task.async { pull.receive }

          task.yield
          pull.close

          assert_nil reader.wait
        ensure
          reader&.stop
        end
      end


      it "ends an #each loop when the socket closes" do
        Async do |task|
          pull   = OMQ::PULL.bind("inproc://socket-each-close")
          push   = OMQ::PUSH.connect("inproc://socket-each-close")
          seen   = []
          reader = task.async { pull.each { |msg| seen << msg.first } }

          push << "one"
          task.yield until seen.size == 1
          pull.close
          reader.wait

          assert_equal ["one"], seen
        ensure
          reader&.stop
          push&.close
        end
      end


      it "raises SocketClosedError in a fiber blocked in #send at HWM" do
        Async do |task|
          push = OMQ::PUSH.new(linger: 0)
          push.send_hwm = 1
          push.connect("tcp://127.0.0.1:1")
          writer = task.async do
            loop { push << "x" }
          end

          task.yield
          push.close

          assert_raises(OMQ::SocketClosedError) { writer.wait }
        ensure
          writer&.stop
        end
      end
    end


    describe "empty and binary messages" do
      it "handles empty string message" do
        Async do
          pull = OMQ::PULL.bind("ruby://empty-msg")
          push = OMQ::PUSH.connect("ruby://empty-msg")

          push.send("")
          msg = pull.receive
          assert_equal [""], msg
        ensure
          push&.close
          pull&.close
        end
      end

      it "handles binary data with all 256 byte values" do
        Async do
          pull = OMQ::PULL.bind("ruby://binary-msg")
          push = OMQ::PUSH.connect("ruby://binary-msg")

          binary = (0..255).map(&:chr).join.b
          push.send(binary)
          msg = pull.receive
          assert_equal [binary], msg
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "#last_endpoint" do
      it "is what the last bind or connect returned, also for .bind" do
        Async do
          pull = OMQ::PULL.bind("tcp://127.0.0.1:0")
          port = pull.last_endpoint.port
          assert_operator port, :>, 0

          push = OMQ::PUSH.new
          assert_nil push.last_endpoint

          uri = push.connect("tcp://127.0.0.1:#{port}")
          assert_equal uri, push.last_endpoint
        ensure
          push&.close
          pull&.close
        end
      end


      it "can be passed back to connect, disconnect and unbind" do
        Async do
          pull        = OMQ::PULL.bind("tcp://127.0.0.1:0")
          pull.linger = 0
          push        = OMQ::PUSH.new
          push.linger = 0

          push.connect(pull.last_endpoint)
          push << "x"
          assert_equal ["x"], pull.receive

          push.disconnect(pull.last_endpoint)
          pull.unbind(pull.last_endpoint)

          assert_equal 0, push.connection_count
          assert_empty pull.engine.listeners
        ensure
          push&.close
          pull&.close
        end
      end
    end


    it "raises a clear error when a socket that can't send is asked to" do
      pull  = OMQ::PULL.new
      error = assert_raises(NoMethodError) { pull.send("hello") }

      assert_match(/OMQ::PULL sockets can't send/, error.message)
      assert_equal "OMQ::PULL", pull.__send__(:class).name
    ensure
      pull&.close
    end


    describe "per-call timeout" do
      it "receives with timeout: 0 at once, or raises with nothing queued" do
        Async do
          pull = OMQ::PULL.bind("inproc://dontwait-recv")
          push = OMQ::PUSH.connect("inproc://dontwait-recv")

          assert_raises(IO::TimeoutError) { pull.receive(timeout: 0) }

          push << "x"
          pull.wait_readable(1)
          assert_equal ["x"], pull.receive(timeout: 0)
        ensure
          push&.close
          pull&.close
        end
      end


      it "sends with timeout: 0, or raises when the send would block" do
        Async do
          push = OMQ::PUSH.new(send_hwm: 1, linger: 0)
          push.bind("tcp://127.0.0.1:0")

          push.send("a", timeout: 0)
          assert_raises(IO::TimeoutError) { push.send("b", timeout: 0) }
        ensure
          push&.close
        end
      end


      it "overrides read_timeout, and nil waits forever" do
        Async do |task|
          pull = OMQ::PULL.bind("inproc://dontwait-override")
          push = OMQ::PUSH.connect("inproc://dontwait-override")
          pull.read_timeout = 0.01

          task.async do
            sleep 0.05
            push << "late"
          end

          assert_equal ["late"], pull.receive(timeout: nil)
        ensure
          push&.close
          pull&.close
        end
      end
    end
  end
end
