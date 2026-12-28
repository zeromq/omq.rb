# frozen_string_literal: true

require_relative "../test_helper"

class OMQWaitTest < Minitest::Spec
  before { OMQ::Transport::Inproc.reset! }


  # A local TCP port nothing listens on, for now.
  def free_port
    TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
  end


  describe "#wait_readable" do
    it "waits up to the timeout and returns nil with nothing to receive" do
      Async do
        pull = OMQ::PULL.bind("inproc://wait-empty")
        t0   = Async::Clock.now

        assert_nil pull.wait_readable(0.05)
        assert_operator Async::Clock.now - t0, :>=, 0.05
      ensure
        pull&.close
      end
    end


    it "returns once a message arrives and leaves it for #receive, in order" do
      Async do |task|
        pull = OMQ::PULL.bind("inproc://wait-msg")
        push = OMQ::PUSH.connect("inproc://wait-msg")

        task.async do
          push << "a"
          push << "b"
        end

        assert_equal true, pull.wait_readable(1)
        assert_equal true, pull.wait_readable(0)
        assert_equal ["a"], pull.receive
        assert_equal ["b"], pull.receive
        assert_nil pull.wait_readable(0)
      ensure
        push&.close
        pull&.close
      end
    end


    it "works outside Async" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port
      assert_nil pull.wait_readable(0.05)

      push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
      push << "x"

      assert_equal true, pull.wait_readable(1)
      assert_equal ["x"], pull.receive
    ensure
      push&.close
      pull&.close
    end


    it "returns true once the socket closes, as #receive then returns nil" do
      Async do |task|
        pull   = OMQ::PULL.bind("inproc://wait-close")
        waiter = task.async { pull.wait_readable }

        task.yield
        pull.close

        assert_equal true, waiter.wait
        assert_nil pull.receive
      end
    end
  end


  describe "#wait_writable" do
    it "is true at once while the send queue has room" do
      Async do
        push = OMQ::PUSH.new(linger: 0)
        push.connect("tcp://127.0.0.1:#{free_port}")

        assert_equal true, push.wait_writable(0)
      ensure
        push&.close
      end
    end


    it "waits while the send queue is full, until a peer takes messages" do
      Async do
        port = free_port
        push = OMQ::PUSH.new(send_hwm: 1, linger: 0)
        push.reconnect_interval = RECONNECT_INTERVAL
        push.connect("tcp://127.0.0.1:#{port}")
        push << "a"

        assert_nil push.wait_writable(0.05)

        pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")
        assert_equal true, push.wait_writable(2)
        assert_equal ["a"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "works outside Async" do
      port = free_port
      push = OMQ::PUSH.new(send_hwm: 1, linger: 0)
      push.reconnect_interval = RECONNECT_INTERVAL
      push.connect("tcp://127.0.0.1:#{port}")
      push << "a"

      assert_nil push.wait_writable(0.05)

      pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")
      assert_equal true, push.wait_writable(2)
    ensure
      push&.close
      pull&.close
    end
  end


  describe "OMQ.poll" do
    it "returns the sockets that have a message, or none after the timeout" do
      Async do |task|
        a  = OMQ::PULL.bind("inproc://poll-a")
        b  = OMQ::PULL.bind("inproc://poll-b")
        pb = OMQ::PUSH.connect("inproc://poll-b")

        assert_equal [], OMQ.poll(a, b, timeout: 0.05)

        task.async { pb << "x" }
        assert_equal [b], OMQ.poll(a, b, timeout: 1)
        assert_equal ["x"], b.receive
      ensure
        pb&.close
        a&.close
        b&.close
      end
    end


    it "works outside Async" do
      a     = OMQ::PULL.new
      b     = OMQ::PULL.new
      port  = b.bind("tcp://127.0.0.1:0").port
      a.bind("tcp://127.0.0.1:0")
      push  = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")

      assert_equal [], OMQ.poll(a, b, timeout: 0.05)

      push << "x"
      assert_equal [b], OMQ.poll(a, b, timeout: 1)
      assert_equal ["x"], b.receive
    ensure
      push&.close
      a&.close
      b&.close
    end
  end


  describe "waiting for input on REQ and REP" do
    it "finds none on a REP that owes a reply, until it sent that" do
      Async do |task|
        rep  = OMQ::REP.bind("inproc://wait-rep")
        reqs = 2.times.map { OMQ::REQ.connect("inproc://wait-rep") }
        reqs.each_with_index { |req, i| req << i.to_s }

        first = rep.receive
        assert_equal [], OMQ.poll(rep, timeout: 0.02)

        waiter = task.async { rep.wait_readable(1) }
        rep << first
        assert_equal true, waiter.wait
        assert_equal ["1"], rep.receive
      ensure
        reqs&.each(&:close)
        rep&.close
      end
    end


    it "finds none on a REQ before it sent a request" do
      Async do |task|
        rep = OMQ::REP.bind("inproc://wait-req")
        req = OMQ::REQ.connect("inproc://wait-req")
        assert_equal [], OMQ.poll(req, timeout: 0.02)

        waiter = task.async { req.wait_readable(1) }
        req << "question"
        rep << rep.receive
        assert_equal true, waiter.wait
        assert_equal ["question"], req.receive
      ensure
        req&.close
        rep&.close
      end
    end


    it "doesn't let a socket send before it received the message" do
      Async do
        rep = OMQ::REP.bind("inproc://wait-order")
        req = OMQ::REQ.connect("inproc://wait-order")

        req << "question"
        assert_equal [rep], OMQ.poll(rep, timeout: 1)
        assert_raises(OMQ::StateError) { rep << "too early" }

        rep << rep.receive
        assert_equal [req], OMQ.poll(req, timeout: 1)
        assert_raises(OMQ::StateError) { req << "too early" }
        assert_equal ["question"], req.receive
      ensure
        req&.close
        rep&.close
      end
    end


    it "ends once the socket closes" do
      Async do |task|
        req    = OMQ::REQ.connect("tcp://127.0.0.1:#{free_port}")
        waiter = task.async { req.wait_readable }
        task.yield
        req.close
        assert_equal true, waiter.wait
      ensure
        req&.close
      end
    end
  end


  describe "OMQ.proxy" do
    it "forwards both ways until a socket closes" do
      Async do |task|
        frontend = OMQ::ROUTER.bind("inproc://proxy-fe")
        backend  = OMQ::DEALER.bind("inproc://proxy-be")
        capture  = OMQ::PAIR.bind("inproc://proxy-capture")
        captured = OMQ::PAIR.connect("inproc://proxy-capture")
        proxy    = task.async { OMQ.proxy(frontend, backend, capture:) }

        rep = OMQ::REP.connect("inproc://proxy-be")
        req = OMQ::REQ.connect("inproc://proxy-fe")
        task.async { rep << rep.receive.first.upcase }

        req << "hi"
        assert_equal ["HI"], req.receive
        assert_equal "hi", captured.receive.last
        assert_equal "HI", captured.receive.last

        frontend.close
        proxy.wait
      ensure
        req&.close
        rep&.close
        captured&.close
        capture&.close
        backend&.close
        frontend&.close
      end
    end


    it "forwards one way between PULL and PUSH" do
      Async do |task|
        frontend = OMQ::PULL.bind("inproc://streamer-in")
        backend  = OMQ::PUSH.bind("inproc://streamer-out")
        proxy    = task.async { OMQ.proxy(frontend, backend) }

        source = OMQ::PUSH.connect("inproc://streamer-in")
        sink   = OMQ::PULL.connect("inproc://streamer-out")
        source << "through"

        assert_equal ["through"], sink.receive

        backend.close
        frontend.close
        proxy.wait
      ensure
        sink&.close
        source&.close
        backend&.close
        frontend&.close
      end
    end
  end
end
