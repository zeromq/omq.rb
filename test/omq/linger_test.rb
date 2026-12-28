# frozen_string_literal: true

require_relative "../test_helper"
require "securerandom"

class OMQLingerTest < Minitest::Spec
  # Counts how often the linger drain checks the send queues.
  module CountDrainChecks
    attr_accessor :drain_checks


    def send_queues_drained?
      self.drain_checks = (drain_checks || 0) + 1
      super
    end
  end


  describe "Linger" do
    it "sleeps until something changes instead of polling" do
      Async do
        push = OMQ::PUSH.new(linger: 0.1)
        push.connect("ipc://@omq-linger-#{SecureRandom.hex(4)}") # nobody binds
        push << "queued"
        push.engine.routing.extend(CountDrainChecks)

        push.close
        assert_operator push.engine.routing.drain_checks, :<=, 2
      end
    end


    it "flushes a batch a pump is still writing before close tears down" do
      Async do
        rep  = OMQ::REP.new # default linger: wait for every reply
        port = rep.bind("tcp://127.0.0.1:0").port
        req  = OMQ::REQ.new.tap { |s| s.linger = 0 }
        req.connect("tcp://127.0.0.1:#{port}")

        req << "ping"
        rep.receive
        rep << "pong" # the pump may take it off the queue right away
        rep.close

        assert_equal ["pong"], req.receive
      ensure
        req&.close
        rep&.close
      end
    end


    it "closes the socket under a send blocked on a peer that stopped reading" do
      Async do |task|
        server = TCPServer.new("127.0.0.1", 0)
        port = server.addr[1]

        # A peer that completes the handshake and then never reads.
        accepted = Async::Promise.new
        task.async do
          sock = server.accept
          conn = Protocol::ZMTP::Connection.new(IO::Stream::Buffered.wrap(sock), socket_type: "PULL", as_server: true)
          conn.handshake!
          accepted.resolve(sock)
        end

        push = OMQ::PUSH.new(linger: 0)
        push.connect("tcp://127.0.0.1:#{port}")
        push.peer_connected.wait
        peer = accepted.wait

        sent  = 0
        flood = task.async do
          loop do
            push << "x" * 65_536
            sent += 1
          end
        end

        # Stop once the flood blocks on the full socket.
        last = -1
        until sent == last
          last = sent
          sleep 0.01
        end
        flood.stop

        lifecycle = push.engine.connections.values.first
        raw       = lifecycle.conn.io.io
        push.close
        10.times { task.yield }

        # The peer never reads, yet our socket is closed under the send
        # pump that was blocked on it.
        assert raw.closed?
      ensure
        flood&.stop
        peer&.close
        server&.close
      end
    end


    it "ends a linger held up by a send blocked on a peer that stopped reading" do
      Async do |task|
        server = TCPServer.new("127.0.0.1", 0)
        port   = server.addr[1]

        # A peer that completes the handshake and then never reads.
        accepted = Async::Promise.new
        task.async do
          sock = server.accept
          conn = Protocol::ZMTP::Connection.new(IO::Stream::Buffered.wrap(sock), socket_type: "PULL", as_server: true)
          conn.handshake!
          accepted.resolve(sock)
        end

        push = OMQ::PUSH.new(linger: 0.1)
        push.connect("tcp://127.0.0.1:#{port}")
        push.peer_connected.wait
        peer = accepted.wait

        sent  = 0
        flood = task.async do
          loop do
            push << "x" * 65_536
            sent += 1
          end
        end

        # Stop once the flood blocks on the full socket.
        last = -1
        until sent == last
          last = sent
          sleep 0.01
        end
        flood.stop

        raw = push.engine.connections.values.first.conn.io.io
        push.close
        push.engine.linger_task&.wait

        # The linger ran out with the send still blocked; the socket is
        # closed under it.
        sleep 0.01 until raw.closed?
        assert raw.closed?
      ensure
        flood&.stop
        peer&.close
        server&.close
      end
    end


    it "drains send queue before closing when linger > 0" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new.tap { |s| s.linger = 1 }
        push.connect("tcp://127.0.0.1:#{port}")

        # Send several messages
        5.times { |i| push.send("msg-#{i}") }

        # Close with linger — should wait for messages to drain
        push.close

        # All messages should have been delivered
        5.times do |i|
          msg = pull.receive
          assert_equal ["msg-#{i}"], msg
        end
      ensure
        pull&.close
      end
    end

    it "closes immediately when linger = 0" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new.tap { |s| s.linger = 0 }
        push.connect("tcp://127.0.0.1:#{port}")

        push.send("before close")

        # Close immediately — some messages may be lost
        elapsed = Async::Clock.measure do
          push.close
        end

        # Close should be near-instant (< 100ms)
        assert_operator elapsed, :<, 0.1
      ensure
        pull&.close
      end
    end

    it "reconnects during linger to deliver queued messages" do
      Async do
        # Grab a free port by binding temporarily
        tmp = TCPServer.new("127.0.0.1", 0)
        port = tmp.local_address.ip_port
        tmp.close

        push = OMQ::PUSH.new.tap { |s| s.linger = 5 }
        push.reconnect_interval = RECONNECT_INTERVAL
        push.connect("tcp://127.0.0.1:#{port}")

        # Send while no peer is listening — message queues
        push.send("early")

        # Bind after a delay — reconnect should find it during linger
        sleep 0.02
        pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")

        # Close push — linger should drain the queued message
        push.close

        pull.recv_timeout = 2
        msg = pull.receive
        assert_equal ["early"], msg
      ensure
        pull&.close
      end
    end

    it "delivers multiple messages when peer appears during linger period" do
      Async do
        tmp = TCPServer.new("127.0.0.1", 0)
        port = tmp.local_address.ip_port
        tmp.close

        push = OMQ::PUSH.new.tap { |s| s.linger = 5 }
        push.reconnect_interval = RECONNECT_INTERVAL
        push.connect("tcp://127.0.0.1:#{port}")

        3.times { |i| push.send("msg-#{i}") }

        # Start close in a separate task — it will block during linger
        closer = Async { push.close }

        # Bind while close is draining
        sleep 0.02
        pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")

        closer.wait

        pull.recv_timeout = 2
        received = []
        3.times { received << pull.receive.first }
        assert_equal ["msg-0", "msg-1", "msg-2"], received
      ensure
        pull&.close
      end
    end

    it "drains in-flight messages across multiple peers before closing" do
      Async do
        pull_a = OMQ::PULL.new
        pull_b = OMQ::PULL.new
        port_a = pull_a.bind("tcp://127.0.0.1:0").port
        port_b = pull_b.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new.tap { |s| s.linger = 5 }
        push.connect("tcp://127.0.0.1:#{port_a}")
        push.connect("tcp://127.0.0.1:#{port_b}")

        # Wait for both peers so pumps exist for both connections.
        sleep 0.001 until push.connection_count >= 2

        # Large messages (64KB each) force IO yields during write_batch,
        # opening a window where pump fibers have dequeued messages but
        # haven't flushed them yet. This is the race condition:
        # drain_send_queues sees an empty queue while pumps hold in-flight
        # batches, proceeds to tear_down_barrier, and kills them.
        n       = 20
        payload = "X" * 65_536
        n.times { |i| push.send(["#{i}:#{payload}"]) }
        push.close

        # Collect from both pulls — every message must arrive. The
        # barrier is stopped from here: a barrier task that stopped it
        # would raise before stopping the tasks after it.
        received = []
        all      = Async::Promise.new
        barrier  = Async::Barrier.new
        [pull_a, pull_b].each do |pull|
          barrier.async do
            loop do
              msg = pull.receive
              received << msg.first.split(":").first.to_i
              all.resolve(true) if received.size >= n
            end
          end
        end
        all.wait
        barrier.stop

        assert_equal n, received.size, "expected all #{n} messages delivered, got #{received.size}"
      ensure
        pull_a&.close
        pull_b&.close
      end
    end

    it "aborts drain cleanly when the close task is stopped mid-linger" do
      # The linger task runs under the task that called #close. Stopping
      # that task ends the drain, and the linger task finishes teardown.
      Async do
        # No peer — the message sits in the send queue forever, so
        # drain_send_queues would otherwise spin until linger expires.
        push = OMQ::PUSH.new(nil, send_hwm: 1, linger: Float::INFINITY)
        push.bind("ipc://@omq-test-drain-cancel")
        push.send("stuck")

        closer = Async { push.close }
        sleep 0.01 # let close enter drain_send_queues' sleep loop

        elapsed = Async::Clock.measure do
          closer.stop
          closer.wait
        end

        # Stop should end the drain immediately rather than hanging on
        # Float::INFINITY linger, and must not propagate out.
        assert_operator elapsed, :<, 0.1
        assert_predicate push.engine, :torn_down?
      end
    end

    it "actually delivers all messages before close completes over TCP" do
      Async do
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new.tap { |s| s.linger = 2 }
        push.connect("tcp://127.0.0.1:#{port}")
        wait_connected(push, pull)

        20.times { |i| push.send("drain-#{i}") }
        push.close

        received = []
        20.times do
          pull.recv_timeout = 1
          received << pull.receive.first
        end

        assert_equal 20, received.size
        assert_equal "drain-0", received.first
        assert_equal "drain-19", received.last
      ensure
        pull&.close
      end
    end


    it "keeps the connection open until a heartbeating peer has read everything" do
      Async do |task|
        pull = OMQ::PULL.new
        pull.recv_hwm           = 10
        pull.heartbeat_interval = 0.01
        port = pull.bind("tcp://127.0.0.1:0").port

        push = OMQ::PUSH.new.tap { |s| s.linger = 5 }
        push.connect("tcp://127.0.0.1:#{port}")
        wait_connected(push, pull)

        # More than the PULL's socket buffer holds: the rest waits in the
        # PUSH's kernel after the PUSH closes.
        2000.times { |i| push << "#{i} #{"x" * 1000}" }
        closing = task.async { push.close }

        # The PULL's PINGs reach the closed PUSH meanwhile.
        sleep 0.3

        received = 2000.times.map { pull.receive.first.split(" ").first.to_i }
        assert_equal (0...2000).to_a, received
        closing.wait
      ensure
        pull&.close
      end
    end


    it "returns from #close at once and drains in the background" do
      Async do
        port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }

        push = OMQ::PUSH.new.tap { |s| s.linger = 5 }
        push.reconnect_interval = RECONNECT_INTERVAL
        push.connect("tcp://127.0.0.1:#{port}") # nobody binds yet
        push << "queued"

        elapsed = Async::Clock.measure { push.close }
        assert_operator elapsed, :<, 0.1
        assert_predicate push, :closed?
        assert_raises(OMQ::SocketClosedError) { push << "late" }
        refute_nil push.engine.linger_task

        pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")
        assert_equal ["queued"], pull.receive
        push.engine.linger_task&.wait
        assert_predicate push.engine, :torn_down?
      ensure
        pull&.close
      end
    end


    it "wakes a receive blocked when the socket starts lingering" do
      Async do |task|
        port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }

        dealer = OMQ::DEALER.new(linger: 5)
        dealer.connect("tcp://127.0.0.1:#{port}") # nobody binds
        dealer << "queued"

        receiver = task.async { dealer.receive }
        task.yield
        dealer.close

        assert_nil receiver.wait
        refute_nil dealer.engine.linger_task
      ensure
        dealer&.stop
      end
    end


    # Two connected DEALERs that each sent more than the other's receive
    # queue and the kernel buffers hold.
    def full_dealers
      a       = OMQ::DEALER.new(nil, linger: Float::INFINITY)
      b       = OMQ::DEALER.new(nil, linger: Float::INFINITY)
      sockets = [a, b]
      sockets.each do |s|
        s.recv_hwm, s.send_hwm = 2, 0
        s.sndbuf = s.rcvbuf    = 65_536
      end

      port = a.bind("tcp://127.0.0.1:0").port
      b.connect("tcp://127.0.0.1:#{port}")
      wait_connected(a, b)

      body = "x" * 65_536
      100.times { sockets.each { |s| s << body } }
      wait_until { sockets.all? { |s| s.engine.connections.each_key.all?(&:reading_paused?) } }

      sockets
    end


    it "returns from #close at once with a full receive queue" do
      Async do
        a, b = full_dealers
        t0   = Async::Clock.now
        a.close

        assert_operator Async::Clock.now - t0, :<, 0.1
        assert_nil a.receive
      ensure
        a&.stop
        b&.stop
      end
    end


    it "delivers everything to a peer when closed with a full receive queue" do
      Async do
        a, b = full_dealers
        a.close

        assert_equal 100, 100.times.count { b.receive }
        wait_until { a.engine.torn_down? }
      ensure
        a&.stop
        b&.stop
      end
    end


    it "sends on between two sockets that close with full receive queues" do
      Async do
        a, b = full_dealers
        a.close
        b.close

        # The first one to finish leaves; the other may still have messages.
        wait_until { a.engine.torn_down? || b.engine.torn_down? }
      ensure
        a&.stop
        b&.stop
      end
    end


    it "redials a peer lost while lingering" do
      Async do |task|
        server = TCPServer.new("127.0.0.1", 0)
        port   = server.addr[1]

        # A peer that completes the handshake and then never reads.
        accepted = Async::Promise.new
        task.async do
          sock = server.accept
          conn = Protocol::ZMTP::Connection.new(IO::Stream::Buffered.wrap(sock), socket_type: "PULL", as_server: true)
          conn.handshake!
          accepted.resolve(sock)
        end

        push = OMQ::PUSH.new(send_hwm: 10, linger: 5)
        push.reconnect_interval = RECONNECT_INTERVAL
        push.connect("tcp://127.0.0.1:#{port}")
        peer = accepted.wait

        # Fill the socket buffers and the send queue: stop once the
        # flood blocks.
        sent  = 0
        flood = task.async do
          loop do
            push << "x" * 65_536
            sent += 1
          end
        end

        last = -1
        until sent == last
          last = sent
          sleep 0.01
        end
        flood.stop

        push.close
        peer.close
        server.close

        pull = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")
        pull.recv_timeout = 0.5
        refute_nil pull.receive
      ensure
        flood&.stop
        pull&.close
      end
    end
  end
end
