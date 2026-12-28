# frozen_string_literal: true

require_relative "../test_helper"
require "socket"

class OMQConnectionErrorTest < Minitest::Spec
  describe "Connection error handling" do
    it "server survives client disconnect during TCP handshake" do
      Async do
        rep = OMQ::REP.new.tap { |s| s.linger = 0 }
        port = rep.bind("tcp://127.0.0.1:0").port

        # Raw TCP connect + immediate close — triggers EPIPE/ECONNRESET
        # during the server's greeting write
        raw = TCPSocket.new("127.0.0.1", port)
        raw.close

        # Give the server time to handle the broken connection
        sleep 0.02

        # A real client should still be able to connect and exchange messages
        req = OMQ::REQ.new.tap { |s| s.linger = 0 }
        req.connect("tcp://127.0.0.1:#{port}")

        req.send("after reset")
        msg = rep.receive
        assert_equal ["after reset"], msg
      ensure
        req&.close
        rep&.close
      end
    end

    # Fails the first read like a link that went down.
    class DeadLink < SimpleDelegator
      def initialize(conn, error)
        super(conn)
        @error = error
      end


      def receive_message
        raise @error
      end
    end


    [Errno::ETIMEDOUT, Errno::EHOSTUNREACH, Errno::ENETUNREACH, Errno::ENETDOWN].each do |error|
      it "reconnects after #{error} on a connection" do
        Async do
          push  = OMQ::PUSH.new(nil, linger: 0)
          port  = push.bind("tcp://127.0.0.1:0").port
          pull  = OMQ::PULL.new
          links = 0

          pull.reconnect_interval        = RECONNECT_INTERVAL
          pull.engine.connection_wrapper = ->(conn) { (links += 1) == 1 ? DeadLink.new(conn, error) : conn }
          pull.connect("tcp://127.0.0.1:#{port}")
          wait_until { links == 2 }

          push << "after the reconnect"
          assert_equal ["after the reconnect"], pull.receive
        ensure
          push&.close
          pull&.close
        end
      end
    end


    it "delivers what a peer sent before it closed after a send to it failed" do
      Async do
        dealer          = OMQ::DEALER.new(nil, linger: 0)
        dealer.recv_hwm = 2
        port            = dealer.bind("tcp://127.0.0.1:0").port

        raw = raw_zmtp_peer(port, "DEALER")
        100.times { |i| raw.write_message([i.to_s]) }
        raw.flush
        raw.close

        conn = dealer.engine.connections.each_key.first
        wait_until { conn.reading_paused? }

        # The first send gets a reset back, a later one fails.
        stream = conn.instance_variable_get(:@io)
        failed = false
        stream.define_singleton_method(:syswrite) do |buffer|
          super(buffer)
        rescue SystemCallError
          failed = true
          raise
        end
        wait_until { dealer << "too late"; failed }

        assert_equal 100.times.map(&:to_s), 100.times.map { dealer.receive.first }
        wait_until { dealer.connection_count.zero? }
      ensure
        dealer&.close
      end
    end


    it "server survives client disconnect during IPC handshake" do
      path = "/tmp/omq_test_epipe_#{$$}.sock"

      Async do
        rep = OMQ::REP.new.tap { |s| s.linger = 0 }
        rep.bind("ipc://#{path}")

        # Raw connect + immediate close
        raw = UNIXSocket.new(path)
        raw.close

        sleep 0.02

        req = OMQ::REQ.new.tap { |s| s.linger = 0 }
        req.connect("ipc://#{path}")

        req.send("after reset")
        msg = rep.receive
        assert_equal ["after reset"], msg
      ensure
        req&.close
        rep&.close
        File.delete(path) rescue nil
      end
    end

    it "reconnects after IPC socket file is removed" do
      path = "/tmp/omq_test_reconnect_#{$$}.sock"

      Async do
        # Start server
        rep = OMQ::REP.new.tap { |s| s.linger = 0 }
        rep.bind("ipc://#{path}")

        # Client connects
        req = OMQ::REQ.new.tap { |s| s.linger = 0 }
        req.reconnect_interval = RECONNECT_INTERVAL
        req.connect("ipc://#{path}")

        # First exchange works
        req.send("hello")
        msg = rep.receive
        assert_equal ["hello"], msg
        rep.send("world")
        reply = req.receive
        assert_equal ["world"], reply

        # Kill the server (removes socket file)
        rep.close

        sleep 0.02

        # Restart server on same path
        rep2 = OMQ::REP.new.tap { |s| s.linger = 0 }
        rep2.bind("ipc://#{path}")

        # Wait for reconnection
        wait_connected(req, rep2)

        req.send("reconnected")
        msg = rep2.receive
        assert_equal ["reconnected"], msg
      ensure
        req&.close
        rep2&.close
        File.delete(path) rescue nil
      end
    end

    it "schedules reconnect on connection reset during TCP connect" do
      Async do
        # Client connects to a port that resets connections
        req = OMQ::REQ.new.tap { |s| s.linger = 0 }
        req.reconnect_interval = 0.05

        # Start a raw server that accepts and immediately resets
        server = TCPServer.new("127.0.0.1", 0)
        port   = server.local_address.ip_port

        resetter = Async do
          client = server.accept
          linger = [1, 0].pack("ii")
          client.setsockopt(Socket::SOL_SOCKET, Socket::SO_LINGER, linger)
          client.close
        end

        req.connect("tcp://127.0.0.1:#{port}")

        # Wait for the reset + reconnect attempt
        sleep 0.02
        resetter.wait
        server.close

        # Now start a real server on the same port
        rep = OMQ::REP.new.tap { |s| s.linger = 0 }
        rep.bind("tcp://127.0.0.1:#{port}")

        sleep 0.08

        req.send("recovered")
        msg = rep.receive
        assert_equal ["recovered"], msg
      ensure
        req&.close
        rep&.close
        server&.close rescue nil
      end
    end
  end
end
