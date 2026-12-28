# frozen_string_literal: true

require_relative "../test_helper"

class OMQSocketLifetimeTest < Minitest::Spec
  describe "a socket made in a task that finishes" do
    it "reconnects after that task finished" do
      Async do |task|
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        push = task.async do
          OMQ::PUSH.new.tap do |s|
            s.linger             = 0
            s.reconnect_interval = RECONNECT_INTERVAL
            s.connect("tcp://127.0.0.1:#{port}")
          end
        end.wait

        push << "first"
        assert_equal ["first"], pull.receive

        pull.close
        pull = OMQ::PULL.new
        pull.bind("tcp://127.0.0.1:#{port}")

        push << "second"
        assert_equal ["second"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "accepts peers after that task finished" do
      Async do |task|
        pull, port = task.async do
          socket = OMQ::PULL.new
          [socket, socket.bind("tcp://127.0.0.1:0").port]
        end.wait

        push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}").tap { |s| s.linger = 0 }
        push << "hello"
        assert_equal ["hello"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end
  end


  describe "a socket whose reactor exits" do
    it "is closed" do
      pull = nil
      Sync do
        pull = OMQ::PULL.new
        pull.bind("tcp://127.0.0.1:0")
      end

      assert_predicate pull, :closed?
      assert_nil pull.receive
      assert_raises(OMQ::SocketClosedError) { pull.bind("tcp://127.0.0.1:0") }
    end
  end


  describe "a socket garbage collected while open" do
    # Runs GC until the block returns true, giving the socket's reactor
    # time to close it in between.
    def collect_until(timeout: 0.5)
      deadline = Async::Clock.now + timeout

      until yield
        flunk "socket not closed after GC" if Async::Clock.now > deadline

        GC.start
        sleep 0.01
      end
    end


    it "is closed on the IO thread, and sends what it queued" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port

      # Made in a thread whose stack is gone once it returned.
      engine = Thread.new do
        push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
        push << "queued"
        push.engine
      ensure
        push = nil
      end.value

      collect_until { engine.torn_down? }

      pull.recv_timeout = 1
      assert_equal ["queued"], pull.receive
    ensure
      pull&.close
    end


    it "is closed in its Async reactor" do
      Async do |task|
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port

        engine = task.async do
          push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
          push << "queued"
          push.engine
        ensure
          push = nil
        end.wait

        collect_until { engine.torn_down? }
        assert_equal ["queued"], pull.receive
      ensure
        pull&.close
      end
    end
  end


  describe "outside Async" do
    it "logs no reconnect failures at exit with sockets left open" do
      output, status = run_script(<<~RUBY)
        pull = OMQ::PULL.new
        port = pull.bind("tcp://127.0.0.1:0").port
        push = OMQ::PUSH.connect("tcp://127.0.0.1:\#{port}")
        push << "x"
        pull.receive
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "", output
    end


    it "closes sockets at once after the IO thread stopped" do
      output, status = run_script(<<~RUBY)
        OMQ::Engine.exit_linger = 0 # don't wait for a peer that never comes
        rep      = OMQ::REP.bind("ipc://@omq-test-close-after-stop-\#{Process.pid}")
        receiver = Thread.new { [rep.receive, rep.close] }
        push     = OMQ::PUSH.connect("tcp://127.0.0.1:1")
        push << "never sent"
        Thread.pass until receiver.stop?

        OMQ::Reactor.stop!
        push.close
        p [receiver.value, rep.closed?, push.closed?]
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "[[nil, nil], true, true]\n", output
    end


    it "sends what is queued at exit, without #close" do
      port = TCPServer.open("127.0.0.1", 0) { |server| server.addr[1] }
      pull = nil

      # The peer binds once the script queued everything and exits.
      output, status = run_script(<<~RUBY) do |io|
        push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
        100.times { |i| push << i.to_s }
        puts "queued"
        $stdout.flush
      RUBY
        assert_equal "queued\n", io.gets
        pull              = OMQ::PULL.bind("tcp://127.0.0.1:#{port}")
        pull.recv_timeout = 2
      end

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal (0...100).map(&:to_s), 100.times.map { pull.receive.first }
    ensure
      pull&.close
    end


    it "waits at exit no longer than exit_linger for a peer that never comes" do
      output, status = run_script(<<~RUBY)
        OMQ::Engine.exit_linger = 0.2
        push = OMQ::PUSH.connect("tcp://127.0.0.1:1")
        push << "never sent"
        push.close
        p push.closed?
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "true\n", output
    end


    it "exits with a send blocked on a subscriber that stopped reading" do
      server = TCPServer.new("127.0.0.1", 0)
      port   = server.addr[1]

      # A subscriber that completes the handshake and then never reads.
      peer = Thread.new do
        sock = server.accept
        conn = Protocol::ZMTP::Connection.new(IO::Stream::Buffered.wrap(sock), socket_type: "SUB", as_server: true)
        conn.handshake!
        conn.send_command(Protocol::ZMTP::Codec::Command.subscribe(""))
        sleep
      ensure
        sock&.close
      end

      output, status = run_script(<<~RUBY)
        OMQ::Engine.exit_linger = 0.2
        pub = OMQ::PUB.connect("tcp://127.0.0.1:#{port}")
        pub.subscriber_joined.wait
        300.times { pub << "x" * 65_536 }
        pub.close
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
    ensure
      # The script may have failed before it connected: don't wait for it.
      peer&.kill&.join
      server&.close
    end


    it "closes a socket from a signal trap" do
      output, status = run_script(<<~RUBY)
        rep = OMQ::REP.bind("ipc://@omq-test-trap-close-\#{Process.pid}")
        trap("INT") { rep.close }
        Thread.new do
          Thread.pass until Thread.main.stop?
          Process.kill("INT", Process.pid)
        end
        p [rep.receive, rep.closed?]
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "[nil, true]\n", output
    end
  end
end
