# frozen_string_literal: true

require_relative "test_helper"
require "async"
require "omq"
require "omq/lz4"

class OMQLZ4IntegrationTest < Minitest::Spec
  describe "lz4+tcp:// transport" do
    it "round-trips a small payload below the compression threshold" do
      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s)

        push << ["hi"]
        assert_equal ["hi"], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "round-trips a payload large enough to compress" do
      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s)

        payload = ("A" * 4096).b
        push << [payload]
        assert_equal [payload], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "drops a dial that connected to itself and dials again" do
      skip "TCP self-connect needs Linux" unless RUBY_PLATFORM.include?("linux")

      Sync do
        server = OMQ::PAIR.new(linger: 0)
        server.read_timeout = 1
        uri    = server.bind("lz4+tcp://127.0.0.1:0")

        # The first dial returns a socket connected to itself, as a dial to
        # a free local port can when it gets that port as its source.
        itself = ::Socket.new(:INET, :STREAM)
        itself.bind(Addrinfo.tcp("127.0.0.1", 0))
        itself.connect(itself.local_address)

        original = ::Socket.method(:tcp)
        dials    = 0

        ::Socket.define_singleton_method(:tcp) do |*args, **kwargs|
          dials += 1
          dials > 1 ? original.call(*args, **kwargs) : itself
        end

        client = OMQ::PAIR.new(linger: 0)
        client.reconnect_interval = 0.01
        client.connect(uri.to_s)

        client << ["hello"]
        assert_equal ["hello"], server.receive
        assert_equal 2, dials
      ensure
        ::Socket.define_singleton_method(:tcp, original) if original
        client&.close
        server&.close
      end
    end


    it "round-trips a multipart message" do
      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s)

        parts = ["header", "body " * 300, "trailer"]
        push << parts
        assert_equal parts, pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "round-trips ratio profile output, with and without a dict" do
      dict  = ("event=login user=alice region=eu-west payload=" * 8).b
      words = %w[alpha bravo charlie delta echo foxtrot golf hotel india juliet]
      text  = Array.new(2_000) { |i| words[(i * 7) % words.size] + i.to_s }.join(" ").b

      Sync do
        pull  = OMQ::PULL.new
        push  = OMQ::PUSH.new
        pull2 = OMQ::PULL.new
        push2 = OMQ::PUSH.new
        uri   = pull.bind("lz4+tcp://127.0.0.1:0")
        uri2  = pull2.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s)
        push2.connect(uri2.to_s, dict: dict)

        push << [text]
        assert_equal [text], pull.receive
        push2 << [dict + "first"]
        assert_equal [dict + "first"], pull2.receive
      ensure
        [push, pull, push2, pull2].each { |s| s&.close }
      end
    end


    it "sends smaller parts than the fast profile" do
      words = %w[alpha bravo charlie delta echo foxtrot golf hotel india juliet]
      rng   = Random.new(7)
      text  = Array.new(3_000) { words[(rng.rand**2 * words.size).to_i] + rng.rand(50).to_s }.join(" ").b
      conn  = OMQ::Transport::Lz4Tcp::Lz4Connection.new(Object.new, send_dict_bytes: nil, max_message_size: nil)
      sent  = conn.send(:encode_parts, [text]).first.bytesize
      fast  = OMQ::LZ4::Codec.encode_part(text, block_codec: Lz4rip::BlockCodec.new(profile: :fast)).bytesize
      assert_operator sent, :<, fast
    end


    it "rejects unknown options" do
      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new(linger: 0)
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        assert_raises(ArgumentError) { push.connect(uri.to_s, profile: :ratio) }
        assert_raises(ArgumentError) { push.connect(uri.to_s, levle: 3) }
        assert_raises(ArgumentError) { pull.bind("lz4+tcp://127.0.0.1:0", level: 3) }
      ensure
        push&.close
        pull&.close
      end
    end


    it "keeps accepting after a transient accept error" do
      Sync do
        pull = OMQ::PULL.new
        events = []
        pull.monitor { |event| events << event.type }
        uri    = pull.bind("lz4+tcp://127.0.0.1:0")
        server = pull.instance_variable_get(:@engine).listeners.values.first.instance_variable_get(:@servers).first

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
        first.connect(uri.to_s)
        first << ["first"]
        assert_equal ["first"], pull.receive

        second = OMQ::PUSH.new(linger: 0)
        second.connect(uri.to_s)
        second << ["second"]
        assert_equal ["second"], pull.receive
        assert_includes events, :accept_failed
      ensure
        second&.close
        first&.close
        pull&.close
      end
    end


    it "ships a configured sender-side dict once and round-trips subsequent messages" do
      dict = ("event=login user=alice payload=" * 10).b

      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s, dict: dict)

        msg1 = ("event=login user=alice payload=first").b
        msg2 = ("event=login user=alice payload=second").b

        push << [msg1]
        push << [msg2]

        assert_equal [msg1], pull.receive
        assert_equal [msg2], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    it "dict shipment on connect: receiver also configured with dict works" do
      # Both sides have the same dict on their own send side, so each
      # direction ships its own dict. PUSH→PULL only uses the push side's
      # dict; this test just verifies the multi-direction case doesn't
      # break anything.
      dict = ("common prefix " * 8).b

      Sync do
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0", dict: dict)
        push.connect(uri.to_s, dict: dict)

        msg = (dict + "body").b
        push << [msg]
        assert_equal [msg], pull.receive
      ensure
        push&.close
        pull&.close
      end
    end


    describe "auto_dict training (RFC §7.6)" do
      # Structured messages that give the COVER trainer enough signal.
      def json_msg(i)
        %Q({"event":"login","user":"user_#{i}","ts":"2026-06-12T00:00:00.#{format("%04d", i)}Z","region":"us-east-1","status":200}).b
      end

      it "auto-trains from early traffic and round-trips subsequent messages" do
        Sync do
          pull = OMQ::PULL.new
          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          push.connect(uri.to_s, auto_dict: { capacity: 2048, trigger: 20 })

          # Send 20 messages to trigger training (trigger=20).
          20.times { |i| push << [json_msg(i)] }
          20.times { |i| assert_equal [json_msg(i)], pull.receive }

          # Subsequent messages use the trained dict and round-trip.
          10.times do |i|
            msg = json_msg(1000 + i)
            push << [msg]
            assert_equal [msg], pull.receive
          end
        ensure
          push&.close
          pull&.close
        end
      end

      it "auto-trains with default trigger (100 messages)" do
        Sync do
          pull = OMQ::PULL.new
          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          push.connect(uri.to_s, auto_dict: true)

          110.times { |i| push << [json_msg(i)] }
          110.times { |i| assert_equal [json_msg(i)], pull.receive }
        ensure
          push&.close
          pull&.close
        end
      end

      it "auto-trains on the bind side" do
        Sync do
          pull = OMQ::PULL.new
          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0", auto_dict: { trigger: 20 })
          push.connect(uri.to_s)

          # PUSH->PULL is one-directional, so the bind-side auto_dict
          # affects the pull's send side (unused here). Verify the
          # connection still works.
          25.times { |i| push << [json_msg(i)] }
          25.times { |i| assert_equal [json_msg(i)], pull.receive }
        ensure
          push&.close
          pull&.close
        end
      end

      it "stays in no-dict mode when training fails (too few distinct samples)" do
        Sync do
          pull = OMQ::PULL.new
          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          # trigger=5, but only 2-byte messages which DictTrainer skips
          # (< MINMATCH=4). Training produces empty dict -> no-dict mode.
          push.connect(uri.to_s, auto_dict: { trigger: 5 })

          8.times { push << ["hi"] }
          8.times { assert_equal ["hi"], pull.receive }
        ensure
          push&.close
          pull&.close
        end
      end

      it "rejects auto_dict combined with dict" do
        Sync do
          pull = OMQ::PULL.new
          assert_raises(ArgumentError) do
            pull.bind("lz4+tcp://127.0.0.1:0", dict: "some dict bytes!", auto_dict: true)
          end
        ensure
          pull&.close
        end
      end

      it "rejects auto_dict with capacity exceeding MAX_DICT_SIZE" do
        Sync do
          pull = OMQ::PULL.new
          assert_raises(ArgumentError) do
            pull.bind("lz4+tcp://127.0.0.1:0", auto_dict: { capacity: 16_384 })
          end
        ensure
          pull&.close
        end
      end

      it "rejects auto_dict with capacity 0" do
        Sync do
          pull = OMQ::PULL.new
          assert_raises(ArgumentError) do
            pull.bind("lz4+tcp://127.0.0.1:0", auto_dict: { capacity: 0 })
          end
        ensure
          pull&.close
        end
      end
    end


    it "rejects a bind with an oversized dict" do
      oversized = ("x" * (OMQ::LZ4::Codec::MAX_DICT_SIZE + 1)).b
      Sync do
        pull = OMQ::PULL.new
        assert_raises(OMQ::LZ4::ProtocolError) do
          pull.bind("lz4+tcp://127.0.0.1:0", dict: oversized)
        end
      ensure
        pull&.close
      end
    end


    describe "receiver size budget (max_message_size)" do
      it "rejects a single-part message whose decompressed size exceeds max_message_size" do
        Sync do
          pull = OMQ::PULL.new
          pull.max_message_size = 1024

          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          push.connect(uri.to_s)

          # 10 KiB of 'A's compresses to ~40 bytes over the wire, but
          # declared decompressed size in the LZ4B header is 10 240 —
          # far over the 1 KiB budget. Must be caught BEFORE decoder
          # invocation. The peer is disconnected; the socket remains usable.
          push << [("A" * 10_240).b]

          Async::Task.current.with_timeout(1) { pull.all_peers_gone.wait }
          assert_empty pull.engine.connections
        ensure
          push&.close
          pull&.close
        end
      end


      it "rejects a multipart message whose combined decompressed size exceeds max_message_size" do
        Sync do
          pull = OMQ::PULL.new
          pull.max_message_size = 2000

          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          push.connect(uri.to_s)

          # Three 1 KiB parts individually under budget; sum (3072) over.
          push << [("A" * 1024).b, ("B" * 1024).b, ("C" * 1024).b]

          Async::Task.current.with_timeout(1) { pull.all_peers_gone.wait }
          assert_empty pull.engine.connections
        ensure
          push&.close
          pull&.close
        end
      end


      it "accepts a multipart message whose combined decompressed size is under max_message_size" do
        Sync do
          pull = OMQ::PULL.new
          pull.max_message_size = 4096

          push = OMQ::PUSH.new
          uri  = pull.bind("lz4+tcp://127.0.0.1:0")
          push.connect(uri.to_s)

          parts = [("A" * 1024).b, ("B" * 1024).b, ("C" * 1024).b]
          push << parts

          assert_equal parts, pull.receive
        ensure
          push&.close
          pull&.close
        end
      end
    end


    describe "dictionary shipment state" do
      it "raises on a second LZ4D shipment on the same direction" do
        # The transport's outgoing path only ships its dict once (guarded
        # by @send_dict_shipped), so we can't provoke a second shipment
        # through a well-behaved peer. This test exercises the receiver
        # rule directly by driving install_recv_dict! on an Lz4Connection.
        conn = OMQ::Transport::Lz4Tcp::Lz4Connection.new(
          Object.new,
          send_dict_bytes:  nil,
          max_message_size: nil,
        )

        first  = OMQ::LZ4::Codec.encode_dict_shipment("dict A")
        second = OMQ::LZ4::Codec.encode_dict_shipment("dict B")

        conn.send(:install_recv_dict!, first)
        err = assert_raises(OMQ::LZ4::ProtocolError) do
          conn.send(:install_recv_dict!, second)
        end
        assert_match(/second dictionary shipment/i, err.message)
      end
    end


    it "exchanges 100k messages without leaking memory" do
      skip "set OMQ_LZ4_STRESS=1 to run the 100k message soak" unless ENV["OMQ_LZ4_STRESS"]

      n = 100_000

      GC.start
      before_live = GC.stat(:heap_live_slots)

      Sync do |task|
        pull = OMQ::PULL.new
        push = OMQ::PUSH.new
        uri  = pull.bind("lz4+tcp://127.0.0.1:0")
        push.connect(uri.to_s)

        msg = ("payload " * 50).b

        # Sender and receiver must run concurrently: sequential send-all then
        # receive-all deadlocks once the TCP send buffer fills and the suspended
        # sender fiber has no peer to drain it.
        sender   = task.async { n.times { push << [msg] } }
        receiver = task.async { n.times { assert_equal [msg], pull.receive } }
        sender.wait
        receiver.wait
      ensure
        push&.close
        pull&.close
      end

      GC.start
      after_live = GC.stat(:heap_live_slots)

      # Leak check: live-slot delta after full GC, across a round-trip of
      # 100k messages, should be small and unrelated to N. A genuine
      # per-connection/per-message leak would grow linearly with N; a
      # ~constant residue from test harness + sockets + Async state is
      # expected. Cap generously at 20k slots — catches a leak of even
      # 0.2 slots/message.
      leaked = after_live - before_live
      puts "live-slot delta after 100k messages: #{leaked}"
      assert_operator leaked, :<, 20_000,
        "live-slot delta #{leaked} suggests a per-message leak"
    end
  end
end
