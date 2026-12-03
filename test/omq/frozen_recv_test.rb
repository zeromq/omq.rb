# frozen_string_literal: true

require_relative "../test_helper"
require "tmpdir"
require "securerandom"

class OMQFrozenRecvTest < Minitest::Spec
  describe "received parts are frozen" do
    before { OMQ::Transport::Inproc.reset! }


    def assert_frozen_message(msg)
      assert msg.is_a?(Array), "expected Array, got #{msg.class}"
      assert msg.frozen?, "expected message array to be frozen"
      msg.each_with_index do |part, i|
        assert part.frozen?, "expected part #{i} to be frozen"
        assert_equal Encoding::BINARY, part.encoding, "expected part #{i} BINARY-tagged"
      end
    end


    [
      ["inproc", -> { "ruby://frozen-#{SecureRandom.hex(4)}" }],
      ["ipc",    -> { "ipc://#{Dir.tmpdir}/omq-frozen-#{SecureRandom.hex(4)}.sock" }],
      ["tcp",    -> { "tcp://127.0.0.1:0" }],
    ].each do |transport, ep_builder|
      it "freezes single-frame messages over #{transport}" do
        Async do
          pull = OMQ::PULL.new
          uri  = pull.bind(ep_builder.call).to_s
          push = OMQ::PUSH.new
          push.reconnect_interval = RECONNECT_INTERVAL
          push.connect(uri)
          wait_connected(push, pull) unless transport == "inproc"

          push.send("hello")
          msg = pull.receive

          assert_equal ["hello"], msg
          assert_frozen_message(msg)
        ensure
          push&.close
          pull&.close
        end
      end


      it "freezes multi-frame messages over #{transport}" do
        Async do
          pull = OMQ::PULL.new
          uri  = pull.bind(ep_builder.call).to_s
          push = OMQ::PUSH.new
          push.reconnect_interval = RECONNECT_INTERVAL
          push.connect(uri)
          wait_connected(push, pull) unless transport == "inproc"

          push.send(["a", "b", "c"])
          msg = pull.receive

          assert_equal ["a", "b", "c"], msg
          assert_frozen_message(msg)
        ensure
          push&.close
          pull&.close
        end
      end
    end


    it "upgrades frozen non-BINARY parts to BINARY on inproc" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://frozen-nonbin-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        # Frozen UTF-8 literal — what every "# frozen_string_literal: true"
        # codebase produces. Writable#send can't re-tag it in place, so
        # the inproc path must copy it into a BINARY string.
        frozen_utf8 = "héllo".freeze
        assert frozen_utf8.frozen?
        refute_equal Encoding::BINARY, frozen_utf8.encoding

        push.send(frozen_utf8)
        msg = pull.receive

        assert_frozen_message(msg)
        assert_equal frozen_utf8.bytes, msg.first.bytes
        refute_equal Encoding::BINARY, frozen_utf8.encoding,
          "caller's string encoding must not be mutated"
      ensure
        push&.close
        pull&.close
      end
    end


    it "coerces String-like parts via #to_str" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://to_str-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        stringy = Class.new do
          def initialize(s)
            @s = s
          end


          def to_str
            @s
          end

        end

        push.send(stringy.new("wrapped"))
        msg = pull.receive

        assert_frozen_message(msg)
        assert_equal ["wrapped"], msg
      ensure
        push&.close
        pull&.close
      end
    end


    it "raises on non-String-like parts (including nil)" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://bad-part-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        assert_raises(NoMethodError) { push.send(42) }
        assert_raises(NoMethodError) { push.send([:not_stringy]) }
        assert_raises(NoMethodError) { push.send(nil) }
        assert_raises(NoMethodError) { push.send(["ok", nil]) }
      ensure
        push&.close
        pull&.close
      end
    end


    it "leaves the caller's strings and Array untouched" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://untouched-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        utf8  = String.new("héllo", encoding: Encoding::UTF_8)
        parts = [utf8, String.new("b")]

        push.send(parts)
        msg = pull.receive

        assert_frozen_message(msg)
        assert_equal ["héllo".b, "b"], msg
        refute utf8.frozen?, "caller's string must not be frozen"
        assert_equal Encoding::UTF_8, utf8.encoding, "caller's string must keep its encoding"
        refute parts.frozen?, "caller's Array must not be frozen"
      ensure
        push&.close
        pull&.close
      end
    end


    [
      ["inproc", -> { "ruby://snapshot-#{SecureRandom.hex(4)}" }],
      ["tcp",    -> { "tcp://127.0.0.1:0" }],
    ].each do |transport, ep_builder|
      it "queues a copy of mutable parts over #{transport}" do
        Async do
          pull = OMQ::PULL.new
          uri  = pull.bind(ep_builder.call).to_s
          push = OMQ::PUSH.new
          push.reconnect_interval = RECONNECT_INTERVAL
          push.connect(uri)
          wait_connected(push, pull) unless transport == "inproc"

          body  = String.new("before")
          large = "x" * 100_000
          push.send([body, large])
          body.replace("after")
          large[0] = "y"

          msg = pull.receive
          assert_equal "before", msg[0]
          assert_equal "x" * 100_000, msg[1]
        ensure
          push&.close
          pull&.close
        end
      end
    end


    it "sends chilled strings without deprecation warnings" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://chilled-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        # Chilled since Ruby 3.4; mutating it warns under -W:deprecated.
        chilled    = :chilled.to_s
        deprecated = Warning[:deprecated]
        Warning[:deprecated] = true

        _, err = capture_io { push.send(chilled) }
        assert_empty err
        assert_equal ["chilled"], pull.receive
      ensure
        Warning[:deprecated] = deprecated unless deprecated.nil?
        push&.close
        pull&.close
      end
    end


    it "forwards a received message without copying it" do
      Async do
        pull = OMQ::PULL.new
        uri  = pull.bind("ruby://forward-#{SecureRandom.hex(4)}").to_s
        push = OMQ::PUSH.new
        push.connect(uri)

        received = ["a", "b"].map { |part| part.b.freeze }.freeze
        push.send(received)
        msg = pull.receive

        assert_same received, msg
      ensure
        push&.close
        pull&.close
      end
    end

  end
end
