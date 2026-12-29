# frozen_string_literal: true

require_relative "../test_helper"
require "omq/radio_dish"

class OMQConflateTest < Minitest::Spec
  describe "PUB conflate" do
    before { OMQ::Transport::Inproc.reset! }

    it "delivers only the latest message when conflate is enabled" do
      Async do
        pub = OMQ::PUB.new(nil, conflate: true)
        pub.bind("ruby://conflate-pub")

        sub = OMQ::SUB.connect("ruby://conflate-pub", subscribe: "")

        # Burst: many updates
        100.times { |i| pub.send("msg-#{i}") }

        sub.recv_timeout = 0.02
        received = []
        loop do
          received << sub.receive.first
        rescue IO::TimeoutError
          break
        end

        assert_operator received.size, :<, 100, "conflate should reduce message count"
        assert_equal "msg-99", received.last
      ensure
        pub&.close
        sub&.close
      end
    end

    it "ends a subscriber that falls behind on the latest message" do
      Async do
        pub        = OMQ::PUB.new(nil, conflate: true, send_hwm: 10)
        pub.sndbuf = 65_536
        port       = pub.bind("tcp://127.0.0.1:0").port

        raw = raw_zmtp_peer(port, "SUB")
        raw.send_command(Protocol::ZMTP::Codec::Command.subscribe("a"))
        pub.subscriber_joined.wait

        # More than the socket buffers and the send HWM hold.
        body = "x" * 65_536
        200.times do |i|
          pub << ["a", i.to_s, body]
          Async::Task.current.yield
        end
        pub << ["b", "not subscribed"]

        received = []
        received << raw.receive_message[1].to_i until received.last == 199
        assert_operator received.size, :<, 190
      ensure
        pub&.stop
        raw&.close
      end
    end


    it "delivers all messages when conflate is disabled" do
      Async do
        pub = OMQ::PUB.bind("ruby://no-conflate-pub")
        sub = OMQ::SUB.connect("ruby://no-conflate-pub", subscribe: "")

        10.times { |i| pub.send("msg-#{i}") }

        sub.recv_timeout = 0.02
        received = []
        loop do
          received << sub.receive.first
        rescue IO::TimeoutError
          break
        end

        assert_equal 10, received.size
      ensure
        pub&.close
        sub&.close
      end
    end
  end

  describe "RADIO conflate" do
    before { OMQ::Transport::Inproc.reset! }

    it "delivers only the latest message when conflate is enabled" do
      Async do
        radio = OMQ::RADIO.new(nil, conflate: true)
        radio.bind("ruby://conflate-radio")

        dish = OMQ::DISH.new(nil, group: "sensor")
        dish.connect("ruby://conflate-radio")

        100.times { |i| radio.publish("sensor", "value-#{i}") }

        dish.recv_timeout = 0.02
        received = []
        loop do
          received << dish.receive.last
        rescue IO::TimeoutError
          break
        end

        assert_operator received.size, :<, 100, "conflate should reduce message count"
        assert_equal "value-99", received.last
      ensure
        radio&.close
        dish&.close
      end
    end


    it "keeps the latest message of each group for a DISH that falls behind" do
      Async do
        radio        = OMQ::RADIO.new(nil, conflate: true)
        radio.sndbuf = 65_536
        port         = radio.bind("tcp://127.0.0.1:0").port

        raw = raw_zmtp_peer(port, "DISH")
        %w[a b].each { |group| raw.send_command(Protocol::ZMTP::Codec::Command.join(group)) }
        wait_until { radio.publish("b", "ready"); raw.instance_variable_get(:@io).io.wait_readable(0) }

        # More than the socket buffers hold.
        body = "x" * 65_536
        200.times do
          radio.publish("a", body)
          Async::Task.current.yield
        end
        radio.publish("a", "last a")
        radio.publish("b", "last b")
        radio.publish("c", "not joined")

        received = []
        received << raw.receive_message until received.last(2).map(&:last).sort == ["last a", "last b"]
        assert_operator received.size, :<, 190
      ensure
        radio&.stop
        raw&.close
      end
    end
  end
end
