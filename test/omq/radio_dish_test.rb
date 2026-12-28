# frozen_string_literal: true

require_relative "../test_helper"
require "omq/radio_dish"

class OMQRadioDishTest < Minitest::Spec
  describe "RADIO/DISH over inproc" do
    before { OMQ::Transport::Inproc.reset! }

    it "delivers messages to joined groups" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-1")
        dish  = OMQ::DISH.connect("ruby://rd-1")
        dish.join("weather")

        Async::Task.current.yield

        radio.publish("weather", "72F")
        msg = dish.receive
        assert_equal ["weather", "72F"], msg
      ensure
        dish&.close
        radio&.close
      end
    end

    it "filters by exact group match" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-2")
        dish  = OMQ::DISH.connect("ruby://rd-2")
        dish.join("weather")

        Async::Task.current.yield

        radio.publish("sports", "goal!")
        radio.publish("weather", "sunny")

        msg = dish.receive
        assert_equal ["weather", "sunny"], msg
      ensure
        dish&.close
        radio&.close
      end
    end

    it "supports send with group: kwarg" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-3")
        dish  = OMQ::DISH.connect("ruby://rd-3")
        dish.join("news")

        Async::Task.current.yield

        radio.send("headline", group: "news")
        msg = dish.receive
        assert_equal ["news", "headline"], msg
      ensure
        dish&.close
        radio&.close
      end
    end

    it "supports << with [group, body] array" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-4")
        dish  = OMQ::DISH.connect("ruby://rd-4")
        dish.join("alerts")

        Async::Task.current.yield

        radio << ["alerts", "fire"]
        msg = dish.receive
        assert_equal ["alerts", "fire"], msg
      ensure
        dish&.close
        radio&.close
      end
    end

    it "stops delivering after leave" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-5")
        dish  = OMQ::DISH.connect("ruby://rd-5")
        dish.join("weather")

        Async::Task.current.yield

        radio.publish("weather", "first")
        assert_equal ["weather", "first"], dish.receive

        dish.leave("weather")
        Async::Task.current.yield

        radio.publish("weather", "second")

        # Should not receive — set a short timeout
        dish.read_timeout = 0.05
        assert_raises(IO::TimeoutError) { dish.receive }
      ensure
        dish&.close
        radio&.close
      end
    end

    it "refuses group names over 255 bytes, which no message can carry" do
      Async do
        radio = OMQ::RADIO.new
        dish  = OMQ::DISH.new

        assert_raises(ArgumentError) { dish.join("ä" * 128) }
        assert_raises(ArgumentError) { radio.publish("g" * 256, "body") }
        assert_raises(ArgumentError) { radio.send("body", group: "g" * 256) }

        dish.join("g" * 255)
        radio.publish("g" * 255, "body")
      ensure
        radio&.close
        dish&.close
      end
    end


    it "serves other peers while one stops reading" do
      Async do |task|
        radio        = OMQ::RADIO.new
        radio.sndbuf = 65_536
        port         = radio.bind("tcp://127.0.0.1:0").port

        stuck = raw_zmtp_peer(port, "DISH")
        stuck.send_command(Protocol::ZMTP::Codec::Command.join("g"))
        radio.subscriber_joined.wait

        dish = OMQ::DISH.new(nil, group: "g")
        dish.connect("tcp://127.0.0.1:#{port}")
        wait_until { radio.publish("g", "ready"); dish.wait_readable(0) }

        # More than the stuck peer's socket buffers hold.
        body     = "x" * 65_536
        receiver = task.async { nil until dish.receive == ["g", "last"] }
        200.times { radio.publish("g", body) }
        radio.publish("g", "last")
        receiver.wait
      ensure
        radio&.stop
        dish&.close
        stuck&.close
      end
    end


    it "drops messages while there is no peer" do
      Async do |task|
        radio = OMQ::RADIO.bind("tcp://127.0.0.1:0")
        2_000.times { radio.publish("g", "nobody") }
        radio.close
        assert_predicate radio.engine, :torn_down?
      ensure
        radio&.stop
      end
    end


    it "supports group: kwarg in DISH constructor" do
      Sync do
        radio = OMQ::RADIO.bind("ruby://rd-6")
        dish  = OMQ::DISH.connect("ruby://rd-6", group: "data")

        Async::Task.current.yield

        radio.publish("data", "payload")
        msg = dish.receive
        assert_equal ["data", "payload"], msg
      ensure
        dish&.close
        radio&.close
      end
    end
  end
end
