# frozen_string_literal: true

require_relative "../../test_helper"
require "omq/radio_dish"

class OMQTransportUDPTest < Minitest::Spec
  describe "UDP transport" do
    it "delivers a message to a joined group" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15550")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15550")
        dish.join("weather")
        Async::Task.current.yield

        radio.publish("weather", "sunny")
        assert_equal ["weather", "sunny"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end

    it "keeps messages while it looks up the host name" do
      Async do
        dish  = OMQ::DISH.new(nil, group: "weather")
        dish.bind("udp://localhost:15562")
        radio = OMQ::RADIO.connect("udp://localhost:15562")
        radio.publish("weather", "sunny")

        assert_equal ["weather", "sunny"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end


    it "drops a message too large for one datagram and keeps sending" do
      Async do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15559")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15559")
        dish.join("weather")
        Async::Task.current.yield

        radio.publish("weather", "x" * 70_000)
        radio.publish("weather", "y" * 20_000)
        assert_equal ["weather", "y" * 20_000], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end


    it "yields while skipping a flood of datagrams for other groups" do
      Async do |task|
        socket = Object.new
        def socket.recvfrom_nonblock(_size)
          [OMQ::Transport::UDP.encode_datagram("noise", "x")]
        end

        conn   = OMQ::Transport::UDP::DishConnection.new(socket)
        reader = task.async { conn.receive_message }

        # Only reached if the reader yields while it skips datagrams.
        pass
      ensure
        reader&.stop
      end
    end


    it "delivers over IPv6" do
      skip "no IPv6 loopback" unless Socket.ip_address_list.any?(&:ipv6_loopback?)

      Async do
        dish  = OMQ::DISH.bind("udp://[::1]:15561")
        radio = OMQ::RADIO.connect("udp://[::1]:15561")
        dish.join("weather")
        Async::Task.current.yield

        radio.publish("weather", "v6")
        assert_equal ["weather", "v6"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end


    it "joins the group when DISH binds a multicast address" do
      Async do
        group = "udp://239.255.77.7:15562"

        begin
          first = OMQ::DISH.bind(group)
        rescue SystemCallError => e
          skip "no multicast here: #{e.message}"
        end

        second = OMQ::DISH.bind(group) # same group and port

        radio = OMQ::RADIO.connect(group)
        [first, second].each { |dish| dish.join("weather") }
        Async::Task.current.yield

        radio.publish("weather", "everyone")
        assert_equal ["weather", "everyone"], first.receive
        assert_equal ["weather", "everyone"], second.receive
      ensure
        radio&.close
        second&.close
        first&.close
      end
    end


    it "filters messages to un-joined groups" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15551")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15551")
        dish.join("weather")
        Async::Task.current.yield

        radio.publish("sports", "goal!")
        radio.publish("weather", "rainy")

        assert_equal ["weather", "rainy"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end

    it "supports group: kwarg on RADIO#send" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15552")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15552")
        dish.join("news")
        Async::Task.current.yield

        radio.send("headline", group: "news")
        assert_equal ["news", "headline"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end

    it "supports << with [group, body] on RADIO" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15553")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15553")
        dish.join("alerts")
        Async::Task.current.yield

        radio << ["alerts", "fire"]
        assert_equal ["alerts", "fire"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end

    it "stops delivering after leave" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15554")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15554")
        dish.join("weather")
        Async::Task.current.yield

        radio.publish("weather", "first")
        assert_equal ["weather", "first"], dish.receive

        dish.leave("weather")
        Async::Task.current.yield

        radio.publish("weather", "second")

        dish.read_timeout = 0.1
        assert_raises(IO::TimeoutError) { dish.receive }
      ensure
        radio&.close
        dish&.close
      end
    end

    it "receives from multiple groups" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15555")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15555")
        dish.join("a")
        dish.join("b")
        Async::Task.current.yield

        radio.publish("a", "msg-a")
        radio.publish("b", "msg-b")

        received = [dish.receive, dish.receive].sort_by(&:first)
        assert_equal [["a", "msg-a"], ["b", "msg-b"]], received
      ensure
        radio&.close
        dish&.close
      end
    end

    it "supports group: kwarg in DISH constructor" do
      Sync do
        dish  = OMQ::DISH.bind("udp://127.0.0.1:15556", group: "data")
        radio = OMQ::RADIO.connect("udp://127.0.0.1:15556")
        Async::Task.current.yield

        radio.publish("data", "payload")
        assert_equal ["data", "payload"], dish.receive
      ensure
        radio&.close
        dish&.close
      end
    end
  end
end
