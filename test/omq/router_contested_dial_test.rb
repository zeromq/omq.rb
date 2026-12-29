# frozen_string_literal: true

require_relative "../test_helper"

# A ROUTER keeps one connection per identity, so connects that lead to the
# same peer must not keep replacing each other.
class OMQRouterContestedDialTest < Minitest::Spec
  def router(identity)
    OMQ::ROUTER.new(nil, linger: 0).tap do |socket|
      socket.identity           = identity
      socket.reconnect_interval = RECONNECT_INTERVAL
      socket.router_mandatory   = true
    end
  end


  def bound(identity)
    socket = router(identity)
    [socket, socket.bind("tcp://127.0.0.1:0").to_s]
  end


  # Waits until no handshake finished for +quiet+ seconds.
  #
  # @return [Integer] how many finished until then
  def handshakes_until_quiet(sockets, quiet: 0.25)
    count = 0
    last  = Async::Clock.now
    sockets.each do |socket|
      socket.monitor do |event|
        next unless event.type == :handshake_succeeded
        count += 1
        last   = Async::Clock.now
      end
    end

    yield
    wait_until { count > 0 && Async::Clock.now - last > quiet }
    count
  end


  def assert_reaches(from, to)
    from << [to.identity, "hello"]
    assert_equal [from.identity, "hello"], to.receive
  end


  it "settles on one connection when two ROUTERs connect to each other" do
    Async do
      a, a_endpoint = bound("a")
      b, b_endpoint = bound("b")

      count = handshakes_until_quiet([a, b]) do
        a.connect(b_endpoint)
        b.connect(a_endpoint)
      end

      assert_operator count, :<, 20
      assert_equal [1, 1], [a, b].map(&:connection_count)
      assert_reaches a, b
      assert_reaches b, a
    ensure
      a&.close
      b&.close
    end
  end


  it "settles on one connection when two connects lead to one ROUTER" do
    Async do
      a             = router("a")
      b, b_endpoint = bound("b")
      other         = b.bind(b_endpoint.sub("127.0.0.1", "127.0.0.2")).to_s

      count = handshakes_until_quiet([a]) do
        a.connect(b_endpoint)
        a.connect(other)
      end

      assert_operator count, :<, 10
      wait_until { [a, b].map(&:connection_count) == [1, 1] }
      assert_reaches a, b
      assert_reaches b, a
    ensure
      a&.close
      b&.close
    end
  end


  it "dials again once the connection that replaced it ends" do
    Async do
      a, a_endpoint = bound("a")
      b, b_endpoint = bound("b")

      a.connect(b_endpoint)
      wait_connected(a, b)

      # Takes over the identity at both ends.
      dealer = OMQ::DEALER.new(nil, linger: 0)
      dealer.identity = "b"
      dealer.connect(a_endpoint)
      dealer << "from the dealer"
      assert_equal ["b", "from the dealer"], a.receive
      assert_equal 1, a.connection_count

      dealer.close
      a << ["b", "queued for the redial"]
      assert_equal ["a", "queued for the redial"], b.receive
    ensure
      dealer&.close
      a&.close
      b&.close
    end
  end


  it "still dials an endpoint whose peer moved to another one" do
    Async do
      a                   = router("a")
      b, old_endpoint     = bound("b")
      other, new_endpoint = bound("other")

      a.connect(old_endpoint)
      wait_connected(a, b)
      b.close
      other.close
      wait_until { a.connection_count.zero? }

      b     = router("b").tap { |socket| socket.bind(new_endpoint) }
      a.connect(new_endpoint)
      wait_connected(b)
      other = router("other").tap { |socket| socket.bind(old_endpoint) }
      wait_connected(other)

      wait_until { a.connection_count == 2 }
      assert_reaches a, b
      assert_reaches a, other
    ensure
      a&.close
      b&.close
      other&.close
    end
  end


  it "sends what waited for a peer over the connection that replaces it" do
    Async do
      a, a_endpoint = bound("a")
      b, b_endpoint = bound("b")

      a.connect(b_endpoint)
      wait_connected(a, b)
      b.close
      wait_until { a.connection_count.zero? }
      a << ["b", "waiting"]

      dealer = OMQ::DEALER.new(nil, linger: 0)
      dealer.identity = "b"
      dealer.connect(a_endpoint)
      assert_equal ["waiting"], dealer.receive
    ensure
      dealer&.close
      a&.close
      b&.close
    end
  end
end
