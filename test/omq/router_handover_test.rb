# frozen_string_literal: true

require_relative "../test_helper"

# A client that closes and connects again under the same identity can be back
# before the ROUTER read its last messages.
class OMQRouterHandoverTest < Minitest::Spec
  before { OMQ::Transport::Inproc.reset! }


  def dealer(endpoint, **options)
    OMQ::DEALER.new.tap do |socket|
      socket.identity           = "worker"
      socket.reconnect_interval = 60 # no redial to take the identity back
      options.each { |name, value| socket.public_send(:"#{name}=", value) }
      socket.connect(endpoint)
    end
  end


  def numbered(range)
    range.map { |i| ["worker", i.to_s] }
  end


  def pass_on(from, to)
    loop do
      data = from.readpartial(100_000)
      to.write(data)
      yield data if block_given?
    end
  rescue IOError, SystemCallError
    to.close_write rescue nil # not #close: the other direction still reads
  end


  def send_numbered(socket, range)
    range.each { |i| socket << i.to_s }
  end


  ["tcp://127.0.0.1:0", "ipc://@omq-handover-#{$$}", "inproc://handover"].each do |endpoint|
    it "delivers what each replaced connection sent, in order, over #{endpoint[/\w+/]}" do
      Async do |task|
        router = OMQ::ROUTER.new(nil, linger: 0)
        router.recv_hwm = 10
        uri = router.bind(endpoint).to_s

        clients = task.async do
          3.times do |i|
            client = dealer(uri)
            send_numbered(client, (i * 100)...(i * 100 + 100))
            client.close
          end

          dealer(uri).tap { |socket| socket << "300" }
        end

        assert_equal numbered(0..300), Array.new(301) { router.receive }

        last = clients.wait
        router << ["worker", "reply"]
        assert_equal ["reply"], last.receive
        wait_until { router.connection_count == 1 }
      ensure
        last&.close
        router&.close
      end
    end


    it "sends to the newer connection at once over #{endpoint[/\w+/]}" do
      Async do
        router = OMQ::ROUTER.new(nil, linger: 0)
        router.router_mandatory = true
        uri = router.bind(endpoint).to_s

        older = dealer(uri, linger: 0)
        older << "hi"
        router.receive

        newer = dealer(uri, linger: 0)
        wait_until { router.connection_count == 2 }
        router << ["worker", "reply"]
        assert_equal ["reply"], newer.receive
      ensure
        older&.close
        newer&.close
        router&.close
      end
    end


    it "stops waiting for a replaced peer that is silent over #{endpoint[/\w+/]}" do
      Async do
        router = OMQ::ROUTER.new(nil, linger: 0)
        uri    = router.bind(endpoint).to_s

        older = dealer(uri, linger: 0)
        older << "older"
        assert_equal ["worker", "older"], router.receive

        newer = dealer(uri, linger: 0)
        newer << "newer"
        assert_equal ["worker", "newer"], router.receive
        wait_until { router.connection_count == 1 }
      ensure
        older&.close
        newer&.close
        router&.close
      end
    end


    it "closes while a newer connection waits for its turn over #{endpoint[/\w+/]}" do
      Async do |task|
        router = OMQ::ROUTER.new(nil, linger: 0)
        router.recv_hwm = 1
        uri = router.bind(endpoint).to_s

        older = dealer(uri, linger: 0)
        task.async { send_numbered(older, 0...10) }
        newer = dealer(uri, linger: 0)
        wait_until { router.connection_count == 2 }
        task.async { send_numbered(newer, 0...10) }

        router.close
        newer.all_peers_gone.wait
        older.all_peers_gone.wait
      ensure
        older&.close
        newer&.close
        router&.close
      end
    end
  end


  it "delivers a large message that takes longer than the silence limit" do
    Async do |task|
      router = OMQ::ROUTER.new(nil, linger: 0)
      port   = router.bind("tcp://127.0.0.1:0").port

      # Trickles through a relay at 1 MB/s.
      relay  = TCPServer.new("127.0.0.1", 0)
      relays = task.async do
        client = relay.accept
        server = TCPSocket.new("127.0.0.1", port)
        task.async { pass_on(server, client) }
        pass_on(client, server) { |data| sleep data.bytesize / 1_000_000.0 }
      end

      older = dealer("tcp://127.0.0.1:#{relay.addr[1]}")
      older << "x" * 650_000
      wait_connected(router)
      older.close
      newer = dealer("tcp://127.0.0.1:#{port}")
      newer << "newer"

      assert_equal 650_000, router.receive.last.bytesize
      assert_equal ["worker", "newer"], router.receive
    ensure
      relays&.stop
      relay&.close
      newer&.close
      router&.close
    end
  end


  describe "the end of a replaced connection's input" do
    def input(recv_queue)
      OMQ::Routing::Handover::Input.new(Object.new, "worker", recv_queue, waits: false).tap(&:replace)
    end


    it "waits for the application" do
      Async do |task|
        queue  = Async::LimitedQueue.new(1)
        ending = task.async { input(queue).wait_for_end }
        queue << "unread"

        sleep OMQ::Routing::Handover::Input::QUIET + 0.1
        assert_predicate ending, :running?
      ensure
        ending&.stop
      end
    end


    it "comes after so much that the peer can't have closed" do
      Async do
        input = input(Async::LimitedQueue.new(1).tap { |queue| queue << "unread" })
        part  = "x" * 1024 * 1024
        64.times { input.receive([part]) }
        input.wait_for_end # returns although the queue is full
      end
    end
  end
end
