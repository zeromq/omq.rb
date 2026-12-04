# frozen_string_literal: true

require_relative "../test_helper"

class OMQRouterDealerTest < Minitest::Spec
  describe "DEALER/ROUTER over inproc" do
    before { OMQ::Transport::Inproc.reset! }

    it "routes messages by identity" do
      Async do
        router = OMQ::ROUTER.bind("ruby://dealerrouter-1")
        dealer = OMQ::DEALER.new
        dealer.options.identity = "dealer-1"
        dealer.connect("ruby://dealerrouter-1")

        dealer.send("hello from dealer")
        msg = router.receive
        # ROUTER prepends identity frame
        assert_equal "dealer-1", msg[0]
        assert_equal "hello from dealer", msg[1]

        # Route reply back using identity
        router.send_to(msg[0], "hello back")
        reply = dealer.receive
        # DEALER sees the empty delimiter + message
        assert_equal ["", "hello back"], reply
      ensure
        dealer&.close
        router&.close
      end
    end

    it "silently drops messages to unknown identity by default" do
      Async do
        router = OMQ::ROUTER.bind("ruby://rm-1")
        dealer = OMQ::DEALER.new
        dealer.identity = "known"
        dealer.connect("ruby://rm-1")

        # Send to unknown identity — should not raise
        router.send(["unknown-peer", "", "hello"])

        # Known identity still works
        router.send_to("known", "hi")
        msg = dealer.receive
        assert_includes msg, "hi"
      ensure
        dealer&.close
        router&.close
      end
    end

    it "raises UnroutableError synchronously with router_mandatory" do
      Async do
        router = OMQ::ROUTER.bind("ruby://rm-2")
        router.router_mandatory = true

        assert_raises(OMQ::UnroutableError) do
          router.send(["nonexistent", "", "hello"])
        end

        # Router still works after the error
        dealer = OMQ::DEALER.new
        dealer.identity = "real"
        dealer.connect("ruby://rm-2")

        router.send_to("real", "works")
        msg = dealer.receive
        assert_includes msg, "works"
      ensure
        dealer&.close
        router&.close
      end
    end


    it "hands an identity over to a newer peer and drops the older one" do
      Async do
        router = OMQ::ROUTER.bind("inproc://rd-handover")
        router.router_mandatory = true
        events = Async::Queue.new
        router.monitor { |event| events << event if event.type == :disconnected }

        old_peer = OMQ::DEALER.new
        old_peer.identity = "worker"
        old_peer.connect("inproc://rd-handover")

        new_peer = OMQ::DEALER.new
        new_peer.identity = "worker"
        new_peer.connect("inproc://rd-handover")

        assert_match(/"worker" taken over by a newer peer/, events.dequeue.detail[:reason])
        assert_equal 1, router.connection_count

        router.send(["worker", "to the newer one"])
        assert_equal ["to the newer one"], new_peer.receive

        old_peer.close
        router.send(["worker", "still routable"])
        assert_equal ["still routable"], new_peer.receive
      ensure
        old_peer&.close
        new_peer&.close
        router&.close
      end
    end


    it "takes only the newer peer's messages after a handover over TCP" do
      Async do
        router = OMQ::ROUTER.new(linger: 0)
        port   = router.bind("tcp://127.0.0.1:0").port

        old_peer = OMQ::DEALER.new(linger: 0)
        old_peer.identity           = "worker"
        old_peer.reconnect_interval = 60 # no redial to take it back
        old_peer.connect("tcp://127.0.0.1:#{port}")
        old_peer << "from old"
        assert_equal ["worker", "from old"], router.receive

        new_peer = OMQ::DEALER.new(linger: 0)
        new_peer.identity = "worker"
        new_peer.connect("tcp://127.0.0.1:#{port}")
        new_peer << "from new"
        assert_equal ["worker", "from new"], router.receive

        old_peer.all_peers_gone.wait
        router << ["worker", "reply"]
        assert_equal ["reply"], new_peer.receive
        assert_equal 1, router.connection_count
      ensure
        old_peer&.close
        new_peer&.close
        router&.close
      end
    end

    it "unblocks a send to a peer that leaves while its queue is full" do
      Async do |task|
        router = OMQ::ROUTER.bind("inproc://rd-departed-block")
        router.send_hwm         = 1
        router.router_mandatory = true # block at HWM instead of dropping

        dealer = OMQ::DEALER.new(linger: 0)
        dealer.identity = "slow"
        dealer.recv_hwm = 1
        dealer.connect("inproc://rd-departed-block")

        sent  = 0
        flood = task.async do
          100.times do
            router.send(["slow", "x"])
            sent += 1
          end
        rescue OMQ::UnroutableError
          :unroutable
        end

        # Run the flood until it stops making progress: it is now
        # blocked at HWM on the stalled peer's queue.
        last = -1
        until sent == last
          last = sent
          10.times { task.yield }
        end

        assert_operator sent, :<, 100
        dealer.close

        # The blocked send returns; the next one finds no route.
        assert_equal :unroutable, flood.wait
      ensure
        flood&.stop
        router&.close
      end
    end

    it "drops messages to a peer at HWM unless router_mandatory is set" do
      Async do |task|
        router = OMQ::ROUTER.bind("inproc://rd-hwm-drop")
        router.send_hwm = 1

        dealer = OMQ::DEALER.new
        dealer.identity = "slow"
        dealer.recv_hwm = 1
        dealer.connect("inproc://rd-hwm-drop")

        # Nobody reads: everything past the HWMs is dropped, not blocked on.
        100.times { |i| router.send(["slow", i.to_s]) }

        received = []
        dealer.recv_timeout = 0.02
        loop { received << dealer.receive.first }
      rescue IO::TimeoutError
        assert_operator received.size, :<, 100
        assert_equal "0", received.first
      ensure
        dealer&.close
        router&.close
      end
    end
  end
end
