# frozen_string_literal: true

require_relative "../test_helper"

# What an XSUB sends that is no subscription is a message for the XPUB.
class OMQXPubXSubMessageTest < Minitest::Spec
  before { OMQ::Transport::Inproc.reset! }

  MESSAGES = [["\x02single".b], ["".b], ["header".b, "\x01body".b], ["\x01multipart".b, "body".b]].freeze


  %w[tcp://127.0.0.1:0 inproc://xsub-messages].each do |endpoint|
    it "delivers the messages of an XSUB to every XPUB over #{endpoint[/\w+/]}" do
      Async do
        xsub  = OMQ::XSUB.new
        xpubs = 2.times.map do |i|
          OMQ::XPUB.new.tap { |xpub| xsub.connect(xpub.bind(endpoint.start_with?("tcp") ? endpoint : "#{endpoint}-#{i}")) }
        end

        xsub << "\x01topic"
        xpubs.each { |xpub| assert_equal ["\x01topic".b], xpub.receive }

        MESSAGES.each { |message| xsub << message }
        xpubs.each { |xpub| assert_equal MESSAGES, MESSAGES.map { xpub.receive } }

        # None of them subscribed to anything.
        xpubs.first << "body"
        xpubs.first << "topic"
        assert_equal ["topic"], xsub.receive
      ensure
        xsub&.close
        xpubs&.each(&:close)
      end
    end
  end


  it "passes them through a proxy" do
    Async do |task|
      upstream  = OMQ::XPUB.bind("inproc://xsub-upstream")
      frontend  = OMQ::XSUB.connect("inproc://xsub-upstream")
      backend   = OMQ::XPUB.bind("inproc://xsub-downstream")
      task.async { OMQ.proxy(frontend, backend) }

      xsub = OMQ::XSUB.connect("inproc://xsub-downstream")
      MESSAGES.each { |message| xsub << message }
      assert_equal MESSAGES, MESSAGES.map { upstream.receive }
    ensure
      [xsub, backend, frontend, upstream].each { |socket| socket&.close }
    end
  end


  it "ignores them on a PUB" do
    Async do
      pub  = OMQ::PUB.bind("inproc://xsub-pub")
      xsub = OMQ::XSUB.connect("inproc://xsub-pub")
      [["header", "\x01"], "\x01topic"].each { |message| xsub << message }
      pub.subscriber_joined.wait

      ["other", "topic"].each { |message| pub << message }
      assert_equal ["topic"], xsub.receive
    ensure
      xsub&.close
      pub&.close
    end
  end
end
