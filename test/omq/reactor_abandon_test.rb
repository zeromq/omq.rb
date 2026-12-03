# frozen_string_literal: true

require_relative "../test_helper"
require "rbconfig"

class OMQReactorAbandonTest < Minitest::Spec
  LIB_DIR = File.expand_path("../../lib", __dir__)


  # Runs +script+ in a fresh Ruby process with OMQ loaded.
  #
  # @return [Array(String, Process::Status, nil)] output and exit status
  #   (nil if the process didn't exit within +timeout+)
  def run_script(script, timeout: 5)
    reader, writer = IO.pipe
    pid    = Process.spawn(RbConfig.ruby, "-I", LIB_DIR, "-romq", "-e", script, out: writer, err: writer)
    writer.close
    waiter = Process.detach(pid)

    unless waiter.join(timeout)
      Process.kill(:KILL, pid)
      waiter.join
      return [reader.read, nil]
    end

    [reader.read, waiter.value]
  ensure
    reader&.close
    writer&.close unless writer&.closed?
  end


  describe "non-Async receive interrupted by another thread" do
    before { OMQ::Transport::Inproc.reset! }

    it "keeps the next message" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port
      push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")

      receiver = Thread.new do
        pull.receive
      rescue Interrupt
        :interrupted
      end
      Thread.pass until receiver.stop?
      receiver.raise(Interrupt)
      assert_equal :interrupted, receiver.value

      push << "after"
      pull.read_timeout = 1
      assert_equal ["after"], pull.receive
    ensure
      push&.close
      pull&.close
    end


    it "hands back a message it already dequeued" do
      pull   = OMQ::PULL.new
      port   = pull.bind("tcp://127.0.0.1:0").port
      push   = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
      engine = pull.instance_variable_get(:@engine)
      waiter = Thread.current

      push << "first"
      push << "second"

      assert_raises(Interrupt) do
        OMQ::Reactor.run(requeue_to: engine) do
          msg = engine.dequeue_recv
          waiter.raise(Interrupt)
          msg
        end
      end

      pull.read_timeout = 1
      assert_equal ["first"], pull.receive
      assert_equal ["second"], pull.receive
    ensure
      push&.close
      pull&.close
    end


    it "doesn't retain finished calls" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port
      push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
      pull.read_timeout = 1

      push << "warmup"
      pull.receive
      GC.start
      before = ObjectSpace.each_object(Async::Task).count

      1_000.times do
        push << "x"
        pull.receive
      end

      GC.start
      after = ObjectSpace.each_object(Async::Task).count
      assert_operator after - before, :<, 100
    ensure
      push&.close
      pull&.close
    end
  end


  describe "reactor shutdown" do
    it "exits while another thread is blocked in receive" do
      output, status = run_script(<<~RUBY)
        sub = OMQ::SUB.new
        sub.subscribe("")
        sub.bind("tcp://127.0.0.1:0")
        receiver = Thread.new { loop { sub.receive } }
        Thread.pass until receiver.stop?
        puts "exiting"
      RUBY

      refute_nil status, "process hung at exit:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "exiting\n", output
    end


    it "wakes a blocked receiver with nil and a blocked sender with SocketClosedError" do
      output, status = run_script(<<~RUBY)
        pull = OMQ::PULL.new
        pull.bind("tcp://127.0.0.1:0")
        push = OMQ::PUSH.new
        push.send_hwm = 1
        push.bind("tcp://127.0.0.1:0")

        receiver = Thread.new { pull.receive }
        sender   = Thread.new do
          3.times { push << "x" }
          :sent
        rescue OMQ::SocketClosedError => error
          error.class
        end
        Thread.pass until receiver.stop? && sender.stop?

        OMQ::Reactor.stop!
        p [receiver.value, sender.value]
      RUBY

      refute_nil status, "process hung:\n#{output}"
      assert_predicate status, :success?, output
      assert_equal "[nil, OMQ::SocketClosedError]\n", output
    end
  end
end
