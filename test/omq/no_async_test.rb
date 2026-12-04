# frozen_string_literal: true

require_relative "../test_helper"
require "timeout"

class OMQNoAsyncTest < Minitest::Spec
  describe "non-Async usage" do
    before { OMQ::Transport::Inproc.reset! }

    it "sends and receives without an Async block" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port
      push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")

      push << "hello"
      assert_equal ["hello"], pull.receive
    ensure
      push&.close
      pull&.close
    end


    it "unregisters a socket from the IO thread once it closed" do
      a = OMQ::PUSH.new.tap { |s| s.linger = 0 }
      b = OMQ::PUSH.new.tap { |s| s.linger = 0 }
      a.bind("tcp://127.0.0.1:0")
      b.bind("tcp://127.0.0.1:0")

      engines = OMQ::Reactor.engines
      assert_includes engines, a.engine
      assert_includes engines, b.engine

      a.close
      refute_includes engines, a.engine
      assert_includes engines, b.engine

      b.close
      refute_includes engines, b.engine
    ensure
      a&.close
      b&.close
    end


    it "starts a fresh background reactor after fork" do
      OMQ::Reactor.root_task

      reader, writer = IO.pipe
      pid = fork do
        reader.close
        OMQ::Reactor.run { writer.write("ok") }
        writer.close
        exit! 0
      rescue => error
        writer.write("#{error.class}: #{error.message}") rescue nil
        writer.close rescue nil
        exit! 1
      end

      writer.close
      result = Timeout.timeout(2) { reader.read }
      _, status = Process.wait2(pid)

      assert_predicate status, :success?
      assert_equal "ok", result
    rescue Timeout::Error
      Process.kill("KILL", pid) rescue nil
      Process.wait(pid) rescue nil
      flunk "child inherited a stale OMQ::Reactor"
    ensure
      reader&.close
      writer&.close
    end


    it "raises in a forked child for a socket made before fork" do
      pull = OMQ::PULL.new
      port = pull.bind("tcp://127.0.0.1:0").port
      push = OMQ::PUSH.connect("tcp://127.0.0.1:#{port}")
      push << "before"
      assert_equal ["before"], pull.receive

      reader, writer = IO.pipe
      pid = fork do
        reader.close

        result = begin
          push << "child"
          "sent"
        rescue OMQ::SocketDeadError => error
          error.message[/fork/] ? "dead" : error.message
        end

        push.close
        writer.write("#{result} #{push.closed?}")
        writer.close
        exit! 0
      end

      writer.close
      result = Timeout.timeout(2) { reader.read }
      Process.wait(pid)
      assert_equal "dead true", result

      # The child left the parent's connection alone.
      push << "after"
      assert_equal ["after"], pull.receive
    rescue Timeout::Error
      Process.kill("KILL", pid) rescue nil
      Process.wait(pid) rescue nil
      flunk "child hung on a socket made before fork"
    ensure
      reader&.close
      writer&.close
      push&.close
      pull&.close
    end
  end
end
