# frozen_string_literal: true

require "minitest/autorun"
require "rbconfig"
require "omq"
require "async"
require_relative "async_spec"

# Silence Async/Console warnings in tests (e.g. unhandled task exceptions
# that are expected during protocol-error and disconnect tests).
require "console"
Console.logger = Console::Logger.new(Console::Output::Null.new)
Warning[:experimental] = false

# Fast reconnect interval for tests.
# Production default is 0.1s — tests use 0.01s to cut dead time.
RECONNECT_INTERVAL = 0.01

# Hard per-test timeout: any Async block that runs longer than this
# raises Async::TimeoutError and fails the test immediately.
TEST_ASYNC_TIMEOUT = 1

module Kernel
  alias_method :_Async_base, :Async
  private :_Async_base

  # Hard per-test timeout wrapper. Only applied to Async blocks running
  # on the main thread — OMQ's Reactor runs its own long-lived Async
  # loop on a dedicated I/O thread, and wrapping that in a timeout
  # would kill the reactor mid-suite.
  #
  def Async(&block)
    return _Async_base unless block
    return _Async_base(&block) unless Thread.current == Thread.main

    _Async_base do |task|
      task.with_timeout(TEST_ASYNC_TIMEOUT) { block.call(task) }
    end
  end
end

# Opens a hand-driven ZMTP peer to 127.0.0.1:+port+ and completes the
# NULL handshake. Lets tests send what a misbehaving peer would send.
#
# @return [Protocol::ZMTP::Connection]
def raw_zmtp_peer(port, socket_type, identity: "")
  io   = IO::Stream::Buffered.wrap(Socket.tcp("127.0.0.1", port))
  conn = Protocol::ZMTP::Connection.new(io, socket_type: socket_type, identity: identity)
  conn.handshake!
  conn
end


# Waits for every +socket+ to have at least one peer connection.
# Uses each socket's peer_connected promise instead of sleeping.
def wait_connected(*sockets, timeout: 2)
  barrier = Async::Barrier.new

  sockets.each do |s|
    barrier.async { s.peer_connected.wait }
  end

  Async::Task.current.with_timeout(timeout) do
    barrier.wait
  end
ensure
  barrier&.stop
end


# Runs other tasks until the block returns true, for state that nothing
# signals. The per-test timeout ends a wait that never comes true.
def wait_until
  sleep 0.001 until yield
end


# Runs +script+ in a fresh Ruby process with OMQ loaded. Output is
# stdout and stderr together.
#
# @yieldparam output [IO] the output while the script runs, if a block
#   is given; what the block doesn't read is returned
# @return [Array(String, Process::Status, nil)] output and exit status
#   (nil if the process didn't exit within +timeout+)
def run_script(script, timeout: 5)
  lib            = File.expand_path("../lib", __dir__)
  reader, writer = IO.pipe
  # Not -romq: since Ruby 4.1, Bundler is only set up after -r libraries.
  pid            = Process.spawn(RbConfig.ruby, "-W:no-experimental", "-I", lib, "-e", 'require "omq"', "-e", script,
                                 out: writer, err: writer)
  writer.close
  waiter = Process.detach(pid)

  yield reader if block_given?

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
