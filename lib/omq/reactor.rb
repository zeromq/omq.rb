# frozen_string_literal: true

require "async"
require "timeout"

module OMQ
  # Shared IO reactor for the Ruby backend.
  #
  # When user code runs inside an Async reactor, engine tasks are
  # spawned directly under the caller's Async task. When no reactor
  # is available (e.g. bare Thread.new), a single shared IO thread
  # hosts all engine tasks — mirroring libzmq's IO thread.
  #
  # Engines obtain the IO thread's root task via {.root_task} and
  # use it as their @parent_task. Blocking operations from the main
  # thread are dispatched to the IO thread via {.run}.
  #
  module Reactor
    # A block dispatched from a non-Async thread to the IO thread.
    #
    # @!attribute [r] requeue_to
    #   @return [#requeue_recv, nil] set for receives: takes back a
    #     message whose caller gave up after it was dequeued
    #
    class Job
      attr_reader   :block, :timeout, :requeue_to, :promise
      attr_accessor :task


      def initialize(block, timeout, requeue_to)
        @block      = block
        @timeout    = timeout
        @requeue_to = requeue_to
        @promise    = Async::Promise.new
        @task       = nil
      end


      # Drops the block once it ran. Async may still refer to a finished
      # task, and through it to its job; the block must not keep the
      # socket it refers to from being garbage collected.
      #
      def finish!
        @block = nil
      end

    end


    # Sent by a caller that stopped waiting for its {Job} (e.g. on
    # +Interrupt+ or +Thread#raise+).
    #
    Abandon = Data.define(:job)


    THREAD_NAME = 'omq-io'
    NATIVE_FIBER_SCHEDULER = RUBY_ENGINE != "jruby" &&
                             Fiber.respond_to?(:scheduler) &&
                             Fiber.method(:scheduler).source_location.nil?

    @mutex      = Mutex.new
    @pid        = nil
    @thread     = nil
    @root_task  = nil
    @work_queue = nil
    @lingers    = Hash.new(0) # linger value → count of active sockets
    @engines    = Set.new     # open Ruby engines on the IO thread


    class << self
      # @return [Hash{Numeric => Integer}] linger value → active socket
      #   count, for sockets native backends run
      #
      attr_reader :lingers


      # @return [Set<Engine>] Ruby engines the IO thread runs, until
      #   they finished closing
      #
      attr_reader :engines


      # @return [Thread, nil] the IO thread, once started
      #
      attr_reader :thread


      def native_fiber_scheduler?
        NATIVE_FIBER_SCHEDULER
      end


      # Returns the root Async task inside the shared IO thread.
      # Starts the thread exactly once (double-checked lock).
      #
      # @return [Async::Task]
      #
      def root_task
        pid = Process.pid
        return @root_task if @root_task && @pid == pid

        reset_after_fork if @pid && @pid != pid

        @mutex.synchronize do
          return @root_task if @root_task && @pid == pid

          ready        = Thread::Queue.new
          @work_queue  = Async::Queue.new
          @thread      = Thread.new { run_reactor(ready) }
          @thread.name = THREAD_NAME
          @root_task   = ready.pop
          @pid         = pid

          at_exit { stop! }
        end

        @root_task
      end


      # Runs a block inside the Async reactor.
      #
      # Inside an Async reactor: runs directly.
      # Outside: dispatches to the shared IO thread and blocks
      # the calling thread until the result is available. If the
      # calling thread stops waiting (+Interrupt+, +Thread#raise+,
      # +Thread#kill+), the dispatched work is cancelled before it
      # consumes anything; a message it already dequeued goes back to
      # +requeue_to+. A trap handler waits from a helper thread, since
      # it can't take the lock waiting needs (e.g. +trap("INT") {
      # socket.close }+).
      #
      # @param timeout [Numeric, nil] timeout in seconds
      # @param requeue_to [#requeue_recv, nil] marks the block as a
      #   receive (see {Job#requeue_to})
      # @return [Object] the block's return value
      #
      def run(timeout: nil, requeue_to: nil, &block)
        task = Async::Task.current?

        if task
          if timeout
            task.with_timeout(timeout, IO::TimeoutError) { yield }
          else
            yield
          end
        elsif !native_fiber_scheduler?
          if timeout
            Timeout.timeout(timeout, IO::TimeoutError) { yield }
          else
            yield
          end
        elsif in_trap_handler?
          Thread.new { run(timeout:, requeue_to:, &block) }.value
        else
          job = Job.new(block, timeout, requeue_to)
          root_task # ensure started
          enqueue(job)
          wait_for(job)
        end
      end


      # Runs +block+ on the IO thread without waiting for it, if the IO
      # thread runs in this process. Its result and errors are dropped.
      # Takes no lock, so a finalizer can call it.
      #
      # @return [void]
      #
      def post(&block)
        return unless @root_task && @pid == Process.pid

        enqueue(Job.new(block, nil, nil))
      end


      # Registers the linger of a socket a native backend runs off the
      # IO thread. {.stop!} waits up to the longest one.
      #
      # @param seconds [Numeric, nil] linger value
      #
      def track_linger(seconds)
        @lingers[seconds || 0] += 1
      end


      # Registers an open Ruby engine that runs on the IO thread, so
      # stopping the IO thread closes it too, and waits for its linger.
      #
      # @param engine [Engine]
      #
      def register(engine)
        @engines << engine
      end


      # Unregisters an engine once it closed.
      #
      # @param engine [Engine]
      #
      def unregister(engine)
        @engines.delete(engine)
      end


      # Unregisters a socket's linger value.
      #
      # @param seconds [Numeric, nil] linger value
      #
      def untrack_linger(seconds)
        key            = seconds || 0
        @lingers[key] -= 1

        if @lingers[key] <= 0
          @lingers.delete(key)
        end
      end


      # Stops the shared IO thread.
      #
      # @return [void]
      #
      def stop!
        if @pid && @pid != Process.pid
          reset_after_fork
          return
        end

        return unless @thread&.alive?

        wait = exit_wait

        @work_queue << nil if @work_queue
        @thread&.join(wait + 1)

        @thread     = nil
        @root_task  = nil
        @work_queue = nil
        @pid        = nil
        @lingers.clear
        @engines.clear
      end


      private


      # Seconds {.stop!} waits for the IO thread to finish: the longest
      # linger of its sockets, an infinite one counting as
      # {Engine.exit_linger}.
      #
      # @return [Numeric]
      #
      def exit_wait
        lingers = @lingers.keys + @engines.to_a.map { |engine| engine.options.linger }

        lingers.map { |linger| linger&.finite? ? linger : Engine.exit_linger }.max || 0
      end


      # Ruby raises +ThreadError+ when a signal trap handler takes a
      # Mutex, and has no other way to tell that code runs in one.
      #
      # @return [Boolean]
      #
      def in_trap_handler?
        Mutex.new.synchronize { false }
      rescue ThreadError
        true
      end


      def reset_after_fork
        parent = @pid
        @engines.each { |engine| engine.forked!(parent) }

        @mutex      = Mutex.new
        @thread     = nil
        @root_task  = nil
        @work_queue = nil
        @pid        = nil
        @lingers.clear
        @engines.clear
      end


      # Hands a work item to the IO thread. If the reactor is shutting
      # down, a {Job} is settled as stopped instead.
      #
      # @param item [Job, Abandon]
      #
      def enqueue(item)
        queue = @work_queue
        raise Async::Queue::ClosedError unless queue

        queue << item
      rescue Async::Queue::ClosedError
        settle_stopped(item) if item.is_a?(Job)
      end


      # Settles a job that won't run to completion because the reactor
      # stops: receives get +nil+ (like a closed socket), anything else
      # raises {SocketClosedError}.
      #
      # @param job [Job]
      #
      def settle_stopped(job)
        if job.requeue_to
          job.promise.resolve(nil)
        else
          job.promise.reject(SocketClosedError.new("OMQ reactor stopped"))
        end
      end


      # Waits for a dispatched job. If the caller stops waiting
      # (+Interrupt+, +Thread#raise+, +Thread#kill+), the IO thread is
      # told to cancel the job or hand back its result. Only that rare
      # path masks interrupts: +Thread.handle_interrupt+ on every call
      # costs extra GVL handoffs.
      #
      # @param job [Job]
      # @return [Object] the job's value
      #
      def wait_for(job)
        returned = false
        value    = job.promise.wait
        returned = true
        value
      ensure
        unless returned || job.promise.failed?
          Thread.handle_interrupt(Object => :never) { enqueue(Abandon.new(job)) }
        end
      end


      # Runs the shared Async reactor.
      #
      # Processes work items dispatched via {.run} while engine
      # tasks (accept loops, pumps, etc.) run as transient children.
      # On shutdown, closes the engines still open first, so a thread
      # woken from a blocked call sees its socket closed, then stops jobs
      # still blocked so their threads wake up. The reactor exits once
      # the closed sockets finished lingering: up to their linger, or
      # {Engine.exit_linger} for an infinite one.
      #
      # @param ready [Thread::Queue] receives the root task once started
      #
      def run_reactor(ready)
        queue = @work_queue

        Async do |task|
          running = Set.new
          ready.push(task)

          begin
            while (item = queue.dequeue)
              case item
              when Job
                start_job(item, task, running)
              when Abandon
                abandon_job(item.job)
              end
            end
          ensure
            queue.close
            @engines.to_a.each(&:close)

            # Jobs enqueued after the stop signal never start.
            while (item = queue.dequeue)
              settle_stopped(item) if item.is_a?(Job)
            end

            running.to_a.each { |job| job.task.stop }
          end
        end
      end


      # Runs a job's block in its own task. The job is in +running+
      # until its task finishes.
      #
      # @param job [Job]
      # @param parent [Async::Task]
      # @param running [Set<Job>]
      #
      def start_job(job, parent, running)
        running << job

        job.task = parent.async do |t|
          value = if job.timeout
            t.with_timeout(job.timeout, IO::TimeoutError) { job.block.call }
          else
            job.block.call
          end

          job.promise.resolve(value)
        rescue Async::Stop
          settle_stopped(job)
        rescue Exception => error
          job.promise.reject(error)
        ensure
          job.finish!
          running.delete(job)
        end
      end


      # Handles a job whose caller stopped waiting. A job still
      # blocked is stopped before it consumes anything. A receive that
      # already completed hands its message back, so the next receive
      # returns it.
      #
      # @param job [Job]
      #
      def abandon_job(job)
        if job.promise.resolved?
          value = job.promise.value

          if job.promise.completed? && value && job.requeue_to.respond_to?(:requeue_recv)
            job.requeue_to.requeue_recv(value)
          end
        else
          job.task&.stop
        end
      end

    end
  end
end
