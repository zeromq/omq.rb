# frozen_string_literal: true

require_relative "../test_helper"

class OMQConflateQueueTest < Minitest::Spec
  it "keeps only the latest item" do
    queue = OMQ::ConflateQueue.new
    3.times { |i| queue.enqueue(i) }

    assert_equal 2, queue.dequeue
    assert_empty queue
    assert_nil queue.dequeue(timeout: 0)
  end


  it "keeps the latest item of each key, in the order of the first one" do
    queue = OMQ::ConflateQueue.new(&:first)
    [["a", 1], ["b", 1], ["a", 2]].each { |item| queue.enqueue(item) }

    assert_equal [["a", 2], ["b", 1]], 2.times.map { queue.dequeue }
    assert_empty queue
  end


  it "drops items for keys above the limit" do
    queue = OMQ::ConflateQueue.new(1, &:first)
    [["a", 1], ["b", 1], ["a", 2]].each { |item| queue.enqueue(item) }

    assert_equal ["a", 2], queue.dequeue
    assert_nil queue.dequeue(timeout: 0)
  end


  it "wakes a blocked dequeue with nil when closed" do
    queue  = OMQ::ConflateQueue.new
    waiter = Thread.new { queue.dequeue }
    Thread.pass until waiter.stop?
    queue.close

    assert_nil waiter.value
    assert_raises(ClosedQueueError) { queue.enqueue(1) }
  end


  it "loses no last item between threads" do
    queue  = OMQ::ConflateQueue.new
    reader = Thread.new { nil until queue.dequeue == 20_000 }
    20_001.times { |i| queue.enqueue(i) }

    assert reader.join(5), "the last item never arrived"
  ensure
    reader&.kill
  end
end
