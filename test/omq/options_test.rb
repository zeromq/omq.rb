# frozen_string_literal: true

require_relative "../test_helper"

class OMQOptionsTest < Minitest::Spec
  describe OMQ::Options do
    let(:options) { OMQ::Options.new }


    it "takes libzmq's -1 for no limit" do
      options.linger           = -1
      options.read_timeout     = -1
      options.write_timeout    = -1
      options.max_message_size = -1
      options.sndbuf           = -1
      options.rcvbuf           = -1
      options.heartbeat_timeout = -1

      assert_equal Float::INFINITY, options.linger
      assert_nil options.read_timeout
      assert_nil options.write_timeout
      assert_nil options.max_message_size
      assert_nil options.sndbuf
      assert_nil options.rcvbuf
      assert_nil options.heartbeat_timeout
    end


    it "turns the heartbeat off with 0, like libzmq" do
      options.heartbeat_interval = 0
      options.heartbeat_ttl      = 0

      assert_nil options.heartbeat_interval
      assert_nil options.heartbeat_ttl
    end


    it "rejects other negative values" do
      %i[linger read_timeout write_timeout heartbeat_interval heartbeat_ttl heartbeat_timeout].each do |name|
        assert_raises(ArgumentError, name.to_s) { options.public_send("#{name}=", -0.5) }
      end

      %i[send_hwm recv_hwm max_message_size sndbuf rcvbuf].each do |name|
        assert_raises(ArgumentError, name.to_s) { options.public_send("#{name}=", -2) }
      end
    end


    it "rejects values of the wrong type" do
      assert_raises(ArgumentError) { options.send_hwm = 1.5 }
      assert_raises(ArgumentError) { options.recv_timeout = "1" }
      assert_raises(ArgumentError) { options.identity = :peer }
      assert_raises(ArgumentError) { options.on_mute = :drop }
    end


    it "rejects an identity longer than 255 bytes" do
      options.identity = "x" * 255
      assert_raises(ArgumentError) { options.identity = "x" * 256 }
      assert_equal "x" * 255, options.identity
    end


    it "keeps 0 where it means something" do
      options.send_hwm     = 0
      options.linger       = 0
      options.read_timeout = 0

      assert_equal 0, options.send_hwm
      assert_equal 0, options.linger
      assert_equal 0, options.read_timeout
    end


    it "takes libzmq's -1, 0 and 1 for the TCP keepalive options" do
      options.tcp_keepalive = 1
      assert_equal true, options.tcp_keepalive
      options.tcp_keepalive = 0
      assert_equal false, options.tcp_keepalive
      options.tcp_keepalive = -1
      assert_nil options.tcp_keepalive

      %i[tcp_keepalive_idle tcp_keepalive_interval tcp_keepalive_count].each do |name|
        options.public_send("#{name}=", 7)
        assert_equal 7, options.public_send(name)

        options.public_send("#{name}=", -1)
        assert_nil options.public_send(name)

        assert_raises(ArgumentError, name.to_s) { options.public_send("#{name}=", 0) }
      end

      assert_raises(ArgumentError) { options.tcp_keepalive = 2 }
    end
  end
end
