# frozen_string_literal: true

require_relative "test_helper"
require "zrip"

class OMQZstdCodecSecurityTest < Minitest::Spec
  describe "Codec security" do
    # Shared frame codec for the tests that need to produce valid
    # frames on the fly. Zrip exposes persistent codec objects rather
    # than module-level compression helpers.
    SEC_TEST_CODEC = Zrip::FrameCodec.new(level: -3)

    def codec(**opts)
      OMQ::Transport::ZstdTcp::Codec.new(level: -3, **opts)
    end

    def train_dict(samples, capacity:)
      trainer = Zrip::DictTrainer.new(capacity)
      samples.each { |s| trainer.add_sample(s) }
      Zrip::Dictionary.new(bytes: trainer.train).bytes
    end

    # Runs and noise, so frames use repeat offsets and entropy tables.
    def mixed_payload(seed)
      state   = (seed * 2_654_435_761 + 1) & 0xFFFF_FFFF
      payload = "".b

      40.times do
        state ^= (state << 13) & 0xFFFF_FFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFF_FFFF
        payload << ((97 + state % 5).chr * (state % 7 + 1))
        payload << [state].pack("V").byteslice(0, (state >> 8) % 4)
      end

      payload
    end


    def connection(codec)
      OMQ::Transport::ZstdTcp::ZstdConnection.new(FakeConn.new, codec)
    end


    class FakeConn
      attr_reader :sent

      def initialize
        @sent = []
      end

      def write_message(parts)
        @sent << parts
      end

      def receive_message
        @sent.shift
      end

      def flush; end
    end


    it "rejects a frame whose declared FCS exceeds budget" do
      c = codec(max_message_size: 1_000)
      conn = connection(c)
      payload = "A" * 100_000
      frame   = SEC_TEST_CODEC.compress(payload)
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [frame])
      end
    end


    it "limits a frame to just under 1 GiB when max_message_size is unset" do
      conn  = connection(codec)
      # Frame header: single segment, 8-byte Frame_Content_Size of 1 GiB,
      # which omq.rs refuses too.
      frame = OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC + [0xE0].pack("C") + [1 << 30].pack("Q<") + "\x01\x00\x00".b
      error = assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [frame])
      end
      assert_match(/exceeds limit 1073741823/, error.message)
    end


    it "limits a frame to just under 1 GiB when max_message_size allows more" do
      conn  = connection(codec(max_message_size: 2 << 30))
      frame = OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC + [0xE0].pack("C") + [1 << 30].pack("Q<") + "\x01\x00\x00".b

      error = assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [frame])
      end

      assert_match(/1073741823/, error.message)
    end


    it "decodes a frame with Dictionary_ID 0 without the installed dictionary" do
      conn    = connection(codec)
      samples = 400.times.map { |i| "user_#{i}|key=#{i}|val=#{i * 7}" }
      assert_nil conn.send(:decode_parts, [train_dict(samples, capacity: 2048)])
      plain_codec = Zrip::FrameCodec.new(level: 1)

      20.times do |seed|
        payload = mixed_payload(seed)
        frame   = plain_codec.compress(payload).b
        assert_equal 0, frame.getbyte(4) & 0x03

        # Add a 1-byte Dictionary_ID field holding 0, which means no dictionary.
        single = (frame.getbyte(4) & 0x20) != 0
        at     = single ? 5 : 6
        frame  = frame.byteslice(0, 4) + [frame.getbyte(4) | 0x01].pack("C") +
                 frame.byteslice(5, at - 5) + "\x00".b + frame.byteslice(at..)

        assert_equal [payload], conn.send(:decode_parts, [frame])
      end
    end


    it "gives a trained dictionary a 2-byte Dictionary_ID" do
      c = codec(auto_dict: true)
      1200.times do |i|
        c.compress_parts([%Q({"event":"login","user":"user_#{i}","region":"us-east-1"})])
        break if c.send_dict_bytes
      end

      id = c.send_dict_bytes.byteslice(4, 4).unpack1("V")
      assert_includes 32_768..65_535, id
    end


    it "compresses no part a receiver with the default limit refuses" do
      assert_equal OMQ::Transport::CompressedConnection::DEFAULT_DECODE_BUDGET,
        OMQ::Transport::ZstdTcp::Codec::MAX_COMPRESSED_PART
    end


    it "splits a part above the frame limit into several frames" do
      c = codec
      c.define_singleton_method(:max_compressed_part) { 1_000 }
      payload = 5_000.times.map { |i| (65 + i % 7).chr }.join.b
      wire    = c.compress_parts([payload]).first
      assert_equal OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC, wire.byteslice(0, 4)

      sizes  = []
      offset = 0
      while offset < wire.bytesize
        length = c.frame_size!(wire, offset)
        sizes << c.parse_frame_content_size(wire.byteslice(offset, length))
        offset += length
      end
      assert_equal [1_000, 1_000, 1_000, 1_000, 1_000], sizes

      assert_equal [payload], connection(codec).send(:decode_parts, [wire])
    end


    it "decodes a part of several frames to their concatenation" do
      first  = ("A" * 4_096).b
      second = ("the-quick-brown-fox-jumps-over-the-lazy-dog\n" * 30).b
      part   = SEC_TEST_CODEC.compress(first) + SEC_TEST_CODEC.compress(second)

      assert_equal [first + second], connection(codec).send(:decode_parts, [part])
    end


    it "rejects skippable frames, empty frames and stray bytes in a part" do
      frame     = SEC_TEST_CODEC.compress("A" * 4_096)
      empty     = Zrip::FrameCodec.new(level: 1).compress("".b)
      skippable = [0x184D2A50, 4].pack("VV") + "skip".b

      [skippable, empty, "\x00".b].each do |trailer|
        assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
          connection(codec).send(:decode_parts, [frame + trailer])
        end
      end

      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        connection(codec).send(:decode_parts, [empty])
      end
    end


    it "charges each frame against the budget before decoding it" do
      frame = SEC_TEST_CODEC.compress("k" * 4_096)

      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        connection(codec(max_message_size: 6_000)).send(:decode_parts, [frame + frame])
      end

      decoded = connection(codec(max_message_size: 8_192)).send(:decode_parts, [frame + frame])
      assert_equal 8_192, decoded.first.bytesize
    end


    it "allows a frame that fits the budget" do
      c = codec(max_message_size: 10_000)
      conn = connection(c)
      payload = "A" * 8_000
      frame   = SEC_TEST_CODEC.compress(payload)
      decoded = conn.send(:decode_parts, [frame])
      assert_equal [payload], decoded
    end


    it "rejects a compressed frame without Frame_Content_Size" do
      c = codec
      conn = connection(c)
      raw_frame = [0x28, 0xB5, 0x2F, 0xFD, 0x00, 0x00, 0x01, 0x00, 0x00].pack("C*")
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [raw_frame])
      end
    end


    it "rejects multipart message whose decompressed sum exceeds budget" do
      c = codec(max_message_size: 10_000)
      conn = connection(c)
      part_a = SEC_TEST_CODEC.compress("A" * 8_000)
      part_b = SEC_TEST_CODEC.compress("B" * 8_000)
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [part_a, part_b])
      end
    end


    it "charges uncompressed sentinel against budget" do
      c = codec(max_message_size: 1_000)
      conn = connection(c)
      body = OMQ::Transport::ZstdTcp::Codec::NUL_PREAMBLE + ("x" * 20_000)
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [body])
      end
    end


    it "rejects dict overwrite" do
      c = codec
      conn = connection(c)
      samples = 400.times.map { |i| "user_#{i}|key=#{i}|val=#{i * 7}" }
      dict_bytes = train_dict(samples, capacity: 8 * 1024)
      result1 = conn.send(:decode_parts, [dict_bytes])
      assert_nil result1
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [dict_bytes])
      end
    end


    it "rejects oversized dict" do
      c = codec
      conn = connection(c)
      samples = 400.times.map { |i| "user_#{i}|key=#{i}|val=#{i * 7}" }
      dict_bytes = train_dict(samples, capacity: 8 * 1024)
      padded = dict_bytes + ("\x00" * (65 * 1024))
      assert_raises(OMQ::Transport::ZstdTcp::ProtocolError) do
        conn.send(:decode_parts, [padded])
      end
    end


    it "re-ships dict on new connection after reconnect" do
      c = codec
      samples = 400.times.map { |i| "user_#{i}|key=#{i}|val=#{i * 7}" }
      dict_bytes = train_dict(samples, capacity: 8 * 1024)
      c.send(:install_send_dict, dict_bytes)

      # First TCP connection: dict shipped on first send
      fake1 = FakeConn.new
      conn1 = OMQ::Transport::ZstdTcp::ZstdConnection.new(fake1, c)
      conn1.write_message(["payload"])
      assert conn1.instance_variable_get(:@dict_shipped)
      assert_equal [dict_bytes], fake1.sent.first

      # Reconnect: new ZstdConnection on same shared Codec (same as wrap_connection on reconnect)
      fake2 = FakeConn.new
      conn2 = OMQ::Transport::ZstdTcp::ZstdConnection.new(fake2, c)
      refute conn2.instance_variable_get(:@dict_shipped), "new connection must start with dict_shipped=false"
      conn2.write_message(["payload"])
      assert conn2.instance_variable_get(:@dict_shipped)
      assert_equal 2, fake2.sent.size, "dict frame + data frame must both be sent on reconnect"
      assert_equal [dict_bytes], fake2.sent.first, "dict must be re-shipped on reconnected connection"
    end


    it "encodes Frame_Content_Size in every compressed frame (no dict)" do
      c = codec
      payload = "hello world " * 60  # 720 bytes, above MIN_COMPRESS_NO_DICT (512), compressible
      wire = c.send(:compress_or_plain, payload.b)
      assert_equal OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC, wire.byteslice(0, 4),
                   "repetitive payload must produce a Zstd-compressed frame"
      fcs = c.parse_frame_content_size(wire)
      refute_nil fcs, "compressed frame must carry Frame_Content_Size"
      assert_equal payload.bytesize, fcs
    end


    it "encodes Frame_Content_Size in every compressed frame (with dict)" do
      samples = 300.times.map { |i| "record_#{i}:val=#{i * 3}:ok" }
      dict_bytes = train_dict(samples, capacity: 8 * 1024)
      c = codec(dict: dict_bytes)
      payload = "hello world " * 20  # 240 bytes, above MIN_COMPRESS_WITH_DICT (64), compressible
      wire = c.send(:compress_or_plain, payload.b)
      assert_equal OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC, wire.byteslice(0, 4),
                   "payload must produce a Zstd-compressed frame even with a dict codec"
      fcs = c.parse_frame_content_size(wire)
      refute_nil fcs, "dict-bound compressed frame must carry Frame_Content_Size"
      assert_equal payload.bytesize, fcs
    end


    it "all compressed parts from compress_parts carry Frame_Content_Size" do
      c = codec
      parts = ["red " * 150, "blue " * 150]  # 600 and 750 bytes, highly compressible
      wires = c.compress_parts(parts)
      parts.zip(wires).each_with_index do |(orig, wire), idx|
        next unless wire.byteslice(0, 4) == OMQ::Transport::ZstdTcp::Codec::ZSTD_MAGIC
        fcs = c.parse_frame_content_size(wire)
        refute_nil fcs, "part #{idx}: compressed frame must carry Frame_Content_Size"
        assert_equal orig.bytesize, fcs
      end
    end


    it "does not auto-train by default" do
      c = codec
      1200.times do |i|
        c.compress_parts([%Q({"event":"login","user":"user_#{i}","region":"us-east-1"})])
      end

      assert_nil c.send_dict_bytes
    end


    it "auto-trains when explicitly enabled" do
      c = codec(auto_dict: true)
      1200.times do |i|
        c.compress_parts([%Q({"event":"login","user":"user_#{i}","region":"us-east-1"})])
        break if c.send_dict_bytes
      end

      refute_nil c.send_dict_bytes
    end
  end
end
