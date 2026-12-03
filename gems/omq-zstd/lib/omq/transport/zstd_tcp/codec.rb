# frozen_string_literal: true

require "omq/transport/compression_arena"

module OMQ
  module Transport
    module ZstdTcp
      class Codec
        MAX_DICT_SIZE          = 8 * 1024
        DICT_CAPACITY          = 2 * 1024
        TRAIN_MAX_SAMPLES      = 1000
        TRAIN_MAX_BYTES        = 100 * 1024
        TRAIN_MAX_SAMPLE_LEN   = 2048
        MIN_COMPRESS_NO_DICT   = 512
        MIN_COMPRESS_WITH_DICT = 64
        ARENA_TARGET_BYTES    = 32 * 1024

        NUL_PREAMBLE  = ("\x00" * 4).b.freeze
        ZSTD_MAGIC   = "\x28\xB5\x2F\xFD".b.freeze
        ZDICT_MAGIC  = "\x37\xA4\x30\xEC".b.freeze
        ARENA_MAGIC  = "ZSTA".b.freeze

        # Trained dictionary IDs avoid the ranges RFC 8878 reserves and fit
        # the 2-byte Dictionary_ID field.
        USER_DICT_ID_RANGE = (32_768..65_535).freeze

        # MAX_FRAME_CONTENT of the Zstd RFC: no frame decodes to more, so a
        # larger part goes as several frames. The decode budget without a
        # `max_message_size` is the same.
        MAX_COMPRESSED_PART = (1 << 30) - 1


        # @return [String, nil] the dictionary this socket sends with
        # @return [Integer, nil] the socket's `max_message_size`
        attr_reader :send_dict_bytes, :max_message_size

        # @return [Integer] the level of the shared codec: fixed, or the start
        #   of an adaptive range
        attr_reader :level

        # @return [Range, nil] the levels each connection adapts within, or
        #   nil for a fixed level
        attr_reader :level_range

        # @return [Zrip::FrameCodec] the shared frame codec
        attr_reader :send_codec


        def initialize(level:, level_range: nil, dict: nil, max_message_size: nil, auto_dict: nil)
          @level            = level
          @level_range      = level_range
          @max_message_size = max_message_size
          @dict_capacity    = if auto_dict.is_a?(Hash) && auto_dict[:capacity]
                                auto_dict[:capacity]
                              else
                                DICT_CAPACITY
                              end

          # Start with a no-dict FrameCodec. Once a dict is configured
          # (either via the `dict:` kwarg or via auto-training), this is
          # replaced with a fresh dict-bound FrameCodec. In Zrip, the
          # dict is a permanent property of the codec, so swapping dicts
          # means constructing a new one.
          @send_codec      = Zrip::FrameCodec.new(level: @level)
          @send_dict_bytes = nil

          @training      = !!auto_dict && dict.nil?
          @train_samples = []
          @train_bytes   = 0

          @cached_parts      = nil
          @cached_compressed = nil

          install_send_dict(dict.b) if dict
        end


        # Compresses one message's parts. Fan-out compresses a message once
        # for every subscriber with the shared codec; a connection that
        # adapts its level passes its own.
        #
        # @param parts [Array<String>]
        # @param frame_codec [Zrip::FrameCodec]
        # @return [Array<String>] wire parts
        def compress_parts(parts, frame_codec = @send_codec)
          shared = frame_codec.equal?(@send_codec)
          return @cached_compressed if shared && parts.equal?(@cached_parts)

          parts.each { |p| maybe_train!(p) }

          compressed = parts.map { |p| compress_or_plain(p, frame_codec) }
          if shared
            @cached_parts      = parts
            @cached_compressed = compressed.freeze
          end
          compressed
        end


        # A frame codec with the socket's dictionary, if any, at `level`.
        #
        # @param level [Integer]
        # @return [Zrip::FrameCodec]
        def build_frame_codec(level)
          Zrip::FrameCodec.new(dict: @send_dict_bytes, level: level)
        end


        # @param messages [Array<Array<String>>]
        # @param frame_codec [Zrip::FrameCodec]
        # @return [Array<Array<String>>] wire messages
        def compress_messages(messages, frame_codec = @send_codec)
          CompressionArena.each_batch(messages, target: ARENA_TARGET_BYTES).map do |batch|
            if batch.size == 1
              compress_parts(batch.first, frame_codec)
            else
              batch.each { |parts| parts.each { |part| maybe_train!(part) } }
              threshold = @send_dict_bytes ? MIN_COMPRESS_WITH_DICT : MIN_COMPRESS_NO_DICT
              [CompressionArena.encode(batch, sentinel: ARENA_MAGIC, threshold: threshold) do |data|
                frame_codec.compress(data)
              end]
            end
          end
        end


        def parse_frame_content_size(wire)
          return nil if wire.bytesize < 5

          fhd        = wire.getbyte(4)
          did_flag   = fhd & 0x03
          single_seg = (fhd >> 5) & 0x01
          fcs_flag   = (fhd >> 6) & 0x03

          return nil if fcs_flag == 0 && single_seg == 0

          off = 5 + (single_seg == 0 ? 1 : 0) + [0, 1, 2, 4][did_flag]

          case fcs_flag
          when 0
            return nil if wire.bytesize < off + 1
            wire.getbyte(off)
          when 1
            return nil if wire.bytesize < off + 2
            wire.byteslice(off, 2).unpack1("v") + 256
          when 2
            return nil if wire.bytesize < off + 4
            wire.byteslice(off, 4).unpack1("V")
          when 3
            return nil if wire.bytesize < off + 8
            lo, hi = wire.byteslice(off, 8).unpack("VV")
            (hi << 32) | lo
          end
        end


        # Zrip decodes one frame and ignores what follows. Walk the frame's
        # block headers so each frame is checked to be complete.
        def validate_frame!(wire)
          return if frame_size!(wire, 0) == wire.bytesize

          raise ProtocolError, "Zstd frame has trailing or missing bytes"
        end


        # Length of the complete Zstd frame at +start+, from its block
        # headers. Raises if the bytes there are not one.
        def frame_size!(wire, start)
          raise ProtocolError, "truncated Zstd frame" if wire.bytesize < start + 5
          raise ProtocolError, "not a Zstd frame" unless wire.byteslice(start, 4) == ZSTD_MAGIC

          descriptor = wire.getbyte(start + 4)
          single     = (descriptor & 0x20) != 0
          fcs_bytes  = [single ? 1 : 0, 2, 4, 8][descriptor >> 6]
          offset     = start + 5 + (single ? 0 : 1) + [0, 1, 2, 4][descriptor & 3] + fcs_bytes

          loop do
            raise ProtocolError, "truncated Zstd block header" if offset + 3 > wire.bytesize

            header = wire.getbyte(offset) | (wire.getbyte(offset + 1) << 8) | (wire.getbyte(offset + 2) << 16)
            type   = (header >> 1) & 3
            raise ProtocolError, "reserved Zstd block type" if type == 3

            offset += 3 + (type == 1 ? 1 : header >> 3)
            raise ProtocolError, "truncated Zstd block" if offset > wire.bytesize
            break unless (header & 1).zero?
          end

          offset += 4 unless (descriptor & 4).zero?
          raise ProtocolError, "truncated Zstd checksum" if offset > wire.bytesize

          offset - start
        end


        private


        def maybe_train!(part)
          return unless @training

          bytes = part.is_a?(String) && part.encoding == Encoding::BINARY ? part : part.to_s.b
          return if bytes.bytesize >= TRAIN_MAX_SAMPLE_LEN

          @train_samples << bytes
          @train_bytes += bytes.bytesize

          return unless @train_samples.size >= TRAIN_MAX_SAMPLES ||
                        @train_bytes >= TRAIN_MAX_BYTES

          trainer = Zrip::DictTrainer.new(@dict_capacity)
          @train_samples.each { |s| trainer.add_sample(s) }
          trained_bytes = trainer.train

          @training = false
          @train_samples = nil

          return if trained_bytes.empty?

          patched = patch_auto_dict_id(trained_bytes)
          install_send_dict(patched)
        end


        def patch_auto_dict_id(bytes)
          out = bytes.dup.b
          id  = rand(USER_DICT_ID_RANGE)
          out[4, 4] = [id].pack("V")
          out
        end


        def install_send_dict(bytes)
          unless bytes.byteslice(0, 4) == ZDICT_MAGIC
            raise ProtocolError, "supplied dict is not ZDICT-format"
          end

          if bytes.bytesize > MAX_DICT_SIZE
            raise ProtocolError, "dict exceeds #{MAX_DICT_SIZE} bytes"
          end

          # Replace the no-dict send codec with a fresh dict-bound one;
          # the old codec is GC'd. Zrip treats dict as a permanent codec
          # property, so install-time is always a fresh build.
          @send_codec      = Zrip::FrameCodec.new(dict: bytes, level: @level)
          @send_dict_bytes = bytes
        end


        def compress_or_plain(part, frame_codec = @send_codec)
          bytes = part.is_a?(String) && part.encoding == Encoding::BINARY ? part : part.to_s.b
          threshold = @send_dict_bytes ? MIN_COMPRESS_WITH_DICT : MIN_COMPRESS_NO_DICT
          return plain(bytes) if bytes.bytesize < threshold

          compressed = compress_frames(bytes, frame_codec)

          return plain(bytes) if compressed.bytesize >= bytes.bytesize - 4

          compressed
        end


        # A frame decodes to at most #max_compressed_part bytes. A larger
        # part goes as several frames, back to back.
        def compress_frames(bytes, frame_codec)
          limit = max_compressed_part
          return frame_codec.compress(bytes) if bytes.bytesize <= limit

          frames = "".b
          offset = 0

          while offset < bytes.bytesize
            frames << frame_codec.compress(bytes.byteslice(offset, limit))
            offset += limit
          end

          frames
        end


        def plain(body)
          NUL_PREAMBLE + body
        end


        def max_compressed_part
          MAX_COMPRESSED_PART
        end

      end
    end
  end
end
