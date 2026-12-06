# Changelog

## [Unreleased]

## [0.7.1] - 2026-12-06

### Changed

- `zstd+tcp://` endpoints parse, check and normalize hosts like `tcp://`,
  through `OMQ::Transport::TCP`: a port is required, `#connect` no longer
  resolves the host (dialing does, and retries), and `localhost` is left
  to the resolver. Requires omq 0.31.0 for those checks.

## [0.7.0] - 2026-12-03

### Changed

- Trained dictionaries get a Dictionary_ID from 32768 to 65535, so frames
  that use one name it in 2 bytes instead of 4.
- The gem no longer ships `RFC.md`. The wire-format spec lives in omq.rs
  (`doc/zstd-rfc.md`), proposed as zeromq/rfc#201.
- A part above 2^30 - 1 bytes is compressed as several Zstandard frames,
  back to back, instead of sent as plaintext. Receivers decode parts of
  several frames and charge each frame against `max_message_size` before
  decoding it.
- Require `zrip ~> 0.3.1`, whose codecs no longer keep an output buffer
  the size of the largest part they compressed.

### Fixed

- A frame whose Dictionary_ID field holds 0 decodes without the installed
  dictionary. It decoded with it, which gave a checksum error or wrong
  output.
- A frame that declares more than 2^30 - 1 bytes is refused before decoding
  even when `max_message_size` allows more, as the Zstd RFC requires.
- A compressed part with a skippable frame, a frame that declares no
  content, or stray bytes after its last frame closes the connection.

## [0.6.1] - 2026-12-02

### Changed

- Require `omq ~> 0.30, >= 0.30.2`, for
  `OMQ::Transport::TCP.reject_self_connect!`.

### Fixed

- A `zstd+tcp://` dial that connects to itself is closed and retried as if
  refused, like a `tcp://` dial.

## [0.6.0] - 2026-11-26

### Changed

- Each connection adapts its send level by default, within -7..4 from -1,
  as omq.rs does: toward ratio when writes stall or the sender idles,
  toward speed when compression keeps the send queue full. `level:` takes
  an Integer for a fixed level, as before, or a Range to adapt within. The
  default was a fixed -3. Fan-out sockets (PUB, XPUB, RADIO) keep a fixed
  level: -1, or the end of the range nearest it. 4 KiB messages over a
  2-10 MB/s link went 5-19% faster, and 23-78% faster over loopback, where
  the level drops to -7.
- `bind` and `connect` raise `ArgumentError` for options the transport
  doesn't know, and for a level zrip lacks. They were ignored, and a bad
  level failed at the first message.
- With `max_message_size` unset, a message may decode to just under 1 GiB,
  plaintext parts included, as in omq.rs. A frame could declare, and
  decode to, any size.
- A part of 1 GiB or more is sent as plaintext, as omq-proto 0.40 does;
  omq.rs refuses such frames. A receiver still refuses the message unless
  its `max_message_size` allows it.
- The listener keeps accepting after `EMFILE`, `ECONNABORTED` and similar
  errors, as `tcp://` does. One such error stopped it for good.
- Require `zrip ~> 0.3.0`, for its adaptive level and codec stats.
- Require `omq ~> 0.30`, for the decode budget and the accept loop.

### Fixed

- The README example used `level: 9`; zrip's highest level is 4.

## [0.5.1] - 2026-11-26

### Changed

- Require `zrip ~> 0.2.2`. Auto-trained dictionaries now fill the
  `auto_dict` capacity, and a capacity under 256 trains a 256-byte
  dictionary.

## [0.5.0] - 2026-10-15

### Added

- Decode revision 2 `ZSTA` arenas with complete validation before delivery,
  bounded decompression, and per-message size and queue accounting.
- Batch already queued small messages into arenas targeting 32 KiB, with raw
  mode below the compression threshold or when compression does not save bytes.

### Fixed

- Reject repeated or multipart dictionary shipments, trailing compressed data,
  and incorrect decoded lengths. Disconnect malformed peers without killing
  the socket.
- Allow bounded transport envelopes independently of logical message limits.
- Reject encrypted mechanisms on compressed transports.

## 0.4.5 - 2026-08-08

### Changed

- Require `zrip ~> 0.2.0`.

## 0.4.4 - 2026-08-01

### Changed

- Made automatic dictionary training opt-in via `auto_dict: true`.
  `zstd+tcp://` now defaults to no dictionary training when `dict:` is
  omitted.

## 0.4.3 - 2026-07-23

### Changed

- Moved release source to the `zeromq/omq.rb` monorepo.
- Require `omq ~> 0.28` and Ruby >= 4.0.
- Require `zrip ~> 0.1.1`.

## v0.4.2 — 2026-05-28

### Changed

- **Tuned dict training constants** to match the RFC values:
  - `MAX_DICT_SIZE` reduced from 64 KiB to 8 KiB.
  - `DICT_CAPACITY` reduced from 8 KiB to 2 KiB.
  - `TRAIN_MAX_SAMPLE_LEN` increased from 1024 to 2048 bytes.

## v0.4.1 — 2026-04-23

### Changed

- **Migrated to Zrip.** The old dict-bound codec and module-level
  compress/decompress helpers are no longer used; this release adapts
  the transport to persistent `Zrip::FrameCodec` instances.
  - `Codec#install_send_dict` now builds a fresh
    `Zrip::FrameCodec.new(dict:, level:)` per dict install (Zrip
    treats dict as a permanent codec property).
  - `ZstdConnection#install_recv_dict` does the same on the receive
    side. `@recv_codec` replaces `@recv_dict`; starts no-dict,
    rebuilt dict-bound when a shipment arrives.
  - `Codec#compress_or_plain` always dispatches to `@send_codec`
    (no more module-level fallback).
  - Auto-training now uses `Zrip::DictTrainer`, patches the generated
    dictionary id, then installs a fresh send codec.
  - Gemspec dep bumped to `zrip ~> 0.1.1`.
- Benches updated to the new API (pre-built per-level FrameCodec
  maps, trained dictionary bytes from `DictTrainer#train`).

### Notes

- No wire-format or behavioural change. The on-wire contract
  specified in `RFC.md` is unchanged; this is an internal migration
  to match the zrip API shape.

## v0.4.0 — 2026-04-18

### Changed

- **Reshaped as a full transport.** Zstd compression is no longer a
  connection wrapper negotiated via the `X-Compression` READY property —
  it is now intrinsic to a new `zstd+tcp://` transport scheme. Pick the
  scheme and every post-handshake message part is compressed; plain-TCP
  peers interoperate only if they also speak `zstd+tcp://`. The ZMTP
  handshake itself still runs in the clear (no plain/compressed
  ambiguity on the wire).

- **Namespace: `OMQ::Compression::Zstd` → `OMQ::Transport::ZstdTcp`.**
  The old `OMQ::Compression::Zstd.none/.with_dictionary/.auto` factory
  methods and the per-socket `#compression=` accessor are gone. Supply
  `level:` and `dict:` as connect/bind kwargs (or on the endpoint URI)
  instead.

- **Gem renamed `omq-rfc-zstd` → `omq-zstd`.** The `-rfc-` infix was a
  historical relic. Update your Gemfile to `gem "omq-zstd"` and your
  require to `require "omq/zstd"`. The old `require "omq/rfc/zstd"`
  entry point is removed.

- **Requires omq ~> 0.23.**

### Removed

- `X-Compression` READY property and per-peer negotiation. The transport
  scheme now carries the intent; there is nothing to advertise.
- `OMQ::Compression::Zstd::Compressor` and `Connection` wrapper classes.
- Per-socket `#compression` / `#compression=` accessors.


## v0.3.0 — 2026-04-15

### Changed

- **Requires omq ~> 0.21.**

## v0.2.0

### Changed

- Module namespace moved from `OMQ::RFC::Zstd` to `OMQ::Compression::Zstd`.
  The `require "omq/rfc/zstd"` entry point is preserved.
- Factory methods `.none`, `.with_dictionary`, `.auto` moved from the
  `Compressor` class to the `OMQ::Compression::Zstd` module itself:
  `OMQ::Compression::Zstd.none`, `.with_dictionary(dict)`, `.auto`.
- Renamed `Zstd::Compression` (class) to `Zstd::Compressor`.
- Renamed `Zstd::CompressionConnection` (wrapper) to `Zstd::Connection`.

## v0.1.2

### Changed

- `Compression#add_sample` skips the `.b` dup when the incoming
  plaintext is already a frozen binary String — OMQ's `Writable`
  mixin already hands us frozen-binary parts, so in the common
  case we stash the caller's reference instead of allocating a
  fresh copy during auto-dict training.
- `Connection#encode_parts` no longer does per-message
  `respond_to?(:auto?)` + `auto?` + `trained?` polymorphic dispatch
  on the send hot path. The "is this an auto-training compression
  that still needs samples?" check is cached at construction as
  `@auto_sampling` and flipped false the moment training completes,
  so after training the entire branch is a single instance-var read.

## v0.1.1

- New version tag

## v0.1.0

Initial release.

- RFC draft for `X-Compression` READY property and `ZDICT` command frame.
- `OMQ::Compression::Zstd::Compressor` with `.none`, `.with_dictionary`, `.auto`.
- Transparent `Connection` wrapper installed after handshake.
- Per-direction compression negotiation (RFC §7.3).
- Auto-trained dictionaries shipped over a single `ZDICT` command frame.
- Integration tests against a real OMQ socket pair.
- RFC §6.5 byte-bomb prevention: on the recv path, the decoder is handed
  the remaining `max_message_size` budget and rejects a compressed frame
  whose declared `Frame_Content_Size` exceeds the cap before any output
  allocation. Frames omitting `Frame_Content_Size` are rejected outright
  (`MissingContentSizeError`). The budget is tracked per multipart
  running total across parts. Both violations drop the connection (they
  inherit from `Protocol::ZMTP::Error`). Requires Zrip with bounded
  decompression support.
- `Compression#decompress` now accepts `max_output_size:`; the bound
  check and decode happen in a single Rust call via zrip's bounded
  decompression API.
- `:dict_auto` mode caps training samples at 1 KiB each
  (`AUTO_DICT_MAX_SAMPLE_LEN`): large frames dilute the trained
  dictionary and blow the sample budget on a handful of messages.
- **Passive sender mode (RFC Sec. 6.4).** All Compression factory
  methods (`.none`, `.with_dictionary`, `.auto`) now take a
  `passive:` keyword. A passive sender advertises its profile and
  decompresses incoming frames normally, but emits every outgoing
  frame with the uncompressed sentinel and never invokes the
  encoder. `#min_compress_bytes` returns `Float::INFINITY` in this
  mode, so `Codec.encode_part` falls through to the
  SENTINEL_UNCOMPRESSED path for every outgoing part. Passive
  senders also suppress auto-dict sample collection and ZDICT
  emission. Used by omq-cli to decompress-by-default on
  receive-capable sockets without forcing compression on peers that
  didn't opt in.
