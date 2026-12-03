# omq-zstd

[![Gem Version](https://img.shields.io/gem/v/omq-zstd?color=e9573f)](https://rubygems.org/gems/omq-zstd)
[![License: ISC](https://img.shields.io/badge/License-ISC-blue.svg)](LICENSE)
[![Ruby](https://img.shields.io/badge/Ruby-%3E%3D%204.0-CC342D?logo=ruby&logoColor=white)](https://www.ruby-lang.org)

Experimental Zstandard-compressed TCP transport for
[OMQ](https://github.com/zeromq/omq.rb).

Use [`omq-lz4`](../omq-lz4) for CPU- or memory-sensitive compressed TCP
work. This gem remains for research, comparison, OMQ.rs parity, and cases
where zstd ratio matters more than transport simplicity.

Pick `zstd+tcp://` instead of `tcp://` for individual parts or batches
compressed with [Zstandard](https://github.com/facebook/zstd).
Compression is intrinsic to the transport: no negotiation, no socket option,
no payload changes. The ZMTP handshake runs over plain TCP. Only
post-handshake message parts are compressed.

See the [Zstd RFC](https://github.com/paddor/omq.rs/blob/main/doc/zstd-rfc.md)
in omq.rs for the wire-format specification and [DESIGN.md](DESIGN.md) for
the implementation rationale.

`ZSTA` arenas are supported, including raw and compressed modes
and dictionaries. Each arena is validated completely before delivery and
is limited to 64 KiB, 256 messages, and 4096 parts. `max_message_size`
applies separately to each decoded message, charging payload bytes plus
64 bytes per part for storage. Message order and receive HWM apply to the
individual messages inside an arena.

The sender batches already queued small messages, targeting 32 KiB per arena.
It never waits to fill a batch. Subscription filtering and queue admission
happen before batching. Isolated or larger messages use per-part encoding.
Both peers must support arenas; nothing is negotiated.
Encrypted mechanisms such as CURVE cannot be combined with this transport.

## Install

```ruby
# Gemfile
gem "omq-zstd"
```

```sh
gem install omq-zstd
```

## Usage

```ruby
require "omq"
require "omq/zstd"

pull = OMQ::PULL.new
push = OMQ::PUSH.new

uri = pull.bind("zstd+tcp://127.0.0.1:0")
push.connect(uri.to_s)

push << ["hello, compressed world"]
pull.receive  # => ["hello, compressed world"]
```

Both peers must use the `zstd+tcp://` scheme. A `tcp://` peer cannot talk to
a `zstd+tcp://` peer. They speak different transports.

### Compression level

By default each connection adapts its send level within -7..4, starting at
-1, as omq.rs does. Every window of at least 100 ms and 256 KiB of input, it
steps toward ratio when writes stall or the sender idles, and toward speed
when compression keeps the send queue full (zrip's `AdaptiveLevel`). An
Integer fixes the level; a Range adapts within it:

```ruby
pull.bind("zstd+tcp://127.0.0.1:0", level: 3)          # fixed
push.connect("zstd+tcp://127.0.0.1:5555", level: -5..2) # adapts within -5..2
```

Fan-out sockets (PUB, XPUB, RADIO) compress each message once for all
subscribers, so they keep a fixed level: -1, or the end of the range nearest
it. An adaptive connection has its own Zstd compressor; a fixed level shares
one per socket.

Per-direction, per-side: each side picks its own send level. Receiving works
at any level the peer chose. Unknown options raise `ArgumentError`.

PUSH to PULL, 4 KiB messages, receiver and link in other processes
(`bench/adaptive.rb`, YJIT, x86_64), plaintext MB/s with `level: -3` (the
old default) and adaptive:

| Messages | Unlimited link | 10 MB/s link | 2 MB/s link |
|---|---|---|---|
| JSON records | 212 / 259 | 64.0 / 69.8 | 13.9 / 14.6 |
| Silesia dickens | 274 / 487 | 17.4 / 20.2 | 3.6 / 4.3 |
| Silesia xml | 240 / 304 | 59.2 / 63.8 | 12.5 / 13.8 |

On an unlimited link the level drops to -7; on slow links it climbs as far
as a higher level compresses better (to 3 on xml).

### Dictionaries

Small messages don't compress well on their own. A shared Zstd dictionary
trained on representative payloads gives 2-10x ratios on payloads in the
dozens-to-hundreds-of-bytes range.

**User-supplied dictionary** (out-of-band agreement):

```ruby
dict = File.binread("schema.dict")  # produced by `zstd --train`
push.connect("zstd+tcp://127.0.0.1:5555", dict: dict)
```

The sender ships the dictionary to the receiver in-band as a one-shot
single-part message prefixed with the dictionary sentinel
(`37 A4 30 EC`), so the receiver does not need a copy on disk.

**Auto-trained dictionary** (opt-in):

```ruby
push.connect("zstd+tcp://127.0.0.1:5555", auto_dict: true)
```

The sender collects up to 1000 samples or 100 KiB (whichever hits first),
skipping samples larger than 2048 bytes. It trains a 2 KiB dictionary, ships
it inline, and switches to dictionary mode. Until then, payloads are compressed
without a dictionary or sent plaintext when below the threshold. Automatic
dictionary training is off by default.

The socket trains one dictionary from what it sends to all peers and ships it
to each of them. A dictionary holds byte strings copied from its samples, so a
peer can receive pieces of messages that only other peers were sent. Leave
training off when peers must not see each other's traffic.

### Compression thresholds

To avoid pessimizing tiny frames, the sender skips compression below:

| Mode | Threshold |
|------|-----------|
| No dictionary | 512 B |
| With dictionary | 64 B |

Below the threshold the part is sent uncompressed (4-byte zero sentinel +
plaintext bytes).

### Security limits

The receiver bounds decompression by the socket's own `max_message_size`,
the same knob you'd use on a plain `tcp://` socket. It caps the
**total decompressed size of all parts in a single message**, not each
part individually: the budget starts at `max_message_size` and shrinks
as each part is decoded, so a message whose parts sum to more than the
cap is rejected on the offending part.

```ruby
pull.max_message_size = 1_048_576  # 1 MiB cap on the total message
```

If `max_message_size` is `nil` (OMQ's default), a message may decode to
just under 1 GiB, plaintext parts included, as in omq.rs. Set a value
that matches what your application would tolerate over plain `tcp://`.

Independent of the message-size knob, the dictionary itself is capped at
8 KiB. A peer attempting to ship a larger dictionary, or send a message
whose decompressed parts exceed `max_message_size`, drops the connection.
`OMQ::SocketDeadError` surfaces on the next `receive`.

## Wire format

Every post-handshake ZMTP message part starts with a 4-byte sentinel:

| Sentinel (hex) | Meaning |
|---|---|
| `00 00 00 00` | Uncompressed plaintext |
| `28 B5 2F FD` | Zstandard-compressed frames |
| `37 A4 30 EC` | Dictionary shipment |

A compressed part is one or more standard Zstandard frames, back to back,
each with `Frame_Content_Size` set in the header and decoding to at most
2^30 - 1 bytes. Larger parts take several frames. The receiver charges
each frame's FCS against the budget before decoding it. Any other leading
4 bytes close the connection.

Dictionary shipments are single-part ZMTP messages consumed by the
transport layer. They are not delivered to the application.

## Constants

| Constant | Value |
|---|---|
| Uncompressed sentinel | `00 00 00 00` |
| Zstd frame sentinel | `28 B5 2F FD` (Zstandard frame magic) |
| Dictionary sentinel | `37 A4 30 EC` |
| Default level | adapts within -7..4 from -1 |
| Min compress, no dict | 512 B |
| Min compress, with dict | 64 B |
| Max dictionary size | 8 KiB |
| Train max samples | 1000 |
| Train max bytes | 100 KiB |
| Train max sample length | 2048 B |
| Dictionary capacity | 2 KiB |
| Auto dictionary training | Off by default |

## When to use it

`zstd+tcp://` is worth picking when:

- You're network-bound (cross-region, IoT links, congested LAN).
- Your payloads have repetitive structure (JSON, log lines, protobuf with
  string fields, similar binary records).
- You want compression without touching the message format on either side.

It is **not** worth it for:

- `inproc://` or `ipc://`. No wire to shrink. Use `zstd+tcp://` only on
  the connections that actually need it. Other transports on the same
  socket are unaffected.
- Already-compressed payloads (gzip, video, encrypted blobs). The Zstd
  pass adds CPU for no gain.
- Latency-critical sub-microsecond paths. Compression adds single-digit
  microseconds per kilobyte at low levels, but it is not free.

## How it works (in one paragraph)

`require "omq/zstd"` registers the `zstd+tcp` scheme on
`OMQ::Engine.transports`. A `zstd+tcp` socket builds a per-engine
`Codec` (one Zstd dictionary instance shared across all the socket's
connections. Fan-out compresses each part exactly once; an adaptive
connection compresses with its own codec at its own level). Each accepted
or dialed TCP connection is wrapped in `ZstdConnection`, a
`SimpleDelegator` over the underlying ZMTP connection that intercepts
`#send_message` / `#write_message` / `#receive_message`. Message parts
go out as a 4-byte sentinel + payload: `00 00 00 00` for plaintext,
`28 B5 2F FD` (Zstandard frame magic) for a compressed part of one or
more frames, or
`37 A4 30 EC` for a one-shot single-part dictionary shipment. The
receiver dispatches on the sentinel, decompresses with bounded
buffers, and hands plaintext parts up to ZMTP unchanged.

## Development

```sh
OMQ_DEV=1 bundle install
OMQ_DEV=1 bundle exec rake test
OMQ_DEV=1 bundle exec ruby --yjit bench/level_sweep.rb
```

## License

[ISC](LICENSE)
