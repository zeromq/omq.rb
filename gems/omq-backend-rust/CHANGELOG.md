# Changelog

## [Unreleased]

### Added

- `tcp_keepalive`, `tcp_keepalive_idle`, `tcp_keepalive_interval` and
  `tcp_keepalive_count` reach the Rust socket. Unset timing options keep
  the OS defaults.
- `xpub_verbose` and `xpub_verboser` reach the Rust socket.

### Changed

- Require omq-rs 0.3.8, and OMQ.java 0.6.5 on JRuby. XPUB reports a
  prefix's first subscribe and last cancel among its peers, like the Ruby
  engine, instead of every one.
- JRuby on Linux ARM uses OMQ.java's `linux-aarch64` jar.

### Fixed

- `#wait_readable(timeout)` waits until a message can be received and keeps
  it for `#receive`, and `#wait_writable` returns `true`. Both returned
  `true` at once.
- JRuby: PUSH, SCATTER, DEALER, REQ, PAIR, CLIENT and CHANNEL queue sends
  up to `send_hwm` while they have no peer, as on MRI and the Ruby engine.
  A send before `#connect`, or after a CURVE authenticator refused the only
  peer, blocked. `#close` returns at once and drains the queue within the
  linger. After `#close`, `#receive` returns nil.
- `Socket#stop` raised `NoMethodError` on MRI and TruffleRuby: the engine
  had no `#stop`. It closes with linger 0, dropping queued sends. Needs
  omq-rs with `Socket#close(linger:)`. On JRuby, `#stop` closes OMQ.java
  with linger 0 too, which needs OMQ.java with `Socket.close(Duration)`.

## [0.3.4] - 2026-12-03

### Added

- `Engine#requeue_recv`, so omq's reactor can return a message to the next
  `#receive` when a receiver outside Async was interrupted after taking it.

### Changed

- Require `omq-rs ~> 0.3, >= 0.3.7`. Its `zstd+tcp://` follows the Zstd RFC
  and sends parts above 2^30 - 1 bytes as several Zstandard frames, which
  omq-rs 0.3.6 cannot decode. The JRuby gem keeps OMQ.java 0.3.0 and gets
  neither change.

### Fixed

- `#close` against a Ruby-backed peer on the same thread took the whole
  linger time, 10 s without one. omq-rs 0.3.7 waits for the close through
  the fiber scheduler, so the peer can read the rest and close its side.

## [0.3.3] - 2026-11-27

### Fixed

- `#bind` and `#connect` return a URI that keeps the @ of an abstract IPC
  name, through omq's `Engine.endpoint_uri`. They returned `ipc://name` for
  `ipc://@name`, a relative file path.
- Require `omq ~> 0.30, >= 0.30.1`, which has `Engine.endpoint_uri`.

## [0.3.2] - 2026-11-26

### Fixed

- Without a native Fiber scheduler (TruffleRuby), monitor events could stop
  arriving: the watcher re-armed the monitor fd only after its last empty
  check, so an event in between never woke it, and promises such as
  `subscriber_joined` never resolved.

## [0.3.1] - 2026-10-15

### Fixed

- Resolve RADIO subscriber readiness on `join_received` monitor events.
- Reject unsupported security mechanisms instead of silently using NULL.
- Forward CURVE authenticators on MRI, TruffleRuby, and JRuby, preserving the
  Ruby `PeerInfo` and crypto public-key types.
- Reject JRuby authenticator configuration when the OMQ.java callback classes
  are missing from the JVM classpath.

### Changed

- Require `omq-rs >= 0.2.5` for native authentication callbacks and REQ/REP
  fixes: reject unrelated REQ replies and bodyless REP requests, and preserve
  REP reply destinations across prefetched requests and disconnects.

## [0.3.0] - 2026-08-26

### Added

- Added JRuby support through OMQ.java Maven artifacts for Linux x86_64,
  macOS aarch64, macOS x86_64, and Windows x86_64.

### Changed

- Replaced the private MRI/TruffleRuby native extension with the first-class
  `omq-rs` binding.

## [0.2.0] - 2026-08-08

### Added

- Added TruffleRuby support for the Rust backend.
- Added a shared fallback file descriptor watcher for Rubies without a
  native `Fiber.scheduler`.
- Added TruffleRuby CI coverage for the Rust backend.

### Changed

- Updated to `omq-tokio` 0.21.1 and `omq-proto` 0.25.1.
- Replaced Magnus with a small `rb-sys` helper layer that uses public
  Ruby C API calls.

### Fixed

- Raised Ruby exceptions through public C API entry points for
  TruffleRuby compatibility.
- Rejected invalid negative numeric options before they can overflow Rust
  sizes or panic on invalid durations.

## [0.1.7] - 2026-08-02

### Added

- Restored Rust/Ruby backend interop coverage.

### Changed

- Updated to `omq-tokio` 0.21.0.

### Fixed

- Drained the Ruby-to-Tokio send pump before native socket close.
- Released Rust send ring slots before awaiting native sends, avoiding
  high-throughput stalls under `omq-tokio` 0.21.0 backpressure.
- Waited for Rust peer registration before resolving `peer_connected`.

## [0.1.6] - 2026-08-01

### Added

- Updated to `omq-tokio` 0.20.3 and `omq-proto` 0.25.0.
- Enabled OMQ.rs `zstd+tcp://` by default.
- Forwarded compression bind/connect kwargs to current OMQ.rs options:
  `dict:`, `auto_dict:`, `compression_threshold:`, `max_recv_dict_size:`,
  `compression_offload_threshold:`, and zstd `level:`.

## [0.1.5] - 2026-07-31

### Fixed

- Used `IO#wait_readable` for Rust backend receive waits and routed
  `close_read` wakeups through the native receive notifier.
- Updated to `omq-tokio` 0.20.2, fixing large byte-stream `PUB` fan-out
  delivery over IPC and TCP.

## [0.1.4] - 2026-07-30

### Fixed

- Accepted Ruby string identities when materializing Rust sockets.

## [0.1.3] - 2026-07-30

### Added

- Added `require "omq/backend/rust"` as the canonical backend load path.

### Removed

- Removed the old `require "omq/rust"` load path.

## 0.1.2 - 2026-07-28

### Changed

- Updated to `omq-tokio` 0.20.1 and `omq-proto` 0.24.1.
- Marked the native extension Ractor-safe for Ruby 4 Ractors.
- Adapted CURVE server setup to `CurveServerOptions`.

## 0.1.1 - 2026-07-23

### Changed

- Updated to `omq-tokio` 0.19.3 and `omq-proto` 0.23.2.
- Removed obsolete Blake3ZMQ support.
- Moved release source to the `zeromq/omq.rb` monorepo.

## v0.1.0 — 2026-06-24

Initial release.

### Added

- **`OMQ::Rust::Engine`** — drop-in OMQ engine backed by omq-tokio. Pass
  `backend: :rust` to any OMQ socket constructor.
- All standard socket types: REQ/REP, PUB/SUB, PUSH/PULL, DEALER/ROUTER,
  XPUB/XSUB, PAIR.
- All draft socket types: CLIENT/SERVER, RADIO/DISH, SCATTER/GATHER, CHANNEL.
- TCP and IPC transports.
- CURVE (CurveZMQ) and BLAKE3ZMQ security mechanisms.
- Full cross-backend interop with the default Ruby engine.
- Lifecycle promises: `peer_connected`, `all_peers_gone`, `subscriber_joined`.
- Monitor event forwarding from the Tokio runtime.
- Configurable IO thread count via `OMQ::Rust.io_threads`.
