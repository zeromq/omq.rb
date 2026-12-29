# OMQ Architecture

Pure Ruby ZeroMQ. [protocol-zmtp](../gems/protocol-zmtp) speaks ZMTP 3.1;
Async fibers do the I/O.

## Layers

```
Application    OMQ::PUSH, OMQ::SUB, ...
Socket         send / receive / bind / connect
Engine         connection lifecycle, reconnect, linger, task tree
Routing        work-stealing, fan-out, REQ/REP envelope, identity tables
Connection     ZMTP handshake, heartbeat, framing (protocol-zmtp)
Transport      TCP, IPC, inproc, UDP, plugins
IO             io-stream (buffered), Async (Fiber::Scheduler)
```

## Components

| Class | File | Role |
|---|---|---|
| `OMQ::Socket` | `lib/omq/socket.rb` | Public API: bind, connect, send, receive, close, options |
| `OMQ::Engine` | `lib/omq/engine.rb` | Per socket: listeners, dialers, connections, linger, monitor |
| `Engine::SocketLifecycle` | `lib/omq/engine/socket_lifecycle.rb` | Open/closing/closed state, parent task, socket barrier, peer promises |
| `Engine::ConnectionLifecycle` | `lib/omq/engine/connection_lifecycle.rb` | One connection: handshake, ready, teardown |
| `Engine::Reconnect` | `lib/omq/engine/reconnect.rb` | Dial loop with backoff |
| `Engine::RecvPump` | `lib/omq/engine/recv_pump.rb` | Reads one connection into the recv queue |
| `Engine::Heartbeat` | `lib/omq/engine/heartbeat.rb` | PING/PONG and peer TTL for one connection |
| `Routing::*` | `lib/omq/routing/` | One strategy per socket type |
| `Transport::*` | `lib/omq/transport/` | TCP, IPC, inproc, UDP |
| `OMQ::Reactor` | `lib/omq/reactor.rb` | Shared `omq-io` thread for callers outside Async |
| `OMQ::MonitorQueue` | `lib/omq/monitor_queue.rb` | Monitor events; lifecycle events never block the engine |
| `Protocol::ZMTP::Connection` | `gems/protocol-zmtp` | Framing, handshake, NULL/PLAIN/CURVE, PING/PONG |

Routing strategies:

| Behavior | Classes | Shared code |
|---|---|---|
| Fair-queue receive only | `Pull`, `Gather` | |
| Work-stealing send only | `Push`, `Scatter` | `RoundRobin` |
| Work-stealing both ways | `Pair`, `Dealer`, `Client`, `Channel` | `RoundRobin` |
| Request-reply | `Req`, `Rep` | `RoundRobin` |
| Identity routing | `Router`, `Server`, `Peer` | `IdentityRouting`, `ConnSendPump` |
| Fan-out | `Pub`, `XPub`, `Radio` | `FanOut`, `PrefixSet` (radix trie) |
| Subscription receive | `Sub`, `XSub`, `Dish` | |

Every strategy includes `ClosableQueues`, so closing the socket closes its
queues.

## Task tree

A new socket spawns nothing. The first `#bind` or `#connect` captures the
parent and creates the socket barrier under it. The parent is the `parent:`
kwarg (any object with `#async`), the `Reactor` root outside Async, or else
a new socket task: a transient child of the current task that lives until
the socket closes. The task that made the socket may finish first, but Async
can't spawn under a finished task, and the socket spawns tasks for
reconnects and new peers. If the reactor stops the socket task, the socket
stops and reads as closed.

```
parent                        socket task, Reactor root or parent:
+-- socket barrier            SocketLifecycle#barrier
OLD
    |-- accept loops          one per listener
    |-- mechanism maintenance
    |-- conn tasks            accepted connections: handshake, wait until done
    |-- conn supervisors      one per connection
    |-- dialer barrier        one per connected endpoint
    |   |-- reconnect loop
    |   +-- conn tasks        dialed connections
    +-- connection barrier    ConnectionLifecycle#barrier, one per connection
        |-- send pump         per connection
        |-- recv pump         or reaper on PUSH/SCATTER
        |-- heartbeat         sends PINGs from a child fiber
        +-- subscription listener   PUB, XPUB, RADIO
```

- Stopping the socket barrier cancels every task (`#close`, `#stop`).
  `#disconnect` stops only that endpoint's dialer barrier.
- The first task to finish in a connection barrier means the connection is
  dead. Its supervisor waits on that barrier from outside it, so teardown can
  stop the barrier without cancelling itself.
- The reaper reads from write-only connections, so a dead peer is noticed
  before the next send.
- All tasks are transient but the linger task `#close` spawns, which keeps
  the reactor alive while queued messages go out.

## Connection lifecycle

States: `new -> handshaking -> ready -> closed`. Inproc skips the handshake.

Peer loss, `#close` and `#stop` all end in `ConnectionLifecycle#tear_down!`:
routing removal, connection close, `:disconnected` event, done promise,
all-peers-gone check, reconnect (dialed connections), then the connection
barrier stops. The state guard makes it run once, however many pumps
report the loss.

A peer that breaks the protocol or exceeds a limit (frame size, parts per
message, subscriptions, handshake properties) is disconnected. Its socket
keeps running.

## Send path

### Send queues and HWM

Work-stealing sockets (PUSH, SCATTER, DEALER, REQ, PAIR, CLIENT, CHANNEL)
have one send queue per socket, bounded by `send_hwm`. Every connection's
send pump races to drain it, taking at most its share of what is queued,
split with the pumps waiting for work. A burst is dealt evenly, like
libzmq's round-robin. A pump back from writing leaves queued messages to
the pumps already woken for them, so one message at a time alternates too,
whichever pump the selector runs first. A slow peer's pump blocks on its
own flush while the others keep draining. Messages queued before any peer
connects wait in the same queue.

PUB, XPUB, RADIO and identity routing (ROUTER, SERVER, PEER) have one bounded
queue per connection. PUB, XPUB and RADIO queue a message only for peers
subscribed to its topic or in its group, so `send_hwm` counts only what a
subscriber asked for, and drop for a mute subscriber by default (`on_mute`).
Before dropping, a full queue yields for up to two reactor turns so its send
pump can drain, as libzmq's IO thread does in parallel; once that frees
nothing, it drops without yielding until the pump dequeues again. ROUTER drops
for a full peer unless `router_mandatory`.

For identity routing, a dialed endpoint keeps its queue and routing id across
reconnects, like a libzmq pipe. Sends to a dialed peer that is down wait for
the redial; `#disconnect` and `#close` drop them. Accepted peers lose their
queue with the connection.

When a ROUTER identity goes over to a newer connection, the newer one sends
right away, but delivers only once the replaced one was read to its end: its
client may have closed and connected again. libzmq drops what it hasn't read
yet. The replaced connection ends when its client closes, after half a second
of silence, after 30 seconds of waiting for input, or after 64 MiB. Waiting
for the application doesn't count (`Routing::Handover`).

When connects of ROUTERs lead to a peer that another connection already
reaches, the newer connection takes the identity over. The replaced dial
waits until that one ends, or two ROUTERs that connect to each other would
replace each other's connection for ever (`Routing::ContestedDials`).

A pump blocks for the first message, takes more without blocking up to a
batch cap, writes them all, then flushes once. Fan-out encodes a message
once and writes the same bytes to every unencrypted subscriber.

A message a pump already took is lost if its peer dies before the write,
as in libzmq. ZMTP has no acknowledgements.

A work-stealing socket with a single inproc peer skips the send queue and
the recv pump: the sender enqueues into the peer's recv queue.

## Receive path

Each strategy has one recv queue per socket, bounded by `recv_hwm`. Every
connection's recv pump writes into it. A pump yields after a message and
byte budget, so a busy peer can't starve the others. Order holds within a
connection, not across connections.

When the recv queue is full the pump stops reading. TCP backpressure
reaches the peer, and the heartbeat doesn't expire a connection we stopped
reading.

Received parts are frozen binary strings.

## Close and linger

`#close` returns at once, like libzmq's `zmq_close`:

1. Marks the socket closed: `#send` raises `OMQ::SocketClosedError`, and
   `#receive` returns nil, blocked ones too. Stops listeners if any peer is
   connected.
2. With messages queued and a `linger` above 0, a linger task drains the send
   queues for up to `linger` (default forever, like libzmq). What arrives
   meanwhile is discarded, so pumps keep reading. Dialers keep redialing, and
   with no peer yet, listeners stay open, so a late peer still gets the
   queue. The linger task isn't transient, so the reactor waits for it. Once
   the reactor exits (the IO thread at process exit, or the Async block that
   closed the socket returned), an infinite linger lasts
   `OMQ::Engine.exit_linger` (5 s) more.
3. Stops listeners and the socket barrier. A TCP or IPC connection then
   shuts down its write side and reads until the peer closes too, for the
   rest of the linger (10 s without a limit): bytes the peer sends to a
   closed socket would reset it and discard unsent output. A send blocked
   on a peer that stopped reading ends then too: the socket is shut down
   under it.
4. Closes routing queues: senders blocked at HWM raise
   `OMQ::SocketClosedError`.
5. Emits `:closed` and closes the monitor queue.

`#stop` does the same without the drain, and cuts a running one short. At
exit, the IO thread closes the sockets still open like `#close`, so what
they queued still goes out.

A socket garbage collected while open is closed the same way. Its finalizer
holds only the engine (nothing the engine refers to may refer to the
socket) and asks the socket's reactor to close it without waiting: a job
posted to the IO thread, or a command to the socket task in Async.

## Reconnect

`Engine#connect` builds the transport's dialer and starts a reconnect loop
in the endpoint's dialer barrier. Retries wait `reconnect_interval`; a Range
backs off exponentially up to its end (endless: no cap). A lost dialed
connection schedules the loop again unless the socket is closing. Inproc
connect before bind uses the same loop.

## Heartbeat

With `heartbeat_interval`, a connection sends PINGs and expires when nothing
arrives within `heartbeat_timeout` of the oldest unanswered PING. PINGs
advertise TTL 0 unless `heartbeat_ttl` is set. A peer's TTL is honored even
without a local interval. ZMTP 3.0 peers get no PINGs.

## Cancellation safety

`Async::Cancel` can reach a pump at any blocking call. A plain ZMTP frame is
two writes (header, body), so a cancel between them would corrupt the
stream. `Protocol::ZMTP::Connection` wraps every write in `defer_cancel`:
cancellation waits for the frame boundary. Errors from the write itself
(`EPIPE`, `ECONNRESET`) still raise at once.

## Transports

`Engine.transports` maps schemes to transport modules. Built in: `tcp`,
`ipc`, `ruby` (`inproc` falls back to `ruby` unless a plugin registers it),
and `udp` with `omq/radio_dish`. Plugins register more (`lz4+tcp`,
`zstd+tcp`, `ws`, `wss`).

A transport implements:

- `.listener(endpoint, engine)`: a listener with
  `#start_accept_loops(parent, &on_accepted)`, `#stop`, `#endpoint`, and
  optionally `#port`.
- `.dialer(endpoint, engine)`: a dialer with `#endpoint` and `#connect`.
  `Engine#connect` and `Reconnect` use it for every transport.
- Optionally `.validate_endpoint!(endpoint)`,
  `.canonical_endpoint(endpoint)` and `.endpoint_uri(endpoint)`, the URI
  `#bind` and `#connect` return (IPC keeps the @ of abstract names).

`CONNECTION_LOST` and `CONNECTION_FAILED` accept plugin error classes until
the first bind or connect freezes them.

- **TCP**: IPv4 and IPv6; port `0` or `*` picks one.
- **IPC**: Unix sockets, Linux abstract namespace (`ipc://@name`). Bind
  replaces only a stale socket file; unbind removes the file it created.
- **inproc**: two linked engines pass frozen part arrays through queues. No
  ZMTP framing, no kernel.
- **UDP**: RADIO/DISH datagrams, IPv6 and multicast groups.

TCP and IPC connections are wrapped in `IO::Stream::Buffered`.

## Backends

`backend: :libzmq` (`gems/omq-backend-libzmq`) runs libzmq through FFI on a
dedicated thread that owns the `zmq_socket`. `backend: :rust`
(`gems/omq-backend-rust`) wraps omq.rs. Both implement the `Engine`
contract behind the same `Socket` API.

## Differences from libzmq

- **Per-socket send HWM.** libzmq bounds each pipe, so `send_hwm` 1000 with
  10 peers buffers 10 000 messages, and strict round-robin queues message
  N+1 behind a slow worker. OMQ's work-stealing queue means `send_hwm`
  messages total, and a stuck peer only parks its own pump. A burst is
  dealt evenly among idle peers, but under load a peer whose flush blocks
  takes less, so distribution isn't strict round-robin.
- **No readiness FD.** libzmq's `ZMQ_FD` is edge-triggered and can miss
  wakes. OMQ's `#receive` blocks on a queue of fully decoded messages.
- **REQ after peer loss.** REQ accepts a new request once the peer holding
  the unanswered one disconnects. libzmq needs `ZMQ_REQ_RELAXED` for that.
- **TCP self-connect.** A dial to a free local port can get that port as its
  source and connect to itself. OMQ closes it and retries as if refused.
  libzmq handshakes with itself: PAIR stays connected to itself, and PUB
  stops reconnecting (zeromq/libzmq#4958).
