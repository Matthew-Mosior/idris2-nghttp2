# Session driver contracts

## Ownership and event queue

A session is a sequential resource. The C shim never calls back into
Idris2. A receive or send operation may synchronously enqueue several
events, including stream closure and deferred submission failure.

```mermaid
flowchart LR
    I[Incoming bytes] --> N[nghttp2 session]
    N --> E[Owned event queue]
    E --> A[Application]
    A --> D[Staged DATA and headers]
    D --> N
    N --> O[Serialized output]
    O --> T[Caller transport]
```

Event fields:

| Kind | Code | Auxiliary | First / second byte slices |
| --- | --- | --- | --- |
| BeginHeaders | nghttp2 header category | 0 | Empty |
| HeaderField | 0 | 0 | Name / value |
| DataChunk | 0 | 0 | DATA / empty |
| FrameReceived | Wire error for RST_STREAM or GOAWAY | Last stream for GOAWAY, increment for WINDOW_UPDATE | PING or GOAWAY debug data / empty |
| StreamEnded | Wire error | 0 | Empty |
| SettingReceived | Setting identifier | Setting value | Empty |
| FrameNotSent | 0 | Magnitude of native negative error | Empty |

BeginHeaders opens a block and a corresponding completed HEADERS frame
marks its end. Header flags represent nghttp2 NV flags rather than frame
flags. Do not interpret DATA callback flags as unconditional END_STREAM.
Use the completed DATA or HEADERS frame event to detect END_STREAM.

A queue head remains valid across sequential operations until discarded.
The metadata is copied into an Idris2 record. Payloads remain native
until copied by the caller. A failed capacity check preserves the event.

On fatal native receive/send or callback error, the session is poisoned.
Only event inspection/discard, temporary header cleanup and session
release remain usable. Output may have become indeterminate. Close the
underlying connection rather than attempt to resume the session.

## Resource budgets

| Resource | Limit |
| --- | --- |
| Input/output fragment | 16384 bytes |
| Header block | 128 fields and 65536 name/value bytes |
| Event queue | 4096 events and 1 MiB total event storage |
| Outbound body provider | One 16384-byte chunk |
| Body providers per session | 256 |
| Staged serialized output | 1 MiB |
| Application native outbound frame queue | 1024 entries (admission threshold) |
| Initial advertised concurrent streams | 128 |

Header and event budgets are hard limits. Queue overflow poisons the
session rather than losing callback data. The future driver should drain
events between receive/send operations, account for its own bounded
queues, and implement appropriate per-stream limits and admission
control. These limits are not a proof of a global nghttp2 memory bound.

The fixed native header limit counts byte slices, independently of
HPACK's header list size accounting. nghttp2 performs its own protocol
validation. Outbound callers supply the required pseudo-headers in the
correct order and valid HTTP/2 message semantics. Final response
submission is guarded against duplicates. Server push is disabled.

## Outbound bodies

```mermaid
stateDiagram-v2
    [*] --> Ready: StreamingBody
    Ready --> Buffered: writeData
    Buffered --> Ready: chunk consumed / MoreData
    Buffered --> HalfClosed: EOF / EndStream
    Buffered --> TrailerReady: EOF / BeforeTrailers
    Ready --> HalfClosed: empty EndStream
    Ready --> TrailerReady: empty BeforeTrailers
    TrailerReady --> HalfClosed: submitTrailers
    HalfClosed --> [*]: stream close
```

When no data is staged, nghttp2 defers its provider. Submitting a new
chunk resumes a deferred provider. Only one chunk may be staged per
stream. Before submitting trailers, drive send until trailersReady is
true. Outbound data is copied, not borrowed, and no delivery guarantee
is implied by a successful write.

`outboundState` distinguishes a writable or buffered DATA provider from
an ending body, EOF-before-trailers awaiting serialization, a writable
trailer slot or an ended provider. An absent or locally reset provider
returns `InvalidState`. The [asynchronous scheduler](outbound-streaming.md)
uses this query to wait only for temporary backpressure.

## Flow control and multi-stream cancellation

Automatic WINDOW_UPDATE is disabled. Draining a DATA event does not
return credit. Return each byte exactly once after application
consumption or transfer into separately bounded storage.

For a live stream, consume returns both stream and connection credit.
For bytes discarded because a stream has already closed, use
consumeConnection instead. The application must track these credits
and must not return them twice. This layer does not maintain an
application consumption ledger.

Reset only the affected stream to cancel an individual RPC. Do not
cancel a shared transport read or write unless closing the whole
connection. The future asynchronous layer must join all transport and
session owners before release.

## Security notes

Use a maintained nghttp2 release and verified TLS for public network
connections. The shim does not implement TLS, authentication, protocol
negotiation, request routing or gRPC message limits.

Never-index headers prevent dynamic-table indexing, not disclosure from
memory. Native storage is bounded but is not scrubbed on release.
