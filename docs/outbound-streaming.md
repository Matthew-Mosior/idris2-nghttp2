# Asynchronous outbound streaming

The asynchronous connection driver supports bounded, event-driven writes.
Applications do not need to poll `BodyReady`, repeatedly retry `BodyBusy`,
or flush a connection between writes.

## API

| Operation | Purpose |
| --- | --- |
| `writeDataAsync` | Compatibility list input, waiting for a free native DATA slot |
| `writeDataBytesAsync` | Stage an immutable ByteString or slice directly |
| `finishBodyAsync` | Stage EOF after the previous fragment can advance |
| `submitTrailersAsync` | Wait for EOF-before-trailers, then submit headers |
| `awaitBodyWritable` | Observe readiness without polling |
| `awaitTrailersWritable` | Observe readiness to submit trailers |
| `outboundState` | Inspect the exact provider state on a low-level session |

```idris
import Network.HTTP2

-- A StreamingBody request or response already owns an outbound provider.
writeDataBytesAsync connection sid firstChunk MoreData
writeDataBytesAsync connection sid secondChunk MoreData
finishBodyAsync connection sid BeforeTrailers
submitTrailersAsync connection sid [header "x-status" "ok"]
```

`EndStream` can be attached to the final fragment or supplied with
`finishBodyAsync`. A fragment must be at most 16384 bytes. An empty DATA
operation with `MoreData` is invalid.

The native request or response must have been submitted with
`StreamingBody`. Submit `BeforeTrailers` before requesting trailers.
Attempting to send after EOF, submit premature trailers, or write on a
closed or reset stream returns a typed native error.

For a multiplexed pool, the existing stream-specific operations now
await capacity automatically:

```idris
withPooledStream pool headers StreamingBody $ \stream => do
  writePooledDataBytes stream firstChunk MoreData
  writePooledDataBytes stream secondChunk MoreData
  finishPooledBody stream EndStream
  handleResponse stream
```

`sendPooledTrailers` similarly awaits trailer readiness. The optional
observations `awaitPooledBodyWritable` and
`awaitPooledTrailersWritable` are also available. A readiness observation
does not reserve a subsequent write.

## Scheduling and bounds

```mermaid
flowchart TD
    A[Application producer] --> B[Bounded owner inbox]
    B --> C[Pending outbound operations]
    C --> D{Native provider state}
    D -->|Writable| E[Atomic claim and native staging]
    D -->|Temporarily blocked| F[Retain one operation]
    D -->|Closed or invalid| G[Typed error]
    E --> H[nghttp2 serialization]
    H --> I[Transport writer]
    I --> J[Writer acknowledgement]
    K[Peer SETTINGS and WINDOW_UPDATE] --> C
    J --> C
    F -->|After owner progress| C
```

The native provider retains one DATA fragment of at most 16384 bytes per
stream. The scheduler retains at most one additional pending operation
per stream and 256 pending operations per connection. The existing
16-message owner inbox is independently bounded. Additional concurrent
operations for the same stream produce `OutboundWriteInProgress`.
Exhausting the pending scheduler produces `OutboundQueueFull`.

These are library-owned queue limits. Application code is still responsible
for bounding its own producer tasks, source buffers and payloads.
Header submissions retain the existing header count and size limits.

The native owner checks readiness before copying an admitted ByteString
slice directly into the native provider slot. No command scratch or list
conversion is needed for ByteString input. A retained slice can keep a
larger application backing buffer alive, so producers should bound those
buffers independently. It scans waiting operations in arrival order, skipping
blocked streams. Thus an exhausted stream window does not prevent another
writable stream from staging DATA. Wire-level DATA scheduling and enforcement
of both the stream and connection flow-control windows remain nghttp2's
responsibility.

The owner revisits pending writes when its inbox receives work or when
serialization or transport completion makes progress. It retries without
awaiting an inbox message only if it has just staged additional output
and the transport writer is idle. A stalled window cannot by itself
produce a busy retry loop. No application fiber accesses native storage.

## Cancellation, errors and delivery

Each scheduled operation owns an atomic ticket. The owner claims the ticket
immediately before native execution. Cancellation withdraws a ticket that
has not yet been claimed. A withdrawn operation is discarded without
copying or sending its payload. A canceled queue slot can be reclaimed on
the next owner turn.

If the owner has already won the claim, the operation may have been
accepted even if the waiting caller is canceled. HTTP/2 DATA cannot be
retracted after native acceptance. Do not blindly retry an ambiguous
cancellation. A scoped pooled stream callback that fails or is canceled
continues to use managed stream-local reset and cleanup.

Resetting a native stream makes its outbound provider unavailable
immediately, even before RST_STREAM is serialized. Peer closure or
driver shutdown also terminates pending operations with a typed error.
One stream's backpressure does not terminate sibling streams.

Success means acceptance into the native DATA or HEADERS queue, not
serialization, transport acceptance, or peer delivery. For explicit
connection-level flushing, join the relevant scheduled operations first.
`flush` still does not guarantee that flow-control-blocked bytes are sent.

Use one ordered producer per stream. Do not mix raw `WriteData`,
`FinishBody` or `Trailers` commands with pending scheduled operations on
the same stream. Raw commands remain available with their original
non-waiting semantics.

The scheduler provides ordered admission among ready operations, not a
strict bandwidth fairness or priority guarantee. Use caller deadlines
and existing keepalive or transport supervision to bound stalled writes.

See [multiplexed connection pooling](multiplexed-pooling.md) and
[asynchronous driver](async.md) for the surrounding ownership model.
