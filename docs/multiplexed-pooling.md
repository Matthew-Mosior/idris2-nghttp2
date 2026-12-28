# Multiplexed client connection pooling

The stream-scoped API in `Network.HTTP2.Pool` shares a physical HTTP/2
connection between independent request callbacks. The exclusive connection
API remains available for applications that need direct driver control.

## API

| Operation | Purpose |
| --- | --- |
| `withMultiplexedPool` | Scope a single-origin pool of physical connections |
| `withKeepaliveMultiplexedPool` | Enable lifetime PING supervision |
| `withPooledStream` | Open one request and scope its stream lease |
| `withPooledStreamEvent` | Receive events with automatic DATA credit |
| `pooledStreamId` | Inspect the connection-local stream identifier |
| `pooledStreamStatus` | Inspect peer SETTINGS and GOAWAY |
| `writePooledData`, `finishPooledBody` | Send request DATA |
| `pooledBodyReady`, `pooledTrailersReady` | Check outbound readiness |
| `awaitPooledBodyWritable`, `awaitPooledTrailersWritable` | Await readiness |
| `sendPooledTrailers` | Submit request trailers |

```idris
import Network.HTTP2

-- factory scopes a fresh transport for the same origin on each invocation.
withMultiplexedPool 4 factory defaultDispatchLimits control $ \pool =>
  withPooledStream pool headers NoBody $ \stream =>
    handleResponse stream
```

Use `withPooledStreamEvent` repeatedly until its callback receives `Nothing`.
The request callback need not separately release the managed stream or flush
the physical connection. For streaming requests use `StreamingBody` and
the stream-specific outbound operations. The native owner serializes
transport output independently of every borrower.

The callback must join its children and must not retain the stream handle.
A stream ID identifies a stream only within its own physical connection.
The handle does not expose the raw connection or dispatcher, so another
borrower's stream cannot accidentally be reset or consumed through it.

## Capacity and ownership

```mermaid
flowchart TD
    A[Independent RPC] --> B[Stream scheduler]
    B --> C{Existing usable capacity?}
    C -->|Yes| D[Reserve one stream slot]
    C -->|No, physical budget remains| E[Acquire physical pool permit]
    C -->|No budget| F[Wait for a generation change]
    E --> G[Start driver and await peer SETTINGS]
    G --> B
    F --> B
    D --> H[Native owner checks admission]
    H -->|Accepted| I[Scoped managed stream]
    H -->|Capacity or GOAWAY rejection| B
    I --> J[Settle closure and DATA credit]
    J --> K[Return reservation]
    K --> B
```

The physical connection count is bounded by the pool argument and the
existing resource-pool permits. The scheduler prefers existing accepting
workers and starts another only when usable capacity is exhausted. It waits
for an outstanding handshake before starting another connection.

Each connection's effective stream budget is the smaller of
`DispatchLimits.maxStreams` and the peer's
`SETTINGS_MAX_CONCURRENT_STREAMS`. Before the initial non-ACK SETTINGS
frame is received, the budget is zero. An omitted peer maximum defaults to
the protocol's unsigned 32-bit maximum. Explicit zero pauses admission.
Decreases do not cancel existing streams, and increases wake waiters.

Reservations count pending native submission, active requests and managed
closure or flow-control cleanup. The owner checks capacity once more before
native request submission. If SETTINGS or GOAWAY raced the scheduler, the
pool retries only an admission rejection that occurred before submission.
It never automatically replays an accepted request.

Capacity waiters use broadcast generation notifications instead of busy
polling or synchronous resource-pool wait queues. Selection is not FIFO.
A caller may impose a deadline on capacity acquisition and request work.

## Cancellation and draining

The native request and dispatcher registration are one masked acquisition.
The reply is raced with driver closure so a lost command acknowledgement
cannot block that acquisition forever. When a request callback returns,
the pool releases a drained stream or abandons unfinished traffic, schedules
a reset and settles managed flow-control obligations before returning the
reservation. Canceling one caller does not normally close the connection
or interrupt a sibling request.

Unexpected registration or cleanup failures prohibit future leasing of that
worker. Existing siblings keep their leases until they finish or the native
driver fails. GOAWAY similarly prohibits new leases while allowing existing
streams to finish. Drained workers are joined before replacement, including
idle retiring workers on the next acquisition or pool shutdown.

If the driver fails, all of its affected streams receive a supervised
termination rather than waiting indefinitely for driver replies.
Keepalive supervision is optional and persists for the physical worker's
lifetime. Use transport deadlines or keepalive to bound stalled transports.
Stream cleanup is masked and can require progress from the driver, so an
application deadline alone does not guarantee a hard cleanup-time bound.

The surrounding application must supervise its borrower tasks. Pool scope
exit seals admission, waits for their cleanup and joins the remaining
physical workers before releasing connection permits.

See [exclusive connection pooling](pooling.md) and
[keepalive and health monitoring](keepalive.md).

See [asynchronous outbound streaming](outbound-streaming.md) for scheduled
DATA, EOF and trailer operations that await native capacity automatically.
