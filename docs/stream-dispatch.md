# Multiplexed asynchronous streams

The `Network.HTTP2.Dispatch` module builds on the existing asynchronous
connection driver. It retains the single native session owner and the same
transport, command and native event interfaces. No additional dependencies
are required.

## Architecture

```mermaid
flowchart TD
    R[Transport reader] --> O[Native session owner]
    O --> W[Transport writer]
    O --> D[Dispatcher]
    D --> Q1[Stream 1 FIFO]
    D --> Q2[Stream 3 FIFO]
    D --> Q3[Stream 5 FIFO]
    D --> C[Connection control sink]
    Q1 --> A1[Stream task]
    Q2 --> A2[Stream task]
    Q3 --> A3[Stream task]
    A1 --> O
    A2 --> O
    A3 --> O
```

The dispatcher copies no native memory itself. It receives already-owned
events from the existing driver and retains them in bounded FIFO queues.
A reference from `ref1` stores an immutable stream table. CAS transitions
publish queue changes atomically. A `Deferred` notification lets readers
and acceptors wait without polling or losing notifications across races.
The native owner never awaits a stream consumer.

## API

| Function | Purpose |
| --- | --- |
| `withMultiplexedDriver` | Scope a driver and its dispatcher together |
| `withDispatcher` | Scope a standalone dispatcher |
| `dispatchEvent` | Route owner events to streams or a control sink |
| `openStream` | Submit and register a client stream |
| `acceptStream` | Wait for the next newly observed server stream |
| `nextStreamEvent` | Await the next owned event for a stream |
| `releaseStream` | Recover a drained, closed stream's admission slot |
| `cancelStream` | Submit RST_STREAM with the CANCEL error code |

The existing `command` and `flush` functions remain available. Respond,
write, finish and submit trailers with the existing role-indexed commands.

`withMultiplexedDriver` exposes the connection and its corresponding
dispatcher in one callback. Use `openStream` instead of a bare OpenRequest
command when using this API. On the server, `acceptStream` announces the
stream at the beginning of its initial HEADERS block. Wait for
`FrameReceived HeadersFrame` before treating that header block as complete.
One task should read each stream, and stream tasks should be supervised
inside the callback.

Stream queues retain BeginHeaders, HeaderField, DataChunk, relevant
received frame events and StreamEnded. Connection events, WINDOW_UPDATE,
priority notifications, unknown non-opening frames and FrameNotSent
are delivered to the supplied control sink. The control sink must remain
nonblocking. Server push is not supported by this layer.

## Bounds and backpressure

`MkDispatchLimits` configures maximum retained streams, events per stream
and payload bytes per stream. The default limits are 32 streams, 256 events
and 262144 payload bytes per stream. The resulting upper bound is 8192
queued events and 8 MiB of queued payload bytes per dispatcher. Idris list
and record overhead, native queues, application-held copies and outstanding
commands are not included in this payload-byte bound.

Closed streams still occupy their admission slots until released. The
dispatcher deliberately fails with DispatchCapacityExceeded or
StreamQueueFull rather than silently losing events or awaiting space inside
the native owner. When returned from the sink these errors terminate the
driver. This is a conservative overload policy, not stream-local overload
recovery or a negotiated SETTINGS_MAX_CONCURRENT_STREAMS limit.

OpenRequest is submitted before its ID can be registered. A very fast
response or terminal event may create its entry first. Registration is
idempotent in that case. Applications should limit concurrent submissions
and propagate admission errors out of the driver scope. Cancellation of
an open waiter does not retract an already submitted native command.

## Stream closure and credit

StreamEnded indicates native closure, not simply receipt of END_STREAM.
Its wire error code remains in event metadata. Once the terminal event
and all preceding events have been read, nextStreamEvent returns Nothing.
Call releaseStream to remove the closed entry. Use cancelStream to submit
a stream-local reset and continue draining until native closure.

Dequeue alone does not return HTTP/2 receive-window credit. After consuming
or discarding DATA, issue Consume for a still-live stream, or
ConsumeConnection when only connection-level credit remains after native
closure. Never grant both for the same bytes. The caller must coordinate
credit with stream shutdown, including a race between consumption and
native closure.

Cancellation while awaiting an empty queue unregisters the observer.
Cancellation after a dequeue can leave the caller responsible for the
removed event and its flow-control credit. There is no automatic
credit lease, automatic drain on task cancellation, or GOAWAY retry
policy in this initial dispatcher. Scope exit discards all retained
events and invalidates the dispatcher.

## Testing

From the repository root:

```sh
cd nghttp2-async
pack cleanbuild
cd test
pack cleanbuild
./build/exec/nghttp2-async-test
```

The asynchronous suite includes synthetic interleaving, bounded admission,
event and payload overflow, stream release, notification races, canceled
readers and invalidated handles. A transport-backed integration test
opens several streams, cancels one and receives the remaining responses
in a different order from their submission.
