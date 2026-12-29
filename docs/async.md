# Asynchronous HTTP/2 driver

The nghttp2-async package lives alongside nghttp2 in the same repository.
It does not change the low-level native shim ABI or its dependencies.

## Transport interface

A Transport supplies two cancellation-aware Async operations over an
already connected byte stream. The caller owns the underlying transport.

- readSome fills a prefix of a 16384-byte CArrayS and returns its length.
  Zero denotes EOF. Negative counts cannot be represented.
- writeSome accepts a buffer, offset and remaining length. It must
  return the positive number of accepted bytes, no greater than the
  requested slice. The driver retries the unsent suffix.
- A gather-capable transport optionally accepts two ordered nonempty slices
  and returns a combined positive accepted length. The driver retries the
  unsent suffix without reusing either buffer.
- A read and a write may run concurrently. Each direction has only
  one outstanding call.
- Neither operation may retain the array beyond its return or
  cancellation. Its cancellation cleanup must finish before returning.

Transport errors propagate in the supplied Async error channel. A
transport adapter should not block the event loop.

## Ownership and supervision

```mermaid
flowchart LR
    A[Application fiber] -->|Commands| M[Bounded inbox]
    R[Reader fiber] -->|Input length| M
    W[Writer fiber] -->|Written| M
    M --> O[Native owner fiber]
    O -->|Read buffer released| R
    O -->|Output length| W
    O --> S[nghttp2 session]
    O --> H[Nonblocking event sink]
```

The native session is allocated before the owner starts and is released
after all child fibers have been canceled and joined. Only that owner
calls session operations. Reader and writer operations do not receive
a session pointer. The input array is handed from the reader to the
owner until consumption is complete. The output array, or a pair of arrays for gather-capable transports, is handed
from the owner to the writer until every byte has been accepted.

The owner handles inbox messages, attempts serialization when the output
array is free, and services pending outbound operations. It repeats a
serialization attempt without reading the inbox only after staging new
output while the writer is idle. A zero send does not trigger a spin
loop. Further progress can be triggered by input, commands or a writer
acknowledgement.

Resources per connection:

| Resource | Limit |
| --- | --- |
| Reader buffer | 16 KiB |
| Writer buffers | 16 KiB, or 32 KiB with gather support |
| Command scratch buffer | 16 KiB |
| Shared inbox | 16 messages |
| Reader release queue | 1 token |
| Writer handoff queue | 1 batch, at most 2 fragments |
| Child completion queue | 4 outcomes |
| Pending flush | 1 |
| Scheduled outbound operations | 256, at most one per stream |

Outbound header commands are screened for field and character counts
before admission. The native layer separately enforces actual encoded
byte limits. DATA commands are limited to 16384 bytes. The queues bound
admitted messages, not all memory retained by callers waiting to submit
or by the application event sink.

Four children report completion through a separate queue. The first
completion determines the scope outcome. Worker failure cancels the
application and other workers. Application completion stops the driver.
The caller must use structured children inside the application callback
and join them before returning. Detached operations and borrowed
buffers cannot outlive the scope. Subsequent calls on an escaped handle
fail with DriverClosed.

## Commands

The Command GADT indexes request submission by Client and response
submission by Server, and associates each command with its result type.
Other commands support DATA, trailer submission, flow-control credit,
settings, PING, reset and GOAWAY.

```idris
import IO.Async
import Network.HTTP2

openStream : Has HTTP2Error es => Has NGHTTP2Error es
          => Connection Client e es -> Async e es StreamId
openStream c = command c (OpenRequest
  [ header ":method" "POST"
  , header ":scheme" "https"
  , header ":authority" "example.test"
  , header ":path" "/example.Service/Call"
  , header "te" "trailers"
  , header "content-type" "application/grpc"
  ] StreamingBody)
```

The example assumes a live driver and appropriate authenticated
transport. Command completion means native acceptance, not wire delivery.
A failed command is returned to its requester rather than terminating
the whole driver. Fatal native send, receive and event failures terminate
the driver.

Cancellation after a command is admitted does not retract it. Its one-shot
completion remains safe even when the requester no longer awaits it.
Do not retry a command with uncertain completion blindly. Stream-local
cancellation and explicit per-stream lifecycle states are later work.

Flush waits for currently serializable bytes to be accepted by the
transport. It is not a peer acknowledgement, and it is not proof that
all deferred or flow-control-blocked DATA has been sent. Commands or
input handled while a flush is pending may add output. A concurrent
second flush receives FlushInProgress. A canceled flush waiter does not
retract the pending flush.

On a successful application callback, call flush where needed before
returning. withDriver does not automatically drain or close the
transport and it treats receive EOF as a connection error. Full GOAWAY
draining and graceful shutdown are not implemented in this layer.

## Events

OwnedEvent contains the native event metadata and two immutable ByteStrings.
The driver copies a native event directly into fresh managed buffers before
discarding the queue head. No foreign pointer or mutable buffer escapes.
Use `ev.firstBytes` and `ev.secondBytes` for allocation-free access to
native event payloads, and `OwnedEvent.firstSize` and `OwnedEvent.secondSize`
for byte counts.

An EventSink is a synchronous F1 callback. It must return promptly and
must not wait on the driver, perform blocking I/O, or grow unbounded
state. It can update a ref1 reference or signal a one-shot completion.
A sink that cannot accept an event must fail explicitly rather than
block the connection. A sink error terminates the driver.

This is a foundation for bounded per-stream dispatch, not yet the
dispatch implementation itself. The sink must track stream lifecycle and
return DATA credit explicitly through Consume or ConsumeConnection.
Discarding native events does not grant flow-control credit.

Legacy `ev.first` and `ev.second` accessors still return lists, unpacking
the ByteString on demand. The original `MkOwnedEvent` constructor remains
available to synthesize test events. Driver-generated events use
`MkOwnedBytesEvent`, so code pattern matching on only the legacy
constructor must migrate to the projections or handle both constructors.
Record update syntax on OwnedEvent is no longer supported.

The reader and writer reuse fixed wire buffers. Native event storage is
released immediately after copying, and the previously allocated 64 KiB
event scratch buffer is no longer needed. The driver and dispatcher retain
ByteStrings rather than per-byte linked lists. See
[ByteString streaming](bytestring-streaming.md) for ownership and copy
boundaries.

## Testing

```sh
cd nghttp2-async
pack build
pack test nghttp2-async
```

The test package wires two drivers together with two bounded queues and
caps each transport write to seven bytes. The tests exercise initial
SETTINGS, request/response, DATA and trailers, partial writes, typed
command rejection, zero-progress writes, oversized read counts and
escaped connection handles.

See [asynchronous outbound streaming](outbound-streaming.md) for scheduled
DATA and trailers, producer readiness and cancellation semantics.
