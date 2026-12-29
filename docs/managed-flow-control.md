# Managed DATA credit and stream-local recovery

The managed asynchronous API is opt-in. The existing driver,
withMultiplexedDriver, nextStreamEvent and explicit Consume commands are
unchanged. Managed dispatchers are opaque and cannot be passed to the
manual dequeue API.

## API

| Operation | Purpose |
| --- | --- |
| withManagedDriver | Scope a driver, dispatcher and credit worker |
| openManagedStream | Open and register a client stream |
| acceptManagedStream | Discover an incoming server stream |
| withStreamEvent | Handle one event in a cancellation-safe lease |
| abortManagedStream | Discard pending events and schedule CANCEL |
| releaseManagedStream | Release a closed stream after credit acknowledgement |

Use [scheduled outbound operations](outbound-streaming.md) for DATA and
trailers, or command and flush for explicit native control. Keep the
connection and its managed dispatcher paired. As before, supervise all
application stream tasks inside the driver callback.

```idris
import Data.ByteString

readOne : Has HTTP2Error es => ManagedDispatcher role -> StreamId
       -> (ByteString -> Async e es ()) -> Async e es Bool
readOne dispatcher sid consumeBytes =
  withStreamEvent dispatcher sid $ \event =>
    case event of
      Nothing => pure False
      Just ev => case ev.metadata.kind of
        DataChunk => do
          consumeBytes ev.firstBytes
          pure True
        _ => pure True
```

Call withStreamEvent repeatedly, outside the previous callback, until
Nothing. One lease per stream can be active. A faulted stream instead
reports its local error through the HTTP2Error channel. Catch that error
at the stream task boundary and call releaseManagedStream. Do not retain
events for deferred consumption if the intent is to apply receive-window
backpressure until that consumption completes.

## Credit and cancellation

The scoped acquisition is masked only while claiming an event and
installing cleanup. Waiting for an empty queue is cancelable. Cancellation
during that wait does not dequeue DATA.

A handler's completion, typed error or cancellation publishes its DATA
credit in an atomic dispatcher transition. On error or cancellation, the
dispatcher also discards the queued stream events and schedules CANCEL.
An already-overloaded stream keeps its original fault. Credit for a lease
is never included in the credit for discarded queued events.

The finalizer does not await the native owner or enqueue into a mailbox.
A supervised worker coalesces credits per stream and applies them through
ordinary owner commands. It rotates across stream IDs to avoid favoring
the first queue. A native command failure terminates the driver.
Native consumption chooses connection-only credit if the stream has
already closed. No retry or fallback repeats a partially applied consume.

Do not issue Consume or ConsumeConnection for bytes handled by a
managed dispatcher. Each DATA byte must be credited exactly once.
Credit is not associated with header bytes. Native nghttp2 handles
padding separately. Explicit stream abort also settles queued DATA even
if no handler is currently running. If cancellation happens outside a
lease, the application must call abortManagedStream to abandon the
stream. A lease already active during an explicit abort or overload
remains owned by its callback until that callback finalizes.

## Stream-local overload

A full queue is marked faulted with StreamQueueFull. The owner submits
RST_STREAM with ENHANCE_YOUR_CALM and restores connection-level credit for
the discarded queued and incoming DATA. Later DATA for that stream is
discarded with connection credit until native closure. A terminal event
that did not fit still records native closure rather than sending a reset
to a closed stream.

When a server's stream admission table is full, new inbound requests are
refused with REFUSED_STREAM without allocating new per-stream state.
Initial header categories distinguish new streams from subsequent header
blocks. Unknown DATA from refused streams restores connection credit.
Locally submitted client streams still use the existing admission
contract, so applications must propagate client capacity failure out of
the driver scope. A canceled open waiter does not retract an accepted
native command.

Healthy streams proceed independently. A closed or locally faulted stream
occupies a slot until its active lease, queued events and credit work are
settled and releaseManagedStream returns. Queue limits account for retained
queued payload, excluding one active lease per stream and application-held
copies. The worker holds only a single in-flight native command and
coalesces outstanding credit per retained stream.

The underlying native limits are unchanged. Exhaustion of the native
event queue, native outbound queue or allocation failure still fails the
connection. This policy also does not automatically expire abandoned
application tasks or retry streams after GOAWAY.

## Testing

The native suite tests deferred DATA credit returned after stream closure
and verifies that a subsequent stream can cross the original residual
connection window. The Idris2 asynchronous suite includes a short-write
transport scenario that overloads one stream, cancels a handler within
a DATA lease on another and successfully serves a third stream without
manual credit commands. A separate test refuses a new stream at the
server admission limit while the existing stream remains live.
