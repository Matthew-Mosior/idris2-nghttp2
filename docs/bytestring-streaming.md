# ByteString-backed streaming

The library uses the existing `bytestring` package for contiguous immutable
managed storage. No new allocator or foreign-pointer finalizer is needed.

## API

| Layer | ByteString API |
| --- | --- |
| Native event | `copyEventBytes session part` |
| Native producer | `writeDataBytes session stream bytes end` |
| Async event | `ev.firstBytes`, `ev.secondBytes` |
| Async command | `WriteDataBytes stream bytes end` |
| Async producer | `writeDataBytesAsync connection stream bytes end` |
| Multiplexed pool | `writePooledDataBytes stream bytes end` |
| Server | `writeServerDataBytes stream bytes end` |
| Gathered streaming | `writeDataChunksAsync`, `writePooledDataChunks`, `writeServerDataChunks` |

The ByteString payload is immutable, including when a nonzero-offset view
is submitted. The native shim checks offset and length against the actual
managed buffer capacity. A DATA fragment is bounded at 16384 bytes, and
empty MoreData is invalid. Use the same backpressure and cancellation
rules as the existing list APIs. For larger messages or lists of slices see
[binary framing and gathered streaming](binary-framing.md).

```idris
import Data.ByteString as BS
import IO.Async
import Network.HTTP2

-- Forward a received payload using the same managed bytes.
-- Release the receive lease before waiting for outbound capacity.
forwardData : Has HTTP2Error es => Has NGHTTP2Error es
           => ServerStream e es -> ByteString -> Async e es ()
forwardData stream bytes =
  if BS.null bytes then pure ()
  else writeServerDataBytes stream bytes MoreData
```

In this example, Async and its constraints are supplied by `IO.Async`.

## Ownership and copying

```mermaid
flowchart LR
    A[Native event queue] -->|One bulk copy| B[Managed ByteString]
    B --> C[Stream dispatcher]
    C --> D[Application or echo]
    D --> E[Outbound ticket]
    E -->|One bulk copy| F[Native DATA provider]
    F --> G[nghttp2 serialization]
```

The nghttp2 callback still copies received bytes into bounded native event
storage because its input pointer expires on callback return. The driver
then copies directly into an exact-sized managed buffer and retires the
native event. The buffer is no longer mutable at that point. Dispatch,
receive leases, echo forwarding, and scheduled writes retain an immutable
reference rather than reconstructing the payload.

On submission the native provider synchronously copies into its existing
bounded slot. It never retains the managed buffer pointer, so the runtime
can collect or move unreferenced managed buffers normally. The native
provider and nghttp2 serialization are intentionally not made zero-copy.
The wire reader and writer continue to use scoped native buffers.

Flow-control credit is based on the actual retained payload length rather
than untrusted event metadata. Credit is acknowledged only according to
the existing managed event lease semantics, independent of garbage
collection. Queue limits continue to count logical bytes. A small view can
retain a larger backing ByteString, so callers should bound their input
buffers and copy small long-lived slices when necessary.

## Compatibility

Existing list-based write functions convert their bounded payload once
before native staging. The legacy `WriteData` command remains available.
The `OwnedEvent.first` and `OwnedEvent.second` accessors return lists on
demand, so use the byte projections when throughput matters.

`MkOwnedEvent` remains available to construct synthetic list events.
Internally emitted events are `MkOwnedBytesEvent`. Code that used record
updates, or patterns matching only the old constructor, must migrate to
the projections or explicitly match both constructors.

## Validation

The native tests exercise nonzero offsets and reject invalid capacity
and offset combinations. The native Idris smoke test retains a binary
payload past event and session destruction. The async suite exercises
ByteString writes under stream and connection backpressure, cancellation,
and pool reuse. The TCP/TLS integration benchmark and soak tests use
ByteString payloads without reconstructing byte lists.

```sh
make test
make test-transport-matrix
make benchmark-transport
make soak-transport
make test-sanitize
```

Compare throughput, managed allocated bytes and GC cycles with the same
worker count and workload. The new
benchmark also avoids per-fragment list creation in its test producer,
so a before/after measurement includes that application-side saving.
