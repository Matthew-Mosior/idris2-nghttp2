# Supervised HTTP/2 servers

`Network.HTTP2.Server` builds on managed dispatch and the asynchronous
outbound scheduler. It handles connection and request lifetimes without
assuming a particular listener, socket implementation or TLS library.

```mermaid
flowchart TD
    L[Application listener] --> A[Server admission]
    A --> C1[Managed connection]
    A --> C2[Managed connection]
    A --> R[Reject when full or draining]
    C1 --> H1[Request handler]
    C1 --> H2[Request handler]
    C2 --> H3[Request handler]
    P[Shutdown and lifetime policies] --> C1
    P --> C2
```

## Ownership and admission

Scope the server with `withHTTP2Server config handler use`. The application
owns the listener and must stop accepting sockets before leaving the scope.
Use `tryServeConnection supervisor factory` for each candidate transport.
A factory owns establishment, a single invocation of its transport callback,
and deterministic cleanup. It should use a cancellation-aware acquisition
and release bracket, including TLS negotiation if applicable.

| Result | Meaning |
| --- | --- |
| `ConnectionAccepted ticket` | The supervisor owns the factory worker |
| `ConnectionLimitReached` | Capacity is exhausted, factory not invoked |
| `ServerDraining` | Shutdown sealed admission, factory not invoked |

The listener retains responsibility for any externally accepted socket
whose factory was rejected. If the listener already owns a socket before
admission, it must mask the ownership transfer until it knows the admission
result. Prefer acquisition inside the scoped factory where possible.
`awaitServerConnection ticket` exposes the worker's actual typed outcome
without keeping its native session alive. Transport or connection failure
does not cancel other connections.

Connection capacity includes establishment and transport finalization.
Completed workers are reaped before subsequent admissions. Stream
capacity comes from `DispatchLimits`, including streams with retained
events or credit obligations. The server advertises its configured limit
through SETTINGS_MAX_CONCURRENT_STREAMS. The current server config accepts
1 to 128 stream slots, matching the shim's initial advertised limit.
The dispatcher enforces its tighter local limit even before the SETTINGS
exchange finishes, resetting overloaded requests without blocking the owner.

## Handling requests

The handler receives an opaque `ServerStream` for each admitted request.
Different streams may run concurrently, but join any child tasks belonging
to a stream before returning. Use one event reader and one response producer
per request. Do not retain the handle outside its callback.

| Operation | Purpose |
| --- | --- |
| `serverStreamId` | Inspect the request stream ID |
| `withServerStreamEvent` | Read one event and return DATA credit after use |
| `respondServer` | Submit response headers |
| `writeServerData` | Write a bounded fragment with backpressure |
| `finishServerBody` | Finish DATA, optionally allowing trailers |
| `sendServerTrailers` | Submit trailers after pending DATA advances |
| `abortServerStream` | Abandon only this request |

Consume through the initial HEADERS frame before interpreting the request
headers. The first event may arrive before the whole header block is
available. Do not return a successful handler result while a response
producer is still running.

A completed response (NoBody, EndStream or accepted trailers) is preserved
on normal handler return. The supervisor consumes remaining request events
until native closure and releases the slot after all flow-control credit
has been returned. This can wait for a peer that does not finish its request.
An unfinished response, typed handler failure or handler cancellation
instead settles the stream, scheduling a reset if needed. Handler errors
are isolated and are not propagated as connection errors. Applications
should log or translate their own handler errors before returning.
A driver or stream-cleanup failure terminates its connection worker.

## Connection lifecycle

`ServerConfig` bounds connection admission and per-connection dispatcher
capacity. The optional policies are:

- `maxConnectionAge`: starts after the managed connection is established.
- `maxConnectionIdle`: a continuous interval with no native streams and
  no retained managed work. Observed lifecycle or dispatcher activity
  conservatively restarts the interval.
- `peerPingPolicy`: minimum monotonic interval between unsolicited PINGs
  and the allowed number of consecutive too-early probes. ACK frames are
  ignored. A compliant interval clears strikes. Excessive PINGs cause
  ENHANCE_YOUR_CALM GOAWAY and connection termination.
- `drainGrace`: a positive duration bounding graceful drain before
  cancellation is requested.

Age, idle and PING enforcement are opt-in. The default server admits
128 connections, uses the standard dispatcher limits and has a 30-second
grace period. Incoming peer GOAWAY also initiates local draining.

```mermaid
flowchart TD
    A[Accepting] -->|Shutdown, age, idle, peer GOAWAY| G[Local GOAWAY]
    G --> D[Finish admitted streams and return credit]
    D --> F[Flush and close transport]
    G -->|Grace expires| X[Cancel and join workers]
    D -->|Grace expires| X
    A -->|Excessive PINGs| E[Error GOAWAY]
    E --> F
    E -->|Grace expires| X
```

`shutdownServer` seals admission before broadcasting the stop signal
to every registered connection. Established connections send GOAWAY
with an owner-serialized cutoff and finish already admitted streams.
New streams beyond the cutoff are refused. A shared shutdown deadline
also covers factories still establishing connections. On expiry all
remaining workers are canceled and joined. Scope exit invokes the same
shutdown automatically, including on typed errors or cancellation.
Like other structured async scopes, joining depends on cooperative
transport and handler cancellation and finite cleanup. A deadline cannot
forcibly preempt arbitrary blocking foreign code or a masked finalizer.

This module does not bind listening sockets, negotiate ALPN, implement
HTTP semantics or gRPC status mapping, or impose per-client/IP limits.
These belong in the transport and application layers.
