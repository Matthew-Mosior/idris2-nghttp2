# Client connection pooling

`Network.HTTP2.Pool` reuses managed HTTP/2 client drivers across sequential
checkouts. It uses [idris2-resource-pool][resource-pool] to limit the number of
concurrent connection leases.

## API

| Operation | Purpose |
| --- | --- |
| `TransportFactory` | Establish and scope a fresh byte transport |
| `withConnectionPool` | Scope a lazy pool with a positive connection limit |
| `withPooledConnection` | Borrow a live managed driver and dispatcher |
| `managedDispatcherIdle` | Inspect whether managed stream state is empty |

```idris
import Network.HTTP2

-- factory owns transport establishment and deterministic teardown.
-- Its application must return only after the transport callback completes.
withConnectionPool 4 factory defaultDispatchLimits control $ \pool =>
  withPooledConnection pool $ \connection, dispatcher => do
    sid <- openManagedStream connection dispatcher headers NoBody
    flush connection
    -- Consume events with withStreamEvent and release the managed stream.
    handleResponse dispatcher sid
```

Each pool represents one origin and a single set of transport credentials,
TLS configuration, ALPN protocol and connection policy. The transport factory
can use a socket or an OpenSSL TLS transport. It must supply a fresh, fully
established transport on each invocation and close it after the callback,
including on cancellation. The pool does not dial sockets itself.

## Ownership and capacity

```mermaid
flowchart TD
    A[Application checkout] --> B[resource-pool permit]
    B --> C{Idle driver available?}
    C -->|Healthy| D[Existing managed driver]
    C -->|Missing or retired| E[New scoped transport and driver]
    D --> F[Exclusive checkout]
    E --> F
    F --> G{Outcome and stream state}
    G -->|Success and idle| H[Cache live driver]
    G -->|Failure or cancellation| I[Cancel and join driver]
    G -->|Draining or closed| I
    H --> J[Return permit]
    I --> J
```

The synchronous resource-pool API manages unit permits in a single stripe.
The asynchronous cache owns actual HTTP/2 driver fibers. This separation
avoids starting or closing a native session from synchronous creation or
destruction callbacks. Permit expiry only affects unit tokens, not connections.

Acquisition uses cache-only `tryTakeResource` and bounded `primePoolN`.
When capacity is exhausted, the caller waits on an asynchronous generation
notification. The atomic permit acquisition remains masked. The waiter never
enters resource-pool's blocking waiter queue. Returning a permit wakes waiting
borrowers. Scheduling is not guaranteed to be FIFO.

A connection's native session, transport reader, transport writer and stream
dispatcher persist across successful checkouts. Each checkout exclusively owns
the logical endpoint and can multiplex multiple streams within its callback.
Separate callbacks can run simultaneously on different connections. This
exclusive API does not share one connection between unrelated callbacks.
For independent request callbacks sharing a physical connection, use
[multiplexed connection pooling](multiplexed-pooling.md).

A callback must supervise and join its stream tasks, drain all managed stream
events, and explicitly call `releaseManagedStream` for every stream. The pool flushes serializable output before returning a clean checkout. A successful
callback that leaves active streams or pending dispatcher obligations reports
`PooledConnectionBusy` and retires the connection. Failed and canceled callbacks
also retire the connection, rather than returning a potentially dirty session.

## GOAWAY and failures

The pool checks the connection's admission status before reuse. A cached
connection that received or submitted GOAWAY, closed, or retained stream
state is joined before replacement. If GOAWAY races a new checkout, the
native owner's admission gate remains authoritative. No request is retried
automatically, and the application still determines whether retry is safe.

GOAWAY received during an active checkout does not terminate its existing
streams. The borrower may complete and release those streams. The connection
will not be reused afterwards.

A driver failure is supervised concurrently with its borrower. The failing
transport or native error is propagated rather than leaving an application
waiting indefinitely for a command acknowledgement.

The scope owner must join or cancel all of its borrower tasks before returning.
Shutdown seals the pool, wakes waiting borrowers, cancels and joins all idle
drivers, waits for active checkout cleanup and clears cached permits. It does
not wait for a remote GOAWAY acknowledgement or impose a deadline. Applications
should apply deadlines to connection establishment, checkout and request work.
Idle transports are retained until reuse, detected failure or shutdown.
Expiration based on physical connection idle time is not yet implemented.
Use [keepalive and health monitoring](keepalive.md) to opt into periodic PING
probes on pooled workers, including while idle when explicitly enabled.

The scope and callback APIs are intentionally not escape-safe at the type
level. Do not retain a connection or dispatcher past its checkout, even if
the pool itself remains alive.

[resource-pool]: https://github.com/Matthew-Mosior/idris2-resource-pool
