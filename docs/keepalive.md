# HTTP/2 keepalive and health monitoring

Keepalive detects transport or peer stalls using HTTP/2 PING frames. The native
shim already copies incoming PING flags and opaque payloads, so no native
changes or additional dependencies are required.

## API

| Operation | Purpose |
| --- | --- |
| `probePing` | Send one correlated probe with a deadline and return its duration |
| `connectionPingStatus` | Read counters and the most recent probe result |
| `KeepaliveConfig` | Configure periodic interval, ACK timeout and idle policy |
| `defaultKeepaliveConfig` | Conservative policy with idle probing disabled |
| `withKeepalive` | Scope a monitor alongside an application |
| `withKeepalivePool` | Monitor each pooled driver's complete lifetime |

The timing operations use the existing Async `TimerH` capability and
`System.Clock` monotonic timestamps. Durations are `Clock Duration` values.

## Explicit probe

```idris
import Network.HTTP2
import System.Clock

-- Within an existing connection callback.
elapsed <- probePing connection (fromNano 20000000000)
health <- connectionPingStatus connection
```

The returned duration measures from local submission through observation of
the matching ACK, including local scheduling and transport backpressure.
It is not a pure network RTT. The deadline covers mailbox submission, native
acceptance and peer acknowledgement. It does not use the application's flush
promise and therefore does not interfere with concurrent flush operations.

Only one tracked probe may be outstanding. Concurrent probes report
`PingInProgress`. Canceled probes retire their promise, and stale or unrelated
ACKs cannot complete a new probe. The first byte of a tracked payload is
reserved as `0xff`, with a monotonically increasing 56-bit sequence. A raw
asynchronous `command c (Ping payload)` with that first byte is rejected as
`ReservedPingPayload`. The low-level native `submitPing` interface is unchanged.

```mermaid
sequenceDiagram
    participant M as Monitor or application
    participant O as Session owner
    participant P as Peer
    M->>M: Reserve unique ticket
    M->>O: Submit PING
    O->>P: PING
    P-->>O: PING ACK
    O->>M: Complete matching promise
    M->>M: Record duration and settle ticket
```

A standalone manual probe times out with `PingTimeout` but does not
automatically close the connection. The application may terminate the
driver scope or make another probe. The periodic monitor instead fails
its supervised scope on the first probe failure while accepting streams.

## Periodic supervision

```idris
withManagedDriver Client transport limits control $ \connection, dispatcher =>
  withKeepalive defaultKeepaliveConfig connection $
    runRequests connection dispatcher
```

The default policy, when explicitly enabled, sleeps for 120 seconds between
probes and allows 20 seconds for acknowledgement. It skips probes when there
are no active native streams. Both durations must be positive. After either
GOAWAY, the monitor stops scheduling probes. If GOAWAY races a pending probe,
a failure observed after draining begins does not terminate the draining
application. The application still needs its own graceful shutdown deadline.

The application and monitor are structured child fibers. Upon completion,
error or cancellation, both are joined before leaving the scope. Do not
start an independent second monitor or a simultaneous manual probe.

The policy operates on periodic ticks, not on measurement of the last incoming
DATA frame. It is not a TCP keepalive setting or a gRPC service health check.
Peer PING policy is deployment-specific. Configure idle PINGs only when
permitted by the peer. Excessive probing can cause GOAWAY. The library does not
implement a peer-side PING abuse or rate-limit policy.

## Connection pooling

```idris
import Network.HTTP2
import System.Clock

policy : KeepaliveConfig
policy = MkKeepaliveConfig (fromNano 120000000000)
                           (fromNano 20000000000) True

-- Use only when the peer permits PINGs without active streams.
withKeepalivePool 4 policy factory defaultDispatchLimits control $ \pool =>
  withPooledConnection pool $ \connection, dispatcher => do
    runRequests connection dispatcher
```

Existing `withConnectionPool` calls retain their original behavior, with no
automatic probes. The new constructor supervises the monitor inside the
worker's lifetime, not inside each checkout. It therefore remains active
between checkouts when idle probes are enabled.

A timed-out monitor fails its worker and the pool cannot reuse that connection.
A borrower watching a failed worker receives a typed error. The existing pool
joins the worker before replacement and no request is retried implicitly.
A failed idle worker may remain as a closed cache entry until the next
checkout or pool shutdown, but its native resources are already released by
the driver and transport scopes.

## Health observations

`PingSnapshot` reports started, acknowledged and expired probe counts, plus
the latest `PingHealth` state:

- `NotProbed`
- `ProbeInProgress`
- `ProbeSucceeded elapsed`
- `ProbeExpired`
- `ProbeInterrupted`

Use `connectionStatus` alongside the snapshot for current GOAWAY, EOF,
active stream and driver closure information. A successful probe does not
guarantee future availability or application-level service health.
