# Asynchronous TCP and TLS transports

The optional `nghttp2-transport` package adapts connected byte streams to
the existing `nghttp2-async` driver. TCP sockets, the POSIX poller, transport
deadlines and TLS I/O are now implemented in the separate
[idris2-async-transport](https://github.com/Matthew-Mosior/idris2-async-transport)
repository. The adapter retains the fixed HTTP/2 wire buffer, ALPN policy
and pool/server factories. Neither the low-level nghttp2 bindings nor the
transport-independent async package acquires an OpenSSL dependency.

```mermaid
flowchart TD
    A[Application / gRPC] --> B[Client pool or server supervisor]
    B --> C[Managed HTTP/2 driver]
    C --> D[Transport]
    D --> I[nghttp2-transport adapter]
    I --> E[async-transport TCP]
    I --> F[async-transport-tls, h2 required by adapter]
    F --> G[idris2-openssl asynchronous driver]
    E --> H[Nonblocking POSIX socket]
    G --> H
```

## Building

Requirements are the existing nghttp2 dependencies, the two packages from
idris2-async-transport, OpenSSL 3.5 or newer, and idris2-openssl with terminal
TLS read retirement and shutdown drain.

Place the new `idris2-async-transport` repository beside this repository,
then add these entries to the existing root `pack.toml` (do not duplicate
any already registered package):

```toml
[custom.all.async-transport]
type = "local"
path = "../idris2-async-transport/async-transport"
ipkg = "async-transport.ipkg"
test = "test/test.ipkg"

[custom.all.async-transport-tls]
type = "local"
path = "../idris2-async-transport/async-transport-tls"
ipkg = "async-transport-tls.ipkg"
test = "test/test.ipkg"
```

Register OpenSSL as before, either from a sufficiently recent sibling
checkout or using the pinned Git entry below if not already configured:

```toml
[custom.all.openssl]
type = "github"
url = "https://github.com/Matthew-Mosior/idris2-openssl"
commit = "fa95f4846e78467f7578f3d02e59b912b310ab5e"
ipkg = "openssl.ipkg"
```

Pack builds the new native shim as a dependency. The adapter itself has no
native C library or package build hooks. Its test-install hook copies the
shared async-transport, nghttp2 and OpenSSL libraries into the test application
directory. If using a differently located source checkout set
`ASYNC_TRANSPORT_SUPPORT` to its async-transport support directory.

```sh
make -C nghttp2-transport/support test-c
cd nghttp2-transport
pack build
cd test
pack cleanbuild
pack run
```

## TCP

| API | Purpose |
| --- | --- |
| `withTCPListener` | Bind and scope an asynchronous listening socket |
| `withConnectedSocket` | Connect a resolved address with a deadline |
| `withAcceptedSocket` | Accept and scope a nonblocking socket |
| `withTCPSocket` | Borrow a connected socket without taking ownership |
| `withTCPClient` | Scope a connected plaintext HTTP/2 transport |
| `withAcceptedTCP` | Scope an accepted plaintext transport |
| `tcpClientFactory` | Supply a fresh connection to a client pool |
| `tcpAcceptFactory` | Supply an accepted connection to the server |

The shared async-transport socket support shim uses nonblocking recv/send/sendmsg, exact checked slice
offsets, advisory readiness retries, and platform-specific SIGPIPE
suppression. Separate owning readiness descriptors avoid competing read,
write and accept registrations on pollers that track one waiter per
descriptor. These duplicates are closed when their scopes exit. Connection
completion checks SO_ERROR rather than assuming
that writability means success. The existing async-posix library provides
the event loop, descriptor scope, bind and listen. The local poller provides
readiness registration when selected by the application.
TCP advertises two-slice gather support to the HTTP/2 driver. Both wire
buffers remain owned by the writer until all accepted bytes are accounted
for, including partial sendmsg results. TLS continues with one wire buffer.
See [binary framing](binary-framing.md) for the copy boundaries.

DNS resolution is not performed by these adapters. Specify an IPv4 or IPv6
address and the matching domain explicitly when needed.

On successful completion of an owning plaintext transport callback,
`withTCPClient` and `withAcceptedTCP` half-close the write direction
and consume remaining peer bytes until EOF. This avoids an abortive close
when the kernel still holds unread input. The drain has a three-second
deadline and reports `TCPShutdownTimeout` on expiry. The accepting
factory therefore also requires `TimerH` and `TransportError`.
Callbacks must join all I/O children before returning. Failed or canceled
callbacks still close immediately. Borrowed sockets and the raw TCP
socket scopes retain their previous ownership and shutdown semantics.

Plaintext TCP uses HTTP/2 prior knowledge, not HTTP/1.1 Upgrade or h2c
negotiation. Do not send sensitive credentials over plaintext transport.

## TLS

Create a role-indexed TLS context with idris2-openssl, configure trusted
roots and any local certificate, key and chain, then call
`configureHTTP2ALPN` exactly once before the first connection.
The client requires a trusted reference identity (`PeerDNS` or `PeerIP`).
DNS identity controls SNI as well as certificate verification, independently
of the resolved socket address. The adapter verifies the exact negotiated
ALPN bytes are h2 after authentication. It never falls back to plaintext
or HTTP/1.1.

Prefer TLS 1.3 contexts. TLS 1.2 deployments must independently enforce the
HTTP/2-compatible TLS cipher policy. Mutual TLS is supported by configuring
the appropriate OpenSSL context authentication policy.

| API | Purpose |
| --- | --- |
| `configureHTTP2ALPN` | Configure the sole ALPN protocol h2 |
| `TLSDeadlines` | Independent handshake and close deadlines |
| `withTLSClientSocket` | Verify client TLS over a connected socket |
| `withTLSServerSocket` | Accept authenticated TLS over an accepted socket |
| `withTLSClient` | Scope TCP connect followed by TLS |
| `withAcceptedTLS` | Scope accept followed by TLS |
| `tlsClientFactory` | Supply a fresh verified TLS client connection |
| `tlsAcceptFactory` | Supply an accepted TLS connection |

Default TLS handshake and shutdown deadlines are ten and five seconds,
respectively. TCP connect has its own positive caller-supplied deadline.
Handshake timeout includes ALPN verification but not the lifetime of the
application callback. Typed errors distinguish socket errors, OpenSSL
errors, deadlines and ALPN mismatch.

## Ownership and lifecycle

Client factories can be passed directly to `withConnectionPool` or
`withMultiplexedPool`. Configure each pool for exactly one origin, trust
policy and identity. Factories allocate their own sockets and never return
a borrowed descriptor to the caller.

Server accept factories are passed to `tryServeConnection`. Admission
happens before accept, so an outstanding accept occupies a connection
permit, and rejection does not allocate a socket. Keep the listener and
TLS contexts alive until all admitted workers have completed and the server
supervisor has shut down. The admission callback is responsible for
scheduling further accepts. No detached accept loop or unbounded queue is
created by these adapters.

On a normally completed HTTP/2 driver scope, after its I/O fibers have
been joined, TLS attempts the two-way authenticated close alert exchange.
Perform HTTP/2 GOAWAY and flush before returning. Terminal reader
retirement allows the TLS driver to discard an outstanding read only
at final shutdown. It never allows subsequent application I/O. If the
native read must retry an output operation, the driver aborts instead.
The ordinary OpenSSL read cancellation behavior is unchanged.

A typed error, cancellation, close deadline or unsafe native retry state
causes deterministic abort and descriptor cleanup. The existing client
pool's forced worker retirement uses cancellation, rather than promising
a graceful TLS close alert. The server's overall grace deadline includes
transport cleanup and may also require aborting TLS. A successful write
only means acceptance by the socket or TLS driver, not peer delivery.

The socket support and TLS reader retirement are not intended to be used
outside structured driver scopes. Do not retain transport closures,
access buffers after scope exit or reuse sockets concurrently.


## POSIX poller and scheduler selection

The adapter reexports the portable poller from async-transport, implementing
the existing `IO.Async.Loop.Poller.Poller` interface. No fork or patch of idris2-async
is required. Select it explicitly at the application entry point:

```idris
import IO.Async.Loop.Posix
import Network.HTTP2.Transports

main : IO ()
main = transportApp program
```

Here `program` is your `Async Poll [] ()` application. The runner preserves
the upstream worker-count environment variable `IDRIS2_ASYNC_THREADS`
(default two), signal masking and SIGINT cancellation. Applications
configuring their own event loop can pass `transportPoller` as the poller
factory to `IO.Async.Loop.Posix.app` instead. The upstream `simpleApp`
continues to select its own poller, not this one.

Each registration has a unique identity, independent of the descriptor
number. Borrowed read and write waiters can coexist on a single socket.
Interest masks are combined before calling POSIX `poll`, then results
are matched against the original snapshot, never a newer registration.
Error, hangup and invalid-descriptor events wake affected waiters.
Registration and removal use retrying CAS operations. Cancellation
and readiness delivery compete for one atomic claim, so a late
cancellation cannot remove a replacement waiter. Readiness is advisory,
and callers must retry the underlying nonblocking syscall.

For the raw Poller interface, an accepted owning (`autoClose`) registration
is exclusive, closes its descriptor on delivery, cancellation or release,
and reserves the descriptor until its close finishes. Conflicting or
post-release registrations fail without transferring ownership.
Borrowed descriptors are never closed by the poller. Owners must
join all outstanding waits before closing or reusing a borrowed fd.
Release seals the registry and retires unclaimed waiters without running
callbacks on a stopped scheduler. In-flight callbacks finish normally.

The poller is scoped to the shared transport package. It uses a portable POSIX poll
snapshot, not epoll or kqueue, and registry updates scan the waiter list.
It is intended for modest descriptor counts. The upstream scheduler
polls at intervals of up to ten milliseconds, so new registrations
may wait until the next snapshot. The existing TCP socket duplicates
are retained to support other PollH implementations and the current
OpenSSL adapter.

## API migration

The existing import paths and HTTP/2 transport factories remain available.
`TLSDeadlines` and `TransportError` are reexported from the new packages.
Match ALPN rejection as `ALPNMismatch` instead of `HTTP2ALPNMismatch`.
`withTCPSocket` additionally requires `Has TransportError es` to carry shared
transport errors. HTTP/2 buffer range checks continue to return
`HTTP2Error.InvalidBufferRange`.

Native socket tests are now maintained in async-transport. The existing
HTTP/2 integration tests remain in this repository.

## Validation

The integration tests use `transportApp` and honor the worker count
without changing environment variables. Run the test executable with
one, two and four workers to exercise the same transport implementation
under different scheduler configurations:

```sh
cd nghttp2-transport/test
pack cleanbuild
IDRIS2_ASYNC_THREADS=1 pack run
IDRIS2_ASYNC_THREADS=2 pack run
IDRIS2_ASYNC_THREADS=4 pack run
```

Tests cover independent readiness waiters, repeated cancellation,
owned descriptor cleanup and concurrent scheduler registrations in
addition to the TCP/TLS integration cases.
