# Transport validation

The normal nghttp2-transport test executable exercises actual loopback TCP
and TLS sockets using the package-local POSIX poller. Tests use ephemeral
ports on 127.0.0.1 and the existing offline TLS identity.

## Prerequisites

Use the normal repository dependencies, including OpenSSL 3.5 or newer and
idris2-openssl with terminal asynchronous read retirement. External TLS
interop additionally requires the accompanying terminal shutdown-drain fix
in idris2-openssl. This fix consumes and scrubs late authenticated records
after sending close_notify and still verifies the peer close alert.
Neither nghttp2-async nor idris2-async requires changes for these tests.

Until the shutdown-drain fix is published in the selected Pack collection,
point the root pack.toml at the patched sibling checkout:

```toml
[custom.all.openssl]
type = "local"
path = "../idris2-openssl"
ipkg = "openssl.ipkg"
```

Install the updated OpenSSL dependency before rebuilding the transport test
executable so its postbuild hook copies the updated native shim.

The optional external interop test uses Node.js (20 or newer recommended)
with the built-in HTTP/2 and TLS modules. It does not require npm packages.
The PEM fixtures are exact copies of the public test-only certificate and
key material in test/src/Fixtures.idr. Never deploy this identity.

## Correctness checks

From the repository root:

```sh
make test-nghttp2-transport
make test-transport-matrix
make test-transport-matrix TRANSPORT_WORKERS="2 4"
```

The default suite opens eight concurrent stream leases on a single
physical connection. Each stream has a distinct byte pattern and sends
20 fragments of 4096 bytes, totaling 81920 bytes per direction per stream.
A barrier ensures simultaneous stream ownership before writing. The server
responds before request completion and echoes DATA while the client
concurrently sends and receives. This crosses both initial HTTP/2 flow
control windows. The test checks every byte, exact length, status, trailers
and native stream closure rather than simply counting successful calls.

A second scenario abandons one live stream while a sibling retains its
lease, then verifies that the surviving stream can complete and the pool
has opened exactly one physical connection. Repeated peer disconnects must
terminate the driver with a typed EOF or socket error. The suite counts
open descriptors through /dev/fd before and after these cycles and the
multiplexed transport scopes. This is a process-level descriptor leak
check, not a general native/managed heap leak detector.

The matrix propagates failures including nonzero executable exit codes.
Individual stress cases have a 60-second asynchronous deadline, but
cleanup still must join its children. Use a supervising process with a
wall-clock deadline for unattended CI.

## External interoperability

```sh
make test-transport-interop
```

This starts a Node HTTP/2 client against an Idris server, and an Idris
client against a Node HTTP/2 server, over both plaintext prior knowledge
and TLS 1.3 with h2 ALPN. Each direction verifies four concurrent requests
of 81920 bytes each with echoed payload and response trailers. The TLS
client validates the fixture CA and the DNS identity tls.example.test.
For the Node client, the harness explicitly initiates TLS close_notify
on its retained TLS socket on GOAWAY rather than letting the HTTP/2
session destroy that socket. Genuine TLS truncation is not accepted.

The Node harness enforces a wall-clock deadline per scenario and kills its
owned child process on failure. Node uses a different client/server API
but also uses nghttp2 internally. These tests do not replace cross-stack
protocol conformance testing with an independently implemented HTTP/2 engine.

## Benchmark

```sh
make benchmark-transport
IDRIS2_ASYNC_THREADS=4 make benchmark-transport
```

Each run transfers 8 streams x 64 fragments x 4096 bytes in each direction
(4194304 aggregate application payload bytes) separately over TCP and TLS.
The benchmark prints wall-clock nanoseconds, aggregate application bytes
per second and nearest-rank p50/p95 stream completion latency. Stream time
includes pool admission and first-connection establishment. The timed
batch excludes subsequent cancellation and teardown checks. Use repeated
runs on an idle machine with fixed worker count for comparisons.

This is a baseline for the current list-backed DATA representation and
portable poller, not a production throughput guarantee. There are no
performance pass/fail thresholds. The matrix and benchmark currently
target modest, bounded local workloads. High connection counts, long
soak tests, heap profiling and independent HTTP/2 conformance tests remain
follow-up work.

## Current high-worker findings

On Linux with the Chez backend, the four- and eight-worker configurations
can complete every application assertion but intermittently exit with a
segmentation fault. An eight-worker run also observed ECONNRESET in the
ordinary TCP round trip. Treat these as real failures even if a PASS line
was printed. The underlying cause has not been isolated. Repeated worker
matrix runs are a prerequisite for declaring the transport stable at those
worker counts. The harness does not suppress either failure.
