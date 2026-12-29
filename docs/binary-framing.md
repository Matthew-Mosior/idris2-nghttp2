# Binary framing and gathered streaming

`Network.HTTP2.Framing` supplies an application-level binary message envelope
that is independent of HTTP/2 frame boundaries. It uses the gRPC-compatible
five-byte layout: one compression flag (0 or 1), a four-byte unsigned
big-endian payload length, then exactly that many payload bytes. It does not
implement Protobuf, compression, gRPC metadata, status or RPC semantics.

## Incremental decoding

Create one decoder per inbound message stream using
`newMessageDecoder maxPayloadBytes`. The default permits at most 65536
nonempty payload slices per message. Use
`newMessageDecoderWithLimits maxPayloadBytes maxSlices` to specify both limits.
An oversized advertised length is rejected before retaining body bytes.
Excessive fragmentation is rejected before retaining another slice. Empty
messages are valid and do not consume a slice allowance.

Pass each managed DATA event's `firstBytes` into `decodeMessage`, keeping its
returned decoder for the next call:

- `NeedInput next` consumes the entire input.
- `MessageReady message next remainder` emits one complete message. Process
  it, then pass the remainder back to the new decoder before reading more DATA.
  Multiple messages may share one DATA event.
- `Left error` means the stream's framing is invalid. Discard the old decoder
  and abort that stream, rather than retrying it or closing unrelated streams.

At the actual end of the HTTP/2 body, call `finishDecoder` after processing all
remainders. A partial header or body is reported as truncation. A stream reset
is a separate HTTP/2 failure, not a successful end of the message sequence.

The decoder retains only the partial header's numeric fields or body views in
reverse arrival order. No byte lists are allocated and the payload is not
repeatedly concatenated. `messageChunks` preserves the ordered views,
`messageSize` gives the cached length, and `messageBytes` performs a single
`BS.fastConcat` per call if a consumer needs contiguous bytes. A single body
slice is already contiguous and is returned unchanged. The limits bound
logical payload bytes and the number of retained views, not physical backing
buffer sizes when callers supply views of much larger buffers.

Managed stream event leases still settle DATA credit in their finalizers.
Consume or retain independently owned ByteString views during the callback,
then exit the lease so flow control can advance. Do not wait for a future
event while holding a lease. The caller owns the decoder and any emitted
messages and must bound its downstream queue and concurrent stream count
separately. On cancellation drop partial state and use the existing managed
stream cancellation/reset APIs.

## Outbound streaming

Construct a message from an ordered list of immutable chunks using
`binaryMessage compressedFlag chunks`. `encodeMessage maxPayloadBytes` returns
an ordered list beginning with the five-byte header followed by the original
nonempty payload views. It rejects a payload above the configured limit or the
32-bit wire length limit.

For a connection use `writeDataChunksAsync connection stream chunks end`,
for a pooled stream use `writePooledDataChunks stream chunks end`, and for a
server stream use `writeServerDataChunks stream chunks end`. Each operation
splits larger chunks into views of at most 16384 bytes and awaits native
provider capacity for each view. Only the final nonempty fragment receives the
requested END_STREAM or BeforeTrailers marker. All-empty MoreData is a no-op,
while an all-empty terminal write finishes the body.

One writer must own the stream for the full multi-fragment operation. As with
individual scheduled writes, success means native acceptance, not peer
delivery. Cancellation or failure may leave a prefix admitted. Do not replay
the message on the same stream, reset the interrupted stream instead.
Different streams remain independently schedulable. Use the existing flush
and trailer APIs when appropriate.

## Transport gathering

TCP advertises optional two-slice gather support via `MkGatherTransport`.
The owner may produce two consecutive serialized wire fragments into distinct
16384-byte buffers and publish them together. The writer uses a nonblocking
POSIX `sendmsg` with two iovecs, retries readiness on EAGAIN, and handles
partial progress within or across slices. The owner cannot reuse either
buffer until the writer acknowledges both. This adds at most one fixed
16 KiB buffer per gather-capable connection. No native pointer is retained
across the FFI call.

The native serializer copies a complete available prefix directly into the
writer buffer. Only a suffix that exceeds that buffer is copied into temporary
native storage, avoiding the old intermediate allocation for ordinary frames.

TLS and custom `MkTransport` transports continue to use the single-buffer path.
TLS encryption and nghttp2 serialization still require their existing copies.
Gathering avoids a concatenation or a second syscall when two wire fragments
are already available, it is not an end-to-end zero-copy send. No batching
delay is introduced to wait for a second fragment.

Existing positional `MkTransport read write` construction and readSome/writeSome
projection syntax remain supported. Transport is now a sum type instead of a
record, so record updates and exhaustive matches of only MkTransport must be
adapted to include the gather-capable variant.

## Validation

The async suite includes envelopes split at each byte boundary, repeated
one-byte input, malformed and truncated messages, byte and slice limits,
a 33001-byte payload across multiple DATA frames, and a simulated
short-writing gather transport. Existing cancellation and trailer tests
exercise chunked writes through pooled and server streams.
The native tests exercise gather slice bounds, ordering, socket closure
and SIGPIPE suppression. The serializer tests exercise output fragmentation
and repeated session cleanup.
