module Network.HTTP2.Transport

import Data.C.Array
import IO.Async

%default total

||| The fixed plaintext fragment capacity shared with the native binding.
|||
public export
0 WireBuffer : Type
WireBuffer = CArrayS World 16384 Bits8

||| An already connected, exclusive, full-duplex byte transport.
||| readSome fills a prefix and returns its length, or zero for EOF.
||| writeSome accepts a nonempty slice described by offset and length.
||| Return a positive accepted count at most the requested length.
||| Operations must be cancellation-aware and must not retain the buffer.
||| Exactly one read and one write can run at the same time.
||| The caller owns the underlying transport and its outer lifetime.
|||
public export
record Transport (e : Type) (es : List Type) where
  constructor MkTransport
  readSome : WireBuffer -> Async e es Bits64
  writeSome : WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64
