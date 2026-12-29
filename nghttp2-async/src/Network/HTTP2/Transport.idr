module Network.HTTP2.Transport

import Data.C.Array
import IO.Async

%default total

||| The fixed plaintext fragment capacity shared with the native binding.
|||
public export
0 WireBuffer : Type
WireBuffer = CArrayS World 16384 Bits8

||| Accept prefixes of two nonempty slices as one ordered byte sequence.
||| Return a positive count at most the sum of the lengths.
||| Neither buffer may be retained beyond the asynchronous operation.
|||
public export
0 GatherWriter : Type -> List Type -> Type
GatherWriter e es = WireBuffer -> Bits64 -> Bits64 ->
                    WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64

||| An already connected, exclusive, full-duplex byte transport.
||| readSome fills a prefix and returns its length, or zero for EOF.
||| writeSome accepts a nonempty slice described by offset and length.
||| Return a positive accepted count at most the requested length.
||| Operations must be cancellation-aware and must not retain the buffer.
||| Exactly one read and one write can run at the same time.
||| The caller owns the underlying transport and its outer lifetime.
||| MkGatherTransport additionally supports ordered two-slice writes.
|||
public export
data Transport : Type -> List Type -> Type where
  MkTransport : (WireBuffer -> Async e es Bits64) ->
                (WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64) -> Transport e es
  MkGatherTransport : (WireBuffer -> Async e es Bits64) ->
                      (WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64) ->
                      GatherWriter e es -> Transport e es

||| Read a bounded fragment from either transport representation.
|||
public export
readSome : Transport e es -> WireBuffer -> Async e es Bits64
readSome (MkTransport read _) = read
readSome (MkGatherTransport read _ _) = read

||| Read using projection syntax.
|||
public export
(.readSome) : Transport e es -> WireBuffer -> Async e es Bits64
(.readSome) = readSome

||| Write one bounded fragment to either transport representation.
|||
public export
writeSome : Transport e es -> WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64
writeSome (MkTransport _ write) = write
writeSome (MkGatherTransport _ write _) = write

||| Write using projection syntax.
|||
public export
(.writeSome) : Transport e es -> WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64
(.writeSome) = writeSome

||| Discover optional native gather support.
|||
public export
gatherWriter : Transport e es -> Maybe (GatherWriter e es)
gatherWriter (MkTransport _ _) = Nothing
gatherWriter (MkGatherTransport _ _ gather) = Just gather
