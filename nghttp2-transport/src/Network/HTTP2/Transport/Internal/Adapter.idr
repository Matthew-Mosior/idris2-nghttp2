module Network.HTTP2.Transport.Internal.Adapter

import Data.C.Array
import IO.Async
import Network.HTTP2.Error
import Network.HTTP2.Transport
import Network.Transport.Stream

%default covering

||| Protect the HTTP/2 driver contract before forwarding an exact slice.
|||
validRange : Bits64 -> Bits64 -> Bool
validRange off len = off < 16384 && len > 0 && len <= 16384 - off

||| Adapt a generic byte transport to the fixed HTTP/2 wire buffer.
||| Keep buffer-range failures in the existing HTTP2Error channel.
|||
export
adaptTransport : Has HTTP2Error es => ByteTransport 16384 e es -> Transport e es
adaptTransport stream =
  let read : WireBuffer -> Async e es Bits64
      read = stream.receiveSome
      write : WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64
      write = \buf, off, len =>
        if validRange off len then stream.sendSome buf off len
        else throw InvalidBufferRange
   in case stream.sendGather of
        Nothing => MkTransport read write
        Just gather => MkGatherTransport read write
          (\a, ao, an, b, bo, bn =>
            if validRange ao an && validRange bo bn
              then gather a ao an b bo bn
              else throw InvalidBufferRange)
