module PublicAPI

import Data.ByteString as BS
import IO.Async
import Network.HTTP2
import System.NGHTTP2.Error

%default covering

||| Typecheck application-facing framing using only the umbrella module.
|||
export
encodePayload : Nat -> ByteString -> Either FramingError (List ByteString)
encodePayload limit bytes = encodeMessage limit (binaryMessage False [bytes])

||| Typecheck incremental framing without any internal imports.
|||
export
decodePayload : MessageDecoder -> ByteString -> Either FramingError DecodeStep
decodePayload = decodeMessage

||| Typecheck gathered writes at the connection boundary.
|||
export
connectionWrite : Has HTTP2Error es => Has NGHTTP2Error es
               => Connection role e es -> StreamId -> List ByteString -> DataEnd
               -> Async e es ()
connectionWrite = writeDataChunksAsync

||| Typecheck gathered writes at the multiplexed client boundary.
|||
export
pooledWrite : Has HTTP2Error es => Has NGHTTP2Error es
           => PooledStream e es -> List ByteString -> DataEnd -> Async e es ()
pooledWrite = writePooledDataChunks

||| Typecheck gathered writes at the server request boundary.
|||
export
serverWrite : Has HTTP2Error es => Has NGHTTP2Error es
           => ServerStream e es -> List ByteString -> DataEnd -> Async e es ()
serverWrite = writeServerDataChunks

||| Typecheck existing custom transport construction and projections.
|||
export
customTransport : (WireBuffer -> Async e es Bits64) ->
                 (WireBuffer -> Bits64 -> Bits64 -> Async e es Bits64) -> Transport e es
customTransport = MkTransport
