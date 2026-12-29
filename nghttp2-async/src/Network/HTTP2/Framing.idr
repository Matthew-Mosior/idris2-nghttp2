module Network.HTTP2.Framing

import Data.ByteString as BS

%default total

||| A binary message envelope error, independent of the HTTP/2 connection.
|||
public export
data FramingError
  = InvalidCompressionFlag Bits8
  | MessageTooLarge Nat Nat
  | TooManyMessageSlices Nat
  | TruncatedMessageHeader Nat
  | TruncatedMessageBody Nat

||| Describe framing failures without displaying message contents.
|||
export
Show FramingError where
  show (InvalidCompressionFlag n) = "Invalid compression flag: " ++ show n
  show (MessageTooLarge n limit) = "Message length " ++ show n ++ " exceeds " ++ show limit
  show (TooManyMessageSlices limit) = "Message exceeds slice limit " ++ show limit
  show (TruncatedMessageHeader n) = "Incomplete message header, received " ++ show n ++ " bytes"
  show (TruncatedMessageBody n) = "Incomplete message body, missing " ++ show n ++ " bytes"

||| One complete length-prefixed message, retaining immutable payload slices.
||| The compression flag describes the payload, no compression is performed.
|||
export
record BinaryMessage where
  constructor MkBinaryMessage
  compressed : Bool
  size : Nat
  chunks : List ByteString

||| Inspect the compression flag.
|||
export
messageCompressed : BinaryMessage -> Bool
messageCompressed = compressed

||| Inspect the payload length without traversing its chunks.
|||
export
messageSize : BinaryMessage -> Nat
messageSize = size

||| Inspect the ordered payload views without copying their bytes.
|||
export
messageChunks : BinaryMessage -> List ByteString
messageChunks = chunks

||| Materialize contiguous bytes at most once per call.
||| A single contiguous payload is returned unchanged.
|||
export
messageBytes : BinaryMessage -> ByteString
messageBytes = BS.fastConcat . chunks

||| Construct a message from existing immutable chunks, discarding empty views.
|||
export
binaryMessage : Bool -> List ByteString -> BinaryMessage
binaryMessage flag parts =
  MkBinaryMessage flag (sum (map BS.length parts)) (filter (not . BS.null) parts)

||| Encode the gRPC-compatible five-byte envelope, without joining the body.
||| Enforce both the caller's limit and the unsigned 32-bit wire length.
|||
export
encodeMessage : Nat -> BinaryMessage -> Either FramingError (List ByteString)
encodeMessage limit msg =
  let bound = min limit 4294967295
      n = size msg
   in if n > bound
        then Left (MessageTooLarge n bound)
        else Right (BS.pack [if compressed msg then 1 else 0,
                            cast (n `div` 16777216), cast (n `div` 65536),
                            cast (n `div` 256), cast n] :: chunks msg)

||| A partial envelope, with at most four header bytes or bounded body slices.
||| Only nonempty slices are accumulated, in reverse arrival order.
|||
data Partial
  = Header Nat Nat Bool
  | Body Bool Nat Nat Nat (List ByteString)

||| An opaque incremental decoder with per-message payload and slice limits.
|||
export
record MessageDecoder where
  constructor MkDecoder
  limit : Nat
  sliceLimit : Nat
  decoderState : Partial

||| Start a decoder with independently bounded payload bytes and retained slices.
||| A zero slice limit permits empty messages only.
|||
export
newMessageDecoderWithLimits : Nat -> Nat -> MessageDecoder
newMessageDecoderWithLimits bound slices =
  MkDecoder (min bound 4294967295) slices (Header 0 0 False)

||| Start decoding five-byte envelopes with at most 65536 retained body views.
|||
export
newMessageDecoder : Nat -> MessageDecoder
newMessageDecoder bound = newMessageDecoderWithLimits bound 65536

||| Decode at most one message per step, returning the unconsumed input view.
||| NeedInput consumes the entire supplied slice.
|||
public export
data DecodeStep
  = NeedInput MessageDecoder
  | MessageReady BinaryMessage MessageDecoder ByteString

||| Read a body directly into a list of shared immutable views.
|||
bodyStep : Nat -> Nat -> Bool -> Nat -> Nat -> Nat -> List ByteString
        -> ByteString -> Either FramingError DecodeStep
bodyStep bound slices flag size remaining count rev input =
  let n = min remaining (BS.length input)
      next = if n == 0 then rev else BS.take n input :: rev
      used = if n == 0 then count else S count
   in if used > slices
        then Left (TooManyMessageSlices slices)
        else if n == remaining
          then Right (MessageReady (MkBinaryMessage flag size (reverse next))
                                  (newMessageDecoderWithLimits bound slices) (BS.drop n input))
          else Right (NeedInput (MkDecoder bound slices (Body flag size (minus remaining n) used next)))

||| Parse at most five header bytes using bounded structural recursion.
||| Reject the advertised length before retaining any body slices.
|||
headerStep : Nat -> Nat -> Nat -> Nat -> Nat -> Bool -> ByteString -> Either FramingError DecodeStep
headerStep Z bound slices count value flag input =
  if value > bound
    then Left (MessageTooLarge value bound)
    else bodyStep bound slices flag value value 0 [] input
headerStep (S fuel) bound slices count value flag input =
  case BS.index 0 input of
    Nothing => Right (NeedInput (MkDecoder bound slices (Header count value flag)))
    Just byte =>
      if count == 0
        then case byte of
          0 => headerStep fuel bound slices 1 0 False (BS.drop 1 input)
          1 => headerStep fuel bound slices 1 0 True (BS.drop 1 input)
          _ => Left (InvalidCompressionFlag byte)
        else headerStep fuel bound slices (S count) (value * 256 + cast byte) flag (BS.drop 1 input)

||| Consume arbitrary DATA boundaries, emitting one message at a time.
||| After a framing error discard this decoder and abort the affected stream.
|||
export
decodeMessage : MessageDecoder -> ByteString -> Either FramingError DecodeStep
decodeMessage (MkDecoder bound slices (Header count value flag)) input =
  headerStep (minus 5 count) bound slices count value flag input
decodeMessage (MkDecoder bound slices (Body flag size remaining count rev)) input =
  bodyStep bound slices flag size remaining count rev input

||| Validate the body end after all DATA and all returned remainders are consumed.
|||
export
finishDecoder : MessageDecoder -> Either FramingError ()
finishDecoder (MkDecoder _ _ (Header 0 _ _)) = Right ()
finishDecoder (MkDecoder _ _ (Header count _ _)) = Left (TruncatedMessageHeader count)
finishDecoder (MkDecoder _ _ (Body _ _ remaining _ _)) = Left (TruncatedMessageBody remaining)
