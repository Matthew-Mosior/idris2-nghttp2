module FramingFuzz

import Data.ByteString as BS
import Data.List
import Network.HTTP2.Framing

%default covering

||| Use a fixed-width deterministic generator independent of IO and scheduling.
|||
advance : Bits32 -> Bits32
advance n = n * 1664525 + 1013904223

||| Generate a bounded list of binary bytes, including zero and high-bit bytes.
|||
randomBytes : Nat -> Bits32 -> List Bits8
randomBytes Z _ = []
randomBytes (S n) seed = cast (seed `div` 16777216) :: randomBytes n (advance seed)

||| A test-only representation of decoded messages with no shared slices.
|||
0 Decoded : Type
Decoded = List (Bool, List Bits8)

||| Classify errors without relying on diagnostic string formatting.
|||
errorTag : FramingError -> Nat
errorTag (InvalidCompressionFlag _) = 1
errorTag (MessageTooLarge _ _) = 2
errorTag (TooManyMessageSlices _) = 3
errorTag (TruncatedMessageHeader _) = 4
errorTag (TruncatedMessageBody _) = 5

||| Take at most the requested number of bytes from a test list.
|||
takeBytes : Nat -> List Bits8 -> List Bits8
takeBytes Z _ = []
takeBytes _ [] = []
takeBytes (S n) (x :: xs) = x :: takeBytes n xs

||| Drop at most the requested number of bytes from a test list.
|||
dropBytes : Nat -> List Bits8 -> List Bits8
dropBytes Z xs = xs
dropBytes _ [] = []
dropBytes (S n) (_ :: xs) = dropBytes n xs

||| Independent list-based oracle for complete input, with a 64-byte limit.
|||
oracle : List Bits8 -> Either Nat Decoded
oracle [] = Right []
oracle (flag :: a :: b :: c :: d :: rest) =
  if flag > 1 then Left 1
  else
    let n : Nat = cast a * 16777216 + cast b * 65536 + cast c * 256 + cast d
     in if n > 64 then Left 2
        else if n > Prelude.List.length rest then Left 5
        else case oracle (dropBytes n rest) of
          Left err => Left err
          Right more => Right ((flag == 1, takeBytes n rest) :: more)
oracle (flag :: _) = if flag > 1 then Left 1 else Left 4

||| Decode the current slice and every returned remainder.
|||
consume : MessageDecoder -> ByteString -> Decoded -> Either Nat (MessageDecoder, Decoded)
consume decoder input acc =
  case decodeMessage decoder input of
    Left err => Left (errorTag err)
    Right (NeedInput next) => Right (next, acc)
    Right (MessageReady msg next rest) =>
      let bytes = BS.unpack (messageBytes msg)
       in if Prelude.List.length bytes /= messageSize msg
            then Left 6
            else consume next rest ((messageCompressed msg, bytes) :: acc)

||| Fragment input differently for each case and validate end-of-input.
|||
fragmented : Nat -> Bits32 -> MessageDecoder -> ByteString -> Decoded -> Either Nat Decoded
fragmented Z _ _ _ _ = Left 6
fragmented (S fuel) seed decoder input acc =
  let n : Nat = 1 + cast (seed `mod` 17)
   in case consume decoder (BS.take n input) acc of
        Left err => Left err
        Right (next, messages) =>
          if BS.length input <= n
            then case finishDecoder next of
              Left err => Left (errorTag err)
              Right () => Right (reverse messages)
            else fragmented fuel (advance seed) next (BS.drop n input) messages

||| Generate valid, malformed, truncated and coalesced envelopes.
|||
fixture : Nat -> Bits32 -> List Bits8
fixture i seed =
  let n : Nat = cast (seed `mod` 65)
      body = randomBytes n (advance seed)
      valid = [cast (seed `mod` 2),0,0,0,cast n] ++ body
   in case i `mod` 8 of
        0 => valid
        1 => valid ++ [0,0,0,0,0] ++ valid
        2 => takeBytes (cast (seed `mod` 5)) valid
        3 => [0,0,0,0,65]
        4 => [2,0,0,0,0] ++ body
        5 => [1,255,255,255,255] ++ body
        6 => [0,0,0,0,cast (S n)] ++ body
        _ => randomBytes (cast (seed `mod` 128)) seed

||| Compare fragmented managed decoding against a complete independent oracle.
|||
export
framingFuzz : Nat -> Bits32 -> Maybe Nat
framingFuzz Z _ = Nothing
framingFuzz (S i) seed =
  let bytes = fixture i seed
      result = fragmented (S (Prelude.List.length bytes)) (advance seed)
                 (newMessageDecoderWithLimits 64 256) (BS.pack bytes) []
   in if result == oracle bytes then framingFuzz i (advance seed) else Just i
