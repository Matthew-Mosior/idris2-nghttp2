module Network.HTTP2.Command

import public System.NGHTTP2.Error
import public System.NGHTTP2.Header
import public System.NGHTTP2.Settings
import public System.NGHTTP2.Stream
import System.NGHTTP2.Session
import Data.C.Array
import Data.ByteString as BS
import Data.Vect
import Data.Linear.Ref1
import Network.HTTP2.Error
import Network.HTTP2.Internal.Buffer

%default covering

||| A typed operation executed only by the native session owner.
||| Request and response submission are indexed by endpoint role.
||| Outbound DATA is copied from immutable memory when executed.
|||
public export
data Command : Role -> Type -> Type where
  OpenRequest : List Header -> BodyMode -> Command Client StreamId
  OpenRequestWithinCapacity : List Header -> BodyMode -> Command Client StreamId
  Respond : StreamId -> List Header -> BodyMode -> Command Server ()
  Trailers : StreamId -> List Header -> Command role ()
  WriteData : StreamId -> List Bits8 -> DataEnd -> Command role ()
  WriteDataBytes : StreamId -> ByteString -> DataEnd -> Command role ()
  FinishBody : StreamId -> DataEnd -> Command role ()
  BodyReady : StreamId -> Command role Bool
  TrailersReady : StreamId -> Command role Bool
  Consume : StreamId -> Bits64 -> Command role ()
  ConsumeConnection : Bits64 -> Command role ()
  SettingUpdate : Setting -> Bits32 -> Command role ()
  Reset : StreamId -> StreamError -> Command role ()
  GoAway : Int32 -> StreamError -> Command role ()
  LastPeerStream : Command role Int32
  Ping : Vect 8 Bits8 -> Command role ()

||| Bound header entries before retaining them in a mailbox.
|||
headerBudget : List Header -> Bool
headerBudget hs = length hs <= 128 &&
  sum (map (\h => length (unpack h.name) + length (unpack h.value)) hs)
    <= 65536

||| Check admission limits before retaining a command in a mailbox.
||| Native header validation counts UTF-8 bytes, not characters.
|||
export
admissible : Command role a -> Bool
admissible (OpenRequest hs _) = headerBudget hs
admissible (OpenRequestWithinCapacity hs _) = headerBudget hs
admissible (Respond _ hs _) = headerBudget hs
admissible (Trailers _ hs) = headerBudget hs
admissible (WriteData _ bytes _) = Prelude.List.length bytes <= 16384
admissible (WriteDataBytes _ bytes _) = BS.length bytes <= 16384
admissible _ = True

||| Execute a typed command on a live session with private scratch storage.
||| Neither the session nor scratch array is returned to the caller.
|||
export
execute : Session role -> CArrayS World 16384 Bits8 -> Command role a
       -> F1 World (Either NGHTTP2Error a)
execute s buf (OpenRequest hs mode) = submitRequest s hs mode
execute s buf (OpenRequestWithinCapacity hs mode) = submitRequest s hs mode
execute s buf (Respond sid hs mode) = submitResponse s sid hs mode
execute s buf (Trailers sid hs) = submitTrailers s sid hs
execute s buf (WriteData sid bytes end) = \t =>
  if Prelude.List.length bytes > 16384 then Left InvalidArgument # t
  else writeDataBytes s sid (BS.pack bytes) end t
execute s buf (WriteDataBytes sid bytes end) = writeDataBytes s sid bytes end
execute s buf (FinishBody sid end) = finishBody s sid end
execute s buf (BodyReady sid) = bodyReady s sid
execute s buf (TrailersReady sid) = trailersReady s sid
execute s buf (Consume sid n) = consume s sid n
execute s buf (ConsumeConnection n) = consumeConnection s n
execute s buf (SettingUpdate key n) = submitSetting s key n
execute s buf (Reset sid err) = resetStream s sid err
execute s buf (GoAway last err) = submitGoAway s last err
execute s buf LastPeerStream = lastPeerStream s
execute s buf (Ping bytes) = \t =>
  let copied # t := writeSlice buf 0 (toList bytes) t
   in case copied of
        Left _ => Left InvalidArgument # t
        Right () =>
          -- The scratch array is larger than the exact PING argument.
          -- Use a separately validated eight-byte view to submit it.
          submitPing s (the (CArrayS World 8 Bits8)
                            (unsafeWrap (unsafeUnwrap buf))) t
