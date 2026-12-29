module System.NGHTTP2.Session

import public Data.Linear.Ref1
import Control.Monad.MCancel
import Data.Linear.ELift1
import Data.C.Array
import Data.Buffer
import Data.ByteString as BS
import System.FFI
import System.NGHTTP2.Error
import System.NGHTTP2.Frame
import System.NGHTTP2.Header
import System.NGHTTP2.Settings
import System.NGHTTP2.Stream
import System.NGHTTP2.Internal.Resource
import System.NGHTTP2.Prim

%default total

||| A role-indexed HTTP/2 session. All aliases share a liveness reference.
||| Only a single owner may perform operations. The handle is not thread safe.
|||
export
data Session : Role -> Type where
  MkSession : Resource -> Session role

||| Translate the local endpoint role to a native flag.
|||
roleFlag : Role -> Int32
roleFlag Client = 0
roleFlag Server = 1

||| Scope a session for sequential operations and typed failures.
||| All aliases are invalidated when the callback returns.
|||
export
withSession : (role : Role)
           -> (Session role -> F1 World (Either NGHTTP2Error a))
           -> F1 World (Either NGHTTP2Error a)
withSession role use t =
  let res # t := acquire (roleFlag role) t
   in case res of
        Left e => Left e # t
        Right r =>
          let v # t := use (MkSession r) t
              () # t := release r t
           in v # t

||| Scope a session in a cancellation-aware effect.
||| Child fibers must finish before leaving the scope, and only one owner
||| may access the session. No operation may overlap resource release.
|||
export
withSessionM : MCancel f => ELift1 World f => Has NGHTTP2Error es
            => (role : Role) -> (Session role -> f es a) -> f es a
withSessionM role use =
  bracket (map MkSession (eliftEither (acquire (roleFlag role))))
    use (\(MkSession r) => lift1 (release r))

||| Lift a synchronous binding operation into a typed effect.
|||
export
nghttp2 : ELift1 World f => Has NGHTTP2Error es
       => F1 World (Either NGHTTP2Error a) -> f es a
nghttp2 = eliftEither

||| Borrow the live native pointer during a synchronous operation.
|||
withPtr : Session role -> (AnyPtr -> F1 World (Either NGHTTP2Error a))
       -> F1 World (Either NGHTTP2Error a)
withPtr (MkSession r) = withLive r

||| Decode a native zero or one readiness indicator.
|||
flagResult : PrimIO Int32 -> F1 World (Either NGHTTP2Error Bool)
flagResult op t =
  let rc # t := number op t in map (/= 0) rc # t

||| Process a nonempty input fragment of at most 16384 bytes.
||| The return count is the exact consumed prefix. Drain events regularly.
||| The caller must keep the input array allocated throughout this call.
|||
export
receive : {n : Nat} -> Session role -> PrimCArray World b n Bits8
       -> Bits64 -> F1 World (Either NGHTTP2Error Bits64)
receive s src len t =
  if n > 4294967295 || len == 0 || len > cast n || len > 16384
    then Left InvalidArgument # t
    else withPtr s (\p, t =>
      let rc # t := number (prim__receive p (unsafeUnwrap src) len) t
       in map cast rc # t) t

||| Copy serialized bytes into a caller-owned output array.
||| A zero count means no bytes are immediately available.
||| Retain and transmit all produced bytes in order before the next call.
|||
export
send : {n : Nat} -> Session role -> PrimCArray World b n Bits8
    -> Bits64 -> F1 World (Either NGHTTP2Error Bits64)
send s dst cap t =
  if n > 4294967295 || cap == 0 || cap > cast n || cap > 16384
    then Left InvalidArgument # t
    else withPtr s (\p, t =>
      let rc # t := number (prim__send p (unsafeUnwrap dst) cap) t
       in map cast rc # t) t

||| Inspect nghttp2 input demand.
|||
export
wantRead : Session role -> F1 World (Either NGHTTP2Error Bool)
wantRead s = withPtr s (\p => flagResult (prim__wantRead p))

||| Inspect nghttp2 output demand, including buffered output.
||| A true value does not guarantee immediate progress under flow control.
|||
export
wantWrite : Session role -> F1 World (Either NGHTTP2Error Bool)
wantWrite s = withPtr s (\p => flagResult (prim__wantWrite p))

||| Inspect the current event without removing it.
||| Byte slices remain owned by the session until discardEvent.
|||
export
peekEvent : Session role -> F1 World (Either NGHTTP2Error (Maybe Event))
peekEvent s = withPtr s $ \p, t =>
  let k # t := ffi (prim__eventKind p) t
   in if k == 0 then Right Nothing # t
      else
        let sid # t := ffi (prim__eventStream p) t
            typ # t := ffi (prim__eventField p 0) t
            flg # t := ffi (prim__eventField p 1) t
            code # t := ffi (prim__eventField p 2) t
            aux # t := ffi (prim__eventField p 3) t
            n # t := ffi (prim__eventField p 4) t
            m # t := ffi (prim__eventField p 5) t
         in Right (Just (MkEvent (eventKind k) sid (frameType typ)
                     flg code aux n m)) # t

||| Translate a payload selector to its native index.
|||
partFlag : EventPart -> Int32
partFlag FirstPart = 0
partFlag SecondPart = 1

||| Copy a complete event byte slice into a caller-owned array.
||| The queue head is unchanged if the capacity is insufficient.
|||
export
copyEvent : {n : Nat} -> Session role -> EventPart
         -> PrimCArray World b n Bits8 -> F1 World (Either NGHTTP2Error Bits64)
copyEvent s part dst t =
  if n > 4294967295 then Left InvalidArgument # t
  else withPtr s (\p, t =>
    let rc # t := number (prim__eventCopy p (partFlag part)
                              (unsafeUnwrap dst) (cast n)) t
     in map cast rc # t) t

||| Copy an event slice directly into independently managed immutable bytes.
||| The native queue head is retained until discardEvent.
||| No native pointer or mutable managed buffer escapes this operation.
|||
export
copyEventBytes : Session role -> EventPart -> F1 World (Either NGHTTP2Error ByteString)
copyEventBytes s part = withPtr s $ \p, t =>
  let k # t := ffi (prim__eventKind p) t
      n # t := ffi (prim__eventField p (4 + partFlag part)) t
   in if k == 0 then Left InvalidState # t
      else if n == 0 then Right BS.empty # t
      else if n > 65536 then Left ResourceLimit # t
      else
        case ffi (toPrim (newBuffer (cast n))) t of
          Nothing # t => Left AllocationFailed # t
          Just buf # t =>
            let rc # t := number (prim__eventCopyBuffer p (partFlag part) buf (cast n)) t
             in case rc of
                  Left err => Left err # t
                  Right actual =>
                    if actual /= cast n then Left InvalidState # t
                    else Right (BS.unsafeByteString (cast n) buf) # t

||| Release the current queue head after copying or discarding its bytes.
||| This does not automatically grant DATA flow-control credit.
|||
export
discardEvent : Session role -> F1 World (Either NGHTTP2Error ())
discardEvent s = withPtr s (\p => status (prim__eventPop p))

||| Stage outbound headers in order with NUL validation before C interop.
|||
stage : AnyPtr -> List Header -> F1 World (Either NGHTTP2Error ())
stage p [] t = Right () # t
stage p (h :: hs) t =
  if any (== '\0') (unpack h.name) || any (== '\0') (unpack h.value)
    then Left InvalidArgument # t
    else
      let rc # t := status (prim__headerAdd p h.name h.value
                                    (if h.sensitive then 1 else 0)) t
       in case rc of
            Left e => Left e # t
            Right () => stage p hs t

||| Stage a header block and always release its temporary native storage.
|||
withHeaders : Session role -> List Header -> (AnyPtr -> PrimIO Int32)
           -> F1 World (Either NGHTTP2Error Int32)
withHeaders s hs submit = withPtr s $ \p, t =>
  let () # t := ffi (prim__headersClear p) t
      rc # t := stage p hs t
   in case rc of
        Left e => let () # t := ffi (prim__headersClear p) t
                   in Left e # t
        Right () => let v # t := number (submit p) t
                        () # t := ffi (prim__headersClear p) t
                     in v # t

||| Translate the initial body mode to the native provider flag.
|||
bodyFlag : BodyMode -> Int32
bodyFlag NoBody = 0
bodyFlag StreamingBody = 1

||| Submit a client request with ordered pseudo-headers followed by fields.
||| The returned stream ID identifies the independently multiplexed request.
|||
export
submitRequest : Session Client -> List Header -> BodyMode
             -> F1 World (Either NGHTTP2Error StreamId)
submitRequest s hs mode t =
  let v # t := withHeaders s hs (\p => prim__request p (bodyFlag mode)) t
   in map MkStreamId v # t

||| Submit the final response header block on an accepted request stream.
||| Use NoBody for a trailers-only gRPC response.
|||
export
submitResponse : Session Server -> StreamId -> List Header -> BodyMode
              -> F1 World (Either NGHTTP2Error ())
submitResponse s sid hs mode t =
  let v # t := withHeaders s hs
          (\p => prim__response p sid.streamId (bodyFlag mode)) t
   in map (const ()) v # t

||| Submit trailing headers after the provider reaches BeforeTrailers EOF.
|||
export
submitTrailers : Session role -> StreamId -> List Header
              -> F1 World (Either NGHTTP2Error ())
submitTrailers s sid hs t =
  let v # t := withHeaders s hs (\p => prim__trailers p sid.streamId) t
   in map (const ()) v # t

||| Translate a DATA termination mode.
|||
endFlag : DataEnd -> Int32
endFlag MoreData = 0
endFlag EndStream = 1
endFlag BeforeTrailers = 2

||| Stage up to 16384 outbound bytes in session-owned memory.
||| BodyBusy means the previous chunk still awaits serialization.
||| Success means accepted for serialization, not delivered to the peer.
|||
export
writeData : {n : Nat} -> Session role -> StreamId
         -> PrimCArray World b n Bits8 -> Bits64 -> DataEnd
         -> F1 World (Either NGHTTP2Error ())
writeData s sid src len end t =
  if n > 4294967295 || len > cast n || len > 16384
    then Left InvalidArgument # t
    else withPtr s (\p => status
      (prim__writeData p sid.streamId (unsafeUnwrap src) len (endFlag end))) t

||| Stage a ByteString or a view of one directly from its managed buffer.
||| The shim copies synchronously into its bounded native provider slot.
||| The managed buffer remains immutable and its address is never retained.
|||
export
writeDataBytes : Session role -> StreamId -> ByteString -> DataEnd
              -> F1 World (Either NGHTTP2Error ())
writeDataBytes s sid (BS n (BV backing offset _)) end t =
  if n > 16384 then Left InvalidArgument # t
  else
    let buf = unsafeGetBuffer backing
        cap # t := ffi (toPrim (rawSize buf)) t
     in if cap < 0 || offset + n > cast cap then Left InvalidArgument # t
        else withPtr s (\p => status
          (prim__writeDataSlice p sid.streamId buf (cast cap) (cast offset)
            (cast n) (endFlag end))) t

||| End a body without staging additional bytes.
||| MoreData is invalid for an empty write.
|||
export
finishBody : Session role -> StreamId -> DataEnd
          -> F1 World (Either NGHTTP2Error ())
finishBody s sid end = withPtr s $ \p =>
  status (prim__writeData p sid.streamId p 0 (endFlag end))

||| Decode the shim's outbound producer state.
|||
decodeOutboundState : Int32 -> Either NGHTTP2Error OutboundState
decodeOutboundState 0 = Right BodyWritable
decodeOutboundState 1 = Right BodyBuffered
decodeOutboundState 2 = Right BodyEnding
decodeOutboundState 3 = Right BodyAwaitingTrailers
decodeOutboundState 4 = Right BodyTrailersWritable
decodeOutboundState 5 = Right BodyEnded
decodeOutboundState _ = Left InvalidState

||| Distinguish backpressure from a completed or reset local body.
||| A stream without a live outbound DATA provider is an error.
|||
export
outboundState : Session role -> StreamId
             -> F1 World (Either NGHTTP2Error OutboundState)
outboundState s sid = withPtr s $ \p,t =>
  let rc # t := number (prim__bodyState p sid.streamId) t
   in (rc >>= decodeOutboundState) # t

||| Check whether a stream can accept another outbound DATA chunk.
|||
export
bodyReady : Session role -> StreamId -> F1 World (Either NGHTTP2Error Bool)
bodyReady s sid = withPtr s (\p => flagResult (prim__bodyReady p sid.streamId))

||| Check whether the stream has emitted EOF without END_STREAM.
|||
export
trailersReady : Session role -> StreamId -> F1 World (Either NGHTTP2Error Bool)
trailersReady s sid = withPtr s
  (\p => flagResult (prim__trailersReady p sid.streamId))

||| Return stream and connection receive-window credit after consumption.
||| Call exactly once for each consumed DATA byte.
||| If the native stream has closed, return connection credit only.
|||
export
consume : Session role -> StreamId -> Bits64
       -> F1 World (Either NGHTTP2Error ())
consume s sid n = withPtr s (\p => status (prim__consume p sid.streamId n))

||| Return only connection-level credit for discarded DATA after closure.
||| Never acknowledge the same byte through both consumption functions.
|||
export
consumeConnection : Session role -> Bits64 -> F1 World (Either NGHTTP2Error ())
consumeConnection s n = withPtr s (\p => status (prim__consumeConnection p n))

||| Submit one SETTINGS entry.
|||
export
submitSetting : Session role -> Setting -> Bits32
             -> F1 World (Either NGHTTP2Error ())
submitSetting s key value = withPtr s
  (\p => status (prim__setting p (settingCode key) value))

||| Cancel or reset a single stream without closing the connection.
|||
export
resetStream : Session role -> StreamId -> StreamError
           -> F1 World (Either NGHTTP2Error ())
resetStream s sid err = withPtr s
  (\p => status (prim__reset p sid.streamId (errorCode err)))

||| Submit a PING using exactly eight caller-owned bytes.
|||
export
submitPing : Session role -> PrimCArray World b 8 Bits8
          -> F1 World (Either NGHTTP2Error ())
submitPing s bytes = withPtr s
  (\p => status (prim__ping p (unsafeUnwrap bytes)))

||| Submit GOAWAY using the last peer stream accepted by the application.
||| A zero last stream ID means no peer stream was accepted.
|||
export
submitGoAway : Session role -> Int32 -> StreamError
           -> F1 World (Either NGHTTP2Error ())
submitGoAway s last err = withPtr s
  (\p => status (prim__goaway p last (errorCode err)))

||| Inspect the last processed peer stream identifier, including zero.
|||
export
lastPeerStream : Session role -> F1 World (Either NGHTTP2Error Int32)
lastPeerStream s = withPtr s (\p => number (prim__lastStream p))
