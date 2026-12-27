module System.NGHTTP2.Internal.Resource

import public Data.Linear.Ref1
import System.FFI
import System.NGHTTP2.Error
import System.NGHTTP2.Prim

%default total

||| An opaque native session with shared liveness across all aliases.
||| The owner must serialize operations and must not share the pointer.
|||
export
data Resource : Type where
  MkResource : Ref World (Maybe AnyPtr) -> Resource

||| Allocate a native session and initialize its liveness reference.
|||
export
acquire : Int32 -> F1 World (Either NGHTTP2Error Resource)
acquire role t =
  let p # t := ffi (prim__sessionNew role) t
      null # t := ffi (prim__isNull p) t
   in if null /= 0 then Left AllocationFailed # t
      else let r # t := ref1 (Just p) t in Right (MkResource r) # t

||| Borrow a live pointer for one sequential native operation.
|||
export
withLive : Resource -> (AnyPtr -> F1 World (Either NGHTTP2Error a))
        -> F1 World (Either NGHTTP2Error a)
withLive (MkResource r) f t =
  let v # t := read1 r t
   in case v of
        Nothing => Left ResourceClosed # t
        Just p => f p t

||| Invalidate all aliases before releasing the native session.
|||
export
release : Resource -> F1' World
release (MkResource r) t =
  let v # t := read1 r t
      () # t := write1 r Nothing t
   in case v of
        Nothing => () # t
        Just p => ffi (prim__sessionFree p) t

||| Run a C operation returning a nonnegative count or negative error.
|||
export
number : PrimIO Int32 -> F1 World (Either NGHTTP2Error Int32)
number op t =
  let rc # t := ffi op t in fromStatus rc # t

||| Run a C operation returning a status code.
|||
export
status : PrimIO Int32 -> F1 World (Either NGHTTP2Error ())
status op t =
  let rc # t := number op t in map (const ()) rc # t
