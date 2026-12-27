module System.NGHTTP2.Error

import System.NGHTTP2.Prim

%default total

||| Binding errors and negative nghttp2 library error codes.
||| HTTP/2 wire error codes are separate from these errors.
|||
public export
data NGHTTP2Error
  = InvalidArgument
  | ResourceLimit
  | BodyBusy
  | InvalidState
  | SessionFailed
  | AllocationFailed
  | ResourceClosed
  | NativeError Int32

||| Render a binding error without performing native I/O.
|||
export
Show NGHTTP2Error where
  show InvalidArgument = "Invalid nghttp2 argument"
  show ResourceLimit = "nghttp2 resource limit exceeded"
  show BodyBusy = "nghttp2 outbound body buffer is busy"
  show InvalidState = "Invalid nghttp2 stream or session state"
  show SessionFailed = "nghttp2 session is unusable"
  show AllocationFailed = "nghttp2 allocation failed"
  show ResourceClosed = "nghttp2 resource is closed"
  show (NativeError n) = "nghttp2 native error " ++ show n

||| Convert a signed shim return value to a typed result.
|||
export
fromStatus : Int32 -> Either NGHTTP2Error Int32
fromStatus n =
  if n >= 0 then Right n else Left (decode n)
  where
    ||| Decode shim-specific negative return values.
    |||
    decode : Int32 -> NGHTTP2Error
    decode k =
      if k == -10001 then InvalidArgument
      else if k == -10002 then ResourceLimit
      else if k == -10003 then BodyBusy
      else if k == -10004 then InvalidState
      else if k == -10005 then SessionFailed
      else NativeError k

||| Retrieve the descriptive native error string where available.
|||
export
describe : NGHTTP2Error -> IO String
describe (NativeError n) = primIO (prim__errorName n)
describe e = pure (show e)
