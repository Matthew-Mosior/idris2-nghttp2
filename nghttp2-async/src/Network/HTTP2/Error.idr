module Network.HTTP2.Error

%default total

||| Errors at the asynchronous transport/session boundary.
||| Native NGHTTP2Error and transport-specific errors remain separate.
|||
public export
data HTTP2Error
  = DriverClosed
  | WorkerStopped
  | PeerEOF
  | InvalidReadCount Bits64
  | InvalidWriteCount Bits64 Bits64
  | InvalidReceiveCount Bits64 Bits64
  | BufferAllocationFailed
  | InvalidBufferRange
  | EventCopyMismatch
  | FlushInProgress

||| Render driver errors without exposing payload contents.
|||
export
Show HTTP2Error where
  show DriverClosed = "HTTP/2 driver is closed"
  show WorkerStopped = "HTTP/2 worker stopped unexpectedly"
  show PeerEOF = "HTTP/2 transport reached EOF"
  show (InvalidReadCount n) = "Invalid transport read count: " ++ show n
  show (InvalidWriteCount n k) =
    "Invalid transport write count: " ++ show n ++ " of " ++ show k
  show (InvalidReceiveCount n k) =
    "Invalid nghttp2 receive count: " ++ show n ++ " of " ++ show k
  show BufferAllocationFailed = "HTTP/2 buffer allocation failed"
  show InvalidBufferRange = "Invalid HTTP/2 buffer range"
  show EventCopyMismatch = "HTTP/2 event payload length mismatch"
  show FlushInProgress = "HTTP/2 flush already pending"
