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
  | OutboundWriteInProgress Int32
  | OutboundQueueFull
  | DispatcherClosed
  | DispatchCapacityExceeded
  | StreamQueueFull Int32
  | UnknownDispatchedStream Int32
  | StreamNotDrained Int32
  | StreamHandlerActive Int32
  | ManagedStreamCanceled Int32
  | ConnectionDraining
  | ConnectionNotDraining
  | ConnectionPoolClosed
  | ConnectionPoolFailure String
  | StreamCapacityUnavailable
  | PooledConnectionBusy
  | PingInProgress
  | PingSequenceExhausted
  | ReservedPingPayload
  | PingTimeout
  | InvalidServerConfig
  | ServerDrainTimeout
  | ExcessivePeerPings
  | InvalidKeepaliveConfig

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
  show (OutboundWriteInProgress sid) = "HTTP/2 outbound operation already pending: " ++ show sid
  show OutboundQueueFull = "HTTP/2 outbound operation queue full"
  show DispatcherClosed = "HTTP/2 stream dispatcher is closed"
  show DispatchCapacityExceeded = "HTTP/2 stream capacity exceeded"
  show (StreamQueueFull sid) = "HTTP/2 stream queue full: " ++ show sid
  show (UnknownDispatchedStream sid) = "Unknown HTTP/2 stream: " ++ show sid
  show (StreamNotDrained sid) = "HTTP/2 stream not drained: " ++ show sid
  show (StreamHandlerActive sid) = "HTTP/2 stream handler active: " ++ show sid
  show (ManagedStreamCanceled sid) = "HTTP/2 stream canceled: " ++ show sid
  show ConnectionDraining = "HTTP/2 connection is draining"
  show ConnectionNotDraining = "HTTP/2 connection has not begun draining"
  show ConnectionPoolClosed = "HTTP/2 connection pool is closed"
  show (ConnectionPoolFailure stage) = "HTTP/2 pool failure: " ++ stage
  show StreamCapacityUnavailable = "HTTP/2 peer stream capacity unavailable"
  show PooledConnectionBusy = "HTTP/2 pooled connection retains streams"
  show PingInProgress = "HTTP/2 health probe already pending"
  show PingSequenceExhausted = "HTTP/2 health probe sequence exhausted"
  show ReservedPingPayload = "HTTP/2 PING payload reserved for health probes"
  show PingTimeout = "HTTP/2 PING acknowledgement timed out"
  show InvalidServerConfig = "Invalid HTTP/2 server configuration"
  show ServerDrainTimeout = "HTTP/2 server graceful drain timed out"
  show ExcessivePeerPings = "HTTP/2 peer exceeded its PING rate limit"
  show InvalidKeepaliveConfig = "HTTP/2 keepalive requires positive durations"
