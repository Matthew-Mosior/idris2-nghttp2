module Validation

import Crypto.OpenSSL
import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.Ref1
import Data.List
import Data.Maybe
import Data.Vect
import IO.Async
import IO.Async.Socket
import IO.Async.Loop.Posix
import Network.HTTP2
import Network.HTTP2.Transports
import System.Clock
import System.Directory
import System.File
import System.FFI

%default covering

||| Test effect shared with the transport integration executable.
|||
public export
0 ValidationAsync : Type -> Type
ValidationAsync = Async Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]

||| The transport factory type used by the validation tests.
|||
public export
0 Factory : Type
Factory = TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]

||| Fail an invariant with its diagnostic before unwinding the test scope.
|||
require : String -> Bool -> ValidationAsync ()
require _ True = pure ()
require label False = do
  liftIO (putStrLn ("Validation failure: " ++ label))
  throw InvalidState

||| Discard connection-level notifications.
|||
discard : EventSink
discard _ t = Right () # t

||| Propagate a child outcome without losing typed errors.
|||
recover : Outcome [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno] ()
       -> ValidationAsync ()
recover (Succeeded ()) = pure ()
recover (Error err) = fail err
recover Canceled = throw WorkerStopped

||| Bound a validation scenario, including structured cancellation on timeout.
|||
export
bounded : String -> ValidationAsync () -> ValidationAsync ()
bounded label action = do
  result <- raceOutcome action (the (ValidationAsync ()) (sleep (fromNano 60000000000)))
  case result of
    Left outcome => recover outcome
    Right _ => require (label ++ " timed out") False

||| Wait for the initial request header block and report its END_STREAM flag.
|||
requestEnd : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
           -> ValidationAsync Bool
requestEnd stream = do
  next <- withServerStreamEvent stream $ \case
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (FrameReceived, HeadersFrame) => pure (Just (ev.metadata.flags `mod` 2 == 1))
      (StreamEnded, _) => throw InvalidState
      _ => pure Nothing
  case next of
    Nothing => requestEnd stream
    Just ended => pure ended

||| Echo DATA in order, releasing each receive lease before scheduling its write.
||| END_STREAM can be carried by DATA or a trailing HEADERS frame.
|||
echoBody : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> ValidationAsync ()
echoBody stream = do
  (bytes, ended) <- withServerStreamEvent stream $ \case
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (DataChunk, _) => pure (ev.firstBytes, False)
      (FrameReceived, DataFrame) => pure (BS.empty, ev.metadata.flags `mod` 2 == 1)
      (FrameReceived, HeadersFrame) => pure (BS.empty, ev.metadata.flags `mod` 2 == 1)
      (StreamEnded, _) => throw InvalidState
      _ => pure (BS.empty, False)
  if BS.null bytes then pure () else writeServerDataBytes stream bytes MoreData
  if ended then pure () else echoBody stream

||| Respond before the full request arrives, then echo and send a trailer.
|||
echoHandler : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
            -> ValidationAsync ()
echoHandler stream = do
  ended <- requestEnd stream
  respondServer stream [header ":status" "200"] StreamingBody
  if ended then pure () else echoBody stream
  finishServerBody stream BeforeTrailers
  sendServerTrailers stream [header "x-end" "yes"]

||| POST headers used by all echo clients.
|||
echoHeaders : String -> List Header
echoHeaders scheme = [header ":method" "POST", header ":scheme" scheme,
                      header ":authority" "tls.example.test", header ":path" "/echo"]

||| One bounded fragment, repeated independently for each logical stream.
|||
fragmentSize : Nat
fragmentSize = 4096

||| Write a patterned body in bounded fragments, with an explicit end marker.
|||
sendBody : PooledStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> ByteString -> Nat -> ValidationAsync ()
sendBody stream bytes Z = finishPooledBody stream EndStream
sendBody stream bytes (S k) = do
  writePooledDataBytes stream bytes MoreData
  sendBody stream bytes k

||| Check every received byte, HTTP status, trailer and native stream closure.
||| Keep only a byte count rather than retaining an entire response.
|||
receiveBody : PooledStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
            -> Bits8 -> Nat -> Nat -> Bool -> Bool -> Bool -> ValidationAsync ()
receiveBody stream marker expected count status trailer ended = do
  next <- withPooledStreamEvent stream $ \case
    Nothing => pure Nothing
    Just ev => case ev.metadata.kind of
      DataChunk => do
        require "echo bytes" (BS.all (== marker) ev.firstBytes && count + BS.length ev.firstBytes <= expected)
        pure (Just (count + BS.length ev.firstBytes, status, trailer, ended))
      HeaderField => pure (Just (count,
        status || (ev.firstBytes == BS.pack [58,115,116,97,116,117,115] && ev.secondBytes == BS.pack [50,48,48]),
        trailer || (ev.firstBytes == BS.pack [120,45,101,110,100] && ev.secondBytes == BS.pack [121,101,115]), ended))
      StreamEnded => do
        require "successful native stream closure" (ev.metadata.code == 0)
        pure (Just (count, status, trailer, True))
      _ => pure (Just (count, status, trailer, ended))
  case next of
    Nothing => require "exact length, status, trailer and closure"
                  (count == expected && status && trailer && ended)
    Just (n, s, t, e) => receiveBody stream marker expected n s t e

||| Wait for every stream to hold a concurrent lease on the same connection.
|||
arrive : Ref World Nat -> Deferred World () -> Nat -> ValidationAsync ()
arrive arrived ready target = do
  n <- lift1 (casupdate1 arrived (\n => (S n, S n)))
  if n == target then lift1 (putDeferred1 ready ()) else pure ()
  await ready

||| Exercise full-duplex streaming with separate joined sender and receiver.
||| Measure each request from admission through stream cleanup.
|||
echoRequest : MultiplexedPool Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
            -> String -> Nat -> ValidationAsync () -> Bits8 -> ValidationAsync Integer
echoRequest pool scheme chunks barrier marker = do
  before <- liftIO (clockTime Monotonic)
  withPooledStream pool (echoHeaders scheme) StreamingBody $ \stream => do
    barrier
    result <- parseq [sendBody stream (BS.drop 1 (BS.cons 0 (BS.replicate fragmentSize marker))) chunks,
                      receiveBody stream marker (chunks * fragmentSize) 0 False False False]
    case result of
      Nothing => throw WorkerStopped
      Just _ => pure ()
  after <- liftIO (clockTime Monotonic)
  pure (toNano (timeDifference after before))

||| Exercise simultaneous requests and return per-stream latencies.
|||
batch : MultiplexedPool Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
      -> String -> Nat -> List Bits8 -> ValidationAsync (List Integer)
batch pool scheme chunks markers = do
  arrived <- lift1 (ref1 (the Nat 0))
  ready <- lift1 deferred1
  result <- parTraverse (echoRequest pool scheme chunks (arrive arrived ready (length markers))) markers
  case result of
    Nothing => throw WorkerStopped
    Just times => pure times

||| Cancel a live stream while retaining the physical connection for later calls.
|||
cancelThenReuse : MultiplexedPool Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
                -> String -> ValidationAsync ()
cancelThenReuse pool scheme = do
  ready <- lift1 deferred1
  survivorReady <- lift1 deferred1
  continue <- lift1 deferred1
  let abandoned : ValidationAsync () = withPooledStream pool (echoHeaders scheme) StreamingBody $ \stream => do
        writePooledData stream [91] MoreData
        lift1 (putDeferred1 ready ())
        never
      survivor : ValidationAsync Integer = echoRequest pool scheme 2
        (lift1 (putDeferred1 survivorReady ()) >> await continue) 93
  bracket (start abandoned) (\fiber => do
    await ready
    bracket (start survivor) (\other => do
      await survivorReady
      cancel fiber
      outcome <- join fiber
      case outcome of
        Canceled => pure ()
        _ => require "canceled stream outcome" False
      lift1 (putDeferred1 continue ())
      result <- join other
      case result of
        Succeeded _ => pure ()
        Error err => fail err
        Canceled => throw WorkerStopped) cancel) cancel

||| Read cumulative managed heap allocation from the Chez runtime.
|||
%foreign "scheme,chez:(lambda () (sstats-bytes (statistics)))"
prim__allocatedBytes : PrimIO Integer

||| Read the cumulative number of garbage collections from Chez.
|||
%foreign "scheme,chez:(lambda () (sstats-gc-count (statistics)))"
prim__collections : PrimIO Integer

||| Print measured aggregate application payload throughput and latency.
||| No timing threshold is used for correctness.
|||
report : String -> Nat -> Nat -> Integer -> Integer -> Integer
      -> List Integer -> ValidationAsync ()
report scheme streams chunks elapsed allocated collections times = do
  let bytes : Integer = cast (2 * streams * chunks * fragmentSize)
      rate : Integer = bytes * 1000000000 `div` max 1 elapsed
      ordered = sort times
      p50 = fromMaybe 0 (head' (drop (minus (div (50 * length times + 99) 100) 1) ordered))
      p95 = fromMaybe 0 (head' (drop (minus (div (95 * length times + 99) 100) 1) ordered))
  liftIO (putStrLn ("BENCH " ++ scheme ++ " streams=" ++ show streams ++
    " duplex_bytes=" ++ show bytes ++ " elapsed_ns=" ++ show elapsed ++
    " bytes_per_second=" ++ show rate ++ " p50_ns=" ++ show p50 ++
    " p95_ns=" ++ show p95 ++ " managed_allocated_bytes=" ++ show allocated ++
    " gc_cycles=" ++ show collections))

||| Count the descriptors of this process without scanning unrelated processes.
|||
descriptorCount : ValidationAsync Nat
descriptorCount = do
  result <- liftIO (listDir "/dev/fd")
  case result of
    Left _ => require "cannot enumerate /dev/fd" False >> pure 0
    Right entries => pure (length (filter (\s => s /= "." && s /= "..") entries))

||| Reuse one physical connection over repeated concurrent streaming batches.
|||
export
stressBatches : String -> Bool -> Nat -> Factory -> Factory -> ValidationAsync ()
stressBatches scheme benchmark rounds client serverFactory = do
  beforeFDs <- descriptorCount
  withHTTP2Server ({drainGrace := fromNano 5000000000} defaultServerConfig) echoHandler $ \server => do
    admission <- tryServeConnection server serverFactory
    case admission of
      ConnectionAccepted ticket => do
        opened <- lift1 (ref1 (the Nat 0))
        let counted : Factory
            counted use = do
              lift1 (casmod1 opened S)
              client use
        withMultiplexedPool 1 counted defaultDispatchLimits discard $ \pool => do
          let chunks : Nat = if benchmark then 64 else 20
          let markers : List Bits8 = [11,22,33,44,55,66,77,88]
          allocatedBefore <- the (ValidationAsync Integer)
            (if benchmark then liftIO (primIO prim__allocatedBytes) else pure 0)
          gcBefore <- the (ValidationAsync Integer)
            (if benchmark then liftIO (primIO prim__collections) else pure 0)
          before <- liftIO (clockTime Monotonic)
          times <- map concat (traverse (\_ => batch pool scheme chunks markers) (Data.List.replicate rounds ()))
          after <- liftIO (clockTime Monotonic)
          if benchmark
            then do
              allocatedAfter <- liftIO (primIO prim__allocatedBytes)
              gcAfter <- liftIO (primIO prim__collections)
              report scheme (length markers * rounds) chunks
                (toNano (timeDifference after before)) (allocatedAfter - allocatedBefore)
                (gcAfter - gcBefore) times
            else pure ()
          cancelThenReuse pool scheme
          require "single physical connection including cancellation and reuse" (!(lift1 (read1 opened)) == 1)
        shutdownServer server
        ignore (awaitServerConnection ticket)
      _ => require "server admission" False
  afterFDs <- descriptorCount
  liftIO (putStrLn ("Descriptor count " ++ scheme ++ " before=" ++ show beforeFDs ++
    " after=" ++ show afterFDs))
  require "descriptor count did not grow after multiplexed transport scope" (afterFDs <= beforeFDs)

||| Run a real server and one counted physical connection with multiplexed echo.
||| A canceled pool worker may cause an expected peer EOF during teardown.
|||
export
stressRoundTrip : String -> Bool -> Factory -> Factory -> ValidationAsync ()
stressRoundTrip scheme benchmark client serverFactory = stressBatches scheme benchmark 1 client serverFactory

||| Run the same stress scenario over a real loopback TCP transport.
|||
export
tcpStress : Bool -> ValidationAsync ()
tcpStress benchmark =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    stressRoundTrip "http" benchmark (tcpClientFactory {d = AF_INET} (fromNano 3000000000) addr)
      (tcpAcceptFactory listener)

||| Require an actual peer EOF or socket failure, not a timeout or assertion.
|||
peerLoss : ValidationAsync ()
peerLoss =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    bracket (start (the (ValidationAsync ()) (withAcceptedSocket listener (\_ => pure ()))))
      (\peer => do
        let client : ValidationAsync () = withTCPClient {d = AF_INET} (fromNano 3000000000) addr $ \transport =>
              withManagedDriver Client transport defaultDispatchLimits discard (\_,_ => never)
        result <- attempt client
        recover !(join peer)
        case result of
          Left (There (Here PeerEOF)) => pure ()
          Left (There (There (There (There (Here err))))) =>
            require "socket disconnect errno" (err == ECONNRESET || err == EPIPE)
          _ => require "peer loss must terminate the driver" False) cancel

||| Warm up before comparing descriptor counts around repeated connect failures.
|||
export
recoveryChecks : ValidationAsync ()
recoveryChecks = do
  peerLoss
  before <- descriptorCount
  traverse_ (\_ => peerLoss) (Data.List.replicate 12 ())
  after <- descriptorCount
  liftIO (putStrLn ("Descriptor count before=" ++ show before ++ " after=" ++ show after))
  require "descriptor count did not grow after peer disconnects" (after <= before)

||| Serve four external requests, then initiate a graceful connection drain.
||| The caller owns the listener and publishes its selected ephemeral port.
|||
export
interopServe : Factory -> ValidationAsync ()
interopServe factory = do
  count <- lift1 (ref1 (the Nat 0))
  done <- lift1 deferred1
  let handler : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
             -> ValidationAsync ()
      handler stream = do
        echoHandler stream
        n <- lift1 (casupdate1 count (\n => (S n, S n)))
        if n == the Nat 4 then lift1 (putDeferred1 done ()) else pure ()
  withHTTP2Server defaultServerConfig handler $ \server => do
    admission <- tryServeConnection server factory
    case admission of
      ConnectionAccepted ticket => do
        await done
        shutdownServer server
        recover !(awaitServerConnection ticket)
      _ => require "interop admission" False

||| Recognize HEAD while consuming the full initial request header block.
|||
conformanceHeaders : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
                  -> Bool -> ValidationAsync Bool
conformanceHeaders stream headMethod = do
  (nextHead, ended) <- withServerStreamEvent stream $ \case
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (HeaderField, _) => pure (headMethod ||
        (ev.firstBytes == BS.pack [58,109,101,116,104,111,100] &&
         ev.secondBytes == BS.pack [72,69,65,68]), False)
      (FrameReceived, HeadersFrame) => pure (headMethod, True)
      (StreamEnded, _) => throw InvalidState
      _ => pure (headMethod, False)
  if ended then pure nextHead else conformanceHeaders stream nextHead

||| Respond to initial headers without waiting for the request body to end.
||| h2spec needs a nonempty DATA response to exercise outbound flow control.
|||
conformanceHandler : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
                  -> ValidationAsync ()
conformanceHandler stream = do
  headMethod <- conformanceHeaders stream False
  if headMethod
    then respondServer stream [header ":status" "200"] NoBody
    else do
      respondServer stream [header ":status" "200"] StreamingBody
      writeServerDataBytes stream (BS.replicate 16384 1) EndStream

||| Accept repeated independent test connections, including intentional errors.
||| The supervising process owns the overall deadline.
|||
conformanceLoop : ServerSupervisor Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
               -> Factory -> ValidationAsync ()
conformanceLoop supervisor factory = do
  admission <- tryServeConnection supervisor factory
  case admission of
    ConnectionAccepted ticket => do
      outcome <- awaitServerConnection ticket
      case outcome of
        Succeeded () => pure ()
        Canceled => liftIO (putStrLn "Conformance connection canceled")
        Error _ => liftIO (putStrLn "Conformance connection ended with a typed error")
      conformanceLoop supervisor factory
    ConnectionLimitReached => do
      sleep (fromNano 1000000)
      conformanceLoop supervisor factory
    ServerDraining => throw ConnectionDraining

||| Serve the conformance tool over an ephemeral loopback TCP listener.
||| A malformed peer cannot retire the listener or other connection scopes.
|||
export
conformanceServe : ValidationAsync ()
conformanceServe =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 16 $ \listener => do
    addr <- getsockname listener
    liftIO (putStrLn ("PORT " ++ show addr.port) >> fflush stdout)
    withHTTP2Server defaultServerConfig conformanceHandler $ \supervisor => do
        result <- parTraverse (\_ => conformanceLoop supervisor (tcpAcceptFactory listener))
                              (Data.List.replicate 8 ())
        case result of
          Nothing => throw WorkerStopped
          Just _ => pure ()

||| Announce the listener port and flush stdout for an external process.
|||
export
announce : IP4Addr -> ValidationAsync ()
announce addr = liftIO (putStrLn ("PORT " ++ show addr.port) >> fflush stdout)

||| Send four concurrent requests to an external HTTP/2 server.
|||
export
interopClient : String -> Factory -> ValidationAsync ()
interopClient scheme factory =
  withMultiplexedPool 1 factory defaultDispatchLimits discard $ \pool =>
    ignore (batch pool scheme 20 [11,22,33,44])
