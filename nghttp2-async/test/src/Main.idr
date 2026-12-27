module Main

import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.Posix
import Network.HTTP2
import Network.HTTP2.Internal.Buffer
import System

%default covering

||| Error channel used by the asynchronous integration tests.
|||
0 TestAsync : Type -> Type
TestAsync = Async Poll [NGHTTP2Error, HTTP2Error]

||| Fail an assertion through the test effect.
|||
ensure : Bool -> TestAsync ()
ensure True = pure ()
ensure False = throw InvalidState

||| Make memory transports with short writes and bounded byte queues.
||| Every write copies at most seven bytes, exercising nonzero offsets.
|||
memoryPair : TestAsync (Transport Poll [NGHTTP2Error, HTTP2Error],
                        Transport Poll [NGHTTP2Error, HTTP2Error])
memoryPair = do
  left <- bqueueOf (List Bits8) 2
  right <- bqueueOf (List Bits8) 2
  let readBytes : TestAsync (List Bits8) -> WireBuffer -> TestAsync Bits64
      readBytes next buf = do
        bytes <- next
        eliftEither (writeSlice buf 0 bytes)
        pure (cast (length bytes))
  let writeBytes : (List Bits8 -> TestAsync ()) -> WireBuffer
                -> Bits64 -> Bits64 -> TestAsync Bits64
      writeBytes post buf off len = do
        let n = min len 7
        bytes <- eliftEither (readSlice buf (cast off) (cast n))
        post bytes
        pure n
  pure (MkTransport (readBytes (dequeue left))
                    (writeBytes (enqueue right)),
        MkTransport (readBytes (dequeue right))
                    (writeBytes (enqueue left)))

||| Discard events without claiming DATA flow-control credit.
|||
discard : EventSink
discard _ t = Right () # t

||| Signal the completed request header block from the server owner.
|||
serverSink : Once World Int32 -> EventSink
serverSink received ev t =
  case (ev.metadata.kind, ev.metadata.frame) of
    (FrameReceived, HeadersFrame) =>
      let () # t := putOnce1 received ev.metadata.stream t in Right () # t
    _ => Right () # t

||| Capture response DATA and trailers and signal stream completion.
|||
clientSink : Ref World (List Bits8) -> Ref World Bool
          -> Once World Bits32 -> EventSink
clientSink dataRef trailers ended ev t =
  case ev.metadata.kind of
    DataChunk =>
      let bytes # t := read1 dataRef t
          () # t := write1 dataRef (bytes ++ ev.first) t
       in Right () # t
    HeaderField =>
      if ev.first == [103,114,112,99,45,115,116,97,116,117,115] &&
         ev.second == [48]
        then let () # t := write1 trailers True t in Right () # t
        else Right () # t
    StreamEnded =>
      let () # t := putOnce1 ended ev.metadata.code t in Right () # t
    _ => Right () # t

||| Serve one request, finish a body, and send trailers.
|||
server : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
server transport = do
  received <- lift1 once1
  withDriver Server transport (serverSink received) $ \c => do
    sid <- MkStreamId <$> awaitOnce received
    command c (Respond sid
      [header ":status" "200", header "content-type" "application/grpc"]
      StreamingBody)
    command c (WriteData sid [1,2,3,4,5,6,7,8,9,10] BeforeTrailers)
    flush c
    ready <- command c (TrailersReady sid)
    ensure ready
    command c (Trailers sid [header "grpc-status" "0"])
    flush c

||| Send an HTTP/2 request and verify the response payload and trailer.
|||
client : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
client transport = do
  bytes <- lift1 (ref1 (the (List Bits8) []))
  trailers <- lift1 (ref1 False)
  ended <- lift1 once1
  withDriver Client transport (clientSink bytes trailers ended) $ \c => do
    sid <- command c (OpenRequest
      [ header ":method" "POST"
      , header ":scheme" "http"
      , header ":authority" "localhost"
      , header ":path" "/example.Service/Call"
      , header "te" "trailers"
      , header "content-type" "application/grpc"
      ] NoBody)
    ensure (sid.streamId > 0)
    refused <- attempt (the (TestAsync ()) (command c (FinishBody sid EndStream)))
    case refused of
      Left (Here InvalidState) => pure ()
      _ => throw InvalidState
    flush c
    code <- awaitOnce ended
    body <- lift1 (read1 bytes)
    status <- lift1 (read1 trailers)
    ensure (code == 0 && body == [1,2,3,4,5,6,7,8,9,10] && status)

||| Recover a child result from a structured pair.
|||
recover : Outcome [NGHTTP2Error, HTTP2Error] () -> TestAsync ()
recover (Succeeded ()) = pure ()
recover (Error err) = fail err
recover Canceled = throw WorkerStopped

||| Run both endpoints concurrently and propagate the first failure.
|||
roundTrip : TestAsync ()
roundTrip = do
  (c,s) <- memoryPair
  done <- bqueueOf (Outcome [NGHTTP2Error, HTTP2Error] ()) 2
  bracket
    (start (guaranteeCase (client c) (enqueue done)))
    (\_ => bracket
      (start (guaranteeCase (server s) (enqueue done)))
      (\_ => do
        first <- dequeue done
        recover first
        second <- dequeue done
        recover second)
      (\f => do
        cancel f
        _ <- join f
        pure ()))
    (\f => do
      cancel f
      _ <- join f
      pure ())

||| A zero-progress write fails the connection and wakes the supervisor.
|||
zeroWrite : TestAsync ()
zeroWrite = do
  waiting <- bqueueOf Bits64 1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => dequeue waiting)
                    (\_,_,_ => pure 0)
  result <- attempt (the (TestAsync ())
    (withDriver Client transport discard flush))
  case result of
    Left (There (Here (InvalidWriteCount 0 _))) => pure ()
    _ => throw InvalidState

||| Reject transport read counts greater than the supplied buffer.
|||
badRead : TestAsync ()
badRead = do
  waiting <- bqueueOf () 1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => pure 16385)
                    (\_,_,n => pure n)
  result <- attempt (the (TestAsync ())
    (withDriver Client transport discard (\_ => dequeue waiting)))
  case result of
    Left (There (Here (InvalidReadCount 16385))) => pure ()
    _ => throw InvalidState

||| Reject an escaped connection handle after all worker scopes end.
|||
closedHandle : TestAsync ()
closedHandle = do
  waiting <- bqueueOf Bits64 1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => dequeue waiting)
                    (\_,_,n => pure n)
  escaped <- withDriver Client transport discard pure
  result <- attempt (the (TestAsync Int32) (command escaped LastPeerStream))
  case result of
    Left (There (Here DriverClosed)) => pure ()
    _ => throw InvalidState

||| Run the asynchronous HTTP/2 tests through the POSIX event loop.
|||
main : IO ()
main = simpleApp $ do
  result <- attempt (the (TestAsync ()) (do
    roundTrip
    zeroWrite
    badRead
    closedHandle))
  case result of
    Right () => liftIO (putStrLn "PASS: nghttp2 asynchronous driver tests")
    Left (Here e) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (Here e)) =>
      liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
