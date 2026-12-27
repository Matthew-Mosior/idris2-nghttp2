module Main

import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import Data.List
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

||| Construct a synthetic owned event without foreign allocations.
|||
synthetic : Int32 -> EventKind -> FrameType -> List Bits8 -> OwnedEvent
synthetic sid kind frame bytes =
  MkOwnedEvent (MkEvent kind sid frame 0 0 0 (cast (length bytes)) 0) bytes []

||| Require exactly one queued event of the specified stream and payload.
|||
expectEvent : Dispatcher role -> StreamId -> List Bits8 -> TestAsync ()
expectEvent d sid bytes = do
  event <- nextStreamEvent d sid
  case event of
    Just ev => ensure (ev.metadata.stream == sid.streamId && ev.first == bytes)
    Nothing => throw InvalidState

||| Check per-stream ordering, event and byte limits, and release semantics.
|||
dispatchChecks : TestAsync ()
dispatchChecks = withDispatcher Server (MkDispatchLimits 2 3 3) $ \d => do
  let send : EventSink
      send = dispatchEvent d discard
  eliftEither (send (synthetic 1 BeginHeaders HeadersFrame []))
  eliftEither (send (synthetic 3 BeginHeaders HeadersFrame []))
  a <- acceptStream d
  b <- acceptStream d
  ensure (a.streamId == 1 && b.streamId == 3)
  refused <- lift1 (send (synthetic 5 BeginHeaders HeadersFrame []))
  case refused of
    Left DispatchCapacityExceeded => pure ()
    _ => throw InvalidState
  eliftEither (send (synthetic 1 DataChunk DataFrame [1,2,3]))
  tooManyBytes <- lift1 (send (synthetic 1 DataChunk DataFrame [4]))
  case tooManyBytes of
    Left (StreamQueueFull 1) => pure ()
    _ => throw InvalidState
  eliftEither (send (synthetic 1 StreamEnded DataFrame []))
  late <- lift1 (send (synthetic 1 DataChunk DataFrame []))
  -- Post-terminal callbacks are control events, not new queue entries.
  case late of
    Right () => pure ()
    _ => throw InvalidState
  eliftEither (send (synthetic 3 DataChunk DataFrame [9]))
  eliftEither (send (synthetic 3 DataChunk DataFrame [8]))
  tooManyEvents <- lift1 (send (synthetic 3 DataChunk DataFrame []))
  case tooManyEvents of
    Left (StreamQueueFull 3) => pure ()
    _ => throw InvalidState
  early <- attempt (the (TestAsync ()) (releaseStream d a))
  case early of
    Left (There (Here (StreamNotDrained 1))) => pure ()
    _ => throw InvalidState
  -- Stream 3 makes progress even though stream 1 is full.
  expectEvent d b []
  expectEvent d b [9]
  expectEvent d b [8]
  expectEvent d a []
  expectEvent d a [1,2,3]
  terminal <- nextStreamEvent d a
  case terminal of
    Just ev => case ev.metadata.kind of
      StreamEnded => pure ()
      _ => throw InvalidState
    Nothing => throw InvalidState
  end <- nextStreamEvent d a
  case end of
    Nothing => pure ()
    Just _ => throw InvalidState
  releaseStream d a
  eliftEither (send (synthetic 5 BeginHeaders HeadersFrame []))
  fresh <- acceptStream d
  ensure (fresh.streamId == 5)

||| A waiter may be scheduled before or after its event is published.
||| Either ordering must deliver the same event without a lost wakeup.
|||
dispatchWake : TestAsync ()
dispatchWake = withDispatcher Server defaultDispatchLimits $ \d => do
  bracket (start (the (TestAsync StreamId) (acceptStream d)))
    (\f => do
      eliftEither (dispatchEvent d discard (synthetic 1 BeginHeaders HeadersFrame []))
      result <- join f
      case result of
        Succeeded sid => ensure (sid.streamId == 1)
        _ => throw InvalidState)
    (\f => do
      cancel f
      _ <- join f
      pure ())
  expectEvent d (MkStreamId 1) []
  bracket (start (the (TestAsync (Maybe OwnedEvent)) (nextStreamEvent d (MkStreamId 1))))
    (\f => do
      eliftEither (dispatchEvent d discard (synthetic 1 DataChunk DataFrame [7]))
      result <- join f
      case result of
        Succeeded (Just ev) => ensure (ev.first == [7])
        _ => throw InvalidState)
    (\f => do
      cancel f
      _ <- join f
      pure ())

||| Cancel a suspended stream reader without canceling the dispatcher.
|||
dispatchCanceledReader : TestAsync ()
dispatchCanceledReader = withDispatcher Server defaultDispatchLimits $ \d => do
  eliftEither (dispatchEvent d discard (synthetic 1 BeginHeaders HeadersFrame []))
  sid <- acceptStream d
  expectEvent d sid []
  bracket (start (the (TestAsync (Maybe OwnedEvent)) (nextStreamEvent d sid)))
    (\f => do
      cancel f
      result <- join f
      case result of
        Canceled => pure ()
        _ => throw InvalidState)
    (\f => do
      cancel f
      _ <- join f
      pure ())
  eliftEither (dispatchEvent d discard (synthetic 1 DataChunk DataFrame [8]))
  expectEvent d sid [8]

||| Escaped dispatcher handles fail after scope cleanup.
|||
dispatchClosed : TestAsync ()
dispatchClosed = do
  escaped <- withDispatcher Server defaultDispatchLimits pure
  result <- attempt (the (TestAsync StreamId) (acceptStream escaped))
  case result of
    Left (There (Here DispatcherClosed)) => pure ()
    _ => throw InvalidState

||| Wait for the complete initial request header block.
|||
readRequest : Dispatcher Server -> StreamId -> TestAsync ()
readRequest d sid = do
  event <- nextStreamEvent d sid
  case event of
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (FrameReceived, HeadersFrame) => pure ()
      (StreamEnded, _) => throw InvalidState
      _ => readRequest d sid
    Nothing => throw InvalidState

||| Consume a response in native order until its terminal event.
|||
readResponse : Dispatcher Client -> StreamId -> List Bits8
            -> TestAsync (List Bits8)
readResponse d sid acc = do
  event <- nextStreamEvent d sid
  case event of
    Just ev => case ev.metadata.kind of
      DataChunk => readResponse d sid (acc ++ ev.first)
      StreamEnded => do
        ensure (ev.metadata.code == 0)
        end <- nextStreamEvent d sid
        case end of
          Nothing => pure acc
          Just _ => throw InvalidState
      _ => readResponse d sid acc
    Nothing => throw InvalidState

||| Observe an RST_STREAM CANCEL without losing the other streams.
|||
readCanceled : Dispatcher role -> StreamId -> TestAsync ()
readCanceled d sid = do
  event <- nextStreamEvent d sid
  case event of
    Just ev => case ev.metadata.kind of
      StreamEnded => do
        ensure (ev.metadata.code == 8)
        end <- nextStreamEvent d sid
        case end of
          Nothing => releaseStream d sid
          Just _ => throw InvalidState
      _ => readCanceled d sid
    Nothing => throw InvalidState

||| Process two requests in reverse response order and observe a third reset.
|||
muxServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
muxServer transport =
  withMultiplexedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    a <- acceptStream d
    b <- acceptStream d
    stopped <- acceptStream d
    readRequest d a
    readRequest d b
    readRequest d stopped
    readCanceled d stopped
    command c (Respond b [header ":status" "200"] StreamingBody)
    command c (WriteData b [4,5,6] EndStream)
    flush c
    command c (Respond a [header ":status" "200"] StreamingBody)
    command c (WriteData a [1,2,3] EndStream)
    flush c

||| Read the first response before the second without blocking the owner.
|||
muxClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
muxClient transport =
  withMultiplexedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    let headers = [header ":method" "GET", header ":scheme" "http",
                   header ":authority" "localhost", header ":path" "/"]
    a <- openStream c d headers NoBody
    b <- openStream c d headers NoBody
    stopped <- openStream c d headers NoBody
    ensure (a.streamId /= b.streamId && b.streamId /= stopped.streamId)
    flush c
    cancelStream c stopped
    flush c
    readCanceled d stopped
    first <- readResponse d a []
    second <- readResponse d b []
    ensure (first == [1,2,3] && second == [4,5,6])
    command c (ConsumeConnection 6)
    releaseStream d a
    releaseStream d b

||| Supervise the multiplexed client and server over short-write transports.
|||
muxRoundTrip : TestAsync ()
muxRoundTrip = do
  (c,s) <- memoryPair
  done <- bqueueOf (Outcome [NGHTTP2Error, HTTP2Error] ()) 2
  bracket
    (start (guaranteeCase (muxClient c) (enqueue done)))
    (\_ => bracket
      (start (guaranteeCase (muxServer s) (enqueue done)))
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

||| Read the initial managed request header block.
|||
managedHeaders : ManagedDispatcher Server -> StreamId -> TestAsync ()
managedHeaders d sid = do
  ready <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (FrameReceived, HeadersFrame) => pure True
      (StreamEnded, _) => throw InvalidState
      _ => pure False
  if ready then pure () else managedHeaders d sid

||| Wait for native closure and inspect its wire status.
|||
managedEnd : ManagedDispatcher role -> StreamId -> TestAsync Bits32
managedEnd d sid = do
  result <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case ev.metadata.kind of
      StreamEnded => pure (Just ev.metadata.code)
      _ => pure Nothing
  case result of
    Just code => do
      releaseManagedStream d sid
      pure code
    Nothing => managedEnd d sid

||| Suspend inside a DATA handler, not while waiting to acquire an event.
|||
holdManagedData : ManagedDispatcher Server -> StreamId -> Once World ()
               -> BQueue () -> TestAsync ()
holdManagedData d sid entered gate = do
  finished <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case ev.metadata.kind of
      DataChunk => do
        lift1 (putOnce1 entered ())
        dequeue gate
        pure True
      StreamEnded => throw InvalidState
      _ => pure False
  if finished then pure () else holdManagedData d sid entered gate

||| A canceled handler schedules a reset and settles all outstanding credit.
|||
cancelManagedHandler : ManagedDispatcher Server -> StreamId -> TestAsync ()
cancelManagedHandler d sid = do
  entered <- lift1 once1
  gate <- bqueueOf () 1
  bracket (start (holdManagedData d sid entered gate))
    (\f => do
      awaitOnce entered
      cancel f
      result <- join f
      case result of
        Canceled => pure ()
        _ => throw InvalidState)
    (\f => do
      cancel f
      _ <- join f
      pure ())
  releaseManagedStream d sid

||| Read managed response DATA without any explicit consumption commands.
|||
managedResponse : ManagedDispatcher Client -> StreamId -> List Bits8
               -> TestAsync (List Bits8)
managedResponse d sid bytes = do
  next <- withStreamEvent d sid $ \event => case event of
    Nothing => pure Nothing
    Just ev => case ev.metadata.kind of
      DataChunk => pure (Just (bytes ++ ev.first))
      StreamEnded => do
        ensure (ev.metadata.code == 0)
        pure (Just bytes)
      _ => pure (Just bytes)
  case next of
    Nothing => do
      releaseManagedStream d sid
      pure bytes
    Just acc => managedResponse d sid acc

||| Overload one stream, cancel a handler on another, then serve a healthy stream.
|||
managedServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
managedServer transport =
  withManagedDriver Server transport (MkDispatchLimits 4 256 256) discard $ \c,d => do
    overloaded <- acceptManagedStream d
    -- Do not drain the first queue. The client waits for its reset before
    -- opening the second stream, making overflow independent of scheduling.
    abandoned <- acceptManagedStream d
    result <- attempt (the (TestAsync ()) (withStreamEvent d overloaded (\_ => pure ())))
    case result of
      Left (There (Here (StreamQueueFull sid))) =>
        ensure (sid == overloaded.streamId)
      _ => throw InvalidState
    releaseManagedStream d overloaded
    managedHeaders d abandoned
    cancelManagedHandler d abandoned
    live <- acceptManagedStream d
    managedHeaders d live
    command c (Respond live [header ":status" "200"] StreamingBody)
    command c (WriteData live [1,2,3] EndStream)
    flush c
    code <- managedEnd d live
    ensure (code == 0)

||| Verify overload and cancellation wire codes and a subsequent healthy response.
|||
managedClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
managedClient transport =
  withManagedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    let headers = [header ":method" "POST", header ":scheme" "http",
                   header ":authority" "localhost", header ":path" "/managed"]
    overloaded <- openManagedStream c d headers StreamingBody
    command c (WriteData overloaded (Data.List.replicate 1024 7) EndStream)
    flush c
    first <- managedEnd d overloaded
    ensure (first == 11)
    abandoned <- openManagedStream c d headers StreamingBody
    command c (WriteData abandoned [9,8,7] EndStream)
    flush c
    second <- managedEnd d abandoned
    ensure (second == 8)
    live <- openManagedStream c d headers NoBody
    flush c
    bytes <- managedResponse d live []
    ensure (bytes == [1,2,3])

||| Run both endpoints and propagate the first worker error.
|||
managedPair : (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
           -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
           -> TestAsync ()
managedPair clientApp serverApp = do
  (c,s) <- memoryPair
  done <- bqueueOf (Outcome [NGHTTP2Error, HTTP2Error] ()) 2
  bracket
    (start (guaranteeCase (clientApp c) (enqueue done)))
    (\_ => bracket
      (start (guaranteeCase (serverApp s) (enqueue done)))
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

||| Verify overload recovery, cancellation and healthy stream delivery.
|||
managedRoundTrip : TestAsync ()
managedRoundTrip = managedPair managedClient managedServer

||| Keep one admitted request alive while a second request is refused.
|||
capacityServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
capacityServer transport =
  withManagedDriver Server transport (MkDispatchLimits 1 256 262144) discard $ \_,d => do
    live <- acceptManagedStream d
    managedHeaders d live
    status <- managedEnd d live
    ensure (status == 8)

||| Receive REFUSED_STREAM without interrupting the first admitted request.
|||
capacityClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
capacityClient transport =
  withManagedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    let headers = [header ":method" "GET", header ":scheme" "http",
                   header ":authority" "localhost", header ":path" "/"]
    live <- openManagedStream c d headers NoBody
    refused <- openManagedStream c d headers NoBody
    flush c
    status <- managedEnd d refused
    ensure (status == 7)
    abortManagedStream d live
    releaseManagedStream d live
    flush c

||| Verify server admission overflow is stream-local.
|||
managedCapacity : TestAsync ()
managedCapacity = managedPair capacityClient capacityServer

||| Run the asynchronous HTTP/2 tests through the POSIX event loop.
|||
main : IO ()
main = simpleApp $ do
  result <- attempt (the (TestAsync ()) (do
    roundTrip
    zeroWrite
    badRead
    closedHandle
    dispatchChecks
    dispatchWake
    dispatchCanceledReader
    dispatchClosed
    muxRoundTrip
    managedRoundTrip
    managedCapacity))
  case result of
    Right () => liftIO (putStrLn "PASS: nghttp2 asynchronous driver tests")
    Left (Here e) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (Here e)) =>
      liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
