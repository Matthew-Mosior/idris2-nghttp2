module Main

import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import Data.List
import Data.Vect
import Data.String
import FramingFuzz
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.Posix
import Network.HTTP2
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Internal.Lifecycle
import Network.HTTP2.Internal.Ping
import Network.HTTP2.Internal.Outbound
import System
import System.Clock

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

||| Make a memory pair with a configurable maximum transport fragment.
|||
memoryPairSized : Bits64 -> TestAsync (Transport Poll [NGHTTP2Error, HTTP2Error],
                                     Transport Poll [NGHTTP2Error, HTTP2Error])
memoryPairSized fragment = do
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
        let n = min len fragment
        bytes <- eliftEither (readSlice buf (cast off) (cast n))
        post bytes
        pure n
  pure (MkTransport (readBytes (dequeue left))
                    (writeBytes (enqueue right)),
        MkTransport (readBytes (dequeue right))
                    (writeBytes (enqueue left)))

||| Make memory transports with short writes and bounded byte queues.
||| Every write copies at most seven bytes, exercising nonzero offsets.
|||
memoryPair : TestAsync (Transport Poll [NGHTTP2Error, HTTP2Error],
                        Transport Poll [NGHTTP2Error, HTTP2Error])
memoryPair = memoryPairSized 7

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
    command c (WriteDataBytes b (BS.pack [4,5,6]) EndStream)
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
      DataChunk => do
        case ev of
          MkOwnedBytesEvent _ _ _ => pure ()
          MkOwnedEvent _ _ _ => throw InvalidState
        ensure (BS.length ev.firstBytes == OwnedEvent.firstSize ev && BS.unpack ev.firstBytes == ev.first)
        pure (Just (bytes ++ ev.first))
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

||| Run already scoped transport endpoints and join both tasks.
|||
runManagedPair : Transport Poll [NGHTTP2Error, HTTP2Error]
              -> Transport Poll [NGHTTP2Error, HTTP2Error]
              -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
              -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
              -> TestAsync ()
runManagedPair c s clientApp serverApp = do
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

||| Run both endpoints with configurable wire fragments and propagate errors.
|||
managedPairSized : Bits64
                -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
                -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
                -> TestAsync ()
managedPairSized fragment clientApp serverApp = do
  (c,s) <- memoryPairSized fragment
  runManagedPair c s clientApp serverApp

||| Run both endpoints using short writes and propagate the first error.
|||
managedPair : (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
           -> (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
           -> TestAsync ()
managedPair = managedPairSized 7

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

||| A local cutoff hides new peer streams even before GOAWAY is serialized.
|||
lifecycleChecks : TestAsync ()
lifecycleChecks = do
  life <- lift1 newLifecycle
  first <- lift1 (admitEvent life (synthetic 1 BeginHeaders HeadersFrame []))
  case first of
    Deliver => pure ()
    _ => throw InvalidState
  admitted <- lift1 (admittedPeerCutoff life)
  ensure (admitted == 1)
  lift1 (recordLocalGoAway life (MkGoAwayInfo 1 0))
  refused <- lift1 (admitEvent life (synthetic 3 BeginHeaders HeadersFrame []))
  case refused of
    Suppress [ResetOwnerStream sid RefusedStream] =>
      ensure (sid.streamId == 3)
    _ => throw InvalidState
  dataAction <- lift1 (admitEvent life (synthetic 3 DataChunk DataFrame [1,2]))
  case dataAction of
    Suppress [ReturnConnectionCredit 2] => pure ()
    _ => throw InvalidState
  cutoff <- lift1 (admittedPeerCutoff life)
  ensure (cutoff == 1)
  before <- lift1 (lifecycleStatus life)
  ensure (before.activeStreams == 2 && not (permitsNewStreams before))
  lift1 (observeClosure life (synthetic 3 StreamEnded DataFrame []))
  after <- lift1 (lifecycleStatus life)
  ensure (after.activeStreams == 1)
  lift1 (observeClosure life (synthetic 1 StreamEnded DataFrame []))
  empty <- lift1 (lifecycleStatus life)
  ensure (empty.activeStreams == 0)

||| Two existing managed streams finish normally after graceful GOAWAY.
|||
gracefulServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
gracefulServer transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    a <- acceptManagedStream d
    b <- acceptManagedStream d
    managedHeaders d a
    managedHeaders d b
    info <- beginDrain c
    ensure (info.lastStreamId == b.streamId && info.wireError == 0)
    status <- connectionStatus c
    ensure (status.activeStreams == 2 && not (permitsNewStreams status))
    again <- beginDrain c
    ensure (again.lastStreamId == info.lastStreamId)
    flush c
    next <- acceptManagedStreamOrDrain d
    case next of
      Nothing => pure ()
      Just _ => throw InvalidState
    command c (Respond b [header ":status" "200"] StreamingBody)
    command c (WriteData b [4,5,6] EndStream)
    flush c
    command c (Respond a [header ":status" "200"] StreamingBody)
    command c (WriteData a [1,2,3] EndStream)
    flush c
    aCode <- managedEnd d a
    bCode <- managedEnd d b
    ensure (aCode == 0 && bCode == 0)
    drainManagedConnection c d

||| GOAWAY rejects new local requests while existing requests complete.
|||
gracefulClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
gracefulClient transport =
  withManagedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    let headers = [header ":method" "GET", header ":scheme" "http",
                   header ":authority" "localhost", header ":path" "/"]
    a <- openManagedStream c d headers NoBody
    b <- openManagedStream c d headers NoBody
    flush c
    info <- awaitPeerGoAway c
    ensure (info.lastStreamId == b.streamId && info.wireError == 0)
    status <- connectionStatus c
    ensure (not (permitsNewStreams status) && not (peerDidNotProcess status a))
    result <- attempt (the (TestAsync StreamId) (openManagedStream c d headers NoBody))
    case result of
      Left (There (Here ConnectionDraining)) => pure ()
      _ => throw InvalidState
    first <- managedResponse d a []
    second <- managedResponse d b []
    ensure (first == [1,2,3] && second == [4,5,6])
    awaitDrained c
    finished <- connectionStatus c
    ensure (finished.activeStreams == 0)

||| Verify graceful shutdown with two independently completing requests.
|||
gracefulRoundTrip : TestAsync ()
gracefulRoundTrip = managedPair gracefulClient gracefulServer

||| Notify the client of the second GOAWAY when its cutoff is reduced to 1.
|||
loweredSink : Once World () -> EventSink
loweredSink signal ev t = case (ev.metadata.kind, ev.metadata.frame) of
  (FrameReceived, GoAwayFrame) =>
    if ev.metadata.auxiliary == 1
      then let () # t := putOnce1 signal () t in Right () # t
      else Right () # t
  _ => Right () # t

||| Send repeated GOAWAY frames, closing only the stream above the new cutoff.
|||
cutoffServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
cutoffServer transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    a <- acceptManagedStream d
    b <- acceptManagedStream d
    managedHeaders d a
    managedHeaders d b
    command c (GoAway b.streamId NoError)
    flush c
    command c (GoAway a.streamId NoError)
    flush c
    _ <- managedEnd d b
    command c (Respond a [header ":status" "200"] StreamingBody)
    command c (WriteData a [1] EndStream)
    flush c
    status <- managedEnd d a
    ensure (status == 0)
    drainManagedConnection c d

||| Classify an above-cutoff stream without replaying application data.
|||
cutoffClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
cutoffClient transport = do
  signal <- lift1 once1
  withManagedDriver Client transport defaultDispatchLimits (loweredSink signal) $ \c,d => do
    let headers = [header ":method" "GET", header ":scheme" "http",
                   header ":authority" "localhost", header ":path" "/"]
    a <- openManagedStream c d headers NoBody
    b <- openManagedStream c d headers NoBody
    flush c
    awaitOnce signal
    status <- connectionStatus c
    ensure (peerDidNotProcess status b && not (peerDidNotProcess status a))
    code <- managedEnd d b
    ensure (code == 7)
    bytes <- managedResponse d a []
    ensure (bytes == [1])
    awaitDrained c

||| Verify monotonically lowered peer cutoff and surviving stream delivery.
|||
cutoffRoundTrip : TestAsync ()
cutoffRoundTrip = managedPair cutoffClient cutoffServer

||| An idle shutdown can observe EOF without treating it as worker failure.
|||
gracefulEOF : TestAsync ()
gracefulEOF = do
  eof <- lift1 once1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => awaitOnce eof) (\_,_,n => pure n)
  withDriver Client transport discard $ \c => do
    before <- attempt (the (TestAsync ()) (awaitDrained c))
    case before of
      Left (There (Here ConnectionNotDraining)) => pure ()
      _ => throw InvalidState
    drainConnection c
    lift1 (putOnce1 eof 0)
    awaitPeerEOF c
    status <- connectionStatus c
    ensure (status.receivedEOF && status.activeStreams == 0)

||| EOF without GOAWAY remains an error rather than pretending to be graceful.
|||
unexpectedEOF : TestAsync ()
unexpectedEOF = do
  waiting <- bqueueOf () 1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => pure 0) (\_,_,n => pure n)
  result <- attempt (the (TestAsync ())
    (withDriver Client transport discard (\_ => dequeue waiting)))
  case result of
    Left (There (Here PeerEOF)) => pure ()
    _ => throw InvalidState

||| Serve repeated requests over one transport until its pool worker stops.
|||
poolServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
poolServer transport =
  withManagedDriver Server transport defaultDispatchLimits discard loop
  where
    ||| Complete and release each request before accepting another one.
    |||
    loop : Connection Server Poll [NGHTTP2Error, HTTP2Error]
        -> ManagedDispatcher Server -> TestAsync ()
    loop c d = do
      next <- acceptManagedStreamOrDrain d
      case next of
        Nothing => drainManagedConnection c d
        Just sid => do
          managedHeaders d sid
          command c (Respond sid [header ":status" "200"] StreamingBody)
          command c (WriteData sid [1,2,3] EndStream)
          flush c
          code <- managedEnd d sid
          ensure (code == 0)
          loop c d

||| Count transport establishment and destruction around a scoped memory pair.
|||
poolFactory : Ref World Nat -> Ref World Nat
           -> TransportFactory Poll [NGHTTP2Error, HTTP2Error]
poolFactory opened closed use = do
  (clientWire, serverWire) <- memoryPair
  bracket
    (start (poolServer serverWire))
    (\_ => do
      lift1 (casupdate1 opened (\n => (S n, ())))
      use clientWire)
    (\f => do
      cancel f
      _ <- join f
      lift1 (casupdate1 closed (\n => (S n, ()))))

||| Make one request and verify that its managed stream is fully released.
|||
poolRequest : Connection Client Poll [NGHTTP2Error, HTTP2Error]
           -> ManagedDispatcher Client -> TestAsync StreamId
poolRequest c d = do
  sid <- openManagedStream c d
    [header ":method" "GET", header ":scheme" "http",
     header ":authority" "localhost", header ":path" "/pooled"] NoBody
  flush c
  bytes <- managedResponse d sid []
  ensure (bytes == [1,2,3])
  pure sid

||| Cancel a checkout waiter while the only permit is held by another borrower.
|||
cancelPoolWaiter : ConnectionPool Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
cancelPoolWaiter pool =
  withPooledConnection pool $ \_,_ => do
    entered <- lift1 once1
    let waiting : TestAsync () = do
          lift1 (putOnce1 entered ())
          withPooledConnection pool (\_,_ => throw InvalidState)
    bracket (start waiting)
      (\f => do
        awaitOnce entered
        cede
        cancel f
        result <- join f
        case result of
          Canceled => pure ()
          _ => throw InvalidState)
      (\f => do
        cancel f
        _ <- join f
        pure ())

||| Cancel an active borrower and require a new transport on the next checkout.
|||
cancelPoolBorrower : ConnectionPool Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
cancelPoolBorrower pool = do
  entered <- lift1 once1
  gate <- bqueueOf () 1
  let borrower : TestAsync () = withPooledConnection pool $ \_,_ => do
        lift1 (putOnce1 entered ())
        dequeue gate
  bracket (start borrower)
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

||| Verify real stream-ID reuse, retirement after GOAWAY and canceled checkout.
|||
poolRoundTrip : TestAsync ()
poolRoundTrip = do
  opened <- lift1 (ref1 (the Nat 0))
  closed <- lift1 (ref1 (the Nat 0))
  withConnectionPool 1 (poolFactory opened closed) defaultDispatchLimits discard $ \pool => do
    first <- withPooledConnection pool poolRequest
    second <- withPooledConnection pool poolRequest
    ensure (first.streamId == 1 && second.streamId == 3)
    count <- lift1 (read1 opened)
    ensure (count == 1)
    cancelPoolWaiter pool
    third <- withPooledConnection pool poolRequest
    ensure (third.streamId == 5)
    withPooledConnection pool $ \c,_ => do
      _ <- beginDrain c
      flush c
    fresh <- withPooledConnection pool poolRequest
    ensure (fresh.streamId == 1)
    count <- lift1 (read1 opened)
    destroyed <- lift1 (read1 closed)
    ensure (count == 2 && destroyed == 1)
    cancelPoolBorrower pool
    replacement <- withPooledConnection pool poolRequest
    ensure (replacement.streamId == 1)
    count <- lift1 (read1 opened)
    destroyed <- lift1 (read1 closed)
    ensure (count == 3 && destroyed == 2)
    failed <- attempt (the (TestAsync ())
      (withPooledConnection pool (\_,_ => throw InvalidState)))
    case failed of
      Left (Here InvalidState) => pure ()
      _ => throw InvalidState
    afterFailure <- withPooledConnection pool poolRequest
    ensure (afterFailure.streamId == 1)
  totalOpened <- lift1 (read1 opened)
  totalClosed <- lift1 (read1 closed)
  ensure (totalOpened == 4 && totalOpened == totalClosed)

||| Permit recovery after a failure before a transport becomes ready.
|||
poolStartupFailure : TestAsync ()
poolStartupFailure = do
  opened <- lift1 (ref1 (the Nat 0))
  closed <- lift1 (ref1 (the Nat 0))
  calls <- lift1 (ref1 (the Nat 0))
  let factory : TransportFactory Poll [NGHTTP2Error, HTTP2Error] =
        \use => do
          call <- lift1 (casupdate1 calls (\n => (S n, n)))
          case call of
            Z => throw InvalidState
            S _ => poolFactory opened closed use
  withConnectionPool 1 factory defaultDispatchLimits discard $ \pool => do
    failed <- attempt (the (TestAsync ())
      (withPooledConnection pool (\_,_ => pure ())))
    case failed of
      Left (Here InvalidState) => pure ()
      _ => throw InvalidState
    sid <- withPooledConnection pool poolRequest
    ensure (sid.streamId == 1)
  totalOpened <- lift1 (read1 opened)
  totalClosed <- lift1 (read1 closed)
  ensure (totalOpened == 1 && totalClosed == 1)

||| Construct an owned incoming PING frame for exact ACK correlation tests.
|||
pingEvent : Bits32 -> List Bits8 -> OwnedEvent
pingEvent flags bytes =
  MkOwnedEvent (MkEvent FrameReceived 0 PingFrame flags 0 0
    (cast (length bytes)) 0) bytes []

||| Reject non-ACKs, stale ACKs, and concurrent probes without losing capacity.
|||
pingTrackerChecks : TestAsync ()
pingTrackerChecks = do
  tracker <- lift1 newPingTracker
  first <- eliftEither (reservePing tracker)
  busy <- lift1 (reservePing tracker)
  case busy of
    Left PingInProgress => pure ()
    _ => throw InvalidState
  lift1 (observePing tracker (pingEvent 0 (ticketBytes first)))
  seen <- lift1 (completedOnce1 (ticketAck first))
  ensure (not seen)
  lift1 (finishPing tracker first ProbeExpired)
  next <- eliftEither (reservePing tracker)
  ensure (ticketBytes first /= ticketBytes next)
  lift1 (observePing tracker (pingEvent 1 (ticketBytes first)))
  lift1 (observePing tracker (pingEvent 1 [255,0,0,0,0,0,0,9]))
  seen <- lift1 (completedOnce1 (ticketAck next))
  ensure (not seen)
  lift1 (observePing tracker (pingEvent 1 (ticketBytes next)))
  awaitOnce (ticketAck next)
  lift1 (finishPing tracker next (ProbeSucceeded (fromNano 1)))
  lift1 (finishPing tracker first ProbeInterrupted)
  snapshot <- lift1 (pingSnapshot tracker)
  ensure (snapshot.probesStarted == 2 &&
          snapshot.probesAcknowledged == 1 && snapshot.probesExpired == 1)
  case snapshot.lastProbe of
    ProbeSucceeded elapsed => ensure (toNano elapsed == 1)
    _ => throw InvalidState

||| Verify native PING ACK round trips through short fragmented transport writes.
|||
pingRoundTrip : TestAsync ()
pingRoundTrip = do
  finished <- lift1 once1
  let client : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
      client transport = withDriver Client transport discard $ \c => do
        _ <- probePing c (fromNano 2000000000)
        _ <- probePing c (fromNano 2000000000)
        snapshot <- connectionPingStatus c
        ensure (snapshot.probesStarted == 2 &&
                snapshot.probesAcknowledged == 2 && snapshot.probesExpired == 0)
        lift1 (putOnce1 finished ())
  let server : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
      server transport = withDriver Server transport discard $ \_ =>
        awaitOnce finished
  managedPair client server

||| Detect an unresponsive transport without waiting indefinitely for a peer ACK.
|||
pingTimeoutCheck : TestAsync ()
pingTimeoutCheck = do
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => never) (\_,_,n => pure n)
  withDriver Client transport discard $ \c => do
    result <- attempt (probePing c (fromNano 20000000))
    case result of
      Left (There (Here PingTimeout)) => pure ()
      _ => throw InvalidState
    snapshot <- connectionPingStatus c
    ensure (snapshot.probesStarted == 1 && snapshot.probesExpired == 1)
    case snapshot.lastProbe of
      ProbeExpired => pure ()
      _ => throw InvalidState

||| Retire an unresponsive idle pooled driver and replace it before use.
|||
idleKeepaliveReplacement : TestAsync ()
idleKeepaliveReplacement = do
  closedBad <- lift1 once1
  calls <- lift1 (ref1 (the Nat 0))
  opened <- lift1 (ref1 (the Nat 0))
  closed <- lift1 (ref1 (the Nat 0))
  let factory : TransportFactory Poll [NGHTTP2Error, HTTP2Error] =
        \use => do
          n <- lift1 (casupdate1 calls (\x => (S x, x)))
          case n of
            Z => do
              let bad : Transport Poll [NGHTTP2Error, HTTP2Error] =
                    MkTransport (\_ => never) (\_,_,size => pure size)
              guaranteeCase (use bad) (\_ => lift1 (putOnce1 closedBad ()))
            S _ => poolFactory opened closed use
  let policy = MkKeepaliveConfig (fromNano 1000000000) (fromNano 50000000) True
  withKeepalivePool 1 policy factory defaultDispatchLimits discard $ \pool => do
    withPooledConnection pool (\_,_ => pure ())
    awaitOnce closedBad
    sid <- withPooledConnection pool poolRequest
    ensure (sid.streamId == 1)
  count <- lift1 (read1 calls)
  openedCount <- lift1 (read1 opened)
  closedCount <- lift1 (read1 closed)
  ensure (count == 2 && openedCount == 1 && closedCount == 1)

||| A complete response through the restricted pooled stream endpoint.
|||
sharedResponse : PooledStream Poll [NGHTTP2Error, HTTP2Error]
              -> List Bits8 -> TestAsync (List Bits8)
sharedResponse stream bytes = do
  next <- withPooledStreamEvent stream $ \event => case event of
    Nothing => pure Nothing
    Just ev => case ev.metadata.kind of
      DataChunk => pure (Just (bytes ++ ev.first))
      StreamEnded => do
        ensure (ev.metadata.code == 0)
        pure (Just bytes)
      _ => pure (Just bytes)
  case next of
    Nothing => pure bytes
    Just acc => sharedResponse stream acc

||| Request headers shared by the multiplexed pool tests.
|||
sharedHeaders : List Header
sharedHeaders = [header ":method" "GET", header ":scheme" "http",
                 header ":authority" "localhost", header ":path" "/shared"]

||| Complete one request and return its physical-connection-local ID.
|||
sharedRequest : MultiplexedPool Poll [NGHTTP2Error, HTTP2Error] -> TestAsync StreamId
sharedRequest pool =
  withPooledStream pool sharedHeaders NoBody $ \stream => do
    bytes <- sharedResponse stream []
    ensure (bytes == [1,2,3])
    pure (pooledStreamId stream)

||| Cancel and join a structured test child.
|||
stopTestChild : Fiber es a -> Async Poll fs ()
stopTestChild f = do
  cancel f
  _ <- join f
  pure ()

||| Hold a lease while a second independent caller makes a request.
||| With one local slot a second physical connection must be established.
|||
sharedScale : Nat -> TestAsync ()
sharedScale local = do
  opened <- lift1 (ref1 (the Nat 0))
  closed <- lift1 (ref1 (the Nat 0))
  entered <- lift1 once1
  let limits = MkDispatchLimits local 256 262144
  withMultiplexedPool 2 (poolFactory opened closed) limits discard $ \pool => do
    let hold : TestAsync () = withPooledStream pool sharedHeaders NoBody $ \stream => do
          bytes <- sharedResponse stream []
          ensure (bytes == [1,2,3] && (pooledStreamId stream).streamId == 1)
          lift1 (putOnce1 entered ())
          never
    bracket (start hold)
      (\_ => do
        awaitOnce entered
        sid <- sharedRequest pool
        n <- lift1 (read1 opened)
        if local == 1
          then ensure (n == 2 && sid.streamId == 1)
          else ensure (n == 1 && sid.streamId == 3))
      stopTestChild
    _ <- sharedRequest pool
    pure ()
  n <- lift1 (read1 opened)
  m <- lift1 (read1 closed)
  ensure (n == m && n == (if local == 1 then 2 else 1))

||| Notify when the peer advertises a zero concurrency limit.
|||
zeroCapacitySink : Once World () -> EventSink
zeroCapacitySink zero ev t =
  case ev.metadata.kind of
    SettingReceived =>
      if ev.metadata.code == 3 && ev.metadata.auxiliary == 0
        then let () # t := putOnce1 zero () t in Right () # t
        else Right () # t
    _ => Right () # t

||| Lower the limit while a live stream exists, then raise it without closing.
||| The second request succeeds while the first remains open.
|||
changingServer : Once World () -> Once World ()
              -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
changingServer raise canceledStream transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    first <- acceptManagedStream d
    managedHeaders d first
    command c (SettingUpdate MaxConcurrentStreams 0)
    flush c
    awaitOnce raise
    command c (SettingUpdate MaxConcurrentStreams 2)
    flush c
    second <- acceptManagedStream d
    managedHeaders d second
    canceledCode <- managedEnd d first
    ensure (canceledCode == 8)
    lift1 (putOnce1 canceledStream ())
    command c (Respond second [header ":status" "200"] StreamingBody)
    command c (WriteData second [1,2,3] EndStream)
    flush c
    code <- managedEnd d second
    ensure (code == 0)
    never

||| Use a custom server for each newly opened in-memory transport.
|||
sharedFactory : (Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ())
             -> TransportFactory Poll [NGHTTP2Error, HTTP2Error]
sharedFactory server use = do
  (clientWire, serverWire) <- memoryPair
  bracket (start (server serverWire)) (\_ => use clientWire) stopTestChild

||| Verify dynamic limits, canceled waiters and cancellation of a live sibling.
|||
sharedDynamic : TestAsync ()
sharedDynamic = do
  zero <- lift1 once1
  raise <- lift1 once1
  canceledStream <- lift1 once1
  held <- lift1 once1
  entered <- lift1 once1
  withMultiplexedPool 1 (sharedFactory (changingServer raise canceledStream))
      defaultDispatchLimits (zeroCapacitySink zero) $ \pool => do
    let hold : TestAsync () = withPooledStream pool sharedHeaders NoBody $ \stream => do
          lift1 (putOnce1 held ())
          never
    let waiting : TestAsync () = withPooledStream pool sharedHeaders NoBody $ \_ =>
          throw InvalidState
    let second : TestAsync StreamId = withPooledStream pool sharedHeaders NoBody $ \stream => do
          lift1 (putOnce1 entered ())
          bytes <- sharedResponse stream []
          ensure (bytes == [1,2,3])
          pure (pooledStreamId stream)
    bracket (start hold)
      (\first => do
        awaitOnce held
        awaitOnce zero
        bracket (start waiting)
          (\f => do
            cede
            cancel f
            outcome <- join f
            case outcome of
              Canceled => pure ()
              _ => throw InvalidState)
          stopTestChild
        bracket (start second)
          (\f => do
            cede
            early <- lift1 (completedOnce1 entered)
            ensure (not early)
            lift1 (putOnce1 raise ())
            awaitOnce entered
            cancel first
            outcome <- join first
            case outcome of
              Canceled => pure ()
              _ => throw InvalidState
            awaitOnce canceledStream
            outcome <- join f
            case outcome of
              Succeeded sid => ensure (sid.streamId == 3)
              _ => throw InvalidState)
          stopTestChild)
      stopTestChild

||| Send GOAWAY with a request still in flight, then let it finish normally.
|||
sharedDrainServer : Once World ()
                 -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
sharedDrainServer release transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    sid <- acceptManagedStream d
    managedHeaders d sid
    _ <- beginDrain c
    flush c
    awaitOnce release
    command c (Respond sid [header ":status" "200"] StreamingBody)
    command c (WriteData sid [1,2,3] EndStream)
    flush c
    code <- managedEnd d sid
    ensure (code == 0)
    never

||| Shift new work to another physical connection without canceling the old RPC.
|||
sharedGoAway : TestAsync ()
sharedGoAway = do
  goaway <- lift1 once1
  release <- lift1 once1
  calls <- lift1 (ref1 (the Nat 0))
  let factory : TransportFactory Poll [NGHTTP2Error, HTTP2Error] = \use => do
        n <- lift1 (casupdate1 calls (\i => (S i, i)))
        case n of
          Z => sharedFactory (sharedDrainServer release) use
          S _ => sharedFactory poolServer use
  withMultiplexedPool 2 factory defaultDispatchLimits (loweredSink goaway) $ \pool =>
    bracket (start (sharedRequest pool))
      (\first => do
        awaitOnce goaway
        sid <- sharedRequest pool
        ensure (sid.streamId == 1)
        lift1 (putOnce1 release ())
        result <- join first
        case result of
          Succeeded id => ensure (id.streamId == 1)
          _ => throw InvalidState
        reused <- sharedRequest pool
        ensure (reused.streamId == 3)
        count <- lift1 (read1 calls)
        ensure (count == 2))
      stopTestChild

||| Stop accepting incoming bytes on the first worker after a healthy request.
||| A later keepalive timeout must retire it without leaking its physical slot.
|||
sharedUnhealthy : TestAsync ()
sharedUnhealthy = do
  blocked <- lift1 (ref1 False)
  closedBad <- lift1 once1
  calls <- lift1 (ref1 (the Nat 0))
  let factory : TransportFactory Poll [NGHTTP2Error, HTTP2Error] = \use => do
        n <- lift1 (casupdate1 calls (\i => (S i, i)))
        case n of
          Z => guaranteeCase
            (sharedFactory poolServer (\wire =>
              let read : WireBuffer -> TestAsync Bits64 = \buf => do
                    stop <- lift1 (read1 blocked)
                    if stop then never else wire.readSome buf
               in use (MkTransport read wire.writeSome)))
            (\_ => lift1 (putOnce1 closedBad ()))
          S _ => sharedFactory poolServer use
  let cfg = MkKeepaliveConfig (fromNano 1000000000) (fromNano 100000000) True
  withKeepaliveMultiplexedPool 1 cfg factory defaultDispatchLimits discard $ \pool => do
    first <- sharedRequest pool
    ensure (first.streamId == 1)
    lift1 (write1 blocked True)
    awaitOnce closedBad
    second <- sharedRequest pool
    ensure (second.streamId == 1)
  n <- lift1 (read1 calls)
  ensure (n == 2)

||| Validate non-ACK SETTINGS observation and zero-limit admission.
|||
settingsCapacityChecks : TestAsync ()
settingsCapacityChecks = do
  life <- lift1 newLifecycle
  initial <- lift1 (lifecycleStatus life)
  ensure (streamCapacity 32 initial == 0)
  let setting = MkOwnedEvent (MkEvent SettingReceived 0 SettingsFrame 0 3 7 0 0) [] []
  lift1 (observeSettings life setting)
  let ack = MkOwnedEvent (MkEvent FrameReceived 0 SettingsFrame 1 0 0 0 0) [] []
  lift1 (observeSettings life ack)
  before <- lift1 (lifecycleStatus life)
  ensure (not before.peerSettingsReceived)
  lift1 (observeSettings life (synthetic 0 FrameReceived SettingsFrame []))
  after <- lift1 (lifecycleStatus life)
  ensure (streamCapacity 32 after == 7 && streamCapacity 4 after == 4)
  let zero = MkOwnedEvent (MkEvent SettingReceived 0 SettingsFrame 0 3 0 0 0) [] []
  lift1 (observeSettings life zero)
  final <- lift1 (lifecycleStatus life)
  ensure (streamCapacity 32 final == 0 && permitsNewStreams final)

||| Check that withdrawal and queue limits use one ticket per stream.
|||
writeQueueChecks : TestAsync ()
writeQueueChecks = do
  first <- lift1 (newWriteTicket (WaitBody (MkStreamId 1)))
  duplicate <- lift1 (newWriteTicket (WaitBody (MkStreamId 1)))
  initial <- lift1 (admitWrite [] first)
  queued <- lift1 (admitWrite initial duplicate)
  ensure (length queued == 1)
  rejected <- lift1 (peekOnce1 (writeReply duplicate))
  case rejected of
    Just (WriteRejected (OutboundWriteInProgress 1)) => pure ()
    _ => throw InvalidState
  lift1 (withdrawWrite first)
  replacement <- lift1 (newWriteTicket (WaitBody (MkStreamId 1)))
  next <- lift1 (admitWrite queued replacement)
  ensure (length next == 1)
  full <- fill 255 next
  ensure (length full == 256)
  extra <- lift1 (newWriteTicket (WaitBody (MkStreamId 999)))
  stillFull <- lift1 (admitWrite full extra)
  ensure (length stillFull == 256)
  rejected <- lift1 (peekOnce1 (writeReply extra))
  case rejected of
    Just (WriteRejected OutboundQueueFull) => pure ()
    _ => throw InvalidState
  where
    ||| Fill the remaining queue with distinct stream IDs.
    |||
    fill : Nat -> List WriteTicket -> TestAsync (List WriteTicket)
    fill Z entries = pure entries
    fill (S n) entries = do
      ticket <- lift1 (newWriteTicket (WaitBody (MkStreamId (cast (n + 2)))))
      queued <- lift1 (admitWrite entries ticket)
      fill n queued

||| Notify after the small peer stream window has been advertised.
|||
smallWindowSink : Once World () -> EventSink
smallWindowSink ready ev t = case ev.metadata.kind of
  SettingReceived =>
    if ev.metadata.code == 4 && ev.metadata.auxiliary == 8
      then let () # t := putOnce1 ready () t in Right () # t
      else Right () # t
  _ => Right () # t

||| Consume request DATA and the terminating request trailer.
|||
requestTrailers : ManagedDispatcher Server -> StreamId -> List Bits8
               -> Bool -> TestAsync (List Bits8, Bool)
requestTrailers d sid bytes seen = do
  (acc, trailer, done) <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case ev.metadata.kind of
      DataChunk => pure (bytes ++ ev.first, seen, False)
      HeaderField => pure (bytes,
        seen || (ev.first == [120,45,101,110,100] && ev.second == [121,101,115]), False)
      FrameReceived => case ev.metadata.frame of
        HeadersFrame => pure (bytes, seen, True)
        _ => pure (bytes, seen, False)
      _ => pure (bytes, seen, False)
  if done then pure (acc, trailer) else requestTrailers d sid acc trailer

||| Accept a short request terminated by DATA END_STREAM.
|||
requestDataEnd : ManagedDispatcher Server -> StreamId -> List Bits8
              -> TestAsync (List Bits8)
requestDataEnd d sid bytes = do
  (acc, done) <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case ev.metadata.kind of
      DataChunk => pure (bytes ++ ev.first, False)
      FrameReceived => case ev.metadata.frame of
        DataFrame => pure (bytes, ev.metadata.flags `mod` 2 == 1)
        _ => pure (bytes, False)
      _ => pure (bytes, False)
  if done then pure acc else requestDataEnd d sid acc

||| Hold first-stream credit while completing an unrelated second stream.
||| The first stream can resume only when its queued DATA is consumed.
|||
backpressureServer : Once World ()
                  -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
backpressureServer allowFirst transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    command c (SettingUpdate InitialWindowSize 8)
    flush c
    first <- acceptManagedStream d
    second <- acceptManagedStream d
    managedHeaders d first
    managedHeaders d second
    short <- requestDataEnd d second []
    ensure (short == [7,8,9])
    command c (Respond second [header ":status" "200"] StreamingBody)
    finishBodyAsync c second BeforeTrailers
    submitTrailersAsync c second [header "x-end" "yes"]
    flush c
    code <- managedEnd d second
    ensure (code == 0)
    awaitOnce allowFirst
    (bytes, trailer) <- requestTrailers d first [] False
    ensure (bytes == Data.List.replicate 16 1 ++ [2,3] && trailer)
    command c (Respond first [header ":status" "200"] NoBody)
    flush c
    code <- managedEnd d first
    ensure (code == 0)

||| Exercise blocked writes, nonblocking sibling scheduling and cancellation.
||| The canceled fragment must never be staged when WINDOW_UPDATE arrives.
|||
backpressureClient : Once World ()
                  -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
backpressureClient allowFirst transport = do
  window <- lift1 once1
  committed <- lift1 once1
  entered <- lift1 once1
  withManagedDriver Client transport defaultDispatchLimits (smallWindowSink window) $ \c,d => do
    awaitOnce window
    first <- openManagedStream c d sharedHeaders StreamingBody
    second <- openManagedStream c d sharedHeaders StreamingBody
    empty <- attempt (the (TestAsync ()) (writeDataBytesAsync c first BS.empty MoreData))
    case empty of
      Left (Here InvalidArgument) => pure ()
      _ => throw InvalidState
    oversized <- attempt (the (TestAsync ())
      (writeDataBytesAsync c first (BS.replicate 16385 0) MoreData))
    case oversized of
      Left (Here ResourceLimit) => pure ()
      _ => throw InvalidState
    writeDataBytesAsync c first (BS.replicate 16 1) MoreData
    let blocked : TestAsync () = do
          lift1 (putOnce1 entered ())
          writeDataChunksAsync c first [BS.singleton 99, BS.singleton 100] MoreData
          lift1 (putOnce1 committed ())
    bracket (start blocked)
      (\f => do
        awaitOnce entered
        writeDataAsync c second [7,8,9] EndStream
        response <- managedResponse d second []
        ensure (null response)
        staged <- lift1 (completedOnce1 committed)
        ensure (not staged)
        cancel f
        result <- join f
        case result of
          Canceled => pure ()
          _ => throw InvalidState)
      stopTestChild
    lift1 (putOnce1 allowFirst ())
    writeDataAsync c first [2,3] MoreData
    finishBodyAsync c first BeforeTrailers
    awaitTrailersWritable c first
    submitTrailersAsync c first [header "x-end" "yes"]
    response <- managedResponse d first []
    ensure (null response)

||| Run the real two-stream backpressure scenario over short-write transports.
|||
backpressureRoundTrip : TestAsync ()
backpressureRoundTrip = do
  allowFirst <- lift1 once1
  managedPair (backpressureClient allowFirst) (backpressureServer allowFirst)

||| Serve a pooled request with a small receive window and trailing metadata.
|||
pooledWriteServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
pooledWriteServer transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    command c (SettingUpdate InitialWindowSize 8)
    flush c
    sid <- acceptManagedStream d
    managedHeaders d sid
    (bytes, trailer) <- requestTrailers d sid [] False
    ensure (bytes == Data.List.replicate 16 1 ++ [2,3] && trailer)
    command c (Respond sid [header ":status" "200"] StreamingBody)
    writeDataAsync c sid [4,5,6] EndStream
    flush c
    code <- managedEnd d sid
    ensure (code == 0)
    never

||| Validate pooled streaming without BodyReady polling or explicit flushing.
|||
pooledWriteChecks : TestAsync ()
pooledWriteChecks = do
  ready <- lift1 once1
  withMultiplexedPool 1 (sharedFactory pooledWriteServer)
      defaultDispatchLimits (smallWindowSink ready) $ \pool =>
    withPooledStream pool sharedHeaders StreamingBody $ \stream => do
      awaitOnce ready
      awaitPooledBodyWritable stream
      writePooledData stream (Data.List.replicate 16 1) MoreData
      writePooledDataChunks stream [BS.empty, BS.take 2 (BS.drop 1 (BS.pack [99,2,3,98]))] MoreData
      finishPooledBody stream BeforeTrailers
      sendPooledTrailers stream [header "x-end" "yes"]
      bytes <- sharedResponse stream []
      ensure (bytes == [4,5,6])

||| Notify when the peer raises only its per-stream flow-control window.
|||
largeWindowSink : Once World () -> Once World Bits32 -> EventSink
largeWindowSink ready closed ev t = case ev.metadata.kind of
  SettingReceived =>
    if ev.metadata.code == 4 && ev.metadata.auxiliary == 131072
      then let () # t := putOnce1 ready () t in Right () # t
      else Right () # t
  StreamEnded => let () # t := putOnce1 closed ev.metadata.code t in Right () # t
  _ => Right () # t

||| Count DATA without consuming it until the connection window is exhausted.
|||
connectionWindowSink : Once World Int32 -> Ref World Nat -> Deferred World ()
                    -> Once World () -> EventSink
connectionWindowSink received count full ended ev t =
  case (ev.metadata.kind, ev.metadata.frame) of
    (FrameReceived, HeadersFrame) =>
      let () # t := putOnce1 received ev.metadata.stream t in Right () # t
    (DataChunk, _) =>
      let nbytes # t := casupdate1 count (\n =>
                let next = n + OwnedEvent.firstSize ev in (next, next)) t
       in if nbytes == 65535
            then let () # t := putDeferred1 full () t in Right () # t
            else Right () # t
    (FrameReceived, DataFrame) =>
      if ev.metadata.flags `mod` 2 == 1
        then let () # t := putOnce1 ended () t in Right () # t
        else Right () # t
    _ => Right () # t

||| Keep the stream window large while withholding connection credit.
|||
connectionWindowServer : Deferred World () -> Once World ()
                      -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
connectionWindowServer full allow transport = do
  received <- lift1 once1
  ended <- lift1 once1
  count <- lift1 (ref1 (the Nat 0))
  withDriver Server transport (connectionWindowSink received count full ended) $ \c => do
    command c (SettingUpdate InitialWindowSize 131072)
    flush c
    sid <- MkStreamId <$> awaitOnce received
    await full
    awaitOnce allow
    command c (Consume sid 65535)
    awaitOnce ended
    size <- lift1 (read1 count)
    ensure (size == 65537)
    command c (Consume sid 2)
    command c (Respond sid [header ":status" "200"] NoBody)
    flush c

||| Fill the 65535-byte connection window, then await a credit update.
||| The fifth write cannot stage while the fourth still retains one byte.
|||
connectionWindowClient : Deferred World () -> Once World ()
                      -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
connectionWindowClient full allow transport = do
  ready <- lift1 once1
  ended <- lift1 once1
  started <- lift1 once1
  committed <- lift1 once1
  withDriver Client transport (largeWindowSink ready ended) $ \c => do
    awaitOnce ready
    sid <- command c (OpenRequest sharedHeaders StreamingBody)
    let chunk = BS.replicate 16384 (the Bits8 1)
    writeDataBytesAsync c sid chunk MoreData
    writeDataBytesAsync c sid chunk MoreData
    writeDataBytesAsync c sid chunk MoreData
    writeDataBytesAsync c sid chunk MoreData
    let fifth : TestAsync () = do
          lift1 (putOnce1 started ())
          writeDataAsync c sid [2] EndStream
          lift1 (putOnce1 committed ())
    bracket (start fifth)
      (\f => do
        awaitOnce started
        await full
        writable <- command c (BodyReady sid)
        staged <- lift1 (completedOnce1 committed)
        ensure (not writable && not staged)
        lift1 (putOnce1 allow ())
        recover !(join f))
      stopTestChild
    code <- awaitOnce ended
    ensure (code == 0)

||| Verify connection-level backpressure independently of stream-window credit.
|||
connectionWindowChecks : TestAsync ()
connectionWindowChecks = do
  full <- lift1 deferred1
  allow <- lift1 once1
  managedPairSized 4096 (connectionWindowClient full allow)
                        (connectionWindowServer full allow)

||| Reset a stream whose producer is blocked and serve a later request.
|||
resetWriteServer : Once World ()
                -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
resetWriteServer reset transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    command c (SettingUpdate InitialWindowSize 8)
    flush c
    sid <- acceptManagedStream d
    managedHeaders d sid
    awaitOnce reset
    command c (Reset sid Cancel)
    flush c
    code <- managedEnd d sid
    ensure (code == 8)
    next <- acceptManagedStream d
    managedHeaders d next
    command c (Respond next [header ":status" "200"] NoBody)
    flush c
    code <- managedEnd d next
    ensure (code == 0)

||| A pending writer must fail when its stream is reset, not wait forever.
|||
resetWriteClient : Once World ()
                -> Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
resetWriteClient reset transport = do
  ready <- lift1 once1
  entered <- lift1 once1
  withManagedDriver Client transport defaultDispatchLimits (smallWindowSink ready) $ \c,d => do
    awaitOnce ready
    sid <- openManagedStream c d sharedHeaders StreamingBody
    writeDataAsync c sid (Data.List.replicate 16 1) MoreData
    let blocked : TestAsync () = do
          lift1 (putOnce1 entered ())
          writeDataAsync c sid [2] EndStream
    bracket (start blocked)
      (\f => do
        awaitOnce entered
        lift1 (putOnce1 reset ())
        outcome <- join f
        case outcome of
          Error (Here InvalidState) => pure ()
          _ => throw InvalidState)
      stopTestChild
    code <- managedEnd d sid
    ensure (code == 8)
    next <- openManagedStream c d sharedHeaders NoBody
    bytes <- managedResponse d next []
    ensure (null bytes)

||| Verify stream-reset wakeups without terminating other future requests.
|||
resetWriteChecks : TestAsync ()
resetWriteChecks = do
  reset <- lift1 once1
  managedPair (resetWriteClient reset) (resetWriteServer reset)

||| Transport failure must not strand a pending writer during driver teardown.
|||
closedWriteChecks : TestAsync ()
closedWriteChecks = do
  failWrite <- lift1 once1
  entered <- lift1 once1
  let transport : Transport Poll [NGHTTP2Error, HTTP2Error] =
        MkTransport (\_ => never) (\_,_,_ => awaitOnce failWrite)
  result <- attempt (the (TestAsync ())
    (withDriver Client transport discard $ \c => do
      sid <- command c (OpenRequest sharedHeaders StreamingBody)
      writeDataAsync c sid [1] MoreData
      let blocked : TestAsync () = do
            lift1 (putOnce1 entered ())
            writeDataAsync c sid [2] EndStream
      bracket (start blocked)
        (\_ => do
          awaitOnce entered
          lift1 (putOnce1 failWrite 0)
          never)
        stopTestChild))
  case result of
    Left (There (Here (InvalidWriteCount 0 _))) => pure ()
    _ => throw InvalidState

||| Read initial request headers in a supervised handler.
|||
serverRequestHeaders : ServerStream Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
serverRequestHeaders stream = do
  ready <- withServerStreamEvent stream $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (FrameReceived, HeadersFrame) => pure True
      (StreamEnded, _) => throw InvalidState
      _ => pure False
  if ready then pure () else serverRequestHeaders stream

||| Verify capacity, stream-local failure and in-flight response completion.
|||
serverAdmissionChecks : TestAsync ()
serverAdmissionChecks = do
  (clientTransport, serverTransport) <- memoryPair
  entered <- lift1 deferred1
  proceed <- lift1 deferred1
  let handler : ServerStream Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
      handler stream = do
        serverRequestHeaders stream
        if (serverStreamId stream).streamId == 1
          then throw InvalidState
          else do
            lift1 (putDeferred1 entered ())
            await proceed
            respondServer stream [header ":status" "200"] StreamingBody
            writeServerDataChunks stream [BS.pack [1,2], BS.empty, BS.singleton 3] BeforeTrailers
            sendServerTrailers stream [header "grpc-status" "0"]
  let cfg : ServerConfig = {maxConnections := 1} defaultServerConfig
  withHTTP2Server cfg handler $ \supervisor => do
    accepted <- tryServeConnection supervisor (\use => use serverTransport)
    ticket <- case accepted of
      ConnectionAccepted ticket => pure ticket
      _ => throw InvalidState
    rejected <- tryServeConnection supervisor (\_ => throw InvalidState)
    case rejected of
      ConnectionLimitReached => pure ()
      _ => throw InvalidState
    withManagedDriver Client clientTransport defaultDispatchLimits discard $ \c,d => do
      let headers = [header ":method" "GET", header ":scheme" "http",
                     header ":authority" "localhost", header ":path" "/"]
      a <- openManagedStream c d headers NoBody
      b <- openManagedStream c d headers NoBody
      await entered
      failed <- managedEnd d a
      ensure (failed == errorCode Cancel)
      bracket (start (shutdownServer supervisor)) (\f => do
        goaway <- awaitPeerGoAway c
        ensure (goaway.wireError == 0 && goaway.lastStreamId == b.streamId)
        after <- tryServeConnection supervisor (\_ => throw InvalidState)
        case after of
          ServerDraining => pure ()
          _ => throw InvalidState
        lift1 (putDeferred1 proceed ())
        bytes <- managedResponse d b []
        ensure (bytes == [1,2,3])
        recover !(join f)) cancel
    recover !(awaitServerConnection ticket)

||| Verify an establishing connection occupies a permit and is force-joined.
|||
serverStartupChecks : TestAsync ()
serverStartupChecks = do
  started <- lift1 deferred1
  stopped <- lift1 deferred1
  let cfg : ServerConfig = {maxConnections := 1, drainGrace := fromNano 20000000}
                         defaultServerConfig
  withHTTP2Server cfg (\_ => pure ()) $ \supervisor => do
    admission <- tryServeConnection supervisor (\_ =>
      guarantee (lift1 (putDeferred1 started ()) >> never)
                (lift1 (putDeferred1 stopped ())))
    ticket <- the (TestAsync (ServerTicket [NGHTTP2Error, HTTP2Error])) $
      case admission of
        ConnectionAccepted ticket => pure ticket
        _ => throw InvalidState
    await started
    shutdownServer supervisor
    await stopped
    outcome <- awaitServerConnection ticket
    case outcome of
      Canceled => pure ()
      _ => throw InvalidState

||| Verify that an idle connection receives a graceful GOAWAY.
|||
serverIdleChecks : TestAsync ()
serverIdleChecks = do
  (clientTransport, serverTransport) <- memoryPair
  let cfg : ServerConfig = {maxConnections := 1, maxConnectionIdle := Just (fromNano 50000000)}
                           defaultServerConfig
  withHTTP2Server cfg (\_ => pure ()) $ \supervisor => do
    accepted <- tryServeConnection supervisor (\use => use serverTransport)
    ticket <- case accepted of
      ConnectionAccepted ticket => pure ticket
      _ => throw InvalidState
    withDriver Client clientTransport discard $ \c => do
      info <- awaitPeerGoAway c
      ensure (info.wireError == 0 && info.lastStreamId == 0)
      recover !(awaitServerConnection ticket)
    replacement <- tryServeConnection supervisor (\_ => pure ())
    case replacement of
      ConnectionAccepted next => recover !(awaitServerConnection next)
      _ => throw InvalidState

||| Excessive unsolicited PINGs cause an error GOAWAY and close only that connection.
|||
serverPingChecks : TestAsync ()
serverPingChecks = do
  (clientTransport, serverTransport) <- memoryPair
  let cfg : ServerConfig = {peerPingPolicy := Just (MkPeerPingPolicy (fromNano 10000000000) 0)}
                           defaultServerConfig
  withHTTP2Server cfg (\_ => pure ()) $ \supervisor => do
    admission <- tryServeConnection supervisor (\use => use serverTransport)
    ticket <- case admission of
      ConnectionAccepted ticket => pure ticket
      _ => throw InvalidState
    withDriver Client clientTransport discard $ \c => do
      _ <- probePing c (fromNano 3000000000)
      command c (Ping [1,2,3,4,5,6,7,8])
      info <- awaitPeerGoAway c
      ensure (info.wireError == errorCode EnhanceYourCalm)
      result <- the (TestAsync (Outcome [NGHTTP2Error, HTTP2Error] ()))
                    (awaitServerConnection ticket)
      case result of
        Error (There (Here ExcessivePeerPings)) => pure ()
        _ => throw InvalidState

||| A blocked handler must not delay a sibling on the same connection.
||| A failed transport factory must not tear down the healthy connection.
|||
serverConcurrentChecks : TestAsync ()
serverConcurrentChecks = do
  (clientTransport, serverTransport) <- memoryPair
  entered <- lift1 deferred1
  proceed <- lift1 deferred1
  let handler : ServerStream Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
      handler stream = do
        serverRequestHeaders stream
        if (serverStreamId stream).streamId == 1
          then do
            lift1 (putDeferred1 entered ())
            await proceed
          else pure ()
        respondServer stream [header ":status" "200"] NoBody
  let cfg : ServerConfig = {maxConnections := 2} defaultServerConfig
  withHTTP2Server cfg handler $ \supervisor => do
    live <- tryServeConnection supervisor (\use => use serverTransport)
    ticket <- case live of
      ConnectionAccepted ticket => pure ticket
      _ => throw InvalidState
    failed <- tryServeConnection supervisor (\_ => throw InvalidState)
    case failed of
      ConnectionAccepted bad => do
        outcome <- the (TestAsync (Outcome [NGHTTP2Error, HTTP2Error] ()))
                       (awaitServerConnection bad)
        case outcome of
          Error (Here InvalidState) => pure ()
          _ => throw InvalidState
      _ => throw InvalidState
    withManagedDriver Client clientTransport defaultDispatchLimits discard $ \c,d => do
      let headers = [header ":method" "GET", header ":scheme" "http",
                     header ":authority" "localhost", header ":path" "/"]
      a <- openManagedStream c d headers NoBody
      await entered
      b <- openManagedStream c d headers NoBody
      ensure (!(managedResponse d b []) == [])
      lift1 (putDeferred1 proceed ())
      ensure (!(managedResponse d a []) == [])
      bracket (start (shutdownServer supervisor)) (\f => do
        info <- awaitPeerGoAway c
        ensure (info.wireError == 0)
        recover !(join f)) cancel
      recover !(awaitServerConnection ticket)

||| Age-based retirement sends GOAWAY, then cancels an unfinished request.
|||
serverAgeChecks : TestAsync ()
serverAgeChecks = do
  (clientTransport, serverTransport) <- memoryPair
  entered <- lift1 deferred1
  finalized <- lift1 deferred1
  let handler : ServerStream Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
      handler stream = do
        serverRequestHeaders stream
        guarantee (lift1 (putDeferred1 entered ()) >> never)
                  (lift1 (putDeferred1 finalized ()))
  let cfg : ServerConfig = {maxConnectionAge := Just (fromNano 500000000),
                            drainGrace := fromNano 100000000} defaultServerConfig
  withHTTP2Server cfg handler $ \supervisor => do
    accepted <- tryServeConnection supervisor (\use => use serverTransport)
    ticket <- case accepted of
      ConnectionAccepted ticket => pure ticket
      _ => throw InvalidState
    withManagedDriver Client clientTransport defaultDispatchLimits discard $ \c,d => do
      let headers = [header ":method" "GET", header ":scheme" "http",
                     header ":authority" "localhost", header ":path" "/"]
      sid <- openManagedStream c d headers NoBody
      await entered
      info <- awaitPeerGoAway c
      ensure (info.wireError == 0 && info.lastStreamId == sid.streamId)
      result <- the (TestAsync (Outcome [NGHTTP2Error, HTTP2Error] ()))
                    (awaitServerConnection ticket)
      case result of
        Error (There (Here ServerDrainTimeout)) => pure ()
        _ => throw InvalidState
      await finalized

||| Decode all complete messages in one supplied slice.
|||
checkSlice : MessageDecoder -> ByteString -> List (Bool, Nat, Bits8)
          -> TestAsync (MessageDecoder, List (Bool, Nat, Bits8))
checkSlice decoder input expected =
  case decodeMessage decoder input of
    Left _ => throw InvalidState
    Right (NeedInput next) => pure (next, expected)
    Right (MessageReady msg next rest) =>
      case expected of
        [] => throw InvalidState
        (flag, n, byte) :: more => do
          let bytes = messageBytes msg
          ensure (messageCompressed msg == flag && messageSize msg == n)
          ensure (BS.length bytes == n && BS.all (== byte) bytes)
          checkSlice next rest more

||| Feed each chunk independently, carrying only partial-message state.
|||
checkSlices : MessageDecoder -> List ByteString -> List (Bool, Nat, Bits8)
           -> TestAsync ()
checkSlices decoder [] expected = do
  ensure (null expected)
  case finishDecoder decoder of
    Right () => pure ()
    Left _ => throw InvalidState
checkSlices decoder (chunk :: rest) expected = do
  (next, pending) <- checkSlice decoder chunk expected
  checkSlices next rest pending

||| Split a small fixture at every byte boundary, including header boundaries.
|||
checkBoundaries : Nat -> ByteString -> List (Bool, Nat, Bits8) -> TestAsync ()
checkBoundaries Z wire expected =
  checkSlices (newMessageDecoder 32) [wire] expected
checkBoundaries (S n) wire expected = do
  checkSlices (newMessageDecoder 32) [BS.take (S n) wire, BS.drop (S n) wire] expected
  checkBoundaries n wire expected

||| Check empty, compressed, coalesced, sliced and malformed envelopes.
|||
framingChecks : TestAsync ()
framingChecks = do
  let wire = BS.pack [0,0,0,0,3,9,9,9,1,0,0,0,0,0,0,0,0,2,255,255]
  let expected : List (Bool, Nat, Bits8) = [(False,3,9),(True,0,0),(False,2,255)]
  checkBoundaries (BS.length wire) wire expected
  checkSlices (newMessageDecoder 32) [BS.empty, wire, BS.empty] expected
  checkSlices (newMessageDecoderWithLimits 0 0) [BS.pack [0,0,0,0,0]] [(False,0,0)]
  checkSlices (newMessageDecoder 32) (map BS.singleton (BS.unpack wire)) expected
  case decodeMessage (newMessageDecoder 32) (BS.pack [2]) of
    Left (InvalidCompressionFlag 2) => pure ()
    _ => throw InvalidState
  case decodeMessage (newMessageDecoder 32) (BS.pack [0,255,255,255,255]) of
    Left (MessageTooLarge n 32) => ensure (n == 4294967295)
    _ => throw InvalidState
  case decodeMessage (newMessageDecoder 32) (BS.pack [0,0,0]) of
    Right (NeedInput d) => case finishDecoder d of
      Left (TruncatedMessageHeader 3) => pure ()
      _ => throw InvalidState
    _ => throw InvalidState
  case decodeMessage (newMessageDecoder 32) (BS.pack [0,0,0,0,4,7]) of
    Right (NeedInput d) => case finishDecoder d of
      Left (TruncatedMessageBody 3) => pure ()
      _ => throw InvalidState
    _ => throw InvalidState
  case decodeMessage (newMessageDecoderWithLimits 32 1) (BS.pack [0,0,0,0,2,7]) of
    Right (NeedInput d) => case decodeMessage d (BS.singleton 7) of
      Left (TooManyMessageSlices 1) => pure ()
      _ => throw InvalidState
    _ => throw InvalidState
  let msg = binaryMessage False [BS.empty, BS.drop 1 (BS.pack [0,9,9,9])]
  case encodeMessage 2 msg of
    Left (MessageTooLarge 3 2) => pure ()
    _ => throw InvalidState
  case encodeMessage 3 msg of
    Right chunks => checkSlices (newMessageDecoder 3) chunks [(False,3,9)]
    Left _ => throw InvalidState

||| Read payloads incrementally within their managed event leases.
||| The decoder retains views independently of the native event queue.
|||
framedRequest : ManagedDispatcher Server -> StreamId -> MessageDecoder
             -> List (Bool, Nat, Bits8) -> TestAsync ()
framedRequest d sid decoder expected = do
  (next, pending, ended) <- withStreamEvent d sid $ \event => case event of
    Nothing => throw InvalidState
    Just ev => case ev.metadata.kind of
      DataChunk => do
        (next, pending) <- checkSlice decoder ev.firstBytes expected
        pure (next, pending, False)
      FrameReceived => case ev.metadata.frame of
        DataFrame => pure (decoder, expected, ev.metadata.flags `mod` 2 == 1)
        _ => pure (decoder, expected, False)
      _ => pure (decoder, expected, False)
  if ended
    then checkSlices next [] pending
    else framedRequest d sid next pending

||| Consume a message spanning provider fragments, then acknowledge it.
|||
framedServer : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
framedServer transport =
  withManagedDriver Server transport defaultDispatchLimits discard $ \c,d => do
    sid <- acceptManagedStream d
    managedHeaders d sid
    framedRequest d sid (newMessageDecoder 40000) [(False,33001,77),(True,0,0)]
    command c (Respond sid [header ":status" "200"] NoBody)
    flush c
    ensure (!(managedEnd d sid) == 0)

||| Stage a header and large nonzero-offset payload without concatenation.
|||
framedClient : Transport Poll [NGHTTP2Error, HTTP2Error] -> TestAsync ()
framedClient transport =
  withManagedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    sid <- openManagedStream c d sharedHeaders StreamingBody
    let msg = binaryMessage False [BS.drop 5 (BS.replicate 33006 77)]
    case encodeMessage 40000 msg of
      Left _ => throw InvalidState
      Right chunks => writeDataChunksAsync c sid chunks MoreData
    case encodeMessage 40000 (binaryMessage True []) of
      Left _ => throw InvalidState
      Right chunks => writeDataChunksAsync c sid (chunks ++ [BS.empty]) EndStream
    ensure (null !(managedResponse d sid []))

||| Exercise real HTTP/2 fragmentation and incremental managed consumption.
|||
framedRoundTrip : TestAsync ()
framedRoundTrip = managedPairSized 1024 framedClient framedServer

||| Simulate gather short writes, including progress across a slice boundary.
||| The underlying bounded transport may accept fewer than the requested bytes.
|||
testGatherTransport : Ref World Nat -> Transport Poll [NGHTTP2Error, HTTP2Error]
                   -> Transport Poll [NGHTTP2Error, HTTP2Error]
testGatherTransport calls transport = MkGatherTransport transport.readSome transport.writeSome
  (\a, ao, an, b, bo, bn => do
    lift1 (casupdate1 calls (\n => (S n, ())))
    first <- transport.writeSome a ao an
    if first < an
      then pure first
      else do
        second <- transport.writeSome b bo (min bn 3)
        pure (first + second))

||| Exercise the two-buffer handoff with deterministically short gather writes.
|||
framedGatherRoundTrip : TestAsync ()
framedGatherRoundTrip = do
  (c,s) <- memoryPairSized 1024
  calls <- lift1 (ref1 (the Nat 0))
  runManagedPair (testGatherTransport calls c) (testGatherTransport calls s)
    framedClient framedServer
  ensure (!(lift1 (read1 calls)) > 0)

||| Run reproducible malformed-message cases with a diagnostic case index.
|||
fuzzMessages : Nat -> TestAsync ()
fuzzMessages cases =
  case framingFuzz cases 1211254362 of
    Nothing => liftIO (putStrLn ("PASS: binary framing fuzz cases=" ++ show cases))
    Just i => do
      liftIO (putStrLn ("FAIL: binary framing fuzz case=" ++ show i ++ " seed=1211254362"))
      throw InvalidState

||| Run an asynchronous test action and report typed failures.
|||
runTests : TestAsync () -> IO ()
runTests checks = simpleApp $ do
  result <- attempt checks
  case result of
    Right () => liftIO (putStrLn "PASS: nghttp2 asynchronous driver tests")
    Left (Here e) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (Here e)) =>
      liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)

||| Run the asynchronous HTTP/2 tests through the POSIX event loop.
|||
main : IO ()
main = do
  args <- getArgs
  case drop 1 args of
    ["--framing-fuzz", count] => case parsePositive {a = Nat} count of
      Just (S n) => runTests (fuzzMessages (S n))
      _ => exitFailure
    [] => runTests $ do
      fuzzMessages 3000
      framingChecks
      framedRoundTrip
      framedGatherRoundTrip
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
      managedCapacity
      lifecycleChecks
      gracefulRoundTrip
      cutoffRoundTrip
      gracefulEOF
      unexpectedEOF
      poolRoundTrip
      poolStartupFailure
      pingTrackerChecks
      pingRoundTrip
      pingTimeoutCheck
      idleKeepaliveReplacement
      settingsCapacityChecks
      sharedScale 2
      sharedScale 1
      sharedDynamic
      sharedGoAway
      sharedUnhealthy
      writeQueueChecks
      backpressureRoundTrip
      pooledWriteChecks
      connectionWindowChecks
      resetWriteChecks
      closedWriteChecks
      serverAdmissionChecks
      serverStartupChecks
      serverIdleChecks
      serverPingChecks
      serverConcurrentChecks
      serverAgeChecks
    _ => putStrLn "Unknown async test option" >> exitFailure
