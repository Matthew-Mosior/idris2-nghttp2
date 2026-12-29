module Network.HTTP2.Connection

import Data.C.Array
import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
import Network.HTTP2.Command
import Network.HTTP2.Error
import Network.HTTP2.Event
import public Network.HTTP2.Health
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Internal.Lifecycle
import Network.HTTP2.Internal.Outbound
import Network.HTTP2.Internal.Ping
import public Network.HTTP2.Lifecycle
import Network.HTTP2.Transport
import System.NGHTTP2.Session

%default covering

||| A command can be rejected by the connection gate or the native session.
|||
data CommandResult a
  = AdmissionFailure HTTP2Error
  | NativeResult (Either NGHTTP2Error a)

||| The session owner's inbox.
||| Input transfers temporary access to the reader's fixed buffer.
||| Written transfers temporary access to all output buffers back to the owner.
|||
data Message : Role -> Type where
  Input : Bits64 -> Message role
  Written : Message role
  EndOfInput : Message role
  Invoke : Command role a -> Once World (CommandResult a)
        -> Message role
  ScheduleWrite : WriteTicket -> Message role
  StartDrain : StreamError -> Once World (CommandResult GoAwayInfo) -> Message role
  Flush : Once World (Either HTTP2Error ()) -> Message role

||| An opaque, scoped command endpoint.
||| The handle contains no native session or foreign buffer.
|||
export
data Connection : Role -> Type -> List Type -> Type where
  MkConnection : Lifecycle
              -> PingTracker
              -> (Message role -> Async e es ())
              -> Connection role e es

||| Check the shared connection liveness gate.
|||
ensureOpen : Has HTTP2Error es => Connection role e es -> Async e es ()
ensureOpen (MkConnection life _ _) = do
  ok <- lift1 (lifecycleOpen life)
  if ok then pure () else throw DriverClosed

||| Inspect the current connection state, including after scope exit.
|||
export
connectionStatus : Connection role e es -> Async e es ConnectionStatus
connectionStatus (MkConnection life _ _) = lift1 (lifecycleStatus life)

||| Read capacity and lifecycle with their exact change notification.
|||
export
watchConnection : Connection role e es -> Async e es (ConnectionStatus, Deferred World ())
watchConnection (MkConnection life _ _) = lift1 (watchLifecycle life)

||| Propagate either the admission decision or the native result.
|||
resolveCommand : Has HTTP2Error es => Has NGHTTP2Error es
              => CommandResult a -> Async e es a
resolveCommand (AdmissionFailure err) = throw err
resolveCommand (NativeResult (Left err)) = throw err
resolveCommand (NativeResult (Right val)) = pure val

||| Protect the correlated probe namespace from raw application PINGs.
|||
reservedCommand : Command role a -> Bool
reservedCommand (Ping payload) = reservedPayload payload
reservedCommand _ = False

||| Submit one bounded command and wait for its typed result.
||| Cancellation of the waiter does not retract a command already queued.
||| A successful result means native acceptance, never peer delivery.
||| Use only inside the structured withDriver callback.
|||
export
command : Has HTTP2Error es => Has NGHTTP2Error es
       => Connection role e es -> Command role a -> Async e es a
command c@(MkConnection _ _ post) cmd = do
  ensureOpen c
  if reservedCommand cmd then throw ReservedPingPayload else pure ()
  if admissible cmd then pure () else throw ResourceLimit
  reply <- lift1 once1
  post (Invoke cmd reply)
  result <- awaitOnce reply
  resolveCommand result

||| Wait until currently serializable output has been accepted by transport.
||| Flow-control-blocked or deferred DATA may still remain in nghttp2.
||| Only one flush may be pending, and the caller still owns transport close.
|||
export
flush : Has HTTP2Error es => Connection role e es -> Async e es ()
flush c@(MkConnection _ _ post) = do
  ensureOpen c
  reply <- lift1 once1
  post (Flush reply)
  result <- awaitOnce reply
  case result of
    Left err => throw err
    Right () => pure ()

||| Begin owner-serialized draining with a supplied wire error.
||| Repeated requests preserve the first cutoff and error.
|||
export
beginDrainWithError : Has HTTP2Error es => Has NGHTTP2Error es
                   => Connection role e es -> StreamError -> Async e es GoAwayInfo
beginDrainWithError c@(MkConnection _ _ post) err = do
  ensureOpen c
  reply <- lift1 once1
  post (StartDrain err reply)
  result <- awaitOnce reply
  resolveCommand result

||| Begin graceful shutdown on the native owner.
||| The cutoff covers the last processed and any already admitted peer streams.
||| Repeated calls retain the existing local cutoff and do not queue another frame.
|||
export
beginDrain : Has HTTP2Error es => Has NGHTTP2Error es
          => Connection role e es -> Async e es GoAwayInfo
beginDrain c = beginDrainWithError c NoError

||| Wait for the peer's first observed GOAWAY.
||| Later calls can observe a lowered cutoff through connectionStatus.
|||
export
awaitPeerGoAway : Has HTTP2Error es => Connection role e es -> Async e es GoAwayInfo
awaitPeerGoAway c@(MkConnection life _ _) = do
  (status, changed) <- lift1 (watchLifecycle life)
  case status.peerGoAway of
    Just info => pure info
    Nothing => case status.phase of
      ConnectionClosed => throw DriverClosed
      _ => do
        await changed
        awaitPeerGoAway c

||| Wait for all tracked native streams to close after either GOAWAY.
||| This does not settle application queues or flush serialized output.
||| Apply a caller-controlled deadline for long-lived streams.
|||
export
awaitDrained : Has HTTP2Error es => Connection role e es -> Async e es ()
awaitDrained c@(MkConnection life _ _) = do
  (status, changed) <- lift1 (watchLifecycle life)
  case status.phase of
    ConnectionClosed => throw DriverClosed
    AcceptingStreams => throw ConnectionNotDraining
    DrainingStreams =>
      if status.activeStreams == 0 then pure ()
      else do
        await changed
        awaitDrained c

||| Wait for an orderly end of the transport read side after native draining.
||| EOF before shutdown or with native streams outstanding is a driver error.
|||
export
awaitPeerEOF : Has HTTP2Error es => Connection role e es -> Async e es ()
awaitPeerEOF c@(MkConnection life _ _) = do
  (status, changed) <- lift1 (watchLifecycle life)
  if status.receivedEOF
    then pure ()
    else case status.phase of
      ConnectionClosed => throw DriverClosed
      _ => do
        await changed
        awaitPeerEOF c

||| Begin local draining, await native closure and flush remaining output.
||| Invoke from the connection supervisor, not from an active stream handler.
||| Transport ownership stays with the caller.
|||
export
drainConnection : Has HTTP2Error es => Has NGHTTP2Error es
               => Connection role e es -> Async e es ()
drainConnection c = do
  _ <- beginDrain c
  awaitDrained c
  flush c

||| Gate event delivery and publish lifecycle observations on the native owner.
||| Refused peer streams are never exposed to the application sink.
|||
trackedSink : Lifecycle -> PingTracker -> ActionSink -> ActionSink
trackedSink life tracker sink ev t =
  let () # t := observePing tracker ev t
      () # t := observeGoAway life ev t
      () # t := observeSettings life ev t
      decision # t := admitEvent life ev t
   in case decision of
        Suppress actions =>
          let () # t := observeClosure life ev t
           in Right actions # t
        Deliver =>
          case sink ev t of
            Left err # t => Left err # t
            Right actions # t =>
              let () # t := observeClosure life ev t
               in Right actions # t

||| Copy a native event directly into independently owned managed bytes.
|||
copyPart : Has NGHTTP2Error es => Has HTTP2Error es
        => Session role -> EventPart -> Bits32 -> Async e es ByteString
copyPart s part expected =
  if expected == 0 then pure BS.empty
  else do
    bytes <- nghttp2 (copyEventBytes s part)
    if BS.length bytes /= cast expected
      then throw EventCopyMismatch
      else pure bytes

||| Execute a bounded sink action on the native owner.
|||
runOwnerAction : Has NGHTTP2Error es => Session role -> OwnerAction -> Async e es ()
runOwnerAction s (ReturnConnectionCredit n) =
  nghttp2 (consumeConnection s n)
runOwnerAction s (ResetOwnerStream sid err) =
  nghttp2 (resetStream s sid err)

||| Apply the sink's bounded list of actions in order.
|||
runOwnerActions : Has NGHTTP2Error es => Session role -> List OwnerAction
               -> Async e es ()
runOwnerActions _ [] = pure ()
runOwnerActions s (action :: rest) = do
  runOwnerAction s action
  runOwnerActions s rest

||| Drain copied native events without awaiting any application queue.
||| The synchronous sink can route them into separately bounded storage.
|||
drain : Has NGHTTP2Error es
     => Has HTTP2Error es
     => Session role -> ActionSink
     -> Async e es ()
drain s sink = do
  next <- nghttp2 (peekEvent s)
  case next of
    Nothing => pure ()
    Just ev => do
      a <- copyPart s FirstPart ev.firstLength
      b <- copyPart s SecondPart ev.secondLength
      nghttp2 (discardEvent s)
      actions <- eliftEither (sink (MkOwnedBytesEvent ev a b))
      runOwnerActions s actions
      drain s sink

||| Consume a reader fragment, compacting any unconsumed suffix.
||| Zero progress on nonempty input cannot be retried indefinitely.
|||
feed : Has NGHTTP2Error es
    => Has HTTP2Error es
    => Session role -> WireBuffer
    -> ActionSink -> Bits64 -> Async e es ()
feed s buf sink n =
  if n == 0
    then pure ()
    else do
      used <- nghttp2 (receive s buf n)
      if used == 0 || used > n
        then throw (InvalidReceiveCount used n)
        else do
          drain s sink
          if used == n
            then pure ()
            else do
              eliftEither (compact buf (cast used) (cast (n - used)))
              feed s buf sink (n - used)

||| Read one fragment, publish it, then await buffer ownership again.
||| A blocked write does not prevent this worker from reading.
|||
readLoop : Has HTTP2Error es => Transport e es -> WireBuffer
        -> (Message role -> Async e es ()) -> Async e es ()
        -> Async e es ()
readLoop transport buf post released = do
  n <- transport.readSome buf
  if n == 0
    then do
      post EndOfInput
      released
    else if n > 16384
      then throw (InvalidReadCount n)
      else do
        post (Input n)
        released
        readLoop transport buf post released

||| Transmit an entire serialized fragment, preserving its unsent suffix.
|||
writeAll : Has HTTP2Error es => Transport e es -> WireBuffer
        -> Bits64 -> Bits64 -> Async e es ()
writeAll transport buf off remaining =
  if remaining == 0
    then pure ()
    else do
      n <- transport.writeSome buf off remaining
      if n == 0 || n > remaining
        then throw (InvalidWriteCount n remaining)
        else writeAll transport buf (off + n) (remaining - n)

||| Write two serialized prefixes, preserving partial progress across both.
||| Once the first is exhausted, use the ordinary single-buffer writer.
|||
writeGather : Has HTTP2Error es => Transport e es -> GatherWriter e es
           -> WireBuffer -> Bits64 -> Bits64 -> WireBuffer -> Bits64 -> Async e es ()
writeGather transport gather first off remaining second n =
  if remaining == 0
    then writeAll transport second 0 n
    else do
      used <- gather first off remaining second 0 n
      if used == 0 || used > remaining + n
        then throw (InvalidWriteCount used (remaining + n))
        else if used < remaining
          then writeGather transport gather first (off + used) (remaining - used) second n
          else writeAll transport second (used - remaining) (n - (used - remaining))

||| Serialize transport writes independently of native session operations.
||| Acknowledge both buffers only after their complete prefixes were accepted.
|||
writeLoop : Has HTTP2Error es => Transport e es -> WireBuffer -> Maybe WireBuffer
         -> Async e es (Bits64, Bits64) -> (Message role -> Async e es ())
         -> Async e es ()
writeLoop transport buf extra next post = do
  (n, m) <- next
  case (extra, gatherWriter transport) of
    (Just second, Just gather) =>
      if m == 0 then writeAll transport buf 0 n
                else writeGather transport gather buf 0 n second m
    _ => writeAll transport buf 0 n
  post Written
  writeLoop transport buf extra next post

||| The owner's private control state.
||| At most one output batch and one flush promise may be outstanding.
|||
record OwnerState where
  constructor MkOwnerState
  busy : Bool
  pending : Maybe (Once World (Either HTTP2Error ()))
  writes : List WriteTicket

||| The channels used by the owner without exposing a concrete queue type.
|||
record Channels (role : Role) (e : Type) (es : List Type) where
  constructor MkChannels
  lifecycle : Lifecycle
  next : Async e es (Message role)
  releaseRead : Async e es ()
  writeNext : (Bits64, Bits64) -> Async e es ()

||| Produce one or two output fragments if the writer owns no batch.
||| Never await an application queue or another transport operation here.
|||
offer : Has NGHTTP2Error es
     => Has HTTP2Error es
     => Session role -> WireBuffer -> Maybe WireBuffer
     -> ActionSink -> Channels role e es -> OwnerState
     -> Async e es OwnerState
offer s wire extra sink channels state =
  if state.busy
    then pure state
    else do
      n <- nghttp2 (send s wire 16384)
      drain s sink
      if n == 0
        then do
          case state.pending of
            Nothing => pure ()
            Just reply => lift1 (putOnce1 reply (Right ()))
          pure (MkOwnerState False Nothing state.writes)
        else do
          m <- case extra of
            Nothing => pure 0
            Just second => do
              k <- nghttp2 (send s second 16384)
              drain s sink
              pure k
          channels.writeNext (n, m)
          pure (MkOwnerState True state.pending state.writes)

||| Execute a native request and track its ID before draining callbacks.
|||
submitTracked : Session Client -> WireBuffer -> Lifecycle
             -> List Header -> BodyMode -> F1 World (CommandResult StreamId)
submitTracked s buf life headers mode t =
  case execute s buf (OpenRequest headers mode) t of
    Left err # t => NativeResult (Left err) # t
    Right sid # t =>
      let () # t := trackLocalStream life sid t
       in NativeResult (Right sid) # t

||| Execute an application command after the owner's admission check.
||| Updating local stream tracking before draining callbacks avoids registration races.
|||
executeTracked : Session role -> WireBuffer -> Lifecycle
              -> Command role a -> F1 World (CommandResult a)
executeTracked s buf life (OpenRequest headers mode) t =
  let status # t := lifecycleStatus life t
   in if permitsNewStreams status
        then submitTracked s buf life headers mode t
        else case status.phase of
          ConnectionClosed => AdmissionFailure DriverClosed # t
          _ => AdmissionFailure ConnectionDraining # t
executeTracked s buf life (OpenRequestWithinCapacity headers mode) t =
  let status # t := lifecycleStatus life t
   in if not (permitsNewStreams status)
        then AdmissionFailure ConnectionDraining # t
        else if status.activeStreams >= streamCapacity status.peerMaxConcurrentStreams status
          then AdmissionFailure StreamCapacityUnavailable # t
          else submitTracked s buf life headers mode t
executeTracked s buf life (GoAway last err) t =
  case execute s buf (GoAway last err) t of
    Left failure # t => NativeResult (Left failure) # t
    Right () # t =>
      let () # t := recordLocalGoAway life (MkGoAwayInfo last (errorCode err)) t
       in NativeResult (Right ()) # t
executeTracked s buf _ cmd t =
  let result # t := execute s buf cmd t
   in NativeResult result # t

||| Submit GOAWAY covering the current native and admitted peer cutoff.
||| The owner commits the admission gate before waking the requester.
|||
startDrain : Session role -> Lifecycle -> StreamError -> F1 World (CommandResult GoAwayInfo)
startDrain s life reason t =
  let status # t := lifecycleStatus life t
   in case status.localGoAway of
        Just info => NativeResult (Right info) # t
        Nothing => case lastPeerStream s t of
          Left err # t => NativeResult (Left err) # t
          Right last # t =>
            let admitted # t := admittedPeerCutoff life t
                cutoff = max last admitted
             in case submitGoAway s cutoff reason t of
                  Left err # t => NativeResult (Left err) # t
                  Right () # t =>
                    let info = MkGoAwayInfo cutoff (errorCode reason)
                        () # t := recordLocalGoAway life info t
                     in NativeResult (Right info) # t

||| Apply one inbox message and return the new owner state.
||| Command completions do not suspend the owner.
|||
handleMessage : Has NGHTTP2Error es
      => Has HTTP2Error es
      => Session role -> WireBuffer -> WireBuffer
      -> ActionSink
      -> Channels role e es -> OwnerState -> Message role
      -> Async e es OwnerState
handleMessage s input cmdBuf sink channels state (Input n) = do
  feed s input sink n
  channels.releaseRead
  pure state
handleMessage s input cmdBuf sink channels state Written =
  pure (MkOwnerState False state.pending state.writes)
handleMessage s input cmdBuf sink channels state EndOfInput = do
  status <- lift1 (lifecycleStatus channels.lifecycle)
  case status.phase of
    DrainingStreams =>
      if status.activeStreams == 0
        then do
          lift1 (recordEOF channels.lifecycle)
          pure state
        else throw PeerEOF
    _ => throw PeerEOF
handleMessage s input cmdBuf sink channels state (Invoke cmd reply) = do
  rc <- lift1 (executeTracked s cmdBuf channels.lifecycle cmd)
  drain s sink
  lift1 (putOnce1 reply rc)
  pure state
handleMessage s input cmdBuf sink channels state (ScheduleWrite ticket) = do
  queued <- lift1 (admitWrite state.writes ticket)
  pure (MkOwnerState state.busy state.pending queued)
handleMessage s input cmdBuf sink channels state (StartDrain reason reply) = do
  rc <- lift1 (startDrain s channels.lifecycle reason)
  drain s sink
  lift1 (putOnce1 reply rc)
  pure state
handleMessage s input cmdBuf sink channels state (Flush reply) =
  case state.pending of
    Nothing => pure (MkOwnerState state.busy (Just reply) state.writes)
    Just _ => do
      lift1 (putOnce1 reply (Left FlushInProgress))
      pure state

||| The sole native session owner.
||| Scan pending writes after serialization or a new inbox event.
||| Retry without reading only after staging new output on an idle writer.
||| A blocked producer never makes the owner spin.
|||
ownerLoop : Has NGHTTP2Error es
         => Has HTTP2Error es
         => Session role -> WireBuffer -> WireBuffer -> Maybe WireBuffer -> WireBuffer
         -> ActionSink -> Channels role e es
         -> OwnerState -> Async e es ()
ownerLoop s input output extra cmdBuf sink channels state = do
  ready <- offer s output extra sink channels state
  (waiting, progressed) <- lift1 (serviceWrites s cmdBuf ready.writes)
  let scheduled : OwnerState
      scheduled = MkOwnerState ready.busy ready.pending waiting
  if progressed then drain s sink else pure ()
  if progressed && not scheduled.busy
    then ownerLoop s input output extra cmdBuf sink channels scheduled
    else do
      msg <- channels.next
      next <- handleMessage s input cmdBuf sink channels scheduled msg
      ownerLoop s input output extra cmdBuf sink channels next

||| Recover the application outcome and propagate its typed errors.
|||
appResult : Has HTTP2Error es => Outcome es a -> Async e es a
appResult (Succeeded a) = pure a
appResult (Error err) = fail err
appResult Canceled = throw DriverClosed

||| A worker is not expected to return before the application scope ends.
|||
workerResult : Has HTTP2Error es => Outcome es () -> Async e es a
workerResult (Error err) = fail err
workerResult _ = throw WorkerStopped

||| Scope one child fiber, always cancelling and joining it before exit.
|||
withDriverChild : Async e es b -> Async e es a -> Async e es a
withDriverChild child use =
  bracket (start child) (\_ => use) (\f => do
    cancel f
    _ <- join f
    pure ())

||| Wait until the native owner is no longer available.
|||
awaitClosed : Connection role e es -> Async e es ()
awaitClosed c = do
  (status, changed) <- watchConnection c
  case status.phase of
    ConnectionClosed => pure ()
    _ => do
      await changed
      awaitClosed c

||| Execute a command during a masked stream acquisition.
||| Closing the driver wakes the acquisition even if its reply was never sent.
||| Use this only while masked, since cancellation cannot retract a command.
|||
export
acquireCommand : Has HTTP2Error es => Has NGHTTP2Error es
              => Connection role e es -> Command role a -> Async e es a
acquireCommand c cmd = do
  done <- bqueueOf (Either (Outcome es a) ()) 2
  let sender : Async e es a = guaranteeCase (command c cmd) (enqueue done . Left)
  let watcher : Async e es () = awaitClosed c >> enqueue done (Right ())
  withDriverChild sender $ withDriverChild watcher $ do
    result <- dequeue done
    case result of
      Left outcome => appResult outcome
      Right () => throw DriverClosed

||| Resolve admission and native results of scheduled outbound operations.
|||
resolveWrite : Has HTTP2Error es => Has NGHTTP2Error es
            => WriteResult -> Async e es ()
resolveWrite (WriteRejected err) = throw err
resolveWrite (WriteNative (Left err)) = throw err
resolveWrite (WriteNative (Right ())) = pure ()

||| Wait for a ticket while supervising closure and mailbox submission.
||| Cancellation withdraws the ticket before a later native claim can win.
|||
runScheduled : Has HTTP2Error es => Has NGHTTP2Error es
            => Connection role e es -> WriteTicket -> Async e es ()
runScheduled c@(MkConnection _ _ post) ticket = do
  done <- bqueueOf (Either (Outcome es WriteResult) ()) 2
  let sender : Async e es WriteResult =
        guaranteeCase
          (post (ScheduleWrite ticket) >> awaitOnce (writeReply ticket))
          (enqueue done . Left)
  let watcher : Async e es () = awaitClosed c >> enqueue done (Right ())
  withDriverChild sender $ withDriverChild watcher $ do
    result <- onCancel (dequeue done) (lift1 (withdrawWrite ticket))
    case result of
      Left outcome => resolveWrite !(appResult outcome)
      Right () => throw DriverClosed

||| Scope one scheduled operation, with withdrawal on every exit path.
|||
scheduleWrite : Has HTTP2Error es => Has NGHTTP2Error es
             => Connection role e es -> WriteOperation -> Async e es ()
scheduleWrite c op = do
  ensureOpen c
  case validateWrite op of
    Left err => throw err
    Right () =>
      bracket (lift1 (newWriteTicket op)) (runScheduled c)
        (\ticket => lift1 (withdrawWrite ticket))

||| Stage one DATA fragment asynchronously, waiting for native buffer capacity.
||| The fragment must contain at most 16384 bytes. An empty MoreData is invalid.
||| Success means native acceptance, not peer delivery.
||| A cancellation after native admission cannot retract accepted DATA.
|||
export
writeDataAsync : Has HTTP2Error es => Has NGHTTP2Error es
              => Connection role e es -> StreamId -> List Bits8
              -> DataEnd -> Async e es ()
writeDataAsync c sid bytes end =
  if Prelude.List.length bytes > 16384 then throw ResourceLimit
  else scheduleWrite c (StageData sid (BS.pack bytes) end)

||| Stage immutable DATA directly, including a nonzero-offset ByteString view.
||| The same cancellation and backpressure rules as writeDataAsync apply.
|||
export
writeDataBytesAsync : Has HTTP2Error es => Has NGHTTP2Error es
                   => Connection role e es -> StreamId -> ByteString
                   -> DataEnd -> Async e es ()
writeDataBytesAsync c sid bytes end = scheduleWrite c (StageData sid bytes end)

||| Send an arbitrary immutable chunk as bounded zero-copy views.
||| The final view alone receives the requested body end marker.
|||
writeChunk : Has HTTP2Error es => Has NGHTTP2Error es
          => Connection role e es -> StreamId -> ByteString -> DataEnd -> Async e es ()
writeChunk c sid bytes end =
  if BS.length bytes <= 16384
    then writeDataBytesAsync c sid bytes end
    else do
      writeDataBytesAsync c sid (BS.take 16384 bytes) MoreData
      writeChunk c sid (BS.drop 16384 bytes) end

||| Write nonempty chunks in order, awaiting capacity for each fragment.
|||
writeChunks : Has HTTP2Error es => Has NGHTTP2Error es
           => Connection role e es -> StreamId -> List ByteString -> DataEnd -> Async e es ()
writeChunks c sid [] MoreData = pure ()
writeChunks c sid [] end = writeDataBytesAsync c sid BS.empty end
writeChunks c sid [bytes] end = writeChunk c sid bytes end
writeChunks c sid (bytes :: rest) end = do
  writeChunk c sid bytes MoreData
  writeChunks c sid rest end

||| Gather immutable chunks without concatenating or unpacking their bytes.
||| Use exactly one writer per stream for the entire operation.
||| Empty chunks are ignored, and an empty MoreData is a no-op.
||| Cancellation may leave an admitted prefix, so reset rather than replay it.
|||
export
writeDataChunksAsync : Has HTTP2Error es => Has NGHTTP2Error es
                    => Connection role e es -> StreamId -> List ByteString
                    -> DataEnd -> Async e es ()
writeDataChunksAsync c sid parts end =
  writeChunks c sid (Prelude.List.filter (not . BS.null) parts) end

||| End a body asynchronously, preserving the order of already accepted DATA.
||| MoreData is invalid for an empty write.
|||
export
finishBodyAsync : Has HTTP2Error es => Has NGHTTP2Error es
                => Connection role e es -> StreamId -> DataEnd -> Async e es ()
finishBodyAsync c sid end = writeDataBytesAsync c sid BS.empty end

||| Submit trailers after the provider has emitted EOF without END_STREAM.
||| The caller must already have staged BeforeTrailers.
|||
export
submitTrailersAsync : Has HTTP2Error es => Has NGHTTP2Error es
                   => Connection role e es -> StreamId -> List Header -> Async e es ()
submitTrailersAsync c sid hs = scheduleWrite c (StageTrailers sid hs)

||| Wait for an empty, open outbound DATA slot without polling.
||| This is an observation, not a reservation for another command.
|||
export
awaitBodyWritable : Has HTTP2Error es => Has NGHTTP2Error es
                 => Connection role e es -> StreamId -> Async e es ()
awaitBodyWritable c sid = scheduleWrite c (WaitBody sid)

||| Wait for EOF-before-trailers to become serializable submission state.
||| A stream that has not staged BeforeTrailers is an error.
|||
export
awaitTrailersWritable : Has HTTP2Error es => Has NGHTTP2Error es
                     => Connection role e es -> StreamId -> Async e es ()
awaitTrailersWritable c sid = scheduleWrite c (WaitTrailers sid)

||| Inspect health observations without sending a new PING.
|||
export
connectionPingStatus : Connection role e es -> Async e es PingSnapshot
connectionPingStatus (MkConnection _ tracker _) = lift1 (pingSnapshot tracker)

||| Wait for the command acknowledgement and then its matching peer ACK.
||| The reserved payload bypasses public raw PING admission only here.
|||
sendProbe : Has HTTP2Error es => Has NGHTTP2Error es
         => (Message role -> Async e es ()) -> Ticket
         -> Async e es (Clock Duration)
sendProbe post ticket = do
  started <- liftIO (clockTime Monotonic)
  reply <- lift1 once1
  post (Invoke (Ping (ticketPayload ticket)) reply)
  resolveCommand !(awaitOnce reply)
  awaitOnce (ticketAck ticket)
  observed <- liftIO (clockTime Monotonic)
  pure (timeDifference observed started)

||| Race a probe against a deadline with structured child ownership.
||| The deadline includes command queueing, native submission and peer ACK.
||| No flush is needed, so an unrelated application flush is never replaced.
|||
timedProbe : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
          => (Message role -> Async e es ()) -> Ticket -> Clock Duration
          -> Async e es (Maybe (Clock Duration))
timedProbe post ticket timeout = do
  done <- bqueueOf (Either (Outcome es (Clock Duration)) (Outcome es ())) 2
  let sender : Async e es (Clock Duration) =
        guaranteeCase (sendProbe post ticket) (enqueue done . Left)
  let timer : Async e es () =
        guaranteeCase (sleep timeout) (enqueue done . Right)
  withDriverChild sender $ withDriverChild timer $ do
    result <- dequeue done
    case result of
      Left (Succeeded elapsed) => pure (Just elapsed)
      Right (Succeeded ()) => pure Nothing
      Left (Error err) => fail err
      Right (Error err) => fail err
      _ => throw DriverClosed

||| Submit a correlated health probe and await its exact PING ACK.
||| Use a positive timeout. Cancellation releases the outstanding slot.
||| The returned duration includes local scheduling and transport delay.
||| The caller decides whether a failed manual probe should retire the driver.
|||
export
probePing : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
         => Connection role e es -> Clock Duration -> Async e es (Clock Duration)
probePing c@(MkConnection _ tracker post) timeout = do
  if toNano timeout <= 0 then throw InvalidKeepaliveConfig else pure ()
  ensureOpen c
  status <- connectionStatus c
  if permitsNewStreams status then pure () else throw ConnectionDraining
  result <- bracketFull
    (\_ => eliftEither (reservePing tracker))
    (\ticket => timedProbe post ticket timeout)
    (\ticket, outcome => lift1 (finishPing tracker ticket
      (case outcome of
        Succeeded (Just elapsed) => ProbeSucceeded elapsed
        Succeeded Nothing => ProbeExpired
        _ => ProbeInterrupted)))
  case result of
    Just elapsed => pure elapsed
    Nothing => throw PingTimeout

||| Start one reader, one writer, and one native session owner.
||| The first worker error terminates the complete structured scope.
||| Its completion queue has room for all four child finalizers.
|||
supervise : Has NGHTTP2Error es
         => Has HTTP2Error es
         => Session role -> Transport e es -> WireBuffer -> WireBuffer
         -> Maybe WireBuffer -> WireBuffer -> ActionSink
         -> (Connection role e es -> Async e es a) -> Async e es a
supervise s transport input output extra cmdBuf sink use = do
  inbox <- bqueueOf (Message role) 16
  released <- bqueueOf () 1
  outbound <- bqueueOf (Bits64, Bits64) 1
  done <- bqueueOf (Either (Outcome es a) (Outcome es ())) 4
  bracket
    (lift1 newLifecycle)
    (\life => do
      tracker <- lift1 newPingTracker
      let channels : Channels role e es =
            MkChannels life (dequeue inbox) (enqueue released ()) (enqueue outbound)
      let c : Connection role e es = MkConnection life tracker (enqueue inbox)
      let reader : Async e es () = guaranteeCase
            (readLoop transport input (enqueue inbox) (dequeue released))
            (enqueue done . Right)
      let writer : Async e es () = guaranteeCase
            (writeLoop transport output extra (dequeue outbound) (enqueue inbox))
            (enqueue done . Right)
      let owner : Async e es () = guaranteeCase
            (ownerLoop s input output extra cmdBuf (trackedSink life tracker sink) channels
                       (MkOwnerState False Nothing []))
            (enqueue done . Right)
      let application : Async e es a = guaranteeCase
            (use c) (enqueue done . Left)
      withDriverChild reader $
        withDriverChild writer $
          withDriverChild owner $
            withDriverChild application $ do
              result <- dequeue done
              lift1 (closeLifecycle life)
              case result of
                Left app => appResult app
                Right worker => workerResult worker)
    (\life => lift1 (closeLifecycle life))

||| Allocate one fixed-size wire buffer with deterministic scrubbing.
|||
withWireBuffer : Has HTTP2Error es
              => (WireBuffer -> Async e es a) -> Async e es a
withWireBuffer use = withBuffer 16384 use

||| Run a single-owner HTTP/2 session on a connected byte transport.
||| The event sink must return immediately, without waiting for commands.
||| All child operations must finish before the callback returns.
||| On scope exit, cancel and join the owner and transport fibers before
||| releasing native storage. Flush explicitly before returning on success.
||| The caller must close the underlying transport outside this scope.
|||
export
withActionDriver : Has NGHTTP2Error es => Has HTTP2Error es
                => (role : Role) -> Transport e es -> ActionSink
                -> (Connection role e es -> Async e es a) -> Async e es a
withActionDriver role transport sink use =
  withSessionM role $ \s =>
    withWireBuffer $ \input =>
      withWireBuffer $ \output =>
        withWireBuffer $ \cmdBuf =>
          case gatherWriter transport of
            Nothing => supervise s transport input output Nothing cmdBuf sink use
            Just _ => withWireBuffer $ \extra =>
              supervise s transport input output (Just extra) cmdBuf sink use

||| Adapt the original event sink without requesting any native actions.
|||
plainSink : EventSink -> ActionSink
plainSink sink ev t =
  let result # t := sink ev t
   in case result of
        Left err => Left err # t
        Right () => Right [] # t

||| Run the original driver with explicit, application-managed DATA credit.
|||
export
withDriver : Has NGHTTP2Error es => Has HTTP2Error es
          => (role : Role) -> Transport e es -> EventSink
          -> (Connection role e es -> Async e es a) -> Async e es a
withDriver role transport sink = withActionDriver role transport (plainSink sink)
