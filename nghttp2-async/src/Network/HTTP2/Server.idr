module Network.HTTP2.Server

import Data.ByteString as BS
import Data.Bits
import Data.Maybe
import Data.Linear.Deferred
import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
import Network.HTTP2.Command
import Network.HTTP2.Connection
import Network.HTTP2.Dispatch
import Network.HTTP2.Error
import Network.HTTP2.Event
import Network.HTTP2.Lifecycle
import Network.HTTP2.Pool
import Network.HTTP2.Transport
import System.Clock

%default covering

||| Rate limit unsolicited peer PING frames using monotonic time.
||| The first PING is allowed, and a sufficiently spaced PING clears strikes.
||| ACKs never count as probes. A zero strike allowance rejects the first violation.
|||
public export
record PeerPingPolicy where
  constructor MkPeerPingPolicy
  minimumInterval : Clock Duration
  allowedStrikes : Nat

||| Limits for one supervised server and its individual connections.
||| Nothing disables the corresponding age, idle or PING policy.
||| The grace period includes GOAWAY, native closure and dispatcher retirement.
|||
public export
record ServerConfig where
  constructor MkServerConfig
  maxConnections : Nat
  dispatchLimits : DispatchLimits
  maxConnectionAge : Maybe (Clock Duration)
  maxConnectionIdle : Maybe (Clock Duration)
  drainGrace : Clock Duration
  peerPingPolicy : Maybe PeerPingPolicy

||| A bounded server with optional lifetime policies disabled by default.
|||
public export
defaultServerConfig : ServerConfig
defaultServerConfig = MkServerConfig 128 defaultDispatchLimits Nothing Nothing
  (fromNano 30000000000) Nothing

||| Validate durations and the advertised HTTP/2 stream limit.
|||
export
validServerConfig : ServerConfig -> Bool
validServerConfig cfg =
  cfg.maxConnections > 0 && cfg.dispatchLimits.maxStreams > 0 &&
  cfg.dispatchLimits.maxStreams <= 128 &&
  cfg.dispatchLimits.maxEventsPerStream > 0 &&
  cfg.dispatchLimits.maxBytesPerStream > 0 &&
  maybe True (\d => toNano d > 0) cfg.maxConnectionAge &&
  maybe True (\d => toNano d > 0) cfg.maxConnectionIdle &&
  toNano cfg.drainGrace > 0 &&
  maybe True (\p => toNano p.minimumInterval > 0) cfg.peerPingPolicy

||| A scoped server request with one event reader and one response producer.
||| Neither the native connection nor the dispatcher is exposed.
|||
export
data ServerStream : Type -> List Type -> Type where
  MkServerStream : Connection Server e es -> ManagedDispatcher Server
                -> StreamId -> Ref World Bool -> ServerStream e es

||| Identify the current request within its connection.
|||
export
serverStreamId : ServerStream e es -> StreamId
serverStreamId (MkServerStream _ _ sid _) = sid

||| Read one event with cancellation-safe DATA credit accounting.
||| Consume the complete initial HEADERS block before interpreting a request.
|||
export
withServerStreamEvent : Has HTTP2Error es => ServerStream e es
                      -> (Maybe OwnedEvent -> Async e es a) -> Async e es a
withServerStreamEvent (MkServerStream _ d sid _) = withStreamEvent d sid

||| Submit response headers. NoBody also finishes the outbound response.
|||
export
respondServer : Has HTTP2Error es => Has NGHTTP2Error es
             => ServerStream e es -> List Header -> BodyMode -> Async e es ()
respondServer (MkServerStream c _ sid done) hs mode = do
  command c (Respond sid hs mode)
  case mode of
    NoBody => lift1 (write1 done True)
    StreamingBody => pure ()

||| Record an accepted end-of-stream operation.
|||
markEnd : Ref World Bool -> DataEnd -> Async e es ()
markEnd done EndStream = lift1 (write1 done True)
markEnd _ _ = pure ()

||| Write a bounded response DATA fragment with asynchronous backpressure.
|||
export
writeServerData : Has HTTP2Error es => Has NGHTTP2Error es
               => ServerStream e es -> List Bits8 -> DataEnd -> Async e es ()
writeServerData (MkServerStream c _ sid done) bytes end = do
  writeDataAsync c sid bytes end
  markEnd done end

||| Write immutable DATA with asynchronous backpressure and no list conversion.
|||
export
writeServerDataBytes : Has HTTP2Error es => Has NGHTTP2Error es
                    => ServerStream e es -> ByteString -> DataEnd -> Async e es ()
writeServerDataBytes (MkServerStream c _ sid done) bytes end = do
  writeDataBytesAsync c sid bytes end
  markEnd done end

||| Write a gathered payload with bounded DATA fragments and backpressure.
||| Use one writer per stream and reset after an interrupted message.
|||
export
writeServerDataChunks : Has HTTP2Error es => Has NGHTTP2Error es
                   => ServerStream e es -> List ByteString -> DataEnd -> Async e es ()
writeServerDataChunks (MkServerStream c _ sid done) parts end = do
  writeDataChunksAsync c sid parts end
  markEnd done end

||| Finish the response body, optionally allowing a later trailer block.
|||
export
finishServerBody : Has HTTP2Error es => Has NGHTTP2Error es
                => ServerStream e es -> DataEnd -> Async e es ()
finishServerBody (MkServerStream c _ sid done) end = do
  finishBodyAsync c sid end
  markEnd done end

||| Send response trailers after previously staged DATA advances.
|||
export
sendServerTrailers : Has HTTP2Error es => Has NGHTTP2Error es
                  => ServerStream e es -> List Header -> Async e es ()
sendServerTrailers (MkServerStream c _ sid done) hs = do
  submitTrailersAsync c sid hs
  lift1 (write1 done True)

||| Cancel only this managed stream.
|||
export
abortServerStream : Has HTTP2Error es => ServerStream e es -> Async e es ()
abortServerStream (MkServerStream _ d sid _) = abortManagedStream d sid

||| Scope a child and join it even when the parent is canceled.
|||
withChild : Async e es b -> (Fiber es b -> Async e fs a) -> Async e fs a
withChild child use = bracket (start child) use cancel

||| Race two supervised children without detaching the losing fiber.
|||
raceScoped : Async e es a -> Async e es b
          -> Async e es (Either (Outcome es a) (Outcome es b))
raceScoped left right = do
  done <- bqueueOf (Either (Outcome es a) (Outcome es b)) 2
  withChild (guaranteeCase left (enqueue done . Left)) $ \_ =>
    withChild (guaranteeCase right (enqueue done . Right)) $ \_ =>
      dequeue done

||| Propagate a supervisor outcome.
|||
resolve : Has HTTP2Error es => Outcome es a -> Async e es a
resolve (Succeeded value) = pure value
resolve (Error err) = fail err
resolve Canceled = throw WorkerStopped

||| Drain incoming events after the handler has completed its response.
||| This lets native closure and outbound flow control finish before release.
|||
discardRemaining : Has HTTP2Error es => ManagedDispatcher Server -> StreamId
                -> Async e es ()
discardRemaining d sid = do
  more <- withStreamEvent d sid (pure . isJust)
  if more then discardRemaining d sid else pure ()

||| Run one request callback in a child so its cancellation is stream-local.
||| A completed response is preserved, and unfinished or failed requests reset.
||| Any cleanup failure escapes to the connection supervisor.
|||
runHandler : Has HTTP2Error es => Connection Server e es
          -> ManagedDispatcher Server -> StreamId
          -> (ServerStream e es -> Async e es ()) -> Async e es ()
runHandler c d sid handler = do
  done <- lift1 (ref1 False)
  outcome <- withChild (handler (MkServerStream c d sid done)) join
  finished <- lift1 (read1 done)
  case outcome of
    Succeeded () =>
      if finished
        then do
          _ <- attempt (the (Async e es ()) (discardRemaining d sid))
          settleManagedStream d sid
        else settleManagedStream d sid
    _ => settleManagedStream d sid

||| A handler remains registered until its cleanup and finalizer finish.
|||
record HandlerTask (es : List Type) where
  constructor MkHandlerTask
  fiber : Fiber es ()
  finished : Deferred World (Outcome es ())

||| Reap completed children so the registry does not grow with request count.
|||
reapHandlers : List (HandlerTask es) -> Async e fs (List (HandlerTask es))
reapHandlers [] = pure []
reapHandlers (task :: rest) = do
  done <- lift1 (peekDeferred1 task.finished)
  case done of
    Nothing => pure (task :: !(reapHandlers rest))
    Just _ => do
      _ <- join task.fiber
      reapHandlers rest

||| Cancel and join all remaining request tasks on connection exit.
|||
stopHandlers : Ref World (List (HandlerTask es)) -> Async e fs ()
stopHandlers ref = do
  tasks <- lift1 (read1 ref)
  traverse_ (cancel . fiber) tasks

||| Claim and register a handler under one mask, unmasking only the empty wait.
||| Stream admission is bounded by dispatcher slots, including closing streams.
|||
acceptHandlers : Has HTTP2Error es => Connection Server e es
              -> ManagedDispatcher Server
              -> Ref World (List (HandlerTask es))
              -> Deferred World (Outcome es ())
              -> (ServerStream e es -> Async e es ()) -> Async e es ()
acceptHandlers c d ref fatal handler = do
  more <- uncancelable $ \poll => do
    tasks <- reapHandlers !(lift1 (read1 ref))
    lift1 (write1 ref tasks)
    next <- acceptManagedStreamOrDrainWith d (\changed => poll (await changed))
    case next of
      Nothing => pure False
      Just sid => do
        finished <- lift1 deferred1
        let work : Async e es () = guaranteeCase (runHandler c d sid handler) $ \outcome => do
              lift1 (putDeferred1 finished outcome)
              case outcome of
                Succeeded () => pure ()
                _ => lift1 (putDeferred1 fatal outcome)
        f <- start work
        lift1 (write1 ref (MkHandlerTask f finished :: tasks))
        pure True
  if more then acceptHandlers c d ref fatal handler else pure ()

||| PING enforcement state, local to a single native owner.
|||
record PingWindow where
  constructor MkPingWindow
  previous : Maybe (Clock Monotonic)
  strikes : Nat

||| Observe unsolicited peer PINGs, signaling rather than blocking the owner.
|||
pingSink : Maybe PeerPingPolicy -> Ref World PingWindow
        -> Deferred World () -> EventSink
pingSink (Just policy) ref bad ev t =
  case (ev.metadata.kind, ev.metadata.frame) of
    (FrameReceived, PingFrame) =>
      if (ev.metadata.flags .&. 1) /= 0 then Right () # t
      else
        let now # t := ioToF1 (clockTime Monotonic) t
            old # t := read1 ref t
            count = case old.previous of
              Nothing => 0
              Just before =>
                if toNano (timeDifference now before) < toNano policy.minimumInterval
                  then S old.strikes else 0
            () # t := write1 ref (MkPingWindow (Just now) count) t
         in if count > policy.allowedStrikes
              then let () # t := putDeferred1 bad () t in Right () # t
              else Right () # t
    _ => Right () # t
pingSink Nothing _ _ _ t = Right () # t

||| Reasons for initiating local GOAWAY or ending a clean peer EOF.
|||
data DrainReason = Graceful | PingAbuse | CleanEOF

||| Wait for an optional duration, or remain cancelably dormant.
|||
optionalSleep : TimerH e => Maybe (Clock Duration) -> Async e es ()
optionalSleep Nothing = never
optionalSleep (Just duration) = sleep duration

||| Idle means no native streams and no retained managed stream work.
||| Any observed lifecycle or dispatcher change restarts the idle interval.
|||
idleMonitor : TimerH e => Has HTTP2Error es => Clock Duration
           -> Connection Server e es -> ManagedDispatcher Server -> Async e es ()
idleMonitor duration c d = do
  (status, nativeChanged) <- watchConnection c
  (idle, dispatchChanged) <- watchManagedIdle d
  let changed : Async e es () = do
        result <- raceScoped (await nativeChanged) (await dispatchChanged)
        case result of
          Left out => resolve out
          Right out => resolve out
  if status.activeStreams == 0 && idle
    then do
      result <- raceScoped (sleep duration) changed
      case result of
        Left out => resolve out
        Right out => do
          resolve out
          idleMonitor duration c d
    else do
      changed
      idleMonitor duration c d

||| Publish the first trigger from the independent lifetime monitors.
|||
waitPolicy : TimerH e => Has HTTP2Error es => ServerConfig
          -> Deferred World () -> Deferred World ()
          -> Connection Server e es -> ManagedDispatcher Server
          -> Async e es DrainReason
waitPolicy cfg stop bad c d = do
  trigger <- lift1 deferred1
  let publish : DrainReason -> Async e es () -> Async e es () =
        \reason, action => guaranteeCase action $ \outcome =>
          lift1 (putDeferred1 trigger (outcome, reason))
  let idle : Async e es () = case cfg.maxConnectionIdle of
        Nothing => never
        Just duration => idleMonitor duration c d
  withChild (publish Graceful (await stop)) $ \_ =>
    withChild (publish Graceful (optionalSleep cfg.maxConnectionAge)) $ \_ =>
      withChild (publish Graceful idle) $ \_ =>
        withChild (publish Graceful (ignore (awaitPeerGoAway c))) $ \_ =>
          withChild (publish PingAbuse (await bad)) $ \_ =>
            withChild (publish CleanEOF (awaitPeerEOF c)) $ \_ => do
              (outcome, reason) <- await trigger
              resolve outcome
              pure reason

||| Bound all work required for connection retirement.
|||
withGrace : TimerH e => Has HTTP2Error es => Clock Duration
         -> Async e es () -> Async e es ()
withGrace duration action = do
  result <- raceScoped action (sleep duration)
  case result of
    Left outcome => resolve outcome
    Right outcome => do
      resolve outcome
      throw ServerDrainTimeout

||| Drain healthy connections, or send an error GOAWAY on PING abuse.
|||
retireConnection : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
                => ServerConfig -> Connection Server e es
                -> ManagedDispatcher Server -> DrainReason -> Async e es ()
retireConnection cfg c d CleanEOF = pure ()
retireConnection cfg c d Graceful =
  withGrace cfg.drainGrace (drainManagedConnection c d)
retireConnection cfg c d PingAbuse = do
  withGrace cfg.drainGrace $ do
    _ <- beginDrainWithError c EnhanceYourCalm
    flush c
  throw ExcessivePeerPings

||| Run the managed connection with supervised request and policy tasks.
|||
serveTransport : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
              => ServerConfig -> Deferred World ()
              -> (ServerStream e es -> Async e es ())
              -> Transport e es -> Async e es ()
serveTransport cfg stop handler transport = do
  bad <- lift1 deferred1
  pings <- lift1 (ref1 (MkPingWindow Nothing 0))
  withManagedDriver Server transport cfg.dispatchLimits
    (pingSink cfg.peerPingPolicy pings bad) $ \c,d => do
      command c (SettingUpdate MaxConcurrentStreams (cast cfg.dispatchLimits.maxStreams))
      fatal <- lift1 deferred1
      bracket (lift1 (ref1 [])) (\tasks =>
        withChild (guaranteeCase (acceptHandlers c d tasks fatal handler) $ \outcome =>
          case outcome of
            Succeeded () => pure ()
            _ => lift1 (putDeferred1 fatal outcome)) $ \_ => do
          let policy : Async e es () = do
                reason <- waitPolicy cfg stop bad c d
                retireConnection cfg c d reason
          result <- raceScoped policy (await fatal >>= resolve)
          case result of
            Left outcome => resolve outcome
            Right outcome => resolve outcome)
        stopHandlers

||| A connection ticket remains observable even after registry reaping.
|||
export
data ServerTicket : List Type -> Type where
  MkServerTicket : Deferred World (Outcome es ()) -> ServerTicket es

||| The connection was admitted, or the factory was never invoked.
|||
public export
data ServerAdmission : List Type -> Type where
  ConnectionAccepted : ServerTicket es -> ServerAdmission es
  ConnectionLimitReached : ServerAdmission es
  ServerDraining : ServerAdmission es

||| Observe the actual transport and connection scope outcome.
|||
export
awaitServerConnection : ServerTicket es -> Async e fs (Outcome es ())
awaitServerConnection (MkServerTicket done) = await done

||| The registry counts connection setup, use and teardown against capacity.
|||
record ServerState (es : List Type) where
  constructor MkServerState
  sealed : Bool
  workers : List (HandlerTask es)

||| A scoped supervisor. The application owns its listener and accept loop.
|||
export
data ServerSupervisor : Type -> List Type -> Type where
  MkServerSupervisor : ServerConfig -> Deferred World ()
                    -> Ref World (Maybe (Deferred World ()))
                    -> Ref World (ServerState es)
                    -> (ServerStream e es -> Async e es ())
                    -> ServerSupervisor e es

||| Acquire the registry gate with generation-based waiting.
|||
lockRegistry : Ref World (Maybe (Deferred World ())) -> Async e es ()
lockRegistry gate = do
  fresh <- lift1 deferred1
  blocked <- lift1 (casupdate1 gate (\st => case st of
    Nothing => (Just fresh, Nothing)
    Just old => (st, Just old)))
  case blocked of
    Nothing => pure ()
    Just old => do
      await old
      lockRegistry gate

||| Release the gate and wake all contenders.
|||
unlockRegistry : Ref World (Maybe (Deferred World ())) -> F1 World ()
unlockRegistry gate t =
  let old # t := casupdate1 gate (\st => (Nothing, st)) t
   in case old of
        Nothing => () # t
        Just changed => putDeferred1 changed () t

||| Atomically admit a factory and register its supervised worker.
||| Rejected factories are not invoked and retain caller ownership.
||| Establishment, including TLS handshakes, counts toward connection capacity.
|||
export
tryServeConnection : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
                  => ServerSupervisor e es -> TransportFactory e es
                  -> Async e es (ServerAdmission es)
tryServeConnection (MkServerSupervisor cfg stop gate ref handler) factory =
  uncancelable $ \_ =>
    bracket (lockRegistry gate) (\_ => do
      st <- lift1 (read1 ref)
      if st.sealed
        then pure ServerDraining
        else do
          live <- reapHandlers st.workers
          if length live >= cfg.maxConnections
            then do
              lift1 (write1 ref (MkServerState False live))
              pure ConnectionLimitReached
            else do
              done <- lift1 deferred1
              let work : Async e es () = guaranteeCase
                    (factory (serveTransport cfg stop handler))
                    (\outcome => lift1 (putDeferred1 done outcome))
              f <- start work
              lift1 (write1 ref (MkServerState False (MkHandlerTask f done :: live)))
              pure (ConnectionAccepted (MkServerTicket done)))
      (\_ => lift1 (unlockRegistry gate))

||| Stop new admissions and broadcast shutdown before joining any connection.
||| The global grace period also covers connections still establishing.
||| Expiry cancels and joins workers, including transport finalizers.
||| Concurrent shutdown calls are safe. Stop accepting sockets externally too.
|||
export
shutdownServer : TimerH e => ServerSupervisor e es -> Async e fs ()
shutdownServer (MkServerSupervisor cfg stop gate ref _) =
  uncancelable $ \_ => do
    tasks <- bracket (lockRegistry gate) (\_ => do
      st <- lift1 (read1 ref)
      lift1 (write1 ref (MkServerState True st.workers))
      lift1 (putDeferred1 stop ())
      pure st.workers) (\_ => lift1 (unlockRegistry gate))
    _ <- raceScoped (traverse_ (ignore . join . fiber) tasks) (sleep cfg.drainGrace)
    traverse_ (cancel . fiber) tasks
    bracket (lockRegistry gate) (\_ => lift1 (write1 ref (MkServerState True [])))
      (\_ => lift1 (unlockRegistry gate))

||| Scope an HTTP/2 server with automatic graceful shutdown on every exit.
||| The callback must supervise its own listener and not retain the server handle.
|||
export
withHTTP2Server : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
               => ServerConfig -> (ServerStream e es -> Async e es ())
               -> (ServerSupervisor e es -> Async e es a) -> Async e es a
withHTTP2Server cfg handler use =
  if not (validServerConfig cfg) then throw InvalidServerConfig
  else bracket
    (do stop <- lift1 deferred1
        gate <- lift1 (ref1 Nothing)
        ref <- lift1 (ref1 (MkServerState False []))
        pure (MkServerSupervisor cfg stop gate ref handler))
    use shutdownServer
