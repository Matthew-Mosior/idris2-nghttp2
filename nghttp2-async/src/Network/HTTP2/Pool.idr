module Network.HTTP2.Pool

import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.Ref1
import Data.Nat
import Data.List
import Data.Pool
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
import Network.HTTP2.Command
import Network.HTTP2.Connection
import Network.HTTP2.Dispatch
import Network.HTTP2.Error
import Network.HTTP2.Event
import Network.HTTP2.Keepalive
import Network.HTTP2.Transport
import System.NGHTTP2.Error
import System.NGHTTP2.Session
import System.Posix.Time

%default covering

||| A transport factory owns establishment and deterministic transport cleanup.
||| Each invocation must acquire a fresh transport for the same origin, TLS
||| identity, credentials and protocol configuration.
|||
public export
0 TransportFactory : Type -> List Type -> Type
TransportFactory e es =
  (Transport e es -> Async e es ()) -> Async e es ()

||| Keep the transport factory and lifetime-scoped worker monitor together.
|||
record WorkerFactory (e : Type) (es : List Type) where
  constructor MkWorkerFactory
  transportFactory : TransportFactory e es
  monitorWorker : Connection Client e es -> Async e es () -> Async e es ()

||| The result of starting a worker, including a failure before publication.
|||
data Ready : Type -> List Type -> Type where
  Connected : Connection Client e es -> ManagedDispatcher Client -> Ready e es
  StartupEnded : Outcome es () -> Ready e es

||| A native driver remains alive independently of any individual checkout.
|||
record Worker (e : Type) (es : List Type) where
  constructor MkWorker
  fiber : Fiber es ()
  ready : Once World (Ready e es)

||| The asynchronous cache and its generation notification.
||| Only idle workers appear in this list, never a checked-out worker.
|||
record Cache (e : Type) (es : List Type) where
  constructor MkCache
  closed : Bool
  active : Nat
  idle : List (Worker e es)
  changed : Deferred World ()

||| Opaque, scoped pool for a single connection origin.
|||
export
data ConnectionPool : Type -> List Type -> Type where
  MkConnectionPool : Pool1 World 1 ()
                  -> Ref World (Cache e es)
                  -> WorkerFactory e es
                  -> DispatchLimits
                  -> EventSink
                  -> ConnectionPool e es

||| Publish a cache transition and notify observers of the old generation.
|||
updateCache : {0 a : Type} -> Ref World (Cache e es)
           -> (Cache e es -> (Cache e es, a)) -> F1 World a
updateCache ref step t =
  let fresh # t := deferred1 t
      (value, old) # t := casupdate1 ref
        (\st => let (next, result) = step st
                 in ({changed := fresh} next, (result, st.changed))) t
      () # t := putDeferred1 old () t
   in value # t

||| Configure a single global stripe with an inexpensive unit resource.
||| The synchronous cache TTL applies to permits, not to native connections.
|||
permitConfig : (extra : Nat) -> PoolConfig ()
permitConfig extra = MkPoolConfig (pure ()) (\_ => pure ())
  (duration 60 0)
  (S extra ** LTESucc LTEZero)
  (1 ** (LTESucc LTEZero, LTESucc LTEZero))
  "nghttp2-async"

||| Allocate the resource-pool and its asynchronous cache.
|||
newConnectionPool : Has HTTP2Error es => (extra : Nat)
                 -> WorkerFactory e es -> DispatchLimits -> EventSink
                 -> Async e es (ConnectionPool e es)
newConnectionPool extra factory limits sink = do
  result <- lift1 (newPool 1 (permitConfig extra))
  case result of
    Left _ => throw (ConnectionPoolFailure "initialization")
    Right permits => do
      changed <- lift1 deferred1
      cache <- lift1 (ref1 (MkCache False 0 [] changed))
      pure (MkConnectionPool permits cache factory limits sink)

||| Record one checked-out permit unless shutdown has already begun.
|||
registerCheckout : Ref World (Cache e es) -> F1 World Bool
registerCheckout ref = updateCache ref $ \st =>
  if st.closed then (st, False)
  else ({active := S st.active} st, True)

||| Return a permit before waking asynchronous checkout waiters.
||| A resource-pool error seals the pool rather than losing capacity silently.
|||
returnPermit : ConnectionPool e es -> LocalPool1 World () -> Bool
            -> Async e fs ()
returnPermit (MkConnectionPool permits ref _ _ _) (MkLocalPool1 sid stripe) counted = do
  result <- lift1 (putResource permits (sid, stripe) ())
  let failed = case result of
        Left _ => True
        Right () => False
  lift1 (updateCache ref (\st =>
    ({closed := st.closed || failed,
      active := if counted then pred st.active else st.active} st, ())))

||| Acquire without entering resource-pool's synchronous waiter queue.
||| Priming supplies creation capacity because tryTakeResource is cache-only.
||| Only the generation wait is unmasked by the caller.
|||
takePermit : Has HTTP2Error es => ConnectionPool e es
          -> (Deferred World () -> Async e es ())
          -> Async e es (LocalPool1 World ())
takePermit p@(MkConnectionPool permits ref _ _ _) wait = do
  st <- lift1 (read1 ref)
  if st.closed then throw ConnectionPoolClosed else do
    result <- lift1 (tryTakeResource permits)
    case result of
      Left _ => throw (ConnectionPoolFailure "acquisition")
      Right (Just ((), local)) => do
        registered <- lift1 (registerCheckout ref)
        if registered then pure local else do
          returnPermit p local False
          throw ConnectionPoolClosed
      Right Nothing => do
        primed <- lift1 (primePoolN 1 permits)
        case primed of
          Left _ => throw (ConnectionPoolFailure "priming")
          Right Z => do
            wait st.changed
            takePermit p wait
          Right (S _) => takePermit p wait

||| Stop and join a worker before releasing its capacity.
||| No native or transport storage is released while its driver is running.
|||
stopWorker : Worker e es -> Async e fs ()
stopWorker w = do
  cancel w.fiber
  _ <- join w.fiber
  pure ()

||| Start the scoped transport and publish readiness or its startup outcome.
||| The first publication wins, including when the connector fails early.
|||
startWorker : Has HTTP2Error es => Has NGHTTP2Error es
           => WorkerFactory e es -> DispatchLimits -> EventSink
           -> Async e es (Worker e es)
startWorker factory limits sink = do
  ready <- lift1 once1
  stop <- lift1 (onceOf1 ())
  let run : Async e es () = factory.transportFactory $ \transport =>
        withManagedDriver Client transport limits sink $ \c,d =>
          factory.monitorWorker c $ do
            lift1 (putOnce1 ready (Connected c d))
            awaitOnce stop
  fiber <- start (guaranteeCase run (\outcome =>
    lift1 (putOnce1 ready (StartupEnded outcome))))
  pure (MkWorker fiber ready)

||| A timed-out probe prohibits reuse even before driver shutdown completes.
|||
probeUsable : Connection Client e es -> Async e es Bool
probeUsable c = do
  snapshot <- connectionPingStatus c
  case snapshot.lastProbe of
    ProbeExpired => pure False
    _ => pure True

||| Inspect a cached worker before giving it to another borrower.
||| GOAWAY, EOF, native failure and unreleased streams prohibit reuse.
|||
reusable : Worker e es -> Async e es Bool
reusable w = do
  ready <- lift1 (peekOnce1 w.ready)
  case ready of
    Just (Connected c d) => do
      status <- connectionStatus c
      idle <- managedDispatcherIdle d
      healthy <- probeUsable c
      pure (permitsNewStreams status && status.activeStreams == 0 && idle && healthy)
    _ => pure False

||| Remove one idle worker without exposing it to another checkout.
|||
popIdle : Ref World (Cache e es) -> F1 World (Maybe (Worker e es))
popIdle ref = updateCache ref $ \st => case st.idle of
  [] => (st, Nothing)
  w :: rest => ({idle := rest} st, Just w)

||| Reuse a healthy worker or join an unhealthy one before replacement.
||| This acquisition runs masked so a removed worker is never abandoned.
|||
selectWorker : Has HTTP2Error es => Has NGHTTP2Error es
            => ConnectionPool e es -> Async e es (Worker e es)
selectWorker p@(MkConnectionPool _ ref factory limits sink) = do
  cached <- lift1 (popIdle ref)
  case cached of
    Nothing => startWorker factory limits sink
    Just w => do
      ok <- reusable w
      if ok then pure w else do
        stopWorker w
        selectWorker p

||| Keep a worker only if the cache is still open.
|||
cacheWorker : Ref World (Cache e es) -> Worker e es -> F1 World Bool
cacheWorker ref w = updateCache ref $ \st =>
  if st.closed then (st, False)
  else ({idle := w :: st.idle} st, True)

||| Scope a supervision fiber without leaving a canceled child behind.
|||
withChild : Async e es b -> Async e es a -> Async e es a
withChild child use =
  bracket (start child) (\_ => use) (\f => do
    cancel f
    _ <- join f
    pure ())

||| Restore a typed driver or application outcome without replaying requests.
|||
resolveOutcome : Has HTTP2Error es => Outcome es a -> Async e es a
resolveOutcome (Succeeded a) = pure a
resolveOutcome (Error err) = fail err
resolveOutcome Canceled = throw DriverClosed

||| Race the borrower against the worker's actual termination.
||| This prevents a command waiter from hanging if its owner has failed.
|||
superviseBorrower : Has HTTP2Error es
                 => Worker e es -> Async e es a -> Async e es a
superviseBorrower w use = do
  done <- bqueueOf (Either (Outcome es a) (Outcome es ())) 2
  let app : Async e es a = guaranteeCase use (enqueue done . Left)
  let watch : Async e es () = do
        result <- join w.fiber
        enqueue done (Right result)
  withChild app $ withChild watch $ do
    result <- dequeue done
    case result of
      Left outcome => resolveOutcome outcome
      Right (Error err) => fail err
      Right _ => throw DriverClosed

||| Check out a driver and settle all managed streams before returning it.
||| A callback can multiplex requests within its exclusive checkout.
|||
runCheckout : Has HTTP2Error es => Worker e es
           -> (Connection Client e es -> ManagedDispatcher Client -> Async e es a)
           -> Async e es (a, Bool)
runCheckout w use = do
  ready <- awaitOnce w.ready
  case ready of
    StartupEnded (Error err) => fail err
    StartupEnded _ => throw DriverClosed
    Connected c d => superviseBorrower w $ do
      status <- connectionStatus c
      if permitsNewStreams status then pure () else throw ConnectionDraining
      healthy <- probeUsable c
      if healthy then pure () else throw PingTimeout
      result <- use c d
      after <- connectionStatus c
      idle <- managedDispatcherIdle d
      if after.activeStreams /= 0 || not idle
        then throw PooledConnectionBusy
        else do
          flush c
          status <- connectionStatus c
          healthy <- probeUsable c
          pure (result, permitsNewStreams status && healthy)

||| Check out one reusable client connection.
||| On failure or cancellation, retire the worker before returning its permit.
||| The callback must join all child tasks and release every managed stream.
||| Do not retain a connection or dispatcher handle beyond this callback.
|||
export
withPooledConnection : Has HTTP2Error es => Has NGHTTP2Error es
                    => ConnectionPool e es
                    -> (Connection Client e es -> ManagedDispatcher Client -> Async e es a)
                    -> Async e es a
withPooledConnection p@(MkConnectionPool _ ref _ _ _) use =
  bracketFull
    (\poll => takePermit p (\changed => poll (await changed)))
    (\_ => do
      (result, _) <- bracketFull
        (\_ => selectWorker p)
        (\w => runCheckout w use)
        (\w, outcome => case outcome of
          Succeeded (_, True) => do
            cached <- lift1 (cacheWorker ref w)
            if cached then pure () else stopWorker w
          _ => stopWorker w)
      pure result)
    (\local, _ => returnPermit p local True)

||| Seal the cache, detach idle workers and wake suspended acquisitions.
|||
sealCache : Ref World (Cache e es) -> F1 World (List (Worker e es))
sealCache ref = updateCache ref $ \st =>
  ({closed := True, idle := []} st, st.idle)

||| Wait for registered borrowers to finish their cleanup.
||| The surrounding application must supervise all of its borrower fibers.
|||
awaitReturns : Ref World (Cache e es) -> Async e fs ()
awaitReturns ref = do
  st <- lift1 (read1 ref)
  case st.active of
    Z => pure ()
    S _ => do
      await st.changed
      awaitReturns ref

||| Close every idle worker and wait for checked-out workers to retire.
|||
closeConnectionPool : ConnectionPool e es -> Async e fs ()
closeConnectionPool (MkConnectionPool permits@(MkPool1 _ stripes) ref _ _ _) = do
  idle <- lift1 (sealCache ref)
  traverse_ stopWorker idle
  awaitReturns ref
  _ <- lift1 (destroyAllResources permits stripes)
  pure ()

||| Scope a lazy client connection pool with a positive connection limit.
||| One pool represents one origin and one set of transport credentials.
||| Shutdown cancels idle drivers and waits for structured borrowers to return.
||| Apply application deadlines to connection establishment and checkout.
|||
export
withConnectionPool : Has HTTP2Error es => (maxConnections : Nat)
                  -> TransportFactory e es -> DispatchLimits -> EventSink
                  -> (ConnectionPool e es -> Async e es a) -> Async e es a
withConnectionPool Z _ _ _ _ = throw (ConnectionPoolFailure "zero capacity")
withConnectionPool (S extra) factory limits sink use =
  bracket (newConnectionPool extra (MkWorkerFactory factory (\_, act => act))
                             limits sink) use closeConnectionPool

||| Scope a pool with per-connection keepalive supervision.
||| Probes persist between checkouts when idle probing is enabled.
||| A timed-out worker is retired before another request can reuse it.
|||
export
withKeepalivePool : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
                 => (maxConnections : Nat) -> KeepaliveConfig
                 -> TransportFactory e es -> DispatchLimits -> EventSink
                 -> (ConnectionPool e es -> Async e es a) -> Async e es a
withKeepalivePool Z _ _ _ _ _ = throw (ConnectionPoolFailure "zero capacity")
withKeepalivePool (S extra) cfg factory limits sink use =
  if not (validKeepaliveConfig cfg) then throw InvalidKeepaliveConfig
  else bracket
    (newConnectionPool extra (MkWorkerFactory factory (withKeepalive cfg))
                       limits sink)
    use closeConnectionPool

||| One exclusively owned managed stream on a shared physical connection.
||| The connection and dispatcher are deliberately not exposed.
|||
export
data PooledStream : Type -> List Type -> Type where
  MkPooledStream : Connection Client e es -> ManagedDispatcher Client
                -> StreamId -> PooledStream e es

||| The stream ID is scoped to its physical connection.
|||
export
pooledStreamId : PooledStream e es -> StreamId
pooledStreamId (MkPooledStream _ _ sid) = sid

||| Inspect connection admission and GOAWAY for this stream.
|||
export
pooledStreamStatus : PooledStream e es -> Async e es ConnectionStatus
pooledStreamStatus (MkPooledStream c _ _) = connectionStatus c

||| Handle one event with automatic DATA credit and cancellation cleanup.
|||
export
withPooledStreamEvent : Has HTTP2Error es => PooledStream e es
                     -> (Maybe OwnedEvent -> Async e es a) -> Async e es a
withPooledStreamEvent (MkPooledStream _ d sid) = withStreamEvent d sid

||| Write one bounded DATA fragment, asynchronously awaiting capacity.
|||
export
writePooledData : Has HTTP2Error es => Has NGHTTP2Error es
               => PooledStream e es -> List Bits8 -> DataEnd -> Async e es ()
writePooledData (MkPooledStream c _ sid) bytes end =
  writeDataAsync c sid bytes end

||| Write immutable DATA with asynchronous backpressure and no list conversion.
|||
export
writePooledDataBytes : Has HTTP2Error es => Has NGHTTP2Error es
                    => PooledStream e es -> ByteString -> DataEnd -> Async e es ()
writePooledDataBytes (MkPooledStream c _ sid) bytes end =
  writeDataBytesAsync c sid bytes end

||| Write a gathered payload with bounded DATA fragments and backpressure.
||| Use one writer per stream and reset after an interrupted message.
|||
export
writePooledDataChunks : Has HTTP2Error es => Has NGHTTP2Error es
                   => PooledStream e es -> List ByteString -> DataEnd -> Async e es ()
writePooledDataChunks (MkPooledStream c _ sid) parts end = do
  writeDataChunksAsync c sid parts end

||| Finish the request body after previously accepted DATA can advance.
|||
export
finishPooledBody : Has HTTP2Error es => Has NGHTTP2Error es
                => PooledStream e es -> DataEnd -> Async e es ()
finishPooledBody (MkPooledStream c _ sid) end = finishBodyAsync c sid end

||| Check whether the outbound body buffer can accept another fragment.
|||
export
pooledBodyReady : Has HTTP2Error es => Has NGHTTP2Error es
               => PooledStream e es -> Async e es Bool
pooledBodyReady (MkPooledStream c _ sid) = command c (BodyReady sid)

||| Check whether request trailers can be submitted.
|||
export
pooledTrailersReady : Has HTTP2Error es => Has NGHTTP2Error es
                   => PooledStream e es -> Async e es Bool
pooledTrailersReady (MkPooledStream c _ sid) = command c (TrailersReady sid)

||| Submit trailers on this stream after EOF-before-trailers is emitted.
|||
export
sendPooledTrailers : Has HTTP2Error es => Has NGHTTP2Error es
                  => PooledStream e es -> List Header -> Async e es ()
sendPooledTrailers (MkPooledStream c _ sid) hs = submitTrailersAsync c sid hs

||| Wait for outbound DATA capacity without application-level polling.
||| This observation does not reserve a subsequent write.
|||
export
awaitPooledBodyWritable : Has HTTP2Error es => Has NGHTTP2Error es
                       => PooledStream e es -> Async e es ()
awaitPooledBodyWritable (MkPooledStream c _ sid) = awaitBodyWritable c sid

||| Wait for the native provider to permit request trailers.
|||
export
awaitPooledTrailersWritable : Has HTTP2Error es => Has NGHTTP2Error es
                           => PooledStream e es -> Async e es ()
awaitPooledTrailersWritable (MkPooledStream c _ sid) = awaitTrailersWritable c sid

||| A physical checkout held independently of every individual RPC.
||| Lease counts include reservations and streams undergoing cleanup.
|||
record SharedWorker (e : Type) (es : List Type) where
  constructor MkSharedWorker
  key : Nat
  worker : Worker e es
  ended : Once World (Outcome es ())
  poisoned : Ref World Bool
  leases : Nat

||| The scheduler gate protects the registry, not any native session.
|||
record SharedState (e : Type) (es : List Type) where
  constructor MkSharedState
  sealed : Bool
  nextKey : Nat
  entries : List (SharedWorker e es)

||| A single-origin pool that leases streams instead of entire connections.
|||
export
data MultiplexedPool : Type -> List Type -> Type where
  MkMultiplexedPool : ConnectionPool e es
                   -> Nat -> Nat
                   -> Ref World (SharedState e es)
                   -> Ref World (Maybe (Deferred World ()))
                   -> Ref World (Deferred World ())
                   -> MultiplexedPool e es

||| Broadcast a change without retaining the old subscriber generation.
|||
signalShared : Ref World (Deferred World ()) -> F1 World ()
signalShared ref t =
  let fresh # t := deferred1 t
      old # t := casupdate1 ref (\old => (fresh, old)) t
   in putDeferred1 old () t

||| Acquire the registry gate, waiting only on an observed generation.
|||
lockShared : Ref World (Maybe (Deferred World ()))
          -> Async e es ()
lockShared ref = do
  fresh <- lift1 deferred1
  blocked <- lift1 (casupdate1 ref (\st => case st of
    Nothing => (Just fresh, Nothing)
    Just old => (st, Just old)))
  case blocked of
    Nothing => pure ()
    Just old => do
      await old
      lockShared ref

||| Release the registry and wake all gate contenders.
|||
unlockShared : Ref World (Maybe (Deferred World ())) -> F1 World ()
unlockShared ref t =
  let old # t := casupdate1 ref (\st => (Nothing, st)) t
   in case old of
        Nothing => () # t
        Just changed => putDeferred1 changed () t

||| Serialize only registry transactions.
||| Callers hold a mask until the reservation is installed in its bracket.
|||
withRegistry : Ref World (Maybe (Deferred World ()))
            -> Async e es a -> Async e es a
withRegistry gate action =
  bracket (lockShared gate) (\_ => action) (\_ => lift1 (unlockShared gate))

||| Wake all capacity waiters on SETTINGS, closure and GOAWAY changes.
|||
watchShared : Ref World (Deferred World ()) -> Connection Client e es
           -> Async e es ()
watchShared changed c = do
  (status, generation) <- watchConnection c
  lift1 (signalShared changed)
  case status.phase of
    ConnectionClosed => never
    _ => do
      await generation
      watchShared changed c

||| Keep one physical resource-pool checkout alive for the shared worker.
||| Startup failure and termination are both published to the scheduler.
|||
startShared : Has HTTP2Error es => Has NGHTTP2Error es
           => ConnectionPool e es -> Ref World (Deferred World ())
           -> Nat -> Async e es (SharedWorker e es)
startShared backend changed key = do
  ready <- lift1 once1
  ended <- lift1 once1
  poisoned <- lift1 (ref1 False)
  let run : Async e es () = withPooledConnection backend $ \c,d => do
        lift1 (putOnce1 ready (Connected c d))
        watchShared changed c
  fiber <- start (guaranteeCase run (\outcome => do
    lift1 (putOnce1 ready (StartupEnded outcome))
    lift1 (putOnce1 ended outcome)
    lift1 (signalShared changed)))
  pure (MkSharedWorker key (MkWorker fiber ready) ended poisoned 0)

||| Whether a worker may receive new independent leases.
|||
data SharedAdmission = Starting | AvailableCapacity | Saturated | Retiring

||| Inspect live capacity, retaining reservations until cleanup completes.
|||
sharedAdmission : Nat -> SharedWorker e es -> Async e es SharedAdmission
sharedAdmission local entry = do
  bad <- lift1 (read1 entry.poisoned)
  finished <- lift1 (completedOnce1 entry.ended)
  if bad || finished then pure Retiring else do
    ready <- lift1 (peekOnce1 entry.worker.ready)
    case ready of
      Nothing => pure Starting
      Just (StartupEnded _) => pure Retiring
      Just (Connected c _) => do
        status <- connectionStatus c
        healthy <- probeUsable c
        if not (permitsNewStreams status) || not healthy
          then pure Retiring
          else if not status.peerSettingsReceived
            then pure Starting
            else do
              let capacity = streamCapacity local status
              if entry.leases < capacity && status.activeStreams < capacity
                then pure AvailableCapacity
                else pure Saturated

||| Update an entry by stable registry identity, not stream ID.
|||
replaceShared : SharedWorker e es -> List (SharedWorker e es)
             -> List (SharedWorker e es)
replaceShared entry = map (\x => if x.key == entry.key then entry else x)

||| Retire one idle physical worker before releasing its connection budget.
|||
removeShared : Ref World (SharedState e es) -> SharedWorker e es
            -> Async e fs ()
removeShared ref entry = do
  stopWorker entry.worker
  lift1 (casmod1 ref (\st => {entries := filter (\x => x.key /= entry.key) st.entries} st))

||| Surface connector failure instead of silently looping through connections.
|||
checkStartup : Has HTTP2Error es => SharedWorker e es -> Async e es ()
checkStartup entry = do
  ready <- lift1 (peekOnce1 entry.worker.ready)
  ended <- lift1 (peekOnce1 entry.ended)
  case (ready, ended) of
    (Just (StartupEnded outcome), _) => resolveOutcome outcome
    (Just (Connected c _), Just outcome) => do
      status <- connectionStatus c
      if status.peerSettingsReceived then pure () else resolveOutcome outcome
    _ => pure ()

||| Remove only unusable workers with no outstanding stream leases.
|||
reapShared : Has HTTP2Error es => Nat -> Ref World (SharedState e es)
          -> List (SharedWorker e es) -> Async e es ()
reapShared local ref [] = pure ()
reapShared local ref (entry :: rest) = do
  admission <- sharedAdmission local entry
  case admission of
    Retiring => if entry.leases == 0
      then do
        removeShared ref entry
        checkStartup entry
      else pure ()
    _ => pure ()
  reapShared local ref rest

||| Prefer existing connections, and avoid opening multiple handshakes at once.
|||
chooseShared : Nat -> List (SharedWorker e es)
            -> Async e es (Maybe (SharedWorker e es), Bool)
chooseShared local [] = pure (Nothing, False)
chooseShared local (entry :: rest) = do
  admission <- sharedAdmission local entry
  case admission of
    AvailableCapacity => pure (Just entry, False)
    _ => do
      (found, pending) <- chooseShared local rest
      pure (found, case admission of
        Starting => True
        _ => pending)

||| One scheduling decision, including an exact generation to await.
|||
data Selection : Type -> List Type -> Type where
  Selected : SharedWorker e es -> Selection e es
  Pending : Deferred World () -> Selection e es

||| Reserve a stream under the registry gate or initiate one physical connection.
|||
selectShared : Has HTTP2Error es => Has NGHTTP2Error es
            => MultiplexedPool e es -> Async e es (Selection e es)
selectShared (MkMultiplexedPool backend maximum local ref gate changed) =
  withRegistry gate $ do
    generation <- lift1 (read1 changed)
    initial <- lift1 (read1 ref)
    if initial.sealed then throw ConnectionPoolClosed else pure ()
    reapShared local ref initial.entries
    st <- lift1 (read1 ref)
    (candidate, starting) <- chooseShared local st.entries
    case candidate of
      Just entry => do
        let next : SharedWorker e es
            next = {leases := S entry.leases} entry
        lift1 (write1 ref ({entries := replaceShared next st.entries} st))
        pure (Selected next)
      Nothing =>
        if not starting && length st.entries < maximum
          then do
            entry <- startShared backend changed st.nextKey
            lift1 (write1 ref ({nextKey := S st.nextKey, entries := st.entries ++ [entry]} st))
            pure (Pending generation)
          else pure (Pending generation)

||| Only the capacity wait is unmasked during stream reservation.
|||
reserveShared : Has HTTP2Error es => Has NGHTTP2Error es
             => MultiplexedPool e es
             -> (Deferred World () -> Async e es ())
             -> Async e es (SharedWorker e es)
reserveShared pool wait = do
  result <- selectShared pool
  case result of
    Selected entry => pure entry
    Pending generation => do
      wait generation
      reserveShared pool wait

||| Return capacity after stream cleanup, and never retire a sibling's driver.
|||
returnShared : MultiplexedPool e es -> SharedWorker e es -> Async e fs ()
returnShared (MkMultiplexedPool _ _ local ref gate changed) entry =
  withRegistry gate $ do
    st <- lift1 (read1 ref)
    case find (\x => x.key == entry.key) st.entries of
      Nothing => pure ()
      Just current => do
        let next : SharedWorker e es
            next = {leases := pred current.leases} current
        lift1 (write1 ref ({entries := replaceShared next st.entries} st))
        when (next.leases == 0) $ do
          state <- attempt (sharedAdmission local next)
          case state of
            Right Retiring => removeShared ref next
            _ => pure ()
    lift1 (signalShared changed)

||| Register a stream after native admission. A registration failure seals
||| this worker against future leases, since an admitted ID cannot be forgotten.
|||
registerShared : Has HTTP2Error es => SharedWorker e es
              -> Connection Client e es -> ManagedDispatcher Client
              -> StreamId -> Async e es (PooledStream e es)
registerShared entry c d sid = do
  onAbort (registerManagedStream d sid) (lift1 (write1 entry.poisoned True))
  pure (MkPooledStream c d sid)

||| Retry only capacity or GOAWAY admission failures before native submission.
||| Acquisition is masked, with a native-owner closure race for its reply.
|||
openShared : Has HTTP2Error es => Has NGHTTP2Error es
          => SharedWorker e es -> Connection Client e es -> ManagedDispatcher Client
          -> List Header -> BodyMode -> Async e es (Maybe (PooledStream e es))
openShared entry c d hs mode = do
  healthy <- probeUsable c
  if not healthy then pure Nothing else do
    result <- catch HTTP2Error (acquireCommand c (OpenRequestWithinCapacity hs mode))
    case result of
      Left StreamCapacityUnavailable => pure Nothing
      Left ConnectionDraining => pure Nothing
      Left err => throw err
      Right sid => Just <$> registerShared entry c d sid

||| Settle the managed stream before returning its lease.
||| Cleanup faults retire the physical worker only after siblings finish.
|||
finishShared : Has HTTP2Error es => SharedWorker e es -> PooledStream e es
            -> Ref World (Maybe (HSum es)) -> Async e fs ()
finishShared entry (MkPooledStream _ d sid) failure = do
  result <- attempt (the (Async e es ()) (settleManagedStream d sid))
  case result of
    Right () => pure ()
    Left err => do
      lift1 (write1 failure (Just err))
      lift1 (write1 entry.poisoned True)

||| Run and settle one scoped stream under worker-failure supervision.
|||
runShared : Has HTTP2Error es => Has NGHTTP2Error es
         => SharedWorker e es -> List Header -> BodyMode
         -> (PooledStream e es -> Async e es a) -> Async e es (Maybe a)
runShared entry hs mode use = do
  ready <- lift1 (peekOnce1 entry.worker.ready)
  case ready of
    Just (Connected c d) => superviseBorrower entry.worker $ do
      failure <- lift1 (ref1 (the (Maybe (HSum es)) Nothing))
      result <- bracketFull
        (\_ => openShared entry c d hs mode)
        (\stream => case stream of
          Nothing => pure Nothing
          Just s => Just <$> use s)
        (\stream, _ => case stream of
          Nothing => pure ()
          Just s => finishShared entry s failure)
      err <- lift1 (read1 failure)
      case err of
        Nothing => pure result
        Just err => fail err
    _ => throw DriverClosed

||| Open exactly one managed request on a dynamically selected connection.
||| The callback must join its child tasks before exiting.
||| Returning early, failing or canceling abandons only this stream.
||| Do not retain the stream handle beyond the callback.
|||
export
withPooledStream : Has HTTP2Error es => Has NGHTTP2Error es
                => MultiplexedPool e es -> List Header -> BodyMode
                -> (PooledStream e es -> Async e es a) -> Async e es a
withPooledStream pool hs mode use = do
  result <- bracketFull
    (\poll => reserveShared pool (\generation => poll (await generation)))
    (\entry => runShared entry hs mode use)
    (\entry, _ => returnShared pool entry)
  case result of
    Just value => pure value
    Nothing => withPooledStream pool hs mode use

||| Wait for registered borrowers and their cleanup before stopping workers.
|||
waitForSharedReturns : Ref World (SharedState e es)
                    -> Ref World (Maybe (Deferred World ()))
                    -> Ref World (Deferred World ()) -> Async e fs ()
waitForSharedReturns ref gate changed = do
  let detach : Async e fs (Either (Deferred World ()) (List (SharedWorker e es))) = do
        generation <- lift1 (read1 changed)
        st <- lift1 (read1 ref)
        if all (\x => x.leases == 0) st.entries
          then do
            lift1 (write1 ref ({entries := []} st))
            pure (Right st.entries)
          else pure (Left generation)
  result <- withRegistry gate detach
  case result of
    Right entries => traverse_ (stopWorker . worker) entries
    Left generation => do
      await generation
      waitForSharedReturns ref gate changed

||| Seal the pool and stop all physical workers after structured borrowers exit.
|||
closeShared : MultiplexedPool e es -> Async e fs ()
closeShared (MkMultiplexedPool _ _ _ ref gate changed) = do
  withRegistry gate $ do
    st <- lift1 (read1 ref)
    lift1 (write1 ref ({sealed := True} st))
    lift1 (signalShared changed)
  waitForSharedReturns ref gate changed

||| Allocate the shared registry over the existing physical pool.
|||
newShared : ConnectionPool e es -> Nat -> Nat -> Async e es (MultiplexedPool e es)
newShared backend maximum local = do
  st <- lift1 (ref1 (MkSharedState False 0 []))
  gate <- lift1 (ref1 Nothing)
  changed <- lift1 deferred1
  notification <- lift1 (ref1 changed)
  pure (MkMultiplexedPool backend maximum local st gate notification)

||| Scope a multiplexed pool with bounded physical and dispatcher capacity.
||| Callers awaiting capacity do not enter synchronous resource-pool wait queues.
||| The first peer SETTINGS must arrive before any stream is admitted.
|||
export
withMultiplexedPool : Has HTTP2Error es => Nat -> TransportFactory e es
                   -> DispatchLimits -> EventSink
                   -> (MultiplexedPool e es -> Async e es a) -> Async e es a
withMultiplexedPool maximum factory limits sink use =
  if limits.maxStreams == 0 then throw (ConnectionPoolFailure "zero stream capacity")
  else withConnectionPool maximum factory limits sink $ \backend =>
    bracket (newShared backend maximum limits.maxStreams) use closeShared

||| Scope a multiplexed pool with lifetime keepalive on each physical worker.
|||
export
withKeepaliveMultiplexedPool : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
                           => Nat -> KeepaliveConfig -> TransportFactory e es
                           -> DispatchLimits -> EventSink
                           -> (MultiplexedPool e es -> Async e es a) -> Async e es a
withKeepaliveMultiplexedPool maximum cfg factory limits sink use =
  if limits.maxStreams == 0 then throw (ConnectionPoolFailure "zero stream capacity")
  else withKeepalivePool maximum cfg factory limits sink $ \backend =>
    bracket (newShared backend maximum limits.maxStreams) use closeShared
