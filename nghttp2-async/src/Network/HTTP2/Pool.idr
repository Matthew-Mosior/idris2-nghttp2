module Network.HTTP2.Pool

import Data.Linear.Deferred
import Data.Linear.Ref1
import Data.Nat
import Data.Pool
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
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
