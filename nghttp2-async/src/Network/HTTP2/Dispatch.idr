module Network.HTTP2.Dispatch

import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import Network.HTTP2.Command
import Network.HTTP2.Connection
import Network.HTTP2.Error
import Network.HTTP2.Event
import Network.HTTP2.Transport

%default covering

||| Admission limits for the dispatcher.
||| Closed streams count until released, and empty events count as events.
||| Payload bytes count both slices, not the Idris object overhead.
|||
public export
record DispatchLimits where
  constructor MkDispatchLimits
  maxStreams : Nat
  maxEventsPerStream : Nat
  maxBytesPerStream : Nat

||| Conservative limits for a single HTTP/2 connection.
|||
public export
defaultDispatchLimits : DispatchLimits
defaultDispatchLimits = MkDispatchLimits 32 256 262144

||| A stream's bounded FIFO and native closure state.
|||
record Slot where
  constructor MkSlot
  sid : Int32
  accepted : Bool
  ended : Bool
  front : List OwnedEvent
  back : List OwnedEvent
  count : Nat
  bytes : Nat
  leased : Bool
  fault : Maybe HTTP2Error
  credit : Bits64
  resetPending : Bool
  working : Bool

||| An atomic snapshot and its broadcast change notification.
|||
record DispatchState where
  constructor MkDispatchState
  stopped : Bool
  draining : Bool
  slots : List Slot
  changed : Deferred World ()

||| Scoped stream queues for one endpoint.
||| Pair this handle only with the connection that publishes its events.
|||
export
data Dispatcher : Role -> Type where
  MkDispatcher : (role : Role) -> DispatchLimits
              -> Ref World DispatchState -> Dispatcher role

||| Keep the state unchanged or publish a replacement stream table.
|||
data Change a = Keep a | Replace (List Slot) a | MarkDraining a

||| Allocate the initial generation of a dispatcher.
|||
newDispatcher : (role : Role) -> DispatchLimits -> F1 World (Dispatcher role)
newDispatcher role limits t =
  let changed # t := deferred1 t
      ref # t := ref1 (MkDispatchState False False [] changed) t
   in MkDispatcher role limits ref # t

||| Commit a pure transition and wake observers of the old generation.
||| Waiting operations never sleep between inspecting state and subscribing.
||| A failed CAS never performs its notification.
|||
transition : {0 a : Type} -> Dispatcher role
          -> (DispatchState -> Change a) -> F1 World a
transition {a} (MkDispatcher _ _ ref) step t =
  let fresh # t := deferred1 t
      (result, wake) # t := casupdate1 ref (update fresh) t
   in case wake of
        Nothing => result # t
        Just old =>
          let () # t := putDeferred1 old () t
           in result # t
  where
    ||| Only a state replacement retires the current notification.
    |||
    update : Deferred World () -> DispatchState
          -> (DispatchState, (a, Maybe (Deferred World ())))
    update fresh st =
      case step st of
        Keep result => (st, (result, Nothing))
        Replace entries result =>
          (MkDispatchState st.stopped st.draining entries fresh, (result, Just st.changed))
        MarkDraining result =>
          (MkDispatchState st.stopped True st.slots fresh, (result, Just st.changed))

||| Invalidate the dispatcher and wake all suspended readers and acceptors.
|||
closeDispatcher : Dispatcher role -> F1 World ()
closeDispatcher (MkDispatcher _ _ ref) t =
  let fresh # t := deferred1 t
      old # t := casupdate1 ref
        (\st => (MkDispatchState True st.draining [] fresh, st.changed)) t
      () # t := putDeferred1 old () t
   in () # t

||| Scope a dispatcher independently of a transport, useful for tests.
||| All its handles become invalid when the callback exits.
|||
export
withDispatcher : (role : Role) -> DispatchLimits
              -> (Dispatcher role -> Async e es a) -> Async e es a
withDispatcher role limits use =
  bracket (lift1 (newDispatcher role limits)) use
          (\d => lift1 (closeDispatcher d))

||| Find a stream by its wire ID.
|||
lookupSlot : Int32 -> List Slot -> Maybe Slot
lookupSlot _ [] = Nothing
lookupSlot sid (x :: xs) =
  if x.sid == sid then Just x else lookupSlot sid xs

||| Replace an existing stream without changing discovery order.
|||
replaceSlot : Slot -> List Slot -> List Slot
replaceSlot x [] = []
replaceSlot x (y :: ys) =
  if x.sid == y.sid then x :: ys else y :: replaceSlot x ys

||| Count retained bytes using the owned payload, not untrusted metadata.
|||
payloadSize : OwnedEvent -> Nat
payloadSize ev = OwnedEvent.firstSize ev + OwnedEvent.secondSize ev

||| Identify the terminal native stream notification.
|||
terminal : OwnedEvent -> Bool
terminal ev = case ev.metadata.kind of
  StreamEnded => True
  _ => False

||| Select stream traffic rather than connection-level control traffic.
||| Late FrameNotSent notifications are sent to the control sink.
|||
streamTraffic : OwnedEvent -> Bool
streamTraffic ev =
  if ev.metadata.stream <= 0 then False
  else case ev.metadata.kind of
    BeginHeaders => True
    HeaderField => True
    DataChunk => True
    StreamEnded => True
    FrameReceived => case ev.metadata.frame of
      HeadersFrame => True
      DataFrame => True
      ResetFrame => True
      _ => False
    _ => False

||| A new incoming header block can announce a stream.
|||
announce : OwnedEvent -> Bool
announce ev = case ev.metadata.kind of
  BeginHeaders => True
  _ => False

||| Whether a newly observed stream needs to be accepted by the server.
|||
alreadyAccepted : Role -> Bool
alreadyAccepted Client = True
alreadyAccepted Server = False

||| Append a single event without exceeding either per-stream bound.
|||
appendEvent : DispatchLimits -> Slot -> OwnedEvent -> Either HTTP2Error Slot
appendEvent limits slot ev =
  let n = payloadSize ev
   in if slot.count >= limits.maxEventsPerStream ||
         slot.bytes + n > limits.maxBytesPerStream
        then Left (StreamQueueFull slot.sid)
        else Right ({ended := terminal ev, back := ev :: slot.back,
                     count := S slot.count, bytes := slot.bytes + n} slot)

||| Create a new empty stream entry.
|||
emptySlot : Role -> Int32 -> Slot
emptySlot role sid = MkSlot sid (alreadyAccepted role) False [] [] 0 0 False Nothing 0 False False

||| Route one event in a pure, retryable CAS transition.
||| Unknown non-opening frames and late notifications go to the control sink.
|||
route : Role -> DispatchLimits -> OwnedEvent -> DispatchState
     -> Change (Either HTTP2Error Bool)
route role limits ev st =
  if st.stopped then Keep (Left DispatcherClosed)
  else if not (streamTraffic ev) then Keep (Right False)
  else case lookupSlot ev.metadata.stream st.slots of
    Just slot =>
      if slot.ended then Keep (Right False)
      else case appendEvent limits slot ev of
        Left err => Keep (Left err)
        Right next => Replace (replaceSlot next st.slots) (Right True)
    Nothing =>
      if announce ev || clientClosure role ev
        then if length st.slots >= limits.maxStreams
          then Keep (Left DispatchCapacityExceeded)
          else case appendEvent limits (emptySlot role ev.metadata.stream) ev of
            Left err => Keep (Left err)
            Right slot => Replace (st.slots ++ [slot]) (Right True)
        else Keep (Right False)
  where
    ||| Preserve a client stream's terminal event even before registration.
    |||
    clientClosure : Role -> OwnedEvent -> Bool
    clientClosure Client event = terminal event
    clientClosure Server _ = False

||| Seal server acceptance once the local GOAWAY is serialized.
||| Existing unaccepted entries remain available to the application.
|||
observeDrain : Dispatcher role -> OwnedEvent -> F1 World ()
observeDrain d ev = case ev.metadata.kind of
  GoAwaySent => transition d $ \st =>
    if st.stopped || st.draining then Keep () else MarkDraining ()
  _ => unit1

||| Construct a synchronous event sink for the existing native owner.
||| Capacity failure is fatal to the driver rather than silently dropping DATA
||| or blocking its progress. Control events bypass the stream queues.
|||
export
dispatchEvent : Dispatcher role -> EventSink -> EventSink
dispatchEvent d@(MkDispatcher role limits _) control ev t =
  let () # t := observeDrain d ev t
      result # t := transition d (route role limits ev) t
   in case result of
        Left err => Left err # t
        Right True => Right () # t
        Right False => control ev t

||| Run the existing driver with independent bounded stream queues.
||| The callback must supervise its stream tasks inside this scope.
|||
export
withMultiplexedDriver : Has NGHTTP2Error es => Has HTTP2Error es
                     => (role : Role) -> Transport e es -> DispatchLimits
                     -> EventSink
                     -> (Connection role e es -> Dispatcher role -> Async e es a)
                     -> Async e es a
withMultiplexedDriver role transport limits control use =
  withDispatcher role limits $ \d =>
    withDriver role transport (dispatchEvent d control) $ \c => use c d

||| Register the ID of a locally submitted request.
||| The response or terminal event may already have created the entry.
|||
registerEntry : Dispatcher Client -> StreamId -> F1 World (Either HTTP2Error ())
registerEntry d@(MkDispatcher _ limits _) sid = transition d $ \st =>
  if st.stopped then Keep (Left DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Just _ => Keep (Right ())
    Nothing =>
      if length st.slots >= limits.maxStreams
        then Keep (Left DispatchCapacityExceeded)
        else Replace (st.slots ++ [emptySlot Client sid.streamId]) (Right ())

||| Submit a client request and register the resulting stream ID.
||| Propagate admission failure out of the driver scope, since the request
||| may already have been accepted by nghttp2.
|||
export
openStream : Has NGHTTP2Error es => Has HTTP2Error es
          => Connection Client e es -> Dispatcher Client
          -> List Header -> BodyMode -> Async e es StreamId
openStream c d headers mode = do
  sid <- command c (OpenRequest headers mode)
  eliftEither (registerEntry d sid)
  pure sid

||| Results of one atomic read or accept attempt.
|||
data PollResult a = Available a | WaitFor (Deferred World ()) | Rejected HTTP2Error

||| Find the first unaccepted stream in discovery order.
|||
unaccepted : List Slot -> Maybe Slot
unaccepted [] = Nothing
unaccepted (x :: xs) = if x.accepted then unaccepted xs else Just x

||| Atomically claim the next discovered server stream.
|||
pollAccept : DispatchState -> Change (PollResult StreamId)
pollAccept st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case unaccepted st.slots of
    Nothing => Keep (WaitFor st.changed)
    Just slot =>
      let next = {accepted := True} slot
       in Replace (replaceSlot next st.slots) (Available (MkStreamId slot.sid))

||| Wait for an incoming server stream, without blocking the native owner.
||| The first header block may still be arriving when this returns.
||| Consume through its completed HEADERS event before handling the request.
|||
export
acceptStream : Has HTTP2Error es => Dispatcher Server -> Async e es StreamId
acceptStream d = do
  result <- lift1 (transition d pollAccept)
  case result of
    Available sid => pure sid
    Rejected err => throw err
    WaitFor changed => do
      await changed
      acceptStream d

||| Claim a pending stream or finish acceptance after serialized local GOAWAY.
|||
pollAcceptOrDrain : DispatchState -> Change (PollResult (Maybe StreamId))
pollAcceptOrDrain st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case unaccepted st.slots of
    Just slot =>
      let next : Slot
          next = {accepted := True} slot
       in Replace (replaceSlot next st.slots) (Available (Just (MkStreamId slot.sid)))
    Nothing => if st.draining then Keep (Available Nothing)
                 else Keep (WaitFor st.changed)

||| Claim a stream with a caller-controlled cancelable wait.
||| The claim itself can remain masked until the handler is registered.
|||
acceptStreamOrDrainWith : Has HTTP2Error es => Dispatcher Server
                       -> (Deferred World () -> Async e es ())
                       -> Async e es (Maybe StreamId)
acceptStreamOrDrainWith d wait = do
  result <- lift1 (transition d pollAcceptOrDrain)
  case result of
    Available sid => pure sid
    Rejected err => throw err
    WaitFor changed => do
      wait changed
      acceptStreamOrDrainWith d wait

||| Accept existing pending requests until local GOAWAY seals the dispatcher.
||| Nothing means no further server requests will be admitted.
||| A received peer GOAWAY alone does not seal incoming request acceptance.
|||
export
acceptStreamOrDrain : Has HTTP2Error es => Dispatcher Server
                   -> Async e es (Maybe StreamId)
acceptStreamOrDrain d = acceptStreamOrDrainWith d await

||| Wait until every discovered stream has been explicitly released.
|||
pollEmpty : DispatchState -> Change (PollResult ())
pollEmpty st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case st.slots of
    [] => Keep (Available ())
    _ => Keep (WaitFor st.changed)

||| Await queue and lease retirement without a polling loop.
|||
awaitEmpty : Has HTTP2Error es => Dispatcher role -> Async e es ()
awaitEmpty d = do
  result <- lift1 (transition d pollEmpty)
  case result of
    Available () => pure ()
    Rejected err => throw err
    WaitFor changed => do
      await changed
      awaitEmpty d

||| Begin local draining and wait for native closure and application release.
||| Existing stream tasks must continue draining and releasing their queues.
|||
export
drainMultiplexedConnection : Has NGHTTP2Error es => Has HTTP2Error es
                          => Connection role e es -> Dispatcher role
                          -> Async e es ()
drainMultiplexedConnection c d = do
  _ <- beginDrain c
  awaitDrained c
  awaitEmpty d
  flush c

||| Pop from the front, reversing the rear only when necessary.
|||
popSlot : Slot -> Maybe (OwnedEvent, Slot)
popSlot slot =
  case slot.front of
    ev :: rest => Just (ev, {front := rest} slot)
    [] => case reverse slot.back of
      [] => Nothing
      ev :: rest => Just (ev, {front := rest, back := []} slot)

||| Remove one FIFO entry, retaining terminal state until explicit release.
|||
pollEvent : StreamId -> DispatchState -> Change (PollResult (Maybe OwnedEvent))
pollEvent sid st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Rejected (UnknownDispatchedStream sid.streamId))
    Just slot => case popSlot slot of
      Nothing =>
        if slot.ended then Keep (Available Nothing)
          else Keep (WaitFor st.changed)
      Just (ev, rest) =>
        let next = {count := minus slot.count 1,
                    bytes := minus slot.bytes (payloadSize ev)} rest
         in Replace (replaceSlot next st.slots) (Available (Just ev))

||| Receive the next stream event in native order.
||| Nothing means native closure and a fully drained stream queue.
||| Use one reader per stream. Dequeue does not grant DATA window credit.
|||
export
nextStreamEvent : Has HTTP2Error es => Dispatcher role -> StreamId
               -> Async e es (Maybe OwnedEvent)
nextStreamEvent d sid = do
  result <- lift1 (transition d (pollEvent sid))
  case result of
    Available ev => pure ev
    Rejected err => throw err
    WaitFor changed => do
      await changed
      nextStreamEvent d sid

||| Remove a stream only after native closure and complete queue drainage.
|||
releaseEntry : StreamId -> DispatchState -> Change (Either HTTP2Error ())
releaseEntry sid st =
  if st.stopped then Keep (Left DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Left (UnknownDispatchedStream sid.streamId))
    Just slot =>
      if slot.ended && slot.count == 0 && slot.accepted
        then Replace (filter (\x => x.sid /= sid.streamId) st.slots) (Right ())
        else Keep (Left (StreamNotDrained sid.streamId))

||| Release a drained, closed stream and recover its admission slot.
||| The application remains responsible for outstanding DATA credit.
|||
export
releaseStream : Has HTTP2Error es => Dispatcher role -> StreamId -> Async e es ()
releaseStream d sid = eliftEither (transition d (releaseEntry sid))

||| Request cancellation of only this stream with RST_STREAM CANCEL.
||| Continue draining until StreamEnded before releasing the stream.
||| Native command acceptance does not imply immediate peer delivery.
|||
export
cancelStream : Has HTTP2Error es => Has NGHTTP2Error es
            => Connection role e es -> StreamId -> Async e es ()
cancelStream c sid = command c (Reset sid System.NGHTTP2.Stream.Cancel)

||| A dispatcher that owns DATA credit and stream overload recovery.
||| Its enclosed manual dispatcher cannot escape through the managed API.
|||
export
data ManagedDispatcher : Role -> Type where
  MkManaged : Dispatcher role -> ManagedDispatcher role

||| Count only DATA bytes, not headers or frame metadata.
|||
dataSize : OwnedEvent -> Bits64
dataSize ev = case ev.metadata.kind of
  DataChunk => cast (OwnedEvent.firstSize ev)
  _ => 0

||| Credit from queued DATA, excluding any event leased to a handler.
|||
queuedCredit : Slot -> Bits64
queuedCredit slot =
  sum (map dataSize slot.front) + sum (map dataSize slot.back)

||| Discard all queued events but retain active leases and existing credit.
|||
clearQueue : Slot -> Slot
clearQueue slot = {front := [], back := [], count := 0, bytes := 0} slot

||| Return connection credit for discarded DATA without reviving its stream.
|||
discardCredit : Bits64 -> List OwnerAction
discardCredit 0 = []
discardCredit n = [ReturnConnectionCredit n]

||| Only initial header categories may create unregistered stream entries.
||| nghttp2 reports category 0 for requests and 1 for initial responses.
||| Subsequent header blocks must not resurrect an already refused stream.
|||
initialHeaders : Role -> OwnedEvent -> Bool
initialHeaders Server ev = announce ev && ev.metadata.code == 0
initialHeaders Client ev = announce ev && ev.metadata.code == 1

||| A managed route either delegates a control event or returns owner actions.
|||
data ManagedRoute = ControlEvent | Routed (List OwnerAction)

||| Overflow discards queued and incoming DATA and marks the stream failed.
||| A terminal event closes the slot directly, without sending another reset.
|||
overflow : Slot -> OwnedEvent -> (Slot, List OwnerAction)
overflow slot ev =
  let failure = StreamQueueFull slot.sid
      next = {ended := terminal ev, fault := Just failure} (clearQueue slot)
      reset = if terminal ev then []
                else [ResetOwnerStream (MkStreamId slot.sid) EnhanceYourCalm]
   in (next, reset ++ discardCredit (queuedCredit slot + dataSize ev))

||| Route a managed event into one existing slot.
||| Overloaded or canceled streams drop further DATA with connection credit.
|||
routeManagedSlot : DispatchLimits -> Slot -> OwnedEvent -> List Slot
                -> Change (Either HTTP2Error ManagedRoute)
routeManagedSlot limits slot ev entries =
  case slot.fault of
    Just _ =>
      let next = {ended := slot.ended || terminal ev,
                  resetPending := slot.resetPending && not (terminal ev)} slot
       in Replace (replaceSlot next entries)
                  (Right (Routed (discardCredit (dataSize ev))))
    Nothing =>
      if slot.ended
        then Keep (Right (Routed (discardCredit (dataSize ev))))
        else case appendEvent limits slot ev of
          Right next => Replace (replaceSlot next entries) (Right (Routed []))
          Left _ =>
            let (next, actions) = overflow slot ev
             in Replace (replaceSlot next entries) (Right (Routed actions))

||| Refuse new server streams when the admission table is full.
||| Unregistered local client admission still fails the driver.
||| Unknown DATA can belong to a refused stream and must restore connection credit.
|||
routeManaged : Role -> DispatchLimits -> OwnedEvent -> DispatchState
            -> Change (Either HTTP2Error ManagedRoute)
routeManaged role limits ev st =
  if st.stopped then Keep (Left DispatcherClosed)
  else if not (streamTraffic ev) then Keep (Right ControlEvent)
  else case lookupSlot ev.metadata.stream st.slots of
    Just slot => routeManagedSlot limits slot ev st.slots
    Nothing =>
      if initialHeaders role ev || clientEnd role ev
        then if length st.slots >= limits.maxStreams
          then case role of
            Client => Keep (Left DispatchCapacityExceeded)
            Server => Keep (Right (Routed
              [ResetOwnerStream (MkStreamId ev.metadata.stream) RefusedStream]))
          else
            let slot = emptySlot role ev.metadata.stream
             in case appendEvent limits slot ev of
                  Right next => Replace (st.slots ++ [next]) (Right (Routed []))
                  Left _ =>
                    let (next, actions) = overflow slot ev
                     in Replace (st.slots ++ [next]) (Right (Routed actions))
        else Keep (Right (Routed (discardCredit (dataSize ev))))
  where
    ||| Preserve closure that races registration of a local request.
    |||
    clientEnd : Role -> OwnedEvent -> Bool
    clientEnd Client event = terminal event
    clientEnd Server _ = False

||| Return immediate overload actions to the session owner.
|||
managedSink : Dispatcher role -> EventSink -> ActionSink
managedSink d@(MkDispatcher role limits _) control ev t =
  let () # t := observeDrain d ev t
      result # t := transition d (routeManaged role limits ev) t
   in case result of
        Left err => Left err # t
        Right (Routed actions) => Right actions # t
        Right ControlEvent =>
          let result # t := control ev t
           in case result of
                Left err => Left err # t
                Right () => Right [] # t

||| Acquire exactly one event lease, excluding concurrent readers of a stream.
||| Faulted streams report their local error rather than delivering stale DATA.
|||
pollLease : StreamId -> DispatchState -> Change (PollResult (Maybe OwnedEvent))
pollLease sid st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Rejected (UnknownDispatchedStream sid.streamId))
    Just slot => case slot.fault of
      Just err => Keep (Rejected err)
      Nothing =>
        if slot.leased then Keep (Rejected (StreamHandlerActive sid.streamId))
        else case popSlot slot of
          Nothing =>
            if slot.ended then Keep (Available Nothing)
              else Keep (WaitFor st.changed)
          Just (ev, rest) =>
            let next = {leased := True, count := minus slot.count 1,
                        bytes := minus slot.bytes (payloadSize ev)} rest
             in Replace (replaceSlot next st.slots) (Available (Just ev))

||| Wait only while the queue is empty, using the caller's unmask operation.
||| The atomic dequeue itself stays inside the masked acquisition.
|||
acquireLease : Has HTTP2Error es => Dispatcher role -> StreamId
            -> (Deferred World () -> Async e es ())
            -> Async e es (Maybe OwnedEvent)
acquireLease d sid wait = do
  result <- lift1 (transition d (pollLease sid))
  case result of
    Available ev => pure ev
    Rejected err => throw err
    WaitFor changed => do
      wait changed
      acquireLease d sid wait

||| On handler failure or cancellation, abandon the rest of this stream.
||| Preserve the initial fault and never reset a stream twice.
|||
abortSlot : Slot -> Slot
abortSlot slot = case slot.fault of
  Just _ => slot
  Nothing =>
    {fault := Just (ManagedStreamCanceled slot.sid),
     credit := slot.credit + queuedCredit slot,
     resetPending := not slot.ended} (clearQueue slot)

||| Publish a credit obligation exactly once when a lease is finalized.
||| The finalizer never waits on the native owner or on a bounded mailbox.
|||
finishLease : StreamId -> OwnedEvent -> Bool -> DispatchState -> Change ()
finishLease sid ev success st =
  if st.stopped then Keep ()
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep ()
    Just slot =>
      if not slot.leased then Keep ()
      else
        let next : Slot
            next = {leased := False,
                    credit := slot.credit + dataSize ev} slot
            final : Slot
            final = if success then next else abortSlot next
         in Replace (replaceSlot final st.slots) ()

||| Handle one event and return DATA credit after the callback completes.
||| Exceptions and cancellation discard the remaining stream and schedule CANCEL.
||| Waiting for an event is cancelable and does not consume an event on its own.
||| Nothing denotes a closed, fully drained stream.
|||
export
withStreamEvent : Has HTTP2Error es => ManagedDispatcher role -> StreamId
               -> (Maybe OwnedEvent -> Async e es a) -> Async e es a
withStreamEvent (MkManaged d) sid use =
  bracketFull
    (\poll => acquireLease d sid (\changed => poll (await changed)))
    use
    (\event, outcome => case event of
      Nothing => pure ()
      Just ev => lift1 (transition d (finishLease sid ev (succeeded outcome))))
  where
    ||| Only a normally completed callback preserves the remainder of the stream.
    |||
    succeeded : Outcome es a -> Bool
    succeeded (Succeeded _) = True
    succeeded _ = False

||| Pending actions are coalesced by stream instead of stored per DATA chunk.
|||
data CreditWork
  = Credit StreamId Bits64
  | DiscardedCredit StreamId Bits64
  | CancelWork StreamId

||| Select one bounded native operation from the stream table.
|||
findWork : List Slot -> Maybe (Slot, CreditWork)
findWork [] = Nothing
findWork (slot :: rest) =
  if slot.working then findWork rest
  else if slot.resetPending
    then Just ({resetPending := False, working := True} slot,
               CancelWork (MkStreamId slot.sid))
    else if slot.credit == 0 then findWork rest
    else
      let n = min slot.credit 2147483647
          sid = MkStreamId slot.sid
          work = case slot.fault of
            Nothing => Credit sid n
            Just _ => DiscardedCredit sid n
       in Just ({credit := slot.credit - n, working := True} slot, work)

||| Atomically transfer one obligation to the supervised credit worker.
|||
pollWork : Int32 -> DispatchState -> Change (PollResult CreditWork)
pollWork last st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case findWork (filter (\x => x.sid > last) st.slots ++
                      filter (\x => x.sid <= last) st.slots) of
    Nothing => Keep (WaitFor st.changed)
    Just (slot, work) =>
      Replace (replaceSlot slot st.slots) (Available work)

||| Mark a native operation complete only after command acknowledgement.
|||
completeWork : StreamId -> DispatchState -> Change ()
completeWork sid st = case lookupSlot sid.streamId st.slots of
  Nothing => Keep ()
  Just slot => Replace (replaceSlot ({working := False} slot) st.slots) ()

||| Apply credit or cancellation exclusively through the session owner's mailbox.
||| If the native command fails the complete driver scope fails.
|||
runCreditWork : Has NGHTTP2Error es => Has HTTP2Error es
             => Connection role e es -> CreditWork -> Async e es StreamId
runCreditWork c (Credit sid n) = do
  command c (Consume sid n)
  pure sid
runCreditWork c (DiscardedCredit sid n) = do
  command c (ConsumeConnection n)
  pure sid
runCreditWork c (CancelWork sid) = do
  command c (Reset sid System.NGHTTP2.Stream.Cancel)
  pure sid

||| The supervised worker drains coalesced, durable credit obligations.
||| It is canceled only when the managed driver scope terminates.
|||
creditLoop : Has NGHTTP2Error es => Has HTTP2Error es
          => Connection role e es -> Dispatcher role -> Int32 -> Async e es ()
creditLoop c d last = do
  result <- lift1 (transition d (pollWork last))
  case result of
    Available work => do
      sid <- runCreditWork c work
      lift1 (transition d (completeWork sid))
      creditLoop c d sid.streamId
    Rejected err => throw err
    WaitFor changed => do
      await changed
      creditLoop c d last

||| Scope a worker or application fiber with structured cancellation.
|||
managedChild : Async e es b -> Async e es a -> Async e es a
managedChild child use =
  bracket (start child) (\_ => use) (\f => do
    cancel f
    _ <- join f
    pure ())

||| A credit worker failure must not leave the user waiting forever.
|||
superviseCredit : Has NGHTTP2Error es => Has HTTP2Error es
               => Connection role e es -> Dispatcher role
               -> Async e es a -> Async e es a
superviseCredit c d use = do
  done <- bqueueOf (Either (Outcome es a) (Outcome es ())) 2
  let worker : Async e es () = guaranteeCase (creditLoop c d 0) (enqueue done . Right)
  let app : Async e es a = guaranteeCase use (enqueue done . Left)
  managedChild worker $ managedChild app $ do
    result <- dequeue done
    case result of
      Left (Succeeded value) => pure value
      Left (Error err) => fail err
      Left Canceled => throw DriverClosed
      Right (Error err) => fail err
      Right _ => throw WorkerStopped

||| Run the multiplexed driver with automatic DATA credit and local overload reset.
||| Do not send manual Consume or ConsumeConnection commands for managed events.
||| The callback must supervise all stream tasks inside this scope.
|||
export
withManagedDriver : Has NGHTTP2Error es => Has HTTP2Error es
                 => (role : Role) -> Transport e es -> DispatchLimits -> EventSink
                 -> (Connection role e es -> ManagedDispatcher role -> Async e es a)
                 -> Async e es a
withManagedDriver role transport limits control use =
  withDispatcher role limits $ \d =>
    withActionDriver role transport (managedSink d control) $ \c =>
      superviseCredit c d (use c (MkManaged d))

||| Submit a request to the managed dispatcher.
||| As with openStream, propagate a local admission failure out of the scope.
|||
export
openManagedStream : Has NGHTTP2Error es => Has HTTP2Error es
                 => Connection Client e es -> ManagedDispatcher Client
                 -> List Header -> BodyMode -> Async e es StreamId
openManagedStream c (MkManaged d) = openStream c d

||| Register an already acquired capacity-checked stream.
||| The pool masks native submission and registration as one acquisition.
|||
export
registerManagedStream : Has HTTP2Error es => ManagedDispatcher Client
                     -> StreamId -> Async e es ()
registerManagedStream (MkManaged d) sid = eliftEither (registerEntry d sid)

||| Discover the next managed server stream.
|||
export
acceptManagedStream : Has HTTP2Error es => ManagedDispatcher Server
                   -> Async e es StreamId
acceptManagedStream (MkManaged d) = acceptStream d

||| Abandon a stream and schedule its queued DATA credit and reset.
|||
abortEntry : StreamId -> DispatchState -> Change (Either HTTP2Error ())
abortEntry sid st =
  if st.stopped then Keep (Left DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Left (UnknownDispatchedStream sid.streamId))
    Just slot => Replace (replaceSlot (abortSlot slot) st.slots) (Right ())

||| Abandon a managed stream outside an event callback.
||| An active lease remains owned by its handler until finalization.
|||
export
abortManagedStream : Has HTTP2Error es => ManagedDispatcher role -> StreamId
                  -> Async e es ()
abortManagedStream (MkManaged d) sid =
  eliftEither (transition d (abortEntry sid))

||| Keep closed entries until all credit obligations have been acknowledged.
||| A faulted stream can wait for its native reset and closure.
|||
pollRelease : StreamId -> DispatchState -> Change (PollResult ())
pollRelease sid st =
  if st.stopped then Keep (Rejected DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Rejected (UnknownDispatchedStream sid.streamId))
    Just slot =>
      if not slot.accepted || slot.count /= 0
        then Keep (Rejected (StreamNotDrained sid.streamId))
      else if slot.leased then Keep (Rejected (StreamHandlerActive sid.streamId))
      else if not slot.ended
        then case slot.fault of
          Nothing => Keep (Rejected (StreamNotDrained sid.streamId))
          Just _ => Keep (WaitFor st.changed)
      else if slot.credit /= 0 || slot.resetPending || slot.working
        then Keep (WaitFor st.changed)
        else Replace (filter (\x => x.sid /= sid.streamId) st.slots)
                     (Available ())

||| Recover a managed stream's capacity after native closure and credit completion.
||| For a faulted stream, waits asynchronously for the reset to complete.
|||
export
releaseManagedStream : Has HTTP2Error es => ManagedDispatcher role -> StreamId
                    -> Async e es ()
releaseManagedStream m@(MkManaged d) sid = do
  result <- lift1 (transition d (pollRelease sid))
  case result of
    Available () => pure ()
    Rejected err => throw err
    WaitFor changed => do
      await changed
      releaseManagedStream m sid

||| Accept existing managed requests until local GOAWAY seals the dispatcher.
|||
export
acceptManagedStreamOrDrain : Has HTTP2Error es => ManagedDispatcher Server
                          -> Async e es (Maybe StreamId)
acceptManagedStreamOrDrain (MkManaged d) = acceptStreamOrDrain d

||| Acquire the next managed request with a caller-controlled wait.
||| Use a cancellation mask around the claim and handler registration.
|||
export
acceptManagedStreamOrDrainWith : Has HTTP2Error es => ManagedDispatcher Server
                              -> (Deferred World () -> Async e es ())
                              -> Async e es (Maybe StreamId)
acceptManagedStreamOrDrainWith (MkManaged d) = acceptStreamOrDrainWith d

||| Drain native streams and all managed queues, leases and credit obligations.
||| Run this in the connection supervisor while stream tasks remain active.
||| The application must explicitly release each stream.
|||
export
drainManagedConnection : Has NGHTTP2Error es => Has HTTP2Error es
                      => Connection role e es -> ManagedDispatcher role
                      -> Async e es ()
drainManagedConnection c (MkManaged d) = drainMultiplexedConnection c d

||| Check whether a managed dispatcher retains any streams or credit work.
||| A stopped dispatcher is never a candidate for connection reuse.
|||
export
managedDispatcherIdle : ManagedDispatcher role -> Async e es Bool
managedDispatcherIdle (MkManaged d) =
  lift1 (transition d (\st => Keep (not st.stopped && null st.slots)))

||| Observe dispatcher idleness and the exact next change notification.
|||
export
watchManagedIdle : ManagedDispatcher role -> Async e es (Bool, Deferred World ())
watchManagedIdle (MkManaged d) =
  lift1 (transition d (\st => Keep (not st.stopped && null st.slots, st.changed)))

||| Abandon unfinished traffic, but preserve a completely drained stream.
||| The owner still accounts for native closure and all pending credit.
|||
settleEntry : StreamId -> DispatchState -> Change (Either HTTP2Error ())
settleEntry sid st =
  if st.stopped then Keep (Left DispatcherClosed)
  else case lookupSlot sid.streamId st.slots of
    Nothing => Keep (Left (UnknownDispatchedStream sid.streamId))
    Just slot =>
      if slot.leased then Keep (Left (StreamHandlerActive sid.streamId))
      else if slot.ended && slot.count == 0 then Keep (Right ())
      else Replace (replaceSlot (abortSlot slot) st.slots) (Right ())

||| Settle a scoped managed stream even if its callback failed or canceled.
||| The caller must have joined every child event handler first.
|||
export
settleManagedStream : Has HTTP2Error es => ManagedDispatcher role
                   -> StreamId -> Async e es ()
settleManagedStream m@(MkManaged d) sid = do
  eliftEither (transition d (settleEntry sid))
  releaseManagedStream m sid
