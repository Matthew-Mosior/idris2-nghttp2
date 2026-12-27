module Network.HTTP2.Dispatch

import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import IO.Async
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

||| An atomic snapshot and its broadcast change notification.
|||
record DispatchState where
  constructor MkDispatchState
  stopped : Bool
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
data Change a = Keep a | Replace (List Slot) a

||| Allocate the initial generation of a dispatcher.
|||
newDispatcher : (role : Role) -> DispatchLimits -> F1 World (Dispatcher role)
newDispatcher role limits t =
  let changed # t := deferred1 t
      ref # t := ref1 (MkDispatchState False [] changed) t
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
          (MkDispatchState st.stopped entries fresh, (result, Just st.changed))

||| Invalidate the dispatcher and wake all suspended readers and acceptors.
|||
closeDispatcher : Dispatcher role -> F1 World ()
closeDispatcher (MkDispatcher _ _ ref) t =
  let fresh # t := deferred1 t
      old # t := casupdate1 ref
        (\st => (MkDispatchState True [] fresh, st.changed)) t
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
payloadSize ev = length ev.first + length ev.second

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
        else Right (MkSlot slot.sid slot.accepted (terminal ev)
                     slot.front (ev :: slot.back) (S slot.count) (slot.bytes + n))

||| Create a new empty stream entry.
|||
emptySlot : Role -> Int32 -> Slot
emptySlot role sid = MkSlot sid (alreadyAccepted role) False [] [] 0 0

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

||| Construct a synchronous event sink for the existing native owner.
||| Capacity failure is fatal to the driver rather than silently dropping DATA
||| or blocking its progress. Control events bypass the stream queues.
|||
export
dispatchEvent : Dispatcher role -> EventSink -> EventSink
dispatchEvent d@(MkDispatcher role limits _) control ev t =
  let result # t := transition d (route role limits ev) t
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
