module Network.HTTP2.Internal.Lifecycle

import Data.Linear.Deferred
import Data.Linear.Ref1
import Network.HTTP2.Event
import Network.HTTP2.Lifecycle

%default covering

||| A native stream plus its application admission decision.
||| Refused streams are tracked until nghttp2 reports their closure.
|||
record Tracked where
  constructor MkTracked
  stream : Int32
  visible : Bool

||| The atomically observed lifecycle and its current notification generation.
|||
record LifeState where
  constructor MkLifeState
  closed : Bool
  localInfo : Maybe GoAwayInfo
  peerInfo : Maybe GoAwayInfo
  streams : List Tracked
  highestPeer : Int32
  eof : Bool
  settingsReceived : Bool
  maxConcurrent : Nat
  changed : Deferred World ()

||| Shared lifecycle owned by the connection supervisor and native owner.
|||
export
data Lifecycle : Type where
  MkLifecycle : Ref World LifeState -> Lifecycle

||| Allocate the initial, accepting state.
|||
export
newLifecycle : F1 World Lifecycle
newLifecycle t =
  let changed # t := deferred1 t
      ref # t := ref1 (MkLifeState False Nothing Nothing [] 0 False False 4294967295 changed) t
   in MkLifecycle ref # t

||| Translate the private state to an immutable public snapshot.
|||
statusOf : LifeState -> ConnectionStatus
statusOf st =
  let phase : ConnectionPhase
      phase = if st.closed then ConnectionClosed
                else case (st.localInfo, st.peerInfo) of
                  (Nothing, Nothing) => AcceptingStreams
                  _ => DrainingStreams
   in MkConnectionStatus phase st.localInfo st.peerInfo (length st.streams) st.eof
                         st.settingsReceived st.maxConcurrent

||| Read a snapshot and the exact notification generation it belongs to.
|||
export
watchLifecycle : Lifecycle -> F1 World (ConnectionStatus, Deferred World ())
watchLifecycle (MkLifecycle ref) t =
  let st # t := read1 ref t
   in (statusOf st, st.changed) # t

||| Read a public snapshot without subscribing.
|||
export
lifecycleStatus : Lifecycle -> F1 World ConnectionStatus
lifecycleStatus life t =
  let (status, _) # t := watchLifecycle life t
   in status # t

||| Fast liveness check for ordinary commands, without counting streams.
|||
export
lifecycleOpen : Lifecycle -> F1 World Bool
lifecycleOpen (MkLifecycle ref) t =
  let st # t := read1 ref t
   in (not st.closed) # t

||| Atomically publish a state transition and signal the previous generation.
||| A stopped scope is immutable even if the owner is still unwinding.
|||
updateLifecycle : Lifecycle -> (LifeState -> LifeState) -> F1 World ()
updateLifecycle (MkLifecycle ref) update t =
  let fresh # t := deferred1 t
      old # t := casupdate1 ref (step fresh) t
   in case old of
        Nothing => () # t
        Just changed => putDeferred1 changed () t
  where
    ||| Only the winning transition retires a notification generation.
    |||
    step : Deferred World () -> LifeState
        -> (LifeState, Maybe (Deferred World ()))
    step fresh st =
      if st.closed then (st, Nothing)
      else
        let next : LifeState
            next = update st
            published : LifeState
            published = {changed := fresh} next
         in (published, Just st.changed)

||| Invalidate all handles and wake every suspended lifecycle observer.
|||
export
closeLifecycle : Lifecycle -> F1 World ()
closeLifecycle life = updateLifecycle life $ \st => {closed := True} st

||| Find the native stream's admission decision.
|||
findTracked : Int32 -> List Tracked -> Maybe Tracked
findTracked _ [] = Nothing
findTracked sid (x :: xs) =
  if x.stream == sid then Just x else findTracked sid xs

||| Insert a stream only once, preserving the first admission decision.
|||
track : Int32 -> Bool -> LifeState -> LifeState
track sid visible st = case findTracked sid st.streams of
  Just _ => st
  Nothing => {streams := MkTracked sid visible :: st.streams} st

||| Remember peer streams exposed to the application even before their first
||| header block is complete. Graceful GOAWAY must cover these stream IDs too.
|||
trackPeer : Int32 -> Bool -> LifeState -> LifeState
trackPeer sid visible st =
  let next : LifeState
      next = track sid visible st
   in if visible then {highestPeer := max st.highestPeer sid} next else next

||| The highest peer stream admitted to the application in this scope.
|||
export
admittedPeerCutoff : Lifecycle -> F1 World Int32
admittedPeerCutoff (MkLifecycle ref) t =
  let st # t := read1 ref t
   in st.highestPeer # t

||| Record successful native submission of a client request.
|||
export
trackLocalStream : Lifecycle -> StreamId -> F1 World ()
trackLocalStream life sid = updateLifecycle life (track sid.streamId True)

||| GOAWAY cutoffs cannot increase even across repeated notifications.
|||
lowerCutoff : GoAwayInfo -> Maybe GoAwayInfo -> GoAwayInfo
lowerCutoff next Nothing = next
lowerCutoff next (Just old) =
  MkGoAwayInfo (min old.lastStreamId next.lastStreamId) next.wireError

||| Record local GOAWAY submission before it is serialized.
|||
export
recordLocalGoAway : Lifecycle -> GoAwayInfo -> F1 World ()
recordLocalGoAway life info = updateLifecycle life $ \st =>
  {localInfo := Just (lowerCutoff info st.localInfo)} st

||| Preserve the peer cutoff and wake admission observers.
|||
recordPeerGoAway : Lifecycle -> GoAwayInfo -> F1 World ()
recordPeerGoAway life info = updateLifecycle life $ \st =>
  {peerInfo := Just (lowerCutoff info st.peerInfo)} st

||| Record an orderly end of the read side after native draining.
|||
export
recordEOF : Lifecycle -> F1 World ()
recordEOF life = updateLifecycle life $ \st => {eof := True} st

||| Incoming stream visibility and any immediate native actions.
|||
public export
data EventAdmission = Deliver | Suppress (List OwnerAction)

||| Restore connection credit for discarded DATA on a refused stream.
|||
discarded : OwnedEvent -> List OwnerAction
discarded ev = case ev.metadata.kind of
  DataChunk => [ReturnConnectionCredit (cast (OwnedEvent.firstSize ev))]
  _ => []

||| An existing stream's admission is immutable until native closure.
||| Normal traffic need not scan the stream table until local GOAWAY.
|||
existingAdmission : LifeState -> OwnedEvent -> EventAdmission
existingAdmission st ev = case st.localInfo of
  Nothing => Deliver
  Just _ => case findTracked ev.metadata.stream st.streams of
    Just tracked => if tracked.visible then Deliver else Suppress (discarded ev)
    Nothing => Deliver

||| An initial server request can be observed before GOAWAY reaches the wire.
||| Suppress all application events of a new stream above our local cutoff.
|||
export
admitEvent : Lifecycle -> OwnedEvent -> F1 World EventAdmission
admitEvent life@(MkLifecycle ref) ev t =
  let st # t := read1 ref t
      sid = ev.metadata.stream
   in if sid <= 0 then Deliver # t
      else case ev.metadata.kind of
        BeginHeaders =>
          if ev.metadata.code /= 0 then existingAdmission st ev # t
          else case findTracked sid st.streams of
            Just tracked =>
              if tracked.visible then Deliver # t else Suppress (discarded ev) # t
            Nothing =>
              let visible = case st.localInfo of
                    Nothing => True
                    Just info => sid <= info.lastStreamId
                  () # t := updateLifecycle life (trackPeer sid visible) t
               in if visible then Deliver # t
                  else Suppress [ResetOwnerStream (MkStreamId sid) RefusedStream] # t
        _ => existingAdmission st ev # t

||| Read the cutoff and code preserved by the native GOAWAY callback.
|||
goAwayInfo : OwnedEvent -> GoAwayInfo
goAwayInfo ev = MkGoAwayInfo (cast ev.metadata.auxiliary) ev.metadata.code

||| Publish GOAWAY before notifying the control sink.
||| A serialized GOAWAY also captures shutdown generated internally by nghttp2.
|||
export
observeGoAway : Lifecycle -> OwnedEvent -> F1 World ()
observeGoAway life ev = case (ev.metadata.kind, ev.metadata.frame) of
  (FrameReceived, GoAwayFrame) => recordPeerGoAway life (goAwayInfo ev)
  (GoAwaySent, GoAwayFrame) => recordLocalGoAway life (goAwayInfo ev)
  _ => unit1

||| Observe closure only after routing its event to the application.
|||
export
observeClosure : Lifecycle -> OwnedEvent -> F1 World ()
observeClosure life ev = case ev.metadata.kind of
  StreamEnded =>
    updateLifecycle life $ \st =>
      {streams := filter (\x => x.stream /= ev.metadata.stream) st.streams} st
  _ => unit1

||| Capture peer concurrency changes before delivering control events.
||| A SETTINGS acknowledgement does not establish the initial peer settings.
|||
export
observeSettings : Lifecycle -> OwnedEvent -> F1 World ()
observeSettings life ev = case (ev.metadata.kind, ev.metadata.frame) of
  (SettingReceived, SettingsFrame) =>
    if ev.metadata.code == 3 && ev.metadata.flags `mod` 2 == 0
      then updateLifecycle life $ \st => {maxConcurrent := cast ev.metadata.auxiliary} st
      else unit1
  (FrameReceived, SettingsFrame) =>
    if ev.metadata.flags `mod` 2 == 0
      then updateLifecycle life $ \st => {settingsReceived := True} st
      else unit1
  _ => unit1
