module Network.HTTP2.Connection

import Data.C.Array
import Data.Linear.Deferred
import Data.Linear.ELift1
import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import Network.HTTP2.Command
import Network.HTTP2.Error
import Network.HTTP2.Event
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Transport
import System.NGHTTP2.Session

%default covering

||| The session owner's inbox.
||| Input transfers temporary access to the reader's fixed buffer.
||| Written transfers temporary access back to the owner.
|||
data Message : Role -> Type where
  Input : Bits64 -> Message role
  Written : Message role
  Invoke : Command role a -> Once World (Either NGHTTP2Error a)
        -> Message role
  Flush : Once World (Either HTTP2Error ()) -> Message role

||| An opaque, scoped command endpoint.
||| The handle contains no native session or foreign buffer.
|||
export
data Connection : Role -> Type -> List Type -> Type where
  MkConnection : Ref World Bool
              -> (Message role -> Async e es ())
              -> Connection role e es

||| Check the shared connection liveness gate.
|||
ensureOpen : Has HTTP2Error es => Connection role e es -> Async e es ()
ensureOpen (MkConnection live _) = do
  ok <- lift1 (read1 live)
  if ok then pure () else throw DriverClosed

||| Submit one bounded command and wait for its typed result.
||| Cancellation of the waiter does not retract a command already queued.
||| A successful result means native acceptance, never peer delivery.
||| Use only inside the structured withDriver callback.
|||
export
command : Has HTTP2Error es => Has NGHTTP2Error es
       => Connection role e es -> Command role a -> Async e es a
command c@(MkConnection _ post) cmd = do
  ensureOpen c
  if admissible cmd then pure () else throw ResourceLimit
  reply <- lift1 once1
  post (Invoke cmd reply)
  result <- awaitOnce reply
  case result of
    Left err => throw err
    Right val => pure val

||| Wait until currently serializable output has been accepted by transport.
||| Flow-control-blocked or deferred DATA may still remain in nghttp2.
||| Only one flush may be pending, and the caller still owns transport close.
|||
export
flush : Has HTTP2Error es => Connection role e es -> Async e es ()
flush c@(MkConnection _ post) = do
  ensureOpen c
  reply <- lift1 once1
  post (Flush reply)
  result <- awaitOnce reply
  case result of
    Left err => throw err
    Right () => pure ()

||| Copy a single native event slice before releasing the queue head.
|||
copyPart : {scratchSize : Nat} -> Has NGHTTP2Error es
        => Has HTTP2Error es
        => Session role -> CArrayS World scratchSize Bits8 -> EventPart
        -> Bits32 -> Async e es (List Bits8)
copyPart s buf part expected =
  if expected == 0
    then pure []
    else do
      n <- nghttp2 (copyEvent s part buf)
      if n /= cast expected
        then throw EventCopyMismatch
        else eliftEither (readSlice buf 0 (cast n))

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
drain : {scratchSize : Nat} -> Has NGHTTP2Error es
     => Has HTTP2Error es
     => Session role -> CArrayS World scratchSize Bits8 -> ActionSink
     -> Async e es ()
drain s buf sink = do
  next <- nghttp2 (peekEvent s)
  case next of
    Nothing => pure ()
    Just ev => do
      a <- copyPart s buf FirstPart ev.firstLength
      b <- copyPart s buf SecondPart ev.secondLength
      nghttp2 (discardEvent s)
      actions <- eliftEither (sink (MkOwnedEvent ev a b))
      runOwnerActions s actions
      drain s buf sink

||| Consume a reader fragment, compacting any unconsumed suffix.
||| Zero progress on nonempty input cannot be retried indefinitely.
|||
feed : {scratchSize : Nat} -> Has NGHTTP2Error es
    => Has HTTP2Error es
    => Session role -> WireBuffer -> CArrayS World scratchSize Bits8
    -> ActionSink -> Bits64 -> Async e es ()
feed s buf scratch sink n =
  if n == 0
    then pure ()
    else do
      used <- nghttp2 (receive s buf n)
      if used == 0 || used > n
        then throw (InvalidReceiveCount used n)
        else do
          drain s scratch sink
          if used == n
            then pure ()
            else do
              eliftEither (compact buf (cast used) (cast (n - used)))
              feed s buf scratch sink (n - used)

||| Read one fragment, publish it, then await buffer ownership again.
||| A blocked write does not prevent this worker from reading.
|||
readLoop : Has HTTP2Error es => Transport e es -> WireBuffer
        -> (Message role -> Async e es ()) -> Async e es ()
        -> Async e es ()
readLoop transport buf post released = do
  n <- transport.readSome buf
  if n == 0
    then throw PeerEOF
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

||| Serialize transport writes independently of native session operations.
||| Acknowledge the buffer only after its complete prefix was accepted.
|||
writeLoop : Has HTTP2Error es => Transport e es -> WireBuffer
         -> Async e es Bits64 -> (Message role -> Async e es ())
         -> Async e es ()
writeLoop transport buf next post = do
  n <- next
  writeAll transport buf 0 n
  post Written
  writeLoop transport buf next post

||| The owner's private control state.
||| At most one output prefix and one flush promise may be outstanding.
|||
record OwnerState where
  constructor MkOwnerState
  busy : Bool
  pending : Maybe (Once World (Either HTTP2Error ()))

||| The channels used by the owner without exposing a concrete queue type.
|||
record Channels (role : Role) (e : Type) (es : List Type) where
  constructor MkChannels
  next : Async e es (Message role)
  releaseRead : Async e es ()
  writeNext : Bits64 -> Async e es ()

||| Produce at most one output fragment if the writer owns no prefix.
||| Never await an application queue or another transport operation here.
|||
offer : {scratchSize : Nat} -> Has NGHTTP2Error es
     => Has HTTP2Error es
     => Session role -> WireBuffer -> CArrayS World scratchSize Bits8
     -> ActionSink -> Channels role e es -> OwnerState
     -> Async e es OwnerState
offer s wire scratch sink channels state =
  if state.busy
    then pure state
    else do
      n <- nghttp2 (send s wire 16384)
      drain s scratch sink
      if n == 0
        then do
          case state.pending of
            Nothing => pure ()
            Just reply => lift1 (putOnce1 reply (Right ()))
          pure (MkOwnerState False Nothing)
        else do
          channels.writeNext n
          pure (MkOwnerState True state.pending)

||| Apply one inbox message and return the new owner state.
||| Command completions do not suspend the owner.
|||
handleMessage : {scratchSize : Nat} -> Has NGHTTP2Error es
      => Has HTTP2Error es
      => Session role -> WireBuffer -> WireBuffer
      -> CArrayS World scratchSize Bits8 -> ActionSink
      -> Channels role e es -> OwnerState -> Message role
      -> Async e es OwnerState
handleMessage s input cmdBuf scratch sink channels state (Input n) = do
  feed s input scratch sink n
  channels.releaseRead
  pure state
handleMessage s input cmdBuf scratch sink channels state Written =
  pure (MkOwnerState False state.pending)
handleMessage s input cmdBuf scratch sink channels state (Invoke cmd reply) = do
  rc <- lift1 (execute s cmdBuf cmd)
  drain s scratch sink
  lift1 (putOnce1 reply rc)
  pure state
handleMessage s input cmdBuf scratch sink channels state (Flush reply) =
  case state.pending of
    Nothing => pure (MkOwnerState state.busy (Just reply))
    Just _ => do
      lift1 (putOnce1 reply (Left FlushInProgress))
      pure state

||| The sole native session owner.
||| Try serialization once per inbox turn to avoid deferred-output spinning.
|||
ownerLoop : {scratchSize : Nat} -> Has NGHTTP2Error es
         => Has HTTP2Error es
         => Session role -> WireBuffer -> WireBuffer -> WireBuffer
         -> CArrayS World scratchSize Bits8 -> ActionSink -> Channels role e es
         -> OwnerState -> Async e es ()
ownerLoop s input output cmdBuf scratch sink channels state = do
  ready <- offer s output scratch sink channels state
  msg <- channels.next
  next <- handleMessage s input cmdBuf scratch sink channels ready msg
  ownerLoop s input output cmdBuf scratch sink channels next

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

||| Start one reader, one writer, and one native session owner.
||| The first worker error terminates the complete structured scope.
||| Its completion queue has room for all four child finalizers.
|||
supervise : {scratchSize : Nat} -> Has NGHTTP2Error es
         => Has HTTP2Error es
         => Session role -> Transport e es -> WireBuffer -> WireBuffer
         -> WireBuffer -> CArrayS World scratchSize Bits8 -> ActionSink
         -> (Connection role e es -> Async e es a) -> Async e es a
supervise s transport input output cmdBuf scratch sink use = do
  inbox <- bqueueOf (Message role) 16
  released <- bqueueOf () 1
  outbound <- bqueueOf Bits64 1
  done <- bqueueOf (Either (Outcome es a) (Outcome es ())) 4
  let channels : Channels role e es = MkChannels (dequeue inbox) (enqueue released ())
                            (enqueue outbound)
  bracket
    (lift1 (ref1 True))
    (\live => do
      let c : Connection role e es = MkConnection live (enqueue inbox)
      let reader : Async e es () = guaranteeCase
            (readLoop transport input (enqueue inbox) (dequeue released))
            (enqueue done . Right)
      let writer : Async e es () = guaranteeCase
            (writeLoop transport output (dequeue outbound) (enqueue inbox))
            (enqueue done . Right)
      let owner : Async e es () = guaranteeCase
            (ownerLoop s input output cmdBuf scratch sink channels
                       (MkOwnerState False Nothing))
            (enqueue done . Right)
      let application : Async e es a = guaranteeCase
            (use c) (enqueue done . Left)
      withDriverChild reader $
        withDriverChild writer $
          withDriverChild owner $
            withDriverChild application $ do
              result <- dequeue done
              lift1 (write1 live False)
              case result of
                Left app => appResult app
                Right worker => workerResult worker)
    (\live => lift1 (write1 live False))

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
          withBuffer 65536 $ \scratch =>
            supervise s transport input output cmdBuf scratch sink use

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
