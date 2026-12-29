module Network.HTTP2.Internal.Outbound

import Data.C.Array
import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.Ref1
import Network.HTTP2.Command
import Network.HTTP2.Error
import Network.HTTP2.Transport
import System.NGHTTP2.Session

%default covering

||| A bounded DATA, trailer or readiness operation on one native stream.
|||
public export
data WriteOperation
  = StageData StreamId ByteString DataEnd
  | StageTrailers StreamId (List Header)
  | WaitBody StreamId
  | WaitTrailers StreamId

||| Identify the stream without inspecting the retained payload.
|||
operationStream : WriteOperation -> StreamId
operationStream (StageData sid _ _) = sid
operationStream (StageTrailers sid _) = sid
operationStream (WaitBody sid) = sid
operationStream (WaitTrailers sid) = sid

||| An empty DATA operation is permitted only when it ends the body.
|||
endFlagInvalid : DataEnd -> Bool
endFlagInvalid MoreData = True
endFlagInvalid _ = False

||| Validate payload budgets before retaining an operation in the scheduler.
|||
export
validateWrite : WriteOperation -> Either NGHTTP2Error ()
validateWrite (StageData sid bytes end) =
  if sid.streamId <= 0 then Left InvalidArgument
  else if BS.length bytes > 16384 then Left ResourceLimit
  else if BS.null bytes && endFlagInvalid end then Left InvalidArgument else Right ()
validateWrite (StageTrailers sid hs) =
  if sid.streamId <= 0 then Left InvalidArgument
  else if admissible (the (Command Client ()) (Trailers sid hs))
    then Right () else Left ResourceLimit
validateWrite op =
  if (operationStream op).streamId <= 0 then Left InvalidArgument else Right ()

||| Cancellation and owner admission compete for the same atomic state.
|||
data WritePhase = Waiting | Claimed | Withdrawn

||| Preserve the distinction between asynchronous admission and native errors.
|||
public export
data WriteResult
  = WriteRejected HTTP2Error
  | WriteNative (Either NGHTTP2Error ())

||| A single owner operation and its cancellation gate.
|||
export
record WriteTicket where
  constructor MkWriteTicket
  operation : WriteOperation
  phase : Ref World WritePhase
  reply : Once World WriteResult

||| Allocate a fresh ticket before allowing cancellation of the submitter.
|||
export
newWriteTicket : WriteOperation -> F1 World WriteTicket
newWriteTicket op t =
  let phase # t := ref1 Waiting t
      reply # t := once1 t
   in MkWriteTicket op phase reply # t

||| The unique reply promise is observed only by the submitter.
|||
export
writeReply : WriteTicket -> Once World WriteResult
writeReply ticket = ticket.reply

||| Withdraw an operation only if native admission has not won.
|||
export
withdrawWrite : WriteTicket -> F1 World ()
withdrawWrite ticket = casupdate1 ticket.phase $ \phase => case phase of
  Waiting => (Withdrawn, ())
  other => (other, ())

||| Inspect whether a retained operation still needs service.
|||
pendingWrite : WriteTicket -> F1 World Bool
pendingWrite ticket t =
  let phase # t := read1 ticket.phase t
   in (case phase of
         Waiting => True
         _ => False) # t

||| Claim a waiting ticket exactly once immediately before native mutation.
|||
claimWrite : WriteTicket -> F1 World Bool
claimWrite ticket = casupdate1 ticket.phase $ \phase => case phase of
  Waiting => (Claimed, True)
  other => (other, False)

||| Publish an asynchronous rejection only if the submitter has not withdrawn.
|||
rejectWrite : WriteTicket -> HTTP2Error -> F1 World ()
rejectWrite ticket err t =
  let claimed # t := claimWrite ticket t
   in if claimed then putOnce1 ticket.reply (WriteRejected err) t else () # t

||| Discard withdrawn tickets before charging bounded queue capacity.
|||
liveWrites : List WriteTicket -> F1 World (List WriteTicket)
liveWrites [] t = [] # t
liveWrites (ticket :: rest) t =
  let pending # t := pendingWrite ticket t
      kept # t := liveWrites rest t
   in (if pending then ticket :: kept else kept) # t

||| Admit one waiting operation per stream, up to the native provider limit.
||| A duplicate producer is rejected rather than secretly reordering its DATA.
|||
export
admitWrite : List WriteTicket -> WriteTicket -> F1 World (List WriteTicket)
admitWrite tickets ticket t =
  let pending # t := pendingWrite ticket t
      live # t := liveWrites tickets t
   in if not pending then live # t
      else if any (\x => (operationStream x.operation).streamId ==
                         (operationStream ticket.operation).streamId) live
        then let () # t := rejectWrite ticket
                   (OutboundWriteInProgress (operationStream ticket.operation).streamId) t
              in live # t
      else if length live >= 256
        then let () # t := rejectWrite ticket OutboundQueueFull t in live # t
      else live ++ [ticket] # t

||| Identify a transient producer state versus an irreversible mismatch.
|||
bodyAdmission : WriteOperation -> OutboundState -> Either NGHTTP2Error Bool
bodyAdmission (StageTrailers _ _) BodyAwaitingTrailers = Right False
bodyAdmission (StageTrailers _ _) BodyTrailersWritable = Right True
bodyAdmission (StageTrailers _ _) _ = Left InvalidState
bodyAdmission (WaitTrailers _) BodyAwaitingTrailers = Right False
bodyAdmission (WaitTrailers _) BodyTrailersWritable = Right True
bodyAdmission (WaitTrailers _) _ = Left InvalidState
bodyAdmission _ BodyWritable = Right True
bodyAdmission _ BodyBuffered = Right False
bodyAdmission _ _ = Left InvalidState

||| Perform an admitted operation using only the native owner's scratch buffer.
|||
executeWrite : Session role -> WireBuffer -> WriteOperation
            -> F1 World (Either NGHTTP2Error ())
executeWrite s buf (StageData sid bytes end) t = execute s buf (WriteDataBytes sid bytes end) t
executeWrite s buf (StageTrailers sid hs) t = execute s buf (Trailers sid hs) t
executeWrite _ _ (WaitBody _) t = Right () # t
executeWrite _ _ (WaitTrailers _) t = Right () # t

||| Whether an accepted operation could make newly serializable output.
|||
producesOutput : WriteOperation -> Bool
producesOutput (StageData _ _ _) = True
producesOutput (StageTrailers _ _) = True
producesOutput _ = False

||| Complete a claimed ticket after either a native error or successful staging.
||| An operation that lost the cancellation race never touches native memory.
|||
commitWrite : Session role -> WireBuffer -> WriteTicket
           -> Either NGHTTP2Error Bool -> F1 World Bool
commitWrite s buf ticket ready t =
  let claimed # t := claimWrite ticket t
   in if not claimed then False # t
      else case ready of
        Left err =>
          let () # t := putOnce1 ticket.reply (WriteNative (Left err)) t
           in False # t
        Right _ =>
          let result # t := executeWrite s buf ticket.operation t
              () # t := putOnce1 ticket.reply (WriteNative result) t
           in (case result of
                 Right () => producesOutput ticket.operation
                 Left _ => False) # t

||| Scan waiting streams in arrival order without head-of-line blocking.
||| Native readiness is checked before claiming and copying each payload.
||| Only the owner calls this function, so the state cannot change between
||| the readiness check and mutation except for ticket cancellation.
|||
export
serviceWrites : Session role -> WireBuffer -> List WriteTicket
             -> F1 World (List WriteTicket, Bool)
serviceWrites s buf [] t = ([], False) # t
serviceWrites s buf (ticket :: rest) t =
  let pending # t := pendingWrite ticket t
   in if not pending then serviceWrites s buf rest t
      else
        let rc # t := outboundState s (operationStream ticket.operation) t
            ready = rc >>= bodyAdmission ticket.operation
         in case ready of
              Right False =>
                let (kept, progressed) # t := serviceWrites s buf rest t
                 in (ticket :: kept, progressed) # t
              _ =>
                let staged # t := commitWrite s buf ticket ready t
                    (kept, progressed) # t := serviceWrites s buf rest t
                 in (kept, staged || progressed) # t
