module Network.HTTP2.Internal.Ping

import Data.ByteString as BS
import Data.Linear.Deferred
import Data.Linear.Ref1
import Data.Vect
import Network.HTTP2.Error
import Network.HTTP2.Event
import Network.HTTP2.Health
import System.Clock

%default covering

||| A unique probe ticket and its single acknowledgement promise.
|||
export
record Ticket where
  constructor MkTicket
  sequence : Nat
  payload : Vect 8 Bits8
  acknowledged : Once World ()

||| Read the reserved wire payload of a ticket.
|||
export
ticketPayload : Ticket -> Vect 8 Bits8
ticketPayload ticket = ticket.payload

||| Read the payload in the event representation.
|||
export
ticketBytes : Ticket -> List Bits8
ticketBytes ticket = toList ticket.payload

||| Read the acknowledgement promise of a ticket.
|||
export
ticketAck : Ticket -> Once World ()
ticketAck ticket = ticket.acknowledged

||| The bounded per-connection tracker, with at most one outstanding probe.
|||
record PingState where
  constructor MkPingState
  snapshot : PingSnapshot
  pending : Maybe Ticket

||| Mutable state owned by one connection scope.
|||
export
data PingTracker : Type where
  MkPingTracker : Ref World PingState -> PingTracker

||| Initialize empty observational state.
|||
export
newPingTracker : F1 World PingTracker
newPingTracker t =
  let ref # t := ref1 (MkPingState (MkPingSnapshot 0 0 0 NotProbed) Nothing) t
   in MkPingTracker ref # t

||| Reserve the first octet for tracked probes, with a 56-bit sequence.
||| Reject exhaustion rather than ever reusing a sequence on this connection.
|||
probePayload : Nat -> Vect 8 Bits8
probePayload n =
  let v : Bits64 = cast n
   in [255, cast (v `div` 281474976710656),
       cast (v `div` 1099511627776),
       cast (v `div` 4294967296),
       cast (v `div` 16777216),
       cast (v `div` 65536), cast (v `div` 256), cast v]

||| Check whether an application PING would use the probe namespace.
|||
export
reservedPayload : Vect 8 Bits8 -> Bool
reservedPayload (x :: _) = x == 255

||| Return a snapshot without mutating the tracker.
|||
export
pingSnapshot : PingTracker -> F1 World PingSnapshot
pingSnapshot (MkPingTracker ref) t =
  let st # t := read1 ref t in st.snapshot # t

||| Install one promise before submitting a PING to the native owner.
||| Concurrent probes fail instead of allocating an unbounded waiter table.
|||
export
reservePing : PingTracker -> F1 World (Either HTTP2Error Ticket)
reservePing (MkPingTracker ref) t =
  let ack # t := once1 t
   in casupdate1 ref (reserve ack) t
  where
    ||| Commit a fresh, never-repeated ticket using CAS.
    |||
    reserve : Once World () -> PingState -> (PingState, Either HTTP2Error Ticket)
    reserve ack st = case st.pending of
      Just _ => (st, Left PingInProgress)
      Nothing =>
        if st.snapshot.probesStarted >= 72057594037927936
          then (st, Left PingSequenceExhausted)
          else
            let n = st.snapshot.probesStarted
                ticket = MkTicket n (probePayload n) ack
                next : PingSnapshot
                next = {probesStarted := S n, lastProbe := ProbeInProgress} st.snapshot
             in (MkPingState next (Just ticket), Right ticket)

||| Observe only incoming PING ACK frames with an exact eight-octet match.
||| A late ACK can resolve only its old promise, never a newer probe.
|||
export
observePing : PingTracker -> OwnedEvent -> F1 World ()
observePing (MkPingTracker ref) ev t =
  case (ev.metadata.kind, ev.metadata.frame) of
    (FrameReceived, PingFrame) =>
      if ev.metadata.stream /= 0 || ev.metadata.flags `mod` 2 /= 1
        then () # t
        else
          let st # t := read1 ref t
           in case st.pending of
                Nothing => () # t
                Just ticket =>
                  if ev.firstBytes == BS.pack (toList ticket.payload)
                    then putOnce1 ticket.acknowledged () t
                    else () # t
    _ => () # t

||| Settle only the ticket owned by this finalizer.
||| A late or duplicate acknowledgement cannot change the final result.
|||
export
finishPing : PingTracker -> Ticket -> PingHealth -> F1 World ()
finishPing (MkPingTracker ref) ticket health = casupdate1 ref settle
  where
    ||| Publish one completed observation and release its outstanding slot.
    |||
    settle : PingState -> (PingState, ())
    settle st = case st.pending of
      Nothing => (st, ())
      Just current =>
        if current.sequence /= ticket.sequence then (st, ())
        else
          let acked = case health of
                ProbeSucceeded _ => S st.snapshot.probesAcknowledged
                _ => st.snapshot.probesAcknowledged
              expired = case health of
                ProbeExpired => S st.snapshot.probesExpired
                _ => st.snapshot.probesExpired
              next : PingSnapshot
              next = {probesAcknowledged := acked, probesExpired := expired,
                      lastProbe := health} st.snapshot
           in (MkPingState next Nothing, ())
