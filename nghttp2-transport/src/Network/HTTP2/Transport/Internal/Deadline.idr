module Network.HTTP2.Transport.Internal.Deadline

import Data.Linear.Ref1
import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
import Network.HTTP2.Transport.Error

%default covering

||| Resolve an outcome in the transport error channel.
|||
resolve : Has TransportError es => Outcome es a -> Async e es a
resolve (Succeeded value) = pure value
resolve (Error err) = fail err
resolve Canceled = throw TransportWorkerCanceled

||| Race owned children, joining the loser even when the parent is canceled.
|||
raceOwned : Async e es a -> Async e es b
          -> Async e es (Either (Outcome es a) (Outcome es b))
raceOwned left right = do
  done <- bqueueOf (Either (Outcome es a) (Outcome es b)) 2
  bracket (start (guaranteeCase left (enqueue done . Left)))
    (\_ => bracket (start (guaranteeCase right (enqueue done . Right)))
      (\_ => dequeue done) cancel) cancel

||| Bound one operation with a positive deadline.
|||
export
deadline : TimerH e => Has TransportError es => Clock Duration
        -> TransportError -> Async e es a -> Async e es a
deadline duration err action =
  if toNano duration <= 0 then throw InvalidTransportTimeout
  else do
    result <- raceOwned action (sleep duration)
    case result of
      Left out => resolve out
      Right out => resolve out >> throw err

||| Bound only startup, not the lifetime of the established callback.
||| The supplied publication action marks completion of authentication.
|||
export
startupDeadline : TimerH e => Has TransportError es => Clock Duration
               -> TransportError -> (Async e es () -> Async e es a)
               -> Async e es a
startupDeadline duration err use =
  if toNano duration <= 0 then throw InvalidTransportTimeout
  else do
    ready <- lift1 (ref1 False)
    let monitor : Async e es () = do
          sleep duration
          established <- lift1 (read1 ready)
          if established then never else throw err
    result <- raceOwned (use (lift1 (write1 ready True))) monitor
    case result of
      Left out => resolve out
      Right out => resolve out >> throw err
