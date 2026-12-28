module Network.HTTP2.Keepalive

import IO.Async
import IO.Async.BQueue
import IO.Async.Loop.TimerH
import Network.HTTP2.Connection
import Network.HTTP2.Error
import System.NGHTTP2.Error
import System.NGHTTP2.Stream

%default covering

||| Opt-in policy for periodic connection health probes.
||| Idle probes require permission from the peer or deployment operator.
|||
public export
record KeepaliveConfig where
  constructor MkKeepaliveConfig
  interval : Clock Duration
  ackTimeout : Clock Duration
  permitWithoutStreams : Bool

||| Conservative example policy, disabled on idle connections.
||| Nothing enables probing unless the application explicitly scopes it.
|||
public export
defaultKeepaliveConfig : KeepaliveConfig
defaultKeepaliveConfig = MkKeepaliveConfig (fromNano 120000000000)
                                           (fromNano 20000000000) False

||| Reject zero or negative intervals and deadlines.
|||
export
validKeepaliveConfig : KeepaliveConfig -> Bool
validKeepaliveConfig cfg =
  toNano cfg.interval > 0 && toNano cfg.ackTimeout > 0

||| Scope one child fiber, canceling and joining it before exit.
|||
withChild : Async e es b -> Async e es a -> Async e es a
withChild child use =
  bracket (start child) (\_ => use) (\f => do
    cancel f
    _ <- join f
    pure ())

||| Probe only accepting connections and never overlap health probes.
||| On GOAWAY, stop scheduling new probes and leave existing streams alone.
|||
monitorLoop : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
           => KeepaliveConfig -> Connection role e es -> Async e es ()
monitorLoop cfg c = do
  sleep cfg.interval
  status <- connectionStatus c
  if not (permitsNewStreams status)
    then never
    else if status.activeStreams == 0 && not cfg.permitWithoutStreams
      then monitorLoop cfg c
      else do
        result <- attempt (probePing c cfg.ackTimeout)
        after <- connectionStatus c
        if not (permitsNewStreams after)
          then never
          else case result of
            Left err => fail err
            Right _ => monitorLoop cfg c

||| Supervise an application and the periodic keepalive monitor together.
||| A timeout or native error fails the scope, allowing the driver owner to
||| cancel and join its reader and writer. Never detach this monitor.
||| Use only one monitor per connection and do not concurrently probe it.
|||
export
withKeepalive : TimerH e => Has HTTP2Error es => Has NGHTTP2Error es
             => KeepaliveConfig -> Connection role e es
             -> Async e es a -> Async e es a
withKeepalive cfg c use =
  if not (validKeepaliveConfig cfg)
    then throw InvalidKeepaliveConfig
    else do
      done <- bqueueOf (Either (Outcome es a) (Outcome es ())) 2
      let app : Async e es a = guaranteeCase use (enqueue done . Left)
      let monitor : Async e es () =
            guaranteeCase (monitorLoop cfg c) (enqueue done . Right)
      withChild app $ withChild monitor $ do
        result <- dequeue done
        case result of
          Left (Succeeded value) => pure value
          Left (Error err) => fail err
          Right (Error err) => fail err
          _ => throw DriverClosed
