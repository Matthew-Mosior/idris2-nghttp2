module Network.HTTP2.Health

import System.Clock

%default total

||| State of the most recent correlated health probe.
|||
public export
data PingHealth
  = NotProbed
  | ProbeInProgress
  | ProbeSucceeded (Clock Duration)
  | ProbeExpired
  | ProbeInterrupted

||| An observational snapshot, independent of the connection admission gate.
||| Duration measures local submission through ACK observation, including
||| scheduling and transport delay.
|||
public export
record PingSnapshot where
  constructor MkPingSnapshot
  probesStarted : Nat
  probesAcknowledged : Nat
  probesExpired : Nat
  lastProbe : PingHealth
