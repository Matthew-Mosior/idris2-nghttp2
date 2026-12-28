module Network.HTTP2.Lifecycle

import public System.NGHTTP2.Stream

%default total

||| Whether the connection can accept newly submitted local requests.
||| Draining does not prohibit operations on existing streams.
|||
public export
data ConnectionPhase = AcceptingStreams | DrainingStreams | ConnectionClosed

||| GOAWAY information retained independently of the native event buffer.
||| The last stream ID is the lowest observed cutoff in this direction.
||| The wire error is from the latest GOAWAY in this direction.
|||
public export
record GoAwayInfo where
  constructor MkGoAwayInfo
  lastStreamId : Int32
  wireError : Bits32

||| A snapshot of native stream lifecycle and connection admission.
||| On scope exit the active count records streams not yet observed closed.
|||
public export
record ConnectionStatus where
  constructor MkConnectionStatus
  phase : ConnectionPhase
  localGoAway : Maybe GoAwayInfo
  peerGoAway : Maybe GoAwayInfo
  activeStreams : Nat
  receivedEOF : Bool
  peerSettingsReceived : Bool
  peerMaxConcurrentStreams : Nat

||| Whether the connection is eligible for new locally initiated streams.
||| The native owner checks admission again when executing the request.
|||
public export
permitsNewStreams : ConnectionStatus -> Bool
permitsNewStreams status = case status.phase of
  AcceptingStreams => True
  _ => False

||| Whether a locally submitted client stream lies above the peer cutoff.
||| Only those streams are guaranteed not to have been processed by the peer.
||| False does not prove processing. The caller owns replay and retry policy.
|||
public export
peerDidNotProcess : ConnectionStatus -> StreamId -> Bool
peerDidNotProcess status sid =
  case status.peerGoAway of
    Nothing => False
    Just info => sid.streamId > 0 && sid.streamId > info.lastStreamId

||| The locally initiated stream budget after the peer's initial SETTINGS.
||| Zero is a valid advertised limit. Existing streams are not revoked.
|||
public export
streamCapacity : Nat -> ConnectionStatus -> Nat
streamCapacity local status =
  if status.peerSettingsReceived && permitsNewStreams status
    then min local status.peerMaxConcurrentStreams
    else 0
