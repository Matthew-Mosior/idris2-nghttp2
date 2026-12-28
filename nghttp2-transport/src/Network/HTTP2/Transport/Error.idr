module Network.HTTP2.Transport.Error

%default total

||| Errors specific to transport establishment and TLS negotiation.
|||
public export
data TransportError
  = InvalidTransportTimeout
  | TCPConnectTimeout
  | TLSHandshakeTimeout
  | TLSShutdownTimeout
  | HTTP2ALPNMismatch
  | TransportWorkerCanceled

||| Render errors without exposing peer credentials or application bytes.
|||
export
Show TransportError where
  show InvalidTransportTimeout = "Transport timeout must be positive"
  show TCPConnectTimeout = "TCP connection timed out"
  show TLSHandshakeTimeout = "TLS handshake timed out"
  show TLSShutdownTimeout = "TLS close alert exchange timed out"
  show HTTP2ALPNMismatch = "TLS did not negotiate h2"
  show TransportWorkerCanceled = "Transport worker was canceled"
