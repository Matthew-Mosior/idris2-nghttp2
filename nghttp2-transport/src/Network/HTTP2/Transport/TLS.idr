module Network.HTTP2.Transport.TLS

import Data.C.Array
import IO.Async.Socket
import Network.HTTP2.Error
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Pool
import Network.HTTP2.Transport
import Network.HTTP2.Transport.Error
import Network.HTTP2.Transport.Internal.Deadline
import Network.HTTP2.Transport.TCP
import System.OpenSSL.Error
import System.OpenSSL.TLS
import System.OpenSSL.TLS.Async

%default covering

||| Independent TLS handshake and close-alert deadlines.
|||
public export
record TLSDeadlines where
  constructor MkTLSDeadlines
  handshake : Clock Duration
  shutdown : Clock Duration

||| Conservative default deadlines for establishment and orderly shutdown.
|||
public export
defaultTLSDeadlines : TLSDeadlines
defaultTLSDeadlines = MkTLSDeadlines (fromNano 10000000000) (fromNano 5000000000)

||| Configure the sole ALPN protocol h2 before starting any connections.
||| Trust and identity configuration remain the TLS context owner's responsibility.
|||
export
configureHTTP2ALPN : Has HTTP2Error es => Has OpenSSLError es
                  => TLSContext role -> Async e es ()
configureHTTP2ALPN ctx =
  withBuffer 3 $ \buf => do
    eliftEither (writeSlice buf 0 [2,104,50])
    eliftEither (setTLSALPN ctx
      (the (CArray World 3 Bits8) (unsafeWrap (unsafeUnwrap buf))) 3)

||| Require the exact negotiated protocol after authenticated TLS establishment.
||| No fallback to HTTP/1.1 or unauthenticated plaintext is allowed.
|||
requireH2 : Has HTTP2Error es => Has OpenSSLError es
         => Has TransportError es => AsyncTLS role -> Async e es ()
requireH2 tls =
  withBuffer 255 $ \buf => do
    n <- asyncTLSInfo tls NegotiatedALPN
      (the (CArray World 255 Bits8) (unsafeWrap (unsafeUnwrap buf)))
    if n == 2
      then do
        bytes <- eliftEither (readSlice buf 0 2)
        if bytes == [104,50] then pure () else throw HTTP2ALPNMismatch
      else throw HTTP2ALPNMismatch

||| Adapt the exclusive TLS socket to the HTTP/2 driver.
||| The special read retires application I/O on cancellation so the TLS
||| owner can attempt terminal shutdown after the driver joins its fibers.
|||
tlsTransport : PollH e => Has Errno es => Has HTTP2Error es
            => Has OpenSSLError es => AsyncTLS role -> Transport e es
tlsTransport tls = MkTransport
  (\buf => readAsyncTLSUntilShutdown tls buf 16384)
  (\buf, off, len =>
    if off >= 16384 || len == 0 || len > 16384 - off then throw InvalidBufferRange
    else
      let remaining : Nat = cast (16384 - off)
          view : CArrayS World remaining Bits8
          view = unsafeWrap (prim__inc_ptr (unsafeUnwrap buf) (cast off) 1)
       in writeAsyncTLS tls view len)

||| Verify ALPN, publish readiness and attempt an orderly TLS shutdown
||| only after successful HTTP/2 scope exit. Error and cancellation abort.
|||
runTLS : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
      => Has OpenSSLError es => Has TransportError es
      => TLSDeadlines -> Async e es () -> AsyncTLS role
      -> (Transport e es -> Async e es a) -> Async e es a
runTLS cfg ready tls use = do
  requireH2 tls
  ready
  value <- use (tlsTransport tls)
  deadline cfg.shutdown TLSShutdownTimeout (shutdownAsyncTLS tls)
  pure value

||| Scope authenticated client TLS over an existing exclusive socket.
||| The original socket remains owned by the outer scope.
|||
export
withTLSClientSocket : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                   => Has OpenSSLError es => Has TransportError es
                   => TLSDeadlines -> TLSContext TLSClient -> PeerIdentity
                   -> Socket d -> (Transport e es -> Async e es a) -> Async e es a
withTLSClientSocket cfg ctx identity sock use =
  if toNano cfg.shutdown <= 0 then throw InvalidTransportTimeout
  else startupDeadline cfg.handshake TLSHandshakeTimeout $ \ready =>
    withAsyncClient ctx sock identity (\tls => runTLS cfg ready tls use)

||| Scope authenticated server TLS over an accepted exclusive socket.
|||
export
withTLSServerSocket : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                   => Has OpenSSLError es => Has TransportError es
                   => TLSDeadlines -> TLSContext TLSServer -> Socket d
                   -> (Transport e es -> Async e es a) -> Async e es a
withTLSServerSocket cfg ctx sock use =
  if toNano cfg.shutdown <= 0 then throw InvalidTransportTimeout
  else startupDeadline cfg.handshake TLSHandshakeTimeout $ \ready =>
    withAsyncServer ctx sock (\tls => runTLS cfg ready tls use)

||| Connect TCP, verify the reference identity and negotiate h2.
|||
export
withTLSClient : {d : Domain} -> PollH e => TimerH e => Has Errno es
             => Has HTTP2Error es => Has OpenSSLError es => Has TransportError es
             => Clock Duration -> TLSDeadlines -> TLSContext TLSClient
             -> Addr d -> PeerIdentity -> (Transport e es -> Async e es a)
             -> Async e es a
withTLSClient timeout cfg ctx addr identity use =
  withConnectedSocket timeout addr (\sock => withTLSClientSocket cfg ctx identity sock use)

||| Create a verified TLS transport factory for one client pool origin.
|||
export
tlsClientFactory : {d : Domain} -> PollH e => TimerH e => Has Errno es
                => Has HTTP2Error es => Has OpenSSLError es => Has TransportError es
                => Clock Duration -> TLSDeadlines -> TLSContext TLSClient
                -> Addr d -> PeerIdentity -> TransportFactory e es
tlsClientFactory = withTLSClient

||| Scope the next accepted TLS transport and its socket.
|||
export
withAcceptedTLS : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
               => Has OpenSSLError es => Has TransportError es
               => TLSDeadlines -> TLSContext TLSServer -> Socket d
               -> (Transport e es -> Async e es a) -> Async e es a
withAcceptedTLS cfg ctx listener use =
  withAcceptedSocket listener (\sock => withTLSServerSocket cfg ctx sock use)

||| Admit a server worker before accepting and handshaking its TLS socket.
|||
export
tlsAcceptFactory : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                => Has OpenSSLError es => Has TransportError es
                => TLSDeadlines -> TLSContext TLSServer -> Socket d
                -> TransportFactory e es
tlsAcceptFactory = withAcceptedTLS
