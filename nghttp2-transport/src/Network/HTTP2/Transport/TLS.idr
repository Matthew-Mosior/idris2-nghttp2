module Network.HTTP2.Transport.TLS

import Data.C.Array
import IO.Async.Socket
import Network.HTTP2.Error
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Pool
import Network.HTTP2.Transport
import Network.HTTP2.Transport.Error
import Network.HTTP2.Transport.Internal.Adapter
import Network.HTTP2.Transport.TCP
import public Network.Transport.TLS.Config
import Network.Transport.TLS as GenericTLS
import System.OpenSSL.Error
import System.OpenSSL.TLS
import System.OpenSSL.TLS.Async

%default covering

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

||| Scope verified TLS and require exactly the HTTP/2 ALPN identifier.
||| Terminal reader retirement preserves the existing HTTP/2 shutdown behavior.
|||
export
withTLSClientSocket : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                   => Has OpenSSLError es => Has TransportError es
                   => TLSDeadlines -> TLSContext TLSClient -> PeerIdentity
                   -> Socket d -> (Transport e es -> Async e es a) -> Async e es a
withTLSClientSocket cfg ctx identity sock use =
  GenericTLS.withTLSClientSocketChecked 16384 GenericTLS.RetireOnReadCancel cfg ctx identity sock
    (GenericTLS.requireALPN [104,50]) (use . adaptTransport)

||| Scope authenticated server TLS and enforce HTTP/2 before publication.
|||
export
withTLSServerSocket : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                   => Has OpenSSLError es => Has TransportError es
                   => TLSDeadlines -> TLSContext TLSServer -> Socket d
                   -> (Transport e es -> Async e es a) -> Async e es a
withTLSServerSocket cfg ctx sock use =
  GenericTLS.withTLSServerSocketChecked 16384 GenericTLS.RetireOnReadCancel cfg ctx sock
    (GenericTLS.requireALPN [104,50]) (use . adaptTransport)

||| Connect TCP, verify the reference identity and negotiate h2.
|||
export
withTLSClient : {d : Domain} -> PollH e => TimerH e => Has Errno es
             => Has HTTP2Error es => Has OpenSSLError es => Has TransportError es
             => Clock Duration -> TLSDeadlines -> TLSContext TLSClient
             -> Addr d -> PeerIdentity -> (Transport e es -> Async e es a)
             -> Async e es a
withTLSClient timeout cfg ctx addr identity use =
  withConnectedSocket timeout addr (\sock => Network.HTTP2.Transport.TLS.withTLSClientSocket cfg ctx identity sock use)

||| Create a verified TLS transport factory for one client pool origin.
|||
export
tlsClientFactory : {d : Domain} -> PollH e => TimerH e => Has Errno es
                => Has HTTP2Error es => Has OpenSSLError es => Has TransportError es
                => Clock Duration -> TLSDeadlines -> TLSContext TLSClient
                -> Addr d -> PeerIdentity -> TransportFactory e es
tlsClientFactory = Network.HTTP2.Transport.TLS.withTLSClient

||| Scope the next accepted TLS transport and its socket.
|||
export
withAcceptedTLS : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
               => Has OpenSSLError es => Has TransportError es
               => TLSDeadlines -> TLSContext TLSServer -> Socket d
               -> (Transport e es -> Async e es a) -> Async e es a
withAcceptedTLS cfg ctx listener use =
  withAcceptedSocket listener (\sock => Network.HTTP2.Transport.TLS.withTLSServerSocket cfg ctx sock use)

||| Admit a server worker before accepting and handshaking its TLS socket.
|||
export
tlsAcceptFactory : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                => Has OpenSSLError es => Has TransportError es
                => TLSDeadlines -> TLSContext TLSServer -> Socket d
                -> TransportFactory e es
tlsAcceptFactory = Network.HTTP2.Transport.TLS.withAcceptedTLS
