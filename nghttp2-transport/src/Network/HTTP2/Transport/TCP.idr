module Network.HTTP2.Transport.TCP

import IO.Async.Socket
import Network.HTTP2.Error
import Network.HTTP2.Pool
import Network.HTTP2.Transport
import Network.HTTP2.Transport.Error
import Network.HTTP2.Transport.Internal.Adapter
import Network.Transport.TCP as GenericTCP

%default covering

||| Borrow a connected socket and adapt its generic byte stream to HTTP/2.
|||
export
withTCPSocket : PollH e => Has Errno es => Has HTTP2Error es
             => Has TransportError es => Socket d
             -> (Transport e es -> Async e es a) -> Async e es a
withTCPSocket sock use = GenericTCP.withTCPSocket 16384 sock (use . adaptTransport)

||| Scope an asynchronous TCP connection to a resolved socket address.
|||
export
withConnectedSocket : {d : Domain} -> PollH e => TimerH e => Has Errno es
                   => Has TransportError es => Clock Duration -> Addr d
                   -> (Socket d -> Async e es a) -> Async e es a
withConnectedSocket {d} = GenericTCP.withConnectedSocket {d}

||| Scope a connected plaintext HTTP/2 prior-knowledge transport.
|||
export
withTCPClient : {d : Domain} -> PollH e => TimerH e => Has Errno es
             => Has HTTP2Error es => Has TransportError es
             => Clock Duration -> Addr d -> (Transport e es -> Async e es a)
             -> Async e es a
withTCPClient {d} duration addr use =
  GenericTCP.withTCPClient {d} 16384 duration addr (use . adaptTransport)

||| Create a fresh client transport for a connection pool.
|||
export
tcpClientFactory : {d : Domain} -> PollH e => TimerH e => Has Errno es
                => Has HTTP2Error es => Has TransportError es
                => Clock Duration -> Addr d -> TransportFactory e es
tcpClientFactory = Network.HTTP2.Transport.TCP.withTCPClient

||| Scope a nonblocking listener.
|||
export
withTCPListener : {d : Domain} -> Has Errno es => Addr d -> Bits32
               -> (Socket d -> Async e es a) -> Async e es a
withTCPListener {d} = GenericTCP.withTCPListener {d}

||| Scope the next accepted socket and configure it before publication.
|||
export
withAcceptedSocket : PollH e => Has Errno es => Socket d
                  -> (Socket d -> Async e es a) -> Async e es a
withAcceptedSocket = GenericTCP.withAcceptedSocket

||| Accept one plaintext HTTP/2 transport within its owning scope.
|||
export
withAcceptedTCP : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
               => Has TransportError es => Socket d
               -> (Transport e es -> Async e es a) -> Async e es a
withAcceptedTCP listener use =
  GenericTCP.withAcceptedTCP 16384 listener (use . adaptTransport)

||| Admit a worker before accepting a socket, with no detached descriptor.
|||
export
tcpAcceptFactory : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                => Has TransportError es
                => Socket d -> TransportFactory e es
tcpAcceptFactory = Network.HTTP2.Transport.TCP.withAcceptedTCP
