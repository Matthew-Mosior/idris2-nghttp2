module Network.HTTP2.Transport.TCP

import Data.C.Array
import Network.HTTP2.Internal.Buffer
import IO.Async.Socket
import Network.HTTP2.Error
import Network.HTTP2.Pool
import Network.HTTP2.Transport
import Network.HTTP2.Transport.Error
import Network.HTTP2.Transport.Internal.Deadline
import Network.HTTP2.Transport.Internal.Native

%default covering

||| Extract a native descriptor from the scoped socket.
|||
nativeFD : Socket d -> Int32
nativeFD sock = cast (the Fd (cast sock)).fd

||| Interpret a synchronous syscall result with its captured errno.
|||
syscall : Has Errno es => PrimIO Int64 -> Async e es Bits64
syscall act = do
  n <- liftIO (primIO act)
  if n < 0 then throw (EN (cast (negate n))) else pure (cast n)

||| Retry interrupted or temporarily unavailable socket operations.
||| Poll readiness is advisory, so retry the actual syscall after every wake.
|||
retryIO : PollH e => Has Errno es => Fd -> PollEvent
       -> PrimIO Int64 -> Async e es Bits64
retryIO sock interest act = do
  result <- attempt (the (Async e [Errno] Bits64) (syscall act))
  case result of
    Right n => pure n
    Left (Here err) =>
      if err == EINTR then retryIO sock interest act
      else if err == EAGAIN || err == EWOULDBLOCK
        then do
          _ <- poll sock interest
          retryIO sock interest act
        else throw err

||| Adapt an exclusively owned connected stream socket to HTTP/2.
||| The socket must remain live and must not be used outside the driver.
|||
tcpTransport : PollH e => Has Errno es => Has HTTP2Error es
            => Socket d -> Fd -> Transport e es
tcpTransport sock writeFD = MkGatherTransport
  (\buf => retryIO (cast sock) POLLIN (prim__recv (nativeFD sock) (unsafeUnwrap buf)))
  (\buf, off, len =>
    if off >= 16384 || len == 0 || len > 16384 - off
      then throw InvalidBufferRange
      else retryIO writeFD POLLOUT (prim__send (nativeFD sock) (unsafeUnwrap buf) off len))
  (\a, ao, an, b, bo, bn =>
    if ao >= 16384 || bo >= 16384 || an == 0 || bn == 0 ||
       an > 16384 - ao || bn > 16384 - bo
      then throw InvalidBufferRange
      else retryIO writeFD POLLOUT
        (prim__sendv (nativeFD sock) (unsafeUnwrap a) ao an (unsafeUnwrap b) bo bn))

||| Configure the socket for nonblocking polling and SIGPIPE-safe output.
|||
prepareSocket : Has Errno es => Socket d -> Async e es ()
prepareSocket sock = do
  addFlags sock O_NONBLOCK
  ignore (syscall (prim__prepare (nativeFD sock)))

||| Allocate a separate poll registration identity for one I/O direction.
||| The original socket and the duplicate retain the same byte stream.
|||
duplicateSocket : Has Errno es => Socket d -> Async e es Fd
duplicateSocket sock = MkFd . cast <$> syscall (prim__duplicate (nativeFD sock))

||| Borrow an already connected socket without taking descriptor ownership.
||| The caller must scope and close the original socket after the driver exits.
|||
export
withTCPSocket : PollH e => Has Errno es => Has HTTP2Error es => Socket d
             -> (Transport e es -> Async e es a) -> Async e es a
withTCPSocket sock use = do
  prepareSocket sock
  bracket (duplicateSocket sock) (use . tcpTransport sock) close'

||| Connect and check SO_ERROR after writable readiness.
||| A refused connection is never published as a transport.
|||
connectSocket : {d : Domain} -> PollH e => Has Errno es
             => Socket d -> Addr d -> Async e es ()
connectSocket sock addr = do
  result <- attempt (the (Async e [Errno] ()) (connect sock addr))
  case result of
    Right () => pure ()
    Left (Here err) =>
      if err == EINPROGRESS || err == EALREADY || err == EINTR || err == EAGAIN
        then do
          _ <- poll sock POLLOUT
          ignore (syscall (prim__connectStatus (nativeFD sock)))
        else if err == EISCONN then pure () else throw err

||| Scope an asynchronous TCP connection to a resolved socket address.
||| DNS resolution is intentionally the caller's responsibility.
|||
export
withConnectedSocket : {d : Domain} -> PollH e => TimerH e => Has Errno es
                   => Has TransportError es => Clock Duration -> Addr d
                   -> (Socket d -> Async e es a) -> Async e es a
withConnectedSocket duration addr use =
  bracket (socket d SOCK_STREAM) (\sock => do
    prepareSocket sock
    deadline duration TCPConnectTimeout (connectSocket sock addr)
    use sock) close'

||| Consume unread bytes until the peer finishes its half of the connection.
||| The application callback and its children must already have stopped.
|||
drainTCP : Transport e es -> WireBuffer -> Async e es ()
drainTCP transport buf = do
  n <- transport.readSome buf
  if n == 0 then pure () else drainTCP transport buf

||| On successful owned transport shutdown, send FIN before closing the fd.
||| Bound the peer drain so a peer cannot indefinitely retain a connection.
||| Cancellation and callback failure still close immediately.
|||
withOwnedTCP : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
            => Has TransportError es => Socket d
            -> (Transport e es -> Async e es a) -> Async e es a
withOwnedTCP sock use = withTCPSocket sock $ \transport => do
  result <- use transport
  ignore (retryIO (cast sock) POLLOUT (prim__shutdownWrite (nativeFD sock)))
  deadline (fromNano 3000000000) TCPShutdownTimeout
    (withBuffer 16384 (drainTCP transport))
  pure result

||| Scope a connected plaintext HTTP/2 prior-knowledge transport.
|||
export
withTCPClient : {d : Domain} -> PollH e => TimerH e => Has Errno es
             => Has HTTP2Error es => Has TransportError es
             => Clock Duration -> Addr d -> (Transport e es -> Async e es a)
             -> Async e es a
withTCPClient duration addr use =
  withConnectedSocket duration addr (\sock => withOwnedTCP sock use)

||| Create a fresh client transport for a connection pool.
|||
export
tcpClientFactory : {d : Domain} -> PollH e => TimerH e => Has Errno es
                => Has HTTP2Error es => Has TransportError es
                => Clock Duration -> Addr d -> TransportFactory e es
tcpClientFactory = withTCPClient

||| Scope a nonblocking listener, including bind and listen failures.
||| A port of zero requests an ephemeral port from the operating system.
|||
export
withTCPListener : {d : Domain} -> Has Errno es => Addr d -> Bits32
               -> (Socket d -> Async e es a) -> Async e es a
withTCPListener addr backlog use =
  bracket (socket d SOCK_STREAM) (\sock => do
    prepareSocket sock
    setReuseAddress sock True
    bind sock addr
    listen sock backlog
    use sock) close'

||| Accept while masked, unmasking only the readiness wait.
||| Newly allocated descriptors cannot be lost between accept and ownership.
|||
acceptSocket : PollH e => Has Errno es => Socket d
            -> Async e es () -> Async e es (Socket d)
acceptSocket listener wait = do
  result <- attempt (the (Async e [Errno] (Socket d)) (accept listener))
  case result of
    Right peer => pure peer
    Left (Here err) =>
      if err == EINTR then acceptSocket listener wait
      else if err == EAGAIN || err == EWOULDBLOCK
        then wait >> acceptSocket listener wait
        else throw err

||| Scope the next accepted socket and configure it before publication.
||| Do not close the listener until all outstanding accepts have been joined.
|||
export
withAcceptedSocket : PollH e => Has Errno es => Socket d
                  -> (Socket d -> Async e es a) -> Async e es a
withAcceptedSocket listener use =
  bracketFull
    (\restore => bracket (duplicateSocket listener)
      (\waitFD => acceptSocket listener (restore (ignore (poll waitFD POLLIN))))
      close')
    (\peer => prepareSocket peer >> use peer)
    (\peer, _ => close' peer)

||| Accept one plaintext HTTP/2 transport within its owning scope.
|||
export
withAcceptedTCP : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
               => Has TransportError es => Socket d
               -> (Transport e es -> Async e es a) -> Async e es a
withAcceptedTCP listener use = withAcceptedSocket listener (\sock => withOwnedTCP sock use)

||| Admit a worker before accepting a socket, with no detached descriptor.
||| A pending accept occupies a server connection permit.
|||
export
tcpAcceptFactory : PollH e => TimerH e => Has Errno es => Has HTTP2Error es
                => Has TransportError es
                => Socket d -> TransportFactory e es
tcpAcceptFactory = withAcceptedTCP
