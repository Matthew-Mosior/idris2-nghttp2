module Main

import Crypto.OpenSSL
import Data.C.Array
import Data.Linear.Deferred
import Data.Linear.Ref1
import Data.List
import Data.String
import Data.Vect
import Fixtures
import IO.Async
import IO.Async.Socket
import IO.Async.Loop.Posix
import IO.Async.Loop.Poller
import Network.HTTP2
import Network.HTTP2.Internal.Buffer
import Network.HTTP2.Transports
import System
import System.Clock
import Validation

%default covering

||| Test effect retaining all native and transport errors.
|||
0 TestAsync : Type -> Type
TestAsync = Async Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]

||| Fail a test assertion through the typed error channel.
|||
ensure : Bool -> TestAsync ()
ensure True = pure ()
ensure False = throw InvalidState

||| Discard connection-level events.
|||
discard : EventSink
discard _ t = Right () # t

||| Recover a supervised connection outcome.
|||
recover : Outcome [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno] ()
       -> TestAsync ()
recover (Succeeded ()) = pure ()
recover (Error err) = fail err
recover Canceled = throw WorkerStopped

||| Wait for complete initial request headers.
|||
requestHeaders : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
              -> TestAsync ()
requestHeaders stream = do
  ready <- withServerStreamEvent stream $ \case
    Nothing => throw InvalidState
    Just ev => case (ev.metadata.kind, ev.metadata.frame) of
      (FrameReceived, HeadersFrame) => pure True
      (StreamEnded, _) => throw InvalidState
      _ => pure False
  if ready then pure () else requestHeaders stream

||| Send DATA and trailers through the actual server supervisor.
|||
handler : ServerStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
       -> TestAsync ()
handler stream = do
  requestHeaders stream
  respondServer stream [header ":status" "200"] StreamingBody
  writeServerData stream [1,2,3,4] BeforeTrailers
  sendServerTrailers stream [header "grpc-status" "0"]

||| Collect a response and verify the native end code.
|||
response : ManagedDispatcher Client -> StreamId -> List Bits8 -> Bool -> TestAsync ()
response d sid acc trailers = do
  next <- withStreamEvent d sid $ \case
    Nothing => pure Nothing
    Just ev => case ev.metadata.kind of
      DataChunk => pure (Just (acc ++ ev.first, trailers))
      HeaderField => pure (Just (acc, trailers ||
        (ev.first == [103,114,112,99,45,115,116,97,116,117,115] && ev.second == [48])))
      StreamEnded => do
        ensure (ev.metadata.code == 0)
        pure (Just (acc, trailers))
      _ => pure (Just (acc, trailers))
  case next of
    Nothing => do
      ensure (acc == [1,2,3,4] && trailers)
      releaseManagedStream d sid
    Just (bytes, seen) => response d sid bytes seen

||| Send two multiplexed requests and wait for server-initiated GOAWAY.
|||
clientApp : Deferred World () -> Transport Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> TestAsync ()
clientApp trigger transport =
  withManagedDriver Client transport defaultDispatchLimits discard $ \c,d => do
    let hs = [header ":method" "GET", header ":scheme" "https",
              header ":authority" "tls.example.test", header ":path" "/"]
    a <- openManagedStream c d hs NoBody
    b <- openManagedStream c d hs NoBody
    response d a [] False
    response d b [] False
    lift1 (putDeferred1 trigger ())
    _ <- awaitPeerGoAway c
    awaitDrained c

||| Exercise a transport factory using the real server admission supervisor.
|||
roundTrip : TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> TestAsync ()
roundTrip clientFactory serverFactory =
  withHTTP2Server ({drainGrace := fromNano 10000000000} defaultServerConfig) handler $ \server => do
    admission <- tryServeConnection server serverFactory
    case admission of
      ConnectionAccepted ticket => do
        trigger <- lift1 deferred1
        bracket (start (the (TestAsync ()) (await trigger >> shutdownServer server)))
          (\f => do
            clientFactory (clientApp trigger)
            recover !(join f)
            recover !(awaitServerConnection ticket)) cancel
      _ => throw InvalidState

||| Configure a test-only CA and leaf identity before creating connections.
|||
configure : LibraryContext World -> TLSContext TLSClient
         -> TLSContext TLSServer -> TestAsync ()
configure lib client server =
  withBuffer (length tlsRootCertificate) $ \root =>
    withBuffer (length tlsLeafCertificate) $ \leaf =>
      withBuffer (length tlsTestPrivateKey) $ \key => do
        eliftEither (writeSlice root 0 tlsRootCertificate)
        eliftEither (writeSlice leaf 0 tlsLeafCertificate)
        eliftEither (writeSlice key 0 tlsTestPrivateKey)
        let ca : CArray World (length tlsRootCertificate) Bits8 =
              unsafeWrap (unsafeUnwrap root)
        let cert : CArray World (length tlsLeafCertificate) Bits8 =
              unsafeWrap (unsafeUnwrap leaf)
        eliftEither $ withTrustStore lib ExplicitTrust $ \trust, t =>
          let a # t := withCertificate lib DER ca (cast (length tlsRootCertificate))
                           (addTrustedCertificate trust) t
           in case a of
                Left err => Left err # t
                Right () => setTLSTrust client trust t
        eliftEither $ withCertificateChain lib $ \chain =>
          withCertificate lib DER cert (cast (length tlsLeafCertificate)) $ \certificate =>
            withSecret (length tlsTestPrivateKey) ClearedMemory $ \secret, t =>
              let a # t := copySecret key secret t
               in case a of
                    Left err => Left err # t
                    Right () => withPrivateKeyEncoded lib Ed25519 DER secret
                      (cast (length tlsTestPrivateKey))
                      (\pk => setTLSIdentity server certificate pk chain) t

||| Test actual loopback plaintext HTTP/2 with two streams.
|||
tcpChecks : TestAsync ()
tcpChecks =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    roundTrip (tcpClientFactory {d = AF_INET} (fromNano 3000000000) addr)
              (tcpAcceptFactory listener)

||| A connection to a port whose listener is closed fails before publication.
|||
refusedChecks : TestAsync ()
refusedChecks = do
  addr <- withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 getsockname
  result <- attempt (the (TestAsync ()) (withTCPClient {d = AF_INET} (fromNano 3000000000) addr
    (\_ => throw InvalidState)))
  case result of
    Left (There (There (There (There (Here err))))) => ensure (err == ECONNREFUSED)
    _ => throw InvalidState

||| A canceled accept must not close or consume the listening socket.
|||
acceptCancelChecks : TestAsync ()
acceptCancelChecks =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    bracket (start (the (TestAsync ()) (withAcceptedTCP listener (\_ => pure ()))))
      (\f => do
        sleep (fromNano 20000000)
        cancel f) cancel
    addr <- getsockname listener
    roundTrip (tcpClientFactory {d = AF_INET} (fromNano 3000000000) addr)
              (tcpAcceptFactory listener)

||| A TCP peer that never negotiates TLS reaches the handshake deadline.
|||
handshakeTimeoutChecks : TLSContext TLSClient -> TestAsync ()
handshakeTimeoutChecks client =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    bracket (start (the (TestAsync ()) (withAcceptedSocket listener (\_ => never))))
      (\_ => do
        let limits = MkTLSDeadlines (fromNano 300000000) (fromNano 1000000000)
        result <- attempt (the (TestAsync ()) (withTLSClient {d = AF_INET} (fromNano 3000000000)
          limits client addr (PeerDNS "tls.example.test") (\_ => throw InvalidState)))
        case result of
          Left (There (There (Here TLSHandshakeTimeout))) => pure ()
          Left err => fail err
          Right () => throw InvalidState) cancel

||| A peer that never answers the close alert reaches the shutdown deadline.
|||
shutdownTimeoutChecks : TLSContext TLSClient -> TLSContext TLSServer -> TestAsync ()
shutdownTimeoutChecks client server =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    let peer : TestAsync () = withAcceptedSocket listener $ \sock =>
          withAsyncServer server sock (\_ => never)
    bracket (start peer) (\_ => do
      let limits = MkTLSDeadlines (fromNano 3000000000) (fromNano 300000000)
      result <- attempt (the (TestAsync ()) (withTLSClient {d = AF_INET}
        (fromNano 3000000000) limits client addr (PeerDNS "tls.example.test")
        (\_ => pure ())))
      case result of
        Left (There (There (Here TLSShutdownTimeout))) => pure ()
        Left err => fail err
        Right () => throw InvalidState) cancel

||| Finish sending an exact nonzero-offset fragment, even on a short write.
|||
sendSlice : Transport Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
         -> WireBuffer -> Bits64 -> Bits64 -> TestAsync ()
sendSlice transport buf off len =
  if len == 0 then pure ()
  else do
    n <- transport.writeSome buf off len
    ensure (n > 0 && n <= len)
    sendSlice transport buf (off + n) (len - n)

||| Collect a small fragment without treating a partial receive as EOF.
|||
receiveSlice : Transport Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
            -> WireBuffer -> List Bits8 -> TestAsync ()
receiveSlice transport buf bytes =
  if length bytes >= 4 then ensure (bytes == [1,2,3,4])
  else do
    n <- transport.readSome buf
    ensure (n > 0 && n <= 4)
    part <- eliftEither (readSlice buf 0 (cast n))
    receiveSlice transport buf (bytes ++ part)

||| Verify the offset-aware adapter against each concrete transport.
|||
sliceChecks : TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
           -> TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
           -> TestAsync ()
sliceChecks clientFactory serverFactory =
  let server : TestAsync () = serverFactory $ \transport => do
        withBuffer 16384 (\buf => receiveSlice transport buf [])
      client : TestAsync () = clientFactory $ \transport => do
        withBuffer 16384 $ \buf => do
          eliftEither (writeSlice buf 0 [99,98,1,2,3,4,97])
          sendSlice transport buf 2 4
   in bracket (start server) (\f => do
        client
        recover !(join f)) cancel

||| A wrong reference identity must fail before the HTTP/2 callback runs.
|||
hostnameChecks : TLSContext TLSClient -> TLSContext TLSServer -> TestAsync ()
hostnameChecks client server =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    let peer : TestAsync () = withAcceptedSocket listener $ \sock =>
          withAsyncServer server sock (\_ => never)
    bracket (start peer) (\_ => do
      result <- attempt (the (TestAsync ()) (withTLSClient {d = AF_INET}
        (fromNano 3000000000) defaultTLSDeadlines client addr
        (PeerDNS "wrong.example.test") (\_ => throw InvalidState)))
      case result of
        Left (There (There (There (Here _)))) => pure ()
        _ => throw InvalidState) cancel

||| Configure a deliberately wrong application protocol for rejection tests.
|||
wrongALPN : TLSContext role -> TestAsync ()
wrongALPN ctx =
  withBuffer 9 $ \buf => do
    eliftEither (writeSlice buf 0 [8,104,116,116,112,47,49,46,49])
    eliftEither (setTLSALPN ctx
      (the (CArray World 9 Bits8) (unsafeWrap (unsafeUnwrap buf))) 9)

||| Even successfully authenticated TLS cannot publish a non-h2 transport.
|||
alpnChecks : LibraryContext World -> TestAsync ()
alpnChecks lib =
  withTLSContextM lib (ClientTLS TLS13Only) $ \client =>
    withTLSContextM lib (ServerTLS TLS13Only NoClientAuth) $ \server => do
      configure lib client server
      wrongALPN client
      wrongALPN server
      withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
        addr <- getsockname listener
        let peer : TestAsync () = withAcceptedSocket listener $ \sock =>
              withAsyncServer server sock (\_ => never)
        bracket (start peer) (\_ => do
          result <- attempt (the (TestAsync ()) (withTLSClient {d = AF_INET}
            (fromNano 3000000000) defaultTLSDeadlines client addr
            (PeerDNS "tls.example.test") (\_ => throw InvalidState)))
          case result of
            Left (There (There (Here HTTP2ALPNMismatch))) => pure ()
            _ => throw InvalidState) cancel

||| Drain a pooled stream and check the response bytes.
|||
pooledResponse : PooledStream Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
              -> List Bits8 -> TestAsync ()
pooledResponse stream acc = do
  next <- withPooledStreamEvent stream $ \case
    Nothing => pure Nothing
    Just ev => case ev.metadata.kind of
      DataChunk => pure (Just (acc ++ ev.first))
      StreamEnded => ensure (ev.metadata.code == 0) >> pure (Just acc)
      _ => pure (Just acc)
  case next of
    Nothing => ensure (acc == [1,2,3,4])
    Just bytes => pooledResponse stream bytes

||| Verify reuse over one real transport using the multiplexed client pool.
||| Pool scope exit intentionally cancels its idle physical driver.
|||
poolChecks : TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
          -> TransportFactory Poll [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]
          -> TestAsync ()
poolChecks clientFactory serverFactory =
  withHTTP2Server ({drainGrace := fromNano 1000000000} defaultServerConfig)
    handler $ \server => do
      admission <- tryServeConnection server serverFactory
      case admission of
        ConnectionAccepted ticket => do
          withMultiplexedPool 1 clientFactory defaultDispatchLimits discard $ \pool => do
            let hs = [header ":method" "GET", header ":scheme" "https",
                      header ":authority" "tls.example.test", header ":path" "/"]
            withPooledStream pool hs NoBody $ \stream => do
              ensure ((pooledStreamId stream).streamId == 1)
              pooledResponse stream []
            withPooledStream pool hs NoBody $ \stream => do
              ensure ((pooledStreamId stream).streamId == 3)
              pooledResponse stream []
          shutdownServer server
          ignore (awaitServerConnection ticket)
        _ => throw InvalidState

||| Check the real TLS transport, hostname verification and h2 negotiation.
|||
tlsChecks : TestAsync ()
tlsChecks =
  withContextM $ \lib =>
    withTLSContextM lib (ClientTLS TLS13Only) $ \client =>
      withTLSContextM lib (ServerTLS TLS13Only NoClientAuth) $ \server => do
        configure lib client server
        configureHTTP2ALPN client
        configureHTTP2ALPN server
        withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
          addr <- getsockname listener
          roundTrip (tlsClientFactory {d = AF_INET} (fromNano 3000000000) defaultTLSDeadlines
                      client addr (PeerDNS "tls.example.test"))
                    (tlsAcceptFactory defaultTLSDeadlines server listener)
        liftIO (putStrLn "  TLS handshake deadline")
        handshakeTimeoutChecks client
        liftIO (putStrLn "  TLS shutdown deadline")
        shutdownTimeoutChecks client server
        liftIO (putStrLn "  TLS nonzero write offset")
        withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
          addr <- getsockname listener
          sliceChecks (tlsClientFactory {d = AF_INET} (fromNano 3000000000)
                        defaultTLSDeadlines client addr (PeerDNS "tls.example.test"))
                      (tlsAcceptFactory defaultTLSDeadlines server listener)
        liftIO (putStrLn "  TLS hostname rejection")
        hostnameChecks client server
        liftIO (putStrLn "  TLS multiplexed pool")
        withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
          addr <- getsockname listener
          poolChecks (tlsClientFactory {d = AF_INET} (fromNano 3000000000)
                       defaultTLSDeadlines client addr (PeerDNS "tls.example.test"))
                     (tlsAcceptFactory defaultTLSDeadlines server listener)
        liftIO (putStrLn "  TLS concurrent duplex stress")
        bounded "TLS duplex stress" $ withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
          addr <- getsockname listener
          stressRoundTrip "https" False (tlsClientFactory {d = AF_INET} (fromNano 3000000000)
            defaultTLSDeadlines client addr (PeerDNS "tls.example.test"))
            (tlsAcceptFactory defaultTLSDeadlines server listener)
        liftIO (putStrLn "  TLS ALPN rejection")
        alpnChecks lib

||| Count matching notifications and distinguish unexpected results.
|||
countReady : Ref World Nat -> PollEvent -> Either Errno PollEvent -> IO1 ()
countReady ref ev (Right actual) =
  casmod1 ref (+ (if hasEvent actual ev then 1 else 100))
countReady ref ev (Left _) = casmod1 ref (+ 100)

||| Count a particular registration rejection.
|||
countError : Ref World Nat -> Errno -> Either Errno PollEvent -> IO1 ()
countError ref expected (Left actual) =
  casmod1 ref (+ (if expected == actual then 1 else 100))
countError ref expected (Right _) = casmod1 ref (+ 100)

||| Count delivery of any native event, including POLLNVAL.
|||
countEvent : Ref World Nat -> Either Errno PollEvent -> IO1 ()
countEvent ref (Right _) = casmod1 ref (+ 1)
countEvent ref (Left _) = casmod1 ref (+ 100)

||| Check ownership transfer by observing EBADF after cancellation or release.
|||
checkClosed : Fd -> TestAsync ()
checkClosed fd = do
  result <- attempt (the (Async Poll [Errno] Flags) (getFlags fd))
  case result of
    Left (Here err) => ensure (err == EBADF)
    Right _ => throw InvalidState

||| Exercise independent waiters and stale cancellation hooks on a single fd.
|||
pollerChecks : TestAsync ()
pollerChecks =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    withConnectedSocket {d = AF_INET} (fromNano 3000000000) addr $ \client =>
      withAcceptedSocket listener $ \peer =>
        bracket (lift1 transportPoller) (\p => do
          reads <- lift1 (ref1 (the Nat 0))
          writes <- lift1 (ref1 (the Nat 0))
          let fd : Fd = cast client
          old <- lift1 (p.pollFile fd POLLIN False (countReady reads POLLIN))
          ignore (lift1 (p.pollFile fd POLLIN False (countReady reads POLLIN)))
          ignore (lift1 (p.pollFile fd POLLOUT False (countReady writes POLLOUT)))
          lift1 p.poll
          lift1 p.poll
          ensure (!(lift1 (read1 writes)) == 1)
          ensure (!(lift1 (read1 reads)) == 0)
          lift1 old
          ignore (lift1 (p.pollFile fd POLLIN False (countReady reads POLLIN)))
          lift1 old
          withTCPSocket peer $ \transport =>
            withBuffer 16384 $ \buf => do
              eliftEither (writeSlice buf 0 [42])
              ensure (!(transport.writeSome buf 0 1) == 1)
          lift1 (p.pollWait (fromNano 1000000000))
          lift1 p.poll
          ensure (!(lift1 (read1 reads)) == 2)
          ensure (!(lift1 (read1 writes)) == 1)
          owned <- dup client
          stop <- lift1 (p.pollFile owned POLLIN True (countReady reads POLLIN))
          lift1 stop
          lift1 stop
          checkClosed owned
          invalids <- lift1 (ref1 (the Nat 0))
          ignore (lift1 (p.pollFile owned POLLIN False (countEvent invalids)))
          lift1 p.poll
          ensure (!(lift1 (read1 invalids)) == 1)
          delivered <- dup client
          ignore (lift1 (p.pollFile delivered POLLOUT True (countReady writes POLLOUT)))
          errors <- lift1 (ref1 (the Nat 0))
          ignore (lift1 (p.pollFile delivered POLLIN False (countError errors EBUSY)))
          lift1 p.poll
          checkClosed delivered
          ensure (!(lift1 (read1 writes)) == 2)
          ensure (!(lift1 (read1 errors)) == 1)
          owned2 <- dup client
          ignore (lift1 (p.pollFile owned2 POLLIN True (countReady reads POLLIN)))
          lift1 p.release
          lift1 p.release
          checkClosed owned2
          ignore (lift1 (p.pollFile fd POLLOUT True (countError errors ECANCELED)))
          ignore (getFlags client)
          ensure (!(lift1 (read1 errors)) == 2)
          ensure (!(lift1 (read1 reads)) == 2))
          (\p => lift1 p.release)

||| Register many readiness waits through the actual multiworker scheduler.
|||
concurrentPollChecks : TestAsync ()
concurrentPollChecks =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    withConnectedSocket {d = AF_INET} (fromNano 3000000000) addr $ \client =>
      withAcceptedSocket listener $ \_ =>
        bracket (traverse (\_ => start (the (TestAsync ())
          (ignore (poll client POLLOUT)))) (Data.List.replicate 64 ()))
          (traverse_ (\f => recover !(join f))) (traverse_ cancel)

||| Report a typed validation outcome and return a failing process status.
|||
reportResult : Either (HSum [NGHTTP2Error, HTTP2Error, TransportError, OpenSSLError, Errno]) () -> Async Poll [] ()
reportResult result =
  case result of
    Right () => liftIO (putStrLn "PASS: HTTP/2 TCP and TLS transports")
    Left (Here e) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (Here e)) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (There (Here e))) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (There (There (Here e)))) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)
    Left (There (There (There (There (Here e))))) => liftIO (putStrLn ("FAIL: " ++ show e) >> exitFailure)

||| Successful owning shutdown must not reset a peer with unread inbound data.
|||
tcpDrainChecks : TestAsync ()
tcpDrainChecks =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    sent <- lift1 deferred1
    let server : TestAsync () = withAcceptedTCP listener (\_ => await sent)
    bracket (start server) (\fiber => do
      withTCPClient {d = AF_INET} (fromNano 3000000000) addr $ \transport =>
        withBuffer 16384 $ \buf => do
          eliftEither (writeSlice buf 0 [1,2,3,4])
          sendSlice transport buf 0 4
          lift1 (putDeferred1 sent ())
          ensure (!(transport.readSome buf) == 0)
      recover !(join fiber)) cancel

||| Check exact ranges, zero-length slices and overlapping compaction.
|||
bufferChecks : TestAsync ()
bufferChecks = withBuffer 16 $ \buf => do
  eliftEither (writeSlice buf 2 [1,2,3,4,5,6])
  ensure (!(eliftEither (readSlice buf 2 6)) == [1,2,3,4,5,6])
  eliftEither (compact buf 4 4)
  ensure (!(eliftEither (readSlice buf 0 4)) == [3,4,5,6])
  ensure (!(eliftEither (readSlice buf 16 0)) == [])
  eliftEither (writeSlice buf 16 [])
  result <- attempt (the (TestAsync (List Bits8)) (eliftEither (readSlice buf 15 2)))
  case result of
    Left (There (Here InvalidBufferRange)) => pure ()
    _ => throw InvalidState

||| Execute the transport checks in the POSIX event loop.
|||
checks : Async Poll [] ()
checks = do
  result <- attempt (the (TestAsync ()) (do
    liftIO (putStrLn "Poller registration, cancellation and ownership")
    pollerChecks
    bufferChecks
    liftIO (putStrLn "Concurrent POSIX readiness")
    concurrentPollChecks
    liftIO (putStrLn "TCP round trip")
    tcpChecks
    bounded "TCP orderly shutdown with unread input" tcpDrainChecks
    liftIO (putStrLn "TCP nonzero write offset")
    withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
      addr <- getsockname listener
      sliceChecks (tcpClientFactory {d = AF_INET} (fromNano 3000000000) addr)
                  (tcpAcceptFactory listener)
    liftIO (putStrLn "TCP refusal")
    refusedChecks
    liftIO (putStrLn "Canceled accept")
    acceptCancelChecks
    liftIO (putStrLn "TLS round trip, deadlines, authentication, ALPN and pool reuse")
    tlsChecks
    liftIO (putStrLn "Peer disconnect and descriptor recovery")
    bounded "Peer disconnect recovery" recoveryChecks
    liftIO (putStrLn "TCP concurrent duplex stress after disconnects")
    bounded "TCP duplex stress" (tcpStress False)))
  reportResult result

||| Run an external peer scenario for plaintext or authenticated TLS.
|||
external : Bool -> Maybe Bits16 -> TestAsync ()
external secure port =
  if secure then
    withContextM $ \lib =>
      withTLSContextM lib (ClientTLS TLS13Only) $ \client =>
        withTLSContextM lib (ServerTLS TLS13Only NoClientAuth) $ \server => do
          configure lib client server
          configureHTTP2ALPN client
          configureHTTP2ALPN server
          case port of
            Nothing => withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
              announce !(getsockname listener)
              interopServe (tlsAcceptFactory defaultTLSDeadlines server listener)
            Just p => interopClient "https" (tlsClientFactory {d = AF_INET}
              (fromNano 3000000000) defaultTLSDeadlines client (IP4 [127,0,0,1] p)
              (PeerDNS "tls.example.test"))
  else case port of
    Nothing => withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
      announce !(getsockname listener)
      interopServe (tcpAcceptFactory listener)
    Just p => interopClient "http" (tcpClientFactory {d = AF_INET} (fromNano 3000000000)
                  (IP4 [127,0,0,1] p))

||| Benchmark a fresh TCP and TLS multiplexed echo batch without time thresholds.
|||
benchmark : TestAsync ()
benchmark = do
  tcpStress True
  withContextM $ \lib =>
    withTLSContextM lib (ClientTLS TLS13Only) $ \client =>
      withTLSContextM lib (ServerTLS TLS13Only NoClientAuth) $ \server => do
        configure lib client server
        configureHTTP2ALPN client
        configureHTTP2ALPN server
        withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
          addr <- getsockname listener
          stressRoundTrip "https" True (tlsClientFactory {d = AF_INET} (fromNano 3000000000)
            defaultTLSDeadlines client addr (PeerDNS "tls.example.test"))
            (tlsAcceptFactory defaultTLSDeadlines server listener)

||| Run one bounded command with the same error reporting as the test suite.
|||
runMode : TestAsync () -> IO ()
runMode action = transportApp (attempt (bounded "validation" action) >>= reportResult)

||| Parse a nonzero TCP port without wraparound.
|||
clientMode : Bool -> String -> IO ()
clientMode secure raw =
  case parsePositive {a = Integer} raw of
    Just n => if n > 0 && n <= 65535 then runMode (external secure (Just (cast n)))
              else exitFailure
    Nothing => exitFailure

||| Profile list conversion and overlapping copies independently of network I/O.
|||
bufferProfile : TestAsync ()
bufferProfile = withBuffer 16384 $ \buf => do
  let bytes : List Bits8 = Data.List.replicate 16384 37
  before <- liftIO (clockTime Monotonic)
  traverse_ (\_ => do
    eliftEither (writeSlice buf 0 bytes)
    eliftEither (compact buf 4096 12288)
    ensure (!(eliftEither (readSlice buf 0 12288)) == Data.List.replicate 12288 37))
    (Data.List.replicate 100 ())
  after <- liftIO (clockTime Monotonic)
  liftIO (putStrLn ("PROFILE buffer batches=100 elapsed_ns=" ++
    show (toNano (timeDifference after before))))

||| Profile registration and readiness delivery across distinct descriptors.
|||
pollProfile : TestAsync ()
pollProfile =
  withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
    addr <- getsockname listener
    withConnectedSocket {d = AF_INET} (fromNano 3000000000) addr $ \client =>
      withAcceptedSocket listener $ \_ =>
        bracket (lift1 transportPoller) (\p => do
          count <- lift1 (ref1 (the Nat 0))
          before <- liftIO (clockTime Monotonic)
          traverse_ (\_ => do
            fd <- dup client
            ignore (lift1 (p.pollFile fd POLLOUT True (countReady count POLLOUT))))
            (Data.List.replicate 128 ())
          registered <- liftIO (clockTime Monotonic)
          lift1 p.poll
          after <- liftIO (clockTime Monotonic)
          ensure (!(lift1 (read1 count)) == 128)
          liftIO (putStrLn ("PROFILE poll descriptors=128 register_ns=" ++
            show (toNano (timeDifference registered before)) ++ " poll_dispatch_ns=" ++
            show (toNano (timeDifference after registered)))))
          (\p => lift1 p.release)

||| Repeat real transport lifetimes and reuse each connection for many batches.
|||
soak : Nat -> Nat -> TestAsync ()
soak cycles batches = traverse_ (\_ => do
  bounded "TCP soak cycle" $
    withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
      addr <- getsockname listener
      stressBatches "http" False batches
        (tcpClientFactory {d = AF_INET} (fromNano 3000000000) addr)
        (tcpAcceptFactory listener)
  bounded "TLS soak cycle" $
    withContextM $ \lib =>
      withTLSContextM lib (ClientTLS TLS13Only) $ \client =>
        withTLSContextM lib (ServerTLS TLS13Only NoClientAuth) $ \server => do
          configure lib client server
          configureHTTP2ALPN client
          configureHTTP2ALPN server
          withTCPListener {d = AF_INET} (IP4 [127,0,0,1] 0) 8 $ \listener => do
            addr <- getsockname listener
            stressBatches "https" False batches
              (tlsClientFactory {d = AF_INET} (fromNano 3000000000)
                defaultTLSDeadlines client addr (PeerDNS "tls.example.test"))
              (tlsAcceptFactory defaultTLSDeadlines server listener))
  (Data.List.replicate cycles ())

||| Report completion both inside and outside the scheduler's teardown.
|||
schedulerOnly : Bool -> IO ()
schedulerOnly local = do
  let action : Async Poll [] () = do
        ignore (parTraverse (\_ => sleep (fromNano 1000000)) (Data.List.replicate 128 ()))
        liftIO (putStrLn "Scheduler callback completed")
  if local then transportApp action else simpleApp action
  putStrLn "Scheduler returned"

||| Parse positive iteration counts and reject unbounded or invalid requests.
|||
soakMode : String -> String -> IO ()
soakMode rawCycles rawBatches =
  case (parsePositive {a = Nat} rawCycles, parsePositive {a = Nat} rawBatches) of
    (Just (S c), Just (S b)) =>
      transportApp (attempt (soak (S c) (S b)) >>= reportResult)
    _ => exitFailure

||| Run normal checks, an optional benchmark, or one external peer mode.
|||
main : IO ()
main = do
  args <- getArgs
  case drop 1 args of
    [] => transportApp checks
    ["--scheduler-only"] => schedulerOnly True
    ["--upstream-scheduler-only"] => schedulerOnly False
    ["--tcp-roundtrips", count] => case parsePositive {a = Nat} count of
      Just (S n) => transportApp (attempt (traverse_ (\_ => bounded "TCP round trip" (tcpChecks >> tcpDrainChecks))
        (Data.List.replicate (S n) ())) >>= reportResult)
      _ => exitFailure
    ["--soak", cycles, batches] => soakMode cycles batches
    ["--profile"] => runMode (bufferProfile >> pollProfile)
    ["--benchmark"] => runMode benchmark
    ["--serve-conformance"] => transportApp (attempt conformanceServe >>= reportResult)
    ["--serve-tcp"] => runMode (external False Nothing)
    ["--serve-tls"] => runMode (external True Nothing)
    ["--client-tcp", port] => clientMode False port
    ["--client-tls", port] => clientMode True port
    _ => putStrLn "Unknown transport test option" >> exitFailure
