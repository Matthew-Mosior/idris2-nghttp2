module Main

import Data.C.Array
import Data.ByteString as BS
import Data.Linear.Ref1
import System.FFI
import System
import System.NGHTTP2

%default covering

||| Stop execution on a failed check.
|||
check : String -> Bool -> IO ()
check label True = pure ()
check label False = do
  putStrLn ("FAIL: " ++ label)
  exitFailure

||| Distinguish a successful result from a binding error.
|||
success : Either NGHTTP2Error a -> Bool
success (Right _) = True
success (Left _) = False

||| Count incoming initial headers while draining the event queue.
|||
drain : Nat -> Session role -> Nat -> F1 World (Either NGHTTP2Error Nat)
drain Z s count t = Left ResourceLimit # t
drain (S fuel) s count t =
  let ev # t := peekEvent s t
   in case ev of
        Left e => Left e # t
        Right Nothing => Right count # t
        Right (Just e) =>
          let next = case e.kind of
                       BeginHeaders => S count
                       _ => count
              rc # t := discardEvent s t
           in case rc of
                Left err => Left err # t
                Right () => drain fuel s next t

||| Forward one direction until no immediate output remains.
||| The test transports each fragment intact and checks consumed length.
|||
pump : Nat -> Session from -> Session to -> CArray World 4096 Bits8
    -> F1 World (Either NGHTTP2Error ())
pump Z src dst buf t = Left ResourceLimit # t
pump (S fuel) src dst buf t =
  let sent # t := send src buf 4096 t
   in case sent of
        Left e => Left e # t
        Right 0 => Right () # t
        Right n =>
          let received # t := receive dst buf n t
           in case received of
                Left e => Left e # t
                Right m => if n == m then pump fuel src dst buf t
                           else Left InvalidState # t

||| Retain independently owned DATA across native event retirement.
|||
collectData : Nat -> Session role -> List ByteString
           -> F1 World (Either NGHTTP2Error ByteString)
collectData Z s acc t = Left ResourceLimit # t
collectData (S fuel) s acc t =
  case peekEvent s t of
    Left err # t => Left err # t
    Right Nothing # t => Right (BS.fastConcat (reverse acc)) # t
    Right (Just ev) # t =>
      case copyEventBytes s FirstPart t of
        Left err # t => Left err # t
        Right bytes # t =>
          case discardEvent s t of
            Left err # t => Left err # t
            Right () # t =>
              let next = case ev.kind of
                           DataChunk => bytes :: acc
                           _ => acc
               in collectData fuel s next t

||| Send a nonzero-offset immutable slice through the native provider.
|||
bytesExchange : CArray World 4096 Bits8 -> F1 World (Either NGHTTP2Error ByteString)
bytesExchange buf =
  withSession Client $ \client =>
    withSession Server $ \server, t =>
      case pump 100 client server buf t of
        Left err # t => Left err # t
        Right () # t =>
          case pump 100 server client buf t of
            Left err # t => Left err # t
            Right () # t =>
              case submitRequest client
                [header ":method" "POST", header ":scheme" "https",
                 header ":authority" "localhost", header ":path" "/"] StreamingBody t of
                Left err # t => Left err # t
                Right sid # t =>
                  let bytes = BS.take 4 (BS.drop 1 (BS.pack [99,0,128,255,42,98]))
                   in case writeDataBytes client sid bytes EndStream t of
                        Left err # t => Left err # t
                        Right () # t =>
                          case pump 100 client server buf t of
                            Left err # t => Left err # t
                            Right () # t => collectData 100 server [] t

||| Send a GET request and verify that the server observes a header block.
|||
exchange : CArray World 4096 Bits8 -> F1 World (Either NGHTTP2Error Bool)
exchange buf =
  withSession Client $ \client =>
    withSession Server $ \server, t =>
      let intro # t := pump 100 client server buf t
       in case intro of
            Left e => Left e # t
            Right () =>
              let ack # t := pump 100 server client buf t
               in case ack of
                    Left e => Left e # t
                    Right () => requestCheck client server buf t
  where
    ||| Submit the request and inspect the resulting server events.
    |||
    requestCheck : Session Client -> Session Server
                -> CArray World 4096 Bits8
                -> F1 World (Either NGHTTP2Error Bool)
    requestCheck client server buf t =
      let req # t := submitRequest client
            [ header ":method" "GET"
            , header ":scheme" "https"
            , header ":authority" "localhost"
            , header ":path" "/"
            ] NoBody t
       in case req of
            Left e => Left e # t
            Right sid =>
              let pumped # t := pump 100 client server buf t
               in case pumped of
                    Left e => Left e # t
                    Right () =>
                      let n # t := drain 100 server 0 t
                       in map (\k => sid.streamId > 0 && k == 1) n # t

||| Use an effectful allocation to avoid common-subexpression sharing.
|||
%foreign "C:cptr_calloc, cptr-idris"
prim__testAlloc : Bits32 -> Bits32 -> PrimIO AnyPtr

||| Verify native capabilities, scoped resource invalidation and transport.
|||
main : IO ()
main = do
  abi <- abiVersion
  ver <- versionNumber
  check "shim ABI" (abi == 1)
  check "nghttp2 version" (ver >= 81920)
  session <- runIO $ withSession Client (\s, t => Right s # t)
  case session of
    Left e => do
      putStrLn (show e)
      check "allocate session" False
    Right escaped => do
      closed <- runIO (wantRead escaped)
      check "escaped session rejected" (case closed of
        Left ResourceClosed => True
        _ => False)
  typed <- runIO $ withSession Server $ \_, t =>
    the (Either NGHTTP2Error ()) (Left InvalidArgument) # t
  check "typed failure" (case typed of
    Left InvalidArgument => True
    _ => False)
  p <- primIO (prim__testAlloc 4096 1)
  check "test array allocation" (prim__nullAnyPtr p == 0)
  let buf : CArray World 4096 Bits8 = unsafeWrap p
  result <- runIO (exchange buf)
  received <- runIO (bytesExchange buf)
  runIO (free1 buf)
  check "ByteString survived its event and session" (case received of
    Right bytes => bytes == BS.pack [0,128,255,42]
    Left _ => False)
  case result of
    Left e => do
      putStrLn (show e)
      check "HTTP/2 memory transport" False
    Right ok => check "HTTP/2 memory transport" ok
  putStrLn "PASS: nghttp2 Idris2 smoke tests"
