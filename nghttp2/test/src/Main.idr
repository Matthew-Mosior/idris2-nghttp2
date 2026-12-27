module Main

import Data.C.Array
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
  runIO (free1 buf)
  case result of
    Left e => do
      putStrLn (show e)
      check "HTTP/2 memory transport" False
    Right ok => check "HTTP/2 memory transport" ok
  putStrLn "PASS: nghttp2 Idris2 smoke tests"
