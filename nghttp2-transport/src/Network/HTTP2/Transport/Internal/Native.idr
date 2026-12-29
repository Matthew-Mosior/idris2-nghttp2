module Network.HTTP2.Transport.Internal.Native

import System.FFI

%default total

||| Receive one bounded fragment, returning negative errno on failure.
|||
export
%foreign "C:idris_http2_recv, http2-transport-idris"
prim__recv : Int32 -> AnyPtr -> PrimIO Int64

||| Send an exact slice without raising SIGPIPE.
|||
export
%foreign "C:idris_http2_send, http2-transport-idris"
prim__send : Int32 -> AnyPtr -> Bits64 -> Bits64 -> PrimIO Int64

||| Gather two bounded slices, returning a combined accepted byte count.
|||
export
%foreign "C:idris_http2_sendv, http2-transport-idris"
prim__sendv : Int32 -> AnyPtr -> Bits64 -> Bits64 -> AnyPtr -> Bits64 -> Bits64 -> PrimIO Int64

||| Configure platform-specific socket safety options.
|||
export
%foreign "C:idris_http2_prepare, http2-transport-idris"
prim__prepare : Int32 -> PrimIO Int64

||| Obtain the result of a nonblocking connection attempt.
|||
export
%foreign "C:idris_http2_connect_status, http2-transport-idris"
prim__connectStatus : Int32 -> PrimIO Int64

||| Allocate an independently pollable close-on-exec socket descriptor.
|||
export
%foreign "C:idris_http2_duplicate, http2-transport-idris"
prim__duplicate : Int32 -> PrimIO Int64

||| Obtain the platform's invalid-descriptor readiness bit.
|||
export
%foreign "C:idris_http2_poll_invalid, http2-transport-idris"
prim__pollInvalid : PrimIO Bits32

||| Send a TCP FIN without closing the read direction.
|||
export
%foreign "C:idris_http2_shutdown_write, http2-transport-idris"
prim__shutdownWrite : Int32 -> PrimIO Int64
