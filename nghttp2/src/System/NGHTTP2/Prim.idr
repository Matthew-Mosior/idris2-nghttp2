module System.NGHTTP2.Prim

import System.FFI
import Data.Buffer

%default total

||| Read the linked nghttp2 version. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_version, nghttp2-idris"
prim__version : PrimIO String

||| Read the numeric linked nghttp2 version. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_version_number, nghttp2-idris"
prim__versionNumber : PrimIO Bits32

||| Read the shim ABI version. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_abi_version, nghttp2-idris"
prim__abiVersion : PrimIO Bits32

||| Describe a native or shim error code. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_error_name, nghttp2-idris"
prim__errorName : Int32 -> PrimIO String

||| Allocate a native session. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_session_new, nghttp2-idris"
prim__sessionNew : Int32 -> PrimIO AnyPtr

||| Test whether an allocation returned null. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_is_null, nghttp2-idris"
prim__isNull : AnyPtr -> PrimIO Int32

||| Free a native session. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_session_free, nghttp2-idris"
prim__sessionFree : AnyPtr -> PrimIO ()

||| Process a fragment of HTTP/2 input. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_receive, nghttp2-idris"
prim__receive : AnyPtr -> AnyPtr -> Bits64 -> PrimIO Int32

||| Copy serialized output to caller storage. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_send, nghttp2-idris"
prim__send : AnyPtr -> AnyPtr -> Bits64 -> PrimIO Int32

||| Inspect input demand. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_want_read, nghttp2-idris"
prim__wantRead : AnyPtr -> PrimIO Int32

||| Inspect output demand. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_want_write, nghttp2-idris"
prim__wantWrite : AnyPtr -> PrimIO Int32

||| Inspect the head event kind. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_kind, nghttp2-idris"
prim__eventKind : AnyPtr -> PrimIO Int32

||| Inspect the head event stream. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_stream, nghttp2-idris"
prim__eventStream : AnyPtr -> PrimIO Int32

||| Inspect a fixed-width event field. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_field, nghttp2-idris"
prim__eventField : AnyPtr -> Int32 -> PrimIO Bits32

||| Copy an owned event payload. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_copy, nghttp2-idris"
prim__eventCopy : AnyPtr -> Int32 -> AnyPtr -> Bits64 -> PrimIO Int32

||| Copy directly into a fresh Idris managed buffer. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_copy, nghttp2-idris"
prim__eventCopyBuffer : AnyPtr -> Int32 -> Buffer -> Bits64 -> PrimIO Int32

||| Release the head event. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_event_pop, nghttp2-idris"
prim__eventPop : AnyPtr -> PrimIO Int32

||| Release staged headers. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_headers_clear, nghttp2-idris"
prim__headersClear : AnyPtr -> PrimIO ()

||| Stage one header. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_header_add, nghttp2-idris"
prim__headerAdd : AnyPtr -> String -> String -> Int32 -> PrimIO Int32

||| Submit a client request. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_request, nghttp2-idris"
prim__request : AnyPtr -> Int32 -> PrimIO Int32

||| Submit a server response. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_response, nghttp2-idris"
prim__response : AnyPtr -> Int32 -> Int32 -> PrimIO Int32

||| Submit trailing headers. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_trailers, nghttp2-idris"
prim__trailers : AnyPtr -> Int32 -> PrimIO Int32

||| Stage outbound DATA. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_write_data, nghttp2-idris"
prim__writeData : AnyPtr -> Int32 -> AnyPtr -> Bits64 -> Int32 -> PrimIO Int32

||| Stage a checked managed buffer slice synchronously. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_write_data_slice, nghttp2-idris"
prim__writeDataSlice : AnyPtr -> Int32 -> Buffer -> Bits64 -> Bits64
                   -> Bits64 -> Int32 -> PrimIO Int32

||| Inspect the exact outbound provider state. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_body_state, nghttp2-idris"
prim__bodyState : AnyPtr -> Int32 -> PrimIO Int32

||| Inspect body producer readiness. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_body_ready, nghttp2-idris"
prim__bodyReady : AnyPtr -> Int32 -> PrimIO Int32

||| Return stream and connection receive credit. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_consume, nghttp2-idris"
prim__consume : AnyPtr -> Int32 -> Bits64 -> PrimIO Int32

||| Return connection receive credit. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_consume_connection, nghttp2-idris"
prim__consumeConnection : AnyPtr -> Bits64 -> PrimIO Int32

||| Submit a SETTINGS entry. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_setting, nghttp2-idris"
prim__setting : AnyPtr -> Int32 -> Bits32 -> PrimIO Int32

||| Submit a stream reset. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_reset, nghttp2-idris"
prim__reset : AnyPtr -> Int32 -> Bits32 -> PrimIO Int32

||| Submit a PING. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_ping, nghttp2-idris"
prim__ping : AnyPtr -> AnyPtr -> PrimIO Int32

||| Submit GOAWAY. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_goaway, nghttp2-idris"
prim__goaway : AnyPtr -> Int32 -> Bits32 -> PrimIO Int32

||| Inspect the last processed peer stream. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_last_stream, nghttp2-idris"
prim__lastStream : AnyPtr -> PrimIO Int32

||| Inspect readiness to submit trailers. Raw, unsafe FFI.
|||
export
%foreign "C:idris_h2_trailers_ready, nghttp2-idris"
prim__trailersReady : AnyPtr -> Int32 -> PrimIO Int32
