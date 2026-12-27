module System.NGHTTP2.Header

%default total

||| An outbound HTTP/2 header, with optional HPACK never-index marking.
||| Strings are UTF-8 encoded by the FFI. NUL is not permitted.
|||
public export
record Header where
  constructor MkHeader
  name : String
  value : String
  sensitive : Bool

||| Construct an ordinary outbound header.
|||
public export
header : String -> String -> Header
header name value = MkHeader name value False

||| Construct a header that must not enter the dynamic HPACK table.
|||
public export
sensitiveHeader : String -> String -> Header
sensitiveHeader name value = MkHeader name value True
