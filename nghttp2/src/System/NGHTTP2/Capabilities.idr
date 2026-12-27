module System.NGHTTP2.Capabilities

import System.NGHTTP2.Prim

%default total

||| Retrieve the linked nghttp2 version string.
|||
export
version : IO String
version = primIO prim__version

||| Retrieve the linked nghttp2 version as a hexadecimal version number.
|||
export
versionNumber : IO Bits32
versionNumber = primIO prim__versionNumber

||| Retrieve the independent shim ABI version.
|||
export
abiVersion : IO Bits32
abiVersion = primIO prim__abiVersion
