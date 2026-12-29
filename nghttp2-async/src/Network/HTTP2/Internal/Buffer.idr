module Network.HTTP2.Internal.Buffer

import Data.C.Array
import Data.C.Deref
import Data.C.SizeOf
import Data.Linear.Ref1
import IO.Async
import System.FFI
import Network.HTTP2.Error

%default covering

||| Allocate through cptr in PrimIO to prevent sharing of fresh allocations.
|||
%foreign "C:cptr_calloc, cptr-idris"
prim__alloc : Bits32 -> Bits32 -> PrimIO AnyPtr

||| Allocate a fresh scrubbable byte array in the current effect.
|||
allocate : Has HTTP2Error es => (n : Nat)
        -> Async e es (CArrayS World n Bits8)
allocate n = do
  if n == 0 || n > 4294967295 then throw InvalidBufferRange else pure ()
  p <- liftIO (primIO (prim__alloc (cast n) 1))
  if prim__nullAnyPtr p /= 0 then throw BufferAllocationFailed
    else pure (unsafeWrap p)

||| Bracket a native byte array until all borrowers have finished.
|||
export
withBuffer : Has HTTP2Error es => (n : Nat)
          -> (CArrayS World n Bits8 -> Async e es a) -> Async e es a
withBuffer n use = bracket (allocate n) use (lift1 . frees1)

||| Read one byte after the enclosing operation has checked the entire range.
|||
readByte : AnyPtr -> Nat -> F1 World Bits8
readByte ptr i = ffi (toPrim (deref (prim__inc_ptr ptr (cast i) 1)))

||| Write one byte after the enclosing operation has checked the entire range.
|||
writeByte : AnyPtr -> Nat -> Bits8 -> F1 World ()
writeByte ptr i b = ffi (toPrim (setPtr (prim__inc_ptr ptr (cast i) 1) b))

||| Read a checked slice into an immutable list in input order.
|||
export
readSlice : {n : Nat} -> CArrayS World n Bits8 -> Nat -> Nat
         -> F1 World (Either HTTP2Error (List Bits8))
readSlice buf off count t =
  if off + count > n || off + count > 4294967296 then Left InvalidBufferRange # t
  else go off count [] t
  where
    ||| Copy the remaining bytes with a tail-recursive accumulator.
    |||
    go : Nat -> Nat -> List Bits8
      -> F1 World (Either HTTP2Error (List Bits8))
    go i Z acc t = Right (reverse acc) # t
    go i (S k) acc t =
      let b # t := readByte (unsafeUnwrap buf) i t
       in go (S i) k (b :: acc) t

||| Write a checked byte sequence at the specified array offset.
|||
export
writeSlice : {n : Nat} -> CArrayS World n Bits8 -> Nat -> List Bits8
          -> F1 World (Either HTTP2Error ())
writeSlice buf off bytes t =
  if off + length bytes > n || off + length bytes > 4294967296 then Left InvalidBufferRange # t
  else go off bytes t
  where
    ||| Copy the remaining bytes without retaining any array pointer.
    |||
    go : Nat -> List Bits8 -> F1 World (Either HTTP2Error ())
    go i [] t = Right () # t
    go i (b :: bs) t =
      let () # t := writeByte (unsafeUnwrap buf) i b t
       in go (S i) bs t

||| Move an input suffix to offset zero after partial native consumption.
||| The source and destination may overlap, so copy forwards.
|||
export
compact : {n : Nat} -> CArrayS World n Bits8 -> Nat -> Nat
       -> F1 World (Either HTTP2Error ())
compact buf off count t =
  if off + count > n || off + count > 4294967296 then Left InvalidBufferRange # t
  else go 0 off count t
  where
    ||| Move the remaining bytes from higher to lower indices.
    |||
    go : Nat -> Nat -> Nat -> F1 World (Either HTTP2Error ())
    go dst src Z t = Right () # t
    go dst src (S k) t =
      let b # t := readByte (unsafeUnwrap buf) src t
          () # t := writeByte (unsafeUnwrap buf) dst b t
       in go (S dst) (S src) k t
