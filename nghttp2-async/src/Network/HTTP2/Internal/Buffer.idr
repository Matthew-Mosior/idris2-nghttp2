module Network.HTTP2.Internal.Buffer

import Data.C.Array
import Data.C.Deref
import Data.C.SizeOf
import Data.Fin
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

||| Read a checked slice into an immutable list in input order.
|||
export
readSlice : {n : Nat} -> CArrayS World n Bits8 -> Nat -> Nat
         -> F1 World (Either HTTP2Error (List Bits8))
readSlice buf off count t =
  if off + count > n then Left InvalidBufferRange # t
  else go off count [] t
  where
    ||| Copy the remaining bytes with a tail-recursive accumulator.
    |||
    go : Nat -> Nat -> List Bits8
      -> F1 World (Either HTTP2Error (List Bits8))
    go i Z acc t = Right (reverse acc) # t
    go i (S k) acc t =
      case natToFin i n of
        Nothing => Left InvalidBufferRange # t
        Just ix =>
          let b # t := Data.C.Array.get buf ix t
           in go (S i) k (b :: acc) t

||| Write a checked byte sequence at the specified array offset.
|||
export
writeSlice : {n : Nat} -> CArrayS World n Bits8 -> Nat -> List Bits8
          -> F1 World (Either HTTP2Error ())
writeSlice buf off bytes t =
  if off + length bytes > n then Left InvalidBufferRange # t
  else go off bytes t
  where
    ||| Copy the remaining bytes without retaining any array pointer.
    |||
    go : Nat -> List Bits8 -> F1 World (Either HTTP2Error ())
    go i [] t = Right () # t
    go i (b :: bs) t =
      case natToFin i n of
        Nothing => Left InvalidBufferRange # t
        Just ix =>
          let () # t := Data.C.Array.set buf ix b t
           in go (S i) bs t

||| Move an input suffix to offset zero after partial native consumption.
||| The source and destination may overlap, so copy forwards.
|||
export
compact : {n : Nat} -> CArrayS World n Bits8 -> Nat -> Nat
       -> F1 World (Either HTTP2Error ())
compact buf off count t =
  if off + count > n then Left InvalidBufferRange # t
  else go 0 off count t
  where
    ||| Move the remaining bytes from higher to lower indices.
    |||
    go : Nat -> Nat -> Nat -> F1 World (Either HTTP2Error ())
    go dst src Z t = Right () # t
    go dst src (S k) t =
      case (natToFin dst n, natToFin src n) of
        (Just di, Just si) =>
          let b # t := Data.C.Array.get buf si t
              () # t := Data.C.Array.set buf di b t
           in go (S dst) (S src) k t
        _ => Left InvalidBufferRange # t
