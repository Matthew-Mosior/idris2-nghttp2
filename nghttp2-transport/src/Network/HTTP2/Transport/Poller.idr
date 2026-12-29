||| A transport-local POSIX poller for the existing Idris2 async scheduler.
|||
module Network.HTTP2.Transport.Poller

import Data.Bits
import Data.List
import Data.Maybe
import Data.Linear.Ref1
import Data.SortedMap
import IO.Async.Loop.Poller
import IO.Async.Loop.Posix
import IO.Async.Signal
import Network.HTTP2.Transport.Internal.Native
import System.Posix.File.Prim
import System.Posix.Poll.Prim

%default covering

||| A one-shot readiness registration with an identity independent of its fd.
|||
record Registration where
  constructor MkRegistration
  key : Nat
  descriptor : Fd
  interest : PollEvent
  ownsFD : Bool
  claimed : Bool
  notify : Either Errno PollEvent -> IO1 ()

||| Claimed owning entries reserve their descriptor until close completes.
|||
record Registry where
  constructor MkRegistry
  sealed : Bool
  nextKey : Nat
  entries : SortedMap Fd (List Registration)

||| Borrowed waiters can coexist, but an owning waiter is exclusive.
|||
conflicts : Bool -> Registration -> Bool
conflicts owns r = owns || r.ownsFD

||| Publish a new registration with a fresh identity in a single CAS loop.
|||
register : Ref World Registry -> Fd -> PollEvent -> Bool
        -> (Either Errno PollEvent -> IO1 ()) -> IO1 (Either Errno Nat)
register ref fd ev owns cb = casupdate1 ref $ \s =>
  let bucket = fromMaybe [] (SortedMap.lookup fd s.entries)
   in if s.sealed then (s, Left ECANCELED)
      else if any (conflicts owns) bucket then (s, Left EBUSY)
      else
        let r = MkRegistration s.nextKey fd ev owns False cb
         in (MkRegistry False (S s.nextKey) (insert fd (r :: bucket) s.entries), Right s.nextKey)

||| Claim only the specified live identity, never a replacement on its fd.
|||
takeEntry : Nat -> List Registration -> (List Registration, Maybe Registration)
takeEntry k [] = ([], Nothing)
takeEntry k (r :: rs) =
  if r.key == k then
    if r.claimed then (r :: rs, Nothing)
    else if r.ownsFD then ({claimed := True} r :: rs, Just r)
    else (rs, Just r)
  else
    let (rest, found) = takeEntry k rs
     in (r :: rest, found)

||| Remove empty descriptor buckets rather than keeping stale keys.
|||
putBucket : Fd -> List Registration -> SortedMap Fd (List Registration)
         -> SortedMap Fd (List Registration)
putBucket fd [] = delete fd
putBucket fd rs = insert fd rs

||| Delivery and cancellation compete for the same atomic claim.
|||
claim : Ref World Registry -> Fd -> Nat -> IO1 (Maybe Registration)
claim ref fd k = casupdate1 ref $ \s =>
  let (rest, found) = takeEntry k (fromMaybe [] (SortedMap.lookup fd s.entries))
   in ({entries := putBucket fd rest s.entries} s, found)

||| Close an owned descriptor before releasing its reservation.
|||
finish : Ref World Registry -> Registration -> IO1 ()
finish ref r t =
  if r.ownsFD then
    let _ # t := toF1 (close' r.descriptor) t
     in casmod1 ref (\s => {entries := putBucket r.descriptor (filter (\e => e.key /= r.key) (fromMaybe [] (SortedMap.lookup r.descriptor s.entries))) s.entries} s) t
  else () # t

||| Cancel without delivering a callback, including any transferred ownership.
|||
cancelEntry : Ref World Registry -> Fd -> Nat -> IO1 ()
cancelEntry ref fd k t =
  case claim ref fd k t of
    Nothing # t => () # t
    Just r # t => finish ref r t

||| Deliver outside the CAS loop, then retire any owned descriptor.
|||
deliver : Ref World Registry -> Fd -> Nat -> Either Errno PollEvent -> IO1 ()
deliver ref fd k result t =
  case claim ref fd k t of
    Nothing # t => () # t
    Just r # t =>
      let _ # t := r.notify result t
       in finish ref r t

||| Register one waiter and return its identity-specific cancellation hook.
||| Ownership transfers only if registration succeeds.
|||
pollFileImpl : Ref World Registry -> Fd -> PollEvent -> Bool
            -> (Either Errno PollEvent -> IO1 ()) -> IO1 (IO1 ())
pollFileImpl ref fd ev owns cb t =
  case register ref fd ev owns cb t of
    Right k # t => cancelEntry ref fd k # t
    Left err # t =>
      let _ # t := cb (Left err) t
       in unit1 # t

||| Combine interest masks so the native poll sees each descriptor once.
|||
pollPairs : List (Fd, List Registration) -> List PollPair
pollPairs [] = []
pollPairs ((fd, []) :: rs) = pollPairs rs
pollPairs ((fd, r :: more) :: rs) =
  PP fd (foldl (<+>) r.interest (map interest more)) :: pollPairs rs

||| Match any requested readiness bit or a terminal descriptor condition.
|||
matches : Bits32 -> PollEvent -> PollEvent -> Bool
matches invalid ev wanted =
  (ev.event .&. (wanted.event .|. (event POLLERR) .|. (event POLLHUP) .|. invalid)) /= 0

||| Notify only matching waiters in the original snapshot.
|||
dispatch : Ref World Registry -> Bits32 -> SortedMap Fd PollEvent
        -> List Registration -> IO1 ()
dispatch ref invalid ready [] t = () # t
dispatch ref invalid ready (r :: rs) t =
  case SortedMap.lookup r.descriptor ready of
    Just ev =>
      if matches invalid ev r.interest then
        let _ # t := deliver ref r.descriptor r.key (Right ev) t
         in dispatch ref invalid ready rs t
      else dispatch ref invalid ready rs t
    Nothing => dispatch ref invalid ready rs t

||| Propagate a non-interrupt poll failure to pending snapshot waiters.
|||
dispatchError : Ref World Registry -> Errno -> List Registration -> IO1 ()
dispatchError ref err [] t = () # t
dispatchError ref err (r :: rs) t =
  let _ # t := deliver ref r.descriptor r.key (Left err) t
   in dispatchError ref err rs t

||| Round up sub-millisecond waits and clamp to POSIX's signed int timeout.
|||
timeoutMS : Clock Duration -> Int32
timeoutMS duration =
  cast (min 2147483647 (max 0 (seconds duration * 1000 +
    (nanoseconds duration + 999999) `div` 1000000)))

||| Poll an immutable snapshot and never dispatch newly registered waiters.
||| Interrupted polls are retried on the scheduler's next polling iteration.
|||
pollWaitImpl : Ref World Registry -> Bits32 -> Clock Duration -> IO1 ()
pollWaitImpl ref invalid duration t =
  let s # t := read1 ref t
      buckets = map (\(fd, rs) => (fd, filter (not . claimed) rs)) (SortedMap.toList s.entries)
      pending = concatMap snd buckets
   in if s.sealed then () # t
      else case pollList {es = [Errno]} (pollPairs buckets) (timeoutMS duration) t of
        R pairs t => dispatch ref invalid
          (SortedMap.fromListWith (<+>) (map (\p => (p.fd, p.events)) pairs)) pending t
        E (Here err) t =>
          if err == EINTR then () # t else dispatchError ref err pending t

||| Close the remaining owned entries without scheduling callbacks at shutdown.
|||
closePending : List Registration -> IO1 ()
closePending [] t = () # t
closePending (r :: rs) t =
  let _ # t := when1 r.ownsFD (toF1 (close' r.descriptor)) t
   in closePending rs t

||| Retain only claimed owning reservations during shutdown.
|||
retainClaimed : List (Fd, List Registration) -> SortedMap Fd (List Registration)
retainClaimed [] = empty
retainClaimed ((fd, rs) :: rest) =
  putBucket fd (Prelude.List.filter claimed rs) (retainClaimed rest)

||| Partition an immutable registry before closing its unclaimed descriptors.
|||
sealRegistry : Registry -> (Registry, List Registration)
sealRegistry s =
  let buckets = SortedMap.toList s.entries
      owners = retainClaimed buckets
      pending : List Registration = concatMap snd buckets
   in (MkRegistry True s.nextKey owners, Prelude.List.filter (not . claimed) pending)

||| Seal once and retire unclaimed entries, leaving claimed owners to finish.
|||
releaseImpl : Ref World Registry -> IO1 ()
releaseImpl ref t =
  let pending # t := casupdate1 ref sealRegistry t
   in closePending pending t

||| Create a fresh portable poller compatible with the upstream async event loop.
||| Callbacks are one-shot and cancellation cannot remove a different waiter.
||| Borrowed descriptors remain the caller's responsibility until all waits join.
|||
export
transportPoller : IO1 Poller
transportPoller t =
  let ref # t := ref1 (MkRegistry False 0 empty) t
      invalid # t := toF1 prim__pollInvalid t
   in MkPoller (pollWaitImpl ref invalid (makeDuration 0 0))
        (pollWaitImpl ref invalid) (releaseImpl ref) (pollFileImpl ref) # t

||| Run the standard POSIX async scheduler with the transport-local poller.
||| Honor IDRIS2_ASYNC_THREADS and cancel the program on SIGINT.
|||
export
transportApp : {default [SIGINT] sigs : List Signal}
            -> Has SIGINT sigs => Async Poll [] () -> IO ()
transportApp {sigs} prog = do
  n <- asyncThreads
  app n sigs transportPoller
    (race_ [prog, dropErrs {es = [Errno]} $ onSignal SIGINT (pure ())])
