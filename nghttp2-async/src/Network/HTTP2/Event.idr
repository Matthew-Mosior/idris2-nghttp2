module Network.HTTP2.Event

import public System.NGHTTP2.Frame
import public System.NGHTTP2.Stream
import Data.Linear.Ref1
import Data.ByteString as BS
import Network.HTTP2.Error

%default total

||| An independently owned event, normally backed by immutable ByteStrings.
||| The legacy constructor is retained for applications synthesizing events.
||| DATA credit is not returned by copying an event.
|||
public export
data OwnedEvent
  = MkOwnedEvent Event (List Bits8) (List Bits8)
  | MkOwnedBytesEvent Event ByteString ByteString

namespace OwnedEvent
  ||| Inspect the native event metadata.
  |||
  export
  metadata : OwnedEvent -> Event
  metadata (MkOwnedEvent ev _ _) = ev
  metadata (MkOwnedBytesEvent ev _ _) = ev

  ||| Inspect the native event metadata using projection syntax.
  |||
  export
  (.metadata) : OwnedEvent -> Event
  (.metadata) = metadata

  ||| Access the first payload without copying for native events.
  |||
  export
  firstBytes : OwnedEvent -> ByteString
  firstBytes (MkOwnedEvent _ bytes _) = BS.pack bytes
  firstBytes (MkOwnedBytesEvent _ bytes _) = bytes

  ||| Access the second payload without copying for native events.
  |||
  export
  secondBytes : OwnedEvent -> ByteString
  secondBytes (MkOwnedEvent _ _ bytes) = BS.pack bytes
  secondBytes (MkOwnedBytesEvent _ _ bytes) = bytes

  ||| Access the first payload as immutable bytes.
  |||
  export
  (.firstBytes) : OwnedEvent -> ByteString
  (.firstBytes) = firstBytes

  ||| Access the second payload as immutable bytes.
  |||
  export
  (.secondBytes) : OwnedEvent -> ByteString
  (.secondBytes) = secondBytes

  ||| Compatibility accessor, allocating a list for ByteString events.
  |||
  export
  first : OwnedEvent -> List Bits8
  first (MkOwnedEvent _ bytes _) = bytes
  first (MkOwnedBytesEvent _ bytes _) = BS.unpack bytes

  ||| Compatibility accessor, allocating a list for ByteString events.
  |||
  export
  second : OwnedEvent -> List Bits8
  second (MkOwnedEvent _ _ bytes) = bytes
  second (MkOwnedBytesEvent _ _ bytes) = BS.unpack bytes

  ||| Access the first payload using the legacy list projection.
  |||
  export
  (.first) : OwnedEvent -> List Bits8
  (.first) = first

  ||| Access the second payload using the legacy list projection.
  |||
  export
  (.second) : OwnedEvent -> List Bits8
  (.second) = second

  ||| Count the first slice without converting representations.
  |||
  export
  firstSize : OwnedEvent -> Nat
  firstSize (MkOwnedEvent _ bytes _) = Prelude.List.length bytes
  firstSize (MkOwnedBytesEvent _ bytes _) = BS.length bytes

  ||| Count the second slice without converting representations.
  |||
  export
  secondSize : OwnedEvent -> Nat
  secondSize (MkOwnedEvent _ _ bytes) = Prelude.List.length bytes
  secondSize (MkOwnedBytesEvent _ _ bytes) = BS.length bytes

||| A short, synchronous, nonblocking event sink.
||| It runs on the native owner after the queue head has been copied.
||| Never wait for the driver, perform blocking I/O or retain native arrays.
||| Return a typed error to terminate the connection if dispatch fails.
|||
public export
0 EventSink : Type
EventSink = OwnedEvent -> F1 World (Either HTTP2Error ())

||| Commands returned by a synchronous event sink for immediate owner execution.
||| The actions never enter the application's bounded command mailbox.
|||
public export
data OwnerAction
  = ReturnConnectionCredit Bits64
  | ResetOwnerStream StreamId StreamError

||| A sink that can return bounded native actions after routing an event.
|||
public export
0 ActionSink : Type
ActionSink = OwnedEvent -> F1 World (Either HTTP2Error (List OwnerAction))
