module Network.HTTP2.Event

import public System.NGHTTP2.Frame
import Data.Linear.Ref1
import Network.HTTP2.Error

%default total

||| A native event whose two byte slices are independent of native storage.
||| The byte lists are an initial immutable representation.
||| DATA credit is not returned by copying an event.
|||
public export
record OwnedEvent where
  constructor MkOwnedEvent
  metadata : Event
  first : List Bits8
  second : List Bits8

||| A short, synchronous, nonblocking event sink.
||| It runs on the native owner after the queue head has been copied.
||| Never wait for the driver, perform blocking I/O or retain native arrays.
||| Return a typed error to terminate the connection if dispatch fails.
|||
public export
0 EventSink : Type
EventSink = OwnedEvent -> F1 World (Either HTTP2Error ())
