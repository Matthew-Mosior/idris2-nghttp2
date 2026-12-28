module System.NGHTTP2.Frame

%default total

||| Frame types known to the HTTP/2 protocol.
|||
public export
data FrameType
  = DataFrame | HeadersFrame | PriorityFrame | ResetFrame | SettingsFrame
  | PushPromiseFrame | PingFrame | GoAwayFrame | WindowUpdateFrame
  | ContinuationFrame | UnknownFrame Bits32

||| Decode a frame type while preserving extension codes.
|||
public export
frameType : Bits32 -> FrameType
frameType 0 = DataFrame
frameType 1 = HeadersFrame
frameType 2 = PriorityFrame
frameType 3 = ResetFrame
frameType 4 = SettingsFrame
frameType 5 = PushPromiseFrame
frameType 6 = PingFrame
frameType 7 = GoAwayFrame
frameType 8 = WindowUpdateFrame
frameType 9 = ContinuationFrame
frameType n = UnknownFrame n

||| Events copied from the native callbacks.
|||
public export
data EventKind
  = BeginHeaders | HeaderField | DataChunk | FrameReceived | StreamEnded
  | SettingReceived | FrameNotSent | GoAwaySent | UnknownEvent Int32

||| Decode the shim event discriminant.
|||
public export
eventKind : Int32 -> EventKind
eventKind 1 = BeginHeaders
eventKind 2 = HeaderField
eventKind 3 = DataChunk
eventKind 4 = FrameReceived
eventKind 5 = StreamEnded
eventKind 6 = SettingReceived
eventKind 7 = FrameNotSent
eventKind 8 = GoAwaySent
eventKind n = UnknownEvent n

||| Select either byte slice of the current event.
||| Header names use FirstPart and values use SecondPart.
||| DATA, PING and GOAWAY debug data use FirstPart.
|||
public export
data EventPart = FirstPart | SecondPart

||| A snapshot of the current queue head, excluding its owned bytes.
||| code is the wire error, header category or setting identifier.
||| auxiliary is the setting value, GOAWAY last stream or window increment.
||| For FrameNotSent, auxiliary is the magnitude of the native error.
|||
public export
record Event where
  constructor MkEvent
  kind : EventKind
  stream : Int32
  frame : FrameType
  flags : Bits32
  code : Bits32
  auxiliary : Bits32
  firstLength : Bits32
  secondLength : Bits32
