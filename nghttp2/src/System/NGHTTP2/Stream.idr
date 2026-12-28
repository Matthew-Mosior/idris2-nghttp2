module System.NGHTTP2.Stream

%default total

||| Local role of an HTTP/2 session.
|||
public export
data Role = Client | Server

||| A positive wire stream ID. Zero is reserved for connection events.
|||
public export
record StreamId where
  constructor MkStreamId
  streamId : Int32

||| Choose whether initial headers also close the outbound body.
|||
public export
data BodyMode = NoBody | StreamingBody

||| Determine how a staged DATA chunk ends the outbound body.
|||
public export
data DataEnd = MoreData | EndStream | BeforeTrailers

||| Native outbound producer state, independent of transport delivery.
||| Buffered and AwaitingTrailers denote temporary backpressure.
|||
public export
data OutboundState
  = BodyWritable
  | BodyBuffered
  | BodyEnding
  | BodyAwaitingTrailers
  | BodyTrailersWritable
  | BodyEnded

||| The HTTP/2 wire error codes, with unknown values preserved.
|||
public export
data StreamError
  = NoError | ProtocolError | InternalError | FlowControlError
  | SettingsTimeout | StreamClosed | FrameSizeError | RefusedStream
  | Cancel | CompressionError | ConnectError | EnhanceYourCalm
  | InadequateSecurity | HTTP11Required | UnknownError Bits32

||| Encode a stream or connection error for transmission.
|||
public export
errorCode : StreamError -> Bits32
errorCode NoError = 0
errorCode ProtocolError = 1
errorCode InternalError = 2
errorCode FlowControlError = 3
errorCode SettingsTimeout = 4
errorCode StreamClosed = 5
errorCode FrameSizeError = 6
errorCode RefusedStream = 7
errorCode Cancel = 8
errorCode CompressionError = 9
errorCode ConnectError = 10
errorCode EnhanceYourCalm = 11
errorCode InadequateSecurity = 12
errorCode HTTP11Required = 13
errorCode (UnknownError n) = n

||| Decode a received HTTP/2 wire error code.
|||
public export
streamError : Bits32 -> StreamError
streamError 0 = NoError
streamError 1 = ProtocolError
streamError 2 = InternalError
streamError 3 = FlowControlError
streamError 4 = SettingsTimeout
streamError 5 = StreamClosed
streamError 6 = FrameSizeError
streamError 7 = RefusedStream
streamError 8 = Cancel
streamError 9 = CompressionError
streamError 10 = ConnectError
streamError 11 = EnhanceYourCalm
streamError 12 = InadequateSecurity
streamError 13 = HTTP11Required
streamError n = UnknownError n
