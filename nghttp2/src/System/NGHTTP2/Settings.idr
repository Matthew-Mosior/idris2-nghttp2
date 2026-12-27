module System.NGHTTP2.Settings

%default total

||| HTTP/2 SETTINGS identifiers. Server push is disabled by the shim.
|||
public export
data Setting
  = HeaderTableSize | EnablePush | MaxConcurrentStreams
  | InitialWindowSize | MaxFrameSize | MaxHeaderListSize
  | EnableConnectProtocol | NoRFC7540Priorities | UnknownSetting Bits16

||| Encode a SETTINGS identifier for submission.
|||
public export
settingCode : Setting -> Int32
settingCode HeaderTableSize = 1
settingCode EnablePush = 2
settingCode MaxConcurrentStreams = 3
settingCode InitialWindowSize = 4
settingCode MaxFrameSize = 5
settingCode MaxHeaderListSize = 6
settingCode EnableConnectProtocol = 8
settingCode NoRFC7540Priorities = 9
settingCode (UnknownSetting n) = cast n
