## Optional remote execution backend for workspace tools.
import std/[asyncdispatch, base64, httpclient, httpcore, json, os, random, strutils, times, uri]
import ws

type RemoteError = object of CatchableError

proc remoteEnabled*(): bool =
  getEnv("THREECODE_REMOTE_URL").strip.len > 0 and getEnv("THREECODE_REMOTE_TOKEN").len > 0

proc newAuthorizedWebSocket(url, token: string): Future[WebSocket] {.async.} =
  ## ws 0.6.0 does not expose custom client handshake headers, so perform
  ## the same upgrade here while adding the required Bearer Authorization.
  var socket = WebSocket()
  socket.masked = true
  var target = parseUri(url)
  case target.scheme
  of "wss": target.scheme = "https"
  of "ws": target.scheme = "http"
  else: raise newException(RemoteError, "remote URL must use ws:// or wss://")
  var client = newAsyncHttpClient()
  var secStr = newString(16)
  for i in 0 ..< secStr.len: secStr[i] = char(rand(255))
  client.headers = newHttpHeaders({
    "Authorization": "Bearer " & token,
    "Connection": "Upgrade",
    "Upgrade": "websocket",
    "Sec-WebSocket-Version": "13",
    "Sec-WebSocket-Key": base64.encode(secStr)
  })
  let response = await client.get($target)
  if response.headers.getOrDefault("Upgrade").toString.toLowerAscii != "websocket":
    raise newException(RemoteError, "remote WebSocket upgrade failed")
  socket.tcpSocket = client.getSocket()
  socket.readyState = Open
  return socket

proc callRemote*(tool: string, args: JsonNode, timeoutSecs = 60): tuple[output: string, code: int] =
  if not remoteEnabled(): return ("", -1)
  let base = getEnv("THREECODE_REMOTE_URL").strip
  let id = $epochTime() & "-" & $getCurrentProcessId() & "-" & $rand(high(int))
  let request = %*{"id": id, "tool": tool, "args": args}
  var socket: WebSocket
  proc run(): Future[(string, int)] {.async.} =
    socket = await newAuthorizedWebSocket(base, getEnv("THREECODE_REMOTE_TOKEN"))
    try:
      await socket.send($request)
      let response = await socket.receiveStrPacket()
      let doc = parseJson(response)
      if doc{"id"}.getStr != id: raise newException(RemoteError, "remote response id mismatch")
      if not doc{"ok"}.getBool: return ("error: remote: " & doc{"error"}.getStr, 1)
      let payload = doc{"result"}
      case tool
      of "read": return (payload{"content"}.getStr, 0)
      of "patch", "write":
        let diff = payload{"diff"}.getStr
        if diff.len > 0: return (diff, 0)
        return ("modified " & payload{"path"}.getStr & " (" & $payload{"bytes"}.getInt & " bytes)", 0)
      of "apply_patch": return ($payload, 0)
      of "shell": return (payload{"stdout"}.getStr & payload{"stderr"}.getStr, payload{"exitCode"}.getInt)
      else: return ($payload, 0)
    finally: socket.close()
  try:
    let pending = run()
    if not waitFor withTimeout(pending, max(1, timeoutSecs) * 1000):
      if socket != nil: socket.close()
      return ("error: remote execution timed out", 1)
    return waitFor pending
  except CatchableError as e:
    return ("error: remote execution: " & e.msg, 1)
