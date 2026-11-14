import std/[asyncdispatch, asyncnet, net, unittest]

import ../nmqtt_ng

const TestTimeoutMs = 4000

type
  TestBroker = ref object
    listener: AsyncSocket
    port: Port
    running: bool
    sentOversizedPacket: bool

proc recvExact(socket: AsyncSocket, length: int): Future[string] {.async.} =
  result = newStringOfCap(length)
  while result.len < length:
    let chunk = await socket.recv(length - result.len)
    if chunk.len == 0:
      raise newException(IOError, "unexpected EOF")
    result.add(chunk)

proc recvRemainingLength(socket: AsyncSocket): Future[int] {.async.} =
  var multiplier = 1
  for _ in 0 ..< 4:
    let value = (await socket.recvExact(1))[0].uint8
    result += (value and 0x7f).int * multiplier
    if (value and 0x80) == 0:
      return
    multiplier *= 128
  raise newException(IOError, "invalid remaining length")

proc handleClient(broker: TestBroker, client: AsyncSocket) {.async.} =
  try:
    discard await client.recvExact(1)
    let len = await client.recvRemainingLength()
    discard await client.recvExact(len)
    await client.send("\x20\x02\x00\x00")
    await sleepAsync(100)
    # PUBLISH fixed header with a Remaining Length of 16384 bytes, but no
    # packet body. The client must reject it before allocating this payload.
    await client.send("\x30\x80\x80\x01")
    broker.sentOversizedPacket = true
    await sleepAsync(200)
  except CatchableError:
    discard
  finally:
    if not client.isClosed():
      client.close()

proc runBroker(broker: TestBroker) {.async.} =
  while broker.running:
    try:
      let client = await broker.listener.accept()
      asyncCheck broker.handleClient(client)
    except CatchableError:
      if not broker.running:
        break

proc newTestBroker(): TestBroker =
  let listener = newAsyncSocket(buffered = false)
  listener.setSockOpt(OptReuseAddr, true)
  listener.bindAddr(Port(0), "127.0.0.1")
  listener.listen()
  result = TestBroker(listener: listener, port: listener.getLocalAddr()[1],
      running: true)
  asyncCheck result.runBroker()

proc stop(broker: TestBroker) =
  broker.running = false
  if not broker.listener.isClosed():
    broker.listener.close()

proc waitUntil(predicate: proc(): bool): Future[bool] {.async.} =
  var elapsed = 0
  while elapsed < TestTimeoutMs:
    if predicate():
      return true
    await sleepAsync(20)
    elapsed += 20
  result = predicate()

suite "Inbound packet size limit":
  test "rejects oversized packets at fixed-header decoding":
    proc run() {.async.} =
      let broker = newTestBroker()
      defer:
        broker.stop()
      let ctx = newMqttCtx("nmqttMaxPacketRegression")
      check not ctx.setMaxPacketSize(1)
      check not ctx.setMaxPacketSize(268435456)
      check ctx.setMaxPacketSize(2048)
      ctx.setHost("127.0.0.1", broker.port.int)
      await ctx.connect()
      check await waitUntil(proc(): bool = ctx.isConnected())
      check await waitUntil(proc(): bool = broker.sentOversizedPacket)
      check await waitUntil(proc(): bool = not ctx.isConnected())
      await ctx.disconnect()

    waitFor run()
