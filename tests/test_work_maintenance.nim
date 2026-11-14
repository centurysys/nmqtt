import std/[asyncdispatch, asyncnet, net, options, unittest]

import ../nmqtt_ng

const TestTimeoutMs = 4000

type
  TestBroker = ref object
    listener: AsyncSocket
    port: Port
    running: bool
    receivedPublish: bool

proc recvExact(socket: AsyncSocket, size: int): Future[string] {.async.} =
  result = newStringOfCap(size)
  while result.len < size:
    let chunk = await socket.recv(size - result.len)
    if chunk.len == 0:
      raise newException(IOError, "unexpected EOF")
    result.add(chunk)

proc recvPacket(socket: AsyncSocket): Future[(uint8, string)] {.async.} =
  let header = (await socket.recvExact(1))[0].uint8
  var size = 0
  var multiplier = 1
  for _ in 0 ..< 4:
    let b = (await socket.recvExact(1))[0].uint8
    size += (b and 0x7f).int * multiplier
    if (b and 0x80) == 0:
      let body = await socket.recvExact(size)
      return (header, body)
    multiplier *= 128
  raise newException(IOError, "invalid remaining length")

proc handleClient(broker: TestBroker, client: AsyncSocket) {.async.} =
  try:
    let (header, _) = await client.recvPacket()
    if (header shr 4) != 1:
      raise newException(IOError, "expected CONNECT")
    await client.send("\x20\x02\x00\x00")

    while true:
      let (packetHeader, _) = await client.recvPacket()
      case packetHeader shr 4
      of 3:
        broker.receivedPublish = true
        # Deliberately never send PUBACK: expiry must be polled during idle.
      of 12:
        await client.send("\xD0\x00")
      of 14:
        break
      else:
        discard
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

suite "Idle work maintenance":
  test "expires unacknowledged QoS1 publish without external work triggers":
    proc run() {.async.} =
      let broker = newTestBroker()
      defer:
        broker.stop()
      let ctx = newMqttCtx("nmqttIdleMaintenance")
      ctx.setHost("127.0.0.1", broker.port.int)
      var expired: seq[uint16]

      proc onExpired(msgId: uint16) =
        expired.add(msgId)

      check ctx.registerPublishExpiryCallback(onExpired)
      await ctx.connect()
      check await waitUntil(proc(): bool = ctx.isConnected())

      let queued = await ctx.publishId("command/test", "payload", qos = 1,
          maxAgeMs = 100)
      check queued.isSome
      check await waitUntil(proc(): bool = broker.receivedPublish)
      check await waitUntil(proc(): bool = expired.len == 1)
      if queued.isSome:
        check expired == @[queued.get()]
      check ctx.msgQueue() == 0
      await ctx.disconnect()

    waitFor run()
