## Native Nim MQTT client library and binaries
##
## zevv (https://github.com/zevv) & ThomasTJdev (https://github.com/ThomasTJdev)

import std/[
  strutils,
  asyncnet,
  net,
  asyncdispatch,
  monotimes,
  options,
  strformat,
  times,
  tables,
]

when defined(ssl):
  import std/openssl

when defined(broker):
  import
    std/sequtils,
    std/random,
    cligen,
    nmqtt/utils/passwords,
    nmqtt/utils/version
  from parsecfg import loadConfig, getSectionValue
  from os import fileExists

import ./nmqttngpkgs/reconnect_policy
import ./nmqttngpkgs/syslog
import ./nmqttngpkgs/work_queue

export WorkCallback, PktType, PublishMetadata

const
  DefaultConnAckTimeoutMs = 10000
  DefaultMaxPacketSize = 1024 * 1024
  MqttMaxRemainingLength = 268435455
  PingResponseGraceMs = 250
  WorkMaintenanceIntervalMs = 1000

type
  MqttCtx* = ref object
    host: string
    port: Port
    sslOn: bool
    sslCert: string
    sslKey: string
    sslCaFile: string
    verbosity: int
    logging: bool
    beenConnected: bool
    username: string
    password: string
    state: State
    clientId: string
    s: AsyncSocket
    ssl: SslContext
    msgIdSeq: MsgId
    workQueue: WorkQueue
    pingWorkerId: int
    lifecycleGeneration: int
    pingOutstanding: bool
    connAckTimeoutMs: int
    maxPacketSize: int
    reconnectPolicy: ReconnectPolicy
    sessionOperational: bool
    reconnectDelayStartedAt: MonoTime
    reconnectDelayMs: int
    pubCallbacks: Table[string, PubCallback]
    pendingPubAcks: seq[MsgId]
    workCallback: Option[WorkCallback]
    subAckCallback: Option[SubAckCallback]
    expiryCallback: Option[PublishExpiryCallback]
    stateCallback: Option[StateCallback]
    pState: PublishState
    pConnected: bool
    qWatermarks: Watermarks
    inWork: bool
    isPending: bool
    keepAlive: uint16
    willFlag: bool
    willQoS: uint8
    willRetain: bool
    willTopic: string
    willMsg: string
    #when defined(broker):
    proto: string
    version: uint8
    connFlags: string
    retained: seq[string]
    subscribed: Table[string, uint8] # Topic, Qos
    lastAction: float # Check keepAlive
    lastSendAt: MonoTime
  #when defined(broker):
  ConnAckFlag {.used.} = enum
    ConnAcc               = 0x00
    ConnRefProtocol       = 0x01
    ConnRefRejected       = 0x02
    ConnRefUnavailable    = 0x03
    ConnRefBadUserPwd     = 0x04
    ConnRefNotAuthorized  = 0x05
  State = enum
    Disabled
    Disconnected
    Connecting
    Connected
    Disconnecting
    Error
  ConnectFlag = enum
    WillQoS0     = 0x00
    CleanSession = 0x02
    WillFlag     = 0x04
    WillQoS1     = 0x08
    WillQoS2     = 0x10
    WillRetain   = 0x20
    PasswordFlag = 0x40
    UserNameFlag = 0x80
  PktObj = object
    typ: PktType
    flags: uint8
    data: seq[uint8]
  Pkt = ref PktObj
  Watermarks = object
    h: int
    l: int
  PublishState* = enum
    psBlocked
    psReady
  StateCallback* = object
    cb*: proc(connected: bool, pState: PublishState)
  SubAckCallback* = object
    ## Granted QoS is 0..2 on success and -1 on rejection.
    cb*: proc(topic: string, grantedQos: int)
  PublishExpiryCallback* = object
    ## Local expiry only; a previously transmitted message may have arrived.
    cb*: proc(msgId: uint16)

when defined(broker):
  type
    MqttSub* = ref object ## Managing the subscribers
      subscribers: Table[string, seq[MqttCtx]]

    MqttBroker* = ref object
      host: string
      port: Port
      sslOn: bool
      sslCert: string
      sslKey: string
      verbosity: int
      connections: Table[string, MqttCtx]
      retained: Table[string, RetainedMsg] # Topic, RetaindMsg
      subscribers: Table[string, seq[MqttCtx]]
      version: uint8
      clientIdMaxLen: int
      clientKickOld: bool
      emptyClientId: bool
      spacesInClientId: bool
      passClientId: bool
      maxConnections: int
      passwords: Table[string, string]

    RetainedMsg = object
      msg: string
      qos: uint8
      time: float
      clientid: string

when defined(broker):
  var
    mqttbroker = MqttBroker()
    r = initRand(toInt(epochTime()))


# ==============================================================================
# Packet helpers
# ==============================================================================

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc put(pkt: Pkt, v: uint16) {.inline.} =
  pkt.data.add((v.int /%  256).uint8)
  pkt.data.add((v.int mod 256).uint8)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc put(pkt: Pkt, v: uint8) {.inline.} =
  pkt.data.add v

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc put(pkt: Pkt, data: string, withLen: bool) {.inline.} =
  if withLen:
    pkt.put(data.len.uint16)
  for c in data:
    pkt.put(c.uint8)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc getu8(pkt: Pkt, offset: int): (uint8, int) {.inline.} =
  let val = pkt.data[offset]
  result = (val, offset + 1)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc getu16(pkt: Pkt, offset: int): (uint16, int) {.inline.} =
  let val = (pkt.data[offset].int * 256 + pkt.data[offset + 1].int).uint16
  result = (val, offset + 2)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc getstring(pkt: Pkt, offset: int, withLen: bool): (string, int) {.inline.} =
  var val: string
  if withLen:
    var (len, offset2) = pkt.getu16(offset)
    val = newStringOfCap(len)
    for i in 0 ..< len.int:
      val.add(pkt.data[offset + i + 2].char)
    result = (val, offset2 + len.int)
  else:
    val = newStringOfCap(pkt.data.len)
    for i in offset ..< pkt.data.len:
      val.add(pkt.data[i].char)
    result = (val, pkt.data.len)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(broker):
  proc getstring(pkt: Pkt, offset: int, len: int): (string, int) =
    var val: string = newStringOfCap(len + offset)
    for i in offset ..< (len + offset):
      val.add(pkt.data[i].char)
    result = (val, len+offset)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(broker):
  proc getbin(pkt: Pkt, b: int): (string, int) =
    result = (toBin(parseBiggestInt($pkt.data[b]), 8), b + 1)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc `$`(pkt: Pkt): string =
  result.add($pkt.typ & "(" & $pkt.flags.toHex & "): ")
  for b in pkt.data:
    result.add(b.toHex)
    result.add(" ")

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc newPkt(typ: PktType = NOTYPE, flags: uint8 = 0): Pkt =
  new result
  result.typ = typ
  result.flags = flags

# ==============================================================================
# Debug
# ==============================================================================
proc dmp(ctx: MqttCtx, s: string) =
  when not defined(broker):
    if defined(dev) or ctx.verbosity >= 2:
      stderr.write "\e[1;30m" & s & "\e[0m\n"
  when defined(broker):
    if defined(dev) or mqttbroker.verbosity >= 2:
      stderr.write "\e[1;30m" & s & "\e[0m\n"
  when defined(test):
    let s = split(s, " ")
    testDmp.add(@[$(s[0] & " " & s[1]), $join(s[2..s.len-1], " ")])

proc dbg(ctx: MqttCtx, s: string) =
  stderr.write "\e[37m" & s & "\e[0m\n"

proc verbose(s: string) {.used.} =
  stderr.write "\e[37m" & s & "\e[0m\n"

when defined(broker):
  proc verbose(e: string, s: Table) =
    var output: string
    for t, c in s:
      if output != "":
        output.add(", ")
      when c is RetainedMsg:
        output.add("{" & t & "}")
      else:
        output.add("{" & t & ": " & $c.len & "}")
    stderr.write "\e[37m" & e & " >> " & output & "\e[0m\n"

  proc verbose(ctx: auto) =
    var output: string
    for t, c in fieldPairs(ctx[]):
      when c is AsyncSocket:
        let conn = if c.isClosed(): "..disconnected.." else: "..connected.."
        output.add("  " & t & ": " & conn & "\n")
      when c is Table:
        output.add("  " & t & ": " & $c.len & "\n")
      when c is MqttCtx:
        output.add("  " & t & ": " & $c.clientid & "\n")
      when c is string or c is bool or c is int or c is uint8 or c is uint16:
        output.add("  " & t & ": " & $c & "\n")

    when ctx is MqttBroker:
      stderr.write "\e[37m" & "Broker      >>\n" & output & "\e[0m\n"
    when ctx is MqttCtx:
      stderr.write "\e[37m" & "Client      >> " & ctx.clientid & "\n" & output & "\e[0m\n"

proc wrn(ctx: MqttCtx, s: string) =
  stderr.write "\e[1;31mWarning >> " & s & "\e[0m\n"

proc wrn(s: string) {.used.} =
  stderr.write "\e[1;31mWarning >> " & s & "\e[0m\n"

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc info(ctx: MqttCtx, msg: string) =
  if ctx.logging:
    syslog.info(msg)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc warning(ctx: MqttCtx, msg: string) =
  if ctx.logging:
    syslog.warning(msg)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc error(ctx: MqttCtx, msg: string) =
  syslog.error(msg)

# ==============================================================================
# Subscribers
# ==============================================================================

when defined(broker):
  proc addSubscriber*(ctx: MqttCtx, topic: string) {.async.} =
    ## Adds a subscriber to MqttBroker
    try:
      if mqttbroker.subscribers.hasKey(topic):
        mqttbroker.subscribers[topic].insert(ctx)
      else:
        mqttbroker.subscribers[topic] = @[ctx]
    except:
      wrn("Crash when adding a new subcriber")

when defined(broker):
  proc removeSubscriber*(ctx: MqttCtx, topic: string) {.async.} =
    ## Removes a subscriber from specific topic
    try:
      if mqttbroker.subscribers.hasKey(topic):
        mqttbroker.subscribers[topic] = filter(mqttbroker.subscribers[topic], proc(x: MqttCtx): bool = x != ctx)
    except:
      wrn("Crash when removing subscriber with specific topic")

when defined(broker):
  proc removeSubscriber*(ctx: MqttCtx) {.async.} =
    ## Removes a subscriber without knowing the topics
    var delTop: seq[string]
    for t, c in mqttbroker.subscribers:
      if ctx in c:
        mqttbroker.subscribers[t] = filter(c, proc(x: MqttCtx): bool = x != ctx)

        if mqttbroker.subscribers[t].len() == 0:
          delTop.add(t)

    for t in delTop:
      mqttbroker.subscribers.del(t)

when defined(broker):
  proc qosAlign(qP, qS: uint8): uint8 =
    ## Aligns the QOS for publisher and subscriber.
    if qP == qS:
      result = qP
    elif qP > qS:
      result = qS
    else:
      result = qP

when defined(broker):
  proc keepAliveMonitor(ctx: MqttCtx) {.async.}

# ==============================================================================
# MQTT context
# ==============================================================================

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc updatePublishState(ctx: MqttCtx) =
  var nextState = ctx.pState
  let queued = ctx.workQueue.len()
  let connected = (ctx.state == Connected)
  case ctx.pState
  of psBlocked:
    if ctx.state != Disabled and queued < ctx.qWatermarks.l:
      nextState = psReady
  of psReady:
    if ctx.state == Disabled or queued >= ctx.qWatermarks.h:
      nextState = psBlocked
  if nextState != ctx.pState or connected != ctx.pConnected:
    ctx.pState = nextState
    ctx.pConnected = connected
    let cbOpt = ctx.stateCallback
    if cbOpt.isSome:
      let cb = cbOpt.get().cb
      cb(connected, nextState)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc nextMsgId(ctx: MqttCtx): MsgId =
  let next = ctx.workQueue.nextAvailableMsgId(ctx.msgIdSeq)
  if next.isNone:
    raise newException(ValueError, "no MQTT packet identifiers available")

  ctx.msgIdSeq = next.get()
  result = ctx.msgIdSeq

proc sendDisconnect(ctx: MqttCtx): Future[bool] {.async.}

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(ssl):
  proc sslGet0Param(ssl: SslPtr): pointer {.
    cdecl,
    dynlib: DLLSSLName,
    importc: "SSL_get0_param",
  .}

  proc x509VerifyParamSet1Host(
      param: pointer,
      hostname: cstring,
      hostnameLen: csize_t
  ): cint {.
    cdecl,
    dynlib: DLLUtilName,
    importc: "X509_VERIFY_PARAM_set1_host",
  .}

  proc x509VerifyParamSet1IpAsc(
      param: pointer,
      ipAddress: cstring
  ): cint {.
    cdecl,
    dynlib: DLLUtilName,
    importc: "X509_VERIFY_PARAM_set1_ip_asc",
  .}

  proc setSslExpectedPeer(ctx: MqttCtx) =
    let param = sslGet0Param(ctx.s.sslHandle())
    if param.isNil:
      raiseSSLError("Failed to get TLS certificate verification parameters.")

    let ok =
      if isIpAddress(ctx.host):
        x509VerifyParamSet1IpAsc(param, ctx.host.cstring)
      else:
        x509VerifyParamSet1Host(param, ctx.host.cstring, ctx.host.len.csize_t)

    if ok != 1:
      raiseSSLError("Failed to configure TLS peer hostname verification.")

  proc destroySslContext(ctx: MqttCtx) =
    if not ctx.ssl.isNil:
      ctx.ssl.destroyContext()
      ctx.ssl = nil

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc nextLifecycleGeneration(ctx: MqttCtx): int =
  ## Start a new connection lifecycle and invalidate async workers created by
  ## every previous start/connect cycle.
  ctx.lifecycleGeneration.inc()
  result = ctx.lifecycleGeneration

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc isCurrentLifecycle(ctx: MqttCtx, generation: int): bool =
  result = ctx.lifecycleGeneration == generation

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc registerReconnectFailure(ctx: MqttCtx, errorMessage: string) =
  ## Record a connection failure and schedule the next reconnect attempt.
  ##
  ## Connection setup failures are detected by runConnect(), while a rejected
  ## CONNACK is detected asynchronously by runRx(). Keeping the retry deadline
  ## in the context lets both paths share the same reconnect policy.
  let decision = ctx.reconnectPolicy.registerFailure(errorMessage)

  ctx.reconnectDelayStartedAt = getMonoTime()
  ctx.reconnectDelayMs = decision.delaySec * 1000

  if decision.shouldLog:
    let suppressed =
      if decision.suppressedFailures > 0:
        &"; {decision.suppressedFailures} reconnect failures suppressed"
      else:
        ""
    let errmsg = &"! [MQTT] reconnect failed, \"{errorMessage}\";" &
        &" retry in {decision.delaySec}s{suppressed}."
    ctx.error(errmsg)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc reconnectDelayRemainingMs(ctx: MqttCtx): int =
  ## Return the remaining reconnect delay, accounting for time already spent in
  ## the runConnect polling loop after an asynchronous failure was reported.
  if ctx.reconnectDelayMs <= 0:
    return 0

  let elapsedMs = (getMonoTime() - ctx.reconnectDelayStartedAt).inMilliseconds.int
  result = max(0, ctx.reconnectDelayMs - elapsedMs)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc clearReconnectDelay(ctx: MqttCtx) =
  ctx.reconnectDelayMs = 0

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc markSessionOperational(ctx: MqttCtx) =
  ## Reset reconnect backoff only after the MQTT session has completed a
  ## broker-confirmed exchange. A successful CONNACK alone is not enough: the
  ## broker may still close the connection immediately because of application
  ## policy or another post-CONNECT condition.
  if ctx.sessionOperational:
    return

  ctx.sessionOperational = true
  ctx.reconnectPolicy.reset()
  ctx.clearReconnectDelay()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc cleanupFailedConnection(
    ctx: MqttCtx,
    transport: AsyncSocket = nil,
) =
  ## Release transport resources after TCP/TLS/MQTT connection setup fails.
  ##
  ## A stale connection attempt may finish after a newer lifecycle has already
  ## installed another socket in ctx.s. In that case only the transport owned
  ## by the failed attempt may be closed; the newer transport and its TLS
  ## context must remain untouched.
  ##
  ## This path intentionally does not send MQTT DISCONNECT because the
  ## connection may have failed before an MQTT session was established.
  if not transport.isNil and ctx.s != transport:
    if not transport.isClosed():
      transport.close()
    return

  if not ctx.s.isNil:
    ctx.s.close()
    ctx.s = nil

  ctx.pendingPubAcks.setLen(0)

  when defined(ssl):
    ctx.destroySslContext()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc cleanupDisconnectedTransport(
    ctx: MqttCtx,
    transport: AsyncSocket = nil,
) =
  ## Release transport resources after an established connection is lost.
  ##
  ## When a receive worker supplies its captured transport, only that transport
  ## is allowed to affect the current MQTT connection. A receive worker can
  ## finish after disconnect()/start() has already moved ctx.s to a newer
  ## socket; in that case it must not close or reset the newer connection.
  ##
  ## A remote disconnect must not use the graceful close path because the
  ## transport is already unusable and sending MQTT DISCONNECT may itself
  ## fail. Moving back to Disconnected lets runConnect() establish a fresh
  ## transport.
  if not transport.isNil and ctx.s != transport:
    if not transport.isClosed():
      transport.close()
    return

  if ctx.state in {Disabled, Disconnecting}:
    return

  if not ctx.s.isNil:
    ctx.s.close()
    ctx.s = nil

  ctx.pendingPubAcks.setLen(0)

  when defined(ssl):
    ctx.destroySslContext()

  ctx.state = Disconnected
  ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc close(ctx: MqttCtx, reason: string, disable = false) {.async.} =
  if ctx.state in {Connecting, Connected}:
    ctx.state = Disconnecting
    if ctx.verbosity >= 1:
      ctx.dbg("Closing: " & reason)
    discard await ctx.sendDisconnect()
    ctx.s.close()
    ctx.state = if disable: Disabled else: Disconnected
  elif disable:
    ctx.state = Disabled
  ctx.pendingPubAcks.setLen(0)
  when defined(ssl):
    ctx.destroySslContext()
  ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc send(ctx: MqttCtx, pkt: Pkt): Future[bool] {.async.} =
  ## Send the packet
  if ctx.state notin [Connecting, Connected, Disconnecting]:
    return false
  var buf = newSeqOfCap[uint8](1 + 4 + pkt.data.len)
  buf.add((pkt.typ.int shl 4).uint8 or pkt.flags)

  var len = pkt.data.len
  while true:
    var b = len mod 128
    len = len div 128
    if len > 0:
      b = b or 128
    buf.add(b.uint8)
    if len == 0:
      break
  if pkt.data.len > 0:
    let hdrlen = buf.len
    buf.setLen(hdrlen + pkt.data.len)
    copyMem(buf[hdrlen].addr, pkt.data[0].unsafeAddr, pkt.data.len)
  ctx.dmp("tx> " & $pkt)
  await ctx.s.send(buf[0].unsafeAddr, buf.len)
  return true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc isActiveReceiveTransport(ctx: MqttCtx, transport: AsyncSocket): bool =
  ## True only while this receive worker still owns the active transport.
  ## Explicit disconnect and a later reconnect both make an older worker stale.
  result =
    not transport.isNil and
    ctx.s == transport and
    ctx.state in {Connecting, Connected}

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc recvExact(
    ctx: MqttCtx,
    transport: AsyncSocket,
    pkt: Pkt,
    len: int,
): Future[int] {.async.} =
  if len == 0:
    return 0
  pkt.data.setLen(len)
  var off = 0
  let base = cast[ptr UncheckedArray[uint8]](pkt.data[0].addr)
  while off < len:
    let r =
      try:
        await transport.recvInto(addr base[off], len - off)
      except CatchableError:
        if ctx.isActiveReceiveTransport(transport):
          let err = getCurrentExceptionMsg()
          let errmsg = &"! recvExact: caught exception, \"{err}\"."
          ctx.error(errmsg)
        raise
    if r == 0:
      # clean EOF
      return 0
    off += r
  return len

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc recv(ctx: MqttCtx, transport: AsyncSocket): Future[Pkt] {.async.} =
  ## Receive and parse a packet from the transport captured by runRx().
  if not ctx.isActiveReceiveTransport(transport):
    return
  var
    r: int
    b: uint8
  # TODO:
  # When the broker is running in SSL-mode, we need the try/except, since
  # we will encounter a silent crash in recvInto, when the client is
  # not actually using SSL.
  try:
    r = await transport.recvInto(b.addr, b.sizeof)
  except CatchableError:
    if ctx.isActiveReceiveTransport(transport):
      let err = getCurrentExceptionMsg()
      ctx.error(&"! recv: recvInto() caught exception, {err}")
    return
  if r != 1:
    when not defined(broker):
      if ctx.isActiveReceiveTransport(transport):
        ctx.warning(&"! recv: recvInto() 0 byte received (1).")
    return

  let typ = (b shr 4).PktType
  let flags = (b and 0x0f)
  var pkt = newPkt(typ, flags)

  var len: int
  var mul = 1
  var lengthComplete = false
  for i in 0 .. 3:
    var b: uint8
    try:
      r = await transport.recvInto(b.addr, b.sizeof)
    except CatchableError:
      if ctx.isActiveReceiveTransport(transport):
        let err = getCurrentExceptionMsg()
        ctx.error(&"! recv: remaining length recvInto() caught exception, {err}")
      return
    if r != 1:
      when not defined(broker):
        if ctx.isActiveReceiveTransport(transport):
          ctx.warning(&"! recv: recvInto() 0 byte received (2).")
      return
    len.inc((b and 127).int * mul)
    if (b and 0x80'u8) == 0:
      lengthComplete = true
      break
    mul *= 128
  if not lengthComplete:
    raise newException(IOError, "invalid MQTT remaining length encoding")
  if len > ctx.maxPacketSize:
    raise newException(IOError, &"MQTT packet exceeds size limit: {len} bytes")
  if len > 0:
    r = await ctx.recvExact(transport, pkt, len)
    if r != len:
      return
  ctx.dmp("rx> " & $pkt)
  return pkt

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendConnect(ctx: MqttCtx): Future[bool] =
  ctx.info("[MQTT] sendConnect")
  ctx.sessionOperational = false
  var flags: uint8
  flags = flags or CleanSession.uint8
  if ctx.willFlag:
    flags = flags or WillFlag.uint8
    if ctx.willQoS == 1:
      flags = flags or WillQoS1.uint8
    elif ctx.willQoS == 2:
      flags = flags or WillQoS2.uint8
    if ctx.willRetain:
      flags = flags or WillRetain.uint8
  if ctx.username != "":
    flags = flags or UserNameFlag.uint8
  if ctx.password != "":
    flags = flags or PasswordFlag.uint8
  var pkt = newPkt(Connect)
  pkt.put("MQTT", true)
  pkt.put(4.uint8)
  pkt.put(flags)
  pkt.put(ctx.keepAlive.uint16)
  pkt.put(ctx.clientId, true)
  if ctx.willFlag:
    pkt.put((ctx.willTopic.len).uint16)
    pkt.put(ctx.willTopic, false)
    pkt.put((ctx.willMsg.len).uint16)
    pkt.put(ctx.willMsg, false)
  if ctx.username != "":
    pkt.put(ctx.username, true)
  if ctx.password != "":
    pkt.put(ctx.password, true)
  ctx.state = Connecting
  ctx.updatePublishState()
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendDisconnect(ctx: MqttCtx): Future[bool] =
  ctx.info("[MQTT] sendDisconnect")
  let pkt = newPkt(Disconnect, 0)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendSubscribe(ctx: MqttCtx, msgId: MsgId, topic: string, qos: Qos):
    Future[bool] =
  ctx.info(&"[MQTT] sendSubscribe: msgId {msgId}")
  var pkt = newPkt(Subscribe, 0b0010)
  pkt.put(msgId.uint16)
  pkt.put(topic, true)
  pkt.put(qos.uint8)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendUnsubscribe(ctx: MqttCtx, msgId: MsgId, topic: string): Future[bool] =
  var pkt = newPkt(Unsubscribe, 0b0010)
  pkt.put(msgId.uint16)
  pkt.put(topic, true)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPublish(ctx: MqttCtx, msgId: MsgId, topic: string, message: string,
    qos: Qos, retain: bool, dup = false): Future[bool] =
  ctx.info(&"[MQTT] sendPublish: msgId {msgId}, QoS: {qos}, dup: {dup}")
  var flags = (qos shl 1).uint8
  if retain:
    flags = flags or 1
  if dup:
    flags = flags or 8
  var pkt = newPkt(Publish, flags)
  pkt.put(topic, true)
  if qos > 0:
    pkt.put(msgId.uint16)
  pkt.put(message, false)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPubAck(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  ctx.info(&"[MQTT] sendPubAck: msgId {msgId}")
  var pkt = newPkt(PubAck, 0)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPubRec(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  var pkt = newPkt(PubRec, 0b0010)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPubRel(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  var pkt = newPkt(PubRel, 0b0010)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPubComp(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  var pkt = newPkt(PubComp, 0b0010)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendPingReq(ctx: MqttCtx): Future[bool] =
  ctx.info("[MQTT] sendPingReq")
  var pkt = newPkt(Pingreq)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc sendConnAck(ctx: MqttCtx, flags: uint16): Future[bool] =
  var pkt = newPkt(ConnAck)
  pkt.put(flags.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc sendSubAck(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  var pkt = newPkt(SubAck, 0b0010)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc sendUnsubAck(ctx: MqttCtx, msgId: MsgId): Future[bool] =
  var pkt = newPkt(Unsuback, 0b0010)
  pkt.put(msgId.uint16)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc sendPingResp(ctx: MqttCtx): Future[bool] =
  var pkt = newPkt(PingResp)
  result = ctx.send(pkt)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc sendWork(ctx: MqttCtx, work: Work): Future[bool] =
  case work.typ
  of Publish:   # Publish
    result = ctx.sendPublish(work.msgId, work.topic, work.message, work.qos,
        work.retain, work.dup)
  of PubRel:    # Publish qos=2 (activated from a PubRec)
    result = ctx.sendPubRel(work.msgId)
  of PubAck:    # Subscribe qos=1 (activated from a Publish)
    result = ctx.sendPubAck(work.msgId)
  of PubRec:    # Subscribe qos=2 (1/2) (activated from a Publish)
    result = ctx.sendPubRec(work.msgId)
  of PubComp:   # Subscribe qos=2 (2/2) (activated from a PubRel)
    result = ctx.sendPubComp(work.msgId)
  of Subscribe:
    result = ctx.sendSubscribe(work.msgId, work.topic, work.qos)
  of Unsubscribe:
    result = ctx.sendUnsubscribe(work.msgId, work.topic)
  of ConnAck:
    #when defined(broker):
    result = ctx.sendConnAck(work.flags)
  of PingResp:
    #when defined(broker):
    result = ctx.sendPingResp()
  of SubAck:
    #when defined(broker):
    result = ctx.sendSubAck(work.msgId)
  of Unsuback:
    #when defined(broker):
    result = ctx.sendUnsubAck(work.msgId)
  else:
    ctx.wrn("Error sending unknown package: " & $work.typ)
  work.setLastSentAt()

# ------------------------------------------------------------------------------
# Discard locally expired publishes before sending or retransmitting them.
# ------------------------------------------------------------------------------
proc purgeExpiredPublishes*(ctx: MqttCtx): int =
  ## Discard expired PUBLISH/PUBREL queue entries. A previously sent message may
  ## have been received by the broker; expiry is not a delivery-failure proof.
  for msgId in ctx.workQueue.msgIds():
    let workOpt = ctx.workQueue.get(msgId)
    if workOpt.isNone:
      continue
    let work = workOpt.get()
    if work.wk != PubWork or not work.isExpired():
      continue
    if work.typ notin {Publish, PubRel}:
      continue
    if ctx.workQueue.remove(msgId):
      inc result
      if ctx.expiryCallback.isSome:
        let cb = ctx.expiryCallback.get().cb
        cb(msgId)
  if result > 0:
    ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc work(ctx: MqttCtx) {.async.} =
  if ctx.inWork:
    ctx.isPending = true
    return
  ctx.inWork = true
  try:
    discard ctx.purgeExpiredPublishes()
    if ctx.state == Connected:
      while ctx.pendingPubAcks.len > 0:
        let msgId = ctx.pendingPubAcks[0]
        if not await ctx.sendPubAck(msgId):
          break
        ctx.pendingPubAcks.delete(0)

      var delMsgIds: seq[MsgId]
      let allMsgIds = ctx.workQueue.msgIds()
      for msgId in allMsgIds:
        let work_opt = ctx.workQueue.get(msgId)
        if work_opt.isNone:
          continue
        let work = work_opt.get()
        #when defined(broker):
        if work.typ in [ConnAck, SubAck, UnsubAck, PingResp]:
          if await ctx.sendWork(work):
            delMsgIds.add(msgId)
            continue
        if work.wk == PubWork and work.state == WorkNew:
          if work.typ == Publish and work.qos == 0:
            if await ctx.sendWork(work):
              delMsgIds.add(msgId)
          elif work.typ == PubAck and work.qos == 1:
            if await ctx.sendWork(work):
              delMsgIds.add(msgId)
          elif work.typ == PubComp and work.qos == 2:
            if await ctx.sendWork(work):
              delMsgIds.add(msgId)
          else:
            if await ctx.sendWork(work):
              work.state = WorkSent
        elif work.wk == PubWork and work.state == WorkSent:
          let elapsed = work.elapsedInSeconds()
          if elapsed >= 30:
            # re-transmit
            work.state = WorkNew
            work.dup = true
            ctx.isPending = true
            ctx.wrn(&"work: re-transmit work: {work}")
            ctx.warning(&"! [MQTT] re-transmit work: {work}")
            discard ctx.workQueue.moveToBack(msgId, resend = true)
        #when not defined(broker):
        elif work.wk == SubWork and work.state == WorkNew:
          if work.typ == Subscribe:
            if await ctx.sendWork(work):
              work.state = WorkSent
          elif work.typ == Unsubscribe:
            if await ctx.sendWork(work):
              work.state = WorkSent
      for msgId in delMsgIds:
        discard ctx.workQueue.remove(msgId)
  finally:
    ctx.inWork = false
    if ctx.isPending:
      ctx.isPending = false
      asyncCheck ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(broker):
  proc sendWill(ctx: MqttCtx) {.async.} =
    ## Send the will
    if ctx.willTopic != "":
      for c in mqttbroker.subscribers[ctx.willTopic]:
        let msgId = c.nextMsgId()
        let qos = qosAlign(ctx.willQos, c.subscribed[ctx.willTopic])
        let work = newWork(wk = PubWork, msgId = msgId,
            topic = ctx.willTopic, qos = qos, message = ctx.willMsg, typ = Publish)
        discard c.workQueue.enqueue(work)
        await c.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(broker):
  proc publishToSubscribers(seqctx: seq[MqttCtx], pkt: Pkt, topic, message: string,
      qos: uint8, retain: bool, senderId: string) {.async.} =
    ## Publish async to clients
    for c in seqctx:
      if c.state != Connected:
        asyncCheck removeSubscriber(c, topic)
        continue
      let
        msgId = c.nextMsgId()
        qosSub = qosAlign(qos, c.subscribed[topic])
      if mqttbroker.passClientId:
        let work = newWork(wk = PubWork, msgId = msgId, topic = topic,
            qos = qosSub, retain = retain, message = senderId & ":" & message,
            typ = Publish)
        discard c.workQueue.enqueue(work)
      else:
        let work = newWork(wk = PubWork, msgId = msgId, topic = topic,
            qos = qosSub, retain = retain, message = message, typ = Publish)
        discard c.workQueue.enqueue(work)
      await c.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
when defined(broker):
  proc denyConnect(ctx: MqttCtx, connFlag: ConnAckFlag) {.async.} =
    ## Denying connections and closing socket
    discard await sendConnAck(ctx, connFlag.uint16)
    ctx.state = Disabled # [MQTT-3.2.2-5] Close the connection immediately
    ctx.s.close()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc onConnect(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when not defined(broker):
    ctx.wrn "Packet type only supported for broker: " & $pkt.typ
  else:
    var
      offset: int
      nextLen: uint16
    # Main data
    (ctx.proto, offset)     = pkt.getstring(0, true)
    (ctx.version, offset)   = pkt.getu8(offset)
    (ctx.connFlags, offset) = getbin(pkt, offset)
    (ctx.keepAlive, offset) = pkt.getu16(offset)
    (nextLen, offset)       = pkt.getu16(offset)
    (ctx.clientId, offset)  = pkt.getstring(offset, parseInt($nextLen))
    if not mqttbroker.spacesInClientId:
      ctx.clientid = ctx.clientid.replace(" ", "")
    # Will Topic
    if ctx.connFlags[5] == '1':
      (nextLen, offset)         = pkt.getu16(offset)
      (ctx.willTopic, offset)   = pkt.getstring(offset,  parseInt($nextLen))
      (nextLen, offset)         = pkt.getu16(offset)
      (ctx.willMsg, offset)     = pkt.getstring(offset,  parseInt($nextLen))
      # Will Retain
      if ctx.connFlags[2] == '1':
        ctx.willRetain = true
      # Will qos=2
      if ctx.connFlags[3] == '1':
        ctx.willQos = 2.uint8
      # Will qos=1
      elif ctx.connFlags[4] == '1':
        ctx.willQos = 1.uint8
    # Username
    if ctx.connFlags[0] == '1':
      (nextLen, offset)       = pkt.getu16(offset)
      (ctx.username, offset)  = pkt.getstring(offset,  parseInt($nextLen))
    # Password
    if ctx.connFlags[1] == '1':
      (nextLen, offset)      = pkt.getu16(offset)
      (ctx.password, offset) = pkt.getstring(offset,  parseInt($nextLen))
    # Check password and username
    if mqttbroker.passwords.len() > 0:
      let pass = mqttbroker.passwords.getOrDefault(ctx.username)
      if pass == "" or not verifyPassword(ctx.password, pass):
        await denyConnect(ctx, ConnRefBadUserPwd)
        return
    # 3.1.2.2 Protocol Level
    if ctx.proto != "MQTT":
      await denyConnect(ctx, ConnRefProtocol)
      return
    # 3.1.2.2 Protocol Level
    if ctx.version != mqttbroker.version:
      await denyConnect(ctx, ConnRefProtocol)
      return
    # Check if clientid already exist as an connection.
    # Close connection if clientID is identical to existing clientID [MQTT-3.1.4-2]
    if mqttbroker.connections.hasKey(ctx.clientid):
      if mqttbroker.clientKickOld:
        mqttbroker.connections[ctx.clientid].state = Disabled
        mqttbroker.connections[ctx.clientid].s.close()
      else:
        await denyConnect(ctx, ConnRefRejected)
        return
    # Require a clientID [MQTT-3.1.3-5], [MQTT-3.1.3-8], [MQTT-3.1.3-9]
    if ctx.clientid.strip() == "":
      # [MQTT-3.1.3-6] Assign random unique key
      if mqttbroker.emptyClientId:
        ctx.clientid = $r.next()
      else:
        await denyConnect(ctx, ConnRefRejected)
        return
    # Check the lenght of the clientID
    if ctx.clientid.len() > mqttbroker.clientIdMaxLen:
      await denyConnect(ctx, ConnRefRejected)
      return
    # Check for max simultaneous connections
    if mqttbroker.maxConnections > 0 and
        mqttbroker.connections.len() == mqttbroker.maxConnections:
      await denyConnect(ctx, ConnRefUnavailable)
      return
    mqttbroker.connections[ctx.clientid] = ctx
    ctx.state = Connected
    ctx.beenConnected = true
    asyncCheck keepAliveMonitor(ctx)
    if mqttbroker.verbosity >= 1:
      verbose("Connections >> " & ctx.clientId & " has connected")
    if mqttbroker.verbosity >= 3:
      verbose(ctx)
    discard await ctx.sendConnAck(ConnAcc.uint16)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onConnAck(ctx: MqttCtx, pkt: Pkt): Future[void] {.async.} =
  let (code, _) = pkt.getu8(1)

  if code != ConnAcc.uint8:
    ctx.registerReconnectFailure(
      &"broker rejected CONNECT with CONNACK code {code}"
    )
    ctx.cleanupDisconnectedTransport()
    return

  ctx.state = Connected
  ctx.pingOutstanding = false
  ctx.updatePublishState()
  ctx.beenConnected = true
  ctx.info("[MQTT] onConnAck: connection established")
  await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPublish(ctx: MqttCtx, pkt: Pkt) {.async.} =
  let
    qos = (pkt.flags shr 1) and 0x03
    retain = if (pkt.flags and 0x01) == 1: true else: false
                                # When subscribing and first message is a
                                # retained message, this will be `1`
                                # otherwise `0`.
                                #
                                # TODO for nmqtt_sub:
                                # Allow for passing the retained flag, so
                                # the subscriber can decide, if it wants
                                # only reteained message with --retained-only flag.
  # Reject malformed wire payloads before indexed reads (which would
  # otherwise raise an uncaught IndexDefect and terminate the process).
  if qos > 2 or pkt.data.len < 2:
    raise newException(IOError, "invalid MQTT PUBLISH header")
  let topicLen = pkt.data[0].int * 256 + pkt.data[1].int
  let msgIdLen = if qos > 0: 2 else: 0
  if topicLen == 0 or pkt.data.len < 2 + topicLen + msgIdLen:
    raise newException(IOError, "truncated MQTT PUBLISH payload")

  var
    offset: int
    msgid: MsgId
    topic, message: string
  (topic, offset) = pkt.getstring(0, true)
  if qos == 1 or qos == 2:
    (msgid, offset) = pkt.getu16(offset)
  (message, offset) = pkt.getstring(offset, false)

  when defined(broker):
    # Send message to all subscribers on "#"
    if mqttbroker.subscribers.hasKey("#"):
      await publishToSubscribers(mqttbroker.subscribers["#"], pkt, "#", message,
          qos, retain, ctx.clientid)
    # Send message to all subscribers on _the topic_
    if mqttbroker.subscribers.hasKey(topic):
      await publishToSubscribers(mqttbroker.subscribers[topic], pkt, topic,
          message, qos, retain, ctx.clientid)
    if mqttbroker.verbosity >= 1:
      verbose("Client      >> " & ctx.clientId & " has published a message")

    if retain:
      if qos == 0 and message == "":
        mqttbroker.retained.del(topic)
      else:
        # Add or overwrite existing retained messages on this topic.
        mqttbroker.retained[topic] = RetainedMsg(msg: message, qos: qos,
            time: epochTime(), clientid: ctx.clientid)
        # Check if client already has published a retained messaged on this topic. In that
        # case do not add it, since the QOS, msg and time is preserved in the MqttBroker.retained.
        if topic notin ctx.retained:
          ctx.retained.add(topic)
      if mqttbroker.verbosity >= 1:
        verbose("Retained   ", mqttbroker.retained)

  when not defined(broker):
    let metadata = PublishMetadata(
      qos: Qos(qos),
      retained: retain,
      dup: (pkt.flags and 0x08'u8) != 0,
    )
    var callbacks: seq[PubCallback]
    for top, cb in ctx.pubCallbacks:
      if top == topic or top == "#":
        callbacks.add(cb)
      if top.endsWith("/#"):
        # the multi-level wildcard can represent zero levels.
        if topic == top[0 .. ^3]:
          callbacks.add(cb)
          continue
        var topicw = top
        topicw.removeSuffix("#")
        if topic.startsWith(topicw):
          callbacks.add(cb)
      if top.contains("+"):
        var topelem = split(top, '/')
        if len(topelem) == count(topic, '/') + 1:
          var i = 0
          for e in split(topic, '/'):
            if topelem[i] != "+" and e != topelem[i]: break
            i = i+1
          if i == len(topelem):
            callbacks.add(cb)
    for cb in callbacks:
      if not cb.cbWithMetadata.isNil:
        cb.cbWithMetadata(topic, message, metadata)
      elif not cb.cb.isNil:
        cb.cb(topic, message)

  if qos == 1:
    # Packet identifiers received from the broker are in a different namespace
    # from identifiers allocated by this client. Keep PUBACK responses outside
    # the outbound work queue so the same numeric ID can be active in both
    # directions without collision. work() still serializes socket writes.
    ctx.pendingPubAcks.add(msgId)
    await ctx.work()
  elif qos == 2:
    let work = newWork(wk = PubWork, msgId = msgId, state = WorkNew, qos = 2,
        typ = PubRec)
    discard ctx.workQueue.enqueue(work)
    await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPubAck(ctx: MqttCtx, pkt: Pkt) {.async.} =
  if pkt.data.len != 2:
    raise newException(IOError, "invalid MQTT PUBACK length")
  let (msgId, _) = pkt.getu16(0)
  ctx.info(&"[MQTT] onPubAck: msgId: {msgId}")
  let workOpt = ctx.workQueue.get(msgId)
  if workOpt.isSome:
    let work = workOpt.get()
    if work.wk != PubWork or work.typ != Publish or work.qos != 1:
      ctx.wrn(&"onPubAck: unexpected work for msgId {msgId}: {work.typ}")
      return

    ctx.markSessionOperational()
    discard ctx.workQueue.remove(msgId)
    ctx.updatePublishState()
    if ctx.workCallback.isSome:
      let cbFunc = ctx.workCallback.get.cb
      cbFunc(msgId, PubAck)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPubRec(ctx: MqttCtx, pkt: Pkt) {.async.} =
  let (msgId, _) = pkt.getu16(0)
  let workOpt = ctx.workQueue.get(msgId)

  if workOpt.isNone:
    ctx.wrn(&"onPubRec: no pending QoS 2 publish for msgId {msgId}")
    return

  let work = workOpt.get()
  if work.wk != PubWork or work.qos != 2 or work.typ notin [Publish, PubRel]:
    ctx.wrn(&"onPubRec: unexpected work for msgId {msgId}: {work.typ}")
    return

  # PUBREC advances the outgoing QoS 2 transaction while retaining the same
  # packet identifier. Reuse the existing queue entry instead of enqueueing a
  # second work item with the same msgId.
  work.typ = PubRel
  work.state = WorkNew
  await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPubRel(ctx: MqttCtx, pkt: Pkt) {.async.} =
  let (msgId, _) = pkt.getu16(0)
  let work = newWork(wk = PubWork, msgId = msgId, state = WorkNew, qos = 2,
      typ = PubComp)
  discard ctx.workQueue.enqueue(work)
  await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPubComp(ctx: MqttCtx, pkt: Pkt) {.async.} =
  let (msgId, _) = pkt.getu16(0)
  let workOpt = ctx.workQueue.get(msgId)

  if workOpt.isSome:
    let work = workOpt.get()
    if work.wk == PubWork and work.qos == 2 and work.typ == PubRel:
      ctx.markSessionOperational()
      discard ctx.workQueue.remove(msgId)
      ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc onSubscribe(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when not defined(broker):
    ctx.wrn "Packet type only supported for broker: " & $pkt.typ
  else:
    var
      offset: int
      msgId: MsgId
      topic: string
      qos: uint8
      nextLen: uint16
    (msgId, offset) = pkt.getu16(0)
    ctx.msgIdSeq    = msgId
    while offset < pkt.data.len:
      (nextLen, offset) = pkt.getu16(offset)
      (topic, offset)   = pkt.getstring(offset, parseInt($nextLen))
      (qos, offset)     = pkt.getu8(offset)
      ctx.subscribed[topic] = qos
      await addSubscriber(ctx, topic)
    let subAckWork = newWork(wk = PubWork, msgId = msgId, state = WorkNew,
        qos = 0, typ = SubAck)
    discard ctx.workQueue.enqueue(subAckWork)
    # Send retained messaged for #
    if topic == "#":
      for top, ret in mqttbroker.retained:
        let
          msgId = ctx.nextMsgId()
          qosRet = qosAlign(qos, ret.qos)
        let retainedWork = newWork(wk = PubWork, msgId = msgId, topic = top,
            qos = qosRet, message = ret.msg, typ = Publish)
        discard ctx.workQueue.enqueue(retainedWork)
    # Send retained messaged for specific topic
    elif mqttbroker.retained.hasKey(topic):
      let
        msgId = ctx.nextMsgId()
        qosRet = qosAlign(qos, mqttbroker.retained[topic].qos)
      let retainedWork = newWork(wk = PubWork, msgId = msgId, topic = topic,
          qos = qosRet, message = mqttbroker.retained[topic].msg, typ = Publish)
      discard ctx.workQueue.enqueue(retainedWork)
    if mqttbroker.verbosity >= 1:
      verbose("Client      >> " & ctx.clientId & " has subscribed to a topic")
      verbose("Subscribers", mqttbroker.subscribers)
    await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onSubAck(ctx: MqttCtx, pkt: Pkt) {.async.} =
  # Each SUBSCRIBE generated by this client contains exactly one topic.
  if pkt.data.len != 3:
    raise newException(IOError, "invalid MQTT SUBACK length")
  let
    (msgId, offset) = pkt.getu16(0)
    (returnCode, _) = pkt.getu8(offset)
  ctx.info(&"[MQTT] onSubAck: msgId: {msgId}, returnCode: {returnCode}")

  var expectedSubscription = false
  let workOpt = ctx.workQueue.get(msgId)
  if workOpt.isSome:
    let work = workOpt.get()
    if work.wk != SubWork or work.typ != Subscribe:
      ctx.wrn(&"onSubAck: unexpected work for msgId {msgId}: {work.typ}")
      return

    expectedSubscription = true
    discard ctx.workQueue.remove(msgId)
    ctx.updatePublishState()

  if returnCode == 0x80'u8:
    ctx.error(&"! [MQTT] subscription rejected for msgId {msgId}")
  elif returnCode > 2'u8:
    ctx.wrn(&"onSubAck: invalid return code {returnCode} for msgId {msgId}")
  elif expectedSubscription:
    ctx.markSessionOperational()

  if expectedSubscription and ctx.subAckCallback.isSome:
    let cb = ctx.subAckCallback.get().cb
    let grantedQos = if returnCode <= 2'u8: returnCode.int else: -1
    cb(workOpt.get().topic, grantedQos)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc onUnsubscribe(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when not defined(broker):
    ctx.wrn "Packet type only supported for broker: " & $pkt.typ
  else:
    var
      offset: int
      msgId: MsgId
      topic: string
      nextLen: uint16
    (msgId, offset) = pkt.getu16(0)
    ctx.msgIdSeq    = msgId
    while offset < pkt.data.len:
      (nextLen, offset) = pkt.getu16(offset)
      (topic, offset)   = pkt.getstring(offset, parseInt($nextLen))
      await removeSubscriber(ctx, topic)
      ctx.subscribed.del(topic)
    if mqttbroker.verbosity >= 1:
      verbose("Client      >> " & ctx.clientId & " has unsubscribed from a topic")
      verbose("Subscribers", mqttbroker.subscribers)
    let unsubAckWork = newWork(wk = PubWork, msgId = msgId, state = WorkNew,
        qos = 0, typ = UnsubAck)
    discard ctx.workQueue.enqueue(unsubAckWork)
    await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onUnsubAck(ctx: MqttCtx, pkt: Pkt) {.async.} =
  let (msgId, _) = pkt.getu16(0)
  let workOpt = ctx.workQueue.get(msgId)
  if workOpt.isSome:
    let work = workOpt.get()
    if work.wk != SubWork or work.typ != Unsubscribe:
      ctx.wrn(&"onUnsubAck: unexpected work for msgId {msgId}: {work.typ}")
      return

    discard ctx.workQueue.remove(msgId)
    ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc onDisconnect(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when not defined(broker):
    ctx.wrn "Packet type only supported for broker: " & $pkt.typ
  else:
    #await removeSubscriber(ctx)
    #await sendWill(ctx)
    ctx.state = Disconnected
    if mqttbroker.verbosity >= 1:
      verbose("Connections >> " & ctx.clientid & " has disconnected")

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
#when defined(broker):
proc onPingReq(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when not defined(broker):
    ctx.wrn "Packet type only supported for broker: " & $pkt.typ
  else:
    var msgId = ctx.nextMsgId() + 1000
    while ctx.workQueue.contains(msgId):
      msgId += 1000
    let work = newWork(wk = PubWork, msgId = msgId, state = WorkNew, qos = 0,
        typ = PingResp)
    discard ctx.workQueue.enqueue(work)
    await ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc onPingResp(ctx: MqttCtx, pkt: Pkt) {.async.} =
  ctx.info("[MQTT] onPingResp")
  ctx.pingOutstanding = false
  ctx.markSessionOperational()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc handle(ctx: MqttCtx, pkt: Pkt) {.async.} =
  when defined(broker):
    ctx.lastAction = epochTime()
  case pkt.typ
  of ConnAck:
    await ctx.onConnAck(pkt)
  of Publish:
    await ctx.onPublish(pkt)
  of PubAck:
    await ctx.onPubAck(pkt)
  of PubRec:
    await ctx.onPubRec(pkt)
  of PubRel:
    await ctx.onPubRel(pkt)
  of PubComp:
    await ctx.onPubComp(pkt)
  of SubAck:
    await ctx.onSubAck(pkt)
  of UnsubAck:
    await ctx.onUnsubAck(pkt)
  of PingResp:
    await ctx.onPingResp(pkt)
  #when defined(broker):
  of Connect:
    await ctx.onConnect(pkt)
  of Subscribe:
    await ctx.onSubscribe(pkt)
  of Unsubscribe:
    await ctx.onUnsubscribe(pkt)
  of Disconnect:
    await ctx.onDisconnect(pkt)
  of PingReq:
    await ctx.onPingReq(pkt)
  else: ctx.wrn(&"! handle: Unknown pkt type received, {pkt.typ}")

# ==============================================================================
# Async work functions
# ==============================================================================

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc runRx(ctx: MqttCtx, transport: AsyncSocket) {.async.} =
  try:
    while ctx.isActiveReceiveTransport(transport):
      let pkt = await ctx.recv(transport)
      if pkt.isNil or pkt.typ == Notype:
        if ctx.isActiveReceiveTransport(transport):
          ctx.info("! [MQTT] runRx: socket disconnected.")
          ctx.registerReconnectFailure("socket disconnected")
        break
      if not ctx.isActiveReceiveTransport(transport):
        break
      await ctx.handle(pkt)
  except CatchableError:
    if ctx.isActiveReceiveTransport(transport):
      let err = getCurrentExceptionMsg()
      if ctx.verbosity >= 2:
        ctx.wrn(&"runRx: receive failed, \"{err}\"")
      ctx.registerReconnectFailure(&"receive failed: {err}")
  finally:
    ctx.cleanupDisconnectedTransport(transport)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc runConnAckTimeout(
    ctx: MqttCtx,
    workerId: int,
    generation: int,
    transport: AsyncSocket,
) {.async.} =
  await sleepAsync(ctx.connAckTimeoutMs)

  # A newer lifecycle, connection attempt, successful CONNACK, or explicit
  # disconnect makes this watchdog stale. Only the exact connection that is
  # still waiting in Connecting is allowed to trigger recovery.
  if not ctx.isCurrentLifecycle(generation) or
      ctx.pingWorkerId != workerId or
      ctx.s != transport or
      ctx.state != Connecting:
    return

  ctx.registerReconnectFailure(
    &"CONNACK timeout after {ctx.connAckTimeoutMs} ms"
  )
  ctx.cleanupDisconnectedTransport(transport)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc runPing(
    ctx: MqttCtx,
    workerId: int,
    generation: int,
    transport: AsyncSocket,
) {.async.} =
  while true:
    await sleepAsync(ctx.keepAlive.int * 1000)
    if not ctx.isCurrentLifecycle(generation):
      break
    if ctx.pingWorkerId != workerId or ctx.s != transport:
      ctx.warning("! [MQTT] runPing: re-connected, stop this worker.")
      break
    if ctx.state == Connecting:
      continue
    if ctx.state != Connected:
      break
    if ctx.pingOutstanding:
      # Give the receive task a small scheduling grace period before declaring
      # the keepalive response lost. This avoids a false timeout when PINGRESP
      # becomes readable at nearly the same instant as this worker wakes up.
      await sleepAsync(PingResponseGraceMs)
      if not ctx.isCurrentLifecycle(generation) or
          ctx.pingWorkerId != workerId or
          ctx.s != transport or
          ctx.state != Connected:
        break
      if ctx.pingOutstanding:
        ctx.warning("! [MQTT] runPing: PINGRESP timeout, reconnecting.")
        ctx.registerReconnectFailure("PINGRESP timeout")
        ctx.cleanupDisconnectedTransport(transport)
        break
      continue
    let ok = await ctx.sendPingReq()
    if not ok:
      ctx.warning("! [MQTT] runPing: sendPingReq failed.")
      ctx.registerReconnectFailure("PINGREQ send failed")
      ctx.cleanupDisconnectedTransport(transport)
      break
    ctx.pingOutstanding = true

# ------------------------------------------------------------------------------
# Maintain QoS retries and publish expiry when no other MQTT activity occurs.
# ------------------------------------------------------------------------------
proc runWorkMaintenance(
    ctx: MqttCtx,
    workerId: int,
    generation: int,
    transport: AsyncSocket,
) {.async.} =
  while true:
    await sleepAsync(WorkMaintenanceIntervalMs)
    if not ctx.isCurrentLifecycle(generation) or
        ctx.pingWorkerId != workerId or
        ctx.s != transport or
        ctx.state notin {Connecting, Connected}:
      break
    if ctx.state != Connected:
      continue

    try:
      await ctx.work()
    except CatchableError:
      if ctx.isActiveReceiveTransport(transport):
        ctx.registerReconnectFailure("MQTT work maintenance failed: " &
            getCurrentExceptionMsg())
        ctx.cleanupDisconnectedTransport(transport)
      break

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc connectBroker(ctx: MqttCtx, generation: int) {.async.} =
  ## Connect to the broker for one lifecycle generation.
  ##
  ## TCP dial completes into a local transport first. A stale dial is closed
  ## before it can replace ctx.s, which prevents an older start/reconnect worker
  ## from taking ownership of a newer lifecycle.
  if not ctx.isCurrentLifecycle(generation):
    return

  if ctx.keepAlive == 0:
    ctx.keepAlive = 60
  ctx.info(&"[MQTT] Connecting to {ctx.host}:{ctx.port}...")
  ctx.state = Error # set to Connecting by sendConnect
  ctx.updatePublishState()

  var transport: AsyncSocket

  try:
    transport = await asyncnet.dial(ctx.host, ctx.port)

    if not ctx.isCurrentLifecycle(generation):
      if not transport.isNil and not transport.isClosed():
        transport.close()
      return

    ctx.s = transport

    if ctx.sslOn:
      when defined(ssl):
        ctx.destroySslContext()

        let verifyMode =
          if ctx.sslCaFile.len > 0:
            CVerifyPeer
          else:
            CVerifyNone

        ctx.ssl = newContext(
          protVersion = protSSLv23,
          verifyMode = verifyMode,
          certFile = ctx.sslCert,
          keyFile = ctx.sslKey,
          caFile = ctx.sslCaFile,
        )

        if ctx.sslCaFile.len > 0:
          wrapConnectedSocket(
            ctx.ssl,
            transport,
            handshakeAsClient,
            hostname = ctx.host,
          )
          ctx.setSslExpectedPeer()
        else:
          wrapConnectedSocket(ctx.ssl, transport, handshakeAsClient)
      else:
        ctx.wrn "Requested SSL session but ssl is not enabled"
        await ctx.close("SSL not enabled")

    if not ctx.isCurrentLifecycle(generation):
      ctx.cleanupFailedConnection(transport)
      return

    let ok = await ctx.sendConnect()

    if not ctx.isCurrentLifecycle(generation):
      ctx.cleanupFailedConnection(transport)
      return

    if ok and ctx.s == transport:
      ctx.pingWorkerId.inc()
      ctx.info(&"[MQTT] CONNECT sent, start async tasks, pingWorkerId: {ctx.pingWorkerId}")
      asyncCheck ctx.runRx(transport)
      asyncCheck ctx.runConnAckTimeout(
        ctx.pingWorkerId,
        generation,
        transport,
      )
      asyncCheck ctx.runPing(
        ctx.pingWorkerId,
        generation,
        transport,
      )
      asyncCheck ctx.runWorkMaintenance(
        ctx.pingWorkerId,
        generation,
        transport,
      )

  except CatchableError:
    let current = ctx.isCurrentLifecycle(generation)

    if not transport.isNil:
      ctx.cleanupFailedConnection(transport)
    elif current:
      ctx.cleanupFailedConnection()

    # A stale connection attempt is expected to fail if disconnect() closed its
    # transport. It must not overwrite the state or reconnect policy belonging
    # to the newer lifecycle.
    if not current:
      return

    ctx.state = Error
    ctx.updatePublishState()
    raise

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc restorePendingPublishes(ctx: MqttCtx) =
  ## Make unacknowledged QoS publish work immediately eligible for resend after
  ## a transport reconnect. The packet identifier is preserved. PUBLISH work
  ## is resent with DUP set, while an outgoing QoS 2 transaction that already
  ## reached PUBREL resumes from PUBREL instead of restarting with PUBLISH.
  for _, work in ctx.workQueue.pairs:
    if work.wk != PubWork or work.state != WorkSent:
      continue

    if work.typ == Publish and work.qos > 0:
      work.state = WorkNew
      work.dup = true
    elif work.typ == PubRel and work.qos == 2:
      work.state = WorkNew

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc restoreSubscriptions(ctx: MqttCtx) =
  ## Restore the desired subscriptions after a connection has been lost.
  ##
  ## A SUBSCRIBE that was sent before the disconnect may still be present in
  ## the work queue as WorkSent. Reset such work so it is sent again on the new
  ## connection. Subscriptions that were already acknowledged are no longer in
  ## the work queue, so recreate them from pubCallbacks.
  var queuedTopics = initTable[string, bool]()

  for _, work in ctx.workQueue.pairs:
    if work.wk == SubWork and work.typ == Subscribe and
        ctx.pubCallbacks.hasKey(work.topic):
      work.state = WorkNew
      queuedTopics[work.topic] = true

  for topic, cb in ctx.pubCallbacks:
    if queuedTopics.hasKey(topic):
      continue

    let msgId = ctx.nextMsgId()
    let work = newWork(wk = SubWork, msgId = msgId, topic = topic,
        qos = cb.qos, typ = Subscribe)
    discard ctx.workQueue.enqueue(work)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc runConnect(ctx: MqttCtx, generation: int) {.async.} =
  ## Auto-connect and reconnect to broker for one lifecycle generation.
  while ctx.isCurrentLifecycle(generation):
    if ctx.state == Disabled:
      break

    if ctx.state in [Disconnected, Error]:
      let remainingDelayMs = ctx.reconnectDelayRemainingMs()
      if remainingDelayMs > 0:
        await sleepAsync(remainingDelayMs)

        if not ctx.isCurrentLifecycle(generation):
          break
        if ctx.state == Disabled:
          break
        if ctx.state notin [Disconnected, Error]:
          continue

      ctx.clearReconnectDelay()

      try:
        await ctx.connectBroker(generation)
      except CatchableError:
        if not ctx.isCurrentLifecycle(generation):
          break
        ctx.registerReconnectFailure(getCurrentExceptionMsg())

      if not ctx.isCurrentLifecycle(generation):
        break

      # Restore transport-dependent queued work after a reconnect. Pending QoS
      # publishes must be eligible for immediate retransmission, while
      # pubCallbacks remains the desired subscription registry.
      if ctx.beenConnected:
        ctx.restorePendingPublishes()
        ctx.restoreSubscriptions()

    # Polling remains intentionally coarse. If runRx() reports an asynchronous
    # CONNACK rejection during this sleep, the absolute retry deadline above
    # accounts for the elapsed part of the requested backoff.
    await sleepAsync(1000)

# ==============================================================================
# Public API
# ==============================================================================

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc newMqttCtx*(clientId: string, logging = false): MqttCtx =
  ## Initiate a new MQTT client
  result = MqttCtx(clientId: clientId, state: Disconnected)
  result.workQueue = newWorkQueue()
  result.reconnectPolicy = newReconnectPolicy()
  result.connAckTimeoutMs = DefaultConnAckTimeoutMs
  result.maxPacketSize = DefaultMaxPacketSize
  result.logging = logging
  # publish queue
  result.qWatermarks = Watermarks(h: 10, l: 2)
  result.pState = psBlocked

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setMaxPacketSize*(ctx: MqttCtx, maxPacketSize: int): bool =
  ## Maximum permitted MQTT Remaining Length in bytes (not just payload).
  ## The setting should be applied before connecting to the broker.
  if maxPacketSize < 2 or maxPacketSize > MqttMaxRemainingLength:
    return false
  ctx.maxPacketSize = maxPacketSize
  result = true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setQueueWatermarks*(ctx: MqttCtx, highWatermark: int, lowWatermark: int): bool =
  if lowWatermark < 0 or highWatermark < 0 or highWatermark <= lowWatermark:
    return
  ctx.qWatermarks.h = highWatermark
  ctx.qWatermarks.l = lowWatermark
  return true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc registerSubAckCallback*(ctx: MqttCtx,
    cb: proc(topic: string, grantedQos: int)): bool =
  ## A callback for each SUBACK (including automatic resubscriptions).
  ## A rejected subscription reports grantedQos = -1.
  if ctx.subAckCallback.isSome:
    return false
  ctx.subAckCallback = some(SubAckCallback(cb: cb))
  result = true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc registerPublishExpiryCallback*(ctx: MqttCtx,
    cb: proc(msgId: uint16)): bool =
  ## Called when a publish is removed from the local queue due to maxAgeMs.
  if ctx.expiryCallback.isSome:
    return false
  ctx.expiryCallback = some(PublishExpiryCallback(cb: cb))
  result = true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc registerStateCallback*(ctx: MqttCtx, cb: proc(connected: bool, publishState:
    PublishState)): bool =
  if ctx.stateCallback.isSome:
    return
  ctx.stateCallback = some(StateCallback(cb: cb))
  return true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setPingInterval*(ctx: MqttCtx, txInterval: int = 60) =
  ## Set the clients ping interval in seconds. Default is 60 seconds.
  if txInterval > 0 and txInterval < 65535:
    ctx.keepAlive = txInterval.uint16

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setConnAckTimeout*(ctx: MqttCtx, timeoutMs: int) =
  ## Set the maximum time to wait for CONNACK after sending CONNECT.
  if timeoutMs > 0:
    ctx.connAckTimeoutMs = timeoutMs

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setHost*(ctx: MqttCtx, host: string, port: int = 1883, sslOn = false) =
  ## Set the MQTT host
  ctx.host = host
  ctx.port = Port(port)
  ctx.sslOn = sslOn

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setSslCertificates*(ctx: MqttCtx, sslCert: string, sslKey: string) =
  # Sets the SSL Certificate and Key to use when connecting to the remote broker
  # for mutal TLS authentication
  ctx.sslCert = sslCert
  ctx.sslKey = sslKey

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setSslCaFile*(ctx: MqttCtx, sslCaFile: string) =
  ## Set the CA certificate file for remote broker verification.
  ##
  ## Keeping this separate from setSslCertificates() preserves compatibility
  ## with existing client-certificate users.
  ctx.sslCaFile = sslCaFile

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setAuth*(ctx: MqttCtx, username: string, password: string) =
  ## Set the authentication for the host.
  ctx.username = username
  ctx.password = password

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setWill*(ctx: MqttCtx, topic, msg: string, qos = 0, retain = false) =
  ## Set the clients will.
  ctx.willFlag   = true
  ctx.willTopic  = topic
  ctx.willMsg    = msg
  ctx.willQoS    = qos.uint8
  ctx.willRetain = retain

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc setVerbosity*(ctx: MqttCtx, verbosity: int) =
  ## Set the verbosity.
  ctx.verbosity = verbosity

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc connect*(ctx: MqttCtx) {.async.} =
  ## Connect to the broker.
  let generation = ctx.nextLifecycleGeneration()
  await ctx.connectBroker(generation)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc start*(ctx: MqttCtx) {.async.} =
  ## Auto-connect and reconnect to the broker. The client will try to
  ## reconnect when the state is `Disconnected` or `Error`. The `Error`-state
  ## happens, when the broker is down, but the client will try to reconnect
  ## until the broker is up again.
  let generation = ctx.nextLifecycleGeneration()
  ctx.state = Disconnected
  ctx.updatePublishState()
  asyncCheck ctx.runConnect(generation)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc disconnect*(ctx: MqttCtx) {.async.} =
  ## Disconnect from the broker and invalidate workers from this lifecycle
  ## before closing the transport.
  discard ctx.nextLifecycleGeneration()
  await ctx.close("disconnect", disable = true)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc cancelPublish*(ctx: MqttCtx, msgId: uint16): bool =
  ## Cancel a locally queued publish. This cannot undo a packet already sent.
  let workOpt = ctx.workQueue.get(msgId)
  if workOpt.isNone:
    return false
  let work = workOpt.get()
  if work.wk != PubWork or work.typ notin {Publish, PubRel}:
    return false
  result = ctx.workQueue.remove(msgId)
  if result:
    ctx.updatePublishState()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc publishId*(ctx: MqttCtx, topic: string, message: string, qos = 0,
    retain = false, maxAgeMs = 0): Future[Option[MsgId]] {.async.} =
  ## maxAgeMs is an optional monotonic lifetime; zero means no expiry.
  if maxAgeMs < 0:
    raise newException(ValueError, "maxAgeMs cannot be negative")
  let msgId = ctx.nextMsgId()
  let work = newWork(wk = PubWork, msgId = msgId, topic = topic, qos = qos,
      message = message, retain = retain, typ = Publish, maxAgeMs = maxAgeMs)
  let res = ctx.workQueue.enqueue(work)
  if res:
    ctx.updatePublishState()
    await ctx.work()
    result = some(msgId)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc publish*(ctx: MqttCtx, topic: string, message: string, qos = 0,
    retain = false, maxAgeMs = 0) {.async.} =
  ## Publish a message.
  ##
  ## **Required:**
  ##  - topic: string
  ##  - message: string
  ##
  ## **Optional:**
  ##  - qos: int     = 0, 1 or 2
  ##  - retain: bool = true or false
  ##
  ##
  ## **Publish message:**
  ## .. code-block::nim
  ##    ctx.publish(topic = "nmqtt", message = "Hey there", qos = 0, retain = true)
  ##
  ##
  ## **Remove retained message on topic:**
  ##
  ## Set the `message` to _null_.
  ## .. code-block::nim
  ##    ctx.publish(topic = "nmqtt", message = "", qos = 0, retain = true)
  ##
  discard await ctx.publishId(topic, message, qos, retain, maxAgeMs)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc subscribeWithMetadata*(ctx: MqttCtx, topic: string, qos: int,
    callback: proc(topic: string, message: string,
        metadata: PublishMetadata)): Future[void] =
  ## Subscribe with MQTT QoS, RETAIN, and DUP metadata exposed to the caller.
  let msgId = ctx.nextMsgId()
  let work = newWork(wk = SubWork, msgId = msgId, topic = topic, qos = qos,
      typ = Subscribe)
  discard ctx.workQueue.enqueue(work)
  ctx.pubCallbacks[topic] = PubCallback(cbWithMetadata: callback, qos: qos)
  ctx.updatePublishState()
  result = ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc subscribe*(ctx: MqttCtx, topic: string, qos: int, callback: PubCallback.cb):
    Future[void] =
  ## Subscribe to a topic.
  ##
  ## Access the callback with:
  ## .. code-block::nim
  ##    proc callbackName(topic: string, message: string) =
  ##      echo "Topic: ", topic, ": ", message
  let msgId = ctx.nextMsgId()
  let work = newWork(wk = SubWork, msgId = msgId, topic = topic, qos = qos,
      typ = Subscribe)
  discard ctx.workQueue.enqueue(work)
  ctx.pubCallbacks[topic] = PubCallback(cb: callback, qos: qos)
  ctx.updatePublishState()
  result = ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc unsubscribe*(ctx: MqttCtx, topic: string): Future[void] =
  ## Unsubscribe from a topic.
  ##
  ## pubCallbacks is the desired subscription registry used to restore
  ## subscriptions after reconnect. Remove the topic before queueing the
  ## UNSUBSCRIBE so a disconnect/reconnect cannot recreate a subscription
  ## that the caller has already removed.
  let msgId = ctx.nextMsgId()
  ctx.pubCallbacks.del(topic)
  let work = newWork(wk = SubWork, msgId = msgId, topic = topic, typ = Unsubscribe)
  discard ctx.workQueue.enqueue(work)
  ctx.updatePublishState()
  result = ctx.work()

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc registerCallback*(ctx: MqttCtx, callback: WorkCallback.cb): bool =
  if ctx.workCallback.isSome:
    return
  let cb = WorkCallback(cb: callback)
  ctx.workCallback = some(cb)
  result = true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc unregisterCallback*(ctx: MqttCtx) =
  if ctx.workCallback.isSome:
    ctx.workCallback = none(WorkCallback)

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc isConnected*(ctx: MqttCtx): bool =
  ## Returns true, if the client is connected to the broker.
  if ctx.state == Connected:
    result = true

# ------------------------------------------------------------------------------
#
# ------------------------------------------------------------------------------
proc msgQueue*(ctx: MqttCtx): int =
  ## Returns the number of unfinished packages, which still are in the work queue.
  ## This includes all publish and subscribe packages, which has not been fully
  ## send, acknowledged or completed.
  ##
  ## You can use this to ensure, that all your of messages are sent, before
  ## exiting your program.
  result = ctx.workQueue.len()
