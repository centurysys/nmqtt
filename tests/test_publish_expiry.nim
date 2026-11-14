import std/[asyncdispatch, options, unittest]

import ../nmqtt_ng

suite "Publish expiration and cancellation":
  test "expired offline QoS1 publishes are removed with callbacks":
    proc run() {.async.} =
      let ctx = newMqttCtx("nmqttExpiryRegression")
      var expiredIds: seq[uint16]

      proc onExpired(msgId: uint16) =
        expiredIds.add(msgId)

      check ctx.registerPublishExpiryCallback(onExpired)
      let expired = await ctx.publishId("command/expire", "old", qos = 1,
          maxAgeMs = 10)
      let persistent = await ctx.publishId("command/persist", "keep", qos = 1)
      check expired.isSome
      check persistent.isSome
      check ctx.msgQueue() == 2

      await sleepAsync(30)
      check ctx.purgeExpiredPublishes() == 1
      check ctx.msgQueue() == 1
      if expired.isSome:
        check expiredIds == @[expired.get()]
      if persistent.isSome:
        check ctx.cancelPublish(persistent.get())
      check ctx.msgQueue() == 0

    waitFor run()

  test "negative publish expiry is rejected":
    proc run() {.async.} =
      let ctx = newMqttCtx("nmqttNegativeExpiryRegression")
      expect ValueError:
        discard await ctx.publishId("command/test", "payload", qos = 1,
            maxAgeMs = -1)

    waitFor run()
