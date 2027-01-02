package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.BridgeMode
import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.MrGramPacket
import com.mrgram.core.protocol.PacketType
import com.mrgram.core.protocol.Priority
import com.mrgram.core.protocol.RouteHint
import com.mrgram.daemon.ble.NearbyPeer
import com.mrgram.daemon.ble.OutboundDeliveryTracker
import com.mrgram.daemon.cloud.CloudRelayClient
import com.mrgram.daemon.cloud.Rfc6455WebSocket
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.local.entities.BridgeConfigEntity
import com.mrgram.data.repo.BridgeRepository
import com.mrgram.data.repo.DirectoryRepository
import com.mrgram.data.repo.IdentityRepository
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import org.json.JSONObject
import javax.net.ssl.SSLParameters
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.OutputStream
import java.net.ServerSocket
import java.util.concurrent.atomic.AtomicBoolean

@RunWith(RobolectricTestRunner::class)
class Step4BridgeTest {

    private lateinit var db: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        db = Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
    }

    @After
    fun tearDown() {
        db.close()
    }

    private fun dummyPacket(type: PacketType = PacketType.MSG, priority: Int = Priority.TEXT_VOICE): MrGramPacket =
        MrGramPacket(
            type = type,
            packetId = ByteArray(16) { 1 },
            msgId = ByteArray(16) { 2 },
            priority = priority,
            hopCount = 0,
            hopLimit = 5,
            createdAt = 1000L,
            expiresAt = 5000L,
            copiesLeft = 1,
            destTag = ByteArray(12) { 3 },
            routeHint = RouteHint.GATEWAY_UP,
            powNonce = 0L,
            payloadCiphertext = byteArrayOf(1, 2, 3),
        )

    @Test
    fun `BridgeGatekeeper enforces OFF, battery floor, file mode, and cellular daily cap vs Wi-Fi`() {
        val todaySec = 100L * 86_400L + 500L
        val fullCfg = BridgeConfigEntity(
            bridgeMode = BridgeMode.FULL.name,
            dailyCapMb = 10,
            unlimitedOnWifi = true,
            batteryFloorPct = 25,
            cellularBytesToday = 0L,
            quotaDayEpoch = 100L,
        )

        val activeSnap = BridgeGatekeeper.evaluate(fullCfg, batteryPct = 60, isMeteredCellular = false, cloudConnected = true, nowSec = todaySec)
        assertTrue(activeSnap.canAdvertiseBeacon)
        assertTrue(activeSnap.acceptsFiles)
        assertEquals(BridgePauseReason.ACTIVE, activeSnap.pauseReason)

        val offCfg = fullCfg.copy(bridgeMode = BridgeMode.OFF.name)
        assertFalse(BridgeGatekeeper.evaluate(offCfg, 80, false, true, todaySec).canAdvertiseBeacon)
        assertFalse(BridgeGatekeeper.canRelayToServer(dummyPacket(), 500, offCfg, 80, false, true, todaySec))

        val lowBatSnap = BridgeGatekeeper.evaluate(fullCfg, batteryPct = 24, isMeteredCellular = false, cloudConnected = true, nowSec = todaySec)
        assertFalse(lowBatSnap.canAdvertiseBeacon)
        assertEquals(BridgePauseReason.LOW_BATTERY, lowBatSnap.pauseReason)
        assertFalse(BridgeGatekeeper.canRelayToServer(dummyPacket(), 500, fullCfg, 24, false, true, todaySec))

        val sosTextCfg = fullCfg.copy(bridgeMode = BridgeMode.SOS_TEXT.name)
        assertFalse(BridgeGatekeeper.canRelayToServer(dummyPacket(PacketType.FILE_CHUNK, Priority.FILE_CHUNK), 500, sosTextCfg, 80, false, true, todaySec))
        assertTrue(BridgeGatekeeper.canRelayToServer(dummyPacket(PacketType.MSG, Priority.TEXT_VOICE), 500, sosTextCfg, 80, false, true, todaySec))

        val capHitCfg = fullCfg.copy(cellularBytesToday = 10L * 1024L * 1024L)
        assertFalse(BridgeGatekeeper.evaluate(capHitCfg, 80, isMeteredCellular = true, cloudConnected = true, nowSec = todaySec).canAdvertiseBeacon)
        assertFalse(BridgeGatekeeper.canRelayToServer(dummyPacket(PacketType.MSG, Priority.TEXT_VOICE), 100, capHitCfg, 80, isMeteredCellular = true, cloudConnected = true, nowSec = todaySec))
        assertTrue(BridgeGatekeeper.canRelayToServer(dummyPacket(PacketType.SOS_FLARE, Priority.SOS_FLARE), 100, capHitCfg, 80, isMeteredCellular = true, cloudConnected = true, nowSec = todaySec))
        assertTrue(BridgeGatekeeper.canRelayToServer(dummyPacket(PacketType.MSG, Priority.TEXT_VOICE), 100, capHitCfg, 80, isMeteredCellular = false, cloudConnected = true, nowSec = todaySec))
    }

    @Test
    fun `BeaconLeaseLoop and DirectMessageEngine maintain lowest-hop GW_BEACON gradient`() = runTest {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("RelayNode", nowEpochSec = 1000L)
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(), db.gatewayDao(),
        )
        val senderDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val loop = BeaconLeaseLoop(senderDb.seenPacketDao())
            val nowSec = System.currentTimeMillis() / 1000L

            val beacon = loop.buildGwBeaconFrame("gw-c1", acceptsFiles = false, nowSec = nowSec)
            val r1 = engine.handleIncomingFrame(beacon.wireBytes, "BridgeC", "CC:00:00:00:00:01", -55, nowSec)
            assertTrue(r1 is IncomingPacketResult.GatewayBeaconReceived)
            val g1 = r1 as IncomingPacketResult.GatewayBeaconReceived
            assertEquals(1, g1.gateway.hopCount)
            assertNotNull(g1.forward)

            val decodedFwd = CborCodec.decodePacket(g1.forward!!.wireBytes)
            val worsePkt = decodedFwd.copy(
                packetId = ByteArray(16) { 99 },
                payloadCiphertext = CborCodec.encodeGwBeacon(
                    CborCodec.decodeGwBeacon(decodedFwd.payloadCiphertext).copy(hopCount = 2)
                ),
            )
            val r2 = engine.handleIncomingFrame(CborCodec.encodePacket(worsePkt), "OtherPeer", "DD:00:00:00:00:02", -80, nowSec)
            assertTrue(r2 is IncomingPacketResult.GatewayBeaconReceived)
            val best = db.gatewayDao().getBestGateway(nowSec)
            assertEquals("CC:00:00:00:00:01", best?.nextHopPeerId)
            assertEquals(1, best?.hopCount)

            val router = OutboundRouterLoop()
            val peerC = NearbyPeer("C0C0C0C0C0C0", "CC:00:00:00:00:01", -55, true, 0, nowSec * 1000L)
            val peerOther = NearbyPeer("D0D0D0D0D0D0", "DD:00:00:00:00:02", -75, false, 0, nowSec * 1000L)
            val outbound = OutboundRouterLoop.fromPacket(dummyPacket(), byteArrayOf(1, 2, 3))
            val decision = router.resolveTargets(outbound, neighborRoute = null, nearbyPeers = listOf(peerOther, peerC), nowSec = nowSec, bestGateway = best)
            assertTrue(decision.isUnicast)
            assertEquals(listOf(peerC), decision.targets)
        } finally {
            senderDb.close()
        }
    }

    @Test
    fun `CloudRelayClient authenticates RFC6455 WSS challenge and DirectoryRepository verifies lookup`() = runTest {
        val aliceId = IdentityRepository(db.identityDao(), FakeVault())
        aliceId.createIdentity("Alice", handle = "alice_trek", nowEpochSec = 1000L)

        val bobDerived = CryptoManager.deriveIdentityFromMnemonic(
            MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() })
        )
        val bobToken = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(bobDerived.ed25519Pub))

        val authVerifiedOnServer = AtomicBoolean(false)
        val running = AtomicBoolean(true)
        val serverSock = ServerSocket(0)
        val serverThread = Thread {
            while (running.get()) {
                val sock = runCatching { serverSock.accept() }.getOrNull() ?: break
                Thread {
                    sock.use {
                        val input = BufferedInputStream(it.getInputStream())
                        val out = it.getOutputStream()
                        val reqBytes = ByteArrayOutputStream()
                        var state = 0
                        while (true) {
                            val b = input.read()
                            if (b < 0) return@Thread
                            reqBytes.write(b)
                            state = when {
                                state == 0 && b == '\r'.code -> 1
                                state == 1 && b == '\n'.code -> 2
                                state == 2 && b == '\r'.code -> 3
                                state == 3 && b == '\n'.code -> 4
                                b == '\r'.code -> 1
                                else -> 0
                            }
                            if (state == 4) break
                        }
                        val headerText = String(reqBytes.toByteArray(), Charsets.US_ASCII)
                        val lines = headerText.split("\r\n")
                        val requestLine = lines.first()

                        if (requestLine.startsWith("GET /api/v1/directory/lookup")) {
                            val dirSigPayload = CryptoManager.buildDirectoryRegisterPayload(
                                bobToken,
                                "bob_guide",
                                HexUtils.toHex(bobDerived.x25519Pub),
                            )
                            val dirSigHex = HexUtils.toHex(CryptoManager.signEd25519(bobDerived.ed25519Priv, dirSigPayload))
                            val body = JSONObject().put(
                                "entry",
                                JSONObject()
                                    .put("uid", HexUtils.toHex(bobDerived.uid))
                                    .put("serverRoutingToken", bobToken)
                                    .put("handle", "bob_guide")
                                    .put("displayName", "Bob Guide")
                                    .put("ed25519Pub", HexUtils.toHex(bobDerived.ed25519Pub))
                                    .put("x25519Pub", HexUtils.toHex(bobDerived.x25519Pub))
                                    .put("sig", dirSigHex)
                            ).toString().toByteArray(Charsets.UTF_8)
                            out.write(
                                ("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: ${body.size}\r\nConnection: close\r\n\r\n")
                                    .toByteArray(Charsets.US_ASCII) + body
                            )
                            out.flush()
                            return@Thread
                        }

                        if (requestLine.startsWith("GET /ws")) {
                            val key = lines.first { l -> l.startsWith("Sec-WebSocket-Key:", ignoreCase = true) }
                                .substringAfter(":").trim()
                            val accept = Rfc6455WebSocket.computeAcceptKey(key)
                            out.write(
                                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: $accept\r\n\r\n"
                                    .toByteArray(Charsets.US_ASCII)
                            )
                            out.flush()
                            writeServerWsText(out, JSONObject().put("type", "AUTH_CHALLENGE").put("nonce", "0011223344556677").toString())

                            val dis = DataInputStream(input)
                            while (running.get()) {
                                val b0 = runCatching { dis.readUnsignedByte() }.getOrNull() ?: break
                                val b1 = dis.readUnsignedByte()
                                val opcode = b0 and 0x0F
                                val masked = (b1 and 0x80) != 0
                                val len = (b1 and 0x7F).let {
                                    when (it) {
                                        126 -> dis.readUnsignedShort()
                                        else -> it
                                    }
                                }
                                val mask = if (masked) ByteArray(4).also { dis.readFully(it) } else null
                                val payload = ByteArray(len).also { dis.readFully(it) }
                                if (mask != null) {
                                    for (i in payload.indices) payload[i] = (payload[i].toInt() xor mask[i % 4].toInt()).toByte()
                                }
                                if (opcode == 0x8) break
                                if (opcode != 0x1) continue
                                val json = JSONObject(String(payload, Charsets.UTF_8))
                                when (json.optString("type")) {
                                    "AUTH_RESPONSE" -> {
                                        val expected = CryptoManager.buildWsAuthPayload(
                                            "0011223344556677",
                                            json.getString("serverRoutingToken"),
                                            json.optString("gwId", ""),
                                        )
                                        val ok = CryptoManager.verifyEd25519(
                                            HexUtils.fromHex(json.getString("ed25519Pub")),
                                            expected,
                                            HexUtils.fromHex(json.getString("sig")),
                                        )
                                        authVerifiedOnServer.set(ok)
                                        writeServerWsText(out, JSONObject().put("type", "AUTH_OK").toString())
                                    }
                                    "PACKET_UP" -> {
                                        writeServerWsText(
                                            out,
                                            JSONObject()
                                                .put("type", "UPLOAD_ACK")
                                                .put("msgId", "02".repeat(16))
                                                .put("packetId", "01".repeat(16))
                                                .put("stage", "AT_SERVER")
                                                .put("deliveredToSocket", true)
                                                .toString()
                                        )
                                    }
                                }
                            }
                        }
                    }
                }.apply { isDaemon = true }.start()
            }
        }
        serverThread.isDaemon = true
        serverThread.start()

        try {
            val baseUrl = "http://127.0.0.1:${serverSock.localPort}"
            val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
            bridgeRepo.updateBridgeSettings(serverUrl = baseUrl)

            val client = CloudRelayClient(aliceId)
            val dirRepo = DirectoryRepository(client, bridgeRepo, aliceId, db.contactDao())

            val added = dirRepo.lookupAndAddContact("bob_guide", nowEpochSec = 1005L)
            assertTrue(added.isSuccess)
            val savedContact = added.getOrThrow()
            assertEquals("Bob Guide", savedContact.displayName)
            assertFalse(savedContact.verifiedViaQr)
            assertEquals(bobToken, savedContact.serverRoutingToken)

            client.connect(baseUrl, "gw-test", bridgeActive = true, acceptsFiles = false, destTags = emptyList(), contactTokens = emptyList())
            val authed = client.isAuthenticated.first { it }
            assertTrue(authed)
            assertTrue(authVerifiedOnServer.get())

            val ack = client.uploadPacket(CborCodec.encodePacket(dummyPacket()))
            assertNotNull(ack)
            assertEquals("AT_SERVER", ack?.stage)
            assertTrue(ack?.deliveredToSocket == true)
            client.disconnect()
        } finally {
            running.set(false)
            runCatching { serverSock.close() }
        }
    }

    @Test
    fun `S4-H2 TLS hostname verification params and HTTP 101 status regex reject malformed statuses`() {
        val params = Rfc6455WebSocket.httpsVerificationParams(SSLParameters())
        assertEquals("HTTPS", params.endpointIdentificationAlgorithm)

        assertTrue(Rfc6455WebSocket.HTTP_101_REGEX.containsMatchIn("HTTP/1.1 101 Switching Protocols"))
        assertFalse(Rfc6455WebSocket.HTTP_101_REGEX.containsMatchIn("HTTP/1.1 404 101 Not Found"))
        assertFalse(Rfc6455WebSocket.HTTP_101_REGEX.containsMatchIn("HTTP/1.1 200 OK"))
        assertFalse(Rfc6455WebSocket.HTTP_101_REGEX.containsMatchIn("HTTP/1.0 1010 Switching"))
    }

    @Test
    fun `S4-H5 BridgeRepository saveServerUrl validates URL host and rejects malformed URLs`() = runTest {
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        val bad = bridgeRepo.saveServerUrl("http:///bad")
        assertTrue(bad.isFailure)

        val badScheme = bridgeRepo.saveServerUrl("ftp://relay.example.com")
        assertTrue(badScheme.isFailure)

        val good = bridgeRepo.saveServerUrl(" https://relay.example.com:8443/ ")
        assertTrue(good.isSuccess)
        assertEquals("https://relay.example.com:8443", good.getOrNull())
        assertEquals("https://relay.example.com:8443", bridgeRepo.getConfig().serverUrl)
    }

    @Test
    fun `BridgeRepository migrates legacy 10_0_2_2 serverUrl inside locked updates without deadlock`() = runTest {
        db.bridgeConfigDao().upsert(
            com.mrgram.data.local.entities.BridgeConfigEntity(
                serverUrl = "http://10.0.2.2:3000",
                onboardingDone = false,
            )
        )
        val bridgeRepo = BridgeRepository(db.bridgeConfigDao())
        bridgeRepo.applyStandardPreset()
        bridgeRepo.updateBridgeSettings(dailyCapMb = 50)
        bridgeRepo.recordTransitRelayUsage(byteCount = 1024, isMeteredCellular = true)

        val updated = bridgeRepo.getConfig()
        assertEquals(com.mrgram.data.local.entities.BridgeConfigEntity.DEFAULT_SERVER_URL, updated.serverUrl)
        assertEquals(50, updated.dailyCapMb)
        assertTrue(updated.onboardingDone)
    }

    @Test
    fun `S4-H3 OutboundDeliveryTracker enforces 15s cooldown before OutboundRouterLoop resolves unicast targets`() = runTest {
        val idRepo = IdentityRepository(db.identityDao(), FakeVault())
        idRepo.createIdentity("RelayNode", nowEpochSec = 1000L)
        val engine = DirectMessageEngine(
            db.identityDao(), db.contactDao(), db.messageDao(), db.seenPacketDao(),
            db.neighborRouteDao(), db.localChannelDao(), db.sosFlareDao(), db.dtnOutboxDao(), db.gatewayDao(),
        )
        val senderDb = Room.inMemoryDatabaseBuilder(ApplicationProvider.getApplicationContext(), MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .build()
        try {
            val nowSec = System.currentTimeMillis() / 1000L
            val nowMs = nowSec * 1000L
            val beacon = BeaconLeaseLoop(senderDb.seenPacketDao()).buildGwBeaconFrame("gw-c1", acceptsFiles = false, nowSec = nowSec)
            engine.handleIncomingFrame(beacon.wireBytes, "BridgeC", "CC:00:00:00:00:01", -55, nowSec)
            val bestGw = db.gatewayDao().getBestGateway(nowSec)
            assertNotNull(bestGw)

            val tracker = OutboundDeliveryTracker(retryBackoffMs = 15_000L)
            val router = OutboundRouterLoop()
            val peerC = NearbyPeer("C0C0C0C0C0C0", "CC:00:00:00:00:01", -55, true, 0, nowMs)
            val peerOther = NearbyPeer("D0D0D0D0D0D0", "DD:00:00:00:00:02", -75, false, 0, nowMs)
            val allPeers = listOf(peerOther, peerC)
            val pkt = dummyPacket()
            val outbound = OutboundRouterLoop.fromPacket(pkt, CborCodec.encodePacket(pkt))
            val msgId = HexUtils.toHex(pkt.msgId)

            // Initial pass picks unicast gateway peerC
            val initialAllowed = tracker.selectPeersToAttempt(msgId, allPeers, nowMs)
            val initialDecision = router.resolveTargets(outbound, neighborRoute = null, nearbyPeers = initialAllowed, nowSec = nowSec, bestGateway = bestGw)
            assertTrue(initialDecision.isUnicast)
            assertEquals(listOf(peerC), initialDecision.targets)
            tracker.recordAttempt(msgId, peerC.ephemeralNodeId, nowMs)

            // 5s later (inside 15s cooldown), peerC is filtered out BEFORE resolveTargets so it is not spammed
            val cooldownAllowed = tracker.selectPeersToAttempt(msgId, allPeers, nowMs + 5_000L)
            assertFalse(cooldownAllowed.contains(peerC))
            val cooldownDecision = router.resolveTargets(outbound, neighborRoute = null, nearbyPeers = cooldownAllowed, nowSec = nowSec + 5L, bestGateway = bestGw)
            assertFalse(cooldownDecision.targets.contains(peerC))

            // After 15s cooldown expires, peerC is eligible again
            val afterCooldownAllowed = tracker.selectPeersToAttempt(msgId, allPeers, nowMs + 15_000L)
            val afterDecision = router.resolveTargets(outbound, neighborRoute = null, nearbyPeers = afterCooldownAllowed, nowSec = nowSec + 15L, bestGateway = bestGw)
            assertTrue(afterDecision.isUnicast)
            assertEquals(listOf(peerC), afterDecision.targets)
        } finally {
            senderDb.close()
        }
    }

    private fun writeServerWsText(out: OutputStream, text: String) {
        val bytes = text.toByteArray(Charsets.UTF_8)
        out.write(0x81)
        if (bytes.size <= 125) {
            out.write(bytes.size)
        } else {
            out.write(126)
            out.write((bytes.size ushr 8) and 0xFF)
            out.write(bytes.size and 0xFF)
        }
        out.write(bytes)
        out.flush()
    }
}
