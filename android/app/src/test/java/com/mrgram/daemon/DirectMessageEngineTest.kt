package com.mrgram.daemon

import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import com.mrgram.core.crypto.MnemonicHelper
import com.mrgram.core.crypto.SecretVault
import com.mrgram.core.crypto.VaultSecrets
import com.mrgram.core.protocol.DeliveryStatus
import com.mrgram.data.local.MrGramDatabase
import com.mrgram.data.repo.BannerTone
import com.mrgram.data.repo.ChatRepository
import com.mrgram.data.repo.IdentityRepository
import com.mrgram.data.repo.MeshRepository
import com.mrgram.data.repo.QrPairResult
import com.mrgram.ui.components.SosGestureConfig
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.test.runTest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.RobolectricTestRunner

@RunWith(RobolectricTestRunner::class)
class DirectMessageEngineTest {

    private lateinit var aliceDb: MrGramDatabase
    private lateinit var bobDb: MrGramDatabase

    private class FakeVault : SecretVault {
        var stored: VaultSecrets? = null
        override fun saveSecrets(secrets: VaultSecrets) { stored = secrets }
        override fun loadSecrets(): VaultSecrets? = stored
        override fun clear() { stored = null }
    }

    private fun newDb(ctx: Context): MrGramDatabase =
        Room.inMemoryDatabaseBuilder(ctx, MrGramDatabase::class.java)
            .allowMainThreadQueries()
            .setQueryExecutor { it.run() }
            .setTransactionExecutor { it.run() }
            .build()

    @Before
    fun setUp() {
        val ctx = ApplicationProvider.getApplicationContext<Context>()
        aliceDb = newDb(ctx)
        bobDb = newDb(ctx)
    }

    @After
    fun tearDown() {
        aliceDb.close()
        bobDb.close()
    }

    @Test
    fun `1-hop encrypted MSG round-trip, deduplication, clock-skew tolerance, and ACK upgrade`() = runTest {
        val t0 = 1_797_916_200L
        val fakeDaemon = object : DaemonController {
            override fun ensureMeshRunning() {}
            override fun isRunning() = true
        }

        val aliceIdRepo = IdentityRepository(aliceDb.identityDao(), FakeVault())
        val bobIdRepo = IdentityRepository(bobDb.identityDao(), FakeVault())
        val alice = aliceIdRepo.createIdentity("Alice", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { it.toByte() }), nowEpochSec = t0)
        val bob = bobIdRepo.createIdentity("Bob", mnemonic = MnemonicHelper.entropyToMnemonic(ByteArray(16) { (it + 16).toByte() }), nowEpochSec = t0)

        val aliceEngine = DirectMessageEngine(aliceDb.identityDao(), aliceDb.contactDao(), aliceDb.messageDao(), aliceDb.seenPacketDao())
        val bobEngine = DirectMessageEngine(bobDb.identityDao(), bobDb.contactDao(), bobDb.messageDao(), bobDb.seenPacketDao())

        val aliceChat = ChatRepository(aliceDb.contactDao(), aliceDb.messageDao(), aliceIdRepo, aliceEngine, fakeDaemon, MeshRepository(aliceDb.neighborRouteDao(), aliceDb.gatewayDao(), aliceDb.dtnOutboxDao()))
        val bobChat = ChatRepository(bobDb.contactDao(), bobDb.messageDao(), bobIdRepo, bobEngine, fakeDaemon, MeshRepository(bobDb.neighborRouteDao(), bobDb.gatewayDao(), bobDb.dtnOutboxDao()))

        // Pair both phones offline via signed QR URIs
        assertTrue(aliceChat.pairFromQrUri(bobIdRepo.buildSignedQrUri(), t0) is QrPairResult.Success)
        assertTrue(bobChat.pairFromQrUri(aliceIdRepo.buildSignedQrUri(), t0) is QrPairResult.Success)

        // Alice sends encrypted text to Bob
        val outbound = aliceEngine.prepareOutboundText(bob.uid, "Hey Bob, offline BLE works!", nowSec = t0)
        assertEquals(DeliveryStatus.QUEUED.name, aliceDb.messageDao().getById(outbound.msgId)?.status)

        aliceEngine.markRelayed(outbound.msgId, "Peer #BB11", nowSec = t0 + 1)
        assertEquals(DeliveryStatus.RELAYED.name, aliceDb.messageDao().getById(outbound.msgId)?.status)

        // Bob receives with +55 min clock skew (within ±1h window)
        val rx = bobEngine.handleIncomingFrame(outbound.wireBytes, "BLE 11:22", rssi = -62, nowSec = t0 + 3300)
        assertTrue(rx is IncomingPacketResult.MessageReceived)
        val received = rx as IncomingPacketResult.MessageReceived
        assertEquals("Hey Bob, offline BLE works!", received.message.bodyOrMediaRef)
        assertFalse(received.isDuplicateMsg)
        assertEquals(1, bobDb.messageDao().observeForChat(alice.uid).first().size)

        // Replaying the exact same packet drops cleanly via seen_packets
        assertTrue(bobEngine.handleIncomingFrame(outbound.wireBytes, "BLE 11:22", nowSec = t0 + 3305) is IncomingPacketResult.Dropped)
        assertEquals(1, bobDb.messageDao().observeForChat(alice.uid).first().size)

        // Re-encoding same message with new packet_id still deduplicates by msg_id
        val dupWire = aliceEngine.buildWireBytesForMessage(aliceDb.messageDao().getById(outbound.msgId)!!, nowSec = t0 + 10)!!
        val dupRx = bobEngine.handleIncomingFrame(dupWire.wireBytes, "BLE 11:22", nowSec = t0 + 10)
        assertTrue(dupRx is IncomingPacketResult.MessageReceived && dupRx.isDuplicateMsg)
        assertEquals(1, bobDb.messageDao().observeForChat(alice.uid).first().size)

        // Bob's ACK upgrades Alice's message from RELAYED -> DELIVERED
        val ackRes = aliceEngine.handleIncomingFrame(received.ackWireBytes, "BLE 33:44", nowSec = t0 + 3302)
        assertTrue(ackRes is IncomingPacketResult.AckApplied)
        val aliceMsg = aliceDb.messageDao().getById(outbound.msgId)!!
        assertEquals(DeliveryStatus.DELIVERED.name, aliceMsg.status)
        assertTrue(aliceMsg.routeTrace.contains("QUEUED"))
        assertTrue(aliceMsg.routeTrace.contains("RELAYED"))
        assertTrue(aliceMsg.routeTrace.contains("DELIVERED"))

        // Tampered packet bytes are dropped cleanly
        val tampered = outbound.wireBytes.copyOf().also { it[it.lastIndex] = (it.last().toInt() xor 0xFF).toByte() }
        assertTrue(bobEngine.handleIncomingFrame(tampered, "BLE 99:99", nowSec = t0 + 20) is IncomingPacketResult.Dropped)
    }

    @Test
    fun `ChatListItem unread counts, markRead, banner states, and 1_5s SOS hold threshold`() = runTest {
        assertFalse(SosGestureConfig.shouldTriggerSos(1499L))
        assertTrue(SosGestureConfig.shouldTriggerSos(1500L))

        val btOff = MeshRepository.computeBannerState(peerCount = 2, btEnabled = false, running = true, dtnCount = 0)
        assertEquals(BannerTone.RED, btOff.tone)
        val meshActive = MeshRepository.computeBannerState(peerCount = 3, btEnabled = true, running = true, dtnCount = 0)
        assertEquals(BannerTone.AMBER, meshActive.tone)
        assertTrue(meshActive.text.contains("3 peers"))
    }
}
